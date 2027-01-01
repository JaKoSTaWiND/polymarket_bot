package actors

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"
)

// testMsg is a minimal ActorMessage implementation for testing cell delivery.
type testMsg struct {
	ID   int
	Body string
}

func (testMsg) IsActorMessage() {}

// receivedCall captures a snapshot of the arguments passed to ActorI.Receive.
type receivedCall struct {
	apiPtr      *ActorAPI
	apiSnapshot ActorAPI
	msg         ActorMessage
}

// recordingActor is a lightweight ActorI test double that records every Receive
// call and optionally invokes a hook to inject blocking, re-entrancy, or panics.
type recordingActor struct {
	mu    sync.Mutex
	calls []receivedCall
	hook  func(api *ActorAPI, msg ActorMessage)
}

func (a *recordingActor) Receive(api *ActorAPI, msg ActorMessage) {
	a.mu.Lock()
	a.calls = append(a.calls, receivedCall{
		apiPtr:      api,
		apiSnapshot: *api,
		msg:         msg,
	})
	hook := a.hook
	a.mu.Unlock()

	if hook != nil {
		hook(api, msg)
	}
}

func (a *recordingActor) snapshot() []receivedCall {
	a.mu.Lock()
	defer a.mu.Unlock()

	out := make([]receivedCall, len(a.calls))
	copy(out, a.calls)
	return out
}

// newTestCell constructs an isolated ActorCell wired like ActorEngine.CreateActorCell.
func newTestCell(
	aid AID,
	mailboxCap int,
	actor ActorI,
) (*ActorCell, context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	cell := &ActorCell{
		AID:   aid,
		Kind:  "test_kind",
		Actor: actor,
		Mailbox: Mailbox{
			Mails: make(chan Mail, mailboxCap),
		},
		PendingRequests: make(map[uuid.UUID]PendingRequest),
		Api: &ActorAPI{
			Self: aid,
			Ctx:  ctx,
		},
		cancel: cancel,
		Done:   make(chan struct{}),
	}
	cell.Api.ActorCell = cell
	return cell, ctx, cancel
}

// makeUUID builds a deterministic UUID from a uint64 counter for fuzz/table tests.
func makeUUID(n uint64) uuid.UUID {
	var id uuid.UUID
	for i := range 8 {
		id[15-i] = byte(n >> (8 * i))
	}
	return id
}

// =============================================================================
// 1. Send: Contract, Boundaries, Backpressure, Stopping & Error Precedence
// =============================================================================

func TestActorCell_Send_ContractAndBoundaries(t *testing.T) {
	t.Parallel()

	t.Run("fills_to_capacity_preserves_metadata_then_rejects_full", func(t *testing.T) {
		t.Parallel()

		actor := &recordingActor{}
		cell, _, cancel := newTestCell("worker:1", 3, actor)
		defer cancel()

		reqCtx, reqCancel := context.WithCancel(context.Background())
		defer reqCancel()
		rt := outerReplyTo(reqCtx)
		reqID := uuid.NewV7()

		mails := []Mail{
			{
				From:       "sender:αβγ",
				To:         cell.AID,
				Message:    testMsg{ID: 1, Body: "hello"},
				Type:       Send,
				RequestID:  uuid.Nil(),
				RequestCtx: nil,
				replyTo:    nil,
			},
			{
				From:       "sender:2",
				To:         cell.AID,
				Message:    testMsg{ID: 2, Body: "request"},
				Type:       MailRequest,
				RequestID:  reqID,
				RequestCtx: reqCtx,
				replyTo:    rt,
			},
			{
				// Zero-value Mail with nil Message must still be accepted.
			},
		}

		for i, m := range mails {
			if err := cell.Send(m); err != nil {
				t.Fatalf("Send[%d]: unexpected error: %v", i, err)
			}
		}

		// Mailbox is now full (3/3): next Send must fail with MAILBOX_IS_FULL without blocking.
		err := cell.Send(Mail{From: "overflow", Message: testMsg{ID: 99}})
		if !errors.Is(err, MAILBOX_IS_FULL) {
			t.Fatalf("Send on full mailbox: got err=%v, want %v", err, MAILBOX_IS_FULL)
		}

		// Drain one item and verify FIFO preservation.
		got0 := <-cell.Mailbox.Mails
		if got0 != mails[0] {
			t.Fatalf("first drained mail = %+v, want %+v", got0, mails[0])
		}

		// Backpressure recovery: after draining 1 slot, exactly 1 more Send succeeds.
		replacement := Mail{From: "sender:4", To: cell.AID, Message: testMsg{ID: 4}, Type: MailTimeout}
		if err := cell.Send(replacement); err != nil {
			t.Fatalf("Send after draining one slot: unexpected error: %v", err)
		}
		if err := cell.Send(Mail{From: "overflow2"}); !errors.Is(err, MAILBOX_IS_FULL) {
			t.Fatalf("Send after refilling mailbox: got err=%v, want %v", err, MAILBOX_IS_FULL)
		}

		// Verify remaining FIFO order and exact metadata preservation.
		got1 := <-cell.Mailbox.Mails
		got2 := <-cell.Mailbox.Mails
		got3 := <-cell.Mailbox.Mails
		if got1 != mails[1] {
			t.Fatalf("second mail = %+v, want %+v", got1, mails[1])
		}
		if got2 != mails[2] {
			t.Fatalf("third mail = %+v, want %+v", got2, mails[2])
		}
		if got3 != replacement {
			t.Fatalf("fourth mail = %+v, want %+v", got3, replacement)
		}
	})

	t.Run("unbuffered_mailbox_returns_full_without_blocking", func(t *testing.T) {
		t.Parallel()

		cell, _, cancel := newTestCell("worker:unbuf", 0, &recordingActor{})
		defer cancel()

		err := cell.Send(Mail{From: "sender:1", Message: testMsg{ID: 1}})
		if !errors.Is(err, MAILBOX_IS_FULL) {
			t.Fatalf("Send to unbuffered mailbox without receiver: got %v, want %v", err, MAILBOX_IS_FULL)
		}
	})

	t.Run("stopping_takes_precedence_over_full_mailbox", func(t *testing.T) {
		t.Parallel()

		for _, tc := range []struct {
			name     string
			graceful bool
		}{
			{name: "graceful_stop", graceful: true},
			{name: "force_stop", graceful: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				cell, _, cancel := newTestCell("worker:prec", 1, &recordingActor{})
				defer cancel()

				// Fill mailbox completely first.
				if err := cell.Send(Mail{Message: testMsg{ID: 1}}); err != nil {
					t.Fatalf("initial Send failed: %v", err)
				}
				if err := cell.Send(Mail{Message: testMsg{ID: 2}}); !errors.Is(err, MAILBOX_IS_FULL) {
					t.Fatalf("expected MAILBOX_IS_FULL before stop, got %v", err)
				}

				// Stop while full: Stopping check must take precedence over MAILBOX_IS_FULL.
				cell.stopSelf(context.Background(), tc.graceful)

				if err := cell.Send(Mail{Message: testMsg{ID: 3}}); !errors.Is(err, MAIL_NOT_SENDED) {
					t.Fatalf("Send while full+stopping: got %v, want %v", err, MAIL_NOT_SENDED)
				}
			})
		}
	})
}

// =============================================================================
// 2. Run: Dispatch, API Isolation, Filtering, Drain/Cancel, Re-entrancy, Panic
// =============================================================================

func TestActorCell_Run_FIFOAndAPIIsolation(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var savedAPIs []*ActorAPI
		actor := &recordingActor{}
		actor.hook = func(api *ActorAPI, msg ActorMessage) {
			savedAPIs = append(savedAPIs, api)
			// Adversarially mutate the received ActorAPI copy to ensure it
			// cannot corrupt ActorCell.Api or subsequent message deliveries.
			if m, ok := msg.(testMsg); ok && m.ID == 1 {
				api.Self = "corrupted:self"
				api.Sender = "corrupted:sender"
				api.RequestID = uuid.Max()
				api.RequestCtx = nil
				api.replyTo = nil
				api.ActorEngine = nil
			}
		}

		engine := &ActorEngine{}
		cell, ctx, cancel := newTestCell("worker:iso", 8, actor)
		defer cancel()
		cell.Api.ActorEngine = engine

		runDone := make(chan struct{})
		go func() {
			defer close(runDone)
			cell.Run(ctx)
		}()

		reqCtx, reqCancel := context.WithCancel(context.Background())
		defer reqCancel()
		rt := outerReplyTo(reqCtx)
		reqID := uuid.NewV7()

		sent := []Mail{
			{
				From:       "caller:1",
				To:         cell.AID,
				Message:    testMsg{ID: 1, Body: "req"},
				Type:       MailRequest,
				RequestID:  reqID,
				RequestCtx: reqCtx,
				replyTo:    rt,
			},
			{
				From:       "caller:2",
				To:         cell.AID,
				Message:    testMsg{ID: 2, Body: "plain"},
				Type:       Send,
				RequestID:  uuid.Nil(),
				RequestCtx: nil,
				replyTo:    nil,
			},
			{
				From:       "",
				To:         cell.AID,
				Message:    nil, // nil ActorMessage must be delivered without panic
				Type:       Send,
				RequestID:  uuid.Nil(),
				RequestCtx: nil,
				replyTo:    nil,
			},
			{
				From:      cell.AID,
				To:        cell.AID,
				Message:   &TimeoutResponse{RequestID: reqID},
				Type:      MailTimeout,
				RequestID: reqID,
			},
		}

		for i, m := range sent {
			if err := cell.Send(m); err != nil {
				t.Fatalf("Send[%d]: %v", i, err)
			}
		}

		cell.stopSelf(context.Background(), true)
		<-runDone

		calls := actor.snapshot()
		if len(calls) != len(sent) {
			t.Fatalf("received %d messages, want %d", len(calls), len(sent))
		}

		// Verify call 0 snapshot (captured BEFORE the adversarial mutation in hook).
		c0 := calls[0]
		if c0.apiSnapshot.Self != cell.AID ||
			c0.apiSnapshot.ActorEngine != engine ||
			c0.apiSnapshot.ActorCell != cell ||
			c0.apiSnapshot.Ctx != ctx ||
			c0.apiSnapshot.Sender != "caller:1" ||
			c0.apiSnapshot.RequestID != reqID ||
			c0.apiSnapshot.RequestCtx != reqCtx ||
			c0.apiSnapshot.replyTo != rt {
			t.Fatalf("call[0] API snapshot mismatch: %+v", c0.apiSnapshot)
		}

		// Verify call 1 got clean template fields (not corrupted by call 0's mutation,
		// and zero fields on Mail did not inherit call 0's RequestID/RequestCtx/replyTo).
		c1 := calls[1]
		if c1.apiSnapshot.Self != cell.AID ||
			c1.apiSnapshot.ActorEngine != engine ||
			c1.apiSnapshot.ActorCell != cell ||
			c1.apiSnapshot.Ctx != ctx ||
			c1.apiSnapshot.Sender != "caller:2" ||
			c1.apiSnapshot.RequestID != uuid.Nil() ||
			c1.apiSnapshot.RequestCtx != nil ||
			c1.apiSnapshot.replyTo != nil {
			t.Fatalf("call[1] API snapshot mismatch (possible template corruption or leak): %+v", c1.apiSnapshot)
		}

		// Verify call 2 received nil message and empty Sender cleanly.
		c2 := calls[2]
		if c2.msg != nil || c2.apiSnapshot.Sender != "" {
			t.Fatalf("call[2]: got msg=%v sender=%q, want nil and empty", c2.msg, c2.apiSnapshot.Sender)
		}

		// Verify call 3 delivered MailTimeout.
		c3 := calls[3]
		tr, ok := c3.msg.(*TimeoutResponse)
		if !ok || tr.RequestID != reqID {
			t.Fatalf("call[3]: got msg=%T %+v, want *TimeoutResponse{%v}", c3.msg, c3.msg, reqID)
		}
		if c3.apiSnapshot.Sender != cell.AID || c3.apiSnapshot.RequestID != reqID {
			t.Fatalf("call[3]: API mismatch: sender=%q reqID=%v", c3.apiSnapshot.Sender, c3.apiSnapshot.RequestID)
		}

		// Verify saved pointers are distinct instances (later deliveries don't overwrite earlier copies).
		if savedAPIs[0] == savedAPIs[1] || savedAPIs[1] == savedAPIs[2] {
			t.Fatalf("ActorAPI pointers were reused across Receive calls: %p %p %p", savedAPIs[0], savedAPIs[1], savedAPIs[2])
		}
		// Verify savedAPIs[0] still holds its own mutated values untouched by calls 1..3.
		if savedAPIs[0].Self != "corrupted:self" || savedAPIs[0].Sender != "corrupted:sender" {
			t.Fatalf("saved API[0] was mutated by subsequent deliveries: %+v", savedAPIs[0])
		}

		// Verify ActorCell.Api template itself remained completely pristine.
		if cell.Api.Self != cell.AID ||
			cell.Api.Sender != "" ||
			cell.Api.RequestID != uuid.Nil() ||
			cell.Api.RequestCtx != nil ||
			cell.Api.replyTo != nil ||
			cell.Api.ActorEngine != engine {
			t.Fatalf("ActorCell.Api template was mutated: %+v", cell.Api)
		}
	})
}

func TestActorCell_Run_MailRequestFiltering(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		actor := &recordingActor{}
		cell, ctx, cancel := newTestCell("worker:reqfilter", 16, actor)
		defer cancel()

		activeCtx, activeCancel := context.WithCancel(context.Background())
		defer activeCancel()

		canceledCtx, cancelNow := context.WithCancel(context.Background())
		cancelNow()

		expiredCtx, expireCancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer expireCancel()
		time.Sleep(10 * time.Millisecond)
		synctest.Wait()
		if !errors.Is(expiredCtx.Err(), context.DeadlineExceeded) {
			t.Fatalf("setup: expiredCtx.Err() = %v, want DeadlineExceeded", expiredCtx.Err())
		}

		cases := []struct {
			name        string
			mail        Mail
			wantDeliver bool
		}{
			{
				name: "active_MailRequest_delivered",
				mail: Mail{
					From:       "a",
					Type:       MailRequest,
					RequestCtx: activeCtx,
					Message:    testMsg{ID: 1},
				},
				wantDeliver: true,
			},
			{
				name: "nil_ctx_MailRequest_delivered",
				mail: Mail{
					From:       "b",
					Type:       MailRequest,
					RequestCtx: nil,
					Message:    testMsg{ID: 2},
				},
				wantDeliver: true,
			},
			{
				name: "canceled_MailRequest_dropped",
				mail: Mail{
					From:       "c",
					Type:       MailRequest,
					RequestCtx: canceledCtx,
					Message:    testMsg{ID: 3},
				},
				wantDeliver: false,
			},
			{
				name: "deadline_exceeded_MailRequest_dropped",
				mail: Mail{
					From:       "d",
					Type:       MailRequest,
					RequestCtx: expiredCtx,
					Message:    testMsg{ID: 4},
				},
				wantDeliver: false,
			},
			{
				name: "Send_with_canceled_RequestCtx_still_delivered",
				mail: Mail{
					From:       "e",
					Type:       Send,
					RequestCtx: canceledCtx,
					Message:    testMsg{ID: 5},
				},
				wantDeliver: true,
			},
			{
				name: "MailTimeout_with_canceled_RequestCtx_still_delivered",
				mail: Mail{
					From:       "f",
					Type:       MailTimeout,
					RequestCtx: canceledCtx,
					Message:    testMsg{ID: 6},
				},
				wantDeliver: true,
			},
		}

		var wantIDs []int
		for _, tc := range cases {
			if err := cell.Send(tc.mail); err != nil {
				t.Fatalf("%s: Send failed: %v", tc.name, err)
			}
			if tc.wantDeliver {
				wantIDs = append(wantIDs, tc.mail.Message.(testMsg).ID)
			}
		}

		cell.stopSelf(context.Background(), true)
		cell.Run(ctx)

		calls := actor.snapshot()
		if len(calls) != len(wantIDs) {
			t.Fatalf("delivered %d messages, want %d (calls=%+v)", len(calls), len(wantIDs), calls)
		}
		for i, wantID := range wantIDs {
			gotID := calls[i].msg.(testMsg).ID
			if gotID != wantID {
				t.Fatalf("delivered[%d].ID = %d, want %d", i, gotID, wantID)
			}
		}
	})
}

func TestActorCell_Run_MailRequestExpiresWhileQueued(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		inBlocker := make(chan struct{})

		actor := &recordingActor{}
		actor.hook = func(_ *ActorAPI, msg ActorMessage) {
			if m, ok := msg.(testMsg); ok && m.ID == 1 {
				close(inBlocker)
				<-gate
			}
		}

		cell, ctx, cancel := newTestCell("worker:queue_exp", 8, actor)
		defer cancel()

		runDone := make(chan struct{})
		go func() {
			defer close(runDone)
			cell.Run(ctx)
		}()

		// Message 1 blocks the actor loop.
		if err := cell.Send(Mail{Type: Send, Message: testMsg{ID: 1}}); err != nil {
			t.Fatalf("Send blocker: %v", err)
		}
		<-inBlocker

		// Enqueue Message 2 (a MailRequest that is currently valid, with 50ms timeout)
		// and Message 3 (a regular Send) behind the blocker.
		reqCtx, reqCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer reqCancel()
		if err := cell.Send(Mail{
			Type:       MailRequest,
			RequestID:  uuid.NewV7(),
			RequestCtx: reqCtx,
			Message:    testMsg{ID: 2},
		}); err != nil {
			t.Fatalf("Send queued request: %v", err)
		}
		if err := cell.Send(Mail{Type: Send, Message: testMsg{ID: 3}}); err != nil {
			t.Fatalf("Send trailing mail: %v", err)
		}

		// Advance clock past Message 2's timeout while Message 1 still blocks Run.
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()

		// Release blocker and stop gracefully.
		close(gate)
		cell.stopSelf(context.Background(), true)
		<-runDone

		calls := actor.snapshot()
		if len(calls) != 2 {
			t.Fatalf("delivered %d messages, want 2 (ID 1 and ID 3); got %+v", len(calls), calls)
		}
		if calls[0].msg.(testMsg).ID != 1 || calls[1].msg.(testMsg).ID != 3 {
			t.Fatalf("delivered IDs = [%d, %d], want [1, 3]", calls[0].msg.(testMsg).ID, calls[1].msg.(testMsg).ID)
		}
	})
}

func TestActorCell_Run_MailResponseFiltering(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		actor := &recordingActor{}
		cell, ctx, cancel := newTestCell("worker:respfilter", 16, actor)
		defer cancel()

		// 1. Active pending request: first response delivered, duplicate dropped.
		validID := uuid.NewV7()
		validCtx, err := cell.RegisterPendingRequest(context.Background(), time.Second, validID)
		if err != nil {
			t.Fatalf("RegisterPendingRequest(valid): %v", err)
		}

		// 2. Unregistered request: response dropped.
		unregID := uuid.NewV7()
		if _, err := cell.RegisterPendingRequest(context.Background(), time.Second, unregID); err != nil {
			t.Fatalf("RegisterPendingRequest(unreg): %v", err)
		}
		if !cell.UnregisterPendingRequest(unregID) {
			t.Fatalf("UnregisterPendingRequest(unreg) = false, want true")
		}

		// 3. Expired pending request: response dropped.
		expiredID := uuid.NewV7()
		if _, err := cell.RegisterPendingRequest(context.Background(), 20*time.Millisecond, expiredID); err != nil {
			t.Fatalf("RegisterPendingRequest(expired): %v", err)
		}

		// 4. Parent-canceled pending request: response dropped.
		parentCtx, parentCancel := context.WithCancel(context.Background())
		canceledID := uuid.NewV7()
		if _, err := cell.RegisterPendingRequest(parentCtx, time.Second, canceledID); err != nil {
			t.Fatalf("RegisterPendingRequest(canceled): %v", err)
		}
		parentCancel()

		// Advance clock so expiredID expires while validID remains active.
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()

		// 5. Unknown RequestID (never registered): response dropped.
		unknownID := uuid.NewV7()

		mails := []Mail{
			{From: "responder:1", Type: MailResponse, RequestID: unknownID, Message: testMsg{ID: 10}},
			{From: "responder:2", Type: MailResponse, RequestID: unregID, Message: testMsg{ID: 20}},
			{From: "responder:3", Type: MailResponse, RequestID: expiredID, Message: testMsg{ID: 30}},
			{From: "responder:4", Type: MailResponse, RequestID: canceledID, Message: testMsg{ID: 40}},
			{From: "responder:5", Type: MailResponse, RequestID: validID, Message: testMsg{ID: 50}},
			{From: "responder:6", Type: MailResponse, RequestID: validID, Message: testMsg{ID: 51}}, // duplicate
		}
		for i, m := range mails {
			if err := cell.Send(m); err != nil {
				t.Fatalf("Send[%d]: %v", i, err)
			}
		}

		cell.stopSelf(context.Background(), true)
		cell.Run(ctx)

		calls := actor.snapshot()
		if len(calls) != 1 {
			t.Fatalf("delivered %d responses, want exactly 1; got %+v", len(calls), calls)
		}
		if got := calls[0].msg.(testMsg).ID; got != 50 {
			t.Fatalf("delivered response ID = %d, want 50", got)
		}
		if calls[0].apiSnapshot.Sender != "responder:5" || calls[0].apiSnapshot.RequestID != validID {
			t.Fatalf("delivered response API = %+v, want sender=responder:5 reqID=%v", calls[0].apiSnapshot, validID)
		}
		if !errors.Is(validCtx.Err(), context.Canceled) {
			t.Fatalf("accepted request ctx.Err() = %v, want context.Canceled", validCtx.Err())
		}
	})
}

func TestActorCell_Run_PreCanceledContextDropsBufferedMails(t *testing.T) {
	t.Parallel()

	// Run enough iterations that Go's pseudo-random select hits the Mailbox case
	// many times even though ctx.Done() is already closed.
	for i := range 200 {
		actor := &recordingActor{}
		cell, ctx, cancel := newTestCell("worker:precancel", 4, actor)

		reqID := uuid.NewV7()
		reqCtx, err := cell.RegisterPendingRequest(context.Background(), time.Minute, reqID)
		if err != nil {
			t.Fatalf("iter %d: RegisterPendingRequest: %v", i, err)
		}

		for j := range 4 {
			if err := cell.Send(Mail{Type: Send, Message: testMsg{ID: j}}); err != nil {
				t.Fatalf("iter %d: Send[%d]: %v", i, j, err)
			}
		}

		// Cancel context BEFORE calling Run.
		cancel()
		cell.Run(ctx)

		if got := len(actor.snapshot()); got != 0 {
			t.Fatalf("iter %d: Run delivered %d buffered mails despite pre-canceled ctx, want 0", i, got)
		}
		if !errors.Is(reqCtx.Err(), context.Canceled) {
			t.Fatalf("iter %d: pending request was not canceled on exit: %v", i, reqCtx.Err())
		}
		cell.PendingMutex.Lock()
		closed := cell.pendingClosed
		pendingNil := cell.PendingRequests == nil
		cell.PendingMutex.Unlock()
		if !closed || !pendingNil {
			t.Fatalf("iter %d: post-Run state pendingClosed=%v pendingNil=%v, want true/true", i, closed, pendingNil)
		}
	}
}

func TestActorCell_Run_GracefulDrainAndEscalatedStop(t *testing.T) {
	t.Parallel()

	t.Run("graceful_drains_all_buffered_mails_before_clearing_pending", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			gate := make(chan struct{})
			inFirst := make(chan struct{})

			var pendingCtx context.Context
			var pendingActiveOnLast bool

			actor := &recordingActor{}
			actor.hook = func(_ *ActorAPI, msg ActorMessage) {
				m := msg.(testMsg)
				if m.ID == 0 {
					close(inFirst)
					<-gate
				}
				if m.ID == 10 {
					// Pending requests must stay open until Run exits after draining.
					pendingActiveOnLast = pendingCtx.Err() == nil
				}
			}

			cell, ctx, cancel := newTestCell("worker:drain", 16, actor)
			defer cancel()

			var err error
			pendingCtx, err = cell.RegisterPendingRequest(context.Background(), time.Minute, uuid.NewV7())
			if err != nil {
				t.Fatalf("RegisterPendingRequest: %v", err)
			}

			runDone := make(chan struct{})
			go func() {
				defer close(runDone)
				cell.Run(ctx)
			}()

			if err := cell.Send(Mail{Message: testMsg{ID: 0}}); err != nil {
				t.Fatalf("Send 0: %v", err)
			}
			<-inFirst

			for i := 1; i <= 10; i++ {
				if err := cell.Send(Mail{Message: testMsg{ID: i}}); err != nil {
					t.Fatalf("Send %d: %v", i, err)
				}
			}

			// Initiate graceful stop while message 0 is still running.
			cell.stopSelf(context.Background(), true)

			// Further sends must fail immediately.
			if err := cell.Send(Mail{Message: testMsg{ID: 11}}); !errors.Is(err, MAIL_NOT_SENDED) {
				t.Fatalf("Send after graceful stop: got %v, want %v", err, MAIL_NOT_SENDED)
			}

			// Release message 0 and wait for Run to drain messages 1..10.
			close(gate)
			<-runDone

			calls := actor.snapshot()
			if len(calls) != 11 {
				t.Fatalf("graceful drain delivered %d messages, want 11", len(calls))
			}
			for i := range 11 {
				if got := calls[i].msg.(testMsg).ID; got != i {
					t.Fatalf("delivered[%d].ID = %d, want %d", i, got, i)
				}
			}
			if !pendingActiveOnLast {
				t.Fatalf("pending request was cleared prematurely before drain completed")
			}
			if !errors.Is(pendingCtx.Err(), context.Canceled) {
				t.Fatalf("pending request not canceled after Run returned: %v", pendingCtx.Err())
			}
			// Graceful stopSelf alone must NOT cancel the actor's ctx.
			if ctx.Err() != nil {
				t.Fatalf("graceful stopSelf unexpectedly canceled actor ctx: %v", ctx.Err())
			}
		})
	})

	t.Run("escalation_from_graceful_to_force_aborts_drain", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			gate := make(chan struct{})
			inFirst := make(chan struct{})

			actor := &recordingActor{}
			actor.hook = func(_ *ActorAPI, msg ActorMessage) {
				if msg.(testMsg).ID == 0 {
					close(inFirst)
					<-gate
				}
			}

			cell, ctx, cancel := newTestCell("worker:escalate", 16, actor)
			defer cancel()

			runDone := make(chan struct{})
			go func() {
				defer close(runDone)
				cell.Run(ctx)
			}()

			if err := cell.Send(Mail{Message: testMsg{ID: 0}}); err != nil {
				t.Fatalf("Send 0: %v", err)
			}
			<-inFirst

			for i := 1; i <= 10; i++ {
				if err := cell.Send(Mail{Message: testMsg{ID: i}}); err != nil {
					t.Fatalf("Send %d: %v", i, err)
				}
			}

			// First graceful stop (closes mailbox), then escalate to force stop (cancels ctx).
			cell.stopSelf(context.Background(), true)
			cell.stopSelf(context.Background(), false)

			if !errors.Is(ctx.Err(), context.Canceled) {
				t.Fatalf("escalated force stop did not cancel actor ctx: %v", ctx.Err())
			}

			close(gate)
			<-runDone

			calls := actor.snapshot()
			if len(calls) != 1 || calls[0].msg.(testMsg).ID != 0 {
				t.Fatalf("escalated stop should abort queued backlog; delivered %d messages: %+v", len(calls), calls)
			}
		})
	})

	t.Run("idle_empty_mailbox_exits_on_external_cancel_and_graceful_stop", func(t *testing.T) {
		t.Parallel()

		t.Run("external_ctx_cancel", func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				actor := &recordingActor{}
				cell, ctx, cancel := newTestCell("worker:idle_cancel", 4, actor)

				reqCtx, err := cell.RegisterPendingRequest(context.Background(), time.Minute, uuid.NewV7())
				if err != nil {
					t.Fatalf("RegisterPendingRequest: %v", err)
				}

				runDone := make(chan struct{})
				go func() {
					defer close(runDone)
					cell.Run(ctx)
				}()

				// Ensure Run is durably blocked on select before canceling.
				synctest.Wait()
				cancel()
				<-runDone

				if len(actor.snapshot()) != 0 {
					t.Fatalf("expected 0 deliveries on idle cancel, got %d", len(actor.snapshot()))
				}
				if !errors.Is(reqCtx.Err(), context.Canceled) {
					t.Fatalf("pending request not canceled on idle exit: %v", reqCtx.Err())
				}
			})
		})

		t.Run("graceful_stop_on_empty_mailbox", func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				actor := &recordingActor{}
				cell, ctx, cancel := newTestCell("worker:idle_graceful", 4, actor)
				defer cancel()

				reqCtx, err := cell.RegisterPendingRequest(context.Background(), time.Minute, uuid.NewV7())
				if err != nil {
					t.Fatalf("RegisterPendingRequest: %v", err)
				}

				runDone := make(chan struct{})
				go func() {
					defer close(runDone)
					cell.Run(ctx)
				}()

				synctest.Wait()
				cell.stopSelf(context.Background(), true)
				<-runDone

				if len(actor.snapshot()) != 0 {
					t.Fatalf("expected 0 deliveries on idle graceful stop, got %d", len(actor.snapshot()))
				}
				if !errors.Is(reqCtx.Err(), context.Canceled) {
					t.Fatalf("pending request not canceled on idle graceful exit: %v", reqCtx.Err())
				}
			})
		})
	})

	t.Run("force_stop_immediately_aborts_without_draining", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			gate := make(chan struct{})
			inFirst := make(chan struct{})

			actor := &recordingActor{}
			actor.hook = func(_ *ActorAPI, msg ActorMessage) {
				if msg.(testMsg).ID == 0 {
					close(inFirst)
					<-gate
				}
			}

			cell, ctx, cancel := newTestCell("worker:force", 16, actor)
			defer cancel()

			runDone := make(chan struct{})
			go func() {
				defer close(runDone)
				cell.Run(ctx)
			}()

			if err := cell.Send(Mail{Message: testMsg{ID: 0}}); err != nil {
				t.Fatalf("Send 0: %v", err)
			}
			<-inFirst

			for i := 1; i <= 5; i++ {
				if err := cell.Send(Mail{Message: testMsg{ID: i}}); err != nil {
					t.Fatalf("Send %d: %v", i, err)
				}
			}

			cell.stopSelf(context.Background(), false)
			close(gate)
			<-runDone

			calls := actor.snapshot()
			if len(calls) != 1 || calls[0].msg.(testMsg).ID != 0 {
				t.Fatalf("force stop should not drain queued mails; delivered %d: %+v", len(calls), calls)
			}
		})
	})
}

func TestActorCell_Run_Reentrancy(t *testing.T) {
	t.Parallel()

	t.Run("self_send_pending_ops_and_graceful_self_stop_no_deadlock", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			var cell *ActorCell
			reqID := uuid.NewV7()

			actor := &recordingActor{}
			actor.hook = func(_ *ActorAPI, msg ActorMessage) {
				switch m := msg.(type) {
				case testMsg:
					if m.ID == 1 {
						// Re-entrantly register pending request, watch timeout, and send a MailResponse to self.
						reqCtx, err := cell.RegisterPendingRequest(context.Background(), time.Second, reqID)
						if err != nil {
							t.Errorf("re-entrant RegisterPendingRequest: %v", err)
							return
						}
						cell.WatchRequestTimeout(reqCtx, reqID)
						if err := cell.Send(Mail{
							From:      cell.AID,
							To:        cell.AID,
							Type:      MailResponse,
							RequestID: reqID,
							Message:   testMsg{ID: 2},
						}); err != nil {
							t.Errorf("re-entrant Send: %v", err)
						}
						// Gracefully stop self: already-enqueued ID 2 must still be delivered.
						cell.stopSelf(context.Background(), true)
					}
				}
			}

			var ctx context.Context
			var cancel context.CancelFunc
			cell, ctx, cancel = newTestCell("worker:reentrant", 8, actor)
			defer cancel()

			if err := cell.Send(Mail{Type: Send, Message: testMsg{ID: 1}}); err != nil {
				t.Fatalf("Send 1: %v", err)
			}

			cell.Run(ctx)

			calls := actor.snapshot()
			if len(calls) != 2 || calls[0].msg.(testMsg).ID != 1 || calls[1].msg.(testMsg).ID != 2 {
				t.Fatalf("re-entrant delivery mismatch: got %+v, want IDs [1, 2]", calls)
			}
		})
	})

	t.Run("force_self_stop_skips_remaining_queued_mails", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			var cell *ActorCell
			actor := &recordingActor{}
			actor.hook = func(_ *ActorAPI, msg ActorMessage) {
				if msg.(testMsg).ID == 1 {
					cell.stopSelf(context.Background(), false)
				}
			}

			var ctx context.Context
			var cancel context.CancelFunc
			cell, ctx, cancel = newTestCell("worker:self_force", 8, actor)
			defer cancel()

			for i := 1; i <= 4; i++ {
				if err := cell.Send(Mail{Message: testMsg{ID: i}}); err != nil {
					t.Fatalf("Send %d: %v", i, err)
				}
			}

			cell.Run(ctx)

			calls := actor.snapshot()
			if len(calls) != 1 || calls[0].msg.(testMsg).ID != 1 {
				t.Fatalf("force self-stop should stop after ID 1; got %+v", calls)
			}
		})
	})
}

func TestActorCell_Run_PanicStillClearsPendingRequests(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		actor := &recordingActor{
			hook: func(_ *ActorAPI, _ ActorMessage) {
				panic("boom inside Receive")
			},
		}

		cell, ctx, cancel := newTestCell("worker:panic", 4, actor)
		defer cancel()

		reqID1 := uuid.NewV7()
		reqID2 := uuid.NewV7()
		reqCtx1, err := cell.RegisterPendingRequest(context.Background(), time.Minute, reqID1)
		if err != nil {
			t.Fatalf("RegisterPendingRequest 1: %v", err)
		}
		reqCtx2, err := cell.RegisterPendingRequest(context.Background(), time.Minute, reqID2)
		if err != nil {
			t.Fatalf("RegisterPendingRequest 2: %v", err)
		}
		cell.WatchRequestTimeout(reqCtx1, reqID1)
		cell.WatchRequestTimeout(reqCtx2, reqID2)

		if err := cell.Send(Mail{Message: testMsg{ID: 1}}); err != nil {
			t.Fatalf("Send: %v", err)
		}

		var recovered any
		func() {
			defer func() {
				recovered = recover()
			}()
			cell.Run(ctx)
		}()

		if recovered != "boom inside Receive" {
			t.Fatalf("recovered panic = %v, want %q", recovered, "boom inside Receive")
		}

		// Defer clearPendingRequests must have canceled both pending requests and sealed registration.
		if !errors.Is(reqCtx1.Err(), context.Canceled) || !errors.Is(reqCtx2.Err(), context.Canceled) {
			t.Fatalf("pending contexts after panic: err1=%v err2=%v, want both context.Canceled", reqCtx1.Err(), reqCtx2.Err())
		}
		if _, err := cell.RegisterPendingRequest(context.Background(), time.Second, uuid.NewV7()); !errors.Is(err, context.Canceled) {
			t.Fatalf("RegisterPendingRequest after panic: got %v, want context.Canceled", err)
		}

		// Let AfterFunc goroutines finish cleanly inside synctest bubble.
		synctest.Wait()
	})
}

// =============================================================================
// 3. Pending Requests Lifecycle: Register, Accept, Unregister, Clear
// =============================================================================

func TestActorCell_RegisterPendingRequest_TimeoutBoundaries(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name         string
		timeout      time.Duration
		wantDuration time.Duration
	}{
		{name: "zero_defaults_to_5s", timeout: 0, wantDuration: 5 * time.Second},
		{name: "negative_1ns_defaults_to_5s", timeout: -time.Nanosecond, wantDuration: 5 * time.Second},
		{name: "negative_10h_defaults_to_5s", timeout: -10 * time.Hour, wantDuration: 5 * time.Second},
		{name: "min_int64_defaults_to_5s", timeout: time.Duration(math.MinInt64), wantDuration: 5 * time.Second},
		{name: "min_positive_1ns_preserved", timeout: time.Nanosecond, wantDuration: time.Nanosecond},
		{name: "custom_250ms_preserved", timeout: 250 * time.Millisecond, wantDuration: 250 * time.Millisecond},
		{name: "custom_10s_preserved", timeout: 10 * time.Second, wantDuration: 10 * time.Second},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cell, _, cancel := newTestCell("worker:timeout", 4, &recordingActor{})
				defer cancel()
				defer cell.clearPendingRequests()

				start := time.Now()
				reqID := uuid.NewV7()

				reqCtx, err := cell.RegisterPendingRequest(context.Background(), tc.timeout, reqID)
				if err != nil {
					t.Fatalf("RegisterPendingRequest(%v): unexpected err: %v", tc.timeout, err)
				}

				deadline, ok := reqCtx.Deadline()
				if !ok {
					t.Fatalf("expected deadline to be set on RequestCtx")
				}
				if gotDur := deadline.Sub(start); gotDur != tc.wantDuration {
					t.Fatalf("deadline duration = %v, want %v", gotDur, tc.wantDuration)
				}

				if tc.wantDuration > time.Nanosecond {
					time.Sleep(tc.wantDuration - time.Nanosecond)
					synctest.Wait()
					if err := reqCtx.Err(); err != nil {
						t.Fatalf("1ns before deadline: reqCtx.Err() = %v, want nil", err)
					}
					time.Sleep(time.Nanosecond)
				} else {
					time.Sleep(tc.wantDuration)
				}

				synctest.Wait()
				if !errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
					t.Fatalf("at deadline: reqCtx.Err() = %v, want DeadlineExceeded", reqCtx.Err())
				}
			})
		})
	}
}

func TestActorCell_RegisterPendingRequest_ParentContextAndBoundaryKeys(t *testing.T) {
	t.Parallel()

	t.Run("parent_shorter_deadline_wins", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			cell, _, cancel := newTestCell("worker:parent_dl", 4, &recordingActor{})
			defer cancel()
			defer cell.clearPendingRequests()

			parentCtx, parentCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
			defer parentCancel()

			reqCtx, err := cell.RegisterPendingRequest(parentCtx, 5*time.Second, uuid.NewV7())
			if err != nil {
				t.Fatalf("RegisterPendingRequest: %v", err)
			}

			time.Sleep(30*time.Millisecond - time.Nanosecond)
			synctest.Wait()
			if reqCtx.Err() != nil {
				t.Fatalf("before parent deadline: got %v, want nil", reqCtx.Err())
			}

			time.Sleep(time.Nanosecond)
			synctest.Wait()
			if !errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
				t.Fatalf("at parent deadline: got %v, want DeadlineExceeded", reqCtx.Err())
			}
		})
	})

	t.Run("parent_cancel_cancels_request_context", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			cell, _, cancel := newTestCell("worker:parent_cancel", 4, &recordingActor{})
			defer cancel()
			defer cell.clearPendingRequests()

			parentCtx, parentCancel := context.WithCancel(context.Background())
			reqCtx, err := cell.RegisterPendingRequest(parentCtx, 5*time.Second, uuid.NewV7())
			if err != nil {
				t.Fatalf("RegisterPendingRequest: %v", err)
			}

			parentCancel()
			if !errors.Is(reqCtx.Err(), context.Canceled) {
				t.Fatalf("after parent cancel: got %v, want context.Canceled", reqCtx.Err())
			}
		})
	})

	t.Run("special_uuid_keys_nil_max_v4_v7", func(t *testing.T) {
		t.Parallel()

		cell, _, cancel := newTestCell("worker:uuids", 4, &recordingActor{})
		defer cancel()
		defer cell.clearPendingRequests()

		ids := []uuid.UUID{uuid.Nil(), uuid.Max(), uuid.NewV4(), uuid.NewV7()}
		for _, id := range ids {
			if _, err := cell.RegisterPendingRequest(context.Background(), time.Second, id); err != nil {
				t.Fatalf("RegisterPendingRequest(%v): %v", id, err)
			}
		}

		for _, id := range ids {
			if !cell.AcceptResponse(Mail{RequestID: id}) {
				t.Fatalf("AcceptResponse(%v) = false, want true", id)
			}
		}
	})

	t.Run("rejected_after_clearPendingRequests", func(t *testing.T) {
		t.Parallel()

		cell, _, cancel := newTestCell("worker:closed_reg", 4, &recordingActor{})
		defer cancel()

		cell.clearPendingRequests()

		reqCtx, err := cell.RegisterPendingRequest(context.Background(), time.Second, uuid.NewV7())
		if !errors.Is(err, context.Canceled) || reqCtx != nil {
			t.Fatalf("RegisterPendingRequest after close = (%v, %v), want (nil, context.Canceled)", reqCtx, err)
		}
	})
}

func TestActorCell_AcceptResponse_StateMachine(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// Zero-value cell (nil PendingRequests map) must safely return false.
		var zeroCell ActorCell
		if zeroCell.AcceptResponse(Mail{RequestID: uuid.NewV7()}) {
			t.Fatalf("AcceptResponse on zero-value cell = true, want false")
		}

		cell, _, cancel := newTestCell("worker:accept", 4, &recordingActor{})
		defer cancel()

		// Unknown ID returns false.
		if cell.AcceptResponse(Mail{RequestID: uuid.NewV7()}) {
			t.Fatalf("AcceptResponse(unknown) = true, want false")
		}

		// Two independent pending requests: accepting id1 must not affect id2.
		id1 := uuid.NewV7()
		id2 := uuid.NewV7()
		ctx1, err := cell.RegisterPendingRequest(context.Background(), time.Second, id1)
		if err != nil {
			t.Fatalf("register id1: %v", err)
		}
		ctx2, err := cell.RegisterPendingRequest(context.Background(), time.Second, id2)
		if err != nil {
			t.Fatalf("register id2: %v", err)
		}

		if !cell.AcceptResponse(Mail{RequestID: id1}) {
			t.Fatalf("first AcceptResponse(id1) = false, want true")
		}
		if !errors.Is(ctx1.Err(), context.Canceled) {
			t.Fatalf("id1 ctx.Err() after accept = %v, want context.Canceled", ctx1.Err())
		}
		// Idempotency: second accept for id1 returns false.
		if cell.AcceptResponse(Mail{RequestID: id1}) {
			t.Fatalf("second AcceptResponse(id1) = true, want false")
		}
		// Unregister after AcceptResponse must return false.
		if cell.UnregisterPendingRequest(id1) {
			t.Fatalf("UnregisterPendingRequest(id1) after accept = true, want false")
		}
		// id2 must still be untouched and active.
		if ctx2.Err() != nil {
			t.Fatalf("id2 ctx was unexpectedly affected by accepting id1: %v", ctx2.Err())
		}

		// Expired request: AcceptResponse returns false AND preserves map entry
		// so WatchRequestTimeout can still claim it without dropping MailTimeout.
		expID := uuid.NewV7()
		expCtx, err := cell.RegisterPendingRequest(context.Background(), 20*time.Millisecond, expID)
		if err != nil {
			t.Fatalf("register expID: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		if !errors.Is(expCtx.Err(), context.DeadlineExceeded) {
			t.Fatalf("expCtx.Err() = %v, want DeadlineExceeded", expCtx.Err())
		}
		if cell.AcceptResponse(Mail{RequestID: expID}) {
			t.Fatalf("AcceptResponse(expired) = true, want false")
		}
		// Verify entry is still claimable by UnregisterPendingRequest (the WatchRequestTimeout handoff).
		if !cell.UnregisterPendingRequest(expID) {
			t.Fatalf("UnregisterPendingRequest(expired) after rejected AcceptResponse = false, want true")
		}

		// Parent-canceled request: AcceptResponse returns false.
		pCtx, pCancel := context.WithCancel(context.Background())
		canID := uuid.NewV7()
		if _, err := cell.RegisterPendingRequest(pCtx, time.Second, canID); err != nil {
			t.Fatalf("register canID: %v", err)
		}
		pCancel()
		if cell.AcceptResponse(Mail{RequestID: canID}) {
			t.Fatalf("AcceptResponse(parent canceled) = true, want false")
		}

		// After clearPendingRequests, AcceptResponse returns false even for previously active id2.
		cell.clearPendingRequests()
		if cell.AcceptResponse(Mail{RequestID: id2}) {
			t.Fatalf("AcceptResponse(id2) after clearPendingRequests = true, want false")
		}
	})
}

func TestActorCell_UnregisterPendingRequest_StateMachine(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var zeroCell ActorCell
		if zeroCell.UnregisterPendingRequest(uuid.NewV7()) {
			t.Fatalf("UnregisterPendingRequest on zero-value cell = true, want false")
		}

		cell, _, cancel := newTestCell("worker:unreg", 4, &recordingActor{})
		defer cancel()

		// Unknown ID -> false.
		if cell.UnregisterPendingRequest(uuid.NewV7()) {
			t.Fatalf("UnregisterPendingRequest(unknown) = true, want false")
		}

		// Active request -> true, removes from map, cancels ctx, second call -> false.
		activeID := uuid.NewV7()
		activeCtx, err := cell.RegisterPendingRequest(context.Background(), time.Second, activeID)
		if err != nil {
			t.Fatalf("register activeID: %v", err)
		}
		if !cell.UnregisterPendingRequest(activeID) {
			t.Fatalf("UnregisterPendingRequest(active) = false, want true")
		}
		if !errors.Is(activeCtx.Err(), context.Canceled) {
			t.Fatalf("activeCtx.Err() after unregister = %v, want context.Canceled", activeCtx.Err())
		}
		if cell.UnregisterPendingRequest(activeID) {
			t.Fatalf("second UnregisterPendingRequest(active) = true, want false")
		}
		if cell.AcceptResponse(Mail{RequestID: activeID}) {
			t.Fatalf("AcceptResponse after unregister = true, want false")
		}

		// Expired request -> true, removes from map, and preserves DeadlineExceeded error
		// (critical invariant relied upon by WatchRequestTimeout).
		expID := uuid.NewV7()
		expCtx, err := cell.RegisterPendingRequest(context.Background(), 15*time.Millisecond, expID)
		if err != nil {
			t.Fatalf("register expID: %v", err)
		}
		time.Sleep(15 * time.Millisecond)
		synctest.Wait()

		if !cell.UnregisterPendingRequest(expID) {
			t.Fatalf("UnregisterPendingRequest(expired) = false, want true")
		}
		if !errors.Is(expCtx.Err(), context.DeadlineExceeded) {
			t.Fatalf("expCtx.Err() after unregister = %v, want DeadlineExceeded preserved", expCtx.Err())
		}
		if cell.UnregisterPendingRequest(expID) {
			t.Fatalf("second UnregisterPendingRequest(expired) = true, want false")
		}

		// After clearPendingRequests -> false.
		remID := uuid.NewV7()
		if _, err := cell.RegisterPendingRequest(context.Background(), time.Second, remID); err != nil {
			t.Fatalf("register remID: %v", err)
		}
		cell.clearPendingRequests()
		if cell.UnregisterPendingRequest(remID) {
			t.Fatalf("UnregisterPendingRequest after clear = true, want false")
		}
	})
}

func TestActorCell_ClearPendingRequests_Idempotency(t *testing.T) {
	t.Parallel()

	cell, _, cancel := newTestCell("worker:clear", 4, &recordingActor{})
	defer cancel()

	const n = 50
	ctxs := make([]context.Context, n)
	for i := range n {
		reqCtx, err := cell.RegisterPendingRequest(context.Background(), time.Minute, uuid.NewV7())
		if err != nil {
			t.Fatalf("register[%d]: %v", i, err)
		}
		ctxs[i] = reqCtx
	}

	cell.clearPendingRequests()
	// Calling a second time must be a safe no-op.
	cell.clearPendingRequests()

	for i, c := range ctxs {
		if !errors.Is(c.Err(), context.Canceled) {
			t.Fatalf("ctx[%d].Err() = %v, want context.Canceled", i, c.Err())
		}
	}

	cell.PendingMutex.Lock()
	closed := cell.pendingClosed
	pendingMap := cell.PendingRequests
	cell.PendingMutex.Unlock()

	if !closed || pendingMap != nil {
		t.Fatalf("post-clear state: pendingClosed=%v PendingRequests=%v, want true/nil", closed, pendingMap)
	}
}

// =============================================================================
// 4. WatchRequestTimeout: Exact Deadline, Cancel, Races, Fault Injection
// =============================================================================

func TestActorCell_WatchRequestTimeout_ExactDeadlineAndDelivery(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		actor := &recordingActor{}
		cell, ctx, cancel := newTestCell("worker:watch_dl", 4, actor)
		defer cancel()

		runDone := make(chan struct{})
		go func() {
			defer close(runDone)
			cell.Run(ctx)
		}()

		const timeout = 100 * time.Millisecond
		reqID := uuid.NewV7()
		reqCtx, err := cell.RegisterPendingRequest(context.Background(), timeout, reqID)
		if err != nil {
			t.Fatalf("RegisterPendingRequest: %v", err)
		}
		cell.WatchRequestTimeout(reqCtx, reqID)

		// 1ns before timeout: nothing delivered, entry still present.
		time.Sleep(timeout - time.Nanosecond)
		synctest.Wait()
		if got := len(actor.snapshot()); got != 0 {
			t.Fatalf("before deadline: delivered %d mails, want 0", got)
		}
		cell.PendingMutex.Lock()
		_, stillPending := cell.PendingRequests[reqID]
		cell.PendingMutex.Unlock()
		if !stillPending {
			t.Fatalf("before deadline: request was removed prematurely")
		}

		// At exact deadline: MailTimeout delivered to actor and removed from PendingRequests.
		time.Sleep(time.Nanosecond)
		synctest.Wait()

		cell.PendingMutex.Lock()
		_, stillPending = cell.PendingRequests[reqID]
		cell.PendingMutex.Unlock()
		if stillPending {
			t.Fatalf("after deadline: request remained in PendingRequests")
		}

		calls := actor.snapshot()
		if len(calls) != 1 {
			t.Fatalf("after deadline: delivered %d calls, want 1", len(calls))
		}
		tr, ok := calls[0].msg.(*TimeoutResponse)
		if !ok {
			t.Fatalf("delivered message type = %T, want *TimeoutResponse", calls[0].msg)
		}
		if tr.RequestID != reqID {
			t.Fatalf("TimeoutResponse.RequestID = %v, want %v", tr.RequestID, reqID)
		}
		if calls[0].apiSnapshot.Sender != cell.AID ||
			calls[0].apiSnapshot.Self != cell.AID ||
			calls[0].apiSnapshot.RequestID != reqID ||
			calls[0].apiSnapshot.RequestCtx != nil ||
			calls[0].apiSnapshot.replyTo != nil {
			t.Fatalf("TimeoutResponse API mismatch: %+v", calls[0].apiSnapshot)
		}

		cell.stopSelf(context.Background(), true)
		<-runDone
	})
}

func TestActorCell_WatchRequestTimeout_SuppressedWhenResolvedOrCanceled(t *testing.T) {
	t.Parallel()

	t.Run("parent_cancel_unregisters_without_timeout_mail", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			cell, _, cancel := newTestCell("worker:watch_cancel", 4, &recordingActor{})
			defer cancel()
			defer cell.clearPendingRequests()

			parentCtx, parentCancel := context.WithCancel(context.Background())
			reqID := uuid.NewV7()
			reqCtx, err := cell.RegisterPendingRequest(parentCtx, 100*time.Millisecond, reqID)
			if err != nil {
				t.Fatalf("RegisterPendingRequest: %v", err)
			}
			cell.WatchRequestTimeout(reqCtx, reqID)

			parentCancel()
			synctest.Wait()

			// Even after advancing past original timeout, no MailTimeout may appear.
			time.Sleep(200 * time.Millisecond)
			synctest.Wait()

			if got := len(cell.Mailbox.Mails); got != 0 {
				t.Fatalf("expected 0 mails on parent cancel, got %d", got)
			}
			cell.PendingMutex.Lock()
			n := len(cell.PendingRequests)
			cell.PendingMutex.Unlock()
			if n != 0 {
				t.Fatalf("PendingRequests not cleaned up on parent cancel: len=%d", n)
			}
		})
	})

	t.Run("accept_response_before_timeout_suppresses_timeout_mail", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			cell, _, cancel := newTestCell("worker:watch_accept", 4, &recordingActor{})
			defer cancel()
			defer cell.clearPendingRequests()

			reqID := uuid.NewV7()
			reqCtx, err := cell.RegisterPendingRequest(context.Background(), 100*time.Millisecond, reqID)
			if err != nil {
				t.Fatalf("RegisterPendingRequest: %v", err)
			}
			cell.WatchRequestTimeout(reqCtx, reqID)

			time.Sleep(50 * time.Millisecond)
			if !cell.AcceptResponse(Mail{RequestID: reqID}) {
				t.Fatalf("AcceptResponse = false, want true")
			}

			time.Sleep(100 * time.Millisecond)
			synctest.Wait()

			if got := len(cell.Mailbox.Mails); got != 0 {
				t.Fatalf("expected 0 timeout mails after AcceptResponse, got %d", got)
			}
		})
	})

	t.Run("unregister_before_timeout_suppresses_timeout_mail", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			cell, _, cancel := newTestCell("worker:watch_unreg", 4, &recordingActor{})
			defer cancel()
			defer cell.clearPendingRequests()

			reqID := uuid.NewV7()
			reqCtx, err := cell.RegisterPendingRequest(context.Background(), 100*time.Millisecond, reqID)
			if err != nil {
				t.Fatalf("RegisterPendingRequest: %v", err)
			}
			cell.WatchRequestTimeout(reqCtx, reqID)

			if !cell.UnregisterPendingRequest(reqID) {
				t.Fatalf("UnregisterPendingRequest = false, want true")
			}

			time.Sleep(200 * time.Millisecond)
			synctest.Wait()

			if got := len(cell.Mailbox.Mails); got != 0 {
				t.Fatalf("expected 0 timeout mails after UnregisterPendingRequest, got %d", got)
			}
		})
	})

	t.Run("already_expired_ctx_delivers_timeout_mail_immediately", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			cell, _, cancel := newTestCell("worker:already_exp", 4, &recordingActor{})
			defer cancel()
			defer cell.clearPendingRequests()

			reqID := uuid.NewV7()
			reqCtx, err := cell.RegisterPendingRequest(context.Background(), 10*time.Millisecond, reqID)
			if err != nil {
				t.Fatalf("RegisterPendingRequest: %v", err)
			}

			// Expire BEFORE WatchRequestTimeout is called.
			time.Sleep(10 * time.Millisecond)
			synctest.Wait()

			cell.WatchRequestTimeout(reqCtx, reqID)
			synctest.Wait()

			if got := len(cell.Mailbox.Mails); got != 1 {
				t.Fatalf("expected 1 MailTimeout for pre-expired ctx, got %d", got)
			}
			m := <-cell.Mailbox.Mails
			if m.Type != MailTimeout || m.From != cell.AID || m.To != cell.AID || m.RequestID != reqID {
				t.Fatalf("unexpected MailTimeout: %+v", m)
			}
			if tr, ok := m.Message.(*TimeoutResponse); !ok || tr.RequestID != reqID {
				t.Fatalf("unexpected MailTimeout message: %T %+v", m.Message, m.Message)
			}
		})
	})

	t.Run("duplicate_WatchRequestTimeout_sends_exactly_one_timeout_mail", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			cell, _, cancel := newTestCell("worker:dup_watch", 4, &recordingActor{})
			defer cancel()
			defer cell.clearPendingRequests()

			reqID := uuid.NewV7()
			reqCtx, err := cell.RegisterPendingRequest(context.Background(), 30*time.Millisecond, reqID)
			if err != nil {
				t.Fatalf("RegisterPendingRequest: %v", err)
			}

			// Register multiple watchers for the same pending request.
			cell.WatchRequestTimeout(reqCtx, reqID)
			cell.WatchRequestTimeout(reqCtx, reqID)
			cell.WatchRequestTimeout(reqCtx, reqID)

			time.Sleep(30 * time.Millisecond)
			synctest.Wait()

			if got := len(cell.Mailbox.Mails); got != 1 {
				t.Fatalf("expected exactly 1 MailTimeout across 3 watchers, got %d", got)
			}
			m := <-cell.Mailbox.Mails
			if m.Type != MailTimeout || m.RequestID != reqID {
				t.Fatalf("unexpected mail: %+v", m)
			}
		})
	})

	t.Run("already_canceled_ctx_unregisters_without_timeout_mail", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			cell, _, cancel := newTestCell("worker:already_can", 4, &recordingActor{})
			defer cancel()
			defer cell.clearPendingRequests()

			pCtx, pCancel := context.WithCancel(context.Background())
			pCancel()

			reqID := uuid.NewV7()
			reqCtx, err := cell.RegisterPendingRequest(pCtx, time.Second, reqID)
			if err != nil {
				t.Fatalf("RegisterPendingRequest: %v", err)
			}

			cell.WatchRequestTimeout(reqCtx, reqID)
			synctest.Wait()

			if got := len(cell.Mailbox.Mails); got != 0 {
				t.Fatalf("expected 0 mails for pre-canceled ctx, got %d", got)
			}
			cell.PendingMutex.Lock()
			n := len(cell.PendingRequests)
			cell.PendingMutex.Unlock()
			if n != 0 {
				t.Fatalf("PendingRequests not cleaned up for pre-canceled ctx: len=%d", n)
			}
		})
	})
}

// TestActorCell_WatchRequestTimeout_InterleavingAcceptBeforeAfterFunc deterministically
// reproduces the subtle race where a request's deadline expires, AcceptResponse acquires
// PendingMutex BEFORE WatchRequestTimeout's AfterFunc callback, rejects the late response,
// and leaves the map entry intact so WatchRequestTimeout still delivers MailTimeout.
// Without that handoff, the actor would receive neither a response nor a timeout.
func TestActorCell_WatchRequestTimeout_InterleavingAcceptBeforeAfterFunc(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		cell, _, cancel := newTestCell("worker:handoff", 4, &recordingActor{})
		defer cancel()
		defer cell.clearPendingRequests()

		reqID := uuid.NewV7()
		reqCtx, err := cell.RegisterPendingRequest(context.Background(), 25*time.Millisecond, reqID)
		if err != nil {
			t.Fatalf("RegisterPendingRequest: %v", err)
		}

		// Deadline elapses before AfterFunc executes.
		time.Sleep(25 * time.Millisecond)
		synctest.Wait()

		// AcceptResponse runs first and must reject the late response WITHOUT deleting the entry.
		if cell.AcceptResponse(Mail{Type: MailResponse, RequestID: reqID}) {
			t.Fatalf("AcceptResponse on expired request = true, want false")
		}

		// Now AfterFunc executes and MUST still claim the entry and enqueue MailTimeout.
		cell.WatchRequestTimeout(reqCtx, reqID)
		synctest.Wait()

		if got := len(cell.Mailbox.Mails); got != 1 {
			t.Fatalf("expected MailTimeout to still be delivered after rejected AcceptResponse; got %d mails", got)
		}
		m := <-cell.Mailbox.Mails
		if m.Type != MailTimeout || m.RequestID != reqID {
			t.Fatalf("unexpected mail: %+v", m)
		}
		cell.PendingMutex.Lock()
		n := len(cell.PendingRequests)
		cell.PendingMutex.Unlock()
		if n != 0 {
			t.Fatalf("PendingRequests should be empty after timeout handoff; len=%d", n)
		}
	})
}

func TestActorCell_WatchRequestTimeout_FaultInjection(t *testing.T) {
	t.Parallel()

	t.Run("full_mailbox_unregisters_cleanly_without_blocking", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			cell, _, cancel := newTestCell("worker:full_to", 1, &recordingActor{})
			defer cancel()
			defer cell.clearPendingRequests()

			sentinel := Mail{From: "filler", Message: testMsg{ID: 777}}
			if err := cell.Send(sentinel); err != nil {
				t.Fatalf("filler Send: %v", err)
			}

			reqID := uuid.NewV7()
			reqCtx, err := cell.RegisterPendingRequest(context.Background(), 20*time.Millisecond, reqID)
			if err != nil {
				t.Fatalf("RegisterPendingRequest: %v", err)
			}
			cell.WatchRequestTimeout(reqCtx, reqID)

			time.Sleep(20 * time.Millisecond)
			synctest.Wait()

			cell.PendingMutex.Lock()
			n := len(cell.PendingRequests)
			cell.PendingMutex.Unlock()
			if n != 0 {
				t.Fatalf("PendingRequests still contains timed-out entry after full mailbox: len=%d", n)
			}
			if got := len(cell.Mailbox.Mails); got != 1 {
				t.Fatalf("mailbox length = %d, want 1", got)
			}
			if m := <-cell.Mailbox.Mails; m != sentinel {
				t.Fatalf("existing mail corrupted: got %+v, want %+v", m, sentinel)
			}
		})
	})

	t.Run("timeout_firing_after_graceful_stop_does_not_panic_on_closed_mailbox", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			cell, _, cancel := newTestCell("worker:stop_to", 2, &recordingActor{})
			defer cancel()
			defer cell.clearPendingRequests()

			reqID := uuid.NewV7()
			reqCtx, err := cell.RegisterPendingRequest(context.Background(), 20*time.Millisecond, reqID)
			if err != nil {
				t.Fatalf("RegisterPendingRequest: %v", err)
			}
			cell.WatchRequestTimeout(reqCtx, reqID)

			// Close mailbox via graceful stop before timeout fires (simulates timeout
			// firing while Run is still draining and hasn't called clearPendingRequests yet).
			cell.stopSelf(context.Background(), true)

			time.Sleep(20 * time.Millisecond)
			synctest.Wait()

			cell.PendingMutex.Lock()
			n := len(cell.PendingRequests)
			cell.PendingMutex.Unlock()
			if n != 0 {
				t.Fatalf("PendingRequests not cleaned up on timeout during graceful stop: len=%d", n)
			}
		})
	})

	t.Run("clearPendingRequests_before_timeout_suppresses_timeout_mail", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			cell, _, cancel := newTestCell("worker:clear_to", 2, &recordingActor{})
			defer cancel()

			reqID := uuid.NewV7()
			reqCtx, err := cell.RegisterPendingRequest(context.Background(), 20*time.Millisecond, reqID)
			if err != nil {
				t.Fatalf("RegisterPendingRequest: %v", err)
			}
			cell.WatchRequestTimeout(reqCtx, reqID)

			cell.clearPendingRequests()
			time.Sleep(50 * time.Millisecond)
			synctest.Wait()

			if got := len(cell.Mailbox.Mails); got != 0 {
				t.Fatalf("expected 0 mails after clearPendingRequests, got %d", got)
			}
		})
	})
}

// =============================================================================
// 5. stopSelf: Full State Transition Matrix & Idempotency
// =============================================================================

func TestActorCell_StopSelf_StateTransitionMatrix(t *testing.T) {
	t.Parallel()

	isClosed := func(ch chan Mail) bool {
		select {
		case _, ok := <-ch:
			return !ok
		default:
			return false
		}
	}

	cases := []struct {
		name           string
		steps          []bool // true = graceful, false = force
		wantMailClosed bool
		wantCanceled   bool
		useCanceledCtx bool
	}{
		{
			name:           "graceful_only",
			steps:          []bool{true},
			wantMailClosed: true,
			wantCanceled:   false,
		},
		{
			name:           "double_graceful_idempotent_no_double_close_panic",
			steps:          []bool{true, true, true},
			wantMailClosed: true,
			wantCanceled:   false,
		},
		{
			name:           "graceful_then_force_escalates_to_cancel",
			steps:          []bool{true, false},
			wantMailClosed: true,
			wantCanceled:   true,
		},
		{
			name:           "graceful_force_graceful_force_idempotent",
			steps:          []bool{true, false, true, false},
			wantMailClosed: true,
			wantCanceled:   true,
		},
		{
			name:           "force_only_cancels_without_closing_mailbox",
			steps:          []bool{false},
			wantMailClosed: false,
			wantCanceled:   true,
		},
		{
			name:           "double_force_idempotent",
			steps:          []bool{false, false},
			wantMailClosed: false,
			wantCanceled:   true,
		},
		{
			name:           "force_then_graceful_does_not_close_mailbox",
			steps:          []bool{false, true},
			wantMailClosed: false,
			wantCanceled:   true,
		},
		{
			name:           "canceled_caller_ctx_still_stops_gracefully",
			steps:          []bool{true},
			wantMailClosed: true,
			wantCanceled:   false,
			useCanceledCtx: true,
		},
		{
			name:           "canceled_caller_ctx_still_stops_forcibly",
			steps:          []bool{false},
			wantMailClosed: false,
			wantCanceled:   true,
			useCanceledCtx: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cell, actorCtx, cancel := newTestCell("worker:stop_matrix", 4, &recordingActor{})
			defer cancel()

			callCtx := context.Background()
			if tc.useCanceledCtx {
				var cCancel context.CancelFunc
				callCtx, cCancel = context.WithCancel(context.Background())
				cCancel()
			}

			for _, graceful := range tc.steps {
				cell.stopSelf(callCtx, graceful)
			}

			cell.AcceptMails.Lock()
			stopping := cell.Stopping
			cell.AcceptMails.Unlock()

			if !stopping {
				t.Fatalf("Stopping = false, want true")
			}
			if gotClosed := isClosed(cell.Mailbox.Mails); gotClosed != tc.wantMailClosed {
				t.Fatalf("mailbox closed = %v, want %v", gotClosed, tc.wantMailClosed)
			}
			if gotCanceled := (actorCtx.Err() != nil); gotCanceled != tc.wantCanceled {
				t.Fatalf("actorCtx canceled = %v (err=%v), want %v", gotCanceled, actorCtx.Err(), tc.wantCanceled)
			}
			if err := cell.Send(Mail{Message: testMsg{ID: 1}}); !errors.Is(err, MAIL_NOT_SENDED) {
				t.Fatalf("Send after stopSelf = %v, want %v", err, MAIL_NOT_SENDED)
			}
		})
	}
}

// =============================================================================
// 6. Concurrency & Race Torture (Real OS Threads under -race)
// =============================================================================

func TestActorCell_Race_ConcurrentSendAndGracefulStop_NoLostMessages(t *testing.T) {
	t.Parallel()

	const (
		producers      = 16
		msgsPerWorker  = 300
		mailboxCap     = 64
	)

	var deliveredCount atomic.Int64
	var receivedMu sync.Mutex
	received := make(map[int]int, producers*msgsPerWorker)

	actor := &recordingActor{
		hook: func(_ *ActorAPI, msg ActorMessage) {
			m := msg.(testMsg)
			deliveredCount.Add(1)
			receivedMu.Lock()
			received[m.ID]++
			receivedMu.Unlock()
		},
	}

	cell, ctx, cancel := newTestCell("worker:race_graceful", mailboxCap, actor)
	defer cancel()

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		cell.Run(ctx)
	}()

	start := make(chan struct{})
	var acceptedMu sync.Mutex
	accepted := make(map[int]struct{}, producers*msgsPerWorker)

	var prodWG sync.WaitGroup
	for p := range producers {
		prodWG.Add(1)
		go func(worker int) {
			defer prodWG.Done()
			<-start
			for i := range msgsPerWorker {
				id := worker*msgsPerWorker + i
				err := cell.Send(Mail{
					From:    AID(fmt.Sprintf("p:%d", worker)),
					To:      cell.AID,
					Type:    Send,
					Message: testMsg{ID: id},
				})
				switch {
				case err == nil:
					acceptedMu.Lock()
					accepted[id] = struct{}{}
					acceptedMu.Unlock()
				case errors.Is(err, MAILBOX_IS_FULL), errors.Is(err, MAIL_NOT_SENDED):
					// Valid non-blocking outcomes.
				default:
					t.Errorf("unexpected Send error: %v", err)
				}
			}
		}(p)
	}

	// Concurrent stoppers racing with producers using graceful stop.
	var stopWG sync.WaitGroup
	for range 4 {
		stopWG.Add(1)
		go func() {
			defer stopWG.Done()
			<-start
			runtime.Gosched()
			cell.stopSelf(context.Background(), true)
		}()
	}

	close(start)
	prodWG.Wait()
	stopWG.Wait()
	<-runDone

	// Strict graceful-stop invariant: EVERY accepted Send MUST be delivered exactly once.
	receivedMu.Lock()
	defer receivedMu.Unlock()

	if len(received) != len(accepted) {
		t.Fatalf("delivered unique count = %d, accepted count = %d (lost or extra messages)", len(received), len(accepted))
	}
	for id := range accepted {
		if c := received[id]; c != 1 {
			t.Fatalf("accepted message ID %d delivered %d times, want 1", id, c)
		}
	}
	if int(deliveredCount.Load()) != len(accepted) {
		t.Fatalf("total delivered = %d, want %d", deliveredCount.Load(), len(accepted))
	}
}

func TestActorCell_Race_ConcurrentSendAndMixedStops(t *testing.T) {
	t.Parallel()

	for round := range 10 {
		actor := &recordingActor{}
		cell, ctx, cancel := newTestCell("worker:race_mixed", 32, actor)

		runDone := make(chan struct{})
		go func() {
			defer close(runDone)
			cell.Run(ctx)
		}()

		start := make(chan struct{})
		var wg sync.WaitGroup

		for p := range 8 {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				<-start
				for i := range 200 {
					err := cell.Send(Mail{Message: testMsg{ID: worker*1000 + i}})
					if err != nil && !errors.Is(err, MAILBOX_IS_FULL) && !errors.Is(err, MAIL_NOT_SENDED) {
						t.Errorf("round %d: unexpected error: %v", round, err)
					}
				}
			}(p)
		}

		// Mix graceful and force stopSelf concurrently.
		for s := range 8 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				cell.stopSelf(context.Background(), idx%2 == 0)
			}(s)
		}

		close(start)
		wg.Wait()
		<-runDone
		cancel()

		if err := cell.Send(Mail{Message: testMsg{ID: -1}}); !errors.Is(err, MAIL_NOT_SENDED) {
			t.Fatalf("round %d: Send after stop = %v, want %v", round, err, MAIL_NOT_SENDED)
		}
	}
}

func TestActorCell_Race_PendingRequestsContention(t *testing.T) {
	t.Parallel()

	cell, _, cancel := newTestCell("worker:race_pending", 256, &recordingActor{})
	defer cancel()

	const numReqs = 100
	ids := make([]uuid.UUID, numReqs)
	for i := range numReqs {
		ids[i] = uuid.NewV7()
		reqCtx, err := cell.RegisterPendingRequest(context.Background(), 5*time.Second, ids[i])
		if err != nil {
			t.Fatalf("RegisterPendingRequest[%d]: %v", i, err)
		}
		cell.WatchRequestTimeout(reqCtx, ids[i])
	}

	// Race 4 AcceptResponse goroutines + 4 UnregisterPendingRequest goroutines per RequestID.
	// Invariant: across ALL contenders, each RequestID is claimed at most once (exactly once before clear).
	wins := make([]atomic.Int32, numReqs)
	start := make(chan struct{})
	var wg sync.WaitGroup

	for g := range 8 {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()
			<-start
			for i, id := range ids {
				var ok bool
				if goroutineID%2 == 0 {
					ok = cell.AcceptResponse(Mail{Type: MailResponse, RequestID: id})
				} else {
					ok = cell.UnregisterPendingRequest(id)
				}
				if ok {
					wins[i].Add(1)
				}
			}
		}(g)
	}

	close(start)
	wg.Wait()

	for i := range numReqs {
		if w := wins[i].Load(); w != 1 {
			t.Fatalf("RequestID[%d] won %d times across concurrent Accept/Unregister, want exactly 1", i, w)
		}
	}

	// Now race RegisterPendingRequest against clearPendingRequests.
	clearStart := make(chan struct{})
	var regWG sync.WaitGroup
	var succeededAfterClear atomic.Int64
	var closedFlag atomic.Bool

	for range 8 {
		regWG.Add(1)
		go func() {
			defer regWG.Done()
			<-clearStart
			for range 100 {
				wasClosed := closedFlag.Load()
				id := uuid.NewV7()
				reqCtx, err := cell.RegisterPendingRequest(context.Background(), time.Second, id)
				if err != nil {
					if !errors.Is(err, context.Canceled) {
						t.Errorf("unexpected RegisterPendingRequest error: %v", err)
					}
					continue
				}
				if wasClosed {
					succeededAfterClear.Add(1)
				}
				cell.WatchRequestTimeout(reqCtx, id)
			}
		}()
	}

	regWG.Add(1)
	go func() {
		defer regWG.Done()
		<-clearStart
		runtime.Gosched()
		cell.clearPendingRequests()
		closedFlag.Store(true)
	}()

	close(clearStart)
	regWG.Wait()

	if n := succeededAfterClear.Load(); n != 0 {
		t.Fatalf("%d registrations succeeded after clearPendingRequests completed", n)
	}
}

func TestActorCell_Race_ExactlyOneOfResponseOrTimeout(t *testing.T) {
	t.Parallel()

	const numReqs = 120

	var mu sync.Mutex
	responses := make(map[uuid.UUID]int, numReqs)
	timeouts := make(map[uuid.UUID]int, numReqs)
	resolved := make(chan uuid.UUID, numReqs*2)

	actor := &recordingActor{
		hook: func(api *ActorAPI, msg ActorMessage) {
			mu.Lock()
			switch m := msg.(type) {
			case *TimeoutResponse:
				timeouts[m.RequestID]++
				resolved <- m.RequestID
			case testMsg:
				responses[api.RequestID]++
				resolved <- api.RequestID
			}
			mu.Unlock()
		},
	}

	// Generous mailbox capacity ensures neither response nor timeout is dropped due to MAILBOX_IS_FULL.
	cell, ctx, cancel := newTestCell("worker:race_exact1", numReqs*4, actor)
	defer cancel()

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		cell.Run(ctx)
	}()

	ids := make([]uuid.UUID, numReqs)
	var sendWG sync.WaitGroup

	for i := range numReqs {
		id := uuid.NewV7()
		ids[i] = id
		timeout := time.Duration(1+(i%3)) * time.Millisecond

		reqCtx, err := cell.RegisterPendingRequest(context.Background(), timeout, id)
		if err != nil {
			t.Fatalf("RegisterPendingRequest[%d]: %v", i, err)
		}
		cell.WatchRequestTimeout(reqCtx, id)

		// Race a MailResponse right around the request's timeout boundary.
		sendWG.Add(1)
		go func(reqID uuid.UUID, delay time.Duration) {
			defer sendWG.Done()
			timer := time.NewTimer(delay)
			defer timer.Stop()
			<-timer.C
			_ = cell.Send(Mail{
				From:      "responder",
				To:        cell.AID,
				Type:      MailResponse,
				RequestID: reqID,
				Message:   testMsg{ID: 1},
			})
		}(id, timeout)
	}

	// Wait until every request has been resolved once (either response or timeout).
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for count := 0; count < numReqs; {
		select {
		case <-resolved:
			count++
		case <-deadline.C:
			t.Fatalf("timed out waiting for resolutions: got %d/%d", count, numReqs)
		}
	}

	sendWG.Wait()
	cell.stopSelf(context.Background(), true)
	<-runDone

	mu.Lock()
	defer mu.Unlock()

	for i, id := range ids {
		r := responses[id]
		to := timeouts[id]
		if r+to != 1 {
			t.Fatalf("req[%d] (%v): responses=%d timeouts=%d, want responses+timeouts == 1", i, id, r, to)
		}
	}
}

func TestActorCell_Race_ConcurrentStopSelf(t *testing.T) {
	t.Parallel()

	for range 50 {
		cell, actorCtx, cancel := newTestCell("worker:race_stop", 4, &recordingActor{})

		const goroutines = 32
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range goroutines {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				cell.stopSelf(context.Background(), id%2 == 0)
			}(i)
		}

		close(start)
		wg.Wait()

		if actorCtx.Err() == nil {
			t.Fatalf("expected actorCtx to be canceled when force stoppers participated")
		}
		cancel()
	}
}

// =============================================================================
// 7. Resource & Goroutine Leak Checks
// =============================================================================

func TestActorCell_NoGoroutineLeak_LifecycleCycles(t *testing.T) {
	// Not parallel: measures process-wide runtime.NumGoroutine() delta cleanly.
	runCycle := func(force bool) {
		actor := &recordingActor{}
		cell, ctx, cancel := newTestCell("worker:leak", 32, actor)

		runDone := make(chan struct{})
		go func() {
			defer close(runDone)
			cell.Run(ctx)
		}()

		// 1. Request that gets a response.
		idResp := uuid.NewV7()
		ctxResp, err := cell.RegisterPendingRequest(context.Background(), time.Second, idResp)
		if err != nil {
			t.Fatalf("register resp: %v", err)
		}
		cell.WatchRequestTimeout(ctxResp, idResp)
		_ = cell.Send(Mail{Type: MailResponse, RequestID: idResp, Message: testMsg{ID: 1}})

		// 2. Request that expires via timeout.
		idTimeout := uuid.NewV7()
		ctxTimeout, err := cell.RegisterPendingRequest(context.Background(), time.Millisecond, idTimeout)
		if err != nil {
			t.Fatalf("register timeout: %v", err)
		}
		cell.WatchRequestTimeout(ctxTimeout, idTimeout)

		// 3. Request left pending until Run exits (cleaned up by clearPendingRequests).
		idPending := uuid.NewV7()
		ctxPending, err := cell.RegisterPendingRequest(context.Background(), time.Minute, idPending)
		if err != nil {
			t.Fatalf("register pending: %v", err)
		}
		cell.WatchRequestTimeout(ctxPending, idPending)

		// Wait for the short timeout request to fire before stopping.
		<-ctxTimeout.Done()

		cell.stopSelf(context.Background(), !force)
		<-runDone
		cancel()
	}

	// Warmup to stabilize runtime background goroutines.
	for i := range 5 {
		runCycle(i%2 == 0)
	}
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	before := runtime.NumGoroutine()

	const cycles = 60
	for i := range cycles {
		runCycle(i%2 == 0)
	}

	// Give AfterFunc goroutines a brief moment to finish unwinding.
	deadline := time.Now().Add(2 * time.Second)
	for {
		runtime.GC()
		after := runtime.NumGoroutine()
		if after <= before+4 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak suspected after %d lifecycle cycles: before=%d after=%d", cycles, before, after)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// =============================================================================
// 8. Fuzzing: Randomized State Machine with Deterministic Virtual Time
// =============================================================================

func FuzzActorCellStateMachine(f *testing.F) {
	// Seed corpus targeting known tricky transition sequences:
	// - graceful drain + force escalation
	// - register -> watch -> sleep past deadline -> accept response
	// - register -> accept -> duplicate response -> sleep past deadline
	// - fill mailbox -> timeout -> drain -> graceful stop
	// - register -> unregister -> respond -> clear
	f.Add([]byte{0, 0, 0, 0, 7})
	f.Add([]byte{1, 2, 6, 3, 7})
	f.Add([]byte{1, 2, 3, 3, 6, 7})
	f.Add([]byte{1, 2, 4, 3, 6, 8})
	f.Add([]byte{0, 0, 0, 0, 1, 2, 6, 7, 8})
	f.Add([]byte{7, 7, 0, 1, 8, 7, 0})
	f.Add([]byte{8, 7, 0, 1, 3, 4})
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, ops []byte) {
		if len(ops) > 64 {
			ops = ops[:64]
		}

		synctest.Test(t, func(t *testing.T) {
			var (
				mu             sync.Mutex
				deliveredSends []int
				respCounts     = make(map[uuid.UUID]int)
				timeoutCounts  = make(map[uuid.UUID]int)
				deliveredReqs  = make(map[int]bool)
			)

			actor := &recordingActor{
				hook: func(api *ActorAPI, msg ActorMessage) {
					mu.Lock()
					defer mu.Unlock()

					switch m := msg.(type) {
					case *TimeoutResponse:
						timeoutCounts[m.RequestID]++
					case testMsg:
						switch m.Body {
						case "send":
							deliveredSends = append(deliveredSends, m.ID)
						case "resp":
							respCounts[api.RequestID]++
						case "req":
							deliveredReqs[m.ID] = true
						}
					}
				},
			}

			cell, ctx, cancel := newTestCell("worker:fuzz", 4, actor)
			defer cancel()

			runDone := make(chan struct{})
			go func() {
				defer close(runDone)
				cell.Run(ctx)
			}()

			type trackedReq struct {
				id     uuid.UUID
				ctx    context.Context
				cancel context.CancelFunc
			}

			var (
				acceptedSends   []int
				registeredReqs  []trackedReq
				expiredReqIDs   = make(map[int]bool)
				nextSeq         uint64
				stopped         bool
				forceStopped    bool
			)

			for idx, raw := range ops {
				op := raw % 10
				switch op {
				case 0: // Send regular mail
					nextSeq++
					id := int(nextSeq)
					err := cell.Send(Mail{
						From:    "fuzz:sender",
						To:      cell.AID,
						Type:    Send,
						Message: testMsg{ID: id, Body: "send"},
					})
					if stopped {
						if !errors.Is(err, MAIL_NOT_SENDED) {
							t.Fatalf("op[%d]: Send after stop returned %v, want %v", idx, err, MAIL_NOT_SENDED)
						}
					} else if err == nil {
						acceptedSends = append(acceptedSends, id)
					} else if !errors.Is(err, MAILBOX_IS_FULL) {
						t.Fatalf("op[%d]: unexpected Send error: %v", idx, err)
					}

				case 1: // RegisterPendingRequest (with varied timeout including <= 0)
					nextSeq++
					reqID := makeUUID(nextSeq)
					parentCtx, parentCancel := context.WithCancel(context.Background())

					var timeout time.Duration
					switch (raw / 10) % 4 {
					case 0:
						timeout = 0 // defaults to 5s
					case 1:
						timeout = -time.Millisecond // defaults to 5s
					case 2:
						timeout = 10 * time.Millisecond
					case 3:
						timeout = 50 * time.Millisecond
					}

					reqCtx, err := cell.RegisterPendingRequest(parentCtx, timeout, reqID)
					if err != nil {
						parentCancel()
						if !errors.Is(err, context.Canceled) {
							t.Fatalf("op[%d]: unexpected RegisterPendingRequest error: %v", idx, err)
						}
						continue
					}
					registeredReqs = append(registeredReqs, trackedReq{
						id:     reqID,
						ctx:    reqCtx,
						cancel: parentCancel,
					})

				case 2: // WatchRequestTimeout on a registered request
					if len(registeredReqs) == 0 {
						continue
					}
					tr := registeredReqs[int(raw)%len(registeredReqs)]
					cell.WatchRequestTimeout(tr.ctx, tr.id)

				case 3: // Send MailResponse for a registered (or unknown) request
					reqID := makeUUID(999999)
					if len(registeredReqs) > 0 {
						reqID = registeredReqs[int(raw)%len(registeredReqs)].id
					}
					err := cell.Send(Mail{
						From:      "fuzz:responder",
						To:        cell.AID,
						Type:      MailResponse,
						RequestID: reqID,
						Message:   testMsg{ID: idx, Body: "resp"},
					})
					if stopped && !errors.Is(err, MAIL_NOT_SENDED) {
						t.Fatalf("op[%d]: Send(MailResponse) after stop = %v, want %v", idx, err, MAIL_NOT_SENDED)
					}

				case 4: // UnregisterPendingRequest
					if len(registeredReqs) == 0 {
						continue
					}
					tr := registeredReqs[int(raw)%len(registeredReqs)]
					cell.UnregisterPendingRequest(tr.id)

				case 5: // Cancel parent context of a registered request
					if len(registeredReqs) == 0 {
						continue
					}
					tr := registeredReqs[int(raw)%len(registeredReqs)]
					tr.cancel()

				case 6: // Advance virtual clock deterministically
					step := time.Duration(1+int(raw/10)%6) * 10 * time.Millisecond
					time.Sleep(step)
					synctest.Wait()

				case 7: // Graceful stop
					cell.stopSelf(context.Background(), true)
					stopped = true
					synctest.Wait()

				case 8: // Force stop
					cell.stopSelf(context.Background(), false)
					stopped = true
					forceStopped = true
					synctest.Wait()

				case 9: // Send MailRequest with pre-canceled RequestCtx (must never be delivered)
					nextSeq++
					id := int(nextSeq)
					deadCtx, deadCancel := context.WithCancel(context.Background())
					deadCancel()
					err := cell.Send(Mail{
						From:       "fuzz:req",
						To:         cell.AID,
						Type:       MailRequest,
						RequestID:  makeUUID(nextSeq),
						RequestCtx: deadCtx,
						Message:    testMsg{ID: id, Body: "req"},
					})
					if err == nil {
						expiredReqIDs[id] = true
					}
				}
			}

			// Ensure the actor terminates cleanly inside the bubble.
			if !stopped {
				cell.stopSelf(context.Background(), true)
			}
			<-runDone

			// Clean up any parent contexts we created.
			for _, tr := range registeredReqs {
				tr.cancel()
			}
			synctest.Wait()

			// Invariant 1: Post-Run cleanup completed.
			cell.PendingMutex.Lock()
			closed := cell.pendingClosed
			pendingNil := cell.PendingRequests == nil
			cell.PendingMutex.Unlock()
			if !closed || !pendingNil {
				t.Fatalf("post-Run state invalid: pendingClosed=%v pendingNil=%v", closed, pendingNil)
			}
			if _, err := cell.RegisterPendingRequest(context.Background(), time.Second, uuid.NewV7()); !errors.Is(err, context.Canceled) {
				t.Fatalf("RegisterPendingRequest post-Run = %v, want context.Canceled", err)
			}
			for i, tr := range registeredReqs {
				if tr.ctx.Err() == nil {
					t.Fatalf("registeredReq[%d] still active after Run exited", i)
				}
			}

			mu.Lock()
			defer mu.Unlock()

			// Invariant 2: No pre-canceled MailRequest was ever delivered.
			for id := range expiredReqIDs {
				if deliveredReqs[id] {
					t.Fatalf("pre-canceled MailRequest ID=%d was delivered", id)
				}
			}

			// Invariant 3: Each RequestID gets at most 1 resolution total (never both response & timeout, never duplicates).
			for i, tr := range registeredReqs {
				r := respCounts[tr.id]
				to := timeoutCounts[tr.id]
				if r > 1 || to > 1 || r+to > 1 {
					t.Fatalf("req[%d] (%v): responses=%d timeouts=%d, violates at-most-once invariant", i, tr.id, r, to)
				}
			}

			// Invariant 4: If never force-stopped, every accepted Send was delivered in exact FIFO order.
			if !forceStopped {
				if len(deliveredSends) != len(acceptedSends) {
					t.Fatalf("graceful run lost/duplicated sends: delivered=%v accepted=%v", deliveredSends, acceptedSends)
				}
				for i := range acceptedSends {
					if deliveredSends[i] != acceptedSends[i] {
						t.Fatalf("FIFO violation at %d: delivered=%d want=%d", i, deliveredSends[i], acceptedSends[i])
					}
				}
			}
		})
	})
}
