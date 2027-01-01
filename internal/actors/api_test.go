package actors

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"
)

// newTestEngine constructs a fresh, isolated ActorEngine + ActorRegistry without mocks.
func newTestEngine() *ActorEngine {
	return &ActorEngine{
		ActorRegistry: &ActorRegistry{
			Actors: make(map[AID]*ActorCell),
			Groups: make(map[Kind]*ActorGroup),
		},
	}
}

// spawnActor spawns an actor through ActorEngine.Spawn and returns its registered ActorCell.
func spawnActor(
	t *testing.T,
	engine *ActorEngine,
	kind Kind,
	id ID,
	actor ActorI,
) *ActorCell {
	t.Helper()

	if err := engine.Spawn(context.Background(), kind, id, func() ActorI { return actor }); err != nil {
		t.Fatalf("engine.Spawn(%q, %q): %v", kind, id, err)
	}
	cell, err := engine.ActorRegistry.FindActor(context.Background(), SetAID(kind, id))
	if err != nil {
		t.Fatalf("FindActor(%q, %q): %v", kind, id, err)
	}
	return cell
}

// registerStaticCell registers a non-running ActorCell with a small mailbox directly in
// ActorRegistry so backpressure (MAILBOX_IS_FULL) and Stopping scenarios can be tested
// deterministically without filling a 10,000-slot default mailbox.
func registerStaticCell(
	t *testing.T,
	engine *ActorEngine,
	kind Kind,
	id ID,
	mailboxCap int,
) (*ActorCell, context.CancelFunc) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	cell := &ActorCell{
		Kind:  kind,
		Actor: &recordingActor{},
		Mailbox: Mailbox{
			Mails: make(chan Mail, mailboxCap),
		},
		PendingRequests: make(map[uuid.UUID]PendingRequest),
		Api: &ActorAPI{
			ActorEngine: engine,
			Ctx:         ctx,
		},
		cancel: cancel,
		Done:   make(chan struct{}),
	}
	cell.Api.ActorCell = cell

	if err := engine.ActorRegistry.Register(context.Background(), cell, id, nil); err != nil {
		cancel()
		t.Fatalf("Register(%q, %q): %v", kind, id, err)
	}
	return cell, cancel
}

func assertPendingEmpty(t *testing.T, cell *ActorCell) {
	t.Helper()
	cell.PendingMutex.Lock()
	n := len(cell.PendingRequests)
	cell.PendingMutex.Unlock()
	if n != 0 {
		t.Fatalf("caller PendingRequests leaked %d entries, want 0", n)
	}
}

// =============================================================================
// 1. Send: Contract, Self-Send, Metadata, Error Precedence & Fault Injection
// =============================================================================

func TestActorAPI_Send_ContractAndErrors(t *testing.T) {
	t.Parallel()

	t.Run("delivers_to_peer_self_nil_msg_and_unicode_aid", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()
			senderActor := &recordingActor{}
			targetActor := &recordingActor{}

			senderCell := spawnActor(t, engine, "отправитель", "α1", senderActor)
			targetCell := spawnActor(t, engine, "получатель", "β2", targetActor)

			// Peer send with payload.
			if err := senderCell.Api.Send(context.Background(), targetCell.AID, testMsg{ID: 1, Body: "ping"}); err != nil {
				t.Fatalf("Send to peer: %v", err)
			}
			// Peer send with nil ActorMessage.
			if err := senderCell.Api.Send(context.Background(), targetCell.AID, nil); err != nil {
				t.Fatalf("Send nil msg: %v", err)
			}
			// Self send.
			if err := senderCell.Api.Send(context.Background(), senderCell.AID, testMsg{ID: 2, Body: "self"}); err != nil {
				t.Fatalf("Send to self: %v", err)
			}

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}

			tCalls := targetActor.snapshot()
			if len(tCalls) != 2 {
				t.Fatalf("target received %d calls, want 2", len(tCalls))
			}
			if tCalls[0].msg != (testMsg{ID: 1, Body: "ping"}) ||
				tCalls[0].apiSnapshot.Sender != senderCell.AID ||
				tCalls[0].apiSnapshot.Self != targetCell.AID ||
				tCalls[0].apiSnapshot.RequestID != uuid.Nil() ||
				tCalls[0].apiSnapshot.RequestCtx != nil ||
				tCalls[0].apiSnapshot.replyTo != nil {
				t.Fatalf("target call[0] mismatch: msg=%+v api=%+v", tCalls[0].msg, tCalls[0].apiSnapshot)
			}
			if tCalls[1].msg != nil || tCalls[1].apiSnapshot.Sender != senderCell.AID {
				t.Fatalf("target call[1] mismatch: msg=%v sender=%q", tCalls[1].msg, tCalls[1].apiSnapshot.Sender)
			}

			sCalls := senderActor.snapshot()
			if len(sCalls) != 1 || sCalls[0].msg != (testMsg{ID: 2, Body: "self"}) || sCalls[0].apiSnapshot.Sender != senderCell.AID {
				t.Fatalf("self-send mismatch: %+v", sCalls)
			}
		})
	})

	t.Run("error_matrix_and_precedence", func(t *testing.T) {
		t.Parallel()

		cases := []struct {
			name    string
			setup   func(t *testing.T, engine *ActorEngine) (context.Context, AID, func())
			wantErr error
		}{
			{
				name: "canceled_ctx_takes_precedence_over_unknown_aid",
				setup: func(_ *testing.T, _ *ActorEngine) (context.Context, AID, func()) {
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					return ctx, "nonexistent:99", func() {}
				},
				wantErr: context.Canceled,
			},
			{
				name: "deadline_exceeded_ctx",
				setup: func(t *testing.T, engine *ActorEngine) (context.Context, AID, func()) {
					target, c := registerStaticCell(t, engine, "target", "exp", 1)
					ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
					time.Sleep(time.Millisecond)
					synctest.Wait()
					return ctx, target.AID, func() { cancel(); target.clearPendingRequests(); c() }
				},
				wantErr: context.DeadlineExceeded,
			},
			{
				name: "unknown_aid",
				setup: func(_ *testing.T, _ *ActorEngine) (context.Context, AID, func()) {
					return context.Background(), "missing:1", func() {}
				},
				wantErr: AID_NOT_FOUND,
			},
			{
				name: "empty_aid",
				setup: func(_ *testing.T, _ *ActorEngine) (context.Context, AID, func()) {
					return context.Background(), "", func() {}
				},
				wantErr: AID_NOT_FOUND,
			},
			{
				name: "target_mailbox_full",
				setup: func(t *testing.T, engine *ActorEngine) (context.Context, AID, func()) {
					target, c := registerStaticCell(t, engine, "target", "full", 1)
					if err := target.Send(Mail{Message: testMsg{ID: 0}}); err != nil {
						t.Fatalf("prefill: %v", err)
					}
					return context.Background(), target.AID, func() { target.clearPendingRequests(); c() }
				},
				wantErr: MAILBOX_IS_FULL,
			},
			{
				name: "target_gracefully_stopping",
				setup: func(t *testing.T, engine *ActorEngine) (context.Context, AID, func()) {
					target, c := registerStaticCell(t, engine, "target", "gstop", 2)
					target.stopSelf(context.Background(), true)
					return context.Background(), target.AID, func() { target.clearPendingRequests(); c() }
				},
				wantErr: MAIL_NOT_SENDED,
			},
			{
				name: "target_forcibly_stopping",
				setup: func(t *testing.T, engine *ActorEngine) (context.Context, AID, func()) {
					target, c := registerStaticCell(t, engine, "target", "fstop", 2)
					target.stopSelf(context.Background(), false)
					return context.Background(), target.AID, func() { target.clearPendingRequests(); c() }
				},
				wantErr: MAIL_NOT_SENDED,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				synctest.Test(t, func(t *testing.T) {
					engine := newTestEngine()
					senderCell, senderCancel := registerStaticCell(t, engine, "sender", "1", 4)
					defer senderCancel()
					defer senderCell.clearPendingRequests()

					ctx, to, cleanup := tc.setup(t, engine)
					defer cleanup()

					err := senderCell.Api.Send(ctx, to, testMsg{ID: 1})
					if !errors.Is(err, tc.wantErr) {
						t.Fatalf("Send() err = %v, want %v", err, tc.wantErr)
					}
				})
			})
		}
	})
}

// =============================================================================
// 2. createRequest & finishRequestSend: Internal Contract & Rollback
// =============================================================================

func TestActorAPI_CreateAndFinishRequest_Contract(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		engine := newTestEngine()
		cell, cancel := registerStaticCell(t, engine, "req", "1", 4)
		defer cancel()

		// 1. Pre-canceled context fails fast without touching PendingRequests.
		canceledCtx, cancelNow := context.WithCancel(context.Background())
		cancelNow()
		_, id, rt, err := cell.Api.createRequest(canceledCtx, time.Second)
		if !errors.Is(err, context.Canceled) || id != uuid.Nil() || rt != nil {
			t.Fatalf("createRequest(canceled) = (id=%v, rt=%v, err=%v), want (Nil, nil, Canceled)", id, rt, err)
		}
		assertPendingEmpty(t, cell)

		// 2. Happy path wires async ReplyTo and respects <= 0 default 5s timeout.
		start := time.Now()
		reqCtx, reqID, replyTo, err := cell.Api.createRequest(context.Background(), 0)
		if err != nil {
			t.Fatalf("createRequest(0): %v", err)
		}
		if reqID == uuid.Nil() {
			t.Fatalf("createRequest returned uuid.Nil()")
		}
		if replyTo == nil || replyTo.replyChan != nil || replyTo.ActorEngine != engine || replyTo.To != cell.AID || replyTo.RequestID != reqID || replyTo.ctx != reqCtx {
			t.Fatalf("unexpected ReplyTo wiring: %+v", replyTo)
		}
		dl, ok := reqCtx.Deadline()
		if !ok || dl.Sub(start) != 5*time.Second {
			t.Fatalf("default deadline = (%v, %v), want +5s", dl.Sub(start), ok)
		}

		// 3. finishRequestSend with non-nil error unregisters, cancels ctx, and emits NO timeout mail.
		sentinelErr := errors.New("injected transport failure")
		gotID, gotErr := cell.Api.finishRequestSend(reqCtx, reqID, sentinelErr)
		if gotID != uuid.Nil() || !errors.Is(gotErr, sentinelErr) {
			t.Fatalf("finishRequestSend(err) = (%v, %v), want (Nil, %v)", gotID, gotErr, sentinelErr)
		}
		if !errors.Is(reqCtx.Err(), context.Canceled) {
			t.Fatalf("rolled-back RequestCtx.Err() = %v, want Canceled", reqCtx.Err())
		}
		assertPendingEmpty(t, cell)

		time.Sleep(6 * time.Second)
		synctest.Wait()
		if n := len(cell.Mailbox.Mails); n != 0 {
			t.Fatalf("rolled-back request still produced %d mailbox messages", n)
		}

		// 4. finishRequestSend with nil error registers WatchRequestTimeout and delivers MailTimeout at exact deadline.
		reqCtx2, reqID2, _, err := cell.Api.createRequest(context.Background(), 40*time.Millisecond)
		if err != nil {
			t.Fatalf("createRequest(40ms): %v", err)
		}
		gotID2, gotErr2 := cell.Api.finishRequestSend(reqCtx2, reqID2, nil)
		if gotErr2 != nil || gotID2 != reqID2 {
			t.Fatalf("finishRequestSend(nil) = (%v, %v), want (%v, nil)", gotID2, gotErr2, reqID2)
		}

		time.Sleep(40*time.Millisecond - time.Nanosecond)
		synctest.Wait()
		if n := len(cell.Mailbox.Mails); n != 0 {
			t.Fatalf("MailTimeout arrived 1ns early")
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if n := len(cell.Mailbox.Mails); n != 1 {
			t.Fatalf("expected 1 MailTimeout at exact deadline, got %d", n)
		}
		m := <-cell.Mailbox.Mails
		if m.Type != MailTimeout || m.RequestID != reqID2 {
			t.Fatalf("unexpected timeout mail: %+v", m)
		}

		// 5. After clearPendingRequests, createRequest returns (nil, uuid.Nil(), nil, context.Canceled).
		cell.clearPendingRequests()
		reqCtx3, reqID3, rt3, err3 := cell.Api.createRequest(context.Background(), time.Second)
		if reqCtx3 != nil || reqID3 != uuid.Nil() || rt3 != nil || !errors.Is(err3, context.Canceled) {
			t.Fatalf("createRequest after close = (%v, %v, %v, %v), want (nil, Nil, nil, Canceled)", reqCtx3, reqID3, rt3, err3)
		}
	})
}

// =============================================================================
// 3. RequestByAID: End-to-End, Timeout, Cancel, Self-Request & Rollback Matrix
// =============================================================================

func TestActorAPI_RequestByAID_EndToEndAndTimeout(t *testing.T) {
	t.Parallel()

	t.Run("roundtrip_response_and_no_subsequent_timeout", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			var responderSawAPI ActorAPI
			var responderErr error
			responder := &recordingActor{
				hook: func(api *ActorAPI, msg ActorMessage) {
					responderSawAPI = *api
					m := msg.(testMsg)
					responderErr = api.Respond(testMsg{ID: m.ID * 10, Body: "pong"})
				},
			}
			requester := &recordingActor{}

			reqCell := spawnActor(t, engine, "requester", "1", requester)
			respCell := spawnActor(t, engine, "responder", "1", responder)

			start := time.Now()
			reqID, err := reqCell.Api.RequestByAID(context.Background(), respCell.AID, testMsg{ID: 7, Body: "ping"}, 100*time.Millisecond)
			if err != nil {
				t.Fatalf("RequestByAID: %v", err)
			}
			if reqID == uuid.Nil() {
				t.Fatalf("RequestByAID returned uuid.Nil()")
			}

			synctest.Wait()

			if responderErr != nil {
				t.Fatalf("responder Api.Respond failed: %v", responderErr)
			}
			if responderSawAPI.Sender != reqCell.AID ||
				responderSawAPI.Self != respCell.AID ||
				responderSawAPI.RequestID != reqID ||
				responderSawAPI.RequestCtx == nil ||
				responderSawAPI.replyTo == nil {
				t.Fatalf("responder saw invalid API: %+v", responderSawAPI)
			}
			if dl, ok := responderSawAPI.RequestCtx.Deadline(); !ok || dl.Sub(start) != 100*time.Millisecond {
				t.Fatalf("responder RequestCtx deadline = (%v, %v), want +100ms", dl.Sub(start), ok)
			}

			// Advance past original timeout: NO TimeoutResponse may be delivered after accepted response.
			time.Sleep(200 * time.Millisecond)
			synctest.Wait()

			calls := requester.snapshot()
			if len(calls) != 1 {
				t.Fatalf("requester received %d calls, want 1; got %+v", len(calls), calls)
			}
			if calls[0].msg != (testMsg{ID: 70, Body: "pong"}) ||
				calls[0].apiSnapshot.Sender != respCell.AID ||
				calls[0].apiSnapshot.Self != reqCell.AID ||
				calls[0].apiSnapshot.RequestID != reqID ||
				calls[0].apiSnapshot.RequestCtx != nil ||
				calls[0].apiSnapshot.replyTo != nil {
				t.Fatalf("requester response mismatch: msg=%+v api=%+v", calls[0].msg, calls[0].apiSnapshot)
			}
			assertPendingEmpty(t, reqCell)

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		})
	})

	t.Run("default_timeout_fires_at_5s_and_rejects_late_respond", func(t *testing.T) {
		t.Parallel()

		for _, rawTimeout := range []time.Duration{0, -time.Nanosecond, time.Duration(math.MinInt64)} {
			t.Run(fmt.Sprintf("timeout_%v", rawTimeout), func(t *testing.T) {
				t.Parallel()

				synctest.Test(t, func(t *testing.T) {
					engine := newTestEngine()

					var capturedAPI *ActorAPI
					silentResponder := &recordingActor{
						hook: func(api *ActorAPI, _ ActorMessage) {
							capturedAPI = api
						},
					}
					requester := &recordingActor{}

					reqCell := spawnActor(t, engine, "requester", "to", requester)
					respCell := spawnActor(t, engine, "responder", "silent", silentResponder)

					reqID, err := reqCell.Api.RequestByAID(context.Background(), respCell.AID, testMsg{ID: 1}, rawTimeout)
					if err != nil {
						t.Fatalf("RequestByAID: %v", err)
					}

					// 1ns before 5s default timeout: still pending, no TimeoutResponse yet.
					time.Sleep(5*time.Second - time.Nanosecond)
					synctest.Wait()
					if got := len(requester.snapshot()); got != 0 {
						t.Fatalf("before 5s timeout: requester got %d calls, want 0", got)
					}

					// At exact 5s: TimeoutResponse delivered to requester.
					time.Sleep(time.Nanosecond)
					synctest.Wait()

					calls := requester.snapshot()
					if len(calls) != 1 {
						t.Fatalf("at 5s timeout: requester got %d calls, want 1", len(calls))
					}
					tr, ok := calls[0].msg.(*TimeoutResponse)
					if !ok || tr.RequestID != reqID {
						t.Fatalf("got msg=%T %+v, want *TimeoutResponse{%v}", calls[0].msg, calls[0].msg, reqID)
					}
					if calls[0].apiSnapshot.Sender != reqCell.AID || calls[0].apiSnapshot.RequestID != reqID {
						t.Fatalf("TimeoutResponse API mismatch: %+v", calls[0].apiSnapshot)
					}
					assertPendingEmpty(t, reqCell)

					// Late Respond on responder must fail with context.DeadlineExceeded.
					if capturedAPI == nil {
						t.Fatalf("responder never received request")
					}
					if err := capturedAPI.Respond(testMsg{ID: 999}); !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("late Respond() = %v, want context.DeadlineExceeded", err)
					}

					if err := engine.Shutdown(context.Background()); err != nil {
						t.Fatalf("Shutdown: %v", err)
					}
				})
			})
		}
	})

	t.Run("parent_ctx_canceled_midflight_cleans_pending_and_cancels_responder", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			var capturedAPI *ActorAPI
			responder := &recordingActor{
				hook: func(api *ActorAPI, _ ActorMessage) {
					capturedAPI = api
				},
			}
			requester := &recordingActor{}

			reqCell := spawnActor(t, engine, "requester", "can", requester)
			respCell := spawnActor(t, engine, "responder", "can", responder)

			reqParentCtx, reqParentCancel := context.WithCancel(context.Background())
			if _, err := reqCell.Api.RequestByAID(reqParentCtx, respCell.AID, testMsg{ID: 1}, 200*time.Millisecond); err != nil {
				t.Fatalf("RequestByAID: %v", err)
			}
			synctest.Wait()

			reqParentCancel()
			time.Sleep(300 * time.Millisecond)
			synctest.Wait()

			if got := len(requester.snapshot()); got != 0 {
				t.Fatalf("expected 0 messages on parent cancel, got %d", got)
			}
			assertPendingEmpty(t, reqCell)
			if err := capturedAPI.Respond(testMsg{ID: 2}); !errors.Is(err, context.Canceled) {
				t.Fatalf("Respond after parent cancel = %v, want context.Canceled", err)
			}

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		})
	})

	t.Run("self_request_roundtrip_without_deadlock", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()
			var gotResp testMsg
			var gotReqID uuid.UUID

			actor := &recordingActor{
				hook: func(api *ActorAPI, msg ActorMessage) {
					m := msg.(testMsg)
					if m.Body == "self_req" {
						if err := api.Respond(testMsg{ID: m.ID + 1, Body: "self_resp"}); err != nil {
							t.Errorf("self Respond failed: %v", err)
						}
					} else if m.Body == "self_resp" {
						gotResp = m
						gotReqID = api.RequestID
					}
				},
			}

			cell := spawnActor(t, engine, "self", "1", actor)

			reqID, err := cell.Api.RequestByAID(context.Background(), cell.AID, testMsg{ID: 41, Body: "self_req"}, time.Second)
			if err != nil {
				t.Fatalf("self RequestByAID: %v", err)
			}
			synctest.Wait()

			if gotResp != (testMsg{ID: 42, Body: "self_resp"}) || gotReqID != reqID {
				t.Fatalf("self response mismatch: msg=%+v reqID=%v want=%v", gotResp, gotReqID, reqID)
			}
			assertPendingEmpty(t, cell)

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		})
	})
}

func TestActorAPI_RequestByAID_ErrorRollbackMatrix(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		setup   func(t *testing.T, engine *ActorEngine, caller *ActorCell) (context.Context, AID, func())
		wantErr error
	}{
		{
			name: "pre_canceled_ctx",
			setup: func(_ *testing.T, _ *ActorEngine, _ *ActorCell) (context.Context, AID, func()) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx, "target:any", func() {}
			},
			wantErr: context.Canceled,
		},
		{
			name: "pre_expired_ctx",
			setup: func(_ *testing.T, _ *ActorEngine, _ *ActorCell) (context.Context, AID, func()) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
				time.Sleep(time.Millisecond)
				synctest.Wait()
				return ctx, "target:any", cancel
			},
			wantErr: context.DeadlineExceeded,
		},
		{
			name: "caller_pending_closed",
			setup: func(_ *testing.T, _ *ActorEngine, caller *ActorCell) (context.Context, AID, func()) {
				caller.clearPendingRequests()
				return context.Background(), "target:any", func() {}
			},
			wantErr: context.Canceled,
		},
		{
			name: "unknown_aid",
			setup: func(_ *testing.T, _ *ActorEngine, _ *ActorCell) (context.Context, AID, func()) {
				return context.Background(), "missing:42", func() {}
			},
			wantErr: AID_NOT_FOUND,
		},
		{
			name: "empty_aid",
			setup: func(_ *testing.T, _ *ActorEngine, _ *ActorCell) (context.Context, AID, func()) {
				return context.Background(), "", func() {}
			},
			wantErr: AID_NOT_FOUND,
		},
		{
			name: "target_mailbox_full",
			setup: func(t *testing.T, engine *ActorEngine, _ *ActorCell) (context.Context, AID, func()) {
				target, cancel := registerStaticCell(t, engine, "target", "full", 1)
				_ = target.Send(Mail{Message: testMsg{ID: 0}})
				return context.Background(), target.AID, func() { target.clearPendingRequests(); cancel() }
			},
			wantErr: MAILBOX_IS_FULL,
		},
		{
			name: "target_graceful_stopping",
			setup: func(t *testing.T, engine *ActorEngine, _ *ActorCell) (context.Context, AID, func()) {
				target, cancel := registerStaticCell(t, engine, "target", "gstop", 2)
				target.stopSelf(context.Background(), true)
				return context.Background(), target.AID, func() { target.clearPendingRequests(); cancel() }
			},
			wantErr: MAIL_NOT_SENDED,
		},
		{
			name: "target_force_stopping",
			setup: func(t *testing.T, engine *ActorEngine, _ *ActorCell) (context.Context, AID, func()) {
				target, cancel := registerStaticCell(t, engine, "target", "fstop", 2)
				target.stopSelf(context.Background(), false)
				return context.Background(), target.AID, func() { target.clearPendingRequests(); cancel() }
			},
			wantErr: MAIL_NOT_SENDED,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				engine := newTestEngine()
				callerCell, callerCancel := registerStaticCell(t, engine, "caller", "1", 8)
				defer callerCancel()
				defer callerCell.clearPendingRequests()

				ctx, to, cleanup := tc.setup(t, engine, callerCell)
				defer cleanup()

				reqID, err := callerCell.Api.RequestByAID(ctx, to, testMsg{ID: 1}, 25*time.Millisecond)
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("RequestByAID() err = %v, want %v", err, tc.wantErr)
				}
				if reqID != uuid.Nil() {
					t.Fatalf("RequestByAID() on error returned reqID = %v, want uuid.Nil()", reqID)
				}
				assertPendingEmpty(t, callerCell)

				// Advance clock past 25ms timeout: zero ghost MailTimeout may appear.
				time.Sleep(100 * time.Millisecond)
				synctest.Wait()
				if n := len(callerCell.Mailbox.Mails); n != 0 {
					t.Fatalf("failed RequestByAID leaked %d ghost timeout mails", n)
				}
			})
		})
	}
}

// =============================================================================
// 4. RequestByKind: Routing, Stopping Exclusion, Custom Router & Rollback Matrix
// =============================================================================

func TestActorAPI_RequestByKind_RoutingAndEndToEnd(t *testing.T) {
	t.Parallel()

	t.Run("routes_to_least_loaded_non_stopping_member_and_receives_response", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			// Register two paused/static workers with different loads, plus a stopping worker,
			// then start the healthy idle worker to verify MinMailbox picks it and completes roundtrip.
			busyCell, busyCancel := registerStaticCell(t, engine, "pool", "busy", 8)
			defer busyCancel()
			defer busyCell.clearPendingRequests()
			for i := range 5 {
				_ = busyCell.Send(Mail{Message: testMsg{ID: i}})
			}

			stoppingCell, stopCancel := registerStaticCell(t, engine, "pool", "stopping", 8)
			defer stopCancel()
			defer stoppingCell.clearPendingRequests()
			stoppingCell.stopSelf(context.Background(), true)

			idleActor := &recordingActor{
				hook: func(api *ActorAPI, msg ActorMessage) {
					m := msg.(testMsg)
					if err := api.Respond(testMsg{ID: m.ID + 100, Body: "from_idle"}); err != nil {
						t.Errorf("idle worker Respond failed: %v", err)
					}
				},
			}
			idleCell := spawnActor(t, engine, "pool", "idle", idleActor)

			requesterActor := &recordingActor{}
			reqCell := spawnActor(t, engine, "client", "1", requesterActor)

			reqID, err := reqCell.Api.RequestByKind(context.Background(), "pool", testMsg{ID: 5}, 100*time.Millisecond)
			if err != nil {
				t.Fatalf("RequestByKind: %v", err)
			}
			synctest.Wait()

			calls := requesterActor.snapshot()
			if len(calls) != 1 {
				t.Fatalf("requester received %d calls, want 1", len(calls))
			}
			if calls[0].msg != (testMsg{ID: 105, Body: "from_idle"}) ||
				calls[0].apiSnapshot.Sender != idleCell.AID ||
				calls[0].apiSnapshot.RequestID != reqID {
				t.Fatalf("unexpected response: msg=%+v api=%+v", calls[0].msg, calls[0].apiSnapshot)
			}
			assertPendingEmpty(t, reqCell)

			// Unregister static cells cleanly before Shutdown so Shutdown doesn't wait on their Done.
			_ = engine.ActorRegistry.unregister(context.Background(), busyCell)
			_ = engine.ActorRegistry.unregister(context.Background(), stoppingCell)

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		})
	})

	t.Run("custom_router_selection_and_timeout_delivery", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			w1Actor := &recordingActor{}
			w2Actor := &recordingActor{}
			w1 := spawnActor(t, engine, "custom", "1", w1Actor)
			w2 := spawnActor(t, engine, "custom", "2", w2Actor)
			requesterActor := &recordingActor{}
			reqCell := spawnActor(t, engine, "client", "1", requesterActor)

			// Install custom router that always chooses the LAST member (w2).
			engine.ActorRegistry.Mutex.Lock()
			engine.ActorRegistry.Groups["custom"].RouterMethod = func(cells []*ActorCell) (*ActorCell, error) {
				if len(cells) == 0 {
					return nil, NO_AVAILABLE_ACTORS
				}
				return cells[len(cells)-1], nil
			}
			engine.ActorRegistry.Mutex.Unlock()

			reqID, err := reqCell.Api.RequestByKind(context.Background(), "custom", testMsg{ID: 77}, 30*time.Millisecond)
			if err != nil {
				t.Fatalf("RequestByKind(custom): %v", err)
			}
			synctest.Wait()

			if len(w1Actor.snapshot()) != 0 {
				t.Fatalf("w1 (%s) should not have been selected by custom router", w1.AID)
			}
			if got := w2Actor.snapshot(); len(got) != 1 || got[0].msg != (testMsg{ID: 77}) {
				t.Fatalf("w2 (%s) calls = %+v, want 1 call with ID 77", w2.AID, got)
			}

			// w2 does not respond -> requester receives TimeoutResponse at exact 30ms.
			time.Sleep(30 * time.Millisecond)
			synctest.Wait()

			rCalls := requesterActor.snapshot()
			if len(rCalls) != 1 {
				t.Fatalf("requester received %d calls, want 1 TimeoutResponse", len(rCalls))
			}
			tr, ok := rCalls[0].msg.(*TimeoutResponse)
			if !ok || tr.RequestID != reqID {
				t.Fatalf("got %T %+v, want *TimeoutResponse{%v}", rCalls[0].msg, rCalls[0].msg, reqID)
			}
			assertPendingEmpty(t, reqCell)

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		})
	})
}

func TestActorAPI_RequestByKind_ErrorRollbackMatrix(t *testing.T) {
	t.Parallel()

	routerErr := errors.New("custom router failure")

	cases := []struct {
		name    string
		setup   func(t *testing.T, engine *ActorEngine, caller *ActorCell) (context.Context, Kind, func())
		wantErr error
	}{
		{
			name: "pre_canceled_ctx",
			setup: func(_ *testing.T, _ *ActorEngine, _ *ActorCell) (context.Context, Kind, func()) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx, "any_kind", func() {}
			},
			wantErr: context.Canceled,
		},
		{
			name: "pre_expired_ctx",
			setup: func(_ *testing.T, _ *ActorEngine, _ *ActorCell) (context.Context, Kind, func()) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
				time.Sleep(time.Millisecond)
				synctest.Wait()
				return ctx, "any_kind", cancel
			},
			wantErr: context.DeadlineExceeded,
		},
		{
			name: "caller_pending_closed",
			setup: func(_ *testing.T, _ *ActorEngine, caller *ActorCell) (context.Context, Kind, func()) {
				caller.clearPendingRequests()
				return context.Background(), "any_kind", func() {}
			},
			wantErr: context.Canceled,
		},
		{
			name: "unknown_kind",
			setup: func(_ *testing.T, _ *ActorEngine, _ *ActorCell) (context.Context, Kind, func()) {
				return context.Background(), "nonexistent_kind", func() {}
			},
			wantErr: GROUP_NOT_FOUND,
		},
		{
			name: "empty_kind",
			setup: func(_ *testing.T, _ *ActorEngine, _ *ActorCell) (context.Context, Kind, func()) {
				return context.Background(), "", func() {}
			},
			wantErr: GROUP_NOT_FOUND,
		},
		{
			name: "empty_group_after_unregister",
			setup: func(t *testing.T, engine *ActorEngine, _ *ActorCell) (context.Context, Kind, func()) {
				c, cancel := registerStaticCell(t, engine, "empty_group", "1", 2)
				c.clearPendingRequests()
				cancel()
				_ = engine.ActorRegistry.unregister(context.Background(), c)
				return context.Background(), "empty_group", func() {}
			},
			wantErr: NO_AVAILABLE_ACTORS,
		},
		{
			name: "all_members_stopping",
			setup: func(t *testing.T, engine *ActorEngine, _ *ActorCell) (context.Context, Kind, func()) {
				c, cancel := registerStaticCell(t, engine, "all_stopping", "1", 2)
				c.stopSelf(context.Background(), true)
				return context.Background(), "all_stopping", func() { c.clearPendingRequests(); cancel() }
			},
			wantErr: NO_AVAILABLE_ACTORS,
		},
		{
			name: "selected_member_mailbox_full",
			setup: func(t *testing.T, engine *ActorEngine, _ *ActorCell) (context.Context, Kind, func()) {
				c, cancel := registerStaticCell(t, engine, "full_group", "1", 1)
				_ = c.Send(Mail{Message: testMsg{ID: 0}})
				return context.Background(), "full_group", func() { c.clearPendingRequests(); cancel() }
			},
			wantErr: MAILBOX_IS_FULL,
		},
		{
			name: "custom_router_returns_error",
			setup: func(t *testing.T, engine *ActorEngine, _ *ActorCell) (context.Context, Kind, func()) {
				c, cancel := registerStaticCell(t, engine, "err_router_group", "1", 2)
				engine.ActorRegistry.Mutex.Lock()
				engine.ActorRegistry.Groups["err_router_group"].RouterMethod = func(_ []*ActorCell) (*ActorCell, error) {
					return nil, routerErr
				}
				engine.ActorRegistry.Mutex.Unlock()
				return context.Background(), "err_router_group", func() { c.clearPendingRequests(); cancel() }
			},
			wantErr: routerErr,
		},
		{
			name: "custom_router_returns_stopping_cell",
			setup: func(t *testing.T, engine *ActorEngine, _ *ActorCell) (context.Context, Kind, func()) {
				c, cancel := registerStaticCell(t, engine, "bad_route_group", "1", 2)
				stale, sCancel := registerStaticCell(t, engine, "other_stopping", "1", 2)
				stale.stopSelf(context.Background(), false)
				engine.ActorRegistry.Mutex.Lock()
				engine.ActorRegistry.Groups["bad_route_group"].RouterMethod = func(_ []*ActorCell) (*ActorCell, error) {
					return stale, nil
				}
				engine.ActorRegistry.Mutex.Unlock()
				return context.Background(), "bad_route_group", func() {
					c.clearPendingRequests()
					stale.clearPendingRequests()
					cancel()
					sCancel()
				}
			},
			wantErr: MAIL_NOT_SENDED,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				engine := newTestEngine()
				callerCell, callerCancel := registerStaticCell(t, engine, "caller", "1", 8)
				defer callerCancel()
				defer callerCell.clearPendingRequests()

				ctx, kind, cleanup := tc.setup(t, engine, callerCell)
				defer cleanup()

				reqID, err := callerCell.Api.RequestByKind(ctx, kind, testMsg{ID: 1}, 25*time.Millisecond)
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("RequestByKind(%q) err = %v, want %v", kind, err, tc.wantErr)
				}
				if reqID != uuid.Nil() {
					t.Fatalf("RequestByKind(%q) on error returned reqID = %v, want uuid.Nil()", kind, reqID)
				}
				assertPendingEmpty(t, callerCell)

				time.Sleep(100 * time.Millisecond)
				synctest.Wait()
				if n := len(callerCell.Mailbox.Mails); n != 0 {
					t.Fatalf("failed RequestByKind leaked %d ghost timeout mails", n)
				}
			})
		})
	}
}

// =============================================================================
// 5. Respond: Sync & Async, Idempotency, Precedence, Retry-on-Full, Async Goroutine
// =============================================================================

func TestActorAPI_Respond_ContractAndErrorMatrix(t *testing.T) {
	t.Parallel()

	t.Run("nil_replyTo_and_nil_replyTo_ctx_return_INVALID_REQUESTCTX", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			var plainSendRespondErr error
			var timeoutRespondErr error
			actor := &recordingActor{
				hook: func(api *ActorAPI, msg ActorMessage) {
					switch msg.(type) {
					case testMsg:
						plainSendRespondErr = api.Respond(testMsg{ID: 1})
					case *TimeoutResponse:
						timeoutRespondErr = api.Respond(testMsg{ID: 2})
					}
				},
			}
			cell := spawnActor(t, engine, "worker", "inv", actor)

			// Calling Respond on a bare ActorAPI (replyTo == nil).
			if err := cell.Api.Respond(testMsg{ID: 0}); !errors.Is(err, INVALID_REQUESTCTX) {
				t.Fatalf("bare Api.Respond() = %v, want %v", err, INVALID_REQUESTCTX)
			}

			// Calling Respond when replyTo != nil but replyTo.ctx == nil.
			brokenAPI := *cell.Api
			brokenAPI.replyTo = &ReplyTo{ctx: nil}
			if err := brokenAPI.Respond(testMsg{ID: 0}); !errors.Is(err, INVALID_REQUESTCTX) {
				t.Fatalf("Api.Respond() with nil replyTo.ctx = %v, want %v", err, INVALID_REQUESTCTX)
			}

			// Calling Respond from inside Receive on a plain Send mail.
			if err := engine.Send(context.Background(), cell.AID, testMsg{ID: 10}); err != nil {
				t.Fatalf("engine.Send: %v", err)
			}
			// Calling Respond from inside Receive on a MailTimeout mail.
			if err := cell.Send(Mail{From: cell.AID, To: cell.AID, Type: MailTimeout, Message: &TimeoutResponse{RequestID: uuid.NewV7()}}); err != nil {
				t.Fatalf("cell.Send(timeout): %v", err)
			}

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}

			if !errors.Is(plainSendRespondErr, INVALID_REQUESTCTX) {
				t.Fatalf("Respond on plain Send = %v, want %v", plainSendRespondErr, INVALID_REQUESTCTX)
			}
			if !errors.Is(timeoutRespondErr, INVALID_REQUESTCTX) {
				t.Fatalf("Respond on MailTimeout = %v, want %v", timeoutRespondErr, INVALID_REQUESTCTX)
			}
		})
	})

	t.Run("async_double_respond_returns_ALREADY_RESPONDED_even_after_ctx_canceled", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			var capturedAPI *ActorAPI
			var firstErr error
			responder := &recordingActor{
				hook: func(api *ActorAPI, _ ActorMessage) {
					capturedAPI = api
					firstErr = api.Respond(nil) // nil ActorMessage is valid
				},
			}
			requester := &recordingActor{}

			reqCell := spawnActor(t, engine, "req", "dbl", requester)
			respCell := spawnActor(t, engine, "resp", "dbl", responder)

			if _, err := reqCell.Api.RequestByAID(context.Background(), respCell.AID, testMsg{ID: 1}, time.Second); err != nil {
				t.Fatalf("RequestByAID: %v", err)
			}
			synctest.Wait()

			if firstErr != nil {
				t.Fatalf("first Respond(nil) = %v, want nil", firstErr)
			}
			// Requester already called AcceptResponse -> capturedAPI.RequestCtx is now context.Canceled!
			if !errors.Is(capturedAPI.RequestCtx.Err(), context.Canceled) {
				t.Fatalf("expected RequestCtx to be canceled after AcceptResponse, got %v", capturedAPI.RequestCtx.Err())
			}

			// Second Respond MUST still return ALREADY_RESPONDED (not context.Canceled).
			if err := capturedAPI.Respond(testMsg{ID: 2}); !errors.Is(err, ALREADY_RESPONDED) {
				t.Fatalf("second Respond() = %v, want %v", err, ALREADY_RESPONDED)
			}

			calls := requester.snapshot()
			if len(calls) != 1 || calls[0].msg != nil {
				t.Fatalf("requester received %+v, want single nil message", calls)
			}

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		})
	})

	t.Run("async_transient_full_mailbox_rolls_back_responded_and_allows_retry", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			// Static requester with cap-1 mailbox filled to trigger MAILBOX_IS_FULL on Respond.
			reqCell, reqCancel := registerStaticCell(t, engine, "req", "retry", 1)
			defer reqCancel()
			defer reqCell.clearPendingRequests()
			filler := Mail{From: "noise", Message: testMsg{ID: 0}}
			_ = reqCell.Send(filler)

			var capturedAPI *ActorAPI
			responder := &recordingActor{
				hook: func(api *ActorAPI, _ ActorMessage) {
					capturedAPI = api
				},
			}
			respCell := spawnActor(t, engine, "resp", "retry", responder)

			reqID, err := reqCell.Api.RequestByAID(context.Background(), respCell.AID, testMsg{ID: 1}, time.Second)
			if err != nil {
				t.Fatalf("RequestByAID: %v", err)
			}
			synctest.Wait()

			// Attempt 1: requester mailbox is full -> MAILBOX_IS_FULL, responded resets to false.
			if err := capturedAPI.Respond(testMsg{ID: 100}); !errors.Is(err, MAILBOX_IS_FULL) {
				t.Fatalf("first Respond on full mailbox = %v, want %v", err, MAILBOX_IS_FULL)
			}

			// Drain requester mailbox slot -> Attempt 2 succeeds!
			<-reqCell.Mailbox.Mails
			if err := capturedAPI.Respond(testMsg{ID: 200}); err != nil {
				t.Fatalf("retry Respond after draining slot = %v, want nil", err)
			}

			// Attempt 3: already succeeded -> ALREADY_RESPONDED.
			if err := capturedAPI.Respond(testMsg{ID: 300}); !errors.Is(err, ALREADY_RESPONDED) {
				t.Fatalf("third Respond after success = %v, want %v", err, ALREADY_RESPONDED)
			}

			// Verify exact MailResponse landed in requester mailbox.
			got := <-reqCell.Mailbox.Mails
			if got.Type != MailResponse || got.From != respCell.AID || got.RequestID != reqID || got.Message != (testMsg{ID: 200}) {
				t.Fatalf("delivered MailResponse mismatch: %+v", got)
			}

			_ = engine.ActorRegistry.unregister(context.Background(), reqCell)
			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		})
	})

	t.Run("async_respond_to_stopping_or_unregistered_requester", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			reqCell, reqCancel := registerStaticCell(t, engine, "req", "gone", 2)
			defer reqCancel()
			defer reqCell.clearPendingRequests()

			var capturedAPI *ActorAPI
			responder := &recordingActor{
				hook: func(api *ActorAPI, _ ActorMessage) {
					capturedAPI = api
				},
			}
			respCell := spawnActor(t, engine, "resp", "gone", responder)

			if _, err := reqCell.Api.RequestByAID(context.Background(), respCell.AID, testMsg{ID: 1}, time.Second); err != nil {
				t.Fatalf("RequestByAID: %v", err)
			}
			synctest.Wait()

			// Requester is Stopping -> MAIL_NOT_SENDED.
			reqCell.stopSelf(context.Background(), true)
			if err := capturedAPI.Respond(testMsg{ID: 2}); !errors.Is(err, MAIL_NOT_SENDED) {
				t.Fatalf("Respond to stopping requester = %v, want %v", err, MAIL_NOT_SENDED)
			}

			// Requester unregistered -> AID_NOT_FOUND.
			_ = engine.ActorRegistry.unregister(context.Background(), reqCell)
			if err := capturedAPI.Respond(testMsg{ID: 3}); !errors.Is(err, AID_NOT_FOUND) {
				t.Fatalf("Respond to unregistered requester = %v, want %v", err, AID_NOT_FOUND)
			}

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		})
	})

	t.Run("sync_outer_request_respond_double_respond_and_async_goroutine_reply", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			var asyncSecondErr error
			asyncDone := make(chan struct{})
			responder := &recordingActor{
				hook: func(api *ActorAPI, msg ActorMessage) {
					m := msg.(testMsg)
					switch m.Body {
					case "async_reply":
						// Spawn a goroutine using the copied *ActorAPI after Receive returns,
						// while another message is processed concurrently on the actor loop.
						go func(saved *ActorAPI) {
							defer close(asyncDone)
							time.Sleep(20 * time.Millisecond)
							if err := saved.Respond(testMsg{ID: 42, Body: "async_ok"}); err != nil {
								t.Errorf("async Respond failed: %v", err)
							}
							asyncSecondErr = saved.Respond(testMsg{ID: 43, Body: "dup"})
						}(api)
					case "noise":
						// No-op: proves processing another message does not clobber saved *ActorAPI.
					case "timeout_test":
						// Deliberately do not respond.
					}
				},
			}
			cell := spawnActor(t, engine, "sync", "1", responder)

			// Launch outer sync RequestByAID, then immediately send noise to actor.
			type res struct {
				msg ActorMessage
				err error
			}
			resCh := make(chan res, 1)
			go func() {
				msg, err := engine.RequestByAID(context.Background(), cell.AID, testMsg{ID: 1, Body: "async_reply"}, time.Second)
				resCh <- res{msg: msg, err: err}
			}()
			synctest.Wait()

			if err := engine.Send(context.Background(), cell.AID, testMsg{ID: 2, Body: "noise"}); err != nil {
				t.Fatalf("Send noise: %v", err)
			}

			r := <-resCh
			<-asyncDone
			if r.err != nil || r.msg != (testMsg{ID: 42, Body: "async_ok"}) {
				t.Fatalf("outer sync RequestByAID = (%+v, %v), want ({42 async_ok}, nil)", r.msg, r.err)
			}
			if !errors.Is(asyncSecondErr, ALREADY_RESPONDED) {
				t.Fatalf("second sync Respond = %v, want %v", asyncSecondErr, ALREADY_RESPONDED)
			}

			// Sync RequestByKind timeout -> outer caller gets DeadlineExceeded.
			if msg, err := engine.RequestByKind(context.Background(), "sync", testMsg{ID: 3, Body: "timeout_test"}, 15*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) || msg != nil {
				t.Fatalf("outer sync RequestByKind timeout = (%v, %v), want (nil, DeadlineExceeded)", msg, err)
			}

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		})
	})
}

// =============================================================================
// 6. Hierarchy: SpawnChild, StopChildren, Parent, IsChild, Children
// =============================================================================

func TestActorAPI_Hierarchy_SpawnParentIsChildChildren(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		engine := newTestEngine()

		rootA := spawnActor(t, engine, "root", "A", &recordingActor{})
		rootB := spawnActor(t, engine, "root", "B", &recordingActor{})

		// Root has no parent and no children.
		if pAID, ok := rootA.Api.Parent(); ok || pAID != "" {
			t.Fatalf("rootA.Parent() = (%q, %v), want (\"\", false)", pAID, ok)
		}
		if got := rootA.Api.Children(); len(got) != 0 {
			t.Fatalf("rootA.Children() initially = %v, want empty", got)
		}

		// SpawnChild with explicit IDs and auto-generated IDs (verifying skip over taken "2").
		if err := rootA.Api.SpawnChild(context.Background(), "worker", "2", func() ActorI { return &recordingActor{} }); err != nil {
			t.Fatalf("SpawnChild(worker, 2): %v", err)
		}
		if err := rootA.Api.SpawnChild(context.Background(), "worker", "", func() ActorI { return &recordingActor{} }); err != nil {
			t.Fatalf("SpawnChild(worker, auto1): %v", err)
		}
		if err := rootA.Api.SpawnChild(context.Background(), "worker", "", func() ActorI { return &recordingActor{} }); err != nil {
			t.Fatalf("SpawnChild(worker, auto2): %v", err)
		}
		// Sibling under rootB to verify isolation.
		if err := rootB.Api.SpawnChild(context.Background(), "worker", "other", func() ActorI { return &recordingActor{} }); err != nil {
			t.Fatalf("rootB.SpawnChild: %v", err)
		}

		// Auto-generated IDs must be "1" and "3" (skipping taken "2").
		wantChildren := []AID{"worker:2", "worker:1", "worker:3"}
		gotChildren := rootA.Api.Children()
		if !slices.Equal(gotChildren, wantChildren) {
			t.Fatalf("rootA.Children() = %v, want %v", gotChildren, wantChildren)
		}

		// Defensive copy invariant: mutating returned slice must NOT mutate registry state.
		gotChildren[0] = "corrupted:999"
		_ = append(gotChildren, "injected:1")
		if afterMut := rootA.Api.Children(); !slices.Equal(afterMut, wantChildren) {
			t.Fatalf("Children() leaked backing slice: got %v, want %v", afterMut, wantChildren)
		}

		// Spawn grandchild under worker:1.
		child1, err := engine.ActorRegistry.FindActor(context.Background(), "worker:1")
		if err != nil {
			t.Fatalf("FindActor(worker:1): %v", err)
		}
		if err := child1.Api.SpawnChild(context.Background(), "leaf", "1", func() ActorI { return &recordingActor{} }); err != nil {
			t.Fatalf("child1.SpawnChild(leaf, 1): %v", err)
		}
		grandchild, err := engine.ActorRegistry.FindActor(context.Background(), "leaf:1")
		if err != nil {
			t.Fatalf("FindActor(leaf:1): %v", err)
		}

		// Parent() checks across 3 levels.
		if pAID, ok := child1.Api.Parent(); !ok || pAID != rootA.AID {
			t.Fatalf("child1.Parent() = (%q, %v), want (%q, true)", pAID, ok, rootA.AID)
		}
		if pAID, ok := grandchild.Api.Parent(); !ok || pAID != child1.AID {
			t.Fatalf("grandchild.Parent() = (%q, %v), want (%q, true)", pAID, ok, child1.AID)
		}

		// IsChild() checks: direct child -> true; grandchild / sibling / unknown / empty -> false.
		if aid, ok := rootA.Api.IsChild("worker", "1"); !ok || aid != "worker:1" {
			t.Fatalf("rootA.IsChild(worker, 1) = (%q, %v), want (worker:1, true)", aid, ok)
		}
		if aid, ok := rootA.Api.IsChild("leaf", "1"); ok || aid != "" {
			t.Fatalf("rootA.IsChild(grandchild) = (%q, %v), want (\"\", false)", aid, ok)
		}
		if aid, ok := rootA.Api.IsChild("worker", "other"); ok || aid != "" {
			t.Fatalf("rootA.IsChild(rootB's child) = (%q, %v), want (\"\", false)", aid, ok)
		}
		if aid, ok := rootA.Api.IsChild("", ""); ok || aid != "" {
			t.Fatalf("rootA.IsChild(empty) = (%q, %v), want (\"\", false)", aid, ok)
		}
		if aid, ok := child1.Api.IsChild("leaf", "1"); !ok || aid != "leaf:1" {
			t.Fatalf("child1.IsChild(leaf, 1) = (%q, %v), want (leaf:1, true)", aid, ok)
		}
		// RootA.Children() still excludes grandchild.
		if got := rootA.Api.Children(); !slices.Equal(got, wantChildren) {
			t.Fatalf("rootA.Children() should only include immediate children: got %v, want %v", got, wantChildren)
		}

		// Nil ActorCell safety for IsChild and Children.
		nilCellAPI := &ActorAPI{ActorEngine: engine, ActorCell: nil}
		if aid, ok := nilCellAPI.IsChild("worker", "1"); ok || aid != "" {
			t.Fatalf("nilCellAPI.IsChild = (%q, %v), want (\"\", false)", aid, ok)
		}
		if got := nilCellAPI.Children(); got != nil {
			t.Fatalf("nilCellAPI.Children = %v, want nil", got)
		}

		// Pointer-identity guard: stop & unregister rootB, spawn a NEW actor with the SAME AID "root:B",
		// add a child to the new actor, and verify OLD rootB.Api sees neither child nor membership.
		engine.Stop(context.Background(), rootB, true)
		<-rootB.Done

		newRootB := spawnActor(t, engine, "root", "B", &recordingActor{})
		if err := newRootB.Api.SpawnChild(context.Background(), "worker", "fresh", func() ActorI { return &recordingActor{} }); err != nil {
			t.Fatalf("newRootB.SpawnChild: %v", err)
		}

		if aid, ok := rootB.Api.IsChild("worker", "fresh"); ok || aid != "" {
			t.Fatalf("stale rootB.IsChild saw new instance's child: (%q, %v)", aid, ok)
		}
		if got := rootB.Api.Children(); got != nil {
			t.Fatalf("stale rootB.Children() = %v, want nil", got)
		}
		if aid, ok := newRootB.Api.IsChild("worker", "fresh"); !ok || aid != "worker:fresh" {
			t.Fatalf("newRootB.IsChild = (%q, %v), want (worker:fresh, true)", aid, ok)
		}

		if err := engine.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	})
}

func TestActorAPI_SpawnChild_ErrorMatrix(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		engine := newTestEngine()
		parent := spawnActor(t, engine, "parent", "1", &recordingActor{})
		if err := parent.Api.SpawnChild(context.Background(), "child", "dup", func() ActorI { return &recordingActor{} }); err != nil {
			t.Fatalf("initial SpawnChild: %v", err)
		}

		// 1. Duplicate (Kind, ID) -> AID_ALREADY_TAKEN.
		if err := parent.Api.SpawnChild(context.Background(), "child", "dup", func() ActorI { return &recordingActor{} }); !errors.Is(err, AID_ALREADY_TAKEN) {
			t.Fatalf("duplicate SpawnChild = %v, want %v", err, AID_ALREADY_TAKEN)
		}
		if got := parent.Api.Children(); len(got) != 1 || got[0] != "child:dup" {
			t.Fatalf("duplicate SpawnChild corrupted Children: %v", got)
		}

		// 2. Pre-canceled and pre-expired ctx.
		canceledCtx, cancelNow := context.WithCancel(context.Background())
		cancelNow()
		if err := parent.Api.SpawnChild(canceledCtx, "child", "can", func() ActorI { return &recordingActor{} }); !errors.Is(err, context.Canceled) {
			t.Fatalf("SpawnChild(canceled) = %v, want Canceled", err)
		}

		expiredCtx, expireCancel := context.WithTimeout(context.Background(), time.Millisecond)
		defer expireCancel()
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if err := parent.Api.SpawnChild(expiredCtx, "child", "exp", func() ActorI { return &recordingActor{} }); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("SpawnChild(expired) = %v, want DeadlineExceeded", err)
		}

		// 3. Parent stopping -> PARENT_STOPPING.
		stoppingParent, spCancel := registerStaticCell(t, engine, "parent", "stopping", 2)
		defer spCancel()
		defer stoppingParent.clearPendingRequests()
		stoppingParent.stopSelf(context.Background(), true)
		if err := stoppingParent.Api.SpawnChild(context.Background(), "child", "x", func() ActorI { return &recordingActor{} }); !errors.Is(err, PARENT_STOPPING) {
			t.Fatalf("SpawnChild on stopping parent = %v, want %v", err, PARENT_STOPPING)
		}
		_ = engine.ActorRegistry.unregister(context.Background(), stoppingParent)

		// 4. Parent unregistered / replaced by another cell with same AID -> PARENT_NOT_FOUND.
		oldParent := spawnActor(t, engine, "parent", "replaced", &recordingActor{})
		engine.Stop(context.Background(), oldParent, true)
		<-oldParent.Done

		if err := oldParent.Api.SpawnChild(context.Background(), "child", "orphan1", func() ActorI { return &recordingActor{} }); !errors.Is(err, PARENT_NOT_FOUND) {
			t.Fatalf("SpawnChild on unregistered parent = %v, want %v", err, PARENT_NOT_FOUND)
		}

		// Re-register a brand-new actor with the SAME AID: oldParent must STILL fail with PARENT_NOT_FOUND!
		_ = spawnActor(t, engine, "parent", "replaced", &recordingActor{})
		if err := oldParent.Api.SpawnChild(context.Background(), "child", "orphan2", func() ActorI { return &recordingActor{} }); !errors.Is(err, PARENT_NOT_FOUND) {
			t.Fatalf("SpawnChild on replaced parent pointer = %v, want %v", err, PARENT_NOT_FOUND)
		}

		// 5. Engine shutting down -> ACTOR_SYSTEM_SHUTDOWNING.
		if err := engine.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		if err := parent.Api.SpawnChild(context.Background(), "child", "after_sd", func() ActorI { return &recordingActor{} }); !errors.Is(err, ACTOR_SYSTEM_SHUTDOWNING) {
			t.Fatalf("SpawnChild after Shutdown = %v, want %v", err, ACTOR_SYSTEM_SHUTDOWNING)
		}
	})
}

func TestActorAPI_StopChildren_GracefulForceRecursiveAndReuse(t *testing.T) {
	t.Parallel()

	t.Run("graceful_drains_children_and_grandchildren_keeps_parent_alive_and_reusable", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()
			parentActor := &recordingActor{}
			parent := spawnActor(t, engine, "parent", "g", parentActor)

			// Calling StopChildren with 0 children is a safe no-op.
			parent.Api.StopChildren(context.Background(), true)

			childGate := make(chan struct{})
			childBlocked := make(chan struct{})
			childActor := &recordingActor{
				hook: func(_ *ActorAPI, msg ActorMessage) {
					if msg.(testMsg).ID == 0 {
						close(childBlocked)
						<-childGate
					}
				},
			}
			grandActor := &recordingActor{}

			if err := parent.Api.SpawnChild(context.Background(), "child", "1", func() ActorI { return childActor }); err != nil {
				t.Fatalf("SpawnChild: %v", err)
			}
			childCell, err := engine.ActorRegistry.FindActor(context.Background(), "child:1")
			if err != nil {
				t.Fatalf("FindActor(child:1): %v", err)
			}
			if err := childCell.Api.SpawnChild(context.Background(), "grand", "1", func() ActorI { return grandActor }); err != nil {
				t.Fatalf("SpawnChild(grand): %v", err)
			}
			grandCell, err := engine.ActorRegistry.FindActor(context.Background(), "grand:1")
			if err != nil {
				t.Fatalf("FindActor(grand:1): %v", err)
			}

			// Pause child on message 0, queue messages 1..3 on child and 10..12 on grandchild.
			_ = parent.Api.Send(context.Background(), childCell.AID, testMsg{ID: 0})
			<-childBlocked
			for i := 1; i <= 3; i++ {
				_ = parent.Api.Send(context.Background(), childCell.AID, testMsg{ID: i})
			}
			for i := 10; i <= 12; i++ {
				_ = parent.Api.Send(context.Background(), grandCell.AID, testMsg{ID: i})
			}

			// StopChildren(ctx, true) with a canceled caller ctx must still stop children cleanly,
			// and calling it twice must be idempotent.
			canceledCtx, cancelNow := context.WithCancel(context.Background())
			cancelNow()
			parent.Api.StopChildren(canceledCtx, true)
			parent.Api.StopChildren(canceledCtx, true)

			close(childGate)
			<-childCell.Done
			<-grandCell.Done

			// Both child and grandchild drained all queued messages.
			if got := len(childActor.snapshot()); got != 4 {
				t.Fatalf("child drained %d messages, want 4", got)
			}
			if got := len(grandActor.snapshot()); got != 3 {
				t.Fatalf("grandchild drained %d messages, want 3", got)
			}

			// Children are unregistered and removed from parent.
			if got := parent.Api.Children(); len(got) != 0 {
				t.Fatalf("parent.Children() after StopChildren = %v, want empty", got)
			}
			if aid, ok := parent.Api.IsChild("child", "1"); ok || aid != "" {
				t.Fatalf("parent.IsChild(child, 1) after StopChildren = (%q, %v), want (\"\", false)", aid, ok)
			}

			// Parent itself is STILL alive, accepts messages, and can re-spawn child:1!
			if err := engine.Send(context.Background(), parent.AID, testMsg{ID: 99}); err != nil {
				t.Fatalf("parent stopped unexpectedly: %v", err)
			}
			if err := parent.Api.SpawnChild(context.Background(), "child", "1", func() ActorI { return &recordingActor{} }); err != nil {
				t.Fatalf("re-spawning child:1 after StopChildren failed: %v", err)
			}
			if aid, ok := parent.Api.IsChild("child", "1"); !ok || aid != "child:1" {
				t.Fatalf("re-spawned child not tracked: (%q, %v)", aid, ok)
			}

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
			if got := parentActor.snapshot(); len(got) != 1 || got[0].msg != (testMsg{ID: 99}) {
				t.Fatalf("parent received %+v, want [{99}]", got)
			}
		})
	})

	t.Run("force_stop_aborts_children_and_grandchildren_backlog_without_stopping_parent", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()
			parent := spawnActor(t, engine, "parent", "f", &recordingActor{})

			gate := make(chan struct{})
			childBlocked := make(chan struct{})
			grandBlocked := make(chan struct{})

			childActor := &recordingActor{
				hook: func(_ *ActorAPI, msg ActorMessage) {
					if msg.(testMsg).ID == 0 {
						close(childBlocked)
						<-gate
					}
				},
			}
			grandActor := &recordingActor{
				hook: func(_ *ActorAPI, msg ActorMessage) {
					if msg.(testMsg).ID == 0 {
						close(grandBlocked)
						<-gate
					}
				},
			}

			if err := parent.Api.SpawnChild(context.Background(), "child", "1", func() ActorI { return childActor }); err != nil {
				t.Fatalf("SpawnChild: %v", err)
			}
			childCell, _ := engine.ActorRegistry.FindActor(context.Background(), "child:1")
			if err := childCell.Api.SpawnChild(context.Background(), "grand", "1", func() ActorI { return grandActor }); err != nil {
				t.Fatalf("SpawnChild(grand): %v", err)
			}
			grandCell, _ := engine.ActorRegistry.FindActor(context.Background(), "grand:1")

			_ = parent.Api.Send(context.Background(), childCell.AID, testMsg{ID: 0})
			_ = parent.Api.Send(context.Background(), grandCell.AID, testMsg{ID: 0})
			<-childBlocked
			<-grandBlocked

			for i := 1; i <= 5; i++ {
				_ = parent.Api.Send(context.Background(), childCell.AID, testMsg{ID: i})
				_ = parent.Api.Send(context.Background(), grandCell.AID, testMsg{ID: i})
			}

			parent.Api.StopChildren(context.Background(), false)
			close(gate)
			<-childCell.Done
			<-grandCell.Done

			if got := len(childActor.snapshot()); got != 1 {
				t.Fatalf("force-stopped child processed %d messages, want 1", got)
			}
			if got := len(grandActor.snapshot()); got != 1 {
				t.Fatalf("force-stopped grandchild processed %d messages, want 1", got)
			}
			if parent.Api.Ctx.Err() != nil {
				t.Fatalf("parent ctx was unexpectedly canceled by StopChildren(false)")
			}

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		})
	})
}

// =============================================================================
// 7. Concurrency & Race Torture (Real OS Threads under -race)
// =============================================================================

func TestActorAPI_Race_ConcurrentRespond_ExactlyOneWins(t *testing.T) {
	t.Parallel()

	t.Run("async_RequestByAID", func(t *testing.T) {
		t.Parallel()

		engine := newTestEngine()

		var respCount atomic.Int32
		respDone := make(chan struct{}, 2)
		requester := &recordingActor{
			hook: func(_ *ActorAPI, msg ActorMessage) {
				if _, ok := msg.(testMsg); ok {
					respCount.Add(1)
					respDone <- struct{}{}
				}
			},
		}

		apiCh := make(chan *ActorAPI, 1)
		responder := &recordingActor{
			hook: func(api *ActorAPI, _ ActorMessage) {
				apiCh <- api
			},
		}

		reqCell := spawnActor(t, engine, "race_req", "1", requester)
		respCell := spawnActor(t, engine, "race_resp", "1", responder)

		if _, err := reqCell.Api.RequestByAID(context.Background(), respCell.AID, testMsg{ID: 1}, 5*time.Second); err != nil {
			t.Fatalf("RequestByAID: %v", err)
		}

		capturedAPI := <-apiCh

		const racers = 32
		start := make(chan struct{})
		var wins, already atomic.Int32
		var wg sync.WaitGroup

		for i := range racers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				err := capturedAPI.Respond(testMsg{ID: id})
				switch {
				case err == nil:
					wins.Add(1)
				case errors.Is(err, ALREADY_RESPONDED):
					already.Add(1)
				default:
					t.Errorf("unexpected Respond error: %v", err)
				}
			}(i)
		}

		close(start)
		wg.Wait()
		<-respDone

		if err := engine.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}

		if wins.Load() != 1 || already.Load() != racers-1 {
			t.Fatalf("concurrent Respond outcomes: wins=%d already=%d, want 1/%d", wins.Load(), already.Load(), racers-1)
		}
		if respCount.Load() != 1 {
			t.Fatalf("requester received %d responses, want 1", respCount.Load())
		}
	})

	t.Run("sync_outer_RequestByAID", func(t *testing.T) {
		t.Parallel()

		engine := newTestEngine()
		apiCh := make(chan *ActorAPI, 1)
		responder := &recordingActor{
			hook: func(api *ActorAPI, _ ActorMessage) {
				apiCh <- api
			},
		}
		respCell := spawnActor(t, engine, "race_sync_resp", "1", responder)

		outerErrCh := make(chan error, 1)
		go func() {
			_, err := engine.RequestByAID(context.Background(), respCell.AID, testMsg{ID: 1}, 5*time.Second)
			outerErrCh <- err
		}()

		capturedAPI := <-apiCh

		const racers = 32
		start := make(chan struct{})
		var wins, already atomic.Int32
		var wg sync.WaitGroup

		for i := range racers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				err := capturedAPI.Respond(testMsg{ID: id})
				switch {
				case err == nil:
					wins.Add(1)
				case errors.Is(err, ALREADY_RESPONDED):
					already.Add(1)
				default:
					t.Errorf("unexpected sync Respond error: %v", err)
				}
			}(i)
		}

		close(start)
		wg.Wait()

		if err := <-outerErrCh; err != nil {
			t.Fatalf("outer RequestByAID failed: %v", err)
		}
		if err := engine.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}

		if wins.Load() != 1 || already.Load() != racers-1 {
			t.Fatalf("concurrent sync Respond: wins=%d already=%d, want 1/%d", wins.Load(), already.Load(), racers-1)
		}
	})
}

func TestActorAPI_Race_ManyActorsRequestRespondAndTimeout(t *testing.T) {
	t.Parallel()

	engine := newTestEngine()

	const (
		numResponders = 4
		numRequesters = 4
		reqsPerActor  = 40
	)

	// Spawn pool of responders: fast reply, delayed reply near timeout, or silent drop.
	var respWG sync.WaitGroup
	responderAIDs := make([]AID, numResponders)
	for i := range numResponders {
		r := &recordingActor{
			hook: func(api *ActorAPI, msg ActorMessage) {
				m := msg.(testMsg)
				switch m.ID % 3 {
				case 0:
					_ = api.Respond(testMsg{ID: m.ID, Body: "fast"})
				case 1:
					respWG.Add(1)
					go func(saved *ActorAPI, id int) {
						defer respWG.Done()
						timer := time.NewTimer(10 * time.Millisecond)
						defer timer.Stop()
						<-timer.C
						_ = saved.Respond(testMsg{ID: id, Body: "delayed"})
					}(api, m.ID)
				case 2:
					// Deliberately drop to force TimeoutResponse.
				}
			},
		}
		cell := spawnActor(t, engine, "mesh_resp", ID(fmt.Sprintf("%d", i)), r)
		responderAIDs[i] = cell.AID
	}

	type tracker struct {
		mu        sync.Mutex
		responses map[uuid.UUID]int
		timeouts  map[uuid.UUID]int
		done      chan struct{}
	}

	trackers := make([]*tracker, numRequesters)
	reqCells := make([]*ActorCell, numRequesters)
	for i := range numRequesters {
		tr := &tracker{
			responses: make(map[uuid.UUID]int, reqsPerActor),
			timeouts:  make(map[uuid.UUID]int, reqsPerActor),
			done:      make(chan struct{}, reqsPerActor*2),
		}
		trackers[i] = tr
		a := &recordingActor{
			hook: func(api *ActorAPI, msg ActorMessage) {
				tr.mu.Lock()
				switch m := msg.(type) {
				case *TimeoutResponse:
					tr.timeouts[m.RequestID]++
					tr.done <- struct{}{}
				case testMsg:
					tr.responses[api.RequestID]++
					tr.done <- struct{}{}
				}
				tr.mu.Unlock()
			},
		}
		reqCells[i] = spawnActor(t, engine, "mesh_req", ID(fmt.Sprintf("%d", i)), a)
	}

	sentIDs := make([][]uuid.UUID, numRequesters)
	start := make(chan struct{})
	var wg sync.WaitGroup

	for i := range numRequesters {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			ids := make([]uuid.UUID, 0, reqsPerActor)
			for j := range reqsPerActor {
				timeout := time.Duration(8+(j%3)*2) * time.Millisecond
				var (
					reqID uuid.UUID
					err   error
				)
				if j%2 == 0 {
					reqID, err = reqCells[idx].Api.RequestByAID(context.Background(), responderAIDs[j%numResponders], testMsg{ID: j}, timeout)
				} else {
					reqID, err = reqCells[idx].Api.RequestByKind(context.Background(), "mesh_resp", testMsg{ID: j}, timeout)
				}
				if errors.Is(err, context.DeadlineExceeded) {
					// Legitimate under extreme CPU pause between createRequest and engine.request;
					// rollback contract still requires uuid.Nil().
					if reqID != uuid.Nil() {
						t.Errorf("requester %d req %d returned non-nil ID %v on DeadlineExceeded", idx, j, reqID)
					}
					continue
				}
				if err != nil {
					t.Errorf("requester %d req %d failed: %v", idx, j, err)
					continue
				}
				ids = append(ids, reqID)
			}
			sentIDs[idx] = ids
		}(i)
	}

	close(start)
	wg.Wait()

	// Wait until every sent request has resolved once.
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for idx := range numRequesters {
		for n := 0; n < len(sentIDs[idx]); n++ {
			select {
			case <-trackers[idx].done:
			case <-deadline.C:
				t.Fatalf("timed out waiting for requester %d resolutions (%d/%d)", idx, n, len(sentIDs[idx]))
			}
		}
	}

	respWG.Wait()

	if err := engine.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	// Verify exact-once resolution invariant across every single request,
	// and ensure every requester's PendingRequests is completely empty.
	for idx := range numRequesters {
		assertPendingEmpty(t, reqCells[idx])
		tr := trackers[idx]
		tr.mu.Lock()
		for _, id := range sentIDs[idx] {
			r := tr.responses[id]
			to := tr.timeouts[id]
			if r+to != 1 {
				t.Fatalf("requester %d req %v: responses=%d timeouts=%d, want sum == 1", idx, id, r, to)
			}
		}
		tr.mu.Unlock()
	}
}

func TestActorAPI_Race_ConcurrentHierarchyOperations(t *testing.T) {
	t.Parallel()

	engine := newTestEngine()
	parent := spawnActor(t, engine, "hier_parent", "1", &recordingActor{})

	start := make(chan struct{})
	var wg sync.WaitGroup

	// Spawners racing to create children.
	for w := range 6 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-start
			for i := range 30 {
				id := ID(fmt.Sprintf("%d-%d", worker, i))
				err := parent.Api.SpawnChild(context.Background(), "hier_child", id, func() ActorI { return &recordingActor{} })
				if err != nil && !errors.Is(err, AID_ALREADY_TAKEN) && !errors.Is(err, PARENT_STOPPING) && !errors.Is(err, ACTOR_SYSTEM_SHUTDOWNING) {
					t.Errorf("unexpected SpawnChild error: %v", err)
				}
			}
		}(w)
	}

	// Concurrent StopChildren callers mixing graceful & force.
	for s := range 4 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			for range 15 {
				parent.Api.StopChildren(context.Background(), idx%2 == 0)
				runtime.Gosched()
			}
		}(s)
	}

	// Concurrent readers inspecting Parent(), Children(), IsChild().
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := range 50 {
				if p, ok := parent.Api.Parent(); ok || p != "" {
					t.Errorf("root Parent() changed: (%q, %v)", p, ok)
				}
				children := parent.Api.Children()
				if len(children) > 0 {
					children[0] = "mutated:copy"
				}
				_, _ = parent.Api.IsChild("hier_child", ID(fmt.Sprintf("0-%d", i%30)))
			}
		}()
	}

	close(start)
	wg.Wait()

	if err := engine.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

// =============================================================================
// 8. Resource & Goroutine Leak Checks
// =============================================================================

func TestActorAPI_NoGoroutineLeak_RequestAndChildCycles(t *testing.T) {
	// Not parallel: measures process-wide runtime.NumGoroutine() delta cleanly.
	runCycle := func() {
		engine := newTestEngine()
		parent := spawnActor(t, engine, "leak_parent", "1", &recordingActor{})

		if err := parent.Api.SpawnChild(context.Background(), "leak_worker", "ok", func() ActorI {
			return &recordingActor{
				hook: func(api *ActorAPI, msg ActorMessage) {
					if m, ok := msg.(testMsg); ok && m.Body == "reply" {
						_ = api.Respond(testMsg{ID: m.ID})
					}
				},
			}
		}); err != nil {
			t.Fatalf("SpawnChild: %v", err)
		}

		// 1. Successful RequestByAID + Respond.
		if _, err := parent.Api.RequestByAID(context.Background(), "leak_worker:ok", testMsg{ID: 1, Body: "reply"}, time.Second); err != nil {
			t.Fatalf("RequestByAID(reply): %v", err)
		}
		// 2. RequestByKind hitting short timeout.
		if _, err := parent.Api.RequestByKind(context.Background(), "leak_worker", testMsg{ID: 2, Body: "drop"}, time.Millisecond); err != nil {
			t.Fatalf("RequestByKind(drop): %v", err)
		}
		// 3. Failed RequestByAID rolling back cleanly.
		if _, err := parent.Api.RequestByAID(context.Background(), "missing:1", testMsg{ID: 3}, time.Second); !errors.Is(err, AID_NOT_FOUND) {
			t.Fatalf("RequestByAID(missing) = %v, want AID_NOT_FOUND", err)
		}

		time.Sleep(2 * time.Millisecond)
		parent.Api.StopChildren(context.Background(), true)

		if err := engine.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}

	for range 4 {
		runCycle()
	}
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	before := runtime.NumGoroutine()

	const cycles = 40
	for range cycles {
		runCycle()
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		runtime.GC()
		after := runtime.NumGoroutine()
		if after <= before+4 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak suspected after %d ActorAPI cycles: before=%d after=%d", cycles, before, after)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// =============================================================================
// 9. Fuzzing: Randomized ActorAPI State Machine with Deterministic Virtual Time
// =============================================================================

func FuzzActorAPIOperations(f *testing.F) {
	// Seed corpus targeting tricky interactions:
	// - request -> respond -> duplicate respond -> advance clock
	// - request -> advance clock -> late respond
	// - spawn child -> check Children/IsChild -> stop children -> re-spawn same ID
	// - error paths with rollback -> advance clock
	f.Add([]byte{1, 3, 3, 9})
	f.Add([]byte{2, 9, 3})
	f.Add([]byte{4, 6, 7, 4, 6})
	f.Add([]byte{4, 5, 8, 6, 1, 2})
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9})
	f.Add([]byte{10, 11, 9})
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, ops []byte) {
		if len(ops) > 48 {
			ops = ops[:48]
		}

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			var (
				mu            sync.Mutex
				respCounts    = make(map[uuid.UUID]int)
				timeoutCounts = make(map[uuid.UUID]int)
				pendingAPIs   []*ActorAPI
			)

			requesterActor := &recordingActor{
				hook: func(api *ActorAPI, msg ActorMessage) {
					mu.Lock()
					defer mu.Unlock()
					switch m := msg.(type) {
					case *TimeoutResponse:
						timeoutCounts[m.RequestID]++
					case testMsg:
						if m.Body == "resp" {
							respCounts[api.RequestID]++
						}
					}
				},
			}
			workerActor := &recordingActor{
				hook: func(api *ActorAPI, msg ActorMessage) {
					if m, ok := msg.(testMsg); ok && m.Body == "req" {
						mu.Lock()
						pendingAPIs = append(pendingAPIs, api)
						mu.Unlock()
					}
				},
			}

			parent := spawnActor(t, engine, "fuzz_parent", "1", requesterActor)
			worker := spawnActor(t, engine, "fuzz_worker", "1", workerActor)

			var (
				sentReqIDs []uuid.UUID
				childSeq   int
			)

			for idx, raw := range ops {
				switch raw % 12 {
				case 0: // Send to worker or unknown AID
					to := worker.AID
					if raw >= 128 {
						to = "missing:aid"
					}
					err := parent.Api.Send(context.Background(), to, testMsg{ID: idx, Body: "send"})
					if to == "missing:aid" && !errors.Is(err, AID_NOT_FOUND) {
						t.Fatalf("op[%d]: Send(missing) = %v, want AID_NOT_FOUND", idx, err)
					}

				case 1: // RequestByAID to worker
					timeout := time.Duration(10*(1+int(raw/12)%4)) * time.Millisecond
					if raw%24 == 1 {
						timeout = 0 // exercise default 5s
					}
					reqID, err := parent.Api.RequestByAID(context.Background(), worker.AID, testMsg{ID: idx, Body: "req"}, timeout)
					if err != nil {
						if reqID != uuid.Nil() {
							t.Fatalf("op[%d]: failed RequestByAID returned non-nil ID %v", idx, reqID)
						}
					} else {
						sentReqIDs = append(sentReqIDs, reqID)
					}

				case 2: // RequestByKind to worker pool
					reqID, err := parent.Api.RequestByKind(context.Background(), "fuzz_worker", testMsg{ID: idx, Body: "req"}, 20*time.Millisecond)
					if err != nil {
						if reqID != uuid.Nil() {
							t.Fatalf("op[%d]: failed RequestByKind returned non-nil ID %v", idx, reqID)
						}
					} else {
						sentReqIDs = append(sentReqIDs, reqID)
					}

				case 3: // Respond on one of the captured request APIs (allows testing double & late Respond)
					synctest.Wait()
					mu.Lock()
					n := len(pendingAPIs)
					var targetAPI *ActorAPI
					if n > 0 {
						targetAPI = pendingAPIs[int(raw)%n]
					}
					mu.Unlock()
					if targetAPI != nil {
						err := targetAPI.Respond(testMsg{ID: idx, Body: "resp"})
						if err != nil &&
							!errors.Is(err, ALREADY_RESPONDED) &&
							!errors.Is(err, context.DeadlineExceeded) &&
							!errors.Is(err, context.Canceled) &&
							!errors.Is(err, MAIL_NOT_SENDED) &&
							!errors.Is(err, AID_NOT_FOUND) {
							t.Fatalf("op[%d]: unexpected Respond error: %v", idx, err)
						}
					}

				case 4: // SpawnChild with explicit or auto ID
					childSeq++
					id := ID(fmt.Sprintf("c%d", childSeq%3))
					if raw >= 128 {
						id = ""
					}
					err := parent.Api.SpawnChild(context.Background(), "fuzz_child", id, func() ActorI { return &recordingActor{} })
					if err != nil && !errors.Is(err, AID_ALREADY_TAKEN) {
						t.Fatalf("op[%d]: unexpected SpawnChild error: %v", idx, err)
					}

				case 5: // SpawnChild with canceled ctx (must fail cleanly)
					cCtx, cCancel := context.WithCancel(context.Background())
					cCancel()
					if err := parent.Api.SpawnChild(cCtx, "fuzz_child", "never", func() ActorI { return &recordingActor{} }); !errors.Is(err, context.Canceled) {
						t.Fatalf("op[%d]: SpawnChild(canceled) = %v, want Canceled", idx, err)
					}

				case 6: // Consistency check between Children(), IsChild(), and Parent()
					if p, ok := parent.Api.Parent(); ok || p != "" {
						t.Fatalf("op[%d]: root Parent() = (%q, %v), want (\"\", false)", idx, p, ok)
					}
					children := parent.Api.Children()
					for _, childAID := range children {
						// Split Kind:ID and verify IsChild agrees.
						childCell, err := engine.ActorRegistry.FindActor(context.Background(), childAID)
						if err != nil {
							continue
						}
						if p, ok := childCell.Api.Parent(); !ok || p != parent.AID {
							t.Fatalf("op[%d]: child %s Parent() = (%q, %v), want (%q, true)", idx, childAID, p, ok, parent.AID)
						}
						rawID := ID(string(childAID)[len(childCell.Kind)+len(KindSeparator):])
						if gotAID, ok := parent.Api.IsChild(childCell.Kind, rawID); !ok || gotAID != childAID {
							t.Fatalf("op[%d]: IsChild(%q, %q) = (%q, %v), want (%q, true)", idx, childCell.Kind, rawID, gotAID, ok, childAID)
						}
					}
					// Mutate copy to verify defensive copy invariant.
					if len(children) > 0 {
						children[0] = "tampered:0"
					}

				case 7: // StopChildren graceful
					parent.Api.StopChildren(context.Background(), true)
					synctest.Wait()

				case 8: // StopChildren force
					parent.Api.StopChildren(context.Background(), false)
					synctest.Wait()

				case 9: // Advance virtual clock
					time.Sleep(25 * time.Millisecond)
					synctest.Wait()

				case 10: // RequestByAID to unknown AID (must rollback cleanly)
					reqID, err := parent.Api.RequestByAID(context.Background(), "missing:aid", testMsg{ID: idx}, 10*time.Millisecond)
					if !errors.Is(err, AID_NOT_FOUND) || reqID != uuid.Nil() {
						t.Fatalf("op[%d]: RequestByAID(missing) = (%v, %v), want (Nil, AID_NOT_FOUND)", idx, reqID, err)
					}

				case 11: // RequestByKind to unknown Kind (must rollback cleanly)
					reqID, err := parent.Api.RequestByKind(context.Background(), "missing_kind", testMsg{ID: idx}, 10*time.Millisecond)
					if !errors.Is(err, GROUP_NOT_FOUND) || reqID != uuid.Nil() {
						t.Fatalf("op[%d]: RequestByKind(missing) = (%v, %v), want (Nil, GROUP_NOT_FOUND)", idx, reqID, err)
					}
				}
			}

			synctest.Wait()
			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}

			// Invariant: Every issued request resolved at most once total (never both response & timeout, never duplicates).
			mu.Lock()
			defer mu.Unlock()
			for i, id := range sentReqIDs {
				r := respCounts[id]
				to := timeoutCounts[id]
				if r > 1 || to > 1 || r+to > 1 {
					t.Fatalf("sentReq[%d] (%v): responses=%d timeouts=%d, violates at-most-once resolution", i, id, r, to)
				}
			}
		})
	})
}
