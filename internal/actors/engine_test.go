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

	actors_config "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/config"
)

// =============================================================================
// 1. GetMailboxSize & CreateActorCell: Contract & Boundary Values
// =============================================================================

func TestActorEngine_GetMailboxSize_And_CreateActorCell(t *testing.T) {
	t.Parallel()

	t.Run("GetMailboxSize_defaults_to_10000_across_configs_and_kinds", func(t *testing.T) {
		t.Parallel()

		cases := []struct {
			name string
			cfg  *actors_config.ActorConfig
			kind Kind
		}{
			{name: "nil_config_empty_kind", cfg: nil, kind: ""},
			{name: "nil_config_unicode_kind", cfg: nil, kind: "маркет_α"},
			{
				name: "non_nil_config_zero_sizes",
				cfg:  &actors_config.ActorConfig{},
				kind: "budget_actor",
			},
			{
				name: "non_nil_config_custom_sizes",
				cfg: &actors_config.ActorConfig{
					Budget:        actors_config.BudgetConfig{MailboxSize: 64},
					MarketManager: actors_config.MarketManagerConfig{MailboxSize: -5},
				},
				kind: "market_manager_actor",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				engine := newTestEngine()
				engine.ActorConfig = tc.cfg

				if got := engine.GetMailboxSize(tc.kind); got != 10000 {
					t.Fatalf("GetMailboxSize(%q) = %d, want 10000", tc.kind, got)
				}
			})
		}
	})

	t.Run("CreateActorCell_wires_all_fields_and_invokes_factory_once", func(t *testing.T) {
		t.Parallel()

		engine := newTestEngine()
		actorCtx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var factoryCalls int
		actor := &recordingActor{}
		cell := engine.CreateActorCell(actorCtx, cancel, "worker", "parent:1", func() ActorI {
			factoryCalls++
			return actor
		})

		if factoryCalls != 1 {
			t.Fatalf("ActorFactory called %d times, want 1", factoryCalls)
		}
		if cell.Kind != "worker" || cell.ParentAID != "parent:1" || cell.AID != "" {
			t.Fatalf("cell identity fields mismatch: Kind=%q ParentAID=%q AID=%q", cell.Kind, cell.ParentAID, cell.AID)
		}
		if cell.Actor != actor {
			t.Fatalf("cell.Actor mismatch")
		}
		if cell.Mailbox.Mails == nil || cap(cell.Mailbox.Mails) != 10000 || len(cell.Mailbox.Mails) != 0 {
			t.Fatalf("cell.Mailbox.Mails cap=%d len=%d, want cap=10000 len=0", cap(cell.Mailbox.Mails), len(cell.Mailbox.Mails))
		}
		if cell.PendingRequests == nil || len(cell.PendingRequests) != 0 || cell.pendingClosed {
			t.Fatalf("cell pending state invalid: mapNil=%v len=%d closed=%v", cell.PendingRequests == nil, len(cell.PendingRequests), cell.pendingClosed)
		}
		if cell.Stopping {
			t.Fatalf("cell.Stopping = true on fresh cell, want false")
		}
		if cell.Api == nil || cell.Api.ActorEngine != engine || cell.Api.ActorCell != cell || cell.Api.Ctx != actorCtx || cell.Api.Self != "" {
			t.Fatalf("cell.Api wiring invalid: %+v", cell.Api)
		}
		if cell.Done == nil {
			t.Fatalf("cell.Done is nil")
		}
		select {
		case <-cell.Done:
			t.Fatalf("cell.Done should be open on fresh cell")
		default:
		}

		// Calling cell.cancel() must cancel actorCtx.
		cell.cancel()
		if !errors.Is(actorCtx.Err(), context.Canceled) {
			t.Fatalf("cell.cancel() did not cancel actorCtx: %v", actorCtx.Err())
		}
	})
}

// =============================================================================
// 2. Spawn & spawn: Lifecycle, Parent-Child Shutdown Order & Error Matrix
// =============================================================================

func TestActorEngine_Spawn_LifecycleAndOrdering(t *testing.T) {
	t.Parallel()

	t.Run("explicit_and_auto_ids_and_ctx_decoupling", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			// Spawn with cancellable caller ctx; canceling it AFTER Spawn must NOT stop the actor.
			spawnCtx, spawnCancel := context.WithCancel(context.Background())
			actor := &recordingActor{}
			if err := engine.Spawn(spawnCtx, "маркет", "2", func() ActorI { return actor }); err != nil {
				t.Fatalf("Spawn(2): %v", err)
			}
			spawnCancel()
			synctest.Wait()

			cell2, err := engine.ActorRegistry.FindActor(context.Background(), "маркет:2")
			if err != nil {
				t.Fatalf("FindActor(маркет:2): %v", err)
			}
			if cell2.ParentAID != "" || cell2.Api.Self != "маркет:2" || cell2.Api.Ctx.Err() != nil {
				t.Fatalf("spawned actor state invalid after caller ctx cancel: parent=%q self=%q ctxErr=%v",
					cell2.ParentAID, cell2.Api.Self, cell2.Api.Ctx.Err())
			}

			// Actor still processes messages after spawnCtx was canceled.
			if err := engine.Send(context.Background(), cell2.AID, testMsg{ID: 42}); err != nil {
				t.Fatalf("Send after spawnCtx cancel: %v", err)
			}

			// Auto-generated IDs must skip taken "2" and assign "1" then "3".
			if err := engine.Spawn(context.Background(), "маркет", "", func() ActorI { return &recordingActor{} }); err != nil {
				t.Fatalf("Spawn(auto1): %v", err)
			}
			if err := engine.Spawn(context.Background(), "маркет", "", func() ActorI { return &recordingActor{} }); err != nil {
				t.Fatalf("Spawn(auto2): %v", err)
			}
			if _, err := engine.ActorRegistry.FindActor(context.Background(), "маркет:1"); err != nil {
				t.Fatalf("expected auto ID маркет:1: %v", err)
			}
			if _, err := engine.ActorRegistry.FindActor(context.Background(), "маркет:3"); err != nil {
				t.Fatalf("expected auto ID маркет:3: %v", err)
			}

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
			if calls := actor.snapshot(); len(calls) != 1 || calls[0].msg != (testMsg{ID: 42}) {
				t.Fatalf("actor calls = %+v, want [{42}]", calls)
			}
		})
	})

	t.Run("parent_cancels_own_ctx_waits_for_children_then_unregisters_and_closes_Done", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			parent := spawnActor(t, engine, "parent", "ord", &recordingActor{})

			childGate := make(chan struct{})
			childInReceive := make(chan struct{})
			childActor := &recordingActor{
				hook: func(_ *ActorAPI, _ ActorMessage) {
					close(childInReceive)
					<-childGate
				},
			}
			if err := parent.Api.SpawnChild(context.Background(), "child", "ord", func() ActorI { return childActor }); err != nil {
				t.Fatalf("SpawnChild: %v", err)
			}
			child, err := engine.ActorRegistry.FindActor(context.Background(), "child:ord")
			if err != nil {
				t.Fatalf("FindActor(child:ord): %v", err)
			}

			// Block child inside Receive.
			if err := engine.Send(context.Background(), child.AID, testMsg{ID: 1}); err != nil {
				t.Fatalf("Send to child: %v", err)
			}
			<-childInReceive

			// Gracefully stop parent + child. Parent's Run exits immediately (empty mailbox),
			// while child remains blocked in Receive.
			engine.Stop(context.Background(), parent, true)
			synctest.Wait()

			// Post-Run invariant 1: parent's ActorCtx MUST already be canceled (cancel() runs right after Run).
			if !errors.Is(parent.Api.Ctx.Err(), context.Canceled) {
				t.Fatalf("parent.Api.Ctx.Err() after Run exited = %v, want Canceled", parent.Api.Ctx.Err())
			}
			// Post-Run invariant 2: parent MUST still wait on <-child.Done before closing parent.Done or unregistering.
			select {
			case <-parent.Done:
				t.Fatalf("parent.Done closed before child finished!")
			default:
			}
			if _, err := engine.ActorRegistry.FindActor(context.Background(), parent.AID); err != nil {
				t.Fatalf("parent unregistered prematurely while child still running: %v", err)
			}

			// Unblock child and wait for parent.Done: child.Done MUST already be closed
			// by the time parent.Done closes (parent awaits <-child.Done before defer close(parent.Done)).
			close(childGate)
			<-parent.Done

			select {
			case <-child.Done:
			default:
				t.Fatalf("parent.Done closed while child.Done is still open")
			}

			// Both parent and child must now be unregistered, allowing immediate re-spawn with same AIDs.
			if _, err := engine.ActorRegistry.FindActor(context.Background(), child.AID); !errors.Is(err, AID_NOT_FOUND) {
				t.Fatalf("child still in registry after Done: %v", err)
			}
			if _, err := engine.ActorRegistry.FindActor(context.Background(), parent.AID); !errors.Is(err, AID_NOT_FOUND) {
				t.Fatalf("parent still in registry after Done: %v", err)
			}

			if err := engine.Spawn(context.Background(), "parent", "ord", func() ActorI { return &recordingActor{} }); err != nil {
				t.Fatalf("re-spawning parent:ord after cleanup failed: %v", err)
			}
			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		})
	})

	t.Run("error_matrix_cancels_actor_ctx_and_starts_no_goroutine", func(t *testing.T) {
		t.Parallel()

		cases := []struct {
			name    string
			run     func(t *testing.T, engine *ActorEngine) error
			wantErr error
		}{
			{
				name: "duplicate_aid",
				run: func(t *testing.T, engine *ActorEngine) error {
					_ = spawnActor(t, engine, "dup", "1", &recordingActor{})
					return engine.Spawn(context.Background(), "dup", "1", func() ActorI { return &recordingActor{} })
				},
				wantErr: AID_ALREADY_TAKEN,
			},
			{
				name: "pre_canceled_ctx",
				run: func(_ *testing.T, engine *ActorEngine) error {
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					return engine.Spawn(ctx, "can", "1", func() ActorI { return &recordingActor{} })
				},
				wantErr: context.Canceled,
			},
			{
				name: "pre_expired_ctx",
				run: func(_ *testing.T, engine *ActorEngine) error {
					ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
					defer cancel()
					time.Sleep(time.Millisecond)
					synctest.Wait()
					return engine.Spawn(ctx, "exp", "1", func() ActorI { return &recordingActor{} })
				},
				wantErr: context.DeadlineExceeded,
			},
			{
				name: "system_shutdowning",
				run: func(t *testing.T, engine *ActorEngine) error {
					if err := engine.Shutdown(context.Background()); err != nil {
						t.Fatalf("Shutdown: %v", err)
					}
					return engine.Spawn(context.Background(), "sd", "1", func() ActorI { return &recordingActor{} })
				},
				wantErr: ACTOR_SYSTEM_SHUTDOWNING,
			},
			{
				name: "parent_not_found",
				run: func(_ *testing.T, engine *ActorEngine) error {
					ghostParent := &ActorCell{AID: "ghost:1"}
					return engine.spawn(context.Background(), ghostParent, "child", "1", func() ActorI { return &recordingActor{} })
				},
				wantErr: PARENT_NOT_FOUND,
			},
			{
				name: "parent_stopping",
				run: func(t *testing.T, engine *ActorEngine) error {
					p, cancel := registerStaticCell(t, engine, "parent", "s", 2)
					defer func() {
						_ = engine.ActorRegistry.unregister(context.Background(), p)
						p.clearPendingRequests()
						cancel()
					}()
					p.stopSelf(context.Background(), true)
					return engine.spawn(context.Background(), p, "child", "1", func() ActorI { return &recordingActor{} })
				},
				wantErr: PARENT_STOPPING,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				synctest.Test(t, func(t *testing.T) {
					engine := newTestEngine()
					err := tc.run(t, engine)
					if !errors.Is(err, tc.wantErr) {
						t.Fatalf("Spawn/spawn err = %v, want %v", err, tc.wantErr)
					}
					if err := engine.Shutdown(context.Background()); err != nil {
						t.Fatalf("Shutdown: %v", err)
					}
				})
			})
		}
	})
}

// =============================================================================
// 3. Send & send: External Fire-and-Forget, Custom From, Error Matrix
// =============================================================================

func TestActorEngine_Send_ContractAndErrorMatrix(t *testing.T) {
	t.Parallel()

	t.Run("external_send_sets_empty_sender_and_internal_send_preserves_from", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()
			targetActor := &recordingActor{}
			target := spawnActor(t, engine, "target", "α1", targetActor)

			if err := engine.Send(context.Background(), target.AID, testMsg{ID: 1, Body: "outer"}); err != nil {
				t.Fatalf("engine.Send: %v", err)
			}
			if err := engine.Send(context.Background(), target.AID, nil); err != nil {
				t.Fatalf("engine.Send(nil): %v", err)
			}
			if err := engine.send(context.Background(), "custom:from", target.AID, testMsg{ID: 2, Body: "inner"}); err != nil {
				t.Fatalf("engine.send: %v", err)
			}

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}

			calls := targetActor.snapshot()
			if len(calls) != 3 {
				t.Fatalf("received %d calls, want 3", len(calls))
			}
			if calls[0].msg != (testMsg{ID: 1, Body: "outer"}) ||
				calls[0].apiSnapshot.Sender != "" ||
				calls[0].apiSnapshot.Self != target.AID ||
				calls[0].apiSnapshot.RequestID != uuid.Nil() ||
				calls[0].apiSnapshot.RequestCtx != nil ||
				calls[0].apiSnapshot.replyTo != nil {
				t.Fatalf("call[0] mismatch: msg=%+v api=%+v", calls[0].msg, calls[0].apiSnapshot)
			}
			if calls[1].msg != nil || calls[1].apiSnapshot.Sender != "" {
				t.Fatalf("call[1] mismatch: msg=%v sender=%q", calls[1].msg, calls[1].apiSnapshot.Sender)
			}
			if calls[2].msg != (testMsg{ID: 2, Body: "inner"}) || calls[2].apiSnapshot.Sender != "custom:from" {
				t.Fatalf("call[2] mismatch: msg=%+v sender=%q", calls[2].msg, calls[2].apiSnapshot.Sender)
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
				name: "canceled_ctx_precedes_unknown_aid",
				setup: func(_ *testing.T, _ *ActorEngine) (context.Context, AID, func()) {
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					return ctx, "missing:1", func() {}
				},
				wantErr: context.Canceled,
			},
			{
				name: "deadline_exceeded_ctx",
				setup: func(_ *testing.T, _ *ActorEngine) (context.Context, AID, func()) {
					ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
					time.Sleep(time.Millisecond)
					synctest.Wait()
					return ctx, "missing:1", cancel
				},
				wantErr: context.DeadlineExceeded,
			},
			{
				name: "unknown_aid",
				setup: func(_ *testing.T, _ *ActorEngine) (context.Context, AID, func()) {
					return context.Background(), "missing:99", func() {}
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
				name: "mailbox_full",
				setup: func(t *testing.T, engine *ActorEngine) (context.Context, AID, func()) {
					c, cancel := registerStaticCell(t, engine, "t", "full", 1)
					_ = c.Send(Mail{Message: testMsg{ID: 0}})
					return context.Background(), c.AID, func() { c.clearPendingRequests(); cancel() }
				},
				wantErr: MAILBOX_IS_FULL,
			},
			{
				name: "graceful_stopping",
				setup: func(t *testing.T, engine *ActorEngine) (context.Context, AID, func()) {
					c, cancel := registerStaticCell(t, engine, "t", "gstop", 2)
					c.stopSelf(context.Background(), true)
					return context.Background(), c.AID, func() { c.clearPendingRequests(); cancel() }
				},
				wantErr: MAIL_NOT_SENDED,
			},
			{
				name: "force_stopping",
				setup: func(t *testing.T, engine *ActorEngine) (context.Context, AID, func()) {
					c, cancel := registerStaticCell(t, engine, "t", "fstop", 2)
					c.stopSelf(context.Background(), false)
					return context.Background(), c.AID, func() { c.clearPendingRequests(); cancel() }
				},
				wantErr: MAIL_NOT_SENDED,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				synctest.Test(t, func(t *testing.T) {
					engine := newTestEngine()
					ctx, to, cleanup := tc.setup(t, engine)
					defer cleanup()

					if err := engine.Send(ctx, to, testMsg{ID: 1}); !errors.Is(err, tc.wantErr) {
						t.Fatalf("engine.Send() err = %v, want %v", err, tc.wantErr)
					}
				})
			})
		}
	})
}

// =============================================================================
// 4. Internal Helpers: createRequest, waitResponse, request, respond
// =============================================================================

func TestActorEngine_RequestHelpers_ContractAndPriorityBias(t *testing.T) {
	t.Parallel()

	t.Run("createRequest_timeout_boundaries_and_ctx_errors", func(t *testing.T) {
		t.Parallel()

		cases := []struct {
			name    string
			timeout time.Duration
			wantDur time.Duration
		}{
			{name: "zero_defaults_to_5s", timeout: 0, wantDur: 5 * time.Second},
			{name: "neg_1ns_defaults_to_5s", timeout: -time.Nanosecond, wantDur: 5 * time.Second},
			{name: "min_int64_defaults_to_5s", timeout: time.Duration(math.MinInt64), wantDur: 5 * time.Second},
			{name: "pos_1ns_preserved", timeout: time.Nanosecond, wantDur: time.Nanosecond},
			{name: "custom_75ms_preserved", timeout: 75 * time.Millisecond, wantDur: 75 * time.Millisecond},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				synctest.Test(t, func(t *testing.T) {
					engine := newTestEngine()
					start := time.Now()

					reqCtx, cancel, reqID, rt, err := engine.createRequest(context.Background(), tc.timeout)
					if err != nil {
						t.Fatalf("createRequest(%v): %v", tc.timeout, err)
					}
					defer cancel()

					if reqID == uuid.Nil() {
						t.Fatalf("createRequest returned uuid.Nil()")
					}
					if rt == nil || rt.replyChan == nil || cap(rt.replyChan) != 1 || rt.ctx != reqCtx || rt.ActorEngine != nil {
						t.Fatalf("outerReplyTo wiring invalid: %+v", rt)
					}
					dl, ok := reqCtx.Deadline()
					if !ok || dl.Sub(start) != tc.wantDur {
						t.Fatalf("deadline = (%v, %v), want +%v", dl.Sub(start), ok, tc.wantDur)
					}
				})
			})
		}

		t.Run("pre_canceled_and_shorter_parent_deadline", func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				engine := newTestEngine()

				cCtx, cCancel := context.WithCancel(context.Background())
				cCancel()
				reqCtx, cancel, reqID, rt, err := engine.createRequest(cCtx, time.Second)
				if reqCtx != nil || cancel != nil || reqID != uuid.Nil() || rt != nil || !errors.Is(err, context.Canceled) {
					t.Fatalf("createRequest(canceled) = (%v, %v, %v, %v, %v), want all nil/Nil + Canceled",
						reqCtx, cancel != nil, reqID, rt, err)
				}

				start := time.Now()
				pCtx, pCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
				defer pCancel()
				rCtx, rCancel, _, _, err := engine.createRequest(pCtx, 5*time.Second)
				if err != nil {
					t.Fatalf("createRequest(shorter parent): %v", err)
				}
				defer rCancel()
				dl, ok := rCtx.Deadline()
				if !ok || dl.Sub(start) != 20*time.Millisecond {
					t.Fatalf("shorter parent deadline = (%v, %v), want +20ms", dl.Sub(start), ok)
				}
			})
		})
	})

	t.Run("waitResponse_favors_buffered_response_over_done_context_even_for_nil_msg", func(t *testing.T) {
		t.Parallel()

		engine := newTestEngine()

		// 200 iterations guarantee Go's random outer select exercises BOTH branches.
		for i := range 200 {
			reqCtx, cancel := context.WithCancel(context.Background())
			rt := outerReplyTo(reqCtx)

			var want ActorMessage = testMsg{ID: i}
			if i%2 == 0 {
				want = nil // explicit nil ActorMessage must still return (nil, nil), NOT ctx.Err()!
			}
			rt.replyChan <- want
			cancel()

			got, err := engine.waitResponse(reqCtx, rt)
			if err != nil || got != want {
				t.Fatalf("iter %d: waitResponse() = (%+v, %v), want (%+v, nil)", i, got, err, want)
			}
		}

		// Empty replyChan + canceled/expired ctx returns exact ctx.Err().
		cCtx, cCancel := context.WithCancel(context.Background())
		cCancel()
		if got, err := engine.waitResponse(cCtx, outerReplyTo(cCtx)); got != nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("waitResponse(empty+canceled) = (%v, %v), want (nil, Canceled)", got, err)
		}

		synctest.Test(t, func(t *testing.T) {
			eCtx, eCancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
			defer eCancel()
			time.Sleep(5 * time.Millisecond)
			synctest.Wait()
			if got, err := engine.waitResponse(eCtx, outerReplyTo(eCtx)); got != nil || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("waitResponse(empty+expired) = (%v, %v), want (nil, DeadlineExceeded)", got, err)
			}
		})
	})

	t.Run("request_checks_RequestCtx_before_sending_to_stopping_or_full_cell", func(t *testing.T) {
		t.Parallel()

		engine := newTestEngine()
		fullStopCell, cancel := registerStaticCell(t, engine, "t", "fs", 1)
		defer cancel()
		defer fullStopCell.clearPendingRequests()
		_ = fullStopCell.Send(Mail{Message: testMsg{ID: 0}})
		fullStopCell.stopSelf(context.Background(), false)

		deadCtx, deadCancel := context.WithCancel(context.Background())
		deadCancel()

		err := engine.request(context.Background(), "from:1", fullStopCell, testMsg{ID: 1}, uuid.NewV7(), deadCtx, outerReplyTo(deadCtx))
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("engine.request(dead RequestCtx) = %v, want context.Canceled", err)
		}
	})

	t.Run("respond_delivers_MailResponse_and_returns_lookup_or_send_errors", func(t *testing.T) {
		t.Parallel()

		engine := newTestEngine()
		target, cancel := registerStaticCell(t, engine, "resp_target", "1", 1)
		defer cancel()
		defer target.clearPendingRequests()

		reqID := uuid.NewV7()
		if err := engine.respond(context.Background(), "sender:1", target.AID, testMsg{ID: 55}, reqID); err != nil {
			t.Fatalf("engine.respond(ok): %v", err)
		}

		// Second respond on cap-1 mailbox -> MAILBOX_IS_FULL.
		if err := engine.respond(context.Background(), "sender:1", target.AID, testMsg{ID: 56}, reqID); !errors.Is(err, MAILBOX_IS_FULL) {
			t.Fatalf("engine.respond(full) = %v, want %v", err, MAILBOX_IS_FULL)
		}

		m := <-target.Mailbox.Mails
		if m.Type != MailResponse || m.From != "sender:1" || m.To != target.AID || m.RequestID != reqID || m.Message != (testMsg{ID: 55}) {
			t.Fatalf("delivered MailResponse mismatch: %+v", m)
		}

		// Stopping target -> MAIL_NOT_SENDED.
		target.stopSelf(context.Background(), true)
		if err := engine.respond(context.Background(), "sender:1", target.AID, testMsg{ID: 57}, reqID); !errors.Is(err, MAIL_NOT_SENDED) {
			t.Fatalf("engine.respond(stopping) = %v, want %v", err, MAIL_NOT_SENDED)
		}

		// Unknown target -> AID_NOT_FOUND.
		if err := engine.respond(context.Background(), "sender:1", "missing:1", testMsg{ID: 58}, reqID); !errors.Is(err, AID_NOT_FOUND) {
			t.Fatalf("engine.respond(missing) = %v, want %v", err, AID_NOT_FOUND)
		}
	})
}

// =============================================================================
// 5. RequestByAID (External Sync): Round-Trip, Timeout, Cancel & Error Matrix
// =============================================================================

func TestActorEngine_RequestByAID_SyncContractAndErrors(t *testing.T) {
	t.Parallel()

	t.Run("sync_roundtrip_cancels_RequestCtx_on_return_and_handles_nil_reply", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			sawAPICh := make(chan ActorAPI, 2)
			responder := &recordingActor{
				hook: func(api *ActorAPI, msg ActorMessage) {
					sawAPICh <- *api
					m := msg.(testMsg)
					if m.Body == "nil_reply" {
						if err := api.Respond(nil); err != nil {
							t.Errorf("Respond(nil): %v", err)
						}
						return
					}
					if err := api.Respond(testMsg{ID: m.ID * 2, Body: "ok"}); err != nil {
						t.Errorf("Respond: %v", err)
					}
				},
			}
			cell := spawnActor(t, engine, "sync_aid", "1", responder)

			start := time.Now()
			resp, err := engine.RequestByAID(context.Background(), cell.AID, testMsg{ID: 21, Body: "ping"}, 150*time.Millisecond)
			if err != nil {
				t.Fatalf("RequestByAID: %v", err)
			}
			if resp != (testMsg{ID: 42, Body: "ok"}) {
				t.Fatalf("resp = %+v, want {42 ok}", resp)
			}

			sawAPI := <-sawAPICh
			// Verify metadata received by target actor.
			if sawAPI.Sender != "" || sawAPI.Self != cell.AID || sawAPI.RequestID == uuid.Nil() || sawAPI.RequestCtx == nil || sawAPI.replyTo == nil {
				t.Fatalf("target API mismatch: %+v", sawAPI)
			}
			dl, ok := sawAPI.RequestCtx.Deadline()
			if !ok || dl.Sub(start) != 150*time.Millisecond {
				t.Fatalf("RequestCtx deadline = (%v, %v), want +150ms", dl.Sub(start), ok)
			}
			// defer cancel() in RequestByAID must have canceled RequestCtx upon return.
			if !errors.Is(sawAPI.RequestCtx.Err(), context.Canceled) {
				t.Fatalf("RequestCtx not canceled after RequestByAID returned: %v", sawAPI.RequestCtx.Err())
			}

			// Nil ActorMessage response must return (nil, nil).
			nilResp, err := engine.RequestByAID(context.Background(), cell.AID, testMsg{Body: "nil_reply"}, time.Second)
			if err != nil || nilResp != nil {
				t.Fatalf("RequestByAID(nil_reply) = (%v, %v), want (nil, nil)", nilResp, err)
			}

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		})
	})

	t.Run("exact_timeout_default_5s_and_midflight_caller_cancel", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()
			capturedReqCtxCh := make(chan context.Context, 2)
			silent := &recordingActor{
				hook: func(api *ActorAPI, _ ActorMessage) {
					capturedReqCtxCh <- api.RequestCtx
				},
			}
			cell := spawnActor(t, engine, "sync_aid", "silent", silent)

			// 1. Default 5s timeout (Timeout <= 0).
			start := time.Now()
			resp, err := engine.RequestByAID(context.Background(), cell.AID, testMsg{ID: 1}, 0)
			elapsed := time.Since(start)
			if resp != nil || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("RequestByAID(default timeout) = (%v, %v), want (nil, DeadlineExceeded)", resp, err)
			}
			if elapsed != 5*time.Second {
				t.Fatalf("elapsed = %v, want exact 5s", elapsed)
			}
			capturedReqCtx1 := <-capturedReqCtxCh
			if !errors.Is(capturedReqCtx1.Err(), context.DeadlineExceeded) {
				t.Fatalf("target RequestCtx.Err() = %v, want DeadlineExceeded", capturedReqCtx1.Err())
			}

			// 2. Mid-flight caller ctx cancellation.
			callCtx, callCancel := context.WithCancel(context.Background())
			resCh := make(chan error, 1)
			go func() {
				_, e := engine.RequestByAID(callCtx, cell.AID, testMsg{ID: 2}, 10*time.Second)
				resCh <- e
			}()

			capturedReqCtx2 := <-capturedReqCtxCh
			time.Sleep(30 * time.Millisecond)
			synctest.Wait()
			callCancel()

			if err := <-resCh; !errors.Is(err, context.Canceled) {
				t.Fatalf("RequestByAID(mid-flight cancel) = %v, want Canceled", err)
			}
			if !errors.Is(capturedReqCtx2.Err(), context.Canceled) {
				t.Fatalf("target RequestCtx.Err() after caller cancel = %v, want Canceled", capturedReqCtx2.Err())
			}

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		})
	})

	t.Run("error_matrix", func(t *testing.T) {
		t.Parallel()

		cases := []struct {
			name    string
			setup   func(t *testing.T, engine *ActorEngine) (context.Context, AID, func())
			wantErr error
		}{
			{
				name: "pre_canceled_ctx_precedes_unknown_aid",
				setup: func(_ *testing.T, _ *ActorEngine) (context.Context, AID, func()) {
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					return ctx, "missing:1", func() {}
				},
				wantErr: context.Canceled,
			},
			{
				name: "pre_expired_ctx",
				setup: func(_ *testing.T, _ *ActorEngine) (context.Context, AID, func()) {
					ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
					time.Sleep(time.Millisecond)
					synctest.Wait()
					return ctx, "missing:1", cancel
				},
				wantErr: context.DeadlineExceeded,
			},
			{
				name: "unknown_aid",
				setup: func(_ *testing.T, _ *ActorEngine) (context.Context, AID, func()) {
					return context.Background(), "missing:404", func() {}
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
					c, cancel := registerStaticCell(t, engine, "t", "full", 1)
					_ = c.Send(Mail{Message: testMsg{ID: 0}})
					return context.Background(), c.AID, func() { c.clearPendingRequests(); cancel() }
				},
				wantErr: MAILBOX_IS_FULL,
			},
			{
				name: "target_graceful_stopping",
				setup: func(t *testing.T, engine *ActorEngine) (context.Context, AID, func()) {
					c, cancel := registerStaticCell(t, engine, "t", "gstop", 2)
					c.stopSelf(context.Background(), true)
					return context.Background(), c.AID, func() { c.clearPendingRequests(); cancel() }
				},
				wantErr: MAIL_NOT_SENDED,
			},
			{
				name: "target_force_stopping",
				setup: func(t *testing.T, engine *ActorEngine) (context.Context, AID, func()) {
					c, cancel := registerStaticCell(t, engine, "t", "fstop", 2)
					c.stopSelf(context.Background(), false)
					return context.Background(), c.AID, func() { c.clearPendingRequests(); cancel() }
				},
				wantErr: MAIL_NOT_SENDED,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				synctest.Test(t, func(t *testing.T) {
					engine := newTestEngine()
					ctx, to, cleanup := tc.setup(t, engine)
					defer cleanup()

					resp, err := engine.RequestByAID(ctx, to, testMsg{ID: 1}, 50*time.Millisecond)
					if resp != nil || !errors.Is(err, tc.wantErr) {
						t.Fatalf("RequestByAID() = (%v, %v), want (nil, %v)", resp, err, tc.wantErr)
					}
				})
			})
		}
	})
}

// =============================================================================
// 6. RequestByKind (External Sync): Routing, Timeout, Cancel & Error Matrix
// =============================================================================

func TestActorEngine_RequestByKind_SyncRoutingAndErrors(t *testing.T) {
	t.Parallel()

	t.Run("routes_to_least_loaded_non_stopping_member_and_supports_custom_router", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			busyCell, busyCancel := registerStaticCell(t, engine, "sync_pool", "busy", 8)
			defer busyCancel()
			defer busyCell.clearPendingRequests()
			for i := range 3 {
				_ = busyCell.Send(Mail{Message: testMsg{ID: i}})
			}

			stopCell, stopCancel := registerStaticCell(t, engine, "sync_pool", "stopping", 8)
			defer stopCancel()
			defer stopCell.clearPendingRequests()
			stopCell.stopSelf(context.Background(), true)

			sawAPICh := make(chan ActorAPI, 2)
			idleActor := &recordingActor{
				hook: func(api *ActorAPI, msg ActorMessage) {
					sawAPICh <- *api
					m := msg.(testMsg)
					if m.Body == "silent" {
						return
					}
					_ = api.Respond(testMsg{ID: m.ID + 10, Body: string(api.Self)})
				},
			}
			idleCell := spawnActor(t, engine, "sync_pool", "idle", idleActor)

			resp, err := engine.RequestByKind(context.Background(), "sync_pool", testMsg{ID: 5}, 100*time.Millisecond)
			if err != nil {
				t.Fatalf("RequestByKind: %v", err)
			}
			if resp != (testMsg{ID: 15, Body: string(idleCell.AID)}) {
				t.Fatalf("resp = %+v, want {15 %s}", resp, idleCell.AID)
			}
			saw := <-sawAPICh
			if saw.Sender != "" {
				t.Fatalf("outer RequestByKind Sender = %q, want empty", saw.Sender)
			}
			if !errors.Is(saw.RequestCtx.Err(), context.Canceled) {
				t.Fatalf("RequestCtx not canceled after RequestByKind returned: %v", saw.RequestCtx.Err())
			}

			// Timeout on default 5s when Timeout <= 0.
			start := time.Now()
			if r, err := engine.RequestByKind(context.Background(), "sync_pool", testMsg{Body: "silent"}, -time.Second); r != nil || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("RequestByKind(default timeout) = (%v, %v), want (nil, DeadlineExceeded)", r, err)
			}
			if time.Since(start) != 5*time.Second {
				t.Fatalf("default timeout elapsed = %v, want 5s", time.Since(start))
			}

			_ = engine.ActorRegistry.unregister(context.Background(), busyCell)
			_ = engine.ActorRegistry.unregister(context.Background(), stopCell)
			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		})
	})

	t.Run("error_matrix", func(t *testing.T) {
		t.Parallel()

		routerErr := errors.New("custom sync router failure")

		cases := []struct {
			name    string
			setup   func(t *testing.T, engine *ActorEngine) (context.Context, Kind, func())
			wantErr error
		}{
			{
				name: "pre_canceled_ctx_precedes_unknown_kind",
				setup: func(_ *testing.T, _ *ActorEngine) (context.Context, Kind, func()) {
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					return ctx, "missing_kind", func() {}
				},
				wantErr: context.Canceled,
			},
			{
				name: "pre_expired_ctx",
				setup: func(_ *testing.T, _ *ActorEngine) (context.Context, Kind, func()) {
					ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
					time.Sleep(time.Millisecond)
					synctest.Wait()
					return ctx, "missing_kind", cancel
				},
				wantErr: context.DeadlineExceeded,
			},
			{
				name: "unknown_kind",
				setup: func(_ *testing.T, _ *ActorEngine) (context.Context, Kind, func()) {
					return context.Background(), "no_such_kind", func() {}
				},
				wantErr: GROUP_NOT_FOUND,
			},
			{
				name: "empty_kind",
				setup: func(_ *testing.T, _ *ActorEngine) (context.Context, Kind, func()) {
					return context.Background(), "", func() {}
				},
				wantErr: GROUP_NOT_FOUND,
			},
			{
				name: "empty_group_after_unregister",
				setup: func(t *testing.T, engine *ActorEngine) (context.Context, Kind, func()) {
					c, cancel := registerStaticCell(t, engine, "empty_k", "1", 2)
					c.clearPendingRequests()
					cancel()
					_ = engine.ActorRegistry.unregister(context.Background(), c)
					return context.Background(), "empty_k", func() {}
				},
				wantErr: NO_AVAILABLE_ACTORS,
			},
			{
				name: "all_members_stopping",
				setup: func(t *testing.T, engine *ActorEngine) (context.Context, Kind, func()) {
					c, cancel := registerStaticCell(t, engine, "all_stop_k", "1", 2)
					c.stopSelf(context.Background(), true)
					return context.Background(), "all_stop_k", func() { c.clearPendingRequests(); cancel() }
				},
				wantErr: NO_AVAILABLE_ACTORS,
			},
			{
				name: "selected_member_full",
				setup: func(t *testing.T, engine *ActorEngine) (context.Context, Kind, func()) {
					c, cancel := registerStaticCell(t, engine, "full_k", "1", 1)
					_ = c.Send(Mail{Message: testMsg{ID: 0}})
					return context.Background(), "full_k", func() { c.clearPendingRequests(); cancel() }
				},
				wantErr: MAILBOX_IS_FULL,
			},
			{
				name: "custom_router_error",
				setup: func(t *testing.T, engine *ActorEngine) (context.Context, Kind, func()) {
					c, cancel := registerStaticCell(t, engine, "err_k", "1", 2)
					engine.ActorRegistry.Mutex.Lock()
					engine.ActorRegistry.Groups["err_k"].RouterMethod = func(_ []*ActorCell) (*ActorCell, error) {
						return nil, routerErr
					}
					engine.ActorRegistry.Mutex.Unlock()
					return context.Background(), "err_k", func() { c.clearPendingRequests(); cancel() }
				},
				wantErr: routerErr,
			},
			{
				name: "custom_router_returns_stopping_cell",
				setup: func(t *testing.T, engine *ActorEngine) (context.Context, Kind, func()) {
					c, cancel := registerStaticCell(t, engine, "bad_k", "1", 2)
					stopped, sCancel := registerStaticCell(t, engine, "stopped_other", "1", 2)
					stopped.stopSelf(context.Background(), false)
					engine.ActorRegistry.Mutex.Lock()
					engine.ActorRegistry.Groups["bad_k"].RouterMethod = func(_ []*ActorCell) (*ActorCell, error) {
						return stopped, nil
					}
					engine.ActorRegistry.Mutex.Unlock()
					return context.Background(), "bad_k", func() {
						c.clearPendingRequests()
						stopped.clearPendingRequests()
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
					ctx, kind, cleanup := tc.setup(t, engine)
					defer cleanup()

					resp, err := engine.RequestByKind(ctx, kind, testMsg{ID: 1}, 50*time.Millisecond)
					if resp != nil || !errors.Is(err, tc.wantErr) {
						t.Fatalf("RequestByKind(%q) = (%v, %v), want (nil, %v)", kind, resp, err, tc.wantErr)
					}
				})
			})
		}
	})
}

// =============================================================================
// 7. Stop, StopChildren, WaitStopping: Tree Semantics, Escalation & Timeout
// =============================================================================

func TestActorEngine_Stop_And_WaitStopping(t *testing.T) {
	t.Parallel()

	t.Run("Stop_graceful_drains_3_level_tree_and_leaves_sibling_tree_alive", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			gate := make(chan struct{})
			rootBlocked := make(chan struct{})
			rootActor := &recordingActor{
				hook: func(_ *ActorAPI, msg ActorMessage) {
					if msg.(testMsg).ID == 0 {
						close(rootBlocked)
						<-gate
					}
				},
			}
			childActor := &recordingActor{}
			grandActor := &recordingActor{}
			siblingActor := &recordingActor{}

			root := spawnActor(t, engine, "tree", "root", rootActor)
			sibling := spawnActor(t, engine, "tree", "sibling", siblingActor)

			if err := root.Api.SpawnChild(context.Background(), "lvl1", "1", func() ActorI { return childActor }); err != nil {
				t.Fatalf("SpawnChild lvl1: %v", err)
			}
			child, _ := engine.ActorRegistry.FindActor(context.Background(), "lvl1:1")
			if err := child.Api.SpawnChild(context.Background(), "lvl2", "1", func() ActorI { return grandActor }); err != nil {
				t.Fatalf("SpawnChild lvl2: %v", err)
			}
			grand, _ := engine.ActorRegistry.FindActor(context.Background(), "lvl2:1")

			// Queue work across all 3 levels.
			_ = engine.Send(context.Background(), root.AID, testMsg{ID: 0})
			<-rootBlocked
			for i := 1; i <= 3; i++ {
				_ = engine.Send(context.Background(), root.AID, testMsg{ID: i})
				_ = engine.Send(context.Background(), child.AID, testMsg{ID: i})
				_ = engine.Send(context.Background(), grand.AID, testMsg{ID: i})
			}

			// Idempotent double Stop(graceful=true) on root.
			engine.Stop(context.Background(), root, true)
			engine.Stop(context.Background(), root, true)
			close(gate)

			if err := engine.WaitStopping(context.Background(), grand, child, root); err != nil {
				t.Fatalf("WaitStopping: %v", err)
			}

			if len(rootActor.snapshot()) != 4 || len(childActor.snapshot()) != 3 || len(grandActor.snapshot()) != 3 {
				t.Fatalf("graceful tree drain counts = (%d, %d, %d), want (4, 3, 3)",
					len(rootActor.snapshot()), len(childActor.snapshot()), len(grandActor.snapshot()))
			}
			for _, aid := range []AID{root.AID, child.AID, grand.AID} {
				if _, err := engine.ActorRegistry.FindActor(context.Background(), aid); !errors.Is(err, AID_NOT_FOUND) {
					t.Fatalf("stopped tree member %s still registered: %v", aid, err)
				}
			}

			// Sibling tree must remain completely unaffected.
			if err := engine.Send(context.Background(), sibling.AID, testMsg{ID: 99}); err != nil {
				t.Fatalf("sibling unexpectedly affected by Stop(root): %v", err)
			}
			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
			if calls := siblingActor.snapshot(); len(calls) != 1 || calls[0].msg != (testMsg{ID: 99}) {
				t.Fatalf("sibling calls = %+v, want [{99}]", calls)
			}
		})
	})

	t.Run("Stop_force_and_graceful_to_force_escalation_abort_backlog", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			gate := make(chan struct{})
			pBlocked := make(chan struct{})
			cBlocked := make(chan struct{})

			pActor := &recordingActor{
				hook: func(_ *ActorAPI, msg ActorMessage) {
					if msg.(testMsg).ID == 0 {
						close(pBlocked)
						<-gate
					}
				},
			}
			cActor := &recordingActor{
				hook: func(_ *ActorAPI, msg ActorMessage) {
					if msg.(testMsg).ID == 0 {
						close(cBlocked)
						<-gate
					}
				},
			}

			parent := spawnActor(t, engine, "esc", "p", pActor)
			if err := parent.Api.SpawnChild(context.Background(), "esc", "c", func() ActorI { return cActor }); err != nil {
				t.Fatalf("SpawnChild: %v", err)
			}
			child, _ := engine.ActorRegistry.FindActor(context.Background(), "esc:c")

			_ = engine.Send(context.Background(), parent.AID, testMsg{ID: 0})
			_ = engine.Send(context.Background(), child.AID, testMsg{ID: 0})
			<-pBlocked
			<-cBlocked

			for i := 1; i <= 5; i++ {
				_ = engine.Send(context.Background(), parent.AID, testMsg{ID: i})
				_ = engine.Send(context.Background(), child.AID, testMsg{ID: i})
			}

			// First graceful, then escalate to force before unblocking.
			engine.Stop(context.Background(), parent, true)
			engine.Stop(context.Background(), parent, false)

			if !errors.Is(parent.Api.Ctx.Err(), context.Canceled) || !errors.Is(child.Api.Ctx.Err(), context.Canceled) {
				t.Fatalf("escalation failed to cancel both parent and child ctx")
			}

			close(gate)
			if err := engine.WaitStopping(context.Background(), parent, child); err != nil {
				t.Fatalf("WaitStopping: %v", err)
			}

			if len(pActor.snapshot()) != 1 || len(cActor.snapshot()) != 1 {
				t.Fatalf("escalated force stop should abort backlog; got parent=%d child=%d, want 1/1",
					len(pActor.snapshot()), len(cActor.snapshot()))
			}
			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		})
	})

	t.Run("WaitStopping_empty_out_of_order_duplicates_and_ctx_interrupt", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			// 0 cells returns nil even with pre-canceled ctx.
			preCanceled, preCancel := context.WithCancel(context.Background())
			preCancel()
			if err := engine.WaitStopping(preCanceled); err != nil {
				t.Fatalf("WaitStopping(0 cells) = %v, want nil", err)
			}

			// Out-of-order completion + duplicate cell pointers.
			c1 := &ActorCell{Done: make(chan struct{})}
			c2 := &ActorCell{Done: make(chan struct{})}
			c3 := &ActorCell{Done: make(chan struct{})}

			go func() {
				time.Sleep(10 * time.Millisecond)
				close(c3.Done)
				time.Sleep(10 * time.Millisecond)
				close(c1.Done)
				time.Sleep(10 * time.Millisecond)
				close(c2.Done)
			}()

			start := time.Now()
			if err := engine.WaitStopping(context.Background(), c1, c2, c2, c3, c1); err != nil {
				t.Fatalf("WaitStopping(out-of-order): %v", err)
			}
			if elapsed := time.Since(start); elapsed != 30*time.Millisecond {
				t.Fatalf("WaitStopping elapsed = %v, want 30ms", elapsed)
			}

			// Context deadline exceeded while blocked on second cell (first already done).
			doneCell := &ActorCell{Done: make(chan struct{})}
			close(doneCell.Done)
			stuckCell := &ActorCell{Done: make(chan struct{})}

			toCtx, toCancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
			defer toCancel()
			if err := engine.WaitStopping(toCtx, doneCell, stuckCell); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("WaitStopping(timeout) = %v, want DeadlineExceeded", err)
			}

			// Context canceled while blocked on stuckCell.
			cCtx, cCancel := context.WithCancel(context.Background())
			go func() {
				time.Sleep(5 * time.Millisecond)
				cCancel()
			}()
			if err := engine.WaitStopping(cCtx, stuckCell); !errors.Is(err, context.Canceled) {
				t.Fatalf("WaitStopping(cancel) = %v, want Canceled", err)
			}
		})
	})
}

// =============================================================================
// 8. Shutdown: Empty, Graceful Multi-Tree, Timeout/Cancel Escalation & Idempotency
// =============================================================================

func TestActorEngine_Shutdown_ContractEscalationAndIdempotency(t *testing.T) {
	t.Parallel()

	t.Run("empty_engine_sets_IsShutdown_and_blocks_future_Spawn", func(t *testing.T) {
		t.Parallel()

		engine := newTestEngine()
		if err := engine.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown(empty): %v", err)
		}
		// Double shutdown is idempotent.
		if err := engine.Shutdown(context.Background()); err != nil {
			t.Fatalf("second Shutdown(empty): %v", err)
		}
		if err := engine.Spawn(context.Background(), "after", "1", func() ActorI { return &recordingActor{} }); !errors.Is(err, ACTOR_SYSTEM_SHUTDOWNING) {
			t.Fatalf("Spawn after Shutdown = %v, want %v", err, ACTOR_SYSTEM_SHUTDOWNING)
		}
	})

	t.Run("graceful_shutdown_drains_all_trees_and_empties_registry", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			var totalProcessed atomic.Int32
			makeCountingActor := func() *recordingActor {
				return &recordingActor{
					hook: func(_ *ActorAPI, _ ActorMessage) {
						totalProcessed.Add(1)
					},
				}
			}

			r1 := spawnActor(t, engine, "root", "1", makeCountingActor())
			r2 := spawnActor(t, engine, "root", "2", makeCountingActor())
			_ = r1.Api.SpawnChild(context.Background(), "child", "1", func() ActorI { return makeCountingActor() })
			_ = r1.Api.SpawnChild(context.Background(), "child", "2", func() ActorI { return makeCountingActor() })
			c1, _ := engine.ActorRegistry.FindActor(context.Background(), "child:1")
			_ = c1.Api.SpawnChild(context.Background(), "grand", "1", func() ActorI { return makeCountingActor() })

			allAIDs := []AID{r1.AID, r2.AID, "child:1", "child:2", "grand:1"}
			const msgsEach = 20
			for _, aid := range allAIDs {
				for i := range msgsEach {
					if err := engine.Send(context.Background(), aid, testMsg{ID: i}); err != nil {
						t.Fatalf("Send(%s, %d): %v", aid, i, err)
					}
				}
			}

			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}

			if got, want := int(totalProcessed.Load()), len(allAIDs)*msgsEach; got != want {
				t.Fatalf("Shutdown drained %d messages, want %d", got, want)
			}
			if rem := engine.ActorRegistry.GetAllCells(context.Background()); len(rem) != 0 {
				t.Fatalf("registry not empty after Shutdown: %d actors remain", len(rem))
			}

			// Second Shutdown is a safe no-op.
			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("second Shutdown: %v", err)
			}
		})
	})

	t.Run("shutdown_timeout_escalates_to_force_stop_and_second_shutdown_finishes", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			// Actor 1 blocks until its Api.Ctx is canceled (reacts to force escalation!).
			inSlow := make(chan struct{})
			ctxReactActor := &recordingActor{
				hook: func(api *ActorAPI, msg ActorMessage) {
					if msg.(testMsg).ID == 0 {
						close(inSlow)
						<-api.Ctx.Done()
					}
				},
			}
			// Actor 2 finishes immediately.
			fastActor := &recordingActor{}

			slowCell := spawnActor(t, engine, "sd", "slow", ctxReactActor)
			fastCell := spawnActor(t, engine, "sd", "fast", fastActor)

			_ = engine.Send(context.Background(), slowCell.AID, testMsg{ID: 0})
			<-inSlow
			// Queue trailing messages that must NOT be processed once force escalation kicks in.
			for i := 1; i <= 5; i++ {
				_ = engine.Send(context.Background(), slowCell.AID, testMsg{ID: i})
			}
			_ = engine.Send(context.Background(), fastCell.AID, testMsg{ID: 1})

			sdCtx, sdCancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
			defer sdCancel()

			err := engine.Shutdown(sdCtx)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Shutdown(timeout) err = %v, want DeadlineExceeded", err)
			}
			// Escalation must have canceled slowCell's Api.Ctx immediately!
			if !errors.Is(slowCell.Api.Ctx.Err(), context.Canceled) {
				t.Fatalf("slowCell.Api.Ctx.Err() after Shutdown timeout = %v, want Canceled", slowCell.Api.Ctx.Err())
			}

			// A follow-up Shutdown(Background) now waits cleanly until slowCell exits & unregisters.
			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("follow-up Shutdown: %v", err)
			}
			if got := len(ctxReactActor.snapshot()); got != 1 {
				t.Fatalf("force-escalated slow actor processed %d messages, want 1", got)
			}
			if got := len(fastActor.snapshot()); got != 1 {
				t.Fatalf("fast actor processed %d messages, want 1", got)
			}
			if rem := engine.ActorRegistry.GetAllCells(context.Background()); len(rem) != 0 {
				t.Fatalf("registry still holds %d cells after follow-up Shutdown", len(rem))
			}
		})
	})

	t.Run("shutdown_manual_cancel_escalates_to_force_stop", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			inBlocked := make(chan struct{})
			blockedActor := &recordingActor{
				hook: func(api *ActorAPI, _ ActorMessage) {
					close(inBlocked)
					<-api.Ctx.Done()
				},
			}
			cell := spawnActor(t, engine, "sd_can", "1", blockedActor)
			_ = engine.Send(context.Background(), cell.AID, testMsg{ID: 0})
			<-inBlocked

			sdCtx, sdCancel := context.WithCancel(context.Background())
			errCh := make(chan error, 1)
			go func() {
				errCh <- engine.Shutdown(sdCtx)
			}()

			time.Sleep(10 * time.Millisecond)
			synctest.Wait()
			sdCancel()

			if err := <-errCh; !errors.Is(err, context.Canceled) {
				t.Fatalf("Shutdown(cancel) err = %v, want Canceled", err)
			}
			<-cell.Done
			if rem := engine.ActorRegistry.GetAllCells(context.Background()); len(rem) != 0 {
				t.Fatalf("registry not empty after escalated cell exited: %d", len(rem))
			}
		})
	})
}

// =============================================================================
// 9. Concurrency & Race Torture (Real OS Threads under -race)
// =============================================================================

func TestActorEngine_Race_ConcurrentSpawnSendRequestsAndShutdown(t *testing.T) {
	t.Parallel()

	for round := range 5 {
		engine := newTestEngine()

		// Seed an echo pool so Send / RequestByAID / RequestByKind have active targets.
		for i := range 4 {
			_ = spawnActor(t, engine, "echo", ID(fmt.Sprintf("%d", i)), &recordingActor{
				hook: func(api *ActorAPI, msg ActorMessage) {
					if api.replyTo != nil {
						_ = api.Respond(msg)
					}
				},
			})
		}

		start := make(chan struct{})
		var wg sync.WaitGroup

		// Concurrent Spawners (with explicit and auto IDs).
		for s := range 4 {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				<-start
				for i := range 25 {
					id := ID("")
					if i%2 == 0 {
						id = ID(fmt.Sprintf("w%d-%d", worker, i))
					}
					err := engine.Spawn(context.Background(), "dyn", id, func() ActorI { return &recordingActor{} })
					if err != nil && !errors.Is(err, ACTOR_SYSTEM_SHUTDOWNING) && !errors.Is(err, AID_ALREADY_TAKEN) {
						t.Errorf("round %d: unexpected Spawn error: %v", round, err)
					}
				}
			}(s)
		}

		// Concurrent external Senders.
		for s := range 4 {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				<-start
				for i := range 60 {
					to := SetAID("echo", ID(fmt.Sprintf("%d", (worker+i)%4)))
					err := engine.Send(context.Background(), to, testMsg{ID: i})
					if err != nil &&
						!errors.Is(err, AID_NOT_FOUND) &&
						!errors.Is(err, MAILBOX_IS_FULL) &&
						!errors.Is(err, MAIL_NOT_SENDED) {
						t.Errorf("round %d: unexpected Send error: %v", round, err)
					}
				}
			}(s)
		}

		// Concurrent external sync RequestByAID and RequestByKind callers.
		for r := range 4 {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				<-start
				for i := range 30 {
					var (
						resp ActorMessage
						err  error
					)
					want := testMsg{ID: worker*100 + i}
					if i%2 == 0 {
						to := SetAID("echo", ID(fmt.Sprintf("%d", (worker+i)%4)))
						resp, err = engine.RequestByAID(context.Background(), to, want, 50*time.Millisecond)
					} else {
						resp, err = engine.RequestByKind(context.Background(), "echo", want, 50*time.Millisecond)
					}
					if err == nil {
						if resp != want {
							t.Errorf("round %d: echo resp = %+v, want %+v", round, resp, want)
						}
						continue
					}
					if !errors.Is(err, AID_NOT_FOUND) &&
						!errors.Is(err, GROUP_NOT_FOUND) &&
						!errors.Is(err, NO_AVAILABLE_ACTORS) &&
						!errors.Is(err, MAILBOX_IS_FULL) &&
						!errors.Is(err, MAIL_NOT_SENDED) &&
						!errors.Is(err, context.DeadlineExceeded) &&
						!errors.Is(err, context.Canceled) {
						t.Errorf("round %d: unexpected sync Request error: %v", round, err)
					}
				}
			}(r)
		}

		// Concurrent Shutdown callers racing with all of the above.
		for range 3 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				time.Sleep(2 * time.Millisecond)
				if err := engine.Shutdown(context.Background()); err != nil {
					t.Errorf("round %d: Shutdown error: %v", round, err)
				}
			}()
		}

		close(start)
		wg.Wait()

		if rem := engine.ActorRegistry.GetAllCells(context.Background()); len(rem) != 0 {
			t.Fatalf("round %d: %d actors remained in registry after Shutdown", round, len(rem))
		}
		if err := engine.Spawn(context.Background(), "post", "1", func() ActorI { return &recordingActor{} }); !errors.Is(err, ACTOR_SYSTEM_SHUTDOWNING) {
			t.Fatalf("round %d: Spawn after Shutdown = %v, want %v", round, err, ACTOR_SYSTEM_SHUTDOWNING)
		}
	}
}

func TestActorEngine_Race_ConcurrentStopAndWaitStopping(t *testing.T) {
	t.Parallel()

	engine := newTestEngine()
	roots := make([]*ActorCell, 6)
	for i := range roots {
		r := spawnActor(t, engine, "rstop", ID(fmt.Sprintf("%d", i)), &recordingActor{})
		roots[i] = r
		for c := range 3 {
			_ = r.Api.SpawnChild(context.Background(), "cstop", ID(fmt.Sprintf("%d-%d", i, c)), func() ActorI { return &recordingActor{} })
		}
	}

	start := make(chan struct{})
	var wg sync.WaitGroup

	// Concurrent Stop callers mixing graceful & force across overlapping roots.
	for i := range 12 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			for _, r := range roots {
				engine.Stop(context.Background(), r, idx%2 == 0)
			}
		}(i)
	}

	// Concurrent WaitStopping callers.
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := engine.WaitStopping(context.Background(), roots...); err != nil {
				t.Errorf("WaitStopping failed: %v", err)
			}
		}()
	}

	close(start)
	wg.Wait()

	if rem := engine.ActorRegistry.GetAllCells(context.Background()); len(rem) != 0 {
		t.Fatalf("%d cells remained after all roots stopped", len(rem))
	}
	if err := engine.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

// =============================================================================
// 10. Resource & Goroutine Leak Checks
// =============================================================================

func TestActorEngine_NoGoroutineLeak_FullLifecycleCycles(t *testing.T) {
	// Not parallel: measures process-wide runtime.NumGoroutine() cleanly.
	runCycle := func(forceEscalation bool) {
		engine := newTestEngine()

		var blockedGate chan struct{}
		if forceEscalation {
			blockedGate = make(chan struct{})
		}

		root := spawnActor(t, engine, "eng_leak", "root", &recordingActor{
			hook: func(api *ActorAPI, msg ActorMessage) {
				m, ok := msg.(testMsg)
				if !ok {
					return
				}
				switch m.Body {
				case "echo":
					_ = api.Respond(m)
				case "block":
					<-api.Ctx.Done()
					close(blockedGate)
				}
			},
		})
		_ = root.Api.SpawnChild(context.Background(), "eng_leak_child", "1", func() ActorI { return &recordingActor{} })

		// 1. Successful sync RequestByAID.
		if _, err := engine.RequestByAID(context.Background(), root.AID, testMsg{ID: 1, Body: "echo"}, time.Second); err != nil {
			t.Fatalf("RequestByAID(echo): %v", err)
		}
		// 2. Sync RequestByKind hitting short timeout.
		if _, err := engine.RequestByKind(context.Background(), "eng_leak", testMsg{ID: 2, Body: "drop"}, time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("RequestByKind(drop) = %v, want DeadlineExceeded", err)
		}
		// 3. Mid-flight canceled sync RequestByAID.
		cCtx, cCancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(time.Millisecond)
			cCancel()
		}()
		_, _ = engine.RequestByAID(cCtx, root.AID, testMsg{ID: 3, Body: "drop"}, time.Second)

		if forceEscalation {
			_ = engine.Send(context.Background(), root.AID, testMsg{ID: 4, Body: "block"})
			sdCtx, sdCancel := context.WithTimeout(context.Background(), 2*time.Millisecond)
			_ = engine.Shutdown(sdCtx)
			sdCancel()
			<-blockedGate
			_ = engine.Shutdown(context.Background())
		} else {
			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		}
	}

	for i := range 4 {
		runCycle(i%2 == 1)
	}
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	before := runtime.NumGoroutine()

	const cycles = 40
	for i := range cycles {
		runCycle(i%2 == 1)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		runtime.GC()
		after := runtime.NumGoroutine()
		if after <= before+4 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak suspected after %d engine lifecycle cycles: before=%d after=%d", cycles, before, after)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// =============================================================================
// 11. Fuzzing: Randomized ActorEngine State Machine in Virtual Time
// =============================================================================

func FuzzActorEngineStateMachine(f *testing.F) {
	// Seed corpus targeting tricky lifecycle & sync-request interactions:
	// - spawn -> send -> sync RequestByAID -> sync RequestByKind -> shutdown
	// - spawn tree -> stop(graceful) -> waitStopping -> re-spawn same ID
	// - spawn -> slow request -> shutdown(timeout) -> follow-up shutdown
	// - duplicate spawns, unknown AIDs/Kinds, auto IDs, force stops
	f.Add([]byte{0, 1, 2, 3, 4, 9})
	f.Add([]byte{0, 1, 5, 6, 0, 9})
	f.Add([]byte{0, 3, 8, 9, 0})
	f.Add([]byte{0, 1, 2, 7, 4, 3, 9})
	f.Add([]byte{9, 0, 2, 3, 4, 9})
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, ops []byte) {
		if len(ops) > 40 {
			ops = ops[:40]
		}

		synctest.Test(t, func(t *testing.T) {
			engine := newTestEngine()

			makeWorker := func() ActorI {
				return &recordingActor{
					hook: func(api *ActorAPI, msg ActorMessage) {
						m, ok := msg.(testMsg)
						if !ok || api.replyTo == nil {
							return
						}
						switch m.Body {
						case "fast":
							_ = api.Respond(testMsg{ID: m.ID, Body: "ack"})
						case "slow":
							// Reply asynchronously after 15ms unless canceled.
							go func(saved *ActorAPI, id int) {
								select {
								case <-time.After(15 * time.Millisecond):
									_ = saved.Respond(testMsg{ID: id, Body: "ack_slow"})
								case <-saved.RequestCtx.Done():
								}
							}(api, m.ID)
						case "drop":
							// Deliberately ignore to hit timeout.
						}
					},
				}
			}

			var (
				shutdownCalled bool
				spawnSeq       int
			)

			for idx, raw := range ops {
				switch raw % 10 {
				case 0: // Spawn root worker (explicit or auto ID)
					spawnSeq++
					id := ID(fmt.Sprintf("w%d", spawnSeq%4))
					if raw >= 128 {
						id = ""
					}
					err := engine.Spawn(context.Background(), "fw", id, makeWorker)
					if shutdownCalled {
						if !errors.Is(err, ACTOR_SYSTEM_SHUTDOWNING) {
							t.Fatalf("op[%d]: Spawn after Shutdown = %v, want ACTOR_SYSTEM_SHUTDOWNING", idx, err)
						}
					} else if err != nil && !errors.Is(err, AID_ALREADY_TAKEN) {
						t.Fatalf("op[%d]: unexpected Spawn error: %v", idx, err)
					}

				case 1: // SpawnChild on an existing actor
					cells := engine.ActorRegistry.GetAllCells(context.Background())
					if len(cells) == 0 {
						continue
					}
					parent := cells[int(raw)%len(cells)]
					spawnSeq++
					err := parent.Api.SpawnChild(context.Background(), "fc", ID(fmt.Sprintf("c%d", spawnSeq%4)), makeWorker)
					if err != nil &&
						!errors.Is(err, AID_ALREADY_TAKEN) &&
						!errors.Is(err, PARENT_NOT_FOUND) &&
						!errors.Is(err, PARENT_STOPPING) &&
						!errors.Is(err, ACTOR_SYSTEM_SHUTDOWNING) {
						t.Fatalf("op[%d]: unexpected SpawnChild error: %v", idx, err)
					}

				case 2: // External Send
					to := SetAID("fw", ID(fmt.Sprintf("w%d", int(raw/10)%5)))
					err := engine.Send(context.Background(), to, testMsg{ID: idx, Body: "send"})
					if err != nil &&
						!errors.Is(err, AID_NOT_FOUND) &&
						!errors.Is(err, MAILBOX_IS_FULL) &&
						!errors.Is(err, MAIL_NOT_SENDED) {
						t.Fatalf("op[%d]: unexpected Send error: %v", idx, err)
					}

				case 3: // External sync RequestByAID (fast, slow, or drop)
					to := SetAID("fw", ID(fmt.Sprintf("w%d", int(raw/10)%4)))
					body := []string{"fast", "slow", "drop"}[int(raw)%3]
					timeout := time.Duration(10*(1+int(raw/20)%3)) * time.Millisecond
					resp, err := engine.RequestByAID(context.Background(), to, testMsg{ID: idx, Body: body}, timeout)
					if err == nil {
						rm, ok := resp.(testMsg)
						if !ok || rm.ID != idx {
							t.Fatalf("op[%d]: RequestByAID wrong resp = %+v", idx, resp)
						}
					} else if !errors.Is(err, AID_NOT_FOUND) &&
						!errors.Is(err, MAILBOX_IS_FULL) &&
						!errors.Is(err, MAIL_NOT_SENDED) &&
						!errors.Is(err, context.DeadlineExceeded) &&
						!errors.Is(err, context.Canceled) {
						t.Fatalf("op[%d]: unexpected RequestByAID error: %v", idx, err)
					}

				case 4: // External sync RequestByKind
					kind := Kind("fw")
					if raw >= 180 {
						kind = "unknown_kind"
					}
					body := []string{"fast", "slow", "drop"}[int(raw/10)%3]
					resp, err := engine.RequestByKind(context.Background(), kind, testMsg{ID: idx, Body: body}, 20*time.Millisecond)
					if err == nil {
						rm, ok := resp.(testMsg)
						if !ok || rm.ID != idx {
							t.Fatalf("op[%d]: RequestByKind wrong resp = %+v", idx, resp)
						}
					} else if !errors.Is(err, GROUP_NOT_FOUND) &&
						!errors.Is(err, NO_AVAILABLE_ACTORS) &&
						!errors.Is(err, MAILBOX_IS_FULL) &&
						!errors.Is(err, MAIL_NOT_SENDED) &&
						!errors.Is(err, context.DeadlineExceeded) &&
						!errors.Is(err, context.Canceled) {
						t.Fatalf("op[%d]: unexpected RequestByKind error: %v", idx, err)
					}

				case 5: // Stop a random actor (graceful or force)
					cells := engine.ActorRegistry.GetAllCells(context.Background())
					if len(cells) == 0 {
						continue
					}
					target := cells[int(raw)%len(cells)]
					engine.Stop(context.Background(), target, raw%2 == 0)

				case 6: // WaitStopping with short timeout on all current actors
					cells := engine.ActorRegistry.GetAllCells(context.Background())
					wCtx, wCancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
					err := engine.WaitStopping(wCtx, cells...)
					wCancel()
					if err != nil && !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("op[%d]: unexpected WaitStopping error: %v", idx, err)
					}

				case 7: // StopChildren on a random actor
					cells := engine.ActorRegistry.GetAllCells(context.Background())
					if len(cells) == 0 {
						continue
					}
					target := cells[int(raw)%len(cells)]
					engine.StopChildren(context.Background(), target, raw%2 == 0)

				case 8: // Advance virtual clock
					time.Sleep(15 * time.Millisecond)
					synctest.Wait()

				case 9: // Shutdown (with short timeout or full)
					shutdownCalled = true
					if raw >= 128 {
						sCtx, sCancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
						err := engine.Shutdown(sCtx)
						sCancel()
						if err != nil && !errors.Is(err, context.DeadlineExceeded) {
							t.Fatalf("op[%d]: unexpected Shutdown(timeout) error: %v", idx, err)
						}
					} else {
						if err := engine.Shutdown(context.Background()); err != nil {
							t.Fatalf("op[%d]: Shutdown(bg) error: %v", idx, err)
						}
					}
				}
			}

			// Final clean shutdown ensures every spawned goroutine exits inside synctest bubble.
			if err := engine.Shutdown(context.Background()); err != nil {
				t.Fatalf("final Shutdown: %v", err)
			}
			if rem := engine.ActorRegistry.GetAllCells(context.Background()); len(rem) != 0 {
				t.Fatalf("post-Shutdown registry still holds %d actors", len(rem))
			}
			if err := engine.Spawn(context.Background(), "post", "1", makeWorker); !errors.Is(err, ACTOR_SYSTEM_SHUTDOWNING) {
				t.Fatalf("post-Shutdown Spawn = %v, want ACTOR_SYSTEM_SHUTDOWNING", err)
			}
		})
	})
}
