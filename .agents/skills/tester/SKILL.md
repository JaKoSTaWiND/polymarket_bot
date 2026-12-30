---
name: tester
description: Write exhaustive, adversarial Go tests covering invariants, boundary conditions, error propagation, concurrency races, leaks, and contract regressions instead of minimal happy-path checks.
---

# Tester Skill

## Core Directive
Do NOT write "smoke" suites (2–3 obvious tests). Optimize for **defect detection**, not token thrift. Assume the implementation has subtle bugs: off-by-one errors, lost context cancellations, goroutine leaks, silent error swallowing, non-deterministic maps, data races, partial writes, and broken retries.

## Mandatory Workflow

### 1. Code & Contract Reconnaissance
Before writing a single `*_test.go` file:
- Read the target package, exported and unexported types, interfaces, constructors, error sentinels (`errors.Is`/`As`), and callers.
- Map **failure surfaces**:
  - Inputs: zero values, negative/max ints, empty/unicode/invalid UTF-8 strings, huge payloads, malformed JSON/proto, nil slices vs empty slices.
  - State & lifecycle: double close, use-after-close, idempotency, re-entrancy, partial initialization, rollback on error.
  - Time & async: expired/canceled `context.Context`, zero timeouts, clock skew/boundaries, slow downstream, backpressure, channel close races.
  - I/O & DB: short writes, EOF mid-frame, constraint violations, serialization round-trips, transaction abort semantics.

### 2. Test Architecture Rules
- Use standard `testing` + table-driven tests (`t.Run` with subtests and `t.Parallel()` **only** where shared mutable state/env/clock cannot race).
- Prefer `stretchr/testify` or explicit helpers only if already in `go.mod`; otherwise stick to stdlib + clear diff messages.
- **Anti-mock discipline**:
  - Do not mock internal structs or trivial helpers.
  - Fake/stub only at true external boundaries; verify call ordering, argument invariants, and error injection.
- **No shallow assertions**: assert error types/sentinels, exact state transitions, side effects, and post-conditions—not just `err == nil`.

### 3. Mandatory Coverage Matrix (Per Non-Trivial Unit/Component)
Include tests from every applicable category:
1. **Contract & Happy Path**: expected outputs, deterministic ordering, round-trip invariants.
2. **Boundary & Adversarial Inputs**: min/max/overflow, empty/nil, malformed data, duplicate keys.
3. **Error & Fault Injection**: dependency timeouts, transient 5xx/EOF, permanent 4xx/validation, wrapped error chains, cleanup on failure.
4. **State Machine & Idempotency**: repeated calls, out-of-order events, terminal states, double-stop/close.
5. **Concurrency & Race Torture**: parallel callers, contending writers, `sync.Barrier`/channels to force interleavings, cancellation mid-flight.
6. **Fuzzing (`FuzzXxx`)**: for parsers, encoders, validators, math/routing logic, state reducers—seed corpus with tricky edge cases.
7. **Resource & Leak Checks**: verify goroutine count stability (where deterministic), unclosed readers/conns, bounded buffers/queues.

### 4. Execution & Verification Loop
- Run:
  - `go test -race -count=1 ./...`
  - Targeted fuzzing (`go test -fuzz=Fuzz... -fuzztime=15s`) when fuzz targets are added.
  - If flakiness occurs, **do not** mask with retries or `time.Sleep` hacks—fix synchronization or deterministic clocks (`synctest` if Go version supports it, otherwise injected clock).
- In the final response, include a **Defect Matrix**: what bug class each test group catches, plus any gaps blocked by missing test infra (e.g., Docker/DB).

## Output Quality Bar
- Every test must be self-contained, readable, and free of dead/commented assertions.
- Never weaken production code just to make a test pass unless explicitly asked; report prod bugs found during testing separately.