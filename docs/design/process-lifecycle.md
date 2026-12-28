# Process lifecycle

## The state machine

A `Process` has six statuses, three of them terminal.

```mermaid
stateDiagram-v2
  [*] --> pending: Spawn (writes the row, returns)
  pending --> running: a worker claims it
  running --> running: Continue (commit, keep the claim)
  running --> waiting: Suspend (open awaits exist)
  waiting --> pending: Respond / all children done
  waiting --> running: claimed once a wake deadline is due
  running --> succeeded: Done
  running --> failed: Fail / limit exceeded / retries exhausted
  running --> cancelled: Cancel / an ancestor is cancelled
  waiting --> cancelled: Cancel / an ancestor is cancelled
  pending --> cancelled: Cancel / an ancestor is cancelled
  running --> pending: requeue (transient error) or lease expiry
  succeeded --> [*]
  failed --> [*]
  cancelled --> [*]
```

Two properties are worth stating explicitly:

- **`pending` is the main parking state.** A process is put back to `pending`
  when it is answered (`Respond`) or requeued after an error, and claimed from
  there; the one exception is a process `waiting` on a deadline, which is claimed
  straight from `waiting` once its `WakeAt` is due. A `pending` row can carry a
  `WakeAt` too — that is the retry backoff, and it holds the row back from a
  claim exactly as a `waiting` one is held. Either way there is only one
  claim mechanism (take the row to `running` with a fresh `LeaseToken`); what
  *triggers* it is either a poll loop's `ClaimNextProcess` or eager dispatch
  claiming a specific pending row in-process
  ([ADR-0016](../adr/0016-eager-dispatch-is-a-scheduling-optimization.md)).
- **`limit_exceeded` is not a status.** It is `failed` carrying
  `FailureLimitExceeded`, alongside `FailureStrategyError` and
  `FailureRetryExhausted` (ADR-0010).

`Spawn` is asynchronous. It mints the `ProcessID`, runs `Init` through its
middleware chain, encodes the initial state, and inserts a `pending` row.
Nothing executes until a worker claims it — which is why the verb is *spawn*
and not *start* (ADR-0013). `SpawnChild` follows the same path
([observability.md](../observability.md)).

## Major cases, in sequence

The state machine above says *which* transitions exist. These diagrams say *who*
drives each one and *when* — the lifecycle-level view, one actor per column. The
inner mechanics of a single transition (decode → `Step` → commit) are in
[architecture.md](architecture.md); here the smallest unit is a whole `Apply`.

Two columns recur: **Caller** is application code holding the `Kernel` (a use
case, an HTTP handler), and **Worker** is a `Serve` claim loop — possibly on a
different instance, possibly minutes later. The gap between them is the whole
point: every arrow into the `Repository` is durable, and nothing bridges Caller
and Worker except rows.

### Spawn — launch, then walk away

`Spawn` returns a `ProcessID` the instant the `pending` row lands. Execution is a
separate event. On an instance running `Serve`, eager dispatch drives the row
immediately; otherwise it waits for some worker's poll — this process's own
`Serve` loop, or another instance
([ADR-0016](../adr/0016-eager-dispatch-is-a-scheduling-optimization.md)).

```mermaid
sequenceDiagram
  autonumber
  actor App as Caller
  participant K as Kernel
  participant R as Repository
  participant W as Worker

  App->>K: Agent[I].Spawn(input, opts)
  K->>K: mint ProcessID · run Init (+ middleware) · EncodeState
  opt idempotency key set
    K->>R: FindProcessByIdempotencyKey
    Note right of K: a match returns the existing ID
  end
  opt subject set
    K->>R: FindOpenProcessBySubject
    Note right of K: an open holder → ErrSubjectBusy
  end
  K->>R: Apply(pending row + process.created)
  K-->>App: ProcessID (returns immediately)
  alt Serve running here (and a slot is free)
    K->>R: eager dispatch: Apply(pending → running, fresh LeaseToken)
    Note over K,R: drives the first transition now, on a goroutine
  else no Serve here / hard limit full
    W->>R: ClaimNextProcess (a later poll)
    Note over W: pending → running — the first transition begins
  end
```

`Init` runs *before* the idempotency and subject lookups, so an idempotent
`Spawn` that ends up returning an existing process still pays for `Init`; the
freshly minted id is discarded. The two guards differ in outcome — an idempotency
match returns the existing id, a busy subject is `ErrSubjectBusy`. And if a
concurrent idempotent `Spawn` wins the race so that `Apply` conflicts, the loser
re-finds and returns the winner's id; that recovery is specific to the
idempotency key.

### Respond — deliver an answer to a waiting process

`Respond` is how an answer to a question await (a human's yes/no, an external
callback) re-queues a `waiting` process. It moves the row to `pending`; it does
**not** run the strategy itself. On an instance running `Serve` it then eagerly
dispatches the resume; otherwise a worker picks it up on its next poll.

```mermaid
sequenceDiagram
  autonumber
  actor App as Caller
  participant K as Kernel
  participant R as Repository
  participant W as Worker

  Note over R: process is `waiting` on an open question await
  App->>K: Respond(pid, key, response)
  K->>R: GetProcess(pid)
  alt terminal
    K-->>App: ErrProcessFinished
  else await missing / not a question / not open
    K-->>App: ErrAwaitNotFound / ErrInvalidRequest / ErrAwaitClosed
  else open question await
    K->>R: Apply(await → responded, waiting → pending)
    Note right of K: ErrConflict → re-read and re-judge (first-writer-wins)
    K-->>App: nil
    alt Serve running here (and a slot is free)
      K->>R: eager dispatch: claim + resume now
    else
      W->>R: ClaimNextProcess (a later poll)
    end
    Note over W: the strategy resumes with the response visible
  end
```

Two of the three ways a `waiting` process becomes claimable put it back on
`pending` first — a `Respond` and the last child finishing. The third, a wake
deadline coming due, is claimed straight from `waiting` (see
[What a claim does](#what-a-claim-does)). Either way a worker just claims the row
and re-runs `Step`; it does not care which path re-queued it.

### Cancel — request now, finalize wherever the process lives

`Cancel` never terminates a *running* process directly, because that worker owns
the lease. It splits on whether anyone is currently executing the row.

```mermaid
sequenceDiagram
  autonumber
  actor App as Caller
  participant K as Kernel
  participant R as Repository
  participant W as Worker

  App->>K: Cancel(pid, reason)
  K->>R: GetProcess(pid)
  alt terminal
    K-->>App: ErrProcessFinished
  else running (a worker is, or was, executing it)
    K->>R: Apply(cancel_requested = true)
    K-->>App: nil
    Note over W: the current owner finalizes at its next re-read; if that worker<br/>vanished, a reclaim after lease expiry finalizes it instead
    W->>R: finalize as cancelled (fenced by the claim token)
  else pending / waiting (unclaimed)
    K->>R: finalize as cancelled now (external fence)
    Note right of K: ErrConflict from any concurrent writer → loop re-reads<br/>and re-judges the now-fresh status
    K->>K: Cancel(each child its closed children awaits named)
    K-->>App: nil
  end
```

Either branch reaches termination through the same commit path, so awaits are
closed and a waiting parent is woken exactly as with any other ending. The
same path also cancels the children the closed awaits named, and every other
descendant ends at its own next loop head ([Cancellation](#cancellation)). The
detail of why an external caller propagates `ErrConflict` instead of retrying
silently is in [Cancellation](#cancellation) below.

### Child processes — spawn, wait, and be woken atomically

The case that most needs a picture: a parent spawns children, suspends on
`WaitChildren`, and is woken by the *last child's own terminal commit* — never by
a separate "notify the parent" write (ADR-0009).

```mermaid
sequenceDiagram
  autonumber
  participant P as Parent claim
  participant R as Repository
  participant C as Child claim

  Note over P: strategy calls SpawnChild (buffered), then WaitChildren → Suspend
  P->>R: Apply(parent: running → waiting · child: pending · children-await open)
  Note over P,R: one commit — parent suspend and child spawn land together
  P->>C: eager dispatch each child (on this commit, before OnCommit)
  Note over C: child claimed (Apply Rev-CAS) and runs to Done / Fail
  C->>R: Apply(child terminal + parent waiting → pending + await responded)
  Note over C,R: the child's terminal commit wakes the parent, in the same Apply
  C->>P: eager dispatch the woken parent (on this commit)
  Note over P: resumes; WaitChildren await now carries each child's ChildResult
```

Each arrow labelled *eager dispatch* is the in-process fast path on an instance
running `Serve` (ADR-0016); on overflow or with no `Serve` here, a poll's
`ClaimNextProcess` does the same claim instead. The whole tree therefore runs
without a poll wait between hops on the common path. Eager dispatch happens on
the same commit, *before* the transition's `OnCommit`/`OnFinish` callbacks, so a
child may begin executing before the parent's `OnCommit` runs.

If every waited child is *already* terminal when the parent declares the wait,
there is no one left to do the waking — so the await is written already
`responded`. And when no other open await keeps the process waiting, the parent
stays `running` and continues straight on (the elision in
[The four decisions](#the-four-decisions)).

## What a claim does

`Serve` runs one or more loops that poll `ClaimNextProcess`. A process is
claimable when it is `pending`, or `waiting` with a `WakeAt` in the past, or
`running` with an expired lease. Every claim mints a fresh `LeaseToken` — the
fence identity for that claim.

**Cross-instance wakeup is polling only.** A `LISTEN`/`NOTIFY`-style push is a
store-specific optimization; putting it in the `Repository` contract would tax
every implementation. It can be added later as an optional interface without
breaking anyone.

**Within an instance running `Serve`, eager dispatch is the in-process form of
that push** ([ADR-0016](../adr/0016-eager-dispatch-is-a-scheduling-optimization.md)).
When a Process becomes runnable here — `Spawn`, `Respond`, a spawned child, a
woken parent — it is driven immediately on a goroutine instead of waiting for the
next poll. It is a scheduling optimization only: it claims a specific pending row
via an ordinary `Apply` Rev-CAS (racing a poller's `ClaimNextProcess` under the
same fence) and then runs the identical claim machinery. Polling remains the
ground truth and the fallback: when the hard concurrency limit is full, or no
`Serve` runs here, or a crash intervenes, a poll recovers the row. Concurrency is
two-tier — `WithPollConcurrency` (poll loops) and `WithMaxConcurrent` (the hard
ceiling shared by poll and eager).

**A claim is also a hook point.** `ClaimMiddleware` wraps the whole of what
follows, and the `ctx` it installs reaches the `ToolFactory` and every
transition in the run — the only scope that brackets a worker's entire run on
one Process ([ADR-0012](../adr/0012-kernel-hooks-are-composable-middleware.md)).
Returning without calling `next` refuses the claim, which requeues the Process
with a backoff rather than running it.

A claim is not one transition. Having paid for the claim, the worker runs a
bounded run of transitions, re-reading the process each time and stopping when
the process suspends, terminates, or the budget runs out (at which point it
returns the process to `pending` for someone else). Before the first transition
it settles any due awaits: a timer past its deadline becomes `responded` with
`Fired` set, a question past its deadline becomes `expired`.

**Timers therefore fire on the next claim, not on a scheduler.** The `WakeAt`
field is what makes that claim happen; precision is bounded by the poll interval.

A claim ends in one of five ways, named by the `ClaimOutcome` a
`ClaimMiddleware` receives. Four of them clear the lease as they move the
process off `running`; only an abandon leaves it to lapse:

| Ending | `ClaimOutcome` | Result |
|---|---|---|
| `Suspend` | `suspended` | `waiting`, lease cleared |
| `Done` / `Fail`, or the kernel finalizing it | `finished` | terminal, lease cleared |
| step budget spent | `released` | `release` returns it to `pending`, lease cleared |
| an error, a refused claim, or a settle after an unknown commit | `requeued` | `requeue` to `pending` with a backoff, lease cleared |
| the row names another `LeaseToken`, a renewal found the lease lost, or the settle itself failed | `abandoned` | nothing written; a later claim recovers the row |

That table is why a `running` row with a lapsed lease means something specific:
no orderly ending leaves one behind, so encountering one means the previous
claim vanished mid-transition.

Keeping that true is an obligation on the worker, not a property it gets for
free, and it is stated as one invariant: **a claim never ends while its row is
`running` under that claim's own `LeaseToken`, unless the row itself names a
different one.** So `abandoned` means "another owner has it", and the two things
that used to break the invariant are handled explicitly:

- **A cancelled context.** Cancelling the `Serve` context is how a host asks a
  worker to stop, and it is therefore the most frequent reason a row needs
  settling — a settle that inherited it could never reach the store. Every read
  and write that moves a row out of `running` runs on a context derived with
  `context.WithoutCancel` and bounded by `WithSettleTimeout` (5s by default).
  Nothing else is detached: `Step`, the `ToolFactory`, `Limit` and the History
  reads keep the claim's context and still stop promptly.
- **A commit whose outcome is unknown.** A non-conflict `Apply` failure does not
  prove the write missed the store. The worker re-reads the row on the settle
  context and decides from it — the pre-commit `StateSeq` for a transition
  commit, the status for a terminal one — rather than guessing from the error.

A shutdown is also not the strategy's failure: a transition that failed with the
claim context's own error requeues without consuming a `StepAttempts` attempt, so
repeated restarts cannot exhaust a Process's retry budget
([ADR-0015](../adr/0015-unclean-reclaims-are-counted-and-bounded.md)).

## The lease is not a timeout

A lease does not limit how long a transition may take; the step timeout does.
Expiry by itself cancels nothing and raises no error. It answers one question
only:

> from when may another worker assume this one is dead?

**A worker keeps renewing it**, on every commit and every third of the lease while
a transition runs. The second goes through `RenewLease`, which leaves `Rev` alone
so the running transition can still commit
([ADR-0022](../adr/0022-a-running-transition-renews-its-lease.md)). What a lease
has to cover is therefore a gap in renewing, not a slow model.

Renewal covers the transition and its History save. Outside that span (the
`ToolFactory`, a `ClaimMiddleware`, the boundary `Limit`) the lease only runs
down.

A worker whose lease lapses anyway keeps running until it learns that someone took
over: at a renewal, which cancels the transition, at a fence check, or when its
`Apply` conflicts and the stored `LeaseToken` is no longer its own. Either way it
discards its work ([consistency-model.md](consistency-model.md)). A lost lease
does not produce a failure; it produces **a second execution of the same
transition**, which is the at-least-once model showing through
([execution-model.md](../execution-model.md)).

**The step timeout is what ends an unresponsive transition.** When it is reached
the kernel expires the transition's context and stops renewing, and what follows
depends on `Step`:

| `Step` | What ends the attempt | Bounded by |
|---|---|---|
| returns an error | an ordinary requeue | the step attempt limit |
| completes anyway | its commit, if nobody has taken over | — |
| never returns | a takeover once the lease lapses | the unclean reclaim limit |

The last row is also what lets a `Cancel` land on a `Step` that ignores its
context: the claim that takes over finalizes it.

`LeaseUntil` is the expiry; `LeaseToken` is the fence identity and the thing
every correctness check compares. `LeaseOwner` is diagnostic only and must never
be used to fence.

## Anatomy of one transition

```
re-read the process
  ├─ read failed?          → requeue (no attempt: nothing was tried this round)
  ├─ lease token changed?  → abandon, another worker owns it now
  ├─ ancestor read failed? → requeue (no attempt), checked only without a cancel request
  └─ cancel requested, or  → conversation mid-round and deferrals left?
     an ancestor cancelled?
                             ├─ yes → run one more transition, ask again
                             └─ no  → finalize as cancelled
Limit check                → failed(limit_exceeded) if it stops; otherwise its
                             verdict seeds Syscalls.LimitStatus()
start renewing the lease   → a lost lease cancels the transition → abandon
DecodeState(version, bytes)
Step(ctx, sys, state)      → new state, Decision
EncodeState(state)
save History, stop renewing
build the ChangeSet
Apply
  ├─ ok        → next transition, or suspend, or return
  ├─ conflict  → nothing committed; re-read the row
  │              ├─ same token   → rebuild and retry
  │              ├─ another token → abandon
  │              └─ read failed  → requeue (the read proves nothing about the lease)
  └─ other     → outcome unknown; re-read the row
                 ├─ another token     → abandon
                 ├─ waiting/terminal  → the commit landed → suspended / finished
                 ├─ StateSeq unchanged → nothing committed → requeue and retry
                 └─ StateSeq advanced  → the commit landed → requeue, charging nothing
```

`StateSeq` and not `Rev`: a concurrent `Cancel` advances the `Rev` of a running
row without committing anything, whereas `StateSeq` is written only by this
worker's own commits.

The re-read at the top of every iteration is what makes `Cancel` responsive
mid-run and what detects a lost lease before wasting an LLM call. For a Process
with a parent it also walks the `ParentID` chain, so a cancelled ancestor is
observed exactly like the Process's own cancel request.

### The four decisions

| Decision | Status after commit | What happens next |
|---|---|---|
| `Continue` | `running`, lease renewed | the worker runs the next transition |
| `Suspend` | `waiting`, `WakeAt` = earliest open deadline | the worker releases; a response or deadline re-queues it |
| `Done` | `succeeded`, output stored | terminal; a waiting parent is woken in the same `Apply` |
| `Fail` | `failed` with a code | terminal; same parent wake |

`Suspend` that produces no open await and no `WaitChildren` elision is rejected
as `ErrSuspendWithoutAwait`. Committing it would park the process with nothing
able to wake it — a permanent hang, caught at the boundary instead (ADR-0008).

The one case that looks like a suspend but is not: `WaitChildren` where every
child is already terminal. The await is written as already `responded`, the
process stays `running`, and the claim continues straight into the next
transition. Without this, a fast child that finished before the parent declared
its wait would leave nobody to do the waking (ADR-0009).

## Errors, retries, and termination

Re-execution splits into four kinds by *where* it arises. The first three are
errors the worker saw; the fourth is the worker not being there any more.

**Transition errors** — a failure in `DecodeState`, `Step`, or `EncodeState`,
including a recovered panic from the strategy or its `StepMiddleware` chain.
The process is requeued with a backoff and an incremented attempt counter. When
attempts exceed the limit, it terminates as `failed` with
`FailureRetryExhausted`. The backoff defaults to doubling from a second, capped
at a minute, and `WithRetryBackoff` replaces the curve — the attempt count goes
in, the wait comes out. It is written to the row as its `WakeAt`, so it only
holds because a `pending` row with a future `WakeAt` is not claimable; a
`Repository` that ignores that retries as fast as it polls. Metrics consumed by the failed attempt are folded in
either way, so a crash loop cannot burn budget invisibly.

**Commit conflicts** — `ErrConflict` from `Apply`. The worker re-reads and asks
one question: *do I still hold the lease?* If the stored `LeaseToken` matches, a
benign racer (a concurrent `Cancel`, a sibling finalize) moved the row, so the
transition is rebuilt against fresh state and retried. If it does not match,
another worker has claimed the process; this worker abandons silently and never
rebases its `Rev`. See [consistency-model.md](consistency-model.md).

**Infrastructure errors** — a `ToolFactory` failure, for example. Requeued
without consuming an attempt, since the fault is not the strategy's.

**Unclean reclaims** — the claim itself vanished. The worker died, or its lease
lapsed while it was still running (it could not renew, or `Step` outlived its
timeout), and another worker took the row over. Nothing
went through `requeue`, so `StepAttempts` does not move; `ClaimNextProcess`
increments `UncleanReclaims` instead, and the worker refuses to start a
transition once it exceeds `WithMaxUncleanReclaims` (default 3), terminating as
`failed` with `FailureUncleanReclaim`.

The two counters stay apart because they carry different information. An error
says how far the previous attempt got. A vanished claim says nothing at all: the
transition may have completed every effect and died immediately before its
commit, and a lease-expiry reclaim may be running *alongside* a predecessor that
has not noticed yet. That difference is why the bounds are separate knobs — "retry
errors three times, but never re-run after a crash" is a sentence one counter
cannot express ([ADR-0015](../adr/0015-unclean-reclaims-are-counted-and-bounded.md)).

Both are reset by any successful commit, and both are visible to the strategy as
`Syscalls.Attempt()` and to middleware as `EffectContext.Attempt`.

A strategy's own `Fail` is not an error at all. It is a normal decision that
commits a terminal state.

## Termination and its side effects

Terminating is a single `Apply` that carries, together:

- the terminal row (status, output or failure, folded metrics),
- every open await closed as `cancelled`,
- the parent's `WaitChildren` await updated, and the parent flipped from
  `waiting` to `pending` if this was the last child,
- this Process's metrics added to the parent, and to every terminated ancestor
  above it — a parent that already ended has already reported its own total, so
  a child ending after it would otherwise stop there
  ([ADR-0021](../adr/0021-cancel-reaches-every-descendant.md)),
- a `process.finished` event.

Bundling the parent wake into the child's own terminal commit is what closes the
crash window between "child finished" and "parent notified" (ADR-0009). The
parent row is included even when the wake is a no-op, so that concurrent sibling
finalizes serialize on the parent's `Rev` rather than each concluding that
someone else will do the waking.

If any read needed to build that change set fails, the whole finalize is
abandoned rather than committed partially. The process stays non-terminal and is
retried after its lease expires — a delayed finalize is recoverable, a lost
wakeup is not.

A registered completion handler (`WithOnFinish`) runs right after that `Apply`
succeeds, synchronously, on whichever instance committed — but *after* eager
dispatch has already submitted any child buffered by this transition and the
parent this termination woke, so a slow handler cannot delay runnable work
(ADR-0016). Everything above is inside the commit; the handler is outside it, and
that asymmetry is the whole of its guarantee:

- It cannot fire twice. Every terminal path funnels through one commit, and a
  worker that loses the CAS race abandons before reaching the call.
- **It can fire zero times.** A crash in the window between the `Apply` and the
  call loses the notification, and nothing retries it — there is no journal to
  retry from (ADR-0003).

That window is the reason follow-up work which must not be lost belongs in a
parent process waiting on `WaitChildren`, where it is part of a committed
transition rather than a call after one ([ADR-0014](../adr/0014-completion-handlers-are-best-effort.md)).

## Cancellation

`Cancel` sets `CancelRequested` on the row rather than terminating directly. A
process not currently claimed is finalized immediately; one mid-transition is
finalized by its own worker at the next re-read. Either way the terminal commit
goes through the same path, so awaits are closed and the parent is woken exactly
as with any other termination.

An external caller's commit conflict is propagated as `ErrConflict` rather than
being silently retried, so the caller re-reads and re-decides — unlike a worker,
an external caller has no lease to prove it should win.

### A cancel reaches every descendant

A Process committed as `cancelled` cancels every unfinished descendant, each
with the nearest cancelled ancestor's `CancelReason`, exactly as if `Cancel` had
been called on it — the deferral above included, so a running descendant
mid-round may still end `succeeded` or `failed`
([ADR-0021](../adr/0021-cancel-reaches-every-descendant.md)). Two mechanisms do
it, and only the first is load-bearing:

| | Where | Reaches | If it is lost |
|---|---|---|---|
| Ancestor check | the loop head of the descendant's own claim | every descendant, through `ParentID` | — this is the guarantee |
| Cascade | right after the cancelled commit, in `commitFinal` | the children the closed children awaits named | a waiting descendant stays waiting until it is next claimed |

The cascade calls `Kernel.Cancel` on each child, so a pending or waiting child
ends inline and cascades in turn, while a running child gets `CancelRequested`.
It runs before the completion handler and in the goroutine that committed the
cancel. Its failures are logged, not returned, so a `Cancel` that returned nil
does not prove any descendant has ended. A child the parent never waited on, or
one spawned in the transitions that ran after `Cancel` was called, is invisible
from the parent and is reached by its own check instead.

What is not guaranteed: a waiting descendant that the cascade did not reach stays
`waiting` — calling no model — until a response, a timer or its last child makes
it claimable. A running child's in-flight `Continue` or `Suspend` commit fails
when the cascade's write advances its `Rev`, so that transition's usage is not
recorded, as with any `Cancel` of a running Process.

### The worker does not stop mid-round

The boundary a worker reaches when it sees the cancel is not one the strategy
chose, and the conversation committed there may end on a tool call nobody
answered. Storing that as the final transcript makes it unusable — no provider
accepts the sequence. So the worker checks the committed managed conversation and
runs the strategy's next transition instead of finalizing, up to
`WithMaxCancelDeferrals` times, after which it finalizes regardless
([ADR-0020](../adr/0020-cancel-waits-for-a-closed-conversation.md)).

The check is derived from `Process.HistoryRef`, not stored, so a worker taking
over after a crash reaches the same answer. It is skipped entirely for an agent
without a `HistoryStore`, and whenever the version cannot be read.

**This only covers the stopping points the kernel chooses.** A `pending` or
`waiting` Process is finalized inline as above — its conversation is stored as it
stands. So is a Process ended by a crash, by `WithMaxStepAttempts`, or by
`WithMaxUncleanReclaims`: there the transition itself failed, and there is no
later boundary to prefer.
