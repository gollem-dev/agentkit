# ADR-0022: A running transition renews its lease, up to a step timeout

## Summary

While a transition runs, the worker renews its lease every third of
`WithLease` through `Repository.RenewLease`, which writes `lease_until` alone and
does not advance `Rev`. A lease therefore says how long to wait for a worker that
*stopped*, not how long a model may take.

`WithStepTimeout` (default 30m, or the lease if longer) bounds the renewal. On
reaching it the kernel expires the transition's context **and** stops renewing.
A `Step` that returns an error on its expired context is retried under
`WithMaxStepAttempts`; one that never returns is taken over once the lease
lapses, under `WithMaxUncleanReclaims` (ADR-0015).

A renewal that finds the row in another claim's hands, off `running`, or gone
cancels the transition, which is abandoned without a write.

Execution is still at-least-once (ADR-0003). Renewal narrows the cases in which
two workers overlap; it does not rule them out.

## Context

A lease used to be extended only by a claim and by a commit. A single `Generate`
that outlived it could be taken over while its worker was alive: the transition
ran twice, the LLM was charged twice, the first worker's result was thrown away
at its commit, and `UncleanReclaims` counted a crash that had not happened,
ending the Process as `unclean_reclaim` if it kept up. How long an LLM call takes
cannot be known in advance, and sizing the lease for the worst case delays
recovery from every real crash by the same amount.

Renewal alone replaces that problem with another. A lease expiry was also what
rescued a `Step` that never returned: another claim took the row over, the
unclean reclaim bound ended the Process, and a `Cancel` (which only sets
`cancel_requested` on a `running` row) was honoured by that claim. A worker that
renews for as long as it is alive removes all three. The Process would stay
`running` until someone restarted the worker, and a parent waiting on it would
not wake.

## Decision

**`RenewLease` is its own SPI method, outside `Apply`.** Every `Apply` advances
`Rev`, and advancing it mid-transition would make that transition's own commit
conflict. Because `Rev` does not move, a store cannot detect a renewal by
comparing it: `RenewLease` must be linearizable with `ClaimNextProcess` (a claim
that read an expired lease fails once a renewal extended it) and with `Apply` (a
renewal never undoes a concurrent write). Both are in the ADR-0004 contract and
in `repotest`. A row whose lease expired is still renewable while the token
matches, since nobody has taken it.

This does not weaken "one transition is one `Apply`". A renewal carries nothing
the transition produced.

**Renewal spans the transition and its History save, and nothing else.** It
starts right before the transition and stops before any other write to the row.
The first renewal is placed from the row's `LeaseUntil`, not from the start of
the transition, because a `ToolFactory` or an `OnCommit` callback may have spent
most of the lease already. The interval and each attempt's timeout are both a
third of the lease, so one failed renewal leaves room for another.

**The renewal drops the claim's cancellation.** A transition asked to stop must
not be taken over while it winds down.

**Only the row proves the lease is lost.** `ErrConflict` leads to a re-read;
another token, a status other than `running`, or a missing row means lost. Any
other failure, a panic in the store included, is logged and retried at the next
interval: it says nothing about ownership. When the lease is lost the outcome is
`ClaimAbandoned` whatever `Step` returned, and this worker charges neither
attempt counter.

**The step timeout does both things, because either alone leaves a hole.** A
deadline does not end a `Step` that ignores its context, and stopping the renewal
alone would let a `Step` that honours it overlap its successor.

**A `Step` that completes after the timeout is still committed** if nobody took
over. It has paid for its effects, and discarding the result would repeat them.
For the same reason the History save is not given the expired context. This
includes `strategy/simple` when a tool call hits the timeout: it records the error
as the call's result and continues, so the transition commits and no attempt is
charged. Returning an error instead would run every tool of that round again.

**The default is finite.** Thirty minutes covers three ten-minute attempts, which
is what gollem's Vertex AI Claude client lets one `Generate` spend by default. It
is not derived from measured runs. It is raised to the lease when that is longer,
so a caller who had sized the lease for long transitions is not cut short. There
is no "unlimited" value; a caller who wants one sets a large duration.

## Alternatives rejected

- **Lengthen the lease.** Delays recovery from a real crash, and the overlap
  returns as soon as a call outlives the new value.
- **Renew through `Apply`.** Advances `Rev` under the running transition. Having
  the worker rebase its commit onto the new `Rev` would hide a concurrent
  `Cancel`.
- **Make renewal an optional interface.** A store that lacks it would keep
  overlapping, and nothing would tell its author.
- **Leave the timeout to callers.** A middleware can expire a context but cannot
  stop the renewal, so a `Step` that ignores its context would have no remedy
  short of restarting the worker.
- **Renew from the start of the claim.** A `ToolFactory` that never returns would
  then be renewed too, and would need a bound of its own.

- **Only expire the context, or only stop renewing.** The first leaves a `Step`
  that ignores its context running forever; the second lets one that honours it
  run alongside its successor.

## Consequences

- **Breaking for `Repository` implementations.** They must add `RenewLease`, and
  one whose claim fences on `Rev` alone must also recheck `lease_until` as part of
  the claim's write. The compiler reports the first; only `repotest` reports the
  second.
- A transition longer than 30 minutes that used to complete because nothing was
  free to take it over now has its context expire. Such a caller raises
  `WithStepTimeout`.
- An unresponsive `Step` is taken over after the step timeout plus what is left of
  the lease, rather than after the lease. A caller who wants to give up on one
  call sooner sets a deadline in a `GenerateMiddleware` or a `ToolCallMiddleware`.
  Left at the defaults, a `Step` that hangs on every attempt takes over two hours
  to end as `failed`.
- Each running transition costs one row write per third of a lease. One that
  starts with a fresh lease and finishes within a third of it costs none.
  `repository/filesystem` rewrites its whole snapshot for each.
- A `ToolFactory` or a `ClaimMiddleware` that outlasts the lease is not covered.
  It can be taken over, as before.
- A `RenewLease` that ignores its context holds up the commit of a transition that
  has already finished, because the worker waits for a renewal in flight. The
  contract requires a prompt return; `repotest` does not check it.
- No goroutine is stopped. A `Step` that never returns keeps its
  `WithMaxConcurrent` slot and keeps `Serve` from returning, and if it occupies
  the only poll loop, only another worker can take the Process over.
- An `Apply` that writes a whole row may put back the `lease_until` it read. The
  next renewal repairs it. If the lease lapses first, the row can be taken over,
  and the `Rev` and `LeaseToken` fences keep the loser from committing.

## History

| Date | Change |
|---|---|
| 2026-12-28 | Initial record. |
