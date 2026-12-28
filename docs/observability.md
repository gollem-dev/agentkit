# Observability

Four separate mechanisms, easy to confuse. They differ in one property —
**durability** — and that difference decides which one you should use.

| Mechanism | Durable? | Can stop execution? | For |
|---|---|---|---|
| `Metrics` | yes (on the process row) | no | usage accounting |
| `Strategy.Limit` | — (a decision, not a record) | **yes** | budgets and caps |
| `Event` | yes (committed with the transition) | no | progress your application consumes |
| Middleware | no (unless you persist something yourself) | **yes** | tracing, audit, cost accounting, redaction, tool policy |

## Metrics

The kernel maintains a fixed set of eight counters per process, the fields of
`Metrics`. The set is closed — there is no way to add a ninth — which is why
`Metrics` is a struct rather than a map. Its JSON field names are the lowercase
forms of the Go field names (`input_tokens` and so on), the same keys the map
used, so a `Repository` that stores a process as JSON reads back what it wrote
before the type changed without a migration.

The bytes are not identical, though: metrics that are all zero used to be `null`
and are now `{}`. A key outside the set is dropped when read and does not
survive the next write — the kernel never wrote one, but the map type could
hold one.

Two of the counters, `CacheReadInputTokens` and `CacheCreationInputTokens`, are
a prompt-cache breakdown of `InputTokens` — components of it, not additions:
`InputTokens` stays the true total a Generate call spent (uncached input +
cache writes + cache reads). `InputTokens - CacheReadInputTokens` is the input
*not* served from cache — uncached input plus any cache write, not a single
price tier, since a cache write is commonly billed at a premium over uncached
input and a cache read at a discount. Pricing depends on model, provider and
contract, so derive it from these three counts rather than reading either
subtraction as "the" billed amount. Only Claude reports cache writes;
`CacheCreationInputTokens` is 0 for a provider that does not, which reads the
same as "no caching was used" and is not corrected. `GenerateResult` carries
the same breakdown for a single call, alongside its existing `InputTokens` /
`OutputTokens`, so a `GenerateMiddleware` can see one call's cache usage
without diffing cumulative `Metrics`.

Read the committed totals from `proc.Metrics`, or the live value inside a
strategy with `sys.Metrics()` — which returns committed totals plus what the
current run has accumulated so far.

There is no cost metric. Pricing depends on model, date and contract, which the
kernel cannot know; emitting a number it cannot compute correctly would be worse
than emitting none. Derive cost from the token counters
([ADR-0010](adr/0010-limiter-is-one-function.md)).

Children roll up into their parent. A child adds its totals to its parent's when
it terminates — once, whether or not the parent ever waited on it — and since a
child rolled up its own children the same way, a root ends up holding what the
whole tree spent. Two things follow: `proc.Metrics` on a process with children is
a subtree figure rather than that one process's own spend, and a child still
running is not in it yet.

## Limit

The kernel measures; your strategy decides. `Limit` is a required method on
`Strategy`, returning one of three verdicts:

```go
func (s *myStrategy) Limit(ctx context.Context, proc *agentkit.Process,
    m agentkit.Metrics) agentkit.LimitDecision {
    switch {
    case m.LLMCalls >= 50:
        return agentkit.LimitStop("llm call budget exhausted")
    case m.LLMCalls >= 40:
        return agentkit.LimitNotice(fmt.Sprintf(
            "Budget is nearly exhausted: %d of 50 LLM calls used. "+
                "Finish with what you have rather than starting new work.", m.LLMCalls))
    default:
        return agentkit.LimitPass()
    }
}
```

The bundled strategies take the same thing as an option, so you supply the policy
without writing a strategy of your own:

```go
assistant, err := simple.Register(reg, "assistant", 1,
    simple.WithLimiter(func(_ context.Context, _ *agentkit.Process, m agentkit.Metrics) agentkit.LimitDecision {
        if m.LLMCalls >= 50 {
            return agentkit.LimitStop("llm call budget exhausted")
        }
        return agentkit.LimitPass()
    }))
```

`LimitStop` refuses. Where the refusal surfaces depends on where the check ran:

- before an effect, it reaches the strategy as `ErrLimitExceeded`, so a strategy
  may catch it, checkpoint what it has, and suspend;
- at a transition boundary, it finalizes the process as `failed` with
  `FailureLimitExceeded`, carrying the reason as the failure message.

The reason is a string, not an error. The kernel is the only thing that turns it
into either form, so every refusal a strategy sees is an `ErrLimitExceeded` and
`errors.Is` is enough to recognise one.

`LimitNotice` does not refuse. It hands a message to the strategy and lets
execution continue — see [Telling the agent the budget is running
out](#telling-the-agent-the-budget-is-running-out).

`LimitPass()` from every call means unlimited. There is no way to leave the
question unanswered — that is why a forgotten budget can no longer read as no
budget.

Because the counters roll up, the same policy is a subtree budget on a fan-out
parent — you do not need separate accounting keyed by `RootID`. The case to
design around is that a parent can pass the check, spawn children that spend the
rest of the budget, and trip on its next transition, ending above its own cap.
The cap bounds what the parent goes on to do, not what its subtree already did.
`examples/fanout` is written around exactly this.

`Limit` is a **budget veto, not admission control**: it answers "may this
continue", and has no way to wait. Do not block in it for a rate-limit token —
it runs on the transition hot path while the claim holds its lease, so waiting
there spends the step timeout and a concurrency slot, and at a transition
boundary, where the lease is not being renewed, it turns a throttle into a lease
expiry and an unclean reclaim. Work that has to wait belongs behind a timer await.

A panic in `Limit` does not take the worker down. At the transition boundary it
becomes a transition error and goes down the ordinary retry path, ending as
`retry_exhausted` if it keeps happening.

`Limit` is not the only thing that ends a run without the strategy deciding
to. A process whose claims keep dying mid-transition finalizes as `failed` with
`FailureUncleanReclaim` once it exceeds `WithMaxUncleanReclaims`. Read that code
as a signal about your workers rather than about the strategy: `retry_exhausted`
means a strategy kept returning errors, whereas `unclean_reclaim` means the
worker running it kept disappearing, or a `Step` kept running past
`WithStepTimeout` without returning (the worker logs a warning when it stops
renewing for that reason)
([ADR-0015](adr/0015-unclean-reclaims-are-counted-and-bounded.md)).

Because it is code and not a table, policies that a static limit table cannot
express are ordinary code — a per-tenant budget from `proc.Metadata`, rate limits
from your own limiter (a tree budget needs none of that, since the counters
already roll up). A per-agent cap needs nothing at all: each agent registers with
its own `Limit`.

```go
func (s *myStrategy) Limit(ctx context.Context, proc *agentkit.Process,
    m agentkit.Metrics) agentkit.LimitDecision {
    if m.LLMCalls > s.budgetFor(proc.Metadata["tenant"]) {
        return agentkit.LimitStop("tenant budget exhausted")
    }
    // Ask, do not take: this runs more than once per effect, so drawing a token
    // here would charge several times for one call — and once for a call that
    // has already happened. Leave the drawing to whatever owns the bucket.
    if !s.rateLimiter.HasHeadroom(string(proc.RootID)) {
        return agentkit.LimitStop("rate limited")
    }
    return agentkit.LimitPass()
}
```

Two rules follow from how often it runs — roughly `1 + 2×effects` times per
attempt:

- **Read-only.** A call is an enquiry, not an acquisition. The same effect is
  asked about more than once, and once after the work is done, so a `Limit`
  that consumes a token or charges a quota over-charges and then refuses work
  nobody performed.
- **Cheap and non-blocking.** It is on the hot path and the claim holds its lease
  throughout. Waiting turns a throttle into a step timeout or a lease expiry.

## Telling the agent the budget is running out

Stopping is not the only useful answer. A `LimitNotice` lets a budget say "you
are nearly out" while execution continues, and the agent decides what to do with
that — wrap up, drop the expensive tools, put it in the next prompt.

agentkit never acts on the message itself. Nothing reads it unless you ask for
it, so a notice nobody looks at costs nothing beyond the `Limit` call.

**From a strategy**, through `Syscalls.LimitStatus()`:

```go
func (s *strategy) Step(ctx context.Context, sys agentkit.Syscalls, st state) (state, agentkit.Decision[Output], error) {
    if d := sys.LimitStatus(); d.Kind() == agentkit.LimitKindNotice {
        // Answer with what we have rather than starting another tool round.
        if len(st.Pending) == 0 && st.History != nil {
            return st, agentkit.Done(Output{Texts: st.LastTexts}), nil
        }
    }
    // ...
}
```

The verdict tracks `sys.Metrics()`: `Limit` runs again after each effect is
counted, so reading it straight after a `Generate` reflects the tokens that
`Generate` just spent. Do not fold it into checkpointed state — like `Now()`, it
depends on how far the attempt got and does not reproduce on a replay.

**From middleware**, through `EffectContext.Limit`, which applies to every agent
from a single registration and needs no strategy change:

```go
agentkit.WithGenerateMiddleware(func(next agentkit.GenerateHandler) agentkit.GenerateHandler {
    return func(ctx context.Context, req *agentkit.GenerateRequest) (*agentkit.GenerateResult, error) {
        if d := req.Effect.Limit; d.Kind() == agentkit.LimitKindNotice {
            req.SystemPrompt = strings.TrimSpace(req.SystemPrompt + "\n\n" + d.Message())
        }
        return next(ctx, req)
    }
})
```

A middleware wraps its own syscall's `Limit` check, so `Effect.Limit` is the
verdict from *before* this call, and it does not change while the handler runs —
calling `next` and reading it again returns the same value. That is the right
reading for prompt injection anyway: "the budget looked like this going into this
call".

## Events

Events are durable. `sys.Emit` buffers one, and it is written as part of the
transition's atomic commit, in order:

```go
sys.Emit(ctx, "my.progress", []byte(`{"round":2,"tasks":5}`))
```

The kernel emits three of its own: `process.created`, `process.finished`, and
`await.created` (questions only — timers and children awaits are internal). Your
own type names should avoid those three; it is a recommendation, not enforced.

Read them back per process, all at once or from where you left off:

```go
events, err := kernel.ListEvents(ctx, pid)

// Next time round, resume from the last id you saw.
more, err := kernel.ListEvents(ctx, pid,
    agentkit.WithAfterEvent(events[len(events)-1].ID),
    agentkit.WithEventLimit(100))
```

Every event carries an `EventID` the kernel minted, which is what makes both
resuming and deduplicating possible. A cursor the process has no event for is
`ErrEventNotFound` rather than a silent restart — that error means your stored
cursor went stale, and reading from the beginning again would look like a burst
of new events ([ADR-0019](adr/0019-events-are-addressable-and-reads-resume.md)).

There is still no global feed: ids order events within one process, not across
them. Delivering events to Slack, a queue, or anywhere else is your
application's job — tailing your own database is simpler than a delivery port
every `Repository` implementation would have to support
([ADR-0012](adr/0012-kernel-hooks-are-composable-middleware.md)).

Payload bytes are stored verbatim; encoding is yours.

## Delivering a result

Three ways to act on a finished Process, in ascending order of what they cost
and what they guarantee ([ADR-0018](adr/0018-durable-delivery-is-built-in-repository-apply.md)):

| | Use when |
|---|---|
| `WithOnFinish` | losing the notification is acceptable — a dev channel ping, a metric, a log line |
| a parent Process on `WaitChildren` | the follow-up is itself agent work |
| an outbox row written inside your `Repository.Apply` | an external system must hear about it, and a duplicate is cheaper than a miss |

The first is best-effort by construction: it runs right after the commit, so a
crash in between loses it and nothing in your store records that anything was
owed ([ADR-0014](adr/0014-completion-handlers-are-best-effort.md)). Reaching for
a durable tier because a notification *might* matter is usually the wrong trade
— most of them do not.

The third works because you already own `Apply`. Add the row to the same write
as the `ChangeSet`:

```go
func (r *Repo) Apply(ctx context.Context, cs agentkit.ChangeSet) error {
	return r.inTx(ctx, func(tx *sql.Tx) error {
		// ... the ChangeSet itself: Guards, Processes (Rev-CAS), Awaits, Events
		for _, p := range cs.Processes {
			if p.Status == agentkit.ProcessSucceeded || p.Status == agentkit.ProcessFailed {
				// Key it by (ProcessID, Rev): at most one Apply succeeds per Rev,
				// so a replayed transition cannot insert a second row.
				if err := insertOutbox(ctx, tx, p); err != nil {
					return err
				}
			}
		}
		return nil
	})
}
```

Two properties of the `Repository` contract carry this, and `repotest` already
checks both: the whole `ChangeSet` commits atomically, so the Process cannot go
terminal without the row; and a `Rev` mismatch writes nothing, so `(ProcessID,
Rev)` names one committed transition and stays stable across a replay.

Write the payload while you are there. `cs.Processes` holds `Output` and
`Failure`, whereas the kernel's `process.finished` event carries none — a relay
that skipped this has to read the Process back.

Then deliver from a separate process: claim a pending row, send, mark it
delivered, and back off on failure. Alert on the age of the oldest pending row.

What you do not get is exactly-once — no tier offers it. An outbox trades silent
loss for duplicates you can see and suppress, so a destination without its own
idempotency (`chat.postMessage`) still needs a dedup key or an update-by-`ts`
scheme of yours.

This needs your own `Repository`. `repository/filesystem` commits by renaming one
snapshot file and `repository/memory` is not durable at all, so neither has
anywhere to put the row.

## Middleware

Six `next`-chain hooks: `Claim`, `Init`, `Step`, `Generate`, `CallTool`,
`SpawnChild`. Registered on the `Kernel` with `WithClaimMiddleware` and its five
siblings, so one registration runs for every agent. A middleware receives the
next handler and returns a replacement, which lets it observe, rewrite the
request, refuse by not calling `next`, or call `next` more than once
(`StepMiddleware` and `ClaimMiddleware` excepted — see below):

```go
agentkit.WithToolCallMiddleware(func(next agentkit.ToolCallHandler) agentkit.ToolCallHandler {
    return func(ctx context.Context, req *agentkit.ToolCallRequest) (map[string]any, error) {
        span := tracer.Start(ctx, "tool:"+req.Call.Name,
            attribute.String("process", string(req.Effect.ProcessID)),
            attribute.String("root", string(req.Effect.RootID)),
            attribute.Int("seq", req.Effect.StateSeq),
        )
        res, err := next(ctx, req)
        span.End(err)
        return res, err
    }
}),
```

### Tracing across workers

A `Process` outlives any one worker, so there is no live span to keep open
across a suspend. What there is, is the **claim**: one worker, one lease, one
continuous stretch of work. `ClaimMiddleware` brackets exactly that, and the
`ctx` it hands to `next` reaches the `ToolFactory` and every transition in the
run — so a span opened there is the root of everything below it, and it is timed
by what actually happened rather than by inference.

```go
agentkit.WithClaimMiddleware(func(next agentkit.ClaimHandler) agentkit.ClaimHandler {
    return func(ctx context.Context, req *agentkit.ClaimRequest) (agentkit.ClaimOutcome, error) {
        ctx, span := tracer.Start(ctx, "claim",
            attribute.String("process", string(req.Process.ID)),
            attribute.String("root", string(req.Process.RootID)),
            attribute.String("worker", req.Process.LeaseOwner))
        defer span.End()
        outcome, err := next(ctx, req)
        span.SetAttributes(attribute.String("outcome", string(outcome)))
        return outcome, err
    }
}),
```

Correlate the claims of one Process by `ProcessID`, and a whole tree by
`RootID`. Do not try to make them one span: the gap between two claims is the
Process waiting, not a worker working, and a span drawn over it would report
time nobody spent.

`ClaimOutcome` names how the run ended — `finished`, `suspended`, `requeued`,
`released`, `abandoned` — including the ends no strategy code is present for,
such as a `ToolFactory` failure or a lost lease. The kernel reports what the
claim really did; a middleware cannot substitute a different value.

`abandoned` is the one worth alerting on, and it is narrow: it means the row
proved this claim no longer holds the lease, or the settle that would have put
the row back could not reach the store. A worker shut down mid-transition
reports `requeued`, not `abandoned`
([ADR-0015](adr/0015-unclean-reclaims-are-counted-and-bounded.md)).

A claim is also the only scope with a teardown, so it is where a per-claim
resource belongs. `ToolFactory` runs once per claim and has no closing hook of
its own; if it opens an MCP connection or a sandbox, close it in a `defer` here.

Returning without calling `next` **refuses** the claim: the Process goes back to
`pending` with a retry backoff and is picked up again once it elapses. That is a
throttle (a circuit breaker, a staged rollout), not a way to drop work. It is
not an authorization gate either — see below.

### One trace per claim, saved when the claim ends

The pattern `examples/tracing` follows, against gollem's own trace handler:
**open a trace inside the middleware, and save it on the way out under an id
built from the Process id and the claim's lease token.**

```go
repo := gtrace.NewFileRepository(dir) // built once: a destination, not trace state

agentkit.WithClaimMiddleware(func(next agentkit.ClaimHandler) agentkit.ClaimHandler {
    return func(ctx context.Context, req *agentkit.ClaimRequest) (agentkit.ClaimOutcome, error) {
        proc := req.Process
        rec := gtrace.New( // built per claim
            gtrace.WithTraceID(string(proc.ID)+"-"+proc.LeaseToken),
            gtrace.WithRepository(repo),
            gtrace.WithMetadata(gtrace.TraceMetadata{
                Labels: map[string]string{"process_id": string(proc.ID)},
            }),
        )
        ctx = gtrace.WithHandler(ctx, rec) // gollem's LLM client picks this up itself
        ctx = rec.StartAgentExecute(ctx)
        defer func() { _ = rec.Finish(ctx) }() // see below on defer, and on failing quietly
        return next(ctx, req)
    }
}),
```

Both halves are forced rather than stylistic:

- **The recorder is per claim.** A `Recorder` holds one trace, and starting a
  second on the same one attaches a child span instead of replacing it. Sharing
  one would braid every concurrently claimed Process into a single tree, and
  claims run in parallel (`WithMaxConcurrent`). The `Repository` it saves to has
  no trace state, so that one is built once and shared.
- **The id is per claim.** A store that keys by trace id — the bundled file one
  writes `{dir}/{trace_id}.json` — would have each claim overwrite the last if
  the id were the Process id alone. A lease token is minted fresh on every claim,
  so pairing the two is unique and still names the Process. Put the Process id on
  `Metadata.Labels` as well: `Repository.Save` receives the whole `*Trace`, so a
  store writing to a database keys on that rather than parsing the id apart.

Where the saving happens differs by backend, and it is the one thing to get
right:

| | What saves it | What to remember |
|---|---|---|
| `gollem/trace` recorder | `Finish` writes the whole tree through your `Repository` | Nothing is flushed at exit, so an unended span is still saved — as `duration: 0`, `status: ok`. A span you forget to close lies rather than going missing |
| `gollem/trace/otel` | `span.End()` hands off to the `TracerProvider`'s span processor; `Finish` is a no-op | Call `tp.Shutdown` after `Serve` returns, or the last batch never leaves the process |

Either way, end the span and save from a `defer`. A panicking claim never
returns to the middleware — the kernel recovers it outside — and that is exactly
the run whose trace is worth keeping. Saving must not fail the claim either:
returning an error from here would put the Process back for a retry it does not
need, so log it instead.

### What the request carries

`EffectContext` is enough to key an audit row and to correlate a whole process
tree: which Process, which agent, which transition, how many attempts it has
already taken, and `Metadata` — a copy of what `WithMetadata` set at spawn, so a
middleware can tag or scope by it without holding a `Repository`. **`Metadata`
is data, not a credential** ([ADR-0011](adr/0011-kernel-has-no-tenancy.md));
reading it is trusting whoever called `Spawn`.

Properties to design around, all detailed in `middleware.go` and
[ADR-0012](adr/0012-kernel-hooks-are-composable-middleware.md):

- **Nothing is persisted by the framework.** Whatever you want kept, you keep.
  A trace held in memory dies with the worker, which is the trade `Event` exists
  for when a record has to survive.
- **`ClaimMiddleware` and `StepMiddleware` must call `next` at most once.** For
  a claim, the first call settles the row; the second returns
  `ErrInvalidRequest`.
- **A panic in `ClaimMiddleware` fails the claim, not the worker.** It is the one
  hook that runs outside the transition, where a panic would otherwise take the
  poll goroutine — and the process — down with it.
- **A middleware is a real chokepoint, not a security gate.** `Generate`,
  `CallTool` and `SpawnChild` middleware is the outermost layer of its syscall —
  it wraps the `Limit` check and, for tool calls, name resolution and argument
  validation — so it can refuse a call fail-closed and see a call `Limit`
  later refuses. But `Syscalls.CallTool` is not the only path to a tool: a
  strategy holding a `gollem.Tool` value can call `Run` on it directly.
  Enforcement still belongs inside `Run` ([tools.md](tools.md)).
- **`StepMiddleware` sees the `Step` call, not the commit.** It sits between
  `DecodeState` and `EncodeState`; the commit happens after it returns. A
  transition that fails to commit is re-run, so the middleware runs again — the
  at-least-once model is visible here exactly as it is.
- **`StepMiddleware` must call `next` at most once.** A Step's effects — spawned
  children, emitted events, metrics — buffer per transition, not per call, so a
  retried Step would commit the discarded attempt's effects alongside the
  accepted one's. The second call returns `ErrInvalidRequest`. To decide a
  transition without running the strategy, skip `next` entirely and return a
  `NewStepResult`.
- **`StepRequest.Process` is a copy.** Writing to it changes nothing that is
  committed — which is deliberate, since the commit is built from the original
  and a middleware setting `Rev` would make every `Apply` conflict.
- **A request and a result live only for the handler call.** Nothing is
  deep-copied (the point of a middleware is that it may rewrite them), so their
  payloads, maps and slices are shared with the kernel and with whatever runs
  next. Handing one to a goroutine or a queue that outlives the call means
  copying what you need out of it first.
- **They fire on replays.** Effects run at least once, so the same logical
  operation may run through a middleware more than once. De-duplicate on your
  side if you need to.
- **No static type safety over the type-erased payloads.** A kernel-level
  middleware runs across every agent, so it cannot know a particular strategy's
  input, state or output type. Read one with `InitInput[I]` / `StepState[S]` /
  `SpawnInput[I]` / `ResultState[S]` (or `[any]` to observe without knowing the
  type), and replace one by deriving a new request (`NewInitRequest`,
  `NewStepRequest`, `NewSpawnRequest`) or by building a `NewStepResult`. A wrong
  type compiles and fails at run time with `ErrInvalidRequest` — the nature of a
  cross-cutting layer, not a gap to work around.
- **A Decision is the one payload with no `[any]` escape hatch.**
  `ResultDecision[O]` needs the agent's exact output type, because a Decision
  carries a type witness so that a nil interface output survives erasure. Use
  `DecisionKindOf` to branch on continue/suspend/done/fail without naming `O`.
- **A panic in middleware is not recovered by the chain.** Inside a transition
  the worker's own recovery turns it into a transition error and the Process
  retries; in `Init` it propagates to the `Spawn` caller.

`SpawnRequest.OnCommit(fn)` is the one thing a plain chain cannot express by
itself: child creation is buffered into the transition commit (ADR-0009), so
whether the child exists is only known later. `fn` is called once with that
outcome — `nil` when the transition committed, non-nil otherwise. Its scope is
the *transition*, not the child, and it runs after the commit, outside it, so a
panic in it is recovered and logged rather than becoming a transition error. The
`ctx` the middleware received has already ended if the worker is shutting down,
the lease was lost, or the step timeout passed; give I/O that must happen anyway a
context of its own.

### Which model a generate ran against

`GenerateRequest.Role` names the *role*, not the model — a `ModelRole` is a
pointer identity whose `String()` is a display name, and the kernel resolves it
to a client on every call. A middleware that meters or prices a run needs the
other half, and cannot get it from the request.

`GenerateResult.Model` carries it. The kernel fills it from the client the call
actually resolved to, after every middleware has had its chance to rewrite
`Role`, so it reports what ran rather than what was asked for:

```go
agentkit.WithGenerateMiddleware(func(next agentkit.GenerateHandler) agentkit.GenerateHandler {
    return func(ctx context.Context, req *agentkit.GenerateRequest) (*agentkit.GenerateResult, error) {
        res, err := next(ctx, req)
        if err == nil {
            meter(res.Model, res.InputTokens, res.OutputTokens)
        }
        return res, err
    }
})
```

The value is the name the client was **configured** with, not a model id the
provider's response may report: a price table is keyed by the configured name,
and an alias resolving to a dated snapshot would turn a startup-time
configuration check into a lookup failure in the middle of a run.

It is **empty when the client reports no name**. `gollem.ModelNamer` is
optional, and a client that does not implement it — a custom one, or gollem's
own mock — reports nothing; agentkit substitutes nothing for it. Empty means
"this client does not say", not "unknown model" in any stronger sense, so keep
whatever fallback you already had rather than treating it as an error. A
middleware that answers without calling `next` fills the field itself: the
kernel does not touch a result it did not build.

That last case owes the rest of the result too, and `History` is the field with
teeth. On an agent using `Syscalls.Session()`, the managed conversation assigns
`res.History` to its working copy and marks the transition dirty, so a result
returned without one saves an empty version and the commit publishes it — the
conversation is gone, and a `Session().CallTool` later in the same transition
reports `ErrInvalidRequest`. A short-circuiting middleware that may run for such
an agent should return `req.History` (what the request carried in) alongside
whatever it synthesised.

### Why a generate stopped

A `Generate` can return no error and an empty `Texts`, for example when the
model refused or ran into the token limit. `GenerateResult.FinishReason` reports
why the provider ended generation, which can help explain such a result. It is
gollem's `Response.FinishReason`, passed through unchanged — the provider's own
value, such as Claude's `"refusal"` or `"max_tokens"` or Gemini's `"STOP"` — and
empty when the provider reported none. It does not say which content blocks
came back. The "Finish Reason" section of gollem's `docs/llm.md` lists which
provider field it comes from. When a trace handler is in the ctx (see
`examples/tracing`), gollem's LLM client records the same value in the
`llm_call` span as `LLMCallData.Response.FinishReason`, also for a response with
no texts.

When the provider refused the request or blocked the prompt or the output,
`GenerateResult.Refusal` holds the details it gave: `Reason` (the provider's
code, such as `"refusal"`, `"content_filter"` or Gemini's `"SAFETY"`),
`Categories` (the policy or harm categories, such as Claude's `"cyber"`) and
`Explanation` (the provider's text, which is not guaranteed to be stable). It is
gollem's `Response.Refusal`, passed through unchanged, and nil when the provider
reported no refusal. It is set independently of `FinishReason`: gollem's OpenAI
Chat Completions client, for one, reports a refusal message under the finish
reason `"stop"`. The "Refusal Details" section of gollem's `docs/llm.md` lists
which provider fields each value comes from. gollem records the same details in
the `llm_call` span as `LLMCallData.Response.Refusal`. A Gemini
`PROHIBITED_CONTENT` block is not reported here: gollem's Gemini client returns
it as an error wrapping `gollem.ErrProhibitedContent`, which carries the same
details as the goerr values `refusal_reason`, `refusal_categories` and
`refusal_explanation`.

The kernel never turns a finish reason or a refusal into an error. When `err` is nil, the
call is metered like any other, and retrying, asking again with a larger limit,
or failing is the caller's decision. Errors the provider client returns itself
still propagate — gollem's OpenAI client, for one, returns an error when a
truncated response leaves tool arguments that are not valid JSON:

```go
res, err := sys.Generate(ctx, input, agentkit.WithSchema(schema))
if err != nil {
    return st, agentkit.Decision[Output]{}, err
}
if res.Refusal != nil {
    return st, agentkit.Fail[Output](agentkit.FailureStrategyError,
        fmt.Sprintf("refused (%s, categories %v)", res.Refusal.Reason, res.Refusal.Categories)), nil
}
if len(res.Texts) == 0 {
    return st, agentkit.Fail[Output](agentkit.FailureStrategyError,
        fmt.Sprintf("no output (finish reason %q)", res.FinishReason)), nil
}
```

## Choosing

- **A durable audit record that must exist before an action happens** → inside
  the tool's `Run`. Middleware runs inline and is not a journal.
- **Progress your application reacts to** → `Emit`, then tail your own store.
- **Telling something outside about a finished run** → pick a tier in
  [Delivering a result](#delivering-a-result). Best-effort is the default answer;
  reach past it only when a miss actually costs something.
- **Distributed tracing / metrics export / tool policy** → middleware. Time it
  from `Claim`, which is the one hook that brackets a stretch of real work on one
  worker; the rest bracket a single call.
- **Releasing something a `ToolFactory` opened** → `ClaimMiddleware`. It is the
  only scope with a teardown.
- **Enforcing a budget** → `Strategy.Limit`.
- **Reporting usage** → `Metrics`.

## Logging

`WithLogger(*slog.Logger)` supplies the kernel's logger, used for things like a
recovered `SpawnRequest.OnCommit` panic. It defaults to `slog.Default()`.
