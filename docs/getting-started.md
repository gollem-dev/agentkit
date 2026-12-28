# Getting started

## Requirements

- Go 1.26 or later
- A [gollem](https://github.com/gollem-dev/gollem) LLM client

```bash
go get github.com/gollem-dev/agentkit
```

## The smallest working program

```go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/gollem-dev/agentkit"
	"github.com/gollem-dev/agentkit/repository/memory"
	"github.com/gollem-dev/agentkit/strategy/simple"
	"github.com/gollem-dev/gollem/llm/claude"
)

func main() {
	ctx := context.Background()

	client, err := claude.New(ctx, os.Getenv("ANTHROPIC_API_KEY")) // any gollem LLM client
	if err != nil {
		log.Fatal(err)
	}

	// 1. Register. The typed handle it returns is the only way to spawn this
	//    agent, so the input type is checked at compile time.
	reg := agentkit.NewRegistry()
	assistant, err := simple.Register(reg, "assistant", 1)
	if err != nil {
		log.Fatal(err)
	}

	// 2. Construct the kernel: repository, default model, registry. memory.New()
	//    keeps runs in this process — see "Choosing storage" below for the rest.
	kernel, err := agentkit.New(memory.New(), client, reg)
	if err != nil {
		log.Fatal(err)
	}

	// 3. Spawn. This writes a pending Process and returns its id; nothing has
	//    executed yet.
	pid, err := assistant.Spawn(ctx, kernel, simple.Input{Prompt: "Summarize the news"})
	if err != nil {
		log.Fatal(err)
	}

	// 4. Serve. A deployment runs this in its own process, and in as many of them
	//    as it likes. Here it runs in the background just long enough to finish
	//    this one Process.
	serveCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() {
		if err := kernel.Serve(serveCtx); err != nil {
			log.Print(err)
		}
	}()

	for {
		proc, err := kernel.GetProcess(ctx, pid)
		if err != nil {
			log.Fatal(err)
		}
		if !proc.Status.Terminal() {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		if proc.Status != agentkit.ProcessSucceeded {
			log.Fatalf("run %s: %+v", proc.Status, proc.Failure)
		}

		var out simple.Output // the strategy owns this format; the kernel stored bytes
		if err := json.Unmarshal(proc.Output, &out); err != nil {
			log.Fatal(err)
		}
		fmt.Println(out.Texts)
		return
	}
}
```

```bash
ANTHROPIC_API_KEY=... go run .
```

Four steps, always in this order: **register → construct → spawn → serve.**

`Register` must complete before any `Spawn` or `Serve`; afterwards the
`Registry` is read-only.

This program prints the answer and exits, so the polling loop at the end is there
to keep one file self-contained. A real deployment does not poll in the caller:
`Serve` runs in its own worker deployment, and the application learns that a run
finished by reading the `Process` when it needs to (see [Reading
results](#reading-results)) or by wiring a handler at registration (see [Being
told when a run finishes](#being-told-when-a-run-finishes)). `Serve` on its own
blocks until the context is cancelled.

## Spawning is asynchronous

`Spawn` runs the strategy's `Init` synchronously (so a bad input is an error you
get right there), writes a `pending` process row, and returns its ID. Nothing
executes until a `Serve` worker claims it — on an instance already running
`Serve`, that claim is usually dispatched eagerly rather than waiting for the
next poll ([ADR-0016](adr/0016-eager-dispatch-is-a-scheduling-optimization.md)).

That separation is the point: the process that accepts a request and the process
that runs the agent do not have to be the same one, or even be alive at the same
time.

## Reading results

```go
proc, err := kernel.GetProcess(ctx, pid)
// proc.Status  — pending / running / waiting / succeeded / failed / cancelled
// proc.Output  — the strategy's Done output, when succeeded
// proc.Failure — the code and message, when failed
```

`Output` is whatever the strategy's `EncodeOutput` produced — agentkit never
parses it (see [ADR-0007](adr/0007-kernel-neutral-to-serialization.md)). The
bundled strategies use JSON:

```go
var out simple.Output
if err := json.Unmarshal(proc.Output, &out); err != nil { ... }
```

## Being told when a run finishes

Polling is not the only option. Wire a handler at registration and it runs once
the terminal state is committed, with the output already typed:

```go
agent, err := simple.Register(reg, "assistant", 1,
    simple.WithOnFinish(func(ctx context.Context, pid agentkit.ProcessID,
        res agentkit.FinishResult[simple.Output]) error {
        switch res.Status {
        case agentkit.ProcessSucceeded:
            return post(ctx, res.Output.Texts)
        case agentkit.ProcessFailed:
            return alert(ctx, res.Failure.Code, res.Failure.Message)
        default: // cancelled
            return nil
        }
    }),
)
```

Two things to know before you build on it.

**Delivery is best-effort.** The handler never fires twice, but if the worker
dies between committing the terminal state and calling it, nothing retries and
it never fires at all. That is the right trade for most notifications; when it is
not, [Delivering a result](observability.md#delivering-a-result) lays out the two
durable tiers — a parent process on `WaitChildren` for follow-up that is itself
agent work, and an outbox inside your own `Repository.Apply` for an external
destination. See [ADR-0014](adr/0014-completion-handlers-are-best-effort.md) and
[ADR-0018](adr/0018-durable-delivery-is-built-in-repository-apply.md).

**It runs synchronously, on whichever instance committed the transition.** A
slow handler delays that worker's next claim, so keep it short or hand off. For
a `cancelled` process the committing instance is whoever called `Cancel`, which
is usually your application rather than a worker. Cancelling a process also
cancels its descendants ([ADR-0021](adr/0021-cancel-reaches-every-descendant.md)),
and each one's handler runs on whichever instance commits that descendant's own
terminal state: the instance that cancelled its parent when the descendant was
pending or waiting, otherwise the worker that claims it.

## Answering a question

A strategy that suspends on a question parks the process in `waiting`. Find the
open awaits and respond:

```go
awaits, err := kernel.ListAwaits(ctx, pid)
for _, aw := range awaits {
    if aw.Status == agentkit.AwaitOpen && aw.Kind == agentkit.AwaitQuestion {
        log.Println("asked:", string(aw.Question))
    }
}

err = kernel.Respond(ctx, pid, "confirm", []byte("yes"),
    agentkit.WithRespondedBy("user:alice"))
```

`Respond` flips the process back to `pending` so a worker picks it up. Only an
open await accepts a response — the second responder gets `ErrAwaitClosed`.

## Adding tools

Tools are plain `gollem.Tool`s, built per claim by a `ToolFactory`:

```go
kernel, err := agentkit.New(memory.New(), client, reg,
    agentkit.WithToolFactory(func(ctx context.Context, proc *agentkit.Process) ([]gollem.Tool, error) {
        return []gollem.Tool{searchTool, weatherTool}, nil
    }),
)
```

The factory receives the `*Process`, so it can vary tools by `proc.Agent` or
`proc.Metadata`. Read [tools.md](tools.md) before wiring anything with side
effects — replay makes idempotency your responsibility.

## Choosing storage

| Implementation | Use it for |
|---|---|
| `repository/memory` | tests, development, one-shot runs |
| `repository/filesystem` | a single local process that should survive a restart |
| your own | anything with more than one host |

```go
repo, err := filesystem.New("/var/lib/myagent")
defer repo.Close()
```

`filesystem` holds an exclusive lock on its directory, so only one process may
open it. Neither bundled implementation is meant for multi-host workers — see
[persistence.md](persistence.md) to write your own, and verify it with
`repotest`.

## Running workers

```go
err := kernel.Serve(ctx,
    agentkit.WithWorkerID("worker-1"),
    agentkit.WithPollConcurrency(4),
    agentkit.WithPollInterval(200*time.Millisecond),
    agentkit.WithLease(30*time.Second),
)
```

`Serve` blocks until the context is cancelled. Run it in as many processes as
you like — claims are exclusive, and a worker that dies has its processes picked
up once the lease expires.

Cancelling the context is also how you shut a worker down. It puts the rows it
was driving back to `pending` before returning, so another instance takes them
straight away rather than waiting out the lease; `WithSettleTimeout` bounds how
long those writes may take, and has to fit inside your host's grace period. See
[execution-model.md](execution-model.md).

An application that only submits work simply never calls `Serve`.

### Sizing the lease

A lease is **not** a timeout on a transition. It marks the point from which
another worker may assume this one died. A worker keeps renewing it, every third
of the lease while a transition runs and again on every commit, so a slow LLM
call does not need a long one.

Size it against **how soon a crashed worker's Processes should be picked up**, and
leave room for a pause in the worker or the store: a worker that cannot renew for
a whole lease can be taken over, and the transition runs a second time, LLM call
and tool calls included.

Building the tools is not covered. A `ToolFactory` that takes longer than the
lease can be taken over too.

### Bounding one transition

`WithStepTimeout` is the ceiling on a single transition, 30 minutes by default (or
the lease, if that is longer). It exists for the call that never comes back: when
it is reached, the transition's context expires and the lease stops being renewed.

The default is not a measured duration. It covers three attempts of ten minutes,
which is what gollem's Vertex AI Claude client lets one `Generate` spend by
default.

> **Upgrading from v0.4.x.** Transitions had no time limit before. One longer than
> 30 minutes completed as long as no other worker or poll loop was free to take it
> over; now its context expires at 30 minutes. If yours can run longer, set
> `WithStepTimeout` to a larger value. No value means "unlimited".
>
> A custom `Repository` also has to implement `RenewLease`, and its claim may need
> a stricter condition: see
> [persistence.md](persistence.md#renewal-does-not-move-rev).

- A `Step` that returns an error because its `ctx` expired is retried, up to
  `WithMaxStepAttempts`.
- A `Step` that ignores its `ctx` can be taken over when the lease lapses, up to
  `WithMaxUncleanReclaims`. The stuck goroutine is not stopped: it keeps its
  `WithMaxConcurrent` slot, and `Serve` cannot return until it ends.
- A `Step` that completes anyway is committed, and neither bound is charged.
  `strategy/simple` does this when a **tool** hits the timeout: every tool error,
  this one included, is handed to the model as that call's result. Tools later in
  the same round are called with an expired `ctx`. A deadline per tool call, as
  below, keeps one slow tool from using up the time of the others.

Raise it if a transition can legitimately take longer. To give up on a single call
sooner, set a deadline where the call is made, with `WithGenerateMiddleware` or
`WithToolCallMiddleware`:

```go
func(next agentkit.GenerateHandler) agentkit.GenerateHandler {
    return func(ctx context.Context, req *agentkit.GenerateRequest) (*agentkit.GenerateResult, error) {
        ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
        defer cancel()
        return next(ctx, req)
    }
}
```

The reasoning is in
[ADR-0022](adr/0022-a-running-transition-renews-its-lease.md).

### The two retry bounds

They look similar and mean different things:

| Option | Bounds | Says |
|---|---|---|
| `WithMaxStepAttempts` | attempts that returned an **error** | the strategy keeps failing — read its code |
| `WithMaxUncleanReclaims` | claims that **died mid-transition**, or never returned from it | workers keep dying, or a `Step` ignores its `ctx` — look at the workers and at what they were calling |

They are separate because an error tells you how far the last attempt got, while
a vanished claim tells you nothing: it may have completed every side effect and
died just before committing. If duplicated side effects are unacceptable for an
agent, set `WithMaxUncleanReclaims(0)` — the Process then fails as
`unclean_reclaim` rather than being re-run after a crash.

Details in [process-lifecycle.md](design/process-lifecycle.md) and
[ADR-0015](adr/0015-unclean-reclaims-are-counted-and-bounded.md).

### How soon a retry happens

Those two bound *whether* a retry happens. `WithRetryBackoff` decides *how
soon*: it is handed the attempt count and returns the wait before the Process
becomes claimable again. The default doubles from a second and caps at a minute.

The reason to replace it is usually jitter. A fleet whose calls to one provider
all failed at once will otherwise all retry at once, and the second wave fails
for the same reason as the first:

```go
k.Serve(ctx, agentkit.WithRetryBackoff(func(attempts int) time.Duration {
	base := min(time.Duration(1<<min(attempts, 6))*time.Second, time.Minute)
	return base + time.Duration(rand.Int64N(int64(base/4)))
}))
```

The wait is stored on the Process as its wake time, so it only holds if your
`Repository` honours it — the reference implementations do, and
[persistence.md](persistence.md) states the rule for your own.

Its precision is bounded by `WithPollInterval`, not by the value you return: a
requeued Process is deliberately passed over by eager dispatch, so a poll is what
picks it back up. Timers wake the same way, for the same reason.

## Next

- [examples/](../examples/) — the same shape as a program you can run, plus one
  each for tools, human confirmation, crash recovery, child processes and
  middleware. They are a separate module: `cd examples && go run ./quickstart`.
- [Execution model](execution-model.md) — **read this before shipping anything
  with side effects.**
- [Concepts](concepts.md) — the vocabulary.
- [Writing a strategy](writing-strategies.md) — when the bundled ones are not
  enough.
