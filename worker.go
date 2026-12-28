package agentkit

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/gollem-dev/gollem"
	"github.com/google/uuid"
	"github.com/m-mizutani/goerr/v2"
)

// ServeOption configures Serve.
type ServeOption func(*serveConfig)

type serveConfig struct {
	workerID           string
	lease              time.Duration
	pollInterval       time.Duration
	maxStepsPerClaim   int
	maxStepAttempts    int
	maxUncleanReclaims int
	maxCancelDeferrals int
	pollConcurrency    int // soft limit: number of parallel poll (claim) loops.
	maxConcurrent      int // hard limit: max claims driven at once (poll + eager).
	settleTimeout      time.Duration
	stepTimeout        time.Duration
	retryBackoff       RetryBackoff
}

// RetryBackoff decides how long a requeued Process waits before it is claimable
// again. attempts is the error count the requeue is about to store, so the first
// failure of a transition asks for attempts=1.
//
// A fault that is not the strategy's — a ToolFactory error, a refused or failing
// Claim middleware — does not charge an attempt, so it asks with the count
// unchanged (0 unless an earlier transition already failed). A middleware that
// refuses every claim therefore keeps asking with the same number: return a
// constant there rather than expecting the curve to climb.
//
// It runs on the requeue path while the claim still holds its lease. Keep it
// pure and cheap — do not block, and do not reach for a store.
type RetryBackoff func(attempts int) time.Duration

// defaultRetryBackoff is the wait a requeued Process serves before it becomes
// claimable again: 2^attempts seconds, capped at a minute.
func defaultRetryBackoff(attempts int) time.Duration {
	// Clamping below keeps the shift count non-negative: a bogus stored
	// StepAttempts would otherwise panic at run time on a negative shift.
	n := min(max(0, attempts), 6)
	return min(time.Duration(1<<n)*time.Second, time.Minute)
}

// WithWorkerID sets the worker id (diagnostic). Default: hostname + "/" + uuid v7.
func WithWorkerID(id string) ServeOption { return func(c *serveConfig) { c.workerID = id } }

// WithLease sets the lease duration. Default: 60s.
//
// It decides how long another worker waits before taking over a Process whose
// worker stopped, not how long a transition may run: the worker renews the lease
// every third of it while a transition is executing. Bound the transition itself
// with WithStepTimeout. A value <= 0 disables renewal.
func WithLease(d time.Duration) ServeOption { return func(c *serveConfig) { c.lease = d } }

// WithPollInterval sets the claim poll interval. Default: 500ms.
func WithPollInterval(d time.Duration) ServeOption {
	return func(c *serveConfig) { c.pollInterval = d }
}

// WithMaxStepsPerClaim sets how many transitions one claim runs. Default: 16.
// A value < 1 is treated as the default (0 would run no transition and release,
// which under eager dispatch re-submits in a tight loop).
func WithMaxStepsPerClaim(n int) ServeOption { return func(c *serveConfig) { c.maxStepsPerClaim = n } }

// WithMaxCancelDeferrals bounds how many transitions a claim may run after it
// observes a cancel request while the managed conversation still holds a tool
// call nobody answered. Default: one less than WithMaxStepsPerClaim, i.e. the
// rest of the claim. Zero finalizes at the first boundary, which is the
// behaviour from before this option existed. It is clamped below
// WithMaxStepsPerClaim so a cancel always lands inside the claim that observed
// it rather than surviving a release and starting the count over.
//
// Raising it does not make a cancel land on a usable transcript by itself: only
// a strategy that answers its tool calls produces a boundary worth waiting for.
// See docs/writing-strategies.md.
func WithMaxCancelDeferrals(n int) ServeOption {
	return func(c *serveConfig) { c.maxCancelDeferrals = n }
}

// WithMaxStepAttempts sets the step retry limit. Default: 3. This bounds
// attempts that ended in an ERROR; a claim that died mid-transition is bounded
// separately by WithMaxUncleanReclaims.
func WithMaxStepAttempts(n int) ServeOption { return func(c *serveConfig) { c.maxStepAttempts = n } }

// WithMaxUncleanReclaims bounds how many times a Process may be taken over
// after a claim died mid-transition. Default: 3. Exceeding it terminates the
// Process as failed with FailureUncleanReclaim.
//
// This is deliberately separate from WithMaxStepAttempts: an error tells the
// strategy how far the previous attempt got, whereas a vanished claim tells it
// nothing — the transition may have run every effect and died before its
// commit, and a lease-expiry reclaim may overlap a predecessor that is still
// running. A Step that outlives WithStepTimeout without returning is counted here
// too, because it can only be taken over once its lease lapses. Callers that
// cannot tolerate duplicated side effects set this to 0.
//
// The bound is compared as `UncleanReclaims > n`, matching the
// `StepAttempts+1 > n` convention: n permits n further attempts after the
// first. n=0 therefore finalizes the Process on the first unclean reclaim,
// without running Step at all.
func WithMaxUncleanReclaims(n int) ServeOption {
	return func(c *serveConfig) { c.maxUncleanReclaims = n }
}

// WithRetryBackoff sets the wait a requeued Process serves before it becomes
// claimable again. Default: 2^attempts seconds, capped at a minute. A nil
// function restores that default, and a negative duration is treated as zero.
//
// The kernel decides *whether* to retry (WithMaxStepAttempts) and you decide
// *how soon*. Two things the fixed default cannot express are the usual reasons
// to set it: jitter, so a fleet that failed together does not retry together;
// and a shorter curve in tests, which otherwise spend the real seconds.
//
//	agentkit.WithRetryBackoff(func(attempts int) time.Duration {
//		base := min(time.Duration(1<<min(attempts, 6))*time.Second, time.Minute)
//		return base + time.Duration(rand.Int64N(int64(base/4)))
//	})
//
// The wait is written to the Process as its wake time, and a pending Process is
// not claimable until it passes. A Repository that does not honour that (see the
// ClaimNextProcess contract) will retry as fast as it polls whatever this says.
func WithRetryBackoff(fn RetryBackoff) ServeOption {
	return func(c *serveConfig) { c.retryBackoff = fn }
}

// WithPollConcurrency sets the number of parallel poll (claim) loops — the soft
// limit on polling-driven concurrency. Default: 1. It is sub-capped by the hard
// limit (WithMaxConcurrent).
func WithPollConcurrency(n int) ServeOption {
	return func(c *serveConfig) { c.pollConcurrency = n }
}

// WithSettleTimeout bounds one settle — every store call that moves a claimed
// row out of `running`, including a read the settle makes to decide what to
// write. It runs on a context the caller cannot cancel, so this is what stops
// it, and it must fit inside whatever grace period the host allows between
// asking the process to stop and killing it. Default: 5s. A value <= 0 restores
// the default.
//
// A settle is what moves a claimed row out of `running` — a requeue, a release,
// or an external finalize. It deliberately does not inherit the Serve context's
// cancellation, because that cancellation is frequently the very reason the row
// has to be settled; this timeout is what keeps a worker on its way out from
// being held open by a store that stopped answering.
func WithSettleTimeout(d time.Duration) ServeOption {
	return func(c *serveConfig) { c.settleTimeout = d }
}

// defaultSettleTimeout leaves room for the rest of a shutdown: hosts commonly
// allow around 10s between asking a process to stop and killing it, and a settle
// is a single row update.
const defaultSettleTimeout = 5 * time.Second

// WithStepTimeout bounds how long one transition may run before the kernel
// treats it as unresponsive. Default: 30m, or the lease if that is longer. A
// value <= 0 restores the default.
//
// Reaching it does two things at once. The transition's context expires, so a
// Step that honours its context returns an error and is retried under
// WithMaxStepAttempts. The lease also stops being renewed, so a Step that ignores
// its context is taken over when the lease lapses, under WithMaxUncleanReclaims.
// A Step that completes anyway is committed as long as nobody has taken over, and
// charges neither counter. That includes a strategy that records a timed-out tool
// call as a result for the model and carries on, as strategy/simple does.
//
// The default is a ceiling for the abnormal case, not a measured duration: it
// covers three attempts of ten minutes, which is what gollem's Vertex AI Claude
// client lets a single Generate spend by default. It is raised to the lease when
// that is longer, so a lease sized for long transitions does not get cut short.
//
// Compatibility: before this option existed nothing bounded a transition, and one
// longer than 30 minutes completed if no other worker was free to take it over.
// Its context now expires at the default. Set a larger value if a transition can
// legitimately run longer; there is no value that means unlimited.
//
// To give up on one call sooner, set a deadline on the ctx in a
// GenerateMiddleware or a ToolCallMiddleware.
//
// It cannot stop a goroutine: a Step that never returns keeps its concurrency
// slot, and keeps Serve from returning, until it does.
func WithStepTimeout(d time.Duration) ServeOption {
	return func(c *serveConfig) { c.stepTimeout = d }
}

// defaultStepTimeout covers three ten-minute attempts, which is what gollem's
// Vertex AI Claude client allows a single Generate to spend by default.
const defaultStepTimeout = 30 * time.Minute

// settleMark tags a context produced by withSettleCtx, so a nested call is
// recognised as the same settle rather than a new budget.
type settleMark struct{}

// withSettleCtx runs fn on the context every read and write that moves a row OUT
// of running uses. That context keeps the parent's values (tracing and logging
// scope) and drops its cancellation.
//
// The detach is unconditional rather than conditional on parent.Err() != nil: a
// check would leave the cancel free to arrive between the test and the write,
// which is the same failure with a smaller window.
//
// A settle that reads before it writes reaches this twice — once to decide from
// the row, once inside the requeue or finalize that acts on it. A parent that is
// already a settle context is passed through, so the timeout bounds the settle
// as a whole rather than each of its store calls.
//
// It takes fn rather than returning the context and its cancel so the cancel
// cannot be dropped: releasing the timer is the caller's obligation on every
// path, and there is only one path here.
func withSettleCtx[T any](parent context.Context, d time.Duration, fn func(context.Context) T) T {
	if parent.Value(settleMark{}) != nil {
		return fn(parent)
	}
	detached := context.WithValue(context.WithoutCancel(parent), settleMark{}, struct{}{})
	ctx, cancel := context.WithTimeout(detached, d)
	defer cancel()
	return fn(ctx)
}

// WithMaxConcurrent sets the hard limit: the maximum number of claims this Serve
// drives at once, counting both poll loops and eager dispatch. Default: 64. It
// is the capacity of a single semaphore shared by both; eager dispatch may burst
// up to it, and WithPollConcurrency is clamped to it. This bounds concurrent
// drivers, not `running` rows (a driver that panics frees its slot while the row
// stays running until its lease expires; other instances are not counted).
func WithMaxConcurrent(n int) ServeOption {
	return func(c *serveConfig) { c.maxConcurrent = n }
}

// defaultMaxConcurrent is the default hard limit. It is a moderate ceiling
// rather than a CPU-count derivation because a claim is I/O-bound (an LLM call),
// not CPU-bound; tune it to the deployment's LLM rate limits and memory.
const defaultMaxConcurrent = 64

// defaultMaxStepsPerClaim is the default (and clamp floor) for how many
// transitions one claim runs.
const defaultMaxStepsPerClaim = 16

// defaultMaxCancelDeferrals gives a cancelled Process the rest of its claim to
// close the conversation, so the claim itself is the bound rather than a second
// number chosen independently of it. A strategy that closes its tool rounds
// needs one transition; one that does not would not close in five either, so a
// smaller number saves nothing and only cuts short the legitimate shape that
// answers one call per transition.
const defaultMaxCancelDeferrals = defaultMaxStepsPerClaim - 1

func newServeConfig(opts []ServeOption) serveConfig {
	host, _ := os.Hostname()
	cfg := serveConfig{
		workerID:           host + "/" + uuid.Must(uuid.NewV7()).String(),
		lease:              60 * time.Second,
		pollInterval:       500 * time.Millisecond,
		maxStepsPerClaim:   defaultMaxStepsPerClaim,
		maxStepAttempts:    3,
		maxUncleanReclaims: 3,
		maxCancelDeferrals: defaultMaxCancelDeferrals,
		pollConcurrency:    1,
		maxConcurrent:      defaultMaxConcurrent,
		settleTimeout:      defaultSettleTimeout,
		retryBackoff:       defaultRetryBackoff,
	}
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.retryBackoff == nil {
		cfg.retryBackoff = defaultRetryBackoff
	}
	// A non-positive settle timeout would make every settle fail before it
	// reached the store — the failure this bound exists to prevent.
	if cfg.settleTimeout <= 0 {
		cfg.settleTimeout = defaultSettleTimeout
	}
	// Raised to the lease so a caller who sized the lease for a long transition,
	// which is what it had to cover before renewal existed, is not cut short.
	if cfg.stepTimeout <= 0 {
		cfg.stepTimeout = max(defaultStepTimeout, cfg.lease)
	}
	// Clamp order matters: the hard limit must be >= 1 first (a zero hard limit
	// would let no poll loop ever acquire a slot, deadlocking Serve), then the
	// soft limit >= 1, then soft <= hard so poll loops can always acquire.
	if cfg.maxConcurrent < 1 {
		cfg.maxConcurrent = defaultMaxConcurrent
	}
	if cfg.pollConcurrency < 1 {
		cfg.pollConcurrency = 1
	}
	if cfg.pollConcurrency > cfg.maxConcurrent {
		cfg.pollConcurrency = cfg.maxConcurrent
	}
	// maxStepsPerClaim must be >= 1. Zero means "run no transition, release", and
	// under eager dispatch that release re-submits immediately — a tight claim ->
	// release -> re-dispatch loop that churns goroutines and hammers the store.
	if cfg.maxStepsPerClaim < 1 {
		cfg.maxStepsPerClaim = defaultMaxStepsPerClaim
	}
	// Clamped after maxStepsPerClaim, against its final value. A deferral bound at
	// or above it would let the claim end before the bound is reached: the Process
	// would be released, re-claimed, and start counting again, so a conversation
	// that never closes would keep a cancel pending indefinitely.
	if cfg.maxCancelDeferrals < 0 {
		cfg.maxCancelDeferrals = 0
	}
	if cfg.maxCancelDeferrals >= cfg.maxStepsPerClaim {
		cfg.maxCancelDeferrals = cfg.maxStepsPerClaim - 1
	}
	return cfg
}

// Serve runs claim loops until ctx is done (blocking). WithPollConcurrency loops
// share a workerID; the per-claim LeaseToken is the fence identity (D50). It also
// installs the eager dispatcher for this Kernel: a Process becoming runnable here
// (Spawn/Respond/child/parent) is driven immediately rather than at the next poll
// (ADR-0016). Only one Serve may be active per Kernel; a second returns
// ErrServeActive, because the dispatcher and its concurrency semaphore are
// per-Serve state that a second Serve would silently clobber.
func (k *Kernel) Serve(ctx context.Context, opts ...ServeOption) error {
	cfg := newServeConfig(opts)
	sem := newSemaphore(cfg.maxConcurrent)
	d := &dispatcher{k: k, ctx: ctx, cfg: cfg, sem: sem}
	if !k.dispatcher.CompareAndSwap(nil, d) {
		return goerr.Wrap(ErrServeActive, "another Serve is already active on this Kernel")
	}
	// Drain BEFORE clearing the pointer, not after. While close() stops new
	// submits and waits out in-flight eager runs, the pointer still points at the
	// (now closed) dispatcher, so dispatch() degrades to polling and a second
	// Serve still sees non-nil and gets ErrServeActive. Clearing first would let a
	// second Serve install its own dispatcher while this one's eager runs are
	// still draining — two live dispatchers, two semaphores, hard limit doubled.
	defer func() {
		d.close()
		k.dispatcher.CompareAndSwap(d, nil) // owner-checked: never clears a successor's pointer.
	}()
	var wg sync.WaitGroup
	for i := 0; i < cfg.pollConcurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			k.serveLoop(ctx, cfg, sem)
		}()
	}
	wg.Wait()
	return ctx.Err()
}

// serveLoop polls for runnable Processes. It acquires a hard-limit slot before
// claiming (never after), so it never holds a claim while blocked for a slot —
// which would let the lease lapse and be charged as an unclean reclaim. The
// semaphore is shared with eager dispatch, bounding total concurrent claims to
// the hard limit.
func (k *Kernel) serveLoop(ctx context.Context, cfg serveConfig, sem semaphore) {
	for ctx.Err() == nil {
		if !sem.acquire(ctx) {
			return // ctx done.
		}
		proc, err := k.repo.ClaimNextProcess(ctx, cfg.workerID, k.clock().Add(cfg.lease), k.clock())
		if err != nil {
			sem.release()
			k.logger.Error("claim failed", "error", err)
			sleepOrDone(ctx, cfg.pollInterval)
			continue
		}
		if proc == nil {
			sem.release()
			sleepOrDone(ctx, cfg.pollInterval)
			continue
		}
		k.runClaim(ctx, cfg, proc)
		sem.release()
	}
}

func sleepOrDone(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// claimRun tracks what became of one claim while its chain runs. It is guarded
// because a middleware may hand `next` to another goroutine — which the contract
// forbids (see ClaimMiddleware), but a forbidden middleware must degrade to a
// clean abandon rather than to a data race and a write to a row someone is still
// driving.
type claimRun struct {
	mu        sync.Mutex
	entered   bool         // the base handler was called.
	completed bool         // driveClaim returned, so outcome is meaningful.
	outcome   ClaimOutcome // what driveClaim did to the row.
}

func (r *claimRun) enter() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.entered {
		return false
	}
	r.entered = true
	return true
}

func (r *claimRun) finish(o ClaimOutcome) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.completed = true
	r.outcome = o
}

func (r *claimRun) read() (entered, completed bool, o ClaimOutcome) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.entered, r.completed, r.outcome
}

// runClaim wraps one claim in the Claim middleware chain and settles whatever
// the chain leaves undone. The outcome it returns is what driveClaim actually
// did to the row, never what a middleware returned: eager dispatch re-submits on
// ClaimReleased, so a middleware reporting that for a claim which did not
// release would spin the same Process (the reason WithMaxStepsPerClaim(0) is
// clamped away, reached through the chain instead).
//
// Everything here runs under one recovery, chain construction included: a
// middleware that panics while being applied, or a ToolFactory that panics
// inside driveClaim, must not take the poll goroutine — and with it the
// process — down. serveLoop has no recovery of its own.
func (k *Kernel) runClaim(ctx context.Context, cfg serveConfig, proc *Process) (outcome ClaimOutcome) {
	claimToken := proc.LeaseToken // the fence identity for this claim (D50).
	run := &claimRun{}

	err := k.recoverClaim(func() error {
		base := func(c context.Context, _ *ClaimRequest) (ClaimOutcome, error) {
			if !run.enter() {
				return ClaimRefused, goerr.Wrap(ErrInvalidRequest,
					"claim middleware called next more than once")
			}
			o := k.driveClaim(c, cfg, proc, claimToken)
			run.finish(o)
			return o, nil
		}
		h := chainClaim(k.claimMW, base)
		if h == nil {
			return goerr.Wrap(ErrInvalidConfig, "claim middleware returned a nil handler")
		}
		// The Process handed to middleware is a copy for the same reason
		// StepRequest.Process is: the commit is built from the original. Paid for
		// only when a Claim middleware is actually registered.
		view := proc
		if len(k.claimMW) > 0 {
			view = proc.clone()
		}
		returned, cerr := h(ctx, &ClaimRequest{Process: view})
		if _, completed, real := run.read(); completed && cerr == nil && returned != real {
			k.logger.Warn("claim middleware rewrote the outcome; ignored",
				"process", proc.ID, "returned", string(returned), "actual", string(real))
		}
		return cerr
	})

	entered, completed, real := run.read()
	switch {
	case completed:
		// driveClaim settled the row, so a failure out here cannot change what was
		// committed — it is reported, not acted on.
		if err != nil {
			k.logger.Error("claim middleware failed after the claim ran",
				"process", proc.ID, "outcome", string(real), "error", err)
		}
		return real
	case entered && err == nil:
		// The base handler was called and has not returned, yet the chain has: a
		// middleware handed next to another goroutine. The claim still holds the
		// lease and will settle the row itself, so this frame must touch nothing.
		k.logger.Error("claim middleware returned before next completed; abandoning the frame",
			"process", proc.ID)
		return ClaimAbandoned
	case entered:
		// driveClaim did not finish: it panicked. Put the row back rather than
		// leaving it running until the lease lapses, which the next claim would
		// have to charge as an unclean reclaim (ADR-0015).
		return k.settleFailedClaim(ctx, cfg, proc, claimToken, goerr.Wrap(err, "claim panicked"))
	case err != nil:
		return k.settleFailedClaim(ctx, cfg, proc, claimToken, goerr.Wrap(err, "claim middleware"))
	default:
		// Refused: next was never called. Put the Process back with a backoff so a
		// middleware that keeps refusing throttles instead of spinning.
		return k.settleFailedClaim(ctx, cfg, proc, claimToken,
			goerr.New("claim refused by middleware", goerr.V("process", proc.ID)))
	}
}

// settleFailedClaim puts a Process back after the claim never ran or never
// finished. It reports ClaimAbandoned when the row could not be moved, because
// that — not "requeued" — is what happened to it.
func (k *Kernel) settleFailedClaim(ctx context.Context, cfg serveConfig, proc *Process,
	claimToken string, cause error) ClaimOutcome {
	if err := k.requeueInfra(ctx, cfg, proc, claimToken, cause); err != nil {
		return ClaimAbandoned
	}
	return ClaimRequeued
}

// recoverClaim runs fn and turns a panic into an error. runTransition already
// recovers a panic raised inside a transition, and callLimit the one at the
// boundary; this covers the rest of the claim scope — chain construction, the
// ToolFactory, a caller's RetryBackoff — none of which serveLoop guards.
func (k *Kernel) recoverClaim(fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = goerr.New("claim panic", goerr.V("panic", fmt.Sprint(r)))
		}
	}()
	return fn()
}

// finalizeClaimed finalizes the Process and names what became of the row. Only a
// terminal commit that landed is ClaimFinished: a failure means the row is not
// terminal — the lease was lost, or the store refused — so this worker walked
// away from it and a later claim recovers it.
//
// The whole commit runs on the settle context, its reads included. An external
// termination is one of the ways a claimed row leaves `running`, and a shutdown
// is one of the things that produces one (a cancelled Process finalizes here),
// so a commit inheriting the claim's cancellation would leave the row running
// under a lease nobody renews.
func (k *Kernel) finalizeClaimed(ctx context.Context, cfg serveConfig, proc *Process, mut terminalMutator,
	claimToken string, foldMetrics Metrics) ClaimOutcome {
	return withSettleCtx(ctx, cfg.settleTimeout, func(sctx context.Context) ClaimOutcome {
		if err := k.finalize(sctx, proc, mut, claimToken, foldMetrics); err != nil {
			k.logger.Error("finalize failed", "process", proc.ID, "error", err)
			return ClaimAbandoned
		}
		return ClaimFinished
	})
}

// failOrRequeue finalizes the Process when its error budget is spent, and puts
// it back otherwise. The four places a transition can fail share it so they
// cannot drift apart.
//
// A transition that failed because this worker was asked to stop is exempt from
// the budget: see cancelledByClaim.
func (k *Kernel) failOrRequeue(ctx context.Context, cfg serveConfig, proc *Process,
	claimToken string, cause error, foldMetrics Metrics) ClaimOutcome {
	return k.failOrRequeueOn(ctx, cancelledByClaim(ctx, cause), cfg, proc, claimToken, cause, foldMetrics)
}

// failOrRequeueOn is failOrRequeue with the shutdown question already answered.
// A caller that has derived the settle context passes that as ctx, and cannot
// let this ask cancelledByClaim itself: a settle context reports no error by
// construction, so the shutdown would go unrecognised and be charged.
func (k *Kernel) failOrRequeueOn(ctx context.Context, shutdown bool, cfg serveConfig, proc *Process,
	claimToken string, cause error, foldMetrics Metrics) ClaimOutcome {
	if shutdown {
		if err := k.requeueInfra(ctx, cfg, proc, claimToken, cause); err != nil {
			return ClaimAbandoned
		}
		return ClaimRequeued
	}
	if proc.StepAttempts+1 > cfg.maxStepAttempts {
		return k.finalizeClaimed(ctx, cfg, proc, failWith(FailureRetryExhausted, cause), claimToken, foldMetrics)
	}
	if err := k.requeueTransition(ctx, cfg, proc, claimToken, cause, foldMetrics); err != nil {
		return ClaimAbandoned
	}
	return ClaimRequeued
}

// cancelledByClaim reports whether cause is the claim context's own
// cancellation, i.e. this transition failed because the worker was asked to
// stop rather than because the strategy did anything wrong.
//
// Charging that to the strategy spends the retry budget on shutdowns: a Process
// unlucky enough to meet several restarts would be finalized as
// FailureRetryExhausted with nothing wrong with it. It would also make the next
// run report itself as a replay through Syscalls.Attempt(), which it is not —
// Step produced no decision.
//
// Both halves of the test are needed. ctx.Err() is what says the claim context
// is the one that died; errors.Is is what says the transition failed for that
// reason and not another. A deadline the strategy set on its own work is a real
// transition failure and keeps consuming an attempt, because the claim context
// is still live when it surfaces.
//
// The two sentinels carry no origin, so a strategy's own deadline that expires
// while the claim context is ALSO done is read as a shutdown and exempted. That
// is deliberate: the claim context being done means this worker is going away
// whatever the strategy meant, and the next claim is a fresh attempt either way.
func cancelledByClaim(ctx context.Context, cause error) bool {
	cerr := ctx.Err()
	return cerr != nil && errors.Is(cause, cerr)
}

// settleAfterTransitionCommit decides what a failed non-terminal commit left
// behind. Unlike ErrConflict, this error does not prove the Apply missed the
// store (a store may fail after the write landed), so the row itself is asked
// rather than the error.
//
// StateSeq is what it is asked, not Rev. Every commit this worker builds writes
// StateSeq = seq, and nothing else in the kernel touches it, so it names THIS
// transition. Rev cannot: a concurrent Cancel setting CancelRequested advances
// the Rev of a running row without committing anything, and a settle reading Rev
// would take that for its own commit landing.
//
// The row may still be running under this claim's lease either way, and ending
// the claim there would leave it unreachable until the lease lapses — charged to
// the next claim as an unclean reclaim (ADR-0015). So the only outcome that
// walks away without a write is one the row itself proves.
func (k *Kernel) settleAfterTransitionCommit(ctx context.Context, cfg serveConfig, proc *Process,
	claimToken string, cause error, foldMetrics Metrics) ClaimOutcome {
	shutdown := cancelledByClaim(ctx, cause)
	return withSettleCtx(ctx, cfg.settleTimeout, func(sctx context.Context) ClaimOutcome {
		fresh, err := k.repo.GetProcess(sctx, proc.ID)
		if err != nil || fresh == nil {
			k.logger.Error("transition commit re-read failed",
				"process", proc.ID, "cause", cause, "error", err)
			return ClaimAbandoned
		}
		if fresh.LeaseToken != claimToken {
			return ClaimAbandoned // another owner has it.
		}
		switch {
		case fresh.Status == ProcessWaiting:
			return ClaimSuspended // the suspend commit landed; the row is settled.
		case fresh.Status.Terminal():
			return ClaimFinished // another path finalized it; nothing is owed.
		case fresh.Status != ProcessRunning:
			return ClaimAbandoned // already off running by some other path.
		}
		if fresh.StateSeq == proc.StateSeq {
			return k.failOrRequeueOn(sctx, shutdown, cfg, fresh, claimToken, cause, foldMetrics)
		}
		// The commit landed: its own Apply already folded this run's metrics and
		// reset the attempt counter, so nothing is charged here and foldMetrics must
		// not be added again. requeueInfra rather than release, because release
		// reports ClaimReleased, which eager dispatch re-submits immediately
		// (ADR-0016): a store failing this way on every commit would then re-run
		// paid work in a tight loop. The retry backoff is what keeps that bounded.
		if rerr := k.requeueInfra(sctx, cfg, fresh, claimToken, cause); rerr != nil {
			return ClaimAbandoned
		}
		return ClaimRequeued
	})
}

// settleAfterTerminalCommit decides what a failed terminal commit left behind,
// on the same reasoning as settleAfterTransitionCommit. Here the status answers
// directly, and no sequence comparison is needed: a terminal row under this
// claim's own lease is this claim's commit having landed.
//
// This is also what stops a misreport. When the terminal commit landed and only
// its response was lost, the claim used to announce ClaimAbandoned for a row
// that is in fact finished.
func (k *Kernel) settleAfterTerminalCommit(ctx context.Context, cfg serveConfig, proc *Process,
	claimToken string, cause error, foldMetrics Metrics) ClaimOutcome {
	shutdown := cancelledByClaim(ctx, cause)
	return withSettleCtx(ctx, cfg.settleTimeout, func(sctx context.Context) ClaimOutcome {
		fresh, err := k.repo.GetProcess(sctx, proc.ID)
		if err != nil || fresh == nil {
			k.logger.Error("terminal commit re-read failed",
				"process", proc.ID, "cause", cause, "error", err)
			return ClaimAbandoned
		}
		// The lease is tested before the status: a Process another owner took over
		// and finished is terminal too, and reporting ClaimFinished for it would
		// credit this claim with work it did not do. A terminal commit leaves the
		// token in place, so this claim's own landed commit still reads as its own.
		if fresh.LeaseToken != claimToken {
			return ClaimAbandoned // another owner has it.
		}
		if fresh.Status.Terminal() {
			return ClaimFinished
		}
		return k.failOrRequeueOn(sctx, shutdown, cfg, fresh, claimToken, cause, foldMetrics)
	})
}

// driveClaim drives one claimed Process for up to maxStepsPerClaim transitions.
func (k *Kernel) driveClaim(ctx context.Context, cfg serveConfig, proc *Process, claimToken string) ClaimOutcome {
	b, err := k.agents.binding(proc.Agent)
	if err != nil {
		// Unknown agent: a permanent config mismatch (e.g. a binary generation skew).
		return k.finalizeClaimed(ctx, cfg, proc, failWith(FailureStrategyError, err), claimToken, Metrics{})
	}
	// One History holder per claim: the committed version is loaded once (on first
	// Session use) and advanced only when a transition commits, so it is shared
	// across this claim's transitions (ADR-0017). store is nil when the agent did
	// not opt in, in which case Session's methods return ErrHistoryNotConfigured.
	hs := &historyState{store: b.historyStore, pid: proc.ID}
	var toolList []gollem.Tool
	if k.toolFactory != nil {
		toolList, err = k.toolFactory(ctx, proc)
		if err != nil {
			return k.settleFailedClaim(ctx, cfg, proc, claimToken, goerr.Wrap(err, "tool factory"))
		}
	}
	k.expireDueAwaits(ctx, proc)

	// Claim-local, deliberately not persisted: the count only has to bound this
	// claim, because the clamp in newServeConfig keeps it below maxStepsPerClaim
	// and a cancel therefore always lands before the claim can end.
	cancelDeferrals := 0

	for i := 0; i < cfg.maxStepsPerClaim; i++ {
		fresh, err := k.repo.GetProcess(ctx, proc.ID)
		if err != nil {
			// The read failed before any transition ran this iteration, so nothing was
			// attempted and no attempt is owed — requeue as infrastructure. A read
			// that fails is not evidence the lease was lost; only a row naming a
			// different token is (just below), so the row is still this claim's to
			// put back.
			return k.settleFailedClaim(ctx, cfg, proc, claimToken,
				goerr.Wrap(err, "read process at the claim loop head", goerr.V("process", proc.ID)))
		}
		if fresh.LeaseToken != claimToken {
			return ClaimAbandoned // lost the lease between transitions.
		}
		// A cancelled ancestor cancels this Process exactly as its own request would
		// (ADR-0021). It is read rather than relied on being written here: the
		// cascade after the ancestor's commit reaches only the children it waited on,
		// and may not run at all.
		cancelled, reason := fresh.CancelRequested, fresh.CancelReason
		if !cancelled {
			anc, aerr := k.cancelledAncestor(ctx, fresh)
			if aerr != nil {
				// Nothing ran this iteration, so no attempt is owed — the same reasoning
				// as the failed read above.
				return k.settleFailedClaim(ctx, cfg, fresh, claimToken, aerr)
			}
			if anc != nil {
				cancelled, reason = true, anc.CancelReason
			}
		}
		if cancelled {
			// Stopping here would leave the stored conversation ending on a tool call
			// nobody answered — unusable as a transcript to send anywhere. Running the
			// strategy's next transition is what closes it; the bound is what keeps a
			// conversation that never closes from holding a cancelled Process here.
			// The bound is tested first so a spent budget costs no History read.
			if cancelDeferrals >= cfg.maxCancelDeferrals || k.conversationClosed(ctx, hs, fresh) {
				return k.finalizeClaimed(ctx, cfg, fresh, cancelledWith(reason), claimToken, Metrics{})
			}
			cancelDeferrals++
			k.logger.Info("cancel deferred: the managed conversation has an unanswered tool call",
				"process", fresh.ID, "deferrals", cancelDeferrals, "limit", cfg.maxCancelDeferrals)
		}
		proc = fresh
		// Bounded before Step rather than after a failure, because an unclean
		// reclaim is already counted by the time the Process is claimed: the
		// previous attempt may have run every effect and died before its commit.
		// Deciding here is what lets maxUncleanReclaims=0 mean "do not re-run at
		// all". In practice this only fires on the first iteration of a claim
		// that took over a dead one — a successful commit resets the counter, so
		// every later iteration reads 0.
		if proc.UncleanReclaims > cfg.maxUncleanReclaims {
			cause := goerr.New("unclean reclaim limit exceeded",
				goerr.V("unclean_reclaims", proc.UncleanReclaims),
				goerr.V("limit", cfg.maxUncleanReclaims))
			return k.finalizeClaimed(ctx, cfg, proc, failWith(FailureUncleanReclaim, cause), claimToken, Metrics{})
		}
		// The verdict is kept, not just tested: a notice seeds Syscalls.LimitStatus()
		// for this transition, which is how a strategy learns the budget is running
		// out before anything refuses it.
		//
		// Limit is the strategy's own method and this call is outside the recover in
		// runTransition, so a panic goes through failOrRequeue like any other failed
		// transition. recoverClaim would catch it too, but as a claim panic —
		// requeued as infrastructure, which does not spend StepAttempts, so a Limit
		// that always panics would requeue forever. Charging it to the strategy
		// bounds it at retry_exhausted. No effect has run yet, hence Metrics{}.
		limit, lerr := callLimit(ctx, b.limit, proc, proc.Metrics)
		if lerr != nil {
			return k.failOrRequeue(ctx, cfg, proc, claimToken, lerr, Metrics{})
		}
		if limit.Kind() == LimitKindStop {
			return k.finalizeClaimed(ctx, cfg, proc,
				failWithMessage(FailureLimitExceeded, limit.Message()), claimToken, Metrics{})
		}

		sys := newSyscalls(k, proc, toolList, hs, b.limit, limit)
		// The History version this transition starts from. Once its own version is
		// committed, this one is no longer referenced and the store is told.
		prevRef := proc.HistoryRef
		rawState, dec, terr := k.runLeased(ctx, cfg, sys, b, proc)
		if errors.Is(terr, errLeaseLost) {
			// Someone else owns the row, or it is gone: write nothing and charge
			// nothing, whatever Step returned. No Apply was attempted, so a version
			// this attempt saved is certainly unreferenced.
			discardUncommitted(ctx, b.historyStore, proc.ID, prevRef, sys.sessRef)
			sys.notifySpawnDone(terr)
			return ClaimAbandoned
		}
		if terr != nil {
			// This transition did not commit; its buffered children are dropped.
			sys.notifySpawnDone(terr)
			return k.failOrRequeue(ctx, cfg, proc, claimToken, terr, sys.runMetrics)
		}

		if dec.kind == DecisionDone || dec.kind == DecisionFail {
			// commitTerminal fires the spawn OnCommit callbacks and eager dispatch
			// itself (nil on commit, err on abandon). A failure leaves the commit
			// outcome unknown, which is why nothing is discarded on it and why the
			// row — not this error — decides what is still owed.
			committed, cterr := k.commitTerminal(ctx, proc, rawState, b.version, sys.seq, dec, sys, claimToken)
			if cterr != nil {
				return k.settleAfterTerminalCommit(ctx, cfg, proc, claimToken, cterr, sys.runMetrics)
			}
			// Only this call's own Apply supersedes prevRef. When another path
			// finished the Process first, the record still names prevRef and
			// releasing it would destroy the transcript that path committed.
			if committed {
				discardSuperseded(ctx, b.historyStore, proc.ID, prevRef, sys.sessRef)
			}
			return ClaimFinished
		}

		cs, cerr := k.buildCommit(ctx, proc, rawState, b.version, sys.seq, dec, sys, cfg)
		if cerr != nil {
			// Suspend-without-await, invalid child ref, etc. -> retry path. Nothing
			// committed, so this attempt's version is unreferenced for good.
			discardUncommitted(ctx, b.historyStore, proc.ID, prevRef, sys.sessRef)
			sys.notifySpawnDone(cerr)
			return k.failOrRequeue(ctx, cfg, proc, claimToken, cerr, sys.runMetrics)
		}
		if err := k.repo.Apply(ctx, cs.changeSet); err != nil {
			if errors.Is(err, ErrConflict) {
				// A conflict is the one failure that proves nothing committed, so this
				// attempt's version can be released. Any other error leaves the outcome
				// unknown and the version has to stay: discarding it could destroy the
				// one the record now names.
				discardUncommitted(ctx, b.historyStore, proc.ID, prevRef, sys.sessRef)
				sys.notifySpawnDone(err) // this attempt's buffered children did not commit.
				cur, gerr := k.repo.GetProcess(ctx, proc.ID)
				if gerr != nil || cur == nil {
					// The conflict proved nothing committed, but a re-read that fails
					// proves nothing about the lease, so the row is still this claim's to
					// put back. Nothing this attempt did survives, hence no attempt.
					return k.settleFailedClaim(ctx, cfg, proc, claimToken,
						goerr.Wrap(gerr, "re-read after a commit conflict", goerr.V("process", proc.ID)))
				}
				if cur.LeaseToken != claimToken {
					return ClaimAbandoned // lost the lease -> abandon (never rebase, D50).
				}
				proc = cur
				i--
				continue // same-lease race (Cancel etc.) -> rebuild.
			}
			sys.notifySpawnDone(err)
			return k.settleAfterTransitionCommit(ctx, cfg, proc, claimToken, err, sys.runMetrics)
		}
		// Committed: eager-dispatch buffered children before firing OnCommit, so a
		// slow handler cannot delay a runnable child (ADR-0016). Then the callbacks.
		k.dispatchChildren(sys)
		sys.notifySpawnDone(nil)
		sys.commitHistory() // advance the committed History baseline (ADR-0017).
		discardSuperseded(ctx, b.historyStore, proc.ID, prevRef, sys.sessRef)
		switch {
		case cs.suspend:
			return ClaimSuspended // waiting committed.
		case cs.elidedRunning:
			// WaitChildren elision: children already done; continue this claim.
			continue
		default:
			continue // Continue: next transition (loop re-reads fresh).
		}
	}
	if err := k.release(ctx, cfg, proc, claimToken); err != nil {
		return ClaimAbandoned
	}
	return ClaimReleased
}

// cancelledAncestor returns the nearest ancestor of proc that is cancelled, or
// nil when there is none. It walks every ancestor rather than only the parent:
// an intermediate Process left waiting on its own children never ends by itself
// when the cascade after its parent's commit was lost, so reading the parent
// alone would hide the cancelled root above it (ADR-0021).
//
// An ancestor that no longer exists ends the walk, the same reading
// reportToParent gives a missing parent.
func (k *Kernel) cancelledAncestor(ctx context.Context, proc *Process) (*Process, error) {
	for id := proc.ParentID; id != nil; {
		anc, err := k.repo.GetProcess(ctx, *id)
		if errors.Is(err, ErrProcessNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, goerr.Wrap(err, "read an ancestor for a cancel check",
				goerr.V("process", proc.ID), goerr.V("ancestor", *id))
		}
		if anc.Status == ProcessCancelled {
			return anc, nil
		}
		id = anc.ParentID
	}
	return nil, nil
}

// claimSpecific claims one pending Process by id, for eager dispatch. It writes
// running + a fresh LeaseToken via an ordinary Rev-CAS Apply — the same fence a
// poll claim uses — so it races ClaimNextProcess safely: whoever advances the
// Rev first wins, the loser sees ErrConflict and abandons. It targets pending
// ONLY; a running row (an expired lease) is left to ClaimNextProcess, which is
// the sole path that counts unclean reclaims, so eager never inflates that
// counter.
//
// A normal loss — ErrConflict, a not-found row, or a status that is no longer
// pending — is silent (a poller or another dispatch got there first). Any other
// error is a repository fault worth surfacing, so it is logged before abandoning
// (the row is recovered by polling either way).
func (k *Kernel) claimSpecific(ctx context.Context, pid ProcessID, cfg serveConfig) (*Process, bool) {
	proc, err := k.repo.GetProcess(ctx, pid)
	if err != nil {
		if !errors.Is(err, ErrProcessNotFound) {
			k.logger.Error("eager claim: get failed", "process", pid, "error", err)
		}
		return nil, false
	}
	if proc.Status != ProcessPending {
		return nil, false
	}
	now := k.clock()
	if proc.WakeAt != nil && proc.WakeAt.After(now) {
		// Still inside the retry backoff. Eager dispatch has to honour the same
		// claim predicate as ClaimNextProcess, or it would hand a failing Process
		// straight back to a worker and the backoff would only apply to polling.
		return nil, false
	}
	c := proc.clone()
	c.Status = ProcessRunning
	c.LeaseOwner = cfg.workerID
	c.LeaseToken = uuid.Must(uuid.NewV7()).String() // fresh fence identity per claim.
	lu := now.Add(cfg.lease)
	c.LeaseUntil = &lu
	c.UpdatedAt = now
	// Rev stays proc.Rev so Apply's CAS advances it by one; a conflict means
	// another worker claimed the row first.
	if err := k.repo.Apply(ctx, ChangeSet{Processes: []*Process{c}}); err != nil {
		if !errors.Is(err, ErrConflict) {
			// A non-conflict Apply error may have committed indeterminately (e.g. the
			// filesystem store's post-rename failure): the row could already be
			// running with our token. We still abandon; the lease then expires and a
			// poller reclaims it (counted as an unclean reclaim). Rare, bounded by
			// WithMaxUncleanReclaims, and always recovered by polling.
			k.logger.Error("eager claim: apply failed", "process", pid, "error", err)
		}
		return nil, false
	}
	c.Rev = proc.Rev + 1
	return c, true
}

// errLeaseLost reports that a renewal found the claim no longer owns its row.
var errLeaseLost = goerr.New("lease lost while the transition was running")

// runLeased runs one transition and saves its History while keeping the claim's
// lease alive. It returns errLeaseLost, whatever the transition returned, when a
// renewal found the lease gone.
//
// History is saved before every commit, terminal ones included: the commit is
// the completion marker, so durable work precedes it, and the commit records the
// ref the save returns (ADR-0017). A save failure is a transition failure. The
// save does not advance the committed baseline; commitHistory does that only
// after Apply succeeds, so a conflict retry re-seeds from committed state.
//
// The save is under the renewal but not under the step deadline: a Step that
// completed late has already paid for its effects, so its result is kept if the
// lease still holds (ADR-0022).
func (k *Kernel) runLeased(ctx context.Context, cfg serveConfig, sys *syscalls, b StrategyBinding, proc *Process) (raw []byte, dec decision, err error) {
	renewal := k.startRenewal(ctx, cfg, proc)
	stepCtx, cancelStep := context.WithTimeout(renewal.ctx, cfg.stepTimeout) // #nosec G118 -- cancelled by sys.endTransition, after the OnCommit callbacks
	// Not cancelled on return: the OnCommit callbacks run after the commit and may
	// use the ctx their middleware was given. notifySpawnDone calls this.
	sys.endTransition = func() {
		cancelStep()
		renewal.cancelCtx()
	}
	// Deferred so that a panicking HistoryStore cannot leave the row being renewed
	// by a claim that has ended. Every write to the row happens after this.
	returned := false
	defer func() {
		if renewal.stop() {
			err = goerr.Wrap(errLeaseLost, "abandon transition", goerr.V("process", proc.ID))
		}
		if !returned { // panicking: the claim ends without notifySpawnDone.
			sys.endTransition()
		}
	}()

	raw, dec, err = k.runTransition(stepCtx, sys, b, proc)
	if err != nil {
		// ctx is asked too, because a deadline on the Serve context surfaces here
		// as the same error and is a shutdown rather than a slow Step.
		if errors.Is(stepCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
			err = goerr.Wrap(err, "step timeout exceeded",
				goerr.V("process", proc.ID), goerr.V("timeout", cfg.stepTimeout))
		}
		returned = true
		return nil, decision{}, err
	}
	err = sys.saveHistory(renewal.ctx)
	returned = true
	if err != nil {
		return nil, decision{}, err
	}
	return raw, dec, nil
}

// leaseRenewal keeps one claim's lease alive while a transition runs.
type leaseRenewal struct {
	// ctx is the claim context, additionally cancelled when the lease is lost.
	ctx       context.Context
	cancelCtx context.CancelFunc
	stopLoop  context.CancelFunc
	done      chan struct{}
	// lost is written before done closes and read only after it. It is not derived
	// from context.Cause(ctx), which keeps the first cause: a shutdown that came
	// earlier would hide the loss.
	lost bool
}

// startRenewal starts renewing proc's lease every third of it, so one failed
// renewal still leaves time for another before the lease lapses.
//
// The loop drops the claim's cancellation, because a transition asked to stop
// must not be taken over while it winds down. cfg.stepTimeout is what ends it
// when the transition never returns.
func (k *Kernel) startRenewal(ctx context.Context, cfg serveConfig, proc *Process) *leaseRenewal {
	r := &leaseRenewal{done: make(chan struct{})}
	r.ctx, r.cancelCtx = context.WithCancel(ctx) // #nosec G118 -- cancelled by sys.endTransition, or on a lost lease
	loopCtx, stopLoop := context.WithTimeout(context.WithoutCancel(ctx), cfg.stepTimeout)
	r.stopLoop = stopLoop
	interval := cfg.lease / 3
	if interval <= 0 { // no lease to keep; also keeps the loop below from spinning.
		close(r.done)
		return r
	}

	// The first renewal is placed from the row's own expiry rather than from now:
	// the ToolFactory, or an OnCommit callback of the previous transition, may
	// already have spent most of the lease.
	var first time.Duration
	if proc.LeaseUntil != nil {
		remaining := proc.LeaseUntil.Sub(k.clock())
		first = min(interval, max(0, remaining-(cfg.lease-interval)))
	}
	pid, token := proc.ID, proc.LeaseToken

	go func() {
		defer close(r.done)
		next := time.Now().Add(first)
		for {
			sleepOrDone(loopCtx, time.Until(next))
			if err := loopCtx.Err(); err != nil {
				if errors.Is(err, context.DeadlineExceeded) {
					k.logger.Warn("step timeout exceeded; the lease is no longer renewed",
						"process", pid, "timeout", cfg.stepTimeout)
				}
				return
			}
			// Counted from the start of this attempt, so an attempt that spends its
			// whole timeout does not push the next one past the expiry.
			next = time.Now().Add(interval)
			lost, err := k.renewOnce(loopCtx, pid, token, cfg.lease, interval)
			if lost {
				k.logger.Warn("lease lost while a transition was running", "process", pid, "error", err)
				r.lost = true
				r.cancelCtx()
				return
			}
			// A failure caused by stop is not a failed renewal.
			if err != nil && loopCtx.Err() == nil {
				k.logger.Warn("lease renewal failed; retrying", "process", pid, "error", err)
			}
		}
	}()
	return r
}

// stop ends the renewal, waits for it, and reports whether the lease was lost. A
// renewal in flight is cancelled rather than waited out. It may still reach the
// store afterwards, which is harmless: it does not move Rev, and the store
// rechecks the token and the status. The wait relies on the Repository contract
// that RenewLease and GetProcess return once their context ends.
//
// ctx is left alive; the caller releases it when the transition's outcome has been
// delivered.
func (r *leaseRenewal) stop() bool {
	r.stopLoop()
	<-r.done
	return r.lost
}

// renewOnce makes one attempt to extend the lease. lost is true only when the
// store proved that this claim no longer owns a running row; any other failure
// says nothing about ownership and is retried at the next interval.
//
// A panic is turned into such a failure. This runs on its own goroutine, where
// the recovery in runClaim does not reach and a panic would end the program.
func (k *Kernel) renewOnce(ctx context.Context, pid ProcessID, token string, lease, timeout time.Duration) (lost bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			lost, err = false, goerr.New("lease renewal panic", goerr.V("panic", fmt.Sprint(r)))
		}
	}()
	actx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	err = k.repo.RenewLease(actx, pid, token, k.clock().Add(lease))
	if errors.Is(err, ErrProcessNotFound) {
		return true, err
	}
	if !errors.Is(err, ErrConflict) {
		return false, err
	}
	// The row says whose it is; the conflict alone does not.
	cur, gerr := k.repo.GetProcess(actx, pid)
	if gerr != nil {
		return errors.Is(gerr, ErrProcessNotFound), goerr.Wrap(gerr, "re-read after a refused lease renewal")
	}
	return cur.LeaseToken != token || cur.Status != ProcessRunning, err
}

// runTransition decodes state, runs Step, and encodes the result. Panics are
// recovered as errors (E6).
func (k *Kernel) runTransition(ctx context.Context, sys *syscalls, b StrategyBinding, proc *Process) (raw []byte, dec decision, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = goerr.New("strategy panic", goerr.V("panic", fmt.Sprint(r)))
		}
	}()
	st, err := b.decode(proc.StateVersion, proc.State)
	if err != nil {
		return nil, decision{}, goerr.Wrap(err, "decode state")
	}
	// The Step middleware chain sits between decode and encode. It wraps the
	// Step CALL only — the commit happens after this function returns, so a
	// middleware never learns from here whether the transition was persisted.
	//
	// Unlike an effect handler, this one may run at most once per transition.
	// Step's side effects (spawned children, emitted events, metrics) accumulate
	// in `sys`, which is per-transition and not per-call, so a second attempt
	// would commit the first attempt's buffered effects alongside its own state
	// and Decision. Rather than let that happen silently, the second call is an
	// error.
	stepped := false
	base := func(c context.Context, r *StepRequest) (*StepResult, error) {
		if stepped {
			return nil, goerr.Wrap(ErrInvalidRequest,
				"step middleware called next more than once (effects buffer per transition, not per call)")
		}
		stepped = true
		ns, d, serr := b.step(c, r.Sys, r.state)
		if serr != nil {
			return nil, serr
		}
		return &StepResult{dec: d, state: ns}, nil
	}
	h := chainStep(k.stepMW, base)
	if h == nil {
		return nil, decision{}, goerr.Wrap(ErrInvalidConfig, "step middleware returned a nil handler")
	}
	// The Process handed to middleware is a copy: `proc` is the row the commit is
	// built from, so a middleware writing to it (Metadata, or Rev, which would
	// make every Apply conflict) would corrupt durable state and fencing. The
	// clone is only paid for when a Step middleware is actually registered.
	view := proc
	if len(k.stepMW) > 0 {
		view = proc.clone()
	}
	res, err := h(ctx, &StepRequest{Effect: sys.ec(), Process: view, Sys: sys, state: st})
	if err != nil {
		return nil, decision{}, err
	}
	if res == nil {
		return nil, decision{}, goerr.Wrap(ErrInvalidConfig, "step middleware returned a nil result")
	}
	dec = res.dec
	raw, err = b.encode(res.state)
	if err != nil {
		return nil, decision{}, goerr.Wrap(err, "encode state")
	}
	// EncodeOutput runs here rather than inside b.step because a middleware may
	// have replaced the Decision on the way out, and it has no way to encode.
	if dec.hasOut {
		out, oerr := b.encodeOutput(dec.typed)
		if oerr != nil {
			return nil, decision{}, goerr.Wrap(oerr, "encode output")
		}
		dec.output = out
	}
	// A nil output is the one thing the kernel can meaningfully check about
	// caller data (ADR-0007).
	if dec.kind == DecisionDone && dec.output == nil {
		return nil, decision{}, goerr.New("Done with nil output")
	}
	return raw, dec, nil
}

// terminalMutator mutates a Process into a terminal state.
type terminalMutator func(*Process)

func cancelledWith(reason string) terminalMutator {
	return func(p *Process) { p.Status = ProcessCancelled; p.CancelReason = reason }
}

func failWith(code FailureCode, err error) terminalMutator {
	return failWithMessage(code, err.Error())
}

// failWithMessage is the form for a reason that was never an error to begin
// with — a Limit verdict's, which is a string by design (the error type would be
// discarded here anyway).
func failWithMessage(code FailureCode, msg string) terminalMutator {
	return func(p *Process) { p.Status = ProcessFailed; p.Failure = &Failure{Code: code, Message: msg} }
}

// commitResult carries a built non-terminal commit plus how the worker should proceed.
type commitResult struct {
	changeSet     ChangeSet
	suspend       bool // committed as waiting.
	elidedRunning bool // WaitChildren fully elided -> keep running this claim.
}

// buildCommit builds the Continue/Suspend commit ChangeSet. WaitChildren specs
// are resolved against "Repository snapshot + pending buffered children" and
// elided when all children are already terminal (D46/#4).
func (k *Kernel) buildCommit(ctx context.Context, proc *Process, rawState []byte, version, seq int, dec decision, sys *syscalls, cfg serveConfig) (commitResult, error) {
	now := k.clock()
	p := proc.clone()
	p.State = rawState
	p.StateVersion = version
	p.StateSeq = seq
	p.HistoryRef = sys.nextHistoryRef()
	p.StepAttempts = 0
	p.UncleanReclaims = 0
	p.Metrics = p.Metrics.add(sys.runMetrics).add(Metrics{Steps: 1})
	p.UpdatedAt = now

	cs := ChangeSet{}
	cs.Processes = append(cs.Processes, p)
	cs.Processes = append(cs.Processes, sys.pendingChildren...)
	cs.Events = append(cs.Events, sys.pendingEvents...)

	if dec.kind == DecisionContinue {
		p.Status = ProcessRunning
		p.WakeAt = nil
		lease := now.Add(cfg.lease)
		p.LeaseUntil = &lease
		return commitResult{changeSet: cs}, nil
	}

	// Suspend: build declared awaits.
	var awaitRows []*Await
	var wakeCandidates []time.Time
	openAwaits := 0
	elided := 0
	for _, spec := range dec.awaits {
		if ex, ok := sys.awaits[spec.key]; ok && ex.Status != AwaitOpen {
			continue // responded/expired/cancelled key -> no-op re-declaration.
		}
		_, existed := sys.awaits[spec.key]
		switch spec.kind {
		case AwaitQuestion:
			awaitRows = append(awaitRows, &Await{
				ProcessID: proc.ID, Key: spec.key, Kind: AwaitQuestion, Status: AwaitOpen,
				Question: spec.payload, Deadline: spec.deadline, CreatedAt: now,
			})
			if !existed {
				cs.Events = append(cs.Events, newEvent(proc.ID, EventAwaitCreated, spec.key, nil, now))
			}
			openAwaits++
			if spec.deadline != nil {
				wakeCandidates = append(wakeCandidates, *spec.deadline)
			}
		case AwaitTimer:
			awaitRows = append(awaitRows, &Await{
				ProcessID: proc.ID, Key: spec.key, Kind: AwaitTimer, Status: AwaitOpen,
				Deadline: spec.deadline, CreatedAt: now,
			})
			openAwaits++
			if spec.deadline != nil {
				wakeCandidates = append(wakeCandidates, *spec.deadline)
			}
		case AwaitChildren:
			row, guards, allTerminal, err := k.resolveWaitChildren(ctx, proc.ID, spec, sys, now)
			if err != nil {
				return commitResult{}, err
			}
			awaitRows = append(awaitRows, row)
			cs.Guards = append(cs.Guards, guards...)
			if allTerminal {
				// No fold here: each of these children already reported its usage to
				// this Process when it terminated (reportToParent).
				elided++
			} else {
				openAwaits++
			}
		}
	}
	cs.Awaits = append(cs.Awaits, awaitRows...)

	// Any pre-existing open await also keeps the Process waiting (allows a
	// specs-less Suspend()).
	preOpen := false
	for _, aw := range sys.awaits {
		if aw.Status == AwaitOpen {
			preOpen = true
			if aw.Deadline != nil {
				wakeCandidates = append(wakeCandidates, *aw.Deadline)
			}
		}
	}

	switch {
	case openAwaits > 0 || preOpen:
		p.Status = ProcessWaiting
		p.WakeAt = minTime(wakeCandidates)
		p.LeaseUntil = nil
		return commitResult{changeSet: cs, suspend: true}, nil
	case elided > 0:
		// All waited children already terminal: continue this claim.
		p.Status = ProcessRunning
		p.WakeAt = nil
		lease := now.Add(cfg.lease)
		p.LeaseUntil = &lease
		return commitResult{changeSet: cs, elidedRunning: true}, nil
	default:
		return commitResult{}, goerr.Wrap(ErrSuspendWithoutAwait, "suspend produced no open await")
	}
}

// resolveWaitChildren resolves a WaitChildren spec against the Repository plus
// this transition's pending buffered children. Pending children count as
// pending (not yet persisted, so no Guard); existing children contribute their
// Rev to Guards so a concurrent finalize is detected (#3a/#4).
func (k *Kernel) resolveWaitChildren(ctx context.Context, pid ProcessID, spec AwaitSpec, sys *syscalls, now time.Time) (*Await, []ProcessGuard, bool, error) {
	allTerminal := true
	var guards []ProcessGuard
	var results []ChildResult
	for _, cid := range spec.children {
		if pendingChild(cid, sys.pendingChildren) {
			allTerminal = false
			continue
		}
		cp, err := k.repo.GetProcess(ctx, cid)
		if err != nil {
			return nil, nil, false, goerr.Wrap(ErrInvalidRequest, "WaitChildren references unknown child",
				goerr.V("child", cid))
		}
		// A WaitChildren id must be a direct child of this Process (a pending
		// buffered child handled above, or an existing child with ParentID==pid).
		// Otherwise a strategy could wait on and read any Process by id (#4).
		if cp.ParentID == nil || *cp.ParentID != pid {
			return nil, nil, false, goerr.Wrap(ErrInvalidRequest, "WaitChildren references a non-child process",
				goerr.V("child", cid), goerr.V("parent", pid))
		}
		guards = append(guards, ProcessGuard{ProcessID: cid, Rev: cp.Rev})
		if cp.Status.Terminal() {
			results = append(results, childResultOf(cp))
		} else {
			allTerminal = false
		}
	}
	row := &Await{ProcessID: pid, Key: spec.key, Kind: AwaitChildren, Children: spec.children, CreatedAt: now}
	if allTerminal {
		row.Status = AwaitResponded
		row.Results = results
		row.RespondedAt = &now
	} else {
		row.Status = AwaitOpen
	}
	return row, guards, allTerminal, nil
}

func pendingChild(cid ProcessID, pending []*Process) bool {
	for _, c := range pending {
		if c.ID == cid {
			return true
		}
	}
	return false
}

func childResultOf(cp *Process) ChildResult {
	return ChildResult{
		ProcessID: cp.ID,
		Status:    cp.Status,
		Output:    cp.Output,
		Failure:   cp.Failure,
		Metrics:   cp.Metrics,
	}
}

func minTime(ts []time.Time) *time.Time {
	if len(ts) == 0 {
		return nil
	}
	m := ts[0]
	for _, t := range ts[1:] {
		if t.Before(m) {
			m = t
		}
	}
	return &m
}

// commitTerminal commits a Done/Fail transition and its finalize in a single
// Apply (#3/D47). It carries the transition state and folds this run's metrics.
// The bool reports whether THIS call's Apply is what committed; see commitFinal.
func (k *Kernel) commitTerminal(ctx context.Context, proc *Process, rawState []byte, version, seq int, dec decision, sys *syscalls, fenceToken string) (bool, error) {
	return k.commitFinal(ctx, proc, fenceToken, func(p *Process) {
		p.State = rawState
		p.StateVersion = version
		p.StateSeq = seq
		p.HistoryRef = sys.nextHistoryRef()
		p.StepAttempts = 0
		p.UncleanReclaims = 0
		p.Metrics = p.Metrics.add(sys.runMetrics).add(Metrics{Steps: 1})
		if dec.kind == DecisionDone {
			p.Status = ProcessSucceeded
			p.Output = dec.output
		} else {
			p.Status = ProcessFailed
			p.Failure = dec.failure
		}
	}, sys, dec.typed)
}

// finalize commits an external termination (unknown agent / cancel / limit /
// retry_exhausted). State is left as-is; foldMetrics is added to Process.Metrics
// (retry_exhausted folds the run's consumed metrics, #5).
//
// ctx is the caller's to choose: Kernel.Cancel passes its own request context,
// while finalizeClaimed passes a settle context so a worker on its way out still
// moves the row out of `running`.
func (k *Kernel) finalize(ctx context.Context, proc *Process, mut terminalMutator, fenceToken string, foldMetrics Metrics) error {
	// Which Apply won does not matter here: nothing downstream of an external
	// termination depends on this call being the committing one.
	_, err := k.commitFinal(ctx, proc, fenceToken, func(p *Process) {
		mut(p)
		p.Metrics = p.Metrics.add(foldMetrics)
	}, nil, nil)
	return err
}

// commitFinal commits a terminal Process plus its finalize (open awaits
// cancelled, process.finished, parent wakeup) in a single Apply, retrying on
// conflict by re-reading (and re-evaluating the parent). If the lease was lost
// (LeaseToken changed) or the Process is already terminal, it stops. sys may be
// nil for external terminations (no buffered children / spawn OnCommit callbacks).
// The fenceToken argument distinguishes two callers:
//   - a worker's terminal commit passes its claim's LeaseToken (non-empty): a
//     conflict whose stored token no longer matches means the lease was lost, so
//     it abandons (never rebases Rev, #2/D50).
//   - an external caller (Cancel) passes "" (externalFence): a conflict is
//     propagated as ErrConflict so the caller re-reads and re-decides — it must
//     NOT be silently abandoned (#1).
//
// typedOut is the value Done received, forwarded to the completion handler
// after the commit (nil for every non-Done termination).
//
// A required read failure while building the finalize ChangeSet (own awaits,
// parent, siblings) aborts the whole commit and returns the error, leaving the
// Process non-terminal for lease-expiry retry (#2) — never a partial finalize.
//
// The bool reports whether THIS call's Apply is what made the Process terminal.
// It is false, with a nil error, in the one case where the Process ended up
// terminal without this call writing it: a conflict whose re-read finds it
// already terminal by another path. A caller that acts on its own committed
// values — releasing the History version its commit superseded, say — must check
// it, because in that case the record still holds whatever the winning path
// wrote, not what this mutate produced.
const externalFence = ""

func (k *Kernel) commitFinal(ctx context.Context, proc *Process, fenceToken string, mutate func(*Process), sys *syscalls, typedOut any) (bool, error) {
	for {
		now := k.clock()
		p := proc.clone()
		mutate(p)
		p.UpdatedAt = now
		p.WakeAt = nil
		p.LeaseUntil = nil

		cs := ChangeSet{Processes: []*Process{p}}
		cs.Events = append(cs.Events, newEvent(p.ID, EventProcessFinished, "", nil, now))
		if sys != nil {
			cs.Processes = append(cs.Processes, sys.pendingChildren...)
			cs.Events = append(cs.Events, sys.pendingEvents...)
		}
		// Close this Process's open awaits, keeping the children they named: those
		// are the only children this Process can reach to cancel after the commit.
		awaits, err := k.repo.ListAwaits(ctx, p.ID)
		if err != nil {
			return false, k.abortFinal(sys, goerr.Wrap(err, "list own awaits for finalize"))
		}
		var waited []ProcessID
		for _, aw := range awaits {
			if aw.Status == AwaitOpen {
				aw.Status = AwaitCancelled
				cs.Awaits = append(cs.Awaits, aw)
				if aw.Kind == AwaitChildren {
					waited = append(waited, aw.Children...)
				}
			}
		}
		// Fold this Process's usage into its parent, and wake the parent if this
		// completes an open children await.
		if p.ParentID != nil {
			if err := k.reportToParent(ctx, *p.ParentID, p, &cs, now); err != nil {
				return false, k.abortFinal(sys, err)
			}
		}

		err = k.repo.Apply(ctx, cs)
		if errors.Is(err, ErrConflict) {
			fresh, gerr := k.repo.GetProcess(ctx, proc.ID)
			if gerr != nil || fresh == nil {
				// A read that fails says nothing about who owns the row or whether it
				// is terminal, so it must not be folded into the case below. Reporting
				// (false, nil) here would announce a finished Process for a row that
				// may still be running under this claim's lease.
				return false, k.abortFinal(sys, goerr.Wrap(gerr,
					"re-read after a finalize conflict", goerr.V("process", proc.ID)))
			}
			if fresh.Status.Terminal() {
				// Already terminal by another path: the Process is finished, but this
				// Apply is not what finished it, so the row holds the winner's values
				// and not the ones mutate produced. Reported as (false, nil).
				return false, k.abortFinal(sys, nil)
			}
			if fenceToken == externalFence {
				return false, goerr.Wrap(ErrConflict, "external finalize lost a race; retry") // caller re-reads (#1).
			}
			if fresh.LeaseToken != fenceToken {
				// The worker lost the lease: abandon without rebasing Rev (#2/D50).
				// This is reported rather than swallowed, because the row is NOT
				// terminal — the caller would otherwise announce ClaimFinished for a
				// Process another worker now owns.
				return false, k.abortFinal(sys, goerr.Wrap(ErrConflict,
					"lost the lease before the terminal commit", goerr.V("process", proc.ID)))
			}
			proc = fresh
			continue
		}
		if err != nil {
			return false, k.abortFinal(sys, err)
		}
		// Eager-dispatch after the durable commit, before user callbacks (ADR-0016):
		// any child buffered by this (terminal) transition, and the parent this
		// termination may have woken to pending. Both are self-guarded by
		// claimSpecific, so dispatching a not-actually-woken parent is a no-op.
		k.dispatchChildren(sys)
		if p.ParentID != nil {
			k.dispatch(*p.ParentID)
		}
		if sys != nil {
			sys.notifySpawnDone(nil)
		}
		// Before the completion handler, whose duration is the caller's: every
		// moment it holds this up is a moment a waited child keeps running.
		if p.Status == ProcessCancelled {
			k.cancelChildren(ctx, p.ID, waited, p.CancelReason)
		}
		k.fireFinish(ctx, p, typedOut)
		return true, nil
	}
}

// cancelChildren cancels the children a cancelled Process was waiting on, with
// its reason. It is an optimization, not the guarantee: without it a waiting
// child would stay parked until something claimed it. Every other descendant,
// and these ones too when this call is lost, is finalized by cancelledAncestor
// at its next claim (ADR-0021), which is why a failure is logged, not returned.
//
// It runs in the caller's goroutine rather than through eager dispatch, because
// Cancel is also called from an application process that runs no Serve, and
// there a waiting child would otherwise never end.
func (k *Kernel) cancelChildren(ctx context.Context, parent ProcessID, children []ProcessID, reason string) {
	for _, cid := range children {
		if err := k.Cancel(ctx, cid, reason); err != nil && !errors.Is(err, ErrProcessFinished) {
			k.logger.Error("cancel a child of a cancelled process",
				"process", parent, "child", cid, "error", err)
		}
	}
}

// fireFinish invokes the agent's completion handler after a terminal commit has
// been persisted. Best-effort by construction: it cannot fire twice (a losing
// racer abandons before reaching here), but a crash between the Apply and this
// call loses the notification and there is no retry (ADR-0014). Neither an
// error nor a panic from the handler changes the committed Process.
func (k *Kernel) fireFinish(ctx context.Context, p *Process, typedOut any) {
	b, err := k.agents.binding(p.Agent)
	if err != nil || b.finish == nil {
		return
	}
	// The worker's ctx is cancelled on shutdown, which would otherwise drop the
	// notification for every Process finishing during a drain. The handler owns
	// its own deadline.
	hctx := context.WithoutCancel(ctx)
	defer func() {
		if r := recover(); r != nil {
			k.logger.Error("finish handler panicked",
				"process", p.ID, "agent", p.Agent, "panic", fmt.Sprint(r))
		}
	}()
	if ferr := b.finish(hctx, p.ID, p.Status, typedOut, p.Failure); ferr != nil {
		k.logger.Error("finish handler failed",
			"process", p.ID, "agent", p.Agent, "error", ferr)
	}
}

// abortFinal notifies buffered spawn OnCommit callbacks that the commit did not
// happen and returns the (possibly nil) error unchanged.
func (k *Kernel) abortFinal(sys *syscalls, err error) error {
	if sys != nil {
		cause := err
		if cause == nil {
			cause = goerr.New("transition not committed (process finalized by another path)")
		}
		sys.notifySpawnDone(cause)
	}
	return err
}

// reportToParent, on a child finalize, does two things in the child's own
// terminal ChangeSet: it folds the child's usage into the parent, and it
// responds+wakes any open children await this child completes (with this
// child's terminal state overlaid).
//
// The fold is here, at the child's single terminal transition, rather than where
// an await resolves. Keying it to the await made it run once per await instead
// of once per child, so a child named by two await keys was counted twice and a
// child nobody waited on — which ADR-0009 permits — was never counted at all.
// A Process terminates once, so counting there is right by construction rather
// than by a dedup check.
//
// The parent row is a CAS target whenever a parent exists, which also serializes
// sibling finalizes on the parent Rev (closing the #3c write skew). Any required
// read failure returns an error so the caller aborts the finalize (never a
// partial commit that would lose the wakeup, #2). A parent that no longer exists
// is treated as "nothing to report to".
func (k *Kernel) reportToParent(ctx context.Context, parentID ProcessID, child *Process, cs *ChangeSet, now time.Time) error {
	parent, err := k.repo.GetProcess(ctx, parentID)
	if err != nil {
		if errors.Is(err, ErrProcessNotFound) {
			return nil // no parent to wake.
		}
		return goerr.Wrap(err, "get parent for wakeup", goerr.V("parent", parentID))
	}
	awaits, err := k.repo.ListAwaits(ctx, parent.ID)
	if err != nil {
		return goerr.Wrap(err, "list parent awaits for wakeup", goerr.V("parent", parentID))
	}
	pClone := parent.clone()
	// One Process, one terminal transition, one fold.
	pClone.Metrics = pClone.Metrics.add(child.Metrics)
	for _, aw := range awaits {
		if aw.Kind != AwaitChildren || aw.Status != AwaitOpen || !containsID(aw.Children, child.ID) {
			continue
		}
		allTerminal := true
		var results []ChildResult
		for _, cid := range aw.Children {
			if cid == child.ID {
				results = append(results, childResultOf(child))
				continue
			}
			sib, gerr := k.repo.GetProcess(ctx, cid)
			if gerr != nil {
				// A sibling in an open children await must be readable; a transient
				// failure must not let us commit the last child terminal and lose the
				// wakeup. Abort and retry (#2).
				return goerr.Wrap(gerr, "get sibling for wakeup", goerr.V("sibling", cid))
			}
			if !sib.Status.Terminal() {
				allTerminal = false
				continue
			}
			results = append(results, childResultOf(sib))
		}
		if allTerminal {
			aw.Status = AwaitResponded
			aw.Results = results
			aw.RespondedAt = &now
			if pClone.Status == ProcessWaiting {
				pClone.Status = ProcessPending
				pClone.WakeAt = nil // same reason as Respond: WakeAt gates a pending claim.
			}
			cs.Awaits = append(cs.Awaits, aw)
		}
	}
	// The parent row is always a CAS target: it carries the fold, and CASing it
	// unconditionally is what serializes sibling finalizes on the parent Rev
	// (#3c). A parent that spawned this child and never waited is written too —
	// that is the case the fold exists for.
	cs.Processes = append(cs.Processes, pClone)

	// A parent that has already terminated reported its own total upward when it
	// did, so this child's usage would stop at it. A cancel makes that the usual
	// order — a parent ends before its children — hence the walk: every ancestor
	// that already reported gets the same addition, up to and including the first
	// one that has not (ADR-0021). Nothing is counted twice, because each ancestor
	// reports exactly once, at its own terminal commit, and every row written here
	// is a CAS target that serializes against that commit.
	for anc := parent; anc.Status.Terminal() && anc.ParentID != nil; {
		next, gerr := k.repo.GetProcess(ctx, *anc.ParentID)
		if errors.Is(gerr, ErrProcessNotFound) {
			break
		}
		if gerr != nil {
			return goerr.Wrap(gerr, "get an ancestor for the metrics fold", goerr.V("ancestor", *anc.ParentID))
		}
		nc := next.clone()
		nc.Metrics = nc.Metrics.add(child.Metrics)
		cs.Processes = append(cs.Processes, nc)
		anc = next
	}
	return nil
}

func containsID(ids []ProcessID, id ProcessID) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

// requeueTransition puts the Process back after a transition that failed,
// consuming one step attempt. A non-nil error means the row was NOT put back.
func (k *Kernel) requeueTransition(ctx context.Context, cfg serveConfig, proc *Process, fenceToken string, cause error, foldMetrics Metrics) error {
	return k.requeue(ctx, cfg, proc, fenceToken, cause, foldMetrics, true)
}

// requeueInfra puts the Process back after a fault that is not the strategy's
// (a ToolFactory failure, say), leaving the attempt counter alone. Charging an
// attempt here would also make the next transition look like a replay through
// Syscalls.Attempt(), which it is not: Step never ran.
func (k *Kernel) requeueInfra(ctx context.Context, cfg serveConfig, proc *Process, fenceToken string, cause error) error {
	return k.requeue(ctx, cfg, proc, fenceToken, cause, Metrics{}, false)
}

// requeue puts the Process back to pending with a backoff, folding this run's
// metrics on the successful Apply (#5).
//
// A conflict here must not be shrugged off. Leaving the row `running` would let
// the lease lapse and the next claim would count the takeover as an unclean
// reclaim (ADR-0015) — turning an error the worker actually observed into a
// phantom crash, and charging the wrong budget. So a conflict is re-read and
// rebuilt against fresh state, exactly like a terminal commit, and abandoned
// only when the lease is genuinely gone.
//
// It returns nil only when the row really is back at pending. The caller reports
// that difference as ClaimRequeued versus ClaimAbandoned, so a store that
// refused the write does not surface as a successful requeue.
//
// Every store call here runs on the settle context, not on ctx: the most common
// reason a claim has to be requeued is that its own context was cancelled, and a
// write inheriting that cancellation can never reach the store.
func (k *Kernel) requeue(ctx context.Context, cfg serveConfig, proc *Process, fenceToken string, cause error, foldMetrics Metrics, consumeAttempt bool) error {
	return withSettleCtx(ctx, cfg.settleTimeout, func(sctx context.Context) error {
		for {
			now := k.clock()
			p := proc.clone()
			p.Status = ProcessPending
			if consumeAttempt {
				p.StepAttempts = proc.StepAttempts + 1
			}
			// The wake time is what holds the Process back: a pending row is not a
			// claim target until it passes (see the Repository contract). A caller's
			// curve is not trusted to be non-negative, which would put the wake time
			// in the past and make the backoff a no-op.
			backoff := max(0, cfg.retryBackoff(p.StepAttempts))
			wake := now.Add(backoff)
			p.WakeAt = &wake
			p.LeaseUntil = nil
			p.UpdatedAt = now
			p.Metrics = p.Metrics.add(foldMetrics)
			err := k.repo.Apply(sctx, ChangeSet{Processes: []*Process{p}})
			if errors.Is(err, ErrConflict) {
				fresh, gerr := k.repo.GetProcess(sctx, proc.ID)
				if gerr != nil || fresh == nil {
					k.logger.Error("requeue re-read failed", "process", proc.ID, "cause", cause, "error", gerr)
					return goerr.Wrap(gerr, "requeue re-read", goerr.V("process", proc.ID))
				}
				if fresh.Status.Terminal() {
					// Another path finalized it. Nothing is owed, and the row is settled.
					return nil
				}
				if fresh.LeaseToken != fenceToken {
					return goerr.Wrap(ErrConflict, "lost the lease before requeue",
						goerr.V("process", proc.ID)) // never rebase, D50.
				}
				// The metrics were not folded, so they are still owed to the retry.
				proc = fresh
				continue
			}
			if err != nil {
				k.logger.Error("requeue failed", "process", proc.ID, "cause", cause, "error", err)
				return goerr.Wrap(err, "requeue", goerr.V("process", proc.ID))
			}
			return nil
		}
	})
}

// release yields the Process (MaxStepsPerClaim consumed) back to pending. It
// re-reads first: after the last transition commit, the caller's proc holds the
// pre-commit Rev, so a CAS from that stale value would always conflict and leave
// the Process stuck running until the lease expires (#3).
// A conflict is retried from a fresh read rather than logged and dropped: the
// row would otherwise stay `running` with a lease nobody renews, and the next
// claim would charge the takeover as an unclean reclaim (ADR-0015) even though
// this worker exited in an orderly way.
//
// It returns nil only when the row really is back at pending, so the caller can
// tell ClaimReleased from ClaimAbandoned.
//
// Like requeue, both store calls run on the settle context: a claim whose step
// budget ran out at the same moment the worker was asked to stop still has to
// put its row back.
func (k *Kernel) release(ctx context.Context, cfg serveConfig, proc *Process, fenceToken string) error {
	return withSettleCtx(ctx, cfg.settleTimeout, func(sctx context.Context) error {
		for {
			fresh, err := k.repo.GetProcess(sctx, proc.ID)
			if err != nil || fresh == nil {
				return goerr.Wrap(err, "release re-read", goerr.V("process", proc.ID))
			}
			if fresh.LeaseToken != fenceToken || fresh.Status != ProcessRunning {
				// Lease lost, or already moved off running by another path. Either way
				// this worker did not put it back.
				return goerr.Wrap(ErrConflict, "no longer this claim's row to release",
					goerr.V("process", proc.ID), goerr.V("status", fresh.Status))
			}
			p := fresh.clone()
			p.Status = ProcessPending
			// A released Process is runnable now, so it carries no wake time. The
			// Continue commit already cleared it; setting it here states the
			// post-condition rather than relying on that.
			p.WakeAt = nil
			p.LeaseUntil = nil
			p.UpdatedAt = k.clock()
			err = k.repo.Apply(sctx, ChangeSet{Processes: []*Process{p}})
			if errors.Is(err, ErrConflict) {
				continue // someone moved the row; re-read and decide again.
			}
			if err != nil {
				k.logger.Error("release failed", "process", proc.ID, "error", err)
				return goerr.Wrap(err, "release", goerr.V("process", proc.ID))
			}
			return nil
		}
	})
}

// expireDueAwaits handles awaits past their deadline at claim time: timer ->
// responded {"fired":true}; question -> expired. It is fenced by the Process Rev
// so it serializes with a concurrent Respond.
func (k *Kernel) expireDueAwaits(ctx context.Context, proc *Process) {
	awaits, err := k.repo.ListAwaits(ctx, proc.ID)
	if err != nil {
		return
	}
	now := k.clock()
	var changed []*Await
	for _, aw := range awaits {
		if aw.Status != AwaitOpen || aw.Deadline == nil || aw.Deadline.After(now) {
			continue
		}
		switch aw.Kind {
		case AwaitTimer:
			aw.Fired = true
			aw.Status = AwaitResponded
			aw.Response = []byte(`{"fired":true}`)
			aw.RespondedAt = &now
			changed = append(changed, aw)
		case AwaitQuestion:
			aw.Status = AwaitExpired
			aw.RespondedAt = &now
			changed = append(changed, aw)
		}
	}
	if len(changed) == 0 {
		return
	}
	p := proc.clone()
	p.UpdatedAt = now
	_ = k.repo.Apply(ctx, ChangeSet{Processes: []*Process{p}, Awaits: changed})
}
