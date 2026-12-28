package agentkit

import (
	"context"
	"time"

	"github.com/gollem-dev/gollem"
)

// ResolveModel exposes resolveModel for testing role resolution.
func (k *Kernel) ResolveModel(role ModelRole) gollem.LLMClient { return k.resolveModel(role) }

// Exposed StrategyBinding closures for white-box testing of BindStrategy.
func (b StrategyBinding) InitForTest(in any) (any, error)              { return b.init(in) }
func (b StrategyBinding) EncodeForTest(st any) ([]byte, error)         { return b.encode(st) }
func (b StrategyBinding) DecodeForTest(v int, raw []byte) (any, error) { return b.decode(v, raw) }
func (b StrategyBinding) VersionForTest() int                          { return b.version }

// LimitForTest exposes the Limit method value BindStrategy carried over.
func (b StrategyBinding) LimitForTest(ctx context.Context, proc *Process, m Metrics) LimitDecision {
	return b.limit(ctx, proc, m)
}

// HasOpenToolCallForTest exposes hasOpenToolCall, the conversation check a
// cancel consults before it stops at a transition boundary.
func HasOpenToolCallForTest(h *gollem.History) bool { return hasOpenToolCall(h) }

// ConversationClosedForTest drives conversationClosed the way a cancel check
// reaches it on a claim that has not touched the Session yet: nothing loaded, so
// the answer comes from store and ref alone.
func (k *Kernel) ConversationClosedForTest(ctx context.Context, store HistoryStore, pid ProcessID, ref HistoryRef) bool {
	return k.conversationClosed(ctx, &historyState{store: store, pid: pid}, &Process{ID: pid, HistoryRef: ref})
}

// MaxCancelDeferralsForTest reports the deferral bound Serve would run with,
// after the clamp against maxStepsPerClaim.
func MaxCancelDeferralsForTest(opts ...ServeOption) int {
	return newServeConfig(opts).maxCancelDeferrals
}

// CallLimitForTest exposes callLimit, the boundary wrapper that turns a panicking
// Limit into a transition error.
func CallLimitForTest(ctx context.Context, f Limiter, proc *Process, m Metrics) (LimitDecision, error) {
	return callLimit(ctx, f, proc, m)
}

// HasFinishForTest reports whether a completion handler was registered.
func (b StrategyBinding) HasFinishForTest() bool { return b.finish != nil }

// StepForTest drives the erased step closure and reports the erased decision.
func (b StrategyBinding) StepForTest(ctx context.Context, sys Syscalls, st any) (any, DecisionView, error) {
	state, d, err := b.step(ctx, sys, st)
	return state, DecisionView{
		Kind: d.kind, Output: d.output, Typed: d.typed, HasOut: d.hasOut,
		Failure: d.failure, Awaits: d.awaits,
	}, err
}

// EncodeOutputForTest drives the erased output encoder.
func (b StrategyBinding) EncodeOutputForTest(typedOut any) ([]byte, error) {
	return b.encodeOutput(typedOut)
}

// FinishForTest drives the erased finish closure.
func (b StrategyBinding) FinishForTest(ctx context.Context, pid ProcessID, status ProcessStatus, typedOut any, f *Failure) error {
	return b.finish(ctx, pid, status, typedOut, f)
}

// DecisionView exposes a Decision's private fields for testing. Typed is the
// erased envelope, so compare it against WrapOutputForTest(want).
type DecisionView struct {
	Kind    DecisionKind
	Output  []byte
	Typed   any
	HasOut  bool
	Failure *Failure
	Awaits  []AwaitSpec
}

// ViewDecision returns the private fields of a Decision. Output stays empty:
// the bytes only exist after the worker runs EncodeOutput, past the Step
// middleware chain.
func ViewDecision[O any](d Decision[O]) DecisionView {
	e := d.erase()
	return DecisionView{Kind: e.kind, Typed: e.typed, HasOut: e.hasOut, Failure: e.failure, Awaits: e.awaits}
}

// WrapOutputForTest builds the erased envelope an output travels in, so a test
// can state the expected value without reaching into unexported types.
func WrapOutputForTest[O any](out O) any { return typedOutput[O]{value: out} }

// This file exposes internal helpers for white-box testing (package agentkit),
// consumed by the black-box test package agentkit_test.

// AddMetrics is the exported form of Metrics.add for testing.
func AddMetrics(a, b Metrics) Metrics { return a.add(b) }

// CloneProcess is the exported form of (*Process).clone for testing.
func CloneProcess(p *Process) *Process { return p.clone() }

// ServeConfigForTest resolves ServeOptions to the clamped (pollConcurrency,
// maxConcurrent) so tests can assert the clamp order without starting Serve.
func ServeConfigForTest(opts ...ServeOption) (pollConcurrency, maxConcurrent int) {
	c := newServeConfig(opts)
	return c.pollConcurrency, c.maxConcurrent
}

// RetryBackoffForTest resolves ServeOptions to the backoff curve in force, so a
// test can assert both the default and what WithRetryBackoff put there.
func RetryBackoffForTest(opts ...ServeOption) RetryBackoff {
	return newServeConfig(opts).retryBackoff
}

// MaxStepsPerClaimForTest resolves ServeOptions to the clamped maxStepsPerClaim.
func MaxStepsPerClaimForTest(opts ...ServeOption) int {
	return newServeConfig(opts).maxStepsPerClaim
}

// SettleTimeoutForTest resolves ServeOptions to the settle timeout in force, so
// a test can assert both the default and the clamp on a non-positive value.
func SettleTimeoutForTest(opts ...ServeOption) time.Duration {
	return newServeConfig(opts).settleTimeout
}

// StepTimeoutForTest resolves ServeOptions to the step timeout in force.
func StepTimeoutForTest(opts ...ServeOption) time.Duration {
	return newServeConfig(opts).stepTimeout
}

// RunClaimForTest drives an already-claimed Process through runClaim, so a test
// can assert the ClaimOutcome the kernel reports without racing a Serve loop.
func (k *Kernel) RunClaimForTest(ctx context.Context, proc *Process, opts ...ServeOption) ClaimOutcome {
	return k.runClaim(ctx, newServeConfig(opts), proc)
}

// ClaimSpecificForTest exposes claimSpecific (the eager claim path) so a test can
// assert it claims pending rows only and never touches UncleanReclaims.
func (k *Kernel) ClaimSpecificForTest(ctx context.Context, pid ProcessID) (*Process, bool) {
	return k.claimSpecific(ctx, pid, newServeConfig(nil))
}

// AwaitSpecView exposes an AwaitSpec's private fields for testing.
type AwaitSpecView struct {
	Key      AwaitKey
	Kind     AwaitKind
	Payload  []byte
	Deadline *time.Time
	Children []ProcessID
}

// ViewAwaitSpec returns the private fields of an AwaitSpec.
func ViewAwaitSpec(s AwaitSpec) AwaitSpecView {
	return AwaitSpecView{
		Key:      s.key,
		Kind:     s.kind,
		Payload:  s.payload,
		Deadline: s.deadline,
		Children: s.children,
	}
}
