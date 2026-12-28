package agentkit

import (
	"context"
	"time"
)

// Repository is the kernel's persistence contract. It is an SPI implemented and
// injected by the caller; the application never calls it directly (reads go
// through Kernel.GetProcess / ListAwaits / ListEvents). It requires no
// transaction mechanism — only atomic application of a change set and
// conditional writes (Rev-based optimistic concurrency). The realization (RDB
// TX / Firestore TX / conditional write / mutex) is the implementation's choice.
//
// Contract (also verified by repository/repotest):
//  1. Apply applies the whole ChangeSet atomically — all or nothing.
//  2. Apply checks each Processes row's stored Rev against the row's Rev (CAS);
//     a single mismatch writes nothing and returns ErrConflict. On success each
//     row's Rev is +1'd (a new insert of a Rev=0 row is stored as Rev=1). This
//     fences stale-worker commits.
//  3. Apply checks each Guards ProcessGuard's Rev (a read-only precondition; no
//     write, so Rev is not advanced) — used for WaitChildren check-then-act.
//  4. ClaimNextProcess never double-claims a Process across concurrent workers
//     (atomic claim, +1 Rev). It writes status=running / lease_owner=workerID /
//     lease_token=new-uuid-v7 / lease_until, and mints a fresh lease_token every
//     claim (even a re-claim by the same workerID) — the fence identity.
//     When the target was status=running (an expired or absent lease) — i.e. the
//     previous claim died mid-transition — it also increments unclean_reclaims.
//     A claim from pending or waiting leaves it unchanged, and ClaimNextProcess
//     never writes step_attempts. This is what bounds re-execution after a
//     crash; an implementation that skips it degrades to unbounded replay.
//     A pending row whose wake_at is still in the future is NOT a target: that
//     is the retry backoff the worker writes when it puts a failed transition
//     back. An implementation that claims it anyway still runs correctly, but
//     retries as fast as it polls.
//     ClaimNextProcess and Apply are mutually linearizable on the same Process
//     row: a claim and a Rev-CAS Apply that both read the row at Rev N cannot
//     both succeed — exactly one advances it to N+1 and the other observes the
//     new Rev (a claim finds nothing to claim; an Apply returns ErrConflict).
//     This is what lets eager dispatch claim a specific pending row via Apply
//     without a dedicated SPI method, racing a poller's ClaimNextProcess safely.
//     RenewLease is linearizable with both on the same row. It leaves Rev alone,
//     so comparing Rev is not enough to detect it: a claim that read an expired
//     lease must not succeed once a renewal has extended it, which takes a row
//     lock or a recheck of lease_until as part of the claim's write. Conversely
//     a renewal must not undo a concurrent Apply, so an implementation that can
//     only write whole rows has to do its read and write atomically.
//  5. Uniqueness is maintained: idempotency_key / open Process subject /
//     (process_id, await_key). An insert violation writes nothing and returns
//     ErrConflict.
//  6. ListEvents preserves per-Process append order, and round-trips each
//     Event's kernel-assigned ID verbatim. An implementation never mints or
//     rewrites one: the ID is what a caller holds as a cursor, so a value that
//     changed between write and read would resume from the wrong place.
type Repository interface {
	// GetProcess returns the Process. Absent -> ErrProcessNotFound.
	GetProcess(ctx context.Context, pid ProcessID) (*Process, error)
	// FindProcessByIdempotencyKey finds a Process by its idempotency key. Absent -> ErrProcessNotFound.
	FindProcessByIdempotencyKey(ctx context.Context, key string) (*Process, error)
	// FindOpenProcessBySubject finds an open (pending/running/waiting) Process holding subject. Absent -> ErrProcessNotFound.
	FindOpenProcessBySubject(ctx context.Context, subject SubjectRef) (*Process, error)

	// ClaimNextProcess atomically claims one runnable Process. Targets:
	// status=pending with wake_at unset or <=now, or status=waiting with
	// wake_at<=now, or status=running with lease_until<now (lease expired). No
	// target -> (nil, nil) (not an error). A claim from status=running also
	// increments unclean_reclaims (contract 4).
	//
	// The two wake_at conditions differ on purpose: a pending row without one is
	// runnable now, whereas a waiting row without one is waiting for a response
	// and must never wake by itself.
	ClaimNextProcess(ctx context.Context, workerID string, leaseUntil time.Time, now time.Time) (*Process, error)

	// RenewLease extends the lease of a running Process, only while the stored
	// lease_token equals leaseToken. It writes lease_until alone and does not
	// advance Rev: a renewal happens while a transition is running, and moving Rev
	// would make that transition's own commit conflict. A row that is not running,
	// or that names another token, is left untouched and returns ErrConflict.
	// Absent -> ErrProcessNotFound.
	//
	// An expired lease is still renewable. While the token matches, nobody has
	// taken the row over.
	//
	// It must return promptly once ctx ends, and so must GetProcess, which follows a
	// refused renewal: the worker waits for a renewal in flight before it commits
	// the transition.
	RenewLease(ctx context.Context, pid ProcessID, leaseToken string, leaseUntil time.Time) error

	// ListAwaits returns all awaits of a Process.
	ListAwaits(ctx context.Context, pid ProcessID) ([]*Await, error)
	// ListEvents returns a Process's events in append order, narrowed by q. A
	// zero EventQuery returns all of them.
	ListEvents(ctx context.Context, pid ProcessID, q EventQuery) ([]*Event, error)

	// Apply applies a ChangeSet atomically (see the contract above). On any
	// precondition failure it writes nothing and returns ErrConflict.
	Apply(ctx context.Context, cs ChangeSet) error
}

// EventQuery narrows a ListEvents read. Every field is optional, so the zero
// value means "all of this Process's events" — it is a struct rather than
// options so an implementation reads fields instead of resolving closures
// (ADR-0019).
type EventQuery struct {
	// After is a cursor. "" starts from the first event; otherwise the result is
	// the events appended strictly after the one with this ID. An ID this Process
	// has no event for is ErrEventNotFound and returns no events — returning the
	// whole list instead would reach the caller as a burst of new events, which
	// it has no way to tell from the real thing.
	After EventID
	// Limit caps how many events are returned. <= 0 means no cap.
	Limit int
}

// ProcessGuard is a write-free precondition on a Process row (a read-set Rev
// CAS). Its main use is making WaitChildren check-then-act atomic (the parent
// reads child states to decide elision, then guards on the children's Revs).
type ProcessGuard struct {
	ProcessID ProcessID
	Rev       int64 // must equal the stored Rev.
}

// ChangeSet is the unit of atomic persistence.
type ChangeSet struct {
	Guards    []ProcessGuard // write-free Process preconditions (read-set; for WaitChildren).
	Processes []*Process     // Rev-CAS upserts (write-set). May be several rows (child creation + parent wake).
	Awaits    []*Await       // upserts keyed by (ProcessID, Key).
	Events    []*Event       // appends (per-Process append order preserved).
}
