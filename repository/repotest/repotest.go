// Package repotest is a contract conformance suite for agentkit.Repository
// implementations. The bundled memory and filesystem implementations call it
// from their tests, and external implementers (e.g. a postgres Repository) can
// run it against their own implementation.
package repotest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gollem-dev/agentkit"
	"github.com/m-mizutani/gt"
)

var idCounter int64

// newPID returns a unique ProcessID. It combines a nanosecond timestamp with a
// process-global counter so parallel runs and same-nanosecond calls never
// collide, and so no hardcoded IDs are used.
func newPID() agentkit.ProcessID {
	n := atomic.AddInt64(&idCounter, 1)
	return agentkit.ProcessID(fmt.Sprintf("proc-%d-%d", time.Now().UnixNano(), n))
}

func uniqueStr(prefix string) string {
	n := atomic.AddInt64(&idCounter, 1)
	return fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixNano(), n)
}

// mkEvent stands in for the kernel, which is what mints an Event's ID — the
// suite drives Apply directly, so it has to supply one the same way.
func mkEvent(pid agentkit.ProcessID, typ agentkit.EventType, payload string) *agentkit.Event {
	return &agentkit.Event{
		ID:        agentkit.EventID(uniqueStr("event")),
		ProcessID: pid,
		Type:      typ,
		Payload:   []byte(payload),
		At:        time.Now(),
	}
}

func mkProc(pid agentkit.ProcessID) *agentkit.Process {
	now := time.Now()
	return &agentkit.Process{
		ID:        pid,
		Agent:     "conformance-agent",
		Status:    agentkit.ProcessPending,
		RootID:    pid,
		Rev:       0,
		CreatedAt: now,
		UpdatedAt: now,
	}
}

// Run executes the full Repository conformance suite. factory must return a
// fresh, empty Repository each time it is called.
func Run(t *testing.T, factory func(t *testing.T) agentkit.Repository) {
	ctx := context.Background()

	t.Run("InsertGetAndRevIncrement", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{mkProc(pid)}}))

		got, err := repo.GetProcess(ctx, pid)
		gt.NoError(t, err)
		gt.Value(t, got.ID).Equal(pid)
		gt.Value(t, got.Rev).Equal(int64(1)) // insert of Rev=0 stores Rev=1.
		gt.Value(t, got.Status).Equal(agentkit.ProcessPending)

		// Update with correct Rev -> Rev+1.
		upd := got
		upd.Status = agentkit.ProcessRunning
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{upd}}))
		got2, err := repo.GetProcess(ctx, pid)
		gt.NoError(t, err)
		gt.Value(t, got2.Rev).Equal(int64(2))
		gt.Value(t, got2.Status).Equal(agentkit.ProcessRunning)

		// Update with wrong Rev -> ErrConflict, nothing written.
		stale := mkProc(pid)
		stale.Rev = 0 // stored is 2.
		stale.Status = agentkit.ProcessFailed
		err = repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{stale}})
		gt.Error(t, err).Is(agentkit.ErrConflict)
		got3, err := repo.GetProcess(ctx, pid)
		gt.NoError(t, err)
		gt.Value(t, got3.Rev).Equal(int64(2))
		gt.Value(t, got3.Status).Equal(agentkit.ProcessRunning)
	})

	t.Run("GetAbsentReturnsNotFound", func(t *testing.T) {
		repo := factory(t)
		_, err := repo.GetProcess(ctx, newPID())
		gt.Error(t, err).Is(agentkit.ErrProcessNotFound)
		_, err = repo.FindProcessByIdempotencyKey(ctx, uniqueStr("nope"))
		gt.Error(t, err).Is(agentkit.ErrProcessNotFound)
		_, err = repo.FindOpenProcessBySubject(ctx, agentkit.SubjectRef{Kind: "k", ID: uniqueStr("s")})
		gt.Error(t, err).Is(agentkit.ErrProcessNotFound)
	})

	t.Run("ApplyAtomicityRevMismatch", func(t *testing.T) {
		repo := factory(t)
		p1, p2 := newPID(), newPID()
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{mkProc(p1), mkProc(p2)}}))

		// Same ChangeSet: p1 valid (Rev 1), p2 stale (Rev 0, stored 1).
		u1 := mkProc(p1)
		u1.Rev = 1
		u1.Status = agentkit.ProcessRunning
		u2 := mkProc(p2)
		u2.Rev = 0 // wrong.
		u2.Status = agentkit.ProcessRunning
		err := repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{u1, u2}})
		gt.Error(t, err).Is(agentkit.ErrConflict)

		// Neither row was written: both still Rev 1 and pending.
		g1, err := repo.GetProcess(ctx, p1)
		gt.NoError(t, err)
		gt.Value(t, g1.Rev).Equal(int64(1))
		gt.Value(t, g1.Status).Equal(agentkit.ProcessPending)
		g2, err := repo.GetProcess(ctx, p2)
		gt.NoError(t, err)
		gt.Value(t, g2.Rev).Equal(int64(1))
		gt.Value(t, g2.Status).Equal(agentkit.ProcessPending)
	})

	t.Run("ApplyAtomicityUniquenessWithinChangeSet", func(t *testing.T) {
		repo := factory(t)
		key := uniqueStr("idem")
		p1, p2 := newPID(), newPID()
		a := mkProc(p1)
		a.IdempotencyKey = key
		b := mkProc(p2)
		b.IdempotencyKey = key // collides within the same ChangeSet.
		err := repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{a, b}})
		gt.Error(t, err).Is(agentkit.ErrConflict)

		// Nothing written.
		_, err = repo.GetProcess(ctx, p1)
		gt.Error(t, err).Is(agentkit.ErrProcessNotFound)
		_, err = repo.GetProcess(ctx, p2)
		gt.Error(t, err).Is(agentkit.ErrProcessNotFound)
	})

	t.Run("Guards", func(t *testing.T) {
		repo := factory(t)
		child, parent := newPID(), newPID()
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{mkProc(child), mkProc(parent)}}))
		// Both now Rev 1.

		// Matching guard passes; the guarded child's Rev is NOT advanced.
		up := mkProc(parent)
		up.Rev = 1
		up.Status = agentkit.ProcessWaiting
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{
			Guards:    []agentkit.ProcessGuard{{ProcessID: child, Rev: 1}},
			Processes: []*agentkit.Process{up},
		}))
		gc, err := repo.GetProcess(ctx, child)
		gt.NoError(t, err)
		gt.Value(t, gc.Rev).Equal(int64(1)) // guard did not write.
		gp, err := repo.GetProcess(ctx, parent)
		gt.NoError(t, err)
		gt.Value(t, gp.Rev).Equal(int64(2))

		// Mismatched guard -> ErrConflict, nothing written.
		up2 := mkProc(parent)
		up2.Rev = 2
		up2.Status = agentkit.ProcessRunning
		err = repo.Apply(ctx, agentkit.ChangeSet{
			Guards:    []agentkit.ProcessGuard{{ProcessID: child, Rev: 999}},
			Processes: []*agentkit.Process{up2},
		})
		gt.Error(t, err).Is(agentkit.ErrConflict)
		gp2, err := repo.GetProcess(ctx, parent)
		gt.NoError(t, err)
		gt.Value(t, gp2.Rev).Equal(int64(2)) // parent untouched.
		gt.Value(t, gp2.Status).Equal(agentkit.ProcessWaiting)
	})

	t.Run("UniquenessIdempotencyAcrossApplies", func(t *testing.T) {
		repo := factory(t)
		key := uniqueStr("idem")
		p1, p2 := newPID(), newPID()
		a := mkProc(p1)
		a.IdempotencyKey = key
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{a}}))

		found, err := repo.FindProcessByIdempotencyKey(ctx, key)
		gt.NoError(t, err)
		gt.Value(t, found.ID).Equal(p1)

		b := mkProc(p2)
		b.IdempotencyKey = key
		err = repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{b}})
		gt.Error(t, err).Is(agentkit.ErrConflict)
		_, err = repo.GetProcess(ctx, p2)
		gt.Error(t, err).Is(agentkit.ErrProcessNotFound)
	})

	t.Run("UniquenessOpenSubject", func(t *testing.T) {
		repo := factory(t)
		subj := agentkit.SubjectRef{Kind: "turn", ID: uniqueStr("s")}
		p1, p2, p3 := newPID(), newPID(), newPID()

		a := mkProc(p1)
		a.Subject = &subj
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{a}}))

		found, err := repo.FindOpenProcessBySubject(ctx, subj)
		gt.NoError(t, err)
		gt.Value(t, found.ID).Equal(p1)

		// Second open Process on the same subject -> conflict.
		b := mkProc(p2)
		b.Subject = &subj
		err = repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{b}})
		gt.Error(t, err).Is(agentkit.ErrConflict)
		_, err = repo.GetProcess(ctx, p2)
		gt.Error(t, err).Is(agentkit.ErrProcessNotFound)

		// Close p1 (terminal) -> subject is freed.
		cl := found
		cl.Status = agentkit.ProcessSucceeded
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{cl}}))
		_, err = repo.FindOpenProcessBySubject(ctx, subj)
		gt.Error(t, err).Is(agentkit.ErrProcessNotFound) // no open holder now.

		// A new open Process may take the freed subject.
		c := mkProc(p3)
		c.Subject = &subj
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{c}}))
		found3, err := repo.FindOpenProcessBySubject(ctx, subj)
		gt.NoError(t, err)
		gt.Value(t, found3.ID).Equal(p3)
	})

	t.Run("AwaitUpsertUniqueKey", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{mkProc(pid)}}))
		key := agentkit.AwaitKey(uniqueStr("await"))

		a1 := &agentkit.Await{ProcessID: pid, Key: key, Kind: agentkit.AwaitQuestion, Status: agentkit.AwaitOpen, CreatedAt: time.Now()}
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Awaits: []*agentkit.Await{a1}}))

		// Upsert the same (ProcessID, Key): it replaces, it does not duplicate.
		a2 := &agentkit.Await{ProcessID: pid, Key: key, Kind: agentkit.AwaitQuestion, Status: agentkit.AwaitResponded, Response: []byte("yes"), CreatedAt: a1.CreatedAt}
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Awaits: []*agentkit.Await{a2}}))

		awaits, err := repo.ListAwaits(ctx, pid)
		gt.NoError(t, err)
		gt.Array(t, awaits).Length(1) // uniqueness maintained via upsert.
		gt.Value(t, awaits[0].Status).Equal(agentkit.AwaitResponded)
		gt.Value(t, string(awaits[0].Response)).Equal("yes")
	})

	t.Run("ListEventsAppendOrder", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{mkProc(pid)}}))

		e1 := mkEvent(pid, agentkit.EventProcessCreated, "1")
		e2 := mkEvent(pid, agentkit.EventAwaitCreated, "2")
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Events: []*agentkit.Event{e1, e2}}))
		e3 := mkEvent(pid, agentkit.EventProcessFinished, "3")
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Events: []*agentkit.Event{e3}}))

		events, err := repo.ListEvents(ctx, pid, agentkit.EventQuery{})
		gt.NoError(t, err)
		gt.Array(t, events).Length(3)
		gt.Value(t, string(events[0].Payload)).Equal("1")
		gt.Value(t, string(events[1].Payload)).Equal("2")
		gt.Value(t, string(events[2].Payload)).Equal("3")
	})

	// The ID is the handle a caller resumes from, so an implementation that
	// mints or rewrites it would resume the caller at the wrong place.
	t.Run("ListEventsRoundTripsID", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{mkProc(pid)}}))

		e1, e2 := mkEvent(pid, agentkit.EventProcessCreated, "1"), mkEvent(pid, agentkit.EventAwaitCreated, "2")
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Events: []*agentkit.Event{e1, e2}}))

		events, err := repo.ListEvents(ctx, pid, agentkit.EventQuery{})
		gt.NoError(t, err)
		gt.Array(t, events).Length(2)
		gt.Value(t, events[0].ID).Equal(e1.ID)
		gt.Value(t, events[1].ID).Equal(e2.ID)
		gt.Value(t, events[0].ID).NotEqual(events[1].ID)
	})

	t.Run("ListEventsCursor", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{mkProc(pid)}}))

		e1 := mkEvent(pid, agentkit.EventProcessCreated, "1")
		e2 := mkEvent(pid, agentkit.EventAwaitCreated, "2")
		e3 := mkEvent(pid, agentkit.EventProcessFinished, "3")
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Events: []*agentkit.Event{e1, e2, e3}}))

		t.Run("after is exclusive", func(t *testing.T) {
			events, err := repo.ListEvents(ctx, pid, agentkit.EventQuery{After: e1.ID})
			gt.NoError(t, err)
			gt.Array(t, events).Length(2)
			gt.Value(t, string(events[0].Payload)).Equal("2")
			gt.Value(t, string(events[1].Payload)).Equal("3")
		})
		t.Run("after the last event is empty, not an error", func(t *testing.T) {
			events, err := repo.ListEvents(ctx, pid, agentkit.EventQuery{After: e3.ID})
			gt.NoError(t, err)
			gt.Array(t, events).Length(0)
		})
		t.Run("limit caps the count", func(t *testing.T) {
			events, err := repo.ListEvents(ctx, pid, agentkit.EventQuery{Limit: 2})
			gt.NoError(t, err)
			gt.Array(t, events).Length(2)
			gt.Value(t, string(events[1].Payload)).Equal("2")
		})
		t.Run("limit larger than the remainder returns the remainder", func(t *testing.T) {
			events, err := repo.ListEvents(ctx, pid, agentkit.EventQuery{After: e2.ID, Limit: 99})
			gt.NoError(t, err)
			gt.Array(t, events).Length(1)
		})
		t.Run("limit <= 0 is uncapped", func(t *testing.T) {
			events, err := repo.ListEvents(ctx, pid, agentkit.EventQuery{Limit: -1})
			gt.NoError(t, err)
			gt.Array(t, events).Length(3)
		})
		t.Run("an unknown cursor is ErrEventNotFound with no events", func(t *testing.T) {
			events, err := repo.ListEvents(ctx, pid, agentkit.EventQuery{After: "no-such-event"})
			gt.Error(t, err).Is(agentkit.ErrEventNotFound)
			gt.Array(t, events).Length(0)
		})
	})

	// A children await carries each child's usage, which is how a parent's
	// Limiter sees what its subtree spent after a restart.
	t.Run("ChildResultMetricsRoundTripAndDeepCopy", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{mkProc(pid)}}))

		// Every counter gets its own distinct value, so a mapper that assigns the
		// wrong column to the wrong field cannot pass by coincidence.
		wantMetrics := agentkit.Metrics{
			InputTokens: 1, OutputTokens: 2, CacheReadInputTokens: 3, CacheCreationInputTokens: 4,
			LLMCalls: 5, ToolCalls: 6, Steps: 7, Spawns: 8,
		}
		key := agentkit.AwaitKey(uniqueStr("kids"))
		kid := newPID()
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{
			Awaits: []*agentkit.Await{{
				ProcessID: pid, Key: key, Kind: agentkit.AwaitChildren,
				Status: agentkit.AwaitResponded, Children: []agentkit.ProcessID{kid},
				Results: []agentkit.ChildResult{{
					ProcessID: kid,
					Status:    agentkit.ProcessSucceeded,
					Metrics:   wantMetrics,
				}},
				CreatedAt: time.Now(),
			}},
		}))

		got, err := repo.ListAwaits(ctx, pid)
		gt.NoError(t, err)
		gt.Array(t, got).Length(1)
		gt.Value(t, got[0].Results[0].Metrics).Equal(wantMetrics)

		// Reads must not alias stored state. Metrics is a struct of scalars now, so
		// an implementation that copies the ChildResult at all satisfies this; the
		// case still runs because one returning a pointer into its own storage
		// would not.
		got[0].Results[0].Metrics.LLMCalls = 999
		again, err := repo.ListAwaits(ctx, pid)
		gt.NoError(t, err)
		gt.Value(t, again[0].Results[0].Metrics).Equal(wantMetrics)
	})

	// Process.Metrics is the committed cumulative usage a root Limiter reads
	// after a restart; an implementor storing it as discrete columns rather than
	// a JSON blob must round-trip all eight counters, not just the ones an
	// earlier fixture happened to touch.
	t.Run("ProcessMetricsRoundTrip", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		p := mkProc(pid)
		p.Metrics = agentkit.Metrics{
			InputTokens: 11, OutputTokens: 22, CacheReadInputTokens: 33, CacheCreationInputTokens: 44,
			LLMCalls: 55, ToolCalls: 66, Steps: 77, Spawns: 88,
		}
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{p}}))

		got, err := repo.GetProcess(ctx, pid)
		gt.NoError(t, err)
		gt.Value(t, got.Metrics).Equal(p.Metrics)
	})

	t.Run("ListEventsOnProcessWithNoEvents", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{mkProc(pid)}}))

		events, err := repo.ListEvents(ctx, pid, agentkit.EventQuery{})
		gt.NoError(t, err)
		gt.Array(t, events).Length(0)

		_, err = repo.ListEvents(ctx, pid, agentkit.EventQuery{After: "any"})
		gt.Error(t, err).Is(agentkit.ErrEventNotFound)
	})

	t.Run("ClaimPending", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{mkProc(pid)}}))

		now := time.Now()
		claimed, err := repo.ClaimNextProcess(ctx, "worker-1", now.Add(time.Hour), now)
		gt.NoError(t, err)
		gt.NotNil(t, claimed)
		gt.Value(t, claimed.ID).Equal(pid)
		gt.Value(t, claimed.Status).Equal(agentkit.ProcessRunning)
		gt.Value(t, claimed.LeaseOwner).Equal("worker-1")
		gt.Bool(t, claimed.LeaseToken != "").True()
		gt.NotNil(t, claimed.LeaseUntil)

		// No more runnable targets.
		none, err := repo.ClaimNextProcess(ctx, "worker-1", now.Add(time.Hour), now)
		gt.NoError(t, err)
		gt.Nil(t, none)
	})

	t.Run("ClaimPendingWakeAt", func(t *testing.T) {
		repo := factory(t)
		now := time.Now()

		// pending, WakeAt in the future -> NOT claimable. This is the retry
		// backoff: the worker writes it when it puts a failed transition back.
		backoff := newPID()
		pBackoff := mkProc(backoff)
		past := now.Add(-time.Minute)
		future := now.Add(time.Hour)
		pBackoff.WakeAt = &future
		// pending, WakeAt in the past -> claimable (the backoff elapsed).
		elapsed := newPID()
		pElapsed := mkProc(elapsed)
		pElapsed.WakeAt = &past
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{
			Processes: []*agentkit.Process{pBackoff, pElapsed},
		}))

		claimed, err := repo.ClaimNextProcess(ctx, "w", now.Add(time.Hour), now)
		gt.NoError(t, err)
		gt.NotNil(t, claimed)
		gt.Value(t, claimed.ID).Equal(elapsed)

		// The one still in backoff is not claimable.
		none, err := repo.ClaimNextProcess(ctx, "w", now.Add(time.Hour), now)
		gt.NoError(t, err)
		gt.Nil(t, none)

		// Once its wake time is due it becomes a target, without being written to.
		later, err := repo.ClaimNextProcess(ctx, "w", future.Add(time.Hour), future.Add(time.Second))
		gt.NoError(t, err)
		gt.NotNil(t, later)
		gt.Value(t, later.ID).Equal(backoff)
	})

	t.Run("ClaimWaitingWakeAt", func(t *testing.T) {
		repo := factory(t)
		now := time.Now()

		// waiting, WakeAt in the past -> claimable.
		due := newPID()
		pDue := mkProc(due)
		pDue.Status = agentkit.ProcessWaiting
		past := now.Add(-time.Minute)
		pDue.WakeAt = &past
		// waiting, WakeAt in the future -> NOT claimable.
		notDue := newPID()
		pNot := mkProc(notDue)
		pNot.Status = agentkit.ProcessWaiting
		future := now.Add(time.Hour)
		pNot.WakeAt = &future
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{pDue, pNot}}))

		claimed, err := repo.ClaimNextProcess(ctx, "w", now.Add(time.Hour), now)
		gt.NoError(t, err)
		gt.NotNil(t, claimed)
		gt.Value(t, claimed.ID).Equal(due)

		// The future-wake one is still not claimable.
		none, err := repo.ClaimNextProcess(ctx, "w", now.Add(time.Hour), now)
		gt.NoError(t, err)
		gt.Nil(t, none)
	})

	t.Run("ClaimRunningLeaseExpiryAndReclaimToken", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{mkProc(pid)}}))

		now1 := time.Now()
		// Claim with an already-expired lease so the row is reclaimable at now2.
		c1, err := repo.ClaimNextProcess(ctx, "w", now1.Add(-time.Second), now1)
		gt.NoError(t, err)
		gt.NotNil(t, c1)

		now2 := now1.Add(time.Second)
		c2, err := repo.ClaimNextProcess(ctx, "w", now2.Add(time.Hour), now2)
		gt.NoError(t, err)
		gt.NotNil(t, c2) // running with expired lease is reclaimed.
		gt.Value(t, c2.ID).Equal(pid)
		gt.Bool(t, c1.LeaseToken != c2.LeaseToken).True() // fresh token every claim.
	})

	// Contract 4: a claim that takes over a running row — i.e. one whose previous
	// claim died mid-transition — increments UncleanReclaims. This is what bounds
	// re-execution after a crash, so an implementation that skips it degrades to
	// unbounded replay.
	t.Run("ClaimUncleanReclaimCounts", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{mkProc(pid)}}))

		now1 := time.Now()
		// A first claim from pending: clean, so nothing is counted.
		c1, err := repo.ClaimNextProcess(ctx, "w", now1.Add(-time.Second), now1)
		gt.NoError(t, err)
		gt.NotNil(t, c1)
		gt.Value(t, c1.UncleanReclaims).Equal(0)

		// Taking over the running row counts once.
		now2 := now1.Add(time.Second)
		c2, err := repo.ClaimNextProcess(ctx, "w", now2.Add(-time.Second), now2)
		gt.NoError(t, err)
		gt.NotNil(t, c2)
		gt.Value(t, c2.UncleanReclaims).Equal(1)
		gt.Value(t, c2.StepAttempts).Equal(0) // never touched by a claim.

		// And again, cumulatively.
		now3 := now2.Add(time.Second)
		c3, err := repo.ClaimNextProcess(ctx, "w", now3.Add(time.Hour), now3)
		gt.NoError(t, err)
		gt.NotNil(t, c3)
		gt.Value(t, c3.UncleanReclaims).Equal(2)
		gt.Value(t, c3.StepAttempts).Equal(0)
	})

	t.Run("ClaimCleanDoesNotCountUnclean", func(t *testing.T) {
		repo := factory(t)
		now := time.Now()

		// pending -> clean.
		pend := newPID()
		// waiting with a due WakeAt -> also clean.
		wait := newPID()
		pWait := mkProc(wait)
		pWait.Status = agentkit.ProcessWaiting
		past := now.Add(-time.Minute)
		pWait.WakeAt = &past
		// A stored StepAttempts must survive a claim untouched.
		pWait.StepAttempts = 2
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{
			Processes: []*agentkit.Process{mkProc(pend), pWait},
		}))

		for range 2 {
			claimed, err := repo.ClaimNextProcess(ctx, "w", now.Add(time.Hour), now)
			gt.NoError(t, err)
			gt.NotNil(t, claimed)
			gt.Value(t, claimed.UncleanReclaims).Equal(0)
			if claimed.ID == wait {
				gt.Value(t, claimed.StepAttempts).Equal(2)
			}
		}
	})

	// Both counters are ordinary persisted fields: the worker clears them on a
	// successful commit, so a Repository must round-trip whatever it is given.
	t.Run("AttemptCountersRoundTrip", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		p := mkProc(pid)
		p.StepAttempts = 3
		p.UncleanReclaims = 2
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{p}}))

		got, err := repo.GetProcess(ctx, pid)
		gt.NoError(t, err)
		gt.Value(t, got.StepAttempts).Equal(3)
		gt.Value(t, got.UncleanReclaims).Equal(2)

		got.StepAttempts = 0
		got.UncleanReclaims = 0
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{got}}))

		back, err := repo.GetProcess(ctx, pid)
		gt.NoError(t, err)
		gt.Value(t, back.StepAttempts).Equal(0)
		gt.Value(t, back.UncleanReclaims).Equal(0)
	})

	// HistoryRef names the committed version of a Process's conversation History
	// in its HistoryStore. It is the pointer that makes History roll back with
	// State (ADR-0017), so a Repository that drops it would silently resurrect a
	// superseded conversation.
	t.Run("HistoryRefRoundTrip", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		p := mkProc(pid)
		gt.Value(t, p.HistoryRef).Equal(agentkit.HistoryRef("")) // zero value: nothing committed yet.

		p.HistoryRef = agentkit.HistoryRef("version-" + string(pid))
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{p}}))

		got, err := repo.GetProcess(ctx, pid)
		gt.NoError(t, err)
		gt.Value(t, got.HistoryRef).Equal(agentkit.HistoryRef("version-" + string(pid)))

		// And a later transition can replace it with another version.
		got.HistoryRef = agentkit.HistoryRef("next-" + string(pid))
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{got}}))

		back, err := repo.GetProcess(ctx, pid)
		gt.NoError(t, err)
		gt.Value(t, back.HistoryRef).Equal(agentkit.HistoryRef("next-" + string(pid)))

		// Empty must come back empty, not as a stale value: a store that maps ""
		// to NULL and NULL to "the previous ref" would resurrect a released
		// version.
		back.HistoryRef = ""
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{back}}))

		cleared, err := repo.GetProcess(ctx, pid)
		gt.NoError(t, err)
		gt.Value(t, cleared.HistoryRef).Equal(agentkit.HistoryRef(""))
	})

	// InheritedHistory names the version another Process committed that this one
	// started its conversation from. A Repository that drops it does not fail
	// loudly: the Process simply starts from an empty conversation, and the model
	// answers without the transcript it was supposed to continue
	// ([ADR-0017](../../../docs/adr/0017-history-is-an-immutable-versioned-store.md)).
	t.Run("InheritedHistoryRoundTrip", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		p := mkProc(pid)
		gt.Nil(t, p.InheritedHistory) // nil: this Process inherited nothing.

		p.InheritedHistory = &agentkit.InheritedHistory{
			Process: agentkit.ProcessID("issuer-" + string(pid)),
			Ref:     agentkit.HistoryRef("inherited-" + string(pid)),
		}
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{p}}))

		got, err := repo.GetProcess(ctx, pid)
		gt.NoError(t, err)
		gt.NotNil(t, got.InheritedHistory)
		gt.Value(t, *got.InheritedHistory).Equal(agentkit.InheritedHistory{
			Process: agentkit.ProcessID("issuer-" + string(pid)),
			Ref:     agentkit.HistoryRef("inherited-" + string(pid)),
		})

		// It survives later transitions unchanged: the kernel writes it once, at
		// Spawn, and every commit after that carries it along.
		got.HistoryRef = agentkit.HistoryRef("own-" + string(pid))
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{got}}))

		back, err := repo.GetProcess(ctx, pid)
		gt.NoError(t, err)
		gt.NotNil(t, back.InheritedHistory)
		gt.Value(t, back.InheritedHistory.Ref).Equal(agentkit.HistoryRef("inherited-" + string(pid)))
		gt.Value(t, back.HistoryRef).Equal(agentkit.HistoryRef("own-" + string(pid)))

		// Reads must not alias stored state (the deep-copy rule reaches nested
		// pointers, not just the top-level row).
		back.InheritedHistory.Ref = "tampered"
		again, err := repo.GetProcess(ctx, pid)
		gt.NoError(t, err)
		gt.Value(t, again.InheritedHistory.Ref).Equal(agentkit.HistoryRef("inherited-" + string(pid)))
	})

	t.Run("ClaimLiveLeaseNotClaimed", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{mkProc(pid)}}))

		now := time.Now()
		c1, err := repo.ClaimNextProcess(ctx, "w", now.Add(time.Hour), now)
		gt.NoError(t, err)
		gt.NotNil(t, c1)

		// Live lease fences the row.
		c2, err := repo.ClaimNextProcess(ctx, "w", now.Add(time.Hour), now)
		gt.NoError(t, err)
		gt.Nil(t, c2)
	})

	t.Run("ClaimConcurrentNoDoubleClaim", func(t *testing.T) {
		repo := factory(t)
		const n = 100
		base := time.Now()
		ids := make(map[agentkit.ProcessID]bool, n)
		cs := agentkit.ChangeSet{}
		for i := 0; i < n; i++ {
			pid := newPID()
			ids[pid] = true
			p := mkProc(pid)
			p.CreatedAt = base.Add(time.Duration(i) * time.Millisecond)
			cs.Processes = append(cs.Processes, p)
		}
		gt.NoError(t, repo.Apply(ctx, cs))

		now := time.Now()
		leaseUntil := now.Add(time.Hour)
		var wg sync.WaitGroup
		results := make(chan *agentkit.Process, n)
		errCh := make(chan error, n)
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				p, err := repo.ClaimNextProcess(ctx, "w", leaseUntil, now)
				if err != nil {
					errCh <- err
					return
				}
				results <- p
			}()
		}
		wg.Wait()
		close(results)
		close(errCh)

		for err := range errCh {
			gt.NoError(t, err)
		}
		seenID := make(map[agentkit.ProcessID]bool, n)
		seenTok := make(map[string]bool, n)
		count := 0
		for p := range results {
			if p == nil {
				continue
			}
			count++
			gt.Bool(t, ids[p.ID]).True()              // claimed one of ours.
			gt.Bool(t, seenID[p.ID]).False()          // never double-claimed.
			gt.Bool(t, seenTok[p.LeaseToken]).False() // distinct token per claim.
			seenID[p.ID] = true
			seenTok[p.LeaseToken] = true
			gt.Value(t, p.Status).Equal(agentkit.ProcessRunning)
		}
		gt.Value(t, count).Equal(n) // every Process claimed exactly once.
	})

	// ClaimNextProcess and Apply must be mutually linearizable on the same row: a
	// poll claim and an eager Apply-claim that both start from Rev N cannot both
	// succeed. This is what lets eager dispatch claim a pending row via Apply
	// without a dedicated SPI, racing a poller safely (repository.go contract 4).
	t.Run("ClaimVsApplyLinearizable", func(t *testing.T) {
		repo := factory(t)
		const rounds = 50
		for i := 0; i < rounds; i++ {
			pid := newPID()
			gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{mkProc(pid)}}))

			cur, err := repo.GetProcess(ctx, pid) // Rev 1, pending.
			gt.NoError(t, err)
			now := time.Now()
			lu := now.Add(time.Hour)
			cur.Status = agentkit.ProcessRunning
			cur.LeaseOwner = "eager"
			cur.LeaseToken = uniqueStr("tok")
			cur.LeaseUntil = &lu
			cur.UpdatedAt = now // Rev stays at the read value so Apply CAS races the claim.

			// A start barrier so both operations genuinely race from the same Rev,
			// rather than possibly running in sequence (which would pass vacuously).
			start := make(chan struct{})
			var wg sync.WaitGroup
			var claimProc *agentkit.Process
			var claimErr, applyErr error
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-start
				claimProc, claimErr = repo.ClaimNextProcess(ctx, "poller", lu, now)
			}()
			go func() {
				defer wg.Done()
				<-start
				applyErr = repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{cur}})
			}()
			close(start)
			wg.Wait()

			gt.NoError(t, claimErr) // ClaimNextProcess never errors here (nil,nil if nothing).
			claimWon := claimProc != nil && claimProc.ID == pid
			applyWon := applyErr == nil

			// Exactly one path won the row.
			won := 0
			if claimWon {
				won++
			}
			if applyWon {
				won++
			}
			gt.Value(t, won).Equal(1)

			// The loser must lose in the contract-defined way, not by some other
			// error: an implementation that fails Apply with a non-ErrConflict error
			// while the claim wins would otherwise satisfy `won == 1` and slip past.
			if applyWon {
				gt.Bool(t, claimProc == nil).True() // claim saw the row already running.
			} else {
				gt.Bool(t, errors.Is(applyErr, agentkit.ErrConflict)).True() // Apply lost via Rev CAS.
			}

			final, err := repo.GetProcess(ctx, pid)
			gt.NoError(t, err)
			gt.Value(t, final.Status).Equal(agentkit.ProcessRunning)
			gt.Value(t, final.Rev).Equal(int64(2)) // exactly one write advanced Rev 1 -> 2.
		}
	})

	// mkRunning inserts a running row that holds token under the given lease.
	mkRunning := func(t *testing.T, repo agentkit.Repository, token string, leaseUntil time.Time) *agentkit.Process {
		t.Helper()
		p := mkProc(newPID())
		p.Status = agentkit.ProcessRunning
		p.LeaseOwner = "w"
		p.LeaseToken = token
		p.LeaseUntil = &leaseUntil
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{p}}))
		got, err := repo.GetProcess(ctx, p.ID)
		gt.NoError(t, err)
		return got
	}

	t.Run("RenewLeaseExtendsOnlyTheLease", func(t *testing.T) {
		repo := factory(t)
		now := time.Now().Truncate(time.Millisecond)
		before := mkRunning(t, repo, uniqueStr("tok"), now.Add(time.Minute))
		until := now.Add(time.Hour)
		gt.NoError(t, repo.RenewLease(ctx, before.ID, before.LeaseToken, until))

		after, err := repo.GetProcess(ctx, before.ID)
		gt.NoError(t, err)
		gt.Bool(t, after.LeaseUntil.Equal(until)).True()
		// Rev above all: advancing it would make the running transition's own
		// commit conflict.
		gt.Value(t, after.Rev).Equal(before.Rev)
		after.LeaseUntil = before.LeaseUntil
		gt.Value(t, after).Equal(before)

		// The renewed row is fenced past its original expiry.
		c, err := repo.ClaimNextProcess(ctx, "w2", until.Add(time.Hour), now.Add(30*time.Minute))
		gt.NoError(t, err)
		gt.Nil(t, c)
	})

	t.Run("RenewLeaseAcceptsAnExpiredLease", func(t *testing.T) {
		repo := factory(t)
		now := time.Now()
		p := mkRunning(t, repo, uniqueStr("tok"), now.Add(-time.Minute))
		gt.NoError(t, repo.RenewLease(ctx, p.ID, p.LeaseToken, now.Add(time.Hour)))
		c, err := repo.ClaimNextProcess(ctx, "w2", now.Add(time.Hour), now)
		gt.NoError(t, err)
		gt.Nil(t, c)
	})

	t.Run("RenewLeaseRefusesARowItDoesNotHold", func(t *testing.T) {
		repo := factory(t)
		until := time.Now().Add(time.Hour)
		refused := func(p *agentkit.Process, token string) {
			t.Helper()
			gt.Error(t, repo.RenewLease(ctx, p.ID, token, until)).Is(agentkit.ErrConflict)
			after, err := repo.GetProcess(ctx, p.ID)
			gt.NoError(t, err)
			gt.Value(t, after).Equal(p)
		}
		refused(mkRunning(t, repo, uniqueStr("tok"), time.Now().Add(time.Minute)), "another-token")

		// A row keeps its token when it leaves running, so the token alone must not
		// be enough.
		for _, st := range []agentkit.ProcessStatus{
			agentkit.ProcessPending, agentkit.ProcessWaiting,
			agentkit.ProcessSucceeded, agentkit.ProcessFailed, agentkit.ProcessCancelled,
		} {
			p := mkRunning(t, repo, uniqueStr("tok"), time.Now().Add(time.Minute))
			p.Status = st
			p.LeaseUntil = nil
			gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{p}}))
			settled, err := repo.GetProcess(ctx, p.ID)
			gt.NoError(t, err)
			refused(settled, settled.LeaseToken)
		}

		gt.Error(t, repo.RenewLease(ctx, newPID(), "tok", until)).Is(agentkit.ErrProcessNotFound)
	})

	// race runs both functions from one start barrier.
	race := func(a, b func()) {
		start := make(chan struct{})
		var wg sync.WaitGroup
		for _, f := range []func(){a, b} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				f()
			}()
		}
		close(start)
		wg.Wait()
	}

	// A renewal does not move Rev, so a claim that only compares Rev passes every
	// other test here and still takes over a lease that was just extended.
	t.Run("RenewLeaseVsClaimLinearizable", func(t *testing.T) {
		repo := factory(t)
		for range 50 {
			now := time.Now()
			until := now.Add(time.Hour)
			p := mkRunning(t, repo, uniqueStr("tok"), now.Add(-time.Minute))
			var claimed *agentkit.Process
			var claimErr, renewErr error
			race(
				func() { claimed, claimErr = repo.ClaimNextProcess(ctx, "w2", until, now) },
				func() { renewErr = repo.RenewLease(ctx, p.ID, p.LeaseToken, until) },
			)
			gt.NoError(t, claimErr)
			final, err := repo.GetProcess(ctx, p.ID)
			gt.NoError(t, err)
			if renewErr == nil {
				gt.Nil(t, claimed)
				gt.Value(t, final.LeaseToken).Equal(p.LeaseToken)
				gt.Value(t, final.Rev).Equal(p.Rev)
			} else {
				gt.Error(t, renewErr).Is(agentkit.ErrConflict)
				gt.NotNil(t, claimed)
				gt.Value(t, final.LeaseToken).Equal(claimed.LeaseToken)
				gt.Value(t, final.Rev).Equal(p.Rev + 1)
			}
		}
	})

	// An implementation that renews by rewriting the row it read earlier would
	// undo the other write — a Cancel, in practice.
	t.Run("RenewLeaseVsApplyKeepsTheApply", func(t *testing.T) {
		repo := factory(t)
		for range 50 {
			now := time.Now()
			p := mkRunning(t, repo, uniqueStr("tok"), now.Add(time.Minute))
			upd, err := repo.GetProcess(ctx, p.ID)
			gt.NoError(t, err)
			upd.CancelRequested = true
			upd.CancelReason = "stop"
			var applyErr, renewErr error
			race(
				func() { applyErr = repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{upd}}) },
				func() { renewErr = repo.RenewLease(ctx, p.ID, p.LeaseToken, now.Add(time.Hour)) },
			)
			gt.NoError(t, applyErr) // a renewal never makes a commit conflict.
			gt.NoError(t, renewErr)
			final, err := repo.GetProcess(ctx, p.ID)
			gt.NoError(t, err)
			gt.Bool(t, final.CancelRequested).True()
			gt.Value(t, final.CancelReason).Equal("stop")
			gt.Value(t, final.Rev).Equal(p.Rev + 1)
		}
	})

	t.Run("DeepCopyProcess", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		p := mkProc(pid)
		p.Metadata = map[string]string{"tenant": "acme"}
		p.Output = []byte("orig")
		subj := agentkit.SubjectRef{Kind: "turn", ID: uniqueStr("s")}
		p.Subject = &subj
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{p}}))

		got, err := repo.GetProcess(ctx, pid)
		gt.NoError(t, err)
		got.Status = agentkit.ProcessFailed
		got.Metadata["tenant"] = "evil"
		got.Output[0] = 'X'
		got.Subject.ID = "mutated"

		again, err := repo.GetProcess(ctx, pid)
		gt.NoError(t, err)
		gt.Value(t, again.Status).Equal(agentkit.ProcessPending)
		gt.Value(t, again.Metadata["tenant"]).Equal("acme")
		gt.Value(t, string(again.Output)).Equal("orig")
		gt.Value(t, again.Subject.ID).Equal(subj.ID)
	})

	t.Run("DeepCopyAwaitAndEvent", func(t *testing.T) {
		repo := factory(t)
		pid := newPID()
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{Processes: []*agentkit.Process{mkProc(pid)}}))
		key := agentkit.AwaitKey(uniqueStr("await"))
		gt.NoError(t, repo.Apply(ctx, agentkit.ChangeSet{
			Awaits: []*agentkit.Await{{ProcessID: pid, Key: key, Kind: agentkit.AwaitQuestion, Status: agentkit.AwaitOpen, Response: []byte("orig"), CreatedAt: time.Now()}},
			Events: []*agentkit.Event{mkEvent(pid, agentkit.EventProcessCreated, "orig")},
		}))

		awaits, err := repo.ListAwaits(ctx, pid)
		gt.NoError(t, err)
		gt.Array(t, awaits).Length(1)
		awaits[0].Status = agentkit.AwaitExpired
		awaits[0].Response[0] = 'X'

		events, err := repo.ListEvents(ctx, pid, agentkit.EventQuery{})
		gt.NoError(t, err)
		gt.Array(t, events).Length(1)
		events[0].Payload[0] = 'X'

		a2, err := repo.ListAwaits(ctx, pid)
		gt.NoError(t, err)
		gt.Value(t, a2[0].Status).Equal(agentkit.AwaitOpen)
		gt.Value(t, string(a2[0].Response)).Equal("orig")
		e2, err := repo.ListEvents(ctx, pid, agentkit.EventQuery{})
		gt.NoError(t, err)
		gt.Value(t, string(e2[0].Payload)).Equal("orig")
	})
}
