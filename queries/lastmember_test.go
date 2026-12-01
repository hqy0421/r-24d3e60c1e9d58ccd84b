package queries

import (
	"errors"
	"net/netip"
	"testing"
	"time"

	"groupferry/listeners"
)

func lastMemberKey() listeners.Key {
	return listeners.Key{Interface: "lab0", Group: netip.MustParseAddr("239.1.1.1"), Receiver: "r"}
}

func TestPlanLastMemberHasNoSideEffects(t *testing.T) {
	clock := NewManualClock(time.Unix(100, 0))
	table := listeners.NewTable()
	config := DefaultConfig()
	config.LastMemberInterval = time.Second
	config.LastMemberCount = 2
	scheduler, err := NewScheduler(clock, table, config)
	if err != nil {
		t.Fatal(err)
	}
	key := lastMemberKey()
	member, _, _ := table.Apply(listeners.Upsert{Key: key, Generation: 1, Sequence: 1, ExpiresAt: clock.Now().Add(time.Minute), At: clock.Now()})

	beforePending := len(scheduler.Pending())
	beforeGeneration := scheduler.Generation(key.Interface, key.Group)
	plan, err := scheduler.PlanLastMember(member, "leave", 0)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Generation == 0 || !plan.ExpiryAt.Equal(clock.Now().Add(2*time.Second)) {
		t.Fatalf("plan=%#v", plan)
	}
	if len(scheduler.Pending()) != beforePending {
		t.Fatal("planning created query records")
	}
	if scheduler.Generation(key.Interface, key.Group) != beforeGeneration {
		t.Fatal("planning advanced scheduler generation")
	}
	if _, ok := table.Get(key); !ok {
		t.Fatal("planning changed the member table")
	}

	queries, err := scheduler.CommitLastMember(plan)
	if err != nil {
		t.Fatal(err)
	}
	if len(queries) != 2 || len(scheduler.Pending()) != 3 {
		t.Fatalf("commit did not install probes plus expiry: queries=%d pending=%d", len(queries), len(scheduler.Pending()))
	}
	// Commit only schedules queries; the member table is advanced by callers
	// (BeginLastMember or a listener transaction) once the frame is accepted.
	if updated, ok := table.Get(key); !ok || updated.QueryGeneration != 0 {
		t.Fatalf("commit unexpectedly changed member: %#v %v", updated, ok)
	}
}

func TestCommitLastMemberRejectsDuplicatePlan(t *testing.T) {
	clock := NewManualClock(time.Unix(100, 0))
	table := listeners.NewTable()
	config := DefaultConfig()
	config.LastMemberInterval = time.Second
	config.LastMemberCount = 2
	scheduler, err := NewScheduler(clock, table, config)
	if err != nil {
		t.Fatal(err)
	}
	key := lastMemberKey()
	member, _, _ := table.Apply(listeners.Upsert{Key: key, Generation: 1, Sequence: 1, ExpiresAt: clock.Now().Add(time.Minute), At: clock.Now()})
	plan, err := scheduler.PlanLastMember(member, "leave", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := scheduler.CommitLastMember(plan); err != nil {
		t.Fatal(err)
	}
	pendingAfterFirst := len(scheduler.Pending())
	if _, err := scheduler.CommitLastMember(plan); !errors.Is(err, ErrStalePlan) {
		t.Fatalf("duplicate plan committed: %v", err)
	}
	if len(scheduler.Pending()) != pendingAfterFirst {
		t.Fatal("duplicate commit created a second leave probe set")
	}
}

func TestPlanLastMemberReservesFrameCapacity(t *testing.T) {
	clock := NewManualClock(time.Unix(100, 0))
	table := listeners.NewTable()
	config := DefaultConfig()
	config.MaxOutstanding = 3 // one frame of 2 probes + 1 expiry fills the queue.
	scheduler, err := NewScheduler(clock, table, config)
	if err != nil {
		t.Fatal(err)
	}
	key := lastMemberKey()
	member, _, _ := table.Apply(listeners.Upsert{Key: key, Generation: 1, Sequence: 1, ExpiresAt: clock.Now().Add(time.Minute), At: clock.Now()})
	plan, err := scheduler.PlanLastMember(member, "leave", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := scheduler.PlanLastMember(member, "second leave", plan.ProbeCount+1); err == nil {
		t.Fatal("outstanding limit ignored staged reservations")
	}
}

func TestCommitFrameInstallsEveryPlanAtomically(t *testing.T) {
	clock := NewManualClock(time.Unix(100, 0))
	table := listeners.NewTable()
	config := DefaultConfig()
	config.LastMemberInterval = time.Second
	config.LastMemberCount = 2
	scheduler, err := NewScheduler(clock, table, config)
	if err != nil {
		t.Fatal(err)
	}
	keyA := lastMemberKey()
	keyB := listeners.Key{Interface: "lab0", Group: netip.MustParseAddr("239.1.1.2"), Receiver: "r"}
	memberA, _, _ := table.Apply(listeners.Upsert{Key: keyA, Generation: 1, Sequence: 1, ExpiresAt: clock.Now().Add(time.Minute), At: clock.Now()})
	memberB, _, _ := table.Apply(listeners.Upsert{Key: keyB, Generation: 1, Sequence: 1, ExpiresAt: clock.Now().Add(time.Minute), At: clock.Now()})
	planA, err := scheduler.PlanLastMember(memberA, "leave a", 0)
	if err != nil {
		t.Fatal(err)
	}
	planB, err := scheduler.PlanLastMember(memberB, "leave b", planA.ProbeCount+1)
	if err != nil {
		t.Fatal(err)
	}
	created, err := scheduler.CommitFrame([]LastMemberPlan{planA, planB})
	if err != nil {
		t.Fatal(err)
	}
	if len(created) != 2 || len(scheduler.Pending()) != 2*(config.LastMemberCount+1) {
		t.Fatalf("frame did not install both probe sets: %d pending=%d", len(created), len(scheduler.Pending()))
	}
	// A second commit of the same plans is fenced as a whole and installs
	// nothing extra, so a duplicate leave cannot create a second probe set.
	before := len(scheduler.Pending())
	if _, err := scheduler.CommitFrame([]LastMemberPlan{planA, planB}); !errors.Is(err, ErrStalePlan) {
		t.Fatalf("duplicate frame not fenced: %v", err)
	}
	if len(scheduler.Pending()) != before {
		t.Fatal("rejected frame mutated the queue")
	}
}

func TestCommitFrameRejectsWhenCapacityIsExceeded(t *testing.T) {
	clock := NewManualClock(time.Unix(100, 0))
	table := listeners.NewTable()
	config := DefaultConfig()
	config.LastMemberCount = 1
	config.LastMemberInterval = time.Second
	config.MaxOutstanding = 4
	scheduler, err := NewScheduler(clock, table, config)
	if err != nil {
		t.Fatal(err)
	}
	keyA := lastMemberKey()
	keyB := listeners.Key{Interface: "lab0", Group: netip.MustParseAddr("239.1.1.2"), Receiver: "r"}
	memberA, _, _ := table.Apply(listeners.Upsert{Key: keyA, Generation: 1, Sequence: 1, ExpiresAt: clock.Now().Add(time.Minute), At: clock.Now()})
	memberB, _, _ := table.Apply(listeners.Upsert{Key: keyB, Generation: 1, Sequence: 1, ExpiresAt: clock.Now().Add(time.Minute), At: clock.Now()})
	// Each plan needs 2 queue slots (1 probe + 1 expiry); both plan while the
	// frame reservation keeps the total at the limit of 4.
	planA, err := scheduler.PlanLastMember(memberA, "leave a", 0)
	if err != nil {
		t.Fatal(err)
	}
	planB, err := scheduler.PlanLastMember(memberB, "leave b", 2)
	if err != nil {
		t.Fatal(err)
	}
	// An unrelated query occupies a slot before commit, so the frame now needs 4
	// slots with only 3 free. CommitFrame must reject without partial inserts.
	if _, err := scheduler.BeginGeneral("other-if", time.Second, "intervening"); err != nil {
		t.Fatal(err)
	}
	if _, err := scheduler.CommitFrame([]LastMemberPlan{planA, planB}); err == nil {
		t.Fatal("frame exceeding capacity was committed")
	}
	if pending := scheduler.Pending(); len(pending) != 1 {
		t.Fatalf("rejected frame left partial queries: %d", len(pending))
	}
}
