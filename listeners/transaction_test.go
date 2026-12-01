package listeners

import (
	"errors"
	"testing"
	"time"
)

func TestTransactionDiscardsRejectedFrame(t *testing.T) {
	table := NewTable()
	now := time.Unix(100, 0).UTC()
	key1 := testKey("r1")
	key2 := testKey("r2")

	tx := table.Transaction(now)
	if _, _, err := tx.Apply(Upsert{Key: key1, Generation: 1, Sequence: 1, ExpiresAt: now.Add(time.Minute), At: now}); err != nil {
		t.Fatal(err)
	}
	// A stale record later in the same frame must reject against staged state.
	if _, _, err := tx.Apply(Upsert{Key: key2, Generation: 2, Sequence: 5, ExpiresAt: now.Add(time.Minute), At: now}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx.Apply(Upsert{Key: key2, Generation: 1, Sequence: 6, ExpiresAt: now.Add(time.Hour), At: now}); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("stale record accepted: %v", err)
	}
	// The transaction was never committed: the live table stays empty.
	if _, exists := table.Get(key1); exists {
		t.Fatal("staged member leaked into live table")
	}
	if len(table.Active("", now)) != 0 {
		t.Fatal("discarded frame left partial members")
	}
	if table.View(0).Revision != 0 {
		t.Fatal("discarded frame advanced the revision")
	}
}

func TestTransactionCommitIsAtomicAndRetryable(t *testing.T) {
	table := NewTable()
	now := time.Unix(100, 0).UTC()
	key1 := testKey("r1")
	key2 := testKey("r2")

	tx := table.Transaction(now)
	if _, _, err := tx.Apply(Upsert{Key: key1, Generation: 1, Sequence: 1, ExpiresAt: now.Add(time.Minute), At: now}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx.Apply(Upsert{Key: key2, Generation: 1, Sequence: 1, ExpiresAt: now.Add(time.Minute), At: now}); err != nil {
		t.Fatal(err)
	}
	// Reads inside the transaction see staged state; the live table does not.
	if _, ok := tx.Get(key1); !ok {
		t.Fatal("staged member unreadable inside transaction")
	}
	if _, ok := table.Get(key1); ok {
		t.Fatal("member visible before commit")
	}
	tx.Commit()
	if len(table.Active("", now)) != 2 {
		t.Fatal("commit did not install both members")
	}
	if view := table.View(0); view.Revision != 2 || len(view.Changes) != 2 {
		t.Fatalf("revision history=%#v", view)
	}

	// A second failed transaction must not disturb the committed members, and
	// the same sequence can be retried successfully afterwards. First raise
	// key2's query generation so an older query fence rejects inside staging.
	if _, _, err := table.Apply(Upsert{Key: key2, Generation: 1, Sequence: 2, QueryGeneration: 2, ExpiresAt: now.Add(2 * time.Minute), At: now.Add(time.Second)}); err != nil {
		t.Fatal(err)
	}
	failed := table.Transaction(now.Add(time.Second))
	if _, _, err := failed.Apply(Upsert{Key: key1, Generation: 1, Sequence: 9, QueryGeneration: 1, ExpiresAt: now.Add(2 * time.Minute), At: now.Add(time.Second)}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := failed.Apply(Upsert{Key: key2, Generation: 1, Sequence: 9, QueryGeneration: 1, ExpiresAt: now.Add(2 * time.Minute), At: now.Add(time.Second)}); !errors.Is(err, ErrStaleQuery) {
		t.Fatalf("expected stale query, got %v", err)
	}
	before, _ := table.Get(key1)
	if !before.ExpiresAt.Equal(now.Add(time.Minute)) {
		t.Fatal("failed transaction changed committed state")
	}

	retried := table.Transaction(now.Add(2 * time.Second))
	if _, _, err := retried.Apply(Upsert{Key: key1, Generation: 1, Sequence: 9, QueryGeneration: 1, ExpiresAt: now.Add(3 * time.Minute), At: now.Add(2 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	retried.Commit()
	after, _ := table.Get(key1)
	if !after.ExpiresAt.Equal(now.Add(3*time.Minute)) || after.LastSequence != 9 {
		t.Fatalf("retry did not apply: %#v", after)
	}
}

func TestTransactionNotifiesObserversOnCommit(t *testing.T) {
	table := NewTable()
	now := time.Unix(100, 0).UTC()
	notified := make(chan Change, 4)
	unsubscribe := table.Subscribe(func(change Change) { notified <- change })
	defer unsubscribe()

	tx := table.Transaction(now)
	if _, _, err := tx.Apply(Upsert{Key: testKey("r1"), Generation: 1, Sequence: 1, ExpiresAt: now.Add(time.Minute), At: now}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-notified:
		t.Fatal("observer fired before commit")
	default:
	}
	tx.Commit()
	select {
	case change := <-notified:
		if change.Reason != ReasonJoined {
			t.Fatalf("reason=%s", change.Reason)
		}
	default:
		t.Fatal("commit did not notify observer")
	}
}

func TestTransactionFallsThroughToLiveMembers(t *testing.T) {
	table := NewTable()
	now := time.Unix(100, 0).UTC()
	key := testKey("r1")
	if _, _, err := table.Apply(Upsert{Key: key, Generation: 3, QueryGeneration: 2, Sequence: 4, ExpiresAt: now.Add(time.Minute), At: now}); err != nil {
		t.Fatal(err)
	}
	tx := table.Transaction(now)
	member, ok := tx.Get(key)
	if !ok || member.Generation != 3 {
		t.Fatalf("staged read did not fall through to live member: %#v %v", member, ok)
	}
	// Stale fencing still applies when the previous state lives in the table.
	if _, _, err := tx.Apply(Upsert{Key: key, Generation: 2, Sequence: 5, QueryGeneration: 2, ExpiresAt: now.Add(time.Hour), At: now}); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("err=%v", err)
	}
}
