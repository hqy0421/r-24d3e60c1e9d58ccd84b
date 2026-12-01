package listeners

import (
	"sort"
	"time"
)

// Transaction stages listener changes for one multi-record control frame.
// Reads fall through to the live table when a key has not been touched, while
// Apply validates against the staged copy, so a record rejected later in the
// frame cannot leave earlier members half-applied. Nothing becomes visible to
// other readers until Commit swaps the staged members in as a single step.
type Transaction struct {
	table   *Table
	staged  map[Key]Member
	changed map[Key]struct{}
	at      time.Time
}

// Transaction opens a staging area over the table. Finish with Commit to
// publish, or simply drop the transaction to abort; staged copies are
// independent of the table and discarding costs nothing beyond garbage
// collection.
func (t *Table) Transaction(at time.Time) *Transaction {
	if at.IsZero() {
		at = time.Now().UTC()
	}
	return &Transaction{table: t, staged: make(map[Key]Member), changed: make(map[Key]struct{}), at: at}
}

// Get returns the member as it would be after every staged Apply, or the live
// member when the key has not been touched by this transaction.
func (tx *Transaction) Get(key Key) (Member, bool) {
	if member, ok := tx.staged[key]; ok {
		return cloneMember(member), true
	}
	return tx.table.Get(key)
}

// Apply mirrors Table.Apply validation against the staged state. It never
// mutates the live table, so a failed frame can be retried with the same
// sequence after the sender corrects it.
func (tx *Transaction) Apply(upsert Upsert) (Member, bool, error) {
	if err := validateKey(upsert.Key); err != nil {
		return Member{}, false, err
	}
	if upsert.At.IsZero() {
		upsert.At = tx.at
	}
	if upsert.Reason == "" {
		upsert.Reason = ReasonRefreshed
	}
	previous, exists := tx.Get(upsert.Key)
	if exists {
		if upsert.Generation < previous.Generation {
			return cloneMember(previous), false, ErrStaleGeneration
		}
		if upsert.Generation == previous.Generation && upsert.Sequence < previous.LastSequence {
			return cloneMember(previous), false, ErrStaleSequence
		}
		if upsert.QueryGeneration < previous.QueryGeneration {
			return cloneMember(previous), false, ErrStaleQuery
		}
		if upsert.Generation == previous.Generation &&
			upsert.Sequence == previous.LastSequence &&
			upsert.QueryGeneration == previous.QueryGeneration {
			return cloneMember(previous), false, nil
		}
	}
	member := Member{
		Key:             upsert.Key,
		Generation:      upsert.Generation,
		QueryGeneration: upsert.QueryGeneration,
		ExpiresAt:       upsert.ExpiresAt,
		LastSequence:    upsert.Sequence,
		LastChangedAt:   upsert.At,
		Reason:          upsert.Reason,
	}
	if !exists && member.Reason == ReasonRefreshed {
		member.Reason = ReasonJoined
	}
	tx.staged[upsert.Key] = member
	tx.changed[upsert.Key] = struct{}{}
	return cloneMember(member), true, nil
}

// Commit replaces the staged keys in one locked critical section and records
// one Change per touched key in frame order. It is intended to run after the
// whole frame has validated, so it does not return validation errors; callers
// that need to abort simply drop the transaction without calling Commit.
func (tx *Transaction) Commit() {
	tx.table.mu.Lock()
	// Emit the touched keys in the table's canonical key order so revision
	// history stays deterministic, independent of staging iteration order.
	keys := make([]Key, 0, len(tx.changed))
	for key := range tx.changed {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Interface != keys[j].Interface {
			return keys[i].Interface < keys[j].Interface
		}
		if cmp := keys[i].Group.Compare(keys[j].Group); cmp != 0 {
			return cmp < 0
		}
		return keys[i].Receiver < keys[j].Receiver
	})
	observerChanges := make([]Change, 0, len(keys))
	for _, key := range keys {
		next := tx.staged[key]
		beforePtr, existed := tx.table.members[key]
		var before *Member
		if existed {
			copy := cloneMember(beforePtr)
			before = &copy
		}
		tx.table.members[key] = next
		change := tx.table.appendChangeLocked(next.LastChangedAt, key, before, &next, next.Reason, next.LastSequence, next.Generation)
		observerChanges = append(observerChanges, change)
	}
	observers := tx.table.copyObserversLocked()
	tx.table.mu.Unlock()
	for _, change := range observerChanges {
		for _, observer := range observers {
			observer(cloneChange(change))
		}
	}
}
