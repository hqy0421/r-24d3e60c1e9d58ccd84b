package filters

import (
	"errors"
	"net/netip"
	"testing"
	"time"

	"groupferry/listeners"
)

func txKey(receiver string) listeners.Key {
	return listeners.Key{Interface: "lab0", Group: netip.MustParseAddr("239.2.2.2"), Receiver: receiver}
}

func TestFilterTransactionDiscardsStaleRules(t *testing.T) {
	engine := NewEngine()
	source := netip.MustParseAddr("192.0.2.1")
	key := txKey("r1")
	member := listeners.Member{Key: key, Generation: 1, QueryGeneration: 1}
	if _, err := engine.Set(member, Rule{Key: key, MemberGeneration: 1, QueryGeneration: 1, Sequence: 5, Mode: ModeInclude, Sources: []netip.Addr{source}}); err != nil {
		t.Fatal(err)
	}

	tx := engine.Transaction()
	// An older sequence on the same generation must be rejected against the
	// staged/live rule, leaving the live engine untouched.
	if _, err := tx.Set(member, Rule{Key: key, MemberGeneration: 1, QueryGeneration: 1, Sequence: 4, Mode: ModeExclude}); !errors.Is(err, ErrStaleRule) {
		t.Fatalf("stale rule accepted: %v", err)
	}
	if _, ok := engine.Rule(key); !ok {
		t.Fatal("live rule disturbed by failed transaction")
	} else if rule, _ := engine.Rule(key); rule.Sequence != 5 {
		t.Fatalf("live rule changed: %#v", rule)
	}
}

func TestFilterTransactionCommitsStagedRules(t *testing.T) {
	engine := NewEngine()
	now := time.Unix(100, 0).UTC()
	sourceA := netip.MustParseAddr("192.0.2.1")
	sourceB := netip.MustParseAddr("192.0.2.2")
	key1, key2 := txKey("r1"), txKey("r2")
	member1 := listeners.Member{Key: key1, Generation: 1, QueryGeneration: 1}
	member2 := listeners.Member{Key: key2, Generation: 1, QueryGeneration: 1}

	tx := engine.Transaction()
	if changed, err := tx.Set(member1, Rule{Key: key1, MemberGeneration: 1, QueryGeneration: 1, Sequence: 1, Mode: ModeInclude, Sources: []netip.Addr{sourceA}, ChangedAt: now}); err != nil || !changed {
		t.Fatalf("stage r1: %v %v", changed, err)
	}
	if changed, err := tx.Set(member2, Rule{Key: key2, MemberGeneration: 1, QueryGeneration: 1, Sequence: 1, Mode: ModeExclude, Sources: []netip.Addr{sourceB}, ChangedAt: now}); err != nil || !changed {
		t.Fatalf("stage r2: %v %v", changed, err)
	}
	// Re-staging an identical rule reports no change, matching Engine.Set.
	if changed, err := tx.Set(member1, Rule{Key: key1, MemberGeneration: 1, QueryGeneration: 1, Sequence: 1, Mode: ModeInclude, Sources: []netip.Addr{sourceA}, ChangedAt: now}); err != nil || changed {
		t.Fatalf("identical rule reported change: %v %v", changed, err)
	}
	// Nothing visible before commit.
	if len(engine.Rules()) != 0 {
		t.Fatal("staged rules visible before commit")
	}
	tx.Commit()
	rules := engine.Rules()
	if len(rules) != 2 {
		t.Fatalf("rules=%d", len(rules))
	}
	rule1, _ := engine.Rule(key1)
	if rule1.Mode != ModeInclude || len(rule1.Sources) != 1 || rule1.Sources[0] != sourceA {
		t.Fatalf("r1 rule wrong: %#v", rule1)
	}
	// Untouched live rules stay authoritative inside the next staging area.
	next := engine.Transaction()
	if rule, ok := next.Rule(key2); !ok || rule.Mode != ModeExclude {
		t.Fatalf("fallthrough read failed: %#v %v", rule, ok)
	}
}

func TestFilterTransactionRejectsGenerationMismatch(t *testing.T) {
	engine := NewEngine()
	key := txKey("r1")
	member := listeners.Member{Key: key, Generation: 2, QueryGeneration: 3}
	tx := engine.Transaction()
	if _, err := tx.Set(member, Rule{Key: key, MemberGeneration: 1, QueryGeneration: 3, Mode: ModeExclude}); !errors.Is(err, ErrMemberGeneration) {
		t.Fatalf("err=%v", err)
	}
}
