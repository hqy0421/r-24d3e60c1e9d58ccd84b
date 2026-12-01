package filters

import (
	"time"

	"groupferry/listeners"
)

// Transaction stages source-filter rules for one control frame against a copy
// of the engine's live rules. Staged Set calls run the same generation fencing
// and ordering validation as Engine.Set, but the live rules only change at
// Commit, once the whole frame has been accepted.
type Transaction struct {
	engine *Engine
	rules  map[listeners.Key]Rule
	keys   []listeners.Key
}

// Transaction opens a rule staging area. Reads fall through to the live engine
// until a key is staged, so rules untouched by the frame stay authoritative.
// The service serializes frames, so staging itself needs no lock; Commit takes
// the engine lock for the single swap.
func (e *Engine) Transaction() *Transaction {
	return &Transaction{engine: e, rules: make(map[listeners.Key]Rule), keys: make([]listeners.Key, 0)}
}

// Rule returns the staged rule when the key has been touched, otherwise the
// live engine's rule.
func (tx *Transaction) Rule(key listeners.Key) (Rule, bool) {
	if rule, ok := tx.rules[key]; ok {
		return CloneRule(rule), true
	}
	return tx.engine.Rule(key)
}

// Set validates and stages a rule. changed reports whether the rule differs
// from what the staged engine currently holds, mirroring Engine.Set.
func (tx *Transaction) Set(member listeners.Member, rule Rule) (bool, error) {
	if err := validateRuleAgainst(member, rule); err != nil {
		return false, err
	}
	rule.Sources = normalizeSources(rule.Sources)
	if rule.ChangedAt.IsZero() {
		rule.ChangedAt = time.Now().UTC()
	}
	previous, exists := tx.Rule(rule.Key)
	if exists {
		if rule.MemberGeneration < previous.MemberGeneration ||
			(rule.MemberGeneration == previous.MemberGeneration && rule.QueryGeneration < previous.QueryGeneration) ||
			(rule.MemberGeneration == previous.MemberGeneration && rule.QueryGeneration == previous.QueryGeneration && rule.Sequence < previous.Sequence) {
			return false, ErrStaleRule
		}
		if equalRule(previous, rule) {
			return false, nil
		}
	}
	if _, staged := tx.rules[rule.Key]; !staged {
		tx.keys = append(tx.keys, rule.Key)
	}
	tx.rules[rule.Key] = CloneRule(rule)
	return true, nil
}

// Commit installs every staged rule in one locked critical section. Rules
// untouched by the frame keep their live values. The swap is a pure map write
// and cannot fail.
func (tx *Transaction) Commit() {
	tx.engine.mu.Lock()
	defer tx.engine.mu.Unlock()
	for _, key := range tx.keys {
		tx.engine.rules[key] = CloneRule(tx.rules[key])
	}
}
