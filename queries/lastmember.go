package queries

import (
	"errors"
	"time"

	"groupferry/listeners"
)

// ErrStalePlan indicates a staged last-member plan can no longer be installed
// because another last-member cycle advanced the member's query generation
// while the frame was still being validated.
var ErrStalePlan = errors.New("staged last-member plan is stale")

// LastMemberPlan is the immutable output of planning a leave without touching
// scheduler state. It carries everything CommitLastMember needs, so query
// scheduling is created only when the surrounding control frame commits.
type LastMemberPlan struct {
	Key            listeners.Key
	MemberFence    uint64
	MemberSequence uint64
	MemberReason   listeners.ChangeReason
	Generation     uint64
	Now            time.Time
	ExpiryAt       time.Time
	ProbeCount     int
	Cause          string
}

// PlanLastMember computes the probes and membership expiry that an explicit
// leave would install. It is side-effect free: the scheduler generations and
// queue are unchanged, so a frame that fails a later record leaves no query
// state behind. reserved counts probes already staged by the same frame so the
// outstanding-limit check reflects the full transaction.
func (s *Scheduler) PlanLastMember(member listeners.Member, cause string, reserved int) (LastMemberPlan, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	added := s.config.LastMemberCount + 1
	if len(s.byID)+reserved+added > s.config.MaxOutstanding {
		return LastMemberPlan{}, errors.New("query outstanding limit exceeded")
	}
	scope := memberScope(member.Key)
	generation := s.generations[scope] + 1
	now := s.clock.Now()
	expiryAt := now.Add(time.Duration(s.config.LastMemberCount) * s.config.LastMemberInterval)
	return LastMemberPlan{
		Key:            member.Key,
		MemberFence:    member.Generation,
		MemberSequence: member.LastSequence,
		MemberReason:   member.Reason,
		Generation:     generation,
		Now:            now,
		ExpiryAt:       expiryAt,
		ProbeCount:     s.config.LastMemberCount,
		Cause:          cause,
	}, nil
}

// CommitLastMember installs the probes and expiry item planned earlier into the
// scheduler queue only. The matching member upsert is owned by the surrounding
// listener transaction, so this method deliberately does not touch the listener
// table: committing a control frame applies membership and scheduling together
// without either side double-applying. The expected generation fence proves no
// concurrent last-member cycle happened in between; duplicate commits of the
// same plan therefore cannot create a second leave probe set.
func (s *Scheduler) CommitLastMember(plan LastMemberPlan) ([]Query, error) {
	all, err := s.CommitFrame([]LastMemberPlan{plan})
	if err != nil {
		return nil, err
	}
	return all[0], nil
}

// CommitFrame installs every plan staged by one control frame atomically. All
// generation fences and the outstanding-limit check pass before any queue
// mutation, and the per-frame reservation from PlanLastMember is revalidated,
// so a frame either materializes all of its leave probes or none of them.
func (s *Scheduler) CommitFrame(plans []LastMemberPlan) ([][]Query, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	added := 0
	for _, plan := range plans {
		added += plan.ProbeCount + 1
	}
	if len(s.byID)+added > s.config.MaxOutstanding {
		return nil, errors.New("query outstanding limit exceeded")
	}
	for _, plan := range plans {
		if s.generations[memberScope(plan.Key)] >= plan.Generation {
			return nil, ErrStalePlan
		}
	}
	// Snapshot the generation each scope held before the frame so a rollback
	// undoes not just the queued items but any counter already advanced.
	previousGenerations := make(map[string]uint64, len(plans))
	for _, plan := range plans {
		scope := memberScope(plan.Key)
		if _, seen := previousGenerations[scope]; !seen {
			previousGenerations[scope] = s.generations[scope]
		}
	}
	created := make([][]Query, len(plans))
	rollback := func(err error) ([][]Query, error) {
		for _, queries := range created {
			for _, query := range queries {
				if entry, ok := s.byID[query.ID]; ok {
					delete(s.byID, query.ID)
					entry.cancelled = true
				}
			}
		}
		for scope, generation := range previousGenerations {
			s.generations[scope] = generation
		}
		return nil, err
	}
	for index, plan := range plans {
		s.generations[memberScope(plan.Key)] = plan.Generation
		queries := make([]Query, 0, plan.ProbeCount)
		for attempt := 1; attempt <= plan.ProbeCount; attempt++ {
			query, err := s.scheduleLocked(Query{
				Kind: KindLastMember, Interface: plan.Key.Interface, Group: plan.Key.Group,
				Receiver: plan.Key.Receiver, Generation: plan.Generation, Attempt: attempt,
				DueAt:    plan.Now.Add(time.Duration(attempt-1) * s.config.LastMemberInterval),
				Deadline: plan.ExpiryAt,
				Cause:    plan.Cause, MemberFence: plan.MemberFence,
			})
			if err != nil {
				return rollback(err)
			}
			queries = append(queries, query)
		}
		if _, err := s.scheduleLocked(Query{
			Kind: kindExpiry, Interface: plan.Key.Interface, Group: plan.Key.Group,
			Receiver: plan.Key.Receiver, Generation: plan.Generation, Attempt: plan.ProbeCount + 1,
			DueAt:    plan.ExpiryAt,
			Deadline: plan.ExpiryAt,
			Cause:    plan.Cause, MemberFence: plan.MemberFence,
		}); err != nil {
			return rollback(err)
		}
		created[index] = queries
	}
	return created, nil
}
