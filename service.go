package groupferry

import (
	"errors"
	"fmt"
	"net/netip"
	"sync"
	"time"

	"groupferry/control"
	"groupferry/filters"
	"groupferry/forward"
	"groupferry/listeners"
	"groupferry/monitor"
	"groupferry/queries"
)

type Service struct {
	mu           sync.Mutex
	clock        queries.Clock
	Listeners    *listeners.Table
	Filters      *filters.Engine
	Queries      *queries.Scheduler
	Plans        *forward.PlanStore
	Forward      *forward.Engine
	Monitor      *monitor.Reconciler
	Ledger       *monitor.Ledger
	defaultLease time.Duration
	replay       *control.ReplayGuard
}

type ServiceConfig struct {
	Clock queries.Clock
	Query queries.Config
	Sink  forward.Sink
}

func New(config ServiceConfig) (*Service, error) {
	if config.Clock == nil {
		config.Clock = queries.RealClock{}
	}
	if config.Sink == nil {
		config.Sink = forward.NewMemorySink()
	}
	if config.Query.DefaultLease == 0 {
		config.Query = queries.DefaultConfig()
	}
	table := listeners.NewTable()
	scheduler, err := queries.NewScheduler(config.Clock, table, config.Query)
	if err != nil {
		return nil, err
	}
	plans := forward.NewPlanStore()
	engine, err := forward.NewEngine(plans, config.Sink, config.Clock.Now)
	if err != nil {
		return nil, err
	}
	replay, err := control.NewReplayGuard(64)
	if err != nil {
		return nil, err
	}
	service := &Service{clock: config.Clock, Listeners: table, Filters: filters.NewEngine(), Queries: scheduler, Plans: plans, Forward: engine, Monitor: monitor.New(config.Clock.Now), Ledger: monitor.NewLedger(4096), defaultLease: config.Query.DefaultLease, replay: replay}
	return service, nil
}

// ApplyControl stages the whole multi-record frame as one application
// transaction and commits it only when every record validates. Members, filter
// rules, last-member probes and the replay window therefore advance together:
// a record rejected later in the frame cannot leave earlier members or rules
// half-applied, and the sequence stays free so the corrected frame can be
// retried with the same sequence number. Replay duplicates short-circuit
// before any state is read for writes, so resubmitting a frame never creates a
// second leave probe set. Unknown v2 records remain untouched opaque bytes and
// are reported as warnings.
func (s *Service) ApplyControl(message control.Message) (control.Receipt, error) {
	message = control.Normalize(message)
	if err := control.Validate(message); err != nil {
		return control.Receipt{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	receipt := control.Receipt{Sequence: message.Header.Sequence, Generation: message.Header.Generation}
	switch s.replay.Decide(message.Header) {
	case control.ReplayDuplicate:
		receipt.Duplicate = true
		return receipt, nil
	case control.ReplayTooOld:
		return control.Receipt{}, control.ErrReplayTooOld
	case control.ReplayStaleGeneration:
		return control.Receipt{}, control.ErrReplayStaleGeneration
	}

	now := s.clock.Now()
	listenerTx := s.Listeners.Transaction(now)
	filterTx := s.Filters.Transaction()
	leavePlans := make([]queries.LastMemberPlan, 0)
	leaveKeys := make(map[listeners.Key]struct{})
	reservedProbes := 0

	for _, record := range message.Records {
		if record.OpaqueType != 0 {
			receipt.Warnings = append(receipt.Warnings, fmt.Sprintf("preserved unknown record type %d", record.OpaqueType))
			continue
		}
		key := listeners.Key{Interface: message.Header.Interface, Group: record.Group.Unmap(), Receiver: message.Header.Receiver}
		if message.Header.Version == control.Version1 {
			key.Receiver = "legacy:" + message.Header.Interface
		}
		generation := message.Header.Generation
		if generation == 0 {
			generation = 1
		}
		if record.Type == control.RecordLeave {
			member, exists := listenerTx.Get(key)
			if !exists {
				continue
			}
			// One leave per member per frame: the first leave already reserves
			// the query generation and probe window, so later leaves reference
			// the same plan instead of fencing it out at commit.
			if _, planned := leaveKeys[key]; !planned {
				plan, err := s.Queries.PlanLastMember(member, "explicit leave", reservedProbes)
				if err != nil {
					return control.Receipt{}, err
				}
				leavePlans = append(leavePlans, plan)
				leaveKeys[key] = struct{}{}
				reservedProbes += plan.ProbeCount + 1
				// Mirror the listener effect of the leave probe set: the
				// member's query generation and lease are advanced to the
				// probe window. Using the member's own sequence keeps the
				// upsert idempotent for repeated leaves on this key.
				if _, _, err := listenerTx.Apply(listeners.Upsert{
					Key: key, Generation: member.Generation, QueryGeneration: plan.Generation,
					Sequence: member.LastSequence, ExpiresAt: plan.ExpiryAt, At: now, Reason: member.Reason,
				}); err != nil {
					return control.Receipt{}, err
				}
			}
			receipt.Applied++
			continue
		}
		lease := record.Lease
		if lease <= 0 {
			lease = s.defaultLease
		}
		member, changed, err := listenerTx.Apply(listeners.Upsert{Key: key, Generation: generation, QueryGeneration: message.Header.Generation, Sequence: message.Header.Sequence, ExpiresAt: now.Add(lease), At: now, Reason: listeners.ReasonRefreshed})
		if err != nil {
			return control.Receipt{}, err
		}
		current, hasCurrent := filterTx.Rule(key)
		var currentPtr *filters.Rule
		if hasCurrent {
			currentPtr = &current
		}
		rule, err := filters.ApplyRecord(member, currentPtr, message.Header, record, now)
		if err != nil {
			return control.Receipt{}, err
		}
		if rule != nil {
			if _, err := filterTx.Set(member, *rule); err != nil {
				return control.Receipt{}, err
			}
		}
		if changed {
			receipt.Applied++
		} else {
			receipt.Duplicate = true
		}
	}

	// All records validated against staged state. Commit each component in
	// order; the scheduler is last because it only materializes query records
	// once membership and rules are already published, and the batch commit is
	// itself all-or-none so a frame cannot leave a partial probe set behind.
	listenerTx.Commit()
	filterTx.Commit()
	if _, err := s.Queries.CommitFrame(leavePlans); err != nil {
		return control.Receipt{}, err
	}
	// The replay window advances with the committed frame, so a failed frame
	// above never consumed its sequence and can be resubmitted unchanged.
	s.replay.Record(message.Header)
	return receipt, nil
}

func (s *Service) DecodeAndApply(frame []byte) (control.Receipt, error) {
	message, err := control.Decode(frame)
	if err != nil {
		return control.Receipt{}, err
	}
	return s.ApplyControl(message)
}

func (s *Service) PublishPlan(interfaceName string, group, source netip.Addr) (filters.Plan, error) {
	members := s.Listeners.Active(interfaceName, s.clock.Now())
	plan := s.Filters.BuildPlan(interfaceName, group, source, members, s.clock.Now())
	if err := s.Plans.Publish(plan); err != nil {
		return filters.Plan{}, err
	}
	return plan, nil
}

func (s *Service) Send(datagram forward.Datagram) (forward.Result, monitor.Report, error) {
	result, err := s.Forward.Forward(datagram)
	if err != nil {
		return result, monitor.Report{}, err
	}
	key := filters.PlanKey{Interface: datagram.Interface, Group: datagram.Group.Unmap(), Source: datagram.Source.Unmap()}
	plan, ok := s.Plans.Current(key)
	if !ok {
		return result, monitor.Report{}, errors.New("forwarded without observable plan")
	}
	report := s.Monitor.Reconcile(plan, datagram.ID, result.Receipts, s.Listeners.Active(datagram.Interface, s.clock.Now()))
	s.Ledger.Add(report)
	return result, report, nil
}

func (s *Service) RebuildPlans(sources []netip.Addr) ([]filters.Plan, error) {
	groups := make(map[string]struct {
		iface string
		group netip.Addr
	})
	for _, member := range s.Listeners.Active("", s.clock.Now()) {
		key := member.Key.Interface + "\x00" + member.Key.Group.String()
		groups[key] = struct {
			iface string
			group netip.Addr
		}{member.Key.Interface, member.Key.Group}
	}
	plans := make([]filters.Plan, 0, len(groups)*len(sources))
	for _, item := range groups {
		for _, source := range sources {
			plan, err := s.PublishPlan(item.iface, item.group, source)
			if err != nil {
				return nil, err
			}
			plans = append(plans, plan)
		}
	}
	return plans, nil
}
