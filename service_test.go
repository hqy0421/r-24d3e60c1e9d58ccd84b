package groupferry

import (
	"bytes"
	"errors"
	"net/netip"
	"testing"
	"time"

	"groupferry/control"
	"groupferry/forward"
	"groupferry/listeners"
	"groupferry/queries"
)

func TestSourceSpecificEndToEnd(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	clock := queries.NewManualClock(now)
	sink := forward.NewMemorySink()
	service, err := New(ServiceConfig{Clock: clock, Query: queries.DefaultConfig(), Sink: sink})
	if err != nil {
		t.Fatal(err)
	}
	group := netip.MustParseAddr("239.35.0.1")
	a := netip.MustParseAddr("192.0.2.1")
	b := netip.MustParseAddr("192.0.2.2")
	for _, item := range []struct {
		name   string
		source netip.Addr
	}{{"one", a}, {"two", b}} {
		_, err = service.ApplyControl(control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: item.name, Sequence: 1, Generation: 1, SentAt: now}, Records: []control.Record{{Type: control.RecordInclude, Group: group, Sources: []netip.Addr{item.source}, Lease: time.Minute}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	plan, err := service.PublishPlan("lab0", group, a)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Recipients) != 1 || plan.Recipients[0].Key.Receiver != "one" {
		t.Fatalf("plan=%#v", plan)
	}
	_, report, err := service.Send(forward.Datagram{ID: "d1", Interface: "lab0", Group: group, Source: a, Payload: []byte("hello")})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Gaps) != 0 || len(sink.Messages("one")) != 1 || len(sink.Messages("two")) != 0 {
		t.Fatalf("report=%#v", report)
	}
}

func TestMultiRecordValidationIsAtomic(t *testing.T) {
	service, _ := New(ServiceConfig{})
	group := netip.MustParseAddr("239.1.1.1")
	_, err := service.ApplyControl(control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: "r", Sequence: 1, Generation: 1}, Records: []control.Record{{Type: control.RecordJoin, Group: group}, {Type: control.RecordJoin, Group: netip.MustParseAddr("192.0.2.1")}}})
	if err == nil {
		t.Fatal("invalid transaction accepted")
	}
	if len(service.Listeners.Active("", time.Now())) != 0 {
		t.Fatal("partial record applied")
	}
}

func TestFailedFrameLeavesNoStateAndRetriesSameSequence(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	clock := queries.NewManualClock(now)
	service, err := New(ServiceConfig{Clock: clock, Query: queries.DefaultConfig()})
	if err != nil {
		t.Fatal(err)
	}
	group1 := netip.MustParseAddr("239.1.1.1")
	newGroup := netip.MustParseAddr("239.1.1.3")
	joinHeader := control.Header{Version: control.Version2, Interface: "lab0", Receiver: "r", Sequence: 1, Generation: 1, SentAt: now}
	if _, err := service.ApplyControl(control.Message{Header: joinHeader, Records: []control.Record{{Type: control.RecordJoin, Group: group1, Lease: time.Minute}}}); err != nil {
		t.Fatal(err)
	}
	// Model a receiver that answered a prior scheduler query: its member query
	// generation is now above what ordinary header-generation=1 frames carry,
	// while the replay window still accepts newer generation-1 sequences.
	memberKey := listeners.Key{Interface: "lab0", Group: group1, Receiver: "r"}
	member, _ := service.Listeners.Get(memberKey)
	if _, _, err := service.Listeners.Apply(listeners.Upsert{Key: memberKey, Generation: member.Generation, QueryGeneration: 2, Sequence: member.LastSequence, ExpiresAt: member.ExpiresAt, At: now, Reason: member.Reason}); err != nil {
		t.Fatal(err)
	}
	fenced, _ := service.Listeners.Get(memberKey)
	if fenced.QueryGeneration != 2 {
		t.Fatalf("test setup failed to raise query generation: %#v", fenced)
	}
	snapshot := service.Listeners.Active("", now)

	// Record 1 targets a fresh group and would commit alone; record 2 touches
	// the fenced member and must reject against the staged listener state.
	failing := control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: "r", Sequence: 2, Generation: 1, SentAt: now}, Records: []control.Record{
		{Type: control.RecordJoin, Group: newGroup, Lease: time.Minute},
		{Type: control.RecordJoin, Group: group1, Lease: time.Hour},
	}}
	if _, err := service.ApplyControl(failing); !errors.Is(err, listeners.ErrStaleQuery) {
		t.Fatalf("expected stale query generation, got %v", err)
	}
	if len(service.Listeners.Active("", now)) != len(snapshot) {
		t.Fatal("failed frame changed committed members")
	}
	if _, exists := service.Listeners.Get(listeners.Key{Interface: "lab0", Group: newGroup, Receiver: "r"}); exists {
		t.Fatal("first record of failed frame leaked into live members")
	}
	if len(service.Queries.Pending()) != 0 {
		t.Fatal("failed frame created query schedules")
	}

	// Sequence 2 was never consumed: once the sender catches up to the current
	// query generation, the corrected frame retries with that same sequence.
	retry := control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: "r", Sequence: 2, Generation: 2, SentAt: now}, Records: []control.Record{
		{Type: control.RecordJoin, Group: newGroup, Lease: time.Minute},
		{Type: control.RecordJoin, Group: group1, Lease: time.Hour},
	}}
	receipt, err := service.ApplyControl(retry)
	if err != nil {
		t.Fatalf("retry with same sequence failed: %v", err)
	}
	if receipt.Sequence != 2 || receipt.Duplicate {
		t.Fatalf("retry receipt wrong: %#v", receipt)
	}
	if _, exists := service.Listeners.Get(listeners.Key{Interface: "lab0", Group: newGroup, Receiver: "r"}); !exists {
		t.Fatal("retried frame did not apply its first record")
	}
	// Replaying the now-committed sequence must be reported duplicate and stay idle.
	dup, err := service.ApplyControl(retry)
	if err != nil || !dup.Duplicate {
		t.Fatalf("replay not recognized: %#v %v", dup, err)
	}
}

func TestFailedFrameWithLeaveSchedulesNoProbes(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	clock := queries.NewManualClock(now)
	config := queries.DefaultConfig()
	config.LastMemberInterval = time.Second
	config.LastMemberCount = 2
	service, err := New(ServiceConfig{Clock: clock, Query: config})
	if err != nil {
		t.Fatal(err)
	}
	group1 := netip.MustParseAddr("239.1.1.1")
	group2 := netip.MustParseAddr("239.1.1.2")
	joinHeader := control.Header{Version: control.Version2, Interface: "lab0", Receiver: "r", Sequence: 1, Generation: 1, SentAt: now}
	if _, err := service.ApplyControl(control.Message{Header: joinHeader, Records: []control.Record{
		{Type: control.RecordJoin, Group: group1, Lease: time.Minute},
		{Type: control.RecordJoin, Group: group2, Lease: time.Minute},
	}}); err != nil {
		t.Fatal(err)
	}
	// Raise group2's query fence above the header so the second record below
	// rejects while staging; the first record's leave must not schedule anything.
	memberKey := listeners.Key{Interface: "lab0", Group: group2, Receiver: "r"}
	member, _ := service.Listeners.Get(memberKey)
	if _, _, err := service.Listeners.Apply(listeners.Upsert{Key: memberKey, Generation: member.Generation, QueryGeneration: 2, Sequence: member.LastSequence, ExpiresAt: member.ExpiresAt, At: now, Reason: member.Reason}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.ApplyControl(control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: "r", Sequence: 2, Generation: 1, SentAt: now}, Records: []control.Record{
		{Type: control.RecordLeave, Group: group1},
		{Type: control.RecordJoin, Group: group2, Lease: time.Hour},
	}}); !errors.Is(err, listeners.ErrStaleQuery) {
		t.Fatalf("expected stale query, got %v", err)
	}
	if len(service.Queries.Pending()) != 0 {
		t.Fatal("failed frame scheduled leave probes")
	}
	// group1 member untouched: the staged leave extension never committed.
	g1, _ := service.Listeners.Get(listeners.Key{Interface: "lab0", Group: group1, Receiver: "r"})
	if !g1.ExpiresAt.Equal(now.Add(time.Minute)) {
		t.Fatalf("leave of failed frame changed the member lease: %#v", g1)
	}
}

func TestDuplicateLeaveDoesNotCreateSecondProbe(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	clock := queries.NewManualClock(now)
	config := queries.DefaultConfig()
	config.LastMemberInterval = time.Second
	config.LastMemberCount = 2
	service, err := New(ServiceConfig{Clock: clock, Query: config})
	if err != nil {
		t.Fatal(err)
	}
	group := netip.MustParseAddr("239.1.1.1")
	joinHeader := control.Header{Version: control.Version2, Interface: "lab0", Receiver: "r", Sequence: 1, Generation: 1, SentAt: now}
	leaveHeader := control.Header{Version: control.Version2, Interface: "lab0", Receiver: "r", Sequence: 2, Generation: 1, SentAt: now}
	leave := control.Message{Header: leaveHeader, Records: []control.Record{{Type: control.RecordLeave, Group: group}}}
	if _, err := service.ApplyControl(control.Message{Header: joinHeader, Records: []control.Record{{Type: control.RecordJoin, Group: group, Lease: time.Minute}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.ApplyControl(leave); err != nil {
		t.Fatal(err)
	}
	afterFirst := len(service.Queries.Pending())
	if afterFirst != config.LastMemberCount+1 {
		t.Fatalf("leave probes=%d", afterFirst)
	}
	// Resubmitting the identical frame hits the replay window before planning.
	dup, err := service.ApplyControl(leave)
	if err != nil || !dup.Duplicate {
		t.Fatalf("duplicate leave not recognized: %#v %v", dup, err)
	}
	if len(service.Queries.Pending()) != afterFirst {
		t.Fatal("duplicate leave scheduled a second probe set")
	}
}

func TestMultiLeaveFrameCommitsOneProbeSetPerMember(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	clock := queries.NewManualClock(now)
	config := queries.DefaultConfig()
	config.LastMemberInterval = time.Second
	config.LastMemberCount = 2
	service, err := New(ServiceConfig{Clock: clock, Query: config})
	if err != nil {
		t.Fatal(err)
	}
	groupA := netip.MustParseAddr("239.1.1.1")
	groupB := netip.MustParseAddr("239.1.1.2")
	if _, err := service.ApplyControl(control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: "r", Sequence: 1, Generation: 1, SentAt: now}, Records: []control.Record{
		{Type: control.RecordJoin, Group: groupA, Lease: time.Minute},
		{Type: control.RecordJoin, Group: groupB, Lease: time.Minute},
	}}); err != nil {
		t.Fatal(err)
	}
	// Two different groups leave in one frame; a repeated leave of groupA in
	// the same frame must still produce only one probe set for that member.
	frame := control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: "r", Sequence: 2, Generation: 1, SentAt: now}, Records: []control.Record{
		{Type: control.RecordLeave, Group: groupA},
		{Type: control.RecordLeave, Group: groupB},
		{Type: control.RecordLeave, Group: groupA},
	}}
	receipt, err := service.ApplyControl(frame)
	if err != nil {
		t.Fatal(err)
	}
	want := 2 * (config.LastMemberCount + 1)
	if got := len(service.Queries.Pending()); got != want {
		t.Fatalf("pending probes=%d want %d (receipt=%#v)", got, want, receipt)
	}
	for _, group := range []netip.Addr{groupA, groupB} {
		member, exists := service.Listeners.Get(listeners.Key{Interface: "lab0", Group: group, Receiver: "r"})
		if !exists || member.QueryGeneration != 1 {
			t.Fatalf("member %s not aligned to leave generation: %#v %v", group, member, exists)
		}
	}
}

func TestOpaqueRecordsStillForwardWithAtomicCommit(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	clock := queries.NewManualClock(now)
	service, err := New(ServiceConfig{Clock: clock, Query: queries.DefaultConfig()})
	if err != nil {
		t.Fatal(err)
	}
	group := netip.MustParseAddr("239.1.1.1")
	message := control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: "r", Sequence: 1, Generation: 1, SentAt: now}, Records: []control.Record{
		{Type: control.RecordJoin, Group: group, Lease: time.Minute},
		{OpaqueType: 99, Opaque: []byte{0xde, 0xad, 0xbe, 0xef}},
	}}
	frame, err := control.Encode(message)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := service.DecodeAndApply(frame)
	if err != nil {
		t.Fatal(err)
	}
	if len(receipt.Warnings) != 1 || receipt.Warnings[0] != "preserved unknown record type 99" {
		t.Fatalf("warnings=%#v", receipt.Warnings)
	}
	if _, exists := service.Listeners.Get(listeners.Key{Interface: "lab0", Group: group, Receiver: "r"}); !exists {
		t.Fatal("known record alongside opaque record did not commit")
	}
	// The wire bytes remain a faithful round trip of the unknown record.
	decoded, err := control.Decode(frame)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Records[1].OpaqueType != 99 || !bytes.Equal(decoded.Records[1].Opaque, []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("opaque record not preserved: %#v", decoded.Records[1])
	}
}

func TestMidFrameStaleSequenceRollsBackAndFreesSequence(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	clock := queries.NewManualClock(now)
	service, err := New(ServiceConfig{Clock: clock, Query: queries.DefaultConfig()})
	if err != nil {
		t.Fatal(err)
	}
	group := netip.MustParseAddr("239.1.1.1")
	source := netip.MustParseAddr("192.0.2.1")
	// Seed a member at sequence 5 so a frame carrying sequence 4 is rejected by
	// the listener fence while its later record is being staged.
	if _, err := service.ApplyControl(control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: "r", Sequence: 5, Generation: 1, SentAt: now}, Records: []control.Record{{Type: control.RecordInclude, Group: group, Sources: []netip.Addr{source}, Lease: time.Minute}}}); err != nil {
		t.Fatal(err)
	}
	stale := control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: "r", Sequence: 4, Generation: 1, SentAt: now}, Records: []control.Record{
		{Type: control.RecordJoin, Group: netip.MustParseAddr("239.4.4.4"), Lease: time.Minute},
		{Type: control.RecordAllowSources, Group: group, Sources: []netip.Addr{netip.MustParseAddr("192.0.2.9")}},
	}}
	if _, err := service.ApplyControl(stale); !errors.Is(err, listeners.ErrStaleSequence) {
		t.Fatalf("expected stale sequence, got %v", err)
	}
	if _, exists := service.Listeners.Get(listeners.Key{Interface: "lab0", Group: netip.MustParseAddr("239.4.4.4"), Receiver: "r"}); exists {
		t.Fatal("first record of the stale frame leaked into live members")
	}
	if rule, ok := service.Filters.Rule(listeners.Key{Interface: "lab0", Group: group, Receiver: "r"}); !ok || rule.Sequence != 5 {
		t.Fatalf("filter rule disturbed: %#v %v", rule, ok)
	}
	// Sequence 4 was never recorded; once the sender catches up it is reusable.
	if _, err := service.ApplyControl(control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: "r", Sequence: 6, Generation: 1, SentAt: now}, Records: []control.Record{{Type: control.RecordJoin, Group: netip.MustParseAddr("239.5.5.5"), Lease: time.Minute}}}); err != nil {
		t.Fatalf("follow-up frame rejected: %v", err)
	}
}
