package apiserver

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/authz"
	"github.com/YukinaMochizuki/tower/internal/controller"
	"github.com/YukinaMochizuki/tower/internal/guest/guestbin"
	"github.com/YukinaMochizuki/tower/internal/provider"
)

// TestTheBoostQueueTakesWorkstreamsInTurn: first come first served within
// a workstream, workstreams in turn, the one admitted last going last;
// a ticket not asked about for five minutes is dropped.
func TestTheBoostQueueTakesWorkstreamsInTurn(t *testing.T) {
	t0 := time.Date(2026, 10, 29, 0, 0, 0, 0, time.UTC)
	tk := func(id, ws string, at int) *boostTicket {
		return &boostTicket{id: id, workstream: ws, box: controller.Key{Project: "p", Name: id}, arrived: t0.Add(time.Duration(at) * time.Second), seen: t0.Add(time.Duration(at) * time.Second)}
	}
	q := &targetBoosts{tickets: map[string]*boostTicket{}}
	for _, x := range []*boostTicket{tk("a1", "ws1", 1), tk("a2", "ws1", 2), tk("a3", "ws1", 3), tk("b1", "ws2", 4), tk("c1", "ws3", 5)} {
		q.tickets[x.id] = x
	}
	ids := func() (out []string) {
		for _, x := range q.order() {
			out = append(out, x.id)
		}
		return out
	}
	for _, tc := range []struct {
		last string
		want []string
	}{
		{"", []string{"a1", "b1", "c1", "a2", "a3"}},
		{"ws1", []string{"b1", "c1", "a1", "a2", "a3"}},
		{"ws2", []string{"a1", "c1", "b1", "a2", "a3"}},
	} {
		q.last = tc.last
		if got := ids(); !equal(got, tc.want) {
			t.Errorf("last admitted %q: order %v, want %v", tc.last, got, tc.want)
		}
	}
	q.tickets["a1"].admitted, q.last = true, "ws1"
	if got := ids(); !equal(got, []string{"b1", "c1", "a2", "a3"}) {
		t.Errorf("with a1 admitted: %v", got)
	}
	q.tickets["b1"].seen = t0.Add(10 * time.Minute)
	q.prune(t0.Add(5*time.Minute + 30*time.Second))
	if got := ids(); !equal(got, []string{"b1"}) {
		t.Errorf("after five minutes unasked, the queue holds %v, want b1 alone", got)
	}
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestQueuedCountsStartsWaitingForRoom: a target's queued starts are its
// tickets not yet admitted whose box has no boost; one admitted, or one
// waiting for its box's own boost to go, is not queued, and another
// target's are not counted.
func TestQueuedCountsStartsWaitingForRoom(t *testing.T) {
	key := func(name string) controller.Key { return controller.Key{Project: "p", Name: name} }
	boost := func(name string) *envv1alpha1.Boost {
		return &envv1alpha1.Boost{Metadata: &metav1.ObjectMeta{Project: "p", Name: name}}
	}
	q := &boostQueues{}
	t1 := q.of("t1")
	t1.tickets["waits"] = &boostTicket{id: "waits", box: key("a")}
	t1.tickets["admitted"] = &boostTicket{id: "admitted", box: key("b"), admitted: true}
	t1.tickets["its-boost-goes"] = &boostTicket{id: "its-boost-goes", box: key("c")}
	q.of("t2").tickets["elsewhere"] = &boostTicket{id: "elsewhere", box: key("d")}

	if got := q.queued("t1", []*envv1alpha1.Boost{boost("b"), boost("c")}); got != 1 {
		t.Errorf("queued on t1 = %d, want 1: only the start whose box has no boost and is not admitted", got)
	}
	if got := q.queued("t1", []*envv1alpha1.Boost{boost("b")}); got != 2 {
		t.Errorf("queued on t1 once c's boost is gone = %d, want 2", got)
	}
	if got := q.queued("none", nil); got != 0 {
		t.Errorf("queued on a target with no queue = %d, want 0", got)
	}
}

// TestBoostSizes: a size is held to the max, then its vCPUs moved into
// hangar's shapes; the room a target has lets one boost in whatever the
// budget, and a Plan's quota left caps it.
func TestBoostSizes(t *testing.T) {
	const gi = 1 << 30
	most := boostSize{milliCPU: 8000, memory: 16 * gi}
	for _, tc := range []struct{ in, want boostSize }{
		{boostSize{8000, 8 * gi}, boostSize{8000, 8 * gi}},
		{boostSize{32000, 64 * gi}, boostSize{8000, 16 * gi}},
		{boostSize{8000, 2 * gi}, boostSize{4000, 2 * gi}},       // at most 4 vCPU for 2Gi
		{boostSize{1000, 16 * gi}, boostSize{2000, 16 * gi}},     // at least 2 vCPU for 16Gi
		{boostSize{2000, 512 << 20}, boostSize{1000, 512 << 20}}, // one vCPU always
	} {
		got := tc.in.shaped(most)
		if got != tc.want || got.shapeError() != nil {
			t.Errorf("%v shaped is %v (%v), want %v", tc.in, got, got.shapeError(), tc.want)
		}
	}
	r := boostRoom{budget: boostSize{4000, 4 * gi}}
	big := boostSize{8000, 8 * gi}
	if !r.fits(dedicated(big)) {
		t.Error("a target holding no boost refused one past its budget")
	}
	r.take(dedicated(big))
	if r.fits(dedicated(boostSize{1000, gi})) {
		t.Error("a target over its budget took another boost")
	}
	r = boostRoom{budget: boostSize{16000, 16 * gi}, quota: boostSize{0, 4 * gi}, hasMemory: true}
	if r.fits(dedicated(big)) || !r.fits(dedicated(boostSize{2000, 4 * gi})) {
		t.Error("the Plan's memory left does not cap a boost")
	}
}

// TestTheRoomOfATarget: a boost holds budget unless FAILED; it counts
// against the Plan's quota left until its instance runs, which the
// target's report counts from then on; and with no boost held, the
// quota left is the report's plus what its running boosts hold.
func TestTheRoomOfATarget(t *testing.T) {
	const gi = 1 << 30
	tg := &targetsv1alpha1.Target{
		Spec: &targetsv1alpha1.TargetSpec{Settings: &targetsv1alpha1.TargetSettings{
			BoostBudget: &targetsv1alpha1.BoostSize{Cpu: "32", Memory: "32Gi"},
		}},
		Status: &targetsv1alpha1.TargetStatus{Capacity: &targetsv1alpha1.Capacity{MemoryFree: "20Gi", CpuFree: "20"}},
	}
	boost := func(uid string, phase envv1alpha1.BoostPhase) *envv1alpha1.Boost {
		return &envv1alpha1.Boost{
			Metadata: &metav1.ObjectMeta{Uid: uid},
			Spec:     &envv1alpha1.BoostSpec{Resources: &envv1alpha1.Resources{Cpu: "4", Memory: "4Gi"}},
			Status:   &envv1alpha1.BoostStatus{Phase: phase},
		}
	}
	v := boostsNow{
		boosts: []*envv1alpha1.Boost{
			boost("running", envv1alpha1.BoostPhase_BOOST_PHASE_READY),
			boost("starting", envv1alpha1.BoostPhase_BOOST_PHASE_STARTING),
			boost("failed", envv1alpha1.BoostPhase_BOOST_PHASE_FAILED),
		},
		counted: map[string]bool{"running": true, "failed": true},
	}
	r := roomOf(tg, v)
	if r.held != (boostSize{8000, 8 * gi}) {
		t.Errorf("held %v, want the running and starting boosts, 8 vCPU and 8Gi", r.held)
	}
	if !r.hasCPU || !r.hasMemory || r.quota != (boostSize{16000, 16 * gi}) {
		t.Errorf("quota left %v, want the report's less the starting boost, 16 vCPU and 16Gi", r.quota)
	}
	if !r.fits(dedicated(boostSize{16000, 16 * gi})) || r.fits(dedicated(boostSize{16000, 17 * gi})) {
		t.Error("the quota left does not bound a boost")
	}
	e := emptyRoomOf(tg, v)
	if e.held != (boostSize{}) || e.quota != (boostSize{28000, 28 * gi}) {
		t.Errorf("with no boost held: %v held, %v left; want none, and the report's plus the counted boosts, 28 vCPU and 28Gi", e.held, e.quota)
	}
	// One the report may count, made though not booted, is added back
	// too, up to the Plan's whole.
	v.mayCount = map[string]bool{"starting": true}
	if e := emptyRoomOf(tg, v); e.quota != (boostSize{32000, 32 * gi}) {
		t.Errorf("with no boost held, one made but not booted: %v left, want 32 vCPU and 32Gi", e.quota)
	}
	whole := proto.Clone(tg).(*targetsv1alpha1.Target)
	whole.Status.Capacity.Cpus, whole.Status.Capacity.MemoryTotal = 30, "24Gi"
	if e := emptyRoomOf(whole, v); e.quota != (boostSize{30000, 24 * gi}) {
		t.Errorf("with no boost held, on a Plan of 30 vCPU and 24Gi: %v left, want its whole", e.quota)
	}
	if r := roomOf(&targetsv1alpha1.Target{}, v); r.hasCPU || r.hasMemory || !r.fits(dedicated(boostSize{8000, 8 * gi})) {
		t.Error("a target that reports no quota bounds a boost by it")
	}
}

// dedicated is a boost of size that reserves all of its memory.
func dedicated(size boostSize) boostHold { return boostHold{boostSize: size, reserved: size.memory} }

// TestASharedBoostHoldsWhatItReserves: a boost that reserves part of its
// memory counts that part against the budget and the Plan's memory, and
// all of it against the Plan's memory ceiling; one that reserves none
// below its memory counts as before.
func TestASharedBoostHoldsWhatItReserves(t *testing.T) {
	const gi = 1 << 30
	hangar := func(percent int32, c *targetsv1alpha1.Capacity) *targetsv1alpha1.Target {
		return &targetsv1alpha1.Target{
			Spec: &targetsv1alpha1.TargetSpec{
				Provider: &targetsv1alpha1.TargetSpec_Hangar{Hangar: &targetsv1alpha1.HangarTarget{}},
				Settings: &targetsv1alpha1.TargetSettings{BoostMemoryReservedPercent: percent},
			},
			Status: &targetsv1alpha1.TargetStatus{Capacity: c},
		}
	}
	size := boostSize{8000, 8 * gi}

	// What a boost made now holds, by the target's setting.
	for _, tc := range []struct {
		target *targetsv1alpha1.Target
		want   uint64
	}{
		{hangar(0, nil), 8 * gi},
		{hangar(100, nil), 8 * gi},
		{hangar(50, nil), 4 * gi},
		{hangar(1, nil), 512 << 20},
		{&targetsv1alpha1.Target{Spec: &targetsv1alpha1.TargetSpec{Settings: &targetsv1alpha1.TargetSettings{BoostMemoryReservedPercent: 50}}}, 8 * gi},
	} {
		if h := holdFor(tc.target, size); h.boostSize != size || h.reserved != tc.want {
			t.Errorf("at %d%% on %v: %v reserving %d, want %d", tc.target.GetSpec().GetSettings().GetBoostMemoryReservedPercent(),
				providerOf(tc.target), h.boostSize, h.reserved, tc.want)
		}
	}
	if g := reservedOf(holdFor(hangar(50, nil), size)); g != "4096Mi" {
		t.Errorf("an 8Gi boost at 50%% has memory_reserved %q, want 4096Mi", g)
	}
	if g := reservedOf(holdFor(hangar(0, nil), size)); g != "" {
		t.Errorf("an 8Gi boost reserving all of it has memory_reserved %q, want none", g)
	}

	// A budget of 16Gi, with vCPUs enough that memory alone bounds it: four
	// 8Gi boosts reserving 4Gi fit, where two reserving all of theirs do.
	for _, tc := range []struct {
		percent int32
		want    int
	}{{0, 2}, {50, 4}} {
		tg := hangar(tc.percent, nil)
		tg.Spec.Settings.BoostBudget = &targetsv1alpha1.BoostSize{Cpu: "32", Memory: "16Gi"}
		r, n := quotaOf(tg), 0
		for h := holdFor(tg, size); r.fits(h) && n < 10; n++ {
			r.take(h)
		}
		if n != tc.want {
			t.Errorf("at %d%%: %d boosts of 8Gi fit a budget of 16Gi, want %d", tc.percent, n, tc.want)
		}
	}

	// The Plan: 10Gi left to reserve, 12Gi of memory in full under its
	// ceiling. One 8Gi boost reserving 4Gi fits, and leaves 6Gi to reserve
	// and 4Gi in full: a second does not fit by the ceiling alone.
	tg := hangar(50, &targetsv1alpha1.Capacity{MemoryFree: "10Gi", MemoryCeilingFree: "12Gi"})
	r, h := quotaOf(tg), holdFor(tg, size)
	if !r.hasCeiling || r.ceiling != 12*gi {
		t.Fatalf("the ceiling left reads %d (known %v), want 12Gi", r.ceiling, r.hasCeiling)
	}
	if !r.fits(h) {
		t.Fatal("a boost reserving 4Gi of 8Gi does not fit a Plan with 10Gi to reserve and 12Gi in full")
	}
	r.take(h)
	if r.quota.memory != 6*gi || r.ceiling != 4*gi || r.held.memory != 4*gi || r.heldInFull != 8*gi {
		t.Errorf("after one: %d to reserve, %d in full, %d held, %d in full held; want 6Gi, 4Gi, 4Gi, 8Gi",
			r.quota.memory, r.ceiling, r.held.memory, r.heldInFull)
	}
	if r.fits(h) {
		t.Error("a second boost of 8Gi fits a memory ceiling with 4Gi left")
	}
	if want := "0 vCPU and 6144Mi to reserve, and 4096Mi of memory in full under its memory ceiling"; r.planLeft() != want {
		t.Errorf("planLeft says %q, want %q", r.planLeft(), want)
	}

	// The boosts on a target count by their spec's memory_reserved; with
	// no boost held, the ceiling is back to the Plan's whole at most.
	boost := func(uid, reserved string) *envv1alpha1.Boost {
		return &envv1alpha1.Boost{
			Metadata: &metav1.ObjectMeta{Uid: uid},
			Spec:     &envv1alpha1.BoostSpec{Resources: &envv1alpha1.Resources{Cpu: "8", Memory: "8Gi"}, MemoryReserved: reserved},
			Status:   &envv1alpha1.BoostStatus{Phase: envv1alpha1.BoostPhase_BOOST_PHASE_STARTING},
		}
	}
	tg = hangar(50, &targetsv1alpha1.Capacity{MemoryFree: "20Gi", MemoryTotal: "24Gi", MemoryCeilingFree: "30Gi", MemoryCeilingTotal: "36Gi"})
	v := boostsNow{boosts: []*envv1alpha1.Boost{boost("shared", "4Gi"), boost("dedicated", "")}, mayCount: map[string]bool{"shared": true, "dedicated": true}}
	r = roomOf(tg, v)
	if r.held.memory != 12*gi || r.heldInFull != 16*gi || r.quota.memory != 8*gi || r.ceiling != 14*gi {
		t.Errorf("two boosts not yet reported: %d held, %d in full, %d to reserve, %d in full left; want 12Gi, 16Gi, 8Gi, 14Gi",
			r.held.memory, r.heldInFull, r.quota.memory, r.ceiling)
	}
	if e := emptyRoomOf(tg, v); e.quota.memory != 24*gi || e.ceiling != 36*gi {
		t.Errorf("with no boost held: %d to reserve, %d in full; want the Plan's whole, 24Gi and 36Gi", e.quota.memory, e.ceiling)
	}
}

// TestABoostsReservationIsBelowItsMemory: a boost's memory_reserved is a
// quantity below its memory, or empty.
func TestABoostsReservationIsBelowItsMemory(t *testing.T) {
	for reserved, ok := range map[string]bool{"": true, "4Gi": true, "8191Mi": true, "8Gi": false, "9Gi": false, "lots": false} {
		err := validateBoost(t.Context(), nil, authz.Caller{}, nil, &envv1alpha1.Boost{
			Metadata: &metav1.ObjectMeta{Name: "dev"},
			Spec:     &envv1alpha1.BoostSpec{Box: "dev", Target: "t1", Resources: &envv1alpha1.Resources{Cpu: "8", Memory: "8Gi"}, MemoryReserved: reserved},
		})
		if (err == nil) != ok {
			t.Errorf("a boost of 8Gi reserving %q: %v, want accepted %v", reserved, err, ok)
		}
	}
}

// TestTheReportCountsWhatRanBeforeIt: the target's report of its Plan's
// usage counts a boost's instance only if it ran before the report.
func TestTheReportCountsWhatRanBeforeIt(t *testing.T) {
	t0 := time.Date(2026, 10, 30, 0, 0, 0, 0, time.UTC)
	in := func(phase envv1alpha1.InstancePhase, started *timestamppb.Timestamp) *envv1alpha1.Instance {
		return &envv1alpha1.Instance{Status: &envv1alpha1.InstanceStatus{Phase: phase, StartTime: started}}
	}
	running := envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING
	report := timestamppb.New(t0)
	for _, tc := range []struct {
		what string
		in   *envv1alpha1.Instance
		at   *timestamppb.Timestamp
		want bool
	}{
		{"running before the report", in(running, timestamppb.New(t0.Add(-time.Minute))), report, true},
		{"running since the report", in(running, timestamppb.New(t0.Add(time.Second))), report, false},
		{"running, its start not known", in(running, nil), report, false},
		{"pending", in(envv1alpha1.InstancePhase_INSTANCE_PHASE_PENDING, timestamppb.New(t0.Add(-time.Minute))), report, false},
		{"no report yet", in(running, timestamppb.New(t0.Add(-time.Minute))), nil, false},
	} {
		if got := countedByReport(tc.in, tc.at); got != tc.want {
			t.Errorf("%s: counted %v, want %v", tc.what, got, tc.want)
		}
	}
}

// TestOnlyTheLastProcessesKeepTheirChangedFiles: a box's processes past
// the last ten keep how many paths were written back, not the list.
func TestOnlyTheLastProcessesKeepTheirChangedFiles(t *testing.T) {
	var r boxProcesses
	for i := range 12 {
		r.add(boostProcess{ID: string(rune('a' + i)), Run: &runResult{Back: &writeBack{Total: 1, Moved: []guestbin.Moved{{Path: "x", Status: "M"}}}}})
	}
	for i, p := range r.Boost {
		if keep := i >= 2; (p.Run.Back.Moved != nil) != keep || p.Run.Back.Total != 1 {
			t.Errorf("process %d of 12: %+v", i, p.Run)
		}
	}
}

// TestStartedTicketsArePrunedWithoutAStart: a started ticket's answer is
// dropped once its TTL passed, by the prune each minute, whether or not
// a start comes.
func TestStartedTicketsArePrunedWithoutAStart(t *testing.T) {
	t0 := time.Date(2026, 10, 30, 0, 0, 0, 0, time.UTC)
	var q boostQueues
	tq := q.of("t1")
	tq.started["old"] = &startedTicket{at: t0, res: &envv1alpha1.StartProcessResponse{Process: "p"}}
	tq.started["new"] = &startedTicket{at: t0.Add(4 * time.Minute), res: &envv1alpha1.StartProcessResponse{Process: "q"}}
	tq.started["starting"] = &startedTicket{at: t0}
	q.pruneAll(t0.Add(6 * time.Minute))
	if _, ok := tq.started["old"]; ok {
		t.Error("a started ticket past its TTL was kept")
	}
	if _, ok := tq.started["new"]; !ok {
		t.Error("a started ticket within its TTL was dropped")
	}
	if _, ok := tq.started["starting"]; !ok {
		t.Error("a start under way was dropped")
	}
}

// TestAWaitForRoomIsOfTheSpecAsItIs: an instance waits for room only while
// it is asked to run and its provider said so of its current generation.
func TestAWaitForRoomIsOfTheSpecAsItIs(t *testing.T) {
	in := func(rs envv1alpha1.RunState, generation, observed int64) *envv1alpha1.Instance {
		return &envv1alpha1.Instance{
			Metadata: &metav1.ObjectMeta{Generation: generation},
			Spec:     &envv1alpha1.InstanceSpec{RunState: rs},
			Status: &envv1alpha1.InstanceStatus{Phase: envv1alpha1.InstancePhase_INSTANCE_PHASE_PENDING, Conditions: []*metav1.Condition{{
				Type: "Ready", Status: metav1.ConditionStatus_CONDITION_STATUS_FALSE, Reason: provider.ReasonWaitingForRoom, Message: "no room", ObservedGeneration: observed,
			}}},
		}
	}
	for _, tt := range []struct {
		name string
		in   *envv1alpha1.Instance
		want bool
	}{
		{"waiting", in(envv1alpha1.RunState_RUN_STATE_RUNNING, 2, 2), true},
		{"said of an older spec", in(envv1alpha1.RunState_RUN_STATE_RUNNING, 3, 2), false},
		{"asked to stop", in(envv1alpha1.RunState_RUN_STATE_STOPPED, 2, 2), false},
	} {
		if msg, got := waitingForRoom(tt.in); got != tt.want || (got && msg != "no room") {
			t.Errorf("%s: waitingForRoom is %q, %v; want %v", tt.name, msg, got, tt.want)
		}
	}
}
