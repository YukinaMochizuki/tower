package apiserver_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// reservedOf is the memory_reserved of the instance the box runs on.
func (w *world) reservedOf(box *envv1alpha1.Box) string {
	w.t.Helper()
	in, ok := w.instance(box.GetStatus().GetInstance())
	if !ok {
		w.t.Fatalf("box %s's instance %q is not there", box.GetMetadata().GetName(), box.GetStatus().GetInstance())
	}
	return in.GetSpec().GetMemoryReserved()
}

// setReservedPercent sets t1's box_memory_reserved_percent, a hangar
// target's whose boxes stop after an hour unused.
func (w *world) setReservedPercent(percent int32) {
	w.t.Helper()
	tg := hangarTarget("t1")
	tg.Spec.Settings = &targetsv1alpha1.TargetSettings{IdleStopAfter: durationpb.New(time.Hour), BoxMemoryReservedPercent: percent}
	w.mustApply(registry.Target, tg)
	w.waitSettled()
}

// TestABoxReservesTheTargetsShareOfItsMemory: on a hangar target with
// box_memory_reserved_percent a box's instance reserves that share of its
// memory, and its boost, with boost_memory_reserved_percent unset, all of
// its own.
func TestABoxReservesTheTargetsShareOfItsMemory(t *testing.T) {
	t.Parallel()
	w := boostWorld(t, &targetsv1alpha1.TargetSettings{BoxMemoryReservedPercent: 25})
	box := w.readyBox("dev")
	if in, _ := w.instance(box.GetStatus().GetInstance()); in.GetSpec().GetResources().GetMemory() != "2Gi" || w.reservedOf(box) != "512Mi" {
		t.Errorf("the box's instance is %v, reserving %q; want 512Mi of 2Gi", in.GetSpec().GetResources(), w.reservedOf(box))
	}
	w.start(boostOn("dev", "sleep"))
	b := w.waitBoost("dev", envv1alpha1.BoostPhase_BOOST_PHASE_READY)
	in, _ := w.instance(b.GetStatus().GetInstance())
	if g := in.GetSpec().GetMemoryReserved(); g != "" || b.GetSpec().GetMemoryReserved() != "" {
		t.Errorf("the boost reserves %q, its instance %q of %s, want all of it", b.GetSpec().GetMemoryReserved(), g, in.GetSpec().GetResources().GetMemory())
	}
	w.wantBoostUsage("a boost reserving all of its memory", "8", "8192Mi", "16384Mi", 0)
}

// TestABoostReservesTheTargetsShareOfItsMemory: on a hangar target with
// boost_memory_reserved_percent, a boost and its instance reserve that
// share of its memory, and the target's status counts it so against the
// budget, with its memory in full beside it.
func TestABoostReservesTheTargetsShareOfItsMemory(t *testing.T) {
	t.Parallel()
	w := boostWorld(t, &targetsv1alpha1.TargetSettings{BoostMemoryReservedPercent: 50})
	box := w.readyBox("dev")
	if g := w.reservedOf(box); g != "" {
		t.Errorf("the box reserves %q, want all of its memory: box_memory_reserved_percent is unset", g)
	}
	w.start(boostOn("dev", "sleep"))
	b := w.waitBoost("dev", envv1alpha1.BoostPhase_BOOST_PHASE_READY)
	in, _ := w.instance(b.GetStatus().GetInstance())
	if b.GetSpec().GetMemoryReserved() != "4096Mi" || in.GetSpec().GetMemoryReserved() != "4096Mi" || in.GetSpec().GetResources().GetMemory() != "8192Mi" {
		t.Errorf("the boost reserves %q, its instance %q of %s; want 4096Mi of 8192Mi",
			b.GetSpec().GetMemoryReserved(), in.GetSpec().GetMemoryReserved(), in.GetSpec().GetResources().GetMemory())
	}
	w.wantBoostUsage("a boost reserving half of its memory", "8", "4096Mi", "16384Mi", 0)
	testutil.Eventually(t, "its memory in full in the target's status", func() (bool, string) {
		o, err := w.get(registry.Target, "", "t1")
		if err != nil {
			t.Fatal(err)
		}
		u := o.(*targetsv1alpha1.Target).GetStatus().GetBoosts()
		return u.GetMemoryInFull() == "8192Mi", u.String()
	})
}

// sharedBoostWorld is a hangar target whose boosts reserve half their
// memory, with a budget no boost here is bounded by, and boxes a and b
// ready.
func sharedBoostWorld(t *testing.T) *world {
	t.Helper()
	w := boostWorld(t, &targetsv1alpha1.TargetSettings{
		BoostMemoryReservedPercent: 50, BoostBudget: &targetsv1alpha1.BoostSize{Cpu: "32", Memory: "64Gi"},
	})
	w.readyBox("a")
	w.readyBox("b")
	return w
}

// TestASharedBoostFitsThePlanByWhatItReserves: a Plan with 5Gi left to
// reserve takes a boost of 8Gi that reserves 4Gi, which it could not take
// were all of its memory counted.
func TestASharedBoostFitsThePlanByWhatItReserves(t *testing.T) {
	t.Parallel()
	w := sharedBoostWorld(t)
	w.setCapacity(&targetsv1alpha1.Capacity{CpuFree: "24", Cpus: 24, MemoryFree: "5Gi", MemoryTotal: "64Gi", MemoryCeilingFree: "40Gi", MemoryCeilingTotal: "128Gi"})
	res, err := w.ask(boostOf(boostOn("a", "true"), "8", "8Gi"))
	if err != nil || res.GetPending().GetReason() != envv1alpha1.PendingReason_PENDING_REASON_BOOST_STARTING {
		t.Fatalf("a boost reserving 4Gi of 8Gi on a Plan with 5Gi to reserve: %v, %v; want its boost made", res, err)
	}
}

// TestASharedBoostIsHeldToThePlansMemoryCeiling: a boost's memory in full
// is held to the Plan's memory ceiling left: one the ceiling cannot take
// even with no boost held is refused, and one it can once another boost
// goes waits, each saying so in the ceiling's words.
func TestASharedBoostIsHeldToThePlansMemoryCeiling(t *testing.T) {
	t.Parallel()
	w := sharedBoostWorld(t)
	w.setCapacity(&targetsv1alpha1.Capacity{CpuFree: "24", Cpus: 24, MemoryFree: "20Gi", MemoryTotal: "64Gi", MemoryCeilingFree: "6Gi", MemoryCeilingTotal: "6Gi"})
	_, err := w.ask(boostOf(boostOn("a", "true"), "8", "8Gi"))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "under its memory ceiling") {
		t.Errorf("a boost of 8Gi under a memory ceiling of 6Gi: %v, want refused, naming the ceiling", err)
	}

	// 12Gi left in full: a's boost, 8Gi, fits, and b's, beside it, waits.
	w.setCapacity(&targetsv1alpha1.Capacity{CpuFree: "24", Cpus: 24, MemoryFree: "20Gi", MemoryTotal: "64Gi", MemoryCeilingFree: "12Gi", MemoryCeilingTotal: "16Gi"})
	res, err := w.ask(boostOf(boostOn("a", "true"), "8", "8Gi"))
	if err != nil || res.GetPending().GetReason() != envv1alpha1.PendingReason_PENDING_REASON_BOOST_STARTING {
		t.Fatalf("a's boost with 12Gi left in full: %v, %v; want it made", res, err)
	}
	w.waitBoost("a", envv1alpha1.BoostPhase_BOOST_PHASE_READY)
	res, err = w.ask(boostOf(boostOn("b", "true"), "8", "8Gi"))
	if err != nil || res.GetPending().GetReason() != envv1alpha1.PendingReason_PENDING_REASON_QUEUED_BUDGET ||
		!strings.Contains(res.GetPending().GetMessage(), "under its memory ceiling") {
		t.Errorf("b's boost beside a's, 4Gi left in full: %v, %v; want queued, naming the ceiling", res, err)
	}
}

// machineReserved is what machine name's instance reserves, once it has
// one.
func (w *world) machineReserved(name string) string {
	w.t.Helper()
	var in *envv1alpha1.Instance
	testutil.Eventually(w.t, "machine "+name+"'s instance", func() bool {
		st := w.machine(name).GetStatus()
		if st.GetInstance() == "" {
			return false
		}
		var ok bool
		in, ok = w.instance(st.GetInstance())
		return ok
	})
	return in.GetSpec().GetMemoryReserved()
}

// sharedMachine is a machine whose blueprint takes its memory changing.
func sharedMachine(name string) *envv1alpha1.Machine {
	m := machine(name)
	m.Spec.Blueprint.Name, m.Spec.Blueprint.SharedMemory = "bare", true
	return m
}

// setMachineReservedPercent sets t1's machine_memory_reserved_percent, a
// hangar target's.
func (w *world) setMachineReservedPercent(percent int32) {
	w.t.Helper()
	tg := hangarTarget("t1")
	tg.Spec.Settings = &targetsv1alpha1.TargetSettings{MachineMemoryReservedPercent: percent}
	w.mustApply(registry.Target, tg)
	w.waitSettled()
}

// TestASharedMachineReservesTheTargetsShareOfItsMemory: on a hangar target
// with machine_memory_reserved_percent, a machine whose blueprint has
// shared_memory reserves that share of its memory, one whose blueprint has
// not all of it, and both are made of one golden: the flag is no part of
// it.
func TestASharedMachineReservesTheTargetsShareOfItsMemory(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{hangar: true, settings: &targetsv1alpha1.TargetSettings{MachineMemoryReservedPercent: 50}})
	shared, k3s := sharedMachine("shared"), machine("k3s")
	shared.Spec.Blueprint.Name = k3s.Spec.Blueprint.Name
	w.mustApply(registry.Machine, shared)
	w.mustApply(registry.Machine, k3s)
	if g := w.machineReserved("shared"); g != "2048Mi" {
		t.Errorf("a shared machine of 4Gi at 50%% reserves %q, want 2048Mi", g)
	}
	if g := w.machineReserved("k3s"); g != "" {
		t.Errorf("a machine whose blueprint does not share its memory reserves %q, want all of it", g)
	}
	if a, b := w.machine("shared").GetStatus().GetGolden(), w.machine("k3s").GetStatus().GetGolden(); a == "" || a != b {
		t.Errorf("the machines' goldens are %q and %q, want one", a, b)
	}
}

// TestASharedMachineTakesTheSettingAsItStartsAgain: a running machine keeps
// what it reserves when the target's setting changes, reconciled since,
// and takes the setting as it starts again from stopped.
func TestASharedMachineTakesTheSettingAsItStartsAgain(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{hangar: true})
	w.mustApply(registry.Machine, sharedMachine("vm"))
	w.waitMachine("vm", envv1alpha1.MachinePhase_MACHINE_PHASE_READY)
	if g := w.machineReserved("vm"); g != "" {
		t.Fatalf("with the setting unset the machine reserves %q, want all of it", g)
	}
	w.setMachineReservedPercent(50)
	// A label changed: the machine is reconciled under the new setting.
	m := w.machine("vm")
	m.Metadata.Labels = map[string]string{"touched": "1"}
	w.mustApply(registry.Machine, m)
	w.waitSettled()
	if g := w.machineReserved("vm"); g != "" {
		t.Errorf("a running machine took %q under a changed setting, want what it had", g)
	}
	m = w.machine("vm")
	m.Spec.RunState = envv1alpha1.RunState_RUN_STATE_STOPPED
	w.mustApply(registry.Machine, m)
	w.waitMachine("vm", envv1alpha1.MachinePhase_MACHINE_PHASE_STOPPED)
	m = w.machine("vm")
	m.Spec.RunState = envv1alpha1.RunState_RUN_STATE_RUNNING
	w.mustApply(registry.Machine, m)
	w.waitMachine("vm", envv1alpha1.MachinePhase_MACHINE_PHASE_READY)
	if g := w.machineReserved("vm"); g != "2048Mi" {
		t.Errorf("started again at 50%%, the machine reserves %q, want 2048Mi", g)
	}
}

// TestASharedMachineResizedTakesTheSettingAtItsNewSize: a shared machine
// resized below what it reserved reserves the setting's share of its new
// memory, and is resized.
func TestASharedMachineResizedTakesTheSettingAtItsNewSize(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{hangar: true, settings: &targetsv1alpha1.TargetSettings{MachineMemoryReservedPercent: 50}})
	m := sharedMachine("vm")
	m.Spec.Resources = &envv1alpha1.Resources{Cpu: "2", Memory: "8Gi"}
	w.mustApply(registry.Machine, m)
	w.waitMachine("vm", envv1alpha1.MachinePhase_MACHINE_PHASE_READY)
	if g := w.machineReserved("vm"); g != "4096Mi" {
		t.Fatalf("a shared machine of 8Gi at 50%% reserves %q, want 4096Mi", g)
	}
	w.resize("vm", &envv1alpha1.Resources{Cpu: "2", Memory: "2Gi"})
	w.waitResized("vm", "Resized")
	if g := w.machineReserved("vm"); g != "1024Mi" {
		t.Errorf("resized to 2Gi, the machine reserves %q, want 1024Mi", g)
	}
}

// TestAMachineOnHostdReservesAllOfItsMemory: hostd has no pool, so a shared
// machine there reserves all of its memory whatever the setting.
func TestAMachineOnHostdReservesAllOfItsMemory(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{settings: &targetsv1alpha1.TargetSettings{MachineMemoryReservedPercent: 50}})
	w.mustApply(registry.Machine, sharedMachine("vm"))
	if g := w.machineReserved("vm"); g != "" {
		t.Errorf("a shared machine on hostd reserves %q, want all of it", g)
	}
}

// TestAWarmBuilderReservesAllOfItsMemory: on a hangar target whose boxes
// reserve a share of their memory, a warm golden's builder reserves all of
// its own, while the box beside it reserves its share.
func TestAWarmBuilderReservesAllOfItsMemory(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{hangar: true, settings: &targetsv1alpha1.TargetSettings{BoxMemoryReservedPercent: 25}})
	w.warmGolden()
	if s := w.builderSpec("a"); s.GetMemoryReserved() != "" {
		t.Errorf("the warm builder reserves %q of %s, want all of it", s.GetMemoryReserved(), s.GetResources().GetMemory())
	}
	if g := w.reservedOf(w.box("a-0")); g != "512Mi" {
		t.Errorf("the box beside it reserves %q, want 512Mi", g)
	}
}

// TestABoxReservesAllOfItsMemoryUnlessTheTargetSays: a box reserves all of
// its memory on a hangar target without box_memory_reserved_percent, and
// on a hostd target whatever it says.
func TestABoxReservesAllOfItsMemoryUnlessTheTargetSays(t *testing.T) {
	t.Parallel()
	for what, w := range map[string]*world{
		"hangar, unset": newWorld(t, worldOption{hangar: true}),
		"hostd":         newWorld(t, worldOption{settings: &targetsv1alpha1.TargetSettings{BoxMemoryReservedPercent: 25}}),
	} {
		if g := w.reservedOf(w.readyBox("dev")); g != "" {
			t.Errorf("%s: the box's instance reserves %q, want all of its memory", what, g)
		}
	}
}

// TestABoxTakesItsReservationAsItStartsAgain: a box made before the
// target's box_memory_reserved_percent, or before it changed, keeps its
// instance's reservation while it runs, and takes the target's as it
// starts again from stopped, on the same instance; set back to unset, it
// reserves all of its memory again as it next starts.
func TestABoxTakesItsReservationAsItStartsAgain(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{hangar: true}, idleAfter(time.Hour))
	box := w.readyBox("dev")
	if g := w.reservedOf(box); g != "" {
		t.Fatalf("a box on a target that says no share reserves %q", g)
	}
	uid := w.instanceUID(box)

	// Running, it keeps what it was made with.
	w.setReservedPercent(25)
	if g := w.reservedOf(w.box("dev")); g != "" {
		t.Errorf("a running box took a reservation of %q", g)
	}
	w.stopIdleAndWake("dev")
	box = w.box("dev")
	if g := w.reservedOf(box); g != "512Mi" {
		t.Errorf("woken, the box reserves %q, want 512Mi", g)
	}
	if w.instanceUID(box) != uid {
		t.Error("the box took its reservation on another instance")
	}

	w.setReservedPercent(50)
	if g := w.reservedOf(w.box("dev")); g != "512Mi" {
		t.Errorf("a running box's reservation became %q", g)
	}
	w.stopIdleAndWake("dev")
	if g := w.reservedOf(w.box("dev")); g != "1024Mi" {
		t.Errorf("woken after the share changed, the box reserves %q, want 1024Mi", g)
	}

	w.setReservedPercent(0)
	w.stopIdleAndWake("dev")
	if g := w.reservedOf(w.box("dev")); g != "" {
		t.Errorf("woken after the share was unset, the box reserves %q, want all of its memory", g)
	}
}

func (w *world) instanceUID(box *envv1alpha1.Box) string {
	w.t.Helper()
	in, _ := w.instance(box.GetStatus().GetInstance())
	return in.GetMetadata().GetUid()
}

// stopIdleAndWake lets the box go unused until it stops, then wakes it.
func (w *world) stopIdleAndWake(name string) {
	w.t.Helper()
	w.advance(61 * time.Minute)
	w.waitBox(name, envv1alpha1.BoxPhase_BOX_PHASE_STOPPED)
	ctx, cancel := context.WithTimeout(w.t.Context(), testutil.Wait)
	defer cancel()
	if err := w.srv.Wake(ctx, "web", name); err != nil {
		w.t.Fatal(err)
	}
	w.waitBox(name, envv1alpha1.BoxPhase_BOX_PHASE_READY)
}
