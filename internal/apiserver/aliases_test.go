package apiserver_test

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	"github.com/YukinaMochizuki/tower/internal/client"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// TestTwoMachinesOfABlueprintHaveTheirOwnNames: a machine is named on its
// workstream's network by its own name unless its blueprint names an
// alias, so two machines of one blueprint are two names.
func TestTwoMachinesOfABlueprintHaveTheirOwnNames(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.mustApply(registry.Machine, machine("db-1"))
	w.mustApply(registry.Machine, machine("db-2"))
	one := w.waitMachine("db-1", envv1alpha1.MachinePhase_MACHINE_PHASE_READY)
	two := w.waitMachine("db-2", envv1alpha1.MachinePhase_MACHINE_PHASE_READY)
	if one.GetStatus().GetAlias() != "db-1" || two.GetStatus().GetAlias() != "db-2" {
		t.Errorf("two machines of blueprint k3s are named %q and %q, want their own names", one.GetStatus().GetAlias(), two.GetStatus().GetAlias())
	}
	for _, name := range []string{"db-1", "db-2"} {
		in, ok := w.instance(w.machine(name).GetStatus().GetInstance())
		if !ok || in.GetSpec().GetAlias() != name {
			t.Errorf("machine %s's instance is named %q", name, in.GetSpec().GetAlias())
		}
	}
}

// TestCreatesOfOneAliasAtOnceAdmitOne: machines of one workstream made at
// once under one alias: exactly one is admitted.
func TestCreatesOfOneAliasAtOnceAdmitOne(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	const n = 16
	var wg sync.WaitGroup
	var admitted, refused atomic.Int32
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m := machine(fmt.Sprintf("race-%d", i))
			m.Spec.Blueprint.NetAlias = "same"
			<-start
			_, err := w.asSystem().generic.Apply(t.Context(), registry.Machine, m)
			switch {
			case err == nil:
				admitted.Add(1)
			case connect.CodeOf(err) == connect.CodeFailedPrecondition:
				refused.Add(1)
			default:
				t.Errorf("a create at once: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if admitted.Load() != 1 || refused.Load() != n-1 {
		t.Errorf("%d machines made at once under one alias: %d admitted, %d refused; want one admitted", n, admitted.Load(), refused.Load())
	}
}

// TestAnAliasInUseIsRefused: a machine whose alias another machine or a
// box of its workstream answers to is refused, and a box whose name a
// machine of its workstream answers to; another workstream's are not.
func TestAnAliasInUseIsRefused(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.mustApply(registry.Repository, repository("api"))
	w.mustApply(registry.Box, box("dev", "api"))
	first := machine("k1")
	first.Spec.Blueprint.NetAlias = "k3s"
	w.mustApply(registry.Machine, first)

	refused := func(what string, r registry.Resource, obj proto.Message) {
		t.Helper()
		_, err := w.asSystem().generic.Apply(t.Context(), r, obj)
		if connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("%s: %v, want it refused as failed precondition", what, err)
		}
	}
	dup := machine("k2")
	dup.Spec.Blueprint.NetAlias = "k3s"
	refused("a machine with another machine's net_alias", registry.Machine, dup)
	byName := machine("k1b")
	byName.Spec.Blueprint.NetAlias = "k1"
	w.mustApply(registry.Machine, byName) // k1's alias is k3s, not its name
	boxAlias := machine("k4")
	boxAlias.Spec.Blueprint.NetAlias = "dev"
	refused("a machine with a box's name as its net_alias", registry.Machine, boxAlias)
	refused("a machine named as a box, by default its alias", registry.Machine, machine("dev"))
	refused("a box named as a machine's alias", registry.Box, box("k3s", "api"))

	// Another workstream's names are its own.
	other := machine("k5")
	other.Spec.Workstream, other.Spec.Blueprint.NetAlias = "ws2", "k3s"
	w.mustApply(registry.Machine, other)
}

// TestAMachineKeepsTheAliasItsInstanceHas: a machine made before machines
// were named by their own names says the alias its instance has, its
// blueprint's, and keeps it: another machine taking it is refused.
func TestAMachineKeepsTheAliasItsInstanceHas(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{unplaced: true})
	w.mustApply(registry.Machine, machine("legacy"))
	m := w.machine("legacy")
	// Its instance as the controller made it before: named by the
	// blueprint.
	w.mustApply(registry.Instance, &envv1alpha1.Instance{
		Metadata: &metav1.ObjectMeta{Project: "web", Name: "mc-legacy", OwnerReferences: []*metav1.OwnerReference{{
			ApiVersion: registry.Machine.APIVersion(), Kind: registry.Machine.Kind, Name: "legacy", Uid: m.GetMetadata().GetUid(), Controller: true,
		}}},
		Spec: &envv1alpha1.InstanceSpec{Target: "t1", Kind: envv1alpha1.InstanceKind_INSTANCE_KIND_VM, Image: "ubuntu-24.04", Network: "ws1", Alias: "k3s"},
	})
	w.mustApply(registry.Placement, placement("web", "t1"))
	testutil.Eventually(t, "the machine saying its instance's alias", func() (bool, string) {
		a := w.machine("legacy").GetStatus().GetAlias()
		return a == "k3s", a
	})
	taken := machine("k6")
	taken.Spec.Blueprint.NetAlias = "k3s"
	if _, err := w.asSystem().generic.Apply(t.Context(), registry.Machine, taken); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("a machine taking the alias an older machine has: %v, want it refused", err)
	}
}

// named gives a box the alias it answers to on its workstream's network.
func named(alias string) func(*envv1alpha1.Box) {
	return func(b *envv1alpha1.Box) { b.Spec.NetAlias = alias }
}

// TestABoxAnswersToItsNetAlias: a box with a net_alias is named by it on
// its workstream's network, on its instance and in its status, and so is
// its boost; a net_alias that is no name is refused.
func TestABoxAnswersToItsNetAlias(t *testing.T) {
	t.Parallel()
	w := boostWorld(t, nil)
	b := w.readyBox("dev-m1", named("dev"))
	if got := b.GetStatus().GetAlias(); got != "dev" {
		t.Errorf("a box with net_alias dev says it is named %q", got)
	}
	if in, ok := w.instance(b.GetStatus().GetInstance()); !ok || in.GetSpec().GetAlias() != "dev" {
		t.Errorf("its instance is named %q, want dev", in.GetSpec().GetAlias())
	}
	w.startBoosted(boostOn("dev-m1", "sleep"))
	if got := w.waitBoost("dev-m1", envv1alpha1.BoostPhase_BOOST_PHASE_READY).GetStatus().GetAlias(); got != "dev-boost" {
		t.Errorf("its boost is named %q, want dev-boost", got)
	}

	bad := box("other", "api")
	bad.Spec.NetAlias = "Not A Name"
	if _, err := w.asSystem().generic.Apply(t.Context(), registry.Box, bad); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("a box whose net_alias is no name: %v, want it refused as invalid", err)
	}
}

// TestOneAliasOnTwoTargets: a box may take the name another of its
// workstream has on another target, whose network is another, once the
// workstream is placed elsewhere; on the workstream's own target the name
// is one environment's still, a box's and a machine's alike.
func TestOneAliasOnTwoTargets(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{second: true})
	w.mustApply(registry.Placement, spread(nil, "t2"))
	w.readyBox("dev")
	refused := func(what string, r registry.Resource, obj proto.Message) {
		t.Helper()
		if _, err := w.asSystem().generic.Apply(t.Context(), r, obj); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("%s: %v, want it refused as failed precondition", what, err)
		}
	}
	second := box("dev-m1", "api")
	second.Spec.NetAlias = "dev"
	refused("a box with another's name on the same target", registry.Box, second)

	w.mustApply(registry.Placement, spread(map[string]string{"ws1": "t2"}, "t2"))
	moved := w.readyBox("dev-m1", named("dev"))
	if got := moved.GetStatus(); got.GetTarget() != "t2" || got.GetAlias() != "dev" {
		t.Errorf("the box made after the move is %q on %q, want dev on t2", got.GetAlias(), got.GetTarget())
	}
	if got := w.box("dev").GetStatus(); got.GetTarget() != "t1" || got.GetAlias() != "dev" {
		t.Errorf("the box made before the move is %q on %q, want dev on t1 still", got.GetAlias(), got.GetTarget())
	}
	third := box("dev-m2", "api")
	third.Spec.NetAlias = "dev"
	refused("a second box of the name on the new target", registry.Box, third)
	refused("a machine of the name on the new target", registry.Machine, machine("dev"))
	refused("a machine of the name of the box's boost", registry.Machine, machine("dev-boost"))
}

// TestAnAliasWithoutAPlacement: while the project has no Placement, a name a
// box of the workstream has anywhere is taken, as the Placement may come
// back and put the new one beside it.
func TestAnAliasWithoutAPlacement(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{second: true})
	w.mustApply(registry.Placement, spread(nil, "t2"))
	w.readyBox("dev")
	if _, err := w.asSystem().generic.Delete(t.Context(), registry.Placement, client.Key{Name: "web"}); err != nil {
		t.Fatal(err)
	}
	w.waitSettled()
	second := box("dev-m1", "api")
	second.Spec.NetAlias = "dev"
	if _, err := w.asSystem().generic.Apply(t.Context(), registry.Box, second); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("a box with another's name while there is no Placement: %v, want it refused", err)
	}
}
