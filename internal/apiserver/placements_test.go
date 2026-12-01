package apiserver_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/client"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// spread places web on t1, with t2 declared beside it and the given
// workstreams' entries.
func spread(workstreams map[string]string, secondary ...string) *targetsv1alpha1.Placement {
	pl := placement("web", "t1")
	pl.Spec.SecondaryTargets = secondary
	pl.Spec.Workstreams = workstreams
	return pl
}

// inWorkstream puts a box in workstream ws.
func inWorkstream(ws string) func(*envv1alpha1.Box) {
	return func(b *envv1alpha1.Box) { b.Spec.Workstream = ws }
}

// warmOn are the names of repository api's ready warm goldens on target.
func (w *world) warmOn(target string) []string {
	w.t.Helper()
	var out []string
	for _, g := range w.warmGoldens(target) {
		out = append(out, g.GetMetadata().GetName())
	}
	return out
}

// warmCommits are the commits of repository api's ready warm goldens on
// target.
func (w *world) warmCommits(target string) []string {
	w.t.Helper()
	var out []string
	for _, g := range w.warmGoldens(target) {
		out = append(out, g.GetSpec().GetBoxWarm().GetCommit())
	}
	slices.Sort(out)
	return out
}

func (w *world) warmGoldens(target string) []*envv1alpha1.Golden {
	w.t.Helper()
	res, err := w.asSystem().generic.List(w.t.Context(), registry.Golden, client.ListOptions{Project: "web"})
	if err != nil {
		w.t.Fatal(err)
	}
	var out []*envv1alpha1.Golden
	for _, o := range res.Items {
		g := o.(*envv1alpha1.Golden)
		if g.GetSpec().GetBoxWarm().GetRepository() == "api" && g.GetSpec().GetTarget() == target &&
			g.GetMetadata().GetDeleteTime() == nil && g.GetStatus().GetPhase() == envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY {
			out = append(out, g)
		}
	}
	return out
}

// mirrorTargets are the targets repository name has a mirror on, sorted.
func (w *world) mirrorTargets(name string) []string {
	w.t.Helper()
	r, _ := w.getRepo(name)
	var out []string
	for _, m := range r.GetStatus().GetMirrors() {
		out = append(out, m.GetTarget())
	}
	slices.Sort(out)
	return out
}

// TestAPlacementIsChecked: secondary targets are not the primary one nor
// named twice, each exists, and a workstream's entry names a declared
// target.
func TestAPlacementIsChecked(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.setup()
	a := e.as(admin)
	for _, name := range []string{"t1", "t2"} {
		if err := applyAs(t, a, registry.Target, hostdTarget(name)); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		name string
		pl   *targetsv1alpha1.Placement
		want connect.Code
	}{
		{"the primary one as a secondary", spread(nil, "t1"), connect.CodeInvalidArgument},
		{"a secondary named twice", spread(nil, "t2", "t2"), connect.CodeInvalidArgument},
		{"a secondary with a bad name", spread(nil, "T 2"), connect.CodeInvalidArgument},
		{"a secondary that is not there", spread(nil, "t3"), connect.CodeFailedPrecondition},
		{"a workstream on an undeclared target", spread(map[string]string{"ws2": "t2"}), connect.CodeInvalidArgument},
		{"an empty workstream id", spread(map[string]string{"": "t2"}, "t2"), connect.CodeInvalidArgument},
	} {
		if err := applyAs(t, a, registry.Placement, c.pl); connect.CodeOf(err) != c.want {
			t.Errorf("%s: %v, want %v", c.name, err, c.want)
		}
	}
	if err := applyAs(t, a, registry.Placement, spread(map[string]string{"ws2": "t2", "ws3": "t1"}, "t2")); err != nil {
		t.Errorf("a placement with a secondary target and workstreams on each: %v", err)
	}
}

// TestASecondaryTargetIsNotDeleted: a target a Placement declares as a
// secondary one is in use, as its primary one is.
func TestASecondaryTargetIsNotDeleted(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.fixtures()
	ctx := t.Context()
	pl := spread(nil, "t2")
	if _, err := e.asSystem().generic.Apply(ctx, registry.Placement, pl); err != nil {
		t.Fatal(err)
	}
	_, err := e.as(admin).generic.Delete(ctx, registry.Target, client.Key{Name: "t2"})
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "placement web") {
		t.Errorf("deleting a secondary target: %v, want refused naming placement web", err)
	}
}

// TestAWorkstreamRunsWhereItsPlacementPutsIt: a workstream named in the
// Placement runs on its target, every other on the primary one; each
// declared target has the project's mirrors; and a box stays where it was
// made when its workstream's entry changes.
func TestAWorkstreamRunsWhereItsPlacementPutsIt(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{second: true})
	w.mustApply(registry.Placement, spread(map[string]string{"ws2": "t2"}, "t2"))

	one := w.readyBox("one")
	two := w.readyBox("two", inWorkstream("ws2"))
	if got := one.GetStatus().GetTarget(); got != "t1" {
		t.Errorf("a box of a workstream with no entry is on %q, want the primary t1", got)
	}
	if got := two.GetStatus().GetTarget(); got != "t2" {
		t.Errorf("a box of ws2 is on %q, want t2", got)
	}
	m := machine("k3s")
	m.Spec.Workstream = "ws2"
	w.mustApply(registry.Machine, m)
	if got := w.waitMachine("k3s", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetTarget(); got != "t2" {
		t.Errorf("a machine of ws2 is on %q, want t2", got)
	}
	testutil.Eventually(t, "a mirror on each declared target", func() (bool, string) {
		got := w.mirrorTargets("api")
		return slices.Equal(got, []string{"t1", "t2"}), fmt.Sprint(got)
	})

	// ws2 goes back to the primary target: its box stays where it was made,
	// and its next box is made on t1.
	w.mustApply(registry.Placement, spread(nil, "t2"))
	three := w.readyBox("three", inWorkstream("ws2"))
	if got := three.GetStatus().GetTarget(); got != "t1" {
		t.Errorf("a box of ws2 made after its entry went is on %q, want t1", got)
	}
	if got := w.box("two").GetStatus().GetTarget(); got != "t2" {
		t.Errorf("the box made on t2 moved to %q", got)
	}
}

// TestAPinnedWorkstreamStaysWhenThePrimaryMoves: a workstream whose entry
// names the primary target stays there when the primary target changes;
// one with no entry follows the move.
func TestAPinnedWorkstreamStaysWhenThePrimaryMoves(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{second: true})
	w.mustApply(registry.Placement, spread(map[string]string{"ws1": "t1"}, "t2"))
	if got := w.readyBox("before", inWorkstream("ws9")).GetStatus().GetTarget(); got != "t1" {
		t.Fatalf("a box of a workstream with no entry is on %q, want the primary t1", got)
	}

	moved := placement("web", "t2")
	moved.Spec.SecondaryTargets = []string{"t1"}
	moved.Spec.Workstreams = map[string]string{"ws1": "t1"}
	w.mustApply(registry.Placement, moved)
	if got := w.readyBox("pinned").GetStatus().GetTarget(); got != "t1" {
		t.Errorf("a box of the pinned ws1 made after the move is on %q, want t1", got)
	}
	if got := w.readyBox("after", inWorkstream("ws9")).GetStatus().GetTarget(); got != "t2" {
		t.Errorf("a box of a workstream with no entry made after the move is on %q, want the new primary t2", got)
	}
}

// TestAMovedPrimaryLetsItsWarmGoldensGo: once the primary target moves, the
// old one, no longer declared, lets the project's warm goldens there go.
func TestAMovedPrimaryLetsItsWarmGoldensGo(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{second: true})
	w.fake.CaptureSize(func(provider.Instance) uint64 { return 1 << 30 })
	w.fake2.CaptureSize(func(provider.Instance) uint64 { return 1 << 30 })
	w.readyBox("used")
	w.advance(5 * time.Minute)
	testutil.Eventually(t, "a warm golden on t1", func() (bool, string) {
		got := w.warmOn("t1")
		return len(got) == 1, fmt.Sprint(got)
	})
	w.mustApply(registry.Placement, placement("web", "t2"))
	testutil.Eventually(t, "t1's warm golden let go", func() (bool, string) {
		got := w.warmOn("t1")
		return len(got) == 0, fmt.Sprint(got)
	})
}

// TestASecondaryTargetSettlesOnItsOwn: each target settles a warm golden's
// changed inputs on its own, so the primary target, settling sooner and
// rebuilding first, does not keep starting the secondary's settle over.
func TestASecondaryTargetSettlesOnItsOwn(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{second: true, settings: &targetsv1alpha1.TargetSettings{
		IdleStopAfter: durationpb.New(1000 * time.Hour), WarmSettle: durationpb.New(10 * time.Minute),
	}})
	w.setOffPeak(12*time.Hour, 13*time.Hour)
	w.fake.CaptureSize(func(provider.Instance) uint64 { return 1 << 30 })
	w.fake2.CaptureSize(func(provider.Instance) uint64 { return 1 << 30 })
	url := "https://git.example.com/api.git"
	w.fake.SetRemote(url, "main", lockfile("a"), "c1")
	w.fake2.SetRemote(url, "main", lockfile("a"), "c1")
	w.mustApply(registry.Placement, spread(nil, "t2"))
	w.readyBox("dev")
	for range 6 {
		w.advance(5 * time.Minute)
	}
	testutil.Eventually(t, "warm goldens at c1 on both targets", func() (bool, string) {
		t1, t2 := w.warmCommits("t1"), w.warmCommits("t2")
		return slices.Equal(t1, []string{"c1"}) && slices.Equal(t2, []string{"c1"}), fmt.Sprint(t1, t2)
	})

	w.fake.SetRemote(url, "main", lockfile("b"), "c1", "c2")
	w.fake2.SetRemote(url, "main", lockfile("b"), "c1", "c2")
	// t2 settles the default 30 minutes, t1 its 10.
	for range 12 {
		w.advance(5 * time.Minute)
		if slices.Equal(w.warmCommits("t2"), []string{"c2"}) {
			return
		}
	}
	t.Errorf("t2's warm golden an hour after its inputs changed: %v, want [c2]; t1's: %v", w.warmCommits("t2"), w.warmCommits("t1"))
}

// TestASecondaryTargetHoldsWarmGoldens: a target declared beside the
// primary one gets warm goldens of the project's used repositories, before
// any box ran there, and lets them go once it is no longer declared.
func TestASecondaryTargetHoldsWarmGoldens(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{second: true})
	w.fake.CaptureSize(func(provider.Instance) uint64 { return 1 << 30 })
	w.fake2.CaptureSize(func(provider.Instance) uint64 { return 1 << 30 })
	w.readyBox("used")
	w.advance(5 * time.Minute)
	warmOn := w.warmOn
	testutil.Eventually(t, "a warm golden on the primary target", func() (bool, string) {
		got := warmOn("t1")
		return len(got) == 1, fmt.Sprint(got)
	})
	if got := warmOn("t2"); len(got) != 0 {
		t.Fatalf("warm goldens on t2 before it is declared: %v", got)
	}

	w.mustApply(registry.Placement, spread(nil, "t2"))
	// The builder's steps follow the clock, as the primary target's did.
	w.advance(5 * time.Minute)
	testutil.Eventually(t, "a warm golden on the secondary target", func() (bool, string) {
		got := warmOn("t2")
		return len(got) == 1, fmt.Sprint(got)
	})

	w.mustApply(registry.Placement, placement("web", "t1"))
	testutil.Eventually(t, "the secondary target's warm golden let go", func() (bool, string) {
		got := warmOn("t2")
		return len(got) == 0, fmt.Sprint(got)
	})
	if got := warmOn("t1"); len(got) != 1 {
		t.Errorf("the primary target's warm goldens %v, want one kept", got)
	}
}

// TestAPlacementSaysWhichTargetIsGone: a Placement whose secondary target
// the system deleted says it, Ready=False, naming it.
func TestAPlacementSaysWhichTargetIsGone(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{second: true})
	w.mustApply(registry.Placement, spread(nil, "t2"))
	if _, err := w.asSystem().generic.Delete(t.Context(), registry.Target, client.Key{Name: "t2"}); err != nil {
		t.Fatal(err)
	}
	testutil.Eventually(t, "the placement not ready, naming t2", func() (bool, string) {
		o, err := w.get(registry.Placement, "", "web")
		if err != nil {
			return false, err.Error()
		}
		c := condition(o.(*targetsv1alpha1.Placement).GetStatus().GetConditions(), "Ready")
		return c.GetReason() == "TargetGone" && strings.Contains(c.GetMessage(), `"t2"`), fmt.Sprint(c)
	})
}
