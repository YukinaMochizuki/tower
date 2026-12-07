package apiserver_test

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apiserver"
	"github.com/YukinaMochizuki/tower/internal/client"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/provider/fake"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

const infraURL = "https://git.example.com/infra.git"

// versions are the infra repository's files with its tracked versions at
// v and its untracked README at readme.
func versions(v, readme string) map[string]string {
	return map[string]string{"versions/k3s": v, "README": readme}
}

// trackingMachine is a machine whose blueprint reads infra's versions
// directory.
func trackingMachine(name string) *envv1alpha1.Machine {
	m := machine(name)
	m.Spec.Blueprint.Inputs = &envv1alpha1.BlueprintInputs{Repository: "infra", Paths: []string{"versions"}}
	return m
}

// placing reports whether e is a builder's keeping of its checkout's
// tracked paths.
func placing(e fake.Exec) bool {
	return len(e.Command) > 6 && e.Command[0] == "sh" && e.Command[6] == "/opt/tower/repo"
}

// machineGoldens are the machine goldens of web not being deleted, of the
// blueprint hash, oldest first.
func (w *world) machineGoldens(blueprintHash string) []*envv1alpha1.Golden {
	w.t.Helper()
	res, err := w.asSystem().generic.List(w.t.Context(), registry.Golden, client.ListOptions{Project: "web"})
	if err != nil {
		w.t.Fatal(err)
	}
	var out []*envv1alpha1.Golden
	for _, o := range res.Items {
		g := o.(*envv1alpha1.Golden)
		if in := g.GetSpec().GetMachine(); in != nil && in.GetBlueprintHash() == blueprintHash && g.GetMetadata().GetDeleteTime() == nil {
			out = append(out, g)
		}
	}
	slices.SortFunc(out, func(a, b *envv1alpha1.Golden) int {
		return a.GetMetadata().GetCreateTime().AsTime().Compare(b.GetMetadata().GetCreateTime().AsTime())
	})
	return out
}

// waitGoldens waits for the blueprint to have n goldens, all READY, and
// returns them.
func (w *world) waitGoldens(blueprintHash string, n int) []*envv1alpha1.Golden {
	w.t.Helper()
	var got []*envv1alpha1.Golden
	testutil.Eventually(w.t, fmt.Sprintf("%d goldens of the blueprint, all ready", n), func() (bool, string) {
		got = w.machineGoldens(blueprintHash)
		for _, g := range got {
			if g.GetStatus().GetPhase() != envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY {
				return false, g.GetMetadata().GetName() + " not ready"
			}
		}
		return len(got) == n, fmt.Sprint(len(got))
	})
	return got
}

// other is the one of two goldens that is not the one named; goldens made
// at one moment of the fake clock have no order.
func other(goldens []*envv1alpha1.Golden, name string) *envv1alpha1.Golden {
	for _, g := range goldens {
		if g.GetMetadata().GetName() != name {
			return g
		}
	}
	return nil
}

// TestAMachineGoldenFollowsWhatItTracks: a golden of a blueprint with
// inputs is built of its repository's head, with the paths it tracks
// checked out in its builder; a commit that changes none of them builds
// nothing, and one that changes them builds the golden again once the
// head has had them for warm_settle, with no machine asking. A machine
// made after is made from it.
func TestAMachineGoldenFollowsWhatItTracks(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{settings: &targetsv1alpha1.TargetSettings{IdleStopAfter: durationpb.New(1000 * time.Hour)}})
	w.fake.SetRemote(infraURL, "main", versions("1.30", "a"), "c1")
	w.mustApply(registry.Repository, repository("infra"))
	w.mustApply(registry.Machine, trackingMachine("k3s"))
	st := w.waitMachine("k3s", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus()
	first, _ := w.golden(st.GetGolden())
	in := first.GetSpec().GetMachine()
	if in.GetRepository() != "infra" || in.GetCommit() != "c1" || in.GetFilesHash() == "" || in.GetRef() != "" || in.GetEpoch() != "" {
		t.Errorf("the golden's inputs are %v", in)
	}
	if c := condition(st.GetConditions(), apiserver.MachineGoldenStale); c.GetStatus().String() != "CONDITION_STATUS_FALSE" {
		t.Errorf("a machine of its blueprint's current golden says %v", c)
	}
	builder := provider.Instance{Project: "web", Name: "build-" + first.GetMetadata().GetName()}
	if n := w.fake.Checkouts(builder); n != 1 {
		t.Errorf("the builder had %d checkouts, want 1", n)
	}
	var placed []string
	for _, e := range w.fake.Execs() {
		if placing(e) && e.Instance == builder {
			placed = e.Command[4:]
		}
	}
	if !slices.Equal(placed, []string{"", "/opt/tower/checkout", "/opt/tower/repo", "versions"}) {
		t.Errorf("the builder kept %v of the checkout, want root's and versions", placed)
	}
	hash := in.GetBlueprintHash()

	// Only an untracked file changes: nothing is built.
	w.fake.SetRemote(infraURL, "main", versions("1.30", "b"), "c1", "c2")
	for range 4 {
		w.advanceFetching(10 * time.Minute)
	}
	if got := w.machineGoldens(hash); len(got) != 1 {
		t.Fatalf("a commit changing no tracked file made goldens %d", len(got))
	}

	// A tracked file changes: built again once settled, no machine asking.
	w.fake.SetRemote(infraURL, "main", versions("1.31", "b"), "c1", "c2", "c3")
	w.advanceFetching(10 * time.Minute)
	w.advanceFetching(10 * time.Minute)
	if got := w.machineGoldens(hash); len(got) != 1 {
		t.Fatalf("a golden was built again 10 minutes into its settle: %d", len(got))
	}
	w.advanceFetching(10 * time.Minute)
	w.advanceFetching(10 * time.Minute)
	second := other(w.waitGoldens(hash, 2), first.GetMetadata().GetName())
	if c := second.GetSpec().GetMachine().GetCommit(); c != "c3" {
		t.Errorf("the golden built again is of %q, want c3", c)
	}
	w.mustApply(registry.Machine, trackingMachine("k3s-2"))
	if g := w.waitMachine("k3s-2", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetGolden(); g != second.GetMetadata().GetName() {
		t.Errorf("a machine made after is made from %s, want %s", g, second.GetMetadata().GetName())
	}
	// The first machine keeps the golden it was made from.
	if g := w.machine("k3s").GetStatus().GetGolden(); g != first.GetMetadata().GetName() {
		t.Errorf("the first machine says golden %s, want %s", g, first.GetMetadata().GetName())
	}
}

// holdGoldenPhases holds every golden phase run from now until release is
// called.
func (w *world) holdGoldenPhases() (release func()) {
	held := make(chan struct{})
	w.fake.OnCommand(func(req provider.ExecRequest) (int, bool) {
		if slices.Contains(req.Command, "--skip-tags=configure") {
			<-held
		}
		return 0, false
	})
	var once sync.Once
	return func() { once.Do(func() { close(held) }) }
}

// TestAMachineIsMadeFromTheNewestGoldenWhileItsOwnIsBuilt: a machine made
// while the golden of its repository's head is being built is made from
// its blueprint's newest ready golden, and says so; one naming a ref
// waits for the golden of that ref, which is no other's and is not
// rebuilt on request.
func TestAMachineIsMadeFromTheNewestGoldenWhileItsOwnIsBuilt(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{settings: &targetsv1alpha1.TargetSettings{IdleStopAfter: durationpb.New(1000 * time.Hour)}})
	w.fake.SetRemote(infraURL, "main", versions("1.30", "a"), "c1")
	w.mustApply(registry.Repository, repository("infra"))
	w.mustApply(registry.Machine, trackingMachine("k3s"))
	first := w.waitMachine("k3s", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetGolden()
	w.fake.SetRemote(infraURL, "main", versions("1.31", "a"), "c1", "c2")
	w.advanceFetching(10 * time.Minute)

	release := w.holdGoldenPhases()
	t.Cleanup(release)
	w.mustApply(registry.Machine, trackingMachine("k3s-2"))
	st := w.waitMachine("k3s-2", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus()
	if st.GetGolden() != first {
		t.Errorf("made from %s while its golden is built, want %s", st.GetGolden(), first)
	}
	g, _ := w.golden(first)
	hash := g.GetSpec().GetMachine().GetBlueprintHash()
	got := w.machineGoldens(hash)
	if len(got) != 2 || other(got, first).GetStatus().GetPhase() != envv1alpha1.GoldenPhase_GOLDEN_PHASE_BUILDING {
		t.Fatalf("%d goldens of the blueprint, the new one not building", len(got))
	}
	head := other(got, first).GetMetadata().GetName()
	stale := condition(st.GetConditions(), apiserver.MachineGoldenStale)
	if stale.GetStatus().String() != "CONDITION_STATUS_TRUE" || stale.GetReason() != "NewerGoldenBuilding" ||
		!strings.HasPrefix(stale.GetMessage(), "the newer golden "+head+" is being built") || !strings.Contains(stale.GetMessage(), "made from golden "+first+" (commit c1)") ||
		!strings.Contains(stale.GetMessage(), "the head is commit c2") {
		t.Errorf("GoldenStale %v", stale)
	}

	pinned := trackingMachine("pinned")
	pinned.Spec.Ref = "c2"
	w.mustApply(registry.Machine, pinned)
	w.waitMachine("pinned", envv1alpha1.MachinePhase_MACHINE_PHASE_BUILDING)

	release()
	pst := w.waitMachine("pinned", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus()
	pg, _ := w.golden(pst.GetGolden())
	if pst.GetGolden() == first || pst.GetGolden() == head || pg.GetSpec().GetMachine().GetRef() != "c2" || pg.GetSpec().GetMachine().GetCommit() != "c2" {
		t.Errorf("the machine of ref c2 is made from %s, inputs %v", pst.GetGolden(), pg.GetSpec().GetMachine())
	}
	if c := condition(pst.GetConditions(), apiserver.MachineGoldenStale); c != nil {
		t.Errorf("a machine of a ref says %v", c)
	}
	_, err := w.as(workstream).retry.RebuildGolden(t.Context(), connect.NewRequest(&envv1alpha1.RebuildGoldenRequest{Project: "web", Name: pst.GetGolden()}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("rebuilding a ref's golden: %v", err)
	}

	w.waitGoldens(hash, 3)
	w.mustApply(registry.Machine, trackingMachine("k3s-3"))
	st = w.waitMachine("k3s-3", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus()
	if st.GetGolden() != head || condition(st.GetConditions(), apiserver.MachineGoldenStale).GetStatus().String() != "CONDITION_STATUS_FALSE" {
		t.Errorf("a machine made once its golden is ready is made from %s, want %s; GoldenStale %v", st.GetGolden(), head, condition(st.GetConditions(), apiserver.MachineGoldenStale))
	}
}

// TestAMachineGoldenIsBuiltAgainPastItsMaxAge: a golden older than its
// blueprint's max_age is built again within the off-peak window alone,
// and one whose max_age is zero never is.
func TestAMachineGoldenIsBuiltAgainPastItsMaxAge(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{settings: &targetsv1alpha1.TargetSettings{IdleStopAfter: durationpb.New(1000 * time.Hour)}})
	// From 3h to 4h of every day after now, the clock 0h.
	w.setOffPeak(3*time.Hour, 4*time.Hour)
	aging := machineOf("aging", "aging")
	aging.Spec.Blueprint.MaxAge = durationpb.New(30 * time.Hour)
	never := machineOf("never", "never")
	never.Spec.Blueprint.MaxAge = durationpb.New(0)
	goldenOf := func(m *envv1alpha1.Machine) *envv1alpha1.Golden {
		w.mustApply(registry.Machine, m)
		g, _ := w.golden(w.waitMachine(m.GetMetadata().GetName(), envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetGolden())
		return g
	}
	first := goldenOf(aging)
	agingHash, neverHash := first.GetSpec().GetMachine().GetBlueprintHash(), goldenOf(never).GetSpec().GetMachine().GetBlueprintHash()

	w.advance(31 * time.Hour) // past its age, out of the window
	if got := w.machineGoldens(agingHash); len(got) != 1 {
		t.Fatalf("an aged golden was built again outside the window: %d", len(got))
	}
	w.advance(20*time.Hour + 15*time.Minute) // 51h15m: in the window
	again := other(w.waitGoldens(agingHash, 2), first.GetMetadata().GetName())
	if e := again.GetSpec().GetMachine().GetEpoch(); e == "" {
		t.Error("the golden built again for its age has no epoch")
	}
	w.waitSettled()
	if got := w.machineGoldens(neverHash); len(got) != 1 {
		t.Errorf("a golden of max_age zero was built again: %d", len(got))
	}
	later := machineOf("aging-2", "aging")
	later.Spec.Blueprint.MaxAge = durationpb.New(30 * time.Hour)
	w.mustApply(registry.Machine, later)
	if g := w.waitMachine("aging-2", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetGolden(); g != again.GetMetadata().GetName() {
		t.Errorf("a machine made after is made from %s, want %s", g, again.GetMetadata().GetName())
	}
}

// TestAMachineGoldenIsRebuiltOnRequest: a rebuild asked for builds the
// blueprint's golden again at once, its inputs unchanged, and a machine
// made after is made from it.
func TestAMachineGoldenIsRebuiltOnRequest(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.mustApply(registry.Machine, machine("k3s"))
	first, _ := w.golden(w.waitMachine("k3s", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetGolden())
	res := must[envv1alpha1.RebuildGoldenResponse](t)(w.as(workstream).retry.RebuildGolden(t.Context(),
		connect.NewRequest(&envv1alpha1.RebuildGoldenRequest{Project: "web", Name: first.GetMetadata().GetName()})))
	if res.GetGolden().GetMetadata().GetName() != first.GetMetadata().GetName() {
		t.Errorf("RebuildGolden answered %v", res.GetGolden().GetMetadata())
	}
	again := other(w.waitGoldens(first.GetSpec().GetMachine().GetBlueprintHash(), 2), first.GetMetadata().GetName())
	in, was := again.GetSpec().GetMachine(), first.GetSpec().GetMachine()
	if in.GetEpoch() == "" || in.GetBaseImage() != was.GetBaseImage() || in.GetRunAs() != was.GetRunAs() {
		t.Errorf("the golden built again has inputs %v, was %v", in, was)
	}
	w.mustApply(registry.Machine, machine("k3s-2"))
	if g := w.waitMachine("k3s-2", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetGolden(); g != again.GetMetadata().GetName() {
		t.Errorf("a machine made after is made from %s, want %s", g, again.GetMetadata().GetName())
	}
}

// TestAMachineOfASourceBlueprintRunsItsPlaybook: a blueprint whose
// playbook is a file of a repository runs that file in its golden phase
// and in each machine's configure phase, from the directory its builder
// kept; one whose file is not at the head fails, saying so.
func TestAMachineOfASourceBlueprintRunsItsPlaybook(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.fake.SetRemote(infraURL, "main", map[string]string{"deploy/site.yml": "- hosts: all\n", "README": "a"}, "c1")
	w.mustApply(registry.Repository, repository("infra"))
	m := machine("k3s")
	m.Spec.Blueprint.Content = ""
	m.Spec.Blueprint.Source = &envv1alpha1.BlueprintSource{Repository: "infra", Path: "deploy/site.yml"}
	w.mustApply(registry.Machine, m)
	st := w.waitMachine("k3s", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus()
	var ran []string
	for _, e := range w.fake.Execs() {
		if e.Command[0] == "ansible-playbook" {
			ran = append(ran, e.Command[3]+" "+e.Command[len(e.Command)-1])
		}
		if placing(e) && !slices.Equal(e.Command[4:], []string{"", "/opt/tower/checkout", "/opt/tower/repo", "deploy"}) {
			t.Errorf("the builder kept %v of the checkout", e.Command[4:])
		}
	}
	if want := []string{"--skip-tags=configure repo/deploy/site.yml", "--tags=configure repo/deploy/site.yml"}; !slices.Equal(ran, want) {
		t.Errorf("ran %v, want %v", ran, want)
	}
	if _, ok := w.fake.Files(provider.Instance{Project: "web", Name: st.GetInstance()})["/opt/tower/blueprint.yml"]; ok {
		t.Error("a source blueprint's machine was given blueprint.yml")
	}

	bad := machine("bad")
	bad.Spec.Blueprint.Content = ""
	bad.Spec.Blueprint.Source = &envv1alpha1.BlueprintSource{Repository: "infra", Path: "deploy/missing.yml"}
	w.mustApply(registry.Machine, bad)
	failed := w.waitMachine("bad", envv1alpha1.MachinePhase_MACHINE_PHASE_FAILED)
	if c := condition(failed.GetStatus().GetConditions(), apiserver.MachineReady); !strings.Contains(c.GetMessage(), "deploy/missing.yml") {
		t.Errorf("a machine whose playbook is not there says %v", c)
	}
}

// failGoldenPhases fails every golden phase run from now with exit 2.
func (w *world) failGoldenPhases() {
	w.fake.OnCommand(func(req provider.ExecRequest) (int, bool) {
		return 2, slices.Contains(req.Command, "--skip-tags=configure")
	})
}

// TestAMachineIsMadeFromTheNewestGoldenWhenItsOwnFailed: a machine whose
// golden of its repository's head FAILED is made from its blueprint's
// newest ready golden, its GoldenStale condition leading with the newer
// golden's failure and why.
func TestAMachineIsMadeFromTheNewestGoldenWhenItsOwnFailed(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{settings: &targetsv1alpha1.TargetSettings{IdleStopAfter: durationpb.New(1000 * time.Hour)}})
	w.fake.SetRemote(infraURL, "main", versions("1.30", "a"), "c1")
	w.mustApply(registry.Repository, repository("infra"))
	w.mustApply(registry.Machine, trackingMachine("k3s"))
	first := w.waitMachine("k3s", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetGolden()
	g, _ := w.golden(first)
	hash := g.GetSpec().GetMachine().GetBlueprintHash()

	// The head's golden, built once settled, fails.
	w.failGoldenPhases()
	w.fake.SetRemote(infraURL, "main", versions("1.31", "a"), "c1", "c2")
	for range 4 {
		w.advanceFetching(10 * time.Minute)
	}
	var newer string
	testutil.Eventually(t, "the head's golden FAILED", func() (bool, string) {
		n := other(w.machineGoldens(hash), first)
		newer = n.GetMetadata().GetName()
		return n.GetStatus().GetPhase() == envv1alpha1.GoldenPhase_GOLDEN_PHASE_FAILED, n.GetStatus().String()
	})

	w.mustApply(registry.Machine, trackingMachine("k3s-2"))
	st := w.waitMachine("k3s-2", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus()
	stale := condition(st.GetConditions(), apiserver.MachineGoldenStale)
	if st.GetGolden() != first || stale.GetStatus().String() != "CONDITION_STATUS_TRUE" || stale.GetReason() != "NewerGoldenFailed" ||
		!strings.HasPrefix(stale.GetMessage(), "the newer golden "+newer+" FAILED: ") || !strings.Contains(stale.GetMessage(), "ansible-playbook exited 2") ||
		!strings.Contains(stale.GetMessage(), "made from golden "+first+" (commit c1)") || !strings.Contains(stale.GetMessage(), "the head is commit c2") {
		t.Errorf("made from %s, GoldenStale %v", st.GetGolden(), stale)
	}
}

// TestAMachineIsMadeFromTheNewestGoldenWhenItsSourceIsGone: a machine of
// a source blueprint whose playbook is not at its repository's head is
// made from the blueprint's newest ready golden, saying why; one naming a
// ref without the playbook, with nothing to serve, fails.
func TestAMachineIsMadeFromTheNewestGoldenWhenItsSourceIsGone(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{settings: &targetsv1alpha1.TargetSettings{IdleStopAfter: durationpb.New(1000 * time.Hour)}})
	w.fake.SetRemote(infraURL, "main", map[string]string{"deploy/site.yml": "- hosts: all\n"}, "c1")
	w.mustApply(registry.Repository, repository("infra"))
	sourced := func(name string) *envv1alpha1.Machine {
		m := machine(name)
		m.Spec.Blueprint.Content = ""
		m.Spec.Blueprint.Source = &envv1alpha1.BlueprintSource{Repository: "infra", Path: "deploy/site.yml"}
		return m
	}
	w.mustApply(registry.Machine, sourced("k3s"))
	first := w.waitMachine("k3s", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetGolden()

	w.fake.SetRemote(infraURL, "main", map[string]string{"deploy/other.yml": "- hosts: all\n"}, "c1", "c2")
	w.advanceFetching(10 * time.Minute)
	w.mustApply(registry.Machine, sourced("k3s-2"))
	st := w.waitMachine("k3s-2", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus()
	stale := condition(st.GetConditions(), apiserver.MachineGoldenStale)
	if st.GetGolden() != first || stale.GetReason() != "HeadUnusable" ||
		!strings.HasPrefix(stale.GetMessage(), "the head of repository infra cannot be built: spec.blueprint.source.path \"deploy/site.yml\" is not in repository \"infra\" at c2") ||
		!strings.Contains(stale.GetMessage(), "made from golden "+first+" (commit c1)") {
		t.Errorf("made from %s, GoldenStale %v", st.GetGolden(), stale)
	}

	pinned := sourced("pinned")
	pinned.Spec.Ref = "c2"
	w.mustApply(registry.Machine, pinned)
	failed := w.waitMachine("pinned", envv1alpha1.MachinePhase_MACHINE_PHASE_FAILED)
	if c := condition(failed.GetStatus().GetConditions(), apiserver.MachineReady); c.GetReason() != "RepositoryUnusable" || !strings.Contains(c.GetMessage(), "deploy/site.yml") {
		t.Errorf("a machine of a ref without its playbook says %v", c)
	}
}

// TestATrackedPathThroughASymlinkIsRefused: a tracked path that goes
// through a path that is not a directory at the head (a symlink, which
// git does not follow and its hash reads as missing) is refused, rather
// than built into a golden its hash does not cover.
func TestATrackedPathThroughASymlinkIsRefused(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	// The fake's mirror holds a symlink as the file of its target's path.
	w.fake.SetRemote(infraURL, "main", map[string]string{"link": "secret", "secret/file": "s"}, "c1")
	w.mustApply(registry.Repository, repository("infra"))
	m := machine("k3s")
	m.Spec.Blueprint.Inputs = &envv1alpha1.BlueprintInputs{Repository: "infra", Paths: []string{"link/file"}}
	w.mustApply(registry.Machine, m)
	failed := w.waitMachine("k3s", envv1alpha1.MachinePhase_MACHINE_PHASE_FAILED)
	if c := condition(failed.GetStatus().GetConditions(), apiserver.MachineReady); c.GetReason() != "RepositoryUnusable" || !strings.Contains(c.GetMessage(), `"link/file" of repository "infra" goes through "link"`) {
		t.Errorf("a machine tracking a path through a symlink says %v", c)
	}
}

// TestAMachineBlueprintsUseGoesWithItsRepositoryOrTarget: the use record
// of a machine blueprint goes once its repository is gone, or its project
// no longer declares its target.
func TestAMachineBlueprintsUseGoesWithItsRepositoryOrTarget(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{second: true})
	w.fake.SetRemote(infraURL, "main", versions("1.30", "a"), "c1")
	w.mustApply(registry.Repository, repository("infra"))
	w.mustApply(registry.Machine, trackingMachine("k3s"))
	w.mustApply(registry.Machine, machineOf("plain", "plain"))
	w.waitMachine("k3s", envv1alpha1.MachinePhase_MACHINE_PHASE_READY)
	w.waitMachine("plain", envv1alpha1.MachinePhase_MACHINE_PHASE_READY)
	uses := func(n int) func() (bool, string) {
		return func() (bool, string) { got := w.records("MachineUse"); return got == n, fmt.Sprint(got) }
	}
	testutil.Eventually(t, "two blueprints' uses", uses(2))

	if _, err := w.asSystem().generic.Delete(t.Context(), registry.Repository, client.Key{Project: "web", Name: "infra"}); err != nil {
		t.Fatal(err)
	}
	w.advance(apiserver.LastUseFlushEvery)
	testutil.Eventually(t, "the use of the blueprint of the repository gone forgotten", uses(1))

	w.mustApply(registry.Placement, placement("web", "t2"))
	w.advance(apiserver.LastUseFlushEvery)
	testutil.Eventually(t, "the use on the target no longer declared forgotten", uses(0))
}

// TestARebuildIsRefusedWithNothingToBuild: a rebuild of a blueprint with
// no READY golden, of one whose repository is gone, and of a golden not a
// machine's is refused, saying why, and builds nothing.
func TestARebuildIsRefusedWithNothingToBuild(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	rebuild := func(name string) error {
		_, err := w.as(workstream).retry.RebuildGolden(t.Context(), connect.NewRequest(&envv1alpha1.RebuildGoldenRequest{Project: "web", Name: name}))
		return err
	}
	refused := func(err error, what, saying string) {
		t.Helper()
		if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), saying) {
			t.Errorf("rebuilding %s: %v, want FAILED_PRECONDITION saying %q", what, err, saying)
		}
	}

	w.fake.SetRemote(infraURL, "main", versions("1.30", "a"), "c1")
	w.mustApply(registry.Repository, repository("infra"))
	w.mustApply(registry.Machine, trackingMachine("k3s"))
	tracking := w.waitMachine("k3s", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetGolden()
	if _, err := w.asSystem().generic.Delete(t.Context(), registry.Repository, client.Key{Project: "web", Name: "infra"}); err != nil {
		t.Fatal(err)
	}
	testutil.Eventually(t, "the repository gone", func() bool {
		_, err := w.get(registry.Repository, "web", "infra")
		return connect.CodeOf(err) == connect.CodeNotFound
	})
	refused(rebuild(tracking), "a golden of a repository gone", `its blueprint's repository "infra" is not there`)

	w.failGoldenPhases()
	w.mustApply(registry.Machine, machineOf("broken", "broken"))
	broken := w.waitMachine("broken", envv1alpha1.MachinePhase_MACHINE_PHASE_FAILED).GetStatus().GetGolden()
	refused(rebuild(broken), "a blueprint with no READY golden", "RetryGolden")

	w.mustApply(registry.Golden, &envv1alpha1.Golden{
		Metadata: &metav1.ObjectMeta{Project: "web", Name: "img-0"},
		Spec: &envv1alpha1.GoldenSpec{Target: "t1", InputHash: "img-0", Inputs: &envv1alpha1.GoldenSpec_BoxImage{
			BoxImage: &envv1alpha1.BoxImageInputs{BaseImageDigest: "sha256:0"},
		}},
	})
	refused(rebuild("img-0"), "a box image's golden", "not a machine's")

	w.waitSettled()
	if n := len(w.machineGoldens(w.goldenOf(broken).GetSpec().GetMachine().GetBlueprintHash())); n != 1 {
		t.Errorf("a refused rebuild made goldens: %d", n)
	}
}

func (w *world) goldenOf(name string) *envv1alpha1.Golden {
	w.t.Helper()
	g, ok := w.golden(name)
	if !ok {
		w.t.Fatalf("golden %s is not there", name)
	}
	return g
}
