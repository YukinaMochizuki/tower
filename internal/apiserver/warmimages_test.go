package apiserver_test

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	"github.com/YukinaMochizuki/tower/internal/apiserver"
	"github.com/YukinaMochizuki/tower/internal/client"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/store"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// warmImage is a WarmImage of project web keeping image warm with the
// add-on sets sets.
func warmImage(name, image string, sets ...[]string) *envv1alpha1.WarmImage {
	w := &envv1alpha1.WarmImage{
		Metadata: &metav1.ObjectMeta{Project: "web", Name: name},
		Spec:     &envv1alpha1.WarmImageSpec{Image: image},
	}
	for _, s := range sets {
		w.Spec.AddonSets = append(w.Spec.AddonSets, &envv1alpha1.AddonSet{Addons: s})
	}
	return w
}

// emptyBox is a box of project web with no checkout, of image, with
// add-ons.
func emptyBox(name, image string, addons ...string) *envv1alpha1.Box {
	b := box(name)
	b.Spec.Image, b.Spec.Addons = image, addons
	return b
}

// warmImageOf is the WarmImage of the name in project web.
func (w *world) warmImageOf(name string) *envv1alpha1.WarmImage {
	w.t.Helper()
	o, err := w.get(registry.WarmImage, "web", name)
	if err != nil {
		w.t.Fatal(err)
	}
	return o.(*envv1alpha1.WarmImage)
}

// warmEntry is what the WarmImage holds on t1 of the add-on set addons.
func (w *world) warmEntry(name string, addons ...string) *envv1alpha1.WarmImageTarget {
	w.t.Helper()
	for _, e := range w.warmImageOf(name).GetStatus().GetTargets() {
		if e.GetTarget() == "t1" && slices.Equal(e.GetAddons(), addons) {
			return e
		}
	}
	return nil
}

// waitWarmImage waits until the WarmImage's add-on set on t1 is served by a
// golden other than not, and returns it.
func (w *world) waitWarmImage(name, not string, addons ...string) string {
	w.t.Helper()
	var got string
	testutil.Eventually(w.t, fmt.Sprintf("warm image %s [%s] built", name, strings.Join(addons, ",")), func() (bool, string) {
		e := w.warmEntry(name, addons...)
		got = e.GetGolden()
		return got != "" && got != not && e.GetNext() == "", fmt.Sprint(e)
	})
	return got
}

// TestAWarmImageIsKeptBuiltAheadOfItsBoxes: the images a WarmImage lists
// are built on the project's target with no box asking; a box of one of
// them and of one of its add-on sets is made of it without a build; a tag
// that moves is built again once warm_settle has passed since the last
// look, a box made meanwhile still made of the image built before; and an
// image taken out of the set is let go once no box is made of it.
func TestAWarmImageIsKeptBuiltAheadOfItsBoxes(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver())
	const ref = "registry.example.com/python:3.12"
	w.fake.SetImage(ref, provider.ImageConfig{Digest: "sha256:p1", User: "root"})
	w.mustApply(registry.WarmImage, warmImage("python", ref, nil, []string{"browser"}))

	plain := w.waitWarmImage("python", "")
	browser := w.waitWarmImage("python", "", "browser")
	testutil.Eventually(t, "the warm image Ready", func() (bool, string) {
		c := condition(w.warmImageOf("python").GetStatus().GetConditions(), apiserver.WarmImageReady)
		return c.GetStatus() == metav1.ConditionStatus_CONDITION_STATUS_TRUE, fmt.Sprint(c)
	})

	builds := len(w.fake.Builds())
	w.mustApply(registry.Box, emptyBox("first", ref, "browser"))
	if b := w.waitBox("first", envv1alpha1.BoxPhase_BOX_PHASE_READY); b.GetStatus().GetImageGolden() != browser {
		t.Errorf("the box is made of %q, want the warm image %q", b.GetStatus().GetImageGolden(), browser)
	}
	w.mustApply(registry.Box, emptyBox("plain", ref))
	if b := w.waitBox("plain", envv1alpha1.BoxPhase_BOX_PHASE_READY); b.GetStatus().GetImageGolden() != plain {
		t.Errorf("the box without add-ons is made of %q, want the warm image %q", b.GetStatus().GetImageGolden(), plain)
	}
	if n := len(w.fake.Builds()); n != builds {
		t.Errorf("%d builds for boxes of warm images, want none", n-builds)
	}

	// The tag moves: the new image is built once warm_settle has passed,
	// and until it is built a new box is made of the old one.
	w.waitSettled()
	release := w.fake.HoldBuilds()
	defer release()
	w.fake.SetImage(ref, provider.ImageConfig{Digest: "sha256:p2", User: "root"})
	w.clock.Advance(apiserver.DefaultWarmSettle + time.Minute)
	testutil.Eventually(t, "the moved tag's image being built", func() (bool, string) {
		e := w.warmEntry("python", "browser")
		return e.GetNext() != "" && e.GetGolden() == browser, fmt.Sprint(e)
	})
	w.mustApply(registry.Box, emptyBox("meanwhile", ref, "browser"))
	if b := w.waitBox("meanwhile", envv1alpha1.BoxPhase_BOX_PHASE_READY); b.GetStatus().GetImageGolden() != browser {
		t.Errorf("a box made while the moved tag builds is made of %q, want the image built before, %q", b.GetStatus().GetImageGolden(), browser)
	}
	release()
	moved := w.waitWarmImage("python", browser, "browser")
	if g, _ := w.golden(moved); g.GetSpec().GetBoxImage().GetBaseImageDigest() != "sha256:p2" {
		t.Errorf("the image built again is of %q, want the moved tag's sha256:p2", g.GetSpec().GetBoxImage().GetBaseImageDigest())
	}
	w.mustApply(registry.Box, emptyBox("after", ref, "browser"))
	if b := w.waitBox("after", envv1alpha1.BoxPhase_BOX_PHASE_READY); b.GetStatus().GetImageGolden() != moved {
		t.Errorf("a box made once the moved tag is built is made of %q, want %q", b.GetStatus().GetImageGolden(), moved)
	}
	// The old image stays while boxes are made of it, and goes with them.
	if _, ok := w.golden(browser); !ok {
		t.Fatalf("the old image %s went while boxes are made of it", browser)
	}
	for _, name := range []string{"first", "meanwhile"} {
		if _, err := w.asSystem().generic.Delete(t.Context(), registry.Box, client.Key{Project: "web", Name: name}); err != nil {
			t.Fatal(err)
		}
	}
	testutil.Eventually(t, "the old image let go", func() bool { _, ok := w.golden(browser); return !ok })

	// Taken out of the set, its images go once no box is made of them.
	if _, err := w.asSystem().generic.Delete(t.Context(), registry.WarmImage, client.Key{Project: "web", Name: "python"}); err != nil {
		t.Fatal(err)
	}
	for _, g := range []string{plain, moved} {
		testutil.Eventually(t, "the image of a box let go once it is not", func() (bool, string) {
			g, ok := w.golden(g)
			return ok && g.GetMetadata().GetAnnotations()[registry.Domain+"/warm-dropped"] != "", fmt.Sprint(g.GetMetadata())
		})
	}
	for _, name := range []string{"plain", "after"} {
		if _, err := w.asSystem().generic.Delete(t.Context(), registry.Box, client.Key{Project: "web", Name: name}); err != nil {
			t.Fatal(err)
		}
	}
	for _, g := range []string{plain, moved} {
		testutil.Eventually(t, "the images let go once no box is made of them", func() bool { _, ok := w.golden(g); return !ok })
	}
}

// TestAWarmBuildIsBuiltAgainForItsFromAndItsAge: a WarmImage's build is
// built again when an image its Dockerfile is FROM moves, and once older
// than warm_max_age; each time the one before serves until the new one is
// built.
func TestAWarmBuildIsBuiltAgainForItsFromAndItsAge(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver())
	const base = "registry.example.com/debian:bookworm"
	w.fake.SetImage(base, provider.ImageConfig{Digest: "sha256:d1", User: "root"})
	wi := &envv1alpha1.WarmImage{
		Metadata: &metav1.ObjectMeta{Project: "web", Name: "base"},
		Spec: &envv1alpha1.WarmImageSpec{ImageBuild: &envv1alpha1.ImageBuild{
			Dockerfile: "FROM " + base + " AS os\nFROM os\nRUN apt-get install -y git python3\n",
		}},
	}
	w.mustApply(registry.WarmImage, wi)
	first := w.waitWarmImage("base", "")

	w.fake.SetImage(base, provider.ImageConfig{Digest: "sha256:d2", User: "root"})
	w.advance(apiserver.DefaultWarmSettle + time.Minute)
	moved := w.waitWarmImage("base", first)

	b := emptyBox("dev", "")
	b.Spec.ImageBuild = proto.Clone(wi.GetSpec().GetImageBuild()).(*envv1alpha1.ImageBuild)
	w.mustApply(registry.Box, b)
	if got := w.waitBox("dev", envv1alpha1.BoxPhase_BOX_PHASE_READY).GetStatus().GetImageGolden(); got != moved {
		t.Errorf("a box of the build is made of %q, want the warm image %q", got, moved)
	}

	// Past warm_max_age, with nothing moved, it is built again all the same.
	w.advance(apiserver.DefaultWarmMaxAge)
	w.advance(apiserver.DefaultWarmSettle + time.Minute)
	aged := w.waitWarmImage("base", moved)
	w.waitLetGo(moved)
	if g, _ := w.golden(aged); !proto.Equal(g.GetSpec().GetBoxImage(), mustGolden(w, moved).GetSpec().GetBoxImage()) {
		t.Errorf("the image built again for age is of other inputs than the one it replaced: %v", g.GetSpec())
	}
}

// waitLetGo waits until the golden is kept but let go: a box is made of
// it.
func (w *world) waitLetGo(name string) {
	w.t.Helper()
	testutil.Eventually(w.t, "golden "+name+" kept, let go", func() (bool, string) {
		g, ok := w.golden(name)
		return ok && g.GetMetadata().GetAnnotations()[registry.Domain+"/warm-dropped"] != "", fmt.Sprint(g.GetMetadata())
	})
}

// mustGolden is the golden of the name in project web, which must be there.
func mustGolden(w *world, name string) *envv1alpha1.Golden {
	w.t.Helper()
	g, ok := w.golden(name)
	if !ok {
		w.t.Fatalf("golden %s is gone", name)
	}
	return g
}

// TestABoxOfAnImageLackingARequiredCommandFails: a box requiring commands
// its image lacks is FAILED, saying which and when it is tried again, its
// instance stopped; the image is looked up once, through a login shell,
// and a later box of it asking for one it lacks fails before an instance
// is made; one asking only for what it has comes up.
func TestABoxOfAnImageLackingARequiredCommandFails(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var lookUps atomic.Int32
	w.fake.OnExec(func(req provider.ExecRequest) (int, bool) {
		if len(req.Command) < 3 || req.Command[0] != "sh" || !strings.Contains(req.Command[2], "command -v") {
			return 0, false
		}
		if req.Command[1] != "-lc" {
			return 0, false
		}
		lookUps.Add(1)
		// A profile that prints the names of commands the image has.
		_, _ = io.WriteString(req.Stdout, "welcome: python3 git\n")
		answerLookUp(req, func(c string) bool { return c == "git" })
		return 0, true
	})
	const ref = "registry.example.com/alpine:3"
	requiring := func(name string, commands ...string) *envv1alpha1.Box {
		b := emptyBox(name, ref)
		b.Spec.RequireCommands = commands
		return b
	}
	w.mustApply(registry.Box, requiring("first", "python3", "git"))
	b := w.waitBox("first", envv1alpha1.BoxPhase_BOX_PHASE_FAILED)
	ready := condition(b.GetStatus().GetConditions(), apiserver.BoxReady)
	if ready.GetReason() != "MissingCommands" || !strings.Contains(ready.GetMessage(), "lacks git,") || strings.Contains(ready.GetMessage(), "python3") ||
		!strings.Contains(ready.GetMessage(), "tried again at") {
		t.Errorf("the box's Ready: %v, want MissingCommands naming git alone, and when it is tried again", ready)
	}
	testutil.Eventually(t, "the failed box's instance stopped", func() (bool, string) {
		in, ok := w.instance(b.GetStatus().GetInstance())
		return ok && in.GetSpec().GetRunState() == envv1alpha1.RunState_RUN_STATE_STOPPED, fmt.Sprint(in.GetSpec())
	})

	w.mustApply(registry.Box, requiring("second", "git"))
	b = w.waitBox("second", envv1alpha1.BoxPhase_BOX_PHASE_FAILED)
	if r := condition(b.GetStatus().GetConditions(), apiserver.BoxReady).GetReason(); r != "MissingCommands" {
		t.Errorf("the second box failed for %q, want MissingCommands", r)
	}
	if _, ok := w.instance("box-second"); ok || b.GetStatus().GetInstance() != "" {
		t.Error("the second box of an image known to lack git had an instance made")
	}

	w.mustApply(registry.Box, requiring("third", "python3"))
	w.waitBox("third", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	if n := lookUps.Load(); n != 1 {
		t.Errorf("the image was looked up %d times, want once", n)
	}
}

// TestAWarmImageIsChecked: a WarmImage names one image or build, and
// add-on sets of tower's add-ons, each set once.
func TestAWarmImageIsChecked(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.setup()
	for _, tc := range []struct {
		name string
		spec *envv1alpha1.WarmImageSpec
	}{
		{"neither image nor build", &envv1alpha1.WarmImageSpec{}},
		{"both", &envv1alpha1.WarmImageSpec{Image: "a", ImageBuild: &envv1alpha1.ImageBuild{Dockerfile: "FROM a\n"}}},
		{"an add-on tower lacks", &envv1alpha1.WarmImageSpec{Image: "a", AddonSets: []*envv1alpha1.AddonSet{{Addons: []string{"gpu"}}}}},
		{"a set twice", &envv1alpha1.WarmImageSpec{Image: "a", AddonSets: []*envv1alpha1.AddonSet{{Addons: []string{"browser"}}, {Addons: []string{"browser"}}}}},
	} {
		_, err := e.asSystem().generic.Apply(t.Context(), registry.WarmImage, &envv1alpha1.WarmImage{Metadata: &metav1.ObjectMeta{Project: "web", Name: "w"}, Spec: tc.spec})
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v, want InvalidArgument", tc.name, err)
		}
	}
	b := box("dev")
	b.Spec.Image, b.Spec.RequireCommands = "a", []string{"/bin/sh"}
	if _, err := e.asSystem().generic.Apply(t.Context(), registry.Box, b); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("a box requiring a path: %v, want InvalidArgument", err)
	}
}

// answerLookUp answers a look-up of required commands as the shell does:
// those missing says are missing, between the look-up's markers.
func answerLookUp(req provider.ExecRequest, missing func(string) bool) {
	marker := req.Command[4]
	out := "\nbegin-" + marker + "\n"
	for _, c := range req.Command[5:] {
		if missing(c) {
			out += c + "\n"
		}
	}
	_, _ = io.WriteString(req.Stdout, out+"end-"+marker+"\n")
}

// lookUpHook answers the look-up of required commands in the boxes of the
// world: a box whose image golden is of a base digest in lacking lacks
// git; the first look-up in the instance named vanish makes it vanish
// mid-look-up instead. It counts the look-ups in each instance.
type lookUpHook struct {
	mu      sync.Mutex
	lacking map[string]bool
	vanish  string
	lookUps map[string]int
}

func (h *lookUpHook) lack(digest string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lacking[digest] = true
}

func (h *lookUpHook) count(instance string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lookUps[instance]
}

func newLookUpHook(w *world) *lookUpHook {
	h := &lookUpHook{lacking: map[string]bool{}, lookUps: map[string]int{}}
	// The base digest of the image golden of the box an instance is of.
	digest := func(instance string) string {
		o, err := w.get(registry.Box, "web", strings.TrimPrefix(instance, "box-"))
		if err != nil {
			return ""
		}
		g, err := w.get(registry.Golden, "web", o.(*envv1alpha1.Box).GetStatus().GetImageGolden())
		if err != nil {
			return ""
		}
		return g.(*envv1alpha1.Golden).GetSpec().GetBoxImage().GetBaseImageDigest()
	}
	w.fake.OnCommand(func(req provider.ExecRequest) (int, bool) {
		if len(req.Command) < 5 || req.Command[0] != "sh" || !strings.Contains(req.Command[2], "command -v") {
			return 0, false
		}
		lacks := digest(req.Instance.Name)
		h.mu.Lock()
		h.lookUps[req.Instance.Name]++
		if h.vanish == req.Instance.Name {
			h.vanish = ""
			h.mu.Unlock()
			w.fake.Vanish(req.Instance)
			return 0, false
		}
		missing := h.lacking[lacks]
		h.mu.Unlock()
		answerLookUp(req, func(c string) bool { return missing && c == "git" })
		return 0, true
	})
	return h
}

// TestALookUpThatDidNotAnswerRecordsNothing: an instance that vanishes
// while its image is looked up fails its box for that, not for a command
// its image lacks, and records nothing of the image: the next box of it
// looks again and comes up, and so does the first once retried.
func TestALookUpThatDidNotAnswerRecordsNothing(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	h := newLookUpHook(w)
	h.vanish = "box-first"
	const ref = "registry.example.com/debian:12"
	requiring := func(name string) *envv1alpha1.Box {
		b := emptyBox(name, ref)
		b.Spec.RequireCommands = []string{"git"}
		return b
	}
	w.mustApply(registry.Box, requiring("first"))
	b := w.waitBox("first", envv1alpha1.BoxPhase_BOX_PHASE_FAILED)
	if r := condition(b.GetStatus().GetConditions(), apiserver.BoxReady); r.GetReason() != "CommandsUnchecked" {
		t.Errorf("the box whose instance vanished mid-look-up: %v, want CommandsUnchecked", r)
	}
	if g := mustGolden(w, b.GetStatus().GetImageGolden()); g.GetMetadata().GetAnnotations()[registry.Domain+"/commands-lacking"] != "" {
		t.Errorf("a look-up that did not answer recorded the image lacking %q", g.GetMetadata().GetAnnotations()[registry.Domain+"/commands-lacking"])
	}

	w.mustApply(registry.Box, requiring("second"))
	w.waitBox("second", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	must[envv1alpha1.RetryBoxResponse](t)(w.as(workstream).retry.RetryBox(t.Context(), connect.NewRequest(&envv1alpha1.RetryBoxRequest{Project: "web", Name: "first"})))
	w.waitBox("first", envv1alpha1.BoxPhase_BOX_PHASE_READY)
}

// TestABoxMissingACommandIsLookedUpAgain: a box FAILED for a command its
// image lacks, once retried or once its backoff passes, has its image
// resolved again: a tag moved to an image that has the command makes the
// box again of it, and it comes up; a tag that did not move fails it again
// at once, nothing started.
func TestABoxMissingACommandIsLookedUpAgain(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver())
	h := newLookUpHook(w)
	ref := func(name string) string { return "registry.example.com/" + name + ":1" }
	for _, name := range []string{"retried", "waits", "unchanged"} {
		w.fake.SetImage(ref(name), provider.ImageConfig{Digest: "sha256:" + name + "-1", User: "root"})
		h.lack("sha256:" + name + "-1")
		b := emptyBox(name, ref(name))
		b.Spec.RequireCommands = []string{"git"}
		w.mustApply(registry.Box, b)
		w.waitBox(name, envv1alpha1.BoxPhase_BOX_PHASE_FAILED)
	}
	failed := map[string]string{}
	for _, name := range []string{"retried", "waits", "unchanged"} {
		failed[name] = w.box(name).GetStatus().GetImageGolden()
	}
	for _, name := range []string{"retried", "waits"} {
		w.fake.SetImage(ref(name), provider.ImageConfig{Digest: "sha256:" + name + "-2", User: "root"})
	}
	retry := func(name string) {
		must[envv1alpha1.RetryBoxResponse](t)(w.as(workstream).retry.RetryBox(t.Context(), connect.NewRequest(&envv1alpha1.RetryBoxRequest{Project: "web", Name: name})))
	}

	retry("retried")
	b := w.waitBox("retried", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	if g := mustGolden(w, b.GetStatus().GetImageGolden()); g.GetSpec().GetBoxImage().GetBaseImageDigest() != "sha256:retried-2" {
		t.Errorf("the retried box is made of %s, of %s, want the moved tag's sha256:retried-2", g.GetMetadata().GetName(), g.GetSpec().GetBoxImage().GetBaseImageDigest())
	} else if in, _ := w.instance(b.GetStatus().GetInstance()); in.GetSpec().GetImage() != g.GetStatus().GetArtifact() {
		t.Errorf("the retried box runs %q, want its new image %q", in.GetSpec().GetImage(), g.GetStatus().GetArtifact())
	}
	if r := w.box("waits").GetStatus().GetPhase(); r != envv1alpha1.BoxPhase_BOX_PHASE_FAILED {
		t.Errorf("a box not retried, within its backoff: %v, want FAILED", r)
	}

	w.waitSettled()
	lookUps := h.count("box-unchanged")
	stop := w.phases("unchanged")
	retry("unchanged")
	w.waitSettled()
	if got := stop(); slices.ContainsFunc(got, func(p envv1alpha1.BoxPhase) bool { return p != envv1alpha1.BoxPhase_BOX_PHASE_FAILED }) {
		t.Errorf("the retried box whose tag did not move went through %v, want FAILED alone", got)
	}
	if b := w.box("unchanged"); b.GetStatus().GetPhase() != envv1alpha1.BoxPhase_BOX_PHASE_FAILED || b.GetStatus().GetImageGolden() != failed["unchanged"] {
		t.Errorf("the box whose tag did not move: %v of %s, want FAILED, of %s", b.GetStatus().GetPhase(), b.GetStatus().GetImageGolden(), failed["unchanged"])
	}
	if in, _ := w.instance("box-unchanged"); in.GetSpec().GetRunState() != envv1alpha1.RunState_RUN_STATE_STOPPED || h.count("box-unchanged") != lookUps {
		t.Errorf("the box whose tag did not move started (%v) or looked up again (%d)", in.GetSpec().GetRunState(), h.count("box-unchanged")-lookUps)
	}

	w.advance(apiserver.StepRetryFirst + time.Minute)
	b = w.waitBox("waits", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	if g := mustGolden(w, b.GetStatus().GetImageGolden()); g.GetSpec().GetBoxImage().GetBaseImageDigest() != "sha256:waits-2" {
		t.Errorf("the box whose backoff passed is made of %s, want the moved tag's sha256:waits-2", g.GetSpec().GetBoxImage().GetBaseImageDigest())
	}
}

// TestARetryDoesNotTouchAReadyBox: a box of an image that has what it
// requires stays READY, with no look-up in it, while another box of the
// same image fails for a command it lacks and is retried.
func TestARetryDoesNotTouchAReadyBox(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver())
	h := newLookUpHook(w)
	const ref = "registry.example.com/python:3.12"
	w.fake.SetImage(ref, provider.ImageConfig{Digest: "sha256:p1", User: "root"})
	h.lack("sha256:p1")
	c := emptyBox("c", ref)
	c.Spec.RequireCommands = []string{"python3"}
	w.mustApply(registry.Box, c)
	w.waitBox("c", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	a := emptyBox("a", ref)
	a.Spec.RequireCommands = []string{"python3", "git"}
	w.mustApply(registry.Box, a)
	w.waitBox("a", envv1alpha1.BoxPhase_BOX_PHASE_FAILED)
	stop := w.phases("c")
	must[envv1alpha1.RetryBoxResponse](t)(w.as(workstream).retry.RetryBox(t.Context(), connect.NewRequest(&envv1alpha1.RetryBoxRequest{Project: "web", Name: "a"})))
	w.advance(apiserver.StepRetryFirst + time.Minute)
	w.waitSettled()
	if got := stop(); slices.ContainsFunc(got, func(p envv1alpha1.BoxPhase) bool { return p != envv1alpha1.BoxPhase_BOX_PHASE_READY }) {
		t.Errorf("the READY box went through %v while another was retried", got)
	}
	if n := h.count("box-c"); n != 1 {
		t.Errorf("the READY box was looked up %d times, want once, as it started", n)
	}
}

// TestAWarmImageAndItsBoxesBuildItOnce: the warm image of an image a box
// already built is that box's image, and a box asking for a warm image
// while its first build runs waits for that build: each image is built
// once.
func TestAWarmImageAndItsBoxesBuildItOnce(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver())
	const python, node = "registry.example.com/python:3.12", "registry.example.com/node:22"
	w.fake.SetImage(python, provider.ImageConfig{Digest: "sha256:p1", User: "root"})
	w.fake.SetImage(node, provider.ImageConfig{Digest: "sha256:n1", User: "root"})

	w.mustApply(registry.Box, emptyBox("early", python))
	early := w.waitBox("early", envv1alpha1.BoxPhase_BOX_PHASE_READY).GetStatus().GetImageGolden()
	w.mustApply(registry.WarmImage, warmImage("python", python))
	if got := w.waitWarmImage("python", ""); got != early {
		t.Errorf("the warm image of python is %q, want the box's %q", got, early)
	}

	w.waitSettled()
	release := w.fake.HoldBuilds()
	defer release()
	w.mustApply(registry.WarmImage, warmImage("node", node))
	testutil.Eventually(t, "node's first build running", func() (bool, string) {
		e := w.warmEntry("node")
		return e.GetNext() != "", fmt.Sprint(e)
	})
	w.mustApply(registry.Box, emptyBox("during", node))
	w.waitBox("during", envv1alpha1.BoxPhase_BOX_PHASE_BUILDING)
	release()
	during := w.waitBox("during", envv1alpha1.BoxPhase_BOX_PHASE_READY).GetStatus().GetImageGolden()
	if got := w.waitWarmImage("node", ""); got != during {
		t.Errorf("the warm image of node is %q, want the box's %q", got, during)
	}
	if n := len(w.fake.Builds()); n != 2 {
		t.Errorf("%d builds of two images, want one each", n)
	}
}

// TestAWarmImageListedAgainIsServedAgain: an image taken out of the set
// while a box is made of it, and listed again, is served again: a box of
// it is made of it, with no build.
func TestAWarmImageListedAgainIsServedAgain(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver())
	const ref = "registry.example.com/python:3.12"
	w.fake.SetImage(ref, provider.ImageConfig{Digest: "sha256:p1", User: "root"})
	w.mustApply(registry.WarmImage, warmImage("python", ref))
	golden := w.waitWarmImage("python", "")
	w.mustApply(registry.Box, emptyBox("first", ref))
	w.waitBox("first", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	if _, err := w.asSystem().generic.Delete(t.Context(), registry.WarmImage, client.Key{Project: "web", Name: "python"}); err != nil {
		t.Fatal(err)
	}
	w.waitLetGo(golden)

	builds := len(w.fake.Builds())
	w.mustApply(registry.WarmImage, warmImage("python", ref))
	if got := w.waitWarmImage("python", ""); got != golden {
		t.Errorf("the image listed again is served by %q, want %q", got, golden)
	}
	if g := mustGolden(w, golden); g.GetMetadata().GetAnnotations()[registry.Domain+"/warm-dropped"] != "" {
		t.Errorf("the image listed again is still let go: %v", g.GetMetadata().GetAnnotations())
	}
	w.mustApply(registry.Box, emptyBox("again", ref))
	if got := w.waitBox("again", envv1alpha1.BoxPhase_BOX_PHASE_READY).GetStatus().GetImageGolden(); got != golden {
		t.Errorf("a box of the image listed again is made of %q, want %q", got, golden)
	}
	if n := len(w.fake.Builds()); n != builds {
		t.Errorf("%d builds once the image was listed again, want none", n-builds)
	}
}

// TestAFailedRebuildKeepsTheOldImageServing: an image whose tag moved and
// whose new image did not build keeps the old one serving, says why, and
// is built again once its backoff passes.
func TestAFailedRebuildKeepsTheOldImageServing(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver())
	const ref = "registry.example.com/python:3.12"
	w.fake.SetImage(ref, provider.ImageConfig{Digest: "sha256:p1", User: "root"})
	w.mustApply(registry.WarmImage, warmImage("python", ref))
	old := w.waitWarmImage("python", "")

	w.fake.FailBuilds(errors.New("the registry refused the push"))
	w.fake.SetImage(ref, provider.ImageConfig{Digest: "sha256:p2", User: "root"})
	w.advance(apiserver.DefaultWarmSettle + time.Minute)
	testutil.Eventually(t, "the failed rebuild said", func() (bool, string) {
		e := w.warmEntry("python")
		return e.GetGolden() == old && e.GetNext() != "" && strings.Contains(e.GetMessage(), "did not build"), fmt.Sprint(e)
	})
	w.mustApply(registry.Box, emptyBox("dev", ref))
	if got := w.waitBox("dev", envv1alpha1.BoxPhase_BOX_PHASE_READY).GetStatus().GetImageGolden(); got != old {
		t.Errorf("a box made while the rebuild failed is made of %q, want the old image %q", got, old)
	}

	w.fake.FailBuilds(nil)
	w.advance(apiserver.GoldenRetryFirst + time.Minute)
	if g := mustGolden(w, w.waitWarmImage("python", old)); g.GetSpec().GetBoxImage().GetBaseImageDigest() != "sha256:p2" {
		t.Errorf("the image built once its backoff passed is of %q, want sha256:p2", g.GetSpec().GetBoxImage().GetBaseImageDigest())
	}
}

// TestAWarmImageFollowsItsProjectsTargets: a project that moves to
// another target has its images built there and let go of on the one it
// left; a project placed nowhere has its WarmImages say so, and holds
// none of their looks' records.
func TestAWarmImageFollowsItsProjectsTargets(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver(), worldOption{second: true})
	const ref = "registry.example.com/python:3.12"
	w.fake.SetImage(ref, provider.ImageConfig{Digest: "sha256:p1", User: "root"})
	w.fake2.SetImage(ref, provider.ImageConfig{Digest: "sha256:p1", User: "root"})
	w.mustApply(registry.WarmImage, warmImage("python", ref))
	onT1 := w.waitWarmImage("python", "")

	w.mustApply(registry.Placement, placement("web", "t2"))
	testutil.Eventually(t, "the image built on t2 alone", func() (bool, string) {
		st := w.warmImageOf("python").GetStatus()
		ts := st.GetTargets()
		return len(ts) == 1 && ts[0].GetTarget() == "t2" && ts[0].GetGolden() != "" &&
			condition(st.GetConditions(), apiserver.WarmImageReady).GetStatus() == metav1.ConditionStatus_CONDITION_STATUS_TRUE, fmt.Sprint(st)
	})
	testutil.Eventually(t, "the image on t1 let go", func() bool { _, ok := w.golden(onT1); return !ok })

	if _, err := w.asSystem().generic.Delete(t.Context(), registry.Placement, client.Key{Name: "web"}); err != nil {
		t.Fatal(err)
	}
	testutil.Eventually(t, "the WarmImage of a project placed nowhere", func() (bool, string) {
		st := w.warmImageOf("python").GetStatus()
		r := condition(st.GetConditions(), apiserver.WarmImageReady)
		return len(st.GetTargets()) == 0 && r.GetStatus() == metav1.ConditionStatus_CONDITION_STATUS_FALSE && r.GetReason() == "Unplaced", fmt.Sprint(st)
	})
	testutil.Eventually(t, "the looks' records gone", func() (bool, string) {
		objs, _, err := w.store.List(t.Context(), store.ListOptions{Kind: "WarmImageLook", Project: "web"})
		return err == nil && len(objs) == 0, fmt.Sprint(len(objs), err)
	})

	u := newWorld(t, worldOption{unplaced: true})
	u.mustApply(registry.WarmImage, warmImage("python", ref))
	testutil.Eventually(t, "a WarmImage of a project never placed", func() (bool, string) {
		r := condition(u.warmImageOf("python").GetStatus().GetConditions(), apiserver.WarmImageReady)
		return r.GetReason() == "Unplaced", fmt.Sprint(r)
	})
}

// TestWarmImagesWrittenWhileNoControllerRan: a tower started over a store
// written while none of its controllers ran builds the images listed
// meanwhile, keeps what it built before, and finds a tag moved meanwhile
// once warm_settle has passed since it last looked.
func TestWarmImagesWrittenWhileNoControllerRan(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver())
	const python, node = "registry.example.com/python:3.12", "registry.example.com/node:22"
	w.fake.SetImage(python, provider.ImageConfig{Digest: "sha256:p1", User: "root"})
	w.fake.SetImage(node, provider.ImageConfig{Digest: "sha256:n1", User: "root"})
	w.mustApply(registry.WarmImage, warmImage("python", python))
	old := w.waitWarmImage("python", "")
	builds := len(w.fake.Builds())

	w.cfg.DisableControllers = true
	w.restart()
	w.mustApply(registry.WarmImage, warmImage("node", node))
	w.fake.SetImage(python, provider.ImageConfig{Digest: "sha256:p2", User: "root"})
	w.cfg.DisableControllers = false
	w.restart()

	w.waitWarmImage("node", "")
	w.waitSettled()
	if e := w.warmEntry("python"); e.GetGolden() != old || e.GetNext() != "" {
		t.Errorf("python within warm_settle of its last look: %v, want %s kept, nothing built", e, old)
	}
	w.advance(apiserver.DefaultWarmSettle + time.Minute)
	w.waitWarmImage("python", old)
	if n := len(w.fake.Builds()) - builds; n != 2 {
		t.Errorf("%d builds after the restart, want node's and python's moved tag's", n)
	}
}

// looks are the records of the looks at the images of project web's
// WarmImages, by name, as stored.
func (w *world) looks() map[string]string {
	w.t.Helper()
	objs, _, err := w.store.List(w.t.Context(), store.ListOptions{Kind: "WarmImageLook", Project: "web"})
	if err != nil {
		w.t.Fatal(err)
	}
	out := map[string]string{}
	for _, o := range objs {
		out[o.Name] = string(o.Data)
	}
	return out
}

// TestTwoTagsOfOneImageShareItsGolden: two WarmImages whose tags name the
// same image are both served by its one golden, both Ready, and looked at
// once each warm_settle; one taken out leaves the other served as it was.
func TestTwoTagsOfOneImageShareItsGolden(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver())
	const short, long = "registry.example.com/python:3.12", "registry.example.com/python:3.12-bookworm"
	w.fake.SetImage(short, provider.ImageConfig{Digest: "sha256:p1", User: "root"})
	w.fake.SetImage(long, provider.ImageConfig{Digest: "sha256:p1", User: "root"})
	w.mustApply(registry.WarmImage, warmImage("short", short))
	w.mustApply(registry.WarmImage, warmImage("long", long))
	golden := w.waitWarmImage("short", "")
	if got := w.waitWarmImage("long", ""); got != golden {
		t.Errorf("the two tags of one image are served by %s and %s, want one golden", golden, got)
	}
	for _, name := range []string{"short", "long"} {
		testutil.Eventually(t, name+" Ready", func() (bool, string) {
			c := condition(w.warmImageOf(name).GetStatus().GetConditions(), apiserver.WarmImageReady)
			return c.GetStatus() == metav1.ConditionStatus_CONDITION_STATUS_TRUE, fmt.Sprint(c)
		})
	}
	w.waitSettled()
	before := w.looks()
	w.advance(apiserver.DefaultWarmSettle / 4)
	if after := w.looks(); !maps.Equal(before, after) || len(after) != 2 {
		t.Errorf("the looks within warm_settle of the last: %v, then %v; want two, unchanged", before, after)
	}

	if _, err := w.asSystem().generic.Delete(t.Context(), registry.WarmImage, client.Key{Project: "web", Name: "short"}); err != nil {
		t.Fatal(err)
	}
	w.waitSettled()
	if e := w.warmEntry("long"); e.GetGolden() != golden || e.GetNext() != "" {
		t.Errorf("the tag left once the other was taken out: %v, want served by %s", e, golden)
	}
	if g := mustGolden(w, golden); g.GetMetadata().GetAnnotations()[registry.Domain+"/warm-dropped"] != "" ||
		strings.Contains(g.GetMetadata().GetAnnotations()[registry.Domain+"/warm-image-key"], ",") {
		t.Errorf("the golden left to one tag: %v, want kept, for that tag alone", g.GetMetadata().GetAnnotations())
	}
	before = w.looks()
	w.advance(apiserver.DefaultWarmSettle / 4)
	if after := w.looks(); !maps.Equal(before, after) || len(after) != 1 {
		t.Errorf("the looks once one tag was taken out: %v, then %v; want one, unchanged", before, after)
	}
}

// TestTheLooksOfATargetGoWithIt: the records of the looks at a project's
// images on a target go with the target, those of its other targets kept.
func TestTheLooksOfATargetGoWithIt(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver(), worldOption{second: true})
	const ref = "registry.example.com/python:3.12"
	w.fake.SetImage(ref, provider.ImageConfig{Digest: "sha256:p1", User: "root"})
	w.fake2.SetImage(ref, provider.ImageConfig{Digest: "sha256:p1", User: "root"})
	pl := placement("web", "t1")
	pl.Spec.SecondaryTargets = []string{"t2"}
	w.mustApply(registry.Placement, pl)
	w.mustApply(registry.WarmImage, warmImage("python", ref))
	testutil.Eventually(t, "the image looked at on both targets", func() (bool, string) {
		looks := w.looks()
		return len(looks) == 2, fmt.Sprint(looks)
	})
	if _, err := w.asSystem().generic.Delete(t.Context(), registry.Target, client.Key{Name: "t2"}); err != nil {
		t.Fatal(err)
	}
	testutil.Eventually(t, "t2 gone", func() bool {
		_, err := w.get(registry.Target, "", "t2")
		return connect.CodeOf(err) == connect.CodeNotFound
	})
	if looks := w.looks(); len(looks) != 1 || slices.ContainsFunc(slices.Collect(maps.Keys(looks)), func(n string) bool { return strings.HasPrefix(n, "t2/") }) {
		t.Errorf("the looks once t2 went: %v, want t1's alone", looks)
	}
}
