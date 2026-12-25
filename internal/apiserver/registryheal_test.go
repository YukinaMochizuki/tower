package apiserver_test

import (
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	"github.com/YukinaMochizuki/tower/internal/apiserver"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

const (
	saidLost       = "deleted a golden whose image the registry lost"
	saidLostInUse  = "the registry lost the image of a golden a box uses, which keeps the golden"
	saidLostReport = "would delete a golden whose image the registry lost"
)

// report has the target report now, saying whether it pushed every image.
func (w registryWorld) report(pushed bool) {
	w.t.Helper()
	w.fake.SetImagesPushed(pushed)
	if err := w.fake.Report(w.t.Context()); err != nil {
		w.t.Fatal(err)
	}
	w.waitSettled()
}

// said is how often the log says msg of the golden.
func (w registryWorld) said(msg, golden string) (n int) {
	for l := range strings.Lines(w.logs.String()) {
		if strings.Contains(l, msg) && strings.Contains(l, " name="+golden+" ") {
			n++
		}
	}
	return n
}

func (w registryWorld) uid(golden string) string {
	w.t.Helper()
	g, _ := w.golden(golden)
	return g.GetMetadata().GetUid()
}

// TestAGoldenWhoseImageIsLostIsBuiltAgain: a golden whose image the
// registry lost goes, so a box asking for its image has it built again;
// one whose image is there, listed or not, stays, and so does one whose
// image a single look did not find.
func TestAGoldenWhoseImageIsLostIsBuiltAgain(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCDelete)
	lost, image := w.boxGolden("lost", gib)
	held, _ := w.boxGolden("held", gib)
	unlisted, untagged := w.boxGolden("unlisted", gib)
	for _, n := range []string{"lost", "held", "unlisted"} {
		w.deleteBox(n)
	}
	w.reg.Lose("web/box", image)
	w.reg.Lose("web/box", untagged)
	w.reg.Push("web/box", untagged, nil)
	w.advance(apiserver.LostImageAfter)
	w.report(true)
	w.look()
	if w.reg.Push("web/box", image, []string{"build-lost"}); len(w.goldensLeft(lost)) != 1 {
		t.Fatal("the golden went by one look, which may be of a registry without its disk")
	}
	w.look()
	w.reg.Lose("web/box", image)
	w.look()
	if len(w.goldensLeft(lost)) != 1 {
		t.Fatal("the golden went by two looks with its image found in between")
	}
	w.look()
	if left := w.goldensLeft(lost, held, unlisted); len(left) != 2 || left[0] != held || left[1] != unlisted {
		t.Fatalf("goldens %v left, want all but %s", left, lost)
	}
	if n := w.said(saidLost, lost); n != 1 {
		t.Errorf("said %d times that the golden went, want once", n)
	}
	w.mustApply(registry.Box, emptyBox("lost", "docker.io/library/lost:1"))
	w.waitBox("lost", envv1alpha1.BoxPhase_BOX_PHASE_READY)
}

// TestAnImageNotPushedYetIsNotLost: a golden the registry has no image of
// stays while its target still pushes, and while the target last said it
// had pushed everything too soon after the golden was ready.
func TestAnImageNotPushedYetIsNotLost(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCDelete)
	golden, image := w.boxGolden("a", gib)
	w.reg.Lose("web/box", image)
	w.deleteBox("a")
	stays := func(when string) {
		t.Helper()
		w.look()
		w.look()
		if len(w.goldensLeft(golden)) != 1 {
			t.Fatalf("the golden went %s", when)
		}
	}
	stays("with nothing said of what is pushed")
	w.report(false)
	stays("while its target pushes")
	w.report(true)
	w.look()
	w.look()
	if len(w.goldensLeft(golden)) != 0 {
		t.Fatal("the golden stayed once its target had pushed everything")
	}

	golden, image = w.boxGolden("b", gib)
	w.reg.Lose("web/box", image)
	w.deleteBox("b")
	w.advance(apiserver.LostImageAfter / 2)
	w.report(true)
	w.advance(apiserver.LostImageAfter)
	stays("by a report from too soon after it was ready")
}

// TestALostImageStillRunIsLeft: the golden of a box that runs, stopped, or
// waits to start again stays, which is said once, and goes once the box has.
func TestALostImageStillRunIsLeft(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCDelete)
	golden, image := w.boxGolden("a", gib)
	was := w.uid(golden)
	w.reg.Lose("web/box", image)
	w.advance(apiserver.LostImageAfter)
	w.report(true)
	w.deleteBox("a")
	w.mustApply(registry.Box, emptyBox("b", "docker.io/library/a:1"))
	w.waitBox("b", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	stays := func(want envv1alpha1.BoxPhase) {
		t.Helper()
		if p := w.box("b").GetStatus().GetPhase(); w.uid(golden) != was || p != want {
			t.Fatalf("the golden of a box went, or the box is %v, want %v", p, want)
		}
	}
	w.look()
	stays(envv1alpha1.BoxPhase_BOX_PHASE_READY)
	// Unused for hours, the box stops as the next look is due.
	w.look()
	stays(envv1alpha1.BoxPhase_BOX_PHASE_STOPPED)
	w.look()
	stays(envv1alpha1.BoxPhase_BOX_PHASE_STOPPED)
	w.fake.FillTarget("no node has room")
	stopped := emptyBox("b", "docker.io/library/a:1")
	stopped.Spec.RunState = envv1alpha1.RunState_RUN_STATE_STOPPED
	w.mustApply(registry.Box, stopped)
	w.waitSettled()
	w.mustApply(registry.Box, emptyBox("b", "docker.io/library/a:1"))
	w.waitBox("b", envv1alpha1.BoxPhase_BOX_PHASE_STARTING)
	w.look()
	stays(envv1alpha1.BoxPhase_BOX_PHASE_STARTING)
	if n := w.said(saidLostInUse, golden); n != 1 {
		t.Errorf("said %d times that the image is lost, want once", n)
	}
	w.deleteBox("b")
	w.look()
	if len(w.goldensLeft(golden)) != 0 {
		t.Error("the golden stayed with nothing made of it")
	}
}

// TestABoxStuckOnALostImageHasItBuilt: a box whose instance never ran, as
// its image cannot be pulled, does not hold the golden, and is made of the
// image built again, whatever its digest.
func TestABoxStuckOnALostImageHasItBuilt(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCDelete)
	w.fake.FailBoot("box-a", "pulling its image: not found")
	w.mustApply(registry.Box, emptyBox("a", "docker.io/library/a:1"))
	golden := w.waitBox("a", envv1alpha1.BoxPhase_BOX_PHASE_FAILED).GetStatus().GetImageGolden()
	first, _ := w.golden(golden)
	w.fake.SetBuildSalt("packages of today")
	w.advance(apiserver.LostImageAfter)
	w.report(true)
	w.look()
	w.look()
	testutil.Eventually(t, "the box's instance made of the image built again", func() bool {
		g, _ := w.golden(golden)
		in, _ := w.instance("box-a")
		art := g.GetStatus().GetArtifact()
		return art != "" && art != first.GetStatus().GetArtifact() && in.GetSpec().GetImage() == art
	})
	w.fake.FailBoot("box-a", "")
	w.waitBox("a", envv1alpha1.BoxPhase_BOX_PHASE_READY)
}

// TestABoxThatRanOnALostImageKeepsItsInstance: a box whose instance ran
// while its image was built again, as another, keeps that instance however
// it stops and starts, its checkouts under way or made.
func TestABoxThatRanOnALostImageKeepsItsInstance(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCDelete)
	w.fake.FillTarget("no node has room")
	w.mustApply(registry.Box, emptyBox("a", "docker.io/library/a:1"))
	golden := w.waitBox("a", envv1alpha1.BoxPhase_BOX_PHASE_STARTING).GetStatus().GetImageGolden()
	was := w.uid(golden)
	in, _ := w.instance("box-a")
	w.advance(apiserver.LostImageAfter)
	w.report(true)
	w.look()
	w.fake.SetBuildSalt("packages of today")
	build := w.fake.HoldBuilds()
	defer build()
	w.clock.Advance(apiserver.RegistryGCEvery)
	testutil.Eventually(t, "the image being built again", func() bool {
		uid := w.uid(golden)
		return uid != "" && uid != was
	})
	w.fake.FillTarget("")
	testutil.Eventually(t, "the instance running", func() bool {
		in, _ := w.instance("box-a")
		return in.GetStatus().GetPhase() == envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING
	})

	reached, checkout := make(chan struct{}), make(chan struct{})
	var once, end sync.Once
	release := func() { end.Do(func() { close(checkout) }) }
	defer release()
	w.fake.OnExec(func(provider.ExecRequest) (int, bool) {
		once.Do(func() { close(reached) })
		<-checkout
		return 0, false
	})
	build()
	select {
	case <-reached:
	case <-time.After(testutil.Wait):
		t.Fatal("the box was not checked out")
	}
	stopAndStart := func(when string, started envv1alpha1.BoxPhase) {
		t.Helper()
		b := emptyBox("a", "docker.io/library/a:1")
		b.Spec.RunState = envv1alpha1.RunState_RUN_STATE_STOPPED
		w.mustApply(registry.Box, b)
		w.waitBox("a", envv1alpha1.BoxPhase_BOX_PHASE_STOPPED)
		w.mustApply(registry.Box, emptyBox("a", "docker.io/library/a:1"))
		w.waitBox("a", started)
		if now, _ := w.instance("box-a"); now.GetMetadata().GetUid() != in.GetMetadata().GetUid() {
			t.Fatalf("the box's instance was made again %s", when)
		}
	}
	stopAndStart("while checked out", envv1alpha1.BoxPhase_BOX_PHASE_STARTING)
	release()
	w.waitBox("a", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	stopAndStart("with its work in it", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	if g, _ := w.golden(golden); g.GetStatus().GetArtifact() == in.GetSpec().GetImage() {
		t.Error("the image was built again as it was, which tests nothing")
	}
}

// TestABoxStartedAsItsGoldenWouldGoKeepsIt: a box whose instance starts
// while the registry is asked about its image keeps the golden.
func TestABoxStartedAsItsGoldenWouldGoKeepsIt(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCDelete)
	w.fake.FailBoot("box-a", "pulling its image: timeout")
	w.mustApply(registry.Box, emptyBox("a", "docker.io/library/a:1"))
	golden := w.waitBox("a", envv1alpha1.BoxPhase_BOX_PHASE_FAILED).GetStatus().GetImageGolden()
	was := w.uid(golden)
	g, _ := w.golden(golden)
	_, image, _ := strings.Cut(g.GetStatus().GetArtifact(), "@")
	w.advance(apiserver.LostImageAfter)
	w.report(true)
	w.look()
	asking, started := make(chan struct{}), make(chan struct{})
	var once sync.Once
	w.reg.Fail(func(r *http.Request) bool {
		if strings.HasSuffix(r.URL.Path, "/manifests/"+image) {
			once.Do(func() { close(asking) })
			<-started
		}
		return false
	})
	w.clock.Advance(apiserver.RegistryGCEvery)
	select {
	case <-asking:
	case <-time.After(testutil.Wait):
		t.Fatal("the registry was not asked about the image")
	}
	w.fake.FailBoot("box-a", "")
	w.waitBox("a", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	close(started)
	w.waitSettled()
	if w.uid(golden) != was || w.said(saidLostInUse, golden) != 1 {
		t.Error("the golden of a box that had started went")
	}
}

// TestAReportHealsNothing: report mode says once which golden lost its
// image, one a box used before too, and leaves it.
func TestAReportHealsNothing(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCReport)
	golden, image := w.boxGolden("a", gib)
	w.reg.Lose("web/box", image)
	w.advance(apiserver.LostImageAfter)
	w.report(true)
	w.mustApply(registry.Box, emptyBox("b", "docker.io/library/a:1"))
	w.waitBox("b", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	w.look()
	if w.said(saidLostInUse, golden) != 1 || w.said(saidLostReport, golden) != 0 {
		t.Error("the golden of a box in use was not said to stay")
	}
	w.deleteBox("a")
	w.deleteBox("b")
	w.look()
	w.look()
	if n := w.said(saidLostReport, golden); n != 1 || len(w.goldensLeft(golden)) != 1 {
		t.Errorf("said %d times that the golden would go, want once and the golden there", n)
	}
}

// TestAnImageThatCannotBeReadIsNotLost: an answer that is not "not there"
// loses no golden.
func TestAnImageThatCannotBeReadIsNotLost(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCDelete)
	golden, image := w.boxGolden("a", gib)
	w.reg.Lose("web/box", image)
	w.deleteBox("a")
	w.advance(apiserver.LostImageAfter)
	var failed atomic.Int32
	w.reg.Fail(func(r *http.Request) bool {
		if !strings.HasSuffix(r.URL.Path, "/manifests/"+image.String()) {
			return false
		}
		failed.Add(1)
		return true
	})
	w.report(true)
	testutil.Eventually(t, "looks failed for over an hour", func() bool {
		w.clock.Advance(10 * time.Minute)
		return failed.Load() >= 12
	})
	if len(w.goldensLeft(golden)) != 1 {
		t.Error("a golden went though the registry did not say its image is gone")
	}
}
