package apiserver_test

import (
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	"github.com/YukinaMochizuki/tower/internal/apiserver"
	"github.com/YukinaMochizuki/tower/internal/client"
	"github.com/YukinaMochizuki/tower/internal/imageregistry/registrytest"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

const gib = 1 << 30

// registryWorld is a world whose apiserver prunes reg, by a budget of 10Gi
// brought down to 8Gi.
type registryWorld struct {
	*world
	reg  *registrytest.Registry
	logs *syncBuffer
}

func newRegistryWorld(t *testing.T, mode apiserver.RegistryGCMode) registryWorld {
	t.Helper()
	reg, logs := registrytest.New(t), &syncBuffer{}
	w := newWorld(t, worldOption{config: func(c *apiserver.Config) {
		c.Registry, c.RegistryPlainHTTP = reg.Host, true
		c.Logger = slog.New(slog.NewTextHandler(logs, nil))
		c.SystemImage = reg.Host + "/tower/system@" + digest.FromString("system").String()
		c.RegistryGC = apiserver.RegistryGC{Mode: mode, Secret: "push", Budget: 10 * gib, BudgetLow: 8 * gib}
	}})
	w.mustApply(registry.Project, project("system"))
	w.mustApply(registry.Secret, secret("system", "push", map[string]string{"username": registrytest.Username, "password": registrytest.Password}))
	// The first look came before the login did.
	w.advance(time.Hour)
	return registryWorld{world: w, reg: reg, logs: logs}
}

// boxGolden makes a box of an image of its own, pushes that image, of a
// layer of size, and returns its golden and digest.
func (w registryWorld) boxGolden(name string, size int64) (golden string, d digest.Digest) {
	w.t.Helper()
	w.mustApply(registry.Box, emptyBox(name, "docker.io/library/"+name+":1"))
	golden = w.waitBox(name, envv1alpha1.BoxPhase_BOX_PHASE_READY).GetStatus().GetImageGolden()
	g, _ := w.golden(golden)
	_, dgst, _ := strings.Cut(g.GetStatus().GetArtifact(), "@")
	d = digest.Digest(dgst)
	w.reg.Push("web/box", d, []string{"build-" + name}, registrytest.Layer("under "+name, size), registrytest.Layer("top of "+name, 1))
	return golden, d
}

func (w registryWorld) deleteBox(name string) {
	w.t.Helper()
	if _, err := w.asSystem().generic.Delete(w.t.Context(), registry.Box, client.Key{Project: "web", Name: name}); err != nil {
		w.t.Fatal(err)
	}
	w.waitSettled()
}

// look has tower look at the registry again, and again at what that left
// waiting.
func (w registryWorld) look() {
	w.t.Helper()
	w.advance(apiserver.RegistryGCEvery)
	w.advance(2 * time.Minute)
	w.advance(2 * time.Minute)
}

// pass has d go by, looked at at least once each RegistryLookGap.
func (w registryWorld) pass(d time.Duration) {
	w.t.Helper()
	for step := apiserver.RegistryLookGap - time.Hour; d > 0; d -= step {
		w.advance(min(d, step))
	}
}

func (w registryWorld) waitGone(what string, d digest.Digest) {
	w.t.Helper()
	testutil.Eventually(w.t, what+" deleted from the registry", func() (bool, string) {
		return !w.reg.Holds("web/box", d), fmt.Sprint(w.reg.Deletes())
	})
}

// TestAnImageNothingNamesGoesAfterAWhile: an image nothing names goes once
// tower has seen it so for RegistryUnnamedKeptFor, across a restart; one a
// box is made of, one of a repository that holds no box images, and one
// named by its tag through another name of the registry stay.
func TestAnImageNothingNamesGoesAfterAWhile(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCDelete)
	_, used := w.boxGolden("used", gib)
	orphan := w.reg.Push("web/box", "", []string{"build-1", "build-2"}, registrytest.Layer("orphan", gib))
	other := w.reg.Push("tower/system", "", []string{"v0"}, registrytest.Layer("old system", gib))
	byTag := w.reg.Push("lib/box", "", []string{"v1"}, registrytest.Layer("by tag", gib))
	w.mustApply(registry.Box, emptyBox("bytag", "registry.example.com:5443/lib/box:v1"))
	w.waitBox("bytag", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	w.look()
	w.pass(apiserver.RegistryUnnamedKeptFor - 3*time.Hour)
	w.restart()
	w.look()
	if !w.reg.Holds("web/box", orphan) {
		t.Fatal("an image nothing names went before RegistryUnnamedKeptFor")
	}
	w.look()
	w.look()
	w.waitGone("the orphan", orphan)
	if !w.reg.Holds("web/box", used) || !w.reg.Holds("tower/system", other) || !w.reg.Holds("lib/box", byTag) {
		t.Errorf("deleted %v; want the orphan alone", w.reg.Deletes())
	}
}

// TestAnImageNamedAgainStartsOver: an image named and then not again is
// kept RegistryUnnamedKeptFor from then.
func TestAnImageNamedAgainStartsOver(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCDelete)
	d := w.reg.Push("web/box", "", []string{"build-1"}, registrytest.Layer("x", gib))
	w.look()
	w.pass(apiserver.RegistryUnnamedKeptFor / 2)
	w.mustApply(registry.Box, emptyBox("dev", w.reg.Host+"/web/box@"+d.String()))
	w.waitBox("dev", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	w.look()
	w.deleteBox("dev")
	w.look()
	w.pass(apiserver.RegistryUnnamedKeptFor * 3 / 4)
	if !w.reg.Holds("web/box", d) {
		t.Fatal("an image unnamed anew went by when it was unnamed before")
	}
	w.pass(apiserver.RegistryUnnamedKeptFor / 4)
	w.look()
	w.waitGone("the image", d)
}

// TestTheRegistryOverBudgetLosesTheLeastRecentlyUsed: over the budget, the
// goldens nothing references go, the one used longest ago first, until the
// registry would hold the low mark, and then their images, across a
// restart; one a box is made of stays, however old, and so do all under the
// budget, however idle, and an unnamed image keeps its 7 days.
func TestTheRegistryOverBudgetLosesTheLeastRecentlyUsed(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCDelete)
	kept, keptImage := w.boxGolden("kept", 2*gib)
	var goldens []string
	var images []digest.Digest
	for _, n := range []string{"a", "b", "c"} {
		w.advance(time.Hour)
		g, d := w.boxGolden(n, 2*gib)
		goldens, images = append(goldens, g), append(images, d)
		w.deleteBox(n)
	}
	w.look()
	w.advance(30 * 24 * time.Hour)
	if left := w.goldensLeft(goldens...); len(left) != 3 {
		t.Fatalf("under the budget, goldens %v left, want all three", left)
	}
	// a's build left the image it is FROM.
	from := w.reg.Push("web/box", "", []string{"build-from-a"}, registrytest.Layer("under a", 2*gib))
	_, big := w.boxGolden("big", 3*gib)
	w.advance(apiserver.RegistryGCEvery)
	w.restart()
	w.look()
	w.waitGone("a's image", images[0])
	w.waitGone("b's image", images[1])
	w.look()
	if left, want := w.goldensLeft(append(goldens, kept)...), []string{goldens[2], kept}; !slices.Equal(left, want) {
		t.Errorf("goldens %v left, want %v", left, want)
	}
	for what, d := range map[string]digest.Digest{"kept": keptImage, "c": images[2], "big": big, "what a's was FROM": from} {
		if !w.reg.Holds("web/box", d) {
			t.Errorf("the image of %s is gone", what)
		}
	}
	// Asked for again, an evicted image is built again.
	w.mustApply(registry.Box, emptyBox("a", "docker.io/library/a:1"))
	w.waitBox("a", envv1alpha1.BoxPhase_BOX_PHASE_READY)
}

// TestAGoldenUsedAsItIsEvictedStays: a box made of a golden between its
// being read to go and its going keeps it, and its image.
func TestAGoldenUsedAsItIsEvictedStays(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCDelete)
	golden, image := w.boxGolden("a", 11*gib)
	reading, used := make(chan struct{}), make(chan struct{})
	var once sync.Once
	w.srv.SetBeforeImageEvict(func() {
		once.Do(func() { close(reading) })
		<-used
	})
	w.deleteBox("a")
	w.clock.Advance(apiserver.RegistryGCEvery)
	select {
	case <-reading:
	case <-time.After(testutil.Wait):
		t.Fatal("the golden over the budget was not to go")
	}
	w.mustApply(registry.Box, emptyBox("b", "docker.io/library/a:1"))
	w.waitBox("b", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	close(used)
	w.look()
	// One evicted would be there too, made again for the box.
	if strings.Contains(w.logs.String(), "evicted a box image's golden") || len(w.goldensLeft(golden)) != 1 || !w.reg.Holds("web/box", image) {
		t.Errorf("what a box was made of went; deleted %v", w.reg.Deletes())
	}
	if n := strings.Count(w.logs.String(), "hold less than the registry's budget needs freed"); n != 1 {
		t.Errorf("said %d times that too little may go, want once", n)
	}
}

// TestAnImageADockerfileNamesStays: a box's or a WarmImage's Dockerfile
// names the images it is built FROM.
func TestAnImageADockerfileNamesStays(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCDelete)
	byBox := w.reg.Push("lib/box", "", []string{"v1"}, registrytest.Layer("x", gib))
	byWarm := w.reg.Push("lib/box", "", []string{"v2"}, registrytest.Layer("y", gib))
	orphan := w.reg.Push("lib/box", "", []string{"v3"}, registrytest.Layer("z", gib))
	box := emptyBox("dev", "")
	box.Spec.ImageBuild = &envv1alpha1.ImageBuild{Dockerfile: "FROM registry.example.com:5443/lib/box@" + byBox.String() + "\n"}
	w.mustApply(registry.Box, box)
	w.mustApply(registry.WarmImage, &envv1alpha1.WarmImage{
		Metadata: &metav1.ObjectMeta{Project: "web", Name: "base"},
		Spec:     &envv1alpha1.WarmImageSpec{ImageBuild: &envv1alpha1.ImageBuild{Dockerfile: "FROM alpine\nCOPY --from=registry.example.com:5443/lib/box:v2 /a /a\n"}},
	})
	w.look()
	w.pass(apiserver.RegistryUnnamedKeptFor)
	w.look()
	if w.reg.Holds("lib/box", orphan) || !w.reg.Holds("lib/box", byBox) || !w.reg.Holds("lib/box", byWarm) {
		t.Errorf("deleted %v; want the orphan alone", w.reg.Deletes())
	}
}

// TestDaysTowerDidNotLookDoNotCount: an image named while the registry
// could not be read is not taken for unnamed all along.
func TestDaysTowerDidNotLookDoNotCount(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCDelete)
	d := w.reg.Push("web/box", "", []string{"build-1"}, registrytest.Layer("x", gib))
	w.look()
	w.advance(apiserver.RegistryUnnamedKeptFor)
	w.look()
	if !w.reg.Holds("web/box", d) {
		t.Fatal("an image went after days tower did not look at the registry")
	}
	w.pass(apiserver.RegistryUnnamedKeptFor)
	w.look()
	w.waitGone("the image", d)
}

// TestABuildHoldsItsProjectsImages: no image of a project goes while one is
// built there, which may be pushing it again.
func TestABuildHoldsItsProjectsImages(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCDelete)
	d := w.reg.Push("web/box", "", []string{"build-1"}, registrytest.Layer("x", gib))
	w.look()
	release := w.fake.HoldBuilds()
	defer release()
	w.mustApply(registry.Box, emptyBox("dev", "docker.io/library/dev:1"))
	testutil.Eventually(t, "the box's image building", func() bool {
		return w.box("dev").GetStatus().GetPhase() == envv1alpha1.BoxPhase_BOX_PHASE_BUILDING
	})
	for range 9 {
		looks := w.looks()
		w.clock.Advance(apiserver.RegistryLookGap - time.Hour)
		testutil.Eventually(t, "the registry looked at", func() bool {
			w.clock.Advance(time.Minute)
			return w.looks() > looks
		})
	}
	if !w.reg.Holds("web/box", d) {
		t.Fatal("an image went while its project built one")
	}
	release()
	w.waitBox("dev", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	w.look()
	w.waitGone("the image", d)
}

// looks is how often tower has looked at the registry.
func (w registryWorld) looks() int {
	return strings.Count(w.logs.String(), "looked at the registry")
}

// TestARegistryThatFailsLosesNothing: a look whose listing fails deletes
// nothing, and one after it goes on.
func TestARegistryThatFailsLosesNothing(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCDelete)
	first := w.reg.Push("a/box", "", []string{"build-1"}, registrytest.Layer("x", gib))
	w.reg.Push("b/box", "", []string{"build-1"}, registrytest.Layer("y", gib))
	w.look()
	w.pass(apiserver.RegistryUnnamedKeptFor - 12*time.Hour)
	var failed atomic.Int32
	w.reg.Fail(func(r *http.Request) bool {
		if !strings.HasPrefix(r.URL.Path, "/v2/b/box/tags") {
			return false
		}
		failed.Add(1)
		return true
	})
	// The second look starts only once the first has ended.
	w.clock.Advance(12 * time.Hour)
	for looks := int32(1); looks <= 2; looks++ {
		testutil.Eventually(t, "a look failed", func() bool {
			if failed.Load() >= looks {
				return true
			}
			w.clock.Advance(time.Minute)
			return false
		})
	}
	if got := w.reg.Deletes(); len(got) != 0 {
		t.Fatalf("a look that failed deleted %v", got)
	}
	w.reg.Fail(nil)
	testutil.Eventually(t, "both images deleted", func() (bool, string) {
		w.clock.Advance(time.Minute)
		return !w.reg.Holds("a/box", first) && len(w.reg.Deletes()) == 2, fmt.Sprint(w.reg.Deletes())
	})
}

// TestAReportDeletesNothing: report mode says what would go and deletes no
// image and no golden, over the budget or not; the days it counts stand
// once tower deletes, and what it said would be evicted is not taken for
// evicted.
func TestAReportDeletesNothing(t *testing.T) {
	t.Parallel()
	w := newRegistryWorld(t, apiserver.RegistryGCReport)
	g, image := w.boxGolden("a", 20*gib)
	w.deleteBox("a")
	orphan := w.reg.Push("web/box", "", []string{"build-1"}, registrytest.Layer("x", gib))
	w.look()
	w.pass(apiserver.RegistryUnnamedKeptFor)
	w.look()
	if got := w.reg.Deletes(); len(got) != 0 {
		t.Errorf("report mode deleted %v", got)
	}
	if left := w.goldensLeft(g); len(left) != 1 {
		t.Error("report mode evicted a golden")
	}
	logs := w.logs.String()
	for _, d := range []digest.Digest{image, orphan} {
		if n := strings.Count(logs, `msg="would delete an image" repositories=web/box digest=`+d.String()); n != 1 {
			t.Errorf("said %d times that %s would go, want once", n, d)
		}
	}
	w.cfg.RegistryGC.Mode, w.cfg.RegistryGC.Budget = apiserver.RegistryGCDelete, 100*gib
	w.restart()
	w.look()
	w.waitGone("the image unnamed for days", orphan)
	if !w.reg.Holds("web/box", image) || len(w.goldensLeft(g)) != 1 {
		t.Errorf("under the new budget, what a report would have evicted went; deleted %v", w.reg.Deletes())
	}
}
