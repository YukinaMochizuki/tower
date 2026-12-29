package apiserver_test

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// setBoxLimits sets t1's box_cpu and box_memory, its boxes stopping after an
// hour unused.
func (w *world) setBoxLimits(tg *targetsv1alpha1.Target, cpu, memory string) {
	w.t.Helper()
	tg.Spec.Settings = &targetsv1alpha1.TargetSettings{IdleStopAfter: durationpb.New(time.Hour), BoxCpu: cpu, BoxMemory: memory}
	w.mustApply(registry.Target, tg)
	w.waitSettled()
}

// limitsOf is the CPU and memory of the instance the box named runs on, as
// "cpu/memory".
func (w *world) limitsOf(name string) string {
	w.t.Helper()
	in, ok := w.instance(w.box(name).GetStatus().GetInstance())
	if !ok {
		w.t.Fatalf("box %s has no instance", name)
	}
	r := in.GetSpec().GetResources()
	return r.GetCpu() + "/" + r.GetMemory()
}

func (w *world) waitLimits(name, want string) {
	w.t.Helper()
	testutil.Eventually(w.t, "box "+name+" limited to "+want, func() (bool, string) {
		got := w.limitsOf(name)
		return got == want, got
	})
}

// TestABoxesLimitsFollowItsTarget: a hostd target's box_cpu and box_memory
// reach the boxes it runs already, on the same instance; less memory waits
// until the box is stopped, while its CPUs change at once.
func TestABoxesLimitsFollowItsTarget(t *testing.T) {
	t.Parallel()
	w := newWorld(t, idleAfter(time.Hour))
	box := w.readyBox("dev")
	own := w.readyBox("own", func(b *envv1alpha1.Box) { b.Spec.Resources = &envv1alpha1.Resources{Cpu: "3"} })
	if got := w.limitsOf("dev"); got != "2/4Gi" {
		t.Fatalf("a box on a target that says no limits is limited to %s", got)
	}
	disk := func() string {
		in, _ := w.instance(box.GetStatus().GetInstance())
		return in.GetSpec().GetResources().GetDisk()
	}
	uid, ownUID, size := w.instanceUID(box), w.instanceUID(own), disk()

	w.setBoxLimits(hostdTarget("t1"), "8", "8Gi")
	w.waitLimits("dev", "8/8Gi")
	w.waitLimits("own", "3/8Gi")

	w.setBoxLimits(hostdTarget("t1"), "4", "4Gi")
	w.waitLimits("dev", "4/8Gi")
	w.stopIdleAndWake("dev")
	w.waitLimits("dev", "4/4Gi")

	if w.instanceUID(w.box("dev")) != uid || w.instanceUID(w.box("own")) != ownUID {
		t.Error("a box took its limits on another instance")
	}
	if got := disk(); got != size {
		t.Errorf("a box's disk became %s with its limits, was %s", got, size)
	}
}

// TestABoxOnHangarKeepsItsSize: box_cpu and box_memory change nothing of a
// hangar target's boxes, which reserve what they have.
func TestABoxOnHangarKeepsItsSize(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{hangar: true}, idleAfter(time.Hour))
	w.readyBox("dev")
	w.setBoxLimits(hangarTarget("t1"), "8", "8Gi")
	w.stopIdleAndWake("dev")
	if got := w.limitsOf("dev"); got != "2/2Gi" {
		t.Errorf("a hangar target's box became %s", got)
	}
}
