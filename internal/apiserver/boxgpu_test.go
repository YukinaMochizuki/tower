package apiserver_test

import (
	"strings"
	"testing"

	"connectrpc.com/connect"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apiserver"
	"github.com/YukinaMochizuki/tower/internal/provider/fake"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

var laptopGPU = &targetsv1alpha1.GPU{Name: "RTX 3050 Ti", Memory: "4096Mi", DriverVersion: "620.70.10"}

// reportGPUs has the target named name, which f realizes, report gpus.
func (w *world) reportGPUs(name string, f *fake.Fake, gpus ...*targetsv1alpha1.GPU) {
	w.t.Helper()
	f.SetGPUs(gpus...)
	testutil.Eventually(w.t, "target "+name+" to report its GPUs", func() (bool, string) {
		if err := f.Report(w.t.Context()); err != nil {
			return false, err.Error()
		}
		o, err := w.get(registry.Target, "", name)
		if err != nil {
			return false, err.Error()
		}
		st := o.(*targetsv1alpha1.Target).GetStatus()
		return st.GetLastReportTime() != nil && len(st.GetCapacity().GetGpus()) == len(gpus), st.String()
	})
}

// asksGPU is a box's gpu, set only if it asks.
func asksGPU(asks bool) *envv1alpha1.GPURequest {
	if !asks {
		return nil
	}
	return &envv1alpha1.GPURequest{}
}

func withGPU(b *envv1alpha1.Box) { b.Spec.Gpu = &envv1alpha1.GPURequest{} }

// TestABoxIsGivenAGPUOnlyWhenAsked: a box that asks has its instance given
// its host's GPUs, one that does not has none, and neither can change.
func TestABoxIsGivenAGPUOnlyWhenAsked(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.reportGPUs("t1", w.fake, laptopGPU)
	for name, asks := range map[string]bool{"draws": true, "plain": false} {
		b := w.readyBox(name, func(b *envv1alpha1.Box) { b.Spec.Gpu = asksGPU(asks) })
		in, _ := w.instance(b.GetStatus().GetInstance())
		if (in.GetSpec().GetGpu() != nil) != asks {
			t.Errorf("box %s, gpu %v, has an instance of gpu %v", name, asks, in.GetSpec().GetGpu())
		}
		changed := box(name, "api")
		changed.Spec.Gpu = asksGPU(!asks)
		if _, err := w.asSystem().generic.Apply(t.Context(), registry.Box, changed); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("box %s changed to gpu %v: %v, want it refused", name, !asks, err)
		}
	}
	// Its target loses its GPU: the box stays as it is, and applies.
	w.reportGPUs("t1", w.fake)
	w.mustApply(registry.Box, func() *envv1alpha1.Box { b := box("draws", "api"); withGPU(b); return b }())
	w.waitSettled()
	if p := w.box("draws").GetStatus().GetPhase(); p != envv1alpha1.BoxPhase_BOX_PHASE_READY {
		t.Errorf("a box running as its target stopped reporting a GPU is %v", p)
	}
}

// TestAGPUBoxIsRefusedWithoutAGPU: a box that asks for a GPU is refused on a
// target that reports none, naming the targets that do; one that asks for
// none is not.
func TestAGPUBoxIsRefusedWithoutAGPU(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{second: true})
	w.mustApply(registry.Repository, repository("api"))
	refused := func(want string) {
		t.Helper()
		b := box("draws", "api")
		withGPU(b)
		_, err := w.asSystem().generic.Apply(t.Context(), registry.Box, b)
		if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), want) {
			t.Errorf("a box on a target without a GPU: %v, want %q", err, want)
		}
	}
	w.reportGPUs("t1", w.fake)
	refused("spec.gpu: target t1 has no GPU a box can use; no target has one")
	w.reportGPUs("t2", w.fake2, laptopGPU)
	refused("spec.gpu: target t1 has no GPU a box can use; these have: t2")
	w.readyBox("plain")
}

// TestAGPUBoxRefusedAsItIsPlacedIsLookedAtAgain: a box applied before its
// project is placed fails as it is placed on a target without a GPU, before
// anything is built for it, and comes up once the target has one.
func TestAGPUBoxRefusedAsItIsPlacedIsLookedAtAgain(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{unplaced: true})
	w.mustApply(registry.Repository, repository("api"))
	b := box("draws", "api")
	withGPU(b)
	w.mustApply(registry.Box, b)
	w.waitBox("draws", envv1alpha1.BoxPhase_BOX_PHASE_UNPLACED)
	w.reportGPUs("t1", w.fake)
	w.mustApply(registry.Placement, placement("web", "t1"))
	st := w.waitBox("draws", envv1alpha1.BoxPhase_BOX_PHASE_FAILED).GetStatus()
	if r := condition(st.GetConditions(), apiserver.BoxReady); r.GetReason() != "NoGPU" || !strings.Contains(r.GetMessage(), "target t1 has no GPU") {
		t.Errorf("a box placed on a target without a GPU says %v", r)
	}
	if n := len(w.fake.Images()); n != 0 {
		t.Errorf("%d images built for a box refused", n)
	}
	w.reportGPUs("t1", w.fake, laptopGPU)
	w.waitBox("draws", envv1alpha1.BoxPhase_BOX_PHASE_READY)
}

// TestAGPUGoneAsABoxIsBuiltIsWaitedFor: a box let through whose target
// stops reporting its GPU while its image builds does not fail, and gets no
// instance without a GPU; it comes up once the GPU is back.
func TestAGPUGoneAsABoxIsBuiltIsWaitedFor(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.mustApply(registry.Repository, repository("api"))
	w.reportGPUs("t1", w.fake, laptopGPU)
	release := w.fake.HoldBuilds()
	defer release()
	b := box("draws", "api")
	withGPU(b)
	w.mustApply(registry.Box, b)
	w.waitBox("draws", envv1alpha1.BoxPhase_BOX_PHASE_BUILDING)
	w.reportGPUs("t1", w.fake)
	release()
	testutil.Eventually(t, "the box to wait for a GPU", func() (bool, string) {
		st := w.box("draws").GetStatus()
		if st.GetPhase() == envv1alpha1.BoxPhase_BOX_PHASE_FAILED || st.GetInstance() != "" {
			t.Fatalf("a box whose target lost its GPU meanwhile: %v", st)
		}
		return condition(st.GetConditions(), apiserver.BoxReady).GetReason() == "NoGPU", st.String()
	})
	w.reportGPUs("t1", w.fake, laptopGPU)
	b = w.waitBox("draws", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	if in, _ := w.instance(b.GetStatus().GetInstance()); in.GetSpec().GetGpu() == nil {
		t.Error("it came up without the GPU")
	}
}
