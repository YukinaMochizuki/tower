package hostd_test

import (
	"errors"
	"strings"
	"testing"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/client"
	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
	"github.com/YukinaMochizuki/tower/internal/hostd/hostdtest"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// TestAHostsGPUsAreReported: the GPUs a container can use are the target's;
// where none can, the target has none and a fact says why.
func TestAHostsGPUsAreReported(t *testing.T) {
	w := hostdtest.New(t, hostdtest.Options{})
	waitTarget := func(what string, ok func(st *targetsv1alpha1.TargetStatus, fact string) bool) {
		t.Helper()
		testutil.Eventually(t, what, func() (bool, string) {
			o, err := w.Env.AsSystem().Get(t.Context(), registry.Target, client.Key{Name: target})
			if err != nil {
				return false, err.Error()
			}
			st, fact := o.(*targetsv1alpha1.Target).GetStatus(), ""
			for _, f := range st.GetFacts() {
				if f.GetName() == "gpu" {
					fact = f.GetValue()
				}
			}
			return st.GetLastReportTime() != nil && ok(st, fact), st.String()
		})
	}
	waitTarget("no GPU", func(st *targetsv1alpha1.TargetStatus, fact string) bool {
		return len(st.GetCapacity().GetGpus()) == 0 && fact == ""
	})
	w.Fake.SetGPUs([]driver.GPU{{Name: "RTX 3050 Ti", Memory: 4 << 30, DriverVersion: "620.70.10"}}, nil)
	waitTarget("its GPU", func(st *targetsv1alpha1.TargetStatus, fact string) bool {
		g := st.GetCapacity().GetGpus()
		return len(g) == 1 && g[0].GetName() == "RTX 3050 Ti" && g[0].GetMemory() == "4096Mi" && g[0].GetDriverVersion() == "620.70.10" && fact == ""
	})
	w.Fake.SetGPUs(nil, errors.New("no toolkit"))
	waitTarget("why no box can use it", func(st *targetsv1alpha1.TargetStatus, fact string) bool {
		return len(st.GetCapacity().GetGpus()) == 0 && strings.Contains(fact, "no toolkit")
	})
}

// TestAnInstanceIsGivenTheGPUsItAsksFor: a container instance's gpu is its
// container's. On a host that lacks what drawing with one needs it is not
// made, and on one whose GPU is gone it does not start, each saying so.
func TestAnInstanceIsGivenTheGPUsItAsksFor(t *testing.T) {
	w := hostdtest.New(t, hostdtest.Options{})
	d := w.Fake.Drivers()
	spec := func(gpu bool) *envv1alpha1.InstanceSpec {
		s := container("")
		if gpu {
			s.Gpu = &envv1alpha1.GPURequest{}
		}
		return s
	}
	for _, tc := range []struct {
		name, reason, says string
		err                error
	}{
		{"packages", "CannotCreate", "no toolkit", errors.New("no toolkit")},
		{"lent", "StartFailed", "GPUs are gone", nil},
	} {
		w.Fake.SetGPUs(nil, tc.err)
		w.Apply(t, tc.name, spec(true))
		c := w.WaitPhase(t, tc.name, envv1alpha1.InstancePhase_INSTANCE_PHASE_FAILED).GetStatus().GetConditions()
		if len(c) == 0 || c[0].GetReason() != tc.reason || !strings.Contains(c[0].GetMessage(), tc.says) {
			t.Errorf("a GPU instance on a host without one (%s): %v", tc.name, c)
		}
	}
	w.Fake.SetGPUs([]driver.GPU{{Name: "RTX 3050 Ti"}}, nil)
	for name, asks := range map[string]bool{"draws": true, "plain": false} {
		w.Apply(t, name, spec(asks))
		w.WaitPhase(t, name, envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING)
		g, err := d.Containers.Inspect(t.Context(), "tower-"+w.Instance(t, name).GetMetadata().GetUid())
		if err != nil || g.GPU != asks {
			t.Errorf("instance %s, gpu %v: its container's is %v, %v", name, asks, g.GPU, err)
		}
	}
	// One an older hostd made without the GPU it asks for does not pass for
	// one that has it.
	w.Fake.ForgetGPU("tower-" + w.Instance(t, "draws").GetMetadata().GetUid())
	if c := w.WaitPhase(t, "draws", envv1alpha1.InstancePhase_INSTANCE_PHASE_FAILED).GetStatus().GetConditions(); len(c) == 0 || c[0].GetReason() != "Conflict" {
		t.Errorf("an instance whose container lacks its GPU: %v", c)
	}
}
