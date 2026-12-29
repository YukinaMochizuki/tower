package hostd_test

import (
	"errors"
	"fmt"
	"testing"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
	"github.com/YukinaMochizuki/tower/internal/hostd/hostdtest"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// TestAContainersLimitsFollowItsInstance: a container's CPUs and memory
// follow its instance's as it runs, without a restart, and while it is
// stopped; more CPUs than the host has are all of the host's.
func TestAContainersLimitsFollowItsInstance(t *testing.T) {
	w := hostdtest.New(t, hostdtest.Options{})
	containers := w.Fake.Drivers().Containers
	host, err := w.Fake.Drivers().Host.Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	size := func(cpu, memory string) *envv1alpha1.Resources {
		return &envv1alpha1.Resources{Cpu: cpu, Memory: memory, Disk: "20Gi"}
	}
	w.Apply(t, "box", &envv1alpha1.InstanceSpec{
		Target: target, Kind: envv1alpha1.InstanceKind_INSTANCE_KIND_CONTAINER, Image: hostdtest.Image, Resources: size("2", "4Gi"),
	})
	w.WaitPhase(t, "box", envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING)
	guest := "tower-" + w.Instance(t, "box").GetMetadata().GetUid()
	waitLimits := func(cpus int, memory uint64) driver.Guest {
		t.Helper()
		var g driver.Guest
		testutil.Eventually(t, fmt.Sprintf("%d CPUs and %d bytes", cpus, memory), func() (bool, string) {
			var err error
			if g, err = containers.Inspect(t.Context(), guest); err != nil {
				t.Fatal(err)
			}
			return g.CPUs == cpus && g.Memory == memory, fmt.Sprintf("%+v", g)
		})
		return g
	}
	before := waitLimits(2, 4<<30)

	setResources(t, w, "box", size("8", "8Gi"))
	if got := waitLimits(8, 8<<30); !got.Running || !got.StartedAt.Equal(before.StartedAt) {
		t.Errorf("a container whose limits were raised: %+v, was %+v", got, before)
	}
	setResources(t, w, "box", size("1000", "8Gi"))
	if got := waitLimits(host.CPUs, 8<<30); !got.StartedAt.Equal(before.StartedAt) {
		t.Errorf("a container given more CPUs than the host's was started again: %+v", got)
	}

	setRunState(t, w, "box", envv1alpha1.RunState_RUN_STATE_STOPPED)
	w.WaitPhase(t, "box", envv1alpha1.InstancePhase_INSTANCE_PHASE_STOPPED)
	setResources(t, w, "box", size("4", "2Gi"))
	if got := waitLimits(4, 2<<30); got.Running {
		t.Errorf("a stopped container given limits runs: %+v", got)
	}
}

// TestAContainerIsMadeWithinItsHostsCPUs: a container asked to have more
// CPUs than the host has is made with all of them, as Docker refuses more;
// a VM's vCPUs are not bounded so.
func TestAContainerIsMadeWithinItsHostsCPUs(t *testing.T) {
	w := hostdtest.New(t, hostdtest.Options{})
	d := w.Fake.Drivers()
	host, err := d.Host.Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	asked := host.CPUs + 1
	r := &envv1alpha1.Resources{Cpu: fmt.Sprint(asked), Memory: "4Gi", Disk: "20Gi"}
	for name, tc := range map[string]struct {
		kind   envv1alpha1.InstanceKind
		image  string
		guests driver.Guests
		want   int
	}{
		"box": {envv1alpha1.InstanceKind_INSTANCE_KIND_CONTAINER, hostdtest.Image, d.Containers, host.CPUs},
		"vm":  {envv1alpha1.InstanceKind_INSTANCE_KIND_VM, "ubuntu-24.04", d.VMs, asked},
	} {
		w.Apply(t, name, &envv1alpha1.InstanceSpec{Target: target, Kind: tc.kind, Image: tc.image, Resources: r})
		w.WaitPhase(t, name, envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING)
		g, err := tc.guests.Inspect(t.Context(), "tower-"+w.Instance(t, name).GetMetadata().GetUid())
		if err != nil {
			t.Fatal(err)
		}
		if g.CPUs != tc.want {
			t.Errorf("%s asked to have %d CPUs has %d, want %d", name, asked, g.CPUs, tc.want)
		}
	}
}

// TestLimitsRefusedStopNoContainer: a container whose limits cannot be
// changed keeps those it has, and still stops and starts.
func TestLimitsRefusedStopNoContainer(t *testing.T) {
	for _, op := range []string{"containers.SetLimits", "host.Info"} {
		t.Run(op, func(t *testing.T) {
			w := hostdtest.New(t, hostdtest.Options{})
			w.Apply(t, "box", &envv1alpha1.InstanceSpec{
				Target: target, Kind: envv1alpha1.InstanceKind_INSTANCE_KIND_CONTAINER, Image: hostdtest.Image,
				Resources: &envv1alpha1.Resources{Cpu: "2", Memory: "4Gi", Disk: "20Gi"},
			})
			w.WaitPhase(t, "box", envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING)
			w.Fake.Fail(op, errors.New("refused"))
			setResources(t, w, "box", &envv1alpha1.Resources{Cpu: "4", Memory: "4Gi", Disk: "20Gi"})
			setRunState(t, w, "box", envv1alpha1.RunState_RUN_STATE_STOPPED)
			w.WaitPhase(t, "box", envv1alpha1.InstancePhase_INSTANCE_PHASE_STOPPED)
			setRunState(t, w, "box", envv1alpha1.RunState_RUN_STATE_RUNNING)
			w.WaitPhase(t, "box", envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING)
			g, err := w.Fake.Drivers().Containers.Inspect(t.Context(), "tower-"+w.Instance(t, "box").GetMetadata().GetUid())
			if err != nil {
				t.Fatal(err)
			}
			if g.CPUs != 2 {
				t.Errorf("a container whose limits were refused has %d CPUs, want the 2 it had", g.CPUs)
			}
		})
	}
}
