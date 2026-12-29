package apiserver

import (
	"testing"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
)

// TestLessMemoryWaitsForAReportedStop: a box's memory is lowered only once
// its provider reported the instance stopped of the spec it has now; a
// STOPPED reported of an earlier one may be of before it last started.
func TestLessMemoryWaitsForAReportedStop(t *testing.T) {
	t.Parallel()
	target := &targetsv1alpha1.Target{Spec: &targetsv1alpha1.TargetSpec{
		Provider: &targetsv1alpha1.TargetSpec_Hostd{Hostd: &targetsv1alpha1.HostdTarget{}},
		Settings: &targetsv1alpha1.TargetSettings{BoxCpu: "2", BoxMemory: "4Gi"},
	}}
	const (
		run        = envv1alpha1.RunState_RUN_STATE_RUNNING
		stop       = envv1alpha1.RunState_RUN_STATE_STOPPED
		wasRunning = envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING
		wasStopped = envv1alpha1.InstancePhase_INSTANCE_PHASE_STOPPED
		generation = 7
	)
	for what, tc := range map[string]struct {
		asked    envv1alpha1.RunState
		reported envv1alpha1.InstancePhase
		observed int64
		want     string
	}{
		"running":                           {run, wasRunning, generation, "8Gi"},
		"stopping":                          {stop, wasRunning, generation, "8Gi"},
		"starting":                          {run, wasStopped, generation, "8Gi"},
		"stopped, by a report of before":    {stop, wasStopped, generation - 2, "8Gi"},
		"stopped, by a report of this spec": {stop, wasStopped, generation, "4Gi"},
	} {
		in := &envv1alpha1.Instance{
			Metadata: &metav1.ObjectMeta{Generation: generation},
			Spec:     &envv1alpha1.InstanceSpec{RunState: tc.asked, Resources: &envv1alpha1.Resources{Cpu: "8", Memory: "8Gi", Disk: "40Gi"}},
			Status:   &envv1alpha1.InstanceStatus{Phase: tc.reported, ObservedGeneration: tc.observed},
		}
		if got := boxLimits(target, &envv1alpha1.Box{}, in); got.GetCpu() != "2" || got.GetMemory() != tc.want {
			t.Errorf("%s: %s CPUs and %s, want 2 and %s", what, got.GetCpu(), got.GetMemory(), tc.want)
		}
	}
}
