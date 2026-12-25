package apiserver

import (
	"maps"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/resource"
)

// TestWhenATargetSaidItPushed: a hangar target has pushed what it built, a
// hostd one what it built by its last report that says so.
func TestWhenATargetSaidItPushed(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	reported := now.Add(-time.Minute)
	hostd := func(status metav1.ConditionStatus) *targetsv1alpha1.Target {
		return &targetsv1alpha1.Target{
			Spec: &targetsv1alpha1.TargetSpec{Provider: &targetsv1alpha1.TargetSpec_Hostd{Hostd: &targetsv1alpha1.HostdTarget{}}},
			Status: &targetsv1alpha1.TargetStatus{
				LastReportTime: timestamppb.New(reported), Conditions: []*metav1.Condition{{Type: TargetImagesPushed, Status: status}},
			},
		}
	}
	silent := hostd(metav1.ConditionStatus_CONDITION_STATUS_TRUE)
	silent.Status = nil
	for name, tc := range map[string]struct {
		target *targetsv1alpha1.Target
		want   time.Time
	}{
		"hangar": {&targetsv1alpha1.Target{Spec: &targetsv1alpha1.TargetSpec{
			Provider: &targetsv1alpha1.TargetSpec_Hangar{Hangar: &targetsv1alpha1.HangarTarget{}},
		}}, now},
		"hostd, all pushed":     {hostd(metav1.ConditionStatus_CONDITION_STATUS_TRUE), reported},
		"hostd, pushing":        {hostd(metav1.ConditionStatus_CONDITION_STATUS_FALSE), time.Time{}},
		"hostd, never reported": {silent, time.Time{}},
	} {
		at, ok := saidPushed(tc.target, now)
		if ok != !tc.want.IsZero() || ok && !at.Equal(tc.want) {
			t.Errorf("%s: %v, %v; want %v", name, at, ok, tc.want)
		}
	}
}

// TestTheGoldensInUse: a golden is in use while the instance of a box of it
// runs or holds the box's work, and not while that only failed or waits.
func TestTheGoldensInUse(t *testing.T) {
	t.Parallel()
	s, system, _ := onADeletingTarget(t)
	want := map[string]bool{}
	for _, tc := range []struct {
		name  string
		phase envv1alpha1.InstancePhase
		holds bool
		inUse bool
	}{
		{"checking-out", envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING, false, true},
		{"stopped", envv1alpha1.InstancePhase_INSTANCE_PHASE_STOPPED, true, true},
		{"starts-again", envv1alpha1.InstancePhase_INSTANCE_PHASE_PENDING, true, true},
		{"pulling", envv1alpha1.InstancePhase_INSTANCE_PHASE_PENDING, false, false},
		{"stuck", envv1alpha1.InstancePhase_INSTANCE_PHASE_FAILED, false, false},
	} {
		meta := &metav1.ObjectMeta{Project: "web", Name: "box-" + tc.name}
		if tc.holds {
			meta.Annotations = map[string]string{materializedAnnotation: "true"}
		}
		if _, err := s.backend(registry.Instance).Apply(system, &envv1alpha1.Instance{Metadata: meta, Spec: &envv1alpha1.InstanceSpec{
			Target: "t1", Kind: envv1alpha1.InstanceKind_INSTANCE_KIND_CONTAINER, Image: "registry.example.com/web/box:x", Network: "ws1", Alias: tc.name,
		}}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.backend(registry.Instance).UpdateStatus(system, resource.Key{Project: "web", Name: meta.GetName()}, &envv1alpha1.InstanceStatus{Phase: tc.phase}, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := s.backend(registry.Box).Apply(system, &envv1alpha1.Box{
			Metadata: &metav1.ObjectMeta{Project: "web", Name: tc.name}, Spec: &envv1alpha1.BoxSpec{Workstream: "ws1", Image: "ubuntu:24.04"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.backend(registry.Box).UpdateStatus(system, resource.Key{Project: "web", Name: tc.name}, &envv1alpha1.BoxStatus{ImageGolden: "img-" + tc.name}, nil); err != nil {
			t.Fatal(err)
		}
		if tc.inUse {
			want["web/img-"+tc.name] = true
		}
	}
	names, err := s.registryNames(system)
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(names.inUse, want) {
		t.Errorf("in use: %v, want %v", names.inUse, want)
	}
}
