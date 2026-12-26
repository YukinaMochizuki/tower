package hangar_test

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	hangarcompute "github.com/YukinaMochizuki/hangar/gen/go/hangar/compute/v1alpha1"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/provider"
)

// TestWatchMetrics: a hangar target says what its running instances used,
// by their names in tower, and nothing of a host; one that is not running
// is not among them, and one hangar cannot tell of is, without numbers.
func TestWatchMetrics(t *testing.T) {
	w, f := newWorld(t, nil)
	box, _ := w.Harness().Start(t, "box", container("ws1"))
	w.Harness().Start(t, "idle", container("ws2"))
	mute, _ := w.Harness().Start(t, "mute", container("ws3"))
	f.FailUsage("t-"+w.Instance(t, mute.Name).GetMetadata().GetUid(), connect.NewError(connect.CodeUnavailable, errors.New("its node is not connected")))
	minute := time.Now().Truncate(time.Minute).Add(-10 * time.Minute)
	f.SetUsage("t-"+w.Instance(t, box.Name).GetMetadata().GetUid(), &hangarcompute.UsageResponse{
		Vcpus: 2, MemoryLimitBytes: 1 << 30,
		Points: []*hangarcompute.MachineUsagePoint{{Time: timestamppb.New(minute), Cpu: 0.25}},
		Latest: &hangarcompute.MachineUsagePoint{Time: timestamppb.Now(), Cpu: 1},
	})
	enough := errors.New("enough")
	var got *targetsv1alpha1.TargetMetrics
	err := w.Target.WatchMetrics(context.Background(), func(m *targetsv1alpha1.TargetMetrics) error { got = m; return enough })
	if !errors.Is(err, enough) {
		t.Fatal(err)
	}
	s := got.GetSamples()
	if !got.GetCaughtUp() || len(s) != 2 || s[0].GetHost() != nil {
		t.Fatalf("the first message is %v, want the minute and the last sample, caught up, no host", got)
	}
	for i, want := range []float64{0.5, 2} {
		in := s[i].GetInstances() // in hangar's order, which is none
		slices.SortFunc(in, func(a, b *targetsv1alpha1.InstanceSample) int { return cmp.Compare(a.GetName(), b.GetName()) })
		if len(in) != i+1 || in[0].GetProject() != box.Project || in[0].GetName() != box.Name || in[0].GetCpu() != want {
			t.Errorf("sample %d is %v, want box at %v CPUs", i, s[i], want)
		}
	}
	if in := s[1].GetInstances(); len(in) == 2 && (in[1].GetName() != mute.Name || in[1].Cpu != nil || in[1].MemoryBytes != nil) {
		t.Errorf("the last sample has %v, want mute without numbers", in[1])
	}
}

// TestWatchMetricsOfAnIdleTarget: a target with nothing running says so,
// and asks hangar for no usage of what is stopped.
func TestWatchMetricsOfAnIdleTarget(t *testing.T) {
	w, f := newWorld(t, nil)
	box, _ := w.Harness().Start(t, "box", container("ws1"))
	setRunState(t, w, "box", envv1alpha1.RunState_RUN_STATE_STOPPED)
	w.WaitPhase(t, box.Name, envv1alpha1.InstancePhase_INSTANCE_PHASE_STOPPED)
	enough := errors.New("enough")
	var got *targetsv1alpha1.TargetMetrics
	if err := w.Target.WatchMetrics(context.Background(), func(m *targetsv1alpha1.TargetMetrics) error { got = m; return enough }); !errors.Is(err, enough) {
		t.Fatal(err)
	}
	s := got.GetSamples()
	if len(s) != 1 || s[0].GetSeries() != targetsv1alpha1.MetricsSeries_METRICS_SERIES_LIVE || s[0].GetTime() == nil || len(s[0].GetInstances()) != 0 || s[0].GetInstancesUnknown() {
		t.Errorf("an idle target: %v, want one sample of now with no instance", got)
	}
	if n := f.UsageReads(); n != 0 {
		t.Errorf("hangar was asked for usage %d times", n)
	}
}

// TestWatchMetricsOfAnOlderHangar: a node older than the usage call costs
// its own instances' numbers; when all are, the target has no metrics.
func TestWatchMetricsOfAnOlderHangar(t *testing.T) {
	w, f := newWorld(t, nil)
	machine := func(name, ws string) string {
		ref, _ := w.Harness().Start(t, name, container(ws))
		return "t-" + w.Instance(t, ref.Name).GetMetadata().GetUid()
	}
	one, two := machine("one", "ws1"), machine("two", "ws2")
	old := connect.NewError(connect.CodeUnimplemented, errors.New("no such call"))
	f.SetUsage(one, &hangarcompute.UsageResponse{Vcpus: 2, Latest: &hangarcompute.MachineUsagePoint{Time: timestamppb.Now(), Cpu: 1}})
	f.FailUsage(two, old)
	enough := errors.New("enough")
	watch := func() error {
		return w.Target.WatchMetrics(context.Background(), func(*targetsv1alpha1.TargetMetrics) error { return enough })
	}
	if err := watch(); !errors.Is(err, enough) {
		t.Errorf("one node of two is older: %v, want its metrics", err)
	}
	f.FailUsage(one, old)
	if err := watch(); !errors.Is(err, provider.ErrUnsupported) {
		t.Errorf("every node is older: %v, want ErrUnsupported", err)
	}
}
