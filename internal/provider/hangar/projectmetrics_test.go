package hangar_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jonboulle/clockwork"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	hangarcompute "github.com/YukinaMochizuki/hangar/gen/go/hangar/compute/v1alpha1"
	hangartenancy "github.com/YukinaMochizuki/hangar/gen/go/hangar/tenancy/v1alpha1"
	"github.com/YukinaMochizuki/hangar/gen/go/hangar/tenancy/v1alpha1/tenancyv1alpha1connect"

	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/provider/hangar"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

func total(v float64) *hangartenancy.ProjectUsageTotal {
	return &hangartenancy.ProjectUsageTotal{Value: &v}
}

// watchMessages are the first n messages of w's target's metrics.
func watchMessages(t *testing.T, w interface {
	WatchMetrics(context.Context, func(*targetsv1alpha1.TargetMetrics) error) error
}, n int) []*targetsv1alpha1.TargetMetrics {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testutil.Wait)
	defer cancel()
	enough := errors.New("enough")
	var got []*targetsv1alpha1.TargetMetrics
	err := w.WatchMetrics(ctx, func(m *targetsv1alpha1.TargetMetrics) error {
		if got = append(got, m); len(got) == n {
			return enough
		}
		return nil
	})
	if !errors.Is(err, enough) {
		t.Fatalf("after %d messages: %v", len(got), err)
	}
	return got
}

// point is a project's totals with a value of its own in each: the field's
// number plus base.
func point(at *timestamppb.Timestamp, base float64) *hangartenancy.ProjectUsagePoint {
	p := &hangartenancy.ProjectUsagePoint{Time: at}
	fields := p.ProtoReflect().Descriptor().Fields()
	for i := range fields.Len() {
		if f := fields.Get(i); f.Message() != nil && f.Message().Name() == "ProjectUsageTotal" {
			p.ProtoReflect().Set(f, protoreflect.ValueOfMessage(total(base+float64(f.Number())).ProtoReflect()))
		}
	}
	return p
}

// TestWatchMetricsOfAProject: a target's project is said whole and each
// number as what it is, its instances, VMs too, by their names in tower; a
// machine that is no Instance is in the totals alone, and what is not known
// is unset.
func TestWatchMetricsOfAProject(t *testing.T) {
	w, f := newWorld(t, nil)
	box, _ := w.Harness().Start(t, "box", container("ws1"))
	vm, _ := w.Harness().Start(t, "vm", vmSpec("ws2", "vm"))
	object := func(name string) string { return "t-" + w.Instance(t, name).GetMetadata().GetUid() }
	minute := time.Now().Truncate(time.Minute).Add(-10 * time.Minute)
	now := timestamppb.Now()
	cpu, memory := 0.25, int64(1<<20)
	f.SetProjectUsage(&hangartenancy.WatchProjectUsageResponse{
		Interval: durationpb.New(2 * time.Second),
		Usage: &hangartenancy.ProjectUsageResponse{
			Points: []*hangartenancy.ProjectUsagePoint{{Time: timestamppb.New(minute), Cpus: total(1)}},
			Latest: point(now, 100),
			Machines: []*hangartenancy.ProjectMachine{
				{
					Kind: "Container", Name: object(box.Name), Vcpus: 2, MemoryLimitBytes: 1 << 30, MemoryKind: hangarcompute.MachineMemoryKind_MACHINE_MEMORY_KIND_GUEST_USED,
					Points: []*hangartenancy.ProjectMachinePoint{{Time: timestamppb.New(minute), Cpu: &cpu}},
					Latest: &hangartenancy.ProjectMachinePoint{
						Time: now, Cpu: &cpu, MemoryBytes: &memory,
						Disk:    &hangartenancy.ProjectMachineDiskIO{ReadBytes: 7, WriteBytes: 8, ReadOps: 9, WriteOps: 10},
						Network: &hangartenancy.ProjectMachineNetworkIO{ReceiveBytes: 11, TransmitBytes: 12},
					},
				},
				{Kind: "VirtualMachine", Name: object(vm.Name), Vcpus: 4, MemoryKind: hangarcompute.MachineMemoryKind_MACHINE_MEMORY_KIND_HOST_HELD},
				{Kind: "Container", Name: "somebody-elses", Vcpus: 2, Latest: &hangartenancy.ProjectMachinePoint{Time: now, Cpu: &cpu}},
			},
		},
	})
	got := watchMessages(t, w.Target, 1)[0]
	if n := f.UsageReads(); n != 0 {
		t.Errorf("hangar was asked for %d machines' usage beside the project's", n)
	}
	d := func(v float64) *float64 { return &v }
	b := func(v int64) *int64 { return &v }
	name := func(n string) *targetsv1alpha1.InstanceSample {
		return &targetsv1alpha1.InstanceSample{Project: box.Project, Name: n, Cpus: 2, MemoryLimitBytes: 1 << 30, MemoryKind: targetsv1alpha1.InstanceMemoryKind_INSTANCE_MEMORY_KIND_USED, Cpu: d(0.5)}
	}
	last := name(box.Name)
	last.MemoryBytes, last.DiskRead, last.DiskWrite, last.NetReceive, last.NetSend = &memory, d(7), d(8), d(11), d(12)
	want := &targetsv1alpha1.TargetMetrics{CaughtUp: true, Samples: []*targetsv1alpha1.MetricsSample{
		{
			Series: targetsv1alpha1.MetricsSeries_METRICS_SERIES_HOUR, Time: timestamppb.New(minute.Add(time.Minute)), Interval: durationpb.New(time.Minute),
			Project: &targetsv1alpha1.ProjectSample{Cpu: d(1)}, Instances: []*targetsv1alpha1.InstanceSample{name(box.Name)},
		},
		{
			Series: targetsv1alpha1.MetricsSeries_METRICS_SERIES_LIVE, Time: now, Interval: durationpb.New(2 * time.Second),
			// Each is 100 more than hangar's field number.
			Project: &targetsv1alpha1.ProjectSample{
				Cpu: d(103), Cpus: d(104), MemoryUsedBytes: b(105), MemoryUsedLimitBytes: b(106), MemoryHeldBytes: b(107), MemoryHeldLimitBytes: b(108),
				DiskRead: d(109), DiskWrite: d(110), NetReceive: d(113), NetSend: d(114),
				FilesystemUsedBytes: b(115), FilesystemSizeBytes: b(116), StorageUsedBytes: b(117), StorageSizeBytes: b(118),
				CpuPressure: d(119), MemoryPressure: d(120), IoPressure: d(121),
			},
			Instances: []*targetsv1alpha1.InstanceSample{last, {Project: vm.Project, Name: vm.Name, Cpus: 4, MemoryKind: targetsv1alpha1.InstanceMemoryKind_INSTANCE_MEMORY_KIND_HELD}},
		},
	}}
	if !proto.Equal(got, want) {
		t.Errorf("the first message is\n%v\nwant\n%v", got, want)
	}
}

// TestWhatAProjectsTotalsLeaveOut: the machines whose CPU or memory is not
// known are told apart from those whose disk or network is not, as an older
// guest's; pressure, which no VM has, counts for neither.
func TestWhatAProjectsTotalsLeaveOut(t *testing.T) {
	w, f := newWorld(t, nil)
	lacks := func(machines, nodes int32) *hangartenancy.ProjectUsageTotal {
		return &hangartenancy.ProjectUsageTotal{MachinesMissing: machines, NodesMissing: nodes}
	}
	f.SetProjectUsage(&hangartenancy.WatchProjectUsageResponse{Usage: &hangartenancy.ProjectUsageResponse{Latest: &hangartenancy.ProjectUsagePoint{
		Time: timestamppb.Now(), Cpus: total(1), HostHeldMemory: lacks(1, 0), DiskReadBytes: lacks(3, 0), StorageUsed: lacks(0, 2), IoPressure: lacks(9, 9),
	}}})
	p := watchMessages(t, w.Target, 1)[0].GetSamples()[0].GetProject()
	if p.GetLoadMachinesMissing() != 1 || p.GetIoMachinesMissing() != 3 || p.GetNodesMissing() != 2 || p.MemoryHeldBytes != nil || p.DiskRead != nil {
		t.Errorf("the project is %v, want 1 machine's load, 3 machines' io and 2 nodes missing, and those sums unset", p)
	}
}

// TestWatchMetricsOfAMachineStartedLater: one that starts during a watch is
// named, and while hangar has no sample at all, as its node starts again,
// it is there without numbers, at the time it is.
func TestWatchMetricsOfAMachineStartedLater(t *testing.T) {
	w, f := newWorld(t, nil)
	h := w.Harness()
	var messages []*hangartenancy.WatchProjectUsageResponse
	runs := func(name, network string) string {
		ref, _ := h.Start(t, name, container(network))
		u := &hangartenancy.ProjectUsageResponse{}
		if n := len(messages); n > 0 {
			u = proto.Clone(messages[n-1].GetUsage()).(*hangartenancy.ProjectUsageResponse)
		}
		u.Machines = append(u.Machines, &hangartenancy.ProjectMachine{Kind: "Container", Name: "t-" + w.Instance(t, ref.Name).GetMetadata().GetUid()})
		messages = append(messages, &hangartenancy.WatchProjectUsageResponse{Usage: u})
		f.SetProjectUsage(messages...)
		return ref.Name
	}
	want := []string{runs("box", "ws1")}
	start := time.Now()
	enough := errors.New("enough")
	err := w.Target.WatchMetrics(t.Context(), func(m *targetsv1alpha1.TargetMetrics) error {
		s := m.GetSamples()
		if len(s) != 1 || len(s[0].GetInstances()) != len(want) || s[0].GetProject() != nil || s[0].GetTime().AsTime().Before(start) {
			t.Fatalf("got %v, want one sample of now with %v and no project", s, want)
		}
		for i, in := range s[0].GetInstances() {
			if in.GetName() != want[i] || in.Cpu != nil {
				t.Errorf("instance %d is %v, want %s without numbers", i, in, want[i])
			}
		}
		if len(want) == 2 {
			return enough
		}
		want = append(want, runs("later", "ws2"))
		return nil
	})
	if !errors.Is(err, enough) {
		t.Fatal(err)
	}
}

// TestWatchMetricsAfterANodeCameBack: the minutes that lacked a node are
// sent again once every node is read, tried again until they could be, and
// once alone; the last sample stays the watch's own.
func TestWatchMetricsAfterANodeCameBack(t *testing.T) {
	w, f := newWorld(t, nil)
	minute := timestamppb.New(time.Now().Truncate(time.Minute).Add(-10 * time.Minute))
	message := func(unread int32, points ...*hangartenancy.ProjectUsagePoint) *hangartenancy.WatchProjectUsageResponse {
		return &hangartenancy.WatchProjectUsageResponse{Usage: &hangartenancy.ProjectUsageResponse{NodesUnread: unread, Points: points, Latest: &hangartenancy.ProjectUsagePoint{Time: timestamppb.Now(), Cpus: total(7)}}}
	}
	hour := func(unread int32, cpus float64) *hangartenancy.ProjectUsageResponse {
		return &hangartenancy.ProjectUsageResponse{NodesUnread: unread, Points: []*hangartenancy.ProjectUsagePoint{{Time: minute, Cpus: total(cpus)}}, Latest: &hangartenancy.ProjectUsagePoint{Time: minute, Cpus: total(1)}}
	}
	f.SetProjectUsage(message(1, &hangartenancy.ProjectUsagePoint{Time: minute, Cpus: total(2)}), message(1), message(0), message(0), message(0), message(0))
	// Not answered, then with a node unread again, then whole.
	f.AnswerProjectUsage(nil, hour(1, 3), hour(0, 5))
	got := watchMessages(t, w.Target, 6)
	for i, want := range []float64{2, 0, 0, 3, 5, 0} {
		s := got[i].GetSamples()
		if (want != 0) != (len(s) == 2) || (want != 0 && s[0].GetProject().GetCpu() != want) {
			t.Errorf("message %d is %v, want the minute at %v CPUs (0: not there)", i, s, want)
		}
		if last := s[len(s)-1]; last.GetProject().GetCpu() != 7 {
			t.Errorf("message %d has the last sample %v, want the watch's own", i, last)
		}
	}
}

// usageServer answers as a hangar whose project has one sample, to who
// brings the token, and ends each watch after it.
type usageServer struct {
	tenancyv1alpha1connect.UnimplementedProjectCapabilityServiceHandler
}

func (usageServer) WatchProjectUsage(_ context.Context, req *connect.Request[hangartenancy.WatchProjectUsageRequest], s *connect.ServerStream[hangartenancy.WatchProjectUsageResponse]) error {
	if req.Header().Get("Authorization") != "Bearer secret" || req.Msg.GetProject() != "p" {
		return connect.NewError(connect.CodeUnauthenticated, errors.New("who are you"))
	}
	return s.Send(&hangartenancy.WatchProjectUsageResponse{Interval: durationpb.New(time.Second)})
}

// TestWatchProjectUsageOnTheWire: the watch brings the project's token, one
// hangar ends is an error, so that who watches starts again, and a hangar
// without the call is told from one that fails.
func TestWatchProjectUsageOnTheWire(t *testing.T) {
	mux := http.NewServeMux()
	mux.Handle(tenancyv1alpha1connect.NewProjectCapabilityServiceHandler(usageServer{}))
	srv, old := httptest.NewServer(mux), httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	defer old.Close()
	n := 0
	count := func(*hangartenancy.WatchProjectUsageResponse) error { n++; return nil }
	if err := hangar.NewConnect(srv.URL, "p", "secret", nil).WatchProjectUsage(context.Background(), count); connect.CodeOf(err) != connect.CodeUnavailable || n != 1 {
		t.Errorf("a watch hangar ended after one message: %d messages, %v; want one and Unavailable", n, err)
	}
	if err := hangar.NewConnect(old.URL, "p", "secret", nil).WatchProjectUsage(context.Background(), count); connect.CodeOf(err) != connect.CodeUnimplemented {
		t.Errorf("a hangar without the call: %v, want Unimplemented", err)
	}
}

// TestWatchesLeaveRoomForCalls: however many watches are open at an
// endpoint, a call still goes through.
func TestWatchesLeaveRoomForCalls(t *testing.T) {
	mux := http.NewServeMux()
	mux.Handle(tenancyv1alpha1connect.NewProjectCapabilityServiceHandler(openWatches{}))
	srv := httptest.NewServer(mux)
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), testutil.Wait)
	defer cancel()
	c := hangar.NewConnect(srv.URL, "p", "secret", nil)
	open := make(chan struct{})
	for range 10 {
		go func() {
			_ = c.WatchProjectUsage(ctx, func(*hangartenancy.WatchProjectUsageResponse) error { open <- struct{}{}; return nil })
		}()
	}
	for i := range 10 {
		select {
		case <-open:
		case <-ctx.Done():
			t.Fatalf("%d of 10 watches opened", i)
		}
	}
	if _, err := c.ProjectUsage(ctx); err != nil {
		t.Errorf("a call beside 10 watches: %v", err)
	}
}

// openWatches keeps each watch open after its first message.
type openWatches struct {
	tenancyv1alpha1connect.UnimplementedProjectCapabilityServiceHandler
}

func (openWatches) ProjectUsage(context.Context, *connect.Request[hangartenancy.ProjectUsageRequest]) (*connect.Response[hangartenancy.ProjectUsageResponse], error) {
	return connect.NewResponse(&hangartenancy.ProjectUsageResponse{}), nil
}

func (openWatches) WatchProjectUsage(ctx context.Context, _ *connect.Request[hangartenancy.WatchProjectUsageRequest], s *connect.ServerStream[hangartenancy.WatchProjectUsageResponse]) error {
	if err := s.Send(&hangartenancy.WatchProjectUsageResponse{}); err != nil {
		return err
	}
	<-ctx.Done()
	return ctx.Err()
}

// TestWatchMetricsOfAHangarUpgraded: a watch that reads each instance, of a
// hangar without the project's usage, follows that once hangar has it.
func TestWatchMetricsOfAHangarUpgraded(t *testing.T) {
	clock := clockwork.NewFakeClockAt(time.Now())
	w, f := newWorld(t, func(c *hangar.Config) { c.Clock = clock })
	stop := errors.New("followed")
	polls := 0
	err := w.Target.WatchMetrics(t.Context(), func(m *targetsv1alpha1.TargetMetrics) error {
		s := m.GetSamples()
		if len(s) > 0 && s[len(s)-1].GetProject() != nil {
			return stop
		}
		if polls++; polls > 100 {
			return errors.New("still polling")
		}
		if polls == 1 {
			u := &hangartenancy.ProjectUsageResponse{Latest: point(timestamppb.New(clock.Now()), 100)}
			f.AnswerProjectUsage(u)
			f.SetProjectUsage(&hangartenancy.WatchProjectUsageResponse{Usage: u})
		}
		clock.Advance(30 * time.Second)
		return nil
	})
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
	if polls != 20 {
		t.Errorf("followed the project after %d reads, want 20: ten minutes of them", polls)
	}
}
