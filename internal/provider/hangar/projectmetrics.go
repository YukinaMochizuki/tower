package hangar

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	hangartenancy "github.com/YukinaMochizuki/hangar/gen/go/hangar/tenancy/v1alpha1"

	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
)

// projectAgainEvery is how often the hangar of a target read the old way is
// asked whether it has the project's usage by now.
const projectAgainEvery = 10 * time.Minute

// watchProject sends the project's usage as hangar's own watch of it says
// it (hangar: docs/decisions/project-usage.md), at the interval hangar
// chooses. A minute hangar answers no longer changes, but one a node was not
// read in lacks what it had: once every node is read again, the hour is
// asked for and sent again. The last sample stays the watch's own, which a
// watch may take more often than what the call answers.
func (t *Target) watchProject(ctx context.Context, send func(*targetsv1alpha1.TargetMetrics) error) error {
	names := machineNames{}
	caughtUp, partial := false, false
	var sending error
	err := t.api.WatchProjectUsage(ctx, func(m *hangartenancy.WatchProjectUsageResponse) error {
		u := m.GetUsage()
		hour := u
		switch {
		case u.GetNodesUnread() > 0:
			partial = true
		case partial:
			whole, err := t.api.ProjectUsage(ctx)
			if err != nil {
				t.log.Debug("reading the project's hour again failed", "error", err) // the next message tries again
				break
			}
			hour, partial = whole, whole.GetNodesUnread() > 0
		}
		if err := t.nameMachines(ctx, names, slices.Concat(hour.GetMachines(), u.GetMachines())); err != nil {
			return err
		}
		samples := append(projectMinutes(hour, names), projectLatest(u, names, m.GetInterval(), t.clock.Now()))
		out := &targetsv1alpha1.TargetMetrics{Samples: samples, CaughtUp: !caughtUp}
		caughtUp = true
		sending = send(out)
		return sending
	})
	if sending != nil {
		return sending
	}
	if err != nil {
		return fmt.Errorf("target %s: watching its project's usage: %w", t.cfg.Target, providerError(err))
	}
	return nil
}

// machineNames are the Instances' names of a hangar project's objects, each
// by machineKey; an object that is no Instance's has an empty one.
type machineNames map[string]instanceName

type instanceName struct{ project, name string }

func machineKey(kind, name string) string { return kind + "/" + name }

// nameMachines adds to names those of machines it lacks. An object's labels
// never change which Instance it is, so each is looked up once.
func (t *Target) nameMachines(ctx context.Context, names machineNames, machines []*hangartenancy.ProjectMachine) error {
	var lacking []string
	for _, m := range machines {
		if key := machineKey(m.GetKind(), m.GetName()); !names.has(key) {
			lacking = append(lacking, key)
		}
	}
	if len(lacking) == 0 {
		return nil
	}
	containers, err := t.api.Containers().List(ctx, t.selector())
	if err != nil {
		return err
	}
	vms, err := t.api.VirtualMachines().List(ctx, t.selector())
	if err != nil {
		return err
	}
	for _, c := range containers {
		names.add("Container", c.GetMetadata().GetName(), c.GetMetadata().GetLabels())
	}
	for _, v := range vms {
		names.add("VirtualMachine", v.GetMetadata().GetName(), v.GetMetadata().GetLabels())
	}
	for _, key := range lacking {
		if !names.has(key) {
			names[key] = instanceName{}
		}
	}
	return nil
}

func (n machineNames) has(key string) bool { _, ok := n[key]; return ok }

func (n machineNames) add(kind, name string, labels map[string]string) {
	n[machineKey(kind, name)] = instanceName{labels[LabelProject], labels[LabelInstance]}
}

// projectMinutes are u's minutes, oldest first.
func projectMinutes(u *hangartenancy.ProjectUsageResponse, names machineNames) []*targetsv1alpha1.MetricsSample {
	var out []*targetsv1alpha1.MetricsSample
	byMinute := map[int64]*targetsv1alpha1.MetricsSample{}
	for _, p := range u.GetPoints() {
		s := &targetsv1alpha1.MetricsSample{
			Series: targetsv1alpha1.MetricsSeries_METRICS_SERIES_HOUR, Interval: durationpb.New(usageMinute),
			Time: timestamppb.New(p.GetTime().AsTime().Add(usageMinute)), Project: projectSample(p),
		}
		byMinute[p.GetTime().GetSeconds()] = s
		out = append(out, s)
	}
	for _, m := range u.GetMachines() {
		name := names[machineKey(m.GetKind(), m.GetName())]
		if name.name == "" {
			continue // in the project's totals alone
		}
		for _, p := range m.GetPoints() {
			if s := byMinute[p.GetTime().GetSeconds()]; s != nil {
				s.Instances = append(s.Instances, machineSample(name, m, p))
			}
		}
	}
	return out
}

// projectLatest is u's last sample, taken every interval. When there is
// none, as no node has one, it is of now and has the instances without
// numbers.
func projectLatest(u *hangartenancy.ProjectUsageResponse, names machineNames, interval *durationpb.Duration, now time.Time) *targetsv1alpha1.MetricsSample {
	s := &targetsv1alpha1.MetricsSample{
		Series: targetsv1alpha1.MetricsSeries_METRICS_SERIES_LIVE, Interval: interval,
		Time: u.GetLatest().GetTime(), Project: projectSample(u.GetLatest()),
	}
	if s.Time == nil {
		s.Time = timestamppb.New(now)
	}
	for _, m := range u.GetMachines() {
		if name := names[machineKey(m.GetKind(), m.GetName())]; name.name != "" {
			s.Instances = append(s.Instances, machineSample(name, m, m.GetLatest()))
		}
	}
	return s
}

// machineSample is m, the machine of the Instance of the name, at p; nil
// for not measured.
func machineSample(name instanceName, m *hangartenancy.ProjectMachine, p *hangartenancy.ProjectMachinePoint) *targetsv1alpha1.InstanceSample {
	s := &targetsv1alpha1.InstanceSample{
		Project: name.project, Name: name.name, Cpus: m.GetVcpus(), MemoryLimitBytes: m.GetMemoryLimitBytes(), MemoryKind: memoryKind(m.GetMemoryKind()),
	}
	if p == nil {
		return s
	}
	s.MemoryBytes = p.MemoryBytes
	if p.Cpu != nil {
		cpu := p.GetCpu() * float64(m.GetVcpus())
		s.Cpu = &cpu
	}
	if d := p.GetDisk(); d != nil {
		s.DiskRead, s.DiskWrite = &d.ReadBytes, &d.WriteBytes
	}
	if n := p.GetNetwork(); n != nil {
		s.NetReceive, s.NetSend = &n.ReceiveBytes, &n.TransmitBytes
	}
	return s
}

// projectSample is the project's totals at p, nil for not measured.
func projectSample(p *hangartenancy.ProjectUsagePoint) *targetsv1alpha1.ProjectSample {
	if p == nil {
		return nil
	}
	value := func(t *hangartenancy.ProjectUsageTotal) *float64 {
		if t == nil {
			return nil
		}
		return t.Value
	}
	s := &targetsv1alpha1.ProjectSample{
		CpuPressure: value(p.GetCpuPressure()), MemoryPressure: value(p.GetMemoryPressure()), IoPressure: value(p.GetIoPressure()),
	}
	// Pressure leaves every VM out, so only the sums say what is missing.
	total := func(missing *int32, t *hangartenancy.ProjectUsageTotal) *float64 {
		*missing = max(*missing, t.GetMachinesMissing())
		s.NodesMissing = max(s.NodesMissing, t.GetNodesMissing())
		return value(t)
	}
	load := func(t *hangartenancy.ProjectUsageTotal) *float64 { return total(&s.LoadMachinesMissing, t) }
	io := func(t *hangartenancy.ProjectUsageTotal) *float64 { return total(&s.IoMachinesMissing, t) }
	s.Cpu, s.Cpus = load(p.GetCpus()), load(p.GetVcpus())
	s.MemoryUsedBytes, s.MemoryUsedLimitBytes = bytesOf(load(p.GetGuestUsedMemory())), bytesOf(load(p.GetGuestUsedMemoryLimit()))
	s.MemoryHeldBytes, s.MemoryHeldLimitBytes = bytesOf(load(p.GetHostHeldMemory())), bytesOf(load(p.GetHostHeldMemoryLimit()))
	s.DiskRead, s.DiskWrite = io(p.GetDiskReadBytes()), io(p.GetDiskWriteBytes())
	s.NetReceive, s.NetSend = io(p.GetNetworkReceiveBytes()), io(p.GetNetworkTransmitBytes())
	s.FilesystemUsedBytes, s.FilesystemSizeBytes = bytesOf(io(p.GetFilesystemUsed())), bytesOf(io(p.GetFilesystemSize()))
	s.StorageUsedBytes, s.StorageSizeBytes = bytesOf(io(p.GetStorageUsed())), bytesOf(io(p.GetStorageSize()))
	return s
}

func bytesOf(v *float64) *int64 {
	if v == nil {
		return nil
	}
	n := int64(math.Round(*v))
	return &n
}
