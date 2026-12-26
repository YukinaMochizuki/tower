package hangar

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	hangarcompute "github.com/YukinaMochizuki/hangar/gen/go/hangar/compute/v1alpha1"

	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/provider"
)

// How hangar samples a machine (hangar: docs/decisions/machine-usage.md),
// and how often a watched target is read.
const (
	metricsEvery = 30 * time.Second
	usageMinute  = time.Minute
	usageSample  = 10 * time.Second
	// minuteSettled is how long after a minute's end every node has its
	// point: a sample later, and their clocks' skew.
	minuteSettled = 15 * time.Second
)

var _ provider.MetricsWatcher = (*Target)(nil)

// WatchMetrics follows the project's usage (projectmetrics.go), or, of a
// hangar older than that, reads each instance's. hangar says nothing of its
// nodes, so there is no host.
func (t *Target) WatchMetrics(ctx context.Context, send func(*targetsv1alpha1.TargetMetrics) error) error {
	err := t.watchProject(ctx, send)
	if connect.CodeOf(err) == connect.CodeUnimplemented {
		return t.pollUsage(ctx, send)
	}
	return err
}

// pollUsage reads each running instance's usage from hangar, which keeps
// the last hour of it, every metricsEvery. It sends after every read, though
// no instance runs, so that a target with none is told from one that went
// silent. Once hangar was upgraded, it follows the project's usage.
func (t *Target) pollUsage(ctx context.Context, send func(*targetsv1alpha1.TargetMetrics) error) error {
	var w usageWatch
	tick := t.clock.NewTicker(metricsEvery)
	defer tick.Stop()
	asked := t.clock.Now()
	for caughtUp := false; ; caughtUp = true {
		now := t.clock.Now()
		if now.Sub(asked) >= projectAgainEvery {
			asked = now
			if _, err := t.api.ProjectUsage(ctx); err == nil {
				return t.watchProject(ctx, send)
			}
		}
		used, err := t.usages(ctx, w.last)
		if err != nil {
			return fmt.Errorf("target %s: reading its instances' usage: %w", t.cfg.Target, providerError(err))
		}
		if err := send(&targetsv1alpha1.TargetMetrics{Samples: w.next(used, now), CaughtUp: !caughtUp}); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.Chan():
		}
	}
}

// usage is what hangar says of an instance's machine; one without points
// or latest was not read.
type usage struct {
	project, instance string
	*hangarcompute.UsageResponse
}

func (u usage) key() string { return u.project + "/" + u.instance }

// usageWatch is what one watch has read of each instance, by its key.
type usageWatch struct {
	last map[string]usage
	// through is the end of the last minute sent. It is each instance's
	// own: one that was not read has its minutes sent once it is.
	through map[string]time.Time
}

// next are the samples to send for what was read at now.
func (w *usageWatch) next(used []usage, now time.Time) []*targetsv1alpha1.MetricsSample {
	samples, through := minutes(used, w.through, now.Add(-minuteSettled))
	w.last, w.through = map[string]usage{}, through
	for _, u := range used {
		w.last[u.key()] = u
	}
	return append(samples, latest(used, now))
}

// usages reads the running instances one after another: the endpoint's
// front door takes few requests a second from tower, whose own work comes
// first. One that does not answer is listed by what last said of it, if
// anything did, without its numbers.
func (t *Target) usages(ctx context.Context, last map[string]usage) ([]usage, error) {
	containers, err := t.api.Containers().List(ctx, t.selector())
	if err != nil {
		return nil, err
	}
	vms, err := t.api.VirtualMachines().List(ctx, t.selector())
	if err != nil {
		return nil, err
	}
	var out []usage
	var unsupported error
	asked, older := 0, 0
	read := func(kind, name string, labels map[string]string, stopped bool) error {
		if labels[LabelInstance] == "" || stopped {
			return nil // tower's own, as the system container, or not running
		}
		asked++
		r, err := t.api.Usage(ctx, kind, name)
		u := usage{labels[LabelProject], labels[LabelInstance], r}
		switch {
		case err == nil:
			out = append(out, u)
		case ctx.Err() != nil:
			return ctx.Err()
		case connect.CodeOf(err) == connect.CodeFailedPrecondition, connect.CodeOf(err) == connect.CodeNotFound, errors.Is(err, ErrNotFound):
			// Not running, or gone since it was listed.
		default:
			if connect.CodeOf(err) == connect.CodeUnimplemented {
				unsupported = err
				older++
			}
			t.log.Debug("reading an instance's usage failed", "instance", u.key(), "error", err)
			was := last[u.key()]
			u.UsageResponse = &hangarcompute.UsageResponse{Vcpus: was.GetVcpus(), MemoryLimitBytes: was.GetMemoryLimitBytes(), MemoryKind: was.GetMemoryKind()}
			out = append(out, u)
		}
		return nil
	}
	for _, c := range containers {
		if err := read("Container", c.GetMetadata().GetName(), c.GetMetadata().GetLabels(), containerObj(c).stopped); err != nil {
			return nil, err
		}
	}
	for _, v := range vms {
		if err := read("VirtualMachine", v.GetMetadata().GetName(), v.GetMetadata().GetLabels(), vmObj(v).stopped); err != nil {
			return nil, err
		}
	}
	// One node of hangar may be older than the call. When every one asked
	// is, hangar is.
	if older > 0 && older == asked {
		return nil, fmt.Errorf("%w: %w", unsupported, provider.ErrUnsupported)
	}
	return out, nil
}

// minutes are the minutes that ended by until and, for each instance,
// after its own in through; and through after them.
func minutes(used []usage, through map[string]time.Time, until time.Time) ([]*targetsv1alpha1.MetricsSample, map[string]time.Time) {
	after := map[string]time.Time{}
	byEnd := map[int64]*targetsv1alpha1.MetricsSample{}
	for _, u := range used {
		last := through[u.key()]
		after[u.key()] = last
		for _, p := range u.GetPoints() {
			end := p.GetTime().AsTime().Truncate(usageMinute).Add(usageMinute)
			if !end.After(last) || end.After(until) {
				continue
			}
			s := byEnd[end.Unix()]
			if s == nil {
				s = &targetsv1alpha1.MetricsSample{
					Series: targetsv1alpha1.MetricsSeries_METRICS_SERIES_HOUR, Time: timestamppb.New(end), Interval: durationpb.New(usageMinute),
				}
				byEnd[end.Unix()] = s
			}
			s.Instances = append(s.Instances, u.sample(p))
			if end.After(after[u.key()]) {
				after[u.key()] = end
			}
		}
	}
	var out []*targetsv1alpha1.MetricsSample
	for _, end := range slices.Sorted(maps.Keys(byEnd)) {
		out = append(out, byEnd[end])
	}
	return out, after
}

// latest is each running instance's last sample, as one: nodes take them
// within a few seconds of each other. An instance without one is there,
// its numbers unset; with none at all, the sample is of now.
func latest(used []usage, now time.Time) *targetsv1alpha1.MetricsSample {
	s := &targetsv1alpha1.MetricsSample{Series: targetsv1alpha1.MetricsSeries_METRICS_SERIES_LIVE, Interval: durationpb.New(usageSample)}
	for _, u := range used {
		p := u.GetLatest()
		if t := p.GetTime(); t != nil && (s.Time == nil || t.AsTime().After(s.GetTime().AsTime())) {
			s.Time = t
		}
		s.Instances = append(s.Instances, u.sample(p))
	}
	if s.Time == nil {
		s.Time = timestamppb.New(now)
	}
	return s
}

// sample is u at p, nil for not measured.
func (u usage) sample(p *hangarcompute.MachineUsagePoint) *targetsv1alpha1.InstanceSample {
	s := &targetsv1alpha1.InstanceSample{
		Project: u.project, Name: u.instance, Cpus: u.GetVcpus(), MemoryLimitBytes: u.GetMemoryLimitBytes(),
		MemoryKind: memoryKind(u.GetMemoryKind()),
	}
	if p != nil {
		cpu := p.GetCpu() * float64(u.GetVcpus())
		s.Cpu, s.MemoryBytes = &cpu, p.MemoryBytes
	}
	return s
}

func memoryKind(k hangarcompute.MachineMemoryKind) targetsv1alpha1.InstanceMemoryKind {
	switch k {
	case hangarcompute.MachineMemoryKind_MACHINE_MEMORY_KIND_GUEST_USED:
		return targetsv1alpha1.InstanceMemoryKind_INSTANCE_MEMORY_KIND_USED
	case hangarcompute.MachineMemoryKind_MACHINE_MEMORY_KIND_HOST_HELD:
		return targetsv1alpha1.InstanceMemoryKind_INSTANCE_MEMORY_KIND_HELD
	}
	return targetsv1alpha1.InstanceMemoryKind_INSTANCE_MEMORY_KIND_UNSPECIFIED
}
