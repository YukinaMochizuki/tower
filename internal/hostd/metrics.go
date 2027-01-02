package hostd

import (
	"context"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
	"github.com/YukinaMochizuki/tower/internal/provider"
)

// How the host samples itself (docs/decisions/target-metrics.md).
const (
	HourEvery     = 10 * time.Second
	HourKept      = time.Hour
	LiveEvery     = 2 * time.Second
	LiveKept      = 5 * time.Minute
	hardwareEvery = time.Minute
	// hostTimeout bounds reading the host, and guestsTimeout its containers
	// and then its VMs. A Docker that hangs costs every reading the latter:
	// twice it and LiveEvery stay under liveGap, so that the host's live
	// samples go on.
	hostTimeout   = 5 * time.Second
	guestsTimeout = 1500 * time.Millisecond
	// A sample over longer than its series' gap is none: its mean would
	// say of a time not measured that it was.
	hourGap = 3 * HourEvery
	liveGap = 3 * LiveEvery
	// poolWait is how long the temperatures wait for the pool's state.
	poolWait = 10 * time.Second
	// metricsBatch is how many samples a message carries at most, which
	// keeps one of a host of hundreds of guests within a message's bound.
	metricsBatch = 30
)

var _ provider.MetricsWatcher = (*Host)(nil)

// metrics samples the host and keeps what it sampled, in memory alone.
type metrics struct {
	h *Host
	// start is when it was made, which its times are counted from (now).
	start time.Time
	// hour and live are each computed from their own last reading, so
	// neither changes with whether someone watches the other.
	hour, live series

	mu       sync.Mutex
	watchers int
	// seq numbers what is kept, for a watcher to say what it has seen.
	seq     uint64
	samples []kept
	// hardware is the last read, nil before the first.
	hardware    *targetsv1alpha1.HostHardware
	hardwareSeq uint64
	// changed is closed and made again whenever something is kept.
	changed chan struct{}
	// watched is signalled when someone starts watching.
	watched, watchedHardware chan struct{}
}

type kept struct {
	seq    uint64
	sample *targetsv1alpha1.MetricsSample
}

func newMetrics(h *Host) *metrics {
	return &metrics{
		h:     h,
		start: h.clock.Now(),
		hour:  series{kind: targetsv1alpha1.MetricsSeries_METRICS_SERIES_HOUR},
		live:  series{kind: targetsv1alpha1.MetricsSeries_METRICS_SERIES_LIVE},

		changed:         make(chan struct{}),
		watched:         make(chan struct{}, 1),
		watchedHardware: make(chan struct{}, 1),
	}
}

// now is start and the time passed since, so that a sample is never before
// the one before it, though the host's clock is set back.
func (m *metrics) now() time.Time { return m.start.Add(m.h.clock.Since(m.start)) }

// run samples until ctx is done: every LiveEvery while someone watches,
// every HourEvery otherwise.
func (m *metrics) run(ctx context.Context) {
	failing := false
	for ctx.Err() == nil {
		live := m.isWatched()
		r, err := m.read(ctx)
		if err != nil && ctx.Err() == nil && !failing {
			m.h.log.Warn("sampling the host failed; it goes on trying", "error", err)
		}
		failing = err != nil
		if err == nil {
			m.take(r, live)
		}
		wait := HourEvery
		if live {
			wait = LiveEvery
		}
		select {
		case <-ctx.Done():
		case <-m.watched:
		case <-m.h.clock.After(wait):
		}
	}
}

// runHardware reads the hardware while someone watches. zpool hangs on a
// pool whose devices are gone, so the pool is waited for a moment alone, is
// unknown after it, and is not asked for again while it does not answer.
func (m *metrics) runHardware(ctx context.Context) {
	var pool <-chan *targetsv1alpha1.ZfsPool
	for ctx.Err() == nil {
		var next <-chan time.Time
		if m.isWatched() {
			hw := m.readTemperatures(ctx)
			select {
			case <-pool:
				pool = nil // it came too late, and says nothing of now
			default:
			}
			if pool == nil {
				pool = m.readPool(ctx)
				select {
				case hw.Pool = <-pool:
					pool = nil
				case <-m.h.clock.After(poolWait):
				case <-ctx.Done():
					return
				}
			}
			m.mu.Lock()
			m.seq++
			m.hardware, m.hardwareSeq = hw, m.seq
			m.signalLocked()
			m.mu.Unlock()
			next = m.h.clock.After(hardwareEvery)
		}
		select {
		case <-ctx.Done():
		case <-next:
		case <-m.watchedHardware:
		}
	}
}

func (m *metrics) isWatched() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.watchers > 0
}

func (m *metrics) signalLocked() {
	close(m.changed)
	m.changed = make(chan struct{})
}

// take keeps the samples r ends.
func (m *metrics) take(r *reading, live bool) {
	var fresh []*targetsv1alpha1.MetricsSample
	// Readings are LiveEvery apart at best, so one is never exactly
	// HourEvery after another.
	if s := m.hour.next(r, HourEvery-LiveEvery/2, hourGap); s != nil {
		fresh = append(fresh, s)
	}
	if live {
		// A reading from before someone watched is no start of a live
		// sample.
		if s := m.live.next(r, LiveEvery/2, liveGap); s != nil {
			fresh = append(fresh, s)
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pruneLocked(r.host.at)
	for _, s := range fresh {
		m.seq++
		m.samples = append(m.samples, kept{seq: m.seq, sample: s})
	}
	if len(fresh) > 0 {
		m.signalLocked()
	}
}

func (m *metrics) pruneLocked(now time.Time) {
	out := m.samples[:0]
	for _, k := range m.samples {
		age := HourKept
		if k.sample.GetSeries() == targetsv1alpha1.MetricsSeries_METRICS_SERIES_LIVE {
			age = LiveKept
		}
		if now.Sub(k.sample.GetTime().AsTime()) < age {
			out = append(out, k)
		}
	}
	clear(m.samples[len(out):])
	m.samples = out
}

// since is what was kept after seq, how far that goes, and what is closed
// once there is more.
func (m *metrics) since(seq uint64) (samples []*targetsv1alpha1.MetricsSample, hw *targetsv1alpha1.HostHardware, now uint64, more <-chan struct{}) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, k := range m.samples {
		if k.seq > seq {
			samples = append(samples, k.sample)
		}
	}
	if m.hardwareSeq > seq {
		hw = m.hardware
	}
	return samples, hw, m.seq, m.changed
}

// watch counts one more watcher until the returned leave is called.
func (m *metrics) watch() (leave func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pruneLocked(m.now())
	if m.watchers++; m.watchers == 1 {
		for _, c := range []chan struct{}{m.watched, m.watchedHardware} {
			select {
			case c <- struct{}{}:
			default:
			}
		}
	}
	return func() {
		m.mu.Lock()
		m.watchers--
		m.mu.Unlock()
	}
}

// WatchMetrics sends what is kept, then what is sampled until ctx is done
// or send fails. A watcher slower than the samples gets them later, in
// larger messages; it holds up nothing.
func (h *Host) WatchMetrics(ctx context.Context, send func(*targetsv1alpha1.TargetMetrics) error) error {
	defer h.metrics.watch()()
	var seen uint64
	caughtUp := false
	for {
		samples, hw, now, more := h.metrics.since(seen)
		seen = now
		for {
			n := min(len(samples), metricsBatch)
			msg := &targetsv1alpha1.TargetMetrics{Samples: samples[:n], Hardware: hw}
			samples, hw = samples[n:], nil
			msg.CaughtUp = !caughtUp && len(samples) == 0
			if len(msg.GetSamples()) > 0 || msg.GetHardware() != nil || msg.GetCaughtUp() {
				if err := send(msg); err != nil {
					return err
				}
			}
			if len(samples) == 0 {
				break
			}
		}
		caughtUp = true
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-more:
		}
	}
}

// reading is the host's counters at one time.
type reading struct {
	host   hostReading
	guests guestsReading
}

type hostReading struct {
	at   time.Time
	c    driver.HostCounters
	cpus int
}

// guestsReading is read a moment after the host's; err says it could not
// be.
type guestsReading struct {
	at     time.Time
	guests map[string]guestReading
	order  []string
	err    error
}

type guestReading struct {
	driver.GuestUsage
	kind targetsv1alpha1.InstanceMemoryKind
}

func (m *metrics) read(ctx context.Context) (*reading, error) {
	host, err := m.readHost(ctx)
	if err != nil {
		return nil, err
	}
	return &reading{host: host, guests: m.readGuests(ctx)}, nil
}

func (m *metrics) readHost(ctx context.Context) (hostReading, error) {
	ctx, cancel := context.WithTimeout(ctx, hostTimeout)
	defer cancel()
	info, err := m.h.d.Host.Info(ctx)
	if err != nil {
		return hostReading{}, err
	}
	c, err := m.h.d.Host.Counters(ctx)
	if err != nil {
		return hostReading{}, err
	}
	return hostReading{at: m.now(), c: c, cpus: info.CPUs}, nil
}

func (m *metrics) readGuests(ctx context.Context) guestsReading {
	g := guestsReading{guests: map[string]guestReading{}}
	for _, d := range []struct {
		usage func(context.Context) ([]driver.GuestUsage, error)
		kind  targetsv1alpha1.InstanceMemoryKind
	}{
		{m.h.d.Containers.Usage, targetsv1alpha1.InstanceMemoryKind_INSTANCE_MEMORY_KIND_USED},
		{m.h.d.VMs.Usage, targetsv1alpha1.InstanceMemoryKind_INSTANCE_MEMORY_KIND_HELD},
	} {
		uctx, cancel := context.WithTimeout(ctx, guestsTimeout)
		used, err := d.usage(uctx)
		cancel()
		if err != nil {
			g.err = err
			break
		}
		for _, u := range used {
			if m.h.mine(u.Labels) {
				if u.Err != nil {
					m.h.log.Debug("reading a guest's usage failed", "guest", u.Name, "error", u.Err)
				}
				g.guests[u.Name] = guestReading{u, d.kind}
				g.order = append(g.order, u.Name)
			}
		}
	}
	g.at = m.now()
	if g.err != nil {
		// The host's numbers are good without its guests'.
		m.h.log.Debug("reading the guests' usage failed", "error", g.err)
	}
	return g
}

func (m *metrics) readTemperatures(ctx context.Context) *targetsv1alpha1.HostHardware {
	hw := &targetsv1alpha1.HostHardware{Time: timestamppb.New(m.now())}
	temps, err := m.h.d.Host.Temperatures(ctx)
	if err != nil {
		m.h.log.Debug("reading the temperatures failed", "error", err)
	}
	for _, t := range temps {
		out := &targetsv1alpha1.Temperature{Label: t.Label, Celsius: t.Celsius}
		if t.High > 0 {
			out.HighCelsius = &t.High
		}
		hw.Temperatures = append(hw.Temperatures, out)
	}
	return hw
}

// readPool gives the pool's state once zpool has answered, nil when it
// could not be read.
func (m *metrics) readPool(ctx context.Context) <-chan *targetsv1alpha1.ZfsPool {
	out := make(chan *targetsv1alpha1.ZfsPool, 1)
	go func() {
		pool, err := m.h.d.Storage.Pool(ctx)
		if err != nil {
			m.h.log.Debug("reading the pool failed", "error", err)
			out <- nil
			return
		}
		check, err := m.h.d.Storage.PoolCheck(ctx)
		if err != nil {
			m.h.log.Debug("reading the pool's check failed", "error", err)
			out <- nil
			return
		}
		out <- &targetsv1alpha1.ZfsPool{
			Name: pool.Name, Health: pool.Health, SizeBytes: int64(pool.Size), FreeBytes: int64(pool.Free),
			Errors: int64(check.Errors), Scan: check.Scan,
		}
	}()
	return out
}

// series makes samples of one kind, each from the reading the one before
// it ended with.
type series struct {
	kind targetsv1alpha1.MetricsSeries
	last *reading
}

// next is the sample r ends, nil if the last ended less than least before
// it, or there is none to start from; one more than most before it is
// none.
func (s *series) next(r *reading, least, most time.Duration) *targetsv1alpha1.MetricsSample {
	last := s.last
	if last != nil && r.host.at.Sub(last.host.at) < least {
		return nil
	}
	s.last = r
	if last == nil || r.host.at.Sub(last.host.at) > most {
		return nil
	}
	out := &targetsv1alpha1.MetricsSample{
		Series: s.kind, Time: timestamppb.New(r.host.at), Interval: durationpb.New(r.host.at.Sub(last.host.at)),
		Host: hostSample(last.host, r.host), InstancesUnknown: r.guests.err != nil,
	}
	if r.guests.err != nil {
		return out
	}
	for _, name := range r.guests.order {
		g := r.guests.guests[name]
		in := &targetsv1alpha1.InstanceSample{
			Project: g.Labels[driver.LabelProject], Name: g.Labels[driver.LabelInstance], Cpus: int32(g.CPUs),
			MemoryLimitBytes: int64(g.MemoryLimit), MemoryKind: g.kind,
		}
		if g.Err == nil {
			memory := int64(g.Memory)
			in.MemoryBytes = &memory
			if before, ok := last.guests.guests[name]; ok && before.Err == nil {
				d := r.guests.at.Sub(last.guests.at)
				in.Cpu = share(before.CPU, g.CPU, d)
				in.DiskRead, in.DiskWrite = flow(before.Disks, g.Disks, d)
				if before.Net != nil && g.Net != nil {
					in.NetReceive, in.NetSend = flow(map[string]driver.Flow{"": *before.Net}, map[string]driver.Flow{"": *g.Net}, d)
				}
			}
		}
		out.Instances = append(out.Instances, in)
	}
	return out
}

func hostSample(a, b hostReading) *targetsv1alpha1.HostSample {
	d := b.at.Sub(a.at)
	s := &targetsv1alpha1.HostSample{
		Cpus: int32(b.cpus), Load: b.c.Load, Uptime: durationpb.New(b.c.Uptime),
		MemoryTotalBytes: int64(b.c.MemoryTotal), MemoryAvailableBytes: int64(b.c.MemoryAvailable),
		CpuPressure: waited(a.c.CPUWait, b.c.CPUWait, d), MemoryPressure: waited(a.c.MemWait, b.c.MemWait, d), IoPressure: waited(a.c.IOWait, b.c.IOWait, d),
	}
	// Every counter starts again as the host boots.
	if b.c.Uptime < a.c.Uptime {
		return s
	}
	s.Cpu = ratio(a.c.CPUBusy, b.c.CPUBusy, a.c.CPUTotal, b.c.CPUTotal)
	s.DiskRead, s.DiskWrite = flow(a.c.Disks, b.c.Disks, d)
	s.NetReceive, s.NetSend = flow(a.c.Nets, b.c.Nets, d)
	if b.c.ZFSCache != nil {
		held := int64(*b.c.ZFSCache)
		s.ZfsCacheBytes = &held
	}
	if a.c.ZFSHits != nil && b.c.ZFSHits != nil && a.c.ZFSMisses != nil && b.c.ZFSMisses != nil {
		s.ZfsCacheHits = ratio(*a.c.ZFSHits, *b.c.ZFSHits, *a.c.ZFSHits+*a.c.ZFSMisses, *b.c.ZFSHits+*b.c.ZFSMisses)
	}
	return s
}

// ratio is how much of a total's growth a part's was; nil when the total
// did not grow, or a counter went back.
func ratio(a, b, totalA, totalB uint64) *float64 {
	if b < a || totalB <= totalA {
		return nil
	}
	r := min(1, float64(b-a)/float64(totalB-totalA))
	return &r
}

// share is a time's growth over an interval; nil when it went back, as a
// guest's does when it starts again.
func share(a, b, d time.Duration) *float64 {
	if b < a || d <= 0 {
		return nil
	}
	s := float64(b-a) / float64(d)
	return &s
}

func waited(a, b *time.Duration, d time.Duration) *float64 {
	if a == nil || b == nil {
		return nil
	}
	s := share(*a, *b, d)
	if s != nil {
		*s = min(1, *s)
	}
	return s
}

// flow is the bytes a second through the devices in both readings: one
// just plugged in has counted since before the interval. Both are nil when
// there is no such device, or the counters of one went back: what the
// others did is not the whole.
func flow(a, b map[string]driver.Flow, d time.Duration) (in, out *float64) {
	if d <= 0 {
		return nil, nil
	}
	var i, o float64
	counted := false
	for name, now := range b {
		before, ok := a[name]
		if !ok {
			continue
		}
		if now.In < before.In || now.Out < before.Out {
			return nil, nil
		}
		counted = true
		i += float64(now.In-before.In) / d.Seconds()
		o += float64(now.Out-before.Out) / d.Seconds()
	}
	if !counted {
		return nil, nil
	}
	return &i, &o
}
