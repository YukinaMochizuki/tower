package hostd

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jonboulle/clockwork"

	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
	"github.com/YukinaMochizuki/tower/internal/hostd/driver/fake"
)

const (
	hourSeries = targetsv1alpha1.MetricsSeries_METRICS_SERIES_HOUR
	liveSeries = targetsv1alpha1.MetricsSeries_METRICS_SERIES_LIVE
)

// sampled is a host whose sampler a test drives, with one running box.
type sampled struct {
	*testing.T
	clock *clockwork.FakeClock
	fake  *fake.Host
	h     *Host
}

const (
	boxGuest = "tower-u1"
	img      = fake.Registry + "/base@sha256:00"
)

func newSampled(t *testing.T) sampled {
	t.Helper()
	clock := clockwork.NewFakeClockAt(time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC))
	s := newSampledOn(t, clock)
	s.clock = clock
	return s
}

func newSampledOn(t *testing.T, clock clockwork.Clock) sampled {
	t.Helper()
	f, err := fake.New(fake.Options{Clock: clock, Images: []string{img}})
	if err != nil {
		t.Fatal(err)
	}
	h := &Host{cfg: Config{Target: "t1"}, d: f.Drivers(), clock: clock, log: slog.New(slog.DiscardHandler)}
	h.metrics = newMetrics(h)
	s := sampled{T: t, fake: f, h: h}
	s.guest(boxGuest, "t1", "box")
	return s
}

func (s sampled) guest(name, owner, instance string) {
	s.Helper()
	ctx := s.Context()
	d, err := s.h.d.Storage.EnsureDisk(ctx, driver.DiskSpec{Name: name, Kind: driver.Dataset, Size: 1 << 30})
	if err != nil {
		s.Fatal(err)
	}
	if err := s.h.d.Images.Pull(ctx, img); err != nil {
		s.Fatal(err)
	}
	image, err := s.h.d.Images.Local(ctx, img)
	if err != nil {
		s.Fatal(err)
	}
	labels := driver.Labels{driver.LabelOwner: owner, driver.LabelProject: "web", driver.LabelInstance: instance}
	if err := s.h.d.Containers.Create(ctx, driver.ContainerSpec{GuestSpec: driver.GuestSpec{Name: name, Disk: d.Path, CPUs: 4, Memory: 8 << 30, Labels: labels}, Image: image}); err != nil {
		s.Fatal(err)
	}
	if err := s.h.d.Containers.Start(ctx, name); err != nil {
		s.Fatal(err)
	}
}

// read takes one reading, as run does.
func (s sampled) read(live bool) {
	s.Helper()
	r, err := s.h.metrics.read(s.Context())
	if err != nil {
		s.Fatal(err)
	}
	s.h.metrics.take(r, live)
}

func (s sampled) kept(kind targetsv1alpha1.MetricsSeries) []*targetsv1alpha1.MetricsSample {
	all, _, _, _ := s.h.metrics.since(0)
	var out []*targetsv1alpha1.MetricsSample
	for _, m := range all {
		if m.GetSeries() == kind {
			out = append(out, m)
		}
	}
	return out
}

func near(t *testing.T, what string, got *float64, want float64) {
	t.Helper()
	if got == nil || math.Abs(*got-want) > 1e-9 {
		t.Errorf("%s is %v, want %v", what, got, want)
	}
}

func counters(up time.Duration, busy, total uint64, disks map[string]driver.Flow) driver.HostCounters {
	wait, hits, misses, cache := up/4, total*9, total, uint64(1<<30)
	return driver.HostCounters{
		CPUBusy: busy, CPUTotal: total, Uptime: up, MemoryTotal: 64 << 30, MemoryAvailable: 32 << 30, Disks: disks, Nets: map[string]driver.Flow{},
		CPUWait: &wait, ZFSHits: &hits, ZFSMisses: &misses, ZFSCache: &cache,
	}
}

// TestASampleIsItsIntervalsMean: rates are what counters grew by over the
// interval between two readings; a disk plugged in meanwhile, whose counter
// is of all its life, adds nothing; another target's guest is not named.
func TestASampleIsItsIntervalsMean(t *testing.T) {
	s := newSampled(t)
	s.guest("tower-other", "t2", "theirs")
	s.fake.SetCounters(counters(100*time.Second, 1000, 4000, map[string]driver.Flow{"sda": {In: 5000, Out: 100}}))
	s.fake.SetUsage(boxGuest, 40*time.Second, 1<<30)
	s.fake.SetFlows(boxGuest, map[string]driver.Flow{"disk": {In: 100, Out: 1000}}, &driver.Flow{In: 10, Out: 0})
	s.read(false)
	s.clock.Advance(HourEvery)
	s.fake.SetCounters(counters(110*time.Second, 1250, 5000, map[string]driver.Flow{"sda": {In: 25000, Out: 1100}, "sdb": {In: 1 << 50, Out: 1 << 50}}))
	s.fake.SetUsage(boxGuest, 55*time.Second, 2<<30)
	s.fake.SetFlows(boxGuest, map[string]driver.Flow{"disk": {In: 400, Out: 1200}}, &driver.Flow{In: 50, Out: 10})
	s.read(false)

	got := s.kept(hourSeries)
	if len(got) != 1 || got[0].GetInterval().AsDuration() != HourEvery || !got[0].GetTime().AsTime().Equal(s.clock.Now()) {
		t.Fatalf("kept %v, want one sample of the ten seconds before now", got)
	}
	h := got[0].GetHost()
	near(t, "the CPU", h.Cpu, 0.25)
	near(t, "the CPU's pressure", h.CpuPressure, 0.25)
	near(t, "the disks' reads", h.DiskRead, 2000)
	near(t, "the disks' writes", h.DiskWrite, 100)
	near(t, "ZFS's hits", h.ZfsCacheHits, 0.9)
	if h.MemoryPressure != nil {
		t.Errorf("a pressure the host does not say is %v", *h.MemoryPressure)
	}
	in := got[0].GetInstances()
	if len(in) != 1 || in[0].GetProject() != "web" || in[0].GetName() != "box" || in[0].GetMemoryBytes() != 2<<30 || in[0].GetCpus() != 4 {
		t.Fatalf("instances %v, want the target's own box", in)
	}
	near(t, "the box's CPUs", in[0].Cpu, 1.5)
	near(t, "the box's reads", in[0].DiskRead, 30)
	near(t, "the box's writes", in[0].DiskWrite, 20)
	near(t, "what the box received", in[0].NetReceive, 4)
	near(t, "what the box sent", in[0].NetSend, 1)
}

// TestACounterThatStartsAgainIsUnknown: a box restarted, or a host, has no
// rate for the interval it happened in, rather than a wrong one, and has
// one again after it.
func TestACounterThatStartsAgainIsUnknown(t *testing.T) {
	s := newSampled(t)
	var disk uint64
	step := func(up time.Duration, busy, total uint64, box time.Duration) *targetsv1alpha1.MetricsSample {
		s.clock.Advance(HourEvery)
		s.fake.SetCounters(counters(up, busy, total, nil))
		s.fake.SetUsage(boxGuest, box, 1)
		// Its disk counts on over its start, by more than its root, which
		// starts again, falls.
		disk += 1 << 40
		s.fake.SetFlows(boxGuest, map[string]driver.Flow{"disk": {In: disk}, "root": {In: uint64(box)}}, nil)
		s.read(false)
		k := s.kept(hourSeries)
		if len(k) == 0 {
			return nil
		}
		return k[len(k)-1]
	}
	step(1000*time.Second, 9000, 10000, 500*time.Second)
	m := step(5*time.Second, 10, 100, time.Second)
	if m.GetHost().Cpu != nil || m.GetHost().DiskRead != nil || m.GetInstances()[0].Cpu != nil || m.GetInstances()[0].DiskRead != nil {
		t.Errorf("over a reboot: %v, want no rates", m)
	}
	m = step(15*time.Second, 60, 200, 6*time.Second)
	near(t, "the CPU after it", m.GetHost().Cpu, 0.5)
	in := m.GetInstances()[0]
	near(t, "the box's CPUs after it", in.Cpu, 0.5)
	near(t, "the box's reads after it", in.DiskRead, 5e8+(1<<40)/10.0)
	if in.NetReceive != nil || in.NetSend != nil {
		t.Errorf("a network not known is %v, want it unset", in)
	}
}

// TestGuestsThatCannotBeReadAreUnknown: a Docker that fails costs the
// guests, not the host, and is not a host without guests.
func TestGuestsThatCannotBeReadAreUnknown(t *testing.T) {
	s := newSampled(t)
	s.read(false)
	s.fake.Fail("containers.Usage", errors.New("docker hangs"))
	s.clock.Advance(HourEvery)
	s.read(false)
	s.fake.Fail("containers.Usage", nil)
	s.clock.Advance(HourEvery)
	s.read(false)
	got := s.kept(hourSeries)
	if len(got) != 2 || !got[0].GetInstancesUnknown() || got[0].GetHost() == nil {
		t.Fatalf("kept %v, want the first with its host and its instances unknown", got)
	}
	if in := got[1].GetInstances(); got[1].GetInstancesUnknown() || len(in) != 1 || in[0].Cpu != nil {
		t.Errorf("after it: %v, want the box, its CPU unknown", got[1])
	}
}

// TestSeriesAreKeptApart: while watched the hour's samples stay ten
// seconds apart, and each series is kept for its own time.
func TestSeriesAreKeptApart(t *testing.T) {
	s := newSampled(t)
	for range int(HourKept/LiveEvery) + 100 {
		s.read(true)
		s.clock.Advance(LiveEvery)
	}
	hour, live := s.kept(hourSeries), s.kept(liveSeries)
	if n := int(HourKept / HourEvery); len(hour) < n-1 || len(hour) > n+1 {
		t.Errorf("%d samples of the hour, want about %d", len(hour), n)
	}
	if n := int(LiveKept / LiveEvery); len(live) < n-1 || len(live) > n+1 {
		t.Errorf("%d live samples, want about %d", len(live), n)
	}
	for _, m := range hour {
		if m.GetInterval().AsDuration() != HourEvery {
			t.Fatalf("a sample of the hour covers %v", m.GetInterval().AsDuration())
		}
	}
}

// watching is a sampler running in a bubble of synctest, and one watcher
// of it: what it was sent, in order.
type watching struct {
	mu  sync.Mutex
	got []*targetsv1alpha1.TargetMetrics
}

func (w *watching) start(t *testing.T, h *Host) (leave func()) {
	ctx, cancel := context.WithCancel(t.Context())
	left := make(chan error, 1)
	go func() {
		left <- h.WatchMetrics(ctx, func(m *targetsv1alpha1.TargetMetrics) error {
			w.mu.Lock()
			defer w.mu.Unlock()
			w.got = append(w.got, m)
			return nil
		})
	}()
	return func() {
		cancel()
		if err := <-left; !errors.Is(err, context.Canceled) {
			t.Errorf("the watch ended with %v", err)
		}
	}
}

// taken is what it was sent since it was last asked.
func (w *watching) taken() []*targetsv1alpha1.TargetMetrics {
	synctest.Wait()
	w.mu.Lock()
	defer w.mu.Unlock()
	got := w.got
	w.got = nil
	return got
}

func samplesOf(ms []*targetsv1alpha1.TargetMetrics, kind targetsv1alpha1.MetricsSeries) []*targetsv1alpha1.MetricsSample {
	var out []*targetsv1alpha1.MetricsSample
	for _, m := range ms {
		for _, s := range m.GetSamples() {
			if s.GetSeries() == kind {
				out = append(out, s)
			}
		}
	}
	return out
}

// sampling runs fn in a bubble, beside a host that samples itself on the
// bubble's time. setup changes the host's drivers, before it starts to read
// them.
func sampling(t *testing.T, setup func(d *driver.Drivers), fn func(t *testing.T, s sampled)) {
	synctest.Test(t, func(t *testing.T) {
		s := newSampledOn(t, clockwork.NewRealClock())
		setup(&s.h.d)
		ctx, cancel := context.WithCancel(t.Context())
		var g sync.WaitGroup
		g.Go(func() { s.h.metrics.run(ctx) })
		g.Go(func() { s.h.metrics.runHardware(ctx) })
		defer func() { cancel(); g.Wait() }()
		fn(t, s)
	})
}

// counting counts the readings taken of the host.
type counting struct {
	driver.Host
	n atomic.Int32
}

func (c *counting) Counters(ctx context.Context) (driver.HostCounters, error) {
	c.n.Add(1)
	return c.Host.Counters(ctx)
}

// TestTheHostSamplesFasterWhileWatched: a watcher gets what is kept, then
// a sample every LiveEvery; once it leaves the host goes back to one
// reading every HourEvery.
func TestTheHostSamplesFasterWhileWatched(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSampledOn(t, clockwork.NewRealClock())
		reads := &counting{Host: s.h.d.Host}
		s.h.d.Host = reads
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); s.h.metrics.run(ctx) }()
		defer func() { cancel(); <-done }()
		time.Sleep(3*HourEvery + time.Second) //nolint:forbidigo // virtual time

		var w watching
		leave := w.start(t, s.h)
		if got := w.taken(); len(got) != 1 || !got[0].GetCaughtUp() || len(got[0].GetSamples()) != 3 {
			t.Fatalf("at first: %v, want the three samples kept, caught up", got)
		}
		time.Sleep(10 * LiveEvery) //nolint:forbidigo // virtual time
		live := samplesOf(w.taken(), liveSeries)
		if len(live) < 9 || len(live) > 10 {
			t.Fatalf("%d live samples in %v, want one every %v", len(live), 10*LiveEvery, LiveEvery)
		}
		for _, m := range live {
			if m.GetInterval().AsDuration() != LiveEvery {
				t.Errorf("a live sample covers %v", m.GetInterval().AsDuration())
			}
		}

		leave()
		time.Sleep(HourEvery) //nolint:forbidigo // virtual time
		synctest.Wait()
		reads.n.Store(0)
		time.Sleep(10 * HourEvery) //nolint:forbidigo // virtual time
		synctest.Wait()
		if n := reads.n.Load(); n < 9 || n > 11 {
			t.Errorf("%d readings in %v after the watcher left, want one every %v", n, 10*HourEvery, HourEvery)
		}
	})
}

// hungContainers is a Docker that never answers.
type hungContainers struct{ driver.Containers }

func (hungContainers) Usage(ctx context.Context) ([]driver.GuestUsage, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestADockerThatHangsCostsTheGuestsAlone: the host's live samples go on
// while Docker answers nothing.
func TestADockerThatHangsCostsTheGuestsAlone(t *testing.T) {
	setup := func(d *driver.Drivers) { d.Containers = hungContainers{d.Containers} }
	sampling(t, setup, func(t *testing.T, s sampled) {
		var w watching
		defer w.start(t, s.h)()
		time.Sleep(time.Minute) //nolint:forbidigo // virtual time
		live := samplesOf(w.taken(), liveSeries)
		if len(live) < 12 {
			t.Errorf("%d live samples in a minute, want the host's to go on", len(live))
		}
		for _, m := range live {
			if m.GetHost() == nil || !m.GetInstancesUnknown() {
				t.Fatalf("a sample %v, want the host's, its instances unknown", m)
			}
		}
	})
}

type hungStorage struct {
	driver.Storage
	asked *atomic.Int32
}

func (h hungStorage) PoolCheck(ctx context.Context) (driver.PoolCheck, error) {
	h.asked.Add(1)
	<-ctx.Done()
	return driver.PoolCheck{}, ctx.Err()
}

// TestAZpoolThatHangsCostsThePoolAlone: the temperatures go on being read,
// the pool is unknown, and zpool is not run again while it hangs.
func TestAZpoolThatHangsCostsThePoolAlone(t *testing.T) {
	var asked atomic.Int32
	setup := func(d *driver.Drivers) { d.Storage = hungStorage{d.Storage, &asked} }
	sampling(t, setup, func(t *testing.T, s sampled) {
		var w watching
		defer w.start(t, s.h)()
		time.Sleep(3 * hardwareEvery) //nolint:forbidigo // virtual time
		n := 0
		for _, m := range w.taken() {
			if hw := m.GetHardware(); hw != nil {
				n++
				if len(hw.GetTemperatures()) == 0 || hw.GetPool() != nil {
					t.Errorf("the hardware %v, want its temperatures, the pool unknown", hw)
				}
			}
		}
		if n < 2 || asked.Load() != 1 {
			t.Errorf("the hardware was read %d times and zpool %d; want it read each %v, zpool once", n, asked.Load(), hardwareEvery)
		}
	})
}

// TestFlow: what the devices did is unknown when one of them started its
// counters again, and when none is there to count.
func TestFlow(t *testing.T) {
	one := map[string]driver.Flow{"a": {In: 100, Out: 100}, "b": {In: 100, Out: 100}}
	for _, tt := range []struct {
		name string
		now  map[string]driver.Flow
		want *float64
	}{
		{"both went on", map[string]driver.Flow{"a": {In: 200, Out: 100}, "b": {In: 200, Out: 100}}, new(float64(100))},
		{"one started again", map[string]driver.Flow{"a": {In: 200, Out: 100}, "b": {In: 10, Out: 10}}, nil},
		{"one is new", map[string]driver.Flow{"a": {In: 200, Out: 100}, "c": {In: 1 << 40, Out: 1}}, new(float64(50))},
		{"none is known", map[string]driver.Flow{"c": {In: 1 << 40, Out: 1}}, nil},
		{"there is none", nil, nil},
	} {
		in, out := flow(one, tt.now, 2*time.Second)
		if (in == nil) != (tt.want == nil) || in != nil && *in != *tt.want || (out == nil) != (in == nil) {
			t.Errorf("%s: in %v, out %v; want in %v", tt.name, in, out, tt.want)
		}
	}
}

// TestATimeNotMeasuredIsNoSample: after a while without readings the next
// one starts afresh, rather than ending a sample of all of it.
func TestATimeNotMeasuredIsNoSample(t *testing.T) {
	s := newSampled(t)
	s.read(false)
	s.clock.Advance(20 * time.Minute)
	s.read(false)
	if got := s.kept(hourSeries); len(got) != 0 {
		t.Errorf("over twenty minutes without a reading: %v, want no sample", got)
	}
	s.clock.Advance(HourEvery)
	s.read(false)
	if got := s.kept(hourSeries); len(got) != 1 || got[0].GetInterval().AsDuration() != HourEvery {
		t.Errorf("after it: %v, want one sample of %v", got, HourEvery)
	}
}

type oneUnread struct{ driver.Containers }

func (o oneUnread) Usage(ctx context.Context) ([]driver.GuestUsage, error) {
	got, err := o.Containers.Usage(ctx)
	for i := range got {
		if got[i].Name == boxGuest {
			got[i].Err = errors.New("no cgroup")
		}
	}
	return got, err
}

// TestAGuestThatCannotBeReadIsListedWithoutNumbers: and the others have
// theirs.
func TestAGuestThatCannotBeReadIsListedWithoutNumbers(t *testing.T) {
	s := newSampled(t)
	s.guest("tower-u2", "t1", "other")
	s.h.d.Containers = oneUnread{s.h.d.Containers}
	s.read(false)
	s.clock.Advance(HourEvery)
	s.read(false)
	in := s.kept(hourSeries)[0].GetInstances()
	if len(in) != 2 || in[0].GetName() != "box" || in[0].Cpu != nil || in[0].MemoryBytes != nil || in[1].Cpu == nil || in[1].MemoryBytes == nil {
		t.Errorf("instances %v, want box without numbers and other with them", in)
	}
}

// lateStorage answers for the pool a while after it was asked, with how it
// was then.
type lateStorage struct {
	driver.Storage
	after time.Duration
}

func (l lateStorage) PoolCheck(ctx context.Context) (driver.PoolCheck, error) {
	c, err := l.Storage.PoolCheck(ctx)
	time.Sleep(l.after) //nolint:forbidigo // virtual time
	return c, err
}

// TestAPoolsLateAnswerIsNotSent: what zpool says after it was given up
// says nothing of the reading that comes next.
func TestAPoolsLateAnswerIsNotSent(t *testing.T) {
	setup := func(d *driver.Drivers) { d.Storage = lateStorage{d.Storage, poolWait + time.Second} }
	sampling(t, setup, func(t *testing.T, s sampled) {
		var w watching
		defer w.start(t, s.h)()
		time.Sleep(4 * hardwareEvery) //nolint:forbidigo // virtual time
		for _, m := range w.taken() {
			if p := m.GetHardware().GetPool(); p != nil {
				t.Errorf("a pool that answers too late is sent: %v", p)
			}
		}
	})
}

// setBack is a clock whose wall time a test sets back; the time that
// passes, as Since tells it, goes on.
type setBack struct {
	*clockwork.FakeClock
	by *time.Duration
}

func (c setBack) Now() time.Time { return c.FakeClock.Now().Add(-*c.by) }

// TestAClockSetBackMovesNoSample: samples stay HourEvery apart, in order.
func TestAClockSetBackMovesNoSample(t *testing.T) {
	by := time.Duration(0)
	clock := setBack{clockwork.NewFakeClockAt(time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)), &by}
	s := newSampledOn(t, clock)
	for i := range 6 {
		if i == 3 {
			by = 10 * time.Minute
		}
		s.read(false)
		clock.Advance(HourEvery)
	}
	got := s.kept(hourSeries)
	if len(got) != 5 {
		t.Fatalf("%d samples of six readings, want five", len(got))
	}
	for i := 1; i < len(got); i++ {
		if d := got[i].GetTime().AsTime().Sub(got[i-1].GetTime().AsTime()); d != HourEvery {
			t.Errorf("sample %d is %v after the one before, want %v", i, d, HourEvery)
		}
	}
}
