package controllertest

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jonboulle/clockwork"

	"github.com/YukinaMochizuki/tower/internal/controller"
	"github.com/YukinaMochizuki/tower/internal/store"
	"github.com/YukinaMochizuki/tower/internal/store/sqlite"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// Each test below holds something back until WaitSettled has polled a few
// times, from inside its revision reads, and then checks the work it held
// back is done: a WaitSettled that returned without waiting for it fails.

func openStore(t *testing.T) store.Store {
	t.Helper()
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

// run runs a controller of the A objects over src.
func run(t *testing.T, src controller.Source, r controller.Reconciler, clock clockwork.Clock) *controller.Controller {
	t.Helper()
	c := &controller.Controller{
		Name: "a", Source: src, Reconciler: r, Clock: clock,
		Watches: []controller.Watch{{Kind: "A", Map: controller.Self}},
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	})
	return c
}

func statusOf(c *controller.Controller) Statuses {
	return func() []controller.Status { return []controller.Status{c.Status()} }
}

// afterPolls reads st's revision, and calls then once WaitSettled has read
// it n times, and on every read after.
func afterPolls(st store.Store, n int, then func()) Revision {
	var reads atomic.Int64
	return func(ctx context.Context) (int64, error) {
		rev, err := st.Revision(ctx)
		if reads.Add(1) >= int64(n) {
			then()
		}
		return rev, err
	}
}

// heldSource is a StoreSource that holds back the event of one object
// until released, before the controller sees it.
type heldSource struct {
	controller.StoreSource
	name    string
	release chan struct{}
}

func (h heldSource) Watch(ctx context.Context, kinds []string, since int64, fn func(store.Event) error) error {
	return h.StoreSource.Watch(ctx, kinds, since, func(ev store.Event) error {
		if ev.Object.Name == h.name {
			select {
			case <-h.release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return fn(ev)
	})
}

type reconciler func(ctx context.Context, k controller.Key) error

func (r reconciler) Reconcile(ctx context.Context, k controller.Key) error { return r(ctx, k) }

// TestAWriteNotYetQueuedIsNotSettled: a write the store holds but the
// controller has not yet turned into a key leaves it unsettled, though its
// queue is empty and nothing runs.
func TestAWriteNotYetQueuedIsNotSettled(t *testing.T) {
	st := openStore(t)
	held := heldSource{StoreSource: controller.StoreSource{Store: st}, name: "x", release: make(chan struct{})}
	var reconciled atomic.Bool
	c := run(t, held, reconciler(func(_ context.Context, k controller.Key) error {
		if k.Name == "x" {
			reconciled.Store(true)
		}
		return nil
	}), clockwork.NewRealClock())
	// So that x comes through the watch, not the first list.
	if _, err := st.Create(t.Context(), store.Key{Kind: "A", Name: "first"}, nil); err != nil {
		t.Fatal(err)
	}
	WaitSettled(t, st.Revision, statusOf(c))

	if _, err := st.Create(t.Context(), store.Key{Kind: "A", Name: "x"}, nil); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	WaitSettled(t, afterPolls(st, 3, func() { once.Do(func() { close(held.release) }) }), statusOf(c))
	if !reconciled.Load() {
		t.Error("settled before the write was reconciled")
	}
}

// TestAReconcileInFlightIsNotSettled: a reconcile still running leaves the
// controller unsettled.
func TestAReconcileInFlightIsNotSettled(t *testing.T) {
	st := openStore(t)
	release := make(chan struct{})
	var finished atomic.Bool
	c := run(t, controller.StoreSource{Store: st}, reconciler(func(ctx context.Context, _ controller.Key) error {
		select {
		case <-release:
		case <-ctx.Done():
		}
		finished.Store(true)
		return nil
	}), clockwork.NewRealClock())
	if _, err := st.Create(t.Context(), store.Key{Kind: "A", Name: "x"}, nil); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	WaitSettled(t, afterPolls(st, 3, func() { once.Do(func() { close(release) }) }), statusOf(c))
	if !finished.Load() {
		t.Error("settled with a reconcile in flight")
	}
}

// TestAPendingRetryIsNotSettled: a key whose reconcile failed leaves the
// controller unsettled until its retry has run.
func TestAPendingRetryIsNotSettled(t *testing.T) {
	st := openStore(t)
	clock := clockwork.NewFakeClock()
	var calls atomic.Int64
	c := run(t, controller.StoreSource{Store: st}, reconciler(func(context.Context, controller.Key) error {
		if calls.Add(1) == 1 {
			return context.DeadlineExceeded
		}
		return nil
	}), clock)
	if _, err := st.Create(t.Context(), store.Key{Kind: "A", Name: "x"}, nil); err != nil {
		t.Fatal(err)
	}
	WaitSettled(t, afterPolls(st, 3, func() {
		if calls.Load() < 2 {
			clock.Advance(time.Second)
		}
	}), statusOf(c))
	if n := calls.Load(); n != 2 {
		t.Errorf("settled after %d reconciles, want the failure and its retry", n)
	}
}

// heldTicks is a clock whose ticks wait to be let through, as they wait in a
// ticker's channel for a controller that has not run since.
type heldTicks struct {
	*clockwork.FakeClock
	let chan struct{}
}

func (h heldTicks) NewTicker(d time.Duration) clockwork.Ticker {
	return heldTicker{Ticker: h.FakeClock.NewTicker(d), let: h.let}
}

type heldTicker struct {
	clockwork.Ticker
	let chan struct{}
}

func (h heldTicker) Chan() <-chan time.Time {
	select {
	case <-h.let:
		return h.Ticker.Chan()
	default:
	}
	c := make(chan time.Time)
	go func() {
		<-h.let
		c <- <-h.Ticker.Chan()
	}()
	return c
}

// TestAResyncDueIsNotSettled: a resync whose time has come leaves the
// controller unsettled until it has run, though the controller has not taken
// up its tick; and the next one is due only when its own time comes.
func TestAResyncDueIsNotSettled(t *testing.T) {
	st := openStore(t)
	clock := heldTicks{FakeClock: clockwork.NewFakeClock(), let: make(chan struct{})}
	var calls atomic.Int64
	c := run(t, controller.StoreSource{Store: st}, reconciler(func(context.Context, controller.Key) error {
		calls.Add(1)
		return nil
	}), clock)
	if _, err := st.Create(t.Context(), store.Key{Kind: "A", Name: "x"}, nil); err != nil {
		t.Fatal(err)
	}
	WaitSettled(t, st.Revision, statusOf(c))
	before := calls.Load()

	// Past several ticks, of which a ticker keeps one.
	clock.Advance(3*c.Resync + c.Resync/2)
	var once sync.Once
	WaitSettled(t, afterPolls(st, 3, func() { once.Do(func() { close(clock.let) }) }), statusOf(c))
	if n := calls.Load(); n != before+1 {
		t.Errorf("settled after %d reconciles of the resync due, want 1", n-before)
	}
	clock.Advance(c.Resync/2 - time.Nanosecond)
	if s := c.Status(); s.InFlight != 0 {
		t.Errorf("%d in flight before the next resync is due, want none", s.InFlight)
	}
	clock.Advance(time.Nanosecond)
	WaitSettled(t, st.Revision, statusOf(c))
	if n := calls.Load(); n != before+2 {
		t.Errorf("settled after %d reconciles of the next resync, want 1", n-before-1)
	}
}

// heldSince is a clock whose Since waits to be let through, once it has said
// that it was asked.
type heldSince struct {
	*clockwork.FakeClock
	asked func()
	let   chan struct{}
}

func (h heldSince) Since(t time.Time) time.Duration {
	h.asked()
	<-h.let
	return h.FakeClock.Since(t)
}

// TestOneResyncStandsForEveryTickGoneBy: a tick that comes once the
// controller has taken the one before it, and before it has read the clock,
// as when one advance covers several, brings no resync of its own, which
// WaitSettled would not know of.
func TestOneResyncStandsForEveryTickGoneBy(t *testing.T) {
	st := openStore(t)
	asked := make(chan struct{})
	clock := heldSince{FakeClock: clockwork.NewFakeClock(), asked: sync.OnceFunc(func() { close(asked) }), let: make(chan struct{})}
	src := &countedLists{StoreSource: controller.StoreSource{Store: st}}
	c := run(t, src, reconciler(func(context.Context, controller.Key) error { return nil }), clock)
	WaitSettled(t, st.Revision, statusOf(c))
	before := src.lists.Load()

	clock.Advance(c.Resync)
	<-asked
	clock.Advance(2*c.Resync + c.Resync/2)
	close(clock.let)
	WaitSettled(t, st.Revision, statusOf(c))
	// The next resync follows any that a tick left over brought.
	clock.Advance(c.Resync / 2)
	WaitSettled(t, st.Revision, statusOf(c))
	if n := src.lists.Load() - before; n != 2 {
		t.Errorf("%d resyncs, want one for the three ticks gone by and one for the next", n)
	}
}

// countedLists is a StoreSource that counts its lists.
type countedLists struct {
	controller.StoreSource
	lists atomic.Int64
}

func (s *countedLists) List(ctx context.Context, kind string) ([]store.Object, int64, error) {
	s.lists.Add(1)
	return s.StoreSource.List(ctx, kind)
}

// TestWaitingKeysAreReported: a key waiting on something outside the
// controller does not hold WaitSettled up, and is returned.
func TestWaitingKeysAreReported(t *testing.T) {
	st := openStore(t)
	c := run(t, controller.StoreSource{Store: st}, reconciler(func(_ context.Context, k controller.Key) error {
		if k.Name == "booting" {
			return controller.ErrWaiting
		}
		return nil
	}), clockwork.NewFakeClock())
	for _, name := range []string{"booting", "up"} {
		if _, err := st.Create(t.Context(), store.Key{Kind: "A", Name: name}, nil); err != nil {
			t.Fatal(err)
		}
	}
	got := WaitSettled(t, st.Revision, statusOf(c))
	want := []Waiting{{Controller: "a", Key: controller.Key{Name: "booting"}}}
	if !slices.Equal(got, want) {
		t.Errorf("waiting %v, want %v", got, want)
	}
}

// failOnce is a StoreSource whose first watch fails at once, and which
// counts its lists.
type failOnce struct {
	controller.StoreSource
	failed  chan struct{}
	watches atomic.Int64
	lists   atomic.Int64
}

func (f *failOnce) List(ctx context.Context, kind string) ([]store.Object, int64, error) {
	f.lists.Add(1)
	return f.StoreSource.List(ctx, kind)
}

func (f *failOnce) Watch(ctx context.Context, kinds []string, since int64, fn func(store.Event) error) error {
	if f.watches.Add(1) == 1 {
		close(f.failed)
		return errors.New("connection reset")
	}
	return f.StoreSource.Watch(ctx, kinds, since, fn)
}

// TestAWatchEndedIsNotSettled: from a watch failing until the list after
// it, what the controller missed meanwhile is not queued: it has not
// settled.
func TestAWatchEndedIsNotSettled(t *testing.T) {
	st := openStore(t)
	clock := clockwork.NewFakeClock()
	src := &failOnce{StoreSource: controller.StoreSource{Store: st}, failed: make(chan struct{})}
	c := run(t, src, reconciler(func(context.Context, controller.Key) error { return nil }), clock)
	<-src.failed
	testutil.Eventually(t, "listing again counted as a listing", func() (bool, string) {
		s := c.Status()
		return s.InFlight > 0, fmt.Sprintf("%+v", s)
	})
	lists := src.lists.Load()
	// The relist waits a second of the fake clock, which WaitSettled's
	// third read on moves.
	WaitSettled(t, afterPolls(st, 3, func() { clock.Advance(time.Second) }), statusOf(c))
	if src.lists.Load() == lists {
		t.Error("settled before listing again after the watch failed")
	}
}

// TestAControllerStoppedWhileRelistingIsIdle: a controller stopped while it
// waits to list again leaves nothing counted in flight.
func TestAControllerStoppedWhileRelistingIsIdle(t *testing.T) {
	st := openStore(t)
	src := &failOnce{StoreSource: controller.StoreSource{Store: st}, failed: make(chan struct{})}
	c := &controller.Controller{
		Name: "a", Source: src, Clock: clockwork.NewFakeClock(),
		Reconciler: reconciler(func(context.Context, controller.Key) error { return nil }),
		Watches:    []controller.Watch{{Kind: "A", Map: controller.Self}},
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	<-src.failed
	testutil.Eventually(t, "listing again counted as a listing", func() bool { return c.Status().InFlight > 0 })
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
	if s := c.Status(); s.InFlight != 0 {
		t.Errorf("stopped, it still counts %d in flight", s.InFlight)
	}
}

// TestTheRevisionMustHoldAcrossTwoPolls: polls that each find everything
// idle and caught up do not settle while the revision moves between them.
func TestTheRevisionMustHoldAcrossTwoPolls(t *testing.T) {
	var reads atomic.Int64
	revision := func(context.Context) (int64, error) { return min(reads.Add(1), 5), nil }
	idle := func() []controller.Status { return []controller.Status{{Name: "a", Followed: 100}} }
	WaitSettled(t, revision, idle)
	if n := reads.Load(); n != 8 {
		t.Errorf("settled after %d reads, want 8: the first two polls at revision 5", n)
	}
}

// TestARevisionMovingDuringAPollIsNotSettled: a write while a poll reads
// the statuses leaves it unsettled, though the polls' first reads agree.
func TestARevisionMovingDuringAPollIsNotSettled(t *testing.T) {
	var reads atomic.Int64
	// 5, 6, 5, 6, then 7 for good.
	revision := func(context.Context) (int64, error) {
		if n := reads.Add(1); n <= 4 {
			return 4 + 2 - n%2, nil
		}
		return 7, nil
	}
	idle := func() []controller.Status { return []controller.Status{{Name: "a", Followed: 100}} }
	WaitSettled(t, revision, idle)
	if n := reads.Load(); n != 8 {
		t.Errorf("settled after %d reads, want 8: two polls at revision 7", n)
	}
}

// recorder is the test WaitSettled is given, so that it can fail without
// failing the test itself.
type recorder struct {
	testing.TB
	failure string
}

func (r *recorder) Helper() {}

func (r *recorder) Fatalf(format string, args ...any) {
	r.failure = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

// TestATimeoutSaysWhatWasNotSettled: controllers that never settle fail the
// test at the bound, saying what was left and how busy the machine was.
func TestATimeoutSaysWhatWasNotSettled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &recorder{TB: t}
		start := time.Now()
		done := make(chan struct{})
		go func() {
			defer close(done)
			WaitSettled(r, func(context.Context) (int64, error) { return 7, nil },
				func() []controller.Status { return []controller.Status{{Name: "a", Queued: 2, Followed: 7}} })
		}()
		<-done
		if took := time.Since(start); took < testutil.Wait || took > testutil.Wait+time.Second {
			t.Errorf("gave up after %v, want %v", took, testutil.Wait)
		}
		if !strings.Contains(r.failure, "at revision 7: a: 2 queued") {
			t.Errorf("failed with %q, which does not say what was not settled", r.failure)
		}
		if said, can := strings.Contains(r.failure, "CPU pressure avg10: "), testutil.CPUPressure() != ""; said != can {
			t.Errorf("failed with %q; the CPU pressure can be read: %t", r.failure, can)
		}
	})
}
