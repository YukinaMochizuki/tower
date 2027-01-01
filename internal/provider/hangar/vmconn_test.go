package hangar_test

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"

	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	"github.com/YukinaMochizuki/tower/internal/client"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/provider/hangar"
	"github.com/YukinaMochizuki/tower/internal/provider/hangar/fake"
	"github.com/YukinaMochizuki/tower/internal/provider/hangar/hangartest"
	"github.com/YukinaMochizuki/tower/internal/streams"
	"github.com/YukinaMochizuki/tower/internal/testutil"
	"github.com/YukinaMochizuki/tower/internal/ticket"
)

// startVM starts a VM instance and returns it and its VirtualMachine's
// name.
func startVM(t *testing.T, w *hangartest.World, name string) (provider.Instance, string) {
	t.Helper()
	ref, _ := w.Harness().Start(t, name, vmSpec("ws1", name))
	return ref, "t-" + w.Instance(t, name).GetMetadata().GetUid()
}

func run1(t *testing.T, p provider.Provider, ref provider.Instance, command ...string) error {
	t.Helper()
	code, err := p.Exec(t.Context(), provider.ExecRequest{Instance: ref, Command: command})
	if err == nil && code != 0 {
		err = fmt.Errorf("%v exited %d", command, code)
	}
	return err
}

// op is an operation that runs in an instance until its stdin ends.
type op struct {
	// started is closed once its command runs: its session is open, and is
	// its own, as a reconcile's that counts processes is not.
	started chan struct{}
	// err is how it ended.
	err chan error
	// end ends its stdin, and so its command.
	end func()
}

// hold starts an operation in ref that runs until it is ended, or the test
// is.
func hold(t *testing.T, p provider.Provider, ref provider.Instance) *op {
	t.Helper()
	stdin, w := io.Pipe()
	o := &op{started: make(chan struct{}), err: make(chan error, 1), end: func() { _ = w.Close() }}
	t.Cleanup(o.end)
	go func() {
		code, err := p.Exec(t.Context(), provider.ExecRequest{
			Instance: ref, Command: []string{"sh", "-c", "echo started; exec cat"}, Stdin: stdin, Stdout: &firstWrite{did: o.started},
		})
		if err == nil && code != 0 {
			err = fmt.Errorf("the operation exited %d", code)
		}
		_ = stdin.Close()
		o.err <- err
	}()
	return o
}

// waitStarted waits until the operation's command runs.
func (o *op) waitStarted(t *testing.T) {
	t.Helper()
	select {
	case <-o.started:
	case err := <-o.err:
		t.Fatalf("an operation ended before its command ran: %v", err)
	case <-time.After(testutil.Wait):
		t.Fatal("an operation's command did not start")
	}
}

// firstWrite closes did at its first write.
type firstWrite struct {
	once sync.Once
	did  chan struct{}
}

func (w *firstWrite) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.did) })
	return len(p), nil
}

// keepAliveClock is the real clock but for the keepalives, which run on
// fake: a healthy connection is never closed for its answer being slow, and
// a frozen one is closed as the test moves fake.
type keepAliveClock struct {
	clockwork.Clock
	fake           *clockwork.FakeClock
	every, timeout time.Duration
}

// onKeepAliveClock puts the config's keepalives on a fake clock, at
// intervals nothing else of the provider has.
func onKeepAliveClock(c *hangar.Config) *keepAliveClock {
	k := &keepAliveClock{Clock: clockwork.NewRealClock(), fake: clockwork.NewFakeClock(), every: 15*time.Second + 1, timeout: 15*time.Second + 2}
	c.Clock, c.KeepAliveEvery, c.KeepAliveTimeout = k, k.every, k.timeout
	return k
}

func (k *keepAliveClock) NewTicker(d time.Duration) clockwork.Ticker {
	if d == k.every {
		return k.fake.NewTicker(d)
	}
	return k.Clock.NewTicker(d)
}

func (k *keepAliveClock) NewTimer(d time.Duration) clockwork.Timer {
	if d == k.timeout {
		return k.fake.NewTimer(d)
	}
	return k.Clock.NewTimer(d)
}

// unanswered sends the one connection's next keepalive, and lets its
// timeout pass.
func (k *keepAliveClock) unanswered(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testutil.Wait)
	defer cancel()
	if err := k.fake.BlockUntilContext(ctx, 1); err != nil {
		t.Fatalf("no keepalive runs: %v", err)
	}
	k.fake.Advance(k.every)
	if err := k.fake.BlockUntilContext(ctx, 2); err != nil {
		t.Fatalf("no keepalive waits for its answer: %v", err)
	}
	k.fake.Advance(k.timeout)
}

// TestAProviderLeavesNoConnectionToItsVMs: a provider that ends, as tower
// makes one again when its target's secrets change, closes every
// connection it holds to its VMs; so does releasing a VM's instance, and
// tearing the target down, while hangar still holds the VM.
func TestAProviderLeavesNoConnectionToItsVMs(t *testing.T) {
	w, f := newWorld(t, nil)
	ref, name := startVM(t, w, "vm")

	p := hangar.New(w.Config)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	if err := run1(t, p, ref, "true"); err != nil {
		t.Fatal(err)
	}
	if n := f.VMConnections(name); n != 1 {
		t.Fatalf("the VM holds %d connections, want the provider's one", n)
	}
	cancel()
	<-done
	testutil.Eventually(t, "the ended provider's connection closed", func() (bool, string) {
		n := f.VMConnections(name)
		return n == 0, fmt.Sprint(n, " open")
	})

	// Its instance deleted, while hangar holds the VM being deleted.
	if err := run1(t, w.Target, ref, "true"); err != nil {
		t.Fatal(err)
	}
	f.HoldDeletes()
	if _, err := w.Env.AsSystem().Delete(t.Context(), registry.Instance, client.Key{Project: ref.Project, Name: ref.Name}); err != nil {
		t.Fatal(err)
	}
	testutil.Eventually(t, "a released VM's connection closed", func() (bool, string) {
		n := f.VMConnections(name)
		return n == 0 && w.Target.VMConnections() == 0, fmt.Sprint(n, " open; the provider holds ", w.Target.VMConnections())
	})
	f.ReleaseDeletes()

	// Torn down, while hangar holds the VM being deleted.
	ref2, name2 := startVM(t, w, "vm2")
	if err := run1(t, w.Target, ref2, "true"); err != nil {
		t.Fatal(err)
	}
	f.HoldDeletes()
	if _, err := w.Target.Teardown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := w.Target.VMConnections(); n != 0 {
		t.Errorf("after a teardown pass the provider holds %d connections", n)
	}
	// The VM's sshd hears of the close in its own time.
	testutil.Eventually(t, "a torn down VM's connection closed", func() (bool, string) {
		n := f.VMConnections(name2)
		return n == 0, fmt.Sprint(n, " open")
	})
	f.ReleaseDeletes()
}

// TestASlowVMHoldsUpNoOtherInstance: while an operation waits for a VM's
// sshd, the target's reconciles, of that VM and of others, and its sweeps
// go on: a new instance comes up meanwhile.
func TestASlowVMHoldsUpNoOtherInstance(t *testing.T) {
	w, f := newWorld(t, func(c *hangar.Config) {
		c.ReadyTimeout, c.ReportEvery, c.SweepEvery = time.Minute, 200*time.Millisecond, 100*time.Millisecond
	})
	ref, name := startVM(t, w, "slow")
	if err := run1(t, w.Target, ref, "true"); err != nil {
		t.Fatal(err)
	}
	// Its sshd stops answering, as a guest rebooting: the next operation
	// waits for it, up to ReadyTimeout.
	f.SetBootDelay(time.Hour)
	f.DropVMConnections(name)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waiting := make(chan error, 1)
	go func() {
		_, err := w.Target.Exec(ctx, provider.ExecRequest{Instance: ref, Command: []string{"true"}})
		waiting <- err
	}()
	// It is waiting once it has been refused, and asks again.
	before := f.SSHDials(name)
	testutil.Eventually(t, "the operation waiting for the VM's sshd", func() (bool, string) {
		select {
		case err := <-waiting:
			t.Fatalf("the operation did not wait for the VM: %v", err)
		default:
		}
		n := f.SSHDials(name)
		return n >= before+2, fmt.Sprint(n-before, " dials")
	})
	// Reconciles of it and sweeps meanwhile; another instance comes up.
	w.Harness().Start(t, "other", container("ws1"))
	cancel()
	<-waiting
}

// TestManyOperationsInAVMAtOnce: more operations at once than an sshd
// opens sessions on one connection all run, on more connections, none
// refused, none of those running cut short.
func TestManyOperationsInAVMAtOnce(t *testing.T) {
	w, f := newWorld(t, nil)
	ref, name := startVM(t, w, "busy")
	if err := run1(t, w.Target, ref, "true"); err != nil {
		t.Fatal(err)
	}
	if m := f.MaxSessionsOf(name); m <= fake.MaxSessions {
		t.Fatalf("the VM's sshd opens %d sessions on a connection: its user_data set none", m)
	}
	dials := f.SSHDials(name)
	const n = 40
	ops := make([]*op, n)
	for i := range ops {
		ops[i] = hold(t, w.Target, ref)
	}
	for _, o := range ops {
		o.waitStarted(t)
	}
	if c, p := f.VMConnections(name), w.Target.VMConnections(); c != 1 || p != 1 {
		t.Errorf("%d operations at once: the VM holds %d connections, the provider %d; want one", n, c, p)
	}
	for _, o := range ops {
		o.end()
	}
	for _, o := range ops {
		if err := <-o.err; err != nil {
			t.Errorf("an operation of %d at once: %v", n, err)
		}
	}
	if r := f.SessionsRefused(name); r != 0 {
		t.Errorf("the VM's sshd refused %d sessions: the provider opened more on its connection than it takes", r)
	}
	if d := f.SSHDials(name) - dials; d != 0 {
		t.Errorf("%d operations at once dialed the VM %d times more", n, d)
	}
}

type failingWriter struct{}

var errReaderGone = errors.New("the reader went away")

func (failingWriter) Write([]byte) (int, error) { return 0, errReaderGone }

// TestAFailingWriterEndsItsSessionAlone: an operation whose caller's
// writer fails ends with that error, not as the VM unavailable; another
// operation in flight on the same connection goes on, and the connection
// stays.
func TestAFailingWriterEndsItsSessionAlone(t *testing.T) {
	w, _ := newWorld(t, nil)
	ref, _ := startVM(t, w, "busy")
	if err := w.Target.WriteFile(t.Context(), ref, "/tmp/small.txt", 0o644, 0, strings.NewReader("hello")); err != nil {
		t.Fatal(err)
	}
	long := hold(t, w.Target, ref)
	long.waitStarted(t)
	err := w.Target.ReadFile(t.Context(), ref, "/tmp/small.txt", failingWriter{})
	if !errors.Is(err, errReaderGone) || errors.Is(err, provider.ErrUnavailable) {
		t.Errorf("a read into a writer that fails: %v, want its error, not the VM unavailable", err)
	}
	long.end()
	if err := <-long.err; err != nil {
		t.Errorf("the operation beside it: %v", err)
	}
	if n := w.Target.VMConnections(); n != 1 {
		t.Errorf("the provider holds %d connections, want its one", n)
	}
}

// TestAnEndedProviderHoldsNoConnection: an operation of a provider that
// has ended makes no connection that outlives it.
func TestAnEndedProviderHoldsNoConnection(t *testing.T) {
	w, f := newWorld(t, nil)
	ref, name := startVM(t, w, "vm")
	p := hangar.New(w.Config)
	p.CloseVMConnections()
	if err := run1(t, p, ref, "true"); !errors.Is(err, provider.ErrUnavailable) {
		t.Errorf("an operation of an ended provider: %v, want ErrUnavailable", err)
	}
	if n := p.VMConnections(); n != 0 {
		t.Errorf("an ended provider holds %d connections", n)
	}
	testutil.Eventually(t, "its connection closed", func() (bool, string) {
		n := f.VMConnections(name)
		return n == 0, fmt.Sprint(n, " open")
	})
}

// TestAFrozenVMsConnectionIsClosed: a VM whose sshd stops answering, as a
// guest frozen, has its connection closed once a keepalive goes
// unanswered: an operation in flight fails as the VM unavailable, and the
// target's reconciles go on meanwhile.
func TestAFrozenVMsConnectionIsClosed(t *testing.T) {
	var keepalives *keepAliveClock
	w, f := newWorld(t, func(c *hangar.Config) {
		keepalives = onKeepAliveClock(c)
		c.ReportEvery = 200 * time.Millisecond
	})
	ref, name := startVM(t, w, "frozen")
	inFlight := hold(t, w.Target, ref)
	inFlight.waitStarted(t)
	f.Freeze(name)
	defer f.Thaw(name)
	keepalives.unanswered(t)
	select {
	case err := <-inFlight.err:
		if !errors.Is(err, provider.ErrUnavailable) {
			t.Errorf("an operation in a frozen VM: %v, want ErrUnavailable", err)
		}
	case <-time.After(testutil.Wait):
		t.Fatal("an operation in a frozen VM did not end")
	}
	if n := w.Target.VMConnections(); n != 0 {
		t.Errorf("the provider holds %d connections to a frozen VM", n)
	}
	w.Harness().Start(t, "other", container("ws1"))
}

// TestAVMIsWaitedForAndReconnectedTo: an operation in a VM just started
// waits for its sshd; once its connection drops, the next connects again;
// one in flight as it drops fails at once, and the dropped connection is
// closed.
func TestAVMIsWaitedForAndReconnectedTo(t *testing.T) {
	w, f := newWorld(t, nil)
	f.SetBootDelay(2 * time.Second)
	ref, name := startVM(t, w, "boots")
	if err := run1(t, w.Target, ref, "true"); err != nil {
		t.Fatalf("an operation as the VM boots: %v", err)
	}
	f.SetBootDelay(0)
	f.DropVMConnections(name)
	if err := run1(t, w.Target, ref, "true"); err != nil {
		t.Errorf("an operation after the connection dropped: %v", err)
	}
	inFlight := hold(t, w.Target, ref)
	inFlight.waitStarted(t)
	f.DropVMConnections(name)
	select {
	case err := <-inFlight.err:
		if !errors.Is(err, provider.ErrUnavailable) {
			t.Errorf("an operation whose connection dropped: %v, want ErrUnavailable", err)
		}
	case <-time.After(testutil.Wait):
		t.Fatal("an operation whose connection dropped did not end")
	}
	testutil.Eventually(t, "the dropped connection closed", func() (bool, string) {
		n := w.Target.VMConnections()
		return n == 0, fmt.Sprint(n, " held")
	})
}

// TestAStreamReachesAVMsPort: a direct stream on a ticket is relayed to a
// VM's port through hangar's port forward of the VM.
func TestAStreamReachesAVMsPort(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer := ticket.NewSigner(key)
	w, _ := newWorld(t, func(c *hangar.Config) { c.TicketKey = signer.PublicKey() })
	ref, _ := startVM(t, w, "web")
	// The fake forwards a VM's port to the host's: an echo server stands
	// for what the VM serves.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				_, _ = io.Copy(c, c)
				_ = c.Close()
			}()
		}
	}()
	port := int32(ln.Addr().(*net.TCPAddr).Port)
	where, err := w.Target.Ticket(t.Context(), ref, port)
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(where.URL)
	if err != nil {
		t.Fatal(err)
	}
	tk, err := signer.Issue(ticket.Claims{Target: hangartest.Target, Project: ref.Project, Instance: ref.Name, Port: port, Expires: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(w.Target.Streams())
	defer srv.Close()
	conn, err := streams.Dial(t.Context(), srv.URL+u.Path, tk)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := io.WriteString(conn, "ping\n"); err != nil {
		t.Fatal(err)
	}
	if line, err := bufio.NewReader(conn).ReadString('\n'); err != nil || line != "ping\n" {
		t.Errorf("the VM's port echoed %q, %v", line, err)
	}
}

// TestOperationsPastTheSessionsWait: more operations at once than the
// provider opens sessions on a VM's connection wait for room, on that one
// connection, and all run; the VM's sshd refuses none.
func TestOperationsPastTheSessionsWait(t *testing.T) {
	w, f := newWorld(t, nil)
	ref, name := startVM(t, w, "busy")
	const n = 70
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- run1(t, w.Target, ref, "sleep", "1")
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("an operation of %d at once: %v", n, err)
		}
	}
	if r := f.SessionsRefused(name); r != 0 {
		t.Errorf("the VM's sshd refused %d sessions", r)
	}
	if c := f.VMConnections(name); c != 1 {
		t.Errorf("%d operations at once: the VM holds %d connections, want one", n, c)
	}
}

// TestARefusedSessionLeavesTheConnection: a VM whose sshd takes fewer
// sessions than the provider opens refuses some: those fail as the VM
// unavailable, while the operations in flight on the connection run on,
// and the connection stays.
func TestARefusedSessionLeavesTheConnection(t *testing.T) {
	// No reconcile counts the VM's processes meanwhile, in a session beside
	// the operations'.
	w, f := newWorld(t, func(c *hangar.Config) { c.ReportEvery = time.Hour })
	ref, name := startVM(t, w, "small")
	if err := run1(t, w.Target, ref, "true"); err != nil {
		t.Fatal(err)
	}
	testutil.Eventually(t, "no session open", func() (bool, string) {
		n := f.SessionsOpen(name)
		return n == 0, fmt.Sprint(n, " sessions")
	})
	const n, room = 12, 5
	f.SetMaxSessions(name, room)
	var ran []*op
	refused := 0
	for range n {
		// One at a time, each running on: the sshd has room for the first
		// ones alone.
		o := hold(t, w.Target, ref)
		select {
		case <-o.started:
			ran = append(ran, o)
		case err := <-o.err:
			if !errors.Is(err, provider.ErrUnavailable) {
				t.Errorf("an operation past the sshd's sessions: %v", err)
			}
			refused++
		case <-time.After(testutil.Wait):
			t.Fatal("an operation neither ran nor was refused")
		}
	}
	if len(ran) != room || refused != n-room {
		t.Errorf("%d operations at once on an sshd taking %d: %d ran, %d refused", n, room, len(ran), refused)
	}
	for _, o := range ran {
		o.end()
		if err := <-o.err; err != nil {
			t.Errorf("an operation in flight as others were refused: %v", err)
		}
	}
	if c, p := f.VMConnections(name), w.Target.VMConnections(); c != 1 || p != 1 {
		t.Errorf("after sessions refused the VM holds %d connections, the provider %d; want its one", c, p)
	}
}

// freezeIdle freezes a VM once nothing is under way in it: no reconcile,
// and no session, whose count drops as the VM has the last of it. What the
// VM holds back from then on is of what the test does next.
func freezeIdle(t *testing.T, w *hangartest.World, f *fake.Fake, name string) {
	t.Helper()
	w.Env.WaitSettled(w.Target.Status)
	testutil.Eventually(t, "no session open", func() (bool, string) {
		n := f.SessionsOpen(name)
		return n == 0, fmt.Sprint(n, " sessions")
	})
	f.Freeze(name)
	t.Cleanup(func() { f.Thaw(name) })
}

// TestAVMThatFreezesAsTowerGuestIsCopiedIn: an operation whose VM freezes
// as tower-guest is copied in, to make its connection, ends as its context
// does, or once a keepalive goes unanswered; and leaves the VM to the next
// operation, which connects again once the VM answers.
func TestAVMThatFreezesAsTowerGuestIsCopiedIn(t *testing.T) {
	for name, tc := range map[string]struct {
		end  func(t *testing.T, cancel func(), k *keepAliveClock)
		want error
	}{
		"its context ends":  {func(_ *testing.T, cancel func(), _ *keepAliveClock) { cancel() }, context.Canceled},
		"a keepalive tells": {func(t *testing.T, _ func(), k *keepAliveClock) { k.unanswered(t) }, provider.ErrUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			var keepalives *keepAliveClock
			w, f := newWorld(t, func(c *hangar.Config) { keepalives = onKeepAliveClock(c); c.ReportEvery = time.Hour })
			ref, vm := startVM(t, w, "frozen")
			f.FreezeAtInstall(vm)
			t.Cleanup(func() { f.Thaw(vm) })
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := w.Target.Exec(ctx, provider.ExecRequest{Instance: ref, Command: []string{"true"}})
				done <- err
			}()
			testutil.Eventually(t, "the copy waiting for the frozen VM", func() bool { return f.Held(vm) > 0 })
			tc.end(t, cancel, keepalives)
			select {
			case err := <-done:
				if !errors.Is(err, tc.want) {
					t.Errorf("the operation: %v, want %v", err, tc.want)
				}
			case <-time.After(testutil.Wait):
				t.Fatal("the operation did not end")
			}
			f.Thaw(vm)
			if err := run1(t, w.Target, ref, "true"); err != nil {
				t.Errorf("the next operation: %v", err)
			}
		})
	}
}

// TestAnOperationOutlastsAFrozenConnection: an operation whose session a
// VM froze before opening is not failed by the keepalive that closes the
// connection: nothing of it ran, so it connects again, and waits for the VM
// as for one that boots. It runs once the VM answers.
func TestAnOperationOutlastsAFrozenConnection(t *testing.T) {
	var keepalives *keepAliveClock
	w, f := newWorld(t, func(c *hangar.Config) { keepalives = onKeepAliveClock(c); c.ReportEvery = time.Hour })
	ref, name := startVM(t, w, "frozen")
	if err := run1(t, w.Target, ref, "true"); err != nil {
		t.Fatal(err)
	}
	freezeIdle(t, w, f, name)
	dials := f.SSHDials(name)
	done := make(chan error, 1)
	go func() { done <- run1(t, w.Target, ref, "true") }()
	testutil.Eventually(t, "the operation waiting for the frozen VM", func() bool { return f.Held(name) > 0 })
	keepalives.unanswered(t)
	testutil.Eventually(t, "the operation connecting again", func() bool {
		select {
		case err := <-done:
			t.Fatalf("the operation ended with its connection: %v", err)
		default:
		}
		return f.SSHDials(name) > dials
	})
	f.Thaw(name)
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("the operation once the VM answered: %v", err)
		}
	case <-time.After(testutil.Wait):
		t.Fatal("the operation did not run once the VM answered")
	}
}

// TestAnOperationInAFrozenVMEndsWithItsContext: an operation whose session
// a frozen VM never opens ends as its context does, whatever the
// keepalives have yet to find.
func TestAnOperationInAFrozenVMEndsWithItsContext(t *testing.T) {
	w, f := newWorld(t, func(c *hangar.Config) { onKeepAliveClock(c); c.ReportEvery = time.Hour })
	ref, name := startVM(t, w, "frozen")
	if err := run1(t, w.Target, ref, "true"); err != nil {
		t.Fatal(err)
	}
	freezeIdle(t, w, f, name)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := w.Target.Exec(ctx, provider.ExecRequest{Instance: ref, Command: []string{"true"}})
		done <- err
	}()
	// Its session asked for, which the VM does not answer.
	testutil.Eventually(t, "the operation waiting for the frozen VM", func() (bool, string) {
		n := f.Held(name)
		return n > 0, fmt.Sprint(n, " reads held")
	})
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("an operation in a frozen VM as its context ended: %v", err)
		}
	case <-time.After(testutil.Wait):
		t.Fatal("an operation in a frozen VM outlived its context")
	}
}
