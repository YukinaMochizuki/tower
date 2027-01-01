package streams

import (
	"errors"
	"io"
	"net"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"

	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// stall is how long the tests keep a write's goroutine from running on, as
// a busy host does. In a bubble, it takes no time.
const stall = 5 * time.Second

// tcpPair is a connection the relay holds, and its other end.
func tcpPair(t *testing.T) (relay, other *net.TCPConn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	a, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	b, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b.(*net.TCPConn), a.(*net.TCPConn)
}

// waitTCP waits until c is in the kernel's state.
func waitTCP(t *testing.T, c *net.TCPConn, state uint8) {
	t.Helper()
	testutil.Eventually(t, "the connection's state", func() bool {
		in := false
		control(c, func(fd int) {
			info, err := unix.GetsockoptTCPInfo(fd, unix.IPPROTO_TCP, unix.TCP_INFO)
			in = err == nil && info.State == state
		})
		return in
	})
}

// heldWriter is a writer whose writes return only once let go: done, but
// their goroutine not run on.
type heldWriter struct {
	io.Writer
	wrote chan<- struct{}
	letGo <-chan struct{}
}

func (w heldWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	close(w.wrote)
	<-w.letGo
	return n, err
}

// TestAResetAWriteTookIsSeen: a socket tells of a reset once, and the write
// told of it may be slow to run on. The read, which sees only an end, waits
// for it, so a stream cut is never one that is whole.
func TestAResetAWriteTookIsSeen(t *testing.T) {
	relay, other := tcpPair(t)
	reset(other)
	waitTCP(t, relay, tcpClose)
	synctest.Test(t, func(t *testing.T) {
		wrote, letGo := make(chan struct{}), make(chan struct{})
		s := newSink(heldWriter{relay, wrote, letGo})
		var wg sync.WaitGroup
		wg.Go(func() {
			if _, err := s.Write([]byte("x")); !errors.Is(err, syscall.ECONNRESET) {
				t.Errorf("the write ended with %v, want the reset", err)
			}
		})
		<-wrote
		if _, err := relay.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
			t.Errorf("the read after it ended with %v, want an end alone", err)
		}
		time.AfterFunc(stall, func() { close(letGo) })
		if !s.wasReset(relay) {
			t.Error("the reset was taken for an end")
		}
		wg.Wait()
	})
}

// TestAnEndBeforeAResetIsAnEnd: a client that ended its upload and only
// then broke the connection sent it whole, which is known at once: the
// instance, silent until it has the end, is not kept from it.
func TestAnEndBeforeAResetIsAnEnd(t *testing.T) {
	relay, other := tcpPair(t)
	if err := other.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	waitTCP(t, relay, 8) // TCP_CLOSE_WAIT: the end has arrived
	reset(other)
	waitTCP(t, relay, tcpClose)
	if _, err := relay.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("the read ended with %v, want an end", err)
	}
	synctest.Test(t, func(t *testing.T) {
		s, began := newSink(relay), time.Now()
		if s.wasReset(relay) {
			t.Error("the end was taken for a reset")
		}
		if d := time.Since(began); d != 0 {
			t.Errorf("known only after %v", d)
		}
		// Nor is a write that follows told of a reset.
		_, _ = s.Write([]byte("x"))
		if s.wasReset(relay) {
			t.Error("the end was taken for a reset once written to")
		}
	})
}

// TestAWriteHeldUpIsNoReset: a write under way to an end that is there and
// reads nothing, TCP or not, is not waited for.
func TestAWriteHeldUpIsNoReset(t *testing.T) {
	relay, _ := tcpPair(t)
	notTCP, _ := net.Pipe()
	for name, c := range map[string]net.Conn{"TCP": relay, "not TCP": notTCP} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				wrote, letGo := make(chan struct{}), make(chan struct{})
				s, began := newSink(heldWriter{io.Discard, wrote, letGo}), time.Now()
				go func() { _, _ = s.Write([]byte("x")) }()
				<-wrote
				if s.wasReset(c) {
					t.Error("a write held up was taken for a reset")
				}
				if d := time.Since(began); d != 0 {
					t.Errorf("it was waited for, %v", d)
				}
				close(letGo)
			})
		})
	}
}
