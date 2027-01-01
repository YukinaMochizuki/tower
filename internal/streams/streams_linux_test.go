package streams_test

import (
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"golang.org/x/sys/unix"

	"github.com/YukinaMochizuki/tower/internal/streams"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// The states of a TCP connection these tests wait for.
const (
	tcpFinWait1 = 4
	tcpFinWait2 = 5
	tcpClose    = 7
)

// state is c's TCP state, tcpClose once this side has closed it.
func state(c *net.TCPConn) uint8 {
	state := uint8(tcpClose)
	control(c, func(fd int) {
		if info, err := unix.GetsockoptTCPInfo(fd, unix.IPPROTO_TCP, unix.TCP_INFO); err == nil {
			state = info.State
		}
	})
	return state
}

// halfClosed is whether what is sent on c has been ended and c is still
// open.
func halfClosed(c *net.TCPConn) bool {
	s := state(c)
	return s == tcpFinWait1 || s == tcpFinWait2
}

// full is whether none of conns takes more until its other end reads. One
// with bytes on their way may look full and have room once they arrive.
func full(conns ...*net.TCPConn) bool {
	for _, c := range conns {
		held := false
		control(c, func(fd int) {
			unacked, err := unix.IoctlGetInt(fd, unix.SIOCOUTQ)
			unsent, err2 := unix.IoctlGetInt(fd, unix.SIOCOUTQNSD)
			if err != nil || err2 != nil || unsent == 0 || unacked != unsent {
				return
			}
			n, err := unix.Poll([]unix.PollFd{{Fd: int32(fd), Events: unix.POLLOUT}}, 0)
			held = err == nil && n == 0
		})
		if !held {
			return false
		}
	}
	return true
}

func control(c *net.TCPConn, f func(fd int)) {
	if raw, err := c.SyscallConn(); err == nil {
		_ = raw.Control(func(fd uintptr) { f(int(fd)) })
	}
}

// waitHung moves clock until the server gives up on a hung instance, and
// the stream's end is logged with parts, and as what giving up leaves: a
// connection closed on the server's own side.
func waitHung(t *testing.T, clock *clockwork.FakeClock, log *logs, parts ...string) {
	t.Helper()
	testutil.Eventually(t, "the hung instance given up on", func() (bool, string) {
		clock.Advance(streams.HungAfter)
		got := log.String()
		return strings.Contains(got, "a direct stream ended"), got
	})
	wantLog(t, log, append(parts, "use of closed network connection")...)
}

// TestAStreamEndsWithItsClient, though both ways were full.
func TestAStreamEndsWithItsClient(t *testing.T) {
	r := &relay{}
	conn, log := r.open(t, func(c *net.TCPConn) { _, _ = io.Copy(struct{ io.Writer }{c}, c) })
	uploaded := make(chan error, 1)
	go func() { uploaded <- upload(conn) }()
	// The client reads nothing, so each fills for good as the one before it
	// has.
	client, upstream, instance := <-r.client, <-r.upstream, <-r.instance
	testutil.Eventually(t, "both ways full", func() bool { return full(client, instance, upstream, streams.TCP(conn)) })
	if err := conn.(interface{ Reset() error }).Reset(); err != nil {
		t.Fatal(err)
	}
	<-uploaded
	wantLog(t, log, "a direct stream ended")
}

// TestAStreamToAHungInstanceEndsWithItsClient: one that neither reads nor
// writes.
func TestAStreamToAHungInstanceEndsWithItsClient(t *testing.T) {
	clock := clockwork.NewFakeClockAt(time.Now())
	r := &relay{clock: clock}
	hung, got := make(chan struct{}), make(chan error, 1)
	conn, log := r.open(t, func(c *net.TCPConn) {
		<-hung
		_, err := io.Copy(io.Discard, c)
		got <- err
	})
	uploaded := make(chan error, 1)
	go func() { uploaded <- upload(conn) }()
	upstream := <-r.upstream
	testutil.Eventually(t, "the upload held up by the instance", func() bool { return full(upstream, streams.TCP(conn)) })
	if err := conn.(interface{ Reset() error }).Reset(); err != nil {
		t.Fatal(err)
	}
	<-uploaded
	waitHung(t, clock, log)
	close(hung)
	if err := <-got; !errors.Is(err, syscall.ECONNRESET) {
		t.Errorf("the instance read %v, want a reset", err)
	}
}

// TestAWholeUploadToAHungInstanceEndsWithItsClient, and the instance still
// finds it whole. Only Linux tells the relay that its client is gone.
func TestAWholeUploadToAHungInstanceEndsWithItsClient(t *testing.T) {
	clock := clockwork.NewFakeClockAt(time.Now())
	r := &relay{clock: clock}
	const size = 1 << 20 // more than an instance not reading has received
	hung, got := make(chan struct{}), make(chan error, 1)
	conn, log := r.open(t, func(c *net.TCPConn) {
		<-hung
		n, err := io.Copy(io.Discard, c)
		if err == nil && n != size {
			err = fmt.Errorf("an end after %d bytes of %d", n, size)
		}
		got <- err
	})
	if _, err := conn.Write(make([]byte, size)); err != nil {
		t.Fatal(err)
	}
	if err := conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	// The relay has read the end, and all before it, once it passes it on: a
	// reset before that would discard them.
	up := <-r.upstream
	testutil.Eventually(t, "the upload's end passed on to the instance", func() bool { return halfClosed(up) })
	// The relay is told at once. Of a plain close, keep-alive tells it.
	if err := conn.(interface{ Reset() error }).Reset(); err != nil {
		t.Fatal(err)
	}
	waitHung(t, clock, log, "bytes_in=1048576")
	close(hung)
	if err := <-got; err != nil {
		t.Errorf("the instance did not find the upload whole: %v", err)
	}
}

// TestAnAnswerGivenBeforeTheUploadEndsArrives whole: an instance answers
// and closes, reading no more, while the client still sends.
func TestAnAnswerGivenBeforeTheUploadEndsArrives(t *testing.T) {
	const size = 512 << 10 // more than a client not reading has received, and less than the relay can hold for it
	r := &relay{}
	conn, _ := r.open(t, func(c *net.TCPConn) {
		_, _ = c.Read(make([]byte, 1))
		_, _ = c.Write(make([]byte, size))
		_ = c.CloseWrite()
		streams.Drain(c) // closed with bytes unread, it would lose what it has yet to send
	})
	go func() { _ = upload(conn) }()
	// A client slow to read: not before the relay has all of the answer, and
	// the instance is gone.
	client, upstream := <-r.client, <-r.upstream
	testutil.Eventually(t, "the answer passed on and the instance gone", func() (bool, string) {
		c, u := state(client), state(upstream)
		return (c == tcpClose || halfClosed(client)) && u == tcpClose, fmt.Sprintf("TCP states %d and %d", c, u)
	})
	if n, err := io.Copy(io.Discard, conn); err != nil || n != size {
		t.Errorf("read %d bytes of %d, %v", n, size, err)
	}
}
