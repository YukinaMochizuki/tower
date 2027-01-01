package streams_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/YukinaMochizuki/tower/internal/streams"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// halfClosed is whether what is sent on c has been ended and c is still
// open: TCP's FIN_WAIT1 (4) and FIN_WAIT2 (5).
func halfClosed(c *net.TCPConn) bool {
	raw, err := c.SyscallConn()
	if err != nil {
		return false
	}
	var state uint8
	_ = raw.Control(func(fd uintptr) {
		if info, err := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO); err == nil {
			state = info.State
		}
	})
	return state == 4 || state == 5
}

// TestAWholeUploadToAHungInstanceEndsWithItsClient, and the instance still
// finds it whole. Only Linux tells the relay that its client is gone.
func TestAWholeUploadToAHungInstanceEndsWithItsClient(t *testing.T) {
	t.Cleanup(streams.SetHungAfter(300 * time.Millisecond))
	const size = 1 << 20 // more than an instance not reading has received
	hung, got := make(chan struct{}), make(chan error, 1)
	upstream := make(chan *net.TCPConn, 1)
	conn, log := openVia(t, func(ctx context.Context, addr string) (net.Conn, error) {
		c, err := new(net.Dialer).DialContext(ctx, "tcp", addr)
		if err == nil {
			upstream <- c.(*net.TCPConn)
		}
		return c, err
	}, func(c *net.TCPConn) {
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
	up := <-upstream
	testutil.Eventually(t, "the upload's end passed on to the instance", func() bool { return halfClosed(up) })
	// The relay is told at once. Of a plain close, keep-alive tells it.
	if err := conn.(interface{ Reset() error }).Reset(); err != nil {
		t.Fatal(err)
	}
	wantLog(t, log, "a direct stream ended", "bytes_in=1048576")
	close(hung)
	if err := <-got; err != nil {
		t.Errorf("the instance did not find the upload whole: %v", err)
	}
}
