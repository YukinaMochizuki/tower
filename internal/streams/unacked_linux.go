package streams

import (
	"net"

	"golang.org/x/sys/unix"
)

// tcpClose is Linux's TCP_CLOSE, the state of a connection that is over.
const tcpClose = 7

// unacked is how many bytes written to c its other end has not received,
// none once the connection is over.
func unacked(c *net.TCPConn) int {
	if over(c) {
		return 0
	}
	n := 0
	control(c, func(fd int) { n, _ = unix.IoctlGetInt(fd, unix.SIOCOUTQ) })
	return n
}

// over is whether c has ended both ways or been reset.
func over(c *net.TCPConn) bool {
	closed := false
	control(c, func(fd int) {
		info, err := unix.GetsockoptTCPInfo(fd, unix.IPPROTO_TCP, unix.TCP_INFO)
		closed = err == nil && info.State == tcpClose
	})
	return closed
}

func control(c *net.TCPConn, f func(fd int)) {
	if raw, err := c.SyscallConn(); err == nil {
		_ = raw.Control(func(fd uintptr) { f(int(fd)) })
	}
}
