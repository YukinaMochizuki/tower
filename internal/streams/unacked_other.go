//go:build !linux

package streams

import "net"

// unacked and over are not known here; tower and hostd run on Linux.
func unacked(*net.TCPConn) int { return 0 }

func over(*net.TCPConn) bool { return false }
