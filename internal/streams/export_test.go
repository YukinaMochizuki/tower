package streams

import "net"

// Drain is drain, for the tests.
var Drain = drain

// HungAfter is hungAfter, for the tests.
const HungAfter = hungAfter

// TCP is the connection under one Dial made.
func TCP(c net.Conn) *net.TCPConn { return c.(*bufferedConn).Conn.(*net.TCPConn) }
