package streams

import "time"

// Drain is drain, for the tests.
var Drain = drain

// SetHungAfter sets hungAfter, and returns what puts it back.
func SetHungAfter(d time.Duration) (restore func()) {
	was := hungAfter
	hungAfter = d
	return func() { hungAfter = was }
}
