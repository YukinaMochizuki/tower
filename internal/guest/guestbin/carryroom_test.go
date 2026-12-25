package guestbin

import (
	"errors"
	"syscall"
	"testing"
	"time"
)

// fillsUp takes half of each write until it has grown.
type fillsUp struct {
	got  []byte
	full int
}

func (f *fillsUp) Write(p []byte) (int, error) {
	if f.full > 0 {
		f.full--
		n := len(p) / 2
		f.got = append(f.got, p[:n]...)
		return n, syscall.ENOSPC
	}
	f.got = append(f.got, p...)
	return len(p), nil
}

// TestAWriteWaitsForRoom: a write a full disk cuts short goes on from
// where it stopped once the disk has grown; one that does not grow fails
// it as full.
func TestAWriteWaitsForRoom(t *testing.T) {
	t.Parallel()
	d := &fillsUp{full: 3}
	n, err := roomyWriter{d, &room{wait: time.Minute, poll: time.Microsecond}}.Write([]byte("0123456789"))
	if err != nil || n != 10 || string(d.got) != "0123456789" {
		t.Errorf("wrote %d %q, %v; want all of it, once", n, d.got, err)
	}
	d = &fillsUp{full: 1 << 30}
	if _, err := (roomyWriter{d, &room{wait: time.Millisecond, poll: time.Microsecond}}).Write([]byte("0123456789")); !errors.Is(err, syscall.ENOSPC) {
		t.Errorf("a disk that never grows: %v, want no space", err)
	}
}
