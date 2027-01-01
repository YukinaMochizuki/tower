package hangartest

import (
	"errors"
	"net"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/test/bufconn"
)

// TestADeadlineTakenBackTimesNoReadOut: a read deadline that passed and was
// taken back, as net/http does between two requests, does not end the next
// read, even when its timer goes off late; one that stands does.
func TestADeadlineTakenBackTimesNoReadOut(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ln := bufconn.Listen(16)
		dialed := make(chan net.Conn, 1)
		go func() {
			c, _ := ln.Dial()
			dialed <- c
		}()
		server, err := memoryListener{ln}.Accept()
		if err != nil {
			t.Fatal(err)
		}
		client := <-dialed
		defer func() { _, _ = client.Close(), server.Close() }()

		type result struct {
			n   int
			err error
		}
		read := func() <-chan result {
			c := make(chan result, 1)
			go func() {
				n, err := server.Read(make([]byte, 1))
				c <- result{n, err}
			}()
			return c
		}
		// The late timer is a race of two goroutines: enough rounds meet it.
		for i := range 2000 {
			_ = server.SetReadDeadline(time.Unix(1, 0))
			_ = server.SetReadDeadline(time.Time{})
			got := read()
			synctest.Wait()
			if _, err := client.Write([]byte{1}); err != nil {
				t.Fatal(err)
			}
			if r := <-got; r.n != 1 || r.err != nil {
				t.Fatalf("round %d: read %d bytes, %v; want the byte sent", i, r.n, r.err)
			}
		}

		start := time.Now()
		_ = server.SetReadDeadline(start.Add(time.Minute))
		if r := <-read(); !errors.Is(r.err, os.ErrDeadlineExceeded) || time.Since(start) != time.Minute {
			t.Errorf("a read with a minute's deadline ended with %v after %v", r.err, time.Since(start))
		}
	})
}
