package streams_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/streams"
	"github.com/YukinaMochizuki/tower/internal/testutil"
	"github.com/YukinaMochizuki/tower/internal/ticket"
)

// logs is a log a test reads while the server writes it.
type logs struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// open opens a direct stream to a port whose connection app serves.
func open(t *testing.T, app func(c *net.TCPConn)) (net.Conn, *logs) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		app(c.(*net.TCPConn))
	}()
	_, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	signer := ticket.NewSigner(key)
	log := &logs{}
	srv := httptest.NewServer(&streams.Server{
		Target: "t", Key: signer.PublicKey(), Prefix: "/s/", Log: slog.New(slog.NewTextHandler(log, nil)),
		Dial: func(ctx context.Context, _ provider.Instance, _ int32) (net.Conn, error) {
			return new(net.Dialer).DialContext(ctx, "tcp", ln.Addr().String())
		},
	})
	t.Cleanup(srv.Close)
	tk, err := signer.Issue(ticket.Claims{Target: "t", Project: "p", Instance: "i", Port: 80, Expires: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	conn, err := streams.Dial(t.Context(), srv.URL+"/s/p/i/80", tk)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(testutil.Wait))
	return conn, log
}

func wantLog(t *testing.T, log *logs, parts ...string) {
	t.Helper()
	testutil.Eventually(t, "the stream's end logged with "+strings.Join(parts, ", "), func() (bool, string) {
		got := log.String()
		for _, p := range parts {
			if !strings.Contains(got, p) {
				return false, got
			}
		}
		return true, got
	})
}

// TestAStreamCutShortIsReset: a connection the instance resets does not
// reach the client as one that ended.
func TestAStreamCutShortIsReset(t *testing.T) {
	read := make(chan struct{})
	conn, log := open(t, func(c *net.TCPConn) {
		_, _ = io.WriteString(c, "half")
		<-read
		_ = c.SetLinger(0)
	})
	if _, err := io.ReadFull(conn, make([]byte, 4)); err != nil {
		t.Fatal(err)
	}
	close(read)
	if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) {
		t.Errorf("a stream the instance reset ended with %v, want a reset", err)
	}
	wantLog(t, log, "a direct stream ended", "bytes_out=4", "reset")
}

// TestAStreamThatEndsReadsAsEnded, with all the instance sent.
func TestAStreamThatEndsReadsAsEnded(t *testing.T) {
	want := bytes.Repeat([]byte("0123456789abcdef"), 1<<18)
	conn, log := open(t, func(c *net.TCPConn) { _, _ = c.Write(want) })
	got, err := io.ReadAll(conn)
	if err != nil || !bytes.Equal(got, want) {
		t.Errorf("read %d bytes of %d, %v", len(got), len(want), err)
	}
	_ = conn.Close()
	wantLog(t, log, "a direct stream ended", "bytes_out=4194304")
}

// TestAStreamAnswersAfterItsClientIsDone: a client that ends its sending
// side still gets the answer.
func TestAStreamAnswersAfterItsClientIsDone(t *testing.T) {
	conn, _ := open(t, func(c *net.TCPConn) {
		b, _ := io.ReadAll(c)
		_, _ = c.Write(append([]byte("got "), b...))
	})
	if _, err := io.WriteString(conn, "hello"); err != nil {
		t.Fatal(err)
	}
	if err := conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(conn); err != nil || string(got) != "got hello" {
		t.Errorf("read %q, %v", got, err)
	}
}

// TestAStreamCutAfterItsClientIsDoneIsReset: nor one the instance resets
// while it answers a client that has ended its sending side.
func TestAStreamCutAfterItsClientIsDoneIsReset(t *testing.T) {
	read := make(chan struct{})
	conn, log := open(t, func(c *net.TCPConn) {
		_, _ = io.ReadAll(c)
		_, _ = io.WriteString(c, "half")
		<-read
		_ = c.SetLinger(0)
	})
	if err := conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(conn, make([]byte, 4)); err != nil {
		t.Fatal(err)
	}
	close(read)
	if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) {
		t.Errorf("a stream the instance reset ended with %v, want a reset", err)
	}
	wantLog(t, log, "a direct stream ended", "bytes_out=4", "error=")
}

// TestAStreamCutDuringAnUploadIsReset, whichever of the relay's read and
// write is told of it.
func TestAStreamCutDuringAnUploadIsReset(t *testing.T) {
	for range 50 {
		conn, log := open(t, func(c *net.TCPConn) {
			_, _ = io.CopyN(io.Discard, c, 1<<20)
			_ = c.SetLinger(0)
		})
		uploaded := make(chan error, 1)
		go func() { uploaded <- upload(conn) }()
		_, err := io.ReadAll(conn)
		if werr := <-uploaded; !errors.Is(err, syscall.ECONNRESET) && !errors.Is(werr, syscall.ECONNRESET) {
			t.Fatalf("a stream the instance reset ended with %v and %v, want a reset on either", err, werr)
		}
		wantLog(t, log, "a direct stream ended", "error=")
	}
}

// TestAStreamCutShortDeliversWhatCameBefore the reset, to a client slower
// than the instance.
func TestAStreamCutShortDeliversWhatCameBefore(t *testing.T) {
	const size = 2 << 20
	cut := make(chan struct{})
	conn, log := open(t, func(c *net.TCPConn) {
		_, _ = c.Write(make([]byte, size))
		<-cut
		_ = c.SetLinger(0)
	})
	if _, err := io.ReadFull(conn, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	// Not before the relay has it: a reset discards what it has yet to read.
	time.Sleep(200 * time.Millisecond) //nolint:forbidigo // nothing tells when the kernel handed it on
	close(cut)
	n, err := io.Copy(io.Discard, conn)
	if n != size-1 || !errors.Is(err, syscall.ECONNRESET) {
		t.Errorf("read %d bytes of %d, then %v, want a reset", n+1, size, err)
	}
	wantLog(t, log, "bytes_out=2097152", "error=")
}

// TestAnUploadCutShortIsReset: a client's connection that breaks does not
// reach the instance as one that ended.
func TestAnUploadCutShortIsReset(t *testing.T) {
	got, begun := make(chan error, 1), make(chan struct{})
	conn, _ := open(t, func(c *net.TCPConn) {
		_, _ = io.ReadFull(c, make([]byte, 4))
		close(begun)
		_, err := c.Read(make([]byte, 1))
		got <- err
	})
	if _, err := io.WriteString(conn, "half"); err != nil {
		t.Fatal(err)
	}
	<-begun
	if err := conn.(interface{ Reset() error }).Reset(); err != nil {
		t.Fatal(err)
	}
	if err := <-got; !errors.Is(err, syscall.ECONNRESET) {
		t.Errorf("the instance read %v, want a reset", err)
	}
}

// TestADownloadCutShortIsReset: nor does it when the relay's write to the
// client is what is told of the break.
func TestADownloadCutShortIsReset(t *testing.T) {
	for range 100 {
		got := make(chan error, 2)
		conn, _ := open(t, func(c *net.TCPConn) {
			written := make(chan struct{})
			go func() {
				got <- upload(c)
				close(written)
			}()
			_, err := io.Copy(io.Discard, c)
			got <- err
			<-written
		})
		if _, err := io.ReadFull(conn, make([]byte, 1<<20)); err != nil {
			t.Fatal(err)
		}
		if err := conn.(interface{ Reset() error }).Reset(); err != nil {
			t.Fatal(err)
		}
		if a, b := <-got, <-got; !errors.Is(a, syscall.ECONNRESET) && !errors.Is(b, syscall.ECONNRESET) {
			t.Fatalf("the instance's read and write ended with %v and %v, want a reset on either", a, b)
		}
	}
}

// TestAStreamEndsWithItsInstance, though the client goes on sending.
func TestAStreamEndsWithItsInstance(t *testing.T) {
	conn, log := open(t, func(c *net.TCPConn) { _, _ = io.WriteString(c, "413") })
	go func() { _, _ = io.Copy(io.Discard, conn) }()
	_ = conn.SetDeadline(time.Time{})
	go func() { _ = upload(conn) }()
	wantLog(t, log, "a direct stream ended", "bytes_out=3")
}

// TestAStreamEndsWithItsClient, though both ways were full.
func TestAStreamEndsWithItsClient(t *testing.T) {
	conn, log := open(t, func(c *net.TCPConn) { _, _ = io.Copy(struct{ io.Writer }{c}, c) })
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if err := upload(conn); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("both ways were to fill up: %v", err)
	}
	if err := conn.(interface{ Reset() error }).Reset(); err != nil {
		t.Fatal(err)
	}
	wantLog(t, log, "a direct stream ended")
}

// TestAStreamToAHungInstanceEndsWithItsClient: one that neither reads nor
// writes.
func TestAStreamToAHungInstanceEndsWithItsClient(t *testing.T) {
	t.Cleanup(streams.SetHungAfter(300 * time.Millisecond))
	hung, got := make(chan struct{}), make(chan error, 1)
	conn, log := open(t, func(c *net.TCPConn) {
		<-hung
		_, err := io.Copy(io.Discard, c)
		got <- err
	})
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if err := upload(conn); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("the instance was to take nothing: %v", err)
	}
	if err := conn.(interface{ Reset() error }).Reset(); err != nil {
		t.Fatal(err)
	}
	wantLog(t, log, "a direct stream ended")
	close(hung)
	if err := <-got; !errors.Is(err, syscall.ECONNRESET) {
		t.Errorf("the instance read %v, want a reset", err)
	}
}

// TestAWholeUploadToAHungInstanceEndsWithItsClient, and the instance still
// finds it whole.
func TestAWholeUploadToAHungInstanceEndsWithItsClient(t *testing.T) {
	t.Cleanup(streams.SetHungAfter(300 * time.Millisecond))
	const size = 1 << 20 // more than an instance not reading has received
	hung, got := make(chan struct{}), make(chan error, 1)
	conn, log := open(t, func(c *net.TCPConn) {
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
	time.Sleep(100 * time.Millisecond) //nolint:forbidigo // the end must arrive before the reset does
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

// upload writes to conn until it fails.
func upload(conn net.Conn) error {
	for {
		if _, err := conn.Write(make([]byte, 32<<10)); err != nil {
			return err
		}
	}
}

// TestAnAnswerGivenBeforeTheUploadEndsArrives whole: an instance answers
// and closes, reading no more, while the client still sends.
func TestAnAnswerGivenBeforeTheUploadEndsArrives(t *testing.T) {
	const size = 4 << 20
	conn, _ := open(t, func(c *net.TCPConn) {
		_, _ = c.Read(make([]byte, 1))
		_, _ = c.Write(make([]byte, size))
		_ = c.CloseWrite()
		streams.Drain(c) // closed with bytes unread, it would lose what it has yet to send
	})
	go func() { _ = upload(conn) }()
	time.Sleep(300 * time.Millisecond) //nolint:forbidigo // a client slow to read
	if n, err := io.Copy(io.Discard, conn); err != nil || n != size {
		t.Errorf("read %d bytes of %d, %v", n, size, err)
	}
}
