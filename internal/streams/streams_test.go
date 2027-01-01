package streams_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"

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
	return (&relay{}).open(t, app)
}

// relay is a server of one stream, and that stream's connections.
type relay struct {
	// clock is the server's; nil is the real one.
	clock clockwork.Clock
	// wrap, if set, is the relay's connection to the port, made of c.
	wrap func(c *net.TCPConn) net.Conn

	// client and upstream are the relay's two connections, and instance the
	// port's side of upstream. Each is sent once it is made.
	client, upstream, instance chan *net.TCPConn
}

func (r *relay) open(t *testing.T, app func(c *net.TCPConn)) (net.Conn, *logs) {
	t.Helper()
	r.client, r.upstream, r.instance = make(chan *net.TCPConn, 1), make(chan *net.TCPConn, 1), make(chan *net.TCPConn, 1)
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
		r.instance <- c.(*net.TCPConn)
		app(c.(*net.TCPConn))
	}()
	_, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	signer := ticket.NewSigner(key)
	log := &logs{}
	srv := httptest.NewUnstartedServer(&streams.Server{
		Target: "t", Key: signer.PublicKey(), Prefix: "/s/", Clock: r.clock, Log: slog.New(slog.NewTextHandler(log, nil)),
		Dial: func(ctx context.Context, _ provider.Instance, _ int32) (net.Conn, error) {
			c, err := new(net.Dialer).DialContext(ctx, "tcp", ln.Addr().String())
			if err != nil {
				return nil, err
			}
			r.upstream <- c.(*net.TCPConn)
			if r.wrap != nil {
				return r.wrap(c.(*net.TCPConn)), nil
			}
			return c, nil
		},
	})
	srv.Config.ConnState = func(c net.Conn, state http.ConnState) {
		if state == http.StateHijacked {
			r.client <- c.(*net.TCPConn)
		}
	}
	srv.Start()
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

// readCounter is a connection that closes all once size bytes of it have
// been read.
type readCounter struct {
	net.Conn
	size int
	all  chan struct{}
}

func (c *readCounter) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if c.size > 0 && n >= c.size {
		close(c.all)
	}
	c.size -= n
	return n, err
}

func (c *readCounter) CloseWrite() error { return c.Conn.(*net.TCPConn).CloseWrite() }

// TestAStreamCutShortDeliversWhatCameBefore the reset, to a client slower
// than the instance.
func TestAStreamCutShortDeliversWhatCameBefore(t *testing.T) {
	const size = 2 << 20
	cut, relayed := make(chan struct{}), make(chan struct{})
	r := &relay{wrap: func(c *net.TCPConn) net.Conn { return &readCounter{Conn: c, size: size, all: relayed} }}
	conn, log := r.open(t, func(c *net.TCPConn) {
		_, _ = c.Write(make([]byte, size))
		<-cut
		_ = c.SetLinger(0)
	})
	// Not before the relay has it: a reset discards what it has yet to read.
	select {
	case <-relayed:
	case <-time.After(testutil.Wait):
		t.Fatal("the relay did not read what the instance sent")
	}
	close(cut)
	n, err := io.Copy(io.Discard, conn)
	if n != size || !errors.Is(err, syscall.ECONNRESET) {
		t.Errorf("read %d bytes of %d, then %v, want a reset", n, size, err)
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

// upload writes to conn until it fails.
func upload(conn net.Conn) error {
	for {
		if _, err := conn.Write(make([]byte, 32<<10)); err != nil {
			return err
		}
	}
}
