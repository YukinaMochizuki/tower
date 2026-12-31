package hangar_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	hangarcompute "github.com/YukinaMochizuki/hangar/gen/go/hangar/compute/v1alpha1"

	"github.com/YukinaMochizuki/tower/internal/provider/hangar"
)

// pipeTransport serves each request by its handler over a net.Pipe, for a
// WebSocket in a synctest bubble. The pipe holds nothing: a write waits
// until the other end reads it.
type pipeTransport struct{ h http.Handler }

func (p pipeTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	client, server := net.Pipe()
	w := hijacker{httptest.NewRecorder(), server, make(chan struct{})}
	go p.h.ServeHTTP(w, r)
	<-w.hijacked
	resp := w.Result()
	resp.Body = client
	return resp, nil
}

type hijacker struct {
	*httptest.ResponseRecorder
	conn     net.Conn
	hijacked chan struct{}
}

func (h hijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	close(h.hijacked)
	return h.conn, bufio.NewReadWriter(bufio.NewReader(h.conn), bufio.NewWriter(h.conn)), nil
}

// piped is a client of a hangar whose every WebSocket serve serves. As
// hangar does while data is backed up, it answers no ping. heard gets each
// message the client sends.
func piped(t *testing.T, serve func(c *websocket.Conn, heard <-chan []byte)) *hangar.Connect {
	t.Helper()
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			Subprotocols:   []string{r.Header.Get("Sec-WebSocket-Protocol")},
			OnPingReceived: func(context.Context, []byte) bool { return false },
		})
		if err != nil {
			t.Errorf("accepting the WebSocket: %v", err)
			return
		}
		heard := make(chan []byte, 1000)
		go func() {
			defer close(heard)
			for {
				_, b, err := c.Read(context.Background())
				if err != nil {
					return
				}
				heard <- b
			}
		}()
		serve(c, heard)
		_ = c.CloseNow()
	})
	return hangar.NewConnect("http://pipe.test", "p", "tok", &http.Client{Transport: pipeTransport{h}})
}

// flood writes b to c until c ends.
func flood(c *websocket.Conn, b []byte) {
	for c.Write(context.Background(), websocket.MessageBinary, b) == nil {
	}
}

// TestAForwardReadSlowlyStaysOpen: a port forward whose data is always
// backed up, as a large download over a slow link is, stays open while its
// reader takes it, and while its reader pauses.
func TestAForwardReadSlowlyStaysOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := piped(t, func(c *websocket.Conn, _ <-chan []byte) { flood(c, make([]byte, 32<<10)) })
		conn, err := c.PortForward(t.Context(), hangar.PluralContainers, "box", 8080)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		buf := make([]byte, 32<<10)
		for _, pause := range []time.Duration{time.Second, 20 * time.Second, 10 * time.Minute} {
			for began := time.Now(); time.Since(began) < 10*time.Minute+2*pause; {
				if _, err := io.ReadFull(conn, buf); err != nil {
					t.Fatalf("read every %v, the forward ended after %v: %v", pause, time.Since(began), err)
				}
				time.Sleep(pause) //nolint:forbidigo // virtual time
			}
		}
	})
}

// TestAnExecReadSlowlyStaysOpen: so does an exec whose output is, and it
// sends hangar its empty messages.
func TestAnExecReadSlowlyStaysOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		out, err := proto.Marshal(&hangarcompute.MachineExecResponse{Message: &hangarcompute.MachineExecResponse_Stdout{Stdout: make([]byte, 32<<10)}})
		if err != nil {
			t.Fatal(err)
		}
		empty := make(chan int, 1)
		c := piped(t, func(c *websocket.Conn, heard <-chan []byte) {
			flood(c, out)
			n := 0
			for b := range heard {
				if len(b) == 0 {
					n++
				}
			}
			empty <- n
		})
		enough := errors.New("read enough")
		began := time.Now()
		_, err = c.Exec(t.Context(), hangar.ExecRequest{
			Plural: hangar.PluralContainers, Name: "box", Start: &hangarcompute.MachineExecStart{Command: []string{"cat"}},
			Stdout: writerFunc(func(p []byte) (int, error) {
				time.Sleep(5 * time.Minute) //nolint:forbidigo // virtual time
				if time.Since(began) > 20*time.Minute {
					return 0, enough
				}
				return len(p), nil
			}),
		})
		if !errors.Is(err, enough) {
			t.Errorf("the exec ended after %v: %v", time.Since(began), err)
		}
		if n := <-empty; n < 39 {
			t.Errorf("hangar heard %d empty messages in twenty minutes, want one every 30 s", n)
		}
	})
}

type writerFunc func(p []byte) (int, error)

func (w writerFunc) Write(p []byte) (int, error) { return w(p) }

// TestAnIdleForwardStaysOpen: a forward nothing passes over stays open
// while hangar sends its empty messages, and sends hangar its own, without
// which hangar takes the client as gone; neither is data.
func TestAnIdleForwardStaysOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		empty := make(chan int, 1)
		c := piped(t, func(c *websocket.Conn, heard <-chan []byte) {
			for range 20 {
				time.Sleep(30 * time.Second) //nolint:forbidigo // virtual time
				if err := c.Write(context.Background(), websocket.MessageBinary, nil); err != nil {
					t.Errorf("hangar's empty message: %v", err)
				}
			}
			n := 0
			for len(heard) > 0 {
				if b := <-heard; len(b) != 0 {
					t.Errorf("hangar was sent %q", b)
				}
				n++
			}
			empty <- n
			_ = c.Write(context.Background(), websocket.MessageBinary, []byte("late"))
			_ = c.Close(websocket.StatusNormalClosure, "")
		})
		conn, err := c.PortForward(t.Context(), hangar.PluralContainers, "box", 8080)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		if got, err := io.ReadAll(conn); err != nil || string(got) != "late" {
			t.Errorf("after ten idle minutes, read %q, %v", got, err)
		}
		if n := <-empty; n < 19 {
			t.Errorf("hangar heard %d empty messages in ten minutes, want one every 30 s", n)
		}
	})
}

// TestAHangarFallenSilentEndsTheForward: a read that waits on a hangar
// saying nothing ends as Unavailable, and not at once.
func TestAHangarFallenSilentEndsTheForward(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := piped(t, func(_ *websocket.Conn, heard <-chan []byte) {
			for range heard {
			}
		})
		conn, err := c.PortForward(t.Context(), hangar.PluralContainers, "box", 8080)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		began := time.Now()
		_, err = conn.Read(make([]byte, 1))
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "stopped answering") {
			t.Errorf("a read of a silent hangar: %v", err)
		}
		if took := time.Since(began); took < time.Minute || took > 3*time.Minute {
			t.Errorf("it ended after %v", took)
		}
	})
}

// TestAHangarFallenSilentEndsTheExec, too.
func TestAHangarFallenSilentEndsTheExec(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := piped(t, func(_ *websocket.Conn, heard <-chan []byte) {
			for range heard {
			}
		})
		began := time.Now()
		_, err := c.Exec(t.Context(), hangar.ExecRequest{
			Plural: hangar.PluralContainers, Name: "box", Start: &hangarcompute.MachineExecStart{Command: []string{"cat"}},
		})
		if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "stopped answering") {
			t.Errorf("an exec on a silent hangar: %v", err)
		}
		if took := time.Since(began); took < time.Minute || took > 3*time.Minute {
			t.Errorf("it ended after %v", took)
		}
	})
}

// TestAnUploadTakenSlowlyStaysOpen on a hangar that pings: its pings go
// unanswered, as an answer would wait behind the upload.
func TestAnUploadTakenSlowlyStaysOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		over := make(chan struct{})
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{r.Header.Get("Sec-WebSocket-Protocol")}})
			if err != nil {
				t.Errorf("accepting the WebSocket: %v", err)
				return
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			go func() {
				defer close(over)
				for {
					time.Sleep(30 * time.Second) //nolint:forbidigo // virtual time
					if c.Write(context.Background(), websocket.MessageBinary, nil) != nil {
						return
					}
					go func() { _ = c.Ping(ctx) }()
				}
			}()
			for {
				if _, _, err := c.Read(context.Background()); err != nil {
					_ = c.CloseNow()
					return
				}
				time.Sleep(20 * time.Second) //nolint:forbidigo // virtual time
			}
		})
		c := hangar.NewConnect("http://pipe.test", "p", "tok", &http.Client{Transport: pipeTransport{h}})
		conn, err := c.PortForward(t.Context(), hangar.PluralContainers, "box", 8080)
		if err != nil {
			t.Fatal(err)
		}
		go func() { _, _ = io.Copy(io.Discard, conn) }()
		for began := time.Now(); time.Since(began) < 10*time.Minute; {
			if _, err := conn.Write(make([]byte, 32<<10)); err != nil {
				t.Errorf("the upload ended after %v: %v", time.Since(began), err)
				break
			}
		}
		_ = conn.Close()
		<-over
	})
}

// TestAForwardClosedHereReadsAsClosed, not as ended by hangar, which echoes
// the close.
func TestAForwardClosedHereReadsAsClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := piped(t, func(_ *websocket.Conn, heard <-chan []byte) {
			for range heard {
			}
		})
		conn, err := c.PortForward(t.Context(), hangar.PluralContainers, "box", 8080)
		if err != nil {
			t.Fatal(err)
		}
		read := make(chan error, 1)
		go func() {
			_, err := conn.Read(make([]byte, 1))
			read <- err
		}()
		synctest.Wait()
		_ = conn.Close()
		if err := <-read; !errors.Is(err, net.ErrClosed) {
			t.Errorf("a read of a forward closed here: %v", err)
		}
	})
}

// TestAForwardRefusesText, which hangar has no reason to send.
func TestAForwardRefusesText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := piped(t, func(c *websocket.Conn, heard <-chan []byte) {
			_ = c.Write(context.Background(), websocket.MessageText, []byte("x"))
			for range heard {
			}
		})
		conn, err := c.PortForward(t.Context(), hangar.PluralContainers, "box", 8080)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		if n, err := conn.Read(make([]byte, 1)); err == nil {
			t.Errorf("read %d bytes of a text message", n)
		}
	})
}

// TestAForwardKeepsItsReadDeadline: a deadline passed ends a read, one
// taken back does not.
func TestAForwardKeepsItsReadDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := piped(t, func(c *websocket.Conn, heard <-chan []byte) {
			time.Sleep(20 * time.Second) //nolint:forbidigo // virtual time
			_ = c.Write(context.Background(), websocket.MessageBinary, []byte("x"))
			for range heard {
			}
		})
		conn, err := c.PortForward(t.Context(), hangar.PluralContainers, "box", 22)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		_ = conn.SetDeadline(time.Time{})
		if _, err := conn.Read(make([]byte, 1)); err != nil {
			t.Fatalf("a read whose deadline was taken back: %v", err)
		}
		began := time.Now()
		_ = conn.SetDeadline(began.Add(10 * time.Second))
		if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) || time.Since(began) != 10*time.Second {
			t.Errorf("a read past its deadline of 10 s ended after %v: %v", time.Since(began), err)
		}
	})
}
