// Package streams is the direct stream of docs/decisions/traffic.md: a
// client upgrades an HTTP/1.1 request to <prefix><project>/<instance>/<port>
// with the ticket tower issued (internal/ticket) as its bearer token, and
// the connection is then the instance's port. hostd serves it on its host;
// tower serves it for a hangar target, relaying each stream to hangar's
// port forward. Dial is the client's side.
package streams

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jonboulle/clockwork"

	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/ticket"
)

// Protocol is the upgrade's token.
const Protocol = "tower-stream/1"

// Server serves the direct streams of one target.
type Server struct {
	// Target is the target whose tickets it takes.
	Target string
	// Key is tower's public key, which tickets are verified with; nil
	// refuses every stream.
	Key ed25519.PublicKey
	// Prefix is the path streams are served under, ending in "/".
	Prefix string
	// Dial connects to a port of a running instance. An instance not there
	// is provider.ErrNotFound, one not running provider.ErrFailed, and a
	// target that does not answer provider.ErrUnavailable; any other error
	// is the port's.
	Dial func(ctx context.Context, in provider.Instance, port int32) (net.Conn, error)
	// Changed, if set, hears of a stream to an instance opening or ending.
	Changed func(in provider.Instance)
	Clock   clockwork.Clock
	Log     *slog.Logger

	mu   sync.Mutex
	open map[provider.Instance]int
}

// ServeHTTP serves a stream. A request is refused, and told nothing of the
// instance, unless its ticket is tower's, unexpired, and for this target
// and the instance and port it names.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rest, ok := strings.CutPrefix(r.URL.Path, s.Prefix)
	parts := strings.Split(rest, "/")
	if !ok || len(parts) != 3 {
		http.Error(w, "a stream is "+s.Prefix+"<project>/<instance>/<port>", http.StatusNotFound)
		return
	}
	port, err := strconv.ParseInt(parts[2], 10, 32)
	if err != nil {
		http.Error(w, "the port is not a number", http.StatusNotFound)
		return
	}
	want := ticket.Claims{Target: s.Target, Project: parts[0], Instance: parts[1], Port: int32(port)}
	tk, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || s.Key == nil {
		http.Error(w, "a stream takes a ticket tower issued, as its bearer token", http.StatusUnauthorized)
		return
	}
	if _, err := ticket.Verify(s.Key, tk, want, s.clock().Now()); err != nil {
		s.log().Warn("refused a stream", "target", s.Target, "project", want.Project, "instance", want.Instance, "port", want.Port, "error", err)
		http.Error(w, "refused: "+err.Error(), http.StatusForbidden)
		return
	}
	if !strings.EqualFold(r.Header.Get("Upgrade"), Protocol) {
		w.Header().Set("Upgrade", Protocol)
		http.Error(w, "a stream is an HTTP/1.1 upgrade to "+Protocol, http.StatusUpgradeRequired)
		return
	}
	ref := provider.Instance{Project: want.Project, Name: want.Instance}
	upstream, err := s.Dial(r.Context(), ref, want.Port)
	if err != nil {
		status := http.StatusBadGateway
		switch {
		case errors.Is(err, provider.ErrNotFound):
			status = http.StatusNotFound
		case errors.Is(err, provider.ErrUnavailable), errors.Is(err, provider.ErrFailed):
			status = http.StatusServiceUnavailable
		}
		http.Error(w, "dialing the instance's port: "+err.Error(), status)
		return
	}
	defer func() { _ = upstream.Close() }()
	conn, buf, err := http.NewResponseController(w).Hijack()
	if err != nil {
		http.Error(w, "the connection cannot be taken over", http.StatusInternalServerError)
		return
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Time{})
	if _, err := io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: "+Protocol+"\r\n\r\n"); err != nil {
		return
	}
	log := s.log().With("target", s.Target, "project", want.Project, "instance", want.Instance, "port", want.Port)
	log.Info("a direct stream opened")
	s.count(ref, 1)
	defer s.count(ref, -1)
	began := s.clock().Now()
	in, out, err := pipe(s.clock(), conn, buf.Reader, upstream)
	log = log.With("duration", s.clock().Since(began).Round(time.Millisecond).String(), "bytes_in", in, "bytes_out", out)
	if err != nil {
		// Whose side failed is not known: a client that hangs up mid-download ends here too.
		log = log.With("error", err)
	}
	log.Info("a direct stream ended")
}

func (s *Server) clock() clockwork.Clock {
	if s.Clock == nil {
		return clockwork.NewRealClock()
	}
	return s.Clock
}

func (s *Server) log() *slog.Logger {
	if s.Log == nil {
		return slog.New(slog.DiscardHandler)
	}
	return s.Log
}

// count counts a stream to the instance opening (1) or ending (-1).
func (s *Server) count(ref provider.Instance, d int) {
	s.mu.Lock()
	if s.open == nil {
		s.open = map[provider.Instance]int{}
	}
	s.open[ref] += d
	if s.open[ref] <= 0 {
		delete(s.open, ref)
	}
	s.mu.Unlock()
	if s.Changed != nil {
		s.Changed(ref)
	}
}

// Open is how many streams to the instance are open: connections this
// server holds, which end with it.
func (s *Server) Open(ref provider.Instance) int32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return int32(s.open[ref])
}

// lingering is how long a side that is done with is still read once the
// other end has all it is owed: closed with bytes unread, it would be reset.
const lingering = 5 * time.Second

// pipe copies both ways until both sides are done; in holds what the client
// sent past its request. It returns the bytes the client sent and got, and
// what cut the answer short. A side that breaks resets the other. An
// instance that hangs is given up on by clock.
func pipe(clock clockwork.Clock, client net.Conn, in *bufio.Reader, upstream net.Conn) (sent, got int64, err error) {
	to, back := newSink(upstream), newSink(client)
	answered, uploaded := make(chan struct{}), make(chan struct{})
	var byClient atomic.Bool // the client ended the stream, both ways
	var whole atomic.Bool    // the instance has, or is owed, all the client sent, and its end
	go func() {
		defer close(uploaded)
		from := &source{r: in}
		sent, _ = io.Copy(to, from)
		switch {
		case from.err == nil:
			// The instance takes no more, but may have answered.
			go func() {
				<-answered
				drain(client)
				_ = client.SetReadDeadline(time.Now().Add(lingering))
			}()
			_, _ = io.Copy(io.Discard, in)
		case errors.Is(from.err, io.EOF) && back.brokenBy(client) == nil:
			whole.Store(true)
			byClient.Store(!canCloseWrite(upstream))
			closeWrite(upstream)
		default:
			byClient.Store(true)
			reset(upstream)
		}
	}()
	done := make(chan struct{})
	defer close(done)
	go endHung(clock, client, upstream, to, &whole, done)
	// Not spliced: a splice that a reset cuts partway tells only the bytes it
	// moved, and the socket will not tell of the reset again.
	got, err = io.Copy(back, upstream)
	ended := byClient.Load()
	if err == nil {
		err = to.brokenBy(upstream)
	}
	close(answered)
	if err == nil {
		closeWrite(client)
	} else {
		drain(client)
		reset(client)
		// The instance may yet take what the client sent before it went, and
		// may do so only while it is read.
		_ = upstream.SetDeadline(time.Now().Add(drainStall))
		go func() { _, _ = io.Copy(io.Discard, upstream) }()
	}
	<-uploaded
	if !whole.Load() {
		reset(upstream)
	}
	if ended {
		err = nil
	}
	return sent, got, err
}

// hungAfter is how long an instance may take nothing, and say nothing, once
// its client is gone. Buffers move in steps of a megabyte or more, so a slow
// reader looks stopped for long.
const hungAfter = 5 * time.Minute

// endHung ends upstream once client is gone and upstream has taken nothing
// for hungAfter. With an instance that neither reads nor writes, neither
// copy touches client, and nothing else would notice. An upload that is
// whole is left to be read; any other is reset.
func endHung(clock clockwork.Clock, client, upstream net.Conn, to *sink, whole *atomic.Bool, done <-chan struct{}) {
	tc, ok := client.(*net.TCPConn)
	if !ok {
		return
	}
	t := clock.NewTicker(hungAfter / 10)
	defer t.Stop()
	moved, taken, left := clock.Now(), int64(0), 0
	for {
		select {
		case <-done:
			return
		case <-t.Chan():
		}
		nowTaken, nowLeft := to.taken.Load(), 0
		if up, ok := upstream.(*net.TCPConn); ok {
			nowLeft = unacked(up)
		}
		if nowTaken != taken || nowLeft != left || !over(tc) {
			moved, taken, left = clock.Now(), nowTaken, nowLeft
			continue
		}
		if clock.Since(moved) < hungAfter {
			continue
		}
		if whole.Load() { // and delivered if upstream reads again soon
			_ = upstream.Close()
		} else {
			reset(upstream)
		}
		return
	}
}

// source is r, keeping the error it ended with, which io.Copy does not tell
// from a failed write.
type source struct {
	r   io.Reader
	err error
}

func (s *source) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	s.err = err
	return n, err
}

// sink is w, keeping how much it took and what broke it, if a write was
// told. A socket tells of a break once, a reset as one that timed out or
// whose host is gone: after a write has taken it, a read sees only an end.
type sink struct {
	w     io.Writer
	turn  chan struct{}
	broke error
	taken atomic.Int64
}

func newSink(w io.Writer) *sink { return &sink{w: w, turn: make(chan struct{}, 1)} }

func (s *sink) Write(p []byte) (int, error) {
	s.turn <- struct{}{}
	defer func() { <-s.turn }()
	n, err := s.w.Write(p)
	s.taken.Add(int64(n))
	if s.broke == nil && isBreak(err) {
		s.broke = err
	}
	return n, err
}

// isBreak is whether err is a socket's word that its connection broke. A
// broken pipe is not: it is a write after an end. Nor is a connection
// closed on this side, or a deadline, which no socket tells of.
func isBreak(err error) bool {
	var errno syscall.Errno
	return errors.As(err, &errno) && errno != syscall.EPIPE
}

// errBreakUnknown is a connection that is over, its write not back to say
// of what.
var errBreakUnknown = errors.New("the connection is over, and what ended it is not known")

// writeStall is how long brokenBy waits for a write that the kernel ends at
// once: for its goroutine to run on, on a host short of CPU.
const writeStall = time.Minute

// brokenBy is what broke c, which the sink writes to and whose read saw
// only an end, if a write was told of it instead; nil if the end was one.
// That write may have yet to run on, and is waited for: c is over by then,
// which ends any write at once. A write held up on a c that is not over is
// to an end that is there, and is not waited for; nor is one on a connection
// that is not TCP, whose read sees a break itself.
//
// A c that ended and was reset after is over too, but tells a write of a
// broken pipe: its end was one. One that ended and then timed out tells of
// that, and is taken for broken: its end cannot be told from none.
func (s *sink) brokenBy(c net.Conn) error {
	select {
	case s.turn <- struct{}{}:
	default:
		if tc, ok := c.(*net.TCPConn); !ok || !over(tc) {
			return nil
		}
		select {
		case s.turn <- struct{}{}:
		case <-time.After(writeStall):
			return errBreakUnknown // a stream cut is never to look whole
		}
	}
	defer func() { <-s.turn }()
	return s.broke
}

// drainStall is how long drain waits on a client that takes nothing.
const drainStall = 30 * time.Second

// drain waits until c's other end has all that was written to it, which a
// reset would discard.
func drain(c net.Conn) {
	tc, ok := c.(*net.TCPConn)
	if !ok {
		return
	}
	t := time.NewTicker(20 * time.Millisecond)
	defer t.Stop()
	moved := time.Now()
	for left := unacked(tc); left > 0 && time.Since(moved) < drainStall; {
		<-t.C
		if now := unacked(tc); now != left {
			left, moved = now, time.Now()
		}
	}
}

// reset closes c so that its other end reads an error, not an end.
func reset(c net.Conn) {
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetLinger(0)
	}
	_ = c.Close()
}

func canCloseWrite(c net.Conn) bool {
	_, ok := c.(interface{ CloseWrite() error })
	return ok
}

// closeWrite ends what is sent on c, or c itself if it cannot half-close.
func closeWrite(c net.Conn) {
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
		return
	}
	_ = c.Close()
}

// Dial opens a direct stream at url, as a client does, with the ticket
// tower issued for it.
func Dial(ctx context.Context, url, tk string) (net.Conn, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+tk)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", Protocol)
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", req.URL.Host)
	if err != nil {
		return nil, err
	}
	if err := req.Write(conn); err != nil {
		_ = conn.Close()
		return nil, err
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		_ = resp.Body.Close()
		_ = conn.Close()
		return nil, &Error{Status: resp.StatusCode, Message: strings.TrimSpace(string(b))}
	}
	return &bufferedConn{Conn: conn, r: br}, nil
}

// Error is a stream refused.
type Error struct {
	Status  int
	Message string
}

func (e *Error) Error() string {
	return "the stream was refused: " + strconv.Itoa(e.Status) + " " + e.Message
}

type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.r.Read(p) }

// CloseWrite ends what the client sends, and leaves the rest to be read.
func (c *bufferedConn) CloseWrite() error { return c.Conn.(*net.TCPConn).CloseWrite() }

// Reset closes the connection so that the other end reads an error.
func (c *bufferedConn) Reset() error {
	reset(c.Conn)
	return nil
}
