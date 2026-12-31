package hangar

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	hangarcompute "github.com/YukinaMochizuki/hangar/gen/go/hangar/compute/v1alpha1"
)

// hangar's machine WebSockets, as hangar documents them
// (hangar: proto/hangar/compute/v1alpha1/machine_capability.proto and
// docs/decisions/streaming-transport.md): a GET to
// /v1/projects/{project}/{plural}/{name}:{action} with a subprotocol per
// action, authenticated as a Connect call is. A refusal before the upgrade
// is a Connect error's JSON; one after it closes with 4000 plus the
// Connect code. hangar's own client is in its internal/, so this is
// written against the wire it documents.
const (
	execSubprotocol        = "hangar.exec.v1alpha1"
	portForwardSubprotocol = "hangar.portforward.v1alpha1"
	// maxExecMessage bounds a message either way, as hangar's does.
	maxExecMessage = 256 << 10
	// closeBase plus a Connect code is the close status of a WebSocket
	// failed with that code.
	closeBase = 4000
	// keepAliveEvery is how often hangar is sent an empty message, as it
	// sends them, and maxSilent how many such periods in a row a read may
	// wait and hear nothing before hangar is taken as gone.
	keepAliveEvery = 30 * time.Second
	maxSilent      = 3
	// stdinChunk is the most of stdin one message carries.
	stdinChunk = 32 << 10
)

// capabilityURL is the WebSocket URL of an object's action.
func (c *Connect) capabilityURL(plural, name, action string, query url.Values) string {
	u := c.endpoint + "/v1/projects/" + url.PathEscape(c.project) + "/" + url.PathEscape(plural) + "/" + url.PathEscape(name) + ":" + action
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	return u
}

// dial opens a machine WebSocket of the subprotocol.
func (c *Connect) dial(ctx context.Context, u, subprotocol string) (*websocket.Conn, error) {
	header := http.Header{}
	header.Set("Authorization", "Bearer "+c.token)
	conn, resp, err := websocket.Dial(ctx, u, &websocket.DialOptions{
		HTTPClient: c.hc, HTTPHeader: header, Subprotocols: []string{subprotocol},
		// Unanswered: a pong held up 5 s behind stdin or an upload fails the
		// connection. hangar goes by the empty messages (keepAlive).
		OnPingReceived: func(context.Context, []byte) bool { return false },
	})
	if err != nil {
		if resp != nil && resp.StatusCode != http.StatusSwitchingProtocols {
			defer func() { _ = resp.Body.Close() }()
			return nil, readRefusal(resp)
		}
		return nil, err
	}
	if conn.Subprotocol() != subprotocol {
		_ = conn.CloseNow()
		return nil, fmt.Errorf("hangar answered with subprotocol %q, not %q", conn.Subprotocol(), subprotocol)
	}
	return conn, nil
}

// readRefusal is the Connect error a refusal before the upgrade carries.
func readRefusal(resp *http.Response) error {
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	var we struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	var code connect.Code
	if json.Unmarshal(b, &we) == nil && code.UnmarshalText([]byte(we.Code)) == nil {
		return connect.NewError(code, errors.New(we.Message))
	}
	return connect.NewError(connect.CodeUnknown, fmt.Errorf("hangar refused the WebSocket: %s", resp.Status))
}

// callCap is err, but for hangar's cap on a caller's open calls to its
// machines, which it refuses as ResourceExhausted (hangar:
// internal/apiserver/nodecalls.go): a cap that frees as calls end, said as
// Unavailable, not a quota out of room.
func callCap(err error) error {
	if connect.CodeOf(err) == connect.CodeResourceExhausted {
		return connect.NewError(connect.CodeUnavailable, fmt.Errorf("hangar's cap on open calls to machines: %w", err))
	}
	return err
}

// closeError is the error a WebSocket closed with, nil for a normal
// closure.
func closeError(err error) error {
	var ce websocket.CloseError
	if !errors.As(err, &ce) {
		return err
	}
	if ce.Code == websocket.StatusNormalClosure {
		return nil
	}
	code := connect.Code(int(ce.Code) - closeBase)
	if code < connect.CodeCanceled || code > connect.CodeUnauthenticated {
		return connect.NewError(connect.CodeUnknown, fmt.Errorf("hangar closed the WebSocket with %d: %s", ce.Code, ce.Reason))
	}
	return connect.NewError(code, errors.New(ce.Reason))
}

func (c *Connect) Exec(ctx context.Context, req ExecRequest) (ExecExit, error) {
	conn, err := c.dial(ctx, c.capabilityURL(req.Plural, req.Name, "exec", nil), execSubprotocol)
	if err != nil {
		return ExecExit{}, apiError("exec in "+req.Name, callCap(err))
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(maxExecMessage)
	// Reads and writes are not given ctx: coder/websocket closes a
	// connection whose read or write is cancelled. Closing it on ctx's end
	// ends them instead, and hangar then kills what the exec runs.
	ws := context.WithoutCancel(ctx)
	stop := context.AfterFunc(ctx, func() { _ = conn.CloseNow() })
	defer stop()
	send := func(m *hangarcompute.MachineExecRequest) error {
		b, err := proto.Marshal(m)
		if err != nil {
			return err
		}
		return conn.Write(ws, websocket.MessageBinary, b)
	}
	start := proto.Clone(req.Start).(*hangarcompute.MachineExecStart)
	start.Stdin = req.Stdin != nil
	if err := send(&hangarcompute.MachineExecRequest{Message: &hangarcompute.MachineExecRequest_Start{Start: start}}); err != nil {
		return ExecExit{}, err
	}
	live := &liveness{}
	done := make(chan struct{})
	defer close(done)
	go live.keepAlive(conn, done)
	if req.Stdin != nil {
		go func() {
			buf := make([]byte, stdinChunk)
			for {
				n, err := req.Stdin.Read(buf)
				if n > 0 {
					if send(&hangarcompute.MachineExecRequest{Message: &hangarcompute.MachineExecRequest_Stdin{Stdin: buf[:n]}}) != nil {
						return
					}
				}
				if errors.Is(err, io.EOF) {
					_ = send(&hangarcompute.MachineExecRequest{Message: &hangarcompute.MachineExecRequest_StdinClose{StdinClose: &hangarcompute.MachineExecStdinClose{}}})
					return
				}
				if err != nil {
					// What feeds stdin failed: the exec cannot go on as asked.
					_ = conn.Close(websocket.StatusNormalClosure, "")
					return
				}
			}
		}()
	}
	stdout, stderr := orDiscard(req.Stdout), orDiscard(req.Stderr)
	var exit *hangarcompute.MachineExecExit
	for {
		var b []byte
		err := live.wait(func() (err error) {
			_, b, err = conn.Read(ws)
			return err
		})
		if err != nil {
			if ctx.Err() != nil {
				return ExecExit{}, ctx.Err()
			}
			if err := closeError(err); err != nil {
				return ExecExit{}, apiError("exec in "+req.Name, err)
			}
			if exit == nil {
				return ExecExit{}, fmt.Errorf("exec in %s: it ended without saying how its process did", req.Name)
			}
			return ExecExit{Code: int(exit.GetCode()), Signal: int(exit.GetSignal())}, nil
		}
		res := &hangarcompute.MachineExecResponse{}
		if err := proto.Unmarshal(b, res); err != nil {
			return ExecExit{}, fmt.Errorf("exec in %s: a message that is not one: %w", req.Name, err)
		}
		switch m := res.GetMessage().(type) {
		case *hangarcompute.MachineExecResponse_Stdout:
			_, err = stdout.Write(m.Stdout)
		case *hangarcompute.MachineExecResponse_Stderr:
			_, err = stderr.Write(m.Stderr)
		case *hangarcompute.MachineExecResponse_Exit:
			exit = m.Exit
		}
		if err != nil {
			// Whoever reads the output is gone: the exec is no use.
			return ExecExit{}, err
		}
	}
}

// errSilent ends a WebSocket on which hangar, awaited, said nothing.
var errSilent = connect.NewError(connect.CodeUnavailable, errors.New("hangar stopped answering on the WebSocket"))

// liveness tells whether hangar is still there on a WebSocket, by the rule
// of docs/decisions/traffic.md.
type liveness struct {
	waiting, heard, gone atomic.Bool
}

// wait runs read, which takes in something of what hangar sends.
func (l *liveness) wait(read func() error) error {
	l.waiting.Store(true)
	err := read()
	l.heard.Store(true)
	l.waiting.Store(false)
	if err != nil && l.gone.Load() {
		return errSilent
	}
	return err
}

// keepAlive sends hangar an empty message every keepAliveEvery until done,
// and closes conn once hangar is gone, which ends what reads or writes it.
func (l *liveness) keepAlive(conn *websocket.Conn, done <-chan struct{}) {
	// A write held up behind stdin or an upload makes those due meanwhile
	// one, and does not hold up the count.
	due := make(chan struct{}, 1)
	defer close(due)
	go func() {
		for range due {
			if conn.Write(context.Background(), websocket.MessageBinary, nil) != nil {
				_ = conn.CloseNow()
				return
			}
		}
	}()
	t := time.NewTicker(keepAliveEvery)
	defer t.Stop()
	for silent := 0; ; {
		select {
		case <-done:
			return
		case <-t.C:
		}
		if heard := l.heard.Swap(false); heard || !l.waiting.Load() {
			silent = 0
		} else if silent++; silent >= maxSilent {
			l.gone.Store(true)
			_ = conn.CloseNow()
			return
		}
		select {
		case due <- struct{}{}:
		default:
		}
	}
}

func orDiscard(w io.Writer) io.Writer {
	if w == nil {
		return io.Discard
	}
	return w
}

func (c *Connect) PortForward(ctx context.Context, plural, name string, port int32) (net.Conn, error) {
	u := c.capabilityURL(plural, name, "portforward", url.Values{"port": {strconv.Itoa(int(port))}})
	conn, err := c.dial(ctx, u, portForwardSubprotocol)
	if err != nil {
		return nil, apiError(fmt.Sprintf("port %d of %s", port, name), callCap(err))
	}
	conn.SetReadLimit(maxExecMessage)
	// The connection outlives the dial's ctx: it ends as it is closed.
	f := &forwardConn{Conn: websocket.NetConn(context.Background(), conn, websocket.MessageBinary), ws: conn, done: make(chan struct{})}
	go f.live.keepAlive(conn, f.done)
	return f, nil
}

// forwardConn is a port forward's WebSocket as a connection, whose read
// error says why hangar closed it. A WebSocket cannot half-close: its
// CloseWrite, which a relay calls once its client is done sending, is not
// there, and the relay closes it whole.
//
// It reads the WebSocket itself, as websocket.NetConn keeps to itself the
// empty messages that say hangar is there.
type forwardConn struct {
	net.Conn
	ws   *websocket.Conn
	live liveness
	done chan struct{}
	once sync.Once

	// msg is the rest of the message being read.
	msg io.Reader

	mu       sync.Mutex
	deadline *time.Timer
	expired  atomic.Bool
}

func (f *forwardConn) Close() error {
	f.once.Do(func() { close(f.done) })
	return f.Conn.Close()
}

func (f *forwardConn) Read(p []byte) (int, error) {
	for {
		var n int
		err := f.live.wait(func() (err error) {
			if f.msg == nil {
				var typ websocket.MessageType
				typ, f.msg, err = f.ws.Reader(context.Background())
				if err == nil && typ != websocket.MessageBinary {
					err = fmt.Errorf("hangar sent a %v on a port forward", typ)
				}
				return err
			}
			if n, err = f.msg.Read(p); errors.Is(err, io.EOF) {
				f.msg, err = nil, nil
			}
			return err
		})
		if err != nil {
			if f.expired.Load() {
				return n, os.ErrDeadlineExceeded
			}
			select {
			case <-f.done:
				// hangar echoes the close, which is not the end of what it had to send.
				return n, net.ErrClosed
			default:
			}
			if err = closeError(err); err == nil {
				err = io.EOF
			}
			return n, err
		}
		if n > 0 || len(p) == 0 {
			return n, nil
		}
	}
}

func (f *forwardConn) SetDeadline(t time.Time) error {
	return errors.Join(f.SetReadDeadline(t), f.SetWriteDeadline(t))
}

// SetReadDeadline closes the connection at t, reading or not: a WebSocket
// does not outlive a read cut short.
func (f *forwardConn) SetReadDeadline(t time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.deadline != nil {
		f.deadline.Stop()
		f.deadline = nil
	}
	if !t.IsZero() {
		f.deadline = time.AfterFunc(time.Until(t), func() {
			f.expired.Store(true)
			_ = f.ws.CloseNow()
		})
	}
	return nil
}
