package hostd

import (
	"context"
	"errors"
	"fmt"
	"io/fs"

	"connectrpc.com/connect"

	hostdv1 "github.com/YukinaMochizuki/tower/gen/go/tower/hostd/v1"
	"github.com/YukinaMochizuki/tower/internal/copyscan"
	"github.com/YukinaMochizuki/tower/internal/provider"
)

// A scanned copy's patterns cross one to a message, each a secret held
// for the call alone; one too large for a message is not sent, and the
// copy is streamed through tower instead (provider.ErrUnsupported).
const maxPatternMessage = MaxMessage - 4<<10

var _ provider.ScanCopier = (*Client)(nil)

// ScanCopy asks the host to stream the copy on the target. A host older
// than ScanCopy, or one whose provider has none, is ErrUnsupported.
func (c *Client) ScanCopy(ctx context.Context, req provider.ScanCopyRequest) (copyscan.Result, error) {
	for _, p := range req.Patterns {
		if len(p.Bytes)+len(p.Name)+len(p.Form) > maxPatternMessage {
			return copyscan.Result{}, fmt.Errorf("target %s: a pattern too large to send: %w", c.Target, provider.ErrUnsupported)
		}
	}
	k, err := c.begin(ctx, req.From)
	if err != nil {
		return copyscan.Result{}, err
	}
	defer k.release()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream := k.host.ScanCopy(ctx)
	start := &hostdv1.ScanCopyStart{
		From: instance(req.From), Command: req.Command, Dir: req.Dir, To: instance(req.To),
		Part: req.Part, Mode: uint32(req.Mode.Perm()), Base: req.Base, MaxBytes: req.MaxBytes,
	}
	// A send the host refused is told by its answer.
	if stream.Send(&hostdv1.ScanCopyRequest{Request: &hostdv1.ScanCopyRequest_Start{Start: start}}) == nil {
		for _, p := range req.Patterns {
			pattern := &hostdv1.ScanPattern{Name: p.Name, Form: p.Form, Value: p.Bytes, Strong: p.Strong}
			if stream.Send(&hostdv1.ScanCopyRequest{Request: &hostdv1.ScanCopyRequest_Pattern{Pattern: pattern}}) != nil {
				break
			}
		}
	}
	res, err := stream.CloseAndReceive()
	if err != nil {
		if connect.CodeOf(err) == connect.CodeUnimplemented && !k.tunnel.Closed() && ctx.Err() == nil {
			return copyscan.Result{}, fmt.Errorf("target %s: hostd scans no copy: %w", c.Target, provider.ErrUnsupported)
		}
		return copyscan.Result{}, k.failed(ctx, err)
	}
	return resultFrom(res.Msg), nil
}

func (s service) ScanCopy(ctx context.Context, stream *connect.ClientStream[hostdv1.ScanCopyRequest]) (*connect.Response[hostdv1.ScanCopyResponse], error) {
	sc, ok := s.p.(provider.ScanCopier)
	if !ok {
		return nil, toConnect(fmt.Errorf("the host's provider scans no copy: %w", provider.ErrUnsupported))
	}
	var start *hostdv1.ScanCopyStart
	if stream.Receive() {
		start = stream.Msg().GetStart()
	} else if err := stream.Err(); err != nil {
		return nil, err
	}
	if start == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("a scanned copy's first request says what it copies"))
	}
	var patterns []copyscan.Pattern
	for stream.Receive() {
		p := stream.Msg().GetPattern()
		// Never the pattern itself in the error: it is a secret.
		if p == nil || len(p.GetValue()) < copyscan.MinScannableSecret {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("a scanned copy's later requests carry its patterns, each at least 8 bytes"))
		}
		patterns = append(patterns, copyscan.Pattern{Name: p.GetName(), Form: p.GetForm(), Bytes: p.GetValue(), Strong: p.GetStrong()})
	}
	if err := stream.Err(); err != nil {
		return nil, err
	}
	res, err := sc.ScanCopy(ctx, provider.ScanCopyRequest{
		From: instanceOf(start.GetFrom()), Command: start.GetCommand(), Dir: start.GetDir(), To: instanceOf(start.GetTo()),
		Part: start.GetPart(), Mode: fs.FileMode(start.GetMode()).Perm(), Base: start.GetBase(), Patterns: patterns, MaxBytes: start.GetMaxBytes(),
	})
	if err != nil {
		return nil, toConnect(err)
	}
	return connect.NewResponse(responseOf(res)), nil
}

// responseOf is a scanned stream's result as the host answers it.
func responseOf(r copyscan.Result) *hostdv1.ScanCopyResponse {
	m := &hostdv1.ScanCopyResponse{
		ScannedBytes: r.Bytes, TarRefused: r.TarRefused, NotATar: r.NotATar,
		SourceError: errorOf(r.SourceErr), ExitCode: int32(r.ExitCode), NoSuchFile: r.NoSuchFile,
	}
	if errors.Is(r.WriteErr, copyscan.ErrStopped) {
		m.WriteStopped = true
	} else {
		m.WriteError = errorOf(r.WriteErr)
	}
	if f := r.Refusal; f != nil {
		m.Refusal = &hostdv1.ScanRefusal{Kind: refusalKinds[f.Kind], Name: f.Name, Form: f.Form, MaxBytes: f.MaxBytes}
	}
	return m
}

// resultFrom is the result a host's answer says.
func resultFrom(m *hostdv1.ScanCopyResponse) copyscan.Result {
	r := copyscan.Result{
		Bytes: m.GetScannedBytes(), TarRefused: m.GetTarRefused(), NotATar: m.GetNotATar(),
		SourceErr: errorFrom(m.GetSourceError()), ExitCode: int(m.GetExitCode()), NoSuchFile: m.GetNoSuchFile(),
		WriteErr: errorFrom(m.GetWriteError()),
	}
	if m.GetWriteStopped() {
		r.WriteErr = copyscan.ErrStopped
	}
	if f := m.GetRefusal(); f != nil {
		r.Refusal = &copyscan.Refusal{Kind: copyscan.TooLarge, Name: f.GetName(), Form: f.GetForm(), MaxBytes: f.GetMaxBytes()}
		for k, v := range refusalKinds {
			if v == f.GetKind() {
				r.Refusal.Kind = k
			}
		}
	}
	return r
}

var refusalKinds = map[copyscan.RefusalKind]hostdv1.ScanRefusalKind{
	copyscan.SecretFound: hostdv1.ScanRefusalKind_SCAN_REFUSAL_KIND_SECRET_FOUND,
	copyscan.Suspect:     hostdv1.ScanRefusalKind_SCAN_REFUSAL_KIND_SUSPECT,
	copyscan.TooLarge:    hostdv1.ScanRefusalKind_SCAN_REFUSAL_KIND_TOO_LARGE,
}
