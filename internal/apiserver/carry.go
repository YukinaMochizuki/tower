package apiserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/controller"
	"github.com/YukinaMochizuki/tower/internal/guest/guestbin"
	"github.com/YukinaMochizuki/tower/internal/provider"
)

// A carry (docs/decisions/traffic.md): each round runs tower-guest at both
// ends and joins them, the destination's manifest into the source and what
// the source sends into the destination, so tower holds none of it.

const (
	// carryRounds bounds the rounds of a carry: one sends, one finds the
	// two the same, and more are for a source something still writes in.
	carryRounds = 5
	// carryEvery is how often a carry says how far it is, which also keeps
	// a call that is reading both sides from looking dead.
	carryEvery = 2 * time.Second
	// carryBoostWait is how long a carry waits for what a boost's processes
	// changed to be written back to the box it takes from.
	carryBoostWait = 2 * time.Minute
	carryBoostPoll = time.Second
	// carryAnswerMax bounds what carry-apply answers and each line a
	// tower-guest says: both come out of a box, which is not trusted.
	carryAnswerMax = 1 << 20
)

func carryCommand(name string) []string {
	return []string{provider.GuestBinary, name, "--root", workspace, "--root", "/repos"}
}

func (h environmentService) CarryTrees(ctx context.Context, req *connect.Request[envv1alpha1.CarryTreesRequest], stream *connect.ServerStream[envv1alpha1.CarryTreesResponse]) error {
	m := req.Msg
	c, err := h.begin(ctx, m.GetFrom())
	if err != nil {
		return err
	}
	if err := checkEnvironment(m.GetTo()); err != nil {
		return err
	}
	if m.GetFrom().GetBox() == "" || m.GetTo().GetBox() == "" {
		return invalid("trees are carried from a box to a box")
	}
	if m.GetFrom().GetProject() == m.GetTo().GetProject() && m.GetFrom().GetBox() == m.GetTo().GetBox() {
		return invalid("a box's trees are not carried to itself")
	}
	h.held(ctx)
	from, err := h.open(ctx, m.GetFrom())
	if err != nil {
		return err
	}
	defer from.release()
	to, err := h.open(ctx, m.GetTo())
	if err != nil {
		return err
	}
	defer to.release()
	if from.key.Project != to.key.Project || from.workstream != to.workstream {
		return invalid("trees are carried between two boxes of one workstream; %s and %s are not", from, to)
	}
	for _, e := range []*environment{from, to} {
		if s := e.box.GetSpec(); len(s.GetPrivilegedSecrets()) > 0 || len(s.GetSecretFiles()) > 0 {
			return failedPrecondition("%s is given secrets, which its files may hold: they are not carried", e)
		}
	}

	start := h.s.clock.Now()
	p := &carryProgress{}
	stop, stopped := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		defer close(stopped)
		t := time.NewTicker(carryEvery)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				if stream.Send(&envv1alpha1.CarryTreesResponse{Response: &envv1alpha1.CarryTreesResponse_Progress{Progress: p.now()}}) != nil {
					cancel()
					return
				}
			}
		}
	}()
	err = h.s.carryTrees(ctx, from, to, p)
	close(stop)
	<-stopped
	done := p.done()
	h.s.log.Info("carried trees", "caller", c.String(), "from", from.String(), "to", to.String(),
		"rounds", done.GetRounds(), "files", done.GetFiles(), "bytes", done.GetBytes(), "took", h.s.clock.Since(start), "failed", err != nil)
	if err != nil {
		return err
	}
	return stream.Send(&envv1alpha1.CarryTreesResponse{Response: &envv1alpha1.CarryTreesResponse_Done{Done: done}})
}

// boostWrittenBack waits until no process of the box's boost has changes
// still to write into the box, which would come after its files were taken.
func (s *Server) boostWrittenBack(ctx context.Context, e *environment) error {
	key := controller.Key{Project: e.key.Project, Name: e.key.Name}
	until := s.clock.Now().Add(carryBoostWait)
	for {
		_, in, err := s.runningBoost(ctx, key)
		if err != nil || in == nil {
			return err
		}
		n, err := s.unsettled(ctx, key, in)
		if err != nil || n == 0 {
			return err
		}
		if !s.clock.Now().Before(until) {
			return failedPrecondition("%s has %d boosted processes that run still, or whose changes are not written back to it yet", e, n)
		}
		select {
		case <-ctx.Done():
			return providerError(e, ctx.Err())
		case <-s.clock.After(carryBoostPoll):
		}
	}
}

// carryTrees does rounds until one changes nothing, one carry into a box at
// a time.
func (s *Server) carryTrees(ctx context.Context, from, to *environment, p *carryProgress) error {
	defer s.carrying.lock(to.key.Project + "/" + to.key.Name)()
	if err := s.boostWrittenBack(ctx, from); err != nil {
		return err
	}
	var applied guestbin.CarryApplied
	for range carryRounds {
		p.next()
		var err error
		if applied, err = carryRound(ctx, from, to, p); err != nil {
			return err
		}
		if applied.Changed == 0 {
			return nil
		}
	}
	return failedPrecondition("%s still changes: after %d rounds %d paths differed, such as %s", from, carryRounds, applied.Changed, strings.Join(applied.Paths, ", "))
}

// carryRound is one round. Its error is that of the end that failed first:
// the others fail for want of it.
func carryRound(ctx context.Context, from, to *environment, p *carryProgress) (guestbin.CarryApplied, error) {
	parent := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	manifestOut, manifestIn := io.Pipe()
	filesOut, filesIn := io.Pipe()
	var (
		wg    sync.WaitGroup
		once  sync.Once
		first error
		out   carryAnswer
	)
	run := func(e *environment, command string, stdin *io.PipeReader, stdout io.Writer, stderr *carryStderr) {
		wg.Go(func() {
			r := provider.ExecRequest{Instance: e.ref, Command: carryCommand(command), Dir: "/", Stdout: stdout, Stderr: stderr}
			if stdin != nil {
				r.Stdin = stdin
			}
			code, err := e.p.Exec(ctx, r)
			switch {
			case err != nil:
				err = providerError(e, fmt.Errorf("%s: %w", command, err))
			case code != 0:
				msg := stderr.message(command, code)
				if strings.HasPrefix(msg, fmt.Sprintf("no command %q", command)) {
					err = connect.NewError(connect.CodeUnimplemented,
						fmt.Errorf("%s runs a tower-guest older than carrying trees: stop it and start it again, and it runs its target's current one", e))
				} else {
					err = failedPrecondition("%s: %s", e, msg)
				}
			}
			if err != nil {
				once.Do(func() { first = err })
				cancel()
			}
			// Whoever still writes to or reads from this end is let go.
			if stdin != nil {
				_ = stdin.CloseWithError(errCarryStopped)
			}
			if w, ok := stdout.(*io.PipeWriter); ok {
				_ = w.CloseWithError(err)
			}
		})
	}
	run(to, "carry-manifest", nil, manifestIn, &carryStderr{})
	run(from, "carry-send", manifestOut, filesIn, &carryStderr{p: p})
	run(to, "carry-apply", filesOut, &out, &carryStderr{})
	wg.Wait()
	var applied guestbin.CarryApplied
	switch {
	case parent.Err() != nil:
		return applied, providerError(from, parent.Err())
	case first != nil:
		return applied, first
	}
	if err := json.Unmarshal(out.b, &applied); err != nil {
		return applied, fmt.Errorf("carry-apply's answer: %w", err)
	}
	return applied, nil
}

var errCarryStopped = errors.New("the other end of the carry stopped")

// carryAnswer keeps what a tower-guest answers, up to carryAnswerMax.
type carryAnswer struct{ b []byte }

func (a *carryAnswer) Write(p []byte) (int, error) {
	if len(a.b)+len(p) > carryAnswerMax {
		return 0, errors.New("it answered more than a carry does")
	}
	a.b = append(a.b, p...)
	return len(p), nil
}

// carryStderrMax bounds what is kept of a tower-guest's words.
const carryStderrMax = 8 << 10

// carryStderr reads a tower-guest's stderr: its reports into p, the rest
// kept as why it failed.
type carryStderr struct {
	p    *carryProgress
	line []byte
	said []byte
}

func (s *carryStderr) Write(b []byte) (int, error) {
	n := len(b)
	for len(b) > 0 {
		line, rest, whole := bytes.Cut(b, []byte("\n"))
		s.line = append(s.line, line[:min(len(line), carryAnswerMax-len(s.line))]...)
		if !whole {
			break
		}
		s.take()
		b = rest
	}
	return n, nil
}

func (s *carryStderr) take() {
	var r guestbin.CarryReport
	if s.p != nil && json.Unmarshal(s.line, &r) == nil {
		s.p.take(r)
	} else if len(s.said) < carryStderrMax {
		s.said = append(append(s.said, s.line[:min(len(s.line), carryStderrMax)]...), '\n')
	}
	s.line = s.line[:0]
}

func (s *carryStderr) message(command string, code int) string {
	s.take()
	if msg := strings.TrimSpace(strings.TrimPrefix(string(s.said), "tower-guest: ")); msg != "" {
		return msg
	}
	return fmt.Sprintf("%s exited %d", command, code)
}

// carryProgress is how far a carry is.
type carryProgress struct {
	mu           sync.Mutex
	round        int32
	plan         guestbin.CarryPlan
	sent         guestbin.CarrySent
	files, bytes int64 // of the rounds before
	skipped      []string
}

// next starts a round: the one before sent all of its plan.
func (p *carryProgress) next() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.round++
	p.files, p.bytes = p.files+p.plan.Files, p.bytes+p.plan.Bytes
	p.plan, p.sent = guestbin.CarryPlan{}, guestbin.CarrySent{}
}

func (p *carryProgress) take(r guestbin.CarryReport) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if r.Plan != nil {
		p.plan, p.skipped = *r.Plan, r.Plan.Skipped
	}
	if r.Sent != nil {
		p.sent = *r.Sent
	}
}

func (p *carryProgress) now() *envv1alpha1.CarryProgress {
	p.mu.Lock()
	defer p.mu.Unlock()
	return &envv1alpha1.CarryProgress{Round: p.round, Files: p.sent.Files, Bytes: p.sent.Bytes, TotalFiles: p.plan.Files, TotalBytes: p.plan.Bytes}
}

func (p *carryProgress) done() *envv1alpha1.CarryDone {
	p.mu.Lock()
	defer p.mu.Unlock()
	return &envv1alpha1.CarryDone{Rounds: p.round, Files: p.files + p.plan.Files, Bytes: p.bytes + p.plan.Bytes, Skipped: p.skipped}
}
