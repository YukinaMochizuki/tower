// Package slowcall logs the calls that should be quick and are not. It does
// not bound them: how long a call may take is its caller's to say.
package slowcall

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/jonboulle/clockwork"
)

// After is how long a call runs before it is logged as slow.
const After = 10 * time.Second

// Call is a call being watched. A nil one logs nothing.
type Call struct {
	ctx     context.Context
	clock   clockwork.Clock
	log     *slog.Logger
	started time.Time
	timer   clockwork.Timer

	mu    sync.Mutex
	attrs []any
	stage string
	slow  bool
	ended bool
}

// Watch logs a call that is still running at After, then and at its End, and
// one whose ctx is done by its End. attrs are logged as they are, so they
// must hold no secret.
func Watch(ctx context.Context, clock clockwork.Clock, log *slog.Logger, attrs ...any) *Call {
	c := &Call{ctx: ctx, clock: clock, log: log, started: clock.Now(), attrs: attrs}
	c.timer = clock.AfterFunc(After, c.late)
	return c
}

// Stage says what the call does next, and attrs it learned on the way.
func (c *Call) Stage(stage string, attrs ...any) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stage, c.attrs = stage, append(c.attrs, attrs...)
}

// End ends the watch of a call that returns err.
func (c *Call) End(err error) {
	if c == nil {
		return
	}
	c.timer.Stop()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ended = true
	switch {
	case c.slow:
		c.say("a slow call ended", "error", err)
	case c.ctx.Err() != nil:
		c.say("a call was cancelled", "error", err)
	}
}

func (c *Call) late() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return
	}
	c.slow = true
	c.say("a slow call is still running")
}

// say logs the call as it stands. The caller holds mu.
func (c *Call) say(msg string, more ...any) {
	attrs := append([]any{}, c.attrs...)
	attrs = append(attrs, "stage", c.stage, "took", c.clock.Since(c.started).Round(time.Millisecond).String())
	c.log.Info(msg, append(attrs, more...)...)
}
