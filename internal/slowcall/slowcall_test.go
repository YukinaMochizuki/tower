package slowcall_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jonboulle/clockwork"

	"github.com/YukinaMochizuki/tower/internal/slowcall"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

func newLog() (*testutil.SyncBuffer, *slog.Logger) {
	var b testutil.SyncBuffer
	return &b, slog.New(slog.NewTextHandler(&b, nil))
}

// TestASlowCallIsLoggedWhileItRuns: a call is logged once it has run for
// After, saying the stage it is at, and again with its error once it ends.
func TestASlowCallIsLoggedWhileItRuns(t *testing.T) {
	synctest.Test(t, slowCallIsLogged)
}

func slowCallIsLogged(t *testing.T) {
	logs, log := newLog()
	clock := clockwork.NewFakeClock()
	c := slowcall.Watch(t.Context(), clock, log, "call", "ListProcesses")
	c.Stage("opening")
	c.Stage("asking", "instance", "i1")
	clock.Advance(slowcall.After - time.Second)
	synctest.Wait() // the clock calls back in a goroutine of its own
	if got := logs.String(); got != "" {
		t.Fatalf("logged before After: %s", got)
	}
	clock.Advance(time.Second)
	synctest.Wait()
	if got := logs.String(); !strings.Contains(got, `msg="a slow call is still running" call=ListProcesses instance=i1 stage=asking took=10s`) {
		t.Fatalf("not logged as it runs: %q", got)
	}
	clock.Advance(time.Minute)
	c.End(errors.New("gone"))
	got := logs.String()
	if !strings.Contains(got, `msg="a slow call ended" call=ListProcesses instance=i1 stage=asking took=1m10s error=gone`) {
		t.Errorf("its end is not logged: %s", got)
	}
	if n := strings.Count(got, "\n"); n != 2 {
		t.Errorf("%d lines, want 2: %s", n, got)
	}
}

// TestACancelledCallIsLogged: a call whose context is done is logged at its
// end, however short it was.
func TestACancelledCallIsLogged(t *testing.T) {
	logs, log := newLog()
	clock := clockwork.NewFakeClock()
	ctx, cancel := context.WithCancel(t.Context())
	c := slowcall.Watch(ctx, clock, log)
	clock.Advance(2 * time.Second)
	cancel()
	c.End(ctx.Err())
	if got := logs.String(); !strings.Contains(got, "a call was cancelled") || !strings.Contains(got, "took=2s") {
		t.Errorf("the log: %q", got)
	}
}

// TestAQuickCallIsNotLogged: neither a call that ends before After, failed
// or not, nor one that is not watched leaves a line, then or later.
func TestAQuickCallIsNotLogged(t *testing.T) {
	synctest.Test(t, quickCallIsNotLogged)
}

func quickCallIsNotLogged(t *testing.T) {
	logs, log := newLog()
	clock := clockwork.NewFakeClock()
	slowcall.Watch(t.Context(), clock, log).End(errors.New("not there"))
	var none *slowcall.Call
	none.Stage("asking")
	none.End(nil)
	clock.Advance(time.Hour)
	synctest.Wait() // the clock calls back in a goroutine of its own
	if got := logs.String(); got != "" {
		t.Errorf("the log: %s", got)
	}
}
