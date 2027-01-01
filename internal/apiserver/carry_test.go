package apiserver_test

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	iamv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/iam/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	"github.com/YukinaMochizuki/tower/internal/auth"
	"github.com/YukinaMochizuki/tower/internal/guest/guestbin"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/provider/fake"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// carryWorld is box dev on t1 and, its workstream moved, box dev-m1 on t2
// answering to the same name, each with a real /workspace.
type carryWorld struct {
	*world
	from, to provider.Instance
}

func newCarryWorld(t *testing.T, opts ...worldOption) *carryWorld {
	t.Helper()
	w := newWorld(t, append(opts, worldOption{second: true})...)
	files := map[string]string{"a.txt": "a\n", ".gitignore": "*.log\n"}
	w.fake.RealWorkspaces(t.TempDir(), guestbin.Boost)
	w.fake.RealCarries(guestbin.Carry)
	w.fake.SetRemote("https://git.example.com/api.git", "main", files, "c1")
	w.fake2.RealWorkspaces(t.TempDir(), guestbin.Boost)
	w.fake2.RealCarries(guestbin.Carry)
	w.fake2.SetRemote("https://git.example.com/api.git", "main", files, "c1")
	w.mustApply(registry.Placement, spread(nil, "t2"))
	w.readyBox("dev")
	w.mustApply(registry.Placement, spread(map[string]string{"ws1": "t2"}, "t2"))
	w.readyBox("dev-m1", named("dev"))
	return &carryWorld{w, provider.Instance{Project: "web", Name: "box-dev"}, provider.Instance{Project: "web", Name: "box-dev-m1"}}
}

func (w *carryWorld) put(p, text string) {
	w.t.Helper()
	f := w.fake.WorkspaceDir(w.from, p)
	if err := os.MkdirAll(filepath.Dir(f), 0o755); err != nil {
		w.t.Fatal(err)
	}
	if err := os.WriteFile(f, []byte(text), 0o644); err != nil {
		w.t.Fatal(err)
	}
}

// there is what the destination holds at p.
func (w *carryWorld) there(p string) string {
	b, err := os.ReadFile(w.fake2.WorkspaceDir(w.to, p))
	if err != nil {
		return "<" + err.Error() + ">"
	}
	return string(b)
}

func (w *carryWorld) carry(from, to *envv1alpha1.Environment) (*envv1alpha1.CarryDone, error) {
	w.t.Helper()
	s, err := w.as(workstream).envs.CarryTrees(w.t.Context(), connect.NewRequest(&envv1alpha1.CarryTreesRequest{From: from, To: to}))
	if err != nil {
		return nil, err
	}
	defer func() { _ = s.Close() }()
	var done *envv1alpha1.CarryDone
	for s.Receive() {
		if d := s.Msg().GetDone(); d != nil {
			done = d
		}
	}
	return done, s.Err()
}

// TestTreesAreCarriedAcrossTargets: a box's files, ignored and uncommitted
// ones and those of /repos too, become the box's on the other target, and
// the answer comes only of a round that found nothing left to send.
func TestTreesAreCarriedAcrossTargets(t *testing.T) {
	t.Parallel()
	w := newCarryWorld(t)
	w.put("/workspace/a.txt", "changed\n")
	w.put("/workspace/build.log", "ignored\n")
	w.put("/repos/lib/x", "lib\n")
	done, err := w.carry(boxEnv("dev"), boxEnv("dev-m1"))
	if err != nil {
		t.Fatal(err)
	}
	if done.GetRounds() != 2 || done.GetFiles() < 3 || done.GetBytes() == 0 {
		t.Errorf("the carry says %v, want 2 rounds and at least the 3 files", done)
	}
	for p, want := range map[string]string{"/workspace/a.txt": "changed\n", "/workspace/build.log": "ignored\n", "/repos/lib/x": "lib\n"} {
		if got := w.there(p); got != want {
			t.Errorf("%s holds %q there, want %q", p, got, want)
		}
	}
	// Carried again with nothing written since, it says so by its one round.
	if done, err = w.carry(boxEnv("dev"), boxEnv("dev-m1")); err != nil || done.GetRounds() != 1 || done.GetFiles() != 0 {
		t.Errorf("a carry of what is there already: %v, %v; want 1 round and no file", done, err)
	}
}

// oneByOne is a provider whose carry-send says it has begun and goes on
// until let go.
type oneByOne struct {
	provider.Provider
	begun, release chan struct{}
}

func (p oneByOne) Exec(ctx context.Context, r provider.ExecRequest) (int, error) {
	if slices.Contains(r.Command, "carry-send") {
		p.begun <- struct{}{}
		<-p.release
	}
	return p.Provider.Exec(ctx, r)
}

// TestCarriesIntoABoxTakeTurns: two at once would each undo the other's.
func TestCarriesIntoABoxTakeTurns(t *testing.T) {
	t.Parallel()
	begun, release := make(chan struct{}, 8), make(chan struct{})
	w := newCarryWorld(t, worldOption{wrap: func(f *fake.Fake) provider.Provider { return oneByOne{f, begun, release} }})
	letGo := sync.OnceFunc(func() { close(release) })
	t.Cleanup(letGo) // before the server waits for its carries
	ended := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := w.carry(boxEnv("dev"), boxEnv("dev-m1"))
			ended <- err
		}()
	}
	<-begun
	testutil.Eventually(t, "the second carry waiting for its turn", func() (bool, string) {
		select {
		case <-begun:
			t.Fatal("a second carry into the box began while one was under way")
		default:
		}
		n := w.srv.CarriesInto("web", "dev-m1")
		return n == 2, fmt.Sprint(n, " carries into the box")
	})
	letGo()
	for range 2 {
		if err := <-ended; err != nil {
			t.Error(err)
		}
	}
}

// TestACarryIsRefused: between workstreams, of a machine, to itself, or
// with a box that is given secrets on either side.
func TestACarryIsRefused(t *testing.T) {
	t.Parallel()
	w := newCarryWorld(t)
	w.readyBox("other", inWorkstream("ws2"))
	w.mustApply(registry.Secret, secret("web", "aws", map[string]string{"token": "a-long-secret-value"}))
	w.readyBox("priv", func(b *envv1alpha1.Box) {
		b.Spec.PrivilegedSecrets = []*envv1alpha1.SecretRef{{Secret: "aws", Key: "token", As: "TOKEN"}}
	})
	for _, c := range []struct {
		name     string
		from, to *envv1alpha1.Environment
		want     connect.Code
	}{
		{"to another workstream", boxEnv("dev"), boxEnv("other"), connect.CodeInvalidArgument},
		{"to itself", boxEnv("dev"), boxEnv("dev"), connect.CodeInvalidArgument},
		{"to a machine", boxEnv("dev"), &envv1alpha1.Environment{Project: "web", Kind: &envv1alpha1.Environment_Machine{Machine: "m"}}, connect.CodeInvalidArgument},
		{"from a privileged box", boxEnv("priv"), boxEnv("dev-m1"), connect.CodeFailedPrecondition},
		{"to a privileged box", boxEnv("dev"), boxEnv("priv"), connect.CodeFailedPrecondition},
		{"to a box that is not there", boxEnv("dev"), boxEnv("gone"), connect.CodeNotFound},
	} {
		if _, err := w.carry(c.from, c.to); connect.CodeOf(err) != c.want {
			t.Errorf("a carry %s: %v, want %v", c.name, err, c.want)
		}
	}
}

// TestACarrySaysWhichEndFailed: what fails first is what the caller is
// told, not that the other end was cut off for it; and a target whose
// tower-guest is too old is said so.
func TestACarrySaysWhichEndFailed(t *testing.T) {
	t.Parallel()
	w := newCarryWorld(t)
	fail := func(command string, code int, says string) func(provider.ExecRequest) (int, bool) {
		return func(r provider.ExecRequest) (int, bool) {
			if !slices.Contains(r.Command, command) {
				return 0, false
			}
			_, _ = io.WriteString(r.Stderr, says+"\n")
			return code, true
		}
	}
	w.fake2.OnExec(fail("carry-apply", 1, "tower-guest: no space left on device"))
	if _, err := w.carry(boxEnv("dev"), boxEnv("dev-m1")); connect.CodeOf(err) != connect.CodeFailedPrecondition ||
		!strings.Contains(err.Error(), `"dev-m1"`) || !strings.Contains(err.Error(), "no space left") {
		t.Errorf("a destination that is full: %v, want it named, and why", err)
	}
	// A Go program that panics exits 2 too.
	w.fake2.OnExec(fail("carry-manifest", 2, "panic: out of range"))
	if _, err := w.carry(boxEnv("dev"), boxEnv("dev-m1")); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "out of range") {
		t.Errorf("a tower-guest that panics: %v, want its words", err)
	}
	w.fake2.OnExec(nil)
	w.fake.OnExec(fail("carry-send", 2, `tower-guest: no command "carry-send"`))
	if _, err := w.carry(boxEnv("dev"), boxEnv("dev-m1")); connect.CodeOf(err) != connect.CodeUnimplemented || !strings.Contains(err.Error(), `"dev" in`) || !strings.Contains(err.Error(), "older") {
		t.Errorf("a source whose tower-guest knows no carry: %v, want it said to be older", err)
	}
}

// heldSend is a provider whose carry-send says it has begun and goes on
// until its call ends.
type heldSend struct {
	provider.Provider
	begun chan struct{}
}

func (p heldSend) Exec(ctx context.Context, r provider.ExecRequest) (int, error) {
	if !slices.Contains(r.Command, "carry-send") {
		return p.Provider.Exec(ctx, r)
	}
	close(p.begun)
	<-ctx.Done()
	return 0, ctx.Err()
}

// TestACarryEndsWithItsCaller: a carry under way ends at the recheck after
// its caller's token is deleted.
func TestACarryEndsWithItsCaller(t *testing.T) {
	t.Parallel()
	begun := make(chan struct{})
	w := newCarryWorld(t, worldOption{wrap: func(f *fake.Fake) provider.Provider { return heldSend{f, begun} }})
	ended := make(chan error, 1)
	go func() {
		_, err := w.carry(boxEnv("dev"), boxEnv("dev-m1"))
		ended <- err
	}()
	<-begun
	must[iamv1alpha1.DeleteServiceTokenResponse](t)(w.as(admin).tokens.DeleteServiceToken(t.Context(), deleteToken(workstream)))
	w.clock.Advance(auth.RecheckInterval)
	endsWith(t, ended, connect.CodePermissionDenied, "a carry whose caller's token was deleted")
}

// TestACarryWaitsForABoostsChanges: what a boosted process changed is
// written back to the box before its files are taken, not after.
func TestACarryWaitsForABoostsChanges(t *testing.T) {
	t.Parallel()
	w := newSyncWorld(t)
	w.fake.RealCarries(guestbin.Carry)
	w.readyBox("other")
	w.srv.SetNoSettleJob()
	var deferring atomic.Bool
	deferring.Store(true)
	w.srv.SetDeferWriteBack(func(string) bool { return deferring.Load() })
	w.startBoosted(boostOn("dev", "sh", "-c", "echo late > late.out"))

	c := &carryWorld{world: w.world}
	ended := make(chan error, 1)
	go func() {
		_, err := c.carry(boxEnv("dev"), boxEnv("other"))
		ended <- err
	}()
	// A second of the server's clock each time it is looked at.
	polls := 0
	testutil.Eventually(t, "the carry ending", func() bool {
		select {
		case err := <-ended:
			if err != nil {
				t.Error(err)
			}
			return true
		default:
			if polls++; polls == 5 {
				deferring.Store(false)
				w.listed("dev") // which settles it
			}
			w.clock.Advance(time.Second)
			return false
		}
	})
	if got := w.read(provider.Instance{Project: "web", Name: "box-other"}, "late.out"); got != "late\n" {
		t.Errorf("late.out holds %q there, want what the boosted process wrote", got)
	}
}

// TestACarryOfABoxStillWrittenFails: a source something changes in every
// round is never said to be carried; the error names what changes.
func TestACarryOfABoxStillWrittenFails(t *testing.T) {
	t.Parallel()
	w := newCarryWorld(t)
	n := 0
	w.fake.OnExec(func(r provider.ExecRequest) (int, bool) {
		if slices.Contains(r.Command, "carry-send") {
			n++
			w.put("/workspace/server.log", strings.Repeat("x", n))
		}
		return 0, false
	})
	_, err := w.carry(boxEnv("dev"), boxEnv("dev-m1"))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "server.log") {
		t.Errorf("a box written in all along: %v, want it refused naming server.log", err)
	}
}
