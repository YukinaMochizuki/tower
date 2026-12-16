package apiserver_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	"github.com/YukinaMochizuki/tower/internal/copyscan"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/provider/fake"
	hostdprovider "github.com/YukinaMochizuki/tower/internal/provider/hostd"
	"github.com/YukinaMochizuki/tower/internal/testutil"
	"github.com/YukinaMochizuki/tower/internal/tunnel"
)

// onTarget is the fake as a provider that streams a scanned copy on the
// target, as hostd does: it counts the scanned copies it streamed, and the
// tars and part writes tower asked of it itself.
type onTarget struct {
	*fake.Fake
	// unsupported answers ScanCopy as a hostd older than it does.
	unsupported bool
	// sc, if set, streams the copy: hostd's client, over a tunnel.
	sc provider.ScanCopier

	mu                  sync.Mutex
	scans, tars, writes int
	patterns            int
}

var _ provider.ScanCopier = (*onTarget)(nil)

func (o *onTarget) ScanCopy(ctx context.Context, req provider.ScanCopyRequest) (copyscan.Result, error) {
	o.mu.Lock()
	o.scans++
	o.patterns = len(req.Patterns)
	o.mu.Unlock()
	if o.unsupported {
		return copyscan.Result{}, fmt.Errorf("hostd scans no copy: %w", provider.ErrUnsupported)
	}
	if o.sc != nil {
		return o.sc.ScanCopy(ctx, req)
	}
	// The fake's own, not the counting ones: what the host does.
	return provider.StreamScanCopy(ctx, o.Fake, req), nil
}

// scanFake is the fake as hostd serves it: it streams a scanned copy over
// its own Exec and WriteFile, as hostd's Host does over its guests.
type scanFake struct{ *fake.Fake }

func (s scanFake) ScanCopy(ctx context.Context, req provider.ScanCopyRequest) (copyscan.Result, error) {
	return provider.StreamScanCopy(ctx, s.Fake, req), nil
}

// hostdScanCopier is tower's client of a hostd target t1 whose host
// serves HostService over f with ScanCopy, through a real tunnel: the
// scanned copy's request, its patterns and its answer cross the wire as
// they do to a host.
func hostdScanCopier(t *testing.T, f *fake.Fake) *hostdprovider.Client {
	t.Helper()
	const target = "t1"
	hub := &tunnel.Hub{Liveness: tunnel.Liveness{Idle: time.Second, Timeout: time.Second}}
	mux := http.NewServeMux()
	mux.HandleFunc(tunnel.Path, func(w http.ResponseWriter, r *http.Request) { hub.Accept(w, r, target) })
	srv := httptest.NewServer(mux)
	host := http.NewServeMux()
	host.Handle(hostdprovider.NewHandler(scanFake{f}))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		(&tunnel.Agent{
			Dial: func(ctx context.Context) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "tcp", srv.Listener.Addr().String())
			},
			Handler: host, Liveness: hub.Liveness, MinBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
		}).Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		srv.Close()
		hub.Close()
	})
	testutil.Eventually(t, "the host's tunnel open", func() bool {
		_, err := hub.Node(target)
		return err == nil
	})
	return &hostdprovider.Client{Target: target, Tunnels: hub}
}

// onHostd has t1's scanned copies streamed by the fake as hostd serves
// it, through the tunnel, and fails the test if tower ran a source's tar
// or wrote a part itself.
func onHostd(t *testing.T) worldOption {
	return worldOption{wrap: func(f *fake.Fake) provider.Provider {
		p := &onTarget{Fake: f, sc: hostdScanCopier(t, f)}
		t.Cleanup(func() {
			if _, tars, writes := p.counts(); tars != 0 || writes != 0 {
				t.Errorf("tower ran %d tars and wrote %d parts itself; want hostd to", tars, writes)
			}
		})
		return p
	}}
}

// bothStreams runs a test of scanned copies twice: with tower streaming
// them, as from a provider without ScanCopier, and with hostd streaming
// them on the target, over HostService.ScanCopy.
func bothStreams(t *testing.T, test func(t *testing.T, o worldOption)) {
	t.Parallel()
	t.Run("through tower", func(t *testing.T) { test(t, worldOption{}) })
	t.Run("on the target", func(t *testing.T) { test(t, onHostd(t)) })
}

func (o *onTarget) Exec(ctx context.Context, req provider.ExecRequest) (int, error) {
	if slices.Contains(req.Command, "tar") && slices.Contains(req.Command, "-cf") {
		o.mu.Lock()
		o.tars++
		o.mu.Unlock()
	}
	return o.Fake.Exec(ctx, req)
}

func (o *onTarget) WriteFile(ctx context.Context, in provider.Instance, path string, mode fs.FileMode, offset int64, r io.Reader) error {
	if strings.Contains(path, ".part-") {
		o.mu.Lock()
		o.writes++
		o.mu.Unlock()
	}
	return o.Fake.WriteFile(ctx, in, path, mode, offset, r)
}

// counts are what o counted: scanned copies, tars and part writes.
func (o *onTarget) counts() (scans, tars, writes int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.scans, o.tars, o.writes
}

// TestAScannedCopyStreamsOnTheTarget: a scanned copy on a provider that
// streams it on the target goes through its ScanCopy, and tower runs no
// tar nor writes a part itself. The stream's refusal, size and failure
// are answered and cleaned up as tower's own stream's are.
func TestAScannedCopyStreamsOnTheTarget(t *testing.T) {
	t.Parallel()
	var p *onTarget
	w := newWorld(t, worldOption{wrap: func(f *fake.Fake) provider.Provider {
		p = &onTarget{Fake: f}
		return p
	}})
	w.mustApply(registry.Secret, secret("web", "forge", map[string]string{"GH_TOKEN": copyToken}))
	w.readyBox("priv", func(b *envv1alpha1.Box) {
		b.Spec.PrivilegedSecrets = []*envv1alpha1.SecretRef{{Secret: "forge", Key: "GH_TOKEN", As: "GH_TOKEN"}}
	})
	dst := w.readyBox("plain")
	dstRef := provider.Instance{Project: "web", Name: dst.GetStatus().GetInstance()}
	envs := w.as(workstream).envs
	ctx := t.Context()
	copyOut := func(from, to string, max int64) error {
		_, err := envs.CopyFile(ctx, connect.NewRequest(&envv1alpha1.CopyFileRequest{
			From: boxEnv("priv"), FromPath: from, To: boxEnv("plain"), ToPath: to, RefuseSecrets: true, MaxBytes: max,
		}))
		return err
	}
	nothingAt := func(t *testing.T, to string) {
		t.Helper()
		for name := range w.fake.Files(dstRef) {
			if strings.HasPrefix(name, to) {
				t.Errorf("a refused copy left %s", name)
			}
		}
	}
	onTargetOnly := func(t *testing.T, wantScans int) {
		t.Helper()
		if scans, tars, writes := p.counts(); scans != wantScans || tars != 0 || writes != 0 {
			t.Errorf("scanned copies %d, tars %d and part writes by tower %d; want %d, 0, 0", scans, tars, writes, wantScans)
		}
	}

	if err := writeFile(ctx, envs, boxEnv("priv"), "/tmp/out/report.md", "# 3 findings\n", 0); err != nil {
		t.Fatal(err)
	}
	if err := copyOut("/tmp/out", "/tmp/in", 0); err != nil {
		t.Fatal(err)
	}
	if got := w.fake.Files(dstRef)["/tmp/in/report.md"]; got != "# 3 findings\n" {
		t.Errorf("the copy reached plain as %q", got)
	}
	onTargetOnly(t, 1)
	p.mu.Lock()
	patterns := p.patterns
	p.mu.Unlock()
	if patterns == 0 {
		t.Error("the provider was given no pattern to scan for")
	}

	if err := writeFile(ctx, envs, boxEnv("priv"), "/tmp/leak", "export GH_TOKEN="+copyToken+"\n", 0); err != nil {
		t.Fatal(err)
	}
	err := copyOut("/tmp/leak", "/tmp/got-leak", 0)
	wantCode(t, err, connect.CodeFailedPrecondition, "a copy holding $GH_TOKEN")
	if r := refusalOf(err); r.GetReason() != envv1alpha1.CopyRefusalReason_COPY_REFUSAL_REASON_SECRET_FOUND ||
		!slices.Equal(r.GetSecrets(), []string{"$GH_TOKEN"}) || r.GetForm() != "raw" ||
		!strings.HasPrefix(messageOfErr(err), "copy refused: SECRET_FOUND: ") {
		t.Errorf("the refusal: %v, %v", err, r)
	}
	nothingAt(t, "/tmp/got-leak")
	noValueIn(t, err)
	onTargetOnly(t, 2)

	if err := writeFile(ctx, envs, boxEnv("priv"), "/tmp/big", strings.Repeat("x", 8<<10), 0); err != nil {
		t.Fatal(err)
	}
	err = copyOut("/tmp/big", "/tmp/got-big", 4<<10)
	if r := refusalOf(err); r.GetReason() != envv1alpha1.CopyRefusalReason_COPY_REFUSAL_REASON_TOO_LARGE || r.GetMaxBytes() != 4<<10 {
		t.Errorf("a copy past its max: %v, %v", err, r)
	}
	nothingAt(t, "/tmp/got-big")
	onTargetOnly(t, 3)

	err = copyOut("/tmp/missing", "/tmp/got-missing", 0)
	wantCode(t, err, connect.CodeNotFound, "a copy of a path not there")
	if messageOfErr(err) != "copy failed: tar exited 2: no such file or directory" {
		t.Errorf("the error says %q", messageOfErr(err))
	}
	nothingAt(t, "/tmp/got-missing")
	onTargetOnly(t, 4)
}

// TestAScannedCopyFallsBackOnAnOlderHostd: a provider whose ScanCopy the
// target does not support, as a hostd older than it, has tower stream the
// copy itself, scanned all the same.
func TestAScannedCopyFallsBackOnAnOlderHostd(t *testing.T) {
	t.Parallel()
	var p *onTarget
	w := newWorld(t, worldOption{wrap: func(f *fake.Fake) provider.Provider {
		p = &onTarget{Fake: f, unsupported: true}
		return p
	}})
	w.mustApply(registry.Secret, secret("web", "forge", map[string]string{"GH_TOKEN": copyToken}))
	w.readyBox("priv", func(b *envv1alpha1.Box) {
		b.Spec.PrivilegedSecrets = []*envv1alpha1.SecretRef{{Secret: "forge", Key: "GH_TOKEN", As: "GH_TOKEN"}}
	})
	dst := w.readyBox("plain")
	dstRef := provider.Instance{Project: "web", Name: dst.GetStatus().GetInstance()}
	envs := w.as(workstream).envs
	ctx := t.Context()
	copyOut := func(from, to string) error {
		_, err := envs.CopyFile(ctx, connect.NewRequest(&envv1alpha1.CopyFileRequest{
			From: boxEnv("priv"), FromPath: from, To: boxEnv("plain"), ToPath: to, RefuseSecrets: true,
		}))
		return err
	}
	if err := writeFile(ctx, envs, boxEnv("priv"), "/tmp/report.md", "# 3 findings\n", 0); err != nil {
		t.Fatal(err)
	}
	if err := copyOut("/tmp/report.md", "/tmp/report.md"); err != nil || w.fake.Files(dstRef)["/tmp/report.md"] != "# 3 findings\n" {
		t.Errorf("a copy through tower: %v, %q", err, w.fake.Files(dstRef)["/tmp/report.md"])
	}
	if scans, tars, writes := p.counts(); scans != 1 || tars != 1 || writes != 1 {
		t.Errorf("scanned copies asked %d, tars %d and part writes by tower %d; want 1, 1, 1", scans, tars, writes)
	}
	if err := writeFile(ctx, envs, boxEnv("priv"), "/tmp/leak", copyToken, 0); err != nil {
		t.Fatal(err)
	}
	err := copyOut("/tmp/leak", "/tmp/got-leak")
	if r := refusalOf(err); r.GetReason() != envv1alpha1.CopyRefusalReason_COPY_REFUSAL_REASON_SECRET_FOUND || errors.Is(err, provider.ErrUnsupported) {
		t.Errorf("a leak through tower: %v, %v", err, r)
	}
	for name := range w.fake.Files(dstRef) {
		if strings.HasPrefix(name, "/tmp/got-leak") {
			t.Errorf("a refused copy left %s", name)
		}
	}
}
