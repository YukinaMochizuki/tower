package hostd_test

import (
	"archive/tar"
	"bytes"
	"errors"
	"strings"
	"testing"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apiserver/apiservertest"
	"github.com/YukinaMochizuki/tower/internal/copyscan"
	"github.com/YukinaMochizuki/tower/internal/hostd/hostdtest"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// tarOf is a tar holding a file named name of content.
func tarOf(t *testing.T, name, content string) []byte {
	t.Helper()
	var b bytes.Buffer
	tw := tar.NewWriter(&b)
	if err := tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(content))}); err != nil {
		t.Fatal(err)
	}
	_, _ = tw.Write([]byte(content))
	_ = tw.Close()
	return b.Bytes()
}

// TestScanCopyOnTheHost: hostd streams a scanned copy from one guest into
// another on the host: a clean tar reaches the part whole, one holding a
// strong pattern is refused and reaches nothing, and a source not there
// says so by its exit. It does so itself, and through the tunnel tower
// calls it over, the answer the same.
func TestScanCopyOnTheHost(t *testing.T) {
	const secret = "ghp_" + "ScanCopyCanary0123456789"
	w := hostdtest.New(t, hostdtest.Options{})
	w.Tunnel(t)
	tower, err := w.Env.Server.ProviderFor(hostdtest.Target)
	if err != nil {
		t.Fatal(err)
	}
	w.Apply(t, "src", container(""))
	w.Apply(t, "dst", container(""))
	w.WaitPhase(t, "src", envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING)
	w.WaitPhase(t, "dst", envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING)
	src := provider.Instance{Project: apiservertest.Project, Name: "src"}
	dst := provider.Instance{Project: apiservertest.Project, Name: "dst"}
	ctx := t.Context()
	clean, leak := tarOf(t, "out", "# 3 findings\n"), tarOf(t, "out", "export GH_TOKEN="+secret+"\n")
	for p, b := range map[string][]byte{"/tmp/clean.tar": clean, "/tmp/leak.tar": leak} {
		if err := w.Host.WriteFile(ctx, src, p, 0o644, 0, bytes.NewReader(b)); err != nil {
			t.Fatal(err)
		}
	}
	patterns, _ := copyscan.Patterns([]copyscan.Secret{{Name: "$GH_TOKEN", Value: []byte(secret)}})
	testutil.Eventually(t, "the host answering over its tunnel", func() bool {
		_, err := tower.CommitsBehind(ctx, "never-fetched", "c1", "main")
		return errors.Is(err, provider.ErrNotFound)
	})

	for name, p := range map[string]provider.Provider{"on the host": w.Host, "through the tunnel": tower} {
		t.Run(name, func(t *testing.T) {
			sc, ok := p.(provider.ScanCopier)
			if !ok {
				t.Fatalf("%T streams no scanned copy", p)
			}
			part := "/tmp/" + strings.ReplaceAll(name, " ", "-")
			scan := func(from, to string) copyscan.Result {
				t.Helper()
				res, err := sc.ScanCopy(ctx, provider.ScanCopyRequest{
					From: src, Command: []string{"cat", from}, Dir: "/", To: dst, Part: to, Mode: 0o600, Base: "out", Patterns: patterns,
				})
				if err != nil {
					t.Fatal(err)
				}
				return res
			}
			res := scan("/tmp/clean.tar", part+"-clean")
			if res.Refusal != nil || res.TarRefused || res.NotATar || res.SourceErr != nil || res.ExitCode != 0 || res.WriteErr != nil || res.Bytes != int64(len(clean)) {
				t.Errorf("a clean copy: %+v", res)
			}
			var got bytes.Buffer
			if err := w.Host.ReadFile(ctx, dst, part+"-clean", &got); err != nil || !bytes.Equal(got.Bytes(), clean) {
				t.Errorf("the clean part: %v, %d bytes of %d", err, got.Len(), len(clean))
			}

			res = scan("/tmp/leak.tar", part+"-leak")
			if r := res.Refusal; r == nil || r.Kind != copyscan.SecretFound || r.Name != "$GH_TOKEN" || r.Form != "raw" {
				t.Errorf("a copy holding the secret: %+v, refusal %+v", res, r)
			}
			if res.WriteErr != nil && !errors.Is(res.WriteErr, copyscan.ErrStopped) {
				t.Errorf("the refused write: %v", res.WriteErr)
			}
			if err := w.Host.ReadFile(ctx, dst, part+"-leak", &bytes.Buffer{}); err == nil {
				t.Error("a refused copy reached its part")
			}

			res = scan("/tmp/missing.tar", part+"-missing")
			if res.ExitCode == 0 || !res.NoSuchFile || res.Refusal != nil {
				t.Errorf("a copy of a path not there: %+v", res)
			}
			if res.WriteErr != nil && !errors.Is(res.WriteErr, copyscan.ErrStopped) {
				t.Errorf("the stopped write: %v", res.WriteErr)
			}
		})
	}
}
