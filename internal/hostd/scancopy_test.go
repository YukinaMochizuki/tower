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
	const piece = "kubePieceAbCd1234XyZ0"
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
	clean := tarOf(t, "out", "# 3 findings\n")
	for p, b := range map[string][]byte{
		"/tmp/clean.tar":   clean,
		"/tmp/leak.tar":    tarOf(t, "out", "export GH_TOKEN="+secret+"\n"),
		"/tmp/suspect.tar": tarOf(t, "out", "token: "+piece+"\n"),
		"/tmp/plain.txt":   bytes.Repeat([]byte("x"), 1024),
	} {
		if err := w.Host.WriteFile(ctx, src, p, 0o644, 0, bytes.NewReader(b)); err != nil {
			t.Fatal(err)
		}
	}
	patterns, _ := copyscan.Patterns([]copyscan.Secret{{Name: "$GH_TOKEN", Value: []byte(secret)}})
	patterns = append(patterns, copyscan.Pattern{Name: "/kube", Form: "raw", Bytes: []byte(piece)})
	testutil.Eventually(t, "the host answering over its tunnel", func() bool {
		_, err := tower.CommitsBehind(ctx, "never-fetched", "c1", "main")
		return errors.Is(err, provider.ErrNotFound)
	})
	ghost := provider.Instance{Project: apiservertest.Project, Name: "ghost"}
	n := int64(len(clean))

	for name, p := range map[string]provider.Provider{"on the host": w.Host, "through the tunnel": tower} {
		t.Run(name, func(t *testing.T) {
			sc, ok := p.(provider.ScanCopier)
			if !ok {
				t.Fatalf("%T streams no scanned copy", p)
			}
			for _, tt := range []struct {
				case_, from string
				to          provider.Instance
				max         int64
				want        outcome
				// reached says the part holds the source whole.
				reached bool
			}{
				{"clean", "/tmp/clean.tar", dst, 0, outcome{Bytes: n}, true},
				{"secret", "/tmp/leak.tar", dst, 0, outcome{Bytes: n, Refusal: copyscan.Refusal{Kind: copyscan.SecretFound, Name: "$GH_TOKEN", Form: "raw"},
					SourceErr: "other", WriteErr: "stopped"}, false},
				{"suspect", "/tmp/suspect.tar", dst, 0, outcome{Bytes: n, Refusal: copyscan.Refusal{Kind: copyscan.Suspect, Name: "/kube", Form: "raw"},
					WriteErr: "stopped"}, false},
				{"too large", "/tmp/clean.tar", dst, 1024, outcome{Bytes: 1024, Refusal: copyscan.Refusal{Kind: copyscan.TooLarge, MaxBytes: 1024},
					SourceErr: "other", WriteErr: "stopped"}, false},
				{"not a tar", "/tmp/plain.txt", dst, 0, outcome{TarRefused: true, NotATar: true, SourceErr: "other", WriteErr: "stopped"}, false},
				{"missing", "/tmp/missing.tar", dst, 0, outcome{NotATar: true, ExitCode: 1, NoSuchFile: true, WriteErr: "stopped"}, false},
				{"write failed", "/tmp/clean.tar", ghost, 0, // The source's write into the stream fails as the destination did.
					outcome{Bytes: n, SourceErr: "not-found", WriteErr: "not-found"}, false},
			} {
				part := "/tmp/" + strings.ReplaceAll(name+"-"+tt.case_, " ", "-")
				res, err := sc.ScanCopy(ctx, provider.ScanCopyRequest{
					From: src, Command: []string{"cat", tt.from}, Dir: "/", To: tt.to, Part: part, Mode: 0o600, Base: "out", Patterns: patterns, MaxBytes: tt.max,
				})
				if err != nil {
					t.Fatalf("%s: %v", tt.case_, err)
				}
				if got := outcomeOf(res); got != tt.want {
					t.Errorf("%s: %+v; want %+v", tt.case_, got, tt.want)
				}
				var got bytes.Buffer
				err = w.Host.ReadFile(ctx, dst, part, &got)
				if reached := err == nil && bytes.Equal(got.Bytes(), clean); reached != tt.reached {
					t.Errorf("%s: the part holds the source whole: %v; want %v (%v, %d bytes)", tt.case_, reached, tt.reached, err, got.Len())
				}
				if !tt.reached && err == nil {
					t.Errorf("%s: a stopped stream left a part of %d bytes", tt.case_, got.Len())
				}
			}
		})
	}
}

// outcome is a scanned stream's result as a test compares it: each error
// by what it is.
type outcome struct {
	Bytes               int64
	Refusal             copyscan.Refusal
	TarRefused, NotATar bool
	SourceErr           string
	ExitCode            int
	NoSuchFile          bool
	WriteErr            string
}

func outcomeOf(r copyscan.Result) outcome {
	o := outcome{Bytes: r.Bytes, TarRefused: r.TarRefused, NotATar: r.NotATar, SourceErr: errKind(r.SourceErr),
		ExitCode: r.ExitCode, NoSuchFile: r.NoSuchFile, WriteErr: errKind(r.WriteErr)}
	if r.Refusal != nil {
		o.Refusal = *r.Refusal
	}
	return o
}

// errKind is what err is: none, the stop, not found, or another.
func errKind(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, copyscan.ErrStopped):
		return "stopped"
	case errors.Is(err, provider.ErrNotFound):
		return "not-found"
	}
	return "other"
}
