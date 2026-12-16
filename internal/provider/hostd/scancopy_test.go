package hostd_test

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/YukinaMochizuki/tower/gen/go/tower/hostd/v1/hostdv1connect"
	"github.com/YukinaMochizuki/tower/internal/copyscan"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/provider/fake"
	"github.com/YukinaMochizuki/tower/internal/provider/hostd"
)

// scanFake is the fake as a host serves it with ScanCopy, counting the
// scanned copies it was asked for.
type scanFake struct {
	*fake.Fake
	scans *atomic.Int32
}

func (s scanFake) ScanCopy(ctx context.Context, req provider.ScanCopyRequest) (copyscan.Result, error) {
	s.scans.Add(1)
	return provider.StreamScanCopy(ctx, s.Fake, req), nil
}

// scanRequest is a scanned copy of /x in in, for patterns.
func scanRequest(in provider.Instance, patterns ...copyscan.Pattern) provider.ScanCopyRequest {
	return provider.ScanCopyRequest{From: in, Command: []string{"cat", "/x"}, Dir: "/", To: in, Part: "/y.part-1", Mode: 0o600, Base: "x", Patterns: patterns}
}

// TestAPatternTooLargeForAMessageIsUnsupported: a scanned copy with a
// pattern too large for one message is ErrUnsupported, for tower to stream
// it itself, and the host is not asked; a host that has ScanCopy takes
// one of a size that fits.
func TestAPatternTooLargeForAMessageIsUnsupported(t *testing.T) {
	var scans atomic.Int32
	c := newCarriedWith(t, nil, func(f *fake.Fake) provider.Provider { return scanFake{f, &scans} }, nil)
	in, _ := c.Harness(c.client).Start(t, "scan", container())
	big := copyscan.Pattern{Name: "$BIG", Form: "raw", Bytes: make([]byte, hostd.MaxMessage), Strong: true}
	if _, err := c.client.ScanCopy(t.Context(), scanRequest(in, big)); !errors.Is(err, provider.ErrUnsupported) {
		t.Errorf("a pattern of %d bytes: %v, want ErrUnsupported", len(big.Bytes), err)
	}
	if n := scans.Load(); n != 0 {
		t.Errorf("the host was asked %d times", n)
	}
	fits := copyscan.Pattern{Name: "$FITS", Form: "raw", Bytes: make([]byte, 512<<10), Strong: true}
	if _, err := c.client.ScanCopy(t.Context(), scanRequest(in, fits)); err != nil || scans.Load() != 1 {
		t.Errorf("a pattern of %d bytes: %v, %d asked", len(fits.Bytes), err, scans.Load())
	}
}

// TestAHostWithoutScanCopyIsUnsupported: a hostd older than ScanCopy,
// which has no route for it, is ErrUnsupported.
func TestAHostWithoutScanCopyIsUnsupported(t *testing.T) {
	var scans atomic.Int32
	c := newCarriedWith(t, nil, func(f *fake.Fake) provider.Provider { return scanFake{f, &scans} }, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == hostdv1connect.HostServiceScanCopyProcedure {
				http.NotFound(w, r)
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	in, _ := c.Harness(c.client).Start(t, "scan", container())
	_, err := c.client.ScanCopy(t.Context(), scanRequest(in, copyscan.Pattern{Name: "$T", Form: "raw", Bytes: []byte("a-secret-value"), Strong: true}))
	if !errors.Is(err, provider.ErrUnsupported) {
		t.Errorf("a host without the route: %v, want ErrUnsupported", err)
	}
	if n := scans.Load(); n != 0 {
		t.Errorf("the host was asked %d times", n)
	}
}
