package hostd_test

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/YukinaMochizuki/tower/gen/go/tower/hostd/v1/hostdv1connect"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/provider/fake"
)

// metricsFake is the fake as a host serves it with metrics: one message,
// then the watch's end.
type metricsFake struct{ *fake.Fake }

func (metricsFake) WatchMetrics(_ context.Context, send func(*targetsv1alpha1.TargetMetrics) error) error {
	return send(&targetsv1alpha1.TargetMetrics{CaughtUp: true})
}

// TestAHostWithoutMetricsIsUnsupported: a hostd older than WatchMetrics,
// which has no route for it, is ErrUnsupported, unlike one whose metrics
// ended.
func TestAHostWithoutMetricsIsUnsupported(t *testing.T) {
	serve := func(f *fake.Fake) provider.Provider { return metricsFake{f} }
	got := 0
	count := func(*targetsv1alpha1.TargetMetrics) error { got++; return nil }

	if err := newCarriedWith(t, nil, serve, nil).client.WatchMetrics(t.Context(), count); !errors.Is(err, provider.ErrUnavailable) || got != 1 {
		t.Errorf("a host with metrics, which ended them: %v after %d messages, want ErrUnavailable after one", err, got)
	}
	old := newCarriedWith(t, nil, serve, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == hostdv1connect.HostServiceWatchMetricsProcedure {
				http.NotFound(w, r)
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	if err := old.client.WatchMetrics(t.Context(), count); !errors.Is(err, provider.ErrUnsupported) || got != 1 {
		t.Errorf("a host without the route: %v after %d messages, want ErrUnsupported", err, got)
	}
}
