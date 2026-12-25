package apiserver_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"connectrpc.com/connect"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	iamv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/iam/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1/targetsv1alpha1connect"
	"github.com/YukinaMochizuki/tower/internal/apiserver"
	"github.com/YukinaMochizuki/tower/internal/apiserver/apiservertest"
	"github.com/YukinaMochizuki/tower/internal/auth"
	"github.com/YukinaMochizuki/tower/internal/hostd/hostdtest"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// TestTargetMetrics: workstream's token watches a hostd target's metrics
// through tower and the host's tunnel, its box and hardware among them;
// the host's own token does not; a target whose host is not connected
// says so.
func TestTargetMetrics(t *testing.T) {
	t.Parallel()
	w := hostdtest.New(t, hostdtest.Options{})
	secret := w.Env.CreateToken("ws-metrics", iamv1alpha1.Role_ROLE_WORKSTREAM, "")
	watch := func(ctx context.Context, secret, target string, each func(*targetsv1alpha1.TargetMetrics) (more bool)) error {
		c := targetsv1alpha1connect.NewTargetMetricsServiceClient(apiservertest.Bearer(secret), w.Env.URL)
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		s, err := c.WatchTargetMetrics(ctx, connect.NewRequest(&targetsv1alpha1.WatchTargetMetricsRequest{Name: target}))
		if err != nil {
			return err
		}
		defer func() { _ = s.Close() }()
		for s.Receive() {
			if !each(s.Msg().GetMetrics()) {
				return nil
			}
		}
		return s.Err()
	}
	never := func(*targetsv1alpha1.TargetMetrics) bool { return true }
	if err := watch(t.Context(), secret, hostdtest.Target, never); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Errorf("a host not connected: %v, want UNAVAILABLE", err)
	}
	if err := watch(t.Context(), w.Secret, hostdtest.Target, never); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("the host's own token: %v, want PERMISSION_DENIED", err)
	}
	if err := watch(t.Context(), secret, "absent", never); connect.CodeOf(err) != connect.CodeNotFound {
		t.Errorf("a target not there: %v, want NOT_FOUND", err)
	}

	w.Tunnel(t)
	w.Apply(t, "box", &envv1alpha1.InstanceSpec{
		Target: hostdtest.Target, Kind: envv1alpha1.InstanceKind_INSTANCE_KIND_CONTAINER, Image: hostdtest.Image, Network: "n", Alias: "box",
	})
	w.WaitPhase(t, "box", envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING)
	ctx, cancel := context.WithTimeout(t.Context(), testutil.Wait)
	defer cancel()
	caughtUp, hardware, live := false, false, false
	err := watch(ctx, secret, hostdtest.Target, func(m *targetsv1alpha1.TargetMetrics) bool {
		caughtUp = caughtUp || m.GetCaughtUp()
		hardware = hardware || m.GetHardware().GetPool().GetHealth() == "ONLINE"
		for _, s := range m.GetSamples() {
			if in := s.GetInstances(); s.GetSeries() == targetsv1alpha1.MetricsSeries_METRICS_SERIES_LIVE && len(in) == 1 {
				live = in[0].GetProject() == apiservertest.Project && in[0].GetName() == "box" && s.GetHost().GetMemoryTotalBytes() > 0
			}
		}
		return !caughtUp || !hardware || !live
	})
	if err != nil {
		t.Errorf("watching: %v; caught up %v, hardware %v, live %v", err, caughtUp, hardware, live)
	}
}

// metricsProvider is a target's provider with metrics alone: one message,
// then what then gives.
type metricsProvider struct {
	provider.Provider
	then func(context.Context) error
}

func (p metricsProvider) WatchMetrics(ctx context.Context, send func(*targetsv1alpha1.TargetMetrics) error) error {
	if err := send(&targetsv1alpha1.TargetMetrics{CaughtUp: true}); err != nil {
		return err
	}
	return p.then(ctx)
}

// openMetrics opens a watch of h1's metrics on a server whose target is
// then's, by the token viewer's secret or, through the dev header, its
// name, and returns what it ends with.
func openMetrics(t *testing.T, byName bool, then func(context.Context) error) (e *env, ended <-chan error) {
	t.Helper()
	e = newEnv(t, func(c *apiserver.Config) {
		c.Providers = func(string) (provider.Provider, error) { return metricsProvider{then: then}, nil }
	})
	a := e.as(admin)
	if _, err := a.generic.Apply(t.Context(), registry.Target, hostdTarget("h1")); err != nil {
		t.Fatal(err)
	}
	secret := must[iamv1alpha1.CreateServiceTokenResponse](t)(a.issuer.CreateServiceToken(t.Context(), createToken("viewer", iamv1alpha1.Role_ROLE_WORKSTREAM, ""))).GetSecret()
	hc := withHeader("Authorization", "Bearer "+secret)
	if byName {
		hc = withHeader(auth.DevPrincipalHeader, "serviceToken:viewer")
	}
	s, err := targetsv1alpha1connect.NewTargetMetricsServiceClient(hc, e.url).
		WatchTargetMetrics(t.Context(), connect.NewRequest(&targetsv1alpha1.WatchTargetMetricsRequest{Name: "h1"}))
	if err != nil {
		t.Fatal(err)
	}
	if !s.Receive() {
		t.Fatalf("the watch did not open: %v", s.Err())
	}
	end := make(chan error, 1)
	go func() {
		for s.Receive() {
		}
		end <- s.Err()
	}()
	return e, end
}

// TestAMetricsWatchEndsWithItsToken: at the next recheck after its token
// is deleted; one whose caller stays authenticated, by the token's name,
// as its role is gone.
func TestAMetricsWatchEndsWithItsToken(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		how    string
		byName bool
		want   connect.Code
	}{{"secret", false, connect.CodeUnauthenticated}, {"name", true, connect.CodePermissionDenied}} {
		t.Run(tt.how, func(t *testing.T) {
			e, ended := openMetrics(t, tt.byName, func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
			must[iamv1alpha1.DeleteServiceTokenResponse](t)(e.as(admin).tokens.DeleteServiceToken(t.Context(), deleteToken("viewer")))
			e.clock.Advance(auth.RecheckInterval)
			endsWith(t, ended, tt.want, "a metrics watch whose token was deleted")
		})
	}
}

// TestATargetsOwnRefusalIsNotTheCallers: a target's API refusing tower's
// token is UNAVAILABLE, not the caller's token refused.
func TestATargetsOwnRefusalIsNotTheCallers(t *testing.T) {
	t.Parallel()
	_, ended := openMetrics(t, false, func(context.Context) error {
		return fmt.Errorf("target h1: %w", connect.NewError(connect.CodeUnauthenticated, errors.New("the token is revoked")))
	})
	endsWith(t, ended, connect.CodeUnavailable, "a target that refuses tower")
}
