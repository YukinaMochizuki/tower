package apiserver

import (
	"context"
	"errors"
	"fmt"

	"connectrpc.com/connect"

	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/resource"
	"github.com/YukinaMochizuki/tower/internal/auth"
	"github.com/YukinaMochizuki/tower/internal/authz"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/provider/hostd"
)

// targetMetricsService serves TargetMetricsService.
type targetMetricsService struct{ s *Server }

func (h targetMetricsService) may(ctx context.Context) error {
	c, err := h.s.begin(ctx)
	if err != nil {
		return err
	}
	if !authz.MayWatchTargetMetrics(c) {
		return denied("%s may not watch targets' metrics: only ROLE_ADMIN and ROLE_WORKSTREAM do", c)
	}
	return nil
}

func (h targetMetricsService) WatchTargetMetrics(ctx context.Context, req *connect.Request[targetsv1alpha1.WatchTargetMetricsRequest], stream *connect.ServerStream[targetsv1alpha1.WatchTargetMetricsResponse]) error {
	if err := h.may(ctx); err != nil {
		return err
	}
	auth.Recheck(ctx, h.may)
	name := req.Msg.GetName()
	if _, err := h.s.backend(registry.Target).Get(ctx, resource.Key{Name: name}); err != nil {
		return err
	}
	p, err := h.s.ProviderFor(name)
	if err != nil {
		return connect.NewError(connect.CodeUnavailable, fmt.Errorf("target %q: %w", name, err))
	}
	w, ok := p.(provider.MetricsWatcher)
	if !ok {
		return connect.NewError(connect.CodeUnimplemented, fmt.Errorf("target %q has no metrics", name))
	}
	var sending error
	err = w.WatchMetrics(ctx, func(m *targetsv1alpha1.TargetMetrics) error {
		sending = stream.Send(&targetsv1alpha1.WatchTargetMetricsResponse{Metrics: m})
		return sending
	})
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return ctx.Err()
	case sending != nil:
		return sending
	case errors.Is(err, provider.ErrUnsupported):
		return connect.NewError(connect.CodeUnimplemented, err)
	case errors.Is(err, hostd.ErrTooManyCalls):
		return connect.NewError(connect.CodeResourceExhausted, err)
	}
	// Whatever code the target's own API gave, it is not tower's: its
	// refusing tower's token says nothing of the caller's.
	return connect.NewError(connect.CodeUnavailable, err)
}
