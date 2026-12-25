package hostd

import (
	"context"
	"fmt"

	"connectrpc.com/connect"

	hostdv1 "github.com/YukinaMochizuki/tower/gen/go/tower/hostd/v1"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/provider"
)

var _ provider.MetricsWatcher = (*Client)(nil)

// WatchMetrics follows the host's metrics over its tunnel. A host older
// than them is ErrUnsupported.
func (c *Client) WatchMetrics(ctx context.Context, send func(*targetsv1alpha1.TargetMetrics) error) error {
	k, err := c.begin(ctx, provider.Instance{})
	if err != nil {
		return err
	}
	defer k.release()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := k.host.WatchMetrics(ctx, connect.NewRequest(&hostdv1.WatchMetricsRequest{}))
	if err != nil {
		return k.watchFailed(ctx, err)
	}
	defer func() { _ = stream.Close() }()
	for stream.Receive() {
		if err := send(stream.Msg().GetMetrics()); err != nil {
			return err
		}
	}
	if err := stream.Err(); err != nil {
		return k.watchFailed(ctx, err)
	}
	return fmt.Errorf("target %s: hostd ended the metrics: %w", c.Target, provider.ErrUnavailable)
}

func (k *call) watchFailed(ctx context.Context, err error) error {
	if connect.CodeOf(err) == connect.CodeUnimplemented && !k.tunnel.Closed() && ctx.Err() == nil {
		return fmt.Errorf("target %s: its hostd has no metrics: %w", k.target, provider.ErrUnsupported)
	}
	return k.failed(ctx, err)
}

func (s service) WatchMetrics(ctx context.Context, _ *connect.Request[hostdv1.WatchMetricsRequest], stream *connect.ServerStream[hostdv1.WatchMetricsResponse]) error {
	w, ok := s.p.(provider.MetricsWatcher)
	if !ok {
		return toConnect(fmt.Errorf("the host's provider has no metrics: %w", provider.ErrUnsupported))
	}
	return toConnect(w.WatchMetrics(ctx, func(m *targetsv1alpha1.TargetMetrics) error {
		return stream.Send(&hostdv1.WatchMetricsResponse{Metrics: m})
	}))
}
