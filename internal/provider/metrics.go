package provider

import (
	"context"

	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
)

// MetricsWatcher is a provider that says what its target is doing. It is
// optional: a target whose provider lacks it, or answers ErrUnsupported,
// has no metrics.
type MetricsWatcher interface {
	// WatchMetrics gives send what the target keeps of the last hour, the
	// last of it marked caught_up, then what is new, until ctx is done or
	// send fails, whose error it returns.
	WatchMetrics(ctx context.Context, send func(*targetsv1alpha1.TargetMetrics) error) error
}
