package apiserver

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/conditions"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/resource"
	"github.com/YukinaMochizuki/tower/internal/controller"
)

// PlacementReady says every target a placement declares exists and is not
// being deleted, so its project's environments can be made.
const PlacementReady = "Ready"

// declaredTargets are the targets a placement declares: its primary one
// first, then its secondary ones in order.
func declaredTargets(spec *targetsv1alpha1.PlacementSpec) []string {
	if spec.GetTarget() == "" {
		return nil
	}
	return append([]string{spec.GetTarget()}, spec.GetSecondaryTargets()...)
}

// declares reports whether the placement declares target, primary or
// secondary.
func declares(spec *targetsv1alpha1.PlacementSpec, target string) bool {
	return target != "" && slices.Contains(declaredTargets(spec), target)
}

// workstreamTarget is the target the placement puts a workstream's
// environments on: its own entry, else the primary target.
func workstreamTarget(spec *targetsv1alpha1.PlacementSpec, workstream string) string {
	if t, ok := spec.GetWorkstreams()[workstream]; ok && workstream != "" {
		return t
	}
	return spec.GetTarget()
}

// reconcilePlacement reports whether the placement can be used, and tells
// a target the spec no longer declares to let the project's warm goldens
// go, without waiting for that target's next resync. A placement whose
// target went anyway, as the system may delete one, stays and says so.
func (s *Server) reconcilePlacement(ctx context.Context, key controller.Key) error {
	pl, ok, err := getTyped[*targetsv1alpha1.Placement](ctx, s, registry.Placement, resource.Key{Name: key.Name})
	if err != nil || !ok {
		return err
	}
	ready := &metav1.Condition{Type: PlacementReady, Status: metav1.ConditionStatus_CONDITION_STATUS_TRUE, Reason: "TargetReady", ObservedGeneration: pl.GetMetadata().GetGeneration()}
	declared := declaredTargets(pl.GetSpec())
	var gone []string
	for _, t := range declared {
		if _, live, err := s.liveTarget(ctx, t); err != nil {
			return err
		} else if !live {
			gone = append(gone, fmt.Sprintf("%q", t))
		}
	}
	if len(gone) > 0 {
		ready.Status, ready.Reason = metav1.ConditionStatus_CONDITION_STATUS_FALSE, "TargetGone"
		ready.Message = fmt.Sprintf("target %s does not exist or is being deleted", strings.Join(gone, ", "))
	}
	st := proto.Clone(pl.GetStatus()).(*targetsv1alpha1.PlacementStatus)
	if st == nil {
		st = &targetsv1alpha1.PlacementStatus{}
	}
	if s.warmCtrl != nil {
		for _, t := range st.GetTargets() {
			if !slices.Contains(declared, t) {
				s.warmCtrl.Enqueue(controller.Key{Name: t})
			}
		}
	}
	st.ObservedGeneration = pl.GetMetadata().GetGeneration()
	st.Conditions = conditions.Set(slices.Clone(st.GetConditions()), ready, s.clock.Now())
	st.Targets = declared
	return s.updateStatus(ctx, registry.Placement, pl, st)
}
