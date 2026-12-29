package apiserver

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/conditions"
	"github.com/YukinaMochizuki/tower/internal/controller"
	"github.com/YukinaMochizuki/tower/internal/store"
)

// A box given its host's GPUs: docs/decisions/box-gpu.md.

// boxNoGPU is the reason of a box's Ready while its target has no GPU to
// give it: refused one, or waiting for one it had.
const boxNoGPU = "NoGPU"

// gpuRefusal says why a box given GPUs is refused on t, naming the targets
// that have one; "" when t has. With no target (a project not placed yet)
// it is not refused: it is looked at again as it is placed.
func (s *Server) gpuRefusal(ctx context.Context, t *targetsv1alpha1.Target) (string, error) {
	if t == nil || len(t.GetStatus().GetCapacity().GetGpus()) > 0 {
		return "", nil
	}
	if t.GetStatus().GetLastReportTime() == nil {
		return fmt.Sprintf("target %s has not reported yet whether it has a GPU", t.GetMetadata().GetName()), nil
	}
	targets, err := listTyped[*targetsv1alpha1.Target](ctx, s, registry.Target, "")
	if err != nil {
		return "", err
	}
	var have []string
	for _, o := range targets {
		if len(o.GetStatus().GetCapacity().GetGpus()) > 0 && o.GetMetadata().GetDeleteTime() == nil {
			have = append(have, o.GetMetadata().GetName())
		}
	}
	others := "no target has one"
	if len(have) > 0 {
		others = "these have: " + strings.Join(have, ", ")
	}
	why := ""
	for _, f := range t.GetStatus().GetFacts() {
		if f.GetName() == "gpu" {
			why = " (" + f.GetValue() + ")"
		}
	}
	return fmt.Sprintf("target %s has no GPU a box can use%s; %s", t.GetMetadata().GetName(), why, others), nil
}

// boxesWaitingForGPU maps a Target that has a GPU to the boxes on it that
// were refused one or wait for it.
func (s *Server) boxesWaitingForGPU(ctx context.Context, o store.Object) []controller.Key {
	var t targetsv1alpha1.Target
	if proto.Unmarshal(o.Data, &t) != nil || len(t.GetStatus().GetCapacity().GetGpus()) == 0 {
		return nil
	}
	boxes, err := listTyped[*envv1alpha1.Box](ctx, s, registry.Box, "")
	if err != nil {
		return nil
	}
	var keys []controller.Key
	for _, b := range boxes {
		if b.GetStatus().GetTarget() == o.Name && conditions.Find(b.GetStatus().GetConditions(), BoxReady).GetReason() == boxNoGPU {
			keys = append(keys, controller.Key{Project: b.GetMetadata().GetProject(), Name: b.GetMetadata().GetName()})
		}
	}
	return keys
}
