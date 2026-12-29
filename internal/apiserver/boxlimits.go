package apiserver

import (
	"context"

	"google.golang.org/protobuf/proto"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/quantity"
	"github.com/YukinaMochizuki/tower/internal/controller"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/store"
)

// A box's CPU and memory on a hostd target are limits, which follow its
// target's settings and its own resources: docs/decisions/box-limits.md.

// boxLimits are the resources box's instance in is to have on target now;
// in's own when they are the same, or on a hangar target, which reserves
// them. Memory below what a running instance has waits until it is stopped.
func boxLimits(target *targetsv1alpha1.Target, box *envv1alpha1.Box, in *envv1alpha1.Instance) *envv1alpha1.Resources {
	have := in.GetSpec().GetResources()
	if target.GetSpec().GetHangar() != nil {
		return have
	}
	want, _ := boxDisks(target, box.GetSpec().GetResources())
	want.Disk = have.GetDisk()
	if !instanceStopped(in) && lessMemory(want.GetMemory(), have.GetMemory()) {
		want.Memory = have.GetMemory()
	}
	if provider.SameResources(want, have) {
		return have
	}
	return want
}

// instanceStopped says in is to be stopped, and its provider reported it so
// of the spec it has: a report of an earlier one may precede a start since.
func instanceStopped(in *envv1alpha1.Instance) bool {
	return in.GetSpec().GetRunState() == envv1alpha1.RunState_RUN_STATE_STOPPED &&
		in.GetStatus().GetObservedGeneration() == in.GetMetadata().GetGeneration() &&
		in.GetStatus().GetPhase() == envv1alpha1.InstancePhase_INSTANCE_PHASE_STOPPED
}

func lessMemory(a, b string) bool {
	x, aerr := quantity.Bytes(a)
	y, berr := quantity.Bytes(b)
	return aerr == nil && berr == nil && x < y
}

// syncBoxLimits gives a box's instance the limits it is to have now
// (boxLimits), which its provider applies to it as it runs. It returns the
// instance as written.
func (s *Server) syncBoxLimits(ctx context.Context, target *targetsv1alpha1.Target, box *envv1alpha1.Box, in *envv1alpha1.Instance) (*envv1alpha1.Instance, error) {
	have, want := in.GetSpec().GetResources(), boxLimits(target, box, in)
	if want == have {
		return in, nil
	}
	updated := proto.Clone(in).(*envv1alpha1.Instance)
	updated.Spec.Resources = want
	res, err := s.backend(registry.Instance).Apply(s.system(ctx), updated)
	if err != nil {
		return nil, err
	}
	s.log.Info("a box's limits changed", "project", box.GetMetadata().GetProject(), "box", box.GetMetadata().GetName(),
		"cpu", want.GetCpu(), "memory", want.GetMemory(), "was_cpu", have.GetCpu(), "was_memory", have.GetMemory())
	return res.Object.(*envv1alpha1.Instance), nil
}

// boxesToLimit maps a Target to the boxes on it whose limits are not what it
// says now: a target is written at every report, which changes none.
func (s *Server) boxesToLimit(ctx context.Context, o store.Object) []controller.Key {
	var t targetsv1alpha1.Target
	if proto.Unmarshal(o.Data, &t) != nil || t.GetSpec().GetHangar() != nil {
		return nil
	}
	boxes, err := listTyped[*envv1alpha1.Box](ctx, s, registry.Box, "")
	if err != nil {
		return nil
	}
	instances, err := listTyped[*envv1alpha1.Instance](ctx, s, registry.Instance, "")
	if err != nil {
		return nil
	}
	byKey := map[controller.Key]*envv1alpha1.Instance{}
	for _, in := range instances {
		byKey[controller.Key{Project: in.GetMetadata().GetProject(), Name: in.GetMetadata().GetName()}] = in
	}
	var keys []controller.Key
	for _, box := range boxes {
		m, st := box.GetMetadata(), box.GetStatus()
		in := byKey[controller.Key{Project: m.GetProject(), Name: st.GetInstance()}]
		if st.GetTarget() != o.Name || in == nil || boxLimits(&t, box, in) == in.GetSpec().GetResources() {
			continue
		}
		keys = append(keys, controller.Key{Project: m.GetProject(), Name: m.GetName()})
	}
	return keys
}
