package hostd

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/conditions"
	"github.com/YukinaMochizuki/tower/internal/client"
	"github.com/YukinaMochizuki/tower/internal/controller"
	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
)

// newBaseImageController follows the target's BaseImages, one at a time:
// a making holds its key for minutes, and the instances' controller goes
// on meanwhile.
func (h *Host) newBaseImageController() *controller.Controller {
	return &controller.Controller{
		Name: "hostd-base-images-" + h.cfg.Target, Source: controller.APISource{Client: h.c}, Clock: h.clock, Log: h.log,
		Resync: h.cfg.ReportEvery, Reconciler: controller.ReconcilerFunc(h.reconcileBaseImage),
		Watches: []controller.Watch{{Kind: registry.BaseImage.Kind, Map: controller.Self}},
	}
}

// baseImageSpec is what the driver makes of a BaseImage.
func baseImageSpec(bi *targetsv1alpha1.BaseImage) driver.BaseImageSpec {
	s := bi.GetSpec()
	return driver.BaseImageSpec{Name: s.GetImage(), URL: s.GetUrl(), SHA256: s.GetSha256(), Packages: s.GetPackages()}
}

// heldAsSpec reports whether the image the host holds is the one the
// BaseImage asks for: made of its source, or found and not made, which it
// says to keep.
func heldAsSpec(held driver.BaseImage, bi *targetsv1alpha1.BaseImage) bool {
	return held.Source == baseImageSpec(bi).Source() || (held.Source == "" && bi.GetSpec().GetKeepFound())
}

// reconcileBaseImage makes the image a BaseImage of the target asks for
// unless the host holds it, and reports what it holds. A making that
// failed is not tried again for the same spec: tower asks for another
// attempt (BaseImageSpec.attempt). A BaseImage gone, its image goes in the
// next sweep.
func (h *Host) reconcileBaseImage(ctx context.Context, key controller.Key) error {
	o, err := h.c.Get(ctx, registry.BaseImage, client.Key{Name: key.Name})
	if connect.CodeOf(err) == connect.CodeNotFound {
		return nil
	}
	if err != nil {
		return err
	}
	bi := o.(*targetsv1alpha1.BaseImage)
	if bi.GetSpec().GetTarget() != h.cfg.Target || bi.GetMetadata().GetDeleteTime() != nil {
		return nil
	}
	held, err := h.heldBaseImage(ctx, bi.GetSpec().GetImage())
	if err != nil {
		return err
	}
	gen := bi.GetMetadata().GetGeneration()
	st := bi.GetStatus()
	switch {
	case held != nil && heldAsSpec(*held, bi):
		return h.reportBaseImage(ctx, key.Name, gen, targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_READY, held, "")
	case st.GetPhase() == targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_FAILED && st.GetObservedGeneration() == gen:
		return nil
	}
	if err := h.reportBaseImage(ctx, key.Name, gen, targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_MAKING, held, "being made"); err != nil {
		return err
	}
	h.log.Info("making a base image", "name", bi.GetSpec().GetImage(), "source", baseImageSpec(bi).Source())
	made, err := h.d.BaseImages.Make(ctx, baseImageSpec(bi))
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		h.log.Error("making a base image failed", "name", bi.GetSpec().GetImage(), "error", err)
		return h.reportBaseImage(ctx, key.Name, gen, targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_FAILED, held, err.Error())
	}
	h.log.Info("made a base image", "name", made.Name, "digest", made.Digest)
	return h.reportBaseImage(ctx, key.Name, gen, targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_READY, &made, "")
}

// heldBaseImage is the base image of the name the host holds, nil if none.
func (h *Host) heldBaseImage(ctx context.Context, name string) (*driver.BaseImage, error) {
	list, err := h.d.BaseImages.List(ctx)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(list, func(b driver.BaseImage) bool { return b.Name == name })
	if i < 0 {
		return nil, nil
	}
	return &list[i], nil
}

// reportBaseImage writes a BaseImage's status: its phase for generation
// gen, the image the host holds (nil for none) and why it is not READY.
func (h *Host) reportBaseImage(ctx context.Context, name string, gen int64, phase targetsv1alpha1.BaseImagePhase, held *driver.BaseImage, msg string) error {
	for range 10 {
		o, err := h.c.Get(ctx, registry.BaseImage, client.Key{Name: name})
		if err != nil {
			return err
		}
		bi := o.(*targetsv1alpha1.BaseImage)
		st := &targetsv1alpha1.BaseImageStatus{ObservedGeneration: gen, Phase: phase, Message: msg}
		if held != nil {
			st.Digest, st.Source = held.Digest, held.Source
		}
		st.Conditions = conditions.Set(slices.Clone(bi.GetStatus().GetConditions()), BaseImageReadyCondition(phase, msg, gen), h.clock.Now())
		if proto.Equal(st, bi.GetStatus()) {
			return nil
		}
		rv := bi.GetMetadata().GetResourceVersion()
		_, err = h.c.UpdateStatus(ctx, registry.BaseImage, client.Key{Name: name}, st, &rv)
		if connect.CodeOf(err) == connect.CodeAborted {
			continue
		}
		return err
	}
	return fmt.Errorf("base image %s: its status kept changing under its report", name)
}

// BaseImageReadyCondition is a BaseImage's Ready of a phase: True once
// READY, its reason the phase and its message why it is not.
func BaseImageReadyCondition(phase targetsv1alpha1.BaseImagePhase, msg string, gen int64) *metav1.Condition {
	c := &metav1.Condition{
		Type: "Ready", Status: metav1.ConditionStatus_CONDITION_STATUS_FALSE, ObservedGeneration: gen, Message: msg,
		Reason: map[targetsv1alpha1.BaseImagePhase]string{
			targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_MAKING: "Making",
			targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_READY:  "Made",
			targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_FAILED: "MakingFailed",
		}[phase],
	}
	if phase == targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_READY {
		c.Status = metav1.ConditionStatus_CONDITION_STATUS_TRUE
	}
	return c
}

// sweepBaseImages deletes each base image the host made that no BaseImage
// of the target has named for the sweep's grace, counted from when hostd
// first saw it unnamed (afresh after a restart): one tower no longer asks
// for, and not one a store restored or a tower started afresh has not
// asked for yet. An image the host found and did not make is left as it
// is. The caller holds h.mu.
func (h *Host) sweepBaseImages(ctx context.Context) error {
	if h.d.BaseImages == nil {
		return nil
	}
	objs, _, err := h.c.ListAll(ctx, registry.BaseImage, client.ListOptions{})
	if err != nil {
		return fmt.Errorf("listing base images: %w", err)
	}
	named := map[string]bool{}
	for _, o := range objs {
		if bi := o.(*targetsv1alpha1.BaseImage); bi.GetSpec().GetTarget() == h.cfg.Target {
			named[bi.GetSpec().GetImage()] = true
		}
	}
	held, err := h.d.BaseImages.List(ctx)
	if err != nil {
		return fmt.Errorf("listing base images on the host: %w", err)
	}
	var errs []error
	now := h.clock.Now()
	unnamed := map[string]time.Time{}
	for _, img := range held {
		if img.Source == "" || named[img.Name] {
			continue
		}
		since, ok := h.unnamedBaseImages[img.Name]
		if !ok {
			since = now
		}
		if now.Sub(since) < h.cfg.SweepGrace {
			unnamed[img.Name] = since
			continue
		}
		h.log.Info("deleting a base image no BaseImage names", "name", img.Name, "unnamed_since", since)
		if err := h.d.BaseImages.Delete(ctx, img.Name); err != nil {
			unnamed[img.Name] = since
			errs = append(errs, err)
		}
	}
	h.unnamedBaseImages = unnamed
	return errors.Join(errs...)
}
