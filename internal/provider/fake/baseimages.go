package fake

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/conditions"
	"github.com/YukinaMochizuki/tower/internal/client"
	"github.com/YukinaMochizuki/tower/internal/controller"
)

// baseFaults are how the fake makes its target's BaseImages, as a hostd
// makes them: at once, a digest of each spec's source and of how many
// times the test had it made again (RemakeBaseImage), unless the test
// holds or fails it. Under f.mu.
type baseFaults struct {
	remade map[string]int
	held   map[string]bool
	failed map[string]string
	// makes counts the makings started, by image.
	makes map[string]int
}

// BaseImageDigest is the digest the fake gives an image of a source, made
// again n times.
func BaseImageDigest(image, source string, n int) string {
	sum := sha256.Sum256([]byte(image + "\x00" + source + "\x00" + strconv.Itoa(n)))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// RemakeBaseImage makes the target's image of the name again, as an
// operator deleting it on a host has hostd make it: another digest.
func (f *Fake) RemakeBaseImage(image string) {
	f.mu.Lock()
	if f.base.remade == nil {
		f.base.remade = map[string]int{}
	}
	f.base.remade[image]++
	f.mu.Unlock()
	f.enqueueBaseImages()
}

// HoldBaseImage keeps the image of the name being made until released.
func (f *Fake) HoldBaseImage(image string, held bool) {
	f.mu.Lock()
	if f.base.held == nil {
		f.base.held = map[string]bool{}
	}
	f.base.held[image] = held
	f.mu.Unlock()
	f.enqueueBaseImages()
}

// FailBaseImage fails every making of the image of the name, saying why,
// until cleared with an empty why.
func (f *Fake) FailBaseImage(image, why string) {
	f.mu.Lock()
	if f.base.failed == nil {
		f.base.failed = map[string]string{}
	}
	if why == "" {
		delete(f.base.failed, image)
	} else {
		f.base.failed[image] = why
	}
	f.mu.Unlock()
	f.enqueueBaseImages()
}

// BaseImageMakes counts the makings of the image of the name started.
func (f *Fake) BaseImageMakes(image string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.base.makes[image]
}

// enqueueBaseImages reconciles the target's BaseImages again, as a host
// event would.
func (f *Fake) enqueueBaseImages() {
	c := f.ctrl.Load()
	f.mu.Lock()
	cl := f.c
	f.mu.Unlock()
	if c == nil || cl == nil {
		return
	}
	objs, _, err := cl.ListAll(context.Background(), registry.BaseImage, client.ListOptions{})
	if err != nil {
		return
	}
	for _, o := range objs {
		c.Enqueue(controller.Key{Name: o.(*targetsv1alpha1.BaseImage).GetMetadata().GetName()})
	}
}

// reconcileBaseImage makes a BaseImage of the target as hostd does
// (internal/hostd/baseimages.go): READY with the digest of its spec, or
// MAKING while held, or FAILED for its generation while it fails, each
// with the image made before, if any; a FAILED generation is not made
// again.
func (f *Fake) reconcileBaseImage(ctx context.Context, c *client.Client, key controller.Key) error {
	o, err := c.Get(ctx, registry.BaseImage, client.Key{Name: key.Name})
	if connect.CodeOf(err) == connect.CodeNotFound {
		return nil
	}
	if err != nil {
		return err
	}
	bi := o.(*targetsv1alpha1.BaseImage)
	spec, gen := bi.GetSpec(), bi.GetMetadata().GetGeneration()
	if spec.GetTarget() != f.Target || bi.GetMetadata().GetDeleteTime() != nil {
		return nil
	}
	source := spec.GetUrl() + "#sha256=" + spec.GetSha256()
	old := bi.GetStatus()
	f.mu.Lock()
	held, why, n := f.base.held[spec.GetImage()], f.base.failed[spec.GetImage()], f.base.remade[spec.GetImage()]
	st := &targetsv1alpha1.BaseImageStatus{ObservedGeneration: gen}
	switch {
	// Held as its spec asks, it stays, whatever faults are set: as hostd,
	// the fake makes only what it does not hold.
	case old.GetPhase() == targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_READY && old.GetSource() == source &&
		old.GetDigest() == BaseImageDigest(spec.GetImage(), source, n):
		st = proto.Clone(old).(*targetsv1alpha1.BaseImageStatus)
		st.ObservedGeneration = gen
	case old.GetPhase() == targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_FAILED && old.GetObservedGeneration() == gen:
		f.mu.Unlock()
		return nil
	case held:
		st.Phase, st.Message = targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_MAKING, "being made"
		st.Digest, st.Source = old.GetDigest(), old.GetSource()
	case why != "":
		f.countMake(spec.GetImage())
		st.Phase, st.Message = targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_FAILED, why
		st.Digest, st.Source = old.GetDigest(), old.GetSource()
	default:
		f.countMake(spec.GetImage())
		st.Phase, st.Digest, st.Source = targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_READY, BaseImageDigest(spec.GetImage(), source, n), source
	}
	f.mu.Unlock()
	ready := &metav1.Condition{Type: "Ready", Status: metav1.ConditionStatus_CONDITION_STATUS_FALSE, Reason: st.GetPhase().String(), Message: st.GetMessage(), ObservedGeneration: gen}
	if st.GetPhase() == targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_READY {
		ready.Status = metav1.ConditionStatus_CONDITION_STATUS_TRUE
	}
	st.Conditions = conditions.Set(slices.Clone(old.GetConditions()), ready, f.clock.Now())
	if proto.Equal(st, old) {
		return nil
	}
	rv := bi.GetMetadata().GetResourceVersion()
	_, err = c.UpdateStatus(ctx, registry.BaseImage, client.Key{Name: key.Name}, st, &rv)
	return err
}

// countMake counts a making of image. The caller holds f.mu.
func (f *Fake) countMake(image string) {
	if f.base.makes == nil {
		f.base.makes = map[string]int{}
	}
	f.base.makes[image]++
}
