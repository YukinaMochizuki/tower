package apiserver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/conditions"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/resource"
	"github.com/YukinaMochizuki/tower/internal/authz"
	"github.com/YukinaMochizuki/tower/internal/controller"
	"github.com/YukinaMochizuki/tower/internal/store"
)

// Internal records of base images (records.go).
const (
	// baseImageBaselineKind holds, per target and base image, the first
	// digest the target's status showed of the image (baseImageBaseline).
	baseImageBaselineKind = "BaseImageBaseline"
	// baseImageBackoffKind holds, per BaseImage, how its makings failed in
	// a row and when it is made again (baseImageBackoff).
	baseImageBackoffKind = "BaseImageBackoff"
)

// BaseImageRetryFirst and BaseImageRetryMax bound the wait before a base
// image whose making failed is made again, as a golden's
// (docs/decisions/failures.md).
const (
	BaseImageRetryFirst = GoldenRetryFirst
	BaseImageRetryMax   = GoldenRetryMax
)

// baseImageObjectName names the BaseImage of image on target: both names
// joined, dots made dashes, or a hash of them where that is no name.
func baseImageObjectName(target, image string) string {
	n := target + "-" + strings.ReplaceAll(image, ".", "-")
	if validName(n) {
		return n
	}
	sum := sha256.Sum256([]byte(target + "/" + image))
	return "bi-" + hex.EncodeToString(sum[:])[:20]
}

// targetBaseImages are the BaseImages of a target, by image.
func (s *Server) targetBaseImages(ctx context.Context, target string) (map[string]*targetsv1alpha1.BaseImage, error) {
	all, err := listTyped[*targetsv1alpha1.BaseImage](ctx, s, registry.BaseImage, "")
	if err != nil {
		return nil, err
	}
	out := map[string]*targetsv1alpha1.BaseImage{}
	for _, b := range all {
		if b.GetSpec().GetTarget() == target {
			out[b.GetSpec().GetImage()] = b
		}
	}
	return out, nil
}

// baseImageSpec is the BaseImage spec of a declared image: tower keeps an
// image it finds on a host and did not make, so a golden built of it keeps
// its hash until an operator removes it (docs/decisions/base-images.md).
func baseImageSpec(target string, d DeclaredBaseImage, attempt int64) *targetsv1alpha1.BaseImageSpec {
	return &targetsv1alpha1.BaseImageSpec{
		Target: target, Image: d.Name, Url: d.URL, Sha256: d.SHA256, Packages: slices.Clone(d.Packages),
		KeepFound: true, Attempt: attempt,
	}
}

// baseImageBackoff is how one BaseImage's makings failed.
type baseImageBackoff struct {
	// Generation is the BaseImage's generation whose failure was counted
	// last; Source what it asked for. Another source starts afresh.
	Generation int64     `json:"generation"`
	Source     string    `json:"source"`
	Failures   int       `json:"failures"`
	FailedAt   time.Time `json:"failedAt"`
	RetryAt    time.Time `json:"retryAt"`
	Reason     string    `json:"reason"`
}

func baseImageBackoffKey(name string) store.Key {
	return store.Key{Kind: baseImageBackoffKind, Name: name}
}

// reconcileBaseImages keeps a target's BaseImages: on a hostd target one
// per image tower declares, of its pin, made again past a failure once its
// backoff has passed; none on any other target, nor on one gone or being
// deleted, whose hostd then deletes the images it made.
func (s *Server) reconcileBaseImages(ctx context.Context, key controller.Key) error {
	have, err := s.targetBaseImages(ctx, key.Name)
	if err != nil {
		return err
	}
	t, live, err := s.liveTarget(ctx, key.Name)
	if err != nil {
		return err
	}
	want := map[string]DeclaredBaseImage{}
	if live && t.GetSpec().GetHostd() != nil {
		for _, d := range s.declared() {
			want[d.Name] = d
		}
	}
	var waits []error
	for _, image := range slices.Sorted(maps.Keys(have)) {
		b := have[image]
		if _, ok := want[image]; ok {
			continue
		}
		if _, err := s.backend(registry.BaseImage).Delete(s.system(ctx), resource.Key{Name: b.GetMetadata().GetName()}, nil); err != nil && !isNotFound(err) {
			return err
		}
		if err := s.deleteRecord(ctx, baseImageBackoffKey(b.GetMetadata().GetName())); err != nil {
			return err
		}
	}
	for _, image := range slices.Sorted(maps.Keys(want)) {
		if err := s.keepBaseImage(ctx, t, want[image], have[image]); errors.Is(err, controller.ErrWaiting) {
			waits = append(waits, err)
		} else if err != nil {
			return err
		}
	}
	return errors.Join(waits...)
}

// keepBaseImage makes or changes the BaseImage of d on t, b if there is
// one: of d's pin, owned by t, and asking for another making once a failed
// one's backoff has passed.
func (s *Server) keepBaseImage(ctx context.Context, t *targetsv1alpha1.Target, d DeclaredBaseImage, b *targetsv1alpha1.BaseImage) error {
	target := t.GetMetadata().GetName()
	name := baseImageObjectName(target, d.Name)
	attempt := b.GetSpec().GetAttempt()
	st := b.GetStatus()
	if b != nil && st.GetObservedGeneration() == b.GetMetadata().GetGeneration() && b.GetSpec().GetUrl() == d.URL && b.GetSpec().GetSha256() == d.SHA256 {
		switch st.GetPhase() {
		case targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_READY:
			if err := s.deleteRecord(ctx, baseImageBackoffKey(name)); err != nil {
				return err
			}
		case targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_FAILED:
			bo, err := s.baseImageFailed(ctx, b)
			if err != nil {
				return err
			}
			if s.clock.Now().Before(bo.RetryAt) {
				return nil // the resync looks again
			}
			s.log.Info("making a base image again past its backoff", "target", target, "image", d.Name, "failures", bo.Failures)
			attempt++
		}
	}
	spec := baseImageSpec(target, d, attempt)
	var err error
	switch {
	case b == nil:
		// Made, never applied over one a racing reconcile made; its target
		// owns it, so the garbage collector takes it with the target.
		_, err = s.backend(registry.BaseImage).Create(s.system(ctx), &targetsv1alpha1.BaseImage{
			Metadata: &metav1.ObjectMeta{Name: name, OwnerReferences: []*metav1.OwnerReference{ownedBy(registry.Target, t)}},
			Spec:     spec,
		})
	case !proto.Equal(b.GetSpec(), spec):
		err = s.setBaseImageSpec(ctx, b, spec)
	}
	if connect.CodeOf(err) == connect.CodeAlreadyExists || connect.CodeOf(err) == connect.CodeAborted {
		return fmt.Errorf("base image %s: %w: %w", name, controller.ErrWaiting, err)
	}
	return err
}

// setBaseImageSpec writes spec as b's, b as read: a write that lost a race
// is Aborted.
func (s *Server) setBaseImageSpec(ctx context.Context, b *targetsv1alpha1.BaseImage, spec *targetsv1alpha1.BaseImageSpec) error {
	want := proto.Clone(b).(*targetsv1alpha1.BaseImage)
	want.Spec, want.Status = spec, nil
	_, err := s.backend(registry.BaseImage).Apply(s.system(ctx), want)
	return err
}

// retryBaseImage asks for b to be made again now, if its making failed:
// its failures forgotten and another attempt raised. It reports whether
// it did.
func (s *Server) retryBaseImage(ctx context.Context, b *targetsv1alpha1.BaseImage, by authz.Caller) (bool, error) {
	st := b.GetStatus()
	if st.GetPhase() != targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_FAILED || st.GetObservedGeneration() != b.GetMetadata().GetGeneration() {
		return false, nil
	}
	if err := s.deleteRecord(ctx, baseImageBackoffKey(b.GetMetadata().GetName())); err != nil {
		return false, err
	}
	spec := proto.Clone(b.GetSpec()).(*targetsv1alpha1.BaseImageSpec)
	spec.Attempt++
	if err := s.setBaseImageSpec(ctx, b, spec); err != nil {
		return false, err
	}
	s.log.Info("making a base image again on request", "target", spec.GetTarget(), "image", spec.GetImage(), "attempt", spec.GetAttempt(), "by", by.String())
	return true, nil
}

// baseImageFailed counts the failure of b's current generation, once, and
// says when it is made again.
func (s *Server) baseImageFailed(ctx context.Context, b *targetsv1alpha1.BaseImage) (baseImageBackoff, error) {
	key := baseImageBackoffKey(b.GetMetadata().GetName())
	var bo baseImageBackoff
	if _, err := s.getRecord(ctx, key, &bo); err != nil {
		return bo, err
	}
	gen, source := b.GetMetadata().GetGeneration(), b.GetSpec().GetUrl()+"#sha256="+b.GetSpec().GetSha256()
	if bo.Generation == gen && bo.Source == source {
		return bo, nil
	}
	// The target's status says when it is made again.
	defer enqueue(s.targetCtrl, controller.Key{Name: b.GetSpec().GetTarget()})
	if bo.Source != source {
		bo = baseImageBackoff{}
	}
	wait := BaseImageRetryFirst
	for range bo.Failures {
		if wait *= 2; wait >= BaseImageRetryMax {
			wait = BaseImageRetryMax
			break
		}
	}
	bo.Generation, bo.Source = gen, source
	bo.Failures++
	bo.FailedAt = s.clock.Now()
	bo.RetryAt, bo.Reason = bo.FailedAt.Add(wait), b.GetStatus().GetMessage()
	s.log.Warn("a base image's making failed", "target", b.GetSpec().GetTarget(), "image", b.GetSpec().GetImage(),
		"failures", bo.Failures, "retry_at", bo.RetryAt, "reason", bo.Reason)
	return bo, s.putRecord(ctx, key, bo)
}

// offeredBaseImages are the base images target t offers: on a hostd
// target every one tower declares; on a hangar target those of them its
// base_images map names, and, once its provider has reported (none
// included: base_images_known), whose Image hangar has.
func (s *Server) offeredBaseImages(t *targetsv1alpha1.Target) []string {
	names := s.declaredBaseImageNames()
	h := t.GetSpec().GetHangar()
	if h == nil {
		return names
	}
	reported, known := t.GetStatus().GetBaseImages(), t.GetStatus().GetBaseImagesKnown()
	return slices.DeleteFunc(names, func(n string) bool {
		_, mapped := h.GetBaseImages()[n]
		return !mapped || (known && !slices.ContainsFunc(reported, func(b *targetsv1alpha1.OfferedBaseImage) bool { return b.GetName() == n }))
	})
}

// baseImageRefusal says why a machine of base image name is refused on t,
// "" when t offers it. With no target (a project not placed yet), it is
// refused unless tower declares it.
func (s *Server) baseImageRefusal(t *targetsv1alpha1.Target, name string) string {
	if t == nil {
		if _, ok := s.declaredBaseImage(name); ok {
			return ""
		}
		return fmt.Sprintf("tower declares no base image %q; it declares %s", name, strings.Join(s.declaredBaseImageNames(), ", "))
	}
	offered := s.offeredBaseImages(t)
	if slices.Contains(offered, name) {
		return ""
	}
	has := strings.Join(offered, ", ")
	if has == "" {
		has = "none"
	}
	return fmt.Sprintf("target %s has no base image %q; it has %s", t.GetMetadata().GetName(), name, has)
}

// baseImageChecked says when a machine waiting for its base image, or
// refused one, is looked at again.
const baseImageChecked = "checked again when the target's base images change"

// baseImageInputs sets inputs.base_image_digest to the digest of its base
// image on t, and returns the digest its golden hashes
// (machineGoldenHash): "" for one at the image's baseline on t. Until t
// has the image, wait says why.
func (s *Server) baseImageInputs(ctx context.Context, t *targetsv1alpha1.Target, inputs *envv1alpha1.MachineInputs) (hashed, wait string, err error) {
	name, target := inputs.GetBaseImage(), t.GetMetadata().GetName()
	i := slices.IndexFunc(t.GetStatus().GetBaseImages(), func(b *targetsv1alpha1.OfferedBaseImage) bool { return b.GetName() == name })
	if i < 0 {
		return "", fmt.Sprintf("target %s has not said it has base image %s yet; %s", target, name, baseImageChecked), nil
	}
	img := t.GetStatus().GetBaseImages()[i]
	if img.GetDigest() == "" {
		return "", fmt.Sprintf("base image %s is not on target %s yet: %s; %s", name, target, img.GetMessage(), baseImageChecked), nil
	}
	inputs.BaseImageDigest = img.GetDigest()
	baseline, err := s.baseImageBaseline(ctx, target, name, img.GetDigest())
	if err != nil {
		return "", "", err
	}
	return hashedBaseImageDigest(img.GetDigest(), baseline), "", nil
}

// offeredFromBaseImages is what a hostd target's status says of its base
// images, from its BaseImages: each declared one, with the digest of the
// image the host holds, whatever its phase, so a machine of it is made
// while a new pin is made or after its making failed; and, when it is not
// READY as asked, why.
func (s *Server) offeredFromBaseImages(ctx context.Context, target string) ([]*targetsv1alpha1.OfferedBaseImage, error) {
	have, err := s.targetBaseImages(ctx, target)
	if err != nil {
		return nil, err
	}
	var out []*targetsv1alpha1.OfferedBaseImage
	for _, name := range s.declaredBaseImageNames() {
		b := have[name]
		o := &targetsv1alpha1.OfferedBaseImage{Name: name, Message: "to be made"}
		st := b.GetStatus()
		o.Digest, o.Source = st.GetDigest(), st.GetSource()
		held := ""
		if o.Digest != "" {
			held = "; the host holds the image made before"
		}
		switch {
		case b == nil:
		case st.GetPhase() == targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_READY && st.GetObservedGeneration() == b.GetMetadata().GetGeneration():
			o.Message = ""
		case st.GetPhase() == targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_FAILED:
			var bo baseImageBackoff
			if _, err := s.getRecord(ctx, baseImageBackoffKey(b.GetMetadata().GetName()), &bo); err != nil {
				return nil, err
			}
			o.Message = "its making failed: " + st.GetMessage()
			if !bo.RetryAt.IsZero() {
				o.Message = failureMessage(o.Message, bo.FailedAt, "made again at", bo.RetryAt)
			}
			o.Message += held
		default:
			o.Message = "being made" + held
		}
		out = append(out, o)
	}
	return out, nil
}

// baseImageBaseline is a baseImageBaselineKind record. A machine golden
// of the base image at this digest hashes by the image's name alone
// (docs/decisions/base-images.md).
type baseImageBaseline struct {
	Digest string `json:"digest"`
}

func baseImageBaselineKey(target, name string) store.Key {
	return store.Key{Kind: baseImageBaselineKind, Name: target + "/" + name}
}

// recordBaseImageBaselines records the baseline of each base image t's
// status shows a digest of and has none yet: the first digest tower saw.
func (s *Server) recordBaseImageBaselines(ctx context.Context, t *targetsv1alpha1.Target, offered []*targetsv1alpha1.OfferedBaseImage) error {
	for _, b := range offered {
		if b.GetDigest() == "" {
			continue
		}
		if _, err := s.baseImageBaseline(ctx, t.GetMetadata().GetName(), b.GetName(), b.GetDigest()); err != nil {
			return err
		}
	}
	return nil
}

// baseImageBaseline is the baseline digest of base image name on target,
// digest itself if it has none yet, which it then records.
func (s *Server) baseImageBaseline(ctx context.Context, target, name, digest string) (string, error) {
	var baseline string
	err := changeRecord(ctx, s, baseImageBaselineKey(target, name), func(r *baseImageBaseline) bool {
		if r.Digest != "" {
			baseline = r.Digest
			return false
		}
		r.Digest, baseline = digest, digest
		return true
	})
	return baseline, err
}

// hashedBaseImageDigest is the digest a machine golden of a base image at
// digest hashes: none at its baseline.
func hashedBaseImageDigest(digest, baseline string) string {
	if digest == baseline {
		return ""
	}
	return digest
}

// baseImageChanged reports whether golden in was built of another base
// image than the one now at digest, hashed as hashed: one that carries a
// digest, of another; one that carries none, when the image's digest is
// past its baseline.
func baseImageChanged(in *envv1alpha1.MachineInputs, digest, hashed string) bool {
	if have := in.GetBaseImageDigest(); have != "" {
		return digest != "" && have != digest
	}
	return hashed != ""
}

// forgetBaseImageBaselines deletes the baselines of a target gone.
func (s *Server) forgetBaseImageBaselines(ctx context.Context, target string) error {
	objs, _, err := s.store.List(ctx, store.ListOptions{Kind: baseImageBaselineKind})
	if err != nil {
		return err
	}
	for _, o := range objs {
		if strings.HasPrefix(o.Name, target+"/") {
			if err := s.deleteRecord(ctx, o.Key); err != nil {
				return err
			}
		}
	}
	return nil
}

// validateBaseImage checks a BaseImage, which tower's base image
// controller alone writes (authz's systemKinds).
func validateBaseImage(ctx context.Context, s *Server, _ authz.Caller, _, obj proto.Message) error {
	b := obj.(*targetsv1alpha1.BaseImage)
	spec := b.GetSpec()
	switch {
	case spec.GetTarget() == "":
		return invalid("spec.target is required")
	case !baseImageNameRE.MatchString(spec.GetImage()):
		return invalid("spec.image %q is no base image name", spec.GetImage())
	case spec.GetUrl() == "" || !sha256Hex.MatchString(spec.GetSha256()):
		return invalid("spec.url and spec.sha256 (64 lowercase hex digits) are required")
	}
	return s.requireLive(ctx, registry.Target, "", spec.GetTarget())
}

// baseImageTarget maps a BaseImage to its target.
func baseImageTarget(_ context.Context, o store.Object) []controller.Key {
	var b targetsv1alpha1.BaseImage
	if proto.Unmarshal(o.Data, &b) != nil {
		return nil
	}
	return []controller.Key{{Name: b.GetSpec().GetTarget()}}
}

// machinesWaitingOnTarget are the machines placed on a target whose base
// image it lacks or is making: a change of its base images is what they
// wait for.
func (s *Server) machinesWaitingOnTarget(ctx context.Context, o store.Object) []controller.Key {
	machines, err := listTyped[*envv1alpha1.Machine](ctx, s, registry.Machine, "")
	if err != nil {
		return nil
	}
	var keys []controller.Key
	for _, m := range machines {
		st := m.GetStatus()
		if st.GetTarget() != o.Name || st.GetInstance() != "" {
			continue
		}
		if r := readyReason(st); r == machineWaitingForBaseImage || r == machineUnknownBaseImage {
			keys = append(keys, controller.Key{Project: m.GetMetadata().GetProject(), Name: m.GetMetadata().GetName()})
		}
	}
	return keys
}

// baseImageNameRE is a base image's name, as hostd's drivers take it;
// sha256Hex a sha256 as BaseImageSpec has it.
var (
	baseImageNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	sha256Hex       = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// readyReason is the reason of a machine's Ready.
func readyReason(st *envv1alpha1.MachineStatus) string {
	return conditions.Find(st.GetConditions(), MachineReady).GetReason()
}

// The reasons of a machine's Ready while its base image is not there.
const (
	machineWaitingForBaseImage = "WaitingForBaseImage"
	machineUnknownBaseImage    = "UnknownBaseImage"
)
