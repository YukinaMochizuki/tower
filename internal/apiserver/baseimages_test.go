package apiserver_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apiserver"
	"github.com/YukinaMochizuki/tower/internal/client"
	"github.com/YukinaMochizuki/tower/internal/provider/fake"
	"github.com/YukinaMochizuki/tower/internal/store"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// declaredNames are the base images tower declares, in their order.
const declaredNames = "ubuntu-22.04, ubuntu-24.04, ubuntu-26.04, debian-12, debian-13"

// baseImages are the BaseImages of target t1, by image.
func (w *world) baseImages() map[string]*targetsv1alpha1.BaseImage {
	w.t.Helper()
	res, err := w.asSystem().generic.List(w.t.Context(), registry.BaseImage, client.ListOptions{})
	if err != nil {
		w.t.Fatal(err)
	}
	out := map[string]*targetsv1alpha1.BaseImage{}
	for _, o := range res.Items {
		if b := o.(*targetsv1alpha1.BaseImage); b.GetSpec().GetTarget() == "t1" {
			out[b.GetSpec().GetImage()] = b
		}
	}
	return out
}

// offered waits until target t1's status says of its base images what ok
// accepts, and returns them by name.
func (w *world) offered(what string, ok func(map[string]*targetsv1alpha1.OfferedBaseImage) bool) map[string]*targetsv1alpha1.OfferedBaseImage {
	w.t.Helper()
	var got map[string]*targetsv1alpha1.OfferedBaseImage
	testutil.Eventually(w.t, what, func() (bool, string) {
		o, err := w.get(registry.Target, "", "t1")
		if err != nil {
			w.t.Fatal(err)
		}
		got = map[string]*targetsv1alpha1.OfferedBaseImage{}
		for _, b := range o.(*targetsv1alpha1.Target).GetStatus().GetBaseImages() {
			got[b.GetName()] = b
		}
		return ok(got), fmt.Sprint(got)
	})
	return got
}

// allReady says every declared base image has a digest.
func allReady(m map[string]*targetsv1alpha1.OfferedBaseImage) bool {
	for _, n := range strings.Split(declaredNames, ", ") {
		if m[n].GetDigest() == "" {
			return false
		}
	}
	return true
}

// declaredWith are tower's base images, the one of the name changed.
func declaredWith(name string, change func(*apiserver.DeclaredBaseImage)) []apiserver.DeclaredBaseImage {
	out := apiserver.DeclaredBaseImages()
	for i := range out {
		if out[i].Name == name {
			change(&out[i])
		}
	}
	return out
}

// bumped is a declared image's pin bumped, as a new release.
func bumped(d *apiserver.DeclaredBaseImage) {
	d.URL += "?bumped"
	d.SHA256 = strings.Repeat("b", 64)
}

// TestTowerAsksAHostdTargetForEachBaseImage: tower writes one BaseImage
// per image it declares for a hostd target, of its pin, with ansible-core
// to install and images found on the host kept; the target's status lists
// each with the digest its hostd made, and tower records each first
// digest as the image's baseline as it sees it. A pin bumped changes the
// BaseImage, which the host makes again; an image no longer declared
// loses its BaseImage. A hangar target has none.
func TestTowerAsksAHostdTargetForEachBaseImage(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	got := w.offered("the target's five base images, each with its digest", allReady)
	if n := w.records("BaseImageBaseline"); n != 5 {
		t.Errorf("%d baselines recorded as the target first said its digests, want 5", n)
	}
	bis := w.baseImages()
	for _, d := range apiserver.DeclaredBaseImages() {
		b := bis[d.Name]
		spec := b.GetSpec()
		if spec.GetUrl() != d.URL || spec.GetSha256() != d.SHA256 || !slices.Equal(spec.GetPackages(), []string{"ansible-core"}) || !spec.GetKeepFound() {
			t.Errorf("the BaseImage of %s asks for %v", d.Name, spec)
		}
		if want := fake.BaseImageDigest(d.Name, d.Source(), 0); got[d.Name].GetDigest() != want || got[d.Name].GetSource() != d.Source() {
			t.Errorf("the target says %v of %s, want digest %s", got[d.Name], d.Name, want)
		}
	}

	w.srv.SetDeclaredBaseImages(declaredWith("debian-13", bumped)[1:])
	testutil.Eventually(t, "debian-13's BaseImage of its new pin, ubuntu-22.04's gone", func() (bool, string) {
		bis := w.baseImages()
		_, kept := bis["ubuntu-22.04"]
		return !kept && bis["debian-13"].GetSpec().GetSha256() == strings.Repeat("b", 64), fmt.Sprint(bis["debian-13"].GetSpec())
	})
	w.offered("debian-13 made of its new pin", func(m map[string]*targetsv1alpha1.OfferedBaseImage) bool {
		return strings.HasSuffix(m["debian-13"].GetSource(), "#sha256="+strings.Repeat("b", 64)) && len(m) == 4
	})

	h := newWorld(t, worldOption{hangar: true})
	h.waitSettled()
	if bis := h.baseImages(); len(bis) != 0 {
		t.Errorf("a hangar target has BaseImages %v", bis)
	}
}

// TestAFailedBaseImageIsMadeAgainPastItsBackoff: a base image whose
// making failed is not made again until its backoff has passed, 10
// minutes, then 20; the target says why and when it is made again; once
// it is made, its BaseImage is READY.
func TestAFailedBaseImageIsMadeAgainPastItsBackoff(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.offered("the target's base images", allReady)
	w.fake.FailBaseImage("debian-13", "sha256 mismatch")
	w.srv.SetDeclaredBaseImages(declaredWith("debian-13", bumped))
	got := w.offered("debian-13's making failed", func(m map[string]*targetsv1alpha1.OfferedBaseImage) bool {
		return strings.Contains(m["debian-13"].GetMessage(), "made again at")
	})
	if msg := got["debian-13"].GetMessage(); !strings.HasPrefix(msg, "its making failed: sha256 mismatch; failed at ") ||
		!strings.Contains(msg, "made again at "+w.clock.Now().Add(10*time.Minute).UTC().Format(time.RFC3339)) {
		t.Errorf("the target says %q of debian-13", msg)
	}
	makes := w.fake.BaseImageMakes("debian-13")
	w.advance(9 * time.Minute)
	if n := w.fake.BaseImageMakes("debian-13"); n != makes {
		t.Errorf("made again %d times within its backoff", n-makes)
	}
	w.advance(2 * time.Minute)
	testutil.Eventually(t, "debian-13 made again past its backoff", func() bool { return w.fake.BaseImageMakes("debian-13") == makes+1 })
	w.offered("its next try in 20 minutes", func(m map[string]*targetsv1alpha1.OfferedBaseImage) bool {
		return strings.Contains(m["debian-13"].GetMessage(), "made again at "+w.clock.Now().Add(20*time.Minute).UTC().Format(time.RFC3339))
	})

	w.fake.FailBaseImage("debian-13", "")
	w.advance(21 * time.Minute)
	// The target offers the image made before all along, its digest
	// included, and advance may return before the resync the time made due
	// is taken up: wait for the new pin made, as only the attempt raised
	// past the backoff makes it.
	w.offered("debian-13 made of its new pin", func(m map[string]*targetsv1alpha1.OfferedBaseImage) bool {
		return m["debian-13"].GetMessage() == "" && strings.HasSuffix(m["debian-13"].GetSource(), "#sha256="+strings.Repeat("b", 64))
	})
	if b := w.baseImages()["debian-13"]; b.GetStatus().GetPhase() != targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_READY || b.GetSpec().GetAttempt() != 2 {
		t.Errorf("debian-13's BaseImage is %v", b)
	}
}

// TestAMachineOfABaseImageTowerDoesNotDeclareIsRefusedAsItIsApplied: a
// machine naming a base image tower does not declare is refused as it is
// applied, saying which it declares, before any target has said what it
// has, and with no target placed; on a hangar target, one its map does
// not name, saying which the target has.
func TestAMachineOfABaseImageTowerDoesNotDeclareIsRefusedAsItIsApplied(t *testing.T) {
	t.Parallel()
	m := machine("centos")
	m.Spec.Blueprint.BaseImage = "centos-9"
	for name, opt := range map[string]worldOption{"placed": {}, "unplaced": {unplaced: true}} {
		w := newWorld(t, opt)
		_, err := w.asSystem().generic.Apply(t.Context(), registry.Machine, m)
		want := `has no base image "centos-9"; it has ` + declaredNames
		if name == "unplaced" {
			want = `tower declares no base image "centos-9"; it declares ` + declaredNames
		}
		if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(fmt.Sprint(err), want) {
			t.Errorf("%s: applying a machine of a base image tower does not declare: %v", name, err)
		}
	}

	w := newWorld(t, worldOption{hangar: true})
	tg := hangarTarget("t1")
	tg.Spec.GetHangar().BaseImages = map[string]string{"ubuntu-24.04": "ubuntu-24-04"}
	w.mustApply(registry.Target, tg)
	deb := machine("deb")
	deb.Spec.Blueprint.BaseImage = "debian-13"
	if _, err := w.asSystem().generic.Apply(t.Context(), registry.Machine, deb); connect.CodeOf(err) != connect.CodeFailedPrecondition ||
		!strings.Contains(err.Error(), `target t1 has no base image "debian-13"; it has ubuntu-24.04`) {
		t.Errorf("applying a machine of a base image its hangar target does not map: %v", err)
	}
}

// TestAMachineRefusedAsItIsPlacedIsLookedAtAgain: a machine applied
// before its project is placed, of a base image its target turns out not
// to offer, is FAILED as it is placed, saying which the target has and
// that it is checked again; once the target offers it, the machine is
// made, with no clock moving.
func TestAMachineRefusedAsItIsPlacedIsLookedAtAgain(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{unplaced: true, hangar: true})
	tg := hangarTarget("t1")
	tg.Spec.GetHangar().BaseImages = map[string]string{"ubuntu-24.04": "ubuntu-24-04"}
	w.mustApply(registry.Target, tg)
	deb := machine("deb")
	deb.Spec.Blueprint.BaseImage = "debian-13"
	w.mustApply(registry.Machine, deb)
	w.mustApply(registry.Placement, placement("web", "t1"))
	st := w.waitMachine("deb", envv1alpha1.MachinePhase_MACHINE_PHASE_FAILED).GetStatus()
	r := condition(st.GetConditions(), apiserver.MachineReady)
	if r.GetReason() != "UnknownBaseImage" || r.GetMessage() != `target t1 has no base image "debian-13"; it has ubuntu-24.04; checked again when the target's base images change` {
		t.Errorf("a machine placed on a target without its base image says %v", r)
	}
	if _, ok := w.instance("mc-deb"); ok {
		t.Error("an instance was made for a machine of a base image its target lacks")
	}

	w.fake.SetBaseImages([]*targetsv1alpha1.OfferedBaseImage{
		{Name: "ubuntu-24.04", Digest: "sha256:u"}, {Name: "debian-13", Digest: "sha256:d"},
	})
	if err := w.fake.Report(t.Context()); err != nil {
		t.Fatal(err)
	}
	tg.Spec.GetHangar().BaseImages["debian-13"] = "debian-13"
	w.mustApply(registry.Target, tg)
	w.waitMachine("deb", envv1alpha1.MachinePhase_MACHINE_PHASE_READY)
}

// trixie is a base image tower comes to declare, debian-14, which no
// host holds yet.
var trixie = apiserver.DeclaredBaseImage{
	Name: "debian-14", URL: "https://cloud.debian.org/images/cloud/forky/debian-14.qcow2", SHA256: strings.Repeat("c", 64), Packages: []string{"ansible-core"},
}

// TestAMachineWaitsForItsBaseImageToBeMade: a machine of a base image its
// target holds none of yet, being made, waits, PENDING, saying so and that
// it is checked again, makes no golden, and is made as soon as the image
// is, with no clock moving. The golden's builder is to boot the very
// digest tower read.
func TestAMachineWaitsForItsBaseImageToBeMade(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.offered("the target's base images", allReady)
	w.fake.HoldBaseImage("debian-14", true)
	w.srv.SetDeclaredBaseImages(append(apiserver.DeclaredBaseImages(), trixie))
	w.offered("debian-14 being made", func(m map[string]*targetsv1alpha1.OfferedBaseImage) bool {
		return m["debian-14"].GetMessage() == "being made" && m["debian-14"].GetDigest() == ""
	})
	m := machine("deb")
	m.Spec.Blueprint.BaseImage = "debian-14"
	w.mustApply(registry.Machine, m)
	var st *envv1alpha1.MachineStatus
	testutil.Eventually(t, "the machine saying it waits for its base image", func() (bool, string) {
		st = w.machine("deb").GetStatus()
		r := condition(st.GetConditions(), apiserver.MachineReady)
		return st.GetPhase() == envv1alpha1.MachinePhase_MACHINE_PHASE_PENDING && r.GetReason() == "WaitingForBaseImage" &&
			r.GetMessage() == "base image debian-14 is not on target t1 yet: being made; checked again when the target's base images change", r.String()
	})
	if st.GetGolden() != "" {
		t.Errorf("a machine waiting for its base image has golden %s", st.GetGolden())
	}

	release := w.holdGoldenPhases()
	t.Cleanup(release)
	w.fake.HoldBaseImage("debian-14", false)
	var builder *envv1alpha1.Instance
	testutil.Eventually(t, "the golden's builder made", func() bool {
		name := w.machine("deb").GetStatus().GetGolden()
		if name == "" {
			return false
		}
		g, ok := w.golden(name)
		if !ok {
			return false
		}
		builder, ok = w.instance("build-" + g.GetMetadata().GetName())
		return ok
	})
	want := fake.BaseImageDigest("debian-14", trixie.Source(), 0)
	if d := builder.GetSpec().GetBaseImageDigest(); d != want {
		t.Errorf("the builder boots base image digest %q, want %s", d, want)
	}
	release()
	g, _ := w.golden(w.waitMachine("deb", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetGolden())
	if in := g.GetSpec().GetMachine(); in.GetBaseImage() != "debian-14" || in.GetBaseImageDigest() != want {
		t.Errorf("the golden's inputs are %v", in)
	}
}

// TestAMachineIsMadeOfTheHeldImageWhileItsNewPinIsMadeOrFails: a pin
// bumped while the host holds the image made before leaves the target
// offering that image, its digest and why the new pin is not READY: a
// machine of it is made from the golden it had, at once, while the new
// pin is being made, and after its making failed.
func TestAMachineIsMadeOfTheHeldImageWhileItsNewPinIsMadeOrFails(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.offered("the target's base images", allReady)
	w.mustApply(registry.Machine, machine("k3s"))
	first := w.waitMachine("k3s", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetGolden()
	ubuntu := apiserver.DeclaredBaseImages()[1]
	held := fake.BaseImageDigest(ubuntu.Name, ubuntu.Source(), 0)

	w.fake.HoldBaseImage("ubuntu-24.04", true)
	w.srv.SetDeclaredBaseImages(declaredWith("ubuntu-24.04", bumped))
	w.offered("ubuntu-24.04 being made, the one made before held", func(m map[string]*targetsv1alpha1.OfferedBaseImage) bool {
		return m["ubuntu-24.04"].GetDigest() == held && m["ubuntu-24.04"].GetMessage() == "being made; the host holds the image made before"
	})
	w.mustApply(registry.Machine, machine("k3s-2"))
	if g := w.waitMachine("k3s-2", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetGolden(); g != first {
		t.Errorf("while its new pin is made, a machine is made from %s, want %s", g, first)
	}

	w.fake.FailBaseImage("ubuntu-24.04", "sha256 mismatch")
	w.fake.HoldBaseImage("ubuntu-24.04", false)
	w.offered("ubuntu-24.04's new pin failed, the one made before held", func(m map[string]*targetsv1alpha1.OfferedBaseImage) bool {
		msg := m["ubuntu-24.04"].GetMessage()
		return m["ubuntu-24.04"].GetDigest() == held && strings.HasPrefix(msg, "its making failed: sha256 mismatch; failed at ") &&
			strings.HasSuffix(msg, "; the host holds the image made before")
	})
	w.mustApply(registry.Machine, machine("k3s-3"))
	if g := w.waitMachine("k3s-3", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetGolden(); g != first {
		t.Errorf("after its new pin failed, a machine is made from %s, want %s", g, first)
	}
}

// TestAFailedBaseImageIsMadeAgainOnRequest: a base image whose making
// failed is made again at once when an admin asks RetryService, its
// backoff forgotten, with no clock moving; one not FAILED is left as it
// is. Neither workstream nor hostd may ask.
func TestAFailedBaseImageIsMadeAgainOnRequest(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.offered("the target's base images", allReady)
	w.fake.FailBaseImage("debian-13", "sha256 mismatch")
	w.srv.SetDeclaredBaseImages(declaredWith("debian-13", bumped))
	w.offered("debian-13's making failed", func(m map[string]*targetsv1alpha1.OfferedBaseImage) bool {
		return strings.Contains(m["debian-13"].GetMessage(), "made again at")
	})
	name := w.baseImages()["debian-13"].GetMetadata().GetName()
	retry := func(who string) (*envv1alpha1.RetryBaseImageResponse, error) {
		res, err := w.as(who).retry.RetryBaseImage(t.Context(), connect.NewRequest(&envv1alpha1.RetryBaseImageRequest{Name: name}))
		if err != nil {
			return nil, err
		}
		return res.Msg, nil
	}
	for _, who := range []string{workstream, hostd} {
		if _, err := retry(who); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Errorf("%s retrying a base image: %v, want permission denied", who, err)
		}
	}

	makes := w.fake.BaseImageMakes("debian-13")
	w.fake.FailBaseImage("debian-13", "")
	res, err := retry(admin)
	if err != nil || !res.GetRetried() {
		t.Fatalf("retrying a failed base image: %v, %v", res, err)
	}
	w.offered("debian-13 made again at once", func(m map[string]*targetsv1alpha1.OfferedBaseImage) bool {
		return m["debian-13"].GetMessage() == "" && strings.HasSuffix(m["debian-13"].GetSource(), strings.Repeat("b", 64))
	})
	if n := w.fake.BaseImageMakes("debian-13"); n != makes+1 {
		t.Errorf("made %d times on request, want once", n-makes)
	}
	if n := w.records("BaseImageBackoff"); n != 0 {
		t.Errorf("%d base image backoffs left after a retry made it", n)
	}
	if res, err := retry(admin); err != nil || res.GetRetried() {
		t.Errorf("retrying a base image not FAILED: %v, %v", res, err)
	}
}

// TestBaseImagesGoWithTheirTarget: a target's BaseImages are owned by it;
// one deleted from the store while no controller ran (a store restored)
// takes them once tower runs again.
func TestBaseImagesGoWithTheirTarget(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.offered("the target's base images", allReady)
	o, err := w.get(registry.Target, "", "t1")
	if err != nil {
		t.Fatal(err)
	}
	uid := o.(*targetsv1alpha1.Target).GetMetadata().GetUid()
	for image, b := range w.baseImages() {
		refs := b.GetMetadata().GetOwnerReferences()
		if len(refs) != 1 || refs[0].GetKind() != "Target" || refs[0].GetUid() != uid {
			t.Errorf("the BaseImage of %s is owned by %v, want target t1", image, refs)
		}
	}

	w.stopFake()
	w.stop()
	key := store.Key{Kind: registry.Target.Kind, Name: "t1"}
	sto, err := w.store.Get(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.store.Delete(t.Context(), key, sto.Revision); err != nil {
		t.Fatal(err)
	}
	w.serve()
	testutil.Eventually(t, "the gone target's BaseImages gone", func() (bool, string) {
		left := w.baseImages()
		return len(left) == 0, fmt.Sprint(len(left))
	})
}

// TestAHangarTargetReportingNoBaseImageOffersNone: a hangar target whose
// provider reported that hangar has none of the Images its map names
// offers none: a machine of one is refused, saying so, where before the
// report it was not.
func TestAHangarTargetReportingNoBaseImageOffersNone(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{hangar: true})
	tg := hangarTarget("t1")
	tg.Spec.GetHangar().BaseImages = map[string]string{"debian-13": "debian-13"}
	w.mustApply(registry.Target, tg)
	deb := machine("deb")
	deb.Spec.Blueprint.BaseImage = "debian-13"
	w.fake.SetBaseImages([]*targetsv1alpha1.OfferedBaseImage{})
	testutil.Eventually(t, "the target's report of no base image", func() (bool, string) {
		if err := w.fake.Report(t.Context()); err != nil {
			t.Fatal(err)
		}
		o, err := w.get(registry.Target, "", "t1")
		if err != nil {
			t.Fatal(err)
		}
		return o.(*targetsv1alpha1.Target).GetStatus().GetBaseImagesKnown(), ""
	})
	if _, err := w.asSystem().generic.Apply(t.Context(), registry.Machine, deb); connect.CodeOf(err) != connect.CodeFailedPrecondition ||
		!strings.Contains(err.Error(), `target t1 has no base image "debian-13"; it has none`) {
		t.Errorf("applying a machine on a hangar target that reported no base image: %v", err)
	}
}

// TestAMachineGoldenIsBuiltAgainOnceItsBaseImageIsMadeAgain: a golden of
// a base image at its first digest carries the digest but hashes as
// before digests were. Once the image is made again, a machine of the
// blueprint is made from that golden while the golden of the new digest
// is built, saying why; a machine made after is made from the new one.
// Made again once more, the golden is built again with no machine asking,
// at once: not after warm_settle, as a change at its repository's head
// is, though the blueprint tracks one.
func TestAMachineGoldenIsBuiltAgainOnceItsBaseImageIsMadeAgain(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{settings: &targetsv1alpha1.TargetSettings{IdleStopAfter: durationpb.New(1000 * time.Hour)}})
	w.fake.SetRemote(infraURL, "main", versions("1.30", "a"), "c1")
	w.mustApply(registry.Repository, repository("infra"))
	machine := trackingMachine
	w.mustApply(registry.Machine, machine("k3s"))
	before := w.waitMachine("k3s", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetGolden()
	first, _ := w.golden(before)
	ubuntu := apiserver.DeclaredBaseImages()[1]
	if d := first.GetSpec().GetMachine().GetBaseImageDigest(); d != fake.BaseImageDigest(ubuntu.Name, ubuntu.Source(), 0) {
		t.Errorf("the golden carries base image digest %q", d)
	}
	hash := first.GetSpec().GetMachine().GetBlueprintHash()

	// Held, the golden of the new digest is still being built as the
	// machine is made, whoever asked for it first.
	release := w.holdGoldenPhases()
	t.Cleanup(release)
	w.fake.RemakeBaseImage("ubuntu-24.04")
	w.offered("ubuntu-24.04 made again", func(m map[string]*targetsv1alpha1.OfferedBaseImage) bool {
		return m["ubuntu-24.04"].GetDigest() == fake.BaseImageDigest(ubuntu.Name, ubuntu.Source(), 1)
	})
	w.mustApply(registry.Machine, machine("k3s-3"))
	st := w.waitMachine("k3s-3", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus()
	if st.GetGolden() != before {
		t.Errorf("made from %s while the golden of its remade base image is built, want %s", st.GetGolden(), before)
	}
	stale := condition(st.GetConditions(), apiserver.MachineGoldenStale)
	if stale.GetReason() != "NewerGoldenBuilding" || !strings.Contains(stale.GetMessage(), "as its base image ubuntu-24.04 was made again") {
		t.Errorf("GoldenStale %v", stale)
	}
	release()
	newer := other(w.waitGoldens(hash, 2), before)
	if d := newer.GetSpec().GetMachine().GetBaseImageDigest(); d != fake.BaseImageDigest(ubuntu.Name, ubuntu.Source(), 1) {
		t.Errorf("the golden of the remade base image carries digest %q", d)
	}
	w.mustApply(registry.Machine, machine("k3s-4"))
	if g := w.waitMachine("k3s-4", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetGolden(); g != newer.GetMetadata().GetName() {
		t.Errorf("a machine made once it is ready is made from %s, want %s", g, newer.GetMetadata().GetName())
	}

	w.fake.RemakeBaseImage("ubuntu-24.04")
	w.offered("ubuntu-24.04 made again once more", func(m map[string]*targetsv1alpha1.OfferedBaseImage) bool {
		return m["ubuntu-24.04"].GetDigest() == fake.BaseImageDigest(ubuntu.Name, ubuntu.Source(), 2)
	})
	w.advance(10 * time.Minute) // within warm_settle, 30 minutes
	goldens := w.waitGoldens(hash, 3)
	if !slices.ContainsFunc(goldens, func(g *envv1alpha1.Golden) bool {
		return g.GetSpec().GetMachine().GetBaseImageDigest() == fake.BaseImageDigest(ubuntu.Name, ubuntu.Source(), 2)
	}) {
		t.Errorf("no golden built again with no machine asking is of the base image made again: %v", goldens)
	}
}

// TestASharedMachineOnHangarIsBuiltOfTheReportedDigest: on a hangar target
// that shares machines' memory, a shared machine's golden carries the
// digest the target reported of its base image, its builder is pinned to
// it, and the machine reserves its share: the pin and the share go
// together.
func TestASharedMachineOnHangarIsBuiltOfTheReportedDigest(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{hangar: true, settings: &targetsv1alpha1.TargetSettings{MachineMemoryReservedPercent: 50}})
	var want string
	for _, b := range hangarOffered() {
		if b.GetName() == "ubuntu-24.04" {
			want = b.GetDigest()
		}
	}
	release := w.holdGoldenPhases()
	t.Cleanup(release)
	w.mustApply(registry.Machine, sharedMachine("vm"))
	var builder *envv1alpha1.Instance
	testutil.Eventually(t, "the golden's builder made", func() bool {
		name := w.machine("vm").GetStatus().GetGolden()
		if name == "" {
			return false
		}
		var ok bool
		builder, ok = w.instance("build-" + name)
		return ok
	})
	if d := builder.GetSpec().GetBaseImageDigest(); d != want {
		t.Errorf("the builder boots base image digest %q, want the reported %s", d, want)
	}
	release()
	g, _ := w.golden(w.waitMachine("vm", envv1alpha1.MachinePhase_MACHINE_PHASE_READY).GetStatus().GetGolden())
	if d := g.GetSpec().GetMachine().GetBaseImageDigest(); d != want {
		t.Errorf("the golden carries base image digest %q, want %s", d, want)
	}
	if r := w.machineReserved("vm"); r != "2048Mi" {
		t.Errorf("the shared machine reserves %q, want 2048Mi", r)
	}
}
