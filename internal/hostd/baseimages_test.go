package hostd_test

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/conditions"
	"github.com/YukinaMochizuki/tower/internal/apiserver"
	"github.com/YukinaMochizuki/tower/internal/client"
	"github.com/YukinaMochizuki/tower/internal/hostd"
	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
	"github.com/YukinaMochizuki/tower/internal/hostd/driver/fake"
	"github.com/YukinaMochizuki/tower/internal/hostd/hostdtest"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// baseImagesOf waits until the target's BaseImages say what ok accepts,
// and returns them by image.
func baseImagesOf(t *testing.T, w *hostdtest.World, what string, ok func(map[string]*targetsv1alpha1.BaseImage) bool) map[string]*targetsv1alpha1.BaseImage {
	t.Helper()
	var got map[string]*targetsv1alpha1.BaseImage
	testutil.Eventually(t, what, func() (bool, string) {
		res, err := w.Env.AsSystem().List(t.Context(), registry.BaseImage, client.ListOptions{})
		if err != nil {
			return false, err.Error()
		}
		got = map[string]*targetsv1alpha1.BaseImage{}
		for _, o := range res.Items {
			if b := o.(*targetsv1alpha1.BaseImage); b.GetSpec().GetTarget() == target {
				got[b.GetSpec().GetImage()] = b
			}
		}
		return ok(got), fmt.Sprint(got)
	})
	return got
}

// ready says the BaseImage of the image is READY for its generation.
func ready(m map[string]*targetsv1alpha1.BaseImage, image string) bool {
	b := m[image]
	return b.GetStatus().GetPhase() == targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_READY && b.GetStatus().GetObservedGeneration() == b.GetMetadata().GetGeneration()
}

// TestAFreshHostMakesTheBaseImagesTowerAsksFor: on a host with no base
// images, hostd makes each tower's BaseImages ask for, with no operator
// step, and says what it made: each READY with its digest and source;
// the target's status lists all five with their digests. One deleted on
// the host is made again.
func TestAFreshHostMakesTheBaseImagesTowerAsksFor(t *testing.T) {
	w := hostdtest.New(t, hostdtest.Options{})
	got := baseImagesOf(t, w, "the five base images made", func(m map[string]*targetsv1alpha1.BaseImage) bool {
		for _, d := range apiserver.DeclaredBaseImages() {
			if !ready(m, d.Name) {
				return false
			}
		}
		return true
	})
	held, err := w.Fake.Drivers().BaseImages.List(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range apiserver.DeclaredBaseImages() {
		st := got[d.Name].GetStatus()
		if !strings.HasPrefix(st.GetDigest(), "sha256:") || st.GetSource() != d.Source() || st.GetMessage() != "" {
			t.Errorf("base image %s reported as %v", d.Name, st)
		}
		if !slicesContain(held, driver.BaseImage{Name: d.Name, Digest: st.GetDigest(), Source: d.Source()}) {
			t.Errorf("the host holds %v, not %s as reported", held, d.Name)
		}
	}
	testutil.Eventually(t, "the target's status listing them with their digests", func() (bool, string) {
		o, err := w.Env.AsSystem().Get(t.Context(), registry.Target, client.Key{Name: target})
		if err != nil {
			return false, err.Error()
		}
		list := o.(*targetsv1alpha1.Target).GetStatus().GetBaseImages()
		n := 0
		for _, b := range list {
			if b.GetDigest() == got[b.GetName()].GetStatus().GetDigest() && b.GetDigest() != "" {
				n++
			}
		}
		return n == 5, fmt.Sprint(list)
	})

	// An image deleted on the host, as an operator deletes one, is made
	// again at hostd's next look, as its BaseImage still asks.
	if err := w.Fake.Drivers().BaseImages.Delete(t.Context(), "ubuntu-22.04"); err != nil {
		t.Fatal(err)
	}
	before := got["ubuntu-22.04"].GetStatus().GetDigest()
	baseImagesOf(t, w, "ubuntu-22.04 made again once deleted", func(m map[string]*targetsv1alpha1.BaseImage) bool {
		return ready(m, "ubuntu-22.04") && m["ubuntu-22.04"].GetStatus().GetDigest() != before
	})
}

func slicesContain(list []driver.BaseImage, img driver.BaseImage) bool {
	for _, b := range list {
		if b == img {
			return true
		}
	}
	return false
}

// TestAHostKeepsWhatItFoundAndMakesAnOldPinAgain: a base image hostd
// finds on its host and did not make is kept, as the BaseImage says
// (keep_found), its digest reported with no source; one it made of
// another pin is made again.
func TestAHostKeepsWhatItFoundAndMakesAnOldPinAgain(t *testing.T) {
	state := filepath.Join(t.TempDir(), "host.json")
	h, err := fake.New(fake.Options{Path: state})
	if err != nil {
		t.Fatal(err)
	}
	h.PutBaseImage(driver.BaseImage{Name: "ubuntu-24.04", Digest: "sha256:found"})
	h.PutBaseImage(driver.BaseImage{Name: "debian-13", Digest: "sha256:old-pin", Source: "https://example.com/old.qcow2#sha256=00"})
	w := hostdtest.New(t, hostdtest.Options{StatePath: state})
	got := baseImagesOf(t, w, "ubuntu-24.04 kept, debian-13 made again", func(m map[string]*targetsv1alpha1.BaseImage) bool {
		return ready(m, "ubuntu-24.04") && ready(m, "debian-13") && m["debian-13"].GetStatus().GetDigest() != "sha256:old-pin"
	})
	if st := got["ubuntu-24.04"].GetStatus(); st.GetDigest() != "sha256:found" || st.GetSource() != "" {
		t.Errorf("the base image found on the host is reported as %v", st)
	}
	if st := got["debian-13"].GetStatus(); !strings.HasPrefix(st.GetSource(), "https://cloud.debian.org/") {
		t.Errorf("the base image of an older pin was made again of %q", st.GetSource())
	}
}

// heldNames are the names of the base images the host holds.
func heldNames(t *testing.T, w *hostdtest.World) string {
	t.Helper()
	held, err := w.Fake.Drivers().BaseImages.List(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, b := range held {
		names = append(names, b.Name)
	}
	return fmt.Sprint(names)
}

// TestAMadeBaseImageNoBaseImageNamesGoesPastTheGrace: a base image the
// host made that no BaseImage names, as one tower no longer declares, is
// deleted by the sweep once it has gone unnamed for the sweep's grace,
// and not before: an empty or partial list, as a store restored shows,
// does not take it at once. A found one no BaseImage names stays.
func TestAMadeBaseImageNoBaseImageNamesGoesPastTheGrace(t *testing.T) {
	for _, grace := range []time.Duration{time.Hour, time.Nanosecond} {
		t.Run(grace.String(), func(t *testing.T) {
			state := filepath.Join(t.TempDir(), "host.json")
			h, err := fake.New(fake.Options{Path: state})
			if err != nil {
				t.Fatal(err)
			}
			h.PutBaseImage(driver.BaseImage{Name: "centos-9", Digest: "sha256:centos", Source: "https://example.com/centos.qcow2#sha256=00"})
			h.PutBaseImage(driver.BaseImage{Name: "drivertest", Digest: "sha256:mine"})
			w := hostdtest.New(t, hostdtest.Options{StatePath: state, Host: func(c *hostd.Config) { c.SweepGrace = grace }})
			for range 2 {
				if err := w.Host.Sweep(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			names := heldNames(t, w)
			if !strings.Contains(names, "drivertest") {
				t.Errorf("the found image no BaseImage names was swept: %s", names)
			}
			if gone := !strings.Contains(names, "centos-9"); gone != (grace < time.Second) {
				t.Errorf("unnamed for two sweeps within a grace of %v, centos-9 gone: %v (%s)", grace, gone, names)
			}
		})
	}
}

// TestAFailedMakingWaitsForTowersNextAttempt: a making that fails is
// reported FAILED with why, and is not tried again for the same spec,
// whatever time passes on the host: hostd makes it again only once tower
// asks for another attempt.
func TestAFailedMakingWaitsForTowersNextAttempt(t *testing.T) {
	var release func()
	w := hostdtest.New(t, hostdtest.Options{Fake: func(h *fake.Host) {
		release = h.HoldBaseImages()
		h.Fail("baseImages.Make", errors.New("sha256 mismatch"))
	}})
	defer release()
	baseImagesOf(t, w, "a base image being made", func(m map[string]*targetsv1alpha1.BaseImage) bool {
		for _, b := range m {
			if b.GetStatus().GetPhase() == targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_MAKING && b.GetStatus().GetMessage() == "being made" {
				return true
			}
		}
		return false
	})
	release()
	got := baseImagesOf(t, w, "debian-13's making failed", func(m map[string]*targetsv1alpha1.BaseImage) bool {
		return m["debian-13"].GetStatus().GetPhase() == targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_FAILED
	})
	if msg := got["debian-13"].GetStatus().GetMessage(); msg != "sha256 mismatch" {
		t.Errorf("a failed making says %q", msg)
	}
	w.Fake.Fail("baseImages.Make", nil)
	// A change of its status alone has hostd look at it again, for the
	// same spec: it leaves it as it is.
	st := proto.Clone(got["debian-13"].GetStatus()).(*targetsv1alpha1.BaseImageStatus)
	st.Message = "looked at again"
	if _, err := w.Env.AsSystem().UpdateStatus(t.Context(), registry.BaseImage, client.Key{Name: got["debian-13"].GetMetadata().GetName()}, st, nil); err != nil {
		t.Fatal(err)
	}
	w.Env.WaitSettled(w.Host.Status)
	if st := baseImagesOf(t, w, "", func(map[string]*targetsv1alpha1.BaseImage) bool { return true })["debian-13"].GetStatus(); st.GetPhase() != targetsv1alpha1.BaseImagePhase_BASE_IMAGE_PHASE_FAILED || st.GetMessage() != "looked at again" {
		t.Fatalf("a failed making was tried again with no attempt asked for: %v", st)
	}
	b := proto.Clone(got["debian-13"]).(*targetsv1alpha1.BaseImage)
	b.Spec.Attempt++
	b.Metadata.ResourceVersion = 0
	if _, err := w.Env.AsSystem().Apply(t.Context(), registry.BaseImage, b); err != nil {
		t.Fatal(err)
	}
	baseImagesOf(t, w, "debian-13 made at tower's next attempt", func(m map[string]*targetsv1alpha1.BaseImage) bool { return ready(m, "debian-13") })
}

// TestAVMBootsOnlyTheBaseImageTowerHashed: a VM whose instance names its
// base image's digest starts only from an image of that digest: the host
// holding another (made again since tower read it), its start fails and
// says why.
func TestAVMBootsOnlyTheBaseImageTowerHashed(t *testing.T) {
	w := hostdtest.New(t, hostdtest.Options{})
	got := baseImagesOf(t, w, "ubuntu-24.04 made", func(m map[string]*targetsv1alpha1.BaseImage) bool { return ready(m, "ubuntu-24.04") })
	vm := func(name, digest string) *envv1alpha1.InstanceSpec {
		return &envv1alpha1.InstanceSpec{
			Target: target, Kind: envv1alpha1.InstanceKind_INSTANCE_KIND_VM, Image: "ubuntu-24.04", BaseImageDigest: digest,
			Network: "", Alias: name, Resources: &envv1alpha1.Resources{Cpu: "1", Memory: "1Gi", Disk: "4Gi"},
		}
	}
	w.Apply(t, "pinned", vm("pinned", got["ubuntu-24.04"].GetStatus().GetDigest()))
	w.WaitPhase(t, "pinned", envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING)
	w.Apply(t, "stale", vm("stale", "sha256:made-before"))
	testutil.Eventually(t, "the VM of another digest failing to start", func() (bool, string) {
		c := conditions.Find(w.Instance(t, "stale").GetStatus().GetConditions(), hostd.InstanceReady)
		return strings.Contains(c.GetMessage(), `is "`+got["ubuntu-24.04"].GetStatus().GetDigest()+`", not sha256:made-before`), fmt.Sprint(c)
	})
}
