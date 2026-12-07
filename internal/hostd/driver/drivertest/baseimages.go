package drivertest

import (
	"slices"
	"strings"
	"testing"

	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
)

// RunBaseImages is the base images driver's contract: an image made is
// listed with its digest and source, once; a making that fails leaves the
// image held as it was, made again replaces it once whole; an image whose
// record is lost is listed with the same digest and no source; Delete
// takes it, and deleting it again is no error. Each test makes and deletes
// an image of its own name.
func RunBaseImages(t *testing.T, h Harness) {
	if h.BaseImageSpec.URL == "" {
		t.Skip("no base image spec to make")
	}
	d := h.Drivers.BaseImages
	spec := h.BaseImageSpec
	spec.Name = name(t, "base")
	t.Cleanup(func() { _ = d.Delete(t.Context(), spec.Name) })
	listed := func() []driver.BaseImage {
		t.Helper()
		all, err := d.List(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var out []driver.BaseImage
		for _, b := range all {
			if b.Name == spec.Name {
				out = append(out, b)
			}
		}
		return out
	}

	made, err := d.Make(t.Context(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if made.Name != spec.Name || !strings.HasPrefix(made.Digest, "sha256:") || len(made.Digest) != len("sha256:")+64 || made.Source != spec.Source() {
		t.Errorf("made %v, want its name, a sha256 digest and source %s", made, spec.Source())
	}
	if got := listed(); !slices.Equal(got, []driver.BaseImage{made}) {
		t.Errorf("listed %v, want %v once", got, made)
	}

	// A making that fails leaves the image as it was.
	bad := spec
	bad.SHA256 = strings.Repeat("0", 64)
	if _, err := d.Make(t.Context(), bad); err == nil {
		t.Error("a making of a file that does not match its sha256 succeeded")
	}
	if got := listed(); !slices.Equal(got, []driver.BaseImage{made}) {
		t.Errorf("after a failed making, listed %v, want %v as it was", got, made)
	}

	// Its record lost: the same digest, no source, from the image.
	if h.LoseBaseImageRecord != nil {
		h.LoseBaseImageRecord(t, spec.Name)
		if got := listed(); !slices.Equal(got, []driver.BaseImage{{Name: spec.Name, Digest: made.Digest}}) {
			t.Errorf("its record lost, listed %v, want digest %s and no source", got, made.Digest)
		}
	}

	// Made again, of the same spec: replaced, listed once.
	again, err := d.Make(t.Context(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if again.Source != spec.Source() || !strings.HasPrefix(again.Digest, "sha256:") {
		t.Errorf("made again %v", again)
	}
	if got := listed(); !slices.Equal(got, []driver.BaseImage{again}) {
		t.Errorf("made again, listed %v, want %v once", got, again)
	}

	for range 2 {
		if err := d.Delete(t.Context(), spec.Name); err != nil {
			t.Fatal(err)
		}
	}
	if got := listed(); len(got) != 0 {
		t.Errorf("deleted, listed %v", got)
	}
}
