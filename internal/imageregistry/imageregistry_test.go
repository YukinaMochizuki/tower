package imageregistry_test

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/opencontainers/go-digest"

	"github.com/YukinaMochizuki/tower/internal/imageregistry"
	"github.com/YukinaMochizuki/tower/internal/imageregistry/registrytest"
)

func client(r *registrytest.Registry) *imageregistry.Client {
	return imageregistry.New(r.Host, registrytest.Username, registrytest.Password, true)
}

// TestListingsAreReadToTheirEnd: a listing longer than a page is read
// whole, and a repository not there has no tags.
func TestListingsAreReadToTheirEnd(t *testing.T) {
	t.Parallel()
	r := registrytest.New(t)
	tags := make([]string, 2500)
	for i := range tags {
		tags[i] = fmt.Sprintf("build-%04d", i)
	}
	r.Push("web/box", "", tags)
	r.Push("tower/system", "", []string{"v1"})
	c := client(r)
	if got, err := c.Tags(t.Context(), "web/box"); err != nil || len(got) != len(tags) || got[2499] != tags[2499] {
		t.Errorf("%d tags, %v; want %d", len(got), err, len(tags))
	}
	if got, err := c.Repositories(t.Context()); err != nil || strings.Join(got, " ") != "tower/system web/box" {
		t.Errorf("repositories %v, %v", got, err)
	}
	if got, err := c.Tags(t.Context(), "gone/box"); err != nil || len(got) != 0 {
		t.Errorf("a repository not there has tags %v, %v", got, err)
	}
}

func TestAManifestSaysWhatTheImageIsMadeOf(t *testing.T) {
	t.Parallel()
	r := registrytest.New(t)
	base, top := registrytest.Layer("base", 100), registrytest.Layer("top", 7)
	d := r.Push("web/box", "", []string{"build-1"}, base, top)
	m, err := client(r).Manifest(t.Context(), "web/box", "build-1")
	if err != nil {
		t.Fatal(err)
	}
	if m.Digest != d || m.Size == 0 || len(m.Blobs) != 3 || m.Blobs[1].Digest != base.Digest || m.Blobs[2].Size != 7 {
		t.Errorf("the manifest is %+v, want %s of its config, base and top", m, d)
	}
	if _, err := client(r).Manifest(t.Context(), "web/box", digest.FromString("none").String()); !errors.Is(err, imageregistry.ErrNotFound) {
		t.Errorf("an image not there: %v, want ErrNotFound", err)
	}
}

// TestADeleteOfWhatIsGoneIsDone: deleting twice is no error; any other
// refusal is one, which does not quote the login.
func TestADeleteOfWhatIsGoneIsDone(t *testing.T) {
	t.Parallel()
	r := registrytest.New(t)
	d := r.Push("web/box", "", []string{"a", "b"})
	c := client(r)
	for range 2 {
		if err := c.Delete(t.Context(), "web/box", d); err != nil {
			t.Error(err)
		}
	}
	if tags, err := c.Tags(t.Context(), "web/box"); r.Holds("web/box", d) || len(tags) > 0 || err != nil {
		t.Errorf("the image is still there, by the tags %v, %v", tags, err)
	}
	r.Fail(func(*http.Request) bool { return true })
	err := c.Delete(t.Context(), "web/box", d)
	if err == nil || strings.Contains(err.Error(), registrytest.Password) {
		t.Errorf("a failed delete says %v", err)
	}
}
