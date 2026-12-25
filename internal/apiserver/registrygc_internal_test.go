package apiserver

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	"google.golang.org/protobuf/types/known/timestamppb"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
)

// TestPlanRegistry: what a look at the registry lets go, of images whose
// layers are of 10 each, over a budget of 30 brought down to 20.
func TestPlanRegistry(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	image := func(name, layers string) *registryImage {
		im := &registryImage{digest: digest.FromString(name), box: true, blobs: map[digest.Digest]uint64{}, tags: map[string][]string{"web/box": {name}}}
		for _, l := range strings.Fields(layers) {
			d := digest.FromString("layer " + l)
			im.blobs[d] = 10
		}
		return im
	}
	// golden is a READY golden of the image last used that many days ago.
	golden := func(name string, days int) *envv1alpha1.Golden {
		return &envv1alpha1.Golden{
			Metadata: &metav1.ObjectMeta{Project: "web", Name: name, CreateTime: timestamppb.New(now.AddDate(-1, 0, 0))},
			Status:   &envv1alpha1.GoldenStatus{Phase: envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY, LastUseTime: timestamppb.New(now.AddDate(0, 0, -days))},
		}
	}
	type named map[string][]*envv1alpha1.Golden
	system := image("system", "s1 s2")
	system.box = false
	for name, tc := range map[string]struct {
		images     []*registryImage
		goldens    named
		others     []string
		referenced []string
		unnamed    map[string]unnamedImage
		usage      uint64
		gone       []string
		evict      []string
		short      bool
	}{
		"layers shared count once": {
			images:  []*registryImage{image("a", "base 1"), image("b", "base 2")},
			goldens: named{"a": {golden("a", 9)}, "b": {golden("b", 8)}},
			usage:   30,
		},
		"the least recently used first": {
			images:  []*registryImage{image("a", "1 2"), image("b", "3 4")},
			goldens: named{"a": {golden("a", 1)}, "b": {golden("b", 2)}},
			usage:   40, evict: []string{"b"},
		},
		"by the last use of any of its goldens": {
			images:  []*registryImage{image("a", "1 2"), image("b", "3 4")},
			goldens: named{"a": {golden("a", 2)}, "b": {golden("b", 1), golden("b2", 90)}},
			usage:   40, evict: []string{"a"},
		},
		"none of its goldens may be in use": {
			images:  []*registryImage{image("a", "1 2"), image("b", "3 4")},
			goldens: named{"a": {golden("a", 2)}, "b": {golden("b", 90), golden("b2", 90)}}, referenced: []string{"web/b2"},
			usage: 40, evict: []string{"a"},
		},
		"nor may a box name it by its tag": {
			images:  []*registryImage{image("a", "1 2"), image("b", "3 4")},
			goldens: named{"a": {golden("a", 2)}, "b": {golden("b", 90)}}, others: []string{"web/box:b"},
			usage: 40, evict: []string{"a"},
		},
		"what the unnamed free counts first": {
			images:  []*registryImage{image("a", "1 2"), image("old", "3 4")},
			goldens: named{"a": {golden("a", 90)}}, unnamed: map[string]unnamedImage{"old": {Since: now.Add(-RegistryUnnamedKeptFor)}},
			usage: 40, gone: []string{"old"},
		},
		"unnamed images free their share in time": {
			images:  []*registryImage{image("a", "1 2"), image("under a", "1"), image("b", "3 4"), image("under b", "3")},
			goldens: named{"a": {golden("a", 2)}, "b": {golden("b", 1)}},
			usage:   40, evict: []string{"a"},
		},
		"unnamed images are enough": {
			images:  []*registryImage{image("a", "1 2"), image("old", "3 4")},
			goldens: named{"a": {golden("a", 90)}},
			usage:   40,
		},
		"system images count and stay": {
			images:  []*registryImage{system, image("a", "1 2")},
			goldens: named{"a": {golden("a", 1)}},
			usage:   40, evict: []string{"a"},
		},
		"too little unused": {
			images:  []*registryImage{image("a", "1 2 3"), image("b", "4")},
			goldens: named{"a": {golden("a", 1)}, "b": {golden("b", 1)}}, referenced: []string{"web/a"},
			usage: 40, evict: []string{"b"}, short: true,
		},
	} {
		images, names := map[digest.Digest]*registryImage{}, registryNames{goldens: map[digest.Digest][]*envv1alpha1.Golden{}, others: map[string]bool{}, referenced: map[string]bool{}}
		called := map[digest.Digest]string{}
		for _, im := range tc.images {
			images[im.digest] = im
		}
		for _, n := range []string{"a", "b", "old", "under a", "under b", "system"} {
			called[digest.FromString(n)] = n
		}
		for n, g := range tc.goldens {
			names.goldens[digest.FromString(n)] = g
		}
		for _, n := range tc.others {
			names.others[n] = true
		}
		for _, n := range tc.referenced {
			names.referenced[n] = true
		}
		unnamed := map[digest.Digest]unnamedImage{}
		for n, u := range tc.unnamed {
			unnamed[digest.FromString(n)] = u
		}
		p := planRegistry(images, names, unnamed, now, 30, 20)
		var gone, evict []string
		for _, im := range p.gone {
			gone = append(gone, called[im.digest])
		}
		for _, e := range p.evict {
			evict = append(evict, called[e.image.digest])
			if !p.unnamed[e.image.digest].Evicted {
				t.Errorf("%s: %s is not recorded evicted, so its image would stay another %v", name, called[e.image.digest], RegistryUnnamedKeptFor)
			}
		}
		if p.usage != tc.usage || !slices.Equal(gone, tc.gone) || !slices.Equal(evict, tc.evict) || p.short != tc.short {
			t.Errorf("%s: usage %d, gone %q, evicted %q, short %v; want %d, %q, %q, %v (unnamed %v)",
				name, p.usage, gone, evict, p.short, tc.usage, tc.gone, tc.evict, tc.short, slices.Collect(maps.Values(p.unnamed)))
		}
	}
}

// TestImageName: a reference names its image apart from the registry's host.
func TestImageName(t *testing.T) {
	t.Parallel()
	d := digest.FromString("x")
	for ref, want := range map[string]struct {
		repository, tag string
		d               digest.Digest
	}{
		"registry.example.com:5443/web/box@" + d.String():         {"web/box", "", d},
		"registry.example.com:5443/web/box:build-1":               {"web/box", "build-1", ""},
		"registry.example.com:5443/web/box:build-1@" + d.String(): {"web/box", "build-1", d},
		"registry.example.com:5443/web/box":                       {"web/box", "latest", ""},
		"":                                                        {},
	} {
		if repository, tag, got := imageName(ref); repository != want.repository || tag != want.tag || got != want.d {
			t.Errorf("%q: %q, %q, %q; want %+v", ref, repository, tag, got, want)
		}
	}
}
