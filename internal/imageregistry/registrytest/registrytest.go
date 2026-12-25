// Package registrytest is an OCI registry in memory for tests, of what
// internal/imageregistry calls: it answers as zot does, and holds images'
// manifests but none of their layers.
package registrytest

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// Username and Password sign in to every Registry.
const (
	Username = "tower-builder"
	Password = "canary-registry-Zk41"
)

// Registry is the registry. Host is its host:port, over plain HTTP.
type Registry struct {
	Host string

	mu sync.Mutex
	// tags are each repository's tags and the manifest each names;
	// manifests, each repository's, by digest.
	tags      map[string]map[string]digest.Digest
	manifests map[string]map[digest.Digest][]byte
	fail      func(*http.Request) bool
	deletes   []string
}

// New starts a registry the test ends.
func New(t *testing.T) *Registry {
	t.Helper()
	r := &Registry{tags: map[string]map[string]digest.Digest{}, manifests: map[string]map[digest.Digest][]byte{}}
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)
	r.Host = strings.TrimPrefix(srv.URL, "http://")
	return r
}

// Layer is a layer of the name and size: two of one name are one blob.
func Layer(name string, size int64) ocispec.Descriptor {
	return ocispec.Descriptor{MediaType: ocispec.MediaTypeImageLayerGzip, Digest: digest.FromString("layer " + name), Size: size}
}

// Push holds an image of layers in repository under tags, as the digest d,
// or its manifest's own when d is empty, and returns that.
func (r *Registry) Push(repository string, d digest.Digest, tags []string, layers ...ocispec.Descriptor) digest.Digest {
	b, err := json.Marshal(ocispec.Manifest{
		MediaType: ocispec.MediaTypeImageManifest, Layers: layers,
		Config: ocispec.Descriptor{MediaType: ocispec.MediaTypeImageConfig, Digest: digest.FromString(fmt.Sprint("config ", d, layers))},
	})
	if err != nil {
		panic(err)
	}
	return r.PushManifest(repository, d, tags, b)
}

// PushManifest is Push of a manifest as it is.
func (r *Registry) PushManifest(repository string, d digest.Digest, tags []string, manifest []byte) digest.Digest {
	if d == "" {
		d = digest.FromBytes(manifest)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.tags[repository] == nil {
		r.tags[repository], r.manifests[repository] = map[string]digest.Digest{}, map[digest.Digest][]byte{}
	}
	r.manifests[repository][d] = manifest
	for _, t := range tags {
		r.tags[repository][t] = d
	}
	return d
}

// Holds reports whether repository holds the manifest d.
func (r *Registry) Holds(repository string, d digest.Digest) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.manifests[repository][d] != nil
}

// Lose has repository no longer hold the image d, as a registry restored
// from before it was pushed.
func (r *Registry) Lose(repository string, d digest.Digest) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.drop(repository, d)
}

// drop drops the image d and its tags. The caller holds r.mu.
func (r *Registry) drop(repository string, d digest.Digest) {
	delete(r.manifests[repository], d)
	maps.DeleteFunc(r.tags[repository], func(_ string, of digest.Digest) bool { return of == d })
}

// Deletes are the references deleted, as repository@reference, in order.
func (r *Registry) Deletes() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.deletes)
}

// Fail has the requests f says answered 500; nil fails none.
func (r *Registry) Fail(f func(*http.Request) bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fail = f
}

func (r *Registry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if u, p, _ := req.BasicAuth(); u != Username || p != Password {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if r.fail != nil && r.fail(req) {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	path := strings.TrimPrefix(req.URL.Path, "/v2/")
	if path == "_catalog" {
		page(w, req, "repositories", slices.Sorted(maps.Keys(r.tags)))
		return
	}
	if repository, ok := strings.CutSuffix(path, "/tags/list"); ok {
		if r.tags[repository] == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		page(w, req, "tags", slices.Sorted(maps.Keys(r.tags[repository])))
		return
	}
	repository, reference, ok := strings.Cut(path, "/manifests/")
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	d, byTag := r.tags[repository][reference]
	if !byTag {
		d = digest.Digest(reference)
	}
	manifest, ok := r.manifests[repository][d]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if req.Method != http.MethodDelete {
		w.Header().Set("Docker-Content-Digest", d.String())
		_, _ = w.Write(manifest)
		return
	}
	if byTag {
		// zot would drop the tag alone, and nothing here asks it to.
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	r.drop(repository, d)
	r.deletes = append(r.deletes, repository+"@"+reference)
	w.WriteHeader(http.StatusAccepted)
}

// page answers a listing's page as n and last ask for it.
func page(w http.ResponseWriter, req *http.Request, field string, all []string) {
	if last := req.URL.Query().Get("last"); last != "" {
		i, _ := slices.BinarySearch(all, last)
		all = all[min(i+1, len(all)):]
	}
	if n, err := strconv.Atoi(req.URL.Query().Get("n")); err == nil && n < len(all) {
		all = all[:n]
		w.Header().Set("Link", fmt.Sprintf(`<%s?n=%d&last=%s>; rel="next"`, req.URL.Path, n, all[n-1]))
	}
	_ = json.NewEncoder(w).Encode(map[string][]string{field: all})
}
