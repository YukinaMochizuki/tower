// Package imageregistry is a client of an OCI registry's API for what tower
// needs to prune its own: what it holds, what each image is made of, and
// deleting one. It pulls no layer and pushes nothing, and it decides nothing
// (docs/decisions/images.md).
package imageregistry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// ErrNotFound is a repository or an image the registry does not hold.
var ErrNotFound = errors.New("not in the registry")

const (
	requestTimeout = time.Minute
	// maxBody bounds an answer read whole. The distribution spec has
	// registries take manifests of at least 4 MiB.
	maxBody  = 16 << 20
	pageSize = 1000
	// maxPages bounds a listing whose registry never says it ended.
	maxPages = 1000
)

const (
	dockerManifest = "application/vnd.docker.distribution.manifest.v2+json"
	dockerIndex    = "application/vnd.docker.distribution.manifest.list.v2+json"
)

// Client calls one registry, signing in to each request.
type Client struct {
	base               string
	username, password string
	http               *http.Client
}

// New is a client of the registry at host[:port].
func New(host, username, password string, plainHTTP bool) *Client {
	scheme := "https"
	if plainHTTP {
		scheme = "http"
	}
	return &Client{base: scheme + "://" + host, username: username, password: password, http: &http.Client{Timeout: requestTimeout}}
}

// Manifest is an image's manifest, or an index's.
type Manifest struct {
	Digest digest.Digest
	// Size is the manifest's own.
	Size uint64
	// Blobs are the config and the layers, in the manifest's order; none
	// for an index.
	Blobs []ocispec.Descriptor
	// Manifests are what an index lists.
	Manifests []ocispec.Descriptor
}

// Repositories lists every repository.
func (c *Client) Repositories(ctx context.Context) ([]string, error) {
	var all []string
	err := c.pages(ctx, "/v2/_catalog", func(b []byte) error {
		var page struct {
			Repositories []string `json:"repositories"`
		}
		err := json.Unmarshal(b, &page)
		all = append(all, page.Repositories...)
		return err
	})
	return all, err
}

// Tags lists a repository's tags; none for a repository not there.
func (c *Client) Tags(ctx context.Context, repository string) ([]string, error) {
	var all []string
	err := c.pages(ctx, "/v2/"+repository+"/tags/list", func(b []byte) error {
		var page struct {
			Tags []string `json:"tags"`
		}
		err := json.Unmarshal(b, &page)
		all = append(all, page.Tags...)
		return err
	})
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	return all, err
}

// Manifest reads the manifest reference, a tag or a digest, names.
func (c *Client) Manifest(ctx context.Context, repository, reference string) (Manifest, error) {
	accept := strings.Join([]string{ocispec.MediaTypeImageManifest, ocispec.MediaTypeImageIndex, dockerManifest, dockerIndex}, ", ")
	h, b, err := c.do(ctx, http.MethodGet, "/v2/"+repository+"/manifests/"+reference, accept)
	if err != nil {
		return Manifest{}, err
	}
	var body struct {
		Config    *ocispec.Descriptor  `json:"config"`
		Layers    []ocispec.Descriptor `json:"layers"`
		Manifests []ocispec.Descriptor `json:"manifests"`
	}
	if err := json.Unmarshal(b, &body); err != nil {
		return Manifest{}, fmt.Errorf("the manifest of %s %s: %w", repository, reference, err)
	}
	m := Manifest{Digest: digest.Digest(h.Get("Docker-Content-Digest")), Size: uint64(len(b)), Manifests: body.Manifests}
	if m.Digest == "" {
		m.Digest = digest.FromBytes(b)
	}
	if err := m.Digest.Validate(); err != nil {
		return Manifest{}, fmt.Errorf("the digest of %s %s: %w", repository, reference, err)
	}
	if body.Config != nil {
		m.Blobs = append(m.Blobs, *body.Config)
	}
	m.Blobs = append(m.Blobs, body.Layers...)
	return m, nil
}

// Delete deletes an image from a repository, with every tag of it there.
// One not there is deleted already.
func (c *Client) Delete(ctx context.Context, repository string, d digest.Digest) error {
	_, _, err := c.do(ctx, http.MethodDelete, "/v2/"+repository+"/manifests/"+d.String(), "")
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	return err
}

// pages reads a listing page by page, as the registry's Link headers say.
func (c *Client) pages(ctx context.Context, path string, read func([]byte) error) error {
	next := fmt.Sprintf("%s?n=%d", path, pageSize)
	for range maxPages {
		h, b, err := c.do(ctx, http.MethodGet, next, "application/json")
		if err != nil {
			return err
		}
		if err := read(b); err != nil {
			return fmt.Errorf("listing %s: %w", path, err)
		}
		query, ok := nextPage(h.Get("Link"))
		if !ok {
			return nil
		}
		next = path + "?" + query
	}
	return fmt.Errorf("listing %s: the registry says there is more after %d pages", path, maxPages)
}

// nextPage is the query of a Link header's next page, whose path is the
// listing's own.
func nextPage(link string) (string, bool) {
	target, rel, ok := strings.Cut(link, ">")
	if !ok || !strings.Contains(rel, `rel="next"`) {
		return "", false
	}
	u, err := url.Parse(strings.TrimPrefix(strings.TrimSpace(target), "<"))
	if err != nil || u.RawQuery == "" {
		return "", false
	}
	return u.RawQuery, true
}

func (c *Client) do(ctx context.Context, method, path, accept string) (http.Header, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, nil)
	if err != nil {
		return nil, nil, err
	}
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	req.SetBasicAuth(c.username, c.password)
	res, err := c.http.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(res.Body, maxBody+1))
	switch {
	case err != nil:
		return nil, nil, fmt.Errorf("%s %s: %w", method, path, err)
	case res.StatusCode == http.StatusNotFound:
		return nil, nil, fmt.Errorf("%s %s: %w", method, path, ErrNotFound)
	case res.StatusCode/100 != 2:
		return nil, nil, fmt.Errorf("%s %s: the registry answered %s", method, path, res.Status)
	case len(b) > maxBody:
		return nil, nil, fmt.Errorf("%s %s: the answer is larger than %d bytes", method, path, maxBody)
	}
	return res.Header, b, nil
}
