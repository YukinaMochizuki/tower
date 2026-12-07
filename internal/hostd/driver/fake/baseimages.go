package fake

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
)

// NoSuchSum is a sha256 no file has: a base image of it fails to be made,
// as a download that does not match its sum does.
var NoSuchSum = strings.Repeat("0", 64)

type baseImages struct{ h *Host }

func (b baseImages) List(context.Context) ([]driver.BaseImage, error) {
	var out []driver.BaseImage
	err := b.h.read("baseImages.List", func() error {
		for _, img := range b.h.st.BaseImages {
			out = append(out, *img)
		}
		return nil
	})
	slices.SortFunc(out, func(x, y driver.BaseImage) int { return strings.Compare(x.Name, y.Name) })
	return out, err
}

// Make makes the image at once, its digest of its source and of how many
// were made before it, so an image made again is another. A spec of
// NoSuchSum fails, leaving the image held as it was.
func (b baseImages) Make(ctx context.Context, spec driver.BaseImageSpec) (driver.BaseImage, error) {
	b.h.mu.Lock()
	hold := b.h.holdMakes
	b.h.mu.Unlock()
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return driver.BaseImage{}, ctx.Err()
		}
	}
	var made driver.BaseImage
	err := b.h.change("baseImages.Make", func() error {
		if spec.SHA256 == NoSuchSum {
			return fmt.Errorf("making base image %s: %s does not match its sha256", spec.Name, spec.URL)
		}
		b.h.st.BaseImagesMade++
		sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00%s\x00%d", spec.Name, spec.Source(), b.h.st.BaseImagesMade))
		made = driver.BaseImage{Name: spec.Name, Digest: "sha256:" + hex.EncodeToString(sum[:]), Source: spec.Source()}
		if b.h.st.BaseImages == nil {
			b.h.st.BaseImages = map[string]*driver.BaseImage{}
		}
		b.h.st.BaseImages[spec.Name] = &made
		return nil
	})
	return made, err
}

func (b baseImages) Delete(_ context.Context, name string) error {
	return b.h.change("baseImages.Delete", func() error {
		delete(b.h.st.BaseImages, name)
		return nil
	})
}

// baseImageDigest is the digest of the base image of the name the host
// holds, "" for none. The caller holds h.mu.
func (h *Host) baseImageDigest(name string) string {
	if img := h.st.BaseImages[name]; img != nil {
		return img.Digest
	}
	return ""
}

// PutBaseImage puts a base image on the host as found there, not made by
// the driver: an operator's, or one whose record was lost.
func (h *Host) PutBaseImage(img driver.BaseImage) {
	_ = h.change("", func() error {
		if h.st.BaseImages == nil {
			h.st.BaseImages = map[string]*driver.BaseImage{}
		}
		h.st.BaseImages[img.Name] = &img
		return nil
	})
}

// LoseBaseImageRecord loses what the host knew an image was made of, as
// a real host losing its record does: it is listed with the same digest
// and no source.
func (h *Host) LoseBaseImageRecord(name string) {
	_ = h.change("", func() error {
		if img := h.st.BaseImages[name]; img != nil {
			img.Source = ""
		}
		return nil
	})
}

// HoldBaseImages holds every Make, as a slow download does, until the
// returned release is called.
func (h *Host) HoldBaseImages() (release func()) {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := make(chan struct{})
	h.holdMakes = c
	return func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.holdMakes == c {
			h.holdMakes = nil
			close(c)
		}
	}
}
