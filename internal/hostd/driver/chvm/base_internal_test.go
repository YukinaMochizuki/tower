package chvm

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestABlankDiskIsWrittenOnlyFromTheImageOfItsDigest: a blank disk is
// written from its base image; given a digest, only from an image of
// that digest: another fails and leaves the disk blank (its first block
// zeros), so the next start writes it again. A disk not blank is left
// alone.
func TestABlankDiskIsWrittenOnlyFromTheImageOfItsDigest(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	image := filepath.Join(dir, "debian-13.raw")
	content := bytes.Repeat([]byte("base image "), blockSize/4) // over two blocks
	if err := os.WriteFile(image, content, 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(content)
	digest := "sha256:" + hex.EncodeToString(sum[:])
	disk := func() string {
		t.Helper()
		p := filepath.Join(t.TempDir(), "disk")
		if err := os.WriteFile(p, make([]byte, 4*blockSize), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	first := func(p string) []byte {
		t.Helper()
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		return b[:blockSize]
	}

	stale := disk()
	err := writeBase(stale, image, "sha256:made-before")
	if err == nil || !strings.Contains(err.Error(), "is "+digest+", not sha256:made-before") {
		t.Errorf("writing from an image of another digest: %v", err)
	}
	if !allZero(first(stale)) {
		t.Error("a disk written from an image of another digest is not blank")
	}

	for _, want := range []string{digest, ""} {
		d := disk()
		if err := writeBase(d, image, want); err != nil {
			t.Fatalf("digest %q: %v", want, err)
		}
		b, err := os.ReadFile(d)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(b[:len(content)], content) {
			t.Errorf("digest %q: the disk holds not the image", want)
		}
	}

	// Not blank: left alone, whatever the image.
	written := disk()
	if err := os.WriteFile(written, append([]byte("a booted disk"), make([]byte, 4*blockSize)...), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeBase(written, image, "sha256:made-before"); err != nil {
		t.Errorf("a disk not blank: %v", err)
	}
}
