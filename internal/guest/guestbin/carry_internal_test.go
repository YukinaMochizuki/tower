package guestbin

import (
	"bytes"
	"io"
	"path/filepath"
	"slices"
	"testing"
)

// TestACarryIsOnDiskWhenNothingIsLeftToSend: a round that changes nothing
// writes the trees to disk too, as a round before it may have been cut
// before it did; and only a tree that is there.
func TestACarryIsOnDiskWhenNothingIsLeftToSend(t *testing.T) {
	t.Parallel()
	there := t.TempDir()
	roots := carryRoots{there, filepath.Join(there, "gone")}
	var held, sent bytes.Buffer
	if err := roots.manifest(&held); err != nil {
		t.Fatal(err)
	}
	if err := roots.send(&held, &sent, io.Discard); err != nil {
		t.Fatal(err)
	}
	var synced []string
	done, err := roots.apply(&sent, func(dir string) error {
		synced = append(synced, dir)
		return nil
	})
	if err != nil || done.Changed != 0 || !slices.Equal(synced, []string{there}) {
		t.Errorf("a round with nothing to send: %+v, %v, written to disk %v; want only %s", done, err, synced, there)
	}
}
