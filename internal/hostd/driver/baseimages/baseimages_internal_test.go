package baseimages

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
)

func digest(b string) string {
	sum := sha256.Sum256([]byte(b))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// testHost is a host of nothing mounted and no loop device, whose
// unmounts and detaches tests read back.
type testHost struct {
	host
	unmounted, detached []string
}

func newTestHost(t *testing.T) *testHost {
	dir := t.TempDir()
	h := &testHost{}
	h.host = host{
		mountinfo: filepath.Join(dir, "mountinfo"),
		sysBlock:  filepath.Join(dir, "sys-block"),
		unmount:   func(p string) error { h.unmounted = append(h.unmounted, p); return nil },
		detachLoop: func(d string) error {
			h.detached = append(h.detached, d)
			return nil
		},
	}
	write(t, h.mountinfo, "")
	if err := os.MkdirAll(h.sysBlock, 0o755); err != nil {
		t.Fatal(err)
	}
	return h
}

// TestListHashesWhatItDidNotMake: an image with no record, as an operator
// made one, is hashed and recorded with no source; an image whose record
// matches it is listed from the record, its source kept; one replaced
// since its record, or whose record is lost, is hashed again, its source
// no longer known. Files that are no image (a making's, a record, a
// lock) are not listed.
func TestListHashesWhatItDidNotMake(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	d, err := newDriver(Config{Dir: dir}, newTestHost(t).host)
	if err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(dir, "ubuntu-24.04.raw"), "made by hand")
	write(t, filepath.Join(dir, "drivertest.raw.guestbin"), "a sum")
	write(t, filepath.Join(dir, "debian-12.lock"), "")
	list := func() []driver.BaseImage {
		t.Helper()
		got, err := d.List(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := list(); len(got) != 1 || got[0] != (driver.BaseImage{Name: "ubuntu-24.04", Digest: digest("made by hand")}) {
		t.Fatalf("listed %v", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "ubuntu-24.04.json")); err != nil {
		t.Errorf("no record of the image hashed: %v", err)
	}

	// Made by the driver: its record, with its source, is what is listed.
	write(t, filepath.Join(dir, "debian-13.raw"), "made")
	fi, err := os.Stat(filepath.Join(dir, "debian-13.raw"))
	if err != nil {
		t.Fatal(err)
	}
	if err := d.record("debian-13", fi, record{Digest: "sha256:recorded", Source: "https://example.com/d13#sha256=00"}); err != nil {
		t.Fatal(err)
	}
	if got := list(); len(got) != 2 || got[0] != (driver.BaseImage{Name: "debian-13", Digest: "sha256:recorded", Source: "https://example.com/d13#sha256=00"}) {
		t.Fatalf("listed %v", got)
	}

	// Replaced by hand since.
	write(t, filepath.Join(dir, "debian-13.raw"), "replaced by hand")
	if got := list(); len(got) != 2 || got[0] != (driver.BaseImage{Name: "debian-13", Digest: digest("replaced by hand")}) {
		t.Fatalf("listed %v", got)
	}
	// Its record lost: the same digest, from the image.
	if err := os.Remove(filepath.Join(dir, "debian-13.json")); err != nil {
		t.Fatal(err)
	}
	if got := list(); len(got) != 2 || got[0] != (driver.BaseImage{Name: "debian-13", Digest: digest("replaced by hand")}) {
		t.Fatalf("listed %v", got)
	}
}

// TestTheDriverSweepsWhatAMakingCutShortLeft: opened, the driver undoes
// what makings cut short left in its directory: each work directory's
// mounts unmounted, deepest first, and the loop devices on its files
// detached, before the directory goes; an image made and not put in place
// goes. A making running, which holds its name's lock, is left alone, and
// so is one so new it has no name yet; so are the images, mounts and loop
// devices of anything else.
func TestTheDriverSweepsWhatAMakingCutShortLeft(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	h := newTestHost(t)
	cut := filepath.Join(dir, ".making.cut")
	write(t, filepath.Join(cut, "name"), "debian-13")
	write(t, filepath.Join(cut, "image.raw"), "half made")
	running := filepath.Join(dir, ".making.running")
	write(t, filepath.Join(running, "name"), "ubuntu-26.04")
	write(t, filepath.Join(running, "image.raw"), "being made")
	old := filepath.Join(dir, ".making.old")
	write(t, filepath.Join(old, "image"), "no name, cut short long ago")
	if err := os.Chtimes(old, time.Now().Add(-2*time.Hour), time.Now().Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	young := filepath.Join(dir, ".making.young")
	if err := os.MkdirAll(young, 0o700); err != nil {
		t.Fatal(err) // a making that has not written its name yet
	}
	write(t, filepath.Join(dir, ".made-ubuntu-22.04-123"), "made, not put in place")
	write(t, filepath.Join(dir, "ubuntu-24.04.raw"), "an image")
	write(t, h.mountinfo, ""+
		"22 1 0:21 / / rw - ext4 /dev/sda1 rw\n"+
		"40 22 7:0 / "+cut+"/root rw - ext4 /dev/loop0p1 rw\n"+
		"41 40 0:5 / "+cut+"/root/dev rw - devtmpfs udev rw\n"+
		"42 41 0:6 / "+cut+"/root/dev/pts rw - devpts devpts rw\n"+
		"43 22 7:1 / "+running+"/root rw - ext4 /dev/loop1p1 rw\n"+
		"44 22 0:7 / /mnt/other rw - ext4 /dev/sdb1 rw\n")
	write(t, filepath.Join(h.sysBlock, "loop0", "loop", "backing_file"), cut+"/image.raw (deleted)\n")
	write(t, filepath.Join(h.sysBlock, "loop1", "loop", "backing_file"), running+"/image.raw\n")
	write(t, filepath.Join(h.sysBlock, "loop2", "loop", "backing_file"), "/var/tmp/pool.img\n")
	if err := os.MkdirAll(filepath.Join(h.sysBlock, "loop3"), 0o755); err != nil {
		t.Fatal(err) // not attached: no backing_file
	}

	// The running making's lock, held as its making holds it.
	holder, err := newDriver(Config{Dir: t.TempDir()}, h.host)
	if err != nil {
		t.Fatal(err)
	}
	holder.dir = dir
	unlock, err := holder.lock(t.Context(), "ubuntu-26.04")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()

	if _, err := newDriver(Config{Dir: dir}, h.host); err != nil {
		t.Fatal(err)
	}
	if want := []string{cut + "/root/dev/pts", cut + "/root/dev", cut + "/root"}; !slices.Equal(h.unmounted, want) {
		t.Errorf("unmounted %v, want %v", h.unmounted, want)
	}
	if !slices.Equal(h.detached, []string{"/dev/loop0"}) {
		t.Errorf("detached %v, want /dev/loop0", h.detached)
	}
	for path, want := range map[string]bool{cut: false, old: false, filepath.Join(dir, ".made-ubuntu-22.04-123"): false, running: true, young: true, filepath.Join(dir, "ubuntu-24.04.raw"): true} {
		if _, err := os.Stat(path); (err == nil) != want {
			t.Errorf("%s there: %v, want %v", path, err == nil, want)
		}
	}
}

// TestDeleteTakesTheImageAndItsRecord: Delete removes an image and its
// record; one not there is no error.
func TestDeleteTakesTheImageAndItsRecord(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	d, err := newDriver(Config{Dir: dir}, newTestHost(t).host)
	if err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(dir, "debian-13.raw"), "made")
	if _, err := d.List(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := d.Delete(t.Context(), "debian-13"); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{"debian-13.raw", "debian-13.json"} {
		if _, err := os.Stat(filepath.Join(dir, f)); err == nil {
			t.Errorf("%s left", f)
		}
	}
}
