// Package baseimages is the base images driver on a real host: a
// directory of raw disk images, NAME.raw each, which the VM driver (chvm)
// writes onto a VM's blank disk. Beside each is NAME.json, a cache of its
// digest and of what it was made of, which List computes again (with no
// source) when it is lost or no longer matches the image. Make runs
// make.sh, embedded, in a mount namespace and process group of its own.
package baseimages

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
)

//go:embed make.sh
var makeScript string

// Config is a base images driver's.
type Config struct {
	// Dir holds the base images, where chvm's BaseImages points.
	Dir string
}

// Driver is the base images driver.
type Driver struct {
	dir string
	// host is what the driver reads of the host and does to it; the real
	// host's, but in tests.
	host host
}

// host is how the driver finds and undoes what a making cut short left:
// the mounts and loop devices under its work directory.
type host struct {
	mountinfo  string
	sysBlock   string
	unmount    func(path string) error
	detachLoop func(dev string) error
}

var realHost = host{
	mountinfo: "/proc/self/mountinfo",
	sysBlock:  "/sys/block",
	unmount:   func(p string) error { return syscall.Unmount(p, syscall.MNT_DETACH) },
	detachLoop: func(dev string) error {
		if out, err := exec.Command("losetup", "-d", dev).CombinedOutput(); err != nil {
			return fmt.Errorf("losetup -d %s: %w: %s", dev, err, out)
		}
		return nil
	},
}

var _ driver.BaseImages = (*Driver)(nil)

// New returns the driver over cfg.Dir, making the directory, and sweeps
// what a making cut short left there (sweep).
func New(cfg Config) (*Driver, error) {
	return newDriver(cfg, realHost)
}

func newDriver(cfg Config, h host) (*Driver, error) {
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	// Readable by the VMs' launchers, whatever hostd's umask.
	if err := os.Chmod(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	d := &Driver{dir: cfg.Dir, host: h}
	return d, d.sweep()
}

// workPrefix names a making's work directory, where make.sh works and
// writes the image Make puts in place once made. madePrefix names a made
// image left beside the images rather than in a work directory, which the
// sweep removes too.
const (
	workPrefix = ".making."
	madePrefix = ".made-"
)

// sweep removes what makings cut short left in the directory, as a hostd
// killed outright leaves them: each work directory's mounts unmounted,
// deepest first, and the loop devices on its files detached, then the
// directory removed; each made image not put in place removed. A making
// running now holds its name's lock, and is left alone.
func (d *Driver) sweep() error {
	entries, err := os.ReadDir(d.dir)
	if err != nil {
		return err
	}
	var errs []error
	for _, e := range entries {
		p := filepath.Join(d.dir, e.Name())
		switch {
		case strings.HasPrefix(e.Name(), workPrefix) && e.IsDir():
			errs = append(errs, d.sweepWork(p, false))
		case strings.HasPrefix(e.Name(), madePrefix):
			if err := os.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// namelessGrace is how old a work directory with no name must be before
// the sweep takes it: a making writes its name at once.
const namelessGrace = time.Hour

// sweepWork undoes and removes one work directory; held says the caller
// holds its making's lock. One with no name yet is a making just started,
// whose lock it cannot know, unless it is older than a making takes to
// write its name.
func (d *Driver) sweepWork(dir string, held bool) error {
	lock, err := os.ReadFile(filepath.Join(dir, "name"))
	if errors.Is(err, fs.ErrNotExist) && !held {
		fi, err := os.Stat(dir)
		if err != nil || time.Since(fi.ModTime()) < namelessGrace {
			return nil
		}
	}
	if err == nil && !held {
		// Its making's lock, if it still runs.
		unlock, ok, err := d.tryLock(strings.TrimSpace(string(lock)))
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		defer unlock()
	}
	mounts, err := mountsUnder(d.host.mountinfo, dir)
	if err != nil {
		return err
	}
	for _, m := range mounts {
		if err := d.host.unmount(m); err != nil {
			return fmt.Errorf("unmounting %s: %w", m, err)
		}
	}
	loops, err := loopsUnder(d.host.sysBlock, dir)
	if err != nil {
		return err
	}
	for _, l := range loops {
		if err := d.host.detachLoop(l); err != nil {
			return err
		}
	}
	return os.RemoveAll(dir)
}

// mountsUnder are the mount points at or under dir, deepest first.
func mountsUnder(mountinfo, dir string) ([]string, error) {
	f, err := os.Open(mountinfo)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var out []string
	s := bufio.NewScanner(f)
	for s.Scan() {
		fields := strings.Fields(s.Text())
		if len(fields) < 5 {
			continue
		}
		mp := unescapeMount(fields[4])
		if mp == dir || strings.HasPrefix(mp, dir+"/") {
			out = append(out, mp)
		}
	}
	slices.SortFunc(out, func(a, b string) int { return strings.Count(b, "/") - strings.Count(a, "/") })
	return out, s.Err()
}

// unescapeMount reads a mount point as mountinfo writes it, its spaces,
// tabs, newlines and backslashes octal-escaped.
func unescapeMount(s string) string {
	r := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	return r.Replace(s)
}

// loopsUnder are the loop devices whose backing file is under dir.
func loopsUnder(sysBlock, dir string) ([]string, error) {
	entries, err := os.ReadDir(sysBlock)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), "loop") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(sysBlock, e.Name(), "loop", "backing_file"))
		if err != nil {
			continue // not attached
		}
		// The kernel says " (deleted)" of a file removed since.
		file := strings.TrimSuffix(strings.TrimSpace(string(b)), " (deleted)")
		if strings.HasPrefix(file, dir+"/") {
			out = append(out, "/dev/"+e.Name())
		}
	}
	return out, nil
}

// record is what NAME.json holds of NAME.raw: its digest and source, and
// the size and modification time it had then, which tell a record from
// one of an image replaced since by hand.
type record struct {
	Digest   string    `json:"digest"`
	Source   string    `json:"source,omitempty"`
	Size     int64     `json:"size"`
	Modified time.Time `json:"modified"`
}

// nameRE is a base image's name, as chvm takes it.
var nameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// List lists the images of the directory. One whose record is lost, or
// does not match it, is hashed again, with no source, and recorded unless
// a making of its name holds its lock.
func (d *Driver) List(ctx context.Context) ([]driver.BaseImage, error) {
	entries, err := os.ReadDir(d.dir)
	if err != nil {
		return nil, err
	}
	var out []driver.BaseImage
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), ".raw")
		if !ok || !e.Type().IsRegular() || !nameRE.MatchString(name) {
			continue
		}
		img, err := d.read(ctx, name)
		if errors.Is(err, fs.ErrNotExist) {
			continue // removed meanwhile
		}
		if err != nil {
			return nil, fmt.Errorf("base image %s: %w", name, err)
		}
		out = append(out, img)
	}
	slices.SortFunc(out, func(a, b driver.BaseImage) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// read is the image of the name, from its record, else hashed.
func (d *Driver) read(ctx context.Context, name string) (driver.BaseImage, error) {
	raw := filepath.Join(d.dir, name+".raw")
	fi, err := os.Stat(raw)
	if err != nil {
		return driver.BaseImage{}, err
	}
	if r, ok := d.readRecord(name, fi); ok {
		return driver.BaseImage{Name: name, Digest: r.Digest, Source: r.Source}, nil
	}
	digest, err := hashFile(ctx, raw)
	if err != nil {
		return driver.BaseImage{}, err
	}
	unlock, ok, err := d.tryLock(name)
	if err != nil {
		return driver.BaseImage{}, err
	}
	if ok {
		defer unlock()
		// Recorded only for the file hashed: one a making put in place
		// since is its making's to record.
		if now, err := os.Stat(raw); err == nil && now.Size() == fi.Size() && now.ModTime().Equal(fi.ModTime()) {
			if err := d.record(name, fi, record{Digest: digest}); err != nil {
				return driver.BaseImage{}, err
			}
		}
	}
	return driver.BaseImage{Name: name, Digest: digest}, nil
}

// readRecord is the record of NAME.raw, whose stat is fi, if it matches
// it.
func (d *Driver) readRecord(name string, fi fs.FileInfo) (record, bool) {
	var r record
	b, err := os.ReadFile(filepath.Join(d.dir, name+".json"))
	if err != nil || json.Unmarshal(b, &r) != nil || r.Digest == "" || r.Size != fi.Size() || !r.Modified.Equal(fi.ModTime()) {
		return record{}, false
	}
	return r, true
}

// record writes the record of NAME.raw, whose stat is fi.
func (d *Driver) record(name string, fi fs.FileInfo, r record) error {
	r.Size, r.Modified = fi.Size(), fi.ModTime()
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	path := filepath.Join(d.dir, name+".json")
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// lock takes the lock of an image's name, NAME.lock, which a making holds
// from its start to its record, and a delete while it deletes: two hostds
// over one directory (the testbed's) make an image one after the other.
func (d *Driver) lock(ctx context.Context, name string) (unlock func(), err error) {
	f, err := os.OpenFile(filepath.Join(d.dir, name+".lock"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return func() { _ = f.Close() }, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			_ = f.Close()
			return nil, err
		}
		select {
		case <-ctx.Done():
			_ = f.Close()
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// tryLock takes the lock of an image's name if no one holds it.
func (d *Driver) tryLock(name string) (unlock func(), ok bool, err error) {
	f, err := os.OpenFile(filepath.Join(d.dir, name+".lock"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, false, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return func() { _ = f.Close() }, true, nil
}

// makeWait is how long make.sh has to undo its mounts and loop device
// once asked to stop, before it is killed.
const makeWait = time.Minute

// Make makes the image of spec with make.sh, under its name's lock, into
// a file of its own, hashes it, and puts it in place of NAME.raw with its
// record. One made of spec already, by a making that held the lock first,
// is not made again.
func (d *Driver) Make(ctx context.Context, spec driver.BaseImageSpec) (driver.BaseImage, error) {
	if !nameRE.MatchString(spec.Name) {
		return driver.BaseImage{}, fmt.Errorf("%q names no base image", spec.Name)
	}
	unlock, err := d.lock(ctx, spec.Name)
	if err != nil {
		return driver.BaseImage{}, err
	}
	defer unlock()
	if held, err := d.read(ctx, spec.Name); err == nil && held.Source == spec.Source() {
		return held, nil
	}
	work, err := os.MkdirTemp(d.dir, workPrefix)
	if err != nil {
		return driver.BaseImage{}, err
	}
	defer func() { _ = d.sweepWork(work, true) }()
	if err := os.WriteFile(filepath.Join(work, "name"), []byte(spec.Name), 0o644); err != nil {
		return driver.BaseImage{}, err
	}
	made := filepath.Join(work, "made.raw")
	var out bytes.Buffer
	// A mount namespace of its own, private, so no mount outlives it.
	cmd := exec.Command("unshare", "--mount", "--propagation", "private", "bash", "-c", makeScript)
	cmd.Env = append(os.Environ(), "WORK="+work, "OUT="+made, "URL="+spec.URL, "SHA256="+spec.SHA256, "PACKAGES="+strings.Join(spec.Packages, " "))
	cmd.Stdout, cmd.Stderr = &out, &out
	// A process group of its own: asked to stop, all of it is, and its
	// trap undoes its loop device before it ends.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return driver.BaseImage{}, err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err = <-done:
	case <-ctx.Done():
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(makeWait):
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			<-done
		}
		return driver.BaseImage{}, ctx.Err()
	}
	if err != nil {
		return driver.BaseImage{}, fmt.Errorf("making base image %s: %w: %s", spec.Name, err, tail(out.String()))
	}
	digest, err := hashFile(ctx, made)
	if err != nil {
		return driver.BaseImage{}, err
	}
	raw := filepath.Join(d.dir, spec.Name+".raw")
	if err := os.Rename(made, raw); err != nil {
		return driver.BaseImage{}, err
	}
	fi, err := os.Stat(raw)
	if err != nil {
		return driver.BaseImage{}, err
	}
	// Lost between the rename and here, the record no longer matches the
	// image, which List then hashes again, with no source.
	if err := d.record(spec.Name, fi, record{Digest: digest, Source: spec.Source()}); err != nil {
		return driver.BaseImage{}, err
	}
	return driver.BaseImage{Name: spec.Name, Digest: digest, Source: spec.Source()}, nil
}

// Delete deletes an image and its record, under its name's lock.
func (d *Driver) Delete(ctx context.Context, name string) error {
	if !nameRE.MatchString(name) {
		return fmt.Errorf("%q names no base image", name)
	}
	unlock, err := d.lock(ctx, name)
	if err != nil {
		return err
	}
	defer unlock()
	for _, p := range []string{name + ".raw", name + ".json"} {
		if err := os.Remove(filepath.Join(d.dir, p)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

// hashFile is "sha256:<hex>" of a file.
func hashFile(ctx context.Context, path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, readerCtx{ctx, f}); err != nil {
		return "", err
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), nil
}

// readerCtx stops a read once ctx is done: a base image is gigabytes.
type readerCtx struct {
	ctx context.Context
	r   io.Reader
}

func (r readerCtx) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

// tail is the end of a command's output, what says why it failed.
func tail(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 1000 {
		s = "..." + s[len(s)-1000:]
	}
	return s
}
