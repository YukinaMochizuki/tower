// Package usage reads what the containers of hostd's guests use, from the
// cgroup Docker runs each in: a container's own, or a VM's launcher's,
// which holds the whole VM.
package usage

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"

	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
)

// Reader reads one driver's containers, those with Label. It is safe for
// concurrent use.
type Reader struct {
	Docker *client.Client
	// Label is the driver's own, as key=value.
	Label string
	// Guest is what a container of labels is, but for its name, CPU and
	// Memory; false for one not the driver's.
	Guest func(labels map[string]string) (driver.GuestUsage, bool)
	// CgroupLimits has a guest's CPUs and MemoryLimit read from its
	// container's cgroup, where they change as it runs, over what Guest
	// says: for guests that are the container, not a VM within it.
	CgroupLimits bool
	// Proc and Cgroup are /proc and /sys/fs/cgroup, unless set otherwise
	// for a test.
	Proc, Cgroup string

	mu sync.Mutex
	// dirs are the cgroups found so far, by container id: Docker names a
	// container's after its id at every start, so each is asked for once.
	dirs map[string]string
}

// Usage reads every running guest, by name. One that cannot be read says
// why (GuestUsage.Err), and costs the others nothing.
func (r *Reader) Usage(ctx context.Context) ([]driver.GuestUsage, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	list, err := r.Docker.ContainerList(ctx, client.ContainerListOptions{Filters: make(client.Filters).Add("label", r.Label)})
	if err != nil {
		return nil, err
	}
	dirs := make(map[string]string, len(list.Items))
	var out []driver.GuestUsage
	for _, c := range list.Items {
		u, ok := r.Guest(c.Labels)
		if !ok || len(c.Names) == 0 {
			continue
		}
		u.Name = strings.TrimPrefix(c.Names[0], "/")
		dir := r.dirs[c.ID]
		if dir == "" {
			// Once ctx is done the rest are not found in this pass, which
			// still ends as any: what it found is kept for the next.
			dir, u.Err = r.find(ctx, c)
		}
		if dir == "" && u.Err == nil {
			continue
		}
		if u.Err == nil {
			u.CPU, u.Memory, u.Err = read(dir)
			if errors.Is(u.Err, fs.ErrNotExist) {
				continue // it stopped since it was listed
			}
			dirs[c.ID] = dir
			if r.CgroupLimits {
				u.CPUs, u.MemoryLimit = limits(dir, u.CPUs, u.MemoryLimit)
			}
		}
		out = append(out, u)
	}
	r.dirs = dirs
	slices.SortFunc(out, func(a, b driver.GuestUsage) int { return cmp.Compare(a.Name, b.Name) })
	return out, nil
}

// findTimeout bounds one container's find, for one that Docker does not
// answer for to leave time for the others.
const findTimeout = time.Second

// find is the cgroup of a container, empty if it stopped since it was
// listed.
func (r *Reader) find(ctx context.Context, c container.Summary) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, findTimeout)
	defer cancel()
	in, err := r.Docker.ContainerInspect(ctx, c.ID, client.ContainerInspectOptions{})
	if cerrdefs.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if in.Container.State == nil || in.Container.State.Pid == 0 {
		return "", nil
	}
	b, err := os.ReadFile(filepath.Join(cmp.Or(r.Proc, "/proc"), strconv.Itoa(in.Container.State.Pid), "cgroup"))
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	for line := range strings.Lines(string(b)) {
		if p, ok := strings.CutPrefix(strings.TrimSpace(line), "0::"); ok {
			return filepath.Join(cmp.Or(r.Cgroup, "/sys/fs/cgroup"), containerDir(p, c.ID)), nil
		}
	}
	return "", errors.New("the host has no cgroup v2")
}

// containerDir is the part of a process's cgroup that is its container's:
// one that runs systemd or Docker moves its first process into a cgroup
// below, which holds a part of it alone.
func containerDir(path, id string) string {
	dir := path
	for p := path; p != "/" && p != "."; p = filepath.Dir(p) {
		if strings.Contains(filepath.Base(p), id) {
			dir = p
		}
	}
	return dir
}

func read(dir string) (cpu time.Duration, memory uint64, err error) {
	stat, err1 := os.ReadFile(filepath.Join(dir, "cpu.stat"))
	current, err2 := os.ReadFile(filepath.Join(dir, "memory.current"))
	mem, err3 := os.ReadFile(filepath.Join(dir, "memory.stat"))
	if err := errors.Join(err1, err2, err3); err != nil {
		return 0, 0, err
	}
	usec, err1 := value(stat, "usage_usec")
	inactive, err2 := value(mem, "inactive_file")
	active, err3 := value(mem, "active_file")
	held, err4 := strconv.ParseUint(strings.TrimSpace(string(current)), 10, 64)
	if err := errors.Join(err1, err2, err3, err4); err != nil {
		return 0, 0, fmt.Errorf("%s: %w", dir, err)
	}
	return time.Duration(usec) * time.Microsecond, held - min(held, inactive+active), nil
}

// limits are the CPUs and memory a cgroup may use; one it does not bound, or
// that cannot be read, is as given.
func limits(dir string, cpus int, memory uint64) (int, uint64) {
	if b, err := os.ReadFile(filepath.Join(dir, "cpu.max")); err == nil {
		// "<quota> <period>", in microseconds; "max <period>" is no bound.
		var quota, period int
		if n, _ := fmt.Sscan(string(b), &quota, &period); n == 2 && period > 0 {
			cpus = quota / period
		}
	}
	if b, err := os.ReadFile(filepath.Join(dir, "memory.max")); err == nil {
		if m, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64); err == nil {
			memory = m
		}
	}
	return cpus, memory
}

// value is a counter of a flat keyed cgroup file.
func value(b []byte, key string) (uint64, error) {
	for line := range strings.Lines(string(b)) {
		if v, ok := strings.CutPrefix(line, key+" "); ok {
			return strconv.ParseUint(strings.TrimSpace(v), 10, 64)
		}
	}
	return 0, fmt.Errorf("no %s", key)
}
