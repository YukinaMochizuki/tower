package usage

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
)

// zvolDir is where a ZFS volume's device is, under its dataset's name.
const zvolDir = "/dev/zvol/"

// containerLink is a container's interface on its network. A VM's traffic
// passes its launcher's.
const containerLink = "eth0"

// netFlow is what went through the container's own interface, all its
// network's: another guest's traffic with it too.
func netFlow(proc string, pid int) *driver.Flow {
	b, err := os.ReadFile(filepath.Join(proc, strconv.Itoa(pid), "net", "dev"))
	if err != nil {
		return nil
	}
	for line := range strings.Lines(string(b)) {
		name, counters, ok := strings.Cut(line, ":")
		if !ok || strings.TrimSpace(name) != containerLink {
			continue
		}
		f := strings.Fields(counters)
		if len(f) < 9 {
			return nil
		}
		return flowOf(f[0], f[8])
	}
	return nil
}

// volumesFlow is what a cgroup read and wrote of ZFS volumes, as the one
// Docker's data is on. Its other devices are left out: a read of a dataset
// that ZFS's cache does not have is charged to them, and is in the dataset's
// count already.
func volumesFlow(dir, sys string) *driver.Flow {
	b, err := os.ReadFile(filepath.Join(dir, "io.stat"))
	if err != nil {
		return nil
	}
	sum := &driver.Flow{}
	for line := range strings.Lines(string(b)) {
		f := strings.Fields(line)
		if len(f) == 0 {
			continue
		}
		device, err := os.Readlink(filepath.Join(sys, "dev", "block", f[0]))
		if err != nil || !strings.HasPrefix(filepath.Base(device), "zd") {
			continue
		}
		var in, out string
		for _, kv := range f[1:] {
			if v, ok := strings.CutPrefix(kv, "rbytes="); ok {
				in = v
			}
			if v, ok := strings.CutPrefix(kv, "wbytes="); ok {
				out = v
			}
		}
		if d := flowOf(in, out); d != nil {
			sum.In, sum.Out = sum.In+d.In, sum.Out+d.Out
		}
	}
	return sum
}

func flowOf(in, out string) *driver.Flow {
	i, err1 := strconv.ParseUint(in, 10, 64)
	o, err2 := strconv.ParseUint(out, 10, 64)
	if err1 != nil || err2 != nil {
		return nil
	}
	return &driver.Flow{In: i, Out: o}
}

// zfsMounts are the datasets mounted on the host, by where.
func zfsMounts(proc string) map[string]string {
	b, err := os.ReadFile(filepath.Join(proc, "self", "mountinfo"))
	if err != nil {
		return nil
	}
	out := map[string]string{}
	for line := range strings.Lines(string(b)) {
		mount, source, ok := strings.Cut(line, " - ")
		m, s := strings.Fields(mount), strings.Fields(source)
		if ok && len(m) >= 5 && len(s) >= 2 && s[0] == "zfs" {
			out[m[4]] = s[1]
		}
	}
	return out
}

// datasets reads what ZFS counts of each dataset since it was mounted, or
// its volume made. A cgroup has no count of it: ZFS's own threads write, and
// what is read from the pool's disks is not what was asked for. What is read
// counts though it came from ZFS's cache.
type datasets struct {
	proc string
	// files are the counters' by dataset, as last looked for.
	files map[string]string
	// looked is whether they were looked for in this pass.
	looked bool
}

func (d *datasets) flow(dataset string) *driver.Flow {
	if p, ok := d.files[dataset]; ok {
		if name, f := readDataset(p); name == dataset {
			return f
		}
	}
	if d.looked {
		return nil
	}
	d.looked, d.files = true, map[string]string{}
	pool, _, _ := strings.Cut(dataset, "/")
	paths, _ := filepath.Glob(filepath.Join(d.proc, "spl", "kstat", "zfs", pool, "objset-*"))
	var found *driver.Flow
	for _, p := range paths {
		name, f := readDataset(p)
		d.files[name] = p
		if name == dataset {
			found = f
		}
	}
	return found
}

// readDataset is a dataset's name and counters in a file of ZFS's, whose
// lines are a name, a type and a value.
func readDataset(path string) (name string, flow *driver.Flow) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", nil
	}
	var in, out string
	for line := range bytes.Lines(b) {
		f := strings.Fields(string(line))
		if len(f) < 3 {
			continue
		}
		switch f[0] {
		case "dataset_name":
			name = f[2]
		case "nread":
			in = f[2]
		case "nwritten":
			out = f[2]
		}
	}
	return name, flowOf(in, out)
}
