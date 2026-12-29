// Package hostinfo is hostd's Host driver: what the host has besides its
// pool, and what it is doing, read from /proc and /sys.
package hostinfo

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
	"github.com/YukinaMochizuki/tower/internal/hostd/driver/nvidia"
)

// Host reads the host.
type Host struct {
	// Proc and Sys are /proc and /sys, unless set otherwise for a test.
	Proc, Sys string
	// NVIDIA is the host's NVIDIA driver; nil finds no GPU.
	NVIDIA *nvidia.Host
}

var _ driver.Host = Host{}

func (h Host) proc(name ...string) string {
	return filepath.Join(append([]string{cmp.Or(h.Proc, "/proc")}, name...)...)
}

func (h Host) sys(name ...string) string {
	return filepath.Join(append([]string{cmp.Or(h.Sys, "/sys")}, name...)...)
}

func (h Host) Info(context.Context) (driver.HostInfo, error) {
	total, available, err := h.memory()
	if err != nil {
		return driver.HostInfo{}, err
	}
	return driver.HostInfo{CPUs: runtime.NumCPU(), MemoryTotal: total, MemoryFree: available}, nil
}

func (h Host) GPUs(ctx context.Context) ([]driver.GPU, error) {
	if h.NVIDIA == nil {
		return nil, nil
	}
	return h.NVIDIA.GPUs(ctx)
}

func (h Host) memory() (total, available uint64, err error) {
	path := h.proc("meminfo")
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, 0, err
	}
	for f := range rows(b) {
		if len(f) < 2 {
			continue
		}
		switch f[0] {
		case "MemTotal:":
			total = number(f[1]) << 10
		case "MemAvailable:":
			available = number(f[1]) << 10
		}
	}
	if total == 0 {
		return 0, 0, fmt.Errorf("%s says no MemTotal", path)
	}
	return total, available, nil
}

func (h Host) Counters(context.Context) (driver.HostCounters, error) {
	var c driver.HostCounters
	var err error
	if c.MemoryTotal, c.MemoryAvailable, err = h.memory(); err != nil {
		return c, err
	}
	if c.CPUBusy, c.CPUTotal, err = h.cpu(); err != nil {
		return c, err
	}
	if c.Disks, err = h.disks(); err != nil {
		return c, err
	}
	if c.Nets, err = h.nets(); err != nil {
		return c, err
	}
	load, err := h.first("loadavg")
	if err != nil {
		return c, err
	}
	c.Load, _ = strconv.ParseFloat(load, 64)
	uptime, err := h.first("uptime")
	if err != nil {
		return c, err
	}
	seconds, _ := strconv.ParseFloat(uptime, 64)
	c.Uptime = time.Duration(seconds * float64(time.Second))
	c.CPUWait, c.MemWait, c.IOWait = h.pressure("cpu"), h.pressure("memory"), h.pressure("io")
	h.zfs(&c)
	return c, nil
}

// cpu reads the time of all CPUs. Guests' time is in user's and nice's
// already, and one waiting for a disk is idle.
func (h Host) cpu() (busy, total uint64, err error) {
	path := h.proc("stat")
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, 0, err
	}
	for f := range rows(b) {
		if len(f) < 9 || f[0] != "cpu" {
			continue
		}
		for i, v := range f[1:9] {
			n := number(v)
			total += n
			if i != 3 && i != 4 {
				busy += n
			}
		}
		return busy, total, nil
	}
	return 0, 0, fmt.Errorf("%s says no cpu", path)
}

// disks reads the host's own disks: a partition, a zvol or a device-mapper
// volume is on one of them, and would count its bytes again.
func (h Host) disks() (map[string]driver.Flow, error) {
	const sector = 512
	return devices(h.sys("block"), func(dir string) (driver.Flow, error) {
		b, err := os.ReadFile(filepath.Join(dir, "stat"))
		if err != nil {
			return driver.Flow{}, err
		}
		f := strings.Fields(string(b))
		if len(f) < 7 {
			return driver.Flow{}, fmt.Errorf("%s/stat: %q", dir, b)
		}
		return driver.Flow{In: number(f[2]) * sector, Out: number(f[6]) * sector}, nil
	})
}

// nets reads the host's own network cards: a bridge's, a veth's or a
// tunnel's bytes go through one of them, or never leave the host.
func (h Host) nets() (map[string]driver.Flow, error) {
	return devices(h.sys("class", "net"), func(dir string) (driver.Flow, error) {
		in, err1 := os.ReadFile(filepath.Join(dir, "statistics", "rx_bytes"))
		out, err2 := os.ReadFile(filepath.Join(dir, "statistics", "tx_bytes"))
		return driver.Flow{In: number(strings.TrimSpace(string(in))), Out: number(strings.TrimSpace(string(out)))}, errors.Join(err1, err2)
	})
}

// devices reads what is hardware of a class of /sys, by name.
func devices(class string, read func(dir string) (driver.Flow, error)) (map[string]driver.Flow, error) {
	links, err := filepath.Glob(filepath.Join(class, "*", "device"))
	if err != nil {
		return nil, err
	}
	out := map[string]driver.Flow{}
	for _, l := range links {
		dir := filepath.Dir(l)
		f, err := read(dir)
		if errors.Is(err, fs.ErrNotExist) {
			continue // unplugged meanwhile
		}
		if err != nil {
			return nil, err
		}
		out[filepath.Base(dir)] = f
	}
	return out, nil
}

// pressure reads how long some task has waited for what; nil on a kernel
// that does not count it.
func (h Host) pressure(what string) *time.Duration {
	b, err := os.ReadFile(h.proc("pressure", what))
	if err != nil {
		return nil
	}
	for f := range rows(b) {
		if len(f) == 0 || f[0] != "some" {
			continue
		}
		for _, kv := range f[1:] {
			if v, ok := strings.CutPrefix(kv, "total="); ok {
				d := time.Duration(number(v)) * time.Microsecond
				return &d
			}
		}
	}
	return nil
}

func (h Host) zfs(c *driver.HostCounters) {
	b, err := os.ReadFile(h.proc("spl", "kstat", "zfs", "arcstats"))
	if err != nil {
		return
	}
	for f := range rows(b) {
		if len(f) != 3 {
			continue
		}
		n := number(f[2])
		switch f[0] {
		case "size":
			c.ZFSCache = &n
		case "hits":
			c.ZFSHits = &n
		case "misses":
			c.ZFSMisses = &n
		}
	}
}

// sensors are the kernel drivers whose first sensor is the device's own
// temperature, and what each device is. Others, such as a laptop's
// firmware, repeat these under names of their own.
var sensors = map[string]string{
	"coretemp": "CPU", "k10temp": "CPU", "zenpower": "CPU", "cpu_thermal": "CPU",
	"nvme": "NVMe", "drivetemp": "Disk", "spd5118": "Memory", "jc42": "Memory",
}

func (h Host) Temperatures(context.Context) ([]driver.Temperature, error) {
	inputs, err := filepath.Glob(h.sys("class", "hwmon", "hwmon*", "temp1_input"))
	if err != nil {
		return nil, err
	}
	var out []driver.Temperature
	count := map[string]int{}
	for _, input := range inputs {
		dir := filepath.Dir(input)
		name, err := os.ReadFile(filepath.Join(dir, "name"))
		if err != nil {
			continue
		}
		label, ok := sensors[strings.TrimSpace(string(name))]
		if !ok {
			continue
		}
		celsius, ok := degrees(input)
		if !ok {
			continue // a sleeping disk does not answer
		}
		high, ok := degrees(filepath.Join(dir, "temp1_crit"))
		if !ok {
			high, _ = degrees(filepath.Join(dir, "temp1_max"))
		}
		count[label]++
		out = append(out, driver.Temperature{Label: label, Celsius: celsius, High: high})
	}
	slices.SortStableFunc(out, func(a, b driver.Temperature) int { return cmp.Compare(a.Label, b.Label) })
	nth := map[string]int{}
	for i, t := range out {
		if count[t.Label] > 1 {
			nth[t.Label]++
			out[i].Label = fmt.Sprintf("%s %d", t.Label, nth[t.Label])
		}
	}
	return out, nil
}

func degrees(path string) (float64, bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	return float64(n) / 1000, err == nil
}

// first is the first word of a file of /proc.
func (h Host) first(name string) (string, error) {
	b, err := os.ReadFile(h.proc(name))
	if err != nil {
		return "", err
	}
	f := strings.Fields(string(b))
	if len(f) == 0 {
		return "", fmt.Errorf("%s is empty", h.proc(name))
	}
	return f[0], nil
}

// rows yields the words of each line.
func rows(b []byte) func(yield func([]string) bool) {
	return func(yield func([]string) bool) {
		for line := range bytes.Lines(b) {
			if !yield(strings.Fields(string(line))) {
				return
			}
		}
	}
}

// number is a counter as the kernel writes it, zero for anything else.
func number(s string) uint64 {
	n, _ := strconv.ParseUint(s, 10, 64)
	return n
}
