package hostinfo_test

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
	"github.com/YukinaMochizuki/tower/internal/hostd/driver/hostinfo"
)

// host is a host whose /proc and /sys hold files, by path.
func host(t *testing.T, files map[string]string) hostinfo.Host {
	t.Helper()
	root := t.TempDir()
	for name, content := range files {
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return hostinfo.Host{Proc: filepath.Join(root, "proc"), Sys: filepath.Join(root, "sys")}
}

func base() map[string]string {
	return map[string]string{
		"proc/meminfo": "MemTotal:       1000 kB\nMemFree:         100 kB\nMemAvailable:    400 kB\n",
		"proc/stat":    "cpu  100 10 50 800 40 0 5 3 60 0\ncpu0 100 10 50 800 40 0 5 3 60 0\n",
		"proc/loadavg": "8.24 8.74 8.13 6/2242 5170\n",
		"proc/uptime":  "90.50 700.00\n",
	}
}

// TestCounters: only the disks and cards themselves are read, and a CPU waiting for a disk is idle.
func TestCounters(t *testing.T) {
	files := base()
	for name, content := range map[string]string{
		"proc/pressure/cpu":                         "some avg10=0.00 avg60=0.00 avg300=0.00 total=2500000\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=9\n",
		"proc/spl/kstat/zfs/arcstats":               "9 1 0x01 147 39984 1 2\nname                            type data\nhits                            4    90\nmisses                          4    10\nsize                            4    4096\n",
		"sys/block/nvme0n1/device/model":            "x",
		"sys/block/nvme0n1/stat":                    "  1 0 8 0 1 0 16 0 0 0 0\n",
		"sys/block/sda/device/model":                "x",
		"sys/block/sda/stat":                        "  1 0 2 0 1 0 4 0 0 0 0\n",
		"sys/block/zd0/stat":                        "  1 0 999 0 1 0 999 0 0 0 0\n",
		"sys/class/net/eth0/device/vendor":          "x",
		"sys/class/net/eth0/statistics/rx_bytes":    "700\n",
		"sys/class/net/eth0/statistics/tx_bytes":    "300\n",
		"sys/class/net/docker0/statistics/rx_bytes": "999\n",
		"sys/class/net/docker0/statistics/tx_bytes": "999\n",
	} {
		files[name] = content
	}
	got, err := host(t, files).Counters(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	wait, size, hits, misses := 2500*time.Millisecond, uint64(4096), uint64(90), uint64(10)
	want := driver.HostCounters{
		CPUBusy: 168, CPUTotal: 1008, Load: 8.24, Uptime: 90500 * time.Millisecond,
		MemoryTotal: 1000 << 10, MemoryAvailable: 400 << 10,
		ZFSCache: &size, ZFSHits: &hits, ZFSMisses: &misses,
		Disks:   map[string]driver.Flow{"nvme0n1": {In: 8 * 512, Out: 16 * 512}, "sda": {In: 2 * 512, Out: 4 * 512}},
		Nets:    map[string]driver.Flow{"eth0": {In: 700, Out: 300}},
		CPUWait: &wait,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("counters:\n got %+v\nwant %+v", got, want)
	}
}

// TestCountersWithoutPressureOrZFS: a kernel that counts no pressure and a
// host without ZFS leave those unsaid, not zero.
func TestCountersWithoutPressureOrZFS(t *testing.T) {
	c, err := host(t, base()).Counters(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if c.CPUWait != nil || c.MemWait != nil || c.IOWait != nil || c.ZFSCache != nil || c.ZFSHits != nil {
		t.Errorf("counters of a host without either: %+v", c)
	}
}

func TestTemperatures(t *testing.T) {
	h := host(t, map[string]string{
		"sys/class/hwmon/hwmon0/name":        "nvme\n",
		"sys/class/hwmon/hwmon0/temp1_input": "55850\n",
		"sys/class/hwmon/hwmon0/temp1_max":   "82850\n",
		"sys/class/hwmon/hwmon0/temp1_crit":  "84850\n",
		"sys/class/hwmon/hwmon1/name":        "nvme\n",
		"sys/class/hwmon/hwmon1/temp1_input": "71850\n",
		"sys/class/hwmon/hwmon2/name":        "k10temp\n",
		"sys/class/hwmon/hwmon2/temp1_input": "61000\n",
		"sys/class/hwmon/hwmon3/name":        "dell_smm\n",
		"sys/class/hwmon/hwmon3/temp1_input": "61000\n",
	})
	got, err := h.Temperatures(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	want := []driver.Temperature{{Label: "CPU", Celsius: 61}, {Label: "NVMe 1", Celsius: 55.85, High: 84.85}, {Label: "NVMe 2", Celsius: 71.85}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("temperatures: %+v, want %+v", got, want)
	}
}
