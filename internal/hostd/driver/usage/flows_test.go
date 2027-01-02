package usage_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/moby/moby/client"

	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
	"github.com/YukinaMochizuki/tower/internal/hostd/driver/usage"
)

// flowHost is a host of one running container, whose disk label says where
// its disk is.
type flowHost struct {
	*testing.T
	docker            *client.Client
	proc, sys, cgroup string
	pid, inspects     int
	disk              string
}

const flowID = "aaaa1111"

func newFlowHost(t *testing.T, disk string) *flowHost {
	t.Helper()
	h := &flowHost{T: t, proc: t.TempDir(), sys: t.TempDir(), cgroup: t.TempDir(), pid: 42, disk: disk}
	docker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(req.URL.Path, "/containers/json") {
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Id": flowID, "Names": []string{"/tower-box"}}})
			return
		}
		h.inspects++
		_ = json.NewEncoder(w).Encode(map[string]any{"Id": flowID, "State": map[string]any{"Pid": h.pid}})
	}))
	t.Cleanup(docker.Close)
	var err error
	if h.docker, err = client.New(client.WithHost("tcp://"+docker.Listener.Addr().String()), client.WithAPIVersion("1.52")); err != nil {
		t.Fatal(err)
	}
	h.process(42, flowID, 1000, 200)
	h.inCgroup("cpu.stat", "usage_usec 1\n")
	h.inCgroup("memory.current", "1\n")
	h.inCgroup("memory.stat", "inactive_file 0\nactive_file 0\n")
	write(t, filepath.Join(h.proc, "self", "mountinfo"),
		"30 1 8:1 / / rw,relatime - ext4 /dev/sda1 rw\n31 30 0:50 / /disks/box rw,noatime shared:9 master:1 - zfs pool/disks/box rw,xattr\n")
	return h
}

func (h *flowHost) process(pid int, container string, in, out int) {
	dir := filepath.Join(h.proc, strconv.Itoa(pid))
	write(h.T, filepath.Join(dir, "cgroup"), "0::/docker-"+container+".scope\n")
	write(h.T, filepath.Join(dir, "net", "dev"), fmt.Sprintf("Inter-|   Receive  |  Transmit\n face |bytes    packets|bytes\n"+
		"    lo: 7 1 0 0 0 0 0 0 7 1 0 0 0 0 0 0\n  eth0:%d 9 0 0 0 0 0 0 %d 8 0 0 0 0 0 0\n  tap0: 5 1 0 0 0 0 0 0 5 1 0 0 0 0 0 0\n", in, out))
}

func (h *flowHost) inCgroup(file, content string) {
	write(h.T, filepath.Join(h.cgroup, "docker-"+flowID+".scope", file), content)
}

func (h *flowHost) device(number, name string) {
	dir := filepath.Join(h.sys, "dev", "block")
	if err := errors.Join(os.MkdirAll(dir, 0o755), os.Symlink("../../devices/virtual/block/"+name, filepath.Join(dir, number))); err != nil {
		h.Fatal(err)
	}
}

func (h *flowHost) dataset(file, name string, read, written int) {
	write(h.T, filepath.Join(h.proc, "spl", "kstat", "zfs", "pool", file), fmt.Sprintf("544 1 0x01 27 7600 1 2\nname type data\n"+
		"dataset_name 7 %s\nwrites 4 3\nnwritten 4 %d\nreads 4 4\nnread 4 %d\n", name, written, read))
}

func (h *flowHost) reader(containers bool) *usage.Reader {
	return &usage.Reader{
		Docker: h.docker, Label: "l=x", Proc: h.proc, Sys: h.sys, Cgroup: h.cgroup, AreContainers: containers,
		Guest: func(map[string]string) (driver.GuestUsage, bool) { return driver.GuestUsage{}, true },
		Disk:  func(map[string]string) string { return h.disk },
	}
}

func (h *flowHost) want(r *usage.Reader, what string, disks map[string]driver.Flow, net *driver.Flow) {
	h.Helper()
	got, err := r.Usage(h.Context())
	if err != nil || len(got) != 1 || got[0].Err != nil {
		h.Fatalf("%s: usage %+v, %v", what, got, err)
	}
	if !reflect.DeepEqual(got[0].Disks, disks) {
		h.Errorf("%s: its disks %+v, want %+v", what, got[0].Disks, disks)
	}
	if !reflect.DeepEqual(got[0].Net, net) {
		h.Errorf("%s: its network %+v, want %+v", what, got[0].Net, net)
	}
}

// TestAContainersFlows: a container's disk is its dataset, by ZFS's counters,
// and its root what its cgroup did on ZFS volumes, without the pool's own
// disks, which a read of the dataset is charged to as well; its network is
// its own interface. Without one of the two neither is known.
func TestAContainersFlows(t *testing.T) {
	h := newFlowHost(t, "/disks/box")
	h.dataset("objset-0x1", "pool/disks/other", 1<<40, 1<<40)
	h.dataset("objset-0x2", "pool/disks/box", 100, 20)
	h.device("230:32", "zd32")
	h.device("259:5", "nvme1n1")
	h.inCgroup("io.stat", "259:5 rbytes=4096 wbytes=8 rios=1 wios=1 dbytes=0 dios=0\n230:32 rbytes=5 wbytes=10 rios=1 wios=1 dbytes=0 dios=0\n")
	r := h.reader(true)
	net := &driver.Flow{In: 1000, Out: 200}
	h.want(r, "a box", map[string]driver.Flow{"disk": {In: 100, Out: 20}, "root": {In: 5, Out: 10}}, net)

	// ZFS numbers a dataset anew when it is made again.
	h.dataset("objset-0x2", "pool/disks/another", 1<<40, 1<<40)
	h.want(r, "a dataset without counters", nil, net)
	h.dataset("objset-0x3", "pool/disks/box", 200, 40)
	h.want(r, "its counters in another file", map[string]driver.Flow{"disk": {In: 200, Out: 40}, "root": {In: 5, Out: 10}}, net)

	if err := os.Remove(filepath.Join(h.cgroup, "docker-"+flowID+".scope", "io.stat")); err != nil {
		t.Fatal(err)
	}
	h.want(r, "a cgroup that does not count", nil, net)
	h.disk = "/elsewhere"
	h.want(r, "a disk not on ZFS", nil, net)
}

// TestAVMsFlows: a VM's disk is its volume alone, which its launcher's
// cgroup counts too.
func TestAVMsFlows(t *testing.T) {
	h := newFlowHost(t, "/dev/zvol/pool/disks/vm")
	h.dataset("objset-0x1", "pool/disks/vm", 100, 20)
	h.device("230:0", "zd0")
	h.inCgroup("io.stat", "230:0 rbytes=100 wbytes=20 rios=1 wios=1 dbytes=0 dios=0\n")
	h.want(h.reader(false), "a VM", map[string]driver.Flow{"disk": {In: 100, Out: 20}}, &driver.Flow{In: 1000, Out: 200})
}

// TestAContainerStartedAgainIsFoundAgain: its first process is another then,
// and the old one's number may be a process's that is not its own.
func TestAContainerStartedAgainIsFoundAgain(t *testing.T) {
	h := newFlowHost(t, "")
	r := h.reader(true)
	for range 2 {
		h.want(r, "before", nil, &driver.Flow{In: 1000, Out: 200})
	}
	if h.inspects != 1 {
		t.Errorf("Docker was asked %d times of a container that runs on, want once", h.inspects)
	}
	h.process(42, "bbbb2222", 1<<40, 1<<40)
	h.process(43, flowID, 10, 2)
	h.pid = 43
	h.want(r, "after", nil, &driver.Flow{In: 10, Out: 2})
}
