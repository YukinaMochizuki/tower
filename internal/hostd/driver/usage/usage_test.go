package usage_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/client"

	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
	"github.com/YukinaMochizuki/tower/internal/hostd/driver/usage"
)

func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestUsage: a guest is read from its container's whole cgroup, though its
// first process moved below it; one that stopped as it was listed is left
// out, one that cannot be read says why, and Docker is asked where each
// cgroup is once.
func TestUsage(t *testing.T) {
	const box, gone, odd = "aaaa1111", "bbbb2222", "cccc3333"
	inspects := map[string]int{}
	docker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var body any
		switch p := req.URL.Path; {
		case strings.HasSuffix(p, "/containers/json"):
			body = []map[string]any{
				{"Id": gone, "Names": []string{"/tower-gone"}, "Labels": map[string]string{"cpus": "1"}},
				{"Id": odd, "Names": []string{"/tower-odd"}, "Labels": map[string]string{"cpus": "1"}},
				{"Id": box, "Names": []string{"/tower-box"}, "Labels": map[string]string{"cpus": "1"}},
			}
		case strings.HasSuffix(p, "/"+box+"/json"):
			inspects[box]++
			body = map[string]any{"Id": box, "State": map[string]any{"Pid": 42}}
		case strings.HasSuffix(p, "/"+odd+"/json"):
			w.WriteHeader(http.StatusInternalServerError)
			body = map[string]string{"message": "it is broken"}
		case strings.HasSuffix(p, "/"+gone+"/json"):
			inspects[gone]++
			body = map[string]any{"Id": gone, "State": map[string]any{"Pid": 43}}
		}
		_ = json.NewEncoder(w).Encode(body)
	}))
	defer docker.Close()
	cli, err := client.New(client.WithHost("tcp://"+docker.Listener.Addr().String()), client.WithAPIVersion("1.52"))
	if err != nil {
		t.Fatal(err)
	}
	proc, cgroup := t.TempDir(), t.TempDir()
	write(t, filepath.Join(proc, "42", "cgroup"), "0::/system.slice/docker-"+box+".scope/init\n")
	dir := filepath.Join(cgroup, "system.slice", "docker-"+box+".scope")
	write(t, filepath.Join(dir, "cpu.stat"), "usage_usec 3000000\nuser_usec 1\n")
	write(t, filepath.Join(dir, "memory.current"), "5000\n")
	write(t, filepath.Join(dir, "memory.stat"), "anon 1\ninactive_anon 9\ninactive_file 2000\nactive_file 500\n")

	r := &usage.Reader{Docker: cli, Label: "l=container", Proc: proc, Cgroup: cgroup, Guest: func(map[string]string) (driver.GuestUsage, bool) {
		return driver.GuestUsage{CPUs: 4, MemoryLimit: 9000}, true
	}}
	want := []driver.GuestUsage{{Name: "tower-box", CPUs: 4, CPU: 3 * time.Second, Memory: 2500, MemoryLimit: 9000}}
	for range 2 {
		got, err := r.Usage(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 2 || !reflect.DeepEqual(got[:1], want) || got[1].Name != "tower-odd" || got[1].Err == nil {
			t.Errorf("usage %+v, want %+v and tower-odd, not read", got, want)
		}
	}
	if inspects[box] != 1 {
		t.Errorf("Docker was asked for the box's cgroup %d times, want once", inspects[box])
	}
}

// TestLimitsAreTheCgroups: with CgroupLimits a guest's CPUs and memory limit
// are its cgroup's at each pass, one not bounded there as Guest says, and
// without it they are always what Guest says.
func TestLimitsAreTheCgroups(t *testing.T) {
	const id = "aaaa1111"
	docker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(req.URL.Path, "/containers/json") {
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Id": id, "Names": []string{"/tower-box"}}})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"Id": id, "State": map[string]any{"Pid": 42}})
	}))
	defer docker.Close()
	cli, err := client.New(client.WithHost("tcp://"+docker.Listener.Addr().String()), client.WithAPIVersion("1.52"))
	if err != nil {
		t.Fatal(err)
	}
	proc, cgroup := t.TempDir(), t.TempDir()
	write(t, filepath.Join(proc, "42", "cgroup"), "0::/docker-"+id+".scope\n")
	dir := filepath.Join(cgroup, "docker-"+id+".scope")
	write(t, filepath.Join(dir, "cpu.stat"), "usage_usec 1\n")
	write(t, filepath.Join(dir, "memory.current"), "1\n")
	write(t, filepath.Join(dir, "memory.stat"), "inactive_file 0\nactive_file 0\n")
	reader := func(cgroupLimits bool) *usage.Reader {
		return &usage.Reader{Docker: cli, Label: "l=container", Proc: proc, Cgroup: cgroup, CgroupLimits: cgroupLimits, Guest: func(map[string]string) (driver.GuestUsage, bool) {
			return driver.GuestUsage{CPUs: 2, MemoryLimit: 4096}, true
		}}
	}
	container, vm := reader(true), reader(false)
	for _, tc := range []struct {
		cpuMax, memoryMax string
		cpus              int
		memory            uint64
	}{
		{"200000 100000\n", "4096\n", 2, 4096},
		{"800000 100000\n", "8192\n", 8, 8192},
		{"max 100000\n", "max\n", 2, 4096},
	} {
		write(t, filepath.Join(dir, "cpu.max"), tc.cpuMax)
		write(t, filepath.Join(dir, "memory.max"), tc.memoryMax)
		for r, want := range map[*usage.Reader]driver.GuestUsage{
			container: {CPUs: tc.cpus, MemoryLimit: tc.memory}, vm: {CPUs: 2, MemoryLimit: 4096},
		} {
			got, err := r.Usage(t.Context())
			if err != nil || len(got) != 1 {
				t.Fatalf("usage %+v, %v", got, err)
			}
			if got[0].CPUs != want.CPUs || got[0].MemoryLimit != want.MemoryLimit {
				t.Errorf("cgroup at %q and %q, CgroupLimits %t: %d CPUs and %d bytes, want %d and %d", tc.cpuMax, tc.memoryMax, r.CgroupLimits,
					got[0].CPUs, got[0].MemoryLimit, want.CPUs, want.MemoryLimit)
			}
		}
	}
}

// TestASlowDockerIsFoundInPasses: a pass cut short keeps the cgroups it
// found, so that every guest is read after a few.
func TestASlowDockerIsFoundInPasses(t *testing.T) {
	const guests = 6
	proc, cgroup := t.TempDir(), t.TempDir()
	id := func(i int) string { return fmt.Sprintf("%08x", 0xabc0+i) }
	for i := range guests {
		write(t, filepath.Join(proc, strconv.Itoa(100+i), "cgroup"), "0::/docker-"+id(i)+".scope\n")
		dir := filepath.Join(cgroup, "docker-"+id(i)+".scope")
		write(t, filepath.Join(dir, "cpu.stat"), "usage_usec 1\n")
		write(t, filepath.Join(dir, "memory.current"), "1\n")
		write(t, filepath.Join(dir, "memory.stat"), "inactive_file 0\nactive_file 0\n")
	}
	// Docker answers two inspects a pass, then hangs until the pass is
	// given up.
	var left atomic.Int32
	var giveUp atomic.Pointer[context.CancelFunc]
	docker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(req.URL.Path, "/containers/json") {
			var list []map[string]any
			for i := range guests {
				list = append(list, map[string]any{"Id": id(i), "Names": []string{"/g" + strconv.Itoa(i)}})
			}
			_ = json.NewEncoder(w).Encode(list)
			return
		}
		if left.Add(-1) < 0 {
			(*giveUp.Load())()
			<-req.Context().Done()
			return
		}
		for i := range guests {
			if strings.HasSuffix(req.URL.Path, "/"+id(i)+"/json") {
				_ = json.NewEncoder(w).Encode(map[string]any{"Id": id(i), "State": map[string]any{"Pid": 100 + i}})
			}
		}
	}))
	defer docker.Close()
	cli, err := client.New(client.WithHost("tcp://"+docker.Listener.Addr().String()), client.WithAPIVersion("1.52"))
	if err != nil {
		t.Fatal(err)
	}
	r := &usage.Reader{Docker: cli, Label: "l=container", Proc: proc, Cgroup: cgroup, Guest: func(map[string]string) (driver.GuestUsage, bool) { return driver.GuestUsage{}, true }}
	for pass := 1; pass <= guests/2; pass++ {
		ctx, cancel := context.WithCancel(t.Context())
		giveUp.Store(&cancel)
		left.Store(2)
		got, err := r.Usage(ctx)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		read := 0
		for _, u := range got {
			if u.Err == nil {
				read++
			}
		}
		if len(got) != guests || read != 2*pass {
			t.Errorf("pass %d read %d of %d guests, want %d of %d", pass, read, len(got), 2*pass, guests)
		}
	}
}
