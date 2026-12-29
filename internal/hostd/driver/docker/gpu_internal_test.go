package docker

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"

	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
	"github.com/YukinaMochizuki/tower/internal/hostd/driver/nvidia"
)

// TestGPUOnlyWhenAsked: only a container given the GPUs asks Docker for
// them, and for what drawing with them needs; it keeps every other
// confinement, and its caller cannot take the driver's parts away.
func TestGPUOnlyWhenAsked(t *testing.T) {
	dev := t.TempDir()
	card := filepath.Join(dev, "nvidia0")
	if err := os.WriteFile(card, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	d := &Driver{cfg: Config{StateDir: "/var/lib/tower-hostd", GuestBinary: "/g", NVIDIA: &nvidia.Host{Dev: dev}}}
	cs := driver.ContainerSpec{GuestSpec: driver.GuestSpec{Name: "c"}, Env: map[string]string{"NVIDIA_DRIVER_CAPABILITIES": "compute"}}
	plain := d.hostConfig(cs, "net", "/procs", "")
	if len(plain.DeviceRequests) != 0 || len(plain.Devices) != 0 || len(plain.Mounts) != 3 || plain.ShmSize != 2<<30 {
		t.Errorf("a container given no GPU: devices %v, mounts %v, shm %d", plain.DeviceRequests, plain.Mounts, plain.ShmSize)
	}
	if env := containerEnv(cs); !slices.Equal(env, []string{"NVIDIA_DRIVER_CAPABILITIES=compute"}) {
		t.Errorf("its environment %v", env)
	}
	cs.GPU = true
	gpu := d.hostConfig(cs, "net", "/procs", "/host/nvidia_icd.json")
	if r := gpu.DeviceRequests; len(r) != 1 || r[0].Driver != "nvidia" || r[0].Count != -1 || len(r[0].Capabilities) != 1 || !slices.Equal(r[0].Capabilities[0], []string{"gpu"}) {
		t.Errorf("a container given the GPUs asks for %+v", r)
	}
	bound := map[string]string{}
	for _, m := range gpu.Mounts {
		bound[m.Target] = m.Source
		if m.Target != Workspace && m.Target != ProcessesDir && !m.ReadOnly {
			t.Errorf("%s is bound writable", m.Target)
		}
	}
	if bound[nvidia.ContainerVulkanManifest] != "/host/nvidia_icd.json" || bound[nvidia.ContainerEGLManifest] != d.eglManifest() {
		t.Errorf("its mounts %v", bound)
	}
	if len(gpu.CapAdd) != 0 || !slices.Equal(gpu.Devices, []container.DeviceMapping{device(card)}) || gpu.Privileged || !slices.Contains(gpu.CapDrop, "NET_RAW") || !slices.Contains(gpu.SecurityOpt, "no-new-privileges") {
		t.Errorf("a container given the GPUs: caps +%v -%v, devices %v, security %v", gpu.CapAdd, gpu.CapDrop, gpu.Devices, gpu.SecurityOpt)
	}
	if env := containerEnv(cs); !slices.Equal(env, []string{"NVIDIA_DRIVER_CAPABILITIES=" + nvidia.Capabilities}) {
		t.Errorf("its environment %v", env)
	}
}

// TestTheEGLManifestIsReadableInABox: written once and again when it is
// not what it should be, readable by the box's user.
func TestTheEGLManifestIsReadableInABox(t *testing.T) {
	d := &Driver{cfg: Config{StateDir: t.TempDir()}}
	for _, before := range []string{"", "an older one"} {
		if before != "" {
			if err := os.WriteFile(d.eglManifest(), []byte(before), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if err := d.writeEGLManifest(); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(filepath.Clean(d.eglManifest()))
		if err != nil || string(b) != nvidia.EGLManifest {
			t.Errorf("it holds %q, %v", b, err)
		}
		if st, err := os.Stat(d.eglManifest()); err != nil || st.Mode().Perm() != 0o644 {
			t.Errorf("its mode %v, %v", st.Mode(), err)
		}
	}
}

// fakeDocker answers for one container, "c", as made: enough of Docker to
// make it, read it back, and remove it to be made again.
type fakeDocker struct {
	mu sync.Mutex
	// made is the container's create request, nil for none.
	made *struct {
		container.Config
		HostConfig container.HostConfig
	}
	creates, starts int
}

func (f *fakeDocker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	reply := func(code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	_, path, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	switch what := r.Method + " " + path; {
	case strings.HasSuffix(r.URL.Path, "/_ping"):
		w.Header().Set("API-Version", client.MaxAPIVersion)
	case what == "GET images/img/json":
		reply(http.StatusOK, map[string]any{"Id": "img", "Config": map[string]any{}})
	case what == "POST containers/create":
		f.creates++
		f.made = nil
		if err := json.NewDecoder(r.Body).Decode(&f.made); err != nil {
			reply(http.StatusBadRequest, map[string]string{"message": err.Error()})
			return
		}
		reply(http.StatusCreated, map[string]string{"Id": "c"})
	case f.made == nil:
		reply(http.StatusNotFound, map[string]string{"message": "no such container"})
	case what == "GET containers/c/json":
		reply(http.StatusOK, map[string]any{"Id": "c", "Name": "/c", "Config": f.made.Config, "HostConfig": f.made.HostConfig, "State": map[string]any{}})
	case what == "POST containers/c/start":
		f.starts++
		w.WriteHeader(http.StatusNoContent)
	case what == "POST containers/c/stop":
		w.WriteHeader(http.StatusNoContent)
	case what == "DELETE containers/c":
		f.made = nil
		w.WriteHeader(http.StatusNoContent)
	default:
		reply(http.StatusNotImplemented, map[string]string{"message": what})
	}
}

// TestAContainerKeepsItsGPUs: a container given the GPUs is known by it: one
// of its name without them conflicts, and it has them still once it is made
// again to join a tailnet, which a host that cannot make it again refuses
// before removing it. It does not start while the host's GPU is gone.
func TestAContainerKeepsItsGPUs(t *testing.T) {
	fd := &fakeDocker{}
	srv := httptest.NewServer(fd)
	defer srv.Close()
	cli, err := client.New(client.WithHost("tcp://" + srv.Listener.Addr().String()))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	manifest, disk, guestBinary := filepath.Join(dir, "nvidia_icd.json"), filepath.Join(dir, "disk"), filepath.Join(dir, "tower-guest")
	card := filepath.Join(dir, "proc", "driver", "nvidia", "gpus", "0000:01:00.0")
	dev := filepath.Join(dir, "dev")
	if err := os.Mkdir(dev, 0o750); err != nil {
		t.Fatal(err)
	}
	node := filepath.Join(dev, "nvidia0")
	for _, p := range []string{manifest, guestBinary, node} {
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []string{disk, card} {
		if err := os.MkdirAll(p, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	d, err := New(t.Context(), Config{
		Client: cli, StateDir: filepath.Join(dir, "state"), GuestBinary: guestBinary, Tailscaled: guestBinary, Tailscale: guestBinary,
		NVIDIA: &nvidia.Host{Dev: dev, Proc: filepath.Join(dir, "proc"), VulkanManifests: []string{manifest}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	hasGPU := func(when string) {
		t.Helper()
		g, err := d.Inspect(ctx, "c")
		if err != nil || !g.GPU {
			t.Errorf("%s: GPU %v, %v", when, g.GPU, err)
		}
		if h := fd.made.HostConfig; len(h.DeviceRequests) != 1 || !slices.ContainsFunc(h.Mounts, func(m mount.Mount) bool { return m.Source == manifest }) {
			t.Errorf("%s: Docker was asked for devices %v, mounts %v", when, h.DeviceRequests, h.Mounts)
		}
		// Named to Docker, so that systemd's reload does not take them away.
		if !slices.Contains(fd.made.HostConfig.Devices, device(node)) {
			t.Errorf("%s: Docker was told of the devices %v", when, fd.made.HostConfig.Devices)
		}
	}
	cs := driver.ContainerSpec{GuestSpec: driver.GuestSpec{Name: "c", Disk: disk}, Image: "img", GPU: true}
	if err := d.Create(ctx, cs); err != nil {
		t.Fatal(err)
	}
	hasGPU("as made")
	other := cs
	other.GPU = false
	if err := d.Create(ctx, other); !errors.Is(err, driver.ErrConflict) {
		t.Errorf("the same container without the GPUs: %v", err)
	}

	joins := &driver.ContainerTailnet{Hostname: "c"}
	if err := os.Rename(manifest, manifest+".gone"); err != nil {
		t.Fatal(err)
	}
	if err := d.SetTailnet(ctx, "c", joins); !errors.Is(err, driver.ErrStartFailed) {
		t.Errorf("joining on a host without NVIDIA's Vulkan driver: %v", err)
	}
	hasGPU("after a join refused")
	if err := os.Rename(manifest+".gone", manifest); err != nil {
		t.Fatal(err)
	}
	if err := d.SetTailnet(ctx, "c", joins); err != nil {
		t.Fatal(err)
	}
	if fd.creates != 2 {
		t.Fatalf("made %d times, want again to join", fd.creates)
	}
	hasGPU("made again")
	if !slices.Contains(fd.made.HostConfig.Devices, device("/dev/net/tun")) {
		t.Errorf("made again to join, its devices %v", fd.made.HostConfig.Devices)
	}

	if err := os.Remove(card); err != nil {
		t.Fatal(err)
	}
	if err := d.Start(ctx, "c"); !errors.Is(err, driver.ErrStartFailed) || !strings.Contains(err.Error(), "lent to a VM") || fd.starts != 0 {
		t.Errorf("starting it with the GPU gone: %v, started %d times", err, fd.starts)
	}
}
