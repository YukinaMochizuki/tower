package nvidia_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
	"github.com/YukinaMochizuki/tower/internal/hostd/driver/nvidia"
)

const (
	laptop  = "NVIDIA GeForce RTX 3050 Ti Laptop GPU, 4096, 620.70.10\n"
	compute = "/usr/lib/x86_64-linux-gnu/libcuda.so.620.70.10\n"
	drawing = compute + "/usr/lib/x86_64-linux-gnu/libGLX_nvidia.so.620.70.10\n/usr/lib/x86_64-linux-gnu/libEGL_nvidia.so.620.70.10\n" +
		"/usr/lib/x86_64-linux-gnu/libnvidia-eglcore.so.620.70.10\n/usr/lib/x86_64-linux-gnu/libnvidia-glvkspirv.so.620.70.10\n"
)

// TestGPUs: only GPUs a container can draw with are the host's to give,
// and one it cannot says what is missing.
func TestGPUs(t *testing.T) {
	manifest := filepath.Join(t.TempDir(), "nvidia_icd.json")
	if err := os.WriteFile(manifest, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	broken := errors.New("couldn't communicate with the NVIDIA driver")
	proc := procWith(t, "0000:01:00.0")
	type result struct {
		out string
		err error
	}
	gone := result{err: &exec.Error{Name: "x", Err: exec.ErrNotFound}}
	one := []driver.GPU{{Name: "NVIDIA GeForce RTX 3050 Ti Laptop GPU", Memory: 4 << 30, DriverVersion: "620.70.10"}}
	for name, tc := range map[string]struct {
		smi, cli  result
		manifests []string
		want      []driver.GPU
		wantErr   string
	}{
		"no nvidia-smi":        {smi: gone, wantErr: exec.ErrNotFound.Error()},
		"a broken driver":      {smi: result{err: broken}, wantErr: broken.Error()},
		"other words":          {smi: result{out: "No devices were found\n"}, wantErr: "No devices were found"},
		"no toolkit":           {smi: result{out: laptop}, cli: gone, wantErr: "container toolkit is not installed"},
		"for computing alone":  {smi: result{out: laptop}, cli: result{out: compute}, manifests: []string{manifest}, wantErr: "libGLX_nvidia.so"},
		"no Vulkan manifest":   {smi: result{out: laptop}, cli: result{out: drawing}, manifests: []string{manifest + ".not"}, wantErr: "nvidia_icd.json"},
		"for drawing":          {smi: result{out: laptop}, cli: result{out: drawing}, manifests: []string{manifest + ".not", manifest}, want: one},
		"two of them":          {smi: result{out: laptop + laptop}, cli: result{out: drawing}, manifests: []string{manifest}, want: append(one[:1:1], one...)},
		"memory it cannot say": {smi: result{out: "X, [N/A], 1\n"}, cli: result{out: drawing}, manifests: []string{manifest}, want: []driver.GPU{{Name: "X", DriverVersion: "1"}}},
	} {
		t.Run(name, func(t *testing.T) {
			h := &nvidia.Host{Proc: proc, VulkanManifests: tc.manifests, Run: func(_ context.Context, name string, _ ...string) (string, error) {
				r := tc.smi
				if name == "nvidia-container-cli" {
					r = tc.cli
				}
				return r.out, r.err
			}}
			got, err := h.GPUs(t.Context())
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got %+v, want %+v", got, tc.want)
			}
			if (err == nil) != (tc.wantErr == "") || (err != nil && !strings.Contains(err.Error(), tc.wantErr)) {
				t.Errorf("error %v, want %q", err, tc.wantErr)
			}
		})
	}
}

func TestTheEGLManifestIsJSON(t *testing.T) {
	if !json.Valid([]byte(nvidia.EGLManifest)) {
		t.Error(nvidia.EGLManifest)
	}
}

// procWith is a /proc whose NVIDIA driver has GPUs at these addresses.
func procWith(t *testing.T, gpus ...string) string {
	t.Helper()
	proc := t.TempDir()
	for _, g := range gpus {
		if err := os.MkdirAll(filepath.Join(proc, "driver", "nvidia", "gpus", g), 0o750); err != nil {
			t.Fatal(err)
		}
	}
	return proc
}

// TestNVIDIAIsAskedOnlyOnAChange: a host without a GPU runs none of
// NVIDIA's programs, which would load its driver under a VM the GPU is lent
// to; one with a GPU asks them once, and again after a failure and once its
// GPUs change.
func TestNVIDIAIsAskedOnlyOnAChange(t *testing.T) {
	proc := procWith(t)
	manifest := filepath.Join(t.TempDir(), "nvidia_icd.json")
	if err := os.WriteFile(manifest, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	asked, broken := 0, error(nil)
	h := &nvidia.Host{Proc: proc, VulkanManifests: []string{manifest}, Run: func(_ context.Context, name string, _ ...string) (string, error) {
		if name == "nvidia-container-cli" {
			return drawing, nil
		}
		asked++
		return laptop, broken
	}}
	look := func(what string, wantGPUs, wantAsked int, wantErr bool) {
		t.Helper()
		gpus, err := h.GPUs(t.Context())
		if len(gpus) != wantGPUs || asked != wantAsked || (err != nil) != wantErr {
			t.Errorf("%s: %d GPUs, asked %d times, %v; want %d, %d, failing %v", what, len(gpus), asked, err, wantGPUs, wantAsked, wantErr)
		}
	}
	card := filepath.Join(proc, "driver", "nvidia", "gpus", "0000:01:00.0")
	look("no driver", 0, 0, false)
	if err := os.MkdirAll(card, 0o750); err != nil {
		t.Fatal(err)
	}
	broken = errors.New("not yet")
	look("a GPU, its driver failing", 0, 1, true)
	broken = nil
	look("a GPU, its driver answering", 1, 2, false)
	look("the same GPU", 1, 2, false)
	if err := os.Remove(manifest); err != nil {
		t.Fatal(err)
	}
	look("its Vulkan driver removed", 0, 2, true)
	if err := os.WriteFile(manifest, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(card); err != nil {
		t.Fatal(err)
	}
	look("the GPU lent to a VM", 0, 2, false)
	if err := os.Mkdir(filepath.Join(proc, "driver", "nvidia", "gpus", "0000:02:00.0"), 0o750); err != nil {
		t.Fatal(err)
	}
	look("another GPU", 1, 3, false)
}

// TestADriverThatDoesNotAnswerIsNotWaitedFor: nor is it asked again before
// it does.
func TestADriverThatDoesNotAnswerIsNotWaitedFor(t *testing.T) {
	proc := procWith(t, "0000:01:00.0")
	synctest.Test(t, func(t *testing.T) {
		stuck, asked := make(chan struct{}), atomic.Int32{}
		h := &nvidia.Host{Proc: proc, Run: func(context.Context, string, ...string) (string, error) {
			asked.Add(1)
			<-stuck // whatever its context says, as an unkillable process is
			return "", errors.New("fell off its bus")
		}}
		for i, wait := range []time.Duration{10 * time.Second, 0} {
			start := time.Now()
			if _, err := h.GPUs(t.Context()); err == nil || !strings.Contains(err.Error(), "does not answer") {
				t.Errorf("look %d: %v", i, err)
			}
			if d := time.Since(start); d != wait {
				t.Errorf("look %d waited %s, want %s", i, d, wait)
			}
		}
		if n := asked.Load(); n != 1 {
			t.Errorf("asked %d times while it did not answer", n)
		}
		close(stuck)
		synctest.Wait()
		if _, err := h.GPUs(t.Context()); err == nil || !strings.Contains(err.Error(), "fell off") || asked.Load() != 2 {
			t.Errorf("once it answers: %v, asked %d times", err, asked.Load())
		}
	})
}

// TestAnAnswerAges: packages changed under a loaded driver are noticed,
// though not at every look.
func TestAnAnswerAges(t *testing.T) {
	proc, manifest := procWith(t, "0000:01:00.0"), filepath.Join(t.TempDir(), "nvidia_icd.json")
	if err := os.WriteFile(manifest, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		libs := drawing
		h := &nvidia.Host{Proc: proc, VulkanManifests: []string{manifest}, Run: func(_ context.Context, name string, _ ...string) (string, error) {
			if name == "nvidia-container-cli" {
				return libs, nil
			}
			return laptop, nil
		}}
		for _, tc := range []struct {
			after time.Duration
			ok    bool
		}{{0, true}, {9 * time.Minute, true}, {time.Minute, false}} {
			time.Sleep(tc.after) //nolint:forbidigo // The fake clock of synctest: the answer ages.
			if gpus, err := h.GPUs(t.Context()); (err == nil) != tc.ok || (len(gpus) == 1) != tc.ok {
				t.Errorf("%s later: %v, %v; want GPUs %v", tc.after, gpus, err, tc.ok)
			}
			libs = compute
		}
	})
}

// TestDevices: one for each GPU and those they share, and no other of the
// driver's files; those there are, on a host that lacks some.
func TestDevices(t *testing.T) {
	dev := t.TempDir()
	h := &nvidia.Host{Dev: dev}
	if got := h.Devices(); len(got) != 0 {
		t.Errorf("on a host with none: %v", got)
	}
	var want []string
	for _, add := range [][]string{{"nvidia0", "nvidia1", "nvidiactl"}, {"nvidia-uvm", "nvidia-uvm-tools", "nvidia-modeset"}} {
		for _, n := range append([]string{"nvidia-caps", "null"}, add...) {
			if err := os.WriteFile(filepath.Join(dev, n), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		for _, n := range add {
			want = append(want, filepath.Join(dev, n))
		}
		if got := h.Devices(); !reflect.DeepEqual(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
	}
}
