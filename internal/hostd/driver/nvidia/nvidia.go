// Package nvidia finds a host's NVIDIA GPUs and what a container needs to
// draw with them, beside what NVIDIA's container toolkit gives it
// (docs/decisions/box-gpu.md).
package nvidia

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
)

// Capabilities are the driver's parts the toolkit gives a container, as
// NVIDIA_DRIVER_CAPABILITIES names them. Drawing to an X server needs
// display: without it Vulkan finds the GPU, and presenting a frame fails.
const Capabilities = "compute,utility,graphics,display"

// Where a container's loaders look for the manifests naming NVIDIA's
// Vulkan and EGL drivers, which the toolkit does not give it.
const (
	ContainerVulkanManifest = "/etc/vulkan/icd.d/nvidia_icd.json"
	ContainerEGLManifest    = "/usr/share/glvnd/egl_vendor.d/10_nvidia.json"
)

// EGLManifest names NVIDIA's EGL driver to libglvnd. Its Debian packages
// ship none.
const EGLManifest = `{"file_format_version": "1.0.0", "ICD": {"library_path": "libEGL_nvidia.so.0"}}` + "\n"

// answerTimeout is how long NVIDIA's programs have to answer.
const answerTimeout = 10 * time.Second

// answerAge is how long their answer holds while the GPUs and the loaded
// driver stay as they are: what is installed may change under them.
const answerAge = 10 * time.Minute

// graphicsLibraries are the driver's that drawing needs, which its
// compute packages leave out.
var graphicsLibraries = []string{"libGLX_nvidia.so", "libEGL_nvidia.so", "libnvidia-eglcore.so", "libnvidia-glvkspirv.so"}

// Host is the host's NVIDIA driver and container toolkit. It is safe for
// concurrent use.
type Host struct {
	// Run runs a command and returns its output, VulkanManifests are where
	// the host's may be, and Proc and Dev are /proc and /dev, unless set
	// otherwise for a test.
	Run             func(ctx context.Context, name string, args ...string) (string, error)
	VulkanManifests []string
	Proc, Dev       string

	mu sync.Mutex
	// last is what NVIDIA's programs were last asked.
	last *question
}

// question is one asking of NVIDIA's programs, of the host with cards. What
// they said is there once done is closed.
type question struct {
	cards string
	asked time.Time
	done  chan struct{}
	gpus  []driver.GPU
	err   error
}

func (q *question) answered() bool {
	select {
	case <-q.done:
		return true
	default:
		return false
	}
}

func (h *Host) run(ctx context.Context, name string, args ...string) (string, error) {
	if h.Run != nil {
		return h.Run(ctx, name, args...)
	}
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		err = fmt.Errorf("%s: %w: %s", name, err, strings.TrimSpace(string(out)+" "+string(exit.Stderr)))
	}
	return string(out), err
}

// cards tells the GPUs NVIDIA's kernel driver has now, and its version,
// from any others; "" when it has none, or is not loaded, as while the GPU
// is lent to a VM. It runs nothing, which could load the driver again.
func (h *Host) cards() string {
	dir := filepath.Join(cmp.Or(h.Proc, "/proc"), "driver", "nvidia")
	entries, err := os.ReadDir(filepath.Join(dir, "gpus"))
	if err != nil || len(entries) == 0 {
		return ""
	}
	version, _ := os.ReadFile(filepath.Join(dir, "version")) //nolint:gosec // The kernel's own.
	id := string(version)
	for _, e := range entries {
		id += e.Name() + "\n"
	}
	return id
}

// Present says NVIDIA's kernel driver has a GPU now.
func (h *Host) Present() bool { return h.cards() != "" }

// sharedDevices are the driver's devices beside one for each GPU.
var sharedDevices = []string{"nvidiactl", "nvidia-uvm", "nvidia-uvm-tools", "nvidia-modeset"}

// Devices are the driver's device files there are, that a container given
// the GPUs opens. It runs nothing: the toolkit makes them at boot, before
// Docker starts.
func (h *Host) Devices() []string {
	dev := cmp.Or(h.Dev, "/dev")
	found, _ := filepath.Glob(filepath.Join(dev, "nvidia[0-9]*")) // Its one error is of the pattern.
	for _, name := range sharedDevices {
		p := filepath.Join(dev, name)
		if _, err := os.Stat(p); err == nil {
			found = append(found, p)
		}
	}
	return found
}

// VulkanManifest is the host's own, "" when it has none.
func (h *Host) VulkanManifest() string {
	paths := h.VulkanManifests
	if paths == nil {
		paths = []string{"/etc/vulkan/icd.d/nvidia_icd.json", "/usr/share/vulkan/icd.d/nvidia_icd.json"}
	}
	for _, p := range paths {
		if st, err := os.Stat(p); err == nil && st.Mode().IsRegular() {
			return p
		}
	}
	return ""
}

// GPUs are the host's that a container can compute and draw with: none on
// a host whose kernel has none, an error saying what is missing on one
// whose GPUs a container cannot use.
//
// NVIDIA's programs are asked again once the GPUs or the loaded driver
// changed, after a failure, or after answerAge. One that does not answer is
// not waited for past answerTimeout, nor started again while it runs: a
// process waiting on a GPU that fell off its bus cannot be killed.
func (h *Host) GPUs(ctx context.Context) ([]driver.GPU, error) {
	cards := h.cards()
	if cards == "" {
		return nil, nil
	}
	h.mu.Lock()
	q := h.last
	if q == nil || q.answered() && (q.err != nil || q.cards != cards || time.Since(q.asked) >= answerAge) {
		q = &question{cards: cards, asked: time.Now(), done: make(chan struct{})}
		h.last = q
		ctx := context.WithoutCancel(ctx)
		go func() {
			defer close(q.done)
			q.gpus, q.err = h.ask(ctx)
		}()
		h.mu.Unlock()
		timeout := time.NewTimer(answerTimeout)
		defer timeout.Stop()
		select {
		case <-q.done:
		case <-timeout.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	} else {
		h.mu.Unlock()
	}
	switch {
	case !q.answered():
		return nil, errors.New("NVIDIA's driver does not answer")
	case q.err != nil:
		return nil, q.err
	case len(q.gpus) > 0 && h.VulkanManifest() == "":
		return nil, missingGraphics("nvidia_icd.json")
	}
	return slices.Clone(q.gpus), nil
}

func missingGraphics(what ...string) error {
	return fmt.Errorf("the driver's graphics packages are not installed: no %s", strings.Join(what, ", "))
}

// ask asks NVIDIA's programs for the GPUs, and whether the toolkit has the
// libraries drawing with them needs.
func (h *Host) ask(ctx context.Context) ([]driver.GPU, error) {
	ctx, cancel := context.WithTimeout(ctx, answerTimeout)
	defer cancel()
	out, err := h.run(ctx, "nvidia-smi", "--query-gpu=name,memory.total,driver_version", "--format=csv,noheader,nounits")
	if err != nil {
		return nil, err
	}
	var gpus []driver.GPU
	for line := range strings.Lines(out) {
		f := strings.Split(strings.TrimSpace(line), ", ")
		if len(f) != 3 {
			return nil, fmt.Errorf("nvidia-smi: %q", line)
		}
		mib, _ := strconv.ParseUint(f[1], 10, 64)
		gpus = append(gpus, driver.GPU{Name: f[0], Memory: mib << 20, DriverVersion: f[2]})
	}
	libs, err := h.run(ctx, "nvidia-container-cli", "list", "--libraries")
	if errors.Is(err, exec.ErrNotFound) {
		return nil, errors.New("NVIDIA's container toolkit is not installed")
	}
	if err != nil {
		return nil, err
	}
	var missing []string
	for _, l := range graphicsLibraries {
		if !strings.Contains(libs, "/"+l) {
			missing = append(missing, l)
		}
	}
	if len(missing) > 0 {
		return nil, missingGraphics(missing...)
	}
	return gpus, nil
}
