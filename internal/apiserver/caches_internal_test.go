package apiserver

import (
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/provider/hangar"
)

// TestABoxsCachesAreInItsWorkspace: every cache variable points under
// CacheDir, but one the devcontainer's containerEnv or the image's own ENV
// sets, which is left as it is.
func TestABoxsCachesAreInItsWorkspace(t *testing.T) {
	t.Parallel()
	want := map[string]string{
		"GOCACHE":               "/workspace/.ws-cache/go-build",
		"GOMODCACHE":            "/workspace/.ws-cache/go-mod",
		"npm_config_cache":      "/workspace/.ws-cache/npm",
		"npm_config_store_dir":  "/workspace/.ws-cache/pnpm-store",
		"PUPPETEER_CACHE_DIR":   "/workspace/.ws-cache/puppeteer",
		"PIP_CACHE_DIR":         "/workspace/.ws-cache/pip",
		"UV_CACHE_DIR":          "/workspace/.ws-cache/uv",
		"BUN_INSTALL_CACHE_DIR": "/workspace/.ws-cache/bun",
		"MISE_DATA_DIR":         "/workspace/.ws-cache/mise",
	}
	if got := boxEnv(nil, nil); !maps.Equal(got, want) {
		t.Errorf("a box of neither: %v, want %v", got, want)
	}

	containerEnv := map[string]string{"GOMODCACHE": "/go/pkg/mod", "GOFLAGS": "-mod=mod"}
	got := boxEnv(containerEnv, []string{"PATH=/usr/bin", "GOCACHE=/cache/go", "UV_CACHE_DIR", "MISE_DATA_DIR="})
	want["GOMODCACHE"], want["GOFLAGS"] = "/go/pkg/mod", "-mod=mod"
	for _, k := range []string{"GOCACHE", "UV_CACHE_DIR", "MISE_DATA_DIR"} {
		delete(want, k)
	}
	if !maps.Equal(got, want) {
		t.Errorf("a box whose containerEnv and image set some: %v, want %v", got, want)
	}
	if containerEnv["GOCACHE"] != "" || len(containerEnv) != 2 {
		t.Errorf("the containerEnv given was changed: %v", containerEnv)
	}

	// An XDG base directory places mise's and puppeteer's tools; npm reads
	// its variables in any case.
	got = boxEnv(map[string]string{"XDG_CACHE_HOME": "/cache"}, []string{"XDG_DATA_HOME=/data", "NPM_CONFIG_CACHE=/npm"})
	for _, k := range []string{"MISE_DATA_DIR", "PUPPETEER_CACHE_DIR", "npm_config_cache"} {
		if v, ok := got[k]; ok {
			t.Errorf("%s set to %q, which the image or the devcontainer places", k, v)
		}
	}
	if got["npm_config_store_dir"] == "" || got["GOCACHE"] == "" {
		t.Errorf("a box whose image places some caches: %v", got)
	}
}

// TestAToolDirectoryTheImageFilledIsKept: a tool directory under the
// caches is made a link to the image's own at its default location when
// that holds anything, and left alone otherwise: when the image has none,
// when it is there already, when the box's environment places it
// elsewhere.
func TestAToolDirectoryTheImageFilledIsKept(t *testing.T) {
	t.Parallel()
	run := func(t *testing.T, home string, env ...string) string {
		t.Helper()
		cache := filepath.Join(home, "ws-cache")
		c := adoptToolDirsUnder(cache)
		cmd := exec.Command(c[0], c[1:]...)
		cmd.Env = append([]string{"HOME=" + home, "PATH=" + os.Getenv("PATH")}, env...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return cache
	}
	fill := func(t *testing.T, dir string) {
		t.Helper()
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "tool"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("filled", func(t *testing.T) {
		// A path with a space is one path.
		home := filepath.Join(t.TempDir(), "a home")
		fill(t, filepath.Join(home, ".local/share/mise"))
		fill(t, filepath.Join(home, "xdg-cache/puppeteer"))
		cache := filepath.Join(home, "ws-cache")
		run(t, home, "MISE_DATA_DIR="+cache+"/mise", "PUPPETEER_CACHE_DIR="+cache+"/puppeteer", "XDG_CACHE_HOME="+home+"/xdg-cache")
		for link, want := range map[string]string{"mise": home + "/.local/share/mise", "puppeteer": home + "/xdg-cache/puppeteer"} {
			if got, err := os.Readlink(filepath.Join(cache, link)); err != nil || got != want {
				t.Errorf("%s: %q, %v; want a link to %s", link, got, err, want)
			}
		}
	})
	t.Run("left alone", func(t *testing.T) {
		home := t.TempDir()
		fill(t, filepath.Join(home, ".cache/puppeteer"))
		if err := os.MkdirAll(filepath.Join(home, ".local/share/mise"), 0o755); err != nil {
			t.Fatal(err)
		}
		cache := filepath.Join(home, "ws-cache")
		fill(t, filepath.Join(cache, "puppeteer"))
		run(t, home, "MISE_DATA_DIR="+cache+"/mise", "PUPPETEER_CACHE_DIR="+cache+"/puppeteer")
		if _, err := os.Lstat(filepath.Join(cache, "mise")); !os.IsNotExist(err) {
			t.Errorf("mise's directory made of an image that has none: %v", err)
		}
		if fi, err := os.Lstat(filepath.Join(cache, "puppeteer")); err != nil || fi.Mode()&os.ModeSymlink != 0 {
			t.Errorf("puppeteer's directory, there already, was replaced: %v, %v", fi, err)
		}
		other := t.TempDir()
		fill(t, filepath.Join(other, ".local/share/mise"))
		run(t, other, "MISE_DATA_DIR=/elsewhere/mise")
		if _, err := os.Lstat(filepath.Join(other, "ws-cache")); !os.IsNotExist(err) {
			t.Errorf("a tool directory the box's environment does not place under the caches was linked: %v", err)
		}
	})
}

// TestAWarmBuildersWorkspaceStartsAtTheLastGoldensSize: a builder's
// /workspace starts a quarter over what the repository's last warm golden
// held, within the box disk settings, and as a box's for the first one;
// on a hostd target it is a box's.
func TestAWarmBuildersWorkspaceStartsAtTheLastGoldensSize(t *testing.T) {
	t.Parallel()
	hangar := &targetsv1alpha1.Target{Spec: &targetsv1alpha1.TargetSpec{Provider: &targetsv1alpha1.TargetSpec_Hangar{Hangar: &targetsv1alpha1.HangarTarget{}}}}
	for last, want := range map[uint64]string{0: "2Gi", 1 << 30: "2Gi", 7 << 30: "9Gi", 8 << 30: "10Gi", 100 << 30: "30Gi"} {
		r, g := builderDisks(hangar, last)
		if r.GetDisk() != want || r.GetMemory() != "4Gi" || g.GetWorkspaceMax() != "30Gi" || g.GetRoot() != "2Gi" {
			t.Errorf("after a golden of %d bytes: %v, %v; want /workspace at %s", last, r, g, want)
		}
	}
	hostd := &targetsv1alpha1.Target{Spec: &targetsv1alpha1.TargetSpec{Provider: &targetsv1alpha1.TargetSpec_Hostd{Hostd: &targetsv1alpha1.HostdTarget{}}}}
	if r, g := builderDisks(hostd, 7<<30); r.GetDisk() != "40Gi" || g != nil {
		t.Errorf("a builder on a hostd target: %v, %v", r, g)
	}
}

// TestGrowStepsCountAsHangarGrows: the steps a disk takes to its max are
// hangar's, by a factor or a quantity, each rounded up to whole Gi and the
// max down; a step hangar refuses takes none.
func TestGrowStepsCountAsHangarGrows(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		start, maxSize uint64
		step           string
		want           int
	}{
		{2 << 30, 30 << 30, "2x", 4},
		{2 << 30, 30 << 30, "", 4},
		{2 << 30, 30 << 30, "4Gi", 7},
		{2 << 30, 30 << 30, "1.5x", 7},
		{2 << 30, 30<<30 + 1<<29, "4Gi", 7},
		{30 << 30, 30 << 30, "4Gi", 0},
		{2 << 30, 30 << 30, "1x", 0},
	} {
		if got := growSteps(tc.start, tc.maxSize, tc.step); got != tc.want {
			t.Errorf("from %d to %d by %q: %d steps, want %d", tc.start, tc.maxSize, tc.step, got, tc.want)
		}
	}
}

// TestABoxsDisksGrowOnAHangarTarget: a box's disks grow on a hangar
// target, from tower's defaults or the target's settings, its own
// resources.disk the start of /workspace; on a hostd target they do not,
// and the box's CPU and memory are its own, else the target's, else tower's
// defaults, which a hangar target's box_cpu and box_memory leave alone.
func TestABoxsDisksGrowOnAHangarTarget(t *testing.T) {
	t.Parallel()
	hangar := func(set *targetsv1alpha1.TargetSettings) *targetsv1alpha1.Target {
		return &targetsv1alpha1.Target{Spec: &targetsv1alpha1.TargetSpec{
			Provider: &targetsv1alpha1.TargetSpec_Hangar{Hangar: &targetsv1alpha1.HangarTarget{}}, Settings: set,
		}}
	}
	hostd := &targetsv1alpha1.Target{Spec: &targetsv1alpha1.TargetSpec{Provider: &targetsv1alpha1.TargetSpec_Hostd{Hostd: &targetsv1alpha1.HostdTarget{}}}}
	sized := &targetsv1alpha1.TargetSettings{BoxCpu: "8", BoxMemory: "8Gi"}
	sizedHostd := proto.Clone(hostd).(*targetsv1alpha1.Target)
	sizedHostd.Spec.Settings = sized
	// /workspace grows by 4Gi at 80%, the root by 2Gi at 90%.
	defaults := &envv1alpha1.DiskGrowth{
		WorkspaceMax: "30Gi", Root: "2Gi", RootMax: "30Gi", Threshold: "80%", Step: "4Gi", RootThreshold: "90%", RootStep: "2Gi",
	}
	for what, tc := range map[string]struct {
		target    *targetsv1alpha1.Target
		box       *envv1alpha1.Resources
		resources *envv1alpha1.Resources
		growth    *envv1alpha1.DiskGrowth
	}{
		"hostd": {
			target: hostd, resources: &envv1alpha1.Resources{Cpu: "2", Memory: "4Gi", Disk: "40Gi"},
		},
		"hostd, the box's own disk": {
			target: hostd, box: &envv1alpha1.Resources{Disk: "8Gi"}, resources: &envv1alpha1.Resources{Cpu: "2", Memory: "4Gi", Disk: "8Gi"},
		},
		"hostd, the target's settings": {
			target: sizedHostd, resources: &envv1alpha1.Resources{Cpu: "8", Memory: "8Gi", Disk: "40Gi"},
		},
		"hostd, the box's own over the target's": {
			target: sizedHostd, box: &envv1alpha1.Resources{Cpu: "3"}, resources: &envv1alpha1.Resources{Cpu: "3", Memory: "8Gi", Disk: "40Gi"},
		},
		"hangar, a hostd target's settings": {
			target: hangar(sized), resources: &envv1alpha1.Resources{Cpu: "2", Memory: "2Gi", Disk: "2Gi"},
			growth: defaults,
		},
		"hangar, tower's defaults": {
			target: hangar(nil), resources: &envv1alpha1.Resources{Cpu: "2", Memory: "2Gi", Disk: "2Gi"},
			growth: defaults,
		},
		"hangar, the target's settings": {
			target: hangar(&targetsv1alpha1.TargetSettings{
				BoxWorkspaceDisk: "3Gi", BoxWorkspaceDiskMax: "60Gi", BoxRootDisk: "8Gi", BoxRootDiskMax: "16Gi",
				BoxWorkspaceDiskGrowThreshold: "70%", BoxWorkspaceDiskGrowStep: "1.5x", BoxRootDiskGrowThreshold: "95%", BoxRootDiskGrowStep: "1Gi",
			}),
			box:       &envv1alpha1.Resources{Cpu: "4"},
			resources: &envv1alpha1.Resources{Cpu: "4", Memory: "2Gi", Disk: "3Gi"},
			growth: &envv1alpha1.DiskGrowth{
				WorkspaceMax: "60Gi", Root: "8Gi", RootMax: "16Gi", Threshold: "70%", Step: "1.5x", RootThreshold: "95%", RootStep: "1Gi",
			},
		},
		"hangar, the box's own disk": {
			target: hangar(nil), box: &envv1alpha1.Resources{Disk: "50Gi"}, resources: &envv1alpha1.Resources{Cpu: "2", Memory: "2Gi", Disk: "50Gi"},
			growth: defaults,
		},
	} {
		r, g := boxDisks(tc.target, tc.box)
		if !proto.Equal(r, tc.resources) || !proto.Equal(g, tc.growth) {
			t.Errorf("%s: resources %v, growth %v; want %v, %v", what, r, g, tc.resources, tc.growth)
		}
	}
}

// TestABoxReservesItsTargetsShareOfItsMemory: on a hangar target a box
// reserves box_memory_reserved_percent of its memory, rounded up to a
// whole 256Mi and 512Mi at least, and all of it when that is all of it,
// when the setting is unset or 100, or on a hostd target.
func TestABoxReservesItsTargetsShareOfItsMemory(t *testing.T) {
	t.Parallel()
	hangar := func(percent int32) *targetsv1alpha1.Target {
		return &targetsv1alpha1.Target{Spec: &targetsv1alpha1.TargetSpec{
			Provider: &targetsv1alpha1.TargetSpec_Hangar{Hangar: &targetsv1alpha1.HangarTarget{}},
			Settings: &targetsv1alpha1.TargetSettings{BoxMemoryReservedPercent: percent},
		}}
	}
	hostd := &targetsv1alpha1.Target{Spec: &targetsv1alpha1.TargetSpec{
		Provider: &targetsv1alpha1.TargetSpec_Hostd{Hostd: &targetsv1alpha1.HostdTarget{}},
		Settings: &targetsv1alpha1.TargetSettings{BoxMemoryReservedPercent: 25},
	}}
	for _, tc := range []struct {
		target *targetsv1alpha1.Target
		memory string
		want   string
	}{
		{hangar(25), "2Gi", "512Mi"},
		{hangar(25), "2048Mi", "512Mi"},
		{hangar(25), "4Gi", "1024Mi"},
		{hangar(25), "6Gi", "1536Mi"},
		{hangar(25), "6144Mi", "1536Mi"},
		{hangar(25), "16Gi", "4096Mi"},
		// Rounded up to a whole 256Mi: 614.4Mi.
		{hangar(30), "2Gi", "768Mi"},
		// 512Mi at least, and none below a memory that is no more than it.
		{hangar(25), "1Gi", "512Mi"},
		{hangar(10), "2Gi", "512Mi"},
		{hangar(25), "512Mi", ""},
		{hangar(25), "768Mi", "512Mi"},
		{hangar(50), "2Gi", "1024Mi"},
		{hangar(99), "2Gi", ""},
		{hangar(100), "2Gi", ""},
		{hangar(0), "2Gi", ""},
		{hangar(101), "2Gi", ""},
		{hangar(25), "lots", ""},
		{hostd, "2Gi", ""},
	} {
		if got := boxMemoryReserved(tc.target, tc.memory); got != tc.want {
			t.Errorf("%d%% of %s on %v: %q, want %q", tc.target.GetSpec().GetSettings().GetBoxMemoryReservedPercent(), tc.memory,
				providerOf(tc.target), got, tc.want)
		}
	}
}

// TestTheSystemContainerReservesItsTargetsShare: a hangar target's system
// container reserves system_memory_reserved_percent of its memory, by the
// rule a box's follows, and the other shares are not its.
func TestTheSystemContainerReservesItsTargetsShare(t *testing.T) {
	t.Parallel()
	hangar := func(set *targetsv1alpha1.TargetSettings) *targetsv1alpha1.Target {
		return &targetsv1alpha1.Target{Spec: &targetsv1alpha1.TargetSpec{
			Provider: &targetsv1alpha1.TargetSpec_Hangar{Hangar: &targetsv1alpha1.HangarTarget{}}, Settings: set,
		}}
	}
	hostd := &targetsv1alpha1.Target{Spec: &targetsv1alpha1.TargetSpec{
		Provider: &targetsv1alpha1.TargetSpec_Hostd{Hostd: &targetsv1alpha1.HostdTarget{}},
		Settings: &targetsv1alpha1.TargetSettings{SystemMemoryReservedPercent: 50},
	}}
	for what, tc := range map[string]struct {
		target *targetsv1alpha1.Target
		want   string
	}{
		"50%":                      {hangar(&targetsv1alpha1.TargetSettings{SystemMemoryReservedPercent: 50}), "2048Mi"},
		"unset":                    {hangar(nil), ""},
		"only the boxes' and more": {hangar(&targetsv1alpha1.TargetSettings{BoxMemoryReservedPercent: 25, BoostMemoryReservedPercent: 25, MachineMemoryReservedPercent: 25}), ""},
		"on hostd":                 {hostd, ""},
	} {
		if got := systemMemoryReserved(tc.target, "4Gi"); got != tc.want {
			t.Errorf("%s: the system container of 4Gi reserves %q, want %q", what, got, tc.want)
		}
	}
}

// TestABoxsDiskStatusIsHowItsInstanceGrows: a box's disks are its
// instance's, as the provider grows them: an instance written before the
// root had its own threshold and step grows its root as /workspace, one
// written before the root grew says only /workspace, and one whose disks
// do not grow says none.
func TestABoxsDiskStatusIsHowItsInstanceGrows(t *testing.T) {
	t.Parallel()
	every := durationpb.New(hangar.GrowthCheckEvery)
	instance := func(g *envv1alpha1.DiskGrowth) *envv1alpha1.Instance {
		return &envv1alpha1.Instance{Spec: &envv1alpha1.InstanceSpec{Resources: &envv1alpha1.Resources{Disk: "40Gi"}, DiskGrowth: g}}
	}
	workspace := &envv1alpha1.BoxDisk{Path: "/workspace", Size: "40Gi", SizeIsStart: true, Threshold: "80%", Step: "2x", Max: "40Gi", CheckInterval: every}
	for what, tc := range map[string]struct {
		in   *envv1alpha1.Instance
		want []*envv1alpha1.BoxDisk
	}{
		"no growth": {in: instance(nil)},
		"before the root's own threshold and step": {
			in:   instance(&envv1alpha1.DiskGrowth{WorkspaceMax: "30Gi", Root: "5Gi", RootMax: "30Gi", Threshold: "80%", Step: "2x"}),
			want: []*envv1alpha1.BoxDisk{workspace, {Path: "/", Size: "5Gi", SizeIsStart: true, Threshold: "80%", Step: "2x", Max: "30Gi", CheckInterval: every}},
		},
		"before the root grew": {
			in:   instance(&envv1alpha1.DiskGrowth{WorkspaceMax: "30Gi", Threshold: "80%", Step: "2x"}),
			want: []*envv1alpha1.BoxDisk{workspace},
		},
	} {
		got := boxDiskStatus(tc.in)
		if !slices.EqualFunc(got, tc.want, func(a, b *envv1alpha1.BoxDisk) bool { return proto.Equal(a, b) }) {
			t.Errorf("%s: disks %v, want %v", what, got, tc.want)
		}
	}
}
