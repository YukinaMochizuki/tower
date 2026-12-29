package apiserver_test

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apiserver"
	"github.com/YukinaMochizuki/tower/internal/client"
)

func hangarTarget(name string) *targetsv1alpha1.Target {
	return &targetsv1alpha1.Target{
		Metadata: hostdTarget(name).GetMetadata(),
		Spec: &targetsv1alpha1.TargetSpec{Provider: &targetsv1alpha1.TargetSpec_Hangar{Hangar: &targetsv1alpha1.HangarTarget{
			Endpoint: "https://hangar.example.com", Project: "tower", CredentialSecret: "hangar-token",
			BaseImages: hangarImages(),
		}}},
	}
}

// hangarImages maps each base image tower declares to a hangar Image, as
// a hangar target's administrator does: "ubuntu-24.04" to "ubuntu-24-04".
func hangarImages() map[string]string {
	m := map[string]string{}
	for _, d := range apiserver.DeclaredBaseImages() {
		m[d.Name] = strings.ReplaceAll(d.Name, ".", "-")
	}
	return m
}

// hangarOffered are the base images a hangar target of hangarImages
// offers, as its provider reports them: each with its Image file's
// digest.
func hangarOffered() []*targetsv1alpha1.OfferedBaseImage {
	var out []*targetsv1alpha1.OfferedBaseImage
	for _, d := range apiserver.DeclaredBaseImages() {
		image := strings.ReplaceAll(d.Name, ".", "-")
		sum := sha256.Sum256([]byte("hangar image " + image))
		out = append(out, &targetsv1alpha1.OfferedBaseImage{Name: d.Name, Digest: "sha256:" + hex.EncodeToString(sum[:]), Source: "hangar Image " + image})
	}
	return out
}

// applyAs applies obj of kind r with c, and returns the error.
func applyAs(t *testing.T, c clients, r registry.Resource, obj proto.Message) error {
	t.Helper()
	_, err := c.generic.Apply(t.Context(), r, obj)
	return err
}

func TestTargetsAreChecked(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	a := e.as(admin)
	if err := applyAs(t, a, registry.Target, hangarTarget("h")); err != nil {
		t.Fatal(err)
	}
	if err := applyAs(t, a, registry.Target, hostdTarget("d")); err != nil {
		t.Fatal(err)
	}
	bad := map[string]func(*targetsv1alpha1.Target){
		"no provider":          func(t *targetsv1alpha1.Target) { t.Spec.Provider = nil },
		"an http endpoint":     func(t *targetsv1alpha1.Target) { t.Spec.GetHangar().Endpoint = "http://hangar.example.com" },
		"no endpoint":          func(t *targetsv1alpha1.Target) { t.Spec.GetHangar().Endpoint = "" },
		"no project":           func(t *targetsv1alpha1.Target) { t.Spec.GetHangar().Project = "" },
		"no credential secret": func(t *targetsv1alpha1.Target) { t.Spec.GetHangar().CredentialSecret = "" },
		"a budget that is no quantity": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{WarmBudget: "lots"}
		},
		"a negative idle time": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{IdleStopAfter: durationpb.New(-1)}
		},
		"negative commits behind": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{WarmMaxCommitsBehind: -1}
		},
		"a negative settle": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{WarmSettle: durationpb.New(-1)}
		},
		"an off-peak window that is no time of day": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{WarmOffPeak: &targetsv1alpha1.TimeWindow{Start: "2am", End: "06:00"}}
		},
		"an off-peak window past the day": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{WarmOffPeak: &targetsv1alpha1.TimeWindow{Start: "02:00", End: "24:30"}}
		},
		"an off-peak window that ends as it starts": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{WarmOffPeak: &targetsv1alpha1.TimeWindow{Start: "02:00", End: "02:00"}}
		},
		"an off-peak window in no time zone": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{WarmOffPeak: &targetsv1alpha1.TimeWindow{Start: "02:00", End: "06:00", TimeZone: "Asia/Nowhere"}}
		},
		"an off-peak window in the host's time zone": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{WarmOffPeak: &targetsv1alpha1.TimeWindow{Start: "02:00", End: "06:00", TimeZone: "Local"}}
		},
		"a box disk that is no quantity": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxRootDiskMax: "big"}
		},
		"a box disk under 1Gi": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxWorkspaceDisk: "512Mi"}
		},
		"a box root disk under hangar's least, 2Gi": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxRootDisk: "1Gi"}
		},
		"a box disk starting over its max": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxWorkspaceDisk: "10Gi", BoxWorkspaceDiskMax: "5Gi"}
		},
		"a box disk max under tower's start": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxWorkspaceDiskMax: "1Gi"}
		},
		"a grow threshold under hangar's 50%": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxWorkspaceDiskGrowThreshold: "49%"}
		},
		"a grow threshold over hangar's 95%": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxRootDiskGrowThreshold: "96%"}
		},
		"a grow threshold that is no whole percentage": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxRootDiskGrowThreshold: "85.5%"}
		},
		"a grow threshold with no %": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxWorkspaceDiskGrowThreshold: "80"}
		},
		"a grow factor of 1x": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxWorkspaceDiskGrowStep: "1x"}
		},
		"a grow factor over 16x": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxRootDiskGrowStep: "17x"}
		},
		"a grow factor that is a fraction": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxRootDiskGrowStep: "3/2x"}
		},
		"a grow step under 1Gi": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxRootDiskGrowStep: "512Mi"}
		},
		"a grow step that is neither": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxWorkspaceDiskGrowStep: "lots"}
		},
		"a golden budget that is no quantity": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{GoldenBudget: "lots"}
		},
		"a golden budget's low mark over its high one": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{GoldenBudget: "100Gi", GoldenBudgetLow: "120Gi"}
		},
		"a golden budget's low mark set alone over tower's high one": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{GoldenBudgetLow: "1Ti"}
		},
		"box CPUs that are a fraction": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxCpu: "1.5"}
		},
		"no box CPUs": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxCpu: "0"}
		},
		"a box memory that is no quantity": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxMemory: "lots"}
		},
		"a box memory that forgot its unit": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxMemory: "8"}
		},
		"a negative share of memory reserved": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxMemoryReservedPercent: -1}
		},
		"a share of memory reserved over 100%": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoxMemoryReservedPercent: 101}
		},
		"a negative share of a boost's memory reserved": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoostMemoryReservedPercent: -1}
		},
		"a share of a boost's memory reserved over 100%": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{BoostMemoryReservedPercent: 101}
		},
		"a negative share of a machine's memory reserved": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{MachineMemoryReservedPercent: -1}
		},
		"a share of a machine's memory reserved over 100%": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{MachineMemoryReservedPercent: 101}
		},
		"a share of the system container's memory reserved over 100%": func(t *targetsv1alpha1.Target) {
			t.Spec.Settings = &targetsv1alpha1.TargetSettings{SystemMemoryReservedPercent: 101}
		},
	}
	for what, mutate := range bad {
		tg := hangarTarget("new")
		mutate(tg)
		if err := applyAs(t, a, registry.Target, tg); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("a target with %s: %v, want invalid", what, err)
		}
	}
	for field, set := range map[string]*targetsv1alpha1.TargetSettings{
		"spec.settings.box_cpu": {BoxCpu: "1.5"}, "spec.settings.box_memory": {BoxMemory: "511Mi"},
	} {
		tg := hostdTarget("new")
		tg.Spec.Settings = set
		if err := applyAs(t, a, registry.Target, tg); connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), field) {
			t.Errorf("a target with %v: %v, want invalid, naming %s", set, err, field)
		}
	}
	// A provider never changes, either way.
	hostd := hostdTarget("h")
	if err := applyAs(t, a, registry.Target, hostd); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("a hangar target made a hostd one: %v, want invalid", err)
	}
	if err := applyAs(t, a, registry.Target, hangarTarget("d")); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("a hostd target made a hangar one: %v, want invalid", err)
	}
	moved := hangarTarget("h")
	moved.Spec.GetHangar().Endpoint = "https://other.example.com"
	if err := applyAs(t, a, registry.Target, moved); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("a hangar target moved to another endpoint: %v, want invalid", err)
	}
	set := hostdTarget("d")
	set.Spec.Settings = &targetsv1alpha1.TargetSettings{
		WarmBudget: "200Gi", IdleStopAfter: durationpb.New(3600e9),
		BoxWorkspaceDisk: "4Gi", BoxWorkspaceDiskMax: "4Gi", BoxRootDisk: "10Gi", BoxRootDiskMax: "50Gi",
		BoxWorkspaceDiskGrowThreshold: "50%", BoxWorkspaceDiskGrowStep: "16x", BoxRootDiskGrowThreshold: "95%", BoxRootDiskGrowStep: "1Gi",
		WarmSettle: durationpb.New(time.Hour), WarmOffPeak: &targetsv1alpha1.TimeWindow{Start: "22:00", End: "06:00", TimeZone: "Asia/Taipei"},
		BoxMemoryReservedPercent: 25, BoxCpu: "8", BoxMemory: "8Gi",
	}
	if err := applyAs(t, a, registry.Target, set); err != nil {
		t.Errorf("settings on a target: %v", err)
	}
}

// TestAPlacementNamesAProjectAndATarget: a placement is named after an
// existing project and names an existing target.
func TestAPlacementNamesAProjectAndATarget(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.setup()
	a := e.as(admin)
	if err := applyAs(t, a, registry.Placement, placement("web", "t1")); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("a placement on a target that is not there: %v, want failed precondition", err)
	}
	if err := applyAs(t, a, registry.Target, hostdTarget("t1")); err != nil {
		t.Fatal(err)
	}
	if err := applyAs(t, a, registry.Placement, placement("ghost", "t1")); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("a placement of a project that is not there: %v, want invalid", err)
	}
	if err := applyAs(t, a, registry.Placement, placement("web", "t1")); err != nil {
		t.Errorf("a placement: %v", err)
	}
}

// TestATargetInUseIsNotDeleted: deleting a target a Placement or an
// Instance names is refused, saying which, to everyone but the system.
func TestATargetInUseIsNotDeleted(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.fixtures()
	ctx := t.Context()
	_, err := e.as(admin).generic.Delete(ctx, registry.Target, client.Key{Name: "t1"})
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "placement web") || !strings.Contains(err.Error(), "instance web/in") {
		t.Errorf("deleting a target in use: %v, want refused naming placement web and instance web/in", err)
	}
	if _, err := e.as(admin).generic.Get(ctx, registry.Target, client.Key{Name: "t1"}); err != nil {
		t.Errorf("the target after a refused delete: %v", err)
	}
	if _, err := e.asSystem().generic.Delete(ctx, registry.Target, client.Key{Name: "t1"}); err != nil {
		t.Errorf("the system deleting a target in use: %v", err)
	}
}

func TestRepositoriesAreChecked(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.setup()
	a := e.as(admin)
	if err := applyAs(t, a, registry.Repository, repository("ok")); err != nil {
		t.Fatal(err)
	}
	for what, url := range map[string]string{
		"an http URL": "http://git.example.com/r.git", "an ssh URL": "git@git.example.com:r.git",
		"no URL": "", "credentials in the URL": "https://user:pass@git.example.com/r.git",
	} {
		r := repository("bad")
		r.Spec.Url = url
		err := applyAs(t, a, registry.Repository, r)
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("a repository with %s: %v, want invalid", what, err)
		}
		if err != nil && strings.Contains(err.Error(), "pass") {
			t.Errorf("the refusal quotes the URL's password: %v", err)
		}
	}
}

// TestABoxNamesWhatItIsMadeOf: a box's checkouts are repositories of its
// project, its privileged secret a secret of it, an empty box names its
// image, and its quantities parse.
func TestABoxNamesWhatItIsMadeOf(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.fixtures()
	w := e.as(workstream)
	if err := applyAs(t, w, registry.Box, box("ok", "repo")); err != nil {
		t.Fatal(err)
	}
	empty := box("empty")
	empty.Spec.Image = "ghcr.io/acme/dev:1"
	if err := applyAs(t, w, registry.Box, empty); err != nil {
		t.Errorf("an empty box with an image: %v", err)
	}
	for what, tc := range map[string]struct {
		b    *envv1alpha1.Box
		code connect.Code
	}{
		"a repository that is not there": {box("b", "ghost"), connect.CodeFailedPrecondition},
		"a repository twice":             {box("b", "repo", "repo"), connect.CodeInvalidArgument},
		"no checkout and no image":       {box("b"), connect.CodeInvalidArgument},
		"an add-on tower lacks": withBox(func(b *envv1alpha1.Box) {
			b.Spec.Addons = []string{"browser", "gpu"}
		}, connect.CodeInvalidArgument),
		"an add-on twice": withBox(func(b *envv1alpha1.Box) {
			b.Spec.Addons = []string{"desktop", "desktop"}
		}, connect.CodeInvalidArgument),
		"a fallback image beside an image": withBox(func(b *envv1alpha1.Box) {
			b.Spec.Image, b.Spec.FallbackImage = "ubuntu:24.04", "debian:13"
		}, connect.CodeInvalidArgument),
		"a fallback image for no checkout": withBox(func(b *envv1alpha1.Box) {
			b.Spec.Checkouts, b.Spec.Image, b.Spec.FallbackImage = nil, "ubuntu:24.04", "debian:13"
		}, connect.CodeInvalidArgument),
		"no workstream": {func() *envv1alpha1.Box {
			b := box("b", "repo")
			b.Spec.Workstream = ""
			return b
		}(), connect.CodeInvalidArgument},
		"a privileged secret that is not there": withBox(func(b *envv1alpha1.Box) {
			b.Spec.PrivilegedSecrets = []*envv1alpha1.SecretRef{{Secret: "ghost", Key: "A", As: "A"}}
		}, connect.CodeFailedPrecondition),
		"a privileged key its secret does not hold": withBox(func(b *envv1alpha1.Box) {
			b.Spec.PrivilegedSecrets = []*envv1alpha1.SecretRef{{Secret: "s", Key: "B", As: "B"}}
		}, connect.CodeFailedPrecondition),
		"a privileged value with no key": withBox(func(b *envv1alpha1.Box) {
			b.Spec.PrivilegedSecrets = []*envv1alpha1.SecretRef{{Secret: "s", As: "A"}}
		}, connect.CodeInvalidArgument),
		"a privileged value named no variable": withBox(func(b *envv1alpha1.Box) {
			b.Spec.PrivilegedSecrets = []*envv1alpha1.SecretRef{{Secret: "s", Key: "A", As: "1-A"}}
		}, connect.CodeInvalidArgument),
		"two privileged values of one name": withBox(func(b *envv1alpha1.Box) {
			b.Spec.PrivilegedSecrets = []*envv1alpha1.SecretRef{{Secret: "s", Key: "A", As: "A"}, {Secret: "s", Key: "A", As: "A"}}
		}, connect.CodeInvalidArgument),
		"a secret file of a secret that is not there": withBox(func(b *envv1alpha1.Box) {
			b.Spec.SecretFiles = []*envv1alpha1.SecretFile{{Secret: "ghost", Key: "A", Path: "/etc/a"}}
		}, connect.CodeFailedPrecondition),
		"a secret file of a key its secret does not hold": withBox(func(b *envv1alpha1.Box) {
			b.Spec.SecretFiles = []*envv1alpha1.SecretFile{{Secret: "s", Key: "B", Path: "/etc/a"}}
		}, connect.CodeFailedPrecondition),
		"a secret file at a relative path": withBox(func(b *envv1alpha1.Box) {
			b.Spec.SecretFiles = []*envv1alpha1.SecretFile{{Secret: "s", Key: "A", Path: "etc/a"}}
		}, connect.CodeInvalidArgument),
		"a secret file at a path that is not clean": withBox(func(b *envv1alpha1.Box) {
			b.Spec.SecretFiles = []*envv1alpha1.SecretFile{{Secret: "s", Key: "A", Path: "/etc/../a"}}
		}, connect.CodeInvalidArgument),
		"two secret files at one path": withBox(func(b *envv1alpha1.Box) {
			b.Spec.SecretFiles = []*envv1alpha1.SecretFile{{Secret: "s", Key: "A", Path: "/a"}, {Secret: "s", Key: "A", Path: "/a"}}
		}, connect.CodeInvalidArgument),
		"a secret file of no mode": withBox(func(b *envv1alpha1.Box) {
			b.Spec.SecretFiles = []*envv1alpha1.SecretFile{{Secret: "s", Key: "A", Path: "/a", Mode: 0o10000}}
		}, connect.CodeInvalidArgument),
		"an image and an image build": withBox(func(b *envv1alpha1.Box) {
			b.Spec.Image = "ghcr.io/acme/dev:1"
			b.Spec.ImageBuild = &envv1alpha1.ImageBuild{Dockerfile: "FROM scratch\n"}
		}, connect.CodeInvalidArgument),
		"an image build with no Dockerfile": withBox(func(b *envv1alpha1.Box) {
			b.Spec.ImageBuild = &envv1alpha1.ImageBuild{Files: map[string][]byte{"a": nil}}
		}, connect.CodeInvalidArgument),
		"an image build with a file named Dockerfile": withBox(func(b *envv1alpha1.Box) {
			b.Spec.ImageBuild = &envv1alpha1.ImageBuild{Dockerfile: "FROM scratch\n", Files: map[string][]byte{"Dockerfile": nil}}
		}, connect.CodeInvalidArgument),
		"an image build with a file at a path that is not clean": withBox(func(b *envv1alpha1.Box) {
			b.Spec.ImageBuild = &envv1alpha1.ImageBuild{Dockerfile: "FROM scratch\n", Files: map[string][]byte{"etc/../app.conf": nil}}
		}, connect.CodeInvalidArgument),
		"an image build with a file out of its context": withBox(func(b *envv1alpha1.Box) {
			b.Spec.ImageBuild = &envv1alpha1.ImageBuild{Dockerfile: "FROM scratch\n", Files: map[string][]byte{"../etc/passwd": nil}}
		}, connect.CodeInvalidArgument),
		"an image build over its size": withBox(func(b *envv1alpha1.Box) {
			b.Spec.ImageBuild = &envv1alpha1.ImageBuild{Dockerfile: "FROM scratch\n", Files: map[string][]byte{"big": make([]byte, apiserver.MaxImageBuild)}}
		}, connect.CodeInvalidArgument),
		"memory that is no quantity": {func() *envv1alpha1.Box {
			b := box("b", "repo")
			b.Spec.Resources = &envv1alpha1.Resources{Memory: "much"}
			return b
		}(), connect.CodeInvalidArgument},
		"a cpu that is no quantity": {func() *envv1alpha1.Box {
			b := box("b", "repo")
			b.Spec.Resources = &envv1alpha1.Resources{Cpu: "x"}
			return b
		}(), connect.CodeInvalidArgument},
	} {
		if err := applyAs(t, w, registry.Box, tc.b); connect.CodeOf(err) != tc.code {
			t.Errorf("a box with %s: %v, want %v", what, err, tc.code)
		}
	}
	privileged := box("priv", "repo")
	privileged.Spec.PrivilegedSecrets = []*envv1alpha1.SecretRef{{Secret: "s", Key: "A", As: "GH_TOKEN"}, {Secret: "s", Key: "A", As: "OTHER"}}
	privileged.Spec.SecretFiles = []*envv1alpha1.SecretFile{{Secret: "s", Key: "A", Path: "/root/.config/gh/hosts.yml"}, {Secret: "s", Key: "A", Path: "/etc/a", Mode: 0o644}}
	privileged.Spec.Resources = &envv1alpha1.Resources{Cpu: "2", Memory: "4Gi", Disk: "40Gi"}
	if err := applyAs(t, w, registry.Box, privileged); err != nil {
		t.Errorf("a privileged box: %v", err)
	}
	built := box("built")
	built.Spec.ImageBuild = &envv1alpha1.ImageBuild{Dockerfile: "FROM scratch\nCOPY etc/app.conf /etc/\n", Files: map[string][]byte{"etc/app.conf": []byte("a=1")}}
	if err := applyAs(t, w, registry.Box, built); err != nil {
		t.Errorf("an empty box with an image build: %v", err)
	}
}

// withBox is a box of the repository "repo" changed by mutate, and the
// code applying it must answer.
func withBox(mutate func(*envv1alpha1.Box), code connect.Code) struct {
	b    *envv1alpha1.Box
	code connect.Code
} {
	b := box("b", "repo")
	mutate(b)
	return struct {
		b    *envv1alpha1.Box
		code connect.Code
	}{b, code}
}

// TestAnInstancesEnvironment: an instance's environment is a container's,
// of variables' names, its values without NUL.
func TestAnInstancesEnvironment(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.fixtures()
	sys := e.asSystem()
	for what, tc := range map[string]struct {
		kind envv1alpha1.InstanceKind
		env  map[string]string
		code connect.Code
	}{
		"values as written":     {envv1alpha1.InstanceKind_INSTANCE_KIND_CONTAINER, map[string]string{"A": "one\ntwo", "B": "a\x01b"}, 0},
		"a name of no variable": {envv1alpha1.InstanceKind_INSTANCE_KIND_CONTAINER, map[string]string{"A B": "1"}, connect.CodeInvalidArgument},
		"a value holding NUL":   {envv1alpha1.InstanceKind_INSTANCE_KIND_CONTAINER, map[string]string{"A": "a\x00b"}, connect.CodeInvalidArgument},
		"of a vm":               {envv1alpha1.InstanceKind_INSTANCE_KIND_VM, map[string]string{"A": "1"}, connect.CodeInvalidArgument},
	} {
		in := &envv1alpha1.Instance{
			Metadata: &metav1.ObjectMeta{Project: "web", Name: "i-" + strings.ReplaceAll(strings.Trim(strings.ToLower(what), "'"), " ", "-")},
			Spec:     &envv1alpha1.InstanceSpec{Target: "t1", Kind: tc.kind, Image: "img", Env: tc.env},
		}
		_, err := sys.generic.Apply(t.Context(), registry.Instance, in)
		if (tc.code == 0 && err != nil) || (tc.code != 0 && connect.CodeOf(err) != tc.code) {
			t.Errorf("an instance of %s: %v, want %v", what, err, tc.code)
		}
	}
}

// TestAnInstancesReservation: an instance of either kind may reserve less
// than its memory, a quantity below it.
func TestAnInstancesReservation(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.fixtures()
	sys := e.asSystem()
	for _, kind := range []envv1alpha1.InstanceKind{envv1alpha1.InstanceKind_INSTANCE_KIND_CONTAINER, envv1alpha1.InstanceKind_INSTANCE_KIND_VM} {
		for reserved, code := range map[string]connect.Code{
			"2048Mi": 0, "4Gi": connect.CodeInvalidArgument, "5Gi": connect.CodeInvalidArgument, "lots": connect.CodeInvalidArgument,
		} {
			name := strings.ToLower("r-" + strings.TrimPrefix(kind.String(), "INSTANCE_KIND_") + "-" + reserved)
			in := &envv1alpha1.Instance{
				Metadata: &metav1.ObjectMeta{Project: "web", Name: name},
				Spec: &envv1alpha1.InstanceSpec{Target: "t1", Kind: kind, Image: "img",
					Resources: &envv1alpha1.Resources{Cpu: "2", Memory: "4Gi", Disk: "20Gi"}, MemoryReserved: reserved},
			}
			_, err := sys.generic.Apply(t.Context(), registry.Instance, in)
			if (code == 0 && err != nil) || (code != 0 && connect.CodeOf(err) != code) {
				t.Errorf("a %v of 4Gi reserving %s: %v, want %v", kind, reserved, err, code)
			}
		}
	}
}

func TestAMachineNamesItsSecrets(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.fixtures()
	w := e.as(workstream)
	ok := machine("ok")
	ok.Spec.Secrets = []*envv1alpha1.SecretRef{{Secret: "s", Key: "A", As: "K3S_TOKEN"}}
	ok.Spec.Blueprint.RunAs = &envv1alpha1.RunAs{User: "_build-1"}
	if err := applyAs(t, w, registry.Machine, ok); err != nil {
		t.Fatal(err)
	}
	fromRepo := machine("from-repo")
	fromRepo.Spec.Ref = "v1.2"
	fromRepo.Spec.Blueprint.Content = ""
	fromRepo.Spec.Blueprint.Source = &envv1alpha1.BlueprintSource{Repository: "repo", Path: "deploy/site.yml"}
	fromRepo.Spec.Blueprint.MaxAge = durationpb.New(0)
	if err := applyAs(t, w, registry.Machine, fromRepo); err != nil {
		t.Fatal(err)
	}
	for what, tc := range map[string]struct {
		mutate func(*envv1alpha1.MachineSpec)
		code   connect.Code
	}{
		"a secret that is not there": {func(s *envv1alpha1.MachineSpec) {
			s.Secrets = []*envv1alpha1.SecretRef{{Secret: "ghost", Key: "A", As: "X"}}
		}, connect.CodeFailedPrecondition},
		"a secret given as no variable": {func(s *envv1alpha1.MachineSpec) {
			s.Secrets = []*envv1alpha1.SecretRef{{Secret: "s", Key: "A", As: "1-x"}}
		}, connect.CodeInvalidArgument},
		"no blueprint content": {func(s *envv1alpha1.MachineSpec) { s.Blueprint.Content = "" }, connect.CodeInvalidArgument},
		"no base image":        {func(s *envv1alpha1.MachineSpec) { s.Blueprint.BaseImage = "" }, connect.CodeInvalidArgument},
		"a disk that is no quantity": {func(s *envv1alpha1.MachineSpec) {
			s.Resources = &envv1alpha1.Resources{Disk: "big"}
		}, connect.CodeInvalidArgument},
		"a ready check with no command": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.ReadyCheck = &envv1alpha1.ReadyCheck{Command: " "}
		}, connect.CodeInvalidArgument},
		"a ready check that times out at once": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.ReadyCheck = &envv1alpha1.ReadyCheck{Command: "true", Timeout: durationpb.New(0)}
		}, connect.CodeInvalidArgument},
		"run_as root": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.RunAs = &envv1alpha1.RunAs{User: "root"}
		}, connect.CodeInvalidArgument},
		"run_as no user": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.RunAs = &envv1alpha1.RunAs{}
		}, connect.CodeInvalidArgument},
		"run_as a user name with upper case": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.RunAs = &envv1alpha1.RunAs{User: "Dev"}
		}, connect.CodeInvalidArgument},
		"run_as a user name starting with a digit": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.RunAs = &envv1alpha1.RunAs{User: "1dev"}
		}, connect.CodeInvalidArgument},
		"run_as a user name with a shell's characters": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.RunAs = &envv1alpha1.RunAs{User: "dev;id"}
		}, connect.CodeInvalidArgument},
		"run_as a user name of 33": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.RunAs = &envv1alpha1.RunAs{User: strings.Repeat("a", 33)}
		}, connect.CodeInvalidArgument},
		"a source and inputs": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.Content = ""
			s.Blueprint.Source = &envv1alpha1.BlueprintSource{Repository: "repo", Path: "site.yml"}
			s.Blueprint.Inputs = &envv1alpha1.BlueprintInputs{Repository: "repo", Paths: []string{"vars"}}
		}, connect.CodeInvalidArgument},
		"a source and content": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.Source = &envv1alpha1.BlueprintSource{Repository: "repo", Path: "site.yml"}
		}, connect.CodeInvalidArgument},
		"a source of the repository's root": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.Content = ""
			s.Blueprint.Source = &envv1alpha1.BlueprintSource{Repository: "repo", Path: "."}
		}, connect.CodeInvalidArgument},
		"a source in a repository that is not there": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.Content = ""
			s.Blueprint.Source = &envv1alpha1.BlueprintSource{Repository: "ghost", Path: "site.yml"}
		}, connect.CodeFailedPrecondition},
		"an input outside the repository": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.Inputs = &envv1alpha1.BlueprintInputs{Repository: "repo", Paths: []string{"../etc"}}
		}, connect.CodeInvalidArgument},
		"an input not clean": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.Inputs = &envv1alpha1.BlueprintInputs{Repository: "repo", Paths: []string{"vars/"}}
		}, connect.CodeInvalidArgument},
		"an input in .git": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.Inputs = &envv1alpha1.BlueprintInputs{Repository: "repo", Paths: []string{".git/config"}}
		}, connect.CodeInvalidArgument},
		"inputs within one another": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.Inputs = &envv1alpha1.BlueprintInputs{Repository: "repo", Paths: []string{"vars", "vars/k3s"}}
		}, connect.CodeInvalidArgument},
		"no inputs": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.Inputs = &envv1alpha1.BlueprintInputs{Repository: "repo"}
		}, connect.CodeInvalidArgument},
		"a ref of no repository": {func(s *envv1alpha1.MachineSpec) { s.Ref = "main" }, connect.CodeInvalidArgument},
		"a negative max age": {func(s *envv1alpha1.MachineSpec) {
			s.Blueprint.MaxAge = durationpb.New(-time.Hour)
		}, connect.CodeInvalidArgument},
	} {
		m := machine("m")
		tc.mutate(m.Spec)
		if err := applyAs(t, w, registry.Machine, m); connect.CodeOf(err) != tc.code {
			t.Errorf("a machine with %s: %v, want %v", what, err, tc.code)
		}
	}
}
