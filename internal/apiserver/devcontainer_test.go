package apiserver_test

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	"github.com/YukinaMochizuki/tower/internal/apiserver"
	"github.com/YukinaMochizuki/tower/internal/devcontainer"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/store"
	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// realResolver is a world whose boxes are made of their repositories'
// devcontainers, read from the fake's mirrors, as production's are.
func realResolver() worldOption {
	return worldOption{config: func(c *apiserver.Config) { c.Resolver = devcontainer.Real{} }}
}

// setupRun records the setup steps a fake box runs, and fails those whose
// command fails names.
type setupRun struct {
	mu   sync.Mutex
	runs []string
}

func (s *setupRun) on(w *world, fails string) {
	w.fake.OnExec(func(req provider.ExecRequest) (int, bool) {
		if len(req.Command) != 3 || req.Command[0] != "bash" || req.Command[1] != "-lc" {
			return 0, false
		}
		s.mu.Lock()
		s.runs = append(s.runs, req.Dir+": "+req.Command[2])
		s.mu.Unlock()
		if fails != "" && req.Command[2] == fails {
			_, _ = io.WriteString(req.Stdout, "make: *** No rule to make target 'deps'.\n")
			return 2, true
		}
		return 0, true
	})
}

func (s *setupRun) got() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.runs)
}

// dockerfileIn is the Dockerfile of a build context.
func dockerfileIn(t *testing.T, ctx []byte) string {
	t.Helper()
	tr := tar.NewReader(bytes.NewReader(ctx))
	for {
		h, err := tr.Next()
		if err != nil {
			t.Fatalf("the context holds no Dockerfile: %v", err)
		}
		if h.Name == "Dockerfile" {
			b, _ := io.ReadAll(tr)
			return string(b)
		}
	}
}

// TestABoxIsMadeOfItsRepositorysDevcontainer: a box of a repository is
// made as workstream makes it of the repository's devcontainer: built
// FROM its image by digest, with its containerEnv and remoteUser and the
// add-ons asked for, and, checked out, it runs mise's toolchain, its
// onCreateCommand and its postCreateCommand in /workspace. A step that
// fails leaves the box READY, saying so.
func TestABoxIsMadeOfItsRepositorysDevcontainer(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver())
	w.fake.SetRemote("https://git.example.com/api.git", "main", map[string]string{
		".devcontainer/devcontainer.json": `{
			"image": "mcr.microsoft.com/devcontainers/go:1",
			"containerEnv": {"GOFLAGS": "-mod=mod", "MULTI": "one\ntwo", "CTRL": "a\u0001b", "GOMODCACHE": "/go/pkg/mod"},
			"remoteUser": "vscode",
			"onCreateCommand": "make tools",
			"postCreateCommand": "make deps",
		}`,
		"mise.toml": "[tools]\ngo = '1.26'\n",
	}, "c1")
	w.fake.SetImage("mcr.microsoft.com/devcontainers/go:1", provider.ImageConfig{Digest: "sha256:aa", User: "1000"})
	var setup setupRun
	setup.on(w, "")
	b := w.readyBox("dev", func(b *envv1alpha1.Box) { b.Spec.Addons = []string{"browser"} })

	g, _ := w.golden(b.GetStatus().GetImageGolden())
	in := g.GetSpec().GetBoxImage()
	if in.GetBaseImageDigest() != "sha256:aa" || in.GetDevcontainerHash() == "" || len(in.GetAddons()) != 1 || !strings.HasPrefix(in.GetAddons()[0], "browser@") {
		t.Errorf("the image's inputs %v", in)
	}
	df := dockerfileIn(t, w.fake.BuildContext(g.GetStatus().GetArtifact()))
	if !strings.HasPrefix(df, "FROM mcr.microsoft.com/devcontainers/go:1@sha256:aa\nUSER root\n") || !strings.Contains(df, "_REMOTE_USER='vscode'") ||
		!strings.HasSuffix(df, "USER 1000\nUSER vscode\n") {
		t.Errorf("the box's image was built with\n%s", df)
	}
	// Its containerEnv is its instance's environment, each value as written,
	// with the caches it does not place in /workspace.
	inst, _ := w.instance(b.GetStatus().GetInstance())
	env := maps.Clone(inst.GetSpec().GetEnv())
	if env["GOCACHE"] != apiserver.CacheDir+"/go-build" {
		t.Errorf("the box's GOCACHE is %q, want it in %s", env["GOCACHE"], apiserver.CacheDir)
	}
	maps.DeleteFunc(env, func(_, v string) bool { return strings.HasPrefix(v, apiserver.CacheDir+"/") })
	if want := map[string]string{"GOFLAGS": "-mod=mod", "MULTI": "one\ntwo", "CTRL": "a\x01b", "GOMODCACHE": "/go/pkg/mod"}; !maps.Equal(env, want) {
		t.Errorf("the box's environment but its caches %q, want %q", env, want)
	}
	want := []string{
		"/workspace: command -v mise >/dev/null 2>&1 && mise trust && mise install || true",
		"/workspace: make tools",
		"/workspace: make deps",
	}
	if got := setup.got(); !slices.Equal(got, want) {
		t.Errorf("the box set up with %q, want %q", got, want)
	}
	if c := condition(b.GetStatus().GetConditions(), apiserver.BoxSetUp); c.GetStatus() != metav1.ConditionStatus_CONDITION_STATUS_TRUE {
		t.Errorf("SetUp %v", c)
	}

	// A second box of it shares the image, and sets itself up too.
	failing := &setupRun{}
	failing.on(w, "make deps")
	second := w.readyBox("second")
	if second.GetStatus().GetImageGolden() == b.GetStatus().GetImageGolden() {
		t.Error("a box without add-ons shares the image of one with them")
	}
	if got := failing.got(); !slices.Equal(got, want) {
		t.Errorf("the second box set up with %q", got)
	}
	c := condition(second.GetStatus().GetConditions(), apiserver.BoxSetUp)
	if c.GetStatus() != metav1.ConditionStatus_CONDITION_STATUS_FALSE || c.GetReason() != "SetupFailed" ||
		c.GetMessage() != "postCreate: exit 2: make: *** No rule to make target 'deps'." {
		t.Errorf("a box whose postCreate failed: SetUp %v", c)
	}
}

// TestAnImageIsBuiltFromTheCommitRead: a box checking out a branch has its
// image built from the commit its devcontainer was read at, not from the
// branch read again when the build runs.
func TestAnImageIsBuiltFromTheCommitRead(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver())
	w.fake.SetRemote("https://git.example.com/api.git", "main", map[string]string{".devcontainer.json": `{"image": "node:22"}`}, "c1", "c2")
	b := w.readyBox("dev", func(b *envv1alpha1.Box) { b.Spec.Checkouts[0].Ref = "main" })
	o, err := w.store.Get(t.Context(), store.Key{Kind: "GoldenBuild", Project: "web", Name: b.GetStatus().GetImageGolden()})
	if err != nil {
		t.Fatal(err)
	}
	var build struct {
		Image struct{ Commit string }
	}
	if err := json.Unmarshal(o.Data, &build); err != nil || build.Image.Commit != "c2" {
		t.Errorf("the image's build reads the repository at %q, %v; want the commit c2", build.Image.Commit, err)
	}
}

// TestABoxFallsBackFromADevcontainerItCannotMake: as workstream does, a box
// whose devcontainer cannot be made an image of, or whose image does not
// build, is made of the image to fall back to, sets nothing up, and says
// why in its DevcontainerFellBack condition.
func TestABoxFallsBackFromADevcontainerItCannotMake(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver())
	w.fake.SetImage("ubuntu:24.04", provider.ImageConfig{Digest: "sha256:dd"})
	var setup setupRun
	setup.on(w, "")
	check := func(name, why string) {
		t.Helper()
		b := w.box(name)
		c := condition(b.GetStatus().GetConditions(), apiserver.BoxDevcontainerFellBack)
		if c.GetStatus() != metav1.ConditionStatus_CONDITION_STATUS_TRUE || !strings.Contains(c.GetMessage(), why) {
			t.Errorf("%s: DevcontainerFellBack %v, want it saying %q", name, c, why)
		}
		g, _ := w.golden(b.GetStatus().GetImageGolden())
		if df := dockerfileIn(t, w.fake.BuildContext(g.GetStatus().GetArtifact())); df != "FROM ubuntu:24.04@sha256:dd\n" {
			t.Errorf("%s was built with\n%s", name, df)
		}
	}
	// One that does not parse.
	w.fake.SetRemote("https://git.example.com/api.git", "main", map[string]string{".devcontainer.json": `{"image": `, "Makefile": "x"}, "c1")
	w.readyBox("unparsed", func(b *envv1alpha1.Box) { b.Spec.FallbackImage = "ubuntu:24.04" })
	check("unparsed", ".devcontainer.json does not parse")
	// One whose Dockerfile does not build.
	w.fake.SetRemote("https://git.example.com/web.git", "main", map[string]string{
		".devcontainer.json": `{"build": {"dockerfile": "Dockerfile"}, "postCreateCommand": "make deps"}`,
		"Dockerfile":         "NOT A DOCKERFILE\n",
	}, "c1")
	w.mustApply(registry.Repository, repository("web"))
	unbuilt := box("unbuilt", "web")
	unbuilt.Spec.FallbackImage = "ubuntu:24.04"
	w.mustApply(registry.Box, unbuilt)
	w.waitBox("unbuilt", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	check("unbuilt", "its devcontainer's image did not build")
	if got := setup.got(); len(got) != 0 {
		t.Errorf("a box fallen back set up with %q", got)
	}
}

// TestABoxWhoseDevcontainerCannotBeResolvedFails: a box of a repository
// with no devcontainer tower can make an image of, and no image to fall
// back to, fails at once, saying why; one given an explicit image is made
// of it and sets nothing up.
func TestABoxWhoseDevcontainerCannotBeResolvedFails(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver())
	w.fake.SetRemote("https://git.example.com/api.git", "main", map[string]string{"README": "no devcontainer"}, "c1")
	w.mustApply(registry.Repository, repository("api"))
	w.mustApply(registry.Box, box("dev", "api"))
	failed := w.waitBox("dev", envv1alpha1.BoxPhase_BOX_PHASE_FAILED)
	c := condition(failed.GetStatus().GetConditions(), apiserver.BoxReady)
	if c.GetReason() != "DevcontainerUnresolvable" || c.GetMessage() != "the repository has no .devcontainer/devcontainer.json or .devcontainer.json at c1, and there is no image to fall back to" {
		t.Errorf("Ready %v", c)
	}
	if len(w.fake.Builds()) != 0 {
		t.Errorf("an unresolvable box built %v", w.fake.Builds())
	}

	var setup setupRun
	setup.on(w, "")
	w.fake.SetImage("ubuntu:24.04", provider.ImageConfig{Digest: "sha256:dd"})
	plain := w.readyBox("plain", func(b *envv1alpha1.Box) { b.Spec.Image = "ubuntu:24.04" })
	g, _ := w.golden(plain.GetStatus().GetImageGolden())
	if df := dockerfileIn(t, w.fake.BuildContext(g.GetStatus().GetArtifact())); df != "FROM ubuntu:24.04@sha256:dd\n" {
		t.Errorf("a box of an explicit image was built with\n%s", df)
	}
	if got := setup.got(); len(got) != 0 {
		t.Errorf("a box of an explicit image set up with %q", got)
	}
}

// TestABoxOfARepositoryWithoutADevcontainerFallsBack: a box of a
// repository without a devcontainer is made of its fallback_image, else
// of tower's default box image, with its add-ons, as workstream makes a
// plain box of it; it sets nothing up.
func TestABoxOfARepositoryWithoutADevcontainerFallsBack(t *testing.T) {
	t.Parallel()
	w := newWorld(t, worldOption{config: func(c *apiserver.Config) {
		c.Resolver, c.DefaultBoxImage = devcontainer.Real{}, "ghcr.io/workstream/box:1"
	}})
	w.fake.SetRemote("https://git.example.com/api.git", "main", map[string]string{"README": "no devcontainer"}, "c1")
	w.fake.SetImage("ubuntu:24.04", provider.ImageConfig{Digest: "sha256:dd"})
	w.fake.SetImage("ghcr.io/workstream/box:1", provider.ImageConfig{Digest: "sha256:bb"})
	var setup setupRun
	setup.on(w, "")
	builtFrom := func(b *envv1alpha1.Box) string {
		t.Helper()
		g, _ := w.golden(b.GetStatus().GetImageGolden())
		return strings.SplitN(dockerfileIn(t, w.fake.BuildContext(g.GetStatus().GetArtifact())), "\n", 2)[0]
	}
	own := w.readyBox("own", func(b *envv1alpha1.Box) { b.Spec.FallbackImage, b.Spec.Addons = "ubuntu:24.04", []string{"desktop"} })
	if from := builtFrom(own); from != "FROM ubuntu:24.04@sha256:dd" {
		t.Errorf("a box with a fallback_image was built %s", from)
	}
	defaulted := w.readyBox("defaulted")
	if from := builtFrom(defaulted); from != "FROM ghcr.io/workstream/box:1@sha256:bb" {
		t.Errorf("a box without one was built %s", from)
	}
	if got := setup.got(); len(got) != 0 {
		t.Errorf("a box fallen back set up with %q", got)
	}
}

// TestABoxSaysWhyItsImageIsNotResolved: a registry that errors (not one
// that lacks the image) keeps a box PENDING while its image is resolved
// again, and its Ready condition says why, so that a caller waiting on it
// sees the reason; once the registry answers, it comes up.
func TestABoxSaysWhyItsImageIsNotResolved(t *testing.T) {
	t.Parallel()
	testutil.Quarantine(t, "#83")
	w := newWorld(t, realResolver())
	w.fake.SetRemote("https://git.example.com/api.git", "main", map[string]string{".devcontainer.json": `{"image": "ardge/devcontainer-base:26.10.5"}`}, "c1")
	w.fake.FailResolves(errors.New(`Head "https://ardge/v2/devcontainer-base/manifests/26.10.5": Internal Server Error`))
	w.mustApply(registry.Repository, repository("api"))
	w.mustApply(registry.Box, box("dev", "api"))
	testutil.Eventually(t, "the box saying why it waits", func() (bool, string) {
		b := w.box("dev")
		c := condition(b.GetStatus().GetConditions(), apiserver.BoxReady)
		return b.GetStatus().GetPhase() == envv1alpha1.BoxPhase_BOX_PHASE_PENDING && c.GetReason() == "ImageUnresolved" &&
			strings.Contains(c.GetMessage(), "Internal Server Error"), b.GetStatus().String()
	})
	w.fake.FailResolves(nil)
	// Its retry is pending, so the controllers never settle: move the clock
	// past the longest backoff instead.
	w.clock.Advance(controllerMaxWait)
	b := w.waitBox("dev", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	if c := condition(b.GetStatus().GetConditions(), apiserver.BoxReady); c.GetStatus() != metav1.ConditionStatus_CONDITION_STATUS_TRUE {
		t.Errorf("Ready %v once the registry answers", c)
	}
}

// TestAFailedImageReadIsNotAUseOfItsGolden: a box whose image's environment
// cannot be read is not made of the image's golden yet, so the golden's last
// use stays as it was. The box controller watches goldens, so a write there
// would wake the box at once, on every attempt, in place of its backoff.
func TestAFailedImageReadIsNotAUseOfItsGolden(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	img := w.readyBox("dev").GetStatus().GetImageGolden()
	w.waitSettled()
	used := w.goldenOf(img).GetStatus().GetLastUseTime().AsTime()

	w.clock.Advance(time.Minute)
	w.fake.FailResolves(errors.New("lookup tower.example.com: no such host"))
	w.mustApply(registry.Box, box("next", "api"))
	testutil.Eventually(t, "the box saying its image's environment cannot be read", func() (bool, string) {
		b := w.box("next")
		c := condition(b.GetStatus().GetConditions(), apiserver.BoxReady)
		return c.GetReason() == "ImageUnresolved" && strings.Contains(c.GetMessage(), "reading its image's environment"), b.GetStatus().String()
	})
	if got := w.goldenOf(img).GetStatus().GetLastUseTime().AsTime(); !got.Equal(used) {
		t.Errorf("golden %s last used %v after a failed read, want %v still", img, got, used)
	}

	w.fake.FailResolves(nil)
	// Its retry is pending, so the controllers never settle: move the clock
	// past the longest backoff instead.
	w.clock.Advance(controllerMaxWait)
	w.waitBox("next", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	if got := w.goldenOf(img).GetStatus().GetLastUseTime().AsTime(); !got.After(used) {
		t.Errorf("golden %s last used %v once a box is made of it, want after %v", img, got, used)
	}
}

// TestACacheTheImagePlacesIsLeftAlone: a variable the image built from
// the devcontainer's Dockerfile sets is not redirected into the box's
// caches, nor mise's tools where its XDG_DATA_HOME places them.
func TestACacheTheImagePlacesIsLeftAlone(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver())
	w.fake.SetRemote("https://git.example.com/api.git", "main", map[string]string{
		".devcontainer/devcontainer.json": `{"build": {"dockerfile": "Dockerfile"}}`,
		".devcontainer/Dockerfile":        "FROM ubuntu:24.04\nENV GOCACHE=/x\nENV XDG_DATA_HOME=/d\n",
	}, "c1")
	b := w.readyBox("dev")
	in, _ := w.instance(b.GetStatus().GetInstance())
	env := in.GetSpec().GetEnv()
	if _, ok := env["GOCACHE"]; ok {
		t.Errorf("GOCACHE, which the image sets, is %q in the box's environment", env["GOCACHE"])
	}
	if _, ok := env["MISE_DATA_DIR"]; ok {
		t.Errorf("MISE_DATA_DIR is %q, though the image's XDG_DATA_HOME places mise's tools", env["MISE_DATA_DIR"])
	}
	if env["GOMODCACHE"] != apiserver.CacheDir+"/go-mod" {
		t.Errorf("the box's environment %v, want GOMODCACHE in its caches", env)
	}
}

// goRemote makes api's remote a repository of commits whose devcontainer
// is an image the fake's registry holds.
func goRemote(w *world, commits ...string) {
	w.fake.SetRemote("https://git.example.com/api.git", "main", map[string]string{
		".devcontainer/devcontainer.json": `{"image": "mcr.microsoft.com/devcontainers/go:1"}`,
	}, commits...)
	w.fake.SetImage("mcr.microsoft.com/devcontainers/go:1", provider.ImageConfig{Digest: "sha256:aa"})
}

// fetchedAPI makes repository api and waits until its mirror is fetched.
// No box of it is opened, so no warm golden asks for a fetch of it.
func fetchedAPI(w *world) {
	w.t.Helper()
	w.mustApply(registry.Repository, repository("api"))
	testutil.Eventually(w.t, "the repository fetched", func() (bool, string) {
		r, _ := w.getRepo("api")
		return len(r.GetStatus().GetMirrors()) == 1, r.GetStatus().String()
	})
	w.waitSettled()
}

// TestABoxWaitsForAFetchOfACommitItsMirrorLacks: a box of a repository
// whose mirror lacks the head its status records, as after the mirror's
// disk is made again, is not failed: it waits, saying why, a fetch is asked
// for, and it is READY once the fetch lands.
func TestABoxWaitsForAFetchOfACommitItsMirrorLacks(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver())
	goRemote(w, "c1")
	fetchedAPI(w)

	w.fake.LoseMirrors()
	release := w.fake.HoldFetches()
	defer release()
	fetches := w.fake.Fetches()
	phases := w.phases("dev")
	w.mustApply(registry.Box, box("dev", "api"))
	var waiting *metav1.Condition
	testutil.Eventually(t, "the box waiting for a fetch it asked for", func() (bool, string) {
		b := w.box("dev")
		waiting = condition(b.GetStatus().GetConditions(), apiserver.BoxReady)
		return b.GetStatus().GetPhase() == envv1alpha1.BoxPhase_BOX_PHASE_PENDING && waiting.GetReason() == "WaitingForFetch" &&
			w.fake.Fetches() > fetches, b.GetStatus().String()
	})
	if want := "the repository has no c1; waiting for its mirror to be fetched"; waiting.GetMessage() != want {
		t.Errorf("Ready says %q, want %q", waiting.GetMessage(), want)
	}

	release()
	w.waitBox("dev", envv1alpha1.BoxPhase_BOX_PHASE_READY)
	if got := phases(); slices.Contains(got, envv1alpha1.BoxPhase_BOX_PHASE_FAILED) {
		t.Errorf("the box went through %v", got)
	}
}

// TestABoxOfACommitAFetchDoesNotBringFails: a box of a commit its mirror
// lacks, and that a fetch started after it asked does not bring, fails
// DevcontainerUnresolvable as one did without waiting, and asks for no
// other fetch.
func TestABoxOfACommitAFetchDoesNotBringFails(t *testing.T) {
	t.Parallel()
	w := newWorld(t, realResolver())
	goRemote(w, "c1")
	fetchedAPI(w)

	fetches := w.fake.Fetches()
	b := box("gone", "api")
	b.Spec.Checkouts[0].Ref = "c9"
	w.mustApply(registry.Box, b)
	failed := w.waitBox("gone", envv1alpha1.BoxPhase_BOX_PHASE_FAILED)
	if c := condition(failed.GetStatus().GetConditions(), apiserver.BoxReady); c.GetReason() != "DevcontainerUnresolvable" || c.GetMessage() != "the repository has no c9" {
		t.Errorf("Ready %v", c)
	}
	w.waitSettled()
	w.advance(controllerMaxWait)
	if n := w.fake.Fetches() - fetches; n != 1 {
		t.Errorf("%d fetches, want the one the box waited for", n)
	}
	if b := w.box("gone"); b.GetStatus().GetPhase() != envv1alpha1.BoxPhase_BOX_PHASE_FAILED {
		t.Errorf("the box after: %v", b.GetStatus())
	}
}

// TestABoxSetupStepOutOfDiskIsTriedAgain: on a hangar target, a box's
// setup step that fails for a full disk runs again as a pre-build step
// does, so a postCreate that bursts more files into /workspace than its
// inodes hold passes once the disk has grown, during that run or after
// it; one that never fits says so, and quotes nothing of a step given
// secrets. On hostd, whose disk does not grow, it runs once, as before.
func TestABoxSetupStepOutOfDiskIsTriedAgain(t *testing.T) {
	t.Parallel()
	const token = "ghp_setupsecret0123456789"
	for what, tc := range map[string]struct {
		hostd   bool
		secrets bool
		fails   int
		// grows is when the disk doubles: "df" at every look, "run" while
		// the step runs, "" never.
		grows string
		runs  int
		says  string
	}{
		"grows until it passes":    {fails: 1, grows: "df", runs: 2},
		"grew while the step ran":  {fails: 1, grows: "run", runs: 2},
		"stops growing":            {fails: 100, runs: 1, says: "postCreate: no space left on device, and its disk did not grow in 45s"},
		"grows, never enough":      {fails: 100, grows: "df", runs: 9, says: "postCreate: no space left on device, 9 times as its disk grew"},
		"given secrets, no growth": {secrets: true, fails: 100, runs: 1, says: "postCreate: no space left on device, and its disk did not grow in 45s"},
		"given secrets, passes":    {secrets: true, fails: 1, grows: "df", runs: 2},
		"on hostd":                 {hostd: true, fails: 100, grows: "df", runs: 1, says: "postCreate: exit 1: go: write /go/pkg/mod/cache/x: no space left on device"},
		"on hostd, given secrets":  {hostd: true, secrets: true, fails: 100, grows: "df", runs: 1, says: "postCreate: exit 1"},
	} {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			w := newWorld(t, worldOption{hangar: !tc.hostd}, worldOption{config: func(c *apiserver.Config) {
				c.Resolver = devcontainer.Fake{Steps: []devcontainer.Step{{Name: "postCreate", Command: []string{"go", "mod", "download"}}}}
			}})
			var mu sync.Mutex
			runs, size := 0, uint64(2<<20)
			w.fake.OnExec(func(req provider.ExecRequest) (int, bool) {
				mu.Lock()
				defer mu.Unlock()
				switch req.Command[0] {
				case "df":
					_, _ = fmt.Fprintf(req.Stdout, "Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/vdc %d %d %d 66%% /workspace\n", size, size*2/3, size/3)
					if tc.grows == "df" {
						size *= 2
					}
					return 0, true
				case "go":
					if tc.grows == "run" {
						size *= 2
					}
					if runs++; runs <= tc.fails {
						if tc.secrets {
							_, _ = io.WriteString(req.Stdout, "token "+req.Env["GH_TOKEN"]+"\n")
						}
						_, _ = io.WriteString(req.Stdout, "go: write /go/pkg/mod/cache/x: no space left on device\n")
						return 1, true
					}
					return 0, true
				}
				return 0, false
			})
			ran := func() int { mu.Lock(); defer mu.Unlock(); return runs }
			w.mustApply(registry.Repository, repository("api"))
			w.mustApply(registry.Secret, secret("web", "forge", map[string]string{"GH_TOKEN": token}))
			b := box("dev", "api")
			if tc.secrets {
				b.Spec.PrivilegedSecrets = []*envv1alpha1.SecretRef{{Secret: "forge", Key: "GH_TOKEN", As: "GH_TOKEN"}}
			}
			w.mustApply(registry.Box, b)
			testutil.Eventually(t, "the box ready", func() (bool, string) {
				if b = w.box("dev"); b.GetStatus().GetPhase() == envv1alpha1.BoxPhase_BOX_PHASE_READY {
					return true, ""
				}
				w.clock.Advance(apiserver.NoSpaceRetryAfter / 3)
				return false, fmt.Sprint(ran(), b.GetStatus().String())
			})
			c := condition(b.GetStatus().GetConditions(), apiserver.BoxSetUp)
			switch {
			case tc.says == "" && c.GetStatus() != metav1.ConditionStatus_CONDITION_STATUS_TRUE:
				t.Errorf("a setup step that passed once its disk grew: SetUp %v", c)
			case tc.says != "" && (c.GetStatus() != metav1.ConditionStatus_CONDITION_STATUS_FALSE || c.GetMessage() != tc.says):
				t.Errorf("SetUp %v, want it to say %q", c, tc.says)
			}
			if strings.Contains(b.String(), token) {
				t.Error("the box's status holds the secret its setup step printed")
			}
			if n := ran(); n != tc.runs {
				t.Errorf("the step ran %d times, want %d", n, tc.runs)
			}
		})
	}
}
