package apiserver

import (
	"cmp"
	"encoding/json"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
)

// TestAMachineGoldenOfNoRepositoryHashesAsBefore: a blueprint without
// source or inputs, and a golden of no epoch, of a base image at its
// baseline digest, hash as they did before each was, so the goldens built
// before stay the ones machines are made from.
func TestAMachineGoldenOfNoRepositoryHashesAsBefore(t *testing.T) {
	t.Parallel()
	vars, err := structpb.NewStruct(map[string]any{"k3s_version": "v1.30"})
	if err != nil {
		t.Fatal(err)
	}
	for _, user := range []string{"", "dev"} {
		bp := &envv1alpha1.Blueprint{Name: "k3s", Content: "- hosts: all\n", BaseImage: "ubuntu-24.04", GoldenVars: vars}
		if user != "" {
			bp.RunAs = &envv1alpha1.RunAs{User: user}
		}
		in, _, err := machineInputs(bp)
		if err != nil {
			t.Fatal(err)
		}
		// Its digest is carried, but at its baseline not hashed.
		in.BaseImageDigest = "sha256:baseline"
		// What machineInputs and machineGoldenHash were before.
		parts := []string{"machine", "t1", inputHash("- hosts: all\n", `{"k3s_version":"v1.30"}`), "ubuntu-24.04"}
		if user != "" {
			parts = append(parts, "run-as", user)
		}
		if got, want := machineGoldenHash("t1", in, hashedBaseImageDigest(in.GetBaseImageDigest(), "sha256:baseline")), inputHash(parts...); got != want {
			t.Errorf("run_as %q: hash %s, was %s", user, got, want)
		}
		if in.GetRepository() != "" {
			t.Errorf("a blueprint of no repository has inputs %v", in)
		}
	}
}

// TestAMachineGoldenOfARepositoryHashesWhatItTracks: the golden of a
// blueprint with inputs is another for another path, files hash, ref,
// epoch or base image digest past its baseline, but not for another
// commit of the same files.
func TestAMachineGoldenOfARepositoryHashesWhatItTracks(t *testing.T) {
	t.Parallel()
	const baseline = "sha256:baseline"
	hash := func(change func(*envv1alpha1.Blueprint, *envv1alpha1.MachineInputs)) string {
		b := &envv1alpha1.Blueprint{Content: "- hosts: all\n", BaseImage: "ubuntu-24.04",
			Inputs: &envv1alpha1.BlueprintInputs{Repository: "infra", Paths: []string{"versions"}}}
		in := &envv1alpha1.MachineInputs{}
		change(b, in)
		got, _, err := machineInputs(b)
		if err != nil {
			t.Fatal(err)
		}
		got.Commit, got.FilesHash, got.Ref, got.Epoch = in.GetCommit(), in.GetFilesHash(), in.GetRef(), in.GetEpoch()
		got.BaseImageDigest = cmp.Or(in.GetBaseImageDigest(), baseline)
		if got.GetFilesHash() == "" {
			got.FilesHash = "f1"
		}
		if got.GetCommit() == "" {
			got.Commit = "c1"
		}
		return machineGoldenHash("t1", got, hashedBaseImageDigest(got.GetBaseImageDigest(), baseline))
	}
	base := hash(func(*envv1alpha1.Blueprint, *envv1alpha1.MachineInputs) {})
	if got := hash(func(_ *envv1alpha1.Blueprint, in *envv1alpha1.MachineInputs) { in.Commit = "c2" }); got != base {
		t.Error("another commit of the same files is another golden")
	}
	for what, change := range map[string]func(*envv1alpha1.Blueprint, *envv1alpha1.MachineInputs){
		"files": func(_ *envv1alpha1.Blueprint, in *envv1alpha1.MachineInputs) { in.FilesHash = "f2" },
		"ref":   func(_ *envv1alpha1.Blueprint, in *envv1alpha1.MachineInputs) { in.Ref = "c1" },
		"epoch": func(_ *envv1alpha1.Blueprint, in *envv1alpha1.MachineInputs) { in.Epoch = "2026-12-07T00:00:00Z" },
		"base image made again": func(_ *envv1alpha1.Blueprint, in *envv1alpha1.MachineInputs) {
			in.BaseImageDigest = "sha256:remade"
		},
		"base image": func(b *envv1alpha1.Blueprint, _ *envv1alpha1.MachineInputs) { b.BaseImage = "debian-13" },
		"paths": func(b *envv1alpha1.Blueprint, _ *envv1alpha1.MachineInputs) {
			b.Inputs.Paths = []string{"versions", "roles"}
		},
		"repository": func(b *envv1alpha1.Blueprint, _ *envv1alpha1.MachineInputs) { b.Inputs.Repository = "other" },
		"source": func(b *envv1alpha1.Blueprint, _ *envv1alpha1.MachineInputs) {
			b.Inputs, b.Source = nil, &envv1alpha1.BlueprintSource{Repository: "infra", Path: "versions/site.yml"}
		},
	} {
		if hash(change) == base {
			t.Errorf("another %s is the same golden", what)
		}
	}
}

// TestInputsInAnotherOrderAreTheSameGolden: a blueprint's inputs are a
// set: named in another order they make the same golden.
func TestInputsInAnotherOrderAreTheSameGolden(t *testing.T) {
	t.Parallel()
	hash := func(paths ...string) string {
		in, _, err := machineInputs(&envv1alpha1.Blueprint{Content: "- hosts: all\n", BaseImage: "ubuntu-24.04",
			Inputs: &envv1alpha1.BlueprintInputs{Repository: "infra", Paths: paths}})
		if err != nil {
			t.Fatal(err)
		}
		in.FilesHash = "f1"
		return machineGoldenHash("t1", in, "")
	}
	if hash("versions", "roles") != hash("roles", "versions") {
		t.Error("the same inputs in another order are another golden")
	}
}

// TestARebuildReadsTheBlueprintsMaxAgeAndName: what a rebuild on request
// reads of a blueprint with no use record keeps its max_age, zero
// included, and its name.
func TestARebuildReadsTheBlueprintsMaxAgeAndName(t *testing.T) {
	t.Parallel()
	for _, maxAge := range []*durationpb.Duration{nil, durationpb.New(0), durationpb.New(30 * time.Hour)} {
		bp := &envv1alpha1.Blueprint{Name: "k3s", Content: "- hosts: all\n", BaseImage: "ubuntu-24.04", MaxAge: maxAge}
		in, vars, err := machineInputs(bp)
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(machineBuild("web", bp, vars))
		if err != nil {
			t.Fatal(err)
		}
		var build buildSpec
		if err := json.Unmarshal(data, &build); err != nil {
			t.Fatal(err)
		}
		got, err := blueprintOfBuild(build, in)
		if err != nil {
			t.Fatal(err)
		}
		if got.GetName() != "k3s" || machineMaxAge(got) != machineMaxAge(bp) || (got.GetMaxAge() == nil) != (maxAge == nil) {
			t.Errorf("max_age %v read back as %v, name %q", maxAge, got.GetMaxAge(), got.GetName())
		}
	}
}

// TestTheBuilderKeepsOnlyWhatItsHashCovers: placeRepoScript, run on a
// checkout, keeps the tracked paths, and refuses one through a symlink, or
// holding a symlink that leaves the checkout, keeping nothing.
func TestTheBuilderKeepsOnlyWhatItsHashCovers(t *testing.T) {
	t.Parallel()
	for what, tc := range map[string]struct {
		paths []string
		// refused is what the refusal says, "" for none; kept the files
		// kept, by path.
		refused string
		kept    []string
	}{
		"a directory":                            {paths: []string{"secret"}, kept: []string{"secret/file"}},
		"the whole work tree, a link leaving it": {paths: []string{"."}, refused: "is a symlink leaving the repository"},
		"a path through a symlink":               {paths: []string{"link/file"}, refused: "link/file goes through the symlink link"},
		"a path through a symlink leaving it":    {paths: []string{"out/passwd"}, refused: "out/passwd goes through the symlink out"},
		"a directory holding a link leaving":     {paths: []string{"escape"}, refused: "escape/passwd is a symlink leaving the repository"},
		"a symlink leaving it":                   {paths: []string{"out"}, refused: "out is a symlink leaving the repository"},
		"a symlink within it, kept as a link":    {paths: []string{"link"}, kept: []string{"link"}},
		"a path the commit does not have":        {paths: []string{"absent", "secret/file"}, kept: []string{"secret/file"}},
	} {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			outside := filepath.Join(dir, "outside")
			src, dst := filepath.Join(dir, "checkout"), filepath.Join(dir, "repo")
			for _, d := range []string{outside, filepath.Join(src, "secret"), filepath.Join(src, "escape"), filepath.Join(src, ".git")} {
				if err := os.MkdirAll(d, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			for name, content := range map[string]string{
				filepath.Join(src, "secret/file"): "s", filepath.Join(outside, "passwd"): "p", filepath.Join(src, ".git/HEAD"): "c1",
			} {
				if err := os.WriteFile(name, []byte(content), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			for link, target := range map[string]string{"link": "secret", "out": outside, "escape/passwd": filepath.Join(outside, "passwd")} {
				if err := os.Symlink(target, filepath.Join(src, link)); err != nil {
					t.Fatal(err)
				}
			}
			out, err := exec.CommandContext(t.Context(), "sh", append([]string{"-c", placeRepoScript, "sh", "", src, dst}, tc.paths...)...).CombinedOutput()
			if tc.refused != "" {
				if err == nil || !strings.Contains(string(out), tc.refused) {
					t.Errorf("not refused as %q: %v: %s", tc.refused, err, out)
				}
				if _, err := os.Stat(dst); !os.IsNotExist(err) {
					t.Errorf("a refused checkout kept %s: %v", dst, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("%v: %s", err, out)
			}
			var kept []string
			_ = filepath.WalkDir(dst, func(p string, d fs.DirEntry, err error) error {
				if err == nil && !d.IsDir() {
					rel, _ := filepath.Rel(dst, p)
					kept = append(kept, rel)
				}
				return nil
			})
			if !slices.Equal(kept, tc.kept) {
				t.Errorf("kept %v, want %v", kept, tc.kept)
			}
			if _, err := os.Lstat(src); !os.IsNotExist(err) {
				t.Errorf("the checkout is still there: %v", err)
			}
			if _, err := os.Stat(filepath.Join(outside, "passwd")); err != nil {
				t.Errorf("a file outside the checkout was moved: %v", err)
			}
		})
	}
}

// TestAGoldenOfAnotherBaseImageIsStale: a golden that carries its base
// image's digest is stale once the image's digest is another, whatever
// the golden's hash; one that carries none, once the image is hashed (its
// digest past its baseline).
func TestAGoldenOfAnotherBaseImageIsStale(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		golden, digest, hashed string
		stale                  bool
	}{
		{golden: "sha256:a", digest: "sha256:a", hashed: "", stale: false},
		{golden: "sha256:a", digest: "sha256:b", hashed: "", stale: true},
		{golden: "sha256:a", digest: "sha256:b", hashed: "sha256:b", stale: true},
		{golden: "sha256:a", digest: "", hashed: "", stale: false},
		{golden: "", digest: "sha256:a", hashed: "", stale: false},
		{golden: "", digest: "sha256:b", hashed: "sha256:b", stale: true},
	} {
		in := &envv1alpha1.MachineInputs{BaseImageDigest: c.golden}
		if got := baseImageChanged(in, c.digest, c.hashed); got != c.stale {
			t.Errorf("a golden of %q, the image at %q hashed %q: stale %v, want %v", c.golden, c.digest, c.hashed, got, c.stale)
		}
	}
}
