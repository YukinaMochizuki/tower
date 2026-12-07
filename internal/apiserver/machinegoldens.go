package apiserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/resource"
	"github.com/YukinaMochizuki/tower/internal/authz"
	"github.com/YukinaMochizuki/tower/internal/controller"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/store"
)

// DefaultMachineGoldenMaxAge is how old a machine's golden grows before it
// is built again, for a blueprint that does not say.
const DefaultMachineGoldenMaxAge = 7 * 24 * time.Hour

// MachineGoldenStale is a machine's condition saying whether, as it was
// made, its golden was its blueprint's current one (False) or an older one
// while the current one was being built (True).
const MachineGoldenStale = "GoldenStale"

// Where a golden's builder, and every clone of the golden, has the files of
// its blueprint's repository: the checkout is made whole, and only the
// paths the golden tracks are kept, so the golden holds nothing its hash
// does not.
const (
	repoCheckoutDir = "/opt/tower/checkout"
	repoDir         = "/opt/tower/repo"
)

// placeRepoScript keeps, of the checkout at $2, the paths after $3 in the
// directory $3, as the work tree has them, and hands them to the user $1
// unless it is empty (root). "." is the whole work tree but .git. It
// refuses a path through a symlink, which the mirror's hash reads as
// missing, and one holding a symlink that leaves the checkout, whose
// target no hash covers: either would put in the golden what its hash
// does not say.
const placeRepoScript = `set -eu
u=$1 src=$2 dst=$3
shift 3
real=$(readlink -m -- "$src")
refuse() { echo "$1: the golden would hold what its hash does not" >&2; exit 1; }
for p in "$@"; do
  f=$src/$p
  if [ "$p" = . ]; then
    f=$src
  else
    pre= rest=$p
    while case $rest in */*) true ;; *) false ;; esac; do
      pre=$pre${pre:+/}${rest%%/*} rest=${rest#*/}
      [ ! -L "$src/$pre" ] || refuse "$p goes through the symlink $pre"
    done
  fi
  [ -e "$f" ] || [ -L "$f" ] || continue
  find "$f" -path "$src/.git" -prune -o -type l -print | while IFS= read -r l; do
    case $(readlink -m -- "$l") in
    "$real" | "$real"/*) ;;
    *) refuse "${l#"$src"/} is a symlink leaving the repository" ;;
    esac
  done
done
rm -rf "$dst"
mkdir -p "$dst"
for p in "$@"; do
  if [ "$p" = . ]; then
    rm -rf "$src/.git" "$dst"
    mv "$src" "$dst"
    break
  fi
  [ -e "$src/$p" ] || [ -L "$src/$p" ] || continue
  mkdir -p "$dst/$(dirname "$p")"
  mv "$src/$p" "$dst/$p"
done
rm -rf "$src"
[ -z "$u" ] || chown -R "$u:$(id -gn "$u")" "$dst"
`

// blueprintRepository is the Repository a blueprint's source or inputs
// name, "" for neither.
func blueprintRepository(bp *envv1alpha1.Blueprint) string {
	if s := bp.GetSource(); s != nil {
		return s.GetRepository()
	}
	return bp.GetInputs().GetRepository()
}

// trackedPaths are the paths of its repository a blueprint's golden is
// made of: its source's directory, "." for the root, or its inputs, in
// order, so the same set named in another order is the same golden.
func trackedPaths(bp *envv1alpha1.Blueprint) []string {
	if s := bp.GetSource(); s != nil {
		return []string{path.Dir(s.GetPath())}
	}
	return slices.Sorted(slices.Values(bp.GetInputs().GetPaths()))
}

// playbookOf is the playbook a phase runs, relative to /opt/tower: the
// blueprint's content, written to blueprint.yml, or its source's file in
// repoDir.
func playbookOf(bp *envv1alpha1.Blueprint) string {
	if s := bp.GetSource(); s != nil {
		return path.Join(path.Base(repoDir), s.GetPath())
	}
	return "blueprint.yml"
}

// machineMaxAge is how old the blueprint's golden may grow, 0 for no
// bound.
func machineMaxAge(bp *envv1alpha1.Blueprint) time.Duration {
	if d := bp.GetMaxAge(); d != nil {
		return d.AsDuration()
	}
	return DefaultMachineGoldenMaxAge
}

// validRepoPath checks a path of a repository's work tree as a blueprint
// names it: relative, clean, and not in .git. "." is the root.
func validRepoPath(at, p string) error {
	switch {
	case p == "":
		return invalid("%s is required", at)
	case path.IsAbs(p) || p == ".." || strings.HasPrefix(p, "../"):
		return invalid("%s: %q is not a path within the repository", at, p)
	case path.Clean(p) != p:
		return invalid("%s: write %q as %q", at, p, path.Clean(p))
	case p == ".git" || strings.HasPrefix(p, ".git/"):
		return invalid("%s: %q is in .git, which no work tree holds", at, p)
	}
	return nil
}

// within reports whether p is dir or a path under it.
func within(p, dir string) bool {
	return dir == "." || p == dir || strings.HasPrefix(p, dir+"/")
}

// validateBlueprintRepository checks a machine's source, inputs, max_age
// and ref, and, as the machine is made, that the repository they name is
// the project's.
func (s *Server) validateBlueprintRepository(ctx context.Context, project string, spec *envv1alpha1.MachineSpec, made bool) error {
	bp := spec.GetBlueprint()
	src, in := bp.GetSource(), bp.GetInputs()
	at := ""
	switch {
	case src != nil && in != nil:
		return invalid("spec.blueprint.source and spec.blueprint.inputs: a blueprint has one or the other")
	case src != nil:
		at = "spec.blueprint.source"
		if bp.GetContent() != "" {
			return invalid("spec.blueprint.content must be empty with source: the playbook is source.path's file")
		}
		if err := validRepoPath(at+".path", src.GetPath()); err != nil {
			return err
		}
		if src.GetPath() == "." {
			return invalid("%s.path names the playbook's file, not the repository's root", at)
		}
	case in != nil:
		at = "spec.blueprint.inputs"
		if len(in.GetPaths()) == 0 {
			return invalid("%s.paths: name at least one", at)
		}
		for i, p := range in.GetPaths() {
			if err := validRepoPath(fmt.Sprintf("%s.paths[%d]", at, i), p); err != nil {
				return err
			}
			for j, q := range in.GetPaths()[:i] {
				if within(p, q) || within(q, p) {
					return invalid("%s.paths[%d]: %q and paths[%d] %q overlap; name the outer one alone", at, i, p, j, q)
				}
			}
		}
	default:
		if spec.GetRef() != "" {
			return invalid("spec.ref names a commit of the blueprint's repository, and the blueprint has no source or inputs")
		}
	}
	if d := bp.GetMaxAge(); d != nil && (!d.IsValid() || d.AsDuration() < 0) {
		return invalid("spec.blueprint.max_age must be zero (never) or positive")
	}
	if r := spec.GetRef(); strings.ContainsAny(r, " \t\n\x00") || strings.HasPrefix(r, "-") {
		return invalid("spec.ref: %q is not a git ref or commit", r)
	}
	if at != "" && made {
		return s.requireInProject(ctx, registry.Repository, project, blueprintRepository(bp), at+".repository")
	}
	return nil
}

// sameBlueprint reports whether a golden of inputs b is one of the
// blueprint of inputs a, following its repository's default branch: the
// same content, golden vars, tracked paths, base image, run_as user and
// repository, of any commit or age.
func sameBlueprint(a, b *envv1alpha1.MachineInputs) bool {
	return b.GetRef() == "" && a.GetBlueprintHash() == b.GetBlueprintHash() && a.GetBaseImage() == b.GetBaseImage() &&
		a.GetRunAs() == b.GetRunAs() && a.GetRepository() == b.GetRepository()
}

// newestMachineGolden is the newest ready golden on target of the
// blueprint of inputs (sameBlueprint) but the one named except, nil if
// none.
func (s *Server) newestMachineGolden(ctx context.Context, project, target string, inputs *envv1alpha1.MachineInputs, except string) (*envv1alpha1.Golden, error) {
	goldens, err := listTyped[*envv1alpha1.Golden](ctx, s, registry.Golden, project)
	if err != nil {
		return nil, err
	}
	var best *envv1alpha1.Golden
	for _, g := range goldens {
		in := g.GetSpec().GetMachine()
		if in == nil || g.GetSpec().GetTarget() != target || g.GetMetadata().GetName() == except || g.GetMetadata().GetDeleteTime() != nil ||
			goldenPhase(g) != envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY || !sameBlueprint(inputs, in) {
			continue
		}
		if best == nil || g.GetMetadata().GetCreateTime().AsTime().After(best.GetMetadata().GetCreateTime().AsTime()) {
			best = g
		}
	}
	return best, nil
}

// trackedFilesCache holds, per mirror and paths, what they held at the
// last commit read, which that commit alone decides.
type trackedFilesCache struct {
	mu sync.Mutex
	by map[string]trackedFiles
}

// trackedFiles are a blueprint's tracked paths at a commit: the hash of
// what they hold, which of them the commit has, and, for one that goes
// through a path that is not a directory there (a symlink, which git does
// not follow), that path.
type trackedFiles struct {
	commit, hash string
	present      map[string]bool
	through      map[string]string
}

// readTrackedFiles reads paths of the mirror at ref, and the directories
// above each. A ref that is the commit it resolves to is read once.
func (s *Server) readTrackedFiles(ctx context.Context, p provider.Provider, mirror, ref string, paths []string) (trackedFiles, error) {
	id := mirror + "\x00" + strings.Join(paths, "\x00")
	c := &s.trackedFiles
	c.mu.Lock()
	if at, ok := c.by[id]; ok && at.commit == ref {
		c.mu.Unlock()
		return at, nil
	}
	c.mu.Unlock()
	read := make([]string, len(paths))
	var above []string
	for i, q := range paths {
		if q != "." {
			read[i] = q
		}
		for d := path.Dir(q); d != "."; d = path.Dir(d) {
			if !slices.Contains(above, d) {
				above = append(above, d)
			}
		}
	}
	res, err := p.ReadMirror(ctx, provider.MirrorReadRequest{MirrorSource: provider.MirrorSource{Mirror: mirror, Ref: ref}, Paths: append(slices.Clone(read), above...)})
	if err != nil {
		return trackedFiles{}, err
	}
	at := trackedFiles{commit: res.Commit, present: map[string]bool{}, through: map[string]string{}}
	parts := make([]string, 0, 2*len(paths))
	for i, q := range paths {
		// The topmost that is not a directory is the one it goes through.
		for d := path.Dir(q); d != "."; d = path.Dir(d) {
			if e, ok := res.Entries[d]; ok && !e.Dir {
				at.through[q] = d
			}
		}
		e, ok := res.Entries[read[i]]
		object := "-"
		if ok {
			object, at.present[q] = e.Object, true
		}
		parts = append(parts, q, object)
	}
	at.hash = inputHash(parts...)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.by == nil {
		c.by = map[string]trackedFiles{}
	}
	c.by[id] = at
	return at, nil
}

// repoInputs are what a blueprint's repository holds for its golden at
// ref, "" for its mirror's head on target: inputs' commit and files hash
// are set from it. A wait says why it cannot be read yet, a failure why it
// cannot be built from it; an error is the provider's.
func (s *Server) repoInputs(ctx context.Context, p provider.Provider, project, target string, bp *envv1alpha1.Blueprint, ref, asker string, inputs *envv1alpha1.MachineInputs) (wait, failure string, err error) {
	name := blueprintRepository(bp)
	repo, ok, err := getTyped[*envv1alpha1.Repository](ctx, s, registry.Repository, resource.Key{Project: project, Name: name})
	if err != nil {
		return "", "", err
	}
	if !ok || repo.GetMetadata().GetDeleteTime() != nil {
		return fmt.Sprintf("its blueprint's repository %q is not there", name), "", nil
	}
	key := controller.Key{Project: project, Name: name}
	read := ref
	if ref == "" {
		if read = mirrorHead(repo, target); read == "" {
			s.fetchNow(key, target)
			return fmt.Sprintf("its blueprint's repository %q is not fetched on its target yet", name), "", nil
		}
	}
	paths := trackedPaths(bp)
	if src := bp.GetSource(); src != nil {
		paths = append(paths, src.GetPath())
	}
	at, err := s.readTrackedFiles(ctx, p, mirrorName(project, name), read, paths)
	if errors.Is(err, provider.ErrNotFound) {
		// A ref only a fetch brings, a mirror lost and made again: fetched
		// once for whoever asks; still missing after, it is not there.
		if !s.fetchedSince(key, target, asker) {
			return fmt.Sprintf("fetching its blueprint's repository %q for %q", name, read), "", nil
		}
		if ref == "" {
			return "", "", fmt.Errorf("the head %s of repository %q: %w: %w", read, name, controller.ErrWaiting, err)
		}
		return "", fmt.Sprintf("spec.ref %q is not a commit, branch or tag of repository %q", ref, name), nil
	}
	if err != nil {
		return "", "", err
	}
	s.forgetFetch(key, target, asker)
	for _, q := range paths {
		if d, ok := at.through[q]; ok {
			return "", fmt.Sprintf("%q of repository %q goes through %q, which at %s is not a directory (a symlink?): the golden would hold what its hash does not", q, name, d, at.commit), nil
		}
	}
	if src := bp.GetSource(); src != nil && !at.present[src.GetPath()] {
		return "", fmt.Sprintf("spec.blueprint.source.path %q is not in repository %q at %s", src.GetPath(), name, at.commit), nil
	}
	inputs.Commit, inputs.FilesHash = at.commit, at.hash
	return "", "", nil
}

// machineBuild is what a blueprint's golden phase reads besides its
// inputs, with what a rebuild on request reads of the blueprint.
func machineBuild(project string, bp *envv1alpha1.Blueprint, vars json.RawMessage) buildSpec {
	b := buildSpec{Blueprint: bp.GetContent(), GoldenVars: vars, RunAs: bp.GetRunAs().GetUser(), Name: bp.GetName()}
	if d := bp.GetMaxAge(); d != nil {
		maxAge := d.AsDuration()
		b.MaxAge = &maxAge
	}
	if repo := blueprintRepository(bp); repo != "" {
		b.Mirror, b.RepoPaths = mirrorName(project, repo), trackedPaths(bp)
		b.Playbook = bp.GetSource().GetPath()
	}
	return b
}

// machineUseKind holds, per machine blueprint on a target, when a machine
// was last made of it and how its golden is kept fresh (machineUse). It is
// not an API kind; nothing serves or watches it.
const machineUseKind = "MachineUse"

// machineUse is what machineUseKind holds.
type machineUse struct {
	// Blueprint is the blueprint of the last machine made of it, as
	// protojson: what its golden is built again from.
	Blueprint json.RawMessage `json:"blueprint"`
	LastUse   time.Time       `json:"lastUse,omitzero"`
	// Epoch is the rebuild its current golden is of (MachineInputs.epoch).
	Epoch string `json:"epoch,omitempty"`
	// Settling is the files hash of a head not built yet, and Since since
	// when the head has had it.
	Settling string    `json:"settling,omitempty"`
	Since    time.Time `json:"since,omitzero"`
}

// machineUseKey is the key of the use record of the blueprint of inputs
// on target.
func machineUseKey(project, target string, in *envv1alpha1.MachineInputs) store.Key {
	id := inputHash("machine-blueprint", in.GetBlueprintHash(), in.GetBaseImage(), in.GetRunAs(), in.GetRepository())
	return store.Key{Kind: machineUseKind, Project: project, Name: target + "/" + id[:32]}
}

// machineBlueprintUsed records that a machine of the blueprint was made
// now.
func (s *Server) machineBlueprintUsed(ctx context.Context, project, target string, bp *envv1alpha1.Blueprint, in *envv1alpha1.MachineInputs) error {
	data, err := protojson.Marshal(bp)
	if err != nil {
		return err
	}
	now := s.clock.Now().UTC()
	return changeRecord(ctx, s, machineUseKey(project, target, in), func(r *machineUse) bool {
		r.Blueprint, r.LastUse = data, now
		return true
	})
}

// machineGolden chooses the golden a machine without an instance is made
// from, and says so in st: the golden of its inputs, made if need be, or,
// for one following its repository's default branch while that golden is
// not ready, its blueprint's newest ready one. Nil while it is made from
// none yet, its phase saying why.
func (s *Server) machineGolden(ctx context.Context, key controller.Key, m *envv1alpha1.Machine, st *envv1alpha1.MachineStatus, p provider.Provider, t *targetsv1alpha1.Target, not func(envv1alpha1.MachinePhase, string, string)) (*envv1alpha1.Golden, error) {
	spec := m.GetSpec()
	bp := spec.GetBlueprint()
	inputs, vars, err := machineInputs(bp)
	if err != nil {
		return nil, err
	}
	digest, wait, err := s.baseImageInputs(ctx, t, inputs)
	if err != nil {
		return nil, err
	}
	if wait != "" {
		// A change of the target's base images looks at it again
		// (machinesWaitingOnTarget).
		not(envv1alpha1.MachinePhase_MACHINE_PHASE_PENDING, machineWaitingForBaseImage, wait)
		return nil, nil
	}
	follows := spec.GetRef() == ""
	if follows {
		var use machineUse
		if _, err := s.getRecord(ctx, machineUseKey(key.Project, st.Target, inputs), &use); err != nil {
			return nil, err
		}
		inputs.Epoch = use.Epoch
	}
	if inputs.GetRepository() != "" {
		inputs.Ref = spec.GetRef()
		wait, failure, err := s.repoInputs(ctx, p, key.Project, st.Target, bp, spec.GetRef(), askMachine+key.Name, inputs)
		switch {
		case err != nil:
			return nil, err
		case wait != "":
			not(envv1alpha1.MachinePhase_MACHINE_PHASE_PENDING, "WaitingForRepository", wait)
			return nil, nil
		case failure != "":
			// A head that cannot be built, as one whose golden failed, is
			// served around while a ready golden of the blueprint is there.
			if follows {
				prev, err := s.newestMachineGolden(ctx, key.Project, st.Target, inputs, "")
				if err != nil {
					return nil, err
				}
				if prev != nil {
					st.Golden = prev.GetMetadata().GetName()
					s.machineCond(st, MachineGoldenBuilt, true, "Built", "")
					s.machineCond(st, MachineGoldenStale, true, "HeadUnusable", "the head of repository "+inputs.GetRepository()+" cannot be built: "+failure+"; "+madeFrom(prev))
					return prev, nil
				}
			}
			s.machineCond(st, MachineGoldenBuilt, false, "RepositoryUnusable", failure)
			not(envv1alpha1.MachinePhase_MACHINE_PHASE_FAILED, "RepositoryUnusable", failure)
			return nil, nil
		}
	}
	hash := machineGoldenHash(st.Target, inputs, digest)
	name := goldenName("mc", hash)
	var prev *envv1alpha1.Golden
	if follows {
		if g, live, err := s.liveGolden(ctx, key.Project, name); err != nil {
			return nil, err
		} else if !live || goldenPhase(g) != envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY {
			if prev, err = s.newestMachineGolden(ctx, key.Project, st.Target, inputs, name); err != nil {
				return nil, err
			}
		}
	}
	g, err := s.ensureGolden(ctx, key.Project, name, &envv1alpha1.GoldenSpec{
		Target: st.Target, InputHash: hash, Inputs: &envv1alpha1.GoldenSpec_Machine{Machine: inputs},
	}, machineBuild(key.Project, bp, vars), nil)
	switch {
	case errors.Is(err, errGoldenGoing) && prev != nil:
	case err != nil:
		return nil, err
	}
	if prev != nil && goldenPhase(g) != envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY {
		st.Golden = prev.GetMetadata().GetName()
		s.machineCond(st, MachineGoldenBuilt, true, "Built", "")
		if goldenPhase(g) == envv1alpha1.GoldenPhase_GOLDEN_PHASE_FAILED {
			why, err := s.failedGoldenMessage(ctx, g)
			if err != nil {
				return nil, err
			}
			s.machineCond(st, MachineGoldenStale, true, "NewerGoldenFailed", fmt.Sprintf("the newer golden %s FAILED: %s; %s%s", name, why, madeFrom(prev), headOf(inputs)))
			return prev, nil
		}
		s.machineCond(st, MachineGoldenStale, true, "NewerGoldenBuilding", fmt.Sprintf("the newer golden %s is being built, as %s; %s%s; a machine made once it is ready is made from it",
			name, rebuildWhy(prev, inputs, digest), madeFrom(prev), headOf(inputs)))
		return prev, nil
	}
	st.Golden = name
	switch goldenPhase(g) {
	case envv1alpha1.GoldenPhase_GOLDEN_PHASE_FAILED:
		msg, err := s.failedGoldenMessage(ctx, g)
		if err != nil {
			return nil, err
		}
		s.machineCond(st, MachineGoldenBuilt, false, "BuildFailed", msg)
		not(envv1alpha1.MachinePhase_MACHINE_PHASE_FAILED, "GoldenBuildFailed", msg)
		return nil, nil
	case envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY:
		s.machineCond(st, MachineGoldenBuilt, true, "Built", "")
		if follows {
			s.machineCond(st, MachineGoldenStale, false, "Current", "")
		}
		return g, nil
	}
	s.machineCond(st, MachineGoldenBuilt, false, "Building", "")
	not(envv1alpha1.MachinePhase_MACHINE_PHASE_BUILDING, "Building", "its golden is being converged")
	return nil, nil
}

// What waits on a fetch of a blueprint's repository asks as
// (fetchedSince): a machine, by its name, and keepMachineGoldens.
const (
	askMachine       = "machine/"
	askMachineGolden = "machine-golden"
)

// madeFrom says which golden, of which commit and when built, a machine
// was made from.
func madeFrom(g *envv1alpha1.Golden) string {
	commit := ""
	if c := g.GetSpec().GetMachine().GetCommit(); c != "" {
		commit = " (commit " + shortCommit(c) + ")"
	}
	return fmt.Sprintf("made from golden %s%s, built %s", g.GetMetadata().GetName(), commit,
		g.GetMetadata().GetCreateTime().AsTime().UTC().Format(time.RFC3339))
}

// headOf says the head a golden of inputs is of, "" for no repository.
func headOf(inputs *envv1alpha1.MachineInputs) string {
	if c := inputs.GetCommit(); c != "" {
		return "; the head is commit " + shortCommit(c)
	}
	return ""
}

// rebuildWhy says why the golden of inputs, its base image hashed at
// digest (machineGoldenHash), is another than prev.
func rebuildWhy(prev *envv1alpha1.Golden, inputs *envv1alpha1.MachineInputs, digest string) string {
	pin := prev.GetSpec().GetMachine()
	switch {
	case baseImageChanged(pin, inputs.GetBaseImageDigest(), digest):
		return "its base image " + inputs.GetBaseImage() + " was made again"
	case inputs.GetRepository() != "" && inputs.GetFilesHash() != pin.GetFilesHash():
		return "what the blueprint tracks in repository " + inputs.GetRepository() + " changed at its head"
	case inputs.GetEpoch() != pin.GetEpoch():
		return "the blueprint's golden was asked to be built again, for its age or on request"
	}
	return "the blueprint's golden is built again"
}

func shortCommit(c string) string {
	if len(c) > 12 {
		return c[:12]
	}
	return c
}

// keepMachineGoldens keeps fresh the goldens on t of the machine
// blueprints of the projects that declare it: each used within
// warm_window gets the golden of its repository's head once that has had
// new tracked files for warm_settle, and its golden again once older than
// its max_age, within warm_off_peak; one asked to be rebuilt is at once.
// The goldens it replaces are the golden budget's to prune.
func (s *Server) keepMachineGoldens(ctx context.Context, t *targetsv1alpha1.Target, set settings) error {
	target := t.GetMetadata().GetName()
	objs, _, err := s.store.List(ctx, store.ListOptions{Kind: machineUseKind})
	if err != nil {
		return err
	}
	placements, err := listTyped[*targetsv1alpha1.Placement](ctx, s, registry.Placement, "")
	if err != nil {
		return err
	}
	declaring := map[string]bool{}
	for _, pl := range placements {
		if pl.GetMetadata().GetDeleteTime() == nil && declares(pl.GetSpec(), target) {
			declaring[pl.GetMetadata().GetName()] = true
		}
	}
	var p provider.Provider
	var waiting []error
	for _, o := range objs {
		if !strings.HasPrefix(o.Name, target+"/") || !declaring[o.Project] {
			continue
		}
		if p == nil {
			if p, err = s.providerFor(target); err != nil {
				return fmt.Errorf("machine goldens of %s: %w: %w", target, controller.ErrWaiting, err)
			}
		}
		var use machineUse
		if err := json.Unmarshal(o.Data, &use); err != nil {
			return err
		}
		bp := &envv1alpha1.Blueprint{}
		if err := protojson.Unmarshal(use.Blueprint, bp); err != nil {
			return err
		}
		if err := s.keepMachineGolden(ctx, p, set, o.Key, t, bp, use); err != nil {
			if !errors.Is(err, controller.ErrWaiting) && !transient(err) {
				return err
			}
			waiting = append(waiting, err)
		}
	}
	return errors.Join(waiting...)
}

// keepMachineGolden keeps the golden of one blueprint on t fresh, as
// keepMachineGoldens says, use being its record under key; and builds it
// again once its base image is made again there.
func (s *Server) keepMachineGolden(ctx context.Context, p provider.Provider, set settings, key store.Key, t *targetsv1alpha1.Target, bp *envv1alpha1.Blueprint, use machineUse) error {
	project, target := key.Project, t.GetMetadata().GetName()
	inputs, vars, err := machineInputs(bp)
	if err != nil {
		return err
	}
	inputs.Epoch = use.Epoch
	if s.baseImageRefusal(t, inputs.GetBaseImage()) != "" {
		return nil // the target no longer offers it: nothing to build of it
	}
	digest, wait, err := s.baseImageInputs(ctx, t, inputs)
	if err != nil || wait != "" {
		return err
	}
	if inputs.GetRepository() != "" {
		wait, failure, err := s.repoInputs(ctx, p, project, target, bp, "", askMachineGolden, inputs)
		if err != nil || wait != "" || failure != "" {
			if wait != "" || failure != "" {
				s.log.Debug("a machine golden's repository cannot be read", "project", project, "blueprint", bp.GetName(), "why", wait+failure)
			}
			return err
		}
	}
	name := goldenName("mc", machineGoldenHash(target, inputs, digest))
	current, live, err := s.liveGolden(ctx, project, name)
	if err != nil {
		return err
	}
	ready, err := s.newestMachineGolden(ctx, project, target, inputs, "")
	if err != nil {
		return err
	}
	now := s.clock.Now()
	used := now.Sub(use.LastUse) < set.warmWindow
	build := func(why string) error {
		hash := machineGoldenHash(target, inputs, digest)
		s.log.Info("building a machine golden again", "project", project, "blueprint", bp.GetName(), "target", target,
			"golden", goldenName("mc", hash), "commit", inputs.GetCommit(), "why", why)
		_, err := s.ensureGolden(ctx, project, goldenName("mc", hash), &envv1alpha1.GoldenSpec{
			Target: target, InputHash: hash, Inputs: &envv1alpha1.GoldenSpec_Machine{Machine: inputs},
		}, machineBuild(project, bp, vars), nil)
		if errors.Is(err, errGoldenGoing) {
			return nil // its deletion queues this again
		}
		return err
	}
	settled := func(files string) error {
		return changeRecord(ctx, s, key, func(r *machineUse) bool {
			if r.Settling == files {
				return false
			}
			r.Settling, r.Since = files, now.UTC()
			return true
		})
	}
	switch {
	case live && goldenPhase(current) == envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY && baseImageChanged(current.GetSpec().GetMachine(), inputs.GetBaseImageDigest(), digest):
		// Its hash is the current one's, yet it was built of another image
		// (its baseline lost, say): told apart by an epoch, as an aged one.
		epoch := "base-image " + inputs.GetBaseImageDigest()
		if err := changeRecord(ctx, s, key, func(r *machineUse) bool { r.Epoch = epoch; return true }); err != nil {
			return err
		}
		inputs.Epoch = epoch
		return build("its golden was built of another base image " + inputs.GetBaseImage())
	case live:
		if err := settled(""); err != nil {
			return err
		}
		maxAge := machineMaxAge(bp)
		expired := current.GetMetadata().GetCreateTime().AsTime().Add(maxAge)
		if goldenPhase(current) != envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY || !used || maxAge == 0 ||
			!now.After(expired) || !set.warmOffPeak.contains(now) {
			return nil
		}
		epoch := expired.UTC().Format(time.RFC3339)
		if err := changeRecord(ctx, s, key, func(r *machineUse) bool { r.Epoch = epoch; return true }); err != nil {
			return err
		}
		inputs.Epoch = epoch
		return build("older than its max_age " + maxAge.String())
	case ready == nil:
		// Nothing to keep fresh: its goldens were pruned, or never built.
		// A record nothing has used for long, of no golden left, goes.
		if now.Sub(use.LastUse) > useRecordsKeptFor {
			return s.deleteRecord(ctx, key)
		}
		return nil
	case ready.GetSpec().GetMachine().GetEpoch() != use.Epoch:
		return build("asked to be built again")
	case !used:
		return nil
	case baseImageChanged(ready.GetSpec().GetMachine(), inputs.GetBaseImageDigest(), digest):
		return build("its base image " + inputs.GetBaseImage() + " was made again")
	}
	// Only its tracked files differ from the ready golden's: built once the
	// head has had them for warm_settle, so a burst of merges builds once.
	if use.Settling != inputs.GetFilesHash() {
		if err := settled(inputs.GetFilesHash()); err != nil {
			return err
		}
		s.log.Info("a machine golden's tracked files changed at the head; settling before it is built again",
			"project", project, "blueprint", bp.GetName(), "commit", inputs.GetCommit(), "until", now.Add(set.warmSettle))
		return nil
	}
	if now.Before(use.Since.Add(set.warmSettle)) {
		return nil
	}
	return build("its repository's head changed what it tracks")
}

// rebuildMachineGolden asks for the blueprint of g, a machine golden
// following its repository's default branch, to be built again now: a new
// epoch, which keepMachineGoldens builds. A blueprint with no ready golden
// on the target, or whose repository cannot be read, has nothing it could
// build, and is refused saying why.
func (s *Server) rebuildMachineGolden(ctx context.Context, g *envv1alpha1.Golden, by authz.Caller) error {
	in := g.GetSpec().GetMachine()
	meta := g.GetMetadata()
	project, target := meta.GetProject(), g.GetSpec().GetTarget()
	key := machineUseKey(project, target, in)
	ready, err := s.newestMachineGolden(ctx, project, target, in, "")
	if err != nil {
		return err
	}
	if ready == nil {
		return failedPrecondition("the blueprint of golden %q has no READY golden on target %q to build again: a FAILED golden is built again with RetryGolden, and one never built is built for the next machine made of it", meta.GetName(), target)
	}
	// The blueprint as the last machine made of it has it, else as its
	// golden was built of it.
	var use machineUse
	found, err := s.getRecord(ctx, key, &use)
	if err != nil {
		return err
	}
	bp := &envv1alpha1.Blueprint{}
	if found && len(use.Blueprint) > 0 {
		err = protojson.Unmarshal(use.Blueprint, bp)
	} else {
		var build buildSpec
		if _, err := s.getRecord(ctx, goldenBuildKey(project, ready.GetMetadata().GetName()), &build); err != nil {
			return err
		}
		bp, err = blueprintOfBuild(build, in)
	}
	if err != nil {
		return err
	}
	if blueprintRepository(bp) != "" {
		p, err := s.providerFor(target)
		if err != nil {
			return connect.NewError(connect.CodeUnavailable, fmt.Errorf("target %q: %w", target, err))
		}
		head, _, err := machineInputs(bp)
		if err != nil {
			return err
		}
		wait, failure, err := s.repoInputs(ctx, p, project, target, bp, "", askMachineGolden, head)
		switch {
		case err != nil:
			return connect.NewError(connect.CodeUnavailable, fmt.Errorf("reading the blueprint's repository: %w", err))
		case wait != "" || failure != "":
			return failedPrecondition("the blueprint of golden %q cannot be built of its repository's head now: %s", meta.GetName(), wait+failure)
		}
	}
	data, err := protojson.Marshal(bp)
	if err != nil {
		return err
	}
	now := s.clock.Now().UTC()
	epoch := now.Format(time.RFC3339Nano)
	if err := changeRecord(ctx, s, key, func(r *machineUse) bool {
		// A golden made before machines' uses were recorded has none.
		if len(r.Blueprint) == 0 {
			r.Blueprint, r.LastUse = data, now
		}
		r.Epoch = epoch
		return true
	}); err != nil {
		return err
	}
	s.log.Info("rebuilding a machine golden on request", "project", project, "golden", meta.GetName(), "target", target, "epoch", epoch, "by", by.String())
	enqueue(s.warmCtrl, controller.Key{Name: target})
	return nil
}

// blueprintOfBuild is the blueprint a machine golden was built of, as far
// as its build record and inputs say.
func blueprintOfBuild(build buildSpec, in *envv1alpha1.MachineInputs) (*envv1alpha1.Blueprint, error) {
	bp := &envv1alpha1.Blueprint{Name: build.Name, Content: build.Blueprint, BaseImage: in.GetBaseImage()}
	if build.MaxAge != nil {
		bp.MaxAge = durationpb.New(*build.MaxAge)
	}
	if len(build.GoldenVars) > 0 {
		bp.GoldenVars = &structpb.Struct{}
		if err := protojson.Unmarshal(build.GoldenVars, bp.GoldenVars); err != nil {
			return nil, err
		}
	}
	if build.RunAs != "" {
		bp.RunAs = &envv1alpha1.RunAs{User: build.RunAs}
	}
	switch repo := in.GetRepository(); {
	case repo == "":
	case build.Playbook != "":
		bp.Source = &envv1alpha1.BlueprintSource{Repository: repo, Path: build.Playbook}
	default:
		bp.Inputs = &envv1alpha1.BlueprintInputs{Repository: repo, Paths: build.RepoPaths}
	}
	return bp, nil
}

// pruneMachineUses deletes the use records of machine blueprints whose
// project no longer declares their target, or whose repository is gone:
// nothing of theirs is kept fresh there any more.
func (s *Server) pruneMachineUses(ctx context.Context) error {
	objs, _, err := s.store.List(ctx, store.ListOptions{Kind: machineUseKind})
	if err != nil || len(objs) == 0 {
		return err
	}
	placements, err := listTyped[*targetsv1alpha1.Placement](ctx, s, registry.Placement, "")
	if err != nil {
		return err
	}
	for _, o := range objs {
		target, _, _ := strings.Cut(o.Name, "/")
		declared := slices.ContainsFunc(placements, func(pl *targetsv1alpha1.Placement) bool {
			return pl.GetMetadata().GetName() == o.Project && pl.GetMetadata().GetDeleteTime() == nil && declares(pl.GetSpec(), target)
		})
		gone := !declared
		if !gone {
			var use machineUse
			bp := &envv1alpha1.Blueprint{}
			if json.Unmarshal(o.Data, &use) != nil || protojson.Unmarshal(use.Blueprint, bp) != nil {
				continue
			}
			if repo := blueprintRepository(bp); repo != "" {
				r, ok, err := getTyped[*envv1alpha1.Repository](ctx, s, registry.Repository, resource.Key{Project: o.Project, Name: repo})
				if err != nil {
					return err
				}
				gone = !ok || r.GetMetadata().GetDeleteTime() != nil
			}
		}
		if !gone {
			continue
		}
		if _, _, err := s.store.Delete(ctx, o.Key, o.Revision); err != nil && !errors.Is(err, store.ErrConflict) && !errors.Is(err, store.ErrNotFound) {
			return err
		}
		s.log.Info("forgot a machine blueprint's use: its project no longer declares the target, or its repository is gone", "project", o.Project, "record", o.Name)
	}
	return nil
}
