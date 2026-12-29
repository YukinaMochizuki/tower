package apiserver

import (
	"cmp"
	"context"
	"fmt"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	secretsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/secrets/v1alpha1"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/object"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/quantity"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/resource"
	"github.com/YukinaMochizuki/tower/internal/auth"
	"github.com/YukinaMochizuki/tower/internal/authz"
	"github.com/YukinaMochizuki/tower/internal/devcontainer"
	"github.com/YukinaMochizuki/tower/internal/store"
)

// environmentHooks are the hooks of the kinds environments are made of,
// and ok is false for any other kind. Golden and Instance are tower's own:
// the role table lets no role write their spec. See
// docs/decisions/declarative-api.md and docs/decisions/placement.md.
func environmentHooks(r registry.Resource) (kindHooks, bool) {
	switch r.Kind {
	case registry.Target.Kind:
		return kindHooks{
			validate:     validateTarget,
			beforeDelete: refuseDeletingTargetInUse,
			finalizers:   []string{TargetTeardownFinalizer},
			targetOf:     func(obj proto.Message) string { return object.Meta(obj).GetName() },
		}, true
	case registry.Placement.Kind:
		return kindHooks{validate: validatePlacement}, true
	case registry.BaseImage.Kind:
		// Only tower writes its spec (authz's systemKinds); its target's
		// hostd writes its status.
		return kindHooks{
			validate: validateBaseImage,
			targetOf: func(obj proto.Message) string { return obj.(*targetsv1alpha1.BaseImage).GetSpec().GetTarget() },
		}, true
	case registry.Repository.Kind:
		return kindHooks{owner: ownedByProject, validate: validateRepository}, true
	case registry.Box.Kind:
		return kindHooks{owner: ownedByProject, validate: validateBox, serialize: workstreamAliases}, true
	case registry.WarmImage.Kind:
		return kindHooks{owner: ownedByProject, validate: validateWarmImage}, true
	case registry.Machine.Kind:
		return kindHooks{owner: ownedByProject, validate: validateMachine, serialize: workstreamAliases}, true
	case registry.Golden.Kind:
		return kindHooks{
			owner:    ownedByProject,
			validate: validateGolden,
			targetOf: func(obj proto.Message) string { return obj.(*envv1alpha1.Golden).GetSpec().GetTarget() },
		}, true
	case registry.Boost.Kind:
		// Only tower writes it (authz's systemKinds); its box owns it too,
		// named by the boost controller as it makes it. Deleted, it stays
		// until the boost controller has kept its processes' exits.
		return kindHooks{
			owner:      ownedByProject,
			validate:   validateBoost,
			finalizers: []string{boostExitsFinalizer},
			targetOf:   func(obj proto.Message) string { return obj.(*envv1alpha1.Boost).GetSpec().GetTarget() },
		}, true
	case registry.Instance.Kind:
		return kindHooks{
			owner:    ownedByProject,
			validate: validateInstance,
			targetOf: func(obj proto.Message) string { return obj.(*envv1alpha1.Instance).GetSpec().GetTarget() },
		}, true
	}
	return kindHooks{}, false
}

// providerOf names a target's provider, "" for none.
func providerOf(t *targetsv1alpha1.Target) string {
	switch t.GetSpec().GetProvider().(type) {
	case *targetsv1alpha1.TargetSpec_Hangar:
		return "hangar"
	case *targetsv1alpha1.TargetSpec_Hostd:
		return "hostd"
	}
	return ""
}

// validateTarget checks a target. Its provider never changes: a hangar
// target's endpoint and project are immutable, which refuses a change to
// or from hangar before this runs.
func validateTarget(_ context.Context, _ *Server, _ authz.Caller, _, obj proto.Message) error {
	t := obj.(*targetsv1alpha1.Target)
	switch providerOf(t) {
	case "":
		return invalid("spec.provider is required: hangar or hostd")
	case "hangar":
		h := t.GetSpec().GetHangar()
		if err := httpsURL(h.GetEndpoint()); err != nil {
			return invalid("spec.hangar.endpoint: %v", err)
		}
		if err := ValidName(h.GetProject()); err != nil {
			return invalid("spec.hangar.project: %v", err)
		}
		if err := ValidName(h.GetCredentialSecret()); err != nil {
			return invalid("spec.hangar.credential_secret: %v", err)
		}
		for field, name := range map[string]string{
			"registry_pull_secret": h.GetRegistryPullSecret(), "registry_push_secret": h.GetRegistryPushSecret(), "tailnet_auth_secret": h.GetTailnetAuthSecret(),
		} {
			if name == "" {
				continue
			}
			if err := ValidName(name); err != nil {
				return invalid("spec.hangar.%s: %v", field, err)
			}
		}
		if r := h.GetRegistryHost(); r != "" && (strings.ContainsAny(r, "/@ ") || strings.Contains(r, "://")) {
			return invalid("spec.hangar.registry_host %q is no host[:port]", r)
		}
	}
	set := t.GetSpec().GetSettings()
	for name, d := range map[string]*durationpb.Duration{
		"idle_stop_after": set.GetIdleStopAfter(), "warm_window": set.GetWarmWindow(), "warm_max_age": set.GetWarmMaxAge(),
		"warm_settle": set.GetWarmSettle(),
	} {
		if d != nil && (!d.IsValid() || d.AsDuration() < 0) {
			return invalid("spec.settings.%s must be a duration of zero or more", name)
		}
	}
	if b := set.GetWarmBudget(); b != "" {
		if _, err := quantity.Bytes(b); err != nil {
			return invalid("spec.settings.warm_budget: %v", err)
		}
	}
	if _, _, err := goldenBudgetOf(set); err != nil {
		return invalid("spec.settings.%v", err)
	}
	if set.GetWarmMaxCommitsBehind() < 0 {
		return invalid("spec.settings.warm_max_commits_behind must be zero or more")
	}
	if w := set.GetWarmOffPeak(); w != nil {
		if _, err := parseDailyWindow(w); err != nil {
			return invalid("spec.settings.warm_off_peak: %v", err)
		}
	}
	if c := set.GetBoxCpu(); c != "" {
		if _, err := quantity.CPU(c); err != nil {
			return invalid("spec.settings.box_cpu: %v", err)
		}
	}
	if m := set.GetBoxMemory(); m != "" {
		if b, err := quantity.Bytes(m); err != nil {
			return invalid("spec.settings.box_memory: %v", err)
		} else if b < minBoxMemory {
			return invalid("spec.settings.box_memory must be at least %s", quantity.FormatMemory(minBoxMemory))
		}
	}
	for name, q := range map[string]string{
		"box_workspace_disk": set.GetBoxWorkspaceDisk(), "box_workspace_disk_max": set.GetBoxWorkspaceDiskMax(),
		"box_root_disk": set.GetBoxRootDisk(), "box_root_disk_max": set.GetBoxRootDiskMax(),
	} {
		if q == "" {
			continue
		}
		// hangar's least: a Disk's 1Gi, a container's root disk's 2Gi.
		least := uint64(1 << 30)
		if strings.HasPrefix(name, "box_root_disk") {
			least = 2 << 30
		}
		if b, err := quantity.Bytes(q); err != nil {
			return invalid("spec.settings.%s: %v", name, err)
		} else if b < least {
			return invalid("spec.settings.%s must be at least %s", name, quantity.FormatDisk(least))
		}
	}
	for _, g := range []struct {
		name, v string
		valid   func(string) error
	}{
		{"box_workspace_disk_grow_threshold", set.GetBoxWorkspaceDiskGrowThreshold(), validGrowThreshold},
		{"box_workspace_disk_grow_step", set.GetBoxWorkspaceDiskGrowStep(), validGrowStep},
		{"box_root_disk_grow_threshold", set.GetBoxRootDiskGrowThreshold(), validGrowThreshold},
		{"box_root_disk_grow_step", set.GetBoxRootDiskGrowStep(), validGrowStep},
	} {
		if g.v == "" {
			continue
		}
		if err := g.valid(g.v); err != nil {
			return invalid("spec.settings.%s: %v", g.name, err)
		}
	}
	if err := boostSettingsError(set); err != nil {
		return invalid("spec.settings.%v", err)
	}
	for _, f := range []struct {
		name string
		p    int32
	}{
		{"box_memory_reserved_percent", set.GetBoxMemoryReservedPercent()},
		{"boost_memory_reserved_percent", set.GetBoostMemoryReservedPercent()},
		{"machine_memory_reserved_percent", set.GetMachineMemoryReservedPercent()},
		{"system_memory_reserved_percent", set.GetSystemMemoryReservedPercent()},
	} {
		if f.p < 0 || f.p > 100 {
			return invalid("spec.settings.%s %d is not a whole percentage from 1 to 100, or 0 for unset", f.name, f.p)
		}
	}
	// Each start against its max, with tower's default for the one unset.
	eff := settingsOf(t)
	for _, d := range []struct{ name, start, max string }{
		{"box_workspace_disk", eff.workspaceDisk, eff.workspaceDiskMax},
		{"box_root_disk", eff.rootDisk, eff.rootDiskMax},
	} {
		if mustBytes(d.start) > mustBytes(d.max) {
			return invalid("spec.settings.%s (%s) is more than %s_max (%s)", d.name, d.start, d.name, d.max)
		}
	}
	return nil
}

// refuseDeletingTargetInUse refuses deleting a target a Placement or an
// Instance still names, saying which, to anyone but the system.
func refuseDeletingTargetInUse(ctx context.Context, s *Server, p authz.Caller, obj proto.Message) error {
	if p.Type == auth.System {
		return nil
	}
	name := object.Meta(obj).GetName()
	var users []string
	placements, _, err := s.store.List(ctx, store.ListOptions{Kind: registry.Placement.Kind})
	if err != nil {
		return err
	}
	for _, o := range placements {
		var pl targetsv1alpha1.Placement
		if err := proto.Unmarshal(o.Data, &pl); err != nil {
			return err
		}
		if declares(pl.GetSpec(), name) {
			users = append(users, "placement "+o.Name)
		}
	}
	instances, _, err := s.store.List(ctx, store.ListOptions{Kind: registry.Instance.Kind})
	if err != nil {
		return err
	}
	for _, o := range instances {
		var in envv1alpha1.Instance
		if err := proto.Unmarshal(o.Data, &in); err != nil {
			return err
		}
		if in.GetSpec().GetTarget() == name {
			users = append(users, "instance "+o.Project+"/"+o.Name)
		}
	}
	if len(users) > 0 {
		return failedPrecondition("target %q is still in use by %s", name, strings.Join(users, ", "))
	}
	return nil
}

func validatePlacement(ctx context.Context, s *Server, _ authz.Caller, _, obj proto.Message) error {
	pl := obj.(*targetsv1alpha1.Placement)
	if err := s.requireLive(ctx, registry.Project, "", pl.GetMetadata().GetName()); err != nil {
		return invalid("a placement is named after its project: %s", messageOf(err))
	}
	spec := pl.GetSpec()
	if err := ValidName(spec.GetTarget()); err != nil {
		return invalid("spec.target: %v", err)
	}
	for i, t := range spec.GetSecondaryTargets() {
		if err := ValidName(t); err != nil {
			return invalid("spec.secondary_targets[%d]: %v", i, err)
		}
		if t == spec.GetTarget() {
			return invalid("spec.secondary_targets[%d]: %q is the primary target", i, t)
		}
		if slices.Contains(spec.GetSecondaryTargets()[:i], t) {
			return invalid("spec.secondary_targets[%d]: %q is named twice", i, t)
		}
	}
	for ws, t := range spec.GetWorkstreams() {
		if ws == "" {
			return invalid("spec.workstreams: a workstream id is empty")
		}
		if !declares(spec, t) {
			return invalid("spec.workstreams[%q]: %q is neither the primary target nor a secondary one", ws, t)
		}
	}
	for _, t := range declaredTargets(spec) {
		if err := s.requireLive(ctx, registry.Target, "", t); err != nil {
			return err
		}
	}
	return nil
}

// httpsURL checks a URL is https, names a host, and carries no
// credentials, which belong in a Secret.
func httpsURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return fmt.Errorf("%q must be an https URL", raw)
	}
	if u.User != nil {
		return fmt.Errorf("%q must carry no credentials; name a Secret instead", u.Redacted())
	}
	return nil
}

func validateRepository(_ context.Context, _ *Server, _ authz.Caller, _, obj proto.Message) error {
	spec := obj.(*envv1alpha1.Repository).GetSpec()
	if err := httpsURL(spec.GetUrl()); err != nil {
		return invalid("spec.url: %v", err)
	}
	if c := spec.GetCredentialSecret(); c != "" {
		if err := ValidName(c); err != nil {
			return invalid("spec.credential_secret: %v", err)
		}
	}
	return nil
}

// validResources checks a shape's quantities parse; at names the field.
func validResources(at string, r *envv1alpha1.Resources) error {
	if c := r.GetCpu(); c != "" {
		if _, err := quantity.CPU(c); err != nil {
			return invalid("%s.cpu: %v", at, err)
		}
	}
	for field, q := range map[string]string{"memory": r.GetMemory(), "disk": r.GetDisk()} {
		if q == "" {
			continue
		}
		if _, err := quantity.Bytes(q); err != nil {
			return invalid("%s.%s: %v", at, field, err)
		}
	}
	return nil
}

// requireInProject checks, as an object is made, that the object of kind r
// it names lives in project.
func (s *Server) requireInProject(ctx context.Context, r registry.Resource, project, name, at string) error {
	if err := ValidName(name); err != nil {
		return invalid("%s: %v", at, err)
	}
	if err := s.requireLive(ctx, r, project, name); err != nil {
		return failedPrecondition("%s: %s in project %q", at, messageOf(err), project)
	}
	return nil
}

func validateBox(ctx context.Context, s *Server, _ authz.Caller, old, obj proto.Message) error {
	b := obj.(*envv1alpha1.Box)
	spec, project := b.GetSpec(), b.GetMetadata().GetProject()
	if err := ValidName(spec.GetWorkstream()); err != nil {
		return invalid("spec.workstream: %v", err)
	}
	if len(spec.GetCheckouts()) == 0 && spec.GetImage() == "" && spec.GetImageBuild() == nil {
		return invalid("a box with no checkout needs spec.image or spec.image_build")
	}
	if a := spec.GetNetAlias(); a != "" {
		if err := ValidName(a); err != nil {
			return invalid("spec.net_alias: %v", err)
		}
	}
	if old == nil {
		if err := s.refuseAliasInUse(ctx, project, spec.GetWorkstream(), boxAlias(b), "box", b.GetMetadata().GetName()); err != nil {
			return err
		}
	}
	if spec.GetImage() != "" && spec.GetImageBuild() != nil {
		return invalid("spec.image and spec.image_build are exclusive")
	}
	if spec.GetFallbackImage() != "" && (len(spec.GetCheckouts()) == 0 || spec.GetImage() != "" || spec.GetImageBuild() != nil) {
		return invalid("spec.fallback_image is for a box of a repository's devcontainer: one with a checkout and neither spec.image nor spec.image_build")
	}
	if b := spec.GetImageBuild(); b != nil {
		if err := validImageBuild(b); err != nil {
			return err
		}
	}
	var seen []string
	for i, c := range spec.GetCheckouts() {
		if slices.Contains(seen, c.GetRepository()) {
			return invalid("spec.checkouts: repository %q is checked out twice", c.GetRepository())
		}
		seen = append(seen, c.GetRepository())
		// What it names is checked as it is made: a repository deleted later
		// does not make the box's every apply fail.
		if old == nil {
			if err := s.requireInProject(ctx, registry.Repository, project, c.GetRepository(), fmt.Sprintf("spec.checkouts[%d].repository", i)); err != nil {
				return err
			}
		} else if err := ValidName(c.GetRepository()); err != nil {
			return invalid("spec.checkouts[%d].repository: %v", i, err)
		}
	}
	if err := validAddons("spec.addons", spec.GetAddons()); err != nil {
		return err
	}
	for i, c := range spec.GetRequireCommands() {
		if !commandName.MatchString(c) {
			return invalid("spec.require_commands[%d]: %q is no command name", i, c)
		}
		if slices.Contains(spec.GetRequireCommands()[:i], c) {
			return invalid("spec.require_commands: %q is given twice", c)
		}
	}
	var names []string
	for i, ref := range spec.GetPrivilegedSecrets() {
		at := fmt.Sprintf("spec.privileged_secrets[%d]", i)
		if !envName.MatchString(ref.GetAs()) {
			return invalid("%s.as must be an environment variable name", at)
		}
		if slices.Contains(names, ref.GetAs()) {
			return invalid("%s.as: %q is given twice", at, ref.GetAs())
		}
		names = append(names, ref.GetAs())
		if old == nil {
			if err := s.requireSecretKey(ctx, project, ref.GetSecret(), ref.GetKey(), at); err != nil {
				return err
			}
		}
	}
	var paths []string
	for i, f := range spec.GetSecretFiles() {
		at := fmt.Sprintf("spec.secret_files[%d]", i)
		if !path.IsAbs(f.GetPath()) || path.Clean(f.GetPath()) != f.GetPath() || f.GetPath() == "/" {
			return invalid("%s.path must be a clean absolute path of a file", at)
		}
		if slices.Contains(paths, f.GetPath()) {
			return invalid("%s.path: %q is given twice", at, f.GetPath())
		}
		paths = append(paths, f.GetPath())
		if f.GetMode() > 0o7777 {
			return invalid("%s.mode: %o is no file mode", at, f.GetMode())
		}
		if old == nil {
			if err := s.requireSecretKey(ctx, project, f.GetSecret(), f.GetKey(), at); err != nil {
				return err
			}
		}
	}
	if err := validTailnet(spec.GetTailnet()); err != nil {
		return err
	}
	if old == nil && spec.GetGpu() != nil {
		t, _, err := s.placedTarget(ctx, project, spec.GetWorkstream())
		if err != nil {
			return err
		}
		why, err := s.gpuRefusal(ctx, t)
		if err != nil {
			return err
		}
		if why != "" {
			return failedPrecondition("spec.gpu: %s", why)
		}
	}
	return validResources("spec.resources", spec.GetResources())
}

// validAddons checks the add-ons asked for at at: tower's, each once.
func validAddons(at string, addons []string) error {
	for i, a := range addons {
		if !slices.Contains(devcontainer.Addons(), a) {
			return invalid("%s: tower has no add-on %q; it has %s", at, a, strings.Join(devcontainer.Addons(), ", "))
		}
		if slices.Contains(addons[:i], a) {
			return invalid("%s: %q is asked for twice", at, a)
		}
	}
	return nil
}

// commandName is what BoxSpec.require_commands may name: a command looked
// up on the PATH, never a path or anything a shell reads.
var commandName = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.+-]*$`)

// validateWarmImage checks a warm image: one image or build, and add-on
// sets of tower's add-ons, none twice.
func validateWarmImage(_ context.Context, _ *Server, _ authz.Caller, _, obj proto.Message) error {
	spec := obj.(*envv1alpha1.WarmImage).GetSpec()
	switch {
	case spec.GetImage() == "" && spec.GetImageBuild() == nil:
		return invalid("spec.image or spec.image_build is required")
	case spec.GetImage() != "" && spec.GetImageBuild() != nil:
		return invalid("spec.image and spec.image_build are exclusive")
	case spec.GetImageBuild() != nil:
		if err := validImageBuild(spec.GetImageBuild()); err != nil {
			return err
		}
	}
	var seen []string
	for i, set := range spec.GetAddonSets() {
		if err := validAddons(fmt.Sprintf("spec.addon_sets[%d].addons", i), set.GetAddons()); err != nil {
			return err
		}
		k := addonSetKey(set.GetAddons())
		if slices.Contains(seen, k) {
			return invalid("spec.addon_sets[%d]: the set [%s] is listed twice", i, k)
		}
		seen = append(seen, k)
	}
	return nil
}

// validTailnet checks a box's or machine's tailnet: a Secret named, which
// need not be there yet (its TailnetJoined says NoKey until it is), and a
// hostname that is a DNS label.
func validTailnet(t *envv1alpha1.Tailnet) error {
	if t == nil {
		return nil
	}
	if t.GetAuthSecret() == "" {
		return invalid("spec.tailnet.auth_secret is required")
	}
	if err := ValidName(t.GetAuthSecret()); err != nil {
		return invalid("spec.tailnet.auth_secret: %v", err)
	}
	if err := ValidName(t.GetHostname()); err != nil {
		return invalid("spec.tailnet.hostname: %v", err)
	}
	return nil
}

// MaxImageBuild bounds an ImageBuild's Dockerfile and files, in all.
const MaxImageBuild = 16 << 20

// validImageBuild checks a box's own image build: a Dockerfile, and files
// at clean relative paths of its context, under MaxImageBuild in all.
func validImageBuild(b *envv1alpha1.ImageBuild) error {
	if strings.TrimSpace(b.GetDockerfile()) == "" {
		return invalid("spec.image_build.dockerfile is required")
	}
	size := len(b.GetDockerfile())
	for name, data := range b.GetFiles() {
		if name == "" || path.IsAbs(name) || path.Clean(name) != name || name == "." || name == ".." || strings.HasPrefix(name, "../") {
			return invalid("spec.image_build.files: %q is not a clean relative path", name)
		}
		if name == "Dockerfile" {
			return invalid("spec.image_build.files: the Dockerfile is spec.image_build.dockerfile")
		}
		size += len(name) + len(data)
	}
	if size > MaxImageBuild {
		return invalid("spec.image_build holds %d bytes, over the %d an image build may", size, MaxImageBuild)
	}
	return nil
}

// requireSecretKey checks, at at, that a Secret of the name is in the
// project and holds key. Only its keys are read, never its values.
func (s *Server) requireSecretKey(ctx context.Context, project, name, key, at string) error {
	if key == "" {
		return invalid("%s.key is required", at)
	}
	if err := s.requireInProject(ctx, registry.Secret, project, name, at+".secret"); err != nil {
		return err
	}
	sec, ok, err := getTyped[*secretsv1alpha1.Secret](ctx, s, registry.Secret, resource.Key{Project: project, Name: name})
	if err != nil {
		return err
	}
	if !ok || !slices.Contains(sec.GetStatus().GetKeys(), key) {
		return failedPrecondition("%s.key: secret %q holds no key %q", at, name, key)
	}
	return nil
}

var envName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// boxAlias is a box's name on its workstream's network: its net_alias,
// else its own name.
func boxAlias(b *envv1alpha1.Box) string {
	return cmp.Or(b.GetSpec().GetNetAlias(), b.GetMetadata().GetName())
}

// machineAlias is a machine's name on its workstream's network: its
// blueprint's net_alias, else its own name, as a box's is. A
// machine has an identity of its own: two of one blueprint are two names.
func machineAlias(m *envv1alpha1.Machine) string {
	if a := m.GetSpec().GetBlueprint().GetNetAlias(); a != "" {
		return a
	}
	return m.GetMetadata().GetName()
}

// workstreamAliases keys the creates of a box or machine by its
// workstream, whose aliases refuseAliasInUse checks against one another.
func workstreamAliases(obj proto.Message) string {
	ws := ""
	switch o := obj.(type) {
	case *envv1alpha1.Box:
		ws = o.GetSpec().GetWorkstream()
	case *envv1alpha1.Machine:
		ws = o.GetSpec().GetWorkstream()
	}
	return "aliases/" + object.Meta(obj).GetProject() + "/" + ws
}

// refuseAliasInUse refuses a box or machine (kind, name) whose alias on its
// workstream's network another box or machine of the workstream already
// answers to: one alias is one environment's, on every provider. One being
// deleted no longer counts, nor does one on another target than the
// workstream's now, whose network is another.
func (s *Server) refuseAliasInUse(ctx context.Context, project, workstream, alias, kind, name string) error {
	pl, _, err := getTyped[*targetsv1alpha1.Placement](ctx, s, registry.Placement, resource.Key{Name: project})
	if err != nil {
		return err
	}
	// One with no target yet goes where a new one does.
	target := workstreamTarget(pl.GetSpec(), workstream)
	// Without a placement no target is the workstream's: every one counts,
	// as the placement may come back and name any.
	elsewhere := func(on string) bool { return on != "" && target != "" && on != target }
	boxes, err := listTyped[*envv1alpha1.Box](ctx, s, registry.Box, project)
	if err != nil {
		return err
	}
	for _, b := range boxes {
		if b.GetSpec().GetWorkstream() != workstream || b.GetMetadata().GetDeleteTime() != nil || (kind == "box" && b.GetMetadata().GetName() == name) {
			continue
		}
		if elsewhere(b.GetStatus().GetTarget()) {
			continue
		}
		if boxAlias(b) == alias {
			return failedPrecondition("alias %q is box %s's name in workstream %s; give the %s another name", alias, b.GetMetadata().GetName(), workstream, kind)
		}
		// A box's boost answers to boostAlias, and a new box's would.
		if boostAlias(boxAlias(b)) == alias || (kind == "box" && boostAlias(alias) == boxAlias(b)) {
			return failedPrecondition("alias %q is taken by box %s's boost in workstream %s, or would take its name; give the %s another name",
				alias, b.GetMetadata().GetName(), workstream, kind)
		}
	}
	machines, err := listTyped[*envv1alpha1.Machine](ctx, s, registry.Machine, project)
	if err != nil {
		return err
	}
	for _, m := range machines {
		if m.GetSpec().GetWorkstream() != workstream || m.GetMetadata().GetDeleteTime() != nil || (kind == "machine" && m.GetMetadata().GetName() == name) {
			continue
		}
		if elsewhere(m.GetStatus().GetTarget()) {
			continue
		}
		// The alias it has, as its instance was made: a machine made
		// before machines were named by their own names keeps its
		// blueprint's.
		has := m.GetStatus().GetAlias()
		if has == "" {
			has = machineAlias(m)
		}
		if has == alias {
			return failedPrecondition("alias %q is machine %s's in workstream %s; give the %s another name", alias, m.GetMetadata().GetName(), workstream, kind)
		}
	}
	return nil
}

func validateMachine(ctx context.Context, s *Server, _ authz.Caller, old, obj proto.Message) error {
	m := obj.(*envv1alpha1.Machine)
	spec, project := m.GetSpec(), m.GetMetadata().GetProject()
	if err := ValidName(spec.GetWorkstream()); err != nil {
		return invalid("spec.workstream: %v", err)
	}
	bp := spec.GetBlueprint()
	switch {
	case bp.GetName() == "":
		return invalid("spec.blueprint.name is required")
	case bp.GetContent() == "" && bp.GetSource() == nil:
		return invalid("spec.blueprint.content is required, unless spec.blueprint.source names the playbook")
	case bp.GetBaseImage() == "":
		return invalid("spec.blueprint.base_image is required")
	}
	if err := s.validateBlueprintRepository(ctx, project, spec, old == nil); err != nil {
		return err
	}
	if a := bp.GetNetAlias(); a != "" {
		if err := ValidName(a); err != nil {
			return invalid("spec.blueprint.net_alias: %v", err)
		}
	}
	if old == nil {
		if err := s.refuseAliasInUse(ctx, project, spec.GetWorkstream(), machineAlias(m), "machine", m.GetMetadata().GetName()); err != nil {
			return err
		}
		// A base image the workstream's target does not offer, or, with
		// none yet, one tower does not declare; a target placed later
		// refuses it as it is placed.
		t, _, err := s.placedTarget(ctx, project, spec.GetWorkstream())
		if err != nil {
			return err
		}
		if why := s.baseImageRefusal(t, bp.GetBaseImage()); why != "" {
			return failedPrecondition("spec.blueprint.base_image: %s", why)
		}
	}
	for _, port := range bp.GetExposePorts() {
		if port < 1 || port > 65535 {
			return invalid("spec.blueprint.expose_ports: %d is not a port", port)
		}
	}
	if ra := bp.GetRunAs(); ra != nil {
		switch u := ra.GetUser(); {
		case u == "root":
			return invalid("spec.blueprint.run_as.user: root is what a blueprint without run_as runs as; leave run_as unset")
		case !posixUser.MatchString(u):
			return invalid("spec.blueprint.run_as.user: %q is not a POSIX user name (lower case letters, digits, '_' and '-', starting with a letter or '_', at most 32)", u)
		}
	}
	if rc := bp.GetReadyCheck(); rc != nil {
		if strings.TrimSpace(rc.GetCommand()) == "" {
			return invalid("spec.blueprint.ready_check.command is required")
		}
		if t := rc.GetTimeout(); t != nil && (!t.IsValid() || t.AsDuration() <= 0) {
			return invalid("spec.blueprint.ready_check.timeout must be positive")
		}
	}
	var names []string
	for i, ref := range spec.GetSecrets() {
		at := fmt.Sprintf("spec.secrets[%d]", i)
		if ref.GetKey() == "" {
			return invalid("%s.key is required", at)
		}
		if !envName.MatchString(ref.GetAs()) {
			return invalid("%s.as must be an environment variable name", at)
		}
		if slices.Contains(names, ref.GetAs()) {
			return invalid("%s.as: %q is given twice", at, ref.GetAs())
		}
		names = append(names, ref.GetAs())
		if old == nil {
			if err := s.requireInProject(ctx, registry.Secret, project, ref.GetSecret(), at+".secret"); err != nil {
				return err
			}
		}
	}
	if err := validTailnet(spec.GetTailnet()); err != nil {
		return err
	}
	return validResources("spec.resources", spec.GetResources())
}

func validateGolden(_ context.Context, _ *Server, _ authz.Caller, _, obj proto.Message) error {
	spec := obj.(*envv1alpha1.Golden).GetSpec()
	if spec.GetTarget() == "" || spec.GetInputHash() == "" || spec.GetInputs() == nil {
		return invalid("a golden needs spec.target, spec.input_hash and its inputs")
	}
	return nil
}

func validateInstance(_ context.Context, _ *Server, _ authz.Caller, _, obj proto.Message) error {
	spec := obj.(*envv1alpha1.Instance).GetSpec()
	if spec.GetTarget() == "" || spec.GetKind() == envv1alpha1.InstanceKind_INSTANCE_KIND_UNSPECIFIED {
		return invalid("an instance needs spec.target and spec.kind")
	}
	if len(spec.GetEnv()) > 0 && spec.GetKind() != envv1alpha1.InstanceKind_INSTANCE_KIND_CONTAINER {
		return invalid("spec.env is a container's")
	}
	if spec.GetGpu() != nil && spec.GetKind() != envv1alpha1.InstanceKind_INSTANCE_KIND_CONTAINER {
		return invalid("spec.gpu is a container's")
	}
	for k, v := range spec.GetEnv() {
		if !envName.MatchString(k) || strings.ContainsRune(v, 0) {
			return invalid("spec.env: %q is no variable's name, or its value holds a NUL", k)
		}
	}
	if g := spec.GetDiskGrowth(); g != nil {
		if spec.GetKind() != envv1alpha1.InstanceKind_INSTANCE_KIND_CONTAINER {
			return invalid("spec.disk_growth is a container's")
		}
		for field, q := range map[string]string{"workspace_max": g.GetWorkspaceMax(), "root": g.GetRoot(), "root_max": g.GetRootMax()} {
			if _, err := quantity.Bytes(q); err != nil {
				return invalid("spec.disk_growth.%s: %v", field, err)
			}
		}
	}
	if g := spec.GetMemoryReserved(); g != "" {
		b, err := quantity.Bytes(g)
		if err != nil {
			return invalid("spec.memory_reserved: %v", err)
		}
		if m, err := quantity.Bytes(spec.GetResources().GetMemory()); err != nil || b >= m {
			return invalid("spec.memory_reserved %s must be below spec.resources.memory %q", g, spec.GetResources().GetMemory())
		}
	}
	return validResources("spec.resources", spec.GetResources())
}
