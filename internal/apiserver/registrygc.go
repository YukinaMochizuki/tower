package apiserver

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"github.com/opencontainers/go-digest"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/quantity"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/resource"
	"github.com/YukinaMochizuki/tower/internal/controller"
	"github.com/YukinaMochizuki/tower/internal/dockerfile"
	"github.com/YukinaMochizuki/tower/internal/imageregistry"
	"github.com/YukinaMochizuki/tower/internal/store"
)

// RegistryGCMode says what tower does about the images of its registry it
// has no use for (docs/decisions/images.md).
type RegistryGCMode string

const (
	// RegistryGCOff leaves the registry alone.
	RegistryGCOff RegistryGCMode = ""
	// RegistryGCReport logs what RegistryGCDelete would delete.
	RegistryGCReport RegistryGCMode = "report"
	// RegistryGCDelete deletes it.
	RegistryGCDelete RegistryGCMode = "delete"
)

const (
	// DefaultRegistryBudget is how much the registry may hold before the
	// box images used longest ago go.
	DefaultRegistryBudget = "100Gi"
	// DefaultRegistryBudgetLow is what it is brought down to then.
	DefaultRegistryBudgetLow = "75Gi"
	// RegistryUnnamedKeptFor is how long an image nothing names is kept: one
	// just pushed is named only once its build has ended.
	RegistryUnnamedKeptFor = 7 * 24 * time.Hour
	// RegistryLookGap is how long tower may go without a look before the
	// days start over: what named an image meanwhile is not known.
	RegistryLookGap = 24 * time.Hour
	// RegistryGCEvery is how often the registry is looked at.
	RegistryGCEvery = time.Hour
	// registryGCSoon is when it is looked at again with images left that
	// wait on a golden going or a build ending.
	registryGCSoon = time.Minute
	// registryGCRetry is when it is looked at again after a failure.
	registryGCRetry = 5 * time.Minute
)

// registryGCKey is the one key of the registry's controller, and its job's
// name.
const registryGCKey = "registry-gc"

// The reasons an image is deleted for, as its log line says.
const (
	registryUnnamed = "nothing names it"
	registryEvicted = "over budget"
)

// RegistryGC configures the pruning of Config.Registry.
type RegistryGC struct {
	Mode RegistryGCMode
	// Secret is the reserved project's Secret with the login that may read
	// and delete, in its keys username and password.
	Secret string
	// Budget and BudgetLow are bytes; a Budget of zero is tower's defaults.
	Budget, BudgetLow uint64
}

// RegistryBudgetOf reads a registry budget and its low mark, tower's
// defaults for those empty; a budget set alone brings its low mark to
// three quarters of it.
func RegistryBudgetOf(high, low string) (uint64, uint64, error) {
	h, l := mustBytes(DefaultRegistryBudget), mustBytes(DefaultRegistryBudgetLow)
	var err error
	if high != "" {
		if h, err = quantity.Bytes(high); err != nil {
			return 0, 0, err
		}
		l = h / 4 * 3
	}
	if low != "" {
		if l, err = quantity.Bytes(low); err != nil {
			return 0, 0, err
		}
	}
	if h == 0 || l > h {
		return 0, 0, fmt.Errorf("a budget of %s with a low mark of %s: the budget must be over zero, and its low mark at most the budget", quantity.FormatDisk(h), quantity.FormatDisk(l))
	}
	return h, l, nil
}

// imageRepository is the registry's repository of a project's box images.
func imageRepository(project string) string { return project + "/" + imageRepositoryName }

const imageRepositoryName = "box"

// imageRepositoryProject is the project whose box images the repository
// holds; ok is false for any other repository.
func imageRepositoryProject(repository string) (project string, ok bool) {
	project, name, _ := strings.Cut(repository, "/")
	return project, project != "" && name == imageRepositoryName
}

// registryGC is what tower keeps in memory between looks at the registry.
type registryGC struct {
	mu   sync.Mutex
	next time.Time
	// tags and manifests are what the last look read: the tags of builds,
	// which never move, by repository:tag, and manifests by digest.
	tags      map[string]digest.Digest
	manifests map[digest.Digest]imageregistry.Manifest
	// reported are the images RegistryGCReport has said would go.
	reported map[digest.Digest]bool
	// lost are the goldens whose image the last look did not find, by uid.
	lost  map[string]lostImage
	short bool
}

func (r *registryGC) due(now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return !now.Before(r.next)
}

func (r *registryGC) at(t time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.next = t
}

// registryImage is an image the registry holds.
type registryImage struct {
	digest digest.Digest
	// tags are its tags by repository.
	tags map[string][]string
	// blobs is the size of everything it keeps in the registry, its
	// manifest included.
	blobs map[digest.Digest]uint64
	// box says every repository it is in holds box images, which tower
	// may delete from.
	box bool
}

func (im *registryImage) size() uint64 {
	var n uint64
	for _, b := range im.blobs {
		n += b
	}
	return n
}

// unnamedImages is the registryUnnamedKind record: what the last look that
// read everything found.
type unnamedImages struct {
	Looked time.Time                      `json:"looked"`
	Images map[digest.Digest]unnamedImage `json:"images"`
}

// unnamedImage is a box image nothing names.
type unnamedImage struct {
	// Since is when tower first saw it unnamed.
	Since time.Time `json:"since"`
	// Evicted says tower let it go for the budget, so it goes at once.
	Evicted bool `json:"evicted,omitempty"`
}

var registryUnnamedKey = store.Key{Kind: registryUnnamedKind, Name: "registry"}

// reconcileRegistry looks at the registry every RegistryGCEvery, as a job.
func (s *Server) reconcileRegistry(_ context.Context, key controller.Key) error {
	err, running := s.jobs.lastError(registryGCKey)
	if running {
		return nil
	}
	if err != nil {
		s.jobs.forget(registryGCKey)
		s.registryGC.at(s.clock.Now().Add(registryGCRetry))
		return fmt.Errorf("pruning the registry: %w", err)
	}
	if !s.registryGC.due(s.clock.Now()) {
		return nil
	}
	s.jobs.start(s.runCtx, registryGCKey, s.registryCtrl, key, func(ctx context.Context) error {
		began := s.clock.Now()
		waiting, err := s.pruneRegistry(ctx)
		if err != nil {
			return err
		}
		next := RegistryGCEvery
		if waiting {
			next = registryGCSoon
		}
		s.registryGC.at(began.Add(next))
		return nil
	})
	return nil
}

// pruneRegistry deletes the box images nothing has named for
// RegistryUnnamedKeptFor, and, over the budget, the goldens of box images
// used longest ago that nothing references, whose images go once they have.
// It also lets go the goldens whose image the registry lost (healGoldens).
// Any error ends it there. waiting says images are left that wait on a
// golden going or a build ending.
func (s *Server) pruneRegistry(ctx context.Context) (waiting bool, err error) {
	c, err := s.registryClient(ctx)
	if err != nil {
		return false, err
	}
	// What the targets pushed before the registry, so an image pushed in
	// between is not taken for lost.
	pushed, err := s.imagesPushed(ctx)
	if err != nil {
		return false, err
	}
	// The registry before what names its images, so one pushed and named in
	// between is not taken for unnamed.
	images, err := s.registryImages(ctx, c)
	if err != nil {
		return false, err
	}
	names, err := s.registryNames(ctx)
	if err != nil {
		return false, err
	}
	var last unnamedImages
	if _, err := s.getRecord(ctx, registryUnnamedKey, &last); err != nil {
		return false, err
	}
	now := s.clock.Now()
	unnamed := last.Images
	if now.Sub(last.Looked) > RegistryLookGap {
		unnamed = nil
	}
	budget := s.cfg.RegistryGC
	if budget.Budget == 0 {
		budget.Budget, budget.BudgetLow = mustBytes(DefaultRegistryBudget), mustBytes(DefaultRegistryBudgetLow)
	}
	plan := planRegistry(images, names, unnamed, now, budget.Budget, budget.BudgetLow)
	s.log.Info("looked at the registry", "mode", string(budget.Mode), "images", len(images), "usage", quantity.FormatDisk(plan.usage),
		"budget", quantity.FormatDisk(budget.Budget), "budget_low", quantity.FormatDisk(budget.BudgetLow),
		"unnamed", len(plan.unnamed), "to_delete", len(plan.gone), "goldens_to_evict", len(plan.evict),
		"held_by_builds_in", strings.Join(slices.Sorted(maps.Keys(names.building)), ","))
	if plan.short != s.registryGC.short {
		s.registryGC.short = plan.short
		if plan.short {
			s.log.Warn("the box images nothing uses hold less than the registry's budget needs freed",
				"left", quantity.FormatDisk(plan.left), "budget_low", quantity.FormatDisk(budget.BudgetLow))
		}
	}
	if err := s.healGoldens(ctx, c, images, names, pushed); err != nil {
		return false, err
	}
	if budget.Mode != RegistryGCDelete {
		s.reportRegistry(plan)
		// What would be evicted is not, and is not recorded so.
		for _, e := range plan.evict {
			delete(plan.unnamed, e.image.digest)
		}
		return false, s.putRecord(ctx, registryUnnamedKey, unnamedImages{Looked: now, Images: plan.unnamed})
	}
	// Before any golden goes: a tower stopped in between knows its image
	// goes at once.
	if err := s.putRecord(ctx, registryUnnamedKey, unnamedImages{Looked: now, Images: plan.unnamed}); err != nil {
		return false, err
	}
	waiting = plan.waiting
	for _, im := range plan.gone {
		deleted, err := s.deleteRegistryImage(ctx, c, im, plan.unnamed[im.digest])
		if err != nil {
			return false, err
		}
		waiting = waiting || !deleted
	}
	for _, e := range plan.evict {
		if err := s.evictBoxImage(ctx, e.image); err != nil {
			return false, err
		}
		waiting = true
	}
	return waiting, nil
}

// reportRegistry logs what a plan would delete, each image once.
func (s *Server) reportRegistry(plan registryPlan) {
	said := s.registryGC.reported
	s.registryGC.reported = map[digest.Digest]bool{}
	say := func(im *registryImage, reason string, args ...any) {
		s.registryGC.reported[im.digest] = true
		if !said[im.digest] {
			s.log.Info("would delete an image", append([]any{"repositories", im.repositories(), "digest", im.digest.String(),
				"size", quantity.FormatDisk(im.size()), "reason", reason}, args...)...)
		}
	}
	for _, im := range plan.gone {
		say(im, reasonOf(plan.unnamed[im.digest]), "unnamed_since", plan.unnamed[im.digest].Since.UTC().Format(time.RFC3339))
	}
	for _, e := range plan.evict {
		say(e.image, registryEvicted, "last_used", e.lastUse.UTC().Format(time.RFC3339), "goldens", len(e.goldens))
	}
}

func reasonOf(u unnamedImage) string {
	if u.Evicted {
		return registryEvicted
	}
	return registryUnnamed
}

func (im *registryImage) repositories() string {
	return strings.Join(slices.Sorted(maps.Keys(im.tags)), ",")
}

// registryClient is a client of the registry with the login of
// RegistryGC.Secret as it is now.
func (s *Server) registryClient(ctx context.Context) (*imageregistry.Client, error) {
	name := s.cfg.RegistryGC.Secret
	data, err := s.OpenSecret(s.system(ctx), resource.Key{Project: systemProject, Name: name})
	if err != nil {
		return nil, fmt.Errorf("the registry's login: %w", err)
	}
	username, password := string(data["username"]), string(data["password"])
	if username == "" || password == "" {
		return nil, fmt.Errorf("the registry's login: secret %q holds no \"username\" and \"password\"", name)
	}
	return imageregistry.New(s.cfg.Registry, username, password, s.cfg.RegistryPlainHTTP), nil
}

// buildTag reports whether the tag is one a build is pushed with, by its
// digest from hostd or its own from a hangar target's builder
// (internal/hostd/driver/images), which never moves to another image.
func buildTag(tag string) bool {
	return strings.HasPrefix(tag, "sha256-") || strings.HasPrefix(tag, "build-")
}

// registryImages reads every tagged image of the registry, by digest. An
// untagged one is the registry's own to collect.
func (s *Server) registryImages(ctx context.Context, c *imageregistry.Client) (map[digest.Digest]*registryImage, error) {
	r := &s.registryGC
	tags, manifests := map[string]digest.Digest{}, map[digest.Digest]imageregistry.Manifest{}
	read := func(repository, reference string) (imageregistry.Manifest, error) {
		m, ok := r.manifests[digest.Digest(reference)]
		if !ok {
			var err error
			if m, err = c.Manifest(ctx, repository, reference); err != nil {
				return m, err
			}
		}
		manifests[m.Digest] = m
		return m, nil
	}
	repositories, err := c.Repositories(ctx)
	if err != nil {
		return nil, err
	}
	images := map[digest.Digest]*registryImage{}
	for _, repository := range repositories {
		_, box := imageRepositoryProject(repository)
		list, err := c.Tags(ctx, repository)
		if err != nil {
			return nil, err
		}
		for _, tag := range list {
			reference := tag
			if d, ok := r.tags[repository+":"+tag]; ok {
				reference = d.String()
			}
			m, err := read(repository, reference)
			if errors.Is(err, imageregistry.ErrNotFound) {
				continue // deleted since it was listed
			}
			if err != nil {
				return nil, err
			}
			if box && buildTag(tag) {
				tags[repository+":"+tag] = m.Digest
			}
			im := images[m.Digest]
			if im == nil {
				im = &registryImage{digest: m.Digest, tags: map[string][]string{}, blobs: map[digest.Digest]uint64{}, box: true}
				if err := im.add(m, func(d digest.Digest) (imageregistry.Manifest, error) { return read(repository, d.String()) }); err != nil {
					return nil, err
				}
				images[m.Digest] = im
			}
			im.box = im.box && box
			im.tags[repository] = append(im.tags[repository], tag)
		}
	}
	r.tags, r.manifests = tags, manifests
	return images, nil
}

// add adds what the manifest keeps in the registry to the image, an
// index's manifests, read by read, among it.
func (im *registryImage) add(m imageregistry.Manifest, read func(digest.Digest) (imageregistry.Manifest, error)) error {
	if _, ok := im.blobs[m.Digest]; ok {
		return nil
	}
	im.blobs[m.Digest] = m.Size
	for _, b := range m.Blobs {
		im.blobs[b.Digest] = uint64(max(b.Size, 0))
	}
	for _, child := range m.Manifests {
		cm, err := read(child.Digest)
		if errors.Is(err, imageregistry.ErrNotFound) {
			continue // a platform the registry was never given
		}
		if err != nil {
			return err
		}
		if err := im.add(cm, read); err != nil {
			return err
		}
	}
	return nil
}

// registryNames are what names the registry's images. A registry goes by
// several names (HangarTarget.registry_host), so an image is known by its
// digest, or its repository and tag, whatever the host.
type registryNames struct {
	// goldens are the box images' goldens, being deleted or not, by their
	// image's digest.
	goldens map[digest.Digest][]*envv1alpha1.Golden
	// others are the digests, and repository:tag, everything else names.
	others map[string]bool
	// building are the projects a box image is being built for: builds are
	// reproducible, so one may be pushing any image of its project's again.
	building map[string]bool
	// inUse are the goldens, by project and name, of the boxes whose
	// instance ran.
	inUse map[string]bool
	// referenced are the goldens, by project and name, something was made
	// of or the warm controller holds.
	referenced map[string]bool
}

func goldenID(g *envv1alpha1.Golden) string {
	return g.GetMetadata().GetProject() + "/" + g.GetMetadata().GetName()
}

// imageName splits an image reference into its repository without the
// registry's host, its tag and its digest, each empty if it names none; one
// with neither tag nor digest names the tag latest.
func imageName(ref string) (repository, tag string, d digest.Digest) {
	name, dgst, _ := strings.Cut(ref, "@")
	if v, err := digest.Parse(dgst); err == nil {
		d = v
	}
	if _, rest, ok := strings.Cut(name, "/"); ok {
		name = rest
	}
	if i := strings.LastIndex(name, ":"); i > strings.LastIndex(name, "/") {
		name, tag = name[:i], name[i+1:]
	} else if d == "" && name != "" {
		tag = "latest"
	}
	return name, tag, d
}

func (s *Server) registryNames(ctx context.Context) (registryNames, error) {
	n := registryNames{goldens: map[digest.Digest][]*envv1alpha1.Golden{}, others: map[string]bool{}, building: map[string]bool{}, inUse: map[string]bool{}, referenced: map[string]bool{}}
	name := func(ref string) {
		repository, tag, d := imageName(ref)
		if d != "" {
			n.others[d.String()] = true
		}
		if tag != "" {
			n.others[repository+":"+tag] = true
		}
	}
	build := func(b *envv1alpha1.ImageBuild) {
		for _, w := range dockerfile.Words(b.GetDockerfile()) {
			name(w)
		}
	}
	name(s.cfg.SystemImage)
	name(s.cfg.DefaultBoxImage)
	// The goldens before what references them: a golden is deleted at the
	// version read here, which what is made of it since has changed
	// (goldenUsed).
	goldens, err := listTyped[*envv1alpha1.Golden](ctx, s, registry.Golden, "")
	if err != nil {
		return n, err
	}
	refs := map[string]goldenRefs{}
	for _, g := range goldens {
		if _, ok := g.GetSpec().GetInputs().(*envv1alpha1.GoldenSpec_BoxImage); !ok {
			continue
		}
		project := g.GetMetadata().GetProject()
		if p := goldenPhase(g); p == envv1alpha1.GoldenPhase_GOLDEN_PHASE_BUILDING || p == envv1alpha1.GoldenPhase_GOLDEN_PHASE_UNSPECIFIED {
			n.building[project] = true
		}
		_, _, d := imageName(g.GetStatus().GetArtifact())
		if d == "" {
			continue
		}
		n.goldens[d] = append(n.goldens[d], g)
		r, ok := refs[project]
		if !ok {
			if r, err = s.goldenRefsIn(ctx, project); err != nil {
				return n, err
			}
			refs[project] = r
		}
		if heldWarm(g) || r.has(g) {
			n.referenced[goldenID(g)] = true
		}
	}
	instances, err := listTyped[*envv1alpha1.Instance](ctx, s, registry.Instance, "")
	if err != nil {
		return n, err
	}
	ran := map[string]bool{}
	for _, in := range instances {
		name(in.GetSpec().GetImage())
		// One that holds a box's work ran, though it is stopped or waits to
		// start.
		if in.GetStatus().GetPhase() == envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING || in.GetMetadata().GetAnnotations()[materializedAnnotation] == "true" {
			ran[in.GetMetadata().GetProject()+"/"+in.GetMetadata().GetName()] = true
		}
	}
	boxes, err := listTyped[*envv1alpha1.Box](ctx, s, registry.Box, "")
	if err != nil {
		return n, err
	}
	for _, b := range boxes {
		name(b.GetSpec().GetImage())
		name(b.GetSpec().GetFallbackImage())
		if project := b.GetMetadata().GetProject(); ran[project+"/"+childName("box", b.GetMetadata().GetName())] {
			n.inUse[project+"/"+b.GetStatus().GetImageGolden()] = true
		}
		build(b.GetSpec().GetImageBuild())
	}
	warm, err := listTyped[*envv1alpha1.WarmImage](ctx, s, registry.WarmImage, "")
	if err != nil {
		return n, err
	}
	for _, w := range warm {
		name(w.GetSpec().GetImage())
		build(w.GetSpec().GetImageBuild())
	}
	return n, nil
}

// byOther reports whether anything but a golden names the image.
func (n registryNames) byOther(im *registryImage) bool {
	if n.others[im.digest.String()] {
		return true
	}
	for repository, tags := range im.tags {
		for _, t := range tags {
			if n.others[repository+":"+t] {
				return true
			}
		}
	}
	return false
}

// evictable reports whether the image is a box image whose every golden
// may go, and when it was last made from.
func (n registryNames) evictable(im *registryImage) (lastUse time.Time, ok bool) {
	goldens := n.goldens[im.digest]
	if !im.box || len(goldens) == 0 || n.byOther(im) {
		return time.Time{}, false
	}
	for _, g := range goldens {
		if n.referenced[goldenID(g)] || goldenPhase(g) != envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY {
			return time.Time{}, false
		}
		if t := goldenLastUse(g); t.After(lastUse) {
			lastUse = t
		}
	}
	return lastUse, true
}

// leaving reports whether the image's goldens are all being deleted.
func (n registryNames) leaving(d digest.Digest) bool {
	return !slices.ContainsFunc(n.goldens[d], func(g *envv1alpha1.Golden) bool { return g.GetMetadata().GetDeleteTime() == nil })
}

// evictedImage is an image to let go with its goldens.
type evictedImage struct {
	image   *registryImage
	goldens []*envv1alpha1.Golden
	lastUse time.Time
}

// registryPlan is what one look at the registry decides.
type registryPlan struct {
	// usage is what the registry holds, a blob images share once, and left
	// what it holds once everything the plan lets go is gone, and over the
	// budget, every other unnamed image in its time.
	usage, left uint64
	// unnamed is the record to keep, by digest.
	unnamed map[digest.Digest]unnamedImage
	// gone are the images to delete now, evict those whose goldens go.
	gone  []*registryImage
	evict []evictedImage
	// waiting says an evicted image's goldens are not gone yet; short, that
	// too little is unused to reach the budget's low mark.
	waiting, short bool
}

// planRegistry decides what goes of images, by what names them, and since
// when tower has seen each unnamed.
func planRegistry(images map[digest.Digest]*registryImage, names registryNames, unnamed map[digest.Digest]unnamedImage, now time.Time, budget, low uint64) registryPlan {
	p := registryPlan{unnamed: map[digest.Digest]unnamedImage{}}
	// How many images left hold each blob.
	holders := map[digest.Digest]int{}
	for _, im := range images {
		for b, size := range im.blobs {
			if holders[b]++; holders[b] == 1 {
				p.usage += size
			}
		}
	}
	p.left = p.usage
	letGo := func(im *registryImage) {
		for b, size := range im.blobs {
			if holders[b]--; holders[b] == 0 {
				p.left -= size
			}
		}
	}
	var leaving []*registryImage
	var candidates []evictedImage
	for _, d := range slices.Sorted(maps.Keys(images)) {
		im := images[d]
		if !im.box {
			continue
		}
		was, seen := unnamed[d]
		switch named := names.byOther(im); {
		case !named && len(names.goldens[d]) == 0:
			if !seen {
				was = unnamedImage{Since: now}
			}
			p.unnamed[d] = was
			if was.Evicted || now.Sub(was.Since) >= RegistryUnnamedKeptFor {
				letGo(im)
				p.gone = append(p.gone, im)
			} else {
				leaving = append(leaving, im)
			}
		case !named && was.Evicted && names.leaving(d):
			letGo(im)
			p.unnamed[d], p.waiting = was, true
		default:
			if t, ok := names.evictable(im); ok {
				candidates = append(candidates, evictedImage{image: im, goldens: names.goldens[d], lastUse: t})
			}
		}
	}
	if p.left <= budget {
		return p
	}
	// An unnamed image goes in days, and may hold the layers of an evicted
	// one built FROM it: what it frees is not looked for among the goldens.
	for _, im := range leaving {
		letGo(im)
	}
	slices.SortStableFunc(candidates, func(a, b evictedImage) int { return a.lastUse.Compare(b.lastUse) })
	for _, e := range candidates {
		if p.left <= low {
			break
		}
		letGo(e.image)
		p.evict = append(p.evict, e)
		p.unnamed[e.image.digest] = unnamedImage{Since: now, Evicted: true}
	}
	p.short = p.left > low
	return p
}

// evictBoxImage deletes the goldens of an image, unless something is made
// of one by now.
func (s *Server) evictBoxImage(ctx context.Context, im *registryImage) error {
	names, err := s.registryNames(ctx)
	if err != nil {
		return err
	}
	lastUse, ok := names.evictable(im)
	if !ok {
		return nil
	}
	if hook := s.beforeImageEvict.Load(); hook != nil {
		(*hook)()
	}
	for _, g := range names.goldens[im.digest] {
		meta := g.GetMetadata()
		if meta.GetDeleteTime() != nil {
			continue
		}
		deleted, written, err := s.deleteGoldenRead(ctx, g)
		if err != nil {
			return err
		}
		if written {
			// In use again: its image, still named, stays.
			return nil
		}
		if !deleted {
			continue
		}
		s.log.Info("evicted a box image's golden", "project", meta.GetProject(), "name", meta.GetName(), "repositories", im.repositories(), "digest", im.digest.String(),
			"size", quantity.FormatDisk(im.size()), "last_used", lastUse.UTC().Format(time.RFC3339), "reason", registryEvicted)
	}
	return nil
}

// deleteGoldenRead deletes the golden unless it was written, as by a box
// made of it, since it was read. Neither deleted nor written, it was gone.
func (s *Server) deleteGoldenRead(ctx context.Context, g *envv1alpha1.Golden) (deleted, written bool, err error) {
	meta := g.GetMetadata()
	rv := meta.GetResourceVersion()
	_, err = s.backend(registry.Golden).Delete(s.system(ctx), resource.Key{Project: meta.GetProject(), Name: meta.GetName()}, &rv)
	switch {
	case isNotFound(err):
		return false, false, nil
	case connect.CodeOf(err) == connect.CodeAborted:
		return false, true, nil
	}
	return err == nil, false, err
}

// deleteRegistryImage deletes an image nothing names from each repository it
// is in, unless something names it by now, or a build of the repository's
// project may be pushing it again; deleted says whether it is in none left.
func (s *Server) deleteRegistryImage(ctx context.Context, c *imageregistry.Client, im *registryImage, u unnamedImage) (deleted bool, err error) {
	deleted = true
	for _, repository := range slices.Sorted(maps.Keys(im.tags)) {
		names, err := s.registryNames(ctx)
		if err != nil {
			return false, err
		}
		if names.byOther(im) || len(names.goldens[im.digest]) > 0 {
			return false, nil
		}
		if project, _ := imageRepositoryProject(repository); names.building[project] {
			deleted = false
			continue
		}
		if err := c.Delete(ctx, repository, im.digest); err != nil {
			return false, err
		}
		s.log.Info("deleted an image", "repository", repository, "digest", im.digest.String(), "size", quantity.FormatDisk(im.size()),
			"reason", reasonOf(u), "unnamed_since", u.Since.UTC().Format(time.RFC3339))
	}
	return deleted, nil
}
