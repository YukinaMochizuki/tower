package apiserver

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/quantity"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/resource"
	"github.com/YukinaMochizuki/tower/internal/controller"
	"github.com/YukinaMochizuki/tower/internal/devcontainer"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/store"
)

// warmCandidate is a repository of a project whose Placement declares the
// target, primary or secondary, with its warm goldens there.
type warmCandidate struct {
	project string
	repo    *envv1alpha1.Repository
	goldens []*envv1alpha1.Golden
}

func (c warmCandidate) name() string { return c.repo.GetMetadata().GetName() }

// used reports whether the repository was used within its window at all;
// one never used gets no warm golden.
func (c warmCandidate) used() bool {
	u := c.repo.GetStatus().GetUse()
	return u.GetBoxesOpened() > 0 || u.GetBoxSeconds() > 0
}

// dropped reports whether the warm controller let the golden go while
// something still referenced it.
func dropped(g *envv1alpha1.Golden) bool {
	return g.GetMetadata().GetAnnotations()[warmDroppedAnnotation] != ""
}

// heldSince is when the repository took its place in the budget: its
// oldest warm golden not dropped, zero if it holds none.
func (c warmCandidate) heldSince() time.Time {
	var since time.Time
	for _, g := range c.goldens {
		if dropped(g) {
			continue
		}
		if t := g.GetMetadata().GetCreateTime().AsTime(); since.IsZero() || t.Before(since) {
			since = t
		}
	}
	return since
}

// score is what the repository ranks by: the seconds its boxes ran in its
// window.
func (c warmCandidate) score() float64 {
	return float64(c.repo.GetStatus().GetUse().GetBoxSeconds())
}

// newestReady is the repository's newest ready warm golden not dropped,
// nil if none.
func (c warmCandidate) newestReady() *envv1alpha1.Golden {
	var best *envv1alpha1.Golden
	for _, g := range c.goldens {
		if goldenPhase(g) == envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY && !dropped(g) &&
			(best == nil || g.GetMetadata().GetCreateTime().AsTime().After(best.GetMetadata().GetCreateTime().AsTime())) {
			best = g
		}
	}
	return best
}

// warmSize is what the repository's warm golden holds: its newest ready
// one's, or the last one tower saw, kept as an internal record so a
// restart forgets it not, or DefaultWarmEstimate before any was built. The
// last size seen keeps one that fell out of the budget out, rather than
// taken back in on an estimate and dropped again once built.
func (s *Server) warmSize(ctx context.Context, c warmCandidate, target string) (uint64, error) {
	key := warmRecordKey(warmSizeKind, c, target)
	if g := c.newestReady(); g != nil {
		if b, err := quantity.Bytes(g.GetStatus().GetSize()); err == nil && b > 0 {
			return b, s.putRecord(ctx, key, warmSizeRecord{Bytes: b})
		}
	}
	var r warmSizeRecord
	if found, err := s.getRecord(ctx, key, &r); err != nil || found {
		return r.Bytes, err
	}
	return mustBytes(DefaultWarmEstimate), nil
}

// warmRecordKey is the key of a repository's warm record of kind on
// target: each target that holds the repository's warm golden settles and
// sizes it on its own, so one rebuilding does not start another's settle
// over.
func warmRecordKey(kind string, c warmCandidate, target string) store.Key {
	return store.Key{Kind: kind, Project: c.project, Name: target + "/" + c.name()}
}

// goldenSize is what a golden holds on its target, 0 if it does not say.
func goldenSize(g *envv1alpha1.Golden) uint64 {
	b, err := quantity.Bytes(g.GetStatus().GetSize())
	if err != nil {
		return 0
	}
	return b
}

// reconcileWarm keeps the target's warm goldens: the repositories of the
// projects placed on it, ranked by use, get one from the top down while
// their sizes fit the target's warm_budget; one that falls out loses its,
// one never used gets none, and one stale is rebuilt (keepWarm). A
// project that no longer declares the target loses its warm goldens. A
// repository that holds one keeps its place for WarmMinHold, and after
// that against a challenger whose score beats its own by less than
// WarmChallengeMargin. A golden let go while something references it is
// kept, and counted against the budget, until nothing does. The images
// the projects' WarmImages list are kept too (keepWarmImages), outside the
// budget: an image holds no disk on the target.
func (s *Server) reconcileWarm(ctx context.Context, key controller.Key) error {
	t, live, err := s.liveTarget(ctx, key.Name)
	if err != nil || !live {
		return err
	}
	set := settingsOf(t)
	candidates, err := s.warmCandidates(ctx, t)
	if err != nil {
		return err
	}
	rankWarm(candidates, s.clock.Now(), set.warmMinHold)
	sizes := make([]uint64, len(candidates))
	for i, c := range candidates {
		if sizes[i], err = s.warmSize(ctx, c, t.GetMetadata().GetName()); err != nil {
			return err
		}
	}
	// What was let go but is still referenced holds disk all the same, and
	// so will a golden of a repository that falls out while something
	// references it: the budget is shared out once that is counted, so no
	// repository is let in on room such a golden still holds.
	var dropping uint64
	for _, c := range candidates {
		for _, g := range c.goldens {
			if dropped(g) {
				dropping += goldenSize(g)
			}
		}
	}
	// Warm goldens of a project that no longer declares the target go: it
	// moved its primary target, or dropped this one as a secondary. Each
	// counts against the budget for this pass, deleted now or kept while
	// referenced; the next pass counts only what is left.
	strays, err := s.strayWarm(ctx, t)
	if err != nil {
		return err
	}
	if err := s.dropWarm(ctx, strays); err != nil {
		return err
	}
	for _, g := range strays {
		dropping += goldenSize(g)
	}
	kept := dropping
	var in []bool
	for range len(candidates) + 1 {
		in = s.shareWarmBudget(candidates, sizes, kept, set.warmBudget)
		more := dropping
		for i, c := range candidates {
			if in[i] {
				continue
			}
			n, err := s.referencedSize(ctx, c.goldens)
			if err != nil {
				return err
			}
			more += n
		}
		if more == kept {
			break
		}
		kept = more
	}
	records := map[string][]useRecord{}
	for _, c := range candidates {
		r, ok := records[c.project]
		if !ok {
			if r, err = s.useRecords(ctx, c.project); err != nil {
				return err
			}
			records[c.project] = r
		}
		s.prebuildAddonImages(ctx, t, set, c, r)
	}
	// Machine goldens are outside the warm budget; their blueprints'
	// freshness is kept on the same triggers.
	waiting := s.keepMachineGoldens(ctx, t, set)
	for i, c := range candidates {
		if in[i] {
			if err := s.keepWarm(ctx, t, set, c); err != nil && waiting == nil {
				waiting = err
			}
			continue
		}
		if err := s.dropWarm(ctx, c.goldens); err != nil {
			return err
		}
	}
	if err := s.keepWarmImages(ctx, t, set); err != nil && waiting == nil {
		waiting = err
	}
	return waiting
}

// shareWarmBudget says which of the ranked candidates hold a warm golden:
// from the top down while their sizes fit in what budget leaves past
// held. The ranking is kept: a smaller repository further down does not
// take a place before a bigger one above it.
func (s *Server) shareWarmBudget(candidates []warmCandidate, sizes []uint64, held, budget uint64) []bool {
	in := make([]bool, len(candidates))
	fits := true
	for i, c := range candidates {
		if fits && c.used() && held+sizes[i] <= budget {
			held += sizes[i]
			in[i] = true
			continue
		}
		if c.used() {
			fits = false
		}
	}
	return in
}

// referencedSize is what the ready warm goldens not yet dropped among
// goldens hold that something references: what letting them go keeps.
func (s *Server) referencedSize(ctx context.Context, goldens []*envv1alpha1.Golden) (uint64, error) {
	var n uint64
	for _, g := range goldens {
		if dropped(g) || goldenPhase(g) != envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY {
			continue
		}
		referenced, err := s.goldenReferenced(ctx, g)
		if err != nil {
			return 0, err
		}
		if referenced {
			n += goldenSize(g)
		}
	}
	return n, nil
}

// rankWarm orders the candidates for the budget. A holder within its
// minimum hold ranks first, the longest held first, so one let in on an
// estimate that proves too big is the one that goes again; after it, a
// holder's score is raised by the margin a challenger must beat.
func rankWarm(candidates []warmCandidate, now time.Time, minHold time.Duration) {
	protected := func(c warmCandidate) bool {
		since := c.heldSince()
		return !since.IsZero() && now.Sub(since) < minHold
	}
	rank := func(c warmCandidate) float64 {
		if !c.heldSince().IsZero() {
			return c.score() * (1 + WarmChallengeMargin)
		}
		return c.score()
	}
	slices.SortStableFunc(candidates, func(a, b warmCandidate) int {
		ua, ub := a.repo.GetStatus().GetUse(), b.repo.GetStatus().GetUse()
		pa, pb := protected(a), protected(b)
		older := 0
		if pa && pb {
			older = a.heldSince().Compare(b.heldSince())
		}
		return cmp.Or(
			compareBool(pb, pa),
			older,
			cmp.Compare(rank(b), rank(a)),
			cmp.Compare(ub.GetBoxesOpened(), ua.GetBoxesOpened()),
			ub.GetLastUseTime().AsTime().Compare(ua.GetLastUseTime().AsTime()),
			cmp.Compare(a.project+"/"+a.name(), b.project+"/"+b.name()),
		)
	})
}

// compareBool orders false before true.
func compareBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return 1
	}
	return -1
}

// strayWarm are the warm goldens on t of projects whose Placement does not
// declare t, or that have none.
func (s *Server) strayWarm(ctx context.Context, t *targetsv1alpha1.Target) ([]*envv1alpha1.Golden, error) {
	placements, err := listTyped[*targetsv1alpha1.Placement](ctx, s, registry.Placement, "")
	if err != nil {
		return nil, err
	}
	declaring := map[string]bool{}
	for _, pl := range placements {
		if pl.GetMetadata().GetDeleteTime() == nil && declares(pl.GetSpec(), t.GetMetadata().GetName()) {
			declaring[pl.GetMetadata().GetName()] = true
		}
	}
	goldens, err := listTyped[*envv1alpha1.Golden](ctx, s, registry.Golden, "")
	if err != nil {
		return nil, err
	}
	var out []*envv1alpha1.Golden
	for _, g := range goldens {
		if g.GetMetadata().GetLabels()[warmLabel] != "" && g.GetSpec().GetTarget() == t.GetMetadata().GetName() &&
			g.GetMetadata().GetDeleteTime() == nil && !declaring[g.GetMetadata().GetProject()] {
			out = append(out, g)
		}
	}
	return out, nil
}

func (s *Server) warmCandidates(ctx context.Context, t *targetsv1alpha1.Target) ([]warmCandidate, error) {
	placements, err := listTyped[*targetsv1alpha1.Placement](ctx, s, registry.Placement, "")
	if err != nil {
		return nil, err
	}
	var out []warmCandidate
	for _, pl := range placements {
		if !declares(pl.GetSpec(), t.GetMetadata().GetName()) || pl.GetMetadata().GetDeleteTime() != nil {
			continue
		}
		project := pl.GetMetadata().GetName()
		repos, err := listTyped[*envv1alpha1.Repository](ctx, s, registry.Repository, project)
		if err != nil {
			return nil, err
		}
		goldens, err := listTyped[*envv1alpha1.Golden](ctx, s, registry.Golden, project)
		if err != nil {
			return nil, err
		}
		for _, r := range repos {
			if r.GetMetadata().GetDeleteTime() != nil {
				continue
			}
			c := warmCandidate{project: project, repo: r}
			for _, g := range goldens {
				if g.GetMetadata().GetLabels()[warmLabel] == r.GetMetadata().GetName() && g.GetMetadata().GetDeleteTime() == nil &&
					g.GetSpec().GetTarget() == t.GetMetadata().GetName() {
					c.goldens = append(c.goldens, g)
				}
			}
			out = append(out, c)
		}
	}
	return out, nil
}

// dropWarm lets warm goldens go: one nothing references is deleted, its
// artifact with it; one something references is marked dropped and kept
// until nothing does; one still building is left until it is built.
func (s *Server) dropWarm(ctx context.Context, goldens []*envv1alpha1.Golden) error {
	for _, g := range goldens {
		meta := g.GetMetadata()
		if phase := goldenPhase(g); phase != envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY && phase != envv1alpha1.GoldenPhase_GOLDEN_PHASE_FAILED {
			continue
		}
		referenced, err := s.goldenReferenced(ctx, g)
		if err != nil {
			return err
		}
		if referenced {
			if dropped(g) {
				continue
			}
			s.log.Info("letting a warm golden go once nothing references it", "project", meta.GetProject(), "name", meta.GetName(), "repository", meta.GetLabels()[warmLabel])
			if err := s.annotateGolden(ctx, g, warmDroppedAnnotation, "true"); err != nil {
				return err
			}
			continue
		}
		s.log.Info("dropping a warm golden", "project", meta.GetProject(), "name", meta.GetName(), "repository", meta.GetLabels()[warmLabel])
		rv := meta.GetResourceVersion()
		if _, err := s.backend(registry.Golden).Delete(s.system(ctx), resource.Key{Project: meta.GetProject(), Name: meta.GetName()}, &rv); err != nil && !isNotFound(err) {
			return err
		}
	}
	return nil
}

// annotateGolden sets one of tower's annotations on the golden as read,
// conditional on it not having changed.
func (s *Server) annotateGolden(ctx context.Context, g *envv1alpha1.Golden, k, v string) error {
	g = proto.Clone(g).(*envv1alpha1.Golden)
	if g.Metadata.Annotations == nil {
		g.Metadata.Annotations = map[string]string{}
	}
	g.Metadata.Annotations[k] = v
	_, err := s.backend(registry.Golden).Apply(s.system(ctx), g)
	return err
}

// addonImageCache holds, per repository on a target and add-on set, when
// prebuildAddonImages last looked at it and at which head, and the head
// waiting to settle.
type addonImageCache struct {
	mu sync.Mutex
	by map[string]addonImageAt
}

type addonImageAt struct {
	head, settling string
	at, since      time.Time
}

// addonSetsUsed are the repository's non-empty add-on sets asked for since
// from, each as the last box that asked for it recorded it.
func addonSetsUsed(records []useRecord, repository string, from time.Time) map[string]useRecord {
	sets := map[string]useRecord{}
	for _, r := range records {
		if r.Repository != repository || len(r.Addons) == 0 || r.LastUse.Before(from) {
			continue
		}
		k := strings.Join(r.Addons, ",")
		if last, ok := sets[k]; !ok || r.LastUse.After(last.LastUse) {
			sets[k] = r
		}
	}
	return sets
}

// prebuildAddonImages makes the image golden of each add-on set used
// within warm_window of the head, once it has settled, as a box would
// (docs/decisions/box-addons.md).
func (s *Server) prebuildAddonImages(ctx context.Context, t *targetsv1alpha1.Target, set settings, c warmCandidate, records []useRecord) {
	target := t.GetMetadata().GetName()
	head := mirrorHead(c.repo, target)
	if head == "" {
		return
	}
	now := s.clock.Now()
	sets := addonSetsUsed(records, c.name(), now.Add(-set.warmWindow))
	if len(sets) == 0 {
		return
	}
	p, err := s.providerFor(target)
	if err != nil {
		return
	}
	cache := &s.addonImages
	for _, k := range slices.Sorted(maps.Keys(sets)) {
		id := strings.Join([]string{c.project, target, c.name(), k}, "/")
		cache.mu.Lock()
		if cache.by == nil {
			cache.by = map[string]addonImageAt{}
		}
		e := cache.by[id]
		if e.head != head && e.settling != head {
			e.settling, e.since = head, now
		}
		cache.by[id] = e
		cache.mu.Unlock()
		// A new head waits warm_settle, so a burst of commits builds once;
		// the same head is looked at again each warm_settle, for a base tag
		// moved under it.
		if e.head != head && now.Sub(e.since) < set.warmSettle || e.head == head && now.Sub(e.at) < set.warmSettle {
			continue
		}
		r := sets[k]
		spec := &envv1alpha1.BoxSpec{Checkouts: []*envv1alpha1.Checkout{{Repository: c.name()}}, Addons: r.Addons, FallbackImage: r.FallbackImage}
		name, _, _, err := s.boxImageGolden(ctx, p, c.project, target, spec, false)
		switch {
		case err == nil && name != "":
			s.log.Debug("an add-on image is made of the repository's head", "project", c.project, "repository", c.name(), "addons", k, "golden", name)
		case err != nil && !errors.Is(err, devcontainer.ErrUnresolvable) && !errors.Is(err, devcontainer.ErrCommitMissing):
			// Tried again at the next look, not at every reconcile.
			s.log.Warn("could not make an add-on image ahead of its boxes", "project", c.project, "repository", c.name(), "addons", k, "err", err)
		}
		cache.mu.Lock()
		e = cache.by[id]
		e.head, e.at = head, now
		cache.by[id] = e
		cache.mu.Unlock()
	}
}

// warmInputsCache holds, per mirror, the pre-build inputs of the last
// commit read: keepWarm reads its head's on every reconcile.
type warmInputsCache struct {
	mu sync.Mutex
	by map[string]warmInputsAt
}

type warmInputsAt struct {
	commit string
	warm   devcontainer.Warm
}

// warmAt is what a warm checkout of the mirror at commit depends on.
func (s *Server) warmAt(ctx context.Context, p provider.Provider, mirror, commit string) (devcontainer.Warm, error) {
	c := &s.warmInputs
	c.mu.Lock()
	if at, ok := c.by[mirror]; ok && at.commit == commit {
		c.mu.Unlock()
		return at.warm, nil
	}
	c.mu.Unlock()
	w, err := s.cfg.Resolver.Warm(ctx, p, mirror, commit)
	if err != nil {
		return devcontainer.Warm{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.by == nil {
		c.by = map[string]warmInputsAt{}
	}
	c.by[mirror] = warmInputsAt{commit: commit, warm: w}
	return w, nil
}

// headImageCache holds, per target and repository, the image a box of its
// last head looked at is made of: keepWarm asks on every reconcile.
type headImageCache struct {
	mu sync.Mutex
	by map[string]headImageAt
}

type headImageAt struct {
	head, image string
	at          time.Time
}

// headImage is the image golden, by name, that a box of the repository at
// head is made of, which it does not make; "" for a devcontainer that
// resolves to none. The same head is resolved again once each lookEvery,
// for a base tag moved under it.
func (s *Server) headImage(ctx context.Context, p provider.Provider, c warmCandidate, target, head string, lookEvery time.Duration) (string, error) {
	cache, key, now := &s.headImages, target+"/"+c.project+"/"+c.name(), s.clock.Now()
	cache.mu.Lock()
	last, ok := cache.by[key]
	cache.mu.Unlock()
	if ok && last.head == head && now.Sub(last.at) < lookEvery {
		return last.image, nil
	}
	r, _, err := s.resolveBoxImage(ctx, p, c.project, target, &envv1alpha1.BoxSpec{Checkouts: []*envv1alpha1.Checkout{{Repository: c.name(), Ref: head}}}, false)
	if err != nil && (!errors.Is(err, devcontainer.ErrUnresolvable) || errors.Is(err, devcontainer.ErrCommitMissing)) {
		return "", err
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.by == nil {
		cache.by = map[string]headImageAt{}
	}
	cache.by[key] = headImageAt{head: head, image: r.name, at: now}
	return r.name, nil
}

// inputsSettled says whether the head's pre-build inputs, w, or image, if
// it has one, differ from the ready golden's, and if so whether the head
// has had them for the settle period. Since when is recorded, so every
// reconcile, and one after a restart, reads the same; inputs that change
// again start it over.
func (s *Server) inputsSettled(ctx context.Context, c warmCandidate, target string, ready *envv1alpha1.Golden, w devcontainer.Warm, image string, settle time.Duration) (differ, settled bool, err error) {
	key := warmRecordKey(warmInputsKind, c, target)
	r := ready.GetSpec().GetBoxWarm()
	if r.GetToolchainHash() == w.ToolchainHash && r.GetLockfilesHash() == w.LockfilesHash && r.GetPrebuildHash() == w.PrebuildHash &&
		(image == "" || ready.GetSpec().GetParent() == image) {
		return false, false, s.deleteRecord(ctx, key)
	}
	inputs := w.ToolchainHash + "/" + w.LockfilesHash + "/" + w.PrebuildHash + "/" + image
	var rec warmInputsRecord
	found, err := s.getRecord(ctx, key, &rec)
	if err != nil {
		return true, false, err
	}
	if !found || rec.Inputs != inputs {
		rec = warmInputsRecord{Inputs: inputs, Since: s.clock.Now().UTC()}
		if err := s.putRecord(ctx, key, rec); err != nil {
			return true, false, err
		}
		s.log.Info("a warm golden's inputs changed; settling before it is rebuilt",
			"project", c.project, "repository", c.name(), "image", image, "until", rec.Since.Add(settle))
	}
	return true, !s.clock.Now().Before(rec.Since.Add(settle)), nil
}

// keepWarm gives the repository a warm golden of its branch's head, unless
// a fresh one is ready, and drops the older ones once it is. One whose
// pre-build inputs or image differ from the head's is rebuilt once they
// settle (no box of another image is cloned from it: readyWarm); one
// only aged or behind is rebuilt within the off-peak window; one that has
// none is built at once. Each is built after a fetch of the mirror.
func (s *Server) keepWarm(ctx context.Context, t *targetsv1alpha1.Target, set settings, c warmCandidate) error {
	target := t.GetMetadata().GetName()
	key := controller.Key{Project: c.project, Name: c.name()}
	head := mirrorHead(c.repo, target)
	if head == "" {
		s.fetchNow(key, target)
		return nil
	}
	waiting := func(err error) error {
		return fmt.Errorf("warm goldens of %s: %w: %w", target, controller.ErrWaiting, err)
	}
	// A head the mirror lacks, its mirror behind the repository's status or
	// lost and made again, waits for a fetch asked for then, whose end
	// reconciles again; nothing is built of it or dropped meanwhile. One
	// still missing after is retried, and asks for no other fetch.
	missing := func(err error) error {
		if !s.fetchedSince(key, target, askWarmMissing) {
			return nil
		}
		return waiting(err)
	}
	p, err := s.providerFor(target)
	if err != nil {
		return waiting(err)
	}
	mirror := mirrorName(c.project, c.name())
	warmOfHead := func() (devcontainer.Warm, error) {
		w, err := s.warmAt(ctx, p, mirror, head)
		if err == nil {
			s.forgetFetch(key, target, askWarmMissing)
		}
		return w, err
	}
	ready := c.newestReady()
	stale := ready == nil
	// A rebuild for age alone, of the same commit, is a new golden all the
	// same: it is told apart by when its predecessor expired, which every
	// reconcile reads the same.
	epoch := ""
	if ready != nil {
		w, err := warmOfHead()
		if errors.Is(err, devcontainer.ErrCommitMissing) {
			return missing(err)
		}
		if err != nil {
			return waiting(err)
		}
		image, err := s.headImage(ctx, p, c, target, head, set.warmSettle)
		if errors.Is(err, devcontainer.ErrCommitMissing) {
			return missing(err)
		}
		if err != nil {
			return waiting(err)
		}
		differ, settled, err := s.inputsSettled(ctx, c, target, ready, w, image, set.warmSettle)
		switch {
		case err != nil:
			return err
		case differ:
			// While they settle, nothing else rebuilds it either: a burst of
			// merges builds once.
			stale = settled
		case set.warmOffPeak.contains(s.clock.Now()):
			if stale, epoch, err = s.behindOrAged(ctx, p, set, c, ready, head); err != nil {
				return waiting(err)
			}
		}
	}
	want := ready
	if stale {
		if !s.fetchedToBuild(key, target) {
			return nil // the fetch's end reconciles again, of the head it found
		}
		// c was listed before the check, perhaps before the fetch wrote its
		// head: what was decided of an older one waits for the reconcile the
		// fetch's end queued.
		repo, ok, err := getTyped[*envv1alpha1.Repository](ctx, s, registry.Repository, resource.Key{Project: c.project, Name: c.name()})
		if err != nil || !ok || mirrorHead(repo, target) != head {
			return err
		}
		parent, _, _, err := s.boxImageGolden(ctx, p, c.project, target, &envv1alpha1.BoxSpec{Checkouts: []*envv1alpha1.Checkout{{Repository: c.name()}}}, false)
		if errors.Is(err, devcontainer.ErrCommitMissing) && !s.fetchedSince(key, target, askWarmMissing) {
			return nil
		}
		if errors.Is(err, devcontainer.ErrUnresolvable) {
			// Its boxes fail, saying why; it has no warm golden.
			return nil
		}
		if err != nil || parent == "" {
			return err
		}
		w, err := warmOfHead()
		if errors.Is(err, devcontainer.ErrCommitMissing) {
			return missing(err)
		}
		if err != nil {
			return err
		}
		inputs := &envv1alpha1.BoxWarmInputs{Repository: c.name(), Commit: head, ToolchainHash: w.ToolchainHash, LockfilesHash: w.LockfilesHash, PrebuildHash: w.PrebuildHash}
		hash := inputHash("box-warm", target, parent, c.name(), head, w.ToolchainHash, w.LockfilesHash, w.PrebuildHash, epoch)
		want, err = s.ensureGolden(ctx, c.project, goldenName("warm", hash), &envv1alpha1.GoldenSpec{
			Target: target, InputHash: hash, Parent: parent, Inputs: &envv1alpha1.GoldenSpec_BoxWarm{BoxWarm: inputs},
		}, buildSpec{Mirror: mirror, Branch: c.repo.GetSpec().GetDefaultBranch()}, map[string]string{warmLabel: c.name()})
		if err != nil {
			return err
		}
		if goldenPhase(want) != envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY {
			return nil // the older one serves until it is
		}
	}
	s.builtFromFetch(key, target)
	var older []*envv1alpha1.Golden
	for _, g := range c.goldens {
		if g.GetMetadata().GetName() != want.GetMetadata().GetName() {
			older = append(older, g)
		}
	}
	return s.dropWarm(ctx, older)
}

// behindOrAged says whether the ready golden is older than warm_max_age,
// with the epoch that names its rebuild, or more than
// warm_max_commits_behind behind head.
func (s *Server) behindOrAged(ctx context.Context, p provider.Provider, set settings, c warmCandidate, ready *envv1alpha1.Golden, head string) (bool, string, error) {
	expired := ready.GetMetadata().GetCreateTime().AsTime().Add(set.warmMaxAge)
	if s.clock.Now().After(expired) {
		return true, expired.UTC().Format(time.RFC3339), nil
	}
	if ready.GetSpec().GetBoxWarm().GetCommit() == head {
		return false, "", nil
	}
	// Counted between the golden's commit and the head this reconcile
	// builds, not the mirror's own head, which a fetch may have moved past
	// the repository's status.
	mirror, branch := mirrorName(c.project, c.name()), c.repo.GetSpec().GetDefaultBranch()
	fromReady, err := p.CommitsBehind(ctx, mirror, ready.GetSpec().GetBoxWarm().GetCommit(), branch)
	if err != nil {
		return false, "", err
	}
	fromHead, err := p.CommitsBehind(ctx, mirror, head, branch)
	if err != nil {
		return false, "", err
	}
	return fromReady-fromHead > set.warmMaxCommitsBehind, "", nil
}
