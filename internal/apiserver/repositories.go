package apiserver

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/conditions"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/resource"
	"github.com/YukinaMochizuki/tower/internal/controller"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/store"
)

// RepositoryReachable says the last fetch of any of a repository's
// mirrors succeeded; one that failed names its target.
const RepositoryReachable = "Reachable"

// mirrorName is a repository's mirror on its target.
func mirrorName(project, repo string) string { return project + "/" + repo }

// repositoryOfWarm maps a warm golden to the repository it is held for.
func (s *Server) repositoryOfWarm(_ context.Context, o store.Object) []controller.Key {
	var g envv1alpha1.Golden
	if proto.Unmarshal(o.Data, &g) != nil {
		return nil
	}
	if repo := g.GetSpec().GetBoxWarm().GetRepository(); repo != "" {
		return []controller.Key{{Project: o.Project, Name: repo}}
	}
	return nil
}

// mirrorKey is a repository's mirror on one target.
type mirrorKey struct {
	repo   controller.Key
	target string
}

// reconcileRepository keeps the repository's mirror on every target its
// project's Placement declares fresh, fetching each every MirrorFetchEvery
// and when something asks for that target's (fetchNow), and writes how
// much it is used. Its use is the project's on every target: a secondary
// target is declared to hold what the project uses, before anyone there
// has used it.
func (s *Server) reconcileRepository(ctx context.Context, key controller.Key) error {
	repo, ok, err := getTyped[*envv1alpha1.Repository](ctx, s, registry.Repository, resource.Key{Project: key.Project, Name: key.Name})
	if err != nil || !ok || repo.GetMetadata().GetDeleteTime() != nil {
		return err
	}
	st := proto.Clone(repo.GetStatus()).(*envv1alpha1.RepositoryStatus)
	if st == nil {
		st = &envv1alpha1.RepositoryStatus{}
	}
	st.ObservedGeneration = repo.GetMetadata().GetGeneration()
	declared, err := s.declaredTargetsOf(ctx, key.Project)
	if err != nil {
		return err
	}
	// Use is measured once, through the first declared target that stands,
	// whose warm window it is: the primary one, unless it is going.
	for _, name := range declared {
		target, live, err := s.liveTarget(ctx, name)
		if err != nil {
			return err
		}
		if !live {
			continue
		}
		if st.Use, err = s.repositoryUse(ctx, key, settingsOf(target).warmWindow); err != nil {
			return err
		}
		if st.Use.Warm, err = s.holdsWarm(ctx, key); err != nil {
			return err
		}
		break
	}
	// A target no longer declared is fetched only when something there asks,
	// a box made on it before: its wait for a fetch then ends.
	targets := declared
	for _, t := range s.askedTargets(key) {
		if !slices.Contains(targets, t) {
			targets = append(slices.Clone(targets), t)
		}
	}
	var waitErrs []error
	for _, name := range targets {
		if _, live, err := s.liveTarget(ctx, name); err != nil {
			return err
		} else if !live {
			continue
		}
		if err := s.fetchMirror(ctx, key, repo, name, st); err != nil {
			waitErrs = append(waitErrs, err)
		}
	}
	if err := s.updateStatus(ctx, registry.Repository, repo, st); err != nil {
		return err
	}
	return errors.Join(waitErrs...)
}

// fetchMirror starts a fetch of the repository's mirror on target when it
// has none or it is stale, and says in st what the last fetch came to.
func (s *Server) fetchMirror(ctx context.Context, key controller.Key, repo *envv1alpha1.Repository, target string, st *envv1alpha1.RepositoryStatus) error {
	job := "fetch/" + key.String() + "/" + target
	jerr, running := s.jobs.lastError(job)
	if running {
		return nil
	}
	reachable := conditions.Find(st.GetConditions(), RepositoryReachable)
	if jerr != nil {
		s.jobs.forget(job)
		st.Conditions = conditions.Set(slices.Clone(st.GetConditions()), &metav1.Condition{
			Type: RepositoryReachable, Status: metav1.ConditionStatus_CONDITION_STATUS_FALSE, Reason: "FetchFailed", Message: fmt.Sprintf("on target %q: %v", target, jerr),
		}, s.clock.Now())
		return fmt.Errorf("fetching repository %s: %w: %w", key, controller.ErrWaiting, jerr)
	}
	i := slices.IndexFunc(st.GetMirrors(), func(m *envv1alpha1.Mirror) bool { return m.GetTarget() == target })
	fresh := i >= 0 && s.clock.Since(st.GetMirrors()[i].GetFetchTime().AsTime()) < MirrorFetchEvery &&
		!s.fetchAsked(key, target) && reachable != nil
	if fresh {
		return nil
	}
	p, err := s.providerFor(target)
	if err != nil {
		return fmt.Errorf("repository %s: %w: %w", key, controller.ErrWaiting, err)
	}
	s.fetchDone(key, target)
	s.startJob(target, job, s.repositoryCtrl, key, func(ctx context.Context) error {
		n := s.fetches.started(key, target)
		defer func() {
			boxes := s.fetches.finished(key, target, n)
			if s.warmCtrl != nil {
				s.warmCtrl.Enqueue(controller.Key{Name: target})
			}
			// Its head was written before it counted as finished: a box that
			// waits on it is brought back after both.
			if s.boxCtrl != nil {
				for _, b := range boxes {
					s.boxCtrl.Enqueue(b)
				}
			}
		}()
		token := ""
		if c := repo.GetSpec().GetCredentialSecret(); c != "" {
			data, err := s.OpenSecret(s.system(ctx), resource.Key{Project: key.Project, Name: c})
			if err != nil {
				return err
			}
			token = string(data["token"])
		}
		head, err := p.Fetch(ctx, provider.FetchRequest{
			Mirror: mirrorName(key.Project, key.Name), URL: repo.GetSpec().GetUrl(), Token: token, Branch: repo.GetSpec().GetDefaultBranch(),
		})
		if err != nil {
			return err
		}
		return s.recordFetch(ctx, key, target, head)
	})
	return nil
}

// recordFetch writes a fetch's head into the repository's status.
func (s *Server) recordFetch(ctx context.Context, key controller.Key, target, head string) error {
	for range maxRetries {
		repo, ok, err := getTyped[*envv1alpha1.Repository](ctx, s, registry.Repository, resource.Key{Project: key.Project, Name: key.Name})
		if err != nil || !ok {
			return err
		}
		st := proto.Clone(repo.GetStatus()).(*envv1alpha1.RepositoryStatus)
		if st == nil {
			st = &envv1alpha1.RepositoryStatus{}
		}
		mirror := &envv1alpha1.Mirror{Target: target, Head: head, FetchTime: timestamppb.New(s.clock.Now())}
		if i := slices.IndexFunc(st.GetMirrors(), func(m *envv1alpha1.Mirror) bool { return m.GetTarget() == target }); i >= 0 {
			st.Mirrors[i] = mirror
		} else {
			st.Mirrors = append(st.Mirrors, mirror)
		}
		st.Conditions = conditions.Set(slices.Clone(st.GetConditions()), &metav1.Condition{
			Type: RepositoryReachable, Status: metav1.ConditionStatus_CONDITION_STATUS_TRUE, Reason: "Fetched",
		}, s.clock.Now())
		err = s.updateStatus(ctx, registry.Repository, repo, st)
		if connect.CodeOf(err) != connect.CodeAborted {
			return err
		}
	}
	return fmt.Errorf("too many writers of repository %s", key)
}

// mirrorHead is the commit the repository's mirror on target was last
// fetched at, "" if it has not been.
func mirrorHead(repo *envv1alpha1.Repository, target string) string {
	for _, m := range repo.GetStatus().GetMirrors() {
		if m.GetTarget() == target {
			return m.GetHead()
		}
	}
	return ""
}

// fetchAsked reports whether something asked for the repository's mirror
// on target to be fetched; fetchNow asks.
func (s *Server) fetchAsked(key controller.Key, target string) bool {
	s.uses.mu.Lock()
	defer s.uses.mu.Unlock()
	return s.uses.fetch[mirrorKey{key, target}]
}

// askedTargets are the targets something asked to fetch the repository's
// mirror on, not fetched since.
func (s *Server) askedTargets(key controller.Key) []string {
	s.uses.mu.Lock()
	defer s.uses.mu.Unlock()
	var out []string
	for m, asked := range s.uses.fetch {
		if asked && m.repo == key {
			out = append(out, m.target)
		}
	}
	slices.Sort(out)
	return out
}

func (s *Server) fetchNow(key controller.Key, target string) {
	s.uses.mu.Lock()
	if s.uses.fetch == nil {
		s.uses.fetch = map[mirrorKey]bool{}
	}
	s.uses.fetch[mirrorKey{key, target}] = true
	s.uses.mu.Unlock()
	if s.repositoryCtrl != nil {
		s.repositoryCtrl.Enqueue(key)
	}
}

func (s *Server) fetchDone(key controller.Key, target string) {
	s.uses.mu.Lock()
	defer s.uses.mu.Unlock()
	delete(s.uses.fetch, mirrorKey{key, target})
}

// fetchSeq numbers the fetches of each repository's mirror on each target
// as they start, so a fetch started after some moment is told apart from
// one already under way then, under a clock that need not move.
type fetchSeq struct {
	mu sync.Mutex
	// last is the number of the last fetch started, done of the last one
	// finished, however it ended.
	last, done map[mirrorKey]int
	// asked is, per mirror and what waits on a fetch of it, last when it
	// asked.
	asked map[fetchAsk]int
}

// fetchAsk is what waits on a fetch of a mirror: a warm golden of it to be
// built (askWarm), its head missing from the mirror for warm goldens
// (askWarmMissing), or a box, by its name, whose devcontainer's commit is
// missing.
type fetchAsk struct {
	mirror mirrorKey
	by     string
}

const (
	askWarm        = "warm"
	askWarmMissing = "warm-missing"
	askBox         = "box/"
)

func (f *fetchSeq) init() {
	if f.last == nil {
		f.last, f.done, f.asked = map[mirrorKey]int{}, map[mirrorKey]int{}, map[fetchAsk]int{}
	}
}

func (f *fetchSeq) started(key controller.Key, target string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.init()
	m := mirrorKey{key, target}
	f.last[m]++
	return f.last[m]
}

// finished records fetch n of key's mirror on target as ended, returning
// the boxes that wait on a fetch of it.
func (f *fetchSeq) finished(key controller.Key, target string, n int) []controller.Key {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.init()
	m := mirrorKey{key, target}
	f.done[m] = max(f.done[m], n)
	var boxes []controller.Key
	for a := range f.asked {
		if name, ok := strings.CutPrefix(a.by, askBox); ok && a.mirror == m {
			boxes = append(boxes, controller.Key{Project: key.Project, Name: name})
		}
	}
	return boxes
}

// fetchedSince reports whether the repository's mirror on target was
// fetched, by a fetch started after by first asked, asking for one the
// first time. A fetch that failed counts. A fetch on another target does
// not: its mirror is not this one.
func (s *Server) fetchedSince(key controller.Key, target, by string) bool {
	f := &s.fetches
	f.mu.Lock()
	f.init()
	m := mirrorKey{key, target}
	a := fetchAsk{mirror: m, by: by}
	at, asked := f.asked[a]
	if !asked {
		f.asked[a] = f.last[m]
	}
	fetched := asked && f.done[m] > at
	f.mu.Unlock()
	if !asked {
		s.fetchNow(key, target)
	}
	return fetched
}

// forgetFetch forgets fetchedSince's ask by by: the next starts over.
func (s *Server) forgetFetch(key controller.Key, target, by string) {
	s.fetches.mu.Lock()
	defer s.fetches.mu.Unlock()
	delete(s.fetches.asked, fetchAsk{mirror: mirrorKey{key, target}, by: by})
}

// forgetBoxFetches forgets every ask of the box.
func (s *Server) forgetBoxFetches(box controller.Key) {
	s.fetches.mu.Lock()
	defer s.fetches.mu.Unlock()
	for a := range s.fetches.asked {
		if a.mirror.repo.Project == box.Project && a.by == askBox+box.Name {
			delete(s.fetches.asked, a)
		}
	}
}

// fetchedToBuild reports whether the repository's mirror on target was
// fetched since a warm golden of it there was first wanted, asking for a
// fetch the first time, so the golden is built from the branch as it is,
// not as the last periodic fetch saw it. A fetch that failed counts: the
// golden is built from what the mirror has.
func (s *Server) fetchedToBuild(key controller.Key, target string) bool {
	return s.fetchedSince(key, target, askWarm)
}

// builtFromFetch forgets fetchedToBuild's ask once no warm golden of the
// repository waits to be built on target.
func (s *Server) builtFromFetch(key controller.Key, target string) {
	s.forgetFetch(key, target, askWarm)
}

// holdsWarm reports whether the repository holds a ready warm golden.
func (s *Server) holdsWarm(ctx context.Context, key controller.Key) (bool, error) {
	goldens, err := listTyped[*envv1alpha1.Golden](ctx, s, registry.Golden, key.Project)
	if err != nil {
		return false, err
	}
	for _, g := range goldens {
		if g.GetMetadata().GetLabels()[warmLabel] == key.Name && goldenPhase(g) == envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY && g.GetMetadata().GetDeleteTime() == nil {
			return true, nil
		}
	}
	return false, nil
}

// repositoryUse is the repository's use over window, from the use records
// of the boxes that checked it out first.
func (s *Server) repositoryUse(ctx context.Context, key controller.Key, window time.Duration) (*envv1alpha1.RepositoryUse, error) {
	records, err := s.useRecords(ctx, key.Project)
	if err != nil {
		return nil, err
	}
	use := &envv1alpha1.RepositoryUse{}
	from := s.clock.Now().Add(-window)
	var last time.Time
	for _, r := range records {
		if r.Repository != key.Name || r.LastUse.Before(from) {
			continue
		}
		if !r.Opened.Before(from) {
			use.BoxesOpened++
		}
		use.BoxSeconds += r.Seconds
		if r.LastUse.After(last) {
			last = r.LastUse
		}
	}
	if !last.IsZero() {
		use.LastUseTime = timestamppb.New(last)
	}
	return use, nil
}
