package apiserver

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/opencontainers/go-digest"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/conditions"
	"github.com/YukinaMochizuki/tower/internal/imageregistry"
)

// LostImageAfter is how long after a golden was ready its target must say
// every image is pushed before one the registry lacks is lost. It is far
// more than a host's clock is off by.
const LostImageAfter = time.Hour

// imagesPushed is when each target last said that every image built on it
// is in the registry; one that does not say so now is left out.
func (s *Server) imagesPushed(ctx context.Context) (map[string]time.Time, error) {
	targets, err := listTyped[*targetsv1alpha1.Target](ctx, s, registry.Target, "")
	if err != nil {
		return nil, err
	}
	at := map[string]time.Time{}
	for _, t := range targets {
		if saidAt, ok := saidPushed(t, s.clock.Now()); ok {
			at[t.GetMetadata().GetName()] = saidAt
		}
	}
	return at, nil
}

func saidPushed(t *targetsv1alpha1.Target, now time.Time) (at time.Time, ok bool) {
	if t.GetSpec().GetHangar() != nil {
		// Its builder pushes before a build ends.
		return now, true
	}
	r := t.GetStatus().GetLastReportTime()
	return r.AsTime(), r != nil && conditions.IsTrue(t.GetStatus().GetConditions(), TargetImagesPushed)
}

// lostGoldens are the ready goldens of box images whose image the registry
// does not hold, though their target pushed it, in order.
func lostGoldens(images map[digest.Digest]*registryImage, names registryNames, pushed map[string]time.Time) []*envv1alpha1.Golden {
	var out []*envv1alpha1.Golden
	for _, d := range slices.Sorted(maps.Keys(names.goldens)) {
		for _, g := range names.goldens[d] {
			repository, _, _ := imageName(g.GetStatus().GetArtifact())
			if repository != imageRepository(g.GetMetadata().GetProject()) {
				continue
			}
			if im := images[d]; im != nil && len(im.tags[repository]) > 0 {
				continue
			}
			ready := conditions.Find(g.GetStatus().GetConditions(), GoldenReady).GetLastTransitionTime()
			at, ok := pushed[g.GetSpec().GetTarget()]
			if g.GetMetadata().GetDeleteTime() != nil || goldenPhase(g) != envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY ||
				ready == nil || !ok || at.Sub(ready.AsTime()) < LostImageAfter {
				continue
			}
			out = append(out, g)
		}
	}
	return out
}

// lostImage is a golden's image the registry does not hold.
type lostImage struct {
	// since is when a look first did not find it.
	since time.Time
	// said is what the log last said of it.
	said string
}

// The log lines of a golden whose image the registry lost.
const (
	lostInUse       = "the registry lost the image of a golden a box uses, which keeps the golden"
	lostWouldDelete = "would delete a golden whose image the registry lost"
	lostDeleted     = "deleted a golden whose image the registry lost"
)

// healGoldens deletes the goldens whose image two looks in a row did not
// find in the registry, so what asks for one has it built again. One look
// may be of a registry whose disk is not there. The golden of a box whose
// instance ran stays: without it the box would wait for the build, or fail
// with it. RegistryGCReport deletes none.
func (s *Server) healGoldens(ctx context.Context, c *imageregistry.Client, images map[digest.Digest]*registryImage, names registryNames, pushed map[string]time.Time) error {
	was, now := s.registryGC.lost, s.clock.Now()
	s.registryGC.lost = map[string]lostImage{}
	for _, g := range lostGoldens(images, names, pushed) {
		repository, _, d := imageName(g.GetStatus().GetArtifact())
		// The listing leaves out what its login may not read; asked for by
		// name, that is an error.
		_, err := c.Manifest(ctx, repository, d.String())
		if err == nil {
			continue
		}
		if !errors.Is(err, imageregistry.ErrNotFound) {
			return err
		}
		uid := g.GetMetadata().GetUid()
		lost, seen := was[uid]
		if !seen {
			lost.since = now
		}
		args := []any{"project", g.GetMetadata().GetProject(), "name", g.GetMetadata().GetName(), "repository", repository, "digest", d.String(),
			"last_used", goldenLastUse(g).UTC().Format(time.RFC3339)}
		// Half the time between looks, as one may come a little early.
		due := now.Sub(lost.since) >= RegistryGCEvery/2
		if due && !names.inUse[goldenID(g)] {
			// A box's instance may have started since names was read.
			if names, err = s.registryNames(ctx); err != nil {
				return err
			}
		}
		switch {
		case names.inUse[goldenID(g)]:
			if lost.said != lostInUse {
				s.log.Warn(lostInUse, args...)
			}
			lost.said = lostInUse
		case !due:
		case s.cfg.RegistryGC.Mode != RegistryGCDelete:
			if lost.said != lostWouldDelete {
				s.log.Info(lostWouldDelete, args...)
			}
			lost.said = lostWouldDelete
		default:
			deleted, _, err := s.deleteGoldenRead(ctx, g)
			if err != nil {
				return err
			}
			if deleted {
				s.log.Warn(lostDeleted, args...)
			}
		}
		s.registryGC.lost[uid] = lost
	}
	return nil
}
