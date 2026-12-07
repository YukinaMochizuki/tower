package apiserver

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/conditions"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/resource"
	"github.com/YukinaMochizuki/tower/internal/controller"
	"github.com/YukinaMochizuki/tower/internal/devcontainer"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/store"
)

// The marks of a box image golden the warm controller keeps for the
// WarmImages of its project (docs/decisions/warm-images.md).
const (
	// warmImageLabel names the WarmImage that first kept it; pruning a
	// failed one leaves it to the warm controller.
	warmImageLabel = registry.Domain + "/warm-image"
	// warmImageKeyAnnotation is which image and add-on set it is
	// (warmImageKey), which a box asking for the same finds it by.
	warmImageKeyAnnotation = registry.Domain + "/warm-image-key"
	// warmImageEpochAnnotation is what tells it from a golden of the same
	// inputs it was built again of for age alone; empty for none.
	warmImageEpochAnnotation = registry.Domain + "/warm-image-epoch"
	// warmImageFromAnnotation is the images a build's FROMs and COPY
	// --froms named, by digest, when it was kept (fromDigests).
	warmImageFromAnnotation = registry.Domain + "/warm-image-from"
)

// WarmImageReady is a WarmImage's condition: every declared target holds
// a built image of every add-on set.
const WarmImageReady = "Ready"

// addonSetKey is an add-on set as one string, in its order.
func addonSetKey(addons []string) string { return strings.Join(addons, ",") }

// warmImageSets are the add-on sets w keeps warm: those listed, or the
// image without add-ons alone.
func warmImageSets(w *envv1alpha1.WarmImage) [][]string {
	sets := w.GetSpec().GetAddonSets()
	if len(sets) == 0 {
		return [][]string{nil}
	}
	out := make([][]string, 0, len(sets))
	for _, s := range sets {
		out = append(out, s.GetAddons())
	}
	return out
}

// warmImageKey names an image or build with an add-on set, as a box asks
// for it and as a WarmImage lists it: the same for both.
func warmImageKey(image string, build *envv1alpha1.ImageBuild, addons []string) string {
	src := "image\x00" + image
	if build != nil {
		src = "build\x00" + devcontainer.Build{Dockerfile: build.GetDockerfile(), Files: build.GetFiles()}.Hash()
	}
	return inputHash("warm-image", src, addonSetKey(addons))
}

// warmImageGoldens are the goldens of goldens the warm controller keeps of
// the image and add-on set key on target.
func warmImageGoldens(goldens []*envv1alpha1.Golden, target, key string) []*envv1alpha1.Golden {
	var out []*envv1alpha1.Golden
	for _, g := range goldens {
		if g.GetMetadata().GetLabels()[warmImageLabel] != "" && slices.Contains(goldenKeys(g), key) &&
			g.GetSpec().GetTarget() == target && g.GetMetadata().GetDeleteTime() == nil {
			out = append(out, g)
		}
	}
	return out
}

// boxWarmImage is the golden of a WarmImage's image a box of spec on
// target is made of, "" if none is ready: the newest ready one of the
// same image and add-on set, in their order. One that a newer image is
// being built to replace serves until that one is ready.
func (s *Server) boxWarmImage(ctx context.Context, project, target string, spec *envv1alpha1.BoxSpec) (string, error) {
	if spec.GetImage() == "" && spec.GetImageBuild() == nil {
		return "", nil
	}
	goldens, err := listTyped[*envv1alpha1.Golden](ctx, s, registry.Golden, project)
	if err != nil {
		return "", err
	}
	if g := newestReady(warmImageGoldens(goldens, target, warmImageKey(spec.GetImage(), spec.GetImageBuild(), spec.GetAddons()))); g != nil {
		return g.GetMetadata().GetName(), nil
	}
	return "", nil
}

// newestReady is the newest ready golden of goldens not dropped, nil if
// none.
func newestReady(goldens []*envv1alpha1.Golden) *envv1alpha1.Golden {
	var best *envv1alpha1.Golden
	for _, g := range goldens {
		if goldenPhase(g) == envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY && !dropped(g) && (best == nil || newer(g, best)) {
			best = g
		}
	}
	return best
}

// pendingOf is the newest golden of goldens not ready nor dropped and
// newer than serving (any, for nil): one being built, or that failed, to
// take its place.
func pendingOf(goldens []*envv1alpha1.Golden, serving *envv1alpha1.Golden) *envv1alpha1.Golden {
	var pending *envv1alpha1.Golden
	for _, g := range goldens {
		if goldenPhase(g) != envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY && !dropped(g) && (serving == nil || newer(g, serving)) &&
			(pending == nil || newer(g, pending)) {
			pending = g
		}
	}
	return pending
}

func newer(a, b *envv1alpha1.Golden) bool {
	return a.GetMetadata().GetCreateTime().AsTime().After(b.GetMetadata().GetCreateTime().AsTime())
}

// warmImageLook is a warmImageLookKind record: when an image of a
// project's WarmImages was last resolved on a target, the golden that look
// wanted, and why it could not be made, if so.
type warmImageLook struct {
	At      time.Time `json:"at"`
	Want    string    `json:"want,omitempty"`
	Message string    `json:"message,omitempty"`
}

// lost reports whether the golden the look wanted is gone, neither serving
// nor among mine: one that failed, deleted to be built again once its
// backoff passed (retryGolden), which the next look makes again.
func (l warmImageLook) lost(serving *envv1alpha1.Golden, mine []*envv1alpha1.Golden) bool {
	return l.Want != "" && l.Want != serving.GetMetadata().GetName() &&
		!slices.ContainsFunc(mine, func(g *envv1alpha1.Golden) bool { return g.GetMetadata().GetName() == l.Want })
}

func warmImageLookKey(project, target, key string) store.Key {
	return store.Key{Kind: warmImageLookKind, Project: project, Name: target + "/" + key}
}

// wantedImage is an image and add-on set the WarmImages of a project list:
// the first WarmImage by name that lists it.
type wantedImage struct {
	w      *envv1alpha1.WarmImage
	addons []string
	key    string
}

// keepWarmImages keeps the images the WarmImages of the projects placed
// on t list warm there (keepWarmImage), each image and add-on set once
// however many list it, and lets go of the goldens of one none lists any
// more, and the records of its looks. Only an error of the store is
// returned at once; one of the target waits, the rest going on.
func (s *Server) keepWarmImages(ctx context.Context, t *targetsv1alpha1.Target, set settings) error {
	target := t.GetMetadata().GetName()
	placements, err := listTyped[*targetsv1alpha1.Placement](ctx, s, registry.Placement, "")
	if err != nil {
		return err
	}
	wanted := map[string]wantedImage{}
	for _, pl := range placements {
		if pl.GetMetadata().GetDeleteTime() != nil || !declares(pl.GetSpec(), target) {
			continue
		}
		project := pl.GetMetadata().GetName()
		images, err := listTyped[*envv1alpha1.WarmImage](ctx, s, registry.WarmImage, project)
		if err != nil {
			return err
		}
		slices.SortFunc(images, func(a, b *envv1alpha1.WarmImage) int {
			return strings.Compare(a.GetMetadata().GetName(), b.GetMetadata().GetName())
		})
		for _, w := range images {
			if w.GetMetadata().GetDeleteTime() != nil {
				continue
			}
			for _, addons := range warmImageSets(w) {
				key := warmImageKey(w.GetSpec().GetImage(), w.GetSpec().GetImageBuild(), addons)
				if _, ok := wanted[project+"/"+key]; !ok {
					wanted[project+"/"+key] = wantedImage{w: w, addons: addons, key: key}
				}
			}
		}
	}
	goldens, err := listTyped[*envv1alpha1.Golden](ctx, s, registry.Golden, "")
	if err != nil {
		return err
	}
	held := map[string][]*envv1alpha1.Golden{}
	var all []*envv1alpha1.Golden
	for _, g := range goldens {
		meta := g.GetMetadata()
		if meta.GetLabels()[warmImageLabel] == "" || g.GetSpec().GetTarget() != target || meta.GetDeleteTime() != nil {
			continue
		}
		for _, k := range goldenKeys(g) {
			id := meta.GetProject() + "/" + k
			held[id] = append(held[id], g)
		}
		all = append(all, g)
	}
	// The keys each golden kept is kept for, by its project and name.
	keep := map[string][]string{}
	var waiting error
	for _, id := range slices.Sorted(maps.Keys(wanted)) {
		kept, err := s.keepWarmImage(ctx, t, set, wanted[id], held[id])
		if err != nil {
			if !errors.Is(err, controller.ErrWaiting) {
				return err
			}
			if waiting == nil {
				waiting = err
			}
		}
		for _, g := range kept {
			name := g.GetMetadata().GetProject() + "/" + g.GetMetadata().GetName()
			keep[name] = append(keep[name], wanted[id].key)
		}
	}
	var drop []*envv1alpha1.Golden
	for _, g := range all {
		keys, kept := keep[g.GetMetadata().GetProject()+"/"+g.GetMetadata().GetName()]
		if !kept {
			drop = append(drop, g)
			continue
		}
		// One no longer kept for a key serves no box asking for that one.
		if err := s.keepGoldenKeys(ctx, g, keys); err != nil {
			return err
		}
	}
	if err := s.dropWarm(ctx, drop); err != nil {
		return err
	}
	return cmp.Or(s.deleteWarmImageLooks(ctx, target, func(project, key string) bool {
		_, ok := wanted[project+"/"+key]
		return ok
	}), waiting)
}

// deleteWarmImageLooks deletes the records of the looks at images on
// target but those keep says to keep, by their project and key; nil keeps
// none, as for a target that goes.
func (s *Server) deleteWarmImageLooks(ctx context.Context, target string, keep func(project, key string) bool) error {
	looks, _, err := s.store.List(ctx, store.ListOptions{Kind: warmImageLookKind})
	if err != nil {
		return err
	}
	for _, o := range looks {
		at, key, _ := strings.Cut(o.Name, "/")
		if at == target && (keep == nil || !keep(o.Project, key)) {
			if err := s.deleteRecord(ctx, o.Key); err != nil {
				return err
			}
		}
	}
	return nil
}

// goldenKeys are the images and add-on sets (warmImageKey) the golden is
// kept warm for: two WarmImages whose tags name the same image share it.
func goldenKeys(g *envv1alpha1.Golden) []string {
	v := g.GetMetadata().GetAnnotations()[warmImageKeyAnnotation]
	if v == "" {
		return nil
	}
	return strings.Split(v, ",")
}

// keepGoldenKeys makes keys the golden's, in order, unless they are.
func (s *Server) keepGoldenKeys(ctx context.Context, g *envv1alpha1.Golden, keys []string) error {
	keys = slices.Compact(slices.Sorted(slices.Values(keys)))
	if slices.Equal(goldenKeys(g), keys) {
		return nil
	}
	_, err := s.editGolden(ctx, g, func(g *envv1alpha1.Golden) bool {
		if slices.Equal(goldenKeys(g), keys) {
			return false
		}
		g.Metadata.Annotations[warmImageKeyAnnotation] = strings.Join(keys, ",")
		return true
	})
	return err
}

// editGolden applies edit to the golden as stored, its annotations and
// labels made, and writes it if edit says it changed it, again when
// another writer wrote it meanwhile. It returns the golden as written, or
// as read when nothing changed.
func (s *Server) editGolden(ctx context.Context, g *envv1alpha1.Golden, edit func(*envv1alpha1.Golden) bool) (*envv1alpha1.Golden, error) {
	for range maxRetries {
		g = proto.Clone(g).(*envv1alpha1.Golden)
		if g.Metadata.Annotations == nil {
			g.Metadata.Annotations = map[string]string{}
		}
		if g.Metadata.Labels == nil {
			g.Metadata.Labels = map[string]string{}
		}
		if !edit(g) {
			return g, nil
		}
		res, err := s.backend(registry.Golden).Apply(s.system(ctx), g)
		if err == nil {
			return res.Object.(*envv1alpha1.Golden), nil
		}
		if connect.CodeOf(err) != connect.CodeAborted {
			return nil, err
		}
		cur, ok, err := s.liveGolden(ctx, g.GetMetadata().GetProject(), g.GetMetadata().GetName())
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, errGoldenGoing
		}
		g = cur
	}
	return nil, errors.New("too many writers of a golden")
}

// keepWarmImage keeps one image and add-on set, wi, warm on t, mine being
// its goldens there, and returns the goldens to keep: the one serving and
// the one being built to take its place. Once each warm_settle, and at
// once while it holds none, it resolves what the image is now: a tag, or
// a FROM of its build, that moved is built again at once; one older than
// warm_max_age is built again within warm_off_peak. The golden it held
// serves until the new one is ready. Nothing is let go while the target
// does not answer.
func (s *Server) keepWarmImage(ctx context.Context, t *targetsv1alpha1.Target, set settings, wi wantedImage, mine []*envv1alpha1.Golden) ([]*envv1alpha1.Golden, error) {
	target, project := t.GetMetadata().GetName(), wi.w.GetMetadata().GetProject()
	serving := newestReady(mine)
	pending := pendingOf(mine, serving)
	building := pending != nil && goldenPhase(pending) != envv1alpha1.GoldenPhase_GOLDEN_PHASE_FAILED
	lookKey := warmImageLookKey(project, target, wi.key)
	var look warmImageLook
	if _, err := s.getRecord(ctx, lookKey, &look); err != nil {
		return mine, err
	}
	now := s.clock.Now()
	if !building && (serving == nil || now.Sub(look.At) >= set.warmSettle || look.lost(serving, mine)) {
		want, msg, err := s.wantWarmImage(ctx, t, set, wi, serving)
		if err != nil {
			return mine, fmt.Errorf("warm image %s/%s on %s: %w: %w", project, wi.w.GetMetadata().GetName(), target, controller.ErrWaiting, err)
		}
		next := warmImageLook{At: now.UTC(), Message: msg}
		if want != nil {
			next.Want = want.GetMetadata().GetName()
		}
		if err := s.putRecord(ctx, lookKey, next); err != nil {
			return mine, err
		}
		if msg != look.Message {
			s.enqueueWarmImages(ctx, project)
		}
		switch {
		case want == nil:
		case goldenPhase(want) == envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY:
			serving, pending = want, nil
		case serving == nil || want.GetMetadata().GetName() != serving.GetMetadata().GetName():
			pending = want
		}
	}
	var kept []*envv1alpha1.Golden
	for _, g := range []*envv1alpha1.Golden{serving, pending} {
		if g != nil {
			kept = append(kept, g)
		}
	}
	return kept, nil
}

// wantWarmImage resolves what the image of wi is on t now and makes its
// golden, unless serving is of the same: a new tag or FROM is another
// golden, and so is serving aged past warm_max_age within warm_off_peak.
// The first of an image is the golden a box asking for it on demand makes
// (boxImageGolden), so one of them builds it; one built again for a FROM
// or for age is a golden of its own. It returns the golden, kept warm, or
// nil and why for an image that cannot be made.
func (s *Server) wantWarmImage(ctx context.Context, t *targetsv1alpha1.Target, set settings, wi wantedImage, serving *envv1alpha1.Golden) (*envv1alpha1.Golden, string, error) {
	target, spec := t.GetMetadata().GetName(), wi.w.GetSpec()
	p, err := s.providerFor(target)
	if err != nil {
		return nil, "", err
	}
	req := devcontainer.Request{Target: target, Image: spec.GetImage(), Addons: wi.addons}
	if b := spec.GetImageBuild(); b != nil {
		req.Build = &devcontainer.Build{Dockerfile: b.GetDockerfile(), Files: b.GetFiles()}
	}
	img, err := s.cfg.Resolver.Image(ctx, p, req)
	if errors.Is(err, devcontainer.ErrUnresolvable) {
		return nil, devcontainer.Reason(err), nil
	}
	if err != nil {
		return nil, "", err
	}
	inputs, parts := boxImageInputs(target, img)
	var froms []string
	if req.Build != nil {
		// A build's own hash does not move with the images its FROMs name.
		if froms, err = fromDigests(ctx, p, req.Build.Dockerfile); err != nil {
			return nil, "", err
		}
	}
	from := strings.Join(froms, " ")
	epoch := ""
	if serving != nil && proto.Equal(serving.GetSpec().GetBoxImage(), inputs) && serving.GetMetadata().GetAnnotations()[warmImageFromAnnotation] == from {
		expired := serving.GetMetadata().GetCreateTime().AsTime().Add(set.warmMaxAge)
		if !s.clock.Now().After(expired) || !set.warmOffPeak.contains(s.clock.Now()) {
			return serving, "", nil
		}
		// Told apart by when its predecessor expired, which every look
		// reads the same.
		epoch = expired.UTC().Format(time.RFC3339)
	}
	hash := inputHash(parts...)
	name := goldenName("img", hash)
	if epoch != "" || req.Build != nil && serving != nil {
		hash = inputHash(append(append([]string{"warm-image", epoch}, parts...), froms...)...)
		name = goldenName("wimg", hash)
	} else if req.Build != nil {
		// A build's golden kept before, for other FROMs, is not this one.
		g, ok, err := s.liveGolden(ctx, wi.w.GetMetadata().GetProject(), name)
		if err != nil {
			return nil, "", err
		}
		if was, kept := g.GetMetadata().GetAnnotations()[warmImageFromAnnotation]; ok && kept && was != from {
			hash = inputHash(append(append([]string{"warm-image", epoch}, parts...), froms...)...)
			name = goldenName("wimg", hash)
		}
	}
	marks := map[string]string{warmImageEpochAnnotation: epoch, warmImageFromAnnotation: from}
	g, err := s.ensureGoldenMeta(ctx, wi.w.GetMetadata().GetProject(), name, &envv1alpha1.GoldenSpec{
		Target: target, InputHash: hash, Inputs: &envv1alpha1.GoldenSpec_BoxImage{BoxImage: inputs},
	}, buildSpec{Image: &req, Env: img.Env}, map[string]string{warmImageLabel: wi.w.GetMetadata().GetName()},
		map[string]string{warmImageKeyAnnotation: wi.key, warmImageEpochAnnotation: epoch, warmImageFromAnnotation: from})
	if err != nil {
		return nil, "", err
	}
	if g, err = s.adoptWarmImage(ctx, g, wi.w.GetMetadata().GetName(), wi.key, marks); err != nil {
		return nil, "", err
	}
	if goldenPhase(g) == envv1alpha1.GoldenPhase_GOLDEN_PHASE_UNSPECIFIED {
		s.log.Info("building a warm image", "project", wi.w.GetMetadata().GetProject(), "warm_image", wi.w.GetMetadata().GetName(),
			"target", target, "addons", addonSetKey(wi.addons), "golden", name)
	}
	return g, "", nil
}

// adoptWarmImage makes g, a golden of a WarmImage's image, one the warm
// controller keeps for key: a golden a box made on demand, one of another
// key of the same image, or one it let go and is listed again, takes key
// and the marks it lacks, and is no longer let go.
func (s *Server) adoptWarmImage(ctx context.Context, g *envv1alpha1.Golden, warmImage, key string, marks map[string]string) (*envv1alpha1.Golden, error) {
	return s.editGolden(ctx, g, func(g *envv1alpha1.Golden) bool {
		changed := dropped(g)
		delete(g.Metadata.Annotations, warmDroppedAnnotation)
		if _, ok := g.Metadata.Labels[warmImageLabel]; !ok {
			g.Metadata.Labels[warmImageLabel], changed = warmImage, true
		}
		if keys := goldenKeys(g); !slices.Contains(keys, key) {
			keys = slices.Sorted(slices.Values(append(keys, key)))
			g.Metadata.Annotations[warmImageKeyAnnotation], changed = strings.Join(keys, ","), true
		}
		for k, v := range marks {
			if _, ok := g.Metadata.Annotations[k]; !ok {
				g.Metadata.Annotations[k], changed = v, true
			}
		}
		return changed
	})
}

// fromDigests are the digests of the images the Dockerfile's FROMs and
// COPY --froms name, each as "<ref>@<digest>", or "<ref>@missing" for one
// its registry does not hold, which fails the build. One naming an earlier
// stage (by name or index), scratch, or a build argument names no image
// here.
func fromDigests(ctx context.Context, p provider.Provider, dockerfile string) ([]string, error) {
	var out []string
	stages := map[string]bool{"scratch": true}
	resolve := func(ref string) error {
		if stages[strings.ToLower(ref)] || strings.Contains(ref, "$") {
			return nil
		}
		if _, err := strconv.Atoi(ref); err == nil {
			return nil
		}
		cfg, err := p.ResolveImage(ctx, ref)
		switch {
		case errors.Is(err, provider.ErrNotFound):
			out = append(out, ref+"@missing")
		case err != nil:
			return err
		default:
			out = append(out, ref+"@"+cfg.Digest)
		}
		return nil
	}
	for _, line := range dockerfileInstructions(dockerfile) {
		f := strings.Fields(line)
		if len(f) < 2 {
			continue
		}
		switch {
		case strings.EqualFold(f[0], "FROM"):
			args := f[1:]
			for len(args) > 0 && strings.HasPrefix(args[0], "--") {
				args = args[1:]
			}
			if len(args) == 0 {
				continue
			}
			if err := resolve(args[0]); err != nil {
				return nil, err
			}
			if len(args) >= 3 && strings.EqualFold(args[1], "AS") {
				stages[strings.ToLower(args[2])] = true
			}
		case strings.EqualFold(f[0], "COPY"):
			for _, a := range f[1:] {
				ref, ok := strings.CutPrefix(a, "--from=")
				if !strings.HasPrefix(a, "--") {
					break
				}
				if ok {
					if err := resolve(ref); err != nil {
						return nil, err
					}
				}
			}
		}
	}
	return out, nil
}

// dockerfileInstructions are the Dockerfile's instructions, each on one
// line: a line ending in its escape character (a backslash, or what an
// escape parser directive names) joined to the next, and comments
// dropped.
func dockerfileInstructions(dockerfile string) []string {
	lines := strings.Split(strings.ReplaceAll(dockerfile, "\r\n", "\n"), "\n")
	escape := `\`
	for _, l := range lines {
		d, ok := strings.CutPrefix(strings.TrimSpace(l), "#")
		k, v, isDirective := strings.Cut(d, "=")
		if !ok || !isDirective || strings.ContainsAny(strings.TrimSpace(k), " \t") {
			break
		}
		if strings.EqualFold(strings.TrimSpace(k), "escape") {
			escape = strings.TrimSpace(v)
		}
	}
	var out []string
	cur := ""
	for _, l := range lines {
		if strings.HasPrefix(strings.TrimSpace(l), "#") {
			continue
		}
		t := strings.TrimRight(l, " \t")
		if escape != "" && strings.HasSuffix(t, escape) {
			cur += strings.TrimSuffix(t, escape) + " "
			continue
		}
		out = append(out, cur+l)
		cur = ""
	}
	if cur != "" {
		out = append(out, cur)
	}
	return out
}

// enqueueWarmImages queues the project's WarmImages on the warm image
// controller, which writes their status.
func (s *Server) enqueueWarmImages(ctx context.Context, project string) {
	for _, k := range s.keysIn(ctx, registry.WarmImage, project) {
		enqueue(s.warmImageCtrl, k)
	}
}

// reconcileWarmImage writes what the WarmImage holds on each target its
// project's Placement declares into its status, from the goldens the warm
// controller keeps there and its last looks; none for a project placed
// nowhere, which is not Ready.
func (s *Server) reconcileWarmImage(ctx context.Context, key controller.Key) error {
	w, ok, err := getTyped[*envv1alpha1.WarmImage](ctx, s, registry.WarmImage, resource.Key{Project: key.Project, Name: key.Name})
	if err != nil || !ok || w.GetMetadata().GetDeleteTime() != nil {
		return err
	}
	var declared []string
	pl, ok, err := getTyped[*targetsv1alpha1.Placement](ctx, s, registry.Placement, resource.Key{Name: key.Project})
	if err != nil {
		return err
	}
	if ok && pl.GetMetadata().GetDeleteTime() == nil {
		declared = declaredTargets(pl.GetSpec())
	}
	goldens, err := listTyped[*envv1alpha1.Golden](ctx, s, registry.Golden, key.Project)
	if err != nil {
		return err
	}
	st := proto.Clone(w.GetStatus()).(*envv1alpha1.WarmImageStatus)
	if st == nil {
		st = &envv1alpha1.WarmImageStatus{}
	}
	st.ObservedGeneration = w.GetMetadata().GetGeneration()
	st.Targets = nil
	var missing []string
	for _, target := range slices.Sorted(slices.Values(declared)) {
		for _, addons := range warmImageSets(w) {
			k := warmImageKey(w.GetSpec().GetImage(), w.GetSpec().GetImageBuild(), addons)
			mine := warmImageGoldens(goldens, target, k)
			e := &envv1alpha1.WarmImageTarget{Target: target, Addons: addons}
			if g := newestReady(mine); g != nil {
				e.Golden, e.BuiltTime = g.GetMetadata().GetName(), g.GetMetadata().GetCreateTime()
			} else {
				missing = append(missing, fmt.Sprintf("%s [%s]", target, addonSetKey(addons)))
			}
			var look warmImageLook
			if _, err := s.getRecord(ctx, warmImageLookKey(key.Project, target, k), &look); err != nil {
				return err
			}
			e.Message = look.Message
			if pending := pendingOf(mine, newestReady(mine)); pending != nil {
				e.Next = pending.GetMetadata().GetName()
				if goldenPhase(pending) == envv1alpha1.GoldenPhase_GOLDEN_PHASE_FAILED {
					msg, err := s.failedGoldenMessage(ctx, pending)
					if err != nil {
						return err
					}
					e.Message = "its image did not build: " + msg
				}
			}
			st.Targets = append(st.Targets, e)
		}
	}
	ready := &metav1.Condition{Type: WarmImageReady, Status: metav1.ConditionStatus_CONDITION_STATUS_TRUE, Reason: "Built", ObservedGeneration: st.ObservedGeneration}
	switch {
	case len(declared) == 0:
		ready.Status, ready.Reason, ready.Message = metav1.ConditionStatus_CONDITION_STATUS_FALSE, "Unplaced", "its project is placed on no target"
	case len(missing) > 0:
		ready.Status, ready.Reason = metav1.ConditionStatus_CONDITION_STATUS_FALSE, "Building"
		ready.Message = "not built yet on " + strings.Join(missing, ", ")
	}
	st.Conditions = conditions.Set(st.GetConditions(), ready, s.clock.Now())
	if proto.Equal(st, w.GetStatus()) {
		return nil
	}
	return s.updateStatus(ctx, registry.WarmImage, w, st)
}

// boxImageInputs are a resolved box image's inputs, and the parts its
// input hash is made of.
func boxImageInputs(target string, img devcontainer.Image) (*envv1alpha1.BoxImageInputs, []string) {
	inputs := &envv1alpha1.BoxImageInputs{BaseImageDigest: img.BaseImageDigest, DevcontainerHash: img.DevcontainerHash, BuildHash: img.BuildHash, Addons: img.Addons}
	if img.BuildHash != "" {
		// Its own build, add-ons and all, is the image.
		return inputs, append([]string{"box-image-build", target, img.BuildHash}, img.Addons...)
	}
	return inputs, append([]string{"box-image", target, img.BaseImageDigest, img.DevcontainerHash}, img.Addons...)
}
