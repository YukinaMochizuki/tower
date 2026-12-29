package apiserver

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/conditions"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/quantity"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/resource"
	"github.com/YukinaMochizuki/tower/internal/controller"
	"github.com/YukinaMochizuki/tower/internal/devcontainer"
	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/provider/hangar"
)

// A box's conditions, all the box controller's.
const (
	BoxImageBuilt   = "ImageBuilt"
	BoxMaterialized = "Materialized"
	// BoxSetUp says whether its devcontainer's setup steps all passed; one
	// that did not leaves the box READY, with a warning here.
	BoxSetUp = "SetUp"
	// BoxDevcontainerFellBack, true, says its image is the one to fall
	// back to, its devcontainer's being one tower could not make, and why.
	BoxDevcontainerFellBack = "DevcontainerFellBack"
	BoxReady                = "Ready"
	stoppedIdle             = "Idle"
	stoppedRequested        = "Requested"
	// materializedAnnotation marks an instance whose checkouts are made.
	materializedAnnotation = registry.Domain + "/materialized"
	// secretFilesAnnotation is the start of an instance's run its box's
	// secret files were written in (runOf).
	secretFilesAnnotation = registry.Domain + "/secret-files"
	// setupAnnotation is the warnings of its devcontainer's setup steps
	// that did not pass, if any.
	setupAnnotation = registry.Domain + "/setup-warnings"
	// setupStartedAnnotation and setupEndedAnnotation are when its
	// devcontainer's setup steps started and ended, RFC 3339.
	setupStartedAnnotation = registry.Domain + "/setup-started"
	setupEndedAnnotation   = registry.Domain + "/setup-ended"
)

// errMirrorNotFetched waits for a repository's mirror on the target.
var errMirrorNotFetched = fmt.Errorf("the repository's mirror is not fetched yet: %w", provider.ErrUnavailable)

// boxState is the status a reconcile of a box builds, written once.
type boxState struct {
	s  *Server
	st *envv1alpha1.BoxStatus
	// idleStop says the reconcile decided to stop the box for idleness, at
	// its use epoch idleEpoch: the status is written only if the box was
	// not used since (commitIdleStop).
	idleStop  bool
	idleEpoch uint64
}

func (b boxState) cond(typ string, ok bool, reason, msg string) {
	c := &metav1.Condition{Type: typ, Status: metav1.ConditionStatus_CONDITION_STATUS_FALSE, Reason: reason, Message: msg, ObservedGeneration: b.st.GetObservedGeneration()}
	if ok {
		c.Status = metav1.ConditionStatus_CONDITION_STATUS_TRUE
	}
	b.st.Conditions = conditions.Set(slices.Clone(b.st.GetConditions()), c, b.s.clock.Now())
}

// not puts the box in phase, not ready for reason.
func (b boxState) not(phase envv1alpha1.BoxPhase, reason, msg string) {
	b.st.Phase = phase
	b.cond(BoxReady, false, reason, msg)
}

func (s *Server) reconcileBox(ctx context.Context, key controller.Key) error {
	box, ok, err := getTyped[*envv1alpha1.Box](ctx, s, registry.Box, resource.Key{Project: key.Project, Name: key.Name})
	if err != nil {
		return err
	}
	if !ok || box.GetMetadata().GetDeleteTime() != nil {
		s.forgetBoxFetches(key)
		return nil
	}
	st := proto.Clone(box.GetStatus()).(*envv1alpha1.BoxStatus)
	if st == nil {
		st = &envv1alpha1.BoxStatus{}
	}
	st.ObservedGeneration = box.GetMetadata().GetGeneration()
	bs := &boxState{s: s, st: st}
	waitErr := s.boxSteps(ctx, key, box, bs)
	if err := s.followDevcontainerGolden(ctx, key, box, bs); err != nil && waitErr == nil {
		waitErr = err
	}
	write := func() error { return s.updateStatus(ctx, registry.Box, box, st) }
	if !bs.idleStop {
		if err := write(); err != nil {
			return err
		}
		return waitErr
	}
	if hook := s.beforeIdleStop.Load(); hook != nil {
		(*hook)(key)
	}
	stopped, err := s.commitIdleStop(key, bs.idleEpoch, write)
	if err != nil {
		return err
	}
	if !stopped {
		// Used as it was decided: decided again from what it is now.
		s.boxCtrl.Enqueue(key)
		return nil
	}
	s.log.Info("stopping a box unused for its target's idle_stop_after", "project", key.Project, "box", key.Name)
	return waitErr
}

// boxSteps brings the box along as far as it can go now, saying in bs
// where it is; its error is one to retry.
func (s *Server) boxSteps(ctx context.Context, key controller.Key, box *envv1alpha1.Box, bs *boxState) error {
	st, spec := bs.st, box.GetSpec()
	if st.Phase == envv1alpha1.BoxPhase_BOX_PHASE_UNSPECIFIED {
		st.Phase = envv1alpha1.BoxPhase_BOX_PHASE_PENDING
	}
	// Where it runs is decided once: a placement changed later moves only
	// boxes made after.
	var target *targetsv1alpha1.Target
	if st.Target == "" {
		t, reason, err := s.placedTarget(ctx, key.Project, spec.GetWorkstream())
		if err != nil {
			return err
		}
		if t == nil {
			bs.not(envv1alpha1.BoxPhase_BOX_PHASE_UNPLACED, "Unplaced", reason)
			return nil
		}
		target, st.Target = t, t.GetMetadata().GetName()
	} else {
		t, live, err := s.liveTarget(ctx, st.Target)
		if err != nil {
			return err
		}
		if !live {
			bs.not(envv1alpha1.BoxPhase_BOX_PHASE_FAILED, "TargetGone", fmt.Sprintf("its target %q is gone", st.Target))
			return nil
		}
		target = t
	}
	// Refused before anything is built for it, and looked at again once the
	// target has a GPU (boxesWaitingForGPU).
	if spec.GetGpu() != nil && st.ImageGolden == "" && st.Instance == "" {
		why, err := s.gpuRefusal(ctx, target)
		if err != nil {
			return err
		}
		if why != "" {
			bs.not(envv1alpha1.BoxPhase_BOX_PHASE_FAILED, boxNoGPU, why)
			return nil
		}
	}
	p, err := s.providerFor(st.Target)
	if err != nil {
		bs.cond(BoxReady, false, "TargetUnavailable", err.Error())
		return fmt.Errorf("box %s: %w: %w", key, controller.ErrWaiting, err)
	}

	// Its image.
	if st.ImageGolden == "" {
		name, reason, why, err := s.boxImageGolden(ctx, p, key.Project, st.Target, spec, fellBack(st))
		if errors.Is(err, devcontainer.ErrCommitMissing) && !s.fetchedSince(boxRepository(key, spec), st.Target, askBox+key.Name) {
			// The mirror is behind what its repository's status says, or was
			// lost and made again: resolved again once a fetch asked for now
			// has ended, which brings the box back. One that still lacks the
			// commit then fails, below, and asks for no other.
			msg := unresolvableMessage(err) + "; waiting for its mirror to be fetched"
			bs.cond(BoxImageBuilt, false, "WaitingForFetch", msg)
			bs.not(envv1alpha1.BoxPhase_BOX_PHASE_PENDING, "WaitingForFetch", msg)
			return nil
		}
		if err == nil || (errors.Is(err, devcontainer.ErrUnresolvable) && !errors.Is(err, devcontainer.ErrCommitMissing)) {
			s.forgetBoxFetches(key)
		}
		if errors.Is(err, devcontainer.ErrUnresolvable) {
			// Resolved again at its next reconcile, as the repository may
			// have changed.
			msg := unresolvableMessage(err)
			bs.cond(BoxImageBuilt, false, "Unresolvable", msg)
			bs.not(envv1alpha1.BoxPhase_BOX_PHASE_FAILED, "DevcontainerUnresolvable", msg)
			return nil
		}
		if err != nil {
			// Retried, and said meanwhile: a registry that errors, or a
			// target that does not answer, otherwise keeps a box PENDING
			// with no reason anyone outside tower's log can read.
			bs.cond(BoxReady, false, "ImageUnresolved", "resolving its image, retried: "+err.Error())
			return err
		}
		if name == "" {
			bs.not(envv1alpha1.BoxPhase_BOX_PHASE_PENDING, reason, "")
			return nil
		}
		if why != "" {
			bs.cond(BoxDevcontainerFellBack, true, "Unresolvable", why)
		}
		st.ImageGolden = name
	}
	img, ok, err := s.liveGolden(ctx, key.Project, st.ImageGolden)
	if err != nil {
		return err
	}
	if !ok {
		// Pruned, or deleted to be built again, before the box ran:
		// resolve it again.
		st.ImageGolden = ""
		bs.not(envv1alpha1.BoxPhase_BOX_PHASE_PENDING, "ImageGoldenGone", "its image golden is gone; it is resolved again")
		return fmt.Errorf("box %s: its image golden is gone; resolving it again: %w", key, controller.ErrWaiting)
	}
	switch goldenPhase(img) {
	case envv1alpha1.GoldenPhase_GOLDEN_PHASE_FAILED:
		msg, err := s.failedGoldenMessage(ctx, img)
		if err != nil {
			return err
		}
		// Its devcontainer's image did not build: as workstream does, the
		// image to fall back to, saying why.
		if img.GetSpec().GetBoxImage().GetDevcontainerHash() != "" && s.fallbackImage(spec) != "" && !fellBack(st) {
			name, reason, _, err := s.boxImageGolden(ctx, p, key.Project, st.Target, spec, true)
			if err != nil && !errors.Is(err, devcontainer.ErrUnresolvable) {
				return err
			}
			if err == nil && name != "" {
				bs.cond(BoxDevcontainerFellBack, true, "BuildFailed", buildFailedMessage(st.ImageGolden, msg))
				st.DevcontainerGolden, st.ImageGolden = st.ImageGolden, name
				bs.not(envv1alpha1.BoxPhase_BOX_PHASE_BUILDING, "Building", "the image it falls back to is being built")
				return fmt.Errorf("box %s: falling back: %w", key, controller.ErrWaiting)
			}
			if err == nil {
				bs.not(envv1alpha1.BoxPhase_BOX_PHASE_PENDING, reason, "")
				return nil
			}
			msg += "; and " + devcontainer.Reason(err)
		}
		bs.cond(BoxImageBuilt, false, "BuildFailed", msg)
		bs.not(envv1alpha1.BoxPhase_BOX_PHASE_FAILED, "ImageBuildFailed", msg)
		return nil
	case envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY:
		bs.cond(BoxImageBuilt, true, "Built", "")
	default:
		bs.cond(BoxImageBuilt, false, "Building", "")
		bs.not(envv1alpha1.BoxPhase_BOX_PHASE_BUILDING, "Building", "its image is being built")
		return nil
	}
	// An image found to lack a command the box requires fails it, before
	// anything is made of it when that was found before. Looked up only on
	// the way to the box's first materialization: a box that got there
	// had what it requires.
	commands := len(spec.GetRequireCommands()) > 0 && !conditions.IsTrue(st.GetConditions(), BoxMaterialized)
	if commands {
		if done, err := s.boxCommandsGate(ctx, key, box, img, p, target, bs); done || err != nil {
			return err
		}
	}

	// Its instance.
	name := childName("box", key.Name)
	in, ok, err := getTyped[*envv1alpha1.Instance](ctx, s, registry.Instance, resource.Key{Project: key.Project, Name: name})
	if err != nil {
		return err
	}
	if ok && !owns(registry.Box, box, in) {
		// An earlier box's of the same name, which goes with it.
		bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "Starting", "an earlier box's instance is still going")
		return nil
	}
	if ok && in.GetMetadata().GetDeleteTime() != nil {
		// Deleted to be made again, of another image (retryBoxImage).
		bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "Starting", "its instance is going, to be made again")
		return nil
	}
	if ok && in.GetStatus().GetPhase() == envv1alpha1.InstancePhase_INSTANCE_PHASE_GONE {
		if _, err := s.backend(registry.Instance).Delete(s.system(ctx), resource.Key{Project: key.Project, Name: name}, nil); err != nil && !isNotFound(err) {
			return err
		}
		s.log.Warn("a box's instance vanished from its target; making it again", "project", key.Project, "box", key.Name, "target", st.Target)
		bs.cond(BoxMaterialized, false, "InstanceGone", "its instance vanished from the target; it is made again")
		bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "InstanceGone", "its instance vanished from the target; it is made again")
		return nil
	}
	if !ok {
		return s.makeBoxInstance(ctx, key, box, p, target, img, name, bs)
	}
	// A checkout still running would go on in the instance made next, which
	// it finds by name.
	_, checkingOut := s.jobs.lastError(materializeJob(key))
	if in.GetSpec().GetImage() != img.GetStatus().GetArtifact() && in.GetMetadata().GetAnnotations()[materializedAnnotation] != "true" &&
		in.GetStatus().GetPhase() != envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING && !checkingOut {
		// Its golden was built again before it ran, and its image may be
		// gone (healGoldens). It holds nothing, as read.
		rv := in.GetMetadata().GetResourceVersion()
		if _, err := s.backend(registry.Instance).Delete(s.system(ctx), resource.Key{Project: key.Project, Name: name}, &rv); err != nil && !isNotFound(err) {
			return err
		}
		s.log.Info("a box's image was built again before its instance ran; making the instance of it", "project", key.Project, "box", key.Name, "golden", st.ImageGolden)
		bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "Starting", "its instance is going, to be made of its image as built again")
		return nil
	}
	st.Instance, st.Alias = name, boxAlias(box)
	st.Disks = boxDiskStatus(in)
	// Its tailnet as its spec asks now, applied to its instance as it runs
	// (docs/decisions/tailnet.md).
	if in, err = s.syncInstanceTailnet(ctx, in, spec.GetTailnet()); err != nil {
		return err
	}
	if spec.GetTailnet() == nil {
		st.Conditions = dropTailnetJoined(st.GetConditions())
	}
	if in, err = s.syncBoxLimits(ctx, target, box, in); err != nil {
		return err
	}

	boosted, err := s.boostActivity(ctx, key)
	if err != nil {
		return err
	}
	s.activitySeen(key, in.GetStatus().GetProcessesRunning()+in.GetStatus().GetStreamsOpen()+boosted)

	// Whether it runs.
	desired, reason := envv1alpha1.RunState_RUN_STATE_RUNNING, ""
	switch {
	case spec.GetRunState() == envv1alpha1.RunState_RUN_STATE_STOPPED:
		desired, reason = envv1alpha1.RunState_RUN_STATE_STOPPED, stoppedRequested
	case st.StoppedReason == stoppedIdle:
		desired, reason = envv1alpha1.RunState_RUN_STATE_STOPPED, stoppedIdle
	case st.Phase == envv1alpha1.BoxPhase_BOX_PHASE_READY:
		if idle, epoch := s.idle(key, box, in, target); idle {
			// Decided here, written by reconcileBox unless the box is used
			// meanwhile; its instance stops on the next reconcile.
			st.StoppedReason, bs.idleStop, bs.idleEpoch = stoppedIdle, true, epoch
			bs.cond(BoxReady, false, "Stopping", "stopping: "+stoppedIdle)
			return nil
		}
	}
	st.StoppedReason = reason
	if desired == envv1alpha1.RunState_RUN_STATE_STOPPED && in.GetSpec().GetRunState() != desired {
		// What its boost's ended processes changed reaches it before it
		// stops.
		done, err := s.writeBackBeforeStop(ctx, key)
		if err != nil {
			return err
		}
		if !done {
			bs.cond(BoxReady, false, "Stopping", "stopping: its boosted processes' changes are written back first")
			return fmt.Errorf("box %s: its boosted processes' changes are written back before it stops: %w", key, controller.ErrWaiting)
		}
	}
	if in.GetSpec().GetRunState() != desired {
		if err := s.setRunState(ctx, in, desired, target); err != nil {
			return err
		}
	}
	phase := in.GetStatus().GetPhase()
	if phase != envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING {
		// Its secret files are written, and its kernel limits raised,
		// again when it next runs, whatever the start time its provider
		// reports then.
		for _, a := range []string{secretFilesAnnotation, kernelLimitsAnnotation} {
			if in.GetMetadata().GetAnnotations()[a] == "" {
				continue
			}
			if err := s.annotateInstance(ctx, key.Project, in.GetMetadata().GetName(), a, ""); err != nil {
				return err
			}
		}
	}
	if desired == envv1alpha1.RunState_RUN_STATE_STOPPED {
		if phase == envv1alpha1.InstancePhase_INSTANCE_PHASE_STOPPED {
			st.Phase = envv1alpha1.BoxPhase_BOX_PHASE_STOPPED
		}
		bs.cond(BoxReady, false, "Stopped", "stopped: "+reason)
		return nil
	}
	switch phase {
	case envv1alpha1.InstancePhase_INSTANCE_PHASE_FAILED:
		msg := conditions.Find(in.GetStatus().GetConditions(), "Ready").GetMessage()
		bs.not(envv1alpha1.BoxPhase_BOX_PHASE_FAILED, "InstanceFailed", msg)
		return nil
	case envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING:
	default:
		if msg, ok := waitingForRoom(in); ok {
			bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, provider.ReasonWaitingForRoom, "waiting for room on its node: "+msg)
			return nil
		}
		bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "Starting", "its instance is starting")
		return nil
	}
	// The commands it requires, looked up in the first box of its image
	// that asks for them, before anything runs in it.
	if unchecked := uncheckedCommands(img, spec.GetRequireCommands()); commands && len(unchecked) > 0 {
		s.lookUpBoxCommands(key, box, in, img, p, bs, unchecked)
		return nil
	}
	// Its tailnet, which holds nothing back.
	if err := s.boxTailnet(ctx, key, box, in, p, bs); err != nil {
		return err
	}
	// Its secret files, at each start, before anything runs in it.
	if len(spec.GetSecretFiles()) > 0 && in.GetMetadata().GetAnnotations()[secretFilesAnnotation] != runOf(in) {
		return s.writeSecretFiles(ctx, key, box, in, p, bs)
	}
	// Its kernel limits, at each start, before its checkouts.
	if kernelLimitsDue(target, in) {
		if next, err := s.boxKernelLimits(ctx, key, box, in, p, bs); err != nil || !next {
			return err
		}
	} else if raisesKernelLimits(target) {
		ok, reason, msg := kernelLimitsCondition(in)
		bs.cond(BoxKernelLimits, ok, reason, msg)
	}
	if in.GetMetadata().GetAnnotations()[materializedAnnotation] != "true" {
		return s.materializeBox(ctx, key, box, in, p, bs)
	}
	bs.cond(BoxMaterialized, true, "Materialized", "")
	if w := in.GetMetadata().GetAnnotations()[setupAnnotation]; w != "" {
		bs.cond(BoxSetUp, false, "SetupFailed", w)
	} else {
		bs.cond(BoxSetUp, true, "SetUp", "")
	}
	if st.Phase != envv1alpha1.BoxPhase_BOX_PHASE_READY {
		if err := s.boxOpened(ctx, key, spec); err != nil {
			return err
		}
	}
	st.Phase = envv1alpha1.BoxPhase_BOX_PHASE_READY
	bs.cond(BoxReady, true, "Ready", "")
	return nil
}

// boxDiskStatus is how the disks of a box's instance in grow, as the
// instance was made to (its spec's disk_growth, which tower set from its
// target's settings), with their sizes as its provider last reported them;
// none for an instance whose disks do not grow. Only hangar's provider
// grows disks, so the check interval is hangar's.
func boxDiskStatus(in *envv1alpha1.Instance) []*envv1alpha1.BoxDisk {
	g := in.GetSpec().GetDiskGrowth()
	if g == nil {
		return nil
	}
	disk := func(path, start, reported, max, threshold, step string) *envv1alpha1.BoxDisk {
		d := &envv1alpha1.BoxDisk{
			Path: path, Size: reported, Threshold: threshold, Step: step,
			Max: atLeastQuantity(max, cmp.Or(reported, start)), CheckInterval: durationpb.New(hangar.GrowthCheckEvery),
		}
		if reported == "" {
			d.Size, d.SizeIsStart = start, true
		}
		return d
	}
	st := in.GetStatus()
	out := []*envv1alpha1.BoxDisk{disk(hangar.WorkspaceDir, in.GetSpec().GetResources().GetDisk(), st.GetWorkspaceDisk(), g.GetWorkspaceMax(), g.GetThreshold(), g.GetStep())}
	if g.GetRoot() != "" {
		// As the provider asks hangar to grow it: an instance written before
		// the root had its own grows as /workspace.
		out = append(out, disk("/", g.GetRoot(), st.GetRootDisk(), g.GetRootMax(), cmp.Or(g.GetRootThreshold(), g.GetThreshold()), cmp.Or(g.GetRootStep(), g.GetStep())))
	}
	return out
}

// atLeastQuantity is q, or min where min is the larger quantity: hangar
// takes a max under a disk's size as the size.
func atLeastQuantity(q, min string) string {
	qb, qerr := quantity.Bytes(q)
	mb, merr := quantity.Bytes(min)
	if qerr == nil && merr == nil && mb > qb {
		return min
	}
	return q
}

// waitingForRoom gives the target's words, and true, while the instance is
// asked to run and waits for room on its target, as its provider reported
// of its spec as it is (provider.ReasonWaitingForRoom).
func waitingForRoom(in *envv1alpha1.Instance) (string, bool) {
	r := conditions.Find(in.GetStatus().GetConditions(), "Ready")
	if in.GetSpec().GetRunState() == envv1alpha1.RunState_RUN_STATE_STOPPED || r.GetReason() != provider.ReasonWaitingForRoom ||
		r.GetObservedGeneration() != in.GetMetadata().GetGeneration() {
		return "", false
	}
	return r.GetMessage(), true
}

// boxImageGolden resolves the box's image and makes its Golden, shared by
// every box of the same inputs, returning its name; "" with a reason while
// what it is resolved from is not there yet.
//
// useFallback asks for the image to fall back to whatever the
// devcontainer; why, when set, is why the image is that. A box of an image
// a WarmImage keeps warm is made of its golden there, as it is.
func (s *Server) boxImageGolden(ctx context.Context, p provider.Provider, project, target string, spec *envv1alpha1.BoxSpec, useFallback bool) (name, reason, why string, err error) {
	if warm, err := s.boxWarmImage(ctx, project, target, spec); err != nil || warm != "" {
		return warm, "", "", err
	}
	return s.resolveBoxImageGolden(ctx, p, project, target, spec, useFallback)
}

// resolveBoxImageGolden is boxImageGolden of the image as it resolves
// now, whatever a WarmImage keeps of it.
func (s *Server) resolveBoxImageGolden(ctx context.Context, p provider.Provider, project, target string, spec *envv1alpha1.BoxSpec, useFallback bool) (name, reason, why string, err error) {
	r, reason, err := s.resolveBoxImage(ctx, p, project, target, spec, useFallback)
	if err != nil || reason != "" {
		return "", reason, "", err
	}
	_, err = s.ensureGolden(ctx, project, r.name, &envv1alpha1.GoldenSpec{
		Target: target, InputHash: r.hash, Inputs: &envv1alpha1.GoldenSpec_BoxImage{BoxImage: r.inputs},
	}, buildSpec{Image: &r.req, Env: r.img.Env}, nil)
	if err != nil {
		return "", "", "", err
	}
	return r.name, "", r.img.FellBack, nil
}

// boxImage is a box's image as it resolves: the golden of its inputs, by
// name, there or not, and what that is made with.
type boxImage struct {
	name, hash string
	inputs     *envv1alpha1.BoxImageInputs
	req        devcontainer.Request
	img        devcontainer.Image
}

// resolveBoxImage resolves the box's image and makes nothing; a reason
// while what it is resolved from is not there yet.
func (s *Server) resolveBoxImage(ctx context.Context, p provider.Provider, project, target string, spec *envv1alpha1.BoxSpec, useFallback bool) (r boxImage, reason string, err error) {
	req := devcontainer.Request{Target: target, Image: spec.GetImage(), FallbackImage: s.fallbackImage(spec), UseFallback: useFallback, Addons: spec.GetAddons()}
	if b := spec.GetImageBuild(); b != nil {
		req.Build = &devcontainer.Build{Dockerfile: b.GetDockerfile(), Files: b.GetFiles()}
	}
	if req.Image == "" && req.Build == nil {
		first := spec.GetCheckouts()[0]
		repo, ok, err := getTyped[*envv1alpha1.Repository](ctx, s, registry.Repository, resource.Key{Project: project, Name: first.GetRepository()})
		if err != nil {
			return boxImage{}, "", err
		}
		if !ok {
			return boxImage{}, "RepositoryMissing", nil
		}
		head := mirrorHead(repo, target)
		if head == "" {
			s.fetchNow(controller.Key{Project: project, Name: first.GetRepository()}, target)
			return boxImage{}, "WaitingForMirror", nil
		}
		req.Mirror, req.Commit = mirrorName(project, first.GetRepository()), head
		if first.GetRef() != "" {
			req.Commit = first.GetRef()
		}
	}
	img, err := s.cfg.Resolver.Image(ctx, p, req)
	if err != nil {
		return boxImage{}, "", err
	}
	// Built from the commit read, not from a branch read again later.
	if img.Commit != "" {
		req.Commit = img.Commit
	}
	inputs, parts := boxImageInputs(target, img)
	hash := inputHash(parts...)
	return boxImage{name: goldenName("img", hash), hash: hash, inputs: inputs, req: req, img: img}, "", nil
}

// boxRepository is the repository a box's devcontainer is read from: its
// first checkout's.
func boxRepository(key controller.Key, spec *envv1alpha1.BoxSpec) controller.Key {
	return controller.Key{Project: key.Project, Name: spec.GetCheckouts()[0].GetRepository()}
}

// followDevcontainerGolden keeps a box that fell back from its
// devcontainer's image, which did not build, saying where that image is,
// and asks for it while it is not built: its golden is built again when
// its backoff passes or a retry is asked for (RetryBox), deleted and made
// again here as a box of the devcontainer would make it, so that a box
// made after is made of it. The box itself stays on its image.
func (s *Server) followDevcontainerGolden(ctx context.Context, key controller.Key, box *envv1alpha1.Box, bs *boxState) error {
	st := bs.st
	name := st.GetDevcontainerGolden()
	if name == "" || !fellBack(st) {
		return nil
	}
	g, ok, err := s.liveGolden(ctx, key.Project, name)
	if err != nil {
		return err
	}
	if !ok {
		// Nothing new is made on a target being deleted.
		if _, live, err := s.liveTarget(ctx, st.Target); err != nil || !live {
			return err
		}
		p, err := s.providerFor(st.Target)
		if err != nil {
			return fmt.Errorf("box %s: %w: %w", key, controller.ErrWaiting, err)
		}
		made, _, why, err := s.boxImageGolden(ctx, p, key.Project, st.Target, box.GetSpec(), false)
		if err == nil {
			s.forgetBoxFetches(key)
		}
		switch {
		case errors.Is(err, devcontainer.ErrCommitMissing) && !s.fetchedSince(boxRepository(key, box.GetSpec()), st.Target, askBox+key.Name):
			// Its mirror lacks the commit: asked again once it is fetched.
			return nil
		case errors.Is(err, devcontainer.ErrUnresolvable):
			// The repository changed since: no image of its devcontainer to
			// wait for. A box made now says why.
			st.DevcontainerGolden = ""
			return nil
		case err != nil:
			return err
		case made == "":
			// Its repository's mirror is not there yet, whose change brings
			// the box back.
			return nil
		case why != "":
			st.DevcontainerGolden = ""
			return nil
		}
		st.DevcontainerGolden = made
		bs.cond(BoxDevcontainerFellBack, true, "Rebuilding", rebuildingMessage(made))
		return nil
	}
	switch goldenPhase(g) {
	case envv1alpha1.GoldenPhase_GOLDEN_PHASE_FAILED:
		msg, err := s.failedGoldenMessage(ctx, g)
		if err != nil {
			return err
		}
		bs.cond(BoxDevcontainerFellBack, true, "BuildFailed", buildFailedMessage(name, msg))
	case envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY:
		st.DevcontainerGolden = ""
		bs.cond(BoxDevcontainerFellBack, true, "BuiltSince", fmt.Sprintf(
			"its devcontainer's image did not build when the box was made, and is built since (golden %s): a box made now is made of it; this one stays on the image it fell back to", name))
	default:
		bs.cond(BoxDevcontainerFellBack, true, "Rebuilding", rebuildingMessage(name))
	}
	return nil
}

// buildFailedMessage is what a box that fell back from the golden of its
// devcontainer's image, which failed, says: msg is the golden's failure,
// with when it failed and is built again.
func buildFailedMessage(golden, msg string) string {
	return fmt.Sprintf("its devcontainer's image did not build (golden %s): %s", golden, msg)
}

func rebuildingMessage(golden string) string {
	return fmt.Sprintf("its devcontainer's image did not build, and is being built again (golden %s): a box made now is made of it once built", golden)
}

// fellBack says the box's image is the fallback, not its devcontainer's.
func fellBack(st *envv1alpha1.BoxStatus) bool {
	return conditions.Find(st.GetConditions(), BoxDevcontainerFellBack).GetStatus() == metav1.ConditionStatus_CONDITION_STATUS_TRUE
}

// makeBoxInstance makes the box's instance (boxInstanceSpec).
func (s *Server) makeBoxInstance(ctx context.Context, key controller.Key, box *envv1alpha1.Box, p provider.Provider, target *targetsv1alpha1.Target, img *envv1alpha1.Golden, name string, bs *boxState) error {
	st, spec := bs.st, box.GetSpec()
	if spec.GetGpu() != nil {
		// A GPU gone since the box was let through, as one lent to a VM, may
		// come back: the box waits (boxesWaitingForGPU).
		why, err := s.gpuRefusal(ctx, target)
		if err != nil {
			return err
		}
		if why != "" {
			bs.not(envv1alpha1.BoxPhase_BOX_PHASE_PENDING, boxNoGPU, why)
			return nil
		}
	}
	is, warm, err := s.boxInstanceSpec(ctx, key, box, p, target, img, spec.GetResources(), "")
	if errors.Is(err, errImageEnv) {
		bs.cond(BoxReady, false, "ImageUnresolved", "reading its image's environment, retried: "+strings.TrimPrefix(err.Error(), errImageEnv.Error()+": "))
	}
	if err != nil {
		return err
	}
	is.Alias, is.RunState = boxAlias(box), envv1alpha1.RunState_RUN_STATE_RUNNING
	// The box's own: its boost and a warm golden's builder, which
	// boxInstanceSpec and boxDisks make too, reserve all of their memory.
	is.MemoryReserved = boxMemoryReserved(target, is.GetResources().GetMemory())
	// The box's own node and GPUs: never its boost's, which boxInstanceSpec
	// makes too.
	if tn := spec.GetTailnet(); tn != nil {
		is.Tailnet = proto.Clone(tn).(*envv1alpha1.Tailnet)
	}
	is.Gpu = proto.CloneOf(spec.GetGpu())
	if spec.GetRunState() == envv1alpha1.RunState_RUN_STATE_STOPPED {
		is.RunState = envv1alpha1.RunState_RUN_STATE_STOPPED
	}
	_, err = s.backend(registry.Instance).Create(s.system(ctx), &envv1alpha1.Instance{
		Metadata: &metav1.ObjectMeta{Project: key.Project, Name: name, OwnerReferences: []*metav1.OwnerReference{ownedBy(registry.Box, box)}},
		Spec:     is,
	})
	if err != nil && connect.CodeOf(err) != connect.CodeAlreadyExists {
		return err
	}
	st.Instance, st.WarmGolden, st.Alias = name, warm, boxAlias(box)
	bs.cond(BoxMaterialized, false, "Creating", "")
	bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "Starting", "its instance is being made")
	return nil
}

// errImageEnv is an error reading the environment of a box's image.
var errImageEnv = errors.New("reading its image's environment")

// boxInstanceSpec is the spec of an instance of the box's, of resources,
// the box's own or its boost's: from its image img, with its disk cloned
// from its first repository's warm golden, its disks as its target grows
// them (boxDisks), its caches in /workspace (boxEnv), on its workstream's
// network. The warm golden is warm when it is still ready (a boost's is
// its box's), else the newest ready one (readyWarm), else none. The
// caller names it there (alias) and says whether it runs. It returns the
// warm golden, "" for none, and records the goldens' use; an error
// reading the image's environment is errImageEnv.
func (s *Server) boxInstanceSpec(ctx context.Context, key controller.Key, box *envv1alpha1.Box, p provider.Provider, target *targetsv1alpha1.Target, img *envv1alpha1.Golden, resources *envv1alpha1.Resources, warm string) (*envv1alpha1.InstanceSpec, string, error) {
	spec, tname := box.GetSpec(), target.GetMetadata().GetName()
	if warm != "" {
		g, ok, err := s.liveGolden(ctx, key.Project, warm)
		if err != nil {
			return nil, "", err
		}
		if !ok || goldenPhase(g) != envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY || dropped(g) ||
			g.GetSpec().GetTarget() != tname || g.GetSpec().GetParent() != img.GetMetadata().GetName() {
			warm = ""
		}
	}
	if cs := spec.GetCheckouts(); len(cs) > 0 && warm == "" {
		var err error
		if warm, err = s.readyWarm(ctx, key.Project, cs[0].GetRepository(), tname, img.GetMetadata().GetName()); err != nil {
			return nil, "", err
		}
	}
	// Its devcontainer's containerEnv, recorded with its image's build.
	var build buildSpec
	if _, err := s.getRecord(ctx, goldenBuildKey(key.Project, img.GetMetadata().GetName()), &build); err != nil {
		return nil, "", err
	}
	env, err := imageBoxEnv(ctx, p, img.GetStatus().GetArtifact(), build.Env)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", errImageEnv, err)
	}
	// Recorded before the instance names them, so pruning, which reads the
	// use, never takes a golden an instance is about to be made of; and only
	// once the image is read: the box controller watches goldens, so a write
	// on an attempt that fails would retry it at once, never backing off.
	for _, g := range []string{img.GetMetadata().GetName(), warm} {
		if g == "" {
			continue
		}
		if err := s.goldenUsed(ctx, key.Project, g); err != nil {
			return nil, "", err
		}
	}
	res, growth := boxDisks(target, resources)
	return &envv1alpha1.InstanceSpec{
		Target: tname, Kind: envv1alpha1.InstanceKind_INSTANCE_KIND_CONTAINER, Image: img.GetStatus().GetArtifact(),
		DiskGolden: warm, Network: spec.GetWorkstream(), Resources: res, DiskGrowth: growth, Env: env,
	}, warm, nil
}

// readyWarm is the repository's newest ready warm golden on target made on
// the image golden parent, "" if none: a box of another image takes the
// slow path, since a disk cloned from it would not match its image.
func (s *Server) readyWarm(ctx context.Context, project, repo, target, parent string) (string, error) {
	goldens, err := listTyped[*envv1alpha1.Golden](ctx, s, registry.Golden, project)
	if err != nil {
		return "", err
	}
	var best *envv1alpha1.Golden
	for _, g := range goldens {
		if g.GetMetadata().GetLabels()[warmLabel] != repo || goldenPhase(g) != envv1alpha1.GoldenPhase_GOLDEN_PHASE_READY ||
			g.GetMetadata().GetDeleteTime() != nil || dropped(g) ||
			g.GetSpec().GetTarget() != target || g.GetSpec().GetParent() != parent {
			continue
		}
		if best == nil || g.GetMetadata().GetCreateTime().AsTime().After(best.GetMetadata().GetCreateTime().AsTime()) {
			best = g
		}
	}
	if best == nil {
		return "", nil
	}
	return best.GetMetadata().GetName(), nil
}

// materializeBox checks the box's repositories out in its running
// instance. A box not cloned from a warm golden runs no pre-build: it
// starts without one, and a build that fails never fails it
// (docs/decisions/devcontainers.md).
func (s *Server) materializeBox(ctx context.Context, key controller.Key, box *envv1alpha1.Box, in *envv1alpha1.Instance, p provider.Provider, bs *boxState) error {
	job := materializeJob(key)
	step := boxStep(key, box, in, "materialize")
	g, err := s.stepGate(ctx, job, step)
	switch {
	case err != nil:
		return err
	case g.Waiting != nil:
		bs.cond(BoxMaterialized, false, "Waiting", g.Waiting.Error())
		bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "Starting", g.Waiting.Error())
		return fmt.Errorf("box %s: %w: %w", key, controller.ErrWaiting, g.Waiting)
	case g.Failed != "":
		bs.cond(BoxMaterialized, false, "CheckoutFailed", g.Failed)
		bs.not(envv1alpha1.BoxPhase_BOX_PHASE_FAILED, "CheckoutFailed", g.Failed)
		return nil
	}
	bs.cond(BoxMaterialized, false, "CheckingOut", "")
	bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "Starting", "its repositories are being checked out")
	if g.Running {
		return nil
	}
	target := bs.st.GetTarget()
	ref := provider.Instance{Project: key.Project, Name: in.GetMetadata().GetName()}
	s.startJob(target, job, s.boxCtrl, key, func(ctx context.Context) error {
		if done, err := s.instanceMarked(ctx, key.Project, ref.Name, materializedAnnotation); err != nil || done {
			return err
		}
		if err := s.materializeInstance(ctx, p, key, box, ref, target, false); err != nil {
			return err
		}
		if err := s.annotateInstance(ctx, key.Project, ref.Name, materializedAnnotation, "true"); err != nil {
			return err
		}
		return s.stepPassed(ctx, step)
	})
	return nil
}

// materializeInstance checks the box's repositories out in ref, an
// instance of the box's on target, its own or its boost, and runs its
// devcontainer's setup steps there; timed, as for a boost, marks the
// instance with the commit checked out and when the steps started and
// ended, as a boost's status says them.
func (s *Server) materializeInstance(ctx context.Context, p provider.Provider, key controller.Key, box *envv1alpha1.Box, ref provider.Instance, target string, timed bool) error {
	checkouts := box.GetSpec().GetCheckouts()
	var first string
	for i, c := range checkouts {
		repo, ok, err := getTyped[*envv1alpha1.Repository](ctx, s, registry.Repository, resource.Key{Project: key.Project, Name: c.GetRepository()})
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("repository %q is gone: %w", c.GetRepository(), provider.ErrFailed)
		}
		if mirrorHead(repo, target) == "" {
			s.fetchNow(controller.Key{Project: key.Project, Name: c.GetRepository()}, target)
			return errMirrorNotFetched
		}
		dir := "/workspace"
		if i > 0 {
			dir = "/repos/" + c.GetRepository()
		}
		commit, err := p.Checkout(ctx, ref, mirrorName(key.Project, c.GetRepository()), c.GetRef(), dir)
		if err != nil {
			return err
		}
		if i == 0 {
			first = commit
			if err := s.mustRun(ctx, p, ref, nil, dir, excludeCaches...); err != nil {
				return err
			}
			// Before the baseline, which would hold what it removes. A box
			// whose clean fails still works, with what its golden left.
			if err := s.mustRun(ctx, p, ref, nil, dir, cleanStale...); err != nil {
				s.log.Warn("removing what a box's warm golden left that its commit does not track failed", "project", key.Project,
					"box", key.Name, "error", err)
			}
			if !timed && s.targetHasBoosts(ctx, target) {
				// The box's baseline: its files as its warm golden and its
				// checkout made them, before its setup steps write, which a
				// boost made of the same golden holds too. A sync to a boost
				// it never synced to sends what the box touched since.
				if code, _, msg, err := guestRun(ctx, p, ref, "boost-baseline", "--dir", workspace); err != nil || code != 0 {
					s.log.Warn("taking a box's baseline failed; its first sync to each boost sends all its files", "project", key.Project,
						"box", key.Name, "error", err, "stderr", msg)
				}
			}
		}
	}
	if err := s.mustRun(ctx, p, ref, nil, "/", adoptToolDirs...); err != nil {
		return err
	}
	if len(checkouts) == 0 {
		return nil
	}
	mark := func(k string) error {
		if !timed {
			return nil
		}
		return s.annotateInstance(ctx, key.Project, ref.Name, k, s.clock.Now().UTC().Format(time.RFC3339Nano))
	}
	if timed {
		// A boost's: the base its first sync sends what changed since.
		if err := s.annotateInstance(ctx, key.Project, ref.Name, checkoutCommitAnnotation, first); err != nil {
			return err
		}
	}
	if err := mark(setupStartedAnnotation); err != nil {
		return err
	}
	// A boost's steps run once: boost_start_timeout is four of them at
	// their bound (docs/decisions/boost.md).
	if err := s.setUpBox(ctx, p, key, box, ref, mirrorName(key.Project, checkouts[0].GetRepository()), first, !timed); err != nil {
		return err
	}
	return mark(setupEndedAnnotation)
}

// materializeJob is the job that makes the box's checkouts.
func materializeJob(key controller.Key) string { return "materialize/" + key.String() }

// boxStep is one of the box's instance steps, in its instance's run.
func boxStep(key controller.Key, box *envv1alpha1.Box, in *envv1alpha1.Instance, name string) stepRef {
	return newStepRef("box", key.Project, key.Name, name, in.GetMetadata().GetUid()+"/"+runOf(in), box.GetMetadata().GetGeneration())
}

// fallbackImage is what a box of a repository without a devcontainer is
// made of: its own fallback_image, else tower's default.
func (s *Server) fallbackImage(spec *envv1alpha1.BoxSpec) string {
	if f := spec.GetFallbackImage(); f != "" {
		return f
	}
	return s.cfg.DefaultBoxImage
}

// setupStepTimeout is how long one of a devcontainer's setup steps may
// run: workstream's default for a box operation
// (WORKSTREAM_BOX_OP_TIMEOUT_MS).
const setupStepTimeout = 3 * time.Minute

// unresolvableMessage is an ErrUnresolvable's reason, for people.
func unresolvableMessage(err error) string { return devcontainer.Reason(err) }

// setUpBox runs the box's devcontainer setup steps in its instance once its
// repositories are checked out, as workstream does: in /workspace, as the
// image's user, with the box's privileged secrets as any command of it
// has them. A step that fails or runs out of time does not fail the box,
// which workstream keeps too: it is recorded on the instance
// (setupAnnotation), quoting the end of its output unless it was given
// secrets, and the box reports it in its SetUp condition. With retry, one
// that ran out of disk runs again while /workspace grows, as a pre-build
// step does (untilItFits).
func (s *Server) setUpBox(ctx context.Context, p provider.Provider, key controller.Key, box *envv1alpha1.Box, ref provider.Instance, mirror, commit string, retry bool) error {
	spec := box.GetSpec()
	// One fallen back is the plain box workstream would make: nothing is
	// set up in it.
	if fellBack(box.GetStatus()) {
		return nil
	}
	req := devcontainer.Request{Target: box.GetStatus().GetTarget(), Mirror: mirror, Commit: commit, Image: spec.GetImage(), FallbackImage: s.fallbackImage(spec)}
	if spec.GetImageBuild() != nil {
		req.Build = &devcontainer.Build{}
	}
	var warnings []string
	steps, err := s.cfg.Resolver.Setup(ctx, p, req)
	switch {
	case errors.Is(err, devcontainer.ErrUnresolvable):
		warnings = append(warnings, "setup: "+unresolvableMessage(err))
	case err != nil:
		return err
	}
	var env map[string]string
	if refs := spec.GetPrivilegedSecrets(); len(refs) > 0 && len(steps) > 0 {
		values, err := openSecretValues(ctx, s, key.Project, refs)
		if err != nil {
			return fmt.Errorf("%w: %w", err, provider.ErrFailed)
		}
		env = map[string]string{}
		for i, r := range refs {
			env[r.GetAs()] = string(values[i])
		}
	}
	retries := 0
	if retry && len(steps) > 0 {
		if retries, err = s.noSpaceRetries(ctx, ref); err != nil {
			return err
		}
	}
	for _, step := range steps {
		warning, err := s.untilItFits(ctx, p, ref, step.Name, retries, func() (string, bool, error) {
			return setupStep(ctx, p, ref, step, env)
		})
		if err != nil {
			return err
		}
		if warning != "" {
			warnings = append(warnings, warning)
		}
	}
	if len(warnings) == 0 {
		return nil
	}
	return s.annotateInstance(ctx, key.Project, ref.Name, setupAnnotation, strings.Join(warnings, "; "))
}

// setupStep runs one of a box's setup steps in its instance, given env: a
// warning if it failed or ran out of time, noSpace if it ran out of disk;
// an error only for what fails the job. The warning quotes the end of its
// output, unless it was given env, which holds secrets it may print.
func setupStep(ctx context.Context, p provider.Provider, ref provider.Instance, step devcontainer.Step, env map[string]string) (warning string, noSpace bool, err error) {
	var out bytes.Buffer
	stepCtx, cancel := context.WithTimeout(ctx, setupStepTimeout)
	defer cancel()
	code, err := p.Exec(stepCtx, provider.ExecRequest{Instance: ref, Command: step.Command, Env: env, Dir: "/workspace", Stdout: &out, Stderr: &out})
	switch {
	case stepCtx.Err() != nil && ctx.Err() == nil:
		return fmt.Sprintf("%s: did not end in %s", step.Name, setupStepTimeout), false, nil
	case transient(err) || ctx.Err() != nil:
		return "", false, err
	case err != nil:
		return fmt.Sprintf("%s: %v", step.Name, err), false, nil
	case code == 0:
		return "", false, nil
	}
	tail := strings.TrimSpace(out.String())
	noSpace = ranOutOfDisk(tail)
	if len(env) > 0 {
		return fmt.Sprintf("%s: exit %d", step.Name, code), noSpace, nil
	}
	if len(tail) > 300 {
		tail = tail[len(tail)-300:]
	}
	return fmt.Sprintf("%s: exit %d: %s", step.Name, code, tail), noSpace, nil
}

// runOf names the run of a running instance: when it started, as its
// provider reports it.
func runOf(in *envv1alpha1.Instance) string {
	if t := in.GetStatus().GetStartTime(); t != nil {
		return t.AsTime().UTC().Format(time.RFC3339Nano)
	}
	return "running"
}

// writeSecretFiles writes the box's secret files into its running
// instance through the provider, then marks the instance with the run they
// were written in: a start of the instance after it writes them again.
// The values are opened for the job alone and go nowhere but the files.
func (s *Server) writeSecretFiles(ctx context.Context, key controller.Key, box *envv1alpha1.Box, in *envv1alpha1.Instance, p provider.Provider, bs *boxState) error {
	job := "secretfiles/" + key.String()
	step := boxStep(key, box, in, "secretfiles")
	g, err := s.stepGate(ctx, job, step)
	switch {
	case err != nil:
		return err
	case g.Waiting != nil:
		bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "Starting", g.Waiting.Error())
		return fmt.Errorf("box %s: %w: %w", key, controller.ErrWaiting, g.Waiting)
	case g.Failed != "":
		bs.not(envv1alpha1.BoxPhase_BOX_PHASE_FAILED, "SecretFilesFailed", g.Failed)
		return nil
	}
	bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "Starting", "its secret files are being written")
	if g.Running {
		return nil
	}
	ref := provider.Instance{Project: key.Project, Name: in.GetMetadata().GetName()}
	run, files := runOf(in), box.GetSpec().GetSecretFiles()
	s.startJob(bs.st.GetTarget(), job, s.boxCtrl, key, func(ctx context.Context) error {
		if err := s.writeSecretFilesIn(ctx, p, key.Project, ref, files); err != nil {
			return err
		}
		if err := s.annotateInstance(ctx, key.Project, ref.Name, secretFilesAnnotation, run); err != nil {
			return err
		}
		return s.stepPassed(ctx, step)
	})
	return nil
}

// boxKernelLimits raises the kernel limits of the box's running instance,
// in a job, once per run of it; next says the box goes on past them now.
// The step failing does not fail the box, which goes on, saying so in its
// KernelLimits condition until the step runs again.
func (s *Server) boxKernelLimits(ctx context.Context, key controller.Key, box *envv1alpha1.Box, in *envv1alpha1.Instance, p provider.Provider, bs *boxState) (next bool, err error) {
	job := "kernellimits/" + key.String()
	step := boxStep(key, box, in, "kernellimits")
	g, err := s.stepGate(ctx, job, step)
	switch {
	case err != nil:
		return false, err
	case g.Waiting != nil:
		bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "Starting", g.Waiting.Error())
		return false, fmt.Errorf("box %s: %w: %w", key, controller.ErrWaiting, g.Waiting)
	case g.Failed != "":
		bs.cond(BoxKernelLimits, false, "NotRaised", g.Failed)
		return true, nil
	}
	bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "Starting", "its kernel limits are being raised")
	if g.Running {
		return false, nil
	}
	ref := provider.Instance{Project: key.Project, Name: in.GetMetadata().GetName()}
	run := runOf(in)
	s.startJob(bs.st.GetTarget(), job, s.boxCtrl, key, func(ctx context.Context) error {
		if err := s.raiseKernelLimitsIn(ctx, p, key.Project, ref, run); err != nil {
			return err
		}
		return s.stepPassed(ctx, step)
	})
	return false, nil
}

// writeSecretFilesIn writes a box's secret files into ref, an instance of
// the box's, its own or its boost. The values are opened for it alone and
// go nowhere but the files.
func (s *Server) writeSecretFilesIn(ctx context.Context, p provider.Provider, project string, ref provider.Instance, files []*envv1alpha1.SecretFile) error {
	values, err := openSecretValues(ctx, s, project, files)
	if err != nil {
		return fmt.Errorf("%w: %w", err, provider.ErrFailed)
	}
	for i, f := range files {
		mode := fs.FileMode(f.GetMode())
		if mode == 0 {
			mode = 0o600
		}
		// The value in memory (provider.SecretsDir), and at its path a
		// link to it, which a disk may hold.
		sum := sha256.Sum256([]byte(f.GetPath()))
		held := provider.SecretsDir + "/" + hex.EncodeToString(sum[:8])
		if err := p.WriteFile(ctx, ref, held, mode, 0, bytes.NewReader(values[i])); err != nil {
			return fmt.Errorf("writing the secret file %s: %w", f.GetPath(), err)
		}
		code, err := p.Exec(ctx, provider.ExecRequest{Instance: ref, Command: []string{
			"sh", "-c", `mkdir -p "$(dirname "$2")" && ln -sfn "$1" "$2"`, "sh", held, f.GetPath(),
		}})
		if err == nil && code != 0 {
			err = fmt.Errorf("exit %d: %w", code, provider.ErrFailed)
		}
		if err != nil {
			return fmt.Errorf("linking the secret file %s: %w", f.GetPath(), err)
		}
	}
	return nil
}

// secretKeyRef names one value of a Secret.
type secretKeyRef interface {
	GetSecret() string
	GetKey() string
}

// openSecretValues opens the values refs name, in their order, each Secret
// once. Its error names a secret or a key, never a value.
func openSecretValues[R secretKeyRef](ctx context.Context, s *Server, project string, refs []R) ([][]byte, error) {
	opened := map[string]map[string][]byte{}
	out := make([][]byte, 0, len(refs))
	for _, ref := range refs {
		data, ok := opened[ref.GetSecret()]
		if !ok {
			var err error
			data, err = s.OpenSecret(s.system(ctx), resource.Key{Project: project, Name: ref.GetSecret()})
			if err != nil {
				return nil, fmt.Errorf("its secret %q cannot be opened: %s", ref.GetSecret(), messageOf(err))
			}
			opened[ref.GetSecret()] = data
		}
		v, ok := data[ref.GetKey()]
		if !ok {
			return nil, fmt.Errorf("its secret %q holds no key %q", ref.GetSecret(), ref.GetKey())
		}
		out = append(out, v)
	}
	return out, nil
}

// instanceMarked reports whether an instance carries one of tower's marks:
// a job whose work an earlier one did finds it done.
func (s *Server) instanceMarked(ctx context.Context, project, name, mark string) (bool, error) {
	in, ok, err := getTyped[*envv1alpha1.Instance](ctx, s, registry.Instance, resource.Key{Project: project, Name: name})
	if err != nil || !ok {
		return false, err
	}
	return in.GetMetadata().GetAnnotations()[mark] == "true", nil
}

// annotateInstance sets one of tower's annotations on an instance.
func (s *Server) annotateInstance(ctx context.Context, project, name, k, v string) error {
	for range maxRetries {
		in, ok, err := getTyped[*envv1alpha1.Instance](ctx, s, registry.Instance, resource.Key{Project: project, Name: name})
		if err != nil || !ok {
			return err
		}
		in = proto.Clone(in).(*envv1alpha1.Instance)
		if in.Metadata.Annotations == nil {
			in.Metadata.Annotations = map[string]string{}
		}
		in.Metadata.Annotations[k] = v
		_, err = s.backend(registry.Instance).Apply(s.system(ctx), in)
		if connect.CodeOf(err) != connect.CodeAborted {
			return err
		}
	}
	return errors.New("too many writers of an instance")
}

// setRunState writes a box's instance's run_state, conditional on the
// instance as read; starting it, also its memory_reserved, as target's
// settings say now (boxMemoryReserved). A boost's or a builder's instance
// is never started through it.
func (s *Server) setRunState(ctx context.Context, in *envv1alpha1.Instance, rs envv1alpha1.RunState, target *targetsv1alpha1.Target) error {
	in = proto.Clone(in).(*envv1alpha1.Instance)
	in.Spec.RunState = rs
	if rs == envv1alpha1.RunState_RUN_STATE_RUNNING {
		// Its reservation as the target's settings say now, which hangar
		// takes as the machine starts: a box made before them, or before
		// they changed, follows them from here.
		in.Spec.MemoryReserved = boxMemoryReserved(target, in.GetSpec().GetResources().GetMemory())
	}
	_, err := s.backend(registry.Instance).Apply(s.system(ctx), in)
	return err
}

// idle reports whether a box has gone unused for its target's
// idle_stop_after, measured from its last use or from when it last became
// ready. A box workstream keeps, one a call is under way in, and one whose
// instance reports a process running or a direct stream open, never is.
func (s *Server) idle(key controller.Key, box *envv1alpha1.Box, in *envv1alpha1.Instance, target *targetsv1alpha1.Target) (bool, uint64) {
	touched, epoch, busy := s.useOf(key)
	if busy || box.GetSpec().GetKeep() || in.GetStatus().GetProcessesRunning() > 0 || in.GetStatus().GetStreamsOpen() > 0 {
		return false, epoch
	}
	var last time.Time
	if t := box.GetStatus().GetLastUseTime(); t != nil {
		last = t.AsTime()
	}
	last = maxTime(last, touched)
	if c := conditions.Find(box.GetStatus().GetConditions(), BoxReady); c.GetLastTransitionTime() != nil {
		last = maxTime(last, c.GetLastTransitionTime().AsTime())
	}
	return !last.IsZero() && s.clock.Since(last) >= settingsOf(target).idleStopAfter, epoch
}

// targetHasBoosts says the target makes boosts: a hangar target's. One not
// read is taken to.
func (s *Server) targetHasBoosts(ctx context.Context, target string) bool {
	t, ok, err := getTyped[*targetsv1alpha1.Target](ctx, s, registry.Target, resource.Key{Name: target})
	return err != nil || !ok || t.GetSpec().GetHangar() != nil
}
