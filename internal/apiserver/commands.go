package apiserver

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"strings"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/resource"
	"github.com/YukinaMochizuki/tower/internal/controller"
	"github.com/YukinaMochizuki/tower/internal/provider"
)

// What a box image golden was found to have on its PATH, and to lack, of
// the commands boxes of it asked for (BoxSpec.require_commands), each a
// comma-separated list, as a look-up that ran in a box of it answered.
const (
	commandsFoundAnnotation   = registry.Domain + "/commands-found"
	commandsLackingAnnotation = registry.Domain + "/commands-lacking"
)

// The reasons a box FAILED for the commands it requires says.
const (
	reasonMissingCommands   = "MissingCommands"
	reasonCommandsUnchecked = "CommandsUnchecked"
)

// lookUpCommands prints each of its arguments but the first that is not a
// command on the PATH of a login shell, one a line, between lines naming
// the first, a marker: the PATH a command workstream runs in the box
// (through bash -lc) finds commands on, apart from what the shell's
// profile prints.
const lookUpCommands = `m=$1; shift; printf '\nbegin-%s\n' "$m"; for c do command -v "$c" >/dev/null 2>&1 || printf '%s\n' "$c"; done; printf 'end-%s\n' "$m"`

// lookUpAnswer is what a look-up's output says is missing, between its
// markers; false when they are not both there, as for a shell that did
// not run it to its end.
func lookUpAnswer(out, marker string) ([]string, bool) {
	_, rest, ok := strings.Cut(out, "\nbegin-"+marker+"\n")
	if !ok {
		return nil, false
	}
	answer, _, ok := strings.Cut(rest, "end-"+marker+"\n")
	if !ok {
		return nil, false
	}
	return strings.Fields(answer), true
}

func annotatedList(g *envv1alpha1.Golden, k string) []string {
	v := g.GetMetadata().GetAnnotations()[k]
	if v == "" {
		return nil
	}
	return strings.Split(v, ",")
}

// lackedCommands are those of required the image golden g was found to
// lack.
func lackedCommands(g *envv1alpha1.Golden, required []string) []string {
	lacking := annotatedList(g, commandsLackingAnnotation)
	var out []string
	for _, c := range required {
		if slices.Contains(lacking, c) {
			out = append(out, c)
		}
	}
	return out
}

// uncheckedCommands are those of required not yet looked up in the image
// golden g.
func uncheckedCommands(g *envv1alpha1.Golden, required []string) []string {
	known := append(annotatedList(g, commandsFoundAnnotation), annotatedList(g, commandsLackingAnnotation)...)
	var out []string
	for _, c := range required {
		if !slices.Contains(known, c) {
			out = append(out, c)
		}
	}
	return out
}

// missingCommandsMessage is why a box of the image golden of the name,
// which lacks the commands lacking, fails.
func missingCommandsMessage(golden string, lacking []string) string {
	return fmt.Sprintf("its image (golden %s) lacks %s, which the box requires (spec.require_commands)", golden, strings.Join(lacking, ", "))
}

// commandsStep is the look-up of the box's required commands in its image
// golden img, as an instance step: its failures are of the box, its
// generation and that image, whatever the run of its instance, so a box
// that fails before its instance is made counts the same failures.
func commandsStep(key controller.Key, box *envv1alpha1.Box, img *envv1alpha1.Golden) stepRef {
	return newStepRef("box", key.Project, key.Name, "commands", img.GetMetadata().GetUid(), box.GetMetadata().GetGeneration())
}

func commandsJob(key controller.Key) string { return "commands/" + key.String() }

// boxCommandsGate keeps a box whose image lacks a command it requires from
// going on, as a failed instance step does (docs/decisions/failures.md):
// FAILED, its instance stopped, until its backoff passes or a retry is
// asked for, when its image is resolved again (retryBoxImage). A box of an
// image already found to lack one fails so before its instance is made.
// done says the box goes no further now.
func (s *Server) boxCommandsGate(ctx context.Context, key controller.Key, box *envv1alpha1.Box, img *envv1alpha1.Golden, p provider.Provider, target *targetsv1alpha1.Target, bs *boxState) (done bool, err error) {
	required := box.GetSpec().GetRequireCommands()
	ref := commandsStep(key, box, img)
	g, err := s.stepGate(ctx, commandsJob(key), ref)
	switch {
	case err != nil:
		return true, err
	case g.Waiting != nil:
		bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "Starting", "its image is looked up for "+strings.Join(required, ", ")+": "+g.Waiting.Error())
		return true, fmt.Errorf("box %s: %w: %w", key, controller.ErrWaiting, g.Waiting)
	case g.Failed != "":
		return true, s.failBoxCommands(ctx, key, img, required, target, bs, g.Failed)
	case g.Running:
		bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "Starting", "its image is looked up for "+strings.Join(required, ", "))
		return true, nil
	}
	lacking := lackedCommands(img, required)
	if len(lacking) == 0 {
		return false, nil
	}
	prior, _, err := s.stepWaiting(ctx, ref)
	if err != nil {
		return true, err
	}
	// Never failed for it, nor retried: an image found to lack one before
	// fails the box at once.
	if prior.Failures == 0 && !prior.Retried {
		b, err := s.stepFailed(ctx, ref, missingCommandsMessage(img.GetMetadata().GetName(), lacking))
		if err != nil {
			return true, err
		}
		return true, s.failBoxCommands(ctx, key, img, required, target, bs, b.message())
	}
	return true, s.retryBoxImage(ctx, key, box, img, p, target, bs, ref, lacking)
}

// retryBoxImage resolves again the image of a box whose image golden img
// lacks commands it requires, lacking, once its backoff passed or a retry
// was asked for: an image fixed under the same name is another golden, of
// which the box is made again, its instance with it (it held nothing yet:
// the look-up runs before anything is checked out or written in it). An
// image that still resolves to img fails the box again at once, with the
// next backoff, nothing started. A WarmImage's golden of the image is
// taken first, as a box made now would be made of it.
func (s *Server) retryBoxImage(ctx context.Context, key controller.Key, box *envv1alpha1.Box, img *envv1alpha1.Golden, p provider.Provider, target *targetsv1alpha1.Target, bs *boxState, ref stepRef, lacking []string) error {
	st, spec := bs.st, box.GetSpec()
	name, err := s.boxWarmImage(ctx, key.Project, st.GetTarget(), spec)
	if err != nil {
		return err
	}
	if name == "" || name == img.GetMetadata().GetName() {
		var reason string
		if name, reason, _, err = s.resolveBoxImageGolden(ctx, p, key.Project, st.GetTarget(), spec, fellBack(st)); err != nil || name == "" {
			bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "Starting", "its image is resolved again: "+cmp.Or(reason, fmt.Sprint(err)))
			return fmt.Errorf("box %s: resolving its image again: %w: %v", key, controller.ErrWaiting, cmp.Or(reason, fmt.Sprint(err)))
		}
	}
	if name == img.GetMetadata().GetName() {
		b, err := s.stepFailed(ctx, ref, missingCommandsMessage(name, lacking))
		if err != nil {
			return err
		}
		return s.failBoxCommands(ctx, key, img, box.GetSpec().GetRequireCommands(), target, bs, b.message())
	}
	if _, err := s.backend(registry.Instance).Delete(s.system(ctx), resource.Key{Project: key.Project, Name: childName("box", key.Name)}, nil); err != nil && !isNotFound(err) {
		return err
	}
	s.log.Info("a box's image lacked a command it requires and resolves to another now; making the box of it",
		"project", key.Project, "box", key.Name, "was", img.GetMetadata().GetName(), "golden", name)
	st.ImageGolden, st.WarmGolden, st.Instance = name, "", ""
	bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "Starting", "its image is resolved again, to golden "+name)
	return nil
}

// failBoxCommands puts the box in FAILED for msg, as MissingCommands while
// its image is known to lack what it requires, and stops its instance.
func (s *Server) failBoxCommands(ctx context.Context, key controller.Key, img *envv1alpha1.Golden, required []string, target *targetsv1alpha1.Target, bs *boxState, msg string) error {
	reason := reasonCommandsUnchecked
	if len(lackedCommands(img, required)) > 0 {
		reason = reasonMissingCommands
	}
	bs.not(envv1alpha1.BoxPhase_BOX_PHASE_FAILED, reason, msg)
	in, ok, err := getTyped[*envv1alpha1.Instance](ctx, s, registry.Instance, resource.Key{Project: key.Project, Name: childName("box", key.Name)})
	if err != nil || !ok || in.GetMetadata().GetDeleteTime() != nil || in.GetSpec().GetRunState() == envv1alpha1.RunState_RUN_STATE_STOPPED {
		return err
	}
	return s.setRunState(ctx, in, envv1alpha1.RunState_RUN_STATE_STOPPED, target)
}

// lookUpBoxCommands looks the box's required commands its image golden img
// was not looked up for, unchecked, up in its running instance, in a job,
// and records on img what the look-up answered. It fails, as a step does,
// when the look-up did not run or the image lacks one; a look-up that did
// not answer records nothing, so the next one looks again.
func (s *Server) lookUpBoxCommands(key controller.Key, box *envv1alpha1.Box, in *envv1alpha1.Instance, img *envv1alpha1.Golden, p provider.Provider, bs *boxState, unchecked []string) {
	bs.not(envv1alpha1.BoxPhase_BOX_PHASE_STARTING, "Starting", "its image is looked up for "+strings.Join(unchecked, ", "))
	ref := provider.Instance{Project: key.Project, Name: in.GetMetadata().GetName()}
	step, golden := commandsStep(key, box, img), img.GetMetadata().GetName()
	s.startJob(bs.st.GetTarget(), commandsJob(key), s.boxCtrl, key, func(ctx context.Context) error {
		var out bytes.Buffer
		marker := rand.Text()
		code, err := p.Exec(ctx, provider.ExecRequest{Instance: ref, Command: append([]string{"sh", "-lc", lookUpCommands, "sh", marker}, unchecked...), Stdout: &out})
		if err != nil {
			return fmt.Errorf("looking its image up for %s: %w", strings.Join(unchecked, ", "), err)
		}
		if code != 0 {
			return fmt.Errorf("looking its image up for %s: sh exited %d: %w", strings.Join(unchecked, ", "), code, provider.ErrFailed)
		}
		missing, ok := lookUpAnswer(out.String(), marker)
		if !ok {
			return fmt.Errorf("looking its image up for %s: the look-up did not answer: %w", strings.Join(unchecked, ", "), provider.ErrFailed)
		}
		var found, lacking []string
		for _, c := range unchecked {
			if slices.Contains(missing, c) {
				lacking = append(lacking, c)
			} else {
				found = append(found, c)
			}
		}
		if err := s.recordCommands(ctx, key.Project, golden, found, lacking); err != nil {
			return err
		}
		if len(lacking) > 0 {
			return fmt.Errorf("%s: %w", missingCommandsMessage(golden, lacking), provider.ErrFailed)
		}
		return s.stepPassed(ctx, step)
	})
}

// recordCommands records that the golden of the name has the commands
// found and lacks those lacking.
func (s *Server) recordCommands(ctx context.Context, project, name string, found, lacking []string) error {
	add := map[string][]string{commandsFoundAnnotation: found, commandsLackingAnnotation: lacking}
	return s.changeCommands(ctx, project, name, func(k string, list []string) []string {
		other := lacking
		if k == commandsLackingAnnotation {
			other = found
		}
		list = slices.DeleteFunc(list, func(c string) bool { return slices.Contains(other, c) })
		for _, c := range add[k] {
			if !slices.Contains(list, c) {
				list = append(list, c)
			}
		}
		return list
	})
}

// changeCommands applies change to each of the golden's lists of commands
// found and lacking, and writes them when that changed one.
func (s *Server) changeCommands(ctx context.Context, project, name string, change func(k string, list []string) []string) error {
	for range maxRetries {
		g, ok, err := getTyped[*envv1alpha1.Golden](ctx, s, registry.Golden, resource.Key{Project: project, Name: name})
		if err != nil || !ok {
			return err
		}
		g = proto.Clone(g).(*envv1alpha1.Golden)
		if g.Metadata.Annotations == nil {
			g.Metadata.Annotations = map[string]string{}
		}
		changed := false
		for _, k := range []string{commandsFoundAnnotation, commandsLackingAnnotation} {
			v := strings.Join(change(k, annotatedList(g, k)), ",")
			if v == g.Metadata.Annotations[k] {
				continue
			}
			changed = true
			if v == "" {
				delete(g.Metadata.Annotations, k)
			} else {
				g.Metadata.Annotations[k] = v
			}
		}
		if !changed {
			return nil
		}
		_, err = s.backend(registry.Golden).Apply(s.system(ctx), g)
		if connect.CodeOf(err) != connect.CodeAborted {
			return err
		}
	}
	return errors.New("too many writers of a golden")
}
