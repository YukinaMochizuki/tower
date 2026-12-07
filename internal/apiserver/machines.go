package apiserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	envv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/environments/v1alpha1"
	metav1 "github.com/YukinaMochizuki/tower/gen/go/tower/meta/v1"
	"github.com/YukinaMochizuki/tower/gen/go/tower/registry"
	targetsv1alpha1 "github.com/YukinaMochizuki/tower/gen/go/tower/targets/v1alpha1"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/conditions"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/quantity"
	"github.com/YukinaMochizuki/tower/internal/apimachinery/resource"
	"github.com/YukinaMochizuki/tower/internal/controller"
	"github.com/YukinaMochizuki/tower/internal/provider"
)

// A machine's conditions, all the machine controller's.
const (
	MachineGoldenBuilt = "GoldenBuilt"
	MachineConfigured  = "Configured"
	MachineReady       = "Ready"
	// MachineResized says whether the machine has the size its spec asks:
	// False while it restarts at it (MachineResizing), while the target
	// has no room for it or refuses it, or for a disk asked to shrink.
	MachineResized = "Resized"
	// MachineResizing is the reason of a machine's Ready and Resized while
	// it restarts at a new size.
	MachineResizing = "Resizing"
	// configuredAnnotation marks an instance whose configure phase has run.
	configuredAnnotation = registry.Domain + "/configured"
	// readyAnnotation is the run of an instance (runOf) its blueprint's
	// ready check passed in.
	readyAnnotation = registry.Domain + "/ready"

	// readyCheckEvery is how long a ready check waits between tries, and
	// defaultReadyTimeout how long it tries for unless its blueprint says:
	// workstream's, which tries 40 times, 5 seconds apart
	// (workstream: src/machine/drivers/ansible-qemu.ts).
	readyCheckEvery     = 5 * time.Second
	defaultReadyTimeout = 40 * readyCheckEvery
)

// machineInputs are the inputs of a blueprint's golden but what its
// repository holds and its epoch, and its golden vars as JSON. A
// blueprint without source or inputs hashes as it did before they were.
func machineInputs(bp *envv1alpha1.Blueprint) (*envv1alpha1.MachineInputs, json.RawMessage, error) {
	vars, err := structJSON(bp.GetGoldenVars())
	if err != nil {
		return nil, nil, err
	}
	parts := []string{bp.GetContent(), string(vars)}
	if s := bp.GetSource(); s != nil {
		parts = append(parts, "source", s.GetPath())
	} else if bp.GetInputs() != nil {
		parts = append(append(parts, "inputs"), trackedPaths(bp)...)
	}
	return &envv1alpha1.MachineInputs{
		BlueprintHash: inputHash(parts...), BaseImage: bp.GetBaseImage(), RunAs: bp.GetRunAs().GetUser(), Repository: blueprintRepository(bp),
	}, vars, nil
}

// machineGoldenHash is the input hash of a machine's golden on target,
// its base image at digest, "" at the image's baseline (baseImageInputs).
// Each of run_as, a repository, an epoch and a digest is hashed only when
// there is one, so a golden of none of them hashes by its blueprint and
// base image's name alone. The commit is not hashed: one that changes
// nothing the golden tracks makes the same one.
func machineGoldenHash(target string, in *envv1alpha1.MachineInputs, digest string) string {
	parts := []string{"machine", target, in.GetBlueprintHash(), in.GetBaseImage()}
	if digest != "" {
		parts = append(parts, "base-image-digest", digest)
	}
	if in.GetRunAs() != "" {
		parts = append(parts, "run-as", in.GetRunAs())
	}
	if in.GetRepository() != "" {
		parts = append(parts, "repository", in.GetRepository(), in.GetFilesHash())
	}
	if in.GetRef() != "" {
		parts = append(parts, "ref", in.GetRef())
	}
	if in.GetEpoch() != "" {
		parts = append(parts, "epoch", in.GetEpoch())
	}
	return inputHash(parts...)
}

func (s *Server) reconcileMachine(ctx context.Context, key controller.Key) error {
	m, ok, err := getTyped[*envv1alpha1.Machine](ctx, s, registry.Machine, resource.Key{Project: key.Project, Name: key.Name})
	if err != nil || !ok || m.GetMetadata().GetDeleteTime() != nil {
		return err
	}
	st := proto.Clone(m.GetStatus()).(*envv1alpha1.MachineStatus)
	if st == nil {
		st = &envv1alpha1.MachineStatus{}
	}
	st.ObservedGeneration = m.GetMetadata().GetGeneration()
	waitErr := s.machineSteps(ctx, key, m, st)
	if err := s.updateStatus(ctx, registry.Machine, m, st); err != nil {
		return err
	}
	return waitErr
}

// machineCond sets one of a machine's conditions in st.
func (s *Server) machineCond(st *envv1alpha1.MachineStatus, typ string, ok bool, reason, msg string) {
	c := &metav1.Condition{Type: typ, Status: metav1.ConditionStatus_CONDITION_STATUS_FALSE, Reason: reason, Message: msg, ObservedGeneration: st.GetObservedGeneration()}
	if ok {
		c.Status = metav1.ConditionStatus_CONDITION_STATUS_TRUE
	}
	st.Conditions = conditions.Set(slices.Clone(st.GetConditions()), c, s.clock.Now())
}

func (s *Server) machineSteps(ctx context.Context, key controller.Key, m *envv1alpha1.Machine, st *envv1alpha1.MachineStatus) error {
	not := func(phase envv1alpha1.MachinePhase, reason, msg string) {
		st.Phase = phase
		s.machineCond(st, MachineReady, false, reason, msg)
	}
	spec := m.GetSpec()
	if st.Phase == envv1alpha1.MachinePhase_MACHINE_PHASE_UNSPECIFIED {
		st.Phase = envv1alpha1.MachinePhase_MACHINE_PHASE_PENDING
	}
	// The target as read, or as placed in this reconcile.
	var target *targetsv1alpha1.Target
	if st.Target == "" {
		t, reason, err := s.placedTarget(ctx, key.Project, spec.GetWorkstream())
		if err != nil {
			return err
		}
		if t == nil {
			not(envv1alpha1.MachinePhase_MACHINE_PHASE_UNPLACED, "Unplaced", reason)
			return nil
		}
		st.Target, target = t.GetMetadata().GetName(), t
	} else if t, live, err := s.liveTarget(ctx, st.Target); err != nil {
		return err
	} else if !live {
		not(envv1alpha1.MachinePhase_MACHINE_PHASE_FAILED, "TargetGone", fmt.Sprintf("its target %q is gone", st.Target))
		return nil
	} else {
		target = t
	}
	p, err := s.providerFor(st.Target)
	if err != nil {
		s.machineCond(st, MachineReady, false, "TargetUnavailable", err.Error())
		return fmt.Errorf("machine %s: %w: %w", key, controller.ErrWaiting, err)
	}

	// Its instance, cloned from its golden: once made, what it was made
	// from stays its golden.
	name := childName("mc", key.Name)
	alias := machineAlias(m)
	in, ok, err := getTyped[*envv1alpha1.Instance](ctx, s, registry.Instance, resource.Key{Project: key.Project, Name: name})
	if err != nil {
		return err
	}
	if ok && !owns(registry.Machine, m, in) {
		not(envv1alpha1.MachinePhase_MACHINE_PHASE_PENDING, "Pending", "an earlier machine's instance is still going")
		return nil
	}
	if ok && in.GetStatus().GetPhase() == envv1alpha1.InstancePhase_INSTANCE_PHASE_GONE {
		if _, err := s.backend(registry.Instance).Delete(s.system(ctx), resource.Key{Project: key.Project, Name: name}, nil); err != nil && !isNotFound(err) {
			return err
		}
		s.log.Warn("a machine's instance vanished from its target; making it again", "project", key.Project, "machine", key.Name)
		not(envv1alpha1.MachinePhase_MACHINE_PHASE_CONFIGURING, "InstanceGone", "its instance vanished from the target; it is made again")
		return nil
	}
	desired := envv1alpha1.RunState_RUN_STATE_RUNNING
	if spec.GetRunState() == envv1alpha1.RunState_RUN_STATE_STOPPED {
		desired = envv1alpha1.RunState_RUN_STATE_STOPPED
	}
	if !ok {
		// A base image its target does not offer is refused here, not as
		// its instance starts; a change of the target's base images looks
		// at it again (machinesWaitingOnTarget).
		if why := s.baseImageRefusal(target, spec.GetBlueprint().GetBaseImage()); why != "" {
			why += "; " + baseImageChecked
			s.machineCond(st, MachineGoldenBuilt, false, machineUnknownBaseImage, why)
			not(envv1alpha1.MachinePhase_MACHINE_PHASE_FAILED, machineUnknownBaseImage, why)
			return nil
		}
		g, err := s.machineGolden(ctx, key, m, st, p, target, not)
		if err != nil || g == nil {
			return err
		}
		// Recorded before the instance names it: see makeBoxInstance.
		if err := s.goldenUsed(ctx, key.Project, st.Golden); err != nil {
			return err
		}
		if spec.GetRef() == "" {
			if err := s.machineBlueprintUsed(ctx, key.Project, st.Target, spec.GetBlueprint(), g.GetSpec().GetMachine()); err != nil {
				return err
			}
		}
		res := withDefaults(envv1alpha1.InstanceKind_INSTANCE_KIND_VM, spec.GetResources())
		_, err = s.backend(registry.Instance).Create(s.system(ctx), &envv1alpha1.Instance{
			Metadata: &metav1.ObjectMeta{Project: key.Project, Name: name, OwnerReferences: []*metav1.OwnerReference{ownedBy(registry.Machine, m)}},
			Spec: &envv1alpha1.InstanceSpec{
				Target: st.Target, Kind: envv1alpha1.InstanceKind_INSTANCE_KIND_VM, Image: spec.GetBlueprint().GetBaseImage(), DiskGolden: st.Golden,
				Network: spec.GetWorkstream(), Alias: alias, ExposePorts: spec.GetBlueprint().GetExposePorts(),
				Resources: res, RunState: desired, MemoryReserved: machineMemoryReserved(target, m, res.GetMemory()),
			},
		})
		if err != nil && connect.CodeOf(err) != connect.CodeAlreadyExists {
			return err
		}
		st.Instance, st.Alias = name, alias
		not(envv1alpha1.MachinePhase_MACHINE_PHASE_CONFIGURING, "Starting", "its instance is being made")
		return nil
	}
	st.Golden = in.GetSpec().GetDiskGolden()
	// The alias the instance has: one made before machines were named by
	// their own names keeps its blueprint's until it is made again.
	st.Instance, st.Alias, st.Address = name, in.GetSpec().GetAlias(), in.GetStatus().GetAddress()
	phase := in.GetStatus().GetPhase()

	// Its size: what the spec asks now goes to the instance, unless the
	// target has no room for it (docs/decisions/machine-resize.md).
	want, shrink := resizeOf(in.GetSpec().GetResources(), spec.GetResources())
	resize := !provider.SameResources(want, in.GetSpec().GetResources())
	noRoom := ""
	if resize {
		running := desired == envv1alpha1.RunState_RUN_STATE_RUNNING && phase == envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING
		if noRoom = hostdRoomFor(target, in.GetSpec().GetResources(), want, running); noRoom != "" {
			resize = false
		}
	}
	if resize || in.GetSpec().GetRunState() != desired {
		updated := proto.Clone(in).(*envv1alpha1.Instance)
		updated.Spec.RunState = desired
		if resize {
			updated.Spec.Resources = want
		}
		// What it reserves as the target's settings say now, taken as it starts
		// again from stopped or restarts at a new size, whose memory its old
		// reservation may be above. A running VM is written to only for one of
		// those, or to stop it, so its reservation never changes on its own,
		// which would restart it.
		if in.GetSpec().GetRunState() == envv1alpha1.RunState_RUN_STATE_STOPPED || resize {
			updated.Spec.MemoryReserved = machineMemoryReserved(target, m, updated.GetSpec().GetResources().GetMemory())
		}
		res, err := s.backend(registry.Instance).Apply(s.system(ctx), updated)
		if err != nil {
			return err
		}
		in = res.Object.(*envv1alpha1.Instance)
	}
	st.Resources, st.StartTime = in.GetStatus().GetResources(), in.GetStatus().GetStartTime()
	resizing := s.resizedCond(st, in, noRoom, shrink)

	if desired == envv1alpha1.RunState_RUN_STATE_STOPPED {
		if phase == envv1alpha1.InstancePhase_INSTANCE_PHASE_STOPPED {
			st.Phase = envv1alpha1.MachinePhase_MACHINE_PHASE_STOPPED
		}
		s.machineCond(st, MachineReady, false, "Stopped", "stopped: "+stoppedRequested)
		return nil
	}
	switch {
	case phase == envv1alpha1.InstancePhase_INSTANCE_PHASE_FAILED:
		not(envv1alpha1.MachinePhase_MACHINE_PHASE_FAILED, "InstanceFailed", conditions.Find(in.GetStatus().GetConditions(), "Ready").GetMessage())
		return nil
	case resizing != "":
		// Restarting at its new size, or about to: what it ran before the
		// restart is not what it is ready as.
		not(envv1alpha1.MachinePhase_MACHINE_PHASE_CONFIGURING, MachineResizing, resizing)
		return nil
	case phase != envv1alpha1.InstancePhase_INSTANCE_PHASE_RUNNING:
		not(envv1alpha1.MachinePhase_MACHINE_PHASE_CONFIGURING, "Starting", "its instance is starting")
		return nil
	}
	s.machineTailnetCond(m, in, st)
	if in.GetMetadata().GetAnnotations()[configuredAnnotation] != "true" {
		return s.configureMachine(ctx, key, m, in, p, st, not)
	}
	s.machineCond(st, MachineConfigured, true, "Configured", "")
	// A change of its tailnet since, which holds nothing back.
	if err := s.machineTailnet(ctx, key, m, in, p, st); err != nil {
		return err
	}
	if m.GetSpec().GetBlueprint().GetReadyCheck() != nil && in.GetMetadata().GetAnnotations()[readyAnnotation] != runOf(in) {
		return s.checkReady(ctx, key, m, in, p, st, not)
	}
	st.Phase = envv1alpha1.MachinePhase_MACHINE_PHASE_READY
	s.machineCond(st, MachineReady, true, "Ready", "")
	return nil
}

// machineStep is one of the machine's instance steps, in its instance's
// run.
func machineStep(key controller.Key, m *envv1alpha1.Machine, in *envv1alpha1.Instance, name string) stepRef {
	return newStepRef("machine", key.Project, key.Name, name, in.GetMetadata().GetUid()+"/"+runOf(in), m.GetMetadata().GetGeneration())
}

// checkReady runs the blueprint's ready check in the machine's instance,
// every readyCheckEvery until it passes or its timeout runs out, then marks
// the instance with the run it passed in: after the next start of the
// instance it is checked again. A check that never passes fails as any
// instance step does (steps.go), with the end of its last output, which
// can quote nothing secret: the check is run without the machine's
// secrets. It runs as the blueprint's run_as user, root without one.
func (s *Server) checkReady(ctx context.Context, key controller.Key, m *envv1alpha1.Machine, in *envv1alpha1.Instance, p provider.Provider, st *envv1alpha1.MachineStatus, not func(envv1alpha1.MachinePhase, string, string)) error {
	run := runOf(in)
	job := "ready/" + key.String()
	step := machineStep(key, m, in, "ready")
	g, err := s.stepGate(ctx, job, step)
	switch {
	case err != nil:
		return err
	case g.Waiting != nil:
		not(envv1alpha1.MachinePhase_MACHINE_PHASE_CONFIGURING, "WaitingForReady", g.Waiting.Error())
		return fmt.Errorf("machine %s: %w: %w", key, controller.ErrWaiting, g.Waiting)
	case g.Failed != "":
		not(envv1alpha1.MachinePhase_MACHINE_PHASE_FAILED, "ReadyCheckFailed", g.Failed)
		return nil
	}
	not(envv1alpha1.MachinePhase_MACHINE_PHASE_CONFIGURING, "WaitingForReady", "its ready check has not passed yet")
	if g.Running {
		return nil
	}
	check := m.GetSpec().GetBlueprint().GetReadyCheck()
	timeout := defaultReadyTimeout
	if check.GetTimeout() != nil {
		timeout = check.GetTimeout().AsDuration()
	}
	ref := provider.Instance{Project: key.Project, Name: in.GetMetadata().GetName()}
	user := m.GetSpec().GetBlueprint().GetRunAs().GetUser()
	s.startJob(st.Target, job, s.machineCtrl, key, func(ctx context.Context) error {
		deadline := s.clock.Now().Add(timeout)
		for {
			var out bytes.Buffer
			code, err := p.Exec(ctx, provider.ExecRequest{Instance: ref, Command: shellAsUser(user, check.GetCommand()), Stdout: &out, Stderr: &out})
			if err != nil {
				return err
			}
			if code == 0 {
				if err := s.annotateInstance(ctx, key.Project, ref.Name, readyAnnotation, run); err != nil {
					return err
				}
				return s.stepPassed(ctx, step)
			}
			if !s.clock.Now().Before(deadline) {
				tail := strings.TrimSpace(out.String())
				if len(tail) > 512 {
					tail = tail[len(tail)-512:]
				}
				return fmt.Errorf("its ready check did not pass in %s; it last exited %d: %s: %w", timeout, code, tail, provider.ErrFailed)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-s.clock.After(readyCheckEvery):
			}
		}
	})
	return nil
}

// configureMachine runs the blueprint's configure phase in the machine's
// own instance, with its own vars and secrets: the playbook's tasks tagged
// configure, which its golden phase skipped (convergeMachine); a playbook
// with none runs nothing here. The secrets' values are
// opened for the one command and given as its environment and, in memory
// in the VM while it runs, as a file of variables (configureSecrets):
// they enter no object, no event and no log. It runs as the blueprint's
// run_as user, which its golden has (convergeMachine), root without one.
func (s *Server) configureMachine(ctx context.Context, key controller.Key, m *envv1alpha1.Machine, in *envv1alpha1.Instance, p provider.Provider, st *envv1alpha1.MachineStatus, not func(envv1alpha1.MachinePhase, string, string)) error {
	job := "configure/" + key.String()
	step := machineStep(key, m, in, "configure")
	g, err := s.stepGate(ctx, job, step)
	switch {
	case err != nil:
		return err
	case g.Waiting != nil:
		not(envv1alpha1.MachinePhase_MACHINE_PHASE_CONFIGURING, "Configuring", g.Waiting.Error())
		return fmt.Errorf("machine %s: %w: %w", key, controller.ErrWaiting, g.Waiting)
	case g.Failed != "":
		s.machineCond(st, MachineConfigured, false, "ConfigureFailed", g.Failed)
		not(envv1alpha1.MachinePhase_MACHINE_PHASE_FAILED, "ConfigureFailed", g.Failed)
		return nil
	}
	s.machineCond(st, MachineConfigured, false, "Configuring", "")
	not(envv1alpha1.MachinePhase_MACHINE_PHASE_CONFIGURING, "Configuring", "its configure phase runs")
	if g.Running {
		return nil
	}
	spec := m.GetSpec()
	ref := provider.Instance{Project: key.Project, Name: in.GetMetadata().GetName()}
	s.startJob(st.Target, job, s.machineCtrl, key, func(ctx context.Context) error {
		// A reconcile that read the instance before an earlier job marked
		// it may start this one: the mark, read again, says it is done.
		if done, err := s.instanceMarked(ctx, key.Project, ref.Name, configuredAnnotation); err != nil || done {
			return err
		}
		// Its own node on its tailnet, before its configure phase, which
		// goes on however the join went.
		if tn := spec.GetTailnet(); tn != nil {
			ts, err := s.joinMachineTailnet(ctx, p, ref, key.Project, tn)
			applied := tn
			if err != nil {
				// Not applied: machineTailnet joins it again once it is
				// configured, as its step's backoff allows.
				applied, ts = nil, tailnetStatus{Reason: provider.TailnetStarting, Message: "its join is tried again: " + err.Error()}
			}
			if err := s.markTailnet(ctx, key.Project, ref.Name, applied, &ts); err != nil {
				return err
			}
			// Not joined with its key: tried again after the wait, not at
			// once once it is configured.
			if err := s.markTried(ctx, ref, tn, &ts); err != nil {
				return err
			}
		}
		env := map[string]string{}
		for _, sr := range spec.GetSecrets() {
			data, err := s.OpenSecret(s.system(ctx), resource.Key{Project: key.Project, Name: sr.GetSecret()})
			if err != nil {
				return fmt.Errorf("secret %q of the machine: %s: %w", sr.GetSecret(), messageOf(err), provider.ErrFailed)
			}
			v, ok := data[sr.GetKey()]
			if !ok {
				return fmt.Errorf("secret %q holds no key %q: %w", sr.GetSecret(), sr.GetKey(), provider.ErrFailed)
			}
			env[sr.GetAs()] = string(v)
		}
		vars, err := structJSON(spec.GetVars())
		if err != nil {
			return err
		}
		if len(vars) == 0 {
			vars = json.RawMessage("{}")
		}
		if err := p.WriteFile(ctx, ref, "/opt/tower/vars.json", 0o600, 0, bytes.NewReader(vars)); err != nil {
			return err
		}
		user := spec.GetBlueprint().GetRunAs().GetUser()
		files := []string{"/opt/tower/vars.json"}
		// A source blueprint's playbook is in the golden it was cloned from,
		// of the commit the golden was built of.
		if spec.GetBlueprint().GetSource() == nil {
			if err := p.WriteFile(ctx, ref, "/opt/tower/blueprint.yml", 0o600, 0, bytes.NewReader([]byte(spec.GetBlueprint().GetContent()))); err != nil {
				return err
			}
			files = append(files, "/opt/tower/blueprint.yml")
		}
		args := []string{"ansible-playbook", "--connection=local", "--inventory=localhost,", "--tags=configure", "--extra-vars=@vars.json"}
		if len(env) > 0 {
			if err := s.writeConfigureSecrets(ctx, p, ref, env); err != nil {
				return err
			}
			files = append(files, configureSecretsDir, configureSecrets)
			// After vars.json: a name in both is the secret's.
			args = append(args, "--extra-vars=@"+configureSecrets)
		}
		err = s.prepareUser(ctx, p, ref, user, files...)
		if err == nil {
			err = s.mustRun(ctx, p, ref, env, "/opt/tower", asUser(user, append(args, playbookOf(spec.GetBlueprint()))...)...)
		}
		if len(env) > 0 {
			err = errors.Join(err, s.removeConfigureSecrets(ctx, p, ref))
		}
		if err != nil {
			return err
		}
		if err := s.annotateInstance(ctx, key.Project, ref.Name, configuredAnnotation, "true"); err != nil {
			return err
		}
		return s.stepPassed(ctx, step)
	})
	return nil
}

// A machine's configure phase reads its secrets as variables
// (`{{ NAME }}`, as workstream's own machine driver gives them) from
// configureSecrets, as well as from its environment: a file in memory in
// the VM, there only while the phase runs, as no disk holds a secret's
// value (docs/decisions/secrets.md). It is written after the golden's
// capture, in the machine's own instance, so no golden holds it.
const (
	configureSecretsDir = "/run/tower/configure"
	configureSecrets    = configureSecretsDir + "/secrets.json"
)

// memDirScript makes the directory $1, only root's, in memory: a tmpfs of
// its own unless it is in one already (/run is, on a systemd VM). One it
// cannot have in memory fails the phase, rather than write a secret to a
// disk. What an earlier phase left in it (a tower that stopped as it
// ran, a write cut short) is removed first.
const memDirScript = `set -eu
d=$1
mkdir -p "$d"
chmod 0700 "$d"
inmem() { [ "$(stat -f -c %T "$d")" = tmpfs ]; }
inmem || mount -t tmpfs -o size=1m,mode=0700 tmpfs "$d" || true
inmem || { echo "$d is not in memory" >&2; exit 1; }
find "$d" -mindepth 1 -delete
`

// writeConfigureSecrets writes a configure phase's secrets, by the names
// they are given as, to configureSecrets.
func (s *Server) writeConfigureSecrets(ctx context.Context, p provider.Provider, ref provider.Instance, secrets map[string]string) error {
	if err := s.mustRun(ctx, p, ref, nil, "/", "sh", "-c", memDirScript, "sh", configureSecretsDir); err != nil {
		return err
	}
	b, err := json.Marshal(secrets)
	if err != nil {
		return err
	}
	if err := p.WriteFile(ctx, ref, configureSecrets, 0o600, 0, bytes.NewReader(b)); err != nil {
		return errors.Join(err, s.removeConfigureSecrets(ctx, p, ref))
	}
	return nil
}

// removeConfigureSecrets removes configureSecrets once the phase ends, as
// it ended: a job whose context ended still removes it. A temporary file
// of a write cut short goes with it.
func (s *Server) removeConfigureSecrets(ctx context.Context, p provider.Provider, ref provider.Instance) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	return errors.Join(
		s.mustRun(ctx, p, ref, nil, "/", "rm", "-rf", "--", configureSecrets),
		s.mustRun(ctx, p, ref, nil, "/", "find", configureSecretsDir, "-mindepth", "1", "-delete"),
	)
}

// resizeOf is the size a machine's instance is to have, from the one it has
// and the one its spec asks; shrink says why a smaller disk asked is not
// (docs/decisions/machine-resize.md).
func resizeOf(have, asked *envv1alpha1.Resources) (want *envv1alpha1.Resources, shrink string) {
	want = &envv1alpha1.Resources{Cpu: have.GetCpu(), Memory: have.GetMemory(), Disk: have.GetDisk()}
	if c := asked.GetCpu(); c != "" && !provider.SameResources(&envv1alpha1.Resources{Cpu: c}, &envv1alpha1.Resources{Cpu: want.GetCpu()}) {
		want.Cpu = c
	}
	if m := asked.GetMemory(); m != "" && !provider.SameResources(&envv1alpha1.Resources{Memory: m}, &envv1alpha1.Resources{Memory: want.GetMemory()}) {
		want.Memory = m
	}
	if d := asked.GetDisk(); d != "" {
		a, aerr := quantity.Bytes(d)
		h, herr := quantity.Bytes(have.GetDisk())
		switch {
		case aerr != nil || herr != nil:
			if d != have.GetDisk() {
				want.Disk = d
			}
		case a < h:
			shrink = fmt.Sprintf("spec.resources.disk %s is below the %s its disk has; a disk only grows, so it keeps %s", d, have.GetDisk(), have.GetDisk())
		case a > h:
			want.Disk = d
		}
	}
	return want, shrink
}

// hostdRoomFor says why a hostd host has no room to resize an instance from
// have to want, "" when it has or the target is not a hostd one; what it
// checks is in docs/decisions/machine-resize.md.
func hostdRoomFor(t *targetsv1alpha1.Target, have, want *envv1alpha1.Resources, running bool) string {
	if t.GetSpec().GetHostd() == nil {
		return ""
	}
	c := t.GetStatus().GetCapacity()
	if n := c.GetCpus(); n > 0 {
		if cpus, err := quantity.CPU(want.GetCpu()); err == nil && cpus > n {
			return fmt.Sprintf("it asks for %d vCPUs; the host has %d", cpus, n)
		}
	}
	if !running || c.GetMemoryFree() == "" {
		return ""
	}
	free, ferr := quantity.Bytes(c.GetMemoryFree())
	h, herr := quantity.Bytes(have.GetMemory())
	w, werr := quantity.Bytes(want.GetMemory())
	if ferr != nil || herr != nil || werr != nil || w <= h || w-h <= free {
		return ""
	}
	return fmt.Sprintf("it asks for %s more memory; the host has %s free", quantity.FormatMemory(w-h), quantity.FormatMemory(free))
}

// resizedCond sets the machine's Resized condition, and returns what the
// instance is being resized to while nothing holds it back, "" otherwise. An
// instance's Resized speaks only for the generation it observed.
func (s *Server) resizedCond(st *envv1alpha1.MachineStatus, in *envv1alpha1.Instance, noRoom, shrink string) string {
	asked, have := in.GetSpec().GetResources(), in.GetStatus().GetResources()
	refused := conditions.Find(in.GetStatus().GetConditions(), provider.InstanceResized)
	if refused.GetStatus() != metav1.ConditionStatus_CONDITION_STATUS_FALSE || refused.GetObservedGeneration() != in.GetMetadata().GetGeneration() {
		refused = nil
	}
	switch {
	case noRoom != "":
		s.machineCond(st, MachineResized, false, "ResizeDoesNotFit", noRoom+"; it keeps the size it has until the target has room")
	case refused != nil:
		s.machineCond(st, MachineResized, false, refused.GetReason(), refused.GetMessage()+"; it keeps the size it has")
	case have == nil:
		s.machineCond(st, MachineResized, false, "NotReported", "its target has not reported the size it applied")
	case !provider.SizeApplied(asked, have):
		msg := "being resized to " + sizeWords(asked)
		s.machineCond(st, MachineResized, false, MachineResizing, msg)
		return msg
	case shrink != "":
		s.machineCond(st, MachineResized, false, "DiskCannotShrink", shrink)
	default:
		s.machineCond(st, MachineResized, true, "Resized", "")
	}
	return ""
}

// sizeWords is a size as a person reads it: "2 vCPUs, 4Gi memory, 20Gi
// disk".
func sizeWords(r *envv1alpha1.Resources) string {
	return fmt.Sprintf("%s vCPUs, %s memory, %s disk", r.GetCpu(), r.GetMemory(), r.GetDisk())
}
