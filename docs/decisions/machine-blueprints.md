# A machine's golden is its playbook but the configure tasks

Status: accepted, 2026-10; repositories and freshness added 2026-12;
base image digests 2026-12 (`base-images.md`).

## Context

A machine is workstream's blueprint, an ansible playbook, converged on a
VM. tower converges it in two phases: once into a golden, in a builder VM
that is then captured, and in each machine cloned from the golden, with
the machine's own vars and secrets, which never enter the golden
(`secrets.md`). tower first ran the golden phase as the tasks tagged
`golden`. workstream's blueprints (its `k3s` and `workstream-dev`) are
untagged, and workstream builds its goldens from every task but those
tagged `configure`, running only those in each clone
(`workstream: src/machine/drivers/ansible-qemu.ts`). Under tower's
convention its k3s blueprint converged to nothing.

k3s, as other software a golden carries, writes the VM's hostname into
what it keeps: the node's name, the etcd member. workstream keeps a VM's
hostname the same from its golden to every clone of it.

## Decision

- **The golden phase is `ansible-playbook --skip-tags=configure`, the
  configure phase `--tags=configure`**, both run in the VM with
  `--connection=local`, as workstream runs its blueprints. A blueprint is
  carried unchanged; a task needing a machine's vars or secrets is tagged
  `configure`.
- **A playbook reads a machine's vars and secrets as variables,
  `{{ NAME }}`, as workstream's own driver gives them.** The golden phase
  is given the golden vars (`--extra-vars=@golden-vars.json`); the
  configure phase the machine's vars (`--extra-vars=@vars.json`) and,
  after them, its secrets by the names they are given as
  (`--extra-vars=@/run/tower/configure/secrets.json`), so a name in both
  is the secret's. The secrets file is in memory in the VM, the run_as
  user's and mode 0600, and is removed once the phase ends, passed or
  failed (`secrets.md`). Each secret is also in the configure phase's
  environment, so `lookup('env', 'NAME')` reads it too (tower#75). The
  file is JSON, so a value that is not UTF-8 reads differently there than
  in the environment; a binary secret is better kept base64.
- **Every VM hostd runs has one hostname, `machine`**, set by its
  cloud-init, the same in a golden's builder and in each clone. A machine
  is reached by its alias on its workstream's network, which is its own:
  its blueprint's `net_alias`, else the machine's name, as a box's is its
  spec's `net_alias`, else its name, on every provider (decided
  2026-10-27: a machine has an identity of its own, and two machines of
  one blueprint are two names).
  A machine or box whose alias another of its workstream already answers
  to on the workstream's target is refused as it is made, so an alias
  names one environment on hostd and hangar alike. One on another target
  is on another network and does not count: a box being moved and the one
  that takes its place share an alias for a while (`traffic.md`).
- A base image carries ansible (hostd installs ansible-core as it makes
  one, `base-images.md`); one that does not, as a hangar target's
  catalogue images, gets ansible-core in the golden's builder before its
  golden phase.
- **A golden's inputs carry its base image's digest on its target**
  (`MachineInputs.base_image_digest`), hashed once it is not the first
  digest tower saw of the image there, so a golden made before digests
  were keeps its hash until its image is made again (`base-images.md`).
  A base image made again is a change of what the golden is built of: a
  blueprint used within `warm_window` gets its golden again at once, and
  a machine is made from its blueprint's newest ready golden meanwhile.
- **A machine is READY when its blueprint's ready check passes**, not when
  its configure phase ends: a service it starts can take minutes more
  (k3s reports its node Ready well after the playbook). The check is
  workstream's `readyCheck`, a shell command, run as `sh -c` in the VM
  every 5 seconds until it exits 0, for 200 seconds unless the blueprint
  says otherwise (workstream tries 40 times, 5 seconds apart). One that
  never passes fails the machine with the end of its output, and runs
  again once its backoff passes (`failures.md`); it is run without the
  machine's secrets, so that output can be shown. It runs again after each
  start of the machine. A blueprint without one is READY
  once configured.

- **A blueprint may name the user it runs as (`Blueprint.run_as`); the
  client chooses it, and tower names none.** workstream's blueprints (and
  hangar's `hangar-testbed`) are written to be run over ssh by a user with
  passwordless sudo: `become: true` tasks get root through sudo,
  `become: false` tasks and `~` are the user's. With `run_as` set, tower
  makes the user as the first step of the golden phase, as root through
  the provider's exec in the builder VM: `useradd --create-home
  --user-group` unless the VM has a user of the name, a home if it lacks
  one, a passwordless sudo rule in `/etc/sudoers.d/tower-run-as`, and the
  blueprint's files under `/opt/tower` handed to it. Each clone of the
  golden has the user already; the same step runs again before the
  configure phase, changing nothing but handing it that phase's files.
  The golden phase, the configure phase and the ready check then run
  through `runuser -u USER --`, which sets the user's `HOME`, `SHELL`,
  `USER` and `LOGNAME` and keeps the rest of the environment, so the
  configure phase's secrets, given as its environment, still reach it
  (sudo would drop them). The user is part of the golden's inputs
  (`MachineInputs.run_as`): a different user is a different golden. A
  blueprint without `run_as` runs everything as root, as before, and its
  golden's hash is unchanged. The name is a portable POSIX one and not
  `root`, which is what no `run_as` means.

- **A machine's data-plane work is its `run_as` user's too.** What a
  client runs in a machine through EnvironmentService (`Exec`,
  `StartProcess`) runs through `runuser -u USER --` as well, in the
  user's home unless the call names a directory, its arguments passed
  through `"$@"` rather than parsed again; what `WriteFile` or
  `CopyFile` puts there, as root, is handed to the user (`chown -R`): a
  copy whole, a written file with the directories its write made above
  it, from the topmost. A client's VM convention is that of a login over
  ssh as that user, which is what workstream did before tower: the
  machine the blueprint built as the user is worked in as the user, and
  `sudo` reaches root.
  runuser keeps the process group, so a signal to a process's group
  reaches the command. A machine without `run_as`, and a box (which runs
  as its image's user), are unchanged. There is no per-call user: the
  machine's own is the only one a client has asked for.

- **A blueprint says whether its machine may share its memory
  (`Blueprint.shared_memory`)** (decided with the human, 2026-12-07). On a
  hangar target with `machine_memory_reserved_percent`, a machine whose
  blueprint has it reserves that share of its memory and is lent the rest
  from its tenant's pool by a balloon, which may take it back (hangar:
  `docs/decisions/memory-pool.md`); one whose blueprint has not reserves
  all of it, whatever the setting. It is the blueprint's to say because it
  is what runs in the machine that must take its memory changing, and it
  is no part of the golden: it changes nothing converged. A machine takes
  the setting as it is made, starts again from stopped or is resized,
  never while it runs. k3s does not take it, measured 2026-12-07 on Cloud
  Hypervisor booted as hangar boots a Shared VM (its balloon at the
  reservation, `free_page_reporting`, no `deflate_on_oom`), k3s v1.37:
  kubelet holds the node's capacity and the pods' cgroup limit to the
  memory the guest had as k3s started, so memory lent later is never the
  pods', and memory taken back after a restart of k3s kills pods by the
  guest's OOM killer, with no eviction and no MemoryPressure.
  `deflate_on_oom` is worse: the guest hung for minutes as the balloon
  inflated against it. A blueprint running k3s, or anything that sizes
  itself to its memory as it starts, leaves `shared_memory` unset.
- **A blueprint may take files from a project Repository, and its golden
  follows them** (decided 2026-12-07: a blueprint that copied versions
  from a repository drifted from it, and every machine paid for the
  difference in its configure phase). `Blueprint.source` {repository,
  path} keeps the playbook in the repository, `content` then empty;
  `Blueprint.inputs` {repository, paths} names files and directories the
  playbook in `content` reads. Both are supported; a blueprint of neither
  is unchanged, its golden's hash too. The golden's builder checks the
  repository out at the golden's commit and keeps, under
  `/opt/tower/repo`, as the work tree has them, only the paths the
  golden tracks: the source's directory, or the inputs, handed to the
  `run_as` user. A source's playbook runs as `repo/<path>` from
  `/opt/tower`, in the golden phase and, from the golden's copy, in each
  machine's configure phase, so a machine runs the playbook of the commit
  its golden was built of. What the tracked paths hold (their git objects,
  read from the target's mirror) is part of the golden's inputs
  (`MachineInputs.files_hash`, with the repository); the commit is
  recorded but not hashed, so a commit that changes nothing tracked makes
  the same golden.
- **A machine follows its repository's default branch unless it names a
  ref.** Without `MachineSpec.ref` a machine is made from the golden of
  the head its target's mirror last fetched. With one it is made from a
  golden of that commit, branch or tag alone (`MachineInputs.ref` is
  hashed), built cold, never rebuilt, never served to another machine,
  and pruned by the golden budget as any other.
- **tower keeps the goldens of recently used blueprints fresh, as it
  keeps warm goldens** (`layers.md`: when a golden is rebuilt is
  tower's). It records each blueprint a machine following its branch was
  made of, per target (an internal `MachineUse` record, as boxes' use
  records). The warm controller, on each pass over a target, builds again
  the golden of a blueprint used within `warm_window`: once its
  repository's head has had other tracked files for `warm_settle`, so a
  burst of merges builds once and a commit touching nothing tracked builds
  nothing; and, within `warm_off_peak`, once its golden is older than the
  blueprint's `max_age` (unset 7 days, zero never), for what a playbook
  installs that floats. A rebuild of unchanged inputs is told apart by an
  epoch (`MachineInputs.epoch`), the moment its predecessor expired,
  which every pass reads the same. `RetryService.RebuildGolden` sets one
  at once, on request. The goldens a rebuild replaces are left to the
  golden budget; none is deleted for its age.
- **While its golden is not ready, a machine following its branch is made
  from its blueprint's newest ready golden: while the newer golden is
  being built, when it FAILED, and when the head cannot be built at all
  (a source path missing there)** (decided 2026-12-07 by the human: a
  playbook broken at the head, or a mirror down during a rebuild for
  age, would otherwise block every machine of the blueprint). The golden
  served is one of the same content, golden vars, tracked paths, base
  image, `run_as` and repository, of an older commit or epoch, never one
  of a ref. The machine's condition `GoldenStale` is True and leads with
  the newer golden's state, so a client can show a failure plainly:
  `the newer golden <name> FAILED: <reason>; made from golden <name>
  (commit <c>), built <t>; the head is commit <c>` (reason
  `NewerGoldenFailed`; `NewerGoldenBuilding` while it is built;
  `HeadUnusable`, saying why, when the head cannot be built). It is
  False on a machine made from its current golden. With nothing to
  serve, a failed golden fails the machine as before, and a head that
  cannot be built fails it `RepositoryUnusable`. A base image made again
  is served around the same way (`NewerGoldenBuilding`, its base image
  made again). Once made, a machine keeps the golden its instance was
  cloned from. A machine of a ref, of other content, golden vars or base
  image (by name) waits for its own golden.
- **A golden holds nothing its hash does not cover.** A tracked path
  through a symlink (which git does not follow, so its hash reads it as
  missing) is refused as the head is read, and the builder refuses one
  through a symlink, or holding a symlink that leaves the checkout,
  before it keeps anything. Inputs are a set: named in another order
  they are the same golden.
- **A rebuild on request builds something or is refused.** `RebuildGolden`
  of a blueprint with no ready golden on the target (a FAILED one is
  built again with `RetryGolden`), or whose repository's head cannot be
  read, is refused with FAILED_PRECONDITION saying why. A blueprint's
  `MachineUse` record is forgotten once its repository is gone or its
  project no longer declares the target.

Not the commit in the hash: a repository busy with commits that touch
nothing a blueprint tracks would rebuild its golden on each.

Not a whole checkout kept in the golden: its hash would not cover what
it holds, and two goldens of one hash could differ.

Not a hostname per blueprint: a golden is shared by every machine of its
blueprint, golden vars and base image, whatever their aliases, and nothing
else names it to hostd.

Not workstream's convention adopted by tower (a fixed user every
blueprint runs as): tower would then name a client's user, and a
blueprint written another way would break; the knob is generic, and
workstream maps its convention onto it.

Not the user made by hostd in the VM's cloud-config: the user is what
the blueprint runs as, a decision about the machine, which is tower's
(`layers.md`); made by tower through exec, it needs no new field in the
provider interface, the instance spec or hostd's API, works the same on
any provider of VMs, and lives in the golden's disk, from which every
clone has it.

## Consequences

- A blueprint that needs a VM to know its own name reads its alias, not
  its hostname.
- A ready check runs as the blueprint's `run_as` user, root without one:
  a check reading `~` reads that user's home. workstream runs one over
  ssh as its VM user; it gives the same user as `run_as` for the two to
  agree.
- A command a client runs in a machine with `run_as` that needs root
  asks for it through `sudo`.
- `ansible_user` is not set by tower: a blueprint reading it (as
  workstream's `workstream-dev` does, with a default) is given it by its
  client, in its golden vars.
- The base image needs `sudo`, `useradd` and `runuser` for `run_as`
  (Ubuntu's and Debian's cloud images tower declares have them,
  `base-images.md`); a VM without sudo fails the golden phase saying so.
- Several VMs of one cluster (k3s agents joining a server) would share a
  hostname, and need their node names set otherwise.
- A blueprint's playbook reads its repository's files at
  `/opt/tower/repo/<path>`; a source's playbook may name its directory's
  files relative to itself, as ansible resolves them.
- A machine following its branch may be made from a golden older than its
  head, saying so; a client that needs the head's waits for the golden, or
  names the commit as `ref`.
- Every blueprint used within `warm_window` costs a golden build per
  `max_age`, and one per settled change of what it tracks, whether or not
  a machine is made of it after.
