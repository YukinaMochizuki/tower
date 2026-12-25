# One target per workstream; a project declares its targets

Status: accepted, 2026-10. Revised 2026-10-28: a person in workstream
picks a project's target. Revised 2026-12-01: a project declares a
primary target and secondary ones, and each workstream runs on one of
them. Revised 2026-12-25: a workstream moves between targets with its
boxes' files, so for that while it has boxes on both.

## Context

A target is where environments run: a hangar endpoint and project, or a host
running hostd. The boxes and machines of one workstream must reach each other
by name on any port (a box runs kubectl against a k3s machine), which
nothing provides across targets. Goldens, git mirrors and caches live on a
target, so environments spread over targets share none of them.

Until 2026-12 every environment of a project ran on one target, so that its
workstreams shared goldens and caches. A person who borrows another host
for a while could only move the whole product, destroying every box first.

## Decision

- **All of a workstream's environments run on one target.** That is the
  hard constraint, and the only one; a move, below, is its one exception.
- **A project's Placement declares the targets its workstreams may run
  on:** a primary one (`spec.target`) and secondary ones
  (`spec.secondary_targets`). A workstream named in `spec.workstreams` runs
  on the target it names there, one the Placement declares; every other
  workstream runs on the primary target. A workstream named with the
  primary target stays on it when the primary target changes.
- **Every declared target keeps the project's mirrors and warm goldens,**
  ranked by the project's use on every target, so a workstream sent to a
  secondary target finds them there before anyone used it. That is the
  point of declaring a target rather than naming any in a workstream's
  entry: where the caches are is a person's choice, not what use happened
  to grow. A box image is built on each target that runs it (`images.md`).
- **tower holds the targets, their credentials and the Placements.** An
  administrator registers targets with tower's CLI. A person picks a
  project's targets and its workstreams' in workstream's settings, which
  applies the Placement named by the project, or an administrator does with
  the CLI. workstream's environment intents still name only the project and
  the workstream. `ROLE_WORKSTREAM` may apply a Placement but not delete one,
  which would leave the project's environments UNPLACED; that stays an
  administrator's.
- **Placement is a fact a person sets, not a choice tower makes at
  runtime.** tower never spills a workstream onto another target because
  its own is full.
- Changing the primary target, or a workstream's entry, affects only
  environments made after the change; existing ones stay where they are
  until they are reclaimed or deleted. workstream does not leave them
  there: it moves a workstream as a whole, and changes the primary target
  only for the workstreams that hold nothing, naming the others' target in
  their entries.
- **A workstream spans two targets only while workstream moves it.** To
  carry a box's files its old box and its new one must both exist for a
  while. The new one is another Box, on the target the workstream's entry
  now names, with the old one's name on the network (`spec.net_alias`), so
  what reached the old box by name reaches the new one. An alias is one
  environment's on each target rather than in the whole workstream, as each
  target has a network of the workstream's own. Neither box reaches the
  other, and nothing should run in either meanwhile, which is workstream's
  to keep: tower does not know a move is under way.
- **A target is deleted only once nothing tower made on it is left.** A
  Target can be deleted once no Placement declares it and no Instance names
  it. Its finalizer, `tower.hangarlab.cloud/teardown`, holds it, being
  deleted, while tower deletes its Goldens (and through them their
  artifacts) and then, on a hangar target, every object its provider made
  in the hangar project, the system container's included. A hangar project
  is shared and has a quota, and what tower leaves there counts against it,
  unseen by anyone.
- **An administrator may abandon a target whose teardown cannot finish**
  (`TargetActionService.AbandonTarget`), such as one whose hangar refuses
  its token, or a host gone for good. tower never gives up on its own: it
  cannot tell a target gone for good from one down for a while. What the
  teardown last found left is said, and logged, as not confirmed gone.

## Consequences

- A secondary target holds the project's warm goldens and mirrors for as
  long as it is declared, used or not, against its own `warm_budget`.
  Undeclaring it lets its warm goldens go at once (the Placement's status
  remembers what it declared, so the target dropped is told).
- A project without a Placement, even briefly (deleted and applied
  again), has no declared target, so its warm goldens everywhere go.
- A mirror on a target the project no longer declares is no longer fetched
  but stays, as no provider deletes a mirror yet; it is fetched again only
  when a box left there asks.
- Each target settles and sizes a repository's warm golden on its own, by
  its own `warm_settle`; the project's use that ranks them is measured
  through its first declared target that stands, by that target's
  `warm_window`.
- A workstream moved to another target starts cold there unless that
  target is declared: its goldens and caches are built anew.
- One target's outage stops every environment of the workstreams on it.
- A target that does not answer cannot be deleted without an administrator:
  it stays, being deleted, its status saying what is left and why, until
  it answers again or is abandoned (`docs/runbook/deploy.md`).
- Several projects may now share a target more often, which makes the
  registry gap in `images.md` (a project can read another's images) more
  likely to matter.
