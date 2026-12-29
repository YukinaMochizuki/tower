# A hostd box may use up to a limit its target sets, changed as it runs

Status: accepted, 2026-12.

## Context

A box on a hostd target is a Docker container. Its CPUs and memory are caps
on its cgroup, not reservations: they set nothing aside, and an idle box
costs the host only what it holds. Each box had 2 CPUs and 4Gi whatever its
host, and a hostd target has no boosts (`boost.md`), so a build was held to
2 CPUs on a host with most of its own idle.

Measured on one host of 20 threads over four days (2026-12-25 to 29), read
from its metrics:

- Its CPUs were 4% busy at the median, 28% at the 90th percentile and 60% at
  the 99th.
- Of 15 boxes, 5 were throttled in 68 to 83% of the periods they ran in.
- A box was at its cap in 8% of samples, three at once at most.
- One box had 17 processes killed for memory at its own 4Gi.

The kernel shares a busy host's CPUs evenly among containers of the same
weight, which all of them have, whatever their caps.

## Decision

- **A hostd target's settings `box_cpu` and `box_memory` are its boxes'
  limits**, from the moment a box opens. Unset, they are tower's defaults, 2
  CPUs and 4Gi. A box's own `resources` win over them. A warm golden's
  builder has them too.
- **A change reaches the boxes a target runs already, without a restart**,
  their processes going on. The box controller writes it to each box's
  Instance, and hostd applies it to the container.
- **Less memory waits until the box is stopped.** The kernel kills processes
  of a container whose new limit is below what it holds. That rule is the
  controller's, which waits for hostd to report the Instance stopped as it
  is now asked; hostd applies what the Instance says.
- **Limits a container cannot take leave it those it has.** hostd logs why and
  tries again; the box still starts and stops.
- **Nothing is admitted against them.** The limits of a host's boxes may
  together exceed the host.
- **More CPUs than the host has are all of the host's**, since Docker
  refuses such a container and one setting would otherwise stop every box.
- **On a hangar target they do not apply.** Its boxes hold their CPU and
  memory from the tenant's quota, and heavy jobs run on a boost.

## Not chosen

- **A boost on hostd**, or raising the limit during a heavy job alone. It
  would need heavy jobs recognised, for no gain: a limit a box does not use
  costs the host nothing.
- **Weights alone.** Every container has the same weight, so the host is
  shared evenly already. A weight does not lift a cap.

## Consequences

- Several boxes that use their memory in full at once can exhaust a host,
  where the kernel then kills for the whole host rather than for one box.
  Choose `box_memory` by what the host has free when it is busy.
- A program that sizes itself as it starts (Go's `GOMAXPROCS`, Node's
  `availableParallelism`) sees a new limit when it next starts.
- A program that counts the host's CPUs instead of its cgroup's cap still
  starts one worker for each of them.
