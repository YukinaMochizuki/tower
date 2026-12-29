# Decisions

One file per decision: the context that forced it, what was decided, and what
follows from it. Read the relevant one before proposing to change something it
covers; if the context has genuinely changed, update the file in the same PR as
the change.

| File | Decision |
|---|---|
| `layers.md` | workstream states intent, tower makes every decision, hangar and hostd only provide resources; hostd is a node agent that keeps no state |
| `placement.md` | A workstream's environments run on one target; a project's Placement declares a primary target and secondary ones, each keeping its mirrors and warm goldens, and which workstream runs where; picked by a person in workstream or by an administrator; tower never spills a workstream elsewhere; a target goes once what tower made on it is gone, or an admin abandons it |
| `declarative-api.md` | Clients apply intents and watch status, so a reclaimed box keeps its identity; policy is controllers; commands and files are RPCs on a resource |
| `engine-from-hangar.md` | The resource engine is copied from hangar at a recorded commit, keeping hangar's approach, so it can be extracted later; which of hangar's decisions hold unchanged |
| `traffic.md` | Traffic inside a target stays there; small data workstream consumes passes through tower; long-lived streams go to the target on a ticket |
| `images.md` | One registry beside tower; images are built on the target when tower decides |
| `hostd-storage.md` | hostd hosts run on ZFS: goldens are snapshots, environments clones |
| `failures.md` | A failed golden or instance step waits out a backoff (10 min doubling to 6 h) kept across restarts, its object FAILED saying why and when it runs again |
| `devcontainers.md` | A box's devcontainer is read from the target's mirror as workstream reads it, built on the target; each box runs its setup steps; one tower cannot resolve fails the box |
| `box-addons.md` | A box's add-ons are workstream's Features, copied at a recorded commit and built as a layer on the resolved image as workstream builds it |
| `warm-images.md` | A project's WarmImages list the box images, with their add-on sets, that tower keeps built on its targets: built ahead, rebuilt when a tag or FROM moves or past warm_max_age, the old one serving until the new is ready, let go once unlisted; a box may require commands of its image, failing with the ones it lacks |
| `machine-blueprints.md` | A machine's golden is its playbook but the tasks tagged configure, which each machine runs; every VM has the hostname `machine`; a blueprint may take its playbook or files from a repository, its golden following the default branch and its max_age in the background while an older ready one serves |
| `base-images.md` | tower declares the VM base images (Ubuntu 22.04, 24.04, 26.04, Debian 12, 13, pinned cloud images) and asks each hostd target for each through a BaseImage, which hostd makes, reports and deletes as told; pins, retries and what is kept are tower's; a machine of one its target does not offer is refused; a golden hashes its image's digest once it differs from the first tower saw there, and a VM boots only the digest tower hashed |
| `machine-resize.md` | A machine given a new size restarts at it (its ready check runs again, configure does not), a stopped one takes it stopped; a disk only grows; a size the target has no room for keeps the old one, Resized False saying why, and is applied once there is room |
| `box-limits.md` | A hostd box may use up to its target's `box_cpu` and `box_memory`, limits and not reservations, changed as it runs; less memory waits until it is stopped; hostd targets have no boosts |
| `box-gpu.md` | A hostd box has its host's GPUs only when its `gpu` asks, all of them and shared; hostd reports the GPUs a box can draw with, and a box that asks is refused on a target without one; every hostd box has 2 GiB of shared memory |
| `repositories.md` | tower mirrors repositories with its own credentials and pushes branches after workstream's approval; pull requests stay workstream's |
| `tailnet.md` | A box or machine joins a tailnet as a node of its own, a provider primitive, as its mutable spec says, applied live: tower opens the key for the one call that hands it on; on hostd only tailscaled holds NET_ADMIN, and DNS splits `ts.net` to MagicDNS in the box; a machine joins over tower's SSH before its configure phase, never in its golden |
| `secrets.md` | Every product secret is tower's, sealed at rest; a secret reaches only the environment that uses it; privileged boxes run through tower |
| `copy-out-scan.md` | A copy asked to refuse secrets or bound its size streams through tower, scanned for the source's secret values in their common encodings, and lands only once all of it passed |
| `authentication.md` | Service tokens with one fixed role each (admin, workstream, hostd); root on the host through a unix socket; tailnet only |
| `deployment.md` | tower and the registry run on a dedicated machine on the tailnet |
| `process-usage.md` | Each process in a box on a hangar target runs in a cgroup of its own under `/tower`, which holds them together below the box's memory, so an OOM kills one of them whole; tower keeps the last runs of each task a line runs (a make target, a script, a heavy tool), by its plain names, never the line's text |
| `target-metrics.md` | A target's metrics are streamed to who watches and stored in no object: hostd samples its host and guests every ten seconds, every two while watched, and keeps an hour in memory; a hangar target has its instances' use alone |
| `boost.md` | (proposed) Heavy jobs on a hangar target run on a boost, a short-lived larger instance of the box's, made from its warm golden, synced from the box, budgeted and queued per target; an `auto` start is routed by the repository's task it runs, its last runs or what it runs |
| `testing-strategy.md` | hangar's test layers and rules; fakes behind every outside dependency, kept honest by conformance suites |
