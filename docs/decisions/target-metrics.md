# A target's metrics are streamed to who watches, and stored nowhere

Status: accepted, 2026-12.

## Context

A person needs to see what a target is doing: whether a hostd host is out
of CPU, memory or disk, and which box takes it. A Target's status says the
room left every 30 seconds, for placement, and nothing of load or of any
one instance. Watched closely, the numbers change every two seconds.

## Decision

- **Metrics are a stream, in no object.** `TargetMetricsService.
  WatchTargetMetrics` sends what is kept of the last hour, then each new
  sample. In a Target's status every sample would be a write of the store
  and an event to every watcher of Targets.
- **They are a provider's optional capability** (`provider.MetricsWatcher`).
  tower passes them on and keeps none. A hostd older than them answers
  UNIMPLEMENTED, and tower says so.
- **hostd keeps the last hour in memory alone.** A restart of hostd empties
  it. Neither alerts nor longer history rest on it.
- **Two series, apart.** The hour's, a sample every ten seconds, is taken
  always; the live one, every two seconds, only while someone watches, and
  is kept for five minutes. Each is computed from its own last reading, so
  the hour's samples are the same whether someone watched or not.
- **A sample is its interval's mean, and what is not known is unset.** A
  counter that went back (a guest or the host started again), a kernel
  without pressure counters, or a Docker that does not answer leaves a
  field unset, never zero. A guest that cannot be read is listed without
  its numbers, and a time in which nothing was read makes no sample.
- **A slow watcher holds up nothing.** It takes from what is kept, by the
  number of the last sample it has seen, so sampling never waits for it.
- **A guest is read from its container's cgroup**, a VM's from its
  launcher's container, not through Docker's stats, which take a second or
  more a container. Docker is asked for the list of what runs, and once
  at each container's start for its first process, which its cgroup and
  its network are found by.
- **A guest's disk is read from ZFS's counters of its dataset or volume.**
  A container's cgroup misses what is written there, which ZFS's own
  threads do. A read that ZFS's cache does not have it charges to the
  pool's disks, where it may be several times what was asked for. So of a
  cgroup only the ZFS volumes are counted, as the one Docker's data is on,
  which holds a container's root. Where Docker's data is elsewhere, the
  root is left out, and the disk is the dataset alone. A guest's network is
  its container's own interface.
- **ZFS's cache is told apart.** Linux counts it as used, though ZFS gives
  it back; counted with the rest, a healthy host looks full.
- **The hardware is read once a minute, only while watched**, apart from
  the samples: `zpool` hangs on a pool whose devices are gone, and the
  pool is then unknown while the temperatures go on.
- **A hangar target has its project and its instances, and no host.**
  hangar keeps the last hour of what a project's machines use, a point a
  minute, and tells its nodes' to nobody. The provider passes on hangar's
  own watch of the project (hangar: `docs/decisions/project-usage.md`): a
  sample every ten seconds, or every two where hangar's administrators
  allow the project that. The kinds of memory and of disk space hangar
  tells apart stay apart. Minutes a node of hangar was not read in are sent
  again once it is, in second samples of the same times.
- **A hangar older than that watch is read instance by instance**, every 30
  seconds, one after another, within the front door's limits. An instance
  that does not answer has its minutes sent once it does, also in a second
  sample of the same time.
  Every ten minutes hangar is asked whether it has the watch by now.
- **ROLE_ADMIN and ROLE_WORKSTREAM watch.** A sample names instances of
  every project on the target, which both may already list.

## Consequences

- What a VM holds is its guest's file cache too, and seldom shrinks; the
  sample says which kind of memory an instance's is.
- A project's totals count its machines that are no Instance, as its system
  container, so they are more than its instances' sum.
- ZFS counts what it read from its cache as read, so what a hostd target's
  instances read may be more than its host's disks did.
- Containers of the host that are not hostd's guests are in its totals and
  in no instance's.
