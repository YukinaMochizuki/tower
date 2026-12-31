# What passes through tower, and what goes to a target directly

Status: accepted, 2026-10. Revised 2026-12-25: a box's files are carried to
another target through tower.

## Context

A box is used through many kinds of traffic: commands, file reads and writes,
copies between a box and a machine, image builds, an editor's WebSocket, a
forwarded port, ssh to a machine. Routing all of it through tower puts tower
on the path of every byte; routing all of it directly makes workstream hold
every target's credentials and leaves tower blind to which environments are
in use, which reclaim needs to know (hangar does not report execs).

## Decision

Traffic is split by who needs the bytes, not by size:

1. **Inside a target** (a copy between a box and a machine, an image build, a
   golden, a cache fill): tower orchestrates, and the bytes never leave the
   target. A workstream's environments are all on one target
   (`placement.md`), so such a copy is always inside one.
2. **Small data workstream consumes** (a command and its output, reading and
   writing files, search, assets, job logs): through tower. This is how tower
   learns when each environment was last used, and it keeps target
   credentials out of workstream for routine work.
3. **Long-lived or latency-sensitive streams** (an editor's WebSocket, a
   forwarded port, ssh to a machine): to the target directly, on a ticket
   tower issues for that one environment and port. hostd speaks the same
   data-plane shape as hangar, so workstream has one client for it.

4. **A box's files, moving to another target** (`CarryTrees`): through
   tower, the one bulk transfer that does. Two targets need not reach each
   other (a hangar's guests are on networks of its own, and hostd fences its
   own off), each has only tower in common, and making them reach each other
   for a rare move would be a path to keep safe for good. tower joins one
   guest's output to the other's input and stores nothing, so a move is as
   fast as tower's links to the two targets.

## How a box's files are carried

`CarryTrees` makes `/workspace` and `/repos` of one box those of another of
its workstream (`placement.md`). workstream deletes the first box on its
answer, so the answer has to mean the files are there:

- **In rounds, by contents.** The destination's tower-guest lists what it
  holds with each file's SHA-256, the source's compares that with its own
  files and sends what differs, and the destination applies it, on disk
  before it answers. The carry is done once a whole round finds nothing to
  send: both sides were read and are the same. Something still writing in
  the source makes it fail after five rounds, naming what changes. An
  answer of one round means nothing had changed since the carry before,
  which is how a caller knows that nothing was written after it.
- **Everything, or an error.** `.git`, ignored files, modes with setuid,
  setgid and sticky, files' mtimes, symlinks and hard links within a tree
  are carried, with no limit on size. A file the box's user cannot read
  fails it by name, and so does a `/workspace` or `/repos` that is itself a
  link. What is left out is `/workspace/.ws-cache` and a boost's own files,
  which are each box's, and sockets, pipes and devices, which are nothing
  without their process and are named in the answer.
- **What a file has besides is not carried, nor compared:** its owner
  (every file is the destination's user's), extended attributes, ACLs and
  file capabilities, a directory's mtime, and the mode of `/workspace` and
  `/repos` themselves, which their target made. A sparse file arrives with
  the same contents, taking its whole size on disk.
- **A boost's changes first.** The carry waits until what the box's boosted
  processes changed is written back to it, and fails if one still runs.
- **A cut stream is never a short one.** Each stream ends in a mark and a
  checksum, and a file is renamed into place once whole. A carry that failed
  leaves the destination between the two, fit only to be carried to again or
  deleted; the source is only ever read.
- **A full disk is waited for,** three minutes from the last write that
  found room, as a hangar box's disks start small and grow by themselves.
- **The guest is the target's current one.** hostd mounts tower-guest into a
  container as it starts, so a box running since before an upgrade has the
  older one, which may know no carry: that is answered UNIMPLEMENTED, and
  stopping and starting the box is what gives it the current one.
- **Never a box given secrets,** on either side: its files may hold them.

## Consequences

- tower is on the path of every command a director runs, so it must stay up
  and sit close to workstream.
- Last use is kept in memory and written to status now and then, so commands
  do not move the store's revision.
- **A hangar target's direct streams pass through tower,** an exception to
  point 3. hangar forwards any port of a machine (`:portforward`), but its
  service tokens are project-wide and long-lived, so no client is given
  one: tower serves the stream on its own listener
  (`/streams/hangar/<target>/...`), checks the ticket it issued, and
  relays it to hangar's port forward with the project's token
  (`internal/provider/hangar`). Streams go to hangar directly once hangar
  has tokens scoped to one machine and port, short-lived; hangar does not
  take tickets tower signs, which would make it know tower
  (`layers.md`).
- **A direct stream cut short is reset, not ended.** Its client may be
  reading an answer of unknown length, which an orderly end would complete.
  What the instance sent before the break is delivered first. On a hangar
  target this holds for what hangar says failed; hangar closes a stream
  whose guest reset its connection as one that ended, and has no way to be
  told that the client's broke. A WebSocket cannot half-close, so there a
  client that ends its sending side before the answer is reset too.
- **A direct stream whose client is known to be gone ends after about five
  minutes with an instance that does nothing.** An instance that hangs
  would otherwise keep it open, and count as in use, until it moved. An
  upload it has received whole stays whole. One it has yet to receive, as
  it only paused, is lost if it does not read again soon: it reads a
  reset, never an end.
- **hangar is there while it is heard, and only a waiting read listens.**
  tower sends an empty message every 30 s on each hangar WebSocket, as
  hangar does, and closes one whose read has waited through three such
  periods in silence. It sends no pings and answers none: a ping or a pong
  waits behind the data of a slow stream, and hangar leaves pings
  unanswered meanwhile.
- **A hangar target's checkouts and pushes go between the box and the
  system container directly, over hangar's endpoint service** (hangar#224,
  `endpoint-services.md` in hangar). Its mirrors are in its system
  container, on a network of its own, which hangar keeps apart from every
  workstream's (a machine joins at most eight networks). The container
  offers its server's port (`tower-system serve`, `internal/system`) as an
  EndpointService to the target's networks. Each workstream network has a
  NetworkEndpoint, and a security group on the container lets each
  network in by name. The tars are the ones the relay carried, made by the
  same code. The box's tower-guest takes a checkout's or an origin's tar,
  or posts a push's `.git`, on a credential tower grants for that one
  operation:
  - **The credential.** tower registers it with the server through hangar's
    exec. It is bound to the operation, the mirror, its ref or branch, the
    box's network and two minutes, and it reaches the box only in its
    tower-guest call's header, never its environment, a file or a log.
  - **The server's checks.** It takes the credential once, and only from
    the transit address of that network, which tower gives it with the
    network's tower project. It refuses a mirror not of that project.
  - **What it never sends.** A push's token stays in the server.

  An operation goes this way when the service is Serving, the network's
  endpoint Connected, and a probe from the box reaches the server: hangar
  may report an endpoint Connected that is not (hangar#226). A hangar
  without the kinds, an endpoint not made (the project's quota) or not
  Connected, and a failed probe each leave the operation **relayed
  through tower**, a second exception to point 1: read out of
  one network and written into the other (`internal/provider/hangar`).
  The target's facts `mirror transport` and `mirror transfers` say which
  way they go, and why the last was relayed. Builds read a mirror where it
  is.
- **tower reaches root in a hangar target's VM with its own SSH, over
  hangar's port forward to the VM's port 22,** as hostd reaches its VMs
  over their address (`internal/guest/vmssh`). hangar's exec into a VM is
  an SSH login by hangar's apiserver as the image's default user, never
  root, which tower's guest operations need; and to hangar, tower is an
  ordinary user, which adds nothing to its catalogue or platform. The
  provider keeps one connection to each running VM, each operation a
  session on it, up to 60 at once (the VM's user_data sets its sshd's
  MaxSessions to 64, a drop-in hostd's VMs do not need), one more waiting
  for one to end; it makes the connection again once it drops, and closes
  one whose sshd stops answering its keepalives. A reconcile never
  connects: connecting waits for a VM's sshd, and a reconcile waits on
  nothing of a VM's. tower's key is the
  target's (`docs/runbook/deploy.md`), which cloud-init gives root; no
  private key is ever in a VM's user_data, which the project's readers
  read.
- **A hangar VM's host key is pinned as it first answers tower** (trust
  on first use), on its Instance (`status.ssh_host_key`), so it outlives
  tower's restarts; every later connection must present it, and one that
  presents another is refused, naming the instance and both keys'
  fingerprints, never taken in its place. hostd makes each VM's host key
  and gives it to the VM; a hangar provider could do so only through
  user_data, which the project's readers read, and every other way to
  learn the key (hangar's own record in the VM's status, which only its
  exec makes, or the VM's console) comes through hangar's API as the port
  forward does, so one that impersonates hangar defeats them all alike:
  the first connection trusts nothing beyond hangar. A VM made from a
  golden is a new cloud-init instance, which makes its own host keys, so
  each Instance pins its own; a stop and a start keep the disk, and the
  key. tower does not use hangar's VM exec, nor need its platform SSH CA.
- **A copy between two instances goes across their workstream's
  network,** from one guest to the other (tower-guest's send and receive),
  never through tower: a copy is always within one workstream, whose
  instances share a network.
- **A guest's egress is fenced on hostd.** A box (a container on its
  workstream's Docker bridge) and a VM (behind its launcher's NAT, on the
  same bridge) would otherwise reach every port the host listens on through
  their bridge's gateway, and the tailnet, tower and its registry included,
  through Docker's masquerade. The nftables table `tower_guest`
  (`deploy/hostd/guest-network.nft`) drops what a guest's bridge (named
  `twr*`, or Docker's default) sends to the host, the tailnet and any
  private address; the internet stays open, and guests resolve through
  public servers hostd gives them, not the host's resolver (which may be
  tailscale's, answering every tailnet name). Guests of different
  workstreams are on different bridges, which Docker keeps apart.
  A site may open a narrow exception to private addresses with rules in
  `/etc/tower/guest-network.d/*.nft`, which the table includes just before
  it refuses them (none by default): a guest on the tailnet behind the
  same router as a peer otherwise reaches that peer only through the
  router's public address, so a site lets UDP through to that peer's LAN
  address and WireGuard port, and tailscale takes the direct path. The
  rules are the site's, kept with its own configuration, never in tower.
