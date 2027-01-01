# Deploying tower, its registry and hostd

How tower and the registry are installed on their own machine
(`docs/decisions/deployment.md`), and hostd on each host that is a hostd
target. Every listener is on the tailnet alone
(`docs/decisions/authentication.md`): the apiserver's API, the registry and
hostd's direct streams each bind the host's tailnet address, never every
interface. The steps are run as root, from a release unpacked on the host
(`docs/runbook/release.md`), which holds `bin/` and `deploy/`; on a
development machine, `make build-deploy` makes the same `bin/`.

A host is Ubuntu or Debian. Its tailnet tags are the configuration
repository's (`infra: tailnet/base.hujson`): tower's machine is
`tag:tower-control`, a hostd host `tag:tower-hostd-target` (beside its
`tag:host`), and workstream's `tag:workstream`; those grants are the whole
of who reaches the apiserver, the registry and hostd's direct streams.

## On tower's machine

### 1. The apiserver

```sh
useradd --system --home-dir /var/lib/tower --shell /usr/sbin/nologin tower
install -m 0755 bin/tower-apiserver bin/tower /usr/local/bin/
install -d -m 0755 /etc/tower
echo "TOWER_LISTEN=$(tailscale ip -4):8080" > /etc/tower/apiserver.env
# What a box of a repository without a devcontainer is made of when
# workstream names no fallback_image: workstream's own WORKSTREAM_BOX_IMAGE.
echo "TOWER_DEFAULT_BOX_IMAGE=" >> /etc/tower/apiserver.env
install -d -o tower -g tower -m 0700 /var/lib/tower
```

**The key-encryption key** seals every Secret at rest
(`docs/decisions/secrets.md`): a file the `tower` user alone reads, an id
and 32 random bytes. Without it no Secret can be written, and the
apiserver will not start while any is stored. Make it once, then copy it
to the vault: a backup of the database is of no use without it.

```sh
umask 077
printf 'k1 %s\n' "$(head -c 32 /dev/urandom | base64)" > /var/lib/tower/secrets-kek
chown tower:tower /var/lib/tower/secrets-kek
```

To rotate it, move the old one aside, make a new one, and start the
apiserver with `--secrets-kek-previous` naming the old one once (add it to
the unit's `ExecStart`); it seals everything again under the new one.

**The ticket key** signs the tickets of direct streams
(`docs/decisions/traffic.md`). The apiserver makes it on its first start,
`/var/lib/tower/ticket-key`, and its public half beside it,
`ticket-key.pub`, which every hostd verifies tickets with.

```sh
install -m 0644 deploy/tower/tower-apiserver.service /etc/systemd/system/
systemctl daemon-reload && systemctl enable --now tower-apiserver
```

### 2. The admin token

Root on the machine reaches the apiserver through its admin socket, as an
administrator; the first token is made there, and is shown once:

```sh
TOWER_SERVER=unix:///run/tower/admin.sock tower token create admin --role admin --secret-file /root/tower-admin.token
```

From then on the CLI runs anywhere on the tailnet:

```sh
export TOWER_SERVER=http://<tower's tailnet name>:8080 TOWER_TOKEN_FILE=~/tower-admin.token
```

### 3. The registry

zot, as `zot.service`, every client signing in. Its certificate is the
machine's tailnet one, which `tailscale cert` makes (Docker and BuildKit
trust it as they trust any public certificate):

```sh
tailscale cert --cert-file /etc/tower/zot.crt --key-file /etc/tower/zot.key <tower's tailnet name>
htpasswd -bBc /etc/tower/zot.htpasswd hostd "$(head -c 24 /dev/urandom | base64 | tr -d '/+=' | tee /root/registry-hostd.password)"
TOWER_ZOT_ADDRESS=$(tailscale ip -4) TOWER_ZOT_PORT=5000 TOWER_ZOT_HTPASSWD=/etc/tower/zot.htpasswd \
  TOWER_ZOT_TLS_CERT=/etc/tower/zot.crt TOWER_ZOT_TLS_KEY=/etc/tower/zot.key \
  deploy/registry/install.sh
```

The `hostd` user is what every hostd pulls and pushes as; its password goes
to each host (below). `tailscale cert` must run again before the
certificate expires (a timer of the operator's), then `systemctl restart
zot`.

zot keeps its images in `/var/lib/zot/storage`: give `/var/lib/zot` a disk
of its own, mounted there before install.sh runs. A request may take up to
an hour (`readTimeout`, `writeTimeout`): a layer pushed from a target behind
a slow uplink takes minutes, and zot's own default cuts it off at one. Images are rebuilt on demand, so the
registry is not backed up.

### 4. Backing up the store

The store is `/var/lib/tower/tower.db` (SQLite). litestream replicates it
continuously to an S3 bucket, here the configuration repository's Garage
(`infra: stacks/garage`), with an access key that writes that bucket alone.
The key-encryption key is never in that bucket: it is in the vault, and a
backup restores only with both.

```sh
cat > /etc/litestream.yml <<EOF
dbs:
  - path: /var/lib/tower/tower.db
    replicas:
      - type: s3
        endpoint: https://<garage's tailnet name>
        bucket: tower-litestream
        path: tower.db
        region: garage
        force-path-style: true
EOF
cat > /etc/default/litestream <<EOF
LITESTREAM_ACCESS_KEY_ID=<key id>
LITESTREAM_SECRET_ACCESS_KEY=<secret>
EOF
chmod 0600 /etc/default/litestream
```

Install litestream from its release (a `.deb`), run its unit as the `tower`
user (`systemctl edit litestream`: `User=tower`, `EnvironmentFile=/etc/default/litestream`),
and enable it. To restore, with the apiserver stopped:
`litestream restore -o /var/lib/tower/tower.db /var/lib/tower/tower.db`,
then the KEK from the vault into `/var/lib/tower/secrets-kek`.

Where tower prunes the registry ("Pruning the registry"), a restored
database may hold goldens whose images went after it was written. A box made
of one fails as its image is pulled, on any target that does not hold it
still, until two of tower's hourly looks have not found the image; the box
is then made of the image built again (logged as `deleted a golden whose
image the registry lost`). While another box that ran uses the golden, it
stays instead (logged as `the registry lost the image of a golden a box
uses`), until that box is deleted.

### 5. A hangar target

A hangar target is one project of a hangar endpoint, which tower uses
with that project's service token (`docs/decisions/layers.md`); tower
runs its provider itself, and nothing is installed on the hangar host.
The hangar must be a release with `NetworkInterface.aliases`
(hangar#220, commit 391a1de, or later): tower names each environment on
its workstream's network by an alias, which an earlier hangar drops,
leaving no environment reachable by its name.
Its boxes run tower-guest, which the apiserver writes into them; its
mirrors and builds run in a system container of the target's own,
`tower-sys-*`, made from the release's system image, which joins the
tailnet to push to the registry (`docs/decisions/images.md`). The
mirrors reach their repositories through the container's tailscaled's
proxy: a repository on the tailnet, such as workstream's own git
service, needs a tailnet grant from the container's tag (tag:tower-system)
to its port, and GitHub is reached directly through the same proxy.

```sh
install -d -m 0755 /usr/local/lib/tower
install -m 0755 bin/tower-guest /usr/local/lib/tower/tower-guest
cat >> /etc/tower/apiserver.env <<END
TOWER_GUEST=/usr/local/lib/tower/tower-guest
TOWER_PUBLIC_URL=http://$(tailscale ip -4):8080
TOWER_REGISTRY=<the registry's tailnet name>:5000
TOWER_SYSTEM_IMAGE=<below>
END
```

**The system image** is the release's `tower-system_TAG_linux_amd64.tar`,
an OCI layout. Push it to the registry from a machine on the tailnet with
this repository, and set `TOWER_SYSTEM_IMAGE` to it by the digest crane
prints, named by `TOWER_REGISTRY` (each target pulls it by its own
`registry_host`):

```sh
mkdir tower-system && tar -xf tower-system_TAG_linux_amd64.tar -C tower-system
go tool -modfile=tools/tools.mod crane push tower-system <registry>/tower/system:TAG
```

**Pruning the registry.** tower deletes the box images nothing uses
(`docs/decisions/images.md`, "What goes from the registry") once it is
told to, in `/etc/tower/apiserver.env`:

```sh
TOWER_REGISTRY_GC=report
TOWER_REGISTRY_GC_SECRET=hangar-registry-push
```

The Secret is one of project `system`, with the keys `username` and
`password` of a registry user who may delete. `TOWER_REGISTRY` must be set,
too. `TOWER_REGISTRY_BUDGET` and
`TOWER_REGISTRY_BUDGET_LOW` (such as `100Gi` and `75Gi`, the defaults) are
what the registry may hold, and what it is brought down to once over it.
Start with `report`, which deletes nothing, restart the apiserver, and
read what it would delete, for more than 7 days if the images nothing
names are to show:

```sh
journalctl -u tower-apiserver | grep -E 'looked at the registry|would delete'
```

Before deleting, upgrade every hostd host to this release: an older hostd
may say that every image is pushed when it has just started and does not
know yet. Then set `TOWER_REGISTRY_GC=delete` and restart it; the days
counted in `report` stand, unless more than a day passes without a look. zot
frees the disk at its own collection, some hours after.

**The registry's public side.** hangar pulls by a name the hangar host
reaches, which the tailnet is not: the registry's public one, read-only,
open to the hangar host's address alone, with a login of its own
(`docs/decisions/images.md`). zot as installed above listens on the
tailnet alone, with the tailnet name's certificate; these steps do not
make the public side. Before a hangar target is made, the registry must
answer at the target's `registry_host` with a certificate for that name,
and serve nothing but pulls there. `docs/runbook/hangar-operations.md`
builds it, and goes on from here: the hangar tenant, a target per
product, rotating credentials and sizing a Plan.

**The target**: its project's service token, a read-only registry login
for hangar's pulls, a writing one for its builds, and a tailnet auth key
for its builder, each a Secret in the reserved project `system`, then the
Target:

```yaml
apiVersion: targets.tower.hangarlab.cloud/v1alpha1
kind: Target
metadata: {name: hangar-main}
spec:
  hangar:
    endpoint: https://api.hangar.example
    project: tower
    credential_secret: hangar-token           # key "token"
    registry_pull_secret: registry-pull       # key ".dockerconfigjson"
    registry_host: registry.example.com:5000  # as hangar pulls
    registry_push_secret: registry-push       # keys "username", "password"
    tailnet_auth_secret: builder-authkey      # key "authkey"
    base_images:                              # tower's name: hangar's Image
      ubuntu-24.04: ubuntu-24-04
```

`tower get target hangar-main` says whether hangar answers, the project's
room by its quota, and whether the system container answers and is on
the tailnet. The project's Plan must allow a network per workstream and
one more, and the disk of every box plus the system container's (a 4Gi
disk and a 2Gi root at first, growing up to 50Gi and 10Gi;
`hangar-operations.md`).

**Checkouts and pushes over hangar's endpoint service.** On a hangar with
EndpointService and NetworkEndpoint (hangar#224, or later), a box takes
its checkouts from the system container, and posts its pushes to it,
directly (`docs/decisions/traffic.md`). The system container offers port
7480 to the target's networks as EndpointService `tower-sys-*`, with a
SecurityGroup of the same name that lets each workstream network in.
Each workstream network has a NetworkEndpoint `tower-ep-*`, so the
Plan's `network_endpoints` must allow one per workstream network (20 by
default). The first tower with this to start on a target restarts its
system container once, to put it in the security group. hangar#224 is
optional: on a hangar without it, out of `network_endpoints`, or with an
endpoint not Connected, tower relays the tars through itself. The
target's facts say which: `mirror transport` (`endpoint`, or `relay:`
and why), and `mirror transfers`, counted each way since tower started,
with why the last was relayed. The system image must be this release's,
which runs `tower-system serve`; an older one is relayed to.

**VMs.** A machine's VM boots one of hangar's catalogue Images (hangar's
`deploy/catalog`), by the name `base_images` maps its blueprint's
`base_image` to. The target's status lists the base images it offers,
those of the map whose Image hangar has, each with the Image's sha256 as
its digest; a fact `base images not in hangar` names the others. A
machine of a base image the target does not offer is refused as it is
applied or placed, saying which it offers. Its root disk is at least the
Image's size. tower adds nothing to hangar's catalogue: an Image is the
hangar operator's. A catalogue image has no ansible, so a machine's
golden builder installs ansible-core first, from the image's own package
repositories (apt or dnf), which the VM must reach.

tower reaches root in a VM with its own SSH, over hangar's port forward
to the VM's port 22: hangar's exec into a VM logs in as the image's
default user, never root, and tower needs no platform SSH CA. The key is
the target's, `hangar-ssh-<target>` in the reserved project `system` (key
`SSH_PRIVATE_KEY`), which tower makes when the target has none and
deletes with the Target; cloud-init gives its public half to root. A
VM's host key is pinned on its Instance (`status.ssh_host_key`) as the
VM first answers, and every later connection must present it
(`docs/decisions/traffic.md`). Deleting the key Secret makes a new key at
once: VMs made with the old one are then unreachable, and are made again
by deleting their machines.

**hangar's machine calls.** Each of these holds one of hangar's machine
calls while it is open: an editor stream or followed log (a port
forward), an operation in a box (an exec), and each running VM's one SSH
connection (a port forward, kept open between operations), whatever runs
in it: its operations are sessions on that connection, up to 60 at once,
which the VM's sshd is set to take (`MaxSessions 64`, a drop-in tower
writes through the VM's user_data); one more waits for one to end. A
target whose metrics someone watches, as workstream's target page does,
holds one on each of hangar's nodes for as long: workstream has one watch a
target, whoever looks, and each other client one of its own. Where
the Plan has `machine_calls`, set it to the most of these open at once,
and more; a hangar without it has a fixed cap of 64 a tenant.

**hangar's front door.** A hangar reached at an `https` endpoint is reached
through its front door, hangar-edge, which holds each client address to
limits of its own (hangar's `internal/edge/front/limits.go` and
`docs/decisions/front-door.md`). Every hangar target of a tower reaches an
endpoint from the tower host's one address, so they share those limits,
with whatever else on the host calls the same hangar. Past them the front
door closes a new connection as it accepts it, which tower sees as `EOF`
in a WebSocket's or a call's handshake, and answers a request 429. tower
paces each endpoint's targets together, below the front door's defaults
(`internal/provider/hangar/front.go`):

| What | hangar-edge allows a client | tower's default | Flag of `tower-apiserver` |
|---|---|---|---|
| new connections: one for each exec and each port forward, and the few that every call shares | 10/s, burst 50 | 8/s, burst 40 | `--hangar-conn-rate`, `--hangar-conn-burst` |
| requests: each call, and each WebSocket's upgrade | 20/s, burst 100 | 16/s, burst 80 | `--hangar-request-rate`, `--hangar-request-burst` |
| connections open at once: each open exec, port forward and VM connection holds one | 64 | 48, of which the WebSockets may hold 40, less the metrics watches open | `--hangar-max-conns` |
| requests in flight at once, each open WebSocket one | 128 | 96 | `--hangar-max-requests` |
| a target's mirror operations running at once (fetches, reads, checkouts, origins, pushes) | | 8 | `--hangar-mirror-ops` |

An operation waits for its turn rather than failing. A WebSocket past
the 40 open waits for one to close; the calls always keep 8 connections
of their own.

**What comes first.** The data plane's calls (`EnvironmentService`:
a person's push, fetch, exec and the rest) go before the controllers'
work. Background work takes at most three quarters of each rate and of
a target's mirror operations (6 of 8). The rest is kept for the data
plane, so a push does not queue behind a reconcile's fetches of a large
product. Within each class, work waits first come, first served.

**Refusals.** The front door refuses a connection by closing it as it
accepts it. tower sees that as an `EOF`, or a reset, on a connection it
had opened, before its request was answered. Such a request, and the
front door's own 429 or 503, is tried again after a jittered backoff, up
to 6 times, waiting out a 429's `Retry-After` and a little more. After
that it fails as unavailable, and the controller's own backoff applies.
A connection that cannot be opened at all, refused, timed out, a name
that does not resolve or a certificate that does not verify, is no
refusal. It fails at once as unavailable, as hangar being down does. tower
logs the refusals at most every 30 seconds, as `hangar's front door
refused requests`, with how many there were. To see whether the front
door refuses tower from its side, look in hangar-edge's log for `refused
connections past the limits`, and for tower's address among the 429s.

The calls share a few HTTP/2 connections, opened one at a time, and each
exec or port forward opens one of its own. So the connection rate is
mostly a rate of execs. A product of many repositories fetches at most 6
at a time on each target, which leaves the rest of the rate to its boxes
and VMs. If the front door's limits are lowered, lower tower's flags
below them. An `http` endpoint, such as a testbed's hangar without its
front door, is paced the same way, and served over HTTP/1.1 with up to 8
calls in flight. A tower restarted starts with full bursts, which the
retries cover if the front door's are not.

On hostd, a machine whose blueprint names no `net_alias` is named on its
workstream's network by the machine's own name, not its blueprint's: what
reached a machine by its blueprint's name reaches it by the machine's, or
the blueprint sets `net_alias`. A machine made before keeps the alias it
has, its blueprint's, which its status says, until it is made again.

### 6. Upgrading tower's machine

From a release unpacked in a directory of its own
(`docs/runbook/release.md`), its `SHA256SUMS` checked against the digest
in the release notes. Environments on every target run on while the
apiserver is down; workstream's calls fail until it is back.

```sh
TAG=<new tag>
dir=/usr/local/lib/tower/releases/$TAG
bak=/var/lib/tower-backup/pre-$TAG
install -d -m 0700 "$bak"
systemctl stop tower-apiserver
cp -a /usr/local/bin/tower-apiserver /usr/local/bin/tower /usr/local/lib/tower/tower-guest \
  /etc/systemd/system/tower-apiserver.service /etc/tower/apiserver.env "$bak"/
sqlite3 /var/lib/tower/tower.db "VACUUM INTO '$bak/tower.db'"
install -m 0755 "$dir"/bin/tower-apiserver "$dir"/bin/tower /usr/local/bin/
install -m 0755 "$dir"/bin/tower-guest /usr/local/lib/tower/tower-guest
install -m 0644 "$dir"/deploy/tower/tower-apiserver.service /etc/systemd/system/
```

`VACUUM INTO` copies the rows alone, not the pages the database has freed,
which can be most of its file, and leaves the live file as it is. It fails
if `$bak/tower.db` is already there, from an earlier try at the same tag:
move that one away first.

If the release's system image changed (its notes say so, or its
`tower-system_TAG_linux_amd64.tar`'s digest differs from the one
`TOWER_SYSTEM_IMAGE` names), push it as "5. A hangar target" says, as
`tower-builder`, and set `TOWER_SYSTEM_IMAGE` in `/etc/tower/apiserver.env`
to the new digest. Each hangar target then makes its system container
again on the new image; its disk, and so its mirrors and tailnet state,
stay. A box reads its image's ENV through its target, to leave the caches
an image places where they are (`docs/decisions/devcontainers.md`): a
system container or a hostd from before that returns none, so upgrade the
system image here, then each hostd host ("Upgrading" below), before
relying on it. Then:

```sh
systemctl daemon-reload && systemctl start tower-apiserver
journalctl -u tower-apiserver -n 50 --no-pager
TOWER_SERVER=unix:///run/tower/admin.sock tower get targets
```

Every target should be Reachable and Reporting again within a few
minutes, and a hangar target's facts show its system container Ready.
The key-encryption key and the ticket key are untouched by an upgrade;
the KEK's copy in the vault is still the one that restores a backup.

**Then remove what older upgrades left**, once every target is Reachable
and Reporting and not before: until then a rollback may need it. The
3 backups and the 3 releases with the latest dates stay, this upgrade's
among them.
First see what would go:

```sh
older() { ls -dt "$@" | tail -n +4; }
older /var/lib/tower-backup/pre-*/
older /usr/local/lib/tower/releases/v*/
```

and if every line may go, delete them:

```sh
{ older /var/lib/tower-backup/pre-*/; older /usr/local/lib/tower/releases/v*/; } | xargs -r rm -r --
```

Anything else in the two directories is not an upgrade's, and stays.

**Rolling back** is the same in reverse: stop the apiserver, put the
binaries, unit and env back from `$bak`, and start it. Put the database
back from `$bak/tower.db` only if the new release changed it in a way the
old one cannot read (its notes say so), minding what "4. Backing up the
store" says of a restored one's goldens; otherwise keep the current one,
which holds everything done since. litestream ("4. Backing up the store")
goes on replicating whichever is in place. The backups kept go 3 upgrades
back. An older release can still be installed again
(`docs/runbook/release.md`), but not with the database it had.

## On each hostd host

A hostd host needs a ZFS pool (`docs/decisions/hostd-storage.md`), KVM
(`/dev/kvm`: VMs never run without it) and the tailnet.

### 1. What its drivers run on

```sh
deploy/hostd/install-deps.sh        # ZFS, Docker (live-restore), Cloud Hypervisor, its firmware, BuildKit and its build network, the tailscale boxes run
zfs create -o mountpoint=none <pool>/hostd   # or tower/hostd on a pool named tower
install -m 0755 bin/hostd /usr/local/bin/
install -D -m 0755 bin/tower-guest /usr/local/lib/tower/tower-guest
```

The base images machines boot are tower's (`docs/decisions/
base-images.md`): tower asks the target for each through a BaseImage
(`tower get baseimages`), and hostd makes it, a pinned cloud image made
raw in `/var/lib/tower-hostd/base-images` with ansible-core installed;
the target's status lists them with their digests (`tower get target
NAME -o yaml`, `status.base_images`). Once the Target exists, hostd makes
all five, a download and an apt install each: some minutes, during which
a machine of one not made yet waits. No operator step makes them.

An image already in the directory that hostd did not make, as an
operator's, is kept as it is: hostd hashes it and reports it with no
source. Delete `NAME.raw` to have hostd make it again at its next look;
the goldens of machines of it are then built again, of its new digest. A
making that failed is tried again past its backoff (10 minutes,
doubling), as the target's status says, or at once with `tower retry
baseimage NAME` (`tower get baseimages` names them). Until a new pin is
made, machines are made of the image the host holds.

hostd's flags default to these paths and to the dataset `tower/hostd`;
change `--zfs-dataset` in the unit for another pool. A box that joins a
tailnet (`docs/decisions/tailnet.md`) runs the tailscale install-deps.sh
puts in `/usr/local/lib/tower/tailscale` (`--tailscaled`, `--tailscale`);
a host without it fails such a box and says so in its log at start.

Build steps run on the bridge `tower-build0`, on 10.231.0.0/24
(`docs/decisions/images.md`); where the host already has that network,
run install-deps.sh with `TOWER_BUILD_SUBNET` set to another.

install-deps.sh also fences the guests (`docs/decisions/traffic.md`): the
unit `tower-guest-network` loads `/etc/tower/guest-network.nft` before
Docker starts, and Docker requires it. Other containers on the host, such
as upkeep's stacks on their own `br-*` networks, are not fenced; one run
with `docker run` on Docker's default bridge is. Guests resolve through
hostd's `--guest-dns`, public servers (1.1.1.1 and 9.9.9.9 unless set),
since the fence drops what they send to the host's own resolver. `nft list
table inet tower_guest` shows its counters, and the journal its refusals,
prefixed `tower-guest:`. A site's exceptions to the fence go in
`/etc/tower/guest-network.d/*.nft` (bare rules, e.g. `ip daddr
192.0.2.10 udp dport 41643 return`), which install-deps.sh creates empty
and never touches; check with `nft -c -f /etc/tower/guest-network.nft`,
then `systemctl reload tower-guest-network`.

**A host with an NVIDIA GPU** can give it to the boxes that ask
(`docs/decisions/box-gpu.md`). Beside the driver, install NVIDIA's container
toolkit, 1.20.1 or later, and the driver's graphics packages at the driver's own version,
which its compute packages (`nvidia-driver-cuda`) leave out. On Debian, from
NVIDIA's repository:

```sh
apt-get install --no-install-recommends nvidia-container-toolkit nvidia-vulkan-icd libegl-nvidia0
systemctl restart docker    # if the toolkit is new here; containers run on (live-restore)
```

Docker looks for the toolkit only as it starts. Until then a box that asks
for the GPU fails, saying `could not select device driver`. Leave Docker's
`default-runtime` unset: with NVIDIA's as the default, an image can take the
GPU for a box that did not ask. hostd needs no restart. At its next report
the target's `status.capacity.gpus` names the GPU, or its fact `gpu` says
what is missing.

To lend the GPU to a VM, first stop or delete in tower every box that has
it. hostd starts again a container stopped by hand, and the driver cannot be
unloaded while one uses it. Once the GPU is back, and before starting a box
that has it, make `nvidia-uvm`'s device files again, whose number may have
changed:

```sh
rm -f /dev/nvidia-uvm /dev/nvidia-uvm-tools && systemctl restart nvidia-cdi-refresh
```

### 2. Its target and token

As an administrator, the Target and its ROLE_HOSTD token:

```sh
tower apply -f - <<'EOF'
apiVersion: targets.tower.hangarlab.cloud/v1alpha1
kind: Target
metadata: {name: host-c}
spec: {hostd: {}}
EOF
tower token create hostd-host-c --role hostd --target host-c --secret-file hostd.token
```

A box there may use up to 2 CPUs and 4Gi. For a host with room for more, set
`box_cpu` and `box_memory` in its settings, at any time: the boxes it runs
take them without a restart, less memory once they are stopped
(`docs/decisions/box-limits.md`). `tower apply` replaces the whole `spec`,
so start from the one the target has (`tower get target host-c -o yaml`):

```yaml
spec: {hostd: {}, settings: {box_cpu: "8", box_memory: 8Gi}}
```

Upgrade hostd before setting them: one that does not know them leaves the
boxes it runs as they are. Check a box on the host:

```sh
docker inspect -f '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}' <container>
```

Copy `hostd.token` to the host as `/etc/tower/hostd.token`, root's alone
(0600): hostd refuses a token file anyone else can read. Copy tower's
`/var/lib/tower/ticket-key.pub` to `/etc/tower/ticket-key.pub`, and the
registry user's password to `/etc/tower/registry.password` (0600).

```sh
cat > /etc/tower/hostd.env <<EOF
TOWER_URL=http://<tower's tailnet name>:8080
TOWER_TARGET=host-c
HOSTD_DIRECT_LISTEN=$(tailscale ip -4):7443
TOWER_REGISTRY=<tower's tailnet name>:5000
TOWER_REGISTRY_USER=hostd
EOF
install -m 0644 deploy/hostd/hostd.service /etc/systemd/system/
systemctl daemon-reload && systemctl enable --now hostd
tower get target host-c     # Reachable and Reporting, its pool and drivers among its facts
```

### What runs where

| What | Where |
|---|---|
| disks | datasets and zvols under `tower/hostd/disks`, a box's mounted under `/var/lib/tower-hostd/disks` |
| goldens | `tower/hostd/goldens/<name>@<name>` |
| mirrors | `tower/hostd/mirrors`, one dataset per repository |
| containers' processes | `/var/lib/tower-hostd/processes/<container>` |
| VMs | a Docker container each (`tower.hangarlab.cloud/driver=vm`), its console log in `/var/lib/tower-hostd/vms/<name>` |
| hostd's ssh key for VMs | `/var/lib/tower-hostd/vm-ssh` |

Nothing of a Secret's value is written on the host's disks: it reaches a
guest as the environment of one command or process, or as a box's secret
file, which is held in memory, on a tmpfs every box container has at
`/run/tower/secrets`, its path in the box a link to it; and git's tokens as
the environment of one git command. A machine takes no secret files.

### A list or read of processes that does not come back

tower and hostd each log a list of processes, or a read of one's output
that does not follow it, once it has run for ten seconds, when it then
ends, and when it is cancelled sooner: its caller left, or the connection
it came on broke. Read both logs for the same instance and time:

```sh
journalctl -u tower-apiserver | grep -E 'call=(List|Attach)Process' # on tower's machine
journalctl -u hostd | grep -E 'call=(List|Attach)Process'           # on the host
```

`stage` is what it waits for. In tower's log:

- `opening the environment` includes waking a stopped one, which may well
  take longer than ten seconds.
- `... on the target` is the target. On a hostd target, hostd's log says
  more: `... in the guest` is the container or the VM. If hostd logs
  nothing of it, the call did not reach hostd, or its answer did not reach
  tower. A hangar target has no such log; listing a box's processes there
  includes its boosts' and writing back what those changed.
- `recording how it ended` of a read is mostly tower's own store, but on a
  hangar target it may list the box's processes on the target again.
- `sending ... to the caller` is the client, or the network to it, not
  taking the answer. hostd's `sending its output to tower` is the same one
  hop earlier, and often follows from it.

A `still running` line with no `ended` after it is a call that is still
held, or was when the process stopped. If tower logs nothing at all of a
call its client waits on, the call did not arrive or was still being
authenticated, or its answer was sent and lost on its way back.

### Known limitations

- **A machine's playbook runs as root unless its blueprint names a
  user.** tower runs a blueprint in its VM with `ansible-playbook
  --connection=local`, as root; workstream runs it over ssh as its VM
  user. A blueprint written for workstream's way (become tasks through
  sudo, the others and `~` the user's), such as `workstream-dev`
  (`workstream: src/machine/playbooks/workstream-dev.yml`), converges as
  written only when its client sets `Blueprint.run_as` to that user:
  tower then makes the user, with a home and passwordless sudo, and runs
  both phases, the ready check, and the commands, processes and files the
  client's calls make in the machine as it
  (`docs/decisions/machine-blueprints.md`). Without it, its `become:
  false` tasks land in root's home and its ready check reads root's. A
  blueprint reading `ansible_user` is given it by its client, in its
  golden vars; tower sets none. The blueprint is carried unchanged.

### Upgrading

Replace `/usr/local/bin/hostd` and `/usr/local/lib/tower/tower-guest`, then
`systemctl restart hostd`: containers and VMs run on, as Docker's; a VM
gets the new tower-guest the next time hostd reaches it. A container gets
it the next time it starts: a box running since before keeps the older one
until it is stopped and started, and what needs the newer one (carrying its
files to another target, `docs/decisions/traffic.md`) says so.

A workstream network made by a hostd older than the guest fence keeps its
`br-*` bridge, which the fence does not match: `docker network ls --filter
label=tower.hangarlab.cloud/driver=network` lists them, and `ip link`
shows which are not `twr*`. Each is made again, fenced, once its
workstream's guests are gone.

## Removing a target

A target is deleted once no Placement declares it, primary or secondary,
and no Instance names it: move or delete its projects' Placements first,
and let their boxes and machines go. Then:

```sh
tower delete target hangar-main
tower get target hangar-main -o yaml   # status.remaining, status.last_error
```

The Target stays, being deleted, while tower tears down what it made
there (`docs/decisions/placement.md`): its goldens first, each image or
snapshot deleted on the target, then, on a hangar target, every object
labelled `tower/target=<name>` in the hangar project: containers and
VMs, then their disks, networks once nothing is on them, the golden
images and the registry login, the system container `tower-sys-*`, its
disk and its network included, and the network endpoints, the
endpoint service and, once the system container is gone, its security
group. The target's ssh key Secret goes
with the Target. hangar deletes in its own time. `status.remaining`
lists what is left, and `last_error` what keeps it, such as hangar
refusing the token: write the credential Secret again and the teardown
goes on. `status.remaining_known` false says the teardown has not yet
listed the target, so an empty `remaining` does not mean nothing is
left. The Target goes once nothing is left; on a hangar target, tower
then stops its provider.

The images of box-image goldens, the boxes' images built on the target,
are in tower's registry, not on the target, and outlive it. Nothing names
them once the goldens are gone, so they go after 7 days where tower prunes
the registry ("Pruning the registry"), and are yours to remove by hand
where it does not.

A target that will not answer again, a hangar project gone or a host
retired, is abandoned by an administrator:

```sh
tower target abandon hangar-main
```

It goes at once. What its teardown last found left is printed, and logged
by the apiserver as a warning, unconfirmed; if the teardown never listed
the target, as when its token was refused from the start, it says what
is left is unknown. On a hangar target, what is left counts against the
project's quota; list it, and delete it there by hand:

```sh
for k in containers virtualmachines disks networks customimages secrets \
    networkendpoints endpointservices securitygroups; do
  hangar get "$k" -p <project> -l tower/target=hangar-main
done
```

A target not being deleted is refused.
