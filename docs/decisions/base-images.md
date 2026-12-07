# tower declares the base images and asks each hostd target for them

Status: accepted, 2026-12.

## Context

A machine's VM boots a base image (`Blueprint.base_image`). On a hostd
host an operator made each one by hand, with a script that knew
`ubuntu-24.04` alone; a hangar target maps tower's names to hangar
catalogue Images (`HangarTarget.base_images`). A base image the target
lacked failed the machine's instance as it started, after its golden had
been asked for, and a golden's inputs named the image only: an image
made again under the same name left every golden of it as it was.

A VM's OS is to be a choice among Ubuntu 22.04, 24.04 and 26.04 and
Debian 12 and 13 (decided with the human 2026-12-07; RHEL-family later, a
tower change), all apt-based, so playbooks written for one mostly run on
the others. Which images a host holds, and when one is made, made again
or tried again, is policy, and policy is tower's (`layers.md`): hostd
makes, reports and deletes what it is told.

## Decision

- **tower declares the base images** (`internal/apiserver/
  declaredimages.go`): each a distribution's cloud image pinned by URL and
  sha256, and the packages apt installs in it (ansible-core, which a
  golden phase runs). A new image or a new pin is a change to that file.
- **tower asks each hostd target for each through a `BaseImage`**, a
  global kind of its own (`proto/tower/targets/v1alpha1/
  base_image.proto`): spec {target, image, url, sha256, packages,
  keep_found, attempt}, which tower's base image controller alone writes,
  one per declared image and hostd target; status {phase MAKING, READY or
  FAILED, digest, source, message}, which the target's hostd alone writes
  (its ROLE_HOSTD token may get, list, watch and write the status of its
  own target's). A kind of its own rather than a list on the Target: the
  Target's spec is the administrator's, and its status the provider's and
  tower's counts; a BaseImage has a spec tower changes, a status hostd
  reports, and a lifetime (made, pinned again, deleted) of its own, as an
  Instance has, and hostd follows it as it follows Instances. Its Target
  owns it, so it goes with the Target, a store restored included.
- **hostd makes, reports and deletes exactly what it is told**
  (`internal/hostd/baseimages.go`): a BaseImage whose image the host does
  not hold as its spec says it makes, one at a time, and reports; a
  making that failed it does not try again for the same spec; a made
  image no BaseImage names it deletes. It keeps nothing of its own but
  each image's `NAME.json`, a cache of its digest and of what it was made
  of, which it computes again (with no source) when lost. A made image no
  BaseImage names goes only once unnamed for the sweep's grace
  (`--sweep-grace`), as what an Instance no longer names does, so a store
  restored or a tower started afresh does not wipe images of gigabytes
  before it asks for them again. The making is
  `make.sh` (`internal/hostd/driver/baseimages`), the cloud image fetched,
  checked, made raw and its packages installed in a chroot, run in a mount
  namespace and process group of its own, under the image's lock; hostd
  stopping mid-make stops it with SIGTERM, whose trap undoes its loop
  device, and the driver sweeps what a making killed outright left as it
  starts.
- **tower decides the rest.** A pin bumped changes the BaseImage, which
  the host then makes again. A making that failed is tried again past a
  backoff, 10 minutes doubling to 6 hours, as a golden's
  (`failures.md`): tower raises the BaseImage's `attempt` once it has
  passed, and the target's status says why it failed, when, and when it
  is made again. An administrator's `tower retry baseimage NAME`
  (RetryService.RetryBaseImage) raises it at once, the failures
  forgotten. An image hostd finds and did not make (its source not
  known, as an operator's) is kept (`keep_found`): making it again would
  rebuild every golden of it. An image no longer declared loses its
  BaseImage, and hostd deletes it.
- **Each target says which base images it offers**
  (`TargetStatus.base_images`): a hostd target's are written by tower
  from its BaseImages, each declared image with the digest of the image
  its host holds, whatever its phase, and why it is not READY when it is
  not (being made, or its making failed); a hangar target's by its
  provider, those of its map whose Image hangar has, the digest being the
  Image's sha256, and `base_images_known` once it has reported, none
  included. **An image the host holds is offered while a new pin of it is
  made, or after that making failed**: machines are made of it, from the
  goldens of its digest, and only an image with no digest at all makes
  them wait. tower's declared
  list governs what a target offers: a hostd target every declared
  image, a hangar target those its map names (and hangar has, once
  reported).
- **A machine of a base image its target does not offer is refused**: as
  it is applied, with FAILED_PRECONDITION, from the declared list and the
  target's map, so before any target has reported, and with its project
  not placed yet, if tower does not declare it; on a hangar target that
  reported hangar has none of its map's Images, every one; as it is
  placed, FAILED `UnknownBaseImage`. A machine of an image its target
  holds none of yet waits, PENDING `WaitingForBaseImage`. Both say they are checked again when the
  target's base images change, and are: the machine controller follows
  the Target.
- **A machine golden's inputs carry its base image's digest**
  (`MachineInputs.base_image_digest`), **hashed once it is not the first
  digest the target's status showed of that image.** tower records that
  first digest per target and image (an internal `BaseImageBaseline`
  record) as it writes or reads the target's status, before any machine
  asks, and forgets it with the target. A golden made before goldens
  carried digests, of `ubuntu-24.04` as an operator made it, keeps its
  hash: its host keeps that image, whose digest is the first. Once the
  image is made again, its digest differs, and the golden of every
  blueprint of it is another: the warm controller builds it for every
  blueprint used within `warm_window` at once, and a machine is made from
  its blueprint's newest ready golden meanwhile, `GoldenStale` saying the
  base image was made again (`machine-blueprints.md`). A golden whose own
  digest differs from the current one under the same hash (its baseline
  lost) is built again under an epoch.
- **A VM boots only the image tower hashed.** A golden's builder's
  Instance carries the digest tower read (`InstanceSpec.base_image_digest`):
  hostd's VM driver hashes the image as it writes it onto the blank disk,
  and an image made again since leaves the disk blank and fails the
  start; the hangar provider compares the Image's sha256 and fails the
  instance `BaseImageChanged`. The golden fails, and is built again of
  the image the target has.

Not hashed from the start: every golden of `ubuntu-24.04` would be built
again the day this landed, for an image that did not change.

## Consequences

- A hostd host needs outbound HTTPS to Ubuntu's and Debian's image sites
  and their package mirrors, and some minutes once its target exists (a
  download and an apt install per image, a few GB of disk each); a
  machine waits for its image meanwhile.
- **Bumping a pin.** Ubuntu's: the release directory's `SHA256SUMS` gives
  the image's sha256. Debian's publish `SHA512SUMS` alone: download the
  file, check it against `SHA512SUMS`, then take its sha256. Upstream
  prunes old release directories (`release-YYYYMMDD/`,
  `YYYYMMDD-NNNN/`), so a pin may stop being fetchable: an image a host
  already holds is unaffected, but a new host, or one deleting its
  images, fails to make it until the pin is bumped. A bumped pin rebuilds,
  on each host once it has made the new image, the goldens of every
  blueprint of it used within `warm_window`.
- Debian's genericcloud images carry cloud-init (with its default user's
  sudo rule), sudo, useradd (passwd) and runuser (util-linux), which
  `run_as` needs, as Ubuntu's do (checked in the pinned images, 12 and 13
  of 2026-11-30); only ansible-core is installed. Their resolv.conf is a
  link into /run, which `make.sh` stands in for on a host without
  systemd-resolved. Ubuntu 26.04 carries sudo-rs as sudo, and keeps /boot
  on an extended boot partition, its 13th (24.04's is its 16th), which
  `make.sh` finds by its type; a testbed case converges a `become` task on
  it.
- To make an image again on a host, delete its `NAME.raw`: hostd makes it
  as its BaseImage says at its next look. A failed making is retried by
  its backoff, a pin changed, or `tower retry baseimage NAME`.
- A builder that booted the held image while a new pin was made, and
  starts after the new one replaced it, fails (its digest is pinned) and
  is built again of the new one.
- A hangar target's images get ansible-core in the golden's builder, as
  before; their digest is the catalogue file's, not of anything tower
  made.
