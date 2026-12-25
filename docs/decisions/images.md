# One shared registry; images are built on the target

Status: accepted, 2026-10.

## Context

A box runs an image: a repository's devcontainer, with add-ons layered on
it. hangar runs containers only from a registry (with a login per pull,
`hangar: docs/decisions/secrets.md`); a hostd host could keep images in its
own Docker. If each provider stored images its own way, every policy about
images would branch by provider.

## Decision

- **A registry of tower's own (such as zot), beside tower on the tailnet,
  holds every image a target runs.** Every target pulls from it.
- **tower decides when an image is built; the build runs on the target
  that runs it** (a project may declare several, `placement.md`; each
  builds its own): with Docker or BuildKit on a hostd host, with a builder in the
  hangar project on hangar. The result is pushed to the registry.
- **On a hostd host, the target that built an image uses it at once,
  from its own Docker; the push to the registry runs in the background.** (2026-10, after a
  cold box on a target behind a ~14 Mbit/s uplink spent ~8.5 of its ~10
  minutes sending a 1.6 GB image to the registry and pulling it straight
  back.) On a hostd host BuildKit exports the build to an OCI layout
  hostd keeps until the image is pushed; hostd loads that layout into
  Docker, tagged `<repository>:sha256-<digest>` because Docker's own image
  store cannot name an image it loaded by a manifest digest, and makes
  containers of it from there, with no pull. A build FROM an image not
  pushed yet reads it from its layout (a BuildKit named context), and
  resolving one reads its config there too. The push sends the layout
  byte for byte, so the registry holds the very digest the target runs,
  tagged with it so the registry's collection of untagged manifests never
  takes it. Other targets still pull from the registry.
- **On a hangar target, buildkitd pushes each build to the registry as it
  exports it, and the build answers once it has.** Its builder, the
  system container (`internal/system`), has no Docker to run an image
  from, and each of its calls is a process of its own, so it keeps
  nothing between them. The push goes through the container's tailscale
  proxy, as buildkitd's pulls do. Each build is pushed under a tag of its
  own (`build-<random>`): pushed untagged, it would take `latest` from
  the build before it, and the registry's collection of untagged
  manifests would take that one while a golden still names it. What goes
  from the registry stays tower's to decide.
- **tower also decides what is pruned from the registry**: "What goes from
  the registry" below.
- **Which images are built before any box asks is tower's too**: the
  add-on images of the sets a repository is used with (`box-addons.md`),
  and the images a project lists as WarmImages (`warm-images.md`).

Not a public registry: these images are gigabytes each, built often, and
carry toolchain configuration that has no reason to leave the tailnet.

**A hangar host reaches the registry without joining the tailnet** (a
public cloud joins no private network; decided 2026-10). The registry's
read side is open to the hangar host's public IP through an IP allowlist,
and hangar pulls with a read-only login of the registry's that is the
hangar target's own (`HangarTarget.registry_pull_secret`, kept in hangar as
a registry-auth Secret its containers name): every guest of the host leaves
through the same public IP, so the address alone says nothing of who
pulls. Pushing from a hangar target is its builder's: its system
container (`internal/system`), whose buildkitd pushes through the
tailscaled beside it, joined to the tailnet once with an auth key of the
target's (`HangarTarget.tailnet_auth_secret`), an identity the tailnet's
ACL limits to the registry; the host never joins. It pushes to the
registry's tailnet name (`--registry`), and tower names what it built by
the name hangar pulls (`HangarTarget.registry_host`): one registry, two
names.

**The builder reads tower's registry by its tailnet name alone, with its
push login** (decided 2026-12, after every add-on layer over a box image
built on hangar-ardge failed with 401 Unauthorized). A build FROM an image
tower named, as a box's add-on layer is FROM the image built just before
it, names it by `registry_host`, for which buildkitd has no login. The
provider tells each build call the registry's other name, and the image
driver gives BuildKit each reference the Dockerfile names by it as a named
context of that reference, the same image by the tailnet name: the image
is read where the builder already reads and writes, as `ResolveImage`
reads it, and the build's result is the same, a manifest digest being
the same by either name. Giving buildkitd the pull login for the public
name too was the other way, and is not taken: it would hand a second
credential of the target's to the builder, whose one identity on the
registry is the push login, and have its reads leave by the public side
while its writes go by the tailnet. A reference is found wherever the
Dockerfile writes it (a `FROM`, `COPY --from`, `RUN --mount=…,from=…`,
an `ARG`'s default, before a line's continuation), with `$NAME` and
`${NAME}` taken as the Dockerfile's own `ARG` defaults; one made of a
build argument given apart, or of `${NAME:-word}`, is not, and is read
by the public name and refused. tower gives no build arguments and
writes neither.

## What goes from the registry

Decided 2026-12, after the registry had grown to 88 GB of its 147 GB disk
in about two months. Policy is the apiserver's
(`internal/apiserver/registrygc.go`), as for every other golden; the
registry only frees what nothing in it refers to.

- **Only box images go** (`<project>/box`). The system images count in
  what the registry holds, and stay: a rollback needs the one before.
- **An image nothing names goes after 7 days unnamed in a row**, as tower
  saw it, looking each hour. What names one is a golden, an Instance, a Box
  or a WarmImage (its image or its Dockerfile), or the apiserver's own
  configuration, by digest or by tag, whatever name of the registry it
  uses. An image only a repository's own devcontainer names is not seen as
  named between its builds. The days are there for a build that has pushed
  and whose golden does not say so yet. They are counted from when tower
  first saw the image unnamed, since a reproducible build's manifest does
  not say when it was pushed, and start over after a day without a look,
  as an image named meanwhile would not have been seen. Most such images
  are the ones a box's add-on layer was built FROM: a build pushes both,
  and its golden names the last.
- **An image a golden names goes only when the registry is over its
  budget** (100Gi, `--registry-budget`): the goldens nothing references,
  the one made from longest ago first, until the registry would hold the
  low mark (75Gi, `--registry-budget-low`). What the unnamed images will
  free within their 7 days counts as freed, so the registry may stay over
  its budget until they go rather than lose goldens for it. There is no
  limit of age: an idle image costs nothing while there is room, and a
  rebuild takes minutes. A target's `golden_budget` does not count these,
  as its disk does not hold them.
- **The golden goes first, then its image.** The other way round, a golden
  would name an image that no longer exists, and every box made from it
  would fail. The golden is deleted at the version tower read, so a box
  made from it meanwhile keeps both.
- **No image of a project goes while a box image is built there.** Builds
  are reproducible, so one may push the very digest being deleted. A build
  that starts and ends within the one request that deletes its image is not
  caught, and leaves a golden whose image is gone.
- **A golden whose image is gone goes too, and is built again** when it is
  next asked for (`internal/apiserver/registryheal.go`): the image was
  deleted as above, by hand, or before tower's database was restored. An
  image hostd has not pushed yet looks the same, so its target must have
  said that every image is pushed (`ImagesPushed`) an hour or more after
  the golden was ready. The registry must answer that the image is not
  there when asked for it by digest, at two looks in a row, as one may be
  of a registry started without its disk.
- **The golden of a box whose instance ran stays though its image is gone**:
  the box would go back to waiting for a build, and fail if that does.
  tower logs a warning, and the golden goes once no such box is left. Until
  then a new box of it fails where the image must be pulled. A box whose
  instance never ran holds nothing, and is made of the image built again.
- **A look at the registry that fails deletes nothing**, nor does one that
  could not read what names its images.
- `--registry-gc=report` logs what would go, goldens whose image is gone
  among it, and deletes nothing; without
  the flag tower leaves the registry alone.

tower deletes an image by its digest, its tags with it, with the builders'
push login, which may already delete. zot frees the blobs at its own
collection, so the disk follows within hours.

The registry's own retention rules (zot has them, by age and by count) are
not used: the registry does not know which image a golden names.

## Consequences

- Providers need two primitives for images, build-and-push and run-from-the-
  registry, and policy does not branch. On hostd "push" means "pushed
  eventually": a build returns once the image is on the target.
- **A push that fails is tried again, after a wait that doubles up to five
  minutes, until it is done**, a hostd restarted taking up what the last
  left (the layouts are on disk). It never fails the golden: the image is
  fine where it runs. hostd reports it on its Target as the condition
  `ImagesPushed` (False, `Starting` until it has read what is left,
  `Pushing` or `PushFailed` with the images left and the last error, until
  all are pushed) and logs each failure.
- **hostd's sweep never removes an image not pushed yet**, whatever names
  it, and the layout it pushes from is no image Docker prunes.
- Nothing on the building target waits on a push, so tower's controllers
  wait on none: a box image golden is per target and its image is used
  only there. Should an image built on one target ever be run on another,
  the controller that places it must wait for that target's
  `ImagesPushed` to say it is in the registry; tower does not do that yet,
  as nothing asks it to.
- Until an image is pushed the host holds it twice: in Docker, and as the
  layout it is pushed from (both counted in `usage.images`).
- The registry is one more service to run and back up.
- **A build step runs on a network of its own.** A Dockerfile's `RUN` is a
  project's code, run by BuildKit on the host. BuildKit's OCI worker runs
  it in the host's network namespace unless told otherwise; on a hostd
  host it is told `networkMode = "cni"`: each step has a namespace of its
  own on the bridge `tower-build0` (no workstream's; `TOWER_BUILD_SUBNET`,
  10.231.0.0/24 by default), masqueraded out. The nftables table
  `tower_build` (`deploy/hostd/build-network.nft`, loaded as buildkitd
  starts) leaves it the internet and DNS: it drops what the bridge sends
  to the host, at any of its addresses, and what it sends to Docker's
  bridges (every workstream's network, a VM's container's among them),
  the tailnet, and any private, shared, link-local or multicast address
  but on port 53. Pulling a `FROM` and pushing the result are BuildKit's
  own, in the host's namespace, as they were. Two steps building at once
  share the bridge, and reach each other: nothing filters a bridge's own
  traffic without `br_netfilter`. The testbed's
  `TestABuildStepReachesNothingOfTheHost` holds this.
- **Known gap: one project can reach another's images.** Every hostd signs
  in to the registry as one user, which reads and writes every repository,
  and a box may name any image (`BoxSpec.image`, `fallback_image`, a
  devcontainer's `image`, a Dockerfile's `FROM`), so a project's box can be
  made of another project's image, or a build of one can push over
  another's repository. Accepted for the pilot, where one product is on a
  target; it must be closed before a second project shares a target, one
  of two ways:
  - the apiserver limits which of the registry's repositories a project
    may name (its own `<project>/` alone) in what it builds and runs, and
    names nothing else of tower's registry; or
  - each project has registry credentials of its own, scoped to its
    repositories, which hostd uses for that project's pulls and builds
    alone.
