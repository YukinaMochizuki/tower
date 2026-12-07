# A project's box images are kept warm by tower, as a WarmImage asks

Status: accepted, 2026-12.

## Context

A box's image is a Golden built on demand (`boxImageGolden`), named by the
hash of its inputs: a box naming an image builds it the first time any box
on the target asks, and again after its tag moves. Agents opening empty
boxes picked a dozen different images, each its own build, and a cold
build with an add-on layer took minutes of a box's open. The warm
controller already makes ahead the add-on images a repository's boxes ask
for (`box-addons.md`), but never an empty box's image.

workstream defines the images agents may open empty boxes of, as built-in
container blueprints a product may add to; tower decides how they are
kept: when they are built, rebuilt and let go (decided with the human,
2026-12-07). Putting the catalogue in a target's settings was rejected: it
puts agent-facing vocabulary in tower and makes each change an
administrator's.

## Decision

- **A project lists the images to keep warm as WarmImage objects**, one
  per image, project-scoped, applied and deleted by workstream as it
  applies Repository objects. Each names an image reference or an
  ImageBuild (Dockerfile and files), as a box does, and the add-on sets to
  keep it warm with, each in the order a box asks for them; none listed is
  the image without add-ons. A resource of its own, not a Project field: a
  catalogue entry has a status of its own (what is built where), and
  workstream adds or removes one without rewriting the others.
- **The warm controller keeps each image and add-on set built on every
  target the project's Placement declares** (`keepWarmImages`), with no
  box asking, once however many WarmImages list it. Its goldens are box
  image goldens like any, labelled as kept warm and annotated with each
  image and set they are kept for (`warmImageKey`): two tags that name
  the same image (`python:3.12`, `python:3.12-bookworm`) share one golden,
  which serves both, and one taken out leaves it to the other. They are
  outside the warm budget: an image holds no disk on the target
  (`images.md`).
- **The first golden of an image is the one a box of it makes on demand**
  (the same name and inputs), so a box opened while it builds waits for
  that build, and an image a box built before it was listed is taken as
  it is: each is built once. One built again for a moved FROM or for age
  is a golden of its own. A golden taken as warm, or let go and listed
  again, is no longer let go. A golden boxes made on demand, once taken
  as warm, is the warm controller's: when no WarmImage lists its image
  any more it is let go as any warm image golden is, deleted once nothing
  references it, and a box asking for it after builds it again.
- **A box naming the same image or build, with one of the add-on sets in
  the same order, is made of the newest ready golden of it**, as it is,
  without resolving its tag: a box of the catalogue never waits on the
  registry or a build. A box of anything else is built on demand as
  before.
- **What an image is is resolved again once each `warm_settle`**: its tag,
  or for a build every image its Dockerfile's FROMs and `COPY --from`s
  name (but earlier stages, `scratch` and build arguments), by digest,
  read as its `escape` parser directive says. When each image was last
  resolved is an internal record (`WarmImageLook`), kept across a restart
  and deleted with the image, or with its target when that goes. One that
  moved is built again at once. One older than `warm_max_age` (7 days)
  is built again within `warm_off_peak`, told apart from the one it replaces by when that one
  expired, as an aged warm golden is. The golden that served goes on
  serving until the new one is ready, and is let go then; one that failed
  keeps the old one serving, says why in the WarmImage's status, and is
  built again after its backoff (`failures.md`).
- **An image no WarmImage lists any more is let go** as a repository's
  warm golden is (`dropWarm`): deleted at once when no box or golden
  references it, else marked and deleted once nothing does. So is every
  WarmImage golden of a project that stops declaring the target.
- **A WarmImage's status is written from what is kept**, by a controller
  of its own, for each target its project declares: a project placed
  nowhere has none, and is not Ready (`Unplaced`).
- **A box may require commands of its image** (`BoxSpec.require_commands`,
  workstream sending `python3` and `git`): the first box of an image
  golden that asks looks them up once its instance runs, before anything
  is checked out or written in it, with `command -v` in a login shell as
  the image's user (`sh -lc`): the PATH a command workstream runs through
  `bash -lc` sees, which a login shell's profile may set apart from the
  image's ENV PATH. The answer is read between markers unique to the
  look-up, apart from what the profile prints. A look-up that answered is
  recorded on the golden, for good: an image golden is built once, so
  what it has never changes. One that did not run or answer (the instance
  gone, no `sh`) records nothing and fails the box as
  `CommandsUnchecked`, tried again as any failed step. A box asking for
  one the image lacks is FAILED, reason `MissingCommands`, naming each,
  its instance stopped; every later box of that golden asking for it
  fails before an instance is made. A box is looked up only on its way to
  its first materialization: one that got there had what it requires, and
  nothing takes it out of READY for a look-up.
- **A box failed for a missing command is retried by resolving its image
  again** (`retryBoxImage`), once its backoff passes or a retry is asked
  for (`failures.md`; the failures a retry forgets are forgotten, that it
  failed for its commands is kept). The image a box made now would be
  made of is taken, a WarmImage's first: one fixed under the same name
  (its tag moved) is another golden, of which the box is made again, its
  instance with it, as it held nothing yet; one that resolves to the
  same golden fails it again at once, with its next backoff, nothing
  started. A build is another golden only when its Dockerfile or files
  change, or through a WarmImage, which builds it again for a moved FROM.
- A generic field on the box rather than workstream's own check or one of
  WarmImage alone: an image outside the catalogue needs it as much
  (workstream refuses such an image with tower's reason), and only tower
  can look inside an image on the target.

## Consequences

- workstream's catalogue is warm on a target as soon as the project is
  placed there; a new base is a workstream change that applies a new
  WarmImage.
- A box of a catalogue image whose tag moved runs the older image until
  the new one is built, up to `warm_settle` and a build later.
- A rebuild for age alone reuses the target's build cache: it picks up a
  moved FROM, but a `RUN` of an unchanged Dockerfile on an unchanged base
  is not run again. A build that skips the cache would need a provider
  primitive tower does not have yet.
- Matching is exact: a box asking for the add-ons in another order, or
  for a set not listed, builds its own image.
- The look-up of required commands runs in the first box of an image, not
  in the warm controller, so the first box of an image that lacks one has
  an instance made, and stopped, before it fails.
- An image built for a box before it was listed is taken with the FROMs
  its build names now, as tower cannot know those it was built of; one
  that moved since is found at the next age rebuild.
- Each rebuild leaves one more image in the registry; tower deletes none
  (`images.md`), until registry pruning exists.
