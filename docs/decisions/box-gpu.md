# A box may be given its host's GPUs, when it asks

Status: accepted, 2026-12.

## Context

Some work an agent does in a box needs a GPU: Unity renders with one, and so
does anything that draws with Vulkan. A hostd host may have an NVIDIA GPU,
which other things on the host use too, such as a job runner. Not every
target has one.

Tried on a host with a 4 GiB laptop GPU, in containers confined as a box is:

- With the driver's compute packages alone, Vulkan finds only its software
  renderer. The driver's graphics packages are needed on the host.
- NVIDIA's container toolkit gives a container parts of the driver by name.
  With `compute,utility,graphics`, Vulkan finds the GPU, and a program that
  presents frames to an X server (Xvfb) aborts. It works with `display` too.
- OpenGL through GLX on Xvfb is drawn in software whatever a container is
  given. Vulkan is drawn by the GPU.
- `docker run --gpus` gives a container the driver's libraries, and not the
  two manifests by which the Vulkan and EGL loaders find them
  (NVIDIA/nvidia-container-toolkit#2128).

Docker gives a container 64 MiB of shared memory, on which a browser and
Unity fail.

## Decision

- **A box has its host's GPUs only when its `gpu` asks for them** (`gpu:
  {}`), fixed at its making. Who may ask is workstream's to settle with a
  person, as it does for a tailnet; tower gives what a box's spec says.
- **It is given all of the host's GPUs, shared.** Nothing is reserved:
  another box and the host's own programs use them at the same time, and
  what does not fit in their memory fails or, as a scheduler that reads the
  free memory does, waits.
- **hostd reports the GPUs a box can use** in its target's
  `status.capacity.gpus`: none unless the driver, the toolkit and the
  graphics packages are all there, a fact `gpu` then saying what is missing.
  It asks NVIDIA's programs only when the kernel's driver has a GPU, and
  every 10 minutes while nothing changes: they may load the driver again,
  and one asking about a broken GPU may never end.
- **A box that asks is refused on a target that reports none**, naming the
  targets that do, and never made without one. One applied before its
  project is placed is FAILED as it is placed, reason `NoGPU`, before
  anything is built for it, and looked at again once the target has one. One
  whose target loses its GPU once its image is chosen, before its instance
  is made, waits for it.
- **A hostd from before this reports none**, so a box that asks is refused
  there too, and after a host goes back to one. That is why the GPUs are in
  `capacity`, which every hostd writes whole: elsewhere in the status, an
  older hostd keeps what it does not know. A container such a hostd made
  without the GPU it was to have fails, once a newer one sees it.
- **hostd binds the two manifests into the container** itself: the host's for
  Vulkan, and for EGL one it writes, which NVIDIA's packages may not ship.
  It does not count on Docker being set up with NVIDIA's own runtime.
- **`gpu` is a message, empty for now, not a bool.** hangar has no GPUs yet.
  Its containers are VMs, so it would likely give each whole GPUs, not
  shared, and need to be told how many and of what kind. Those can be fields
  here, which a bool has no room for. Until then a box that asks is refused
  on a hangar target, which reports none.
- **Boosts, warm goldens' builders and machines have none.** hostd targets
  have no boosts, and a VM would need a GPU of its own passed through.
- **Every hostd box has 2 GiB of shared memory**, whether it asks for a GPU
  or not. It is a bound: what a box writes there counts in its own memory.

## Consequences

- A box given GPUs talks to the host's NVIDIA kernel driver directly, a much
  larger surface than other boxes have. A fault in that driver is a way out
  of the box, and one box can use up the GPU, or hang it, for everything on
  the host. That is why a person agrees to it.
- The graphics packages must be of the driver's own version, so they are
  upgraded with it.
- A host whose Docker runs containers with NVIDIA's runtime by default gives
  its GPUs to any image that asks in its environment
  (`NVIDIA_VISIBLE_DEVICES`), whatever its box's spec says. A hostd host
  keeps Docker's own default runtime.
- A GPU taken from the host, to lend it to a VM, is gone from the target's
  status at the next report. A box that has it does not start again until it
  is back, its instance saying so. While such a box runs, the driver is in
  use and the GPU cannot be taken: the box is stopped or deleted in tower
  first, since hostd starts again a container stopped by hand.
- Whether Docker itself can give a GPU is not in the report: it looks for
  NVIDIA's toolkit only as it starts. Until it is restarted after the
  toolkit's installation, a box that asks fails, with Docker's words.
- hostd names the GPUs' device files to Docker itself, beside asking for
  the GPUs. NVIDIA's toolkit adds them without Docker or systemd knowing, so
  under Docker's systemd cgroup driver a container loses them after a
  `systemctl daemon-reload`: tried, one still had its GPU 3 seconds after
  the reload and not 28 seconds after, while one whose devices were named
  kept it. A box made before this loses its GPU so until it is made again; a
  restart gives it back until the next reload.
- Docker starts no container that names a device the host lacks. The
  toolkit's `nvidia-cdi-refresh.service` makes them at boot, before Docker,
  from 1.20.1 on. A box made with a GPU since taken out of the host has to
  be made again; so has one made while a device file was missing, which has
  that device only until the next reload.
- A box made before this keeps 64 MiB of shared memory until it is made
  again.
