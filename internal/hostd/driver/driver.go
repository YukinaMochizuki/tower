// Package driver is what hostd asks of its host, behind six drivers:
// storage (ZFS), containers (Docker), VMs (Cloud Hypervisor), images
// (tower's registry and BuildKit), git (the mirrors) and the base images
// VMs boot. A driver does what it is told and
// lists what is there; it keeps no record beyond the host itself, and it
// decides nothing (docs/decisions/layers.md). Everything hostd makes
// carries the labels below, which a driver keeps with it and lists back,
// so hostd tells what it made from what others did. drivertest is each
// driver's contract; fake is one host of all five, for tests.
package driver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"time"

	"github.com/YukinaMochizuki/tower/internal/guest"
)

// Labels hostd sets on what it makes. A driver keeps them as given: as
// container labels, ZFS user properties, a VM's spec.
const (
	// LabelOwner is the name of the hostd that made it, its target's:
	// hostd touches only what carries its own.
	LabelOwner = "tower.hangarlab.cloud/hostd"
	// LabelUID, LabelProject and LabelInstance name the Instance it serves.
	LabelUID      = "tower.hangarlab.cloud/instance-uid"
	LabelProject  = "tower.hangarlab.cloud/project"
	LabelInstance = "tower.hangarlab.cloud/instance"
)

// Errors a driver returns, wrapped or not.
var (
	// ErrNotFound means what was named is not on the host.
	ErrNotFound = errors.New("driver: not on the host")
	// ErrBusy means it is in use: a disk a guest is made on, a network
	// guests are on.
	ErrBusy = errors.New("driver: in use")
	// ErrNoSpace means the host has no room for it.
	ErrNoSpace = errors.New("driver: no space left on the host")
	// ErrNotRunning means the guest is not running.
	ErrNotRunning = errors.New("driver: the guest is not running")
	// ErrStartFailed means a guest did not start; its message says why.
	ErrStartFailed = errors.New("driver: the guest did not start")
	// ErrBadOffset means a chunk of a file does not start where the file
	// ends.
	ErrBadOffset = guest.ErrBadOffset
	// ErrLeaseLost means a push was refused: the branch is not at its
	// lease.
	ErrLeaseLost = errors.New("driver: the branch moved since its lease")
	// ErrConflict means something of the name is there, made otherwise.
	ErrConflict = errors.New("driver: something of the name is there, made otherwise")
)

// Labels are what hostd sets on what it makes.
type Labels map[string]string

// Drivers are a host's.
type Drivers struct {
	Storage    Storage
	Containers Containers
	VMs        VMs
	Images     Images
	Git        Git
	BaseImages BaseImages
	Host       Host
}

// BaseImage is a base image the host holds: a raw disk image a VM's blank
// disk is written from at its first boot (VMSpec.BaseImage).
type BaseImage struct {
	Name string
	// Digest is "sha256:<hex>" of what it holds.
	Digest string
	// Source is what it was made of (BaseImageSpec.Source); empty for one
	// the driver found on the host and did not make, or whose record of
	// what it was made of is lost.
	Source string
}

// BaseImageSpec is a base image to make: a cloud image, qcow2 or raw,
// checked against its sha256, made raw, with packages apt installs in it.
type BaseImageSpec struct {
	Name, URL, SHA256 string
	Packages          []string
}

// Source is what an image of the spec is made of, "<url>#sha256=<hex>".
func (s BaseImageSpec) Source() string { return s.URL + "#sha256=" + s.SHA256 }

// BaseImages keeps the host's base images.
type BaseImages interface {
	// List lists the base images the host holds, by name. An image whose
	// record is lost is listed with the same digest and no source.
	List(ctx context.Context) ([]BaseImage, error)
	// Make makes the base image of spec, replacing the one of its name, if
	// any, once whole: until it is made, and if its making fails, the one
	// held stays as it was. A VM written from the one replaced keeps its
	// disk.
	Make(ctx context.Context, spec BaseImageSpec) (BaseImage, error)
	// Delete deletes the base image of the name; one not there is no
	// error.
	Delete(ctx context.Context, name string) error
}

// Host says what the host has besides its pool.
type Host interface {
	Info(ctx context.Context) (HostInfo, error)
	// Counters reads the host's counters and gauges as they are now.
	Counters(ctx context.Context) (HostCounters, error)
	// Temperatures reads the host's sensors, one a device; a host without
	// any has none.
	Temperatures(ctx context.Context) ([]Temperature, error)
	// GPUs are the host's GPUs a container can be given
	// (ContainerSpec.GPU); on a host whose GPUs no container can use, its
	// error says why.
	GPUs(ctx context.Context) ([]GPU, error)
}

// GPU is one GPU of the host's.
type GPU struct {
	Name string
	// Memory is in bytes, zero when it does not say.
	Memory        uint64
	DriverVersion string
}

// HostCounters is one reading of the host. What counts up does so since the
// host booted; a pointer is nil on a host that does not say.
type HostCounters struct {
	// CPUBusy and CPUTotal are the time of all the host's CPUs together, in
	// ticks of the same length.
	CPUBusy, CPUTotal            uint64
	Load                         float64
	Uptime                       time.Duration
	MemoryTotal, MemoryAvailable uint64
	// ZFSCache is what ZFS's ARC holds, which MemoryAvailable does not
	// count, though ZFS gives it back under pressure.
	ZFSCache           *uint64
	ZFSHits, ZFSMisses *uint64
	// Disks and Nets are the host's own disks and network cards, by name.
	Disks, Nets              map[string]Flow
	CPUWait, MemWait, IOWait *time.Duration
}

// Flow is the bytes that went through a device: read or received, and
// written or sent.
type Flow struct{ In, Out uint64 }

// Temperature is one device's, in degrees Celsius.
type Temperature struct {
	Label   string
	Celsius float64
	// High is where the device says it is too hot; zero when it does not.
	High float64
}

// GuestUsage is one reading of a running guest.
type GuestUsage struct {
	Name   string
	Labels Labels
	CPUs   int
	// CPU is the CPU time it has used since it started.
	CPU time.Duration
	// Memory is what it holds of the host's, but for file cache, which
	// the host counts as available too; MemoryLimit is what it may.
	Memory, MemoryLimit uint64
	// Disks are what it has read and written, what came from ZFS's cache
	// too: of its disk since that was mounted, and of a container's root,
	// where Docker's data is on a ZFS volume, since it started. Net is what
	// it has received and sent, other guests' traffic with it too. Nil is
	// not known.
	Disks map[string]Flow
	Net   *Flow
	// Err is why its CPU and Memory could not be read, when they could not.
	Err error
}

// HostInfo is the host's memory and CPUs.
type HostInfo struct {
	MemoryTotal, MemoryFree uint64
	CPUs                    int
}

// DiskKind is what a disk is on the pool.
type DiskKind int

const (
	// Dataset is a filesystem, mounted into a container at /workspace.
	Dataset DiskKind = iota + 1
	// Volume is a block device, a VM's disk.
	Volume
)

// DiskSpec is a disk to make.
type DiskSpec struct {
	Name string
	Kind DiskKind
	// Size bounds what it holds, in bytes: a dataset's quota, a volume's
	// size.
	Size uint64
	// From is the golden it is cloned from; empty is a blank disk.
	From   string
	Labels Labels
}

// Disk is a disk on the pool.
type Disk struct {
	DiskSpec
	// Path is where its guest finds it: a dataset's mountpoint, a
	// volume's device.
	Path string
	// Used is what it holds beyond the golden it was cloned from, in
	// bytes.
	Used    uint64
	Created time.Time
}

// Golden is a disk captured to be cloned from: a ZFS snapshot, kept apart
// from the disk it was captured from (docs/decisions/hostd-storage.md).
type Golden struct {
	Name string
	// Kind is its disk's.
	Kind DiskKind
	// Size is what it holds, in bytes.
	Size uint64
	// Clones are the disks cloned from it.
	Clones int
	// Deferred says it is destroyed once its clones go.
	Deferred bool
	Labels   Labels
	Created  time.Time
}

// Pool is the ZFS pool, as the host reports it.
type Pool struct {
	Name string
	// Health is zpool's, such as ONLINE or DEGRADED.
	Health     string
	Size, Free uint64
}

// Storage holds the instances' disks and the goldens they are cloned
// from. Deleting what is not there is not an error.
type Storage interface {
	Version(ctx context.Context) (string, error)
	// EnsureDisk makes the disk once, and returns it as it is: a disk of
	// the name made otherwise (another kind or golden) is ErrConflict; a
	// golden that is not there, or deferred, ErrNotFound.
	EnsureDisk(ctx context.Context, spec DiskSpec) (Disk, error)
	// GrowDisk grows a disk to size, in bytes, never shrinking one, and
	// returns it; a volume's guest sees it from its next boot. One not there
	// is ErrNotFound; a pool without room for it, ErrNoSpace.
	GrowDisk(ctx context.Context, name string, size uint64) (Disk, error)
	Disks(ctx context.Context) ([]Disk, error)
	// DestroyDisk destroys a disk; one a guest is made on is ErrBusy.
	DestroyDisk(ctx context.Context, name string) error
	// Capture makes, once, the golden of the name from a disk, which then
	// holds what the disk held and outlives it.
	Capture(ctx context.Context, disk, golden string, labels Labels) (Golden, error)
	Goldens(ctx context.Context) ([]Golden, error)
	// DestroyGolden destroys a golden, or one with clones once its last
	// clone goes, as zfs destroy -d does: it is listed Deferred until
	// then, and no disk is cloned from it.
	DestroyGolden(ctx context.Context, name string) error
	Pool(ctx context.Context) (Pool, error)
	// PoolCheck says what the pool's last scrub and its devices' error
	// counters found.
	PoolCheck(ctx context.Context) (PoolCheck, error)
}

// PoolCheck is how the pool's devices have done.
type PoolCheck struct {
	// Errors counts the read, write and checksum errors of its devices.
	Errors uint64
	// Scan is zpool's line on its last scrub or resilver, or the one under
	// way; empty when there was none.
	Scan string
}

// GuestSpec is what a container and a VM are both made of.
type GuestSpec struct {
	Name string
	// Disk is the disk's Path: a container's /workspace, a VM's root.
	Disk string
	// Network is the workstream network it joins, and Alias its name
	// there.
	Network, Alias string
	// CPUs and Memory bound it.
	CPUs   int
	Memory uint64
	Labels Labels
}

// Guest is a container or a VM as the host has it.
type Guest struct {
	GuestSpec
	// Image is a container's image, or a VM's base image.
	Image   string
	Running bool
	// StartedAt is when it last started, Address its address on its
	// network while it runs.
	StartedAt time.Time
	Address   string
	Created   time.Time
	// Tailnet is the tailnet a container joins as it is now, nil for none
	// and for a VM.
	Tailnet *ContainerTailnet
	// GPU says a container has the host's GPUs.
	GPU bool
}

// Network is a workstream network on the host.
type Network struct {
	Name    string
	Labels  Labels
	Created time.Time
}

// ExecSpec is one command run in a guest.
type ExecSpec = guest.ExecSpec

// Guests is what the container and VM drivers both do, a guest named as
// its spec named it. A guest not there is ErrNotFound; one not running,
// where it must be, ErrNotRunning.
type Guests interface {
	Version(ctx context.Context) (string, error)
	// EnsureNetwork makes a workstream network once.
	EnsureNetwork(ctx context.Context, name string, labels Labels) error
	Networks(ctx context.Context) ([]Network, error)
	// RemoveNetwork removes a network; one a guest is on is ErrBusy.
	RemoveNetwork(ctx context.Context, name string) error
	// Start starts a guest, or leaves it running; one that does not
	// start is ErrStartFailed, a container given GPUs the host has no more
	// among them.
	Start(ctx context.Context, name string) error
	// Stop stops a guest, or leaves it stopped.
	Stop(ctx context.Context, name string) error
	// Remove stops and removes a guest, keeping its disk.
	Remove(ctx context.Context, name string) error
	Inspect(ctx context.Context, name string) (Guest, error)
	List(ctx context.Context) ([]Guest, error)
	// Usage reads every running guest, by name. It is read every few
	// seconds, so it costs the host far less than List.
	Usage(ctx context.Context) ([]GuestUsage, error)
	// Exec runs a command in a running guest until it ends or ctx does,
	// which kills it, and returns its exit code.
	Exec(ctx context.Context, name string, spec ExecSpec) (int, error)
	// ReadFile streams a file of a running guest to w; one not there is
	// fs.ErrNotExist.
	ReadFile(ctx context.Context, name, path string, w io.Writer) error
	// WriteFile writes a file of a running guest from r, making its
	// directory: offset 0 replaces it, any other offset must be where it
	// ends (ErrBadOffset).
	WriteFile(ctx context.Context, name, path string, mode fs.FileMode, offset int64, r io.Reader) error
	// CopyOut writes a tar of a path of a running guest, a file or a
	// directory, its names relative to the path's parent, as docker cp
	// does; one not there is fs.ErrNotExist.
	CopyOut(ctx context.Context, name, path string, w io.Writer) error
	// CopyIn extracts a tar into a directory of a running guest, making
	// it.
	CopyIn(ctx context.Context, name, dir string, r io.Reader) error
	// Dial connects to a port of a running guest.
	Dial(ctx context.Context, name string, port int32) (net.Conn, error)
}

// SecretsDir is a directory every container has in memory, which no disk
// of the host holds: where a box's secret files are written. It is empty
// at each start.
const SecretsDir = "/run/tower/secrets"

// ContainerSpec is a container to make.
type ContainerSpec struct {
	GuestSpec
	// Image is a reference by digest the host has pulled.
	Image string
	// Env is its environment over the image's, each value as written, for
	// every command and process in it.
	Env map[string]string `json:",omitempty"`
	// Tailnet, set, joins it to a tailnet as a node of its own; nil joins
	// none, and it has no TUN device and no NET_ADMIN.
	Tailnet *ContainerTailnet `json:",omitempty"`
	// GPU gives it every GPU of the host (docs/decisions/box-gpu.md).
	GPU bool `json:",omitempty"`
}

// ShmSize is the shared memory of every container, /dev/shm, counted in
// its own memory: a browser and Unity fail on Docker's own 64 MiB.
const ShmSize = 2 << 30

// ContainerTailnet is a tailnet a container joins: it gets a TUN device
// and NET_ADMIN, which only its tailscaled keeps, started before its
// image's entrypoint with its state on the host apart from its disk
// (docs/decisions/tailnet.md). It joins once given the key
// (Containers.JoinTailnet), as Hostname.
type ContainerTailnet struct {
	Hostname     string
	AcceptRoutes bool `json:",omitempty"`
}

// TailnetState is how a container's join to its tailnet stands, as the
// guest last said: a reason of provider.InstanceTailnetJoined's, and words
// for people, which never hold the key.
type TailnetState struct {
	Reason, Message string
}

// Containers runs containers: Docker on a real host.
type Containers interface {
	Guests
	Processes
	// Create makes a container, stopped, once: one of the name made
	// otherwise is ErrConflict. A host without tailscale refuses one that
	// joins a tailnet with ErrStartFailed, and one that lacks what drawing
	// with its GPUs needs one given them.
	Create(ctx context.Context, spec ContainerSpec) error
	// Tailnet says how the join of a container that joins a tailnet
	// stands; one that joins none is ErrNotFound.
	Tailnet(ctx context.Context, name string) (TailnetState, error)
	// JoinTailnet joins a running container to its tailnet with key, which
	// it holds for the call alone and never logs or writes, unless its node
	// has state already. Tailnet says how it went. One that joins no
	// tailnet is ErrNotFound.
	JoinTailnet(ctx context.Context, name, key string) error
	// SetTailnet changes the tailnet a made container joins, nil for none.
	// One that joins a tailnet or stops joining one is made again, stopped,
	// as Create makes it, on the same disk, its processes' records kept and
	// the rest of its root filesystem not: one that leaves has its node
	// logged out first, started for it if stopped, and its state goes; a
	// container removed that joins a tailnet logs its node out so too. A
	// new hostname or routes are set on a running one's node as it runs;
	// one stopped takes them at the call after it starts again, Inspect's
	// Tailnet saying the old ones until then. A host without tailscale
	// refuses one to join with ErrStartFailed.
	SetTailnet(ctx context.Context, name string, t *ContainerTailnet) error
	// SetLimits changes the most CPUs and memory a made container may use,
	// running or stopped, ending none of its processes itself: memory below
	// what a running one holds is the kernel's to reclaim or kill for.
	SetLimits(ctx context.Context, name string, cpus int, memory uint64) error
}

// What a process is started with and read back as, internal/guest's,
// which guestops does for the container and VM drivers.
type (
	ProcessSpec = guest.ProcessSpec
	ProcessExit = guest.ProcessExit
	ProcessInfo = guest.ProcessInfo
	LogChunk    = guest.LogChunk
	LogEnd      = guest.LogEnd
)

// FromGuest is err, of guestops, as a driver says it: a process the guest
// does not keep is ErrNotFound.
func FromGuest(err error) error {
	if errors.Is(err, guest.ErrNoProcess) && !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: %w", err, ErrNotFound)
	}
	return err
}

// Processes runs processes in a guest apart from any call, each in a
// process group of its own. The driver keeps apart from hostd each one's
// log and how it ended, written by a supervisor in the guest that
// outlives the call and hostd, so a later hostd reads them back: a
// container's in hostd's state directory, read while it is stopped too; a
// VM's in the guest itself, read while it runs. A guest stopping ends its
// processes, which read as ended, by its stop's signal or killed
// (SIGKILL); one removed takes them with it.
type Processes interface {
	// StartProcess starts a process in a running guest and returns its id,
	// unique in the guest.
	StartProcess(ctx context.Context, guest string, spec ProcessSpec) (string, error)
	// ListProcesses lists a guest's processes, running or not, oldest
	// first.
	ListProcesses(ctx context.Context, guest string) ([]ProcessInfo, error)
	// ReadProcessLog gives out a process's log from offset from (from the
	// oldest it holds, if from is older), then, with follow, what it
	// writes until it ends or ctx is done. A process not there is
	// ErrNotFound.
	ReadProcessLog(ctx context.Context, guest, id string, from int64, follow bool, out func(LogChunk) error) (LogEnd, error)
	// SignalProcess sends sig to a process's group; one that has ended is
	// no error.
	SignalProcess(ctx context.Context, guest, id string, sig int) error
}

// VMSpec is a VM to make.
type VMSpec struct {
	GuestSpec
	// BaseImage, such as "ubuntu-24.04", is written onto a blank disk when
	// the VM first boots. With BaseImageDigest, only an image of that
	// digest is: a start finding another fails (ErrStartFailed), its disk
	// left blank.
	BaseImage       string
	BaseImageDigest string
}

// VMs runs VMs: Cloud Hypervisor on a real host, reached over ssh.
type VMs interface {
	Guests
	Processes
	// Create makes a VM, stopped, once: one of the name made otherwise is
	// ErrConflict.
	Create(ctx context.Context, spec VMSpec) error
	// Resize gives a stopped VM the vCPUs and memory it starts with from
	// then on, keeping its disk and all else; a running one is ErrBusy.
	Resize(ctx context.Context, name string, cpus int, memory uint64) error
}

// Images pulls from tower's registry and builds into it. An image built on
// the host is the host's at once and pushed later (docs/decisions/
// images.md): Build keeps what it built for Push, which hostd runs apart.
type Images interface {
	Version(ctx context.Context) (string, error)
	// Pull brings an image, a reference by digest, onto the host; one the
	// registry lacks is ErrNotFound. One the host holds, pulled or built
	// on it, is not pulled again.
	Pull(ctx context.Context, ref string) error
	// Build builds a context into the host's images, where a container
	// may be made of it at once (Local), and keeps it to be pushed to its
	// repository in the registry (Push), returning its reference by
	// digest, which Push pushes it as. The same context builds the same
	// digest. A Dockerfile may be FROM an image built here and not pushed
	// yet. A Dir or Dockerfile outside the tar fails as a context that does
	// not build does. A builder without Docker, as a hangar target's
	// system container is, pushes it to the registry as it builds it and
	// keeps nothing: Build answers once it is pushed, Push and Unpushed
	// have nothing to do, and Pull, Local, List, Remove and DiskUsage fail.
	Build(ctx context.Context, spec BuildSpec) (string, error)
	// Push pushes an image built here to the registry, by the digest Build
	// returned, and no longer keeps it to be pushed; one already pushed, or
	// not built here, it leaves as it is. An image held to be pushed
	// survives a restart.
	Push(ctx context.Context, ref string) error
	// Unpushed are the images built here not pushed yet, oldest first.
	Unpushed(ctx context.Context) ([]string, error)
	// Local is the name a container of ref is made by on the host: ref
	// itself, or what the host knows an image built here by. One the host
	// does not hold is ErrNotFound.
	Local(ctx context.Context, ref string) (string, error)
	// Resolve reads what a reference names without pulling it, from what
	// was built here and not pushed yet, else from its registry: its
	// digest and the user it runs as. One neither holds is ErrNotFound.
	Resolve(ctx context.Context, ref string) (ImageConfig, error)
	// List lists the images the host holds from tower's registry, built
	// here or pulled, and no other.
	List(ctx context.Context) ([]HostImage, error)
	// Remove removes a reference of an image the host holds, the image
	// going with its last; one a container is made of, running or not, is
	// ErrBusy, and one gone no error. What Build keeps for Push stays.
	Remove(ctx context.Context, ref string) error
	// DiskUsage is what the host's images hold on its disk, in bytes, what
	// Build keeps for Push included.
	DiskUsage(ctx context.Context) (uint64, error)
}

// HostImage is an image the host holds.
type HostImage struct {
	ID string
	// Refs are the references by digest it was pulled or built as.
	Refs []string
}

// BuildSpec is an image to build.
type BuildSpec struct {
	// Repository is where in the registry it goes.
	Repository string
	// Context is a tar holding the context and its Dockerfile.
	Context io.Reader
	// Dir is the context's directory in the tar, "" its root; Dockerfile
	// the Dockerfile's path in the tar, "" for Dir/Dockerfile.
	Dir, Dockerfile string
}

// ImageConfig is what an image says of itself.
type ImageConfig struct {
	// Digest is its manifest's.
	Digest string
	// User is the user it runs as, "" for root.
	User string
	// Env is its config's environment, each "NAME=value".
	Env []string
}

// FetchSpec brings a branch of a repository into a mirror.
type FetchSpec struct {
	Mirror, URL string
	// Token reads the repository; empty is anonymous.
	Token  string
	Branch string
}

// PushSpec pushes a branch from a mirror to its repository.
type PushSpec struct {
	Mirror, URL string
	// Token writes the repository; it never enters a guest.
	Token  string
	Branch string
	// Lease is the commit the branch must be at, empty for a branch that
	// must not exist yet.
	Lease string
	// Commit, when set, is the full commit the checkout's branch must be
	// at: what the caller showed whoever approved the push. A branch
	// elsewhere is refused and nothing is pushed.
	Commit string
}

// Git keeps the host's mirrors, one per repository. A checkout in a guest
// crosses as a tar, which the guest's driver extracts or writes.
type Git interface {
	Version(ctx context.Context) (string, error)
	// Fetch brings the branch into the mirror, making it, and returns the
	// commit it is at.
	Fetch(ctx context.Context, spec FetchSpec) (string, error)
	// Checkout writes a tar of a clone of the mirror at ref (a branch, tag
	// or commit; empty is its branch), its origin the mirror, and returns
	// the commit checked out. A mirror never fetched is ErrNotFound.
	Checkout(ctx context.Context, mirror, ref string, w io.Writer) (string, error)
	// Origin writes a tar of what, extracted into a checkout's .git,
	// brings its origin/* up to the mirror and leaves the rest as it is.
	Origin(ctx context.Context, mirror string, w io.Writer) error
	// Push takes the commits of a checkout's .git, read as a tar from
	// gitDir, into the mirror, and pushes the checkout's own branch of
	// that name, never its HEAD, with --force-with-lease on Lease. A
	// checkout without the branch is ErrNotFound.
	Push(ctx context.Context, spec PushSpec, gitDir io.Reader) error
	// CommitsBehind counts the commits on the mirror's branch since commit.
	CommitsBehind(ctx context.Context, mirror, commit, branch string) (int, error)
	// Archive writes a tar of the mirror's work tree at ref (empty is its
	// branch), without .git, and returns the commit it is.
	Archive(ctx context.Context, mirror, ref string, w io.Writer) (string, error)
	// Read reads paths of the mirror's work tree at ref (empty is its
	// branch): the commit, and the entry of each path that is there, by
	// path, with the content of each file of at most maxContent bytes; 0
	// reads no content.
	Read(ctx context.Context, mirror, ref string, paths []string, maxContent int64) (string, map[string]MirrorEntry, error)
}

// MirrorEntry is a path of a mirror's work tree.
type MirrorEntry struct {
	// Object is its git object id; a directory's is its tree's.
	Object string
	Dir    bool
	Size   int64
	// Content is a file's, when read.
	Content []byte
}
