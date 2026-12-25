package guestbin

import (
	"bufio"
	"cmp"
	"compress/gzip"
	"crypto/sha256"
	"encoding/gob"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sys/unix"
)

// A carry makes one box's trees another's (docs/decisions/traffic.md):
// carry-manifest at the destination, carry-send at the source and
// carry-apply at the destination, each reading the one before's output.

// carryRec is one path under a root, as either side holds it. MTime and
// Size are a file's alone, and Sum only of a file the other side may hold
// the same.
type carryRec struct {
	Root  int
	Path  string
	Type  byte   // 'f' regular file, 'd' directory, 'l' symlink, 's' what no carry takes
	Mode  uint32 // as chmod(2) takes it, setuid, setgid and sticky too
	Size  int64
	MTime int64 // nanoseconds
	// Link is where a symlink leads, and of a file with several names under
	// its root the first of them, "" on that one.
	Link string
	Sum  [sha256.Size]byte
}

func compareCarry(a, b carryRec) int {
	return cmp.Or(cmp.Compare(a.Root, b.Root), strings.Compare(a.Path, b.Path))
}

// carryItem is one message of a manifest or of what a source sends. A
// stream without carryEnd last was cut short.
type carryItem struct {
	Op  byte
	Rec carryRec
}

const (
	carryHas    = 'h' // a manifest's: the path is held
	carryPut    = 'p' // make the path; a file's Size bytes follow
	carryLink   = 'k' // make the path a hard link to Rec.Link
	carryMeta   = 'm' // the path has other mode or mtime alone
	carryGone   = 'g' // the path went as it was sent: another round is to look
	carryDelete = 'x' // the path goes, with all under it
	carryEnd    = 'e'
)

// CarryPlan is what a round is to send, and CarrySent what it has: lines
// of JSON carry-send writes on its stderr.
type CarryPlan struct {
	Files   int64    `json:"files"`
	Bytes   int64    `json:"bytes"`
	Skipped []string `json:"skipped,omitempty"`
}

type CarrySent struct {
	Files int64 `json:"files"`
	Bytes int64 `json:"bytes"`
}

// CarryReport is one such line: one of its fields is set.
type CarryReport struct {
	Plan *CarryPlan `json:"plan,omitempty"`
	Sent *CarrySent `json:"sent,omitempty"`
}

// CarryApplied is what a round changed, carry-apply's answer. None changed
// means both sides hold the same.
type CarryApplied struct {
	Changed int64 `json:"changed"`
	// Paths are the first of them.
	Paths []string `json:"paths,omitempty"`
}

const (
	carryTemp = ".tower-carry-"
	// carryNamed bounds the paths a report or an error names.
	carryNamed   = 100
	carryChanged = 5
	// carryRoomWait is how long a write waits for room, from the last that
	// found some: a hangar disk grows by itself, a step at a time, some
	// seconds after it fills (internal/provider/hangar, GrowthCheckEvery).
	carryRoomWait = 3 * time.Minute
	carryRoomPoll = 3 * time.Second
	carryReports  = 2 * time.Second
)

// Carry runs a carry subcommand and returns its exit code.
func Carry(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if err := carry(args, stdin, stdout, stderr); err != nil {
		return failed(stderr, ExitFailed, err)
	}
	return 0
}

func carry(args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fset := flag.NewFlagSet(args[0], flag.ContinueOnError)
	fset.SetOutput(io.Discard)
	var roots carryRoots
	fset.Func("root", "a tree, named alike on both sides by its place", func(s string) error {
		roots = append(roots, s)
		return nil
	})
	if err := fset.Parse(args[1:]); err != nil {
		return err
	}
	if len(roots) == 0 {
		return errors.New("a carry needs a --root")
	}
	switch args[0] {
	case "carry-manifest":
		return roots.manifest(stdout)
	case "carry-send":
		return roots.send(stdin, stdout, stderr)
	case "carry-apply":
		done, err := roots.apply(stdin, syncTree)
		if err != nil {
			return err
		}
		return json.NewEncoder(stdout).Encode(done)
	}
	return fmt.Errorf("no carry subcommand %q", args[0])
}

// carryRoots are the trees carried. The first is the box's /workspace.
type carryRoots []string

func (rs carryRoots) name(r carryRec) string { return filepath.Join(rs[r.Root], r.Path) }

// notCarried is what of the first root stays: the caches each box keeps of
// its own, and what a boost's syncs left, which names this box's inodes.
func notCarried(root int, p string) bool {
	if root != 0 {
		return false
	}
	for _, own := range []string{".ws-cache", path.Join(".git", BoostDir)} {
		if p == own || strings.HasPrefix(p, own+"/") {
			return true
		}
	}
	return false
}

// carryMode is info's mode as chmod(2) takes it, and chmodMode the inverse.
func carryMode(info fs.FileInfo) uint32 {
	m := uint32(info.Mode().Perm())
	for bit, flag := range carryModeBits {
		if info.Mode()&flag != 0 {
			m |= bit
		}
	}
	return m
}

func chmodMode(mode uint32) fs.FileMode {
	m := fs.FileMode(mode).Perm()
	for bit, flag := range carryModeBits {
		if mode&bit != 0 {
			m |= flag
		}
	}
	return m
}

var carryModeBits = map[uint32]fs.FileMode{syscall.S_ISUID: fs.ModeSetuid, syscall.S_ISGID: fs.ModeSetgid, syscall.S_ISVTX: fs.ModeSticky}

// checkRoot refuses a root that is there but no directory of its own: one
// that is a link reads as an empty tree, which would empty the other side.
func checkRoot(root string) (there bool, err error) {
	info, err := os.Lstat(root)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	case err != nil:
		return false, err
	case !info.IsDir():
		return true, fmt.Errorf("%s is no directory but a %s: it cannot be carried", root, fileKind(info.Mode()))
	}
	return true, nil
}

func fileKind(m fs.FileMode) string {
	switch {
	case m&fs.ModeSymlink != 0:
		return "symlink"
	case m.IsRegular():
		return "file"
	}
	return "special file"
}

// walk lists what the roots hold, sorted, a parent before what is in it,
// what no carry can take as type 's'. A root not there holds nothing.
func (rs carryRoots) walk() (recs []carryRec, err error) {
	var unread []string
	names := map[string][3]uint64{} // of files with several: root, device, inode
	for i, root := range rs {
		if there, err := checkRoot(root); err != nil {
			return nil, err
		} else if !there {
			continue
		}
		err := filepath.WalkDir(root, func(file string, d fs.DirEntry, err error) error {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			if err != nil {
				unread = append(unread, err.Error())
				if d != nil && d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			if file == root {
				return nil
			}
			p, err := filepath.Rel(root, file)
			if err != nil {
				return err
			}
			if notCarried(i, p) {
				if d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			info, err := d.Info()
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			if err != nil {
				return err
			}
			r := carryRec{Root: i, Path: p, Mode: carryMode(info)}
			switch {
			case info.Mode().IsRegular():
				r.Type, r.Size, r.MTime = 'f', info.Size(), info.ModTime().UnixNano()
				if st, ok := info.Sys().(*syscall.Stat_t); ok && st.Nlink > 1 {
					names[file] = [3]uint64{uint64(i), st.Dev, st.Ino}
				}
			case info.IsDir():
				r.Type = 'd'
			case info.Mode()&fs.ModeSymlink != 0:
				r.Type, r.Mode = 'l', 0
				if r.Link, err = os.Readlink(file); errors.Is(err, fs.ErrNotExist) {
					return nil
				} else if err != nil {
					return err
				}
			default:
				r.Type, r.Mode = 's', 0
			}
			recs = append(recs, r)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	if len(unread) > 0 {
		return nil, unreadable(unread)
	}
	slices.SortFunc(recs, compareCarry)
	first := map[[3]uint64]string{}
	for i := range recs {
		id, ok := names[rs.name(recs[i])]
		if !ok || recs[i].Type != 'f' {
			continue
		}
		if p, ok := first[id]; ok {
			recs[i].Link = p
		} else {
			first[id] = recs[i].Path
		}
	}
	return recs, nil
}

// takeable splits recs into what a carry takes and the names of the rest:
// carryNamed at most, the last then saying how many more there are.
func (rs carryRoots) takeable(recs []carryRec) (kept []carryRec, skipped []string) {
	more := 0
	for _, r := range recs {
		switch {
		case r.Type != 's':
			kept = append(kept, r)
		case len(skipped) < carryNamed:
			skipped = append(skipped, rs.name(r))
		default:
			more++
		}
	}
	if more > 0 {
		skipped[carryNamed-1] = fmt.Sprintf("and %d more", more+1)
	}
	return kept, skipped
}

// unreadable is the error of paths the box's user may not read, named so
// whoever is told can fix or delete them.
func unreadable(what []string) error {
	slices.Sort(what)
	more := ""
	if n := len(what); n > carryChanged {
		what, more = what[:carryChanged], fmt.Sprintf("; and %d more", n-carryChanged)
	}
	return fmt.Errorf("the box's user cannot read what it is to carry: %s%s", strings.Join(what, "; "), more)
}

// openListed opens what was listed as a regular file, or answers nil when it
// is gone or is another thing by now. It never waits, as on a pipe.
func openListed(name string) (*os.File, error) {
	f, err := os.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ELOOP) || errors.Is(err, syscall.ENOTDIR) || errors.Is(err, syscall.ENXIO) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if info, err := f.Stat(); err != nil || !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// sum fills in the Sum of each file of recs that want asks for, a file of
// several names read once. One gone meanwhile keeps none, and so differs.
func (rs carryRoots) sum(recs []carryRec, want func(carryRec) bool) error {
	var g errgroup.Group
	g.SetLimit(min(8, runtime.NumCPU()))
	var mu sync.Mutex
	var unread []string
	for i := range recs {
		r := &recs[i]
		if r.Type != 'f' || r.Link != "" || !want(*r) {
			continue
		}
		g.Go(func() error {
			f, err := openListed(rs.name(*r))
			if err == nil && f == nil {
				return nil
			}
			if err == nil {
				h := sha256.New()
				_, err = io.Copy(h, f)
				_ = f.Close()
				h.Sum(r.Sum[:0])
			}
			if err != nil {
				mu.Lock()
				unread = append(unread, err.Error())
				mu.Unlock()
			}
			return nil
		})
	}
	_ = g.Wait()
	if len(unread) > 0 {
		return unreadable(unread)
	}
	sums := map[string][sha256.Size]byte{}
	for i := range recs {
		switch r := &recs[i]; {
		case r.Type != 'f':
		case r.Link != "":
			r.Sum = sums[rs.name(carryRec{Root: r.Root, Path: r.Link})]
		default:
			sums[rs.name(*r)] = r.Sum
		}
	}
	return nil
}

// manifest writes what the roots hold.
func (rs carryRoots) manifest(stdout io.Writer) error {
	recs, err := rs.walk()
	if err != nil {
		return err
	}
	if err := rs.sum(recs, func(carryRec) bool { return true }); err != nil {
		return err
	}
	zw, _ := gzip.NewWriterLevel(stdout, gzip.BestSpeed)
	bw := bufio.NewWriter(zw)
	enc := gob.NewEncoder(bw)
	for _, r := range recs {
		if err := enc.Encode(carryItem{Op: carryHas, Rec: r}); err != nil {
			return err
		}
	}
	return errors.Join(enc.Encode(carryItem{Op: carryEnd}), bw.Flush(), zw.Close())
}

// carryReader reads items, and the bytes that follow one, off a stream.
type carryReader struct {
	// body is the stream; gob reads a ByteReader no further than its value.
	body *bufio.Reader
	dec  *gob.Decoder
}

func newCarryReader(r io.Reader) (*carryReader, error) {
	zr, err := gzip.NewReader(bufio.NewReader(r))
	if err != nil {
		return nil, fmt.Errorf("the other side sent nothing to read: %w", err)
	}
	br := bufio.NewReaderSize(zr, 1<<20)
	return &carryReader{br, gob.NewDecoder(br)}, nil
}

func (r *carryReader) next() (carryItem, error) {
	var it carryItem
	if err := r.dec.Decode(&it); err != nil {
		return it, fmt.Errorf("what the other side sent was cut short: %w", err)
	}
	if it.Op == carryEnd {
		// To its end, where the checksum of it all is.
		if _, err := io.Copy(io.Discard, r.body); err != nil {
			return it, fmt.Errorf("what the other side sent was cut short: %w", err)
		}
	}
	return it, nil
}

// planCarry is what makes theirs mine, in the order it is applied:
// deletions first, which make room, then each path after its parent.
func planCarry(mine, theirs []carryRec) []carryItem {
	var gone, put []carryItem
	send := func(r carryRec) {
		if r.Type == 'f' && r.Link != "" {
			put = append(put, carryItem{carryLink, r})
			return
		}
		put = append(put, carryItem{carryPut, r})
	}
	i, j := 0, 0
	for i < len(mine) || j < len(theirs) {
		c := 0
		switch {
		case j == len(theirs):
			c = -1
		case i == len(mine):
			c = 1
		default:
			c = compareCarry(mine[i], theirs[j])
		}
		switch {
		case c < 0:
			send(mine[i])
			i++
		case c > 0:
			// What is in a directory that goes went with it.
			r := theirs[j]
			if n := len(gone); n == 0 || gone[n-1].Rec.Root != r.Root || !strings.HasPrefix(r.Path, gone[n-1].Rec.Path+"/") {
				gone = append(gone, carryItem{carryDelete, r})
			}
			j++
		default:
			m, t := mine[i], theirs[j]
			switch {
			case m.Type != t.Type, m.Link != t.Link, m.Size != t.Size, m.Sum != t.Sum:
				send(m)
			case m.Mode != t.Mode, m.MTime != t.MTime:
				put = append(put, carryItem{carryMeta, m})
			}
			i++
			j++
		}
	}
	return append(gone, put...)
}

// send reads the other side's manifest and writes what makes it this
// side's, reporting on stderr as it goes.
func (rs carryRoots) send(stdin io.Reader, stdout, stderr io.Writer) error {
	in, err := newCarryReader(stdin)
	if err != nil {
		return err
	}
	var theirs []carryRec
	sizes := map[[2]string]int64{}
	key := func(r carryRec) [2]string { return [2]string{strconv.Itoa(r.Root), r.Path} }
	for {
		it, err := in.next()
		if err != nil {
			return err
		}
		if it.Op == carryEnd {
			break
		}
		theirs = append(theirs, it.Rec)
		if it.Rec.Type == 'f' {
			sizes[key(it.Rec)] = it.Rec.Size
		}
	}
	if there, err := checkRoot(rs[0]); err != nil {
		return err
	} else if !there {
		return fmt.Errorf("%s is not there", rs[0])
	}
	all, err := rs.walk()
	if err != nil {
		return err
	}
	mine, skipped := rs.takeable(all)
	// Only what may be the same is worth reading twice.
	if err := rs.sum(mine, func(r carryRec) bool {
		size, ok := sizes[key(r)]
		return ok && size == r.Size
	}); err != nil {
		return err
	}
	items := planCarry(mine, theirs)
	plan := CarryPlan{Skipped: skipped}
	for _, it := range items {
		if it.Op == carryPut && it.Rec.Type == 'f' {
			plan.Files++
			plan.Bytes += it.Rec.Size
		}
	}
	report := json.NewEncoder(stderr)
	if err := report.Encode(CarryReport{Plan: &plan}); err != nil {
		return err
	}
	var files, bytes atomic.Int64
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		t := time.NewTicker(carryReports)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				_ = report.Encode(CarryReport{Sent: &CarrySent{files.Load(), bytes.Load()}})
			}
		}
	}()
	defer func() { close(stop); <-stopped }()

	zw, _ := gzip.NewWriterLevel(stdout, gzip.BestSpeed)
	bw := bufio.NewWriterSize(zw, 1<<20)
	enc := gob.NewEncoder(bw)
	for _, it := range items {
		if it.Op != carryPut || it.Rec.Type != 'f' {
			if err := enc.Encode(it); err != nil {
				return err
			}
			continue
		}
		n, err := rs.sendFile(enc, bw, it)
		if err != nil {
			return err
		}
		files.Add(1)
		bytes.Add(n)
	}
	return errors.Join(enc.Encode(carryItem{Op: carryEnd}), bw.Flush(), zw.Close())
}

// sendFile sends a file as it is now. One gone since it was listed is said
// to be, and one that shrinks as it is read is filled up: either makes the
// round one that changed something, so the next looks again.
func (rs carryRoots) sendFile(enc *gob.Encoder, w io.Writer, it carryItem) (int64, error) {
	gone := carryItem{carryGone, it.Rec}
	f, err := openListed(rs.name(it.Rec))
	if err != nil {
		return 0, unreadable([]string{err.Error()})
	}
	if f == nil {
		return 0, enc.Encode(gone)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	r := &it.Rec
	r.Mode, r.Size, r.MTime = carryMode(info), info.Size(), info.ModTime().UnixNano()
	if err := enc.Encode(it); err != nil {
		return 0, err
	}
	n, err := io.CopyN(w, f, r.Size)
	if errors.Is(err, io.EOF) {
		_, err = io.CopyN(w, zeros{}, r.Size-n)
	}
	return r.Size, err
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

// carryApply is one carry-apply's work.
type carryApply struct {
	roots carryRoots
	open  []*os.Root
	// modes are the directories to give their mode once everything is in
	// them: one its owner may not write in is made writable until then.
	modes map[string]carryRec
	room  room
	done  CarryApplied
}

// apply makes the roots what the stream on stdin says, writing only under
// them, and has toDisk put it there before it answers.
func (rs carryRoots) apply(stdin io.Reader, toDisk func(dir string) error) (*CarryApplied, error) {
	a := &carryApply{roots: rs, open: make([]*os.Root, len(rs)), modes: map[string]carryRec{}, room: room{wait: carryRoomWait, poll: carryRoomPoll}}
	defer func() {
		for _, r := range a.open {
			if r != nil {
				_ = r.Close()
			}
		}
	}()
	in, err := newCarryReader(stdin)
	if err != nil {
		return nil, err
	}
	for {
		it, err := in.next()
		if err != nil {
			return nil, err
		}
		if it.Op == carryEnd {
			break
		}
		if it.Rec.Root < 0 || it.Rec.Root >= len(rs) || !filepath.IsLocal(it.Rec.Path) || it.Rec.Path != path.Clean(it.Rec.Path) || it.Rec.Path == "." || notCarried(it.Rec.Root, it.Rec.Path) {
			return nil, fmt.Errorf("%q is no path of a carry", it.Rec.Path)
		}
		if err := a.item(it, in.body); err != nil {
			return nil, fmt.Errorf("%s: %w", rs.name(it.Rec), err)
		}
		a.done.Changed++
		if len(a.done.Paths) < carryChanged {
			a.done.Paths = append(a.done.Paths, rs.name(it.Rec))
		}
	}
	// Deepest first: a directory given its mode may close what is under it.
	dirs := make([]carryRec, 0, len(a.modes))
	for _, r := range a.modes {
		dirs = append(dirs, r)
	}
	slices.SortFunc(dirs, func(x, y carryRec) int { return compareCarry(y, x) })
	for _, r := range dirs {
		// Only what is a directory still: one a link replaced would have the
		// mode set on where the link leads.
		if info, err := a.open[r.Root].Lstat(r.Path); err == nil && !info.IsDir() {
			continue
		}
		if err := a.open[r.Root].Chmod(r.Path, chmodMode(r.Mode)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
	}
	// Every root, changed or not: a carry before this one may have been cut
	// after its last change and before this.
	for _, root := range rs {
		if there, err := checkRoot(root); err != nil {
			return nil, err
		} else if !there {
			continue
		}
		if err := toDisk(root); err != nil {
			return nil, fmt.Errorf("writing %s to disk: %w", root, err)
		}
	}
	return &a.done, nil
}

// syncTree has the filesystem dir is on write out what it holds: the
// other side is deleted once this one is said to hold it.
func syncTree(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return unix.Syncfs(int(f.Fd()))
}

func (a *carryApply) root(i int) (*os.Root, error) {
	if a.open[i] == nil {
		if err := os.MkdirAll(a.roots[i], 0o755); err != nil {
			return nil, err
		}
		if _, err := checkRoot(a.roots[i]); err != nil {
			return nil, err
		}
		r, err := os.OpenRoot(a.roots[i])
		if err != nil {
			return nil, err
		}
		a.open[i] = r
	}
	return a.open[i], nil
}

// writable makes dir, and what is above it, directories this user may
// write in.
func (a *carryApply) writable(root *os.Root, i int, dir string) error {
	if dir == "." {
		return nil
	}
	info, err := root.Lstat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		if err := a.writable(root, i, path.Dir(dir)); err != nil {
			return err
		}
		return a.room.await(func() error { return root.Mkdir(dir, 0o755) })
	}
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode().Perm()&0o700 == 0o700 {
		return nil
	}
	name := a.roots.name(carryRec{Root: i, Path: dir})
	if _, ok := a.modes[name]; !ok {
		a.modes[name] = carryRec{Root: i, Path: dir, Type: 'd', Mode: carryMode(info)}
	}
	return root.Chmod(dir, info.Mode()|0o700)
}

func (a *carryApply) item(it carryItem, body io.Reader) error {
	r := it.Rec
	if it.Op == carryGone {
		return nil
	}
	root, err := a.root(r.Root)
	if err != nil {
		return err
	}
	if err := a.writable(root, r.Root, path.Dir(r.Path)); err != nil {
		return err
	}
	switch it.Op {
	case carryDelete:
		return removeTree(root, r.Path)
	case carryMeta:
		if r.Type == 'd' {
			return a.dir(root, r)
		}
		if info, err := root.Lstat(r.Path); err != nil || !info.Mode().IsRegular() {
			return err
		}
		return errors.Join(root.Chmod(r.Path, chmodMode(r.Mode)), root.Chtimes(r.Path, time.Unix(0, r.MTime), time.Unix(0, r.MTime)))
	case carryLink:
		if !filepath.IsLocal(r.Link) {
			return fmt.Errorf("%q is no path of a carry", r.Link)
		}
		if err := removeTree(root, r.Path); err != nil {
			return err
		}
		err := a.room.await(func() error { return root.Link(r.Link, r.Path) })
		if errors.Is(err, fs.ErrNotExist) {
			// The name it was to share went as it was sent.
			return nil
		}
		return err
	case carryPut:
		switch r.Type {
		case 'd':
			return a.dir(root, r)
		case 'l':
			if err := removeTree(root, r.Path); err != nil {
				return err
			}
			return a.room.await(func() error { return root.Symlink(r.Link, r.Path) })
		case 'f':
			return a.file(root, r, io.LimitReader(body, r.Size))
		}
	}
	return fmt.Errorf("a carry has no %q of type %q", it.Op, r.Type)
}

func (a *carryApply) dir(root *os.Root, r carryRec) error {
	info, err := root.Lstat(r.Path)
	if err == nil && !info.IsDir() {
		if err := root.Remove(r.Path); err != nil {
			return err
		}
	}
	if err != nil || !info.IsDir() {
		if err := a.room.await(func() error { return root.Mkdir(r.Path, 0o700) }); err != nil {
			return err
		}
	}
	a.modes[a.roots.name(r)] = r
	return root.Chmod(r.Path, chmodMode(r.Mode)|0o700)
}

// file writes a file beside its path and renames it on, so one cut short
// is never taken for it.
func (a *carryApply) file(root *os.Root, r carryRec, body io.Reader) (err error) {
	if info, err := root.Lstat(r.Path); err == nil && info.IsDir() {
		if err := removeTree(root, r.Path); err != nil {
			return err
		}
	}
	tmp := path.Join(path.Dir(r.Path), carryTemp+strconv.FormatInt(time.Now().UnixNano(), 36))
	var f *os.File
	if err := a.room.await(func() (err error) {
		f, err = root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		return err
	}); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = root.Remove(tmp)
		}
	}()
	n, err := io.Copy(roomyWriter{f, &a.room}, body)
	if err != nil {
		return err
	}
	if n != r.Size {
		return fmt.Errorf("what the other side sent was cut short: %w", io.ErrUnexpectedEOF)
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := root.Chmod(tmp, chmodMode(r.Mode)); err != nil {
		return err
	}
	if err := root.Chtimes(tmp, time.Unix(0, r.MTime), time.Unix(0, r.MTime)); err != nil {
		return err
	}
	return root.Rename(tmp, r.Path)
}

// removeTree removes p and what is under it, if there, directories their
// owner may not write in too, as Go's module cache is.
func removeTree(root *os.Root, p string) error {
	err := root.RemoveAll(p)
	if !errors.Is(err, fs.ErrPermission) {
		return err
	}
	if err := openUp(root, p); err != nil {
		return err
	}
	return root.RemoveAll(p)
}

func openUp(root *os.Root, dir string) error {
	info, err := root.Lstat(dir)
	if err != nil || !info.IsDir() {
		return err
	}
	if err := root.Chmod(dir, info.Mode()|0o700); err != nil {
		return err
	}
	f, err := root.Open(dir)
	if err != nil {
		return err
	}
	entries, err := f.ReadDir(-1)
	_ = f.Close()
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() {
			if err := openUp(root, path.Join(dir, e.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

// room waits out a full disk that may be growing.
type room struct {
	wait, poll time.Duration
}

// await does fn, again while it finds no room, for up to wait.
func (r *room) await(fn func() error) error {
	until := time.Now().Add(r.wait)
	for {
		err := fn()
		if !errors.Is(err, syscall.ENOSPC) || time.Now().After(until) {
			return err
		}
		time.Sleep(r.poll)
	}
}

type roomyWriter struct {
	w    io.Writer
	room *room
}

func (w roomyWriter) Write(p []byte) (int, error) {
	done := 0
	for done < len(p) {
		// Each piece that found room starts the wait over.
		if err := w.room.await(func() error {
			n, err := w.w.Write(p[done:])
			done += n
			return err
		}); err != nil {
			return done, err
		}
	}
	return done, nil
}
