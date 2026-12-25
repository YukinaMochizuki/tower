package guestbin_test

import (
	"bytes"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/YukinaMochizuki/tower/internal/guest/guestbin"
)

// carried is a source and a destination, each a /workspace and a /repos.
type carried struct {
	t        *testing.T
	from, to string
}

func newCarried(t *testing.T) *carried {
	root := t.TempDir()
	// What a test left unwritable, for its own directory to be removed.
	t.Cleanup(func() {
		_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, _ error) error {
			if d != nil && d.IsDir() {
				_ = os.Chmod(p, 0o755)
			}
			return nil
		})
	})
	return &carried{t, filepath.Join(root, "from"), filepath.Join(root, "to")}
}

func (c *carried) roots(side string) []string {
	return []string{"--root", filepath.Join(side, "workspace"), "--root", filepath.Join(side, "repos")}
}

func (c *carried) run(stdin []byte, side, command string) (int, []byte, string) {
	var out, errOut bytes.Buffer
	code := guestbin.Carry(append([]string{command}, c.roots(side)...), bytes.NewReader(stdin), &out, &errOut)
	return code, out.Bytes(), errOut.String()
}

func (c *carried) must(stdin []byte, side, command string) []byte {
	c.t.Helper()
	code, out, errOut := c.run(stdin, side, command)
	if code != 0 {
		c.t.Fatalf("%s: exit %d: %s", command, code, errOut)
	}
	return out
}

// round is one round of a carry.
func (c *carried) round() guestbin.CarryApplied {
	c.t.Helper()
	var done guestbin.CarryApplied
	sent := c.must(c.must(nil, c.to, "carry-manifest"), c.from, "carry-send")
	if err := json.Unmarshal(c.must(sent, c.to, "carry-apply"), &done); err != nil {
		c.t.Fatal(err)
	}
	return done
}

// settle does a round, and checks a second finds nothing to do.
func (c *carried) settle() guestbin.CarryApplied {
	c.t.Helper()
	first := c.round()
	if again := c.round(); again.Changed != 0 {
		c.t.Errorf("a second round changed %d paths, %v; want none", again.Changed, again.Paths)
	}
	return first
}

// TestACarryTakesEverything: what git keeps, what it ignores, modes, times,
// links and empty directories arrive as they are, a repository works at the
// other end, and what the destination held besides is gone.
func TestACarryTakesEverything(t *testing.T) {
	t.Parallel()
	c := newCarried(t)
	ws, got := filepath.Join(c.from, "workspace"), filepath.Join(c.to, "workspace")
	git(t, filepath.Dir(c.from), "init", "-q", "-b", "main", ws)
	write(t, filepath.Join(ws, "a.txt"), "a\n", 0o644)
	write(t, filepath.Join(ws, ".gitignore"), "out/\n", 0o644)
	git(t, ws, "add", ".")
	git(t, ws, "commit", "-qm", "one")
	head := git(t, ws, "rev-parse", "HEAD")
	write(t, filepath.Join(ws, "staged.txt"), "staged\n", 0o644)
	git(t, ws, "add", "staged.txt")
	write(t, filepath.Join(ws, "out", "bin"), "built", 0o755)
	write(t, filepath.Join(ws, "odd \n\xff name"), "odd", 0o600)
	write(t, filepath.Join(c.from, "repos", "lib", "x"), "lib", 0o644)
	if err := os.MkdirAll(filepath.Join(ws, "empty"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/nowhere/else", filepath.Join(ws, "link")); err != nil {
		t.Fatal(err)
	}
	when := time.Unix(1700000000, 123456789)
	if err := os.Chtimes(filepath.Join(ws, "out", "bin"), when, when); err != nil {
		t.Fatal(err)
	}

	// The destination as a new box is: a checkout of its own.
	git(t, filepath.Dir(c.to), "init", "-q", "-b", "main", got)
	write(t, filepath.Join(got, "a.txt"), "other\n", 0o644)
	write(t, filepath.Join(got, "extra", "deep", "x"), "x", 0o644)

	c.settle()
	if h := git(t, got, "rev-parse", "HEAD"); h != head {
		t.Errorf("HEAD is %s there, want %s", h, head)
	}
	if s, want := git(t, got, "status", "--porcelain"), git(t, ws, "status", "--porcelain"); s != want || !strings.Contains(s, "A  staged.txt") {
		t.Errorf("git status there:\n%s\nwant\n%s", s, want)
	}
	git(t, got, "fsck", "--strict")
	for file, want := range map[string]string{"a.txt": "a\n", "out/bin": "built", "odd \n\xff name": "odd"} {
		if s := read(t, filepath.Join(got, file)); s != want {
			t.Errorf("%q holds %q, want %q", file, s, want)
		}
	}
	if s := read(t, filepath.Join(c.to, "repos", "lib", "x")); s != "lib" {
		t.Errorf("/repos/lib/x holds %q", s)
	}
	if l, err := os.Readlink(filepath.Join(got, "link")); l != "/nowhere/else" {
		t.Errorf("the link leads to %q, %v", l, err)
	}
	if info, err := os.Stat(filepath.Join(got, "out", "bin")); err != nil || info.Mode().Perm() != 0o755 || !info.ModTime().Equal(when) {
		t.Errorf("out/bin: %v, %v; want mode 0755 and the source's mtime", info, err)
	}
	if info, err := os.Stat(filepath.Join(got, "empty")); err != nil || info.Mode().Perm() != 0o700 {
		t.Errorf("the empty directory: %v, %v; want it there, 0700", info, err)
	}
	if exists(filepath.Join(got, "extra")) {
		t.Error("what only the destination held is still there")
	}
}

// TestACarryComparesContents: a file of the same size and mtime but other
// contents is sent, one with the same contents only takes its mode and
// mtime, and each is seen in the round's report.
func TestACarryComparesContents(t *testing.T) {
	t.Parallel()
	c := newCarried(t)
	when := time.Unix(1700000000, 0)
	for side, text := range map[string]string{c.from: "aaaa", c.to: "bbbb"} {
		f := filepath.Join(side, "workspace", "same-size")
		write(t, f, text, 0o644)
		if err := os.Chtimes(f, when, when); err != nil {
			t.Fatal(err)
		}
	}
	write(t, filepath.Join(c.from, "workspace", "same-text"), "text", 0o755)
	write(t, filepath.Join(c.to, "workspace", "same-text"), "text", 0o644)

	code, _, errOut := c.run(c.must(nil, c.to, "carry-manifest"), c.from, "carry-send")
	var r guestbin.CarryReport
	if err := json.Unmarshal([]byte(strings.SplitN(errOut, "\n", 2)[0]), &r); code != 0 || err != nil || r.Plan == nil {
		t.Fatalf("carry-send: exit %d, %v: %s", code, err, errOut)
	}
	if r.Plan.Files != 1 || r.Plan.Bytes != 4 {
		t.Errorf("the round is to send %+v, want the one file whose contents differ", *r.Plan)
	}
	if done := c.settle(); done.Changed != 2 {
		t.Errorf("the round changed %d paths %v, want 2", done.Changed, done.Paths)
	}
	if s := read(t, filepath.Join(c.to, "workspace", "same-size")); s != "aaaa" {
		t.Errorf("the file of the same size and mtime holds %q, want the source's", s)
	}
	if info, err := os.Stat(filepath.Join(c.to, "workspace", "same-text")); err != nil || info.Mode().Perm() != 0o755 {
		t.Errorf("the file with the same contents: %v, %v; want the source's mode", info, err)
	}
}

// TestACarryLeavesWhatIsTheBoxs: /workspace/.ws-cache and a boost's own
// files neither go nor are deleted there, and one of that name anywhere
// else is carried.
func TestACarryLeavesWhatIsTheBoxs(t *testing.T) {
	t.Parallel()
	c := newCarried(t)
	for _, f := range []string{".ws-cache/mine", ".git/tower-boost/sync", "sub/.ws-cache/kept"} {
		write(t, filepath.Join(c.from, "workspace", f), "from", 0o644)
	}
	write(t, filepath.Join(c.to, "workspace", ".ws-cache", "theirs"), "to", 0o644)
	c.settle()
	for f, want := range map[string]bool{".ws-cache/mine": false, ".ws-cache/theirs": true, ".git/tower-boost/sync": false, "sub/.ws-cache/kept": true} {
		if got := exists(filepath.Join(c.to, "workspace", f)); got != want {
			t.Errorf("%s there: %v, want %v", f, got, want)
		}
	}
}

// TestACarryIntoUnwritableDirectories: a directory its owner may not write
// in, as Go's module cache is made of, is filled, changed and removed, and
// keeps its mode.
func TestACarryIntoUnwritableDirectories(t *testing.T) {
	t.Parallel()
	if os.Getuid() == 0 {
		t.Skip("root writes anywhere")
	}
	c := newCarried(t)
	mod := filepath.Join(c.from, "workspace", "mod")
	write(t, filepath.Join(mod, "pkg", "a.go"), "a", 0o444)
	write(t, filepath.Join(c.to, "workspace", "old", "pkg", "b.go"), "b", 0o444)
	for _, d := range []string{filepath.Join(mod, "pkg"), mod, filepath.Join(c.to, "workspace", "old", "pkg"), filepath.Join(c.to, "workspace", "old")} {
		if err := os.Chmod(d, 0o555); err != nil {
			t.Fatal(err)
		}
	}
	c.settle()
	if exists(filepath.Join(c.to, "workspace", "old")) {
		t.Error("an unwritable directory only the destination held is still there")
	}
	// Changed inside, the directories the same.
	if err := os.Chmod(filepath.Join(mod, "pkg"), 0o755); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(mod, "pkg", "c.go"), "c", 0o444)
	if err := os.Chmod(filepath.Join(mod, "pkg"), 0o555); err != nil {
		t.Fatal(err)
	}
	c.settle()
	there := filepath.Join(c.to, "workspace", "mod", "pkg")
	if s := read(t, filepath.Join(there, "a.go")) + read(t, filepath.Join(there, "c.go")); s != "ac" {
		t.Errorf("the files there hold %q, want ac", s)
	}
	if info, err := os.Stat(there); err != nil || info.Mode().Perm() != 0o555 {
		t.Errorf("the directory: %v, %v; want 0555", info, err)
	}
}

// TestACarryChangesTypes: a path of another type at the destination, a
// directory, a file or a link that leads out of the tree, gives way, and
// nothing is written through the link.
func TestACarryChangesTypes(t *testing.T) {
	t.Parallel()
	c := newCarried(t)
	ws, got := filepath.Join(c.from, "workspace"), filepath.Join(c.to, "workspace")
	outside := filepath.Join(filepath.Dir(c.to), "outside")
	write(t, filepath.Join(outside, "f"), "untouched", 0o644)
	write(t, filepath.Join(ws, "was-link", "f"), "in", 0o644)
	write(t, filepath.Join(ws, "was-dir"), "file", 0o644)
	write(t, filepath.Join(ws, "was-file", "f"), "in", 0o644)
	write(t, filepath.Join(got, "was-dir", "f"), "x", 0o644)
	write(t, filepath.Join(got, "was-file"), "x", 0o644)
	if err := os.Symlink(outside, filepath.Join(got, "was-link")); err != nil {
		t.Fatal(err)
	}
	c.settle()
	for f, want := range map[string]string{"was-link/f": "in", "was-dir": "file", "was-file/f": "in"} {
		if s := read(t, filepath.Join(got, f)); s != want {
			t.Errorf("%s holds %q, want %q", f, s, want)
		}
	}
	if s := read(t, filepath.Join(outside, "f")); s != "untouched" {
		t.Errorf("a file outside, through the link, holds %q", s)
	}
}

// TestACarryKeepsHardLinks: two names of one file arrive as two names of
// one file, as pnpm's store is made of, and its bytes are sent once.
func TestACarryKeepsHardLinks(t *testing.T) {
	t.Parallel()
	c := newCarried(t)
	ws, got := filepath.Join(c.from, "workspace"), filepath.Join(c.to, "workspace")
	write(t, filepath.Join(ws, "store", "x"), "x", 0o644)
	if err := os.Link(filepath.Join(ws, "store", "x"), filepath.Join(ws, "z")); err != nil {
		t.Fatal(err)
	}
	c.settle()
	a, err1 := os.Stat(filepath.Join(got, "store", "x"))
	b, err2 := os.Stat(filepath.Join(got, "z"))
	if err1 != nil || err2 != nil || !os.SameFile(a, b) {
		t.Errorf("the two names are not one file there: %v, %v", err1, err2)
	}
}

// TestACarryCutShortIsNotOne: a manifest or a stream cut anywhere fails
// the side that reads it, never taken for a smaller one.
func TestACarryCutShortIsNotOne(t *testing.T) {
	t.Parallel()
	c := newCarried(t)
	write(t, filepath.Join(c.from, "workspace", "a"), strings.Repeat("a", 5000), 0o644)
	write(t, filepath.Join(c.to, "workspace", "b"), "b", 0o644)
	manifest := c.must(nil, c.to, "carry-manifest")
	sent := c.must(manifest, c.from, "carry-send")
	for _, n := range []int{0, 5, len(manifest) / 2, len(manifest) - 9} {
		if code, _, _ := c.run(manifest[:n], c.from, "carry-send"); code == 0 {
			t.Errorf("a manifest cut at %d of %d was taken", n, len(manifest))
		}
	}
	for _, n := range []int{0, 5, len(sent) / 2, len(sent) - 9} {
		if code, _, _ := c.run(sent[:n], c.to, "carry-apply"); code == 0 {
			t.Errorf("a stream cut at %d of %d was taken", n, len(sent))
		}
	}
	c.settle()
}

// TestACarryNamesWhatItCannotTake: a file the user may not read fails the
// carry, naming it; a socket or pipe is left out, and said.
func TestACarryNamesWhatItCannotTake(t *testing.T) {
	t.Parallel()
	c := newCarried(t)
	pipe := filepath.Join(c.from, "workspace", "pipe")
	write(t, filepath.Join(c.from, "workspace", "a"), "a", 0o644)
	if err := syscall.Mkfifo(pipe, 0o600); err != nil {
		t.Fatal(err)
	}
	_, _, errOut := c.run(c.must(nil, c.to, "carry-manifest"), c.from, "carry-send")
	if !strings.Contains(errOut, `"skipped":["`+pipe) {
		t.Errorf("carry-send says %s, want the pipe skipped", errOut)
	}
	c.settle()
	if os.Getuid() == 0 {
		t.Skip("root reads anything")
	}
	secret := filepath.Join(c.from, "workspace", "root-only")
	write(t, secret, "x", 0o000)
	code, _, errOut := c.run(c.must(nil, c.to, "carry-manifest"), c.from, "carry-send")
	if code == 0 || !strings.Contains(errOut, secret) {
		t.Errorf("a file that cannot be read: exit %d, %s; want it named", code, errOut)
	}
}

// TestACarryThatLosesAFileLooksAgain: a file that goes between being listed
// and being sent makes the round one that changed something, never the last,
// so what the destination held at its path goes too.
func TestACarryThatLosesAFileLooksAgain(t *testing.T) {
	t.Parallel()
	c := newCarried(t)
	gone := filepath.Join(c.from, "workspace", "gone")
	write(t, filepath.Join(c.from, "workspace", "a"), "a", 0o644)
	write(t, gone, "new", 0o644)
	write(t, filepath.Join(c.to, "workspace", "gone"), "old!", 0o644)
	write(t, filepath.Join(c.to, "workspace", "a"), "a", 0o644)
	info, err := os.Stat(filepath.Join(c.from, "workspace", "a"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(filepath.Join(c.to, "workspace", "a"), info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	var sent, done bytes.Buffer
	// Its plan is said once it has listed everything, before it sends.
	remove := writerFunc(func(p []byte) (int, error) { return len(p), os.RemoveAll(gone) })
	if code := guestbin.Carry(append([]string{"carry-send"}, c.roots(c.from)...), bytes.NewReader(c.must(nil, c.to, "carry-manifest")), &sent, remove); code != 0 {
		t.Fatalf("carry-send: exit %d", code)
	}
	if code := guestbin.Carry(append([]string{"carry-apply"}, c.roots(c.to)...), &sent, &done, &bytes.Buffer{}); code != 0 {
		t.Fatalf("carry-apply: exit %d", code)
	}
	var applied guestbin.CarryApplied
	if err := json.Unmarshal(done.Bytes(), &applied); err != nil || applied.Changed != 1 {
		t.Errorf("a round that lost a file changed %d paths, %v; want 1, so that another follows", applied.Changed, err)
	}
	c.settle()
	if exists(filepath.Join(c.to, "workspace", "gone")) {
		t.Error("the destination keeps a file the source no longer has")
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// TestACarryRefusesARootThatIsNoDirectory: a /workspace or /repos that is a
// link or a file is named, on either side, and nothing is deleted for it.
func TestACarryRefusesARootThatIsNoDirectory(t *testing.T) {
	t.Parallel()
	for _, root := range []string{"workspace", "repos"} {
		c := newCarried(t)
		elsewhere := filepath.Join(filepath.Dir(c.from), "elsewhere")
		write(t, filepath.Join(elsewhere, "x"), "x", 0o644)
		write(t, filepath.Join(c.from, map[string]string{"workspace": "repos", "repos": "workspace"}[root], "y"), "y", 0o644)
		write(t, filepath.Join(c.to, root, "kept"), "kept", 0o644)
		if err := os.Symlink(elsewhere, filepath.Join(c.from, root)); err != nil {
			t.Fatal(err)
		}
		code, _, errOut := c.run(c.must(nil, c.to, "carry-manifest"), c.from, "carry-send")
		if code == 0 || !strings.Contains(errOut, filepath.Join(c.from, root)+" is no directory but a symlink") {
			t.Errorf("a source whose %s is a link: exit %d, %s; want it refused by name", root, code, errOut)
		}
		if code, _, errOut := c.run(nil, c.from, "carry-manifest"); code == 0 {
			t.Errorf("a destination whose %s is a link: exit %d, %s; want it refused", root, code, errOut)
		}
	}
	c := newCarried(t)
	write(t, filepath.Join(c.to, "workspace", "kept"), "kept", 0o644)
	if code, _, errOut := c.run(c.must(nil, c.to, "carry-manifest"), c.from, "carry-send"); code == 0 || !strings.Contains(errOut, "is not there") {
		t.Errorf("a source with no /workspace: exit %d, %s; want it refused", code, errOut)
	}
}

// TestACarryKeepsSpecialModes: setuid, setgid and sticky arrive, and a
// difference in them alone is one.
func TestACarryKeepsSpecialModes(t *testing.T) {
	t.Parallel()
	c := newCarried(t)
	want := map[string]fs.FileMode{
		"suid": 0o755 | fs.ModeSetuid, "sgid": 0o755 | fs.ModeSetgid,
		"shared": 0o775 | fs.ModeSetgid | fs.ModeDir, "tmp": 0o777 | fs.ModeSticky | fs.ModeDir,
	}
	set := func(side string, mode func(fs.FileMode) fs.FileMode) {
		for name, m := range want {
			p := filepath.Join(side, "workspace", name)
			if m.IsDir() {
				write(t, filepath.Join(p, "in"), "in", 0o644)
			} else {
				write(t, p, "x", 0o755)
			}
			if err := os.Chmod(p, mode(m)); err != nil {
				t.Fatal(err)
			}
		}
	}
	set(c.from, func(m fs.FileMode) fs.FileMode { return m })
	set(c.to, fs.FileMode.Perm)
	c.settle()
	for name, m := range want {
		if info, err := os.Stat(filepath.Join(c.to, "workspace", name)); err != nil || info.Mode() != m {
			t.Errorf("%s: %v, %v; want %v", name, info.Mode(), err, m)
		}
	}
}

// TestACarryMakesLinksAgree: names that are one file at one side alone are
// made what the source has, whichever side that is.
func TestACarryMakesLinksAgree(t *testing.T) {
	t.Parallel()
	when := time.Unix(1700000000, 0)
	for _, linked := range []bool{true, false} {
		c := newCarried(t)
		for side, link := range map[string]bool{c.from: linked, c.to: !linked} {
			a, b := filepath.Join(side, "workspace", "a"), filepath.Join(side, "workspace", "b")
			write(t, a, "same", 0o644)
			if link {
				if err := os.Link(a, b); err != nil {
					t.Fatal(err)
				}
			} else {
				write(t, b, "same", 0o644)
			}
			for _, f := range []string{a, b} {
				if err := os.Chtimes(f, when, when); err != nil {
					t.Fatal(err)
				}
			}
		}
		c.settle()
		a, err1 := os.Stat(filepath.Join(c.to, "workspace", "a"))
		b, err2 := os.Stat(filepath.Join(c.to, "workspace", "b"))
		if err1 != nil || err2 != nil || os.SameFile(a, b) != linked {
			t.Errorf("names linked in the source %v: one file there %v (%v, %v)", linked, os.SameFile(a, b), err1, err2)
		}
	}
}

// TestACarryClearsPipesAndUnwritableDirectories: a pipe only the
// destination holds goes, and an unwritable directory a link takes the
// place of leaves the mode of where the link leads alone.
func TestACarryClearsPipesAndUnwritableDirectories(t *testing.T) {
	t.Parallel()
	c := newCarried(t)
	ws, got := filepath.Join(c.from, "workspace"), filepath.Join(c.to, "workspace")
	write(t, filepath.Join(ws, "target", "x"), "x", 0o644)
	write(t, filepath.Join(got, "sub", "deep", "x"), "x", 0o644)
	if err := os.Symlink("target", filepath.Join(ws, "sub")); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(filepath.Join(got, "pipe"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(got, "sub"), 0o500); err != nil {
		t.Fatal(err)
	}
	c.settle()
	if exists(filepath.Join(got, "pipe")) {
		t.Error("a pipe only the destination held is still there")
	}
	if info, err := os.Stat(filepath.Join(got, "target")); err != nil || info.Mode().Perm() != 0o755 {
		t.Errorf("the directory the link leads to: %v, %v; want 0755", info, err)
	}
}
