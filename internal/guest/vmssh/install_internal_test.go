package vmssh

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestACopyCutShortIsNotInstalled: the install line, whose input ends
// early as its session is cut, fails, and leaves the tower-guest and the
// hash that were there, and nothing beside them; a whole copy replaces
// both.
func TestACopyCutShortIsNotInstalled(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, GuestDir)
	whole := []byte("a whole tower-guest")
	sum := sha256.Sum256(whole)
	hash := hex.EncodeToString(sum[:])
	install := func(input []byte) error {
		sh := exec.Command("sh", "-c", strings.ReplaceAll(installLine(hash), GuestDir, dir))
		sh.Stdin = bytes.NewReader(input)
		return sh.Run()
	}
	holds := func(binary, version string) {
		t.Helper()
		for path, want := range map[string]string{GuestBinary: binary, GuestVersion: version} {
			if b, err := os.ReadFile(filepath.Join(root, path)); err != nil || strings.TrimSpace(string(b)) != want {
				t.Errorf("%s holds %q, %v; want %q", path, b, err, want)
			}
		}
		if files, err := os.ReadDir(dir); err != nil || len(files) != 2 {
			t.Errorf("%s holds %v, %v; want tower-guest and its hash alone", GuestDir, files, err)
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for path, old := range map[string]string{GuestBinary: "the old one", GuestVersion: "its hash"} {
		if err := os.WriteFile(filepath.Join(root, path), []byte(old), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := install(whole[:5]); err == nil {
		t.Error("a copy cut short was installed")
	}
	holds("the old one", "its hash")
	if err := install(whole); err != nil {
		t.Errorf("a whole copy: %v", err)
	}
	holds(string(whole), hash)
}
