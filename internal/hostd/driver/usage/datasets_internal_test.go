package usage

import (
	"os"
	"path/filepath"
	"testing"
)

// TestDatasetsAreLookedForOnceAPass: guests without counters do not each
// have every dataset's read.
func TestDatasetsAreLookedForOnceAPass(t *testing.T) {
	d := datasets{proc: t.TempDir()}
	if f := d.flow("pool/a"); f != nil {
		t.Fatalf("a dataset without counters: %+v", f)
	}
	dir := filepath.Join(d.proc, "spl", "kstat", "zfs", "pool")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "objset-0x1"), []byte("dataset_name 7 pool/b\nnwritten 4 2\nnread 4 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if f := d.flow("pool/b"); f != nil {
		t.Errorf("looked for again in the same pass: %+v", f)
	}
	d.looked = false
	if f := d.flow("pool/b"); f == nil || f.In != 1 || f.Out != 2 {
		t.Errorf("in the next pass: %+v, want 1 in and 2 out", f)
	}
}
