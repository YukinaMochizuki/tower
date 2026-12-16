package copyscan

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"slices"
	"testing"
)

// tarOfEntries is a tar of hdrs, each regular one holding its name.
func tarOfEntries(t *testing.T, hdrs ...*tar.Header) []byte {
	t.Helper()
	var b bytes.Buffer
	tw := tar.NewWriter(&b)
	for _, h := range hdrs {
		if h.Typeflag == tar.TypeReg {
			h.Size = int64(len(h.Name))
		}
		if err := tw.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
		if h.Typeflag == tar.TypeReg {
			_, _ = tw.Write([]byte(h.Name))
		}
	}
	_ = tw.Close()
	return b.Bytes()
}

// TestTheTarCheckPassesAPlainTarOfThePathAlone: a scanned copy unpacks
// only a plain tar of the path asked for: not a compressed one, nor one
// with an entry outside the path, through a link it made, or of a device.
func TestTheTarCheckPassesAPlainTarOfThePathAlone(t *testing.T) {
	reg := func(name string) *tar.Header { return &tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o644} }
	plain := tarOfEntries(t, &tar.Header{Name: "out/", Typeflag: tar.TypeDir, Mode: 0o755}, reg("out/a.txt"),
		&tar.Header{Name: "out/l", Typeflag: tar.TypeSymlink, Linkname: "/etc"}, &tar.Header{Name: "out/h", Typeflag: tar.TypeLink, Linkname: "out/a.txt"})
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write(plain)
	_ = zw.Close()
	for _, tt := range []struct {
		name string
		in   []byte
		ok   bool
	}{
		{"plain", plain, true},
		{"plain, padded", append(slices.Clone(plain), make([]byte, 10240)...), true},
		{"gzip", gz.Bytes(), false},
		{"empty", nil, false},
		{"outside the path", tarOfEntries(t, reg("out/a"), reg("other/b")), false},
		{"up and out", tarOfEntries(t, reg("out/../etc/passwd")), false},
		{"absolute", tarOfEntries(t, reg("/out/a")), false},
		{"through a link", tarOfEntries(t, &tar.Header{Name: "out/l", Typeflag: tar.TypeSymlink, Linkname: "/etc"}, reg("out/l/passwd")), false},
		{"a hard link out", tarOfEntries(t, &tar.Header{Name: "out/h", Typeflag: tar.TypeLink, Linkname: "etc/shadow"}), false},
		{"a device", tarOfEntries(t, &tar.Header{Name: "out/dev", Typeflag: tar.TypeChar}), false},
	} {
		for _, n := range []int{1, 100, 1 << 20} {
			c := newTarCheck("out")
			var werr error
			for b := tt.in; len(b) > 0 && werr == nil; b = b[min(n, len(b)):] {
				_, werr = c.Write(b[:min(n, len(b))])
			}
			err := c.Close()
			if got := werr == nil && err == nil; got != tt.ok {
				t.Errorf("%s in writes of %d: write %v, close %v; want ok %v", tt.name, n, werr, err, tt.ok)
			}
		}
	}
}
