package provider

import (
	"context"
	"io"
	"io/fs"

	"github.com/YukinaMochizuki/tower/internal/copyscan"
)

// ScanCopier is a provider that streams a scanned copy on the target, so
// its bytes never leave it. It is optional: tower streams the copy through
// itself (StreamScanCopy) from a provider without it, or one whose
// ScanCopy is ErrUnsupported.
type ScanCopier interface {
	// ScanCopy streams what Command writes out of From through
	// copyscan.Stream into Part of To. A failure of the source or the
	// destination is in the result; an error is the call's own.
	ScanCopy(ctx context.Context, req ScanCopyRequest) (copyscan.Result, error)
}

// ScanCopyRequest is one scanned stream of a copy: tower decides
// everything about it, and the provider runs it.
type ScanCopyRequest struct {
	From Instance
	// Command writes a tar of the path to its stdout, run in Dir.
	Command []string
	Dir     string
	To      Instance
	// Part is the file the stream is written to, with Mode.
	Part string
	Mode fs.FileMode
	// Base is the name the tar holds alone.
	Base string
	// Patterns are the secret values scanned for, in their forms: values
	// a provider keeps only for the call, and never says.
	Patterns []copyscan.Pattern
	// MaxBytes caps the stream; 0 caps nothing.
	MaxBytes int64
}

// StreamScanCopy runs req's stream through p's Exec and WriteFile, where
// the caller is: what a ScanCopier does on its target, and tower from a
// provider without one.
func StreamScanCopy(ctx context.Context, p Provider, req ScanCopyRequest) copyscan.Result {
	return copyscan.Stream(func(stdout, stderr io.Writer) (int, error) {
		return p.Exec(ctx, ExecRequest{Instance: req.From, Command: req.Command, Dir: req.Dir, Stdout: stdout, Stderr: stderr})
	}, func(r io.Reader) error {
		return p.WriteFile(ctx, req.To, req.Part, req.Mode, 0, r)
	}, req.Base, req.Patterns, req.MaxBytes)
}
