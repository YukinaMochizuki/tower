// Package copyscan is the scan of a copy out of a privileged environment:
// the forms a secret value may take in what is copied, the scanner that
// stops a stream holding one, the check that the stream is a plain tar of
// the path asked for, and Stream, which runs a copy's stream through both.
// tower's apiserver finds the patterns and decides what a refusal means;
// Stream runs wherever the bytes are, in hostd on the target or, where the
// target's provider cannot, in the apiserver
// (docs/decisions/copy-out-scan.md).
package copyscan

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"sync/atomic"
)

// ErrStopped ends the stream into a copy's destination early: the copy
// was refused, or its source failed.
var ErrStopped = errors.New("copy stopped")

// RefusalKind is why a scan refused a stream.
type RefusalKind int

// The kinds, a strong secret found deciding over a weak one, either over
// the size.
const (
	SecretFound RefusalKind = iota + 1
	Suspect
	TooLarge
)

// Refusal is why a scan stopped a stream: the secret found, or suspected,
// by the name a refusal calls it and the form it was in, or the cap the
// stream passed.
type Refusal struct {
	Kind       RefusalKind
	Name, Form string
	MaxBytes   int64
}

// refusal is why the scan stopped the stream, nil if it did not.
// A strong secret found decides over a weak one, and either over the
// size, as the stream read past a weak one until it ended or passed max.
func (s *scanner) refusal() *Refusal {
	switch {
	case s.stop != nil && s.stop.pattern != nil:
		return &Refusal{Kind: SecretFound, Name: s.stop.pattern.Name, Form: s.stop.pattern.Form}
	case s.suspect != nil:
		return &Refusal{Kind: Suspect, Name: s.suspect.Name, Form: s.suspect.Form}
	case s.stop != nil:
		return &Refusal{Kind: TooLarge, MaxBytes: s.stop.max}
	}
	return nil
}

// Source runs what writes a tar of a copy's path to stdout, and returns
// its exit code.
type Source func(stdout, stderr io.Writer) (int, error)

// Destination writes what r holds to the file a copy is streamed into.
type Destination func(r io.Reader) error

// Result is how a scanned stream ended: what a copy's caller needs to say
// so, and never a byte of what it held nor of the source's words, which
// may name a secret.
type Result struct {
	// Bytes is how much of the stream the scan read.
	Bytes int64
	// Refusal is why the scan stopped the stream, nil if it did not.
	Refusal *Refusal
	// TarRefused says the tar check refused the stream as it streamed;
	// NotATar that it did, then or once the stream ended.
	TarRefused, NotATar bool
	// SourceErr is the source's failure to run, or to pass on the end of
	// the stream; ExitCode its exit.
	SourceErr error
	ExitCode  int
	// NoSuchFile says the source's stderr said "No such file".
	NoSuchFile bool
	// WriteErr is the destination's failure: ErrStopped where it failed
	// as the stream was stopped.
	WriteErr error
}

// Stream streams what src writes through a check that it is a plain tar
// of base and a scan for patterns, stopping past maxBytes when it is not
// 0, into dst. What the scan or the check refuses, and what follows a
// failed source, dst reads as ErrStopped. It returns once both ended.
func Stream(src Source, dst Destination, base string, patterns []Pattern, maxBytes int64) Result {
	pr, pw := io.Pipe()
	sc := newScanner(patterns, maxBytes, pw)
	check := newTarCheck(base)
	stopped := &stopReader{r: pr}
	written := make(chan error, 1)
	go func() {
		err := dst(stopped)
		pr.CloseWithError(cmpErr(err, ErrStopped))
		written <- err
	}()
	var stderr tailBuffer
	code, err := src(teeWriter{check, sc}, &stderr)
	checkErr := check.Close()
	if sc.refusal() == nil && checkErr == nil && err == nil && code == 0 {
		err = sc.Flush()
	}
	if sc.refusal() != nil || checkErr != nil || err != nil || code != 0 {
		pw.CloseWithError(ErrStopped)
	} else {
		_ = pw.Close()
	}
	werr := <-written
	// A destination that failed once it read the stop failed for it,
	// whatever its own error says of it.
	if werr != nil && stopped.saw.Load() {
		werr = ErrStopped
	}
	return Result{
		Bytes: sc.n, Refusal: sc.refusal(), TarRefused: check.err != nil, NotATar: checkErr != nil,
		SourceErr: err, ExitCode: code, NoSuchFile: strings.Contains(stderr.String(), "No such file"), WriteErr: werr,
	}
}

// stopReader reads r, and remembers whether it read ErrStopped.
type stopReader struct {
	r   io.Reader
	saw atomic.Bool
}

func (s *stopReader) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if errors.Is(err, ErrStopped) {
		s.saw.Store(true)
	}
	return n, err
}

// teeWriter writes to both: what the check refuses goes no further.
type teeWriter struct{ a, b io.Writer }

func (t teeWriter) Write(p []byte) (int, error) {
	if _, err := t.a.Write(p); err != nil {
		return 0, err
	}
	return t.b.Write(p)
}

// cmpErr is err, or def for none.
func cmpErr(err, def error) error {
	if err != nil {
		return err
	}
	return def
}

// tailBuffer keeps the last bytes written to it.
type tailBuffer struct{ b []byte }

const tailBufferSize = 512

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.b = append(t.b, p...)
	if len(t.b) > tailBufferSize {
		t.b = t.b[len(t.b)-tailBufferSize:]
	}
	return len(p), nil
}

func (t *tailBuffer) String() string { return string(bytes.TrimSpace(t.b)) }
