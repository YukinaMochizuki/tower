package testutil_test

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/YukinaMochizuki/tower/internal/testutil"
)

// recorder stands in for the test a helper is given, so a test can see the
// helper fail without failing itself.
type recorder struct {
	testing.TB
	failure string
}

func (r *recorder) Helper() {}

func (r *recorder) Fatalf(format string, args ...any) {
	r.failure = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

// run calls f with a recorder for t, as a test body, and returns how it
// failed, or "" if it did not.
func run(t *testing.T, f func(testing.TB)) string {
	r := &recorder{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		f(r)
	}()
	<-done
	return r.failure
}

func TestEventuallyWaitsForTheCondition(t *testing.T) {
	var n atomic.Int32
	got := run(t, func(tb testing.TB) {
		testutil.Eventually(tb, "the third call", func() bool { return n.Add(1) >= 3 })
	})
	if got != "" || n.Load() != 3 {
		t.Errorf("failed with %q after %d calls; want success on the third", got, n.Load())
	}
}

func TestEventuallyWaitsInACleanup(t *testing.T) {
	var n atomic.Int32
	t.Run("cleanup", func(t *testing.T) {
		t.Cleanup(func() {
			testutil.Eventually(t, "the third call", func() bool { return n.Add(1) >= 3 })
		})
	})
	if n.Load() != 3 {
		t.Errorf("polled %d times in a cleanup; want 3", n.Load())
	}
}

func TestEventuallyReportsWhatItLastSaw(t *testing.T) {
	var n atomic.Int32
	got := run(t, func(tb testing.TB) {
		testutil.EventuallyWithin(tb, 50*time.Millisecond, "a miracle", func() (bool, string) {
			return false, fmt.Sprintf("call %d", n.Add(1))
		})
	})
	if want := fmt.Sprintf("a miracle; last seen: call %d", n.Load()); !strings.HasSuffix(got, want) {
		t.Errorf("failed with %q, want it to end with %q", got, want)
	}
}

// TestEventuallyWaitsOutABusyMachine: a condition that holds only after 45
// seconds, as on a machine short of CPU, passes.
func TestEventuallyWaitsOutABusyMachine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		got := run(t, func(tb testing.TB) {
			testutil.Eventually(tb, "45 seconds passed", func() bool { return time.Since(start) >= 45*time.Second })
		})
		if got != "" {
			t.Errorf("failed with %q after %v", got, time.Since(start))
		}
	})
}

// TestATimeoutSaysHowBusyTheMachineWas: a wait that runs out says the CPU
// pressure of the machine and of the cgroup, each where it can be read.
func TestATimeoutSaysHowBusyTheMachineWas(t *testing.T) {
	dir := t.TempDir()
	file := func(name, content string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	machine := file("machine", "some avg10=63.20 avg60=41.00 avg300=9.00 total=5\nfull avg10=1.00 avg60=0.00 avg300=0.00 total=0\n")
	cgroup := file("cgroup", "some avg10=12.00 avg60=3.00 avg300=1.00 total=5\nfull avg10=2.00 avg60=0.00 avg300=0.00 total=0\n")
	none := filepath.Join(dir, "none")
	for _, tc := range []struct{ name, machine, cgroup, want string }{
		{"both", machine, cgroup, "not within 1m0s (CPU pressure avg10: machine 63.20%, cgroup 12.00%): a miracle"},
		{"no cgroup's", machine, none, "not within 1m0s (CPU pressure avg10: machine 63.20%): a miracle"},
		{"neither", none, file("other", "not pressure\n"), "not within 1m0s: a miracle"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testutil.SetPressureFiles(t, tc.machine, tc.cgroup)
			synctest.Test(t, func(t *testing.T) {
				got := run(t, func(tb testing.TB) {
					testutil.Eventually(tb, "a miracle", func() bool { return false })
				})
				if got != tc.want {
					t.Errorf("failed with %q, want %q", got, tc.want)
				}
			})
		})
	}
}

func TestUnchangedFailsOnAChange(t *testing.T) {
	var n atomic.Int32
	got := run(t, func(tb testing.TB) {
		testutil.Unchanged(tb, "the disk", time.Second, func() (string, error) {
			return fmt.Sprint(min(n.Add(1), 3)), nil
		})
	})
	if want := "the disk changed: 1, then 2"; got != want {
		t.Errorf("failed with %q, want %q", got, want)
	}
	got = run(t, func(tb testing.TB) {
		testutil.Unchanged(tb, "the disk", 30*time.Millisecond, func() (string, error) { return "7", nil })
	})
	if got != "" {
		t.Errorf("an unchanging version failed: %q", got)
	}
}
