package hangar

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// TestAWaitForALockEndsWithItsContext: a caller waiting for an instance's
// lock, held as long as its VM answers nothing, gives up as its context
// ends, and the lock is free once its holder lets go.
func TestAWaitForALockEndsWithItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c processCache
		unlock, err := c.lock(t.Context(), "vm")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		start := time.Now()
		if _, err := c.lock(ctx, "vm"); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Minute {
			t.Errorf("waiting for a held lock: %v after %v, want its context's end after 1m", err, time.Since(start))
		}
		if other, err := c.lock(t.Context(), "other"); err != nil {
			t.Errorf("another instance's lock: %v", err)
		} else {
			other()
		}
		unlock()
		again, err := c.lock(t.Context(), "vm")
		if err != nil {
			t.Fatalf("the lock once let go: %v", err)
		}
		again()
	})
}
