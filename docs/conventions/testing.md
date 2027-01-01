# Testing

hangar's `docs/conventions/testing.md` holds here: its tools, its examples
and its rules on waiting (`docs/decisions/testing-strategy.md`). This file
says where tower differs, and wins where the two disagree:
- tower has no `make stress`; load runs only in the stress workflow ("When a
  test fails").
- A bound on a wait is a hang guard and may be generous ("Time in a test").
- Before a commit, run the packages you changed, not `make check` ("Run tests
  while you work").

## Time in a test

A test passes or fails the same on a machine ten times slower. Time it
measures, or waits out, is virtual:
- **In one process**, run it in `synctest.Test` and check the exact time. A
  real socket never counts as blocked there, so use `net.Pipe`, or hangar's
  front door in memory (`hangartest.NewMemoryFrontDoor`).
- **Behind the apiserver**, the wait under test runs on its injected clock.
  Wait until it has begun, then advance the clock past it:
  `timerClock.waitSet` in `internal/apiserver` tells when.
- **Where neither works**, as with a real child process, check the event
  itself: that no second connection was made, not that the call was quick.

`testutil.Wait` is the bound for everything else: a minute, after which the
test has hung. Use it, rather than a few seconds of your own, for every
`time.After`, context or deadline that only guards against a hang. A test
that passes never waits it out, so its length costs nothing. Never raise a
bound to fix a timing problem: that test belongs on virtual time.

## Run in parallel

Every top-level test in `test/e2e` and `internal/apiserver` calls
`t.Parallel()` first, and so does a new one. A test that reads what the
whole process shares (counts its goroutines, sets an environment variable,
installs a global hook) stays serial and says why in a line. Each test
builds its own world, so a test that needs `t.Setenv`, a fixed port or a
package variable it writes is one to rework, not to make serial. A test
that fails only in parallel is fixed at its root: its wait is bounded on
the progress it waits for, never retried or given a longer timeout.

`make e2e` (which `make check` runs) runs `test/e2e` without the race
detector, in parallel; `make test-e2e-race` runs it under the detector one
test at a time, as CI's `e2e-race` job does. hangar split it so because
parallel e2e worlds under the detector starve one another. So no job looks
for a race between two e2e worlds: that they share no state rests on the
rule above.

## Run tests while you work

The suites take every CPU there is, so two side by side only slow each
other down, and the load makes tests that are fine fail:
- Run one suite at a time, never `make check` beside `make e2e` or another
  `go test`.
- While iterating, run the package you changed, or one test of it, without
  the race detector: `go test ./internal/apiserver/ -run '^TestABoxComesUp$'`.
  `make e2e` runs the e2e tests alone.
- Before a commit, lint and test the packages you changed, one `go test` at a
  time: `go tool -modfile=tools/tools.mod golangci-lint run ./internal/store/...`
  and `go test ./internal/store/...`; after a change to `proto/` or SQL,
  `make gen` too. CI runs the whole, `make test-e2e-race` included.
- Never load the machine to see whether a test holds: no CPU burners, no high
  `-count`. A workspace's host is shared.

## When a test fails

1. Read the failure first. A timeout of `testutil.Eventually` or
   `WaitSettled` says how busy the machine was (`CPU pressure avg10`: the
   share of the last ten seconds in which something waited for a CPU).
2. Look the test up among the open issues.
3. Never run it again until it passes. If your change can have broken it, fix
   the change. Otherwise reproduce it with the stress workflow
   (`.github/workflows/stress.yml`, run by hand), on your branch and on
   `main`; its inputs pick the packages and how often each test runs.
4. A flake `main` has too gets an issue and
   `testutil.Quarantine(t, "#N")`, and does not block your change. Its fix
   is at the root, most often by moving what it times to virtual time.

## The race detector

Every race run leaves the SQLite driver (`modernc.org/sqlite`, SQLite
translated to Go) uninstrumented, through the Makefile's `RACE`: the
detector's checks of its memory accesses took a third of a run's CPU. A
race inside the driver goes unseen; our code's use of it does not.
