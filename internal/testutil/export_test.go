package testutil

import "testing"

// SetPressureFiles has CPUPressure read machine and cgroup until the test
// ends.
func SetPressureFiles(t *testing.T, machine, cgroup string) {
	before := pressureFiles
	t.Cleanup(func() { pressureFiles = before })
	pressureFiles = []struct{ of, path string }{{"machine", machine}, {"cgroup", cgroup}}
}
