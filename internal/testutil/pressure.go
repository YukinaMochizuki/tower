package testutil

import (
	"os"
	"strings"
)

// pressureFiles are where the kernel says how long tasks waited for a CPU:
// the whole machine's, and those of the cgroup the test runs in.
var pressureFiles = []struct{ of, path string }{
	{"machine", "/proc/pressure/cpu"},
	{"cgroup", "/sys/fs/cgroup/cpu.pressure"},
}

// CPUPressure says how busy the machine is, for a wait that ran out to
// report: the share of the last 10 seconds in which some task waited for a
// CPU, as " (CPU pressure avg10: machine 63.20%, cgroup 12.00%)". It leaves
// out what cannot be read, and is "" where nothing can.
func CPUPressure() string {
	var said []string
	for _, f := range pressureFiles {
		b, err := os.ReadFile(f.path)
		if err != nil {
			continue
		}
		if avg, ok := someAvg10(string(b)); ok {
			said = append(said, f.of+" "+avg+"%")
		}
	}
	if len(said) == 0 {
		return ""
	}
	return " (CPU pressure avg10: " + strings.Join(said, ", ") + ")"
}

// someAvg10 is the avg10 of a pressure file's "some" line.
func someAvg10(file string) (string, bool) {
	for line := range strings.Lines(file) {
		rest, ok := strings.CutPrefix(line, "some ")
		if !ok {
			continue
		}
		for _, field := range strings.Fields(rest) {
			if avg, ok := strings.CutPrefix(field, "avg10="); ok {
				return avg, true
			}
		}
	}
	return "", false
}
