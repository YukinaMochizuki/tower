package zfsstore

import (
	"testing"

	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
)

func TestParseStatus(t *testing.T) {
	const degraded = `  pool: tank
 state: DEGRADED
status: One or more devices has experienced an unrecoverable error.
  scan: scrub repaired 128K in 00:42:10 with 0 errors on Sun Dec 13 01:06:11 2026
config:

	NAME                              STATE     READ WRITE CKSUM
	tank                              DEGRADED     0     0     4
	  mirror-0                        DEGRADED     0     0     4
	    nvme-Samsung_990_1            ONLINE       0     0     3
	    nvme-Samsung_990_2            FAULTED      2     1     0  too many errors
	cache
	  nvme-Optane                     ONLINE       0     0     0

errors: No known data errors
`
	const fresh = `  pool: tank
 state: ONLINE
config:

	NAME        STATE     READ WRITE CKSUM
	tank        ONLINE       0     0     0
	  sda       ONLINE       0     0     0

errors: No known data errors
`
	for name, tt := range map[string]struct {
		out  string
		want driver.PoolCheck
	}{
		"a mirror with errors": {degraded, driver.PoolCheck{Errors: 6, Scan: "scrub repaired 128K in 00:42:10 with 0 errors on Sun Dec 13 01:06:11 2026"}},
		"never scrubbed":       {fresh, driver.PoolCheck{}},
	} {
		if got := parseStatus(tt.out); got != tt.want {
			t.Errorf("%s: %+v, want %+v", name, got, tt.want)
		}
	}
}
