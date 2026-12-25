package zfsstore

import (
	"context"
	"strings"

	"github.com/YukinaMochizuki/tower/internal/hostd/driver"
)

func (s *Store) PoolCheck(ctx context.Context) (driver.PoolCheck, error) {
	pool, _, _ := strings.Cut(s.cfg.Dataset, "/")
	out, err := run(ctx, "zpool", "status", "-p", pool)
	if err != nil {
		return driver.PoolCheck{}, err
	}
	return parseStatus(string(out)), nil
}

// parseStatus reads zpool status -p. Only the devices' own rows are
// counted: the vdev and the pool above them count an error again.
func parseStatus(out string) driver.PoolCheck {
	var c driver.PoolCheck
	type row struct {
		depth  int
		errors uint64
	}
	var rows []row
	inConfig := false
	for line := range strings.Lines(out) {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "scan: "); ok {
			c.Scan = v
			continue
		}
		f := strings.Fields(line)
		switch {
		case len(f) >= 5 && f[0] == "NAME" && f[1] == "STATE":
			inConfig = true
			continue
		case strings.HasPrefix(line, "errors:"):
			inConfig = false
		}
		if !inConfig || len(f) < 5 {
			continue
		}
		r := row{depth: len(line) - len(strings.TrimLeft(line, " \t"))}
		for _, v := range f[2:5] {
			n, err := parseUint("errors", v)
			if err != nil {
				continue
			}
			r.errors += n
		}
		rows = append(rows, r)
	}
	for i, r := range rows {
		if i+1 == len(rows) || rows[i+1].depth <= r.depth {
			c.Errors += r.errors
		}
	}
	return c
}
