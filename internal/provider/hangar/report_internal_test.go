package hangar

import (
	"testing"

	hangartenancy "github.com/YukinaMochizuki/hangar/gen/go/hangar/tenancy/v1alpha1"
)

// TestQuotaCPUFree: the vCPUs a project has left are its limit less what
// its running machines count, in thousandths, never below zero, and not
// known without a limit.
func TestQuotaCPUFree(t *testing.T) {
	limit := func(s string) *string { return &s }
	for _, tc := range []struct {
		limit *string
		used  string
		want  string
	}{
		{limit("16"), "10", "6000m"},
		{limit("16"), "", "16000m"},
		{limit("8"), "9500m", "0m"},
		{limit("2500m"), "1", "1500m"},
		{nil, "4", ""},
	} {
		p := &hangartenancy.Project{Status: &hangartenancy.ProjectStatus{
			Limits: &hangartenancy.Limits{Cpu: tc.limit}, Usage: &hangartenancy.Usage{Cpu: tc.used},
		}}
		c, _ := quota(p, nil)
		if c.GetCpuFree() != tc.want {
			t.Errorf("limit %v, used %q: cpu_free %q, want %q", tc.limit, tc.used, c.GetCpuFree(), tc.want)
		}
	}
}

// TestQuotaMemoryCeiling: a project whose tenant's machines share its
// memory as a pool has a memory ceiling, memory_limit_percent of its
// memory limit, counting machines' memory in full; with no pool it has
// none.
func TestQuotaMemoryCeiling(t *testing.T) {
	str := func(s string) *string { return &s }
	pct := func(p int32) *int32 { return &p }
	for _, tc := range []struct {
		percent           *int32
		limit             *string
		ceilingUsed       string
		total, free, used string
	}{
		{pct(200), str("16Gi"), "20Gi", "32768Mi", "12288Mi", "10Gi"},
		{pct(200), str("16Gi"), "", "32768Mi", "32768Mi", ""},
		{pct(150), str("16Gi"), "30Gi", "24576Mi", "0Mi", "8Gi"},
		{pct(100), str("16Gi"), "10Gi", "", "", "10Gi"},
		{nil, str("16Gi"), "10Gi", "", "", "10Gi"},
		{pct(200), nil, "10Gi", "", "", "10Gi"},
	} {
		p := &hangartenancy.Project{Status: &hangartenancy.ProjectStatus{
			Limits: &hangartenancy.Limits{Memory: tc.limit, MemoryLimitPercent: tc.percent},
			Usage:  &hangartenancy.Usage{Memory: tc.used, MemoryCeiling: tc.ceilingUsed},
		}}
		c, _ := quota(p, nil)
		if c.GetMemoryCeilingTotal() != tc.total || c.GetMemoryCeilingFree() != tc.free {
			t.Errorf("%v%% of %q, %q in full: ceiling %q, %q left; want %q, %q",
				p.GetStatus().GetLimits().GetMemoryLimitPercent(), p.GetStatus().GetLimits().GetMemory(), tc.ceilingUsed,
				c.GetMemoryCeilingTotal(), c.GetMemoryCeilingFree(), tc.total, tc.free)
		}
	}
}
