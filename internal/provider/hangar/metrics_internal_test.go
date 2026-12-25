package hangar

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	hangarcompute "github.com/YukinaMochizuki/hangar/gen/go/hangar/compute/v1alpha1"
)

// TestMinutes: a minute is sent once, with every instance measured in it,
// and not before every node has had time to finish it.
func TestMinutes(t *testing.T) {
	base := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	at := func(m int) time.Time { return base.Add(time.Duration(m) * time.Minute) }
	use := func(name string, starts ...int) usage {
		u := usage{"web", name, &hangarcompute.UsageResponse{Vcpus: 4, MemoryLimitBytes: 8, MemoryKind: hangarcompute.MachineMemoryKind_MACHINE_MEMORY_KIND_HOST_HELD}}
		for _, m := range starts {
			u.Points = append(u.Points, &hangarcompute.MachineUsagePoint{Time: timestamppb.New(at(m)), Cpu: 0.5})
		}
		return u
	}
	used := []usage{use("a", 0, 1, 2), use("b", 1)}
	got, through := minutes(used, nil, at(2))
	if len(got) != 2 || !got[0].GetTime().AsTime().Equal(at(1)) || len(got[0].GetInstances()) != 1 || len(got[1].GetInstances()) != 2 {
		t.Fatalf("the minutes ended by %v: %v; want the first with a, the second with both", at(2), got)
	}
	if in := got[0].GetInstances()[0]; in.GetCpu() != 2 || in.GetCpus() != 4 || in.MemoryBytes != nil {
		t.Errorf("a's sample %v; want 2 of 4 CPUs, its memory unknown", in)
	}
	if next, _ := minutes(used, through, at(3)); len(next) != 1 || !next[0].GetTime().AsTime().Equal(at(3)) {
		t.Errorf("the minutes after %v: %v; want the third alone", at(2), next)
	}

	// b was not read when a's first two minutes were sent.
	_, through = minutes([]usage{use("a", 0, 1), use("b")}, nil, at(2))
	late, _ := minutes([]usage{use("a", 0, 1), use("b", 0, 1)}, through, at(2))
	if len(late) != 2 || len(late[0].GetInstances()) != 1 || late[0].GetInstances()[0].GetName() != "b" {
		t.Errorf("once b answers: %v; want its two minutes, without a", late)
	}
}
