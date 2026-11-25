package observe

import (
	"encoding/binary"
	"reflect"
	"testing"
	"time"
)

func TestClockAndCPUList(t *testing.T) {
	data := make([]byte, 32)
	binary.LittleEndian.PutUint64(data, 17)
	binary.LittleEndian.PutUint64(data[8:], 100)
	ticks, err := clockTicks(data, 8, binary.LittleEndian)
	if err != nil || ticks != 100 {
		t.Fatalf("clock ticks: %d %v", ticks, err)
	}
	cpus, err := countCPUList("0-3,8,10-12")
	if err != nil || cpus != 8 {
		t.Fatalf("CPU list: %d %v", cpus, err)
	}
	if _, err := countCPUList("0-4,4"); err == nil {
		t.Fatal("accepted overlapping ranges")
	}
}

func TestWindowIDsAndCounterBrackets(t *testing.T) {
	epoch := time.Unix(2000, 0)
	first := Sample{
		ID: 1, StartedAt: epoch, CapturedAt: epoch.Add(time.Millisecond),
		Process:        Proc{ID: 10, StartTicks: 50, UserTicks: 40},
		TicksPerSecond: 100,
		Tasks:          []Task{{Proc: Proc{ID: 11, StartTicks: 500}}},
		TaskListed:     1,
		Activity: &Bracket{
			Before: Activity{At: epoch, Accepted: 5},
			After:  Activity{At: epoch.Add(2 * time.Millisecond), Accepted: 6},
		},
	}
	last := Sample{
		ID: 2, StartedAt: epoch.Add(time.Second), CapturedAt: epoch.Add(time.Second + time.Millisecond),
		Process:        Proc{ID: 10, StartTicks: 50, UserTicks: 60},
		TicksPerSecond: 100,
		Tasks:          []Task{{Proc: Proc{ID: 11, StartTicks: 550}}},
		TaskListed:     1,
		Activity: &Bracket{
			Before: Activity{At: epoch.Add(time.Second), Accepted: 9},
			After:  Activity{At: epoch.Add(time.Second + 2*time.Millisecond), Accepted: 11},
		},
	}
	got, err := Compare(first, last)
	if err != nil || got.CPUOneCorePercent != 20 || !got.TaskCoveragePartial ||
		got.AppearedTasks != 1 || got.MissingTasks != 1 || got.StableTasks != 0 {
		t.Fatalf("compare: %+v, %v", got, err)
	}
	if got.Activity == nil || !reflect.DeepEqual(got.Activity.Accepted, CountRange{Min: 3, Max: 6}) {
		t.Fatalf("activity: %+v", got.Activity)
	}
}
