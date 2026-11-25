package observe

import "time"

type Window struct {
	From                uint64          `json:"from"`
	To                  uint64          `json:"to"`
	PID                 int             `json:"pid"`
	StartTicks          uint64          `json:"start_ticks"`
	ElapsedNS           int64           `json:"elapsed_ns"`
	TicksPerSecond      uint64          `json:"ticks_per_second"`
	UserTicks           uint64          `json:"user_ticks"`
	SystemTicks         uint64          `json:"system_ticks"`
	CPUOneCorePercent   float64         `json:"cpu_one_core_percent"`
	MinorFaults         uint64          `json:"minor_faults"`
	MajorFaults         uint64          `json:"major_faults"`
	StableTasks         int             `json:"stable_tasks"`
	AppearedTasks       int             `json:"appeared_tasks"`
	MissingTasks        int             `json:"missing_tasks"`
	UnmeasuredSwitches  int             `json:"unmeasured_switches"`
	UnmeasuredSchedule  int             `json:"unmeasured_schedule"`
	TaskSwitches        Switches        `json:"task_switches"`
	TaskSchedule        Schedule        `json:"task_schedule"`
	TaskCoveragePartial bool            `json:"task_coverage_partial"`
	TaskDeltas          []TaskDelta     `json:"task_deltas"`
	Activity            *ActivityWindow `json:"activity,omitempty"`
}

type TaskDelta struct {
	ID         int       `json:"id"`
	StartTicks uint64    `json:"start_ticks"`
	State      string    `json:"state"`
	CPUTicks   uint64    `json:"cpu_ticks"`
	Switches   *Switches `json:"switches,omitempty"`
	Schedule   *Schedule `json:"schedule,omitempty"`
}

type identity struct {
	id    int
	start uint64
}

func Compare(from, to Sample) (Window, error) {
	old, current := from.Process, to.Process
	elapsed := to.CapturedAt.Sub(from.CapturedAt)
	if elapsed <= 0 || to.StartedAt.Before(from.CapturedAt) ||
		old.ID != current.ID || old.StartTicks != current.StartTicks ||
		to.TicksPerSecond == 0 || from.TicksPerSecond != to.TicksPerSecond ||
		current.UserTicks < old.UserTicks || current.SystemTicks < old.SystemTicks ||
		current.MinorFaults < old.MinorFaults || current.MajorFaults < old.MajorFaults {
		return Window{}, ErrIncomparable
	}
	window := Window{
		From:           from.ID,
		To:             to.ID,
		PID:            current.ID,
		StartTicks:     current.StartTicks,
		ElapsedNS:      elapsed.Nanoseconds(),
		TicksPerSecond: to.TicksPerSecond,
		UserTicks:      current.UserTicks - old.UserTicks,
		SystemTicks:    current.SystemTicks - old.SystemTicks,
		MinorFaults:    current.MinorFaults - old.MinorFaults,
		MajorFaults:    current.MajorFaults - old.MajorFaults,
		TaskDeltas:     make([]TaskDelta, 0),
	}
	window.CPUOneCorePercent = cpuPercent(window.UserTicks, window.SystemTicks, window.TicksPerSecond, elapsed)
	window.Activity = compareActivity(from.Activity, to.Activity)
	oldTasks := make(map[identity]Task, len(from.Tasks))
	for _, task := range from.Tasks {
		oldTasks[identity{task.ID, task.StartTicks}] = task
	}
	for _, task := range to.Tasks {
		id := identity{task.ID, task.StartTicks}
		earlier, ok := oldTasks[id]
		if !ok {
			window.AppearedTasks++
			continue
		}
		delete(oldTasks, id)
		window.StableTasks++
		window.addTask(earlier, task)
	}
	window.MissingTasks = len(oldTasks)
	window.TaskCoveragePartial = window.AppearedTasks != 0 || window.MissingTasks != 0 ||
		window.UnmeasuredSwitches != 0 || window.UnmeasuredSchedule != 0 ||
		len(from.Tasks) != from.TaskListed || len(to.Tasks) != to.TaskListed
	return window, nil
}

func (w *Window) addTask(from, to Task) {
	row := TaskDelta{
		ID:         to.ID,
		StartTicks: to.StartTicks,
		State:      to.State,
		CPUTicks:   difference(from.UserTicks, to.UserTicks) + difference(from.SystemTicks, to.SystemTicks),
		Switches:   switchDelta(from.Switches, to.Switches),
		Schedule:   scheduleDelta(from.Schedule, to.Schedule),
	}
	if row.Switches == nil {
		w.UnmeasuredSwitches++
	} else {
		w.TaskSwitches.Voluntary += row.Switches.Voluntary
		w.TaskSwitches.Involuntary += row.Switches.Involuntary
	}
	if row.Schedule == nil {
		w.UnmeasuredSchedule++
	} else {
		w.TaskSchedule.RunNS += row.Schedule.RunNS
		w.TaskSchedule.WaitNS += row.Schedule.WaitNS
		w.TaskSchedule.Slices += row.Schedule.Slices
	}
	w.TaskDeltas = append(w.TaskDeltas, row)
}

func cpuPercent(user, system, hz uint64, elapsed time.Duration) float64 {
	return (float64(user) + float64(system)) * 100 / (float64(hz) * elapsed.Seconds())
}

func difference(from, to uint64) uint64 {
	if to < from {
		return 0
	}
	return to - from
}

func switchDelta(from, to *Switches) *Switches {
	if from == nil || to == nil || to.Voluntary < from.Voluntary || to.Involuntary < from.Involuntary {
		return nil
	}
	return &Switches{
		Voluntary:   to.Voluntary - from.Voluntary,
		Involuntary: to.Involuntary - from.Involuntary,
	}
}

func scheduleDelta(from, to *Schedule) *Schedule {
	if from == nil || to == nil || to.RunNS < from.RunNS || to.WaitNS < from.WaitNS || to.Slices < from.Slices {
		return nil
	}
	return &Schedule{
		RunNS:  to.RunNS - from.RunNS,
		WaitNS: to.WaitNS - from.WaitNS,
		Slices: to.Slices - from.Slices,
	}
}
