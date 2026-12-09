package observe

import (
	"errors"
	"fmt"
)

const MaxSeriesWindows = 64

var ErrSeriesSize = errors.New("too many windows requested")

type Series struct {
	Total                  WindowSummary   `json:"total"`
	Intervals              []WindowSummary `json:"intervals"`
	PeakCPUOneCorePercent  float64         `json:"peak_cpu_one_core_percent"`
	IdleWindows            int             `json:"idle_windows"`
	UnknownActivityWindows int             `json:"unknown_activity_windows"`
	PartialTaskWindows     int             `json:"partial_task_windows"`
}

type WindowSummary struct {
	From                uint64          `json:"from"`
	To                  uint64          `json:"to"`
	ElapsedNS           int64           `json:"elapsed_ns"`
	CPUOneCorePercent   float64         `json:"cpu_one_core_percent"`
	CPUTicks            uint64          `json:"cpu_ticks"`
	TaskCoveragePartial bool            `json:"task_coverage_partial"`
	TaskSwitches        Switches        `json:"task_switches"`
	Activity            *ActivityWindow `json:"activity,omitempty"`
}

func (h *History) Series(from, to, step uint64) (Series, error) {
	if from == 0 || to <= from || step == 0 {
		return Series{}, ErrIncomparable
	}
	count := 1 + (to-from-1)/step
	if count > MaxSeriesWindows {
		return Series{}, fmt.Errorf("%w: maximum is %d", ErrSeriesSize, MaxSeriesWindows)
	}
	h.mu.Lock()
	a, err := h.get(from)
	if err != nil {
		h.mu.Unlock()
		return Series{}, err
	}
	b, err := h.get(to)
	if err != nil {
		h.mu.Unlock()
		return Series{}, err
	}
	points := make([]Sample, 0, count+1)
	points = append(points, a)
	for id := from; step < to-id; {
		id += step
		sample, err := h.get(id)
		if err != nil {
			h.mu.Unlock()
			return Series{}, err
		}
		points = append(points, sample)
	}
	points = append(points, b)
	h.mu.Unlock()
	return summarize(points)
}

func summarize(points []Sample) (Series, error) {
	total, err := Compare(points[0], points[len(points)-1])
	if err != nil {
		return Series{}, err
	}
	result := Series{
		Total:     summary(total),
		Intervals: make([]WindowSummary, 0, len(points)-1),
	}
	for i := 1; i < len(points); i++ {
		window, err := Compare(points[i-1], points[i])
		if err != nil {
			return Series{}, err
		}
		result.Intervals = append(result.Intervals, summary(window))
		result.PeakCPUOneCorePercent = max(result.PeakCPUOneCorePercent, window.CPUOneCorePercent)
		if window.TaskCoveragePartial {
			result.PartialTaskWindows++
		}
		switch {
		case window.Activity == nil:
			result.UnknownActivityWindows++
		case window.Activity.Accepted.Max == 0 &&
			window.Activity.Flushed.Max == 0 &&
			window.Activity.WriteFailed.Max == 0 &&
			window.Activity.Unconfirmed.Max == 0 &&
			window.Activity.Discarded.Max == 0:
			result.IdleWindows++
		}
	}
	return result, nil
}

func summary(w Window) WindowSummary {
	return WindowSummary{
		From:                w.From,
		To:                  w.To,
		ElapsedNS:           w.ElapsedNS,
		CPUOneCorePercent:   w.CPUOneCorePercent,
		CPUTicks:            w.UserTicks + w.SystemTicks,
		TaskCoveragePartial: w.TaskCoveragePartial,
		TaskSwitches:        w.TaskSwitches,
		Activity:            w.Activity,
	}
}
