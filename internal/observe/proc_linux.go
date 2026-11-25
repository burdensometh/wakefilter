// Package observe samples read-only accounting for the running Linux service.
package observe

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
)

type Reader struct {
	root     string
	pid      int
	ticks    uint64
	pageSize int64
	limit    int
}

type Proc struct {
	ID            int    `json:"id"`
	State         string `json:"state"`
	StartTicks    uint64 `json:"start_ticks"`
	UserTicks     uint64 `json:"user_ticks"`
	SystemTicks   uint64 `json:"system_ticks"`
	MinorFaults   uint64 `json:"minor_faults"`
	MajorFaults   uint64 `json:"major_faults"`
	VirtualBytes  uint64 `json:"virtual_bytes"`
	ResidentBytes int64  `json:"resident_bytes"`
	Threads       int    `json:"threads"`
	LastCPU       int    `json:"last_cpu"`
}

type Switches struct {
	Voluntary   uint64 `json:"voluntary"`
	Involuntary uint64 `json:"involuntary"`
}

type Schedule struct {
	RunNS  uint64 `json:"run_ns"`
	WaitNS uint64 `json:"wait_ns"`
	Slices uint64 `json:"slices"`
}

type Task struct {
	Proc
	Switches *Switches `json:"switches,omitempty"`
	Schedule *Schedule `json:"schedule,omitempty"`
}

type Sample struct {
	ID             uint64    `json:"id"`
	StartedAt      time.Time `json:"started_at"`
	CapturedAt     time.Time `json:"captured_at"`
	TicksPerSecond uint64    `json:"ticks_per_second"`
	Process        Proc      `json:"process"`
	Tasks          []Task    `json:"tasks"`
	TaskListed     int       `json:"task_listed"`
	TaskLimit      int       `json:"task_limit"`
	TaskVanished   int       `json:"task_vanished"`
	TaskUnreadable int       `json:"task_unreadable"`
	Activity       *Bracket  `json:"activity,omitempty"`
}

type Capacity struct {
	PID            int    `json:"pid"`
	TicksPerSecond uint64 `json:"ticks_per_second"`
	PageBytes      int64  `json:"page_bytes"`
	GoCPUs         int    `json:"go_cpus"`
	GoMaxProcs     int    `json:"go_max_procs"`
	AllowedCPUs    string `json:"allowed_cpus,omitempty"`
	AllowedCount   int    `json:"allowed_cpu_count,omitempty"`
}

func NewReader(limit int) (*Reader, error) {
	pid := os.Getpid()
	root := filepath.Join("/proc", strconv.Itoa(pid))
	raw, err := os.ReadFile(filepath.Join(root, "auxv"))
	if err != nil {
		return nil, fmt.Errorf("read process clock frequency: %w", err)
	}
	ticks, err := clockTicks(raw, strconv.IntSize/8, binary.NativeEndian)
	if err != nil {
		return nil, err
	}
	return &Reader{
		root:     root,
		pid:      pid,
		ticks:    ticks,
		pageSize: int64(os.Getpagesize()),
		limit:    limit,
	}, nil
}

func (r *Reader) Capacity() (Capacity, error) {
	state, err := readStatus(filepath.Join(r.root, "status"))
	if err != nil {
		return Capacity{}, err
	}
	count := 0
	allowed := state["Cpus_allowed_list"]
	if allowed != "" {
		count, err = countCPUList(allowed)
		if err != nil {
			return Capacity{}, err
		}
	}
	return Capacity{
		PID:            r.pid,
		TicksPerSecond: r.ticks,
		PageBytes:      r.pageSize,
		GoCPUs:         runtime.NumCPU(),
		GoMaxProcs:     runtime.GOMAXPROCS(0),
		AllowedCPUs:    allowed,
		AllowedCount:   count,
	}, nil
}

func (r *Reader) Capture() (Sample, error) {
	begin := time.Now()
	initial, err := readStat(filepath.Join(r.root, "stat"), r.pageSize)
	if err != nil {
		return Sample{}, fmt.Errorf("read process stat: %w", err)
	}
	taskRoot := filepath.Join(r.root, "task")
	dirs, err := os.ReadDir(taskRoot)
	if err != nil {
		return Sample{}, fmt.Errorf("list process tasks: %w", err)
	}
	tids := make([]int, 0, len(dirs))
	for _, dir := range dirs {
		n, err := strconv.Atoi(dir.Name())
		if err == nil && n > 0 {
			tids = append(tids, n)
		}
	}
	sort.Ints(tids)
	limit := min(len(tids), r.limit)
	result := Sample{
		StartedAt:      begin,
		Tasks:          make([]Task, 0, limit),
		TaskListed:     len(tids),
		TaskLimit:      r.limit,
		TicksPerSecond: r.ticks,
	}
	for _, id := range tids[:limit] {
		task, err := r.readTask(filepath.Join(taskRoot, strconv.Itoa(id)))
		switch {
		case errors.Is(err, os.ErrNotExist):
			result.TaskVanished++
		case err != nil || task.ID != id:
			result.TaskUnreadable++
		default:
			result.Tasks = append(result.Tasks, task)
		}
	}
	final, err := readStat(filepath.Join(r.root, "stat"), r.pageSize)
	if err != nil {
		return Sample{}, fmt.Errorf("read final process stat: %w", err)
	}
	if final.ID != r.pid || final.StartTicks != initial.StartTicks {
		return Sample{}, errors.New("process identity changed during sampling")
	}
	result.Process = final
	result.CapturedAt = time.Now()
	return result, nil
}

func (r *Reader) readTask(path string) (Task, error) {
	stat, err := readStat(filepath.Join(path, "stat"), r.pageSize)
	if err != nil {
		return Task{}, err
	}
	task := Task{Proc: stat}
	status, err := readStatus(filepath.Join(path, "status"))
	if err == nil {
		task.Switches, _ = parseSwitches(status)
	} else if errors.Is(err, os.ErrNotExist) {
		return Task{}, err
	}
	data, err := os.ReadFile(filepath.Join(path, "schedstat"))
	if err == nil {
		task.Schedule, _ = parseSchedule(string(data))
	}
	return task, nil
}

func readStat(path string, pageSize int64) (Proc, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Proc{}, err
	}
	return parseStat(string(raw), pageSize)
}

func readStatus(path string) (map[string]string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	result := make(map[string]string)
	for _, line := range bytes.Split(raw, []byte{'\n'}) {
		name, value, exists := bytes.Cut(line, []byte{':'})
		if exists {
			result[string(name)] = string(bytes.TrimSpace(value))
		}
	}
	return result, nil
}

func clockTicks(raw []byte, width int, order binary.ByteOrder) (uint64, error) {
	const atClockTicks = 17
	var readWord func([]byte) uint64
	switch width {
	case 4:
		readWord = func(input []byte) uint64 { return uint64(order.Uint32(input)) }
	case 8:
		readWord = order.Uint64
	default:
		return 0, errors.New("unsupported process word size")
	}
	for offset := 0; offset+2*width <= len(raw); offset += 2 * width {
		key := readWord(raw[offset:])
		if key == 0 {
			break
		}
		if key == atClockTicks {
			value := readWord(raw[offset+width:])
			if value == 0 || value > 1000000 {
				return 0, errors.New("invalid process clock frequency")
			}
			return value, nil
		}
	}
	return 0, errors.New("AT_CLKTCK absent from process auxiliary vector")
}

func parseSwitches(status map[string]string) (*Switches, error) {
	voluntary, err := strconv.ParseUint(status["voluntary_ctxt_switches"], 10, 64)
	if err != nil {
		return nil, err
	}
	involuntary, err := strconv.ParseUint(status["nonvoluntary_ctxt_switches"], 10, 64)
	if err != nil {
		return nil, err
	}
	return &Switches{Voluntary: voluntary, Involuntary: involuntary}, nil
}

func parseSchedule(raw string) (*Schedule, error) {
	fields := strings.Fields(raw)
	if len(fields) != 3 {
		return nil, errors.New("expected three schedstat fields")
	}
	var values [3]uint64
	for i, field := range fields {
		value, err := strconv.ParseUint(field, 10, 64)
		if err != nil {
			return nil, err
		}
		values[i] = value
	}
	return &Schedule{RunNS: values[0], WaitNS: values[1], Slices: values[2]}, nil
}
