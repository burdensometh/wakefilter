package observe

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

func parseStat(raw string, pageSize int64) (Proc, error) {
	open := strings.Index(raw, " (")
	close := strings.LastIndex(raw, ") ")
	if open <= 0 || close <= open {
		return Proc{}, errors.New("invalid process stat process name")
	}
	id, err := strconv.Atoi(raw[:open])
	if err != nil || id <= 0 {
		return Proc{}, errors.New("invalid process stat identity")
	}
	fields := strings.Fields(raw[close+2:])
	if len(fields) < 37 || len(fields[0]) != 1 {
		return Proc{}, errors.New("truncated process stat")
	}
	result := Proc{ID: id, State: fields[0]}
	for _, target := range []struct {
		index  int
		name   string
		output *uint64
	}{
		{7, "minflt", &result.MinorFaults},
		{9, "majflt", &result.MajorFaults},
		{11, "utime", &result.UserTicks},
		{12, "stime", &result.SystemTicks},
		{19, "starttime", &result.StartTicks},
		{20, "vsize", &result.VirtualBytes},
	} {
		value, err := strconv.ParseUint(fields[target.index], 10, 64)
		if err != nil {
			return Proc{}, fmt.Errorf("invalid %s in stat: %w", target.name, err)
		}
		*target.output = value
	}
	count, err := strconv.Atoi(fields[17])
	if err != nil || count < 1 {
		return Proc{}, errors.New("invalid thread count in stat")
	}
	pages, err := strconv.ParseInt(fields[21], 10, 64)
	if err != nil || pages < 0 || pageSize <= 0 || pages > math.MaxInt64/pageSize {
		return Proc{}, errors.New("invalid resident size in stat")
	}
	cpu, err := strconv.Atoi(fields[36])
	if err != nil || cpu < 0 {
		return Proc{}, errors.New("invalid last CPU in stat")
	}
	result.Threads = count
	result.ResidentBytes = pages * pageSize
	result.LastCPU = cpu
	return result, nil
}

func countCPUList(raw string) (int, error) {
	total := 0
	previous := -1
	for _, item := range strings.Split(raw, ",") {
		firstText, lastText, pair := strings.Cut(item, "-")
		first, err := strconv.Atoi(firstText)
		if err != nil || first < 0 || first <= previous || first > 1<<20 {
			return 0, errors.New("invalid range in CPU list")
		}
		last := first
		if pair {
			last, err = strconv.Atoi(lastText)
			if err != nil || last < first || last > 1<<20 {
				return 0, errors.New("invalid end of CPU range")
			}
		}
		total += last - first + 1
		previous = last
	}
	return total, nil
}
