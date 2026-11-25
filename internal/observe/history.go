package observe

import (
	"errors"
	"math"
	"sync"
)

var (
	ErrUnknown      = errors.New("sample does not exist")
	ErrExpired      = errors.New("sample is outside retained history")
	ErrIncomparable = errors.New("samples cannot be compared")
)

type History struct {
	mu      sync.Mutex
	reader  *Reader
	measure func() Activity
	samples []Sample
	next    int
	count   int
	last    uint64
}

type SampleIndex struct {
	Oldest  uint64          `json:"oldest"`
	Newest  uint64          `json:"newest"`
	Samples []SampleSummary `json:"samples"`
}

type SampleSummary struct {
	ID         uint64 `json:"id"`
	AtUnixNano int64  `json:"at_unix_nano"`
	DurationNS int64  `json:"duration_ns"`
	Process    Proc   `json:"process"`
	TaskListed int    `json:"task_listed"`
	TaskRead   int    `json:"task_read"`
}

func NewHistory(reader *Reader, limit int, measure func() Activity) *History {
	return &History{reader: reader, measure: measure, samples: make([]Sample, limit)}
}

func (h *History) Capacity() (Capacity, error) { return h.reader.Capacity() }

func (h *History) Capture() (Sample, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.last == math.MaxUint64 {
		return Sample{}, errors.New("sampling identity space exhausted")
	}
	var before Activity
	if h.measure != nil {
		before = h.measure()
	}
	sample, err := h.reader.Capture()
	if err != nil {
		return Sample{}, err
	}
	if h.measure != nil {
		sample.Activity = &Bracket{Before: before, After: h.measure()}
	}
	h.last++
	sample.ID = h.last
	h.samples[h.next] = sample
	h.next = (h.next + 1) % len(h.samples)
	if h.count < len(h.samples) {
		h.count++
	}
	return sample, nil
}

func (h *History) Index() SampleIndex {
	h.mu.Lock()
	defer h.mu.Unlock()
	result := SampleIndex{Newest: h.last, Samples: make([]SampleSummary, 0, h.count)}
	if h.count > 0 {
		result.Oldest = h.last - uint64(h.count) + 1
	}
	for i := range h.count {
		sample := h.at(i)
		result.Samples = append(result.Samples, SampleSummary{
			ID:         sample.ID,
			AtUnixNano: sample.CapturedAt.UnixNano(),
			DurationNS: sample.CapturedAt.Sub(sample.StartedAt).Nanoseconds(),
			Process:    sample.Process,
			TaskListed: sample.TaskListed,
			TaskRead:   len(sample.Tasks),
		})
	}
	return result
}

func (h *History) Get(id uint64) (Sample, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.get(id)
}

func (h *History) Compare(from, to uint64) (Window, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	a, err := h.get(from)
	if err != nil {
		return Window{}, err
	}
	b, err := h.get(to)
	if err != nil {
		return Window{}, err
	}
	return Compare(a, b)
}

func (h *History) get(id uint64) (Sample, error) {
	if id == 0 || id > h.last {
		return Sample{}, ErrUnknown
	}
	distance := h.last - id
	if distance >= uint64(h.count) {
		return Sample{}, ErrExpired
	}
	return h.at(h.count - 1 - int(distance)), nil
}

func (h *History) at(position int) Sample {
	return h.samples[(h.next+len(h.samples)-h.count+position)%len(h.samples)]
}
