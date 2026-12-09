package routes

import (
	"errors"
	"math"
	"time"
)

var (
	ErrName          = errors.New("invalid subscription name")
	ErrUnknown       = errors.New("subscription does not exist")
	ErrLimit         = errors.New("subscription limit reached")
	ErrOccupied      = errors.New("subscription already has a reader")
	ErrOwner         = errors.New("stream no longer owns subscription")
	ErrRetired       = errors.New("subscription has retired")
	ErrGeneration    = errors.New("subscription generation changed")
	ErrSequenceSpace = errors.New("subscription identity space exhausted")
)

type State string

const (
	Active  State = "active"
	Paused  State = "paused"
	Retired State = "retired"
)

type Subscription struct {
	id         uint64
	generation uint64
	filter     Filter
	name       string
	state      State
	closed     chan struct{}
	queue      queue
	reader     uint64
	inflight   uint64
	cleared    int
	stats      Counters
	created    time.Time
	modified   time.Time
}

// Counters separates every exit a queued copy can take. A copy is enqueued
// once and then leaves through exactly one of flushed (confirmed written),
// unconfirmed (attempted but the write outcome is unknown), write_failed
// (refused before any bytes were attempted) or discarded (dropped from the
// queue without an attempt); the rest are still queued or, between Take and
// Written, inflight. For a retired subscription
// Enqueued == Flushed + Unconfirmed + WriteFailed + Discarded + Inflight.
type Counters struct {
	Enqueued     uint64 `json:"enqueued"`
	Dequeued     uint64 `json:"dequeued"`
	Flushed      uint64 `json:"flushed"`
	Unconfirmed  uint64 `json:"unconfirmed"`
	WriteFailed  uint64 `json:"write_failed"`
	Discarded    uint64 `json:"discarded"`
	Inflight     uint64 `json:"inflight"`
	Streams      uint64 `json:"streams"`
	LastEnqueued uint64 `json:"last_enqueued,omitempty"`
	LastFlushed  uint64 `json:"last_flushed,omitempty"`
}

// Outcome is the observed result of attempting to write one frame.
type Outcome uint8

const (
	// WriteFlushed means the encoder and socket flush both completed.
	WriteFlushed Outcome = iota
	// WriteUnconfirmed means bytes may have reached the client but the write
	// did not report success; the client-side outcome is unknown.
	WriteUnconfirmed
	// WriteRefused means the write was rejected before any bytes were
	// attempted, for example because a deadline could not be set.
	WriteRefused
)

type View struct {
	ID         uint64    `json:"id"`
	Name       string    `json:"name,omitempty"`
	Generation uint64    `json:"generation"`
	Selector   Selector  `json:"selector"`
	State      State     `json:"state"`
	Reader     uint64    `json:"reader,omitempty"`
	Queue      QueueView `json:"queue"`
	Spans      []Span    `json:"spans,omitempty"`
	Counters   Counters  `json:"counters"`
	// Settled is false while any accepted copy has been attempted but has no
	// recorded write outcome yet. Operators read it with Counters.Inflight.
	Settled    bool      `json:"settled"`
	CreatedAt  time.Time `json:"created_at"`
	ModifiedAt time.Time `json:"modified_at"`
}

func (s *Subscription) ID() uint64              { return s.id }
func (s *Subscription) State() State            { return s.state }
func (s *Subscription) Closed() <-chan struct{} { return s.closed }
func (s *Subscription) Pending() int            { return s.queue.length }

func (s *Subscription) View(includeSpans bool) View {
	view := View{
		ID:         s.id,
		Name:       s.name,
		Generation: s.generation,
		State:      s.state,
		Selector:   s.filter.View(),
		Reader:     s.reader,
		Queue:      s.queue.view(),
		Counters:   s.stats,
		Settled:    s.stats.Inflight == 0,
		CreatedAt:  s.created,
		ModifiedAt: s.modified,
	}
	if includeSpans {
		view.Spans = s.queue.spans()
	}
	return view
}

func (s *Subscription) Replace(expected uint64, next Filter, now time.Time) error {
	if expected != 0 && expected != s.generation {
		return ErrGeneration
	}
	if s.generation == math.MaxUint64 {
		return ErrSequenceSpace
	}
	s.generation++
	s.filter = next
	s.modified = now
	return nil
}

func (s *Subscription) ChangeState(state State, now time.Time) (State, error) {
	old := s.state
	if old == Retired {
		return old, ErrRetired
	}
	if state != Active && state != Paused {
		return old, errors.New("state must be active or paused")
	}
	if old != state {
		s.state = state
		s.modified = now
	}
	return old, nil
}

func (s *Subscription) Attach(reader uint64) error {
	if s.state == Retired {
		return ErrRetired
	}
	if s.reader != 0 {
		return ErrOccupied
	}
	s.reader = reader
	s.stats.Streams++
	return nil
}

// Detach ends stream ownership. An attempted but unreported frame settles as
// unconfirmed because the handler may have written bytes before it exited;
// the client cannot distinguish delivery from loss. A later report is ignored
// because this reader no longer owns the frame, so the copy stays booked once.
func (s *Subscription) Detach(reader uint64) (unsettled uint64) {
	if s.reader != reader {
		return 0
	}
	s.reader = 0
	return s.settleUnreported()
}

func (s *Subscription) settleUnreported() uint64 {
	if s.inflight == 0 {
		return 0
	}
	s.inflight = 0
	s.stats.Inflight--
	s.stats.Unconfirmed++
	return 1
}

func (s *Subscription) Enqueue(event Event, cost int) bool {
	if s.state == Retired {
		// Retirement has already closed the stream, so a copy admitted now has
		// no reader that could ever receive it. Account for it at the same
		// moment it is dropped instead of leaving an unowned frame behind.
		s.stats.Enqueued++
		s.stats.LastEnqueued = event.Sequence
		s.stats.Discarded++
		return false
	}
	s.queue.push(Frame{Generation: s.generation, Event: event}, cost)
	s.stats.Enqueued++
	s.stats.LastEnqueued = event.Sequence
	return true
}

func (s *Subscription) Take(reader uint64) (Frame, bool, error) {
	if s.reader != reader {
		return Frame{}, false, ErrOwner
	}
	if s.state == Retired {
		return Frame{}, false, ErrRetired
	}
	if s.state == Paused {
		return Frame{}, false, nil
	}
	frame, ok := s.queue.pop()
	if ok {
		// The frame now has an uncertain client outcome until the stream
		// reports whether the write completed. Track its sequence as inbound
		// so retirement between the pop and the report cannot lose it and a
		// repeated report cannot settle it twice.
		s.stats.Dequeued++
		s.stats.Inflight++
		s.inflight = frame.Event.Sequence
	}
	return frame, ok, nil
}

// Written settles the outcome of a frame returned by Take. Settlement is
// visible even after retirement because it only touches counters; retirement
// must not have already counted the same frame as discarded. A stale or
// repeated report for a frame this reader no longer owns is ignored so each
// copy is booked exactly once.
func (s *Subscription) Written(reader, seq uint64, outcome Outcome) bool {
	if s.reader != reader || s.inflight == 0 || seq != s.inflight {
		return false
	}
	s.inflight = 0
	s.stats.Inflight--
	switch outcome {
	case WriteFlushed:
		s.stats.Flushed++
		s.stats.LastFlushed = seq
	case WriteUnconfirmed:
		s.stats.Unconfirmed++
	case WriteRefused:
		s.stats.WriteFailed++
	}
	return true
}

func (s *Subscription) retire(now time.Time) {
	s.state = Retired
	s.modified = now
	cleared := s.queue.clear()
	s.stats.Discarded += uint64(cleared)
	s.cleared = cleared
	// Frames already handed to the stream are not cancelled: their outcome is
	// reported later and stays visible through the inflight counter.
	close(s.closed)
}

// RetiredBacklog is the number of queued copies retirement discarded. It is a
// one-time amount so the aggregate count is not inflated by copies that had
// already been discarded before retirement.
func (s *Subscription) RetiredBacklog() int { return s.cleared }
