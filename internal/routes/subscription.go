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
	ErrHandoff       = errors.New("subscription reader handoff requested")
	ErrHandoffBusy   = errors.New("reader handoff already in progress")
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
	lastTaken  uint64
	handoff    uint64
	stats      Counters
	created    time.Time
	modified   time.Time
}

type Counters struct {
	Enqueued     uint64 `json:"enqueued"`
	Dequeued     uint64 `json:"dequeued"`
	Flushed      uint64 `json:"flushed"`
	WriteFailed  uint64 `json:"write_failed"`
	Discarded    uint64 `json:"discarded"`
	Streams      uint64 `json:"streams"`
	LastEnqueued uint64 `json:"last_enqueued,omitempty"`
	LastFlushed  uint64 `json:"last_flushed,omitempty"`
}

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
	CreatedAt  time.Time `json:"created_at"`
	ModifiedAt time.Time `json:"modified_at"`
}

func (s *Subscription) ID() uint64              { return s.id }
func (s *Subscription) State() State            { return s.state }
func (s *Subscription) Reader() uint64          { return s.reader }
func (s *Subscription) LastTaken() uint64       { return s.lastTaken }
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

// BeginHandoff marks successor as the waiting replacement while the incumbent
// reader stays attached. A second pending handoff conflicts with the first.
func (s *Subscription) BeginHandoff(successor uint64) error {
	if s.state == Retired {
		return ErrRetired
	}
	if s.handoff != 0 {
		return ErrHandoffBusy
	}
	if s.reader == 0 {
		return ErrOccupied
	}
	s.handoff = successor
	return nil
}

// Handoff returns the waiting successor, or zero when no handoff is pending.
func (s *Subscription) Handoff() uint64 { return s.handoff }

// TransferOwnership hands the subscription to the waiting successor. It only
// takes effect when the closing stream is the incumbent and the pending
// successor matches, so an incumbent death and a cancelled handoff cannot
// hand the queue to the wrong reader.
func (s *Subscription) TransferOwnership(incumbent, successor uint64) bool {
	if s.reader != incumbent || s.handoff != successor || successor == 0 {
		return false
	}
	s.reader = successor
	s.handoff = 0
	s.stats.Streams++
	return true
}

// CancelHandoff drops a waiting successor that timed out or disconnected.
// The incumbent reader keeps the subscription untouched.
func (s *Subscription) CancelHandoff(successor uint64) {
	if s.handoff == successor {
		s.handoff = 0
	}
}

func (s *Subscription) Detach(reader uint64) {
	if s.reader == reader && s.handoff == 0 {
		s.reader = 0
	}
}

func (s *Subscription) Enqueue(event Event, cost int) {
	s.queue.push(Frame{Generation: s.generation, Event: event}, cost)
	s.stats.Enqueued++
	s.stats.LastEnqueued = event.Sequence
}

func (s *Subscription) Take(reader uint64) (Frame, bool, error) {
	if s.reader != reader {
		return Frame{}, false, ErrOwner
	}
	if s.state == Retired {
		return Frame{}, false, ErrRetired
	}
	if s.handoff != 0 {
		return Frame{}, false, ErrHandoff
	}
	if s.state == Paused {
		return Frame{}, false, nil
	}
	frame, ok := s.queue.pop()
	if ok {
		s.stats.Dequeued++
		s.lastTaken = frame.Event.Sequence
	}
	return frame, ok, nil
}

func (s *Subscription) Written(reader, seq uint64, completed bool) {
	if s.reader != reader {
		return
	}
	if completed {
		s.stats.Flushed++
		s.stats.LastFlushed = seq
	} else {
		s.stats.WriteFailed++
	}
}

func (s *Subscription) retire(now time.Time) {
	s.state = Retired
	s.modified = now
	s.stats.Discarded += uint64(s.queue.clear())
	close(s.closed)
}
