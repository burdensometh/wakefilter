package policy

import (
	"errors"
	"math"
	"sync"
	"time"
)

var (
	ErrConflict  = errors.New("policy revision changed")
	ErrExpired   = errors.New("policy revision is no longer retained")
	ErrExhausted = errors.New("policy revision space exhausted")
)

const historyLimit = 32

type Revision struct {
	Number       uint64    `json:"revision"`
	Wait         Wait      `json:"wait"`
	AppliedAt    time.Time `json:"applied_at"`
	Reason       string    `json:"reason,omitempty"`
	RestoredFrom uint64    `json:"restored_from,omitempty"`
	TrialID      uint64    `json:"trial_id,omitempty"`
}

type Change struct {
	Expected   uint64 `json:"expected_revision"`
	Mode       Mode   `json:"mode"`
	IntervalMS int    `json:"interval_ms"`
	Reason     string `json:"reason,omitempty"`
}

type Restore struct {
	Expected uint64 `json:"expected_revision"`
	From     uint64 `json:"from_revision"`
	Reason   string `json:"reason,omitempty"`
}

type History struct {
	Current   uint64     `json:"current_revision"`
	Oldest    uint64     `json:"oldest_revision"`
	Revisions []Revision `json:"revisions"`
}

type Store struct {
	mu      sync.RWMutex
	current Revision
	history [historyLimit]Revision
	first   int
	count   int
}

func NewStore(wait Wait, now time.Time) *Store {
	store := &Store{}
	store.commit(Revision{Number: 1, Wait: wait, AppliedAt: now, Reason: "startup"})
	return store
}

func (s *Store) Current() Revision {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.current
}

func (s *Store) History() History {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := History{
		Current:   s.current.Number,
		Oldest:    s.history[s.first].Number,
		Revisions: make([]Revision, 0, s.count),
	}
	for i := 0; i < s.count; i++ {
		result.Revisions = append(result.Revisions, s.history[(s.first+i)%historyLimit])
	}
	return result
}

func (s *Store) Update(change Change, now time.Time) (Revision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	wait := Wait{Mode: change.Mode, IntervalMS: change.IntervalMS}
	if wait.IntervalMS == 0 {
		wait.IntervalMS = s.current.Wait.IntervalMS
	}
	if err := s.checkChange(change.Expected, change.Reason); err != nil {
		return s.current, err
	}
	if err := wait.Validate(); err != nil {
		return s.current, err
	}
	if wait == s.current.Wait {
		return s.current, nil
	}
	return s.commit(Revision{
		Number:    s.current.Number + 1,
		Wait:      wait,
		AppliedAt: now,
		Reason:    change.Reason,
	}), nil
}

func (s *Store) Restore(request Restore, now time.Time) (Revision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkChange(request.Expected, request.Reason); err != nil {
		return s.current, err
	}
	if request.From == 0 || request.From > s.current.Number {
		return s.current, invalid("from_revision", "must name an existing revision")
	}
	distance := s.current.Number - request.From
	if distance >= uint64(s.count) {
		return s.current, ErrExpired
	}
	index := (s.first + s.count - 1 - int(distance)) % historyLimit
	previous := s.history[index]
	return s.commit(Revision{
		Number:       s.current.Number + 1,
		Wait:         previous.Wait,
		AppliedAt:    now,
		Reason:       request.Reason,
		RestoredFrom: previous.Number,
	}), nil
}

// CommitWait appends a revision carrying an explicit wait strategy. It is used
// by trial confirmation and trial expiry/cancellation restoration, where the
// caller has already performed the lifecycle and fencing checks. TrialID links
// the revision back to its trial record; zero means an ordinary commit.
func (s *Store) CommitWait(wait Wait, now time.Time, reason string, trialID uint64) (Revision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := wait.Validate(); err != nil {
		return s.current, err
	}
	if len(reason) > 256 {
		reason = reason[:256]
	}
	if s.current.Number == math.MaxUint64 {
		return s.current, ErrExhausted
	}
	return s.commit(Revision{
		Number:    s.current.Number + 1,
		Wait:      wait,
		AppliedAt: now,
		Reason:    reason,
		TrialID:   trialID,
	}), nil
}

func (s *Store) checkChange(expected uint64, reason string) error {
	if expected == 0 {
		return invalid("expected_revision", "a nonzero revision is required")
	}
	if len(reason) > 256 {
		return invalid("reason", "cannot exceed 256 bytes")
	}
	if s.current.Number != expected {
		return ErrConflict
	}
	if s.current.Number == math.MaxUint64 {
		return ErrExhausted
	}
	return nil
}

func (s *Store) commit(revision Revision) Revision {
	if s.count == historyLimit {
		s.history[s.first] = revision
		s.first = (s.first + 1) % historyLimit
	} else {
		s.history[(s.first+s.count)%historyLimit] = revision
		s.count++
	}
	s.current = revision
	return revision
}
