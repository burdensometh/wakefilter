package policy

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
)

// Trial errors are mapped by the wire layer to HTTP status codes.
var (
	ErrTrialUnknown  = errors.New("trial does not exist")
	ErrTrialActive   = errors.New("another policy trial is already running")
	ErrTrialFinished = errors.New("trial has already reached a final state")
)

const trialHistoryLimit = 64

// Trial duration bounds keep an evaluation short while leaving enough room for
// real loopback streams to observe the candidate wait behaviour.
const (
	MinTrialDurationMS = 100
	MaxTrialDurationMS = 10 * 60 * 1000
)

// TrialStatus is the lifecycle state of one wait-strategy evaluation.
type TrialStatus string

const (
	// TrialTrialing means the candidate wait is currently the effective wait.
	TrialTrialing TrialStatus = "trialing"
	// TrialConfirmed means the operator kept the candidate as a new revision.
	TrialConfirmed TrialStatus = "confirmed"
	// TrialExpired means the deadline passed without confirmation and the base
	// strategy was restored as a new revision.
	TrialExpired TrialStatus = "expired"
	// TrialSuperseded means another operator committed a different policy after
	// the trial base; expiry deliberately did not overwrite that configuration.
	TrialSuperseded TrialStatus = "superseded"
	// TrialCancelled means the operator ended the trial early and the base was
	// restored as a new revision.
	TrialCancelled TrialStatus = "cancelled"
)

// TrialRequest starts a bounded evaluation of a candidate wait strategy. The
// wait fields mirror Change; duration is the evaluation window in milliseconds.
type TrialRequest struct {
	ExpectedRevision uint64 `json:"expected_revision"`
	Mode             Mode   `json:"mode"`
	IntervalMS       int    `json:"interval_ms"`
	DurationMS       int    `json:"duration_ms"`
	Reason           string `json:"reason,omitempty"`
}

// Validate resolves the candidate wait (a zero interval inherits the base
// interval, matching Update) and checks the trial window and CAS base.
func (r TrialRequest) Validate(base Revision) (Wait, error) {
	if r.ExpectedRevision == 0 {
		return Wait{}, invalid("expected_revision", "a nonzero revision is required")
	}
	if r.ExpectedRevision != base.Number {
		return Wait{}, ErrConflict
	}
	if len(r.Reason) > 256 {
		return Wait{}, invalid("reason", "cannot exceed 256 bytes")
	}
	candidate := Wait{Mode: r.Mode, IntervalMS: r.IntervalMS}
	if candidate.IntervalMS == 0 {
		candidate.IntervalMS = base.Wait.IntervalMS
	}
	if err := candidate.Validate(); err != nil {
		return Wait{}, err
	}
	if r.DurationMS < MinTrialDurationMS || r.DurationMS > MaxTrialDurationMS {
		return Wait{}, invalid("duration_ms", fmt.Sprintf(
			"must be between %d and %d milliseconds", MinTrialDurationMS, MaxTrialDurationMS))
	}
	return candidate, nil
}

// Trial is the queryable record of one evaluation. The candidate fields are
// flattened so the record reads like the change request that produced it.
type Trial struct {
	ID                 uint64      `json:"id"`
	Status             TrialStatus `json:"status"`
	ExpectedRevision   uint64      `json:"expected_revision"`
	BaseRevision       uint64      `json:"base_revision"`
	BaseWait           Wait        `json:"base_wait"`
	Mode               Mode        `json:"mode"`
	IntervalMS         int         `json:"interval_ms"`
	DurationMS         int         `json:"duration_ms"`
	Reason             string      `json:"reason,omitempty"`
	StartedAt          time.Time   `json:"started_at"`
	DeadlineAt         time.Time   `json:"deadline_at"`
	EndedAt            *time.Time  `json:"ended_at,omitempty"`
	ConfirmedRevision  uint64      `json:"confirmed_revision,omitempty"`
	RestoredRevision   uint64      `json:"restored_revision,omitempty"`
	SupersededRevision uint64      `json:"superseded_revision,omitempty"`
	Note               string      `json:"note,omitempty"`
}

// Candidate returns the wait strategy under evaluation.
func (t Trial) Candidate() Wait { return Wait{Mode: t.Mode, IntervalMS: t.IntervalMS} }

// RunningAt reports whether the trial is still inside its evaluation window.
func (t Trial) RunningAt(now time.Time) bool {
	return t.Status == TrialTrialing && now.Before(t.DeadlineAt)
}

// TrialList is the operator-facing trial record page. Trials are newest first;
// Active is the single trial currently governing the effective wait, if any.
type TrialList struct {
	Active *Trial  `json:"active"`
	Trials []Trial `json:"trials"`
}

// TrialBook owns trial records and the at-most-one running trial. All mutating
// entry points are safe for concurrent use; the relay additionally serializes
// them with its server lock so trial outcomes commit atomically with revisions.
type TrialBook struct {
	mu      sync.RWMutex
	nextID  uint64
	active  *Trial
	records []Trial
}

func NewTrialBook() *TrialBook {
	return &TrialBook{records: make([]Trial, 0, 8)}
}

// Start validates the request against the committed base revision and opens a
// trial. Only one trial may run at a time.
func (b *TrialBook) Start(request TrialRequest, base Revision, now time.Time) (Trial, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	candidate, err := request.Validate(base)
	if err != nil {
		return Trial{}, err
	}
	if b.active != nil && b.active.Status == TrialTrialing {
		return Trial{}, ErrTrialActive
	}
	if b.nextID == math.MaxUint64 {
		return Trial{}, ErrExhausted
	}
	b.nextID++
	id := b.nextID
	trial := Trial{
		ID:               id,
		Status:           TrialTrialing,
		ExpectedRevision: request.ExpectedRevision,
		BaseRevision:     base.Number,
		BaseWait:         base.Wait,
		Mode:             candidate.Mode,
		IntervalMS:       candidate.IntervalMS,
		DurationMS:       request.DurationMS,
		Reason:           request.Reason,
		StartedAt:        now,
		DeadlineAt:       now.Add(time.Duration(request.DurationMS) * time.Millisecond),
	}
	b.records = append(b.records, trial)
	if len(b.records) > trialHistoryLimit {
		b.records = append([]Trial(nil), b.records[len(b.records)-trialHistoryLimit:]...)
	}
	active := trial
	b.active = &active
	return trial, nil
}

// Active returns the currently running trial and true when one exists.
func (b *TrialBook) Active() (Trial, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.active == nil {
		return Trial{}, false
	}
	return *b.active, true
}

// Due returns the active trial once its deadline has reached at the given time.
func (b *TrialBook) Due(now time.Time) []Trial {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.active == nil || b.active.Status != TrialTrialing {
		return nil
	}
	if now.Before(b.active.DeadlineAt) {
		return nil
	}
	return []Trial{*b.active}
}

// Get returns one retained trial record.
func (b *TrialBook) Get(id uint64) (Trial, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	for i := len(b.records) - 1; i >= 0; i-- {
		if b.records[i].ID == id {
			return b.records[i], nil
		}
	}
	return Trial{}, fmt.Errorf("%w: %d", ErrTrialUnknown, id)
}

// List returns the active trial (if any) and retained records newest first.
func (b *TrialBook) List() TrialList {
	b.mu.RLock()
	defer b.mu.RUnlock()
	result := TrialList{Trials: make([]Trial, 0, len(b.records))}
	for i := len(b.records) - 1; i >= 0; i-- {
		result.Trials = append(result.Trials, b.records[i])
	}
	if b.active != nil {
		active := *b.active
		result.Active = &active
	}
	return result
}

func (b *TrialBook) finish(id uint64, status TrialStatus, now time.Time, mutate func(*Trial)) (Trial, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	index := -1
	for i := range b.records {
		if b.records[i].ID == id {
			index = i
			break
		}
	}
	if index < 0 {
		return Trial{}, fmt.Errorf("%w: %d", ErrTrialUnknown, id)
	}
	trial := b.records[index]
	if trial.Status != TrialTrialing {
		return Trial{}, fmt.Errorf("%w: trial %d is %s", ErrTrialFinished, id, trial.Status)
	}
	ended := now
	trial.Status = status
	trial.EndedAt = &ended
	if mutate != nil {
		mutate(&trial)
	}
	b.records[index] = trial
	if b.active != nil && b.active.ID == id {
		b.active = nil
	}
	return trial, nil
}

// MarkConfirmed records that the candidate became a permanent revision.
func (b *TrialBook) MarkConfirmed(id uint64, now time.Time, revision uint64) (Trial, error) {
	return b.finish(id, TrialConfirmed, now, func(t *Trial) {
		t.ConfirmedRevision = revision
		t.Note = "candidate confirmed as the current wait policy"
	})
}

// MarkExpired records an automatic restore of the untouched base revision.
func (b *TrialBook) MarkExpired(id uint64, now time.Time, restoredRevision uint64) (Trial, error) {
	return b.finish(id, TrialExpired, now, func(t *Trial) {
		t.RestoredRevision = restoredRevision
		t.Note = fmt.Sprintf("no confirmation before deadline; restored base revision %d as revision %d", t.BaseRevision, restoredRevision)
	})
}

// MarkSuperseded records that a competing committed replacement won; the stale
// trial must not restore its base over that configuration.
func (b *TrialBook) MarkSuperseded(id uint64, now time.Time, currentRevision uint64) (Trial, error) {
	return b.finish(id, TrialSuperseded, now, func(t *Trial) {
		t.SupersededRevision = currentRevision
		t.Note = fmt.Sprintf("committed policy moved to revision %d before expiry; base revision %d was not restored", currentRevision, t.BaseRevision)
	})
}

// MarkCancelled records an early operator-initiated restore of the base.
func (b *TrialBook) MarkCancelled(id uint64, now time.Time, restoredRevision uint64) (Trial, error) {
	return b.finish(id, TrialCancelled, now, func(t *Trial) {
		t.RestoredRevision = restoredRevision
		t.Note = fmt.Sprintf("trial cancelled; restored base revision %d as revision %d", t.BaseRevision, restoredRevision)
	})
}
