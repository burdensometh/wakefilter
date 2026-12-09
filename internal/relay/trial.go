package relay

import (
	"fmt"
	"log"
	"time"

	"wakefilter/internal/policy"
)

// trialReapInterval bounds how long an expired trial can remain in the
// trialing state before the background reaper settles it. The read and write
// paths also sweep under the server lock, so transitions are prompt even if a
// tick is delayed.
const trialReapInterval = 25 * time.Millisecond

// StartTrial opens a bounded evaluation of request's candidate wait strategy
// against the committed revision named by ExpectedRevision. The candidate is
// immediately the effective wait for every existing stream; no connection is
// touched.
func (s *Server) StartTrial(request policy.TrialRequest) (policy.Trial, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return policy.Trial{}, ErrClosing
	}
	now := time.Now().UTC()
	if err := s.sweepTrialsLocked(now); err != nil {
		return policy.Trial{}, err
	}
	base := s.policy.Current()
	trial, err := s.trials.Start(request, base, now)
	if err != nil {
		return policy.Trial{}, err
	}
	s.notifyPolicy()
	return trial, nil
}

// ConfirmTrial keeps the candidate of a running trial as a new permanent
// policy revision. The effective wait values do not change at this instant,
// so streams keep delivering in order without reconnecting.
func (s *Server) ConfirmTrial(id uint64) (policy.Trial, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return policy.Trial{}, ErrClosing
	}
	now := time.Now().UTC()
	if err := s.sweepTrialsLocked(now); err != nil {
		return policy.Trial{}, err
	}
	trial, err := s.runningTrialLocked(id)
	if err != nil {
		return policy.Trial{}, err
	}
	reason := fmt.Sprintf("trial %d confirmed: %s", id, trial.Reason)
	revision, err := s.policy.CommitWait(trial.Candidate(), now, reason, id)
	if err != nil {
		return policy.Trial{}, err
	}
	updated, err := s.trials.MarkConfirmed(id, now, revision.Number)
	if err != nil {
		return policy.Trial{}, err
	}
	s.notifyPolicy()
	return updated, nil
}

// CancelTrial ends a running trial early and restores the untouched base
// strategy as a new revision.
func (s *Server) CancelTrial(id uint64) (policy.Trial, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return policy.Trial{}, ErrClosing
	}
	now := time.Now().UTC()
	if err := s.sweepTrialsLocked(now); err != nil {
		return policy.Trial{}, err
	}
	trial, err := s.runningTrialLocked(id)
	if err != nil {
		return policy.Trial{}, err
	}
	reason := fmt.Sprintf("trial %d cancelled; restored base revision %d", id, trial.BaseRevision)
	revision, err := s.policy.CommitWait(trial.BaseWait, now, reason, id)
	if err != nil {
		return policy.Trial{}, err
	}
	updated, err := s.trials.MarkCancelled(id, now, revision.Number)
	if err != nil {
		return policy.Trial{}, err
	}
	s.notifyPolicy()
	return updated, nil
}

// Trial returns one retained trial record, settling any due deadline first.
func (s *Server) Trial(id uint64) (policy.Trial, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.sweepTrialsLocked(time.Now().UTC()); err != nil {
		return policy.Trial{}, err
	}
	return s.trials.Get(id)
}

// TrialList returns the active trial and retained records, settling due
// deadlines first so an expiry-driven restore is reflected immediately.
func (s *Server) TrialList() policy.TrialList {
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = s.sweepTrialsLocked(time.Now().UTC())
	return s.trials.List()
}

// ActiveTrial returns the currently running trial record, if any.
func (s *Server) ActiveTrial() (policy.Trial, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = s.sweepTrialsLocked(time.Now().UTC())
	return s.trials.Active()
}

// CreateTrial is the resource-style alias for StartTrial.
func (s *Server) CreateTrial(request policy.TrialRequest) (policy.Trial, error) {
	return s.StartTrial(request)
}

// ListTrials is the noun-style alias for TrialList.
func (s *Server) ListTrials() policy.TrialList {
	return s.TrialList()
}

// GetTrial is the singular read alias for Trial.
func (s *Server) GetTrial(id uint64) (policy.Trial, error) {
	return s.Trial(id)
}

// EffectiveWait returns the wait strategy that stream loops and publish
// signaling must use: a running trial candidate inside its window, otherwise
// the committed current policy. Due trials are settled atomically first.
func (s *Server) EffectiveWait() policy.Wait {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.effectiveWaitLocked(time.Now().UTC())
}

// effectiveWaitLocked is EffectiveWait for callers already holding s.mu.
func (s *Server) effectiveWaitLocked(now time.Time) policy.Wait {
	if err := s.sweepTrialsLocked(now); err != nil {
		log.Printf("settle policy trial: %v", err)
	}
	if trial, ok := s.trials.Active(); ok && trial.RunningAt(now) {
		return trial.Candidate()
	}
	return s.policy.Current().Wait
}

func (s *Server) runningTrialLocked(id uint64) (policy.Trial, error) {
	active, ok := s.trials.Active()
	if ok && active.ID == id && active.Status == policy.TrialTrialing {
		return active, nil
	}
	if _, err := s.trials.Get(id); err == nil {
		return policy.Trial{}, policy.ErrTrialFinished
	}
	return policy.Trial{}, fmt.Errorf("%w: %d", policy.ErrTrialUnknown, id)
}

// sweepTrialsLocked settles every trial whose deadline has passed. Expiry
// restores the base only while the committed revision is still the trial
// base; a competing successful replacement wins and the trial is recorded as
// superseded instead of overwriting the newer configuration. It returns the
// first commit error, if any. The caller holds s.mu.
func (s *Server) sweepTrialsLocked(now time.Time) error {
	due := s.trials.Due(now)
	if len(due) == 0 {
		return nil
	}
	var commitErr error
	for _, trial := range due {
		if err := s.settleExpiredLocked(trial, now); err != nil && commitErr == nil {
			commitErr = err
		}
	}
	s.notifyPolicy()
	return commitErr
}

func (s *Server) settleExpiredLocked(trial policy.Trial, now time.Time) error {
	current := s.policy.Current()
	if current.Number == trial.BaseRevision {
		reason := fmt.Sprintf("trial %d expired without confirmation; restored base revision %d", trial.ID, trial.BaseRevision)
		revision, err := s.policy.CommitWait(trial.BaseWait, now, reason, trial.ID)
		if err != nil {
			return err
		}
		if _, err := s.trials.MarkExpired(trial.ID, now, revision.Number); err != nil {
			return err
		}
		return nil
	}
	if _, err := s.trials.MarkSuperseded(trial.ID, now, current.Number); err != nil {
		return err
	}
	return nil
}

// runTrialReaper settles deadlines even when no request or event is in flight.
// It exits when Stop closes trialStop.
func (s *Server) runTrialReaper() {
	ticker := time.NewTicker(trialReapInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.trialStop:
			return
		case <-ticker.C:
			s.mu.Lock()
			if !s.stopping {
				if err := s.sweepTrialsLocked(time.Now().UTC()); err != nil {
					log.Printf("settle policy trial: %v", err)
				}
			}
			s.mu.Unlock()
		}
	}
}
