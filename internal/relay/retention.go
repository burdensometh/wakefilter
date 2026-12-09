package relay

import (
	"errors"
	"time"

	"wakefilter/internal/policy"
)

var ErrRetentionConflict = errors.New("retention revision changed")

type RetentionState struct {
	Revision  uint64           `json:"revision"`
	Retention policy.Retention `json:"retention"`
	UpdatedAt time.Time        `json:"updated_at"`
	Reason    string           `json:"reason,omitempty"`
}

type RetentionChange struct {
	Expected uint64 `json:"expected_revision"`
	MaxAgeMS int64  `json:"max_age_ms"`
	MinKeep  int    `json:"min_keep"`
	Reason   string `json:"reason,omitempty"`
}

func (s *Server) Retention() RetentionState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.retention
}

func (s *Server) UpdateRetention(change RetentionChange) (RetentionState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return s.retention, ErrClosing
	}
	if change.Expected == 0 {
		return s.retention, &policy.Invalid{Field: "expected_revision", Reason: "a nonzero revision is required"}
	}
	if len(change.Reason) > 256 {
		return s.retention, &policy.Invalid{Field: "reason", Reason: "cannot exceed 256 bytes"}
	}
	if change.Expected != s.retention.Revision {
		return s.retention, ErrRetentionConflict
	}
	rule := policy.Retention{MaxAgeMS: change.MaxAgeMS, MinKeep: change.MinKeep}
	if err := rule.Validate(s.recentCap); err != nil {
		return s.retention, err
	}
	if rule == s.retention.Retention {
		return s.retention, nil
	}
	s.retention = RetentionState{
		Revision:  s.retention.Revision + 1,
		Retention: rule,
		UpdatedAt: time.Now().UTC(),
		Reason:    change.Reason,
	}
	return s.retention, nil
}

// autoClean applies the configured retention rule to make room for a refused
// append. The caller holds s.mu, so subscription streams and the sequence
// watermark stay untouched while the journal drops its expired prefix.
func (s *Server) autoClean() bool {
	rule := s.retention.Retention
	if rule.MaxAgeMS == 0 {
		return false
	}
	cutoff := time.Now().UTC().Add(-time.Duration(rule.MaxAgeMS) * time.Millisecond)
	result, err := s.journal.Trim(cutoff, rule.MinKeep)
	if err != nil {
		return false
	}
	return result.Installed && result.After < result.Before
}
