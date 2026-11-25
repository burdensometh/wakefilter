package relay

import (
	"time"

	"wakefilter/internal/journal"
	"wakefilter/internal/policy"
)

func (s *Server) Policy() policy.Revision {
	return s.policy.Current()
}

func (s *Server) History() policy.History {
	return s.policy.History()
}

func (s *Server) Update(change policy.Change) (policy.Revision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	before := s.policy.Current()
	if s.stopping {
		return before, ErrClosing
	}
	after, err := s.policy.Update(change, time.Now().UTC())
	if err != nil {
		return after, err
	}
	if after.Number != before.Number {
		s.notifyPolicy()
	}
	return after, nil
}

func (s *Server) Restore(request policy.Restore) (policy.Revision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return s.policy.Current(), ErrClosing
	}
	after, err := s.policy.Restore(request, time.Now().UTC())
	if err != nil {
		return after, err
	}
	s.notifyPolicy()
	return after, nil
}

func (s *Server) notifyPolicy() {
	for _, bell := range s.bells {
		bell.Reconfigure()
	}
}

func (s *Server) Compact(keep int) (journal.CompactResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return journal.CompactResult{}, ErrClosing
	}
	return s.journal.Compact(keep)
}
