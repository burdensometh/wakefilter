// Package relay coordinates admission, receipt persistence, and stream ownership.
package relay

import (
	"errors"
	"sync"
	"time"

	"wakefilter/internal/journal"
	"wakefilter/internal/policy"
	"wakefilter/internal/routes"
	"wakefilter/internal/wake"
)

var (
	ErrClosing        = errors.New("relay is stopping")
	ErrStreams        = errors.New("stream capacity exhausted")
	ErrInput          = errors.New("invalid relay input")
	ErrHandoffTimeout = errors.New("reader handoff timed out")
)

type Server struct {
	mu         sync.Mutex
	journal    *journal.Store
	routes     *routes.Registry
	bells      map[uint64]*wake.Bell
	handoffs   map[uint64]*handoff
	policy     *policy.Store
	limits     policy.Limits
	started    time.Time
	streams    int
	lastReader uint64
	stopping   bool
	counts     Counters
	retired    []Subscription
}

type Counters struct {
	Accepted          uint64 `json:"accepted"`
	QueuedCopies      uint64 `json:"queued_copies"`
	NoMatch           uint64 `json:"no_match"`
	PressureRefused   uint64 `json:"pressure_refused"`
	FanoutRefused     uint64 `json:"fanout_refused"`
	LedgerRefused     uint64 `json:"ledger_refused"`
	StreamsOpened     uint64 `json:"streams_opened"`
	StreamsClosed     uint64 `json:"streams_closed"`
	HandoffsCompleted uint64 `json:"handoffs_completed"`
	HandoffsTimedOut  uint64 `json:"handoffs_timed_out"`
	HandoffsCancelled uint64 `json:"handoffs_cancelled"`
	Retired           uint64 `json:"retired"`
	Discarded         uint64 `json:"discarded"`
	Flushed           uint64 `json:"flushed"`
	WriteFailed       uint64 `json:"write_failed"`
}

type Status struct {
	StartedAt     time.Time       `json:"started_at"`
	Running       bool            `json:"running"`
	Policy        policy.Revision `json:"policy"`
	Limits        policy.Limits   `json:"limits"`
	Journal       journal.Status  `json:"journal"`
	Subscriptions int             `json:"subscriptions"`
	Streams       int             `json:"streams"`
	QueueEvents   int             `json:"queue_events"`
	QueueBytes    int             `json:"queue_bytes"`
	Counters      Counters        `json:"counters"`
}

func New(settings policy.Settings, receipts *journal.Store) *Server {
	now := time.Now().UTC()
	limits := settings.Limits
	return &Server{
		journal:  receipts,
		routes:   routes.New(limits.Subscriptions, limits.QueueEvents, limits.QueueBytes),
		bells:    make(map[uint64]*wake.Bell),
		handoffs: make(map[uint64]*handoff),
		policy:   policy.NewStore(settings.Wait, now),
		limits:   limits,
		started:  now,
	}
}

func (s *Server) Journal() *journal.Store { return s.journal }

func (s *Server) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	all := s.routes.All()
	result := Status{
		StartedAt:     s.started,
		Running:       !s.stopping,
		Policy:        s.policy.Current(),
		Limits:        s.limits,
		Journal:       s.journal.Status(),
		Subscriptions: len(all),
		Streams:       s.streams,
		Counters:      s.counts,
	}
	for _, subscription := range all {
		view := subscription.View(false)
		result.QueueEvents += view.Queue.Events
		result.QueueBytes += view.Queue.Bytes
	}
	return result
}

// Stop closes subscription lifetimes so already blocked HTTP readers can exit.
func (s *Server) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return
	}
	s.stopping = true
	now := time.Now().UTC()
	for _, subscription := range s.routes.All() {
		s.retire(subscription.ID(), now)
	}
}
