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
	ErrClosing = errors.New("relay is stopping")
	ErrStreams = errors.New("stream capacity exhausted")
	ErrInput   = errors.New("invalid relay input")
)

type Server struct {
	mu         sync.Mutex
	journal    *journal.Store
	routes     *routes.Registry
	bells      map[uint64]*wake.Bell
	policy     *policy.Store
	limits     policy.Limits
	started    time.Time
	streams    int
	lastReader uint64
	stopping   bool
	counts     Counters
	retired    []retiredEntry
}

// retiredEntry keeps the live subscription after its registry removal so that
// a write result arriving after the retirement snapshot still updates the
// record an operator reads back.
type retiredEntry struct {
	sub  *routes.Subscription
	wake wake.Stats
}

type Counters struct {
	Accepted        uint64 `json:"accepted"`
	QueuedCopies    uint64 `json:"queued_copies"`
	NoMatch         uint64 `json:"no_match"`
	PressureRefused uint64 `json:"pressure_refused"`
	FanoutRefused   uint64 `json:"fanout_refused"`
	LedgerRefused   uint64 `json:"ledger_refused"`
	StreamsOpened   uint64 `json:"streams_opened"`
	StreamsClosed   uint64 `json:"streams_closed"`
	Retired         uint64 `json:"retired"`
	Discarded       uint64 `json:"discarded"`
	Inflight        uint64 `json:"inflight"`
	Flushed         uint64 `json:"flushed"`
	Unconfirmed     uint64 `json:"unconfirmed"`
	WriteFailed     uint64 `json:"write_failed"`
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
	// Reconciled is true when every admitted copy is still summed by exactly
	// one destination: queued bytes on live subscriptions plus the four
	// terminal write outcomes plus unconfirmed attempts. A false value means
	// a bookkeeping gap an operator should investigate.
	Reconciled bool `json:"reconciled"`
}

func New(settings policy.Settings, receipts *journal.Store) *Server {
	now := time.Now().UTC()
	limits := settings.Limits
	return &Server{
		journal: receipts,
		routes:  routes.New(limits.Subscriptions, limits.QueueEvents, limits.QueueBytes),
		bells:   make(map[uint64]*wake.Bell),
		policy:  policy.NewStore(settings.Wait, now),
		limits:  limits,
		started: now,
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
	// Every admitted copy is accounted once: still queued, or in exactly one
	// terminal bucket. The workload counters are aggregate, so a retired
	// subscription's cleared backlog has already been folded into Discarded.
	accounted := result.Counters.Flushed + result.Counters.WriteFailed +
		result.Counters.Unconfirmed + result.Counters.Discarded +
		result.Counters.Inflight + uint64(result.QueueEvents)
	result.Reconciled = accounted == result.Counters.QueuedCopies
	return result
}

// Stop closes subscription lifetimes so already blocked HTTP readers can exit.
// Attempted frames are left inflight: their handlers report the write outcome
// and settle the counters before the process exits.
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
