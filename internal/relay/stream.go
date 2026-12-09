package relay

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"wakefilter/internal/routes"
	"wakefilter/internal/wake"
)

// handoff tracks one waiting successor while the incumbent reader stays
// attached and owns the queue. Closing done publishes the ownership change.
type handoff struct {
	incumbent uint64
	successor uint64
	retired   bool
	done      chan struct{}
}

// HandoffInfo is carried by both readers' boundary frames so they can
// reconcile their sequence coverage. LastSequence is the last frame the
// incumbent dequeued; remaining queued frames start after it.
type HandoffInfo struct {
	From         uint64 `json:"from_reader"`
	To           uint64 `json:"to_reader"`
	LastSequence uint64 `json:"last_sequence"`
}

type Stream struct {
	server      *Server
	sub         *routes.Subscription
	bell        *wake.Bell
	reader      uint64
	handoff     *HandoffInfo
	opened      StreamInfo
	once        sync.Once
	transferred bool
}

type StreamInfo struct {
	Subscription   uint64       `json:"subscription"`
	Reader         uint64       `json:"reader"`
	Generation     uint64       `json:"generation"`
	State          routes.State `json:"state"`
	PolicyRevision uint64       `json:"policy_revision"`
	OpenedAt       time.Time    `json:"opened_at"`
}

func (s *Server) Attach(id uint64) (*Stream, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return nil, ErrClosing
	}
	sub, err := s.routes.Get(id)
	if err != nil {
		return nil, err
	}
	if s.streams == s.limits.Streams {
		return nil, ErrStreams
	}
	if s.lastReader == math.MaxUint64 {
		return nil, routes.ErrSequenceSpace
	}
	next := s.lastReader + 1
	if err := sub.Attach(next); err != nil {
		return nil, err
	}
	s.lastReader = next
	s.streams++
	s.counts.StreamsOpened++
	return s.newStream(sub, next, nil), nil
}

// AttachHandoff registers a waiting successor and blocks until the incumbent
// reader releases the subscription. On timeout or context cancellation the
// pending handoff is rolled back and the incumbent keeps its connection.
func (s *Server) AttachHandoff(ctx context.Context, id uint64, timeout time.Duration) (*Stream, error) {
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		return nil, ErrClosing
	}
	sub, err := s.routes.Get(id)
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	if s.streams == s.limits.Streams {
		s.mu.Unlock()
		return nil, ErrStreams
	}
	if s.lastReader == math.MaxUint64 {
		s.mu.Unlock()
		return nil, routes.ErrSequenceSpace
	}
	next := s.lastReader + 1
	if sub.Reader() == 0 {
		// No incumbent online: a handoff request attaches directly.
		if err := sub.Attach(next); err != nil {
			s.mu.Unlock()
			return nil, err
		}
		s.lastReader = next
		s.streams++
		s.counts.StreamsOpened++
		stream := s.newStream(sub, next, nil)
		s.mu.Unlock()
		return stream, nil
	}
	if err := sub.BeginHandoff(next); err != nil {
		s.mu.Unlock()
		return nil, err
	}
	pending := &handoff{incumbent: sub.Reader(), successor: next, done: make(chan struct{})}
	s.handoffs[id] = pending
	s.lastReader = next
	// No frame can be dequeued after this point: Take refuses while a handoff
	// is pending, so this boundary stays exact until CommitHandoff.
	boundary := sub.LastTaken()
	s.bells[id].Signal()
	s.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-pending.done:
	case <-timer.C:
		if !s.abandonHandoff(id, next, &s.counts.HandoffsTimedOut) {
			break
		}
		return nil, ErrHandoffTimeout
	case <-ctx.Done():
		if !s.abandonHandoff(id, next, &s.counts.HandoffsCancelled) {
			break
		}
		return nil, ctx.Err()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if pending.retired {
		return nil, routes.ErrRetired
	}
	sub, err = s.routes.Get(id)
	if err != nil {
		return nil, err
	}
	if sub.Reader() != next {
		// done closed without retirement but ownership never transferred.
		return nil, routes.ErrRetired
	}
	s.streams++
	s.counts.StreamsOpened++
	s.counts.HandoffsCompleted++
	return s.newStream(sub, next, &HandoffInfo{
		From:         pending.incumbent,
		To:           next,
		LastSequence: boundary,
	}), nil
}

// abandonHandoff rolls back a timed-out or cancelled successor. It returns
// false when the handoff completed concurrently, in which case the caller
// proceeds with the completed transfer.
func (s *Server) abandonHandoff(id, successor uint64, counter *uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	pending := s.handoffs[id]
	if pending == nil || pending.successor != successor {
		return false
	}
	select {
	case <-pending.done:
		return false
	default:
	}
	sub, err := s.routes.Get(id)
	if err != nil {
		return false
	}
	sub.CancelHandoff(successor)
	delete(s.handoffs, id)
	*counter++
	// The handoff signal consumed the incumbent's wake token; re-signal so its
	// parked loop re-enters Take and continues on the original connection.
	if bell := s.bells[id]; bell != nil {
		bell.Signal()
	}
	return true
}

func (s *Server) newStream(sub *routes.Subscription, reader uint64, handoff *HandoffInfo) *Stream {
	info := sub.View(false)
	return &Stream{
		server:  s,
		sub:     sub,
		bell:    s.bells[sub.ID()],
		reader:  reader,
		handoff: handoff,
		opened: StreamInfo{
			Subscription:   sub.ID(),
			Reader:         reader,
			Generation:     info.Generation,
			State:          info.State,
			PolicyRevision: s.policy.Current().Number,
			OpenedAt:       time.Now().UTC(),
		},
	}
}

func (r *Stream) Info() StreamInfo      { return r.opened }
func (r *Stream) Handoff() *HandoffInfo { return r.handoff }

// CommitHandoff ends the incumbent stream and transfers the subscription to
// the waiting successor atomically. It returns false when the successor has
// already abandoned the handoff; the stream then stays attached and keeps
// reading on its original connection.
func (r *Stream) CommitHandoff() (HandoffInfo, bool) {
	r.server.mu.Lock()
	defer r.server.mu.Unlock()
	id := r.sub.ID()
	pending := r.server.handoffs[id]
	if pending == nil || pending.successor == r.reader {
		return HandoffInfo{}, false
	}
	if !r.sub.TransferOwnership(r.reader, pending.successor) {
		return HandoffInfo{}, false
	}
	info := HandoffInfo{
		From:         r.reader,
		To:           pending.successor,
		LastSequence: r.sub.LastTaken(),
	}
	delete(r.server.handoffs, id)
	close(pending.done)
	r.transferred = true
	r.server.streams--
	r.server.counts.StreamsClosed++
	return info, true
}

func (r *Stream) Next(ctx context.Context) (routes.Frame, error) {
	for {
		if err := ctx.Err(); err != nil {
			return routes.Frame{}, err
		}
		r.server.mu.Lock()
		frame, ready, err := r.sub.Take(r.reader)
		paused := r.sub.State() == routes.Paused
		wait := r.server.policy.Current().Wait
		if ready {
			r.bell.Progress()
		}
		// A successor may roll back after Take returns ErrHandoff but before
		// this stream parks. Re-check before committing to exit.
		if errors.Is(err, routes.ErrHandoff) && r.sub.Handoff() == 0 {
			err = nil
		}
		r.server.mu.Unlock()

		if err != nil {
			return routes.Frame{}, err
		}
		if ready {
			return frame, nil
		}
		if !r.bell.Wait(ctx, r.sub.Closed(), wait, paused) {
			if err := ctx.Err(); err != nil {
				return routes.Frame{}, err
			}
			return routes.Frame{}, routes.ErrRetired
		}
	}
}

func (r *Stream) Result(sequence uint64, flushed bool) {
	r.server.mu.Lock()
	defer r.server.mu.Unlock()
	r.sub.Written(r.reader, sequence, flushed)
	if flushed {
		r.server.counts.Flushed++
	} else {
		r.server.counts.WriteFailed++
	}
}

func (r *Stream) Close() {
	r.once.Do(func() {
		r.server.mu.Lock()
		defer r.server.mu.Unlock()
		if r.transferred {
			return
		}
		id := r.sub.ID()
		pending := r.server.handoffs[id]
		if pending != nil && pending.successor != r.reader &&
			r.sub.TransferOwnership(r.reader, pending.successor) {
			// The incumbent went away while a successor was waiting: hand the
			// queue over so the successor continues without losing the stream.
			delete(r.server.handoffs, id)
			close(pending.done)
			r.transferred = true
		} else {
			r.sub.Detach(r.reader)
		}
		r.server.streams--
		r.server.counts.StreamsClosed++
	})
}
