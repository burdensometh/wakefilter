package relay

import (
	"context"
	"math"
	"sync"
	"time"

	"wakefilter/internal/routes"
	"wakefilter/internal/wake"
)

type Stream struct {
	server *Server
	sub    *routes.Subscription
	bell   *wake.Bell
	reader uint64
	opened StreamInfo
	once   sync.Once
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
	info := sub.View(false)
	return &Stream{
		server: s,
		sub:    sub,
		bell:   s.bells[id],
		reader: next,
		opened: StreamInfo{
			Subscription:   id,
			Reader:         next,
			Generation:     info.Generation,
			State:          info.State,
			PolicyRevision: s.policy.Current().Number,
			OpenedAt:       time.Now().UTC(),
		},
	}, nil
}

func (r *Stream) Info() StreamInfo { return r.opened }

// Settlement reports whether every copy this subscription accepted has a
// recorded write outcome, and how many attempts are still unconfirmed. The
// final frame uses it so a client can tell a completed settlement from one
// still in progress.
func (r *Stream) Settlement() (settled bool, inflight uint64) {
	r.server.mu.Lock()
	defer r.server.mu.Unlock()
	view := r.sub.View(false)
	return view.Counters.Inflight == 0, view.Counters.Inflight
}

func (r *Stream) Next(ctx context.Context) (routes.Frame, error) {
	for {
		if err := ctx.Err(); err != nil {
			return routes.Frame{}, err
		}
		r.server.mu.Lock()
		frame, ready, err := r.sub.Take(r.reader)
		if ready {
			// One frame at a time is outstanding per stream, and the global
			// inflight total moves with the subscription-local total so
			// operators can tell whether any write is still unconfirmed.
			r.server.counts.Inflight++
		}
		paused := r.sub.State() == routes.Paused
		wait := r.server.policy.Current().Wait
		if ready {
			r.bell.Progress()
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

func (r *Stream) Result(sequence uint64, outcome routes.Outcome) {
	r.server.mu.Lock()
	defer r.server.mu.Unlock()
	if !r.sub.Written(r.reader, sequence, outcome) {
		// The frame was already settled, e.g. by Detach when the handler
		// exited. Do not book the copy a second time.
		return
	}
	r.server.counts.Inflight--
	switch outcome {
	case routes.WriteFlushed:
		r.server.counts.Flushed++
	case routes.WriteUnconfirmed:
		r.server.counts.Unconfirmed++
	case routes.WriteRefused:
		r.server.counts.WriteFailed++
	}
}

func (r *Stream) Close() {
	r.once.Do(func() {
		r.server.mu.Lock()
		defer r.server.mu.Unlock()
		if r.sub.Detach(r.reader) != 0 {
			r.server.counts.Inflight--
			r.server.counts.Unconfirmed++
		}
		r.server.streams--
		r.server.counts.StreamsClosed++
	})
}
