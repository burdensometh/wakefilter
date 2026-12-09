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

func (r *Stream) Next(ctx context.Context) (routes.Frame, error) {
	for {
		if err := ctx.Err(); err != nil {
			return routes.Frame{}, err
		}
		r.server.mu.Lock()
		frame, ready, err := r.sub.Take(r.reader)
		paused := r.sub.State() == routes.Paused
		wait := r.server.effectiveWaitLocked(time.Now().UTC())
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
		r.sub.Detach(r.reader)
		r.server.streams--
		r.server.counts.StreamsClosed++
	})
}
