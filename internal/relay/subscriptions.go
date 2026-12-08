package relay

import (
	"fmt"
	"time"

	"wakefilter/internal/routes"
	"wakefilter/internal/wake"
)

const retireHistory = 128

type Create struct {
	Name     string          `json:"name,omitempty"`
	Selector routes.Selector `json:"selector"`
}

type Replace struct {
	Expected uint64          `json:"expected_generation,omitempty"`
	Selector routes.Selector `json:"selector"`
}

type SetState struct {
	State routes.State `json:"state"`
}

type Subscription struct {
	routes.View
	Wake wake.Stats `json:"wake"`
}

type SubscriptionList struct {
	Subscriptions []Subscription `json:"subscriptions"`
	Retired       []Subscription `json:"retired,omitempty"`
}

func (s *Server) Create(request Create) (Subscription, error) {
	filter, err := routes.Compile(request.Selector)
	if err != nil {
		return Subscription{}, fmt.Errorf("%w: %s", ErrInput, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return Subscription{}, ErrClosing
	}
	sub, err := s.routes.Add(request.Name, filter, time.Now().UTC())
	if err != nil {
		return Subscription{}, err
	}
	bell := wake.New()
	s.bells[sub.ID()] = bell
	return view(sub, bell, false), nil
}

func (s *Server) List(retired bool) SubscriptionList {
	s.mu.Lock()
	defer s.mu.Unlock()
	all := s.routes.All()
	result := SubscriptionList{Subscriptions: make([]Subscription, 0, len(all))}
	for _, sub := range all {
		result.Subscriptions = append(result.Subscriptions, view(sub, s.bells[sub.ID()], false))
	}
	if retired {
		result.Retired = append([]Subscription(nil), s.retired...)
	}
	return result
}

func (s *Server) View(id uint64) (Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, err := s.routes.Get(id)
	if err != nil {
		return Subscription{}, err
	}
	return view(sub, s.bells[id], true), nil
}

func (s *Server) Replace(id uint64, request Replace) (Subscription, error) {
	filter, err := routes.Compile(request.Selector)
	if err != nil {
		return Subscription{}, fmt.Errorf("%w: %s", ErrInput, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, err := s.routes.Get(id)
	if err != nil {
		return Subscription{}, err
	}
	if err := sub.Replace(request.Expected, filter, time.Now().UTC()); err != nil {
		return Subscription{}, err
	}
	bell := s.bells[id]
	bell.SelectorChanged()
	return view(sub, bell, true), nil
}

func (s *Server) SetState(id uint64, target routes.State) (Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, err := s.routes.Get(id)
	if err != nil {
		return Subscription{}, err
	}
	old, err := sub.ChangeState(target, time.Now().UTC())
	if err != nil {
		return Subscription{}, fmt.Errorf("%w: %s", ErrInput, err)
	}
	bell := s.bells[id]
	if old != target {
		// Every real transition must kick the single reader immediately. This
		// is essential when resuming a paused subscription that retains a
		// backlog: adaptive waits have no timer, and the reader may already
		// have consumed the coalesced token from an earlier notification, so
		// skipping the kick would leave receipted frames undelivered until a
		// later publication. The cap-one token only coalesces wakeups; the
		// server mutex serializes the state change against Take, and queue
		// pops are FIFO with a single reader, so backlog is delivered once in
		// receipt order.
		bell.Signal()
	}
	return view(sub, bell, true), nil
}

func (s *Server) Delete(id uint64) (Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.retire(id, time.Now().UTC())
}

func (s *Server) retire(id uint64, now time.Time) (Subscription, error) {
	entry, err := s.routes.Delete(id, now)
	if err != nil {
		return Subscription{}, err
	}
	bell := s.bells[id]
	delete(s.bells, id)
	result := Subscription{View: entry, Wake: bell.Stats()}
	s.counts.Retired++
	s.counts.Discarded += entry.Counters.Discarded
	if len(s.retired) == retireHistory {
		copy(s.retired, s.retired[1:])
		s.retired[len(s.retired)-1] = result
	} else {
		s.retired = append(s.retired, result)
	}
	return result, nil
}

func view(sub *routes.Subscription, bell *wake.Bell, spans bool) Subscription {
	return Subscription{View: sub.View(spans), Wake: bell.Stats()}
}
