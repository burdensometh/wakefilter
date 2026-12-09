package relay

import (
	"fmt"
	"time"

	"wakefilter/internal/policy"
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
		result.Retired = make([]Subscription, 0, len(s.retired))
		for _, entry := range s.retired {
			result.Retired = append(result.Retired, settlementView(entry))
		}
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
		s.signalStateChange(sub, bell)
	}
	return view(sub, bell, true), nil
}

func (s *Server) signalStateChange(sub *routes.Subscription, bell *wake.Bell) {
	if sub.State() == routes.Active && sub.Pending() > 0 && s.policy.Current().Wait.Mode == policy.Adaptive {
		return
	}
	bell.Signal()
}

func (s *Server) Delete(id uint64) (Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.retire(id, time.Now().UTC())
}

func (s *Server) retire(id uint64, now time.Time) (Subscription, error) {
	sub, err := s.routes.Delete(id, now)
	if err != nil {
		return Subscription{}, err
	}
	bell := s.bells[id]
	delete(s.bells, id)
	s.counts.Retired++
	// Retirement clears the queued backlog. That count is new here even though
	// the subscription's cumulative Discarded also holds copies that raced
	// retirement and were already folded into the aggregate at admission.
	s.counts.Discarded += uint64(sub.RetiredBacklog())
	s.retired = appendRetired(s.retired, retiredEntry{sub: sub, wake: bell.Stats()})
	return view(sub, bell, false), nil
}

func appendRetired(history []retiredEntry, entry retiredEntry) []retiredEntry {
	if len(history) == retireHistory {
		copy(history, history[1:])
		history[len(history)-1] = entry
		return history
	}
	return append(history, entry)
}

// settlementView renders a retired subscription from the live record so write
// results reported after retirement are reflected. Its counters also expose
// whether any attempted frame still lacks a confirmed outcome.
func settlementView(entry retiredEntry) Subscription {
	return Subscription{View: entry.sub.View(false), Wake: entry.wake}
}

func view(sub *routes.Subscription, bell *wake.Bell, spans bool) Subscription {
	return Subscription{View: sub.View(spans), Wake: bell.Stats()}
}
