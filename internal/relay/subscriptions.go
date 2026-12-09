package relay

import (
	"encoding/json"
	"fmt"
	"time"

	"wakefilter/internal/policy"
	"wakefilter/internal/routes"
	"wakefilter/internal/wake"
)

const (
	retireHistory  = 128
	requestHistory = 256
	maxRequestID   = 128
)

type Create struct {
	Name     string          `json:"name,omitempty"`
	Selector routes.Selector `json:"selector"`
}

type Replace struct {
	Expected        uint64          `json:"expected_generation,omitempty"`
	ExpectedVersion uint64          `json:"expected_version,omitempty"`
	RequestID       string          `json:"request_id,omitempty"`
	Selector        routes.Selector `json:"selector"`
}

type SetState struct {
	ExpectedVersion uint64       `json:"expected_version,omitempty"`
	RequestID       string       `json:"request_id,omitempty"`
	State           routes.State `json:"state"`
}

// Retire carries the optional precondition and idempotency key for DELETE.
type Retire struct {
	ExpectedVersion uint64 `json:"expected_version,omitempty"`
	RequestID       string `json:"request_id,omitempty"`
}

type Subscription struct {
	routes.View
	Wake wake.Stats `json:"wake"`
}

type SubscriptionList struct {
	Subscriptions []Subscription `json:"subscriptions"`
	Retired       []Subscription `json:"retired,omitempty"`
}

// completion records one successfully applied mutation so a retried request
// can return its original result without producing a second state change.
type completion struct {
	fingerprint string
	response    Subscription
}

type requestLedger struct {
	done  map[string]completion
	order []string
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
	if err := validateRequestID(request.RequestID); err != nil {
		return Subscription{}, err
	}
	fingerprint, err := selectorFingerprint(request)
	if err != nil {
		return Subscription{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if prior, found, err := s.checkReplay(id, request.RequestID, fingerprint); found || err != nil {
		return prior, err
	}
	if s.stopping {
		return Subscription{}, ErrClosing
	}
	sub, err := s.routes.Get(id)
	if err != nil {
		return Subscription{}, err
	}
	if err := sub.CheckVersion(request.ExpectedVersion); err != nil {
		return Subscription{}, err
	}
	if err := sub.Replace(request.Expected, filter, time.Now().UTC()); err != nil {
		return Subscription{}, err
	}
	bell := s.bells[id]
	bell.SelectorChanged()
	result := view(sub, bell, true)
	s.remember(id, request.RequestID, fingerprint, result)
	return result, nil
}

func (s *Server) SetState(id uint64, request SetState) (Subscription, error) {
	if err := validateRequestID(request.RequestID); err != nil {
		return Subscription{}, err
	}
	fingerprint := stateFingerprint(request)
	s.mu.Lock()
	defer s.mu.Unlock()
	if prior, found, err := s.checkReplay(id, request.RequestID, fingerprint); found || err != nil {
		return prior, err
	}
	if s.stopping {
		return Subscription{}, ErrClosing
	}
	sub, err := s.routes.Get(id)
	if err != nil {
		return Subscription{}, err
	}
	if err := sub.CheckVersion(request.ExpectedVersion); err != nil {
		return Subscription{}, err
	}
	_, changed, err := sub.ChangeState(request.State, time.Now().UTC())
	if err != nil {
		return Subscription{}, fmt.Errorf("%w: %s", ErrInput, err)
	}
	bell := s.bells[id]
	if changed {
		s.signalStateChange(sub, bell)
	}
	result := view(sub, bell, true)
	s.remember(id, request.RequestID, fingerprint, result)
	return result, nil
}

func (s *Server) Delete(id uint64, request Retire) (Subscription, error) {
	if err := validateRequestID(request.RequestID); err != nil {
		return Subscription{}, err
	}
	now := time.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	fingerprint := deleteFingerprint(request)
	if prior, found, err := s.checkReplay(id, request.RequestID, fingerprint); found || err != nil {
		return prior, err
	}
	if s.stopping {
		return Subscription{}, ErrClosing
	}
	return s.retire(id, request.ExpectedVersion, request.RequestID, now, fingerprint)
}

func (s *Server) signalStateChange(sub *routes.Subscription, bell *wake.Bell) {
	if sub.State() == routes.Active && sub.Pending() > 0 && s.policy.Current().Wait.Mode == policy.Adaptive {
		return
	}
	bell.Signal()
}

func (s *Server) retire(id uint64, expectedVersion uint64, requestID string, now time.Time, fingerprint string) (Subscription, error) {
	sub, err := s.routes.Get(id)
	if err != nil {
		return Subscription{}, err
	}
	if err := sub.CheckVersion(expectedVersion); err != nil {
		return Subscription{}, err
	}
	entry, err := s.routes.Delete(id, now)
	if err != nil {
		return Subscription{}, err
	}
	bell := s.bells[id]
	delete(s.bells, id)
	result := Subscription{View: entry, Wake: bell.Stats()}
	s.remember(id, requestID, fingerprint, result)
	s.counts.Retired++
	s.counts.Discarded += entry.Counters.Discarded
	if len(s.retired) == retireHistory {
		evicted := s.retired[0].ID
		copy(s.retired, s.retired[1:])
		s.retired[len(s.retired)-1] = result
		if evicted != id {
			delete(s.requests, evicted)
		}
	} else {
		s.retired = append(s.retired, result)
	}
	return result, nil
}

func view(sub *routes.Subscription, bell *wake.Bell, spans bool) Subscription {
	return Subscription{View: sub.View(spans), Wake: bell.Stats()}
}

func validateRequestID(id string) error {
	if id == "" {
		return nil
	}
	if len(id) > maxRequestID {
		return fmt.Errorf("%w: request_id cannot exceed %d bytes", ErrInput, maxRequestID)
	}
	return nil
}

func stateFingerprint(request SetState) string {
	return "state:" + string(request.State)
}

func deleteFingerprint(_ Retire) string { return "delete" }

func selectorFingerprint(request Replace) (string, error) {
	data, err := json.Marshal(request.Selector)
	if err != nil {
		return "", fmt.Errorf("%w: %s", ErrInput, err)
	}
	return "selector:" + string(data), nil
}

// checkReplay returns the original result when requestID was already applied.
// A reused requestID with a different request body is rejected as invalid.
func (s *Server) checkReplay(id uint64, requestID, fingerprint string) (Subscription, bool, error) {
	if requestID == "" {
		return Subscription{}, false, nil
	}
	ledger := s.requests[id]
	if ledger == nil {
		return Subscription{}, false, nil
	}
	done, ok := ledger.done[requestID]
	if !ok {
		return Subscription{}, false, nil
	}
	if done.fingerprint != fingerprint {
		return Subscription{}, true, fmt.Errorf("%w: request_id %q was already completed with a different request", ErrInput, requestID)
	}
	return done.response, true, nil
}

// remember stores the result of a successful mutation under its request_id.
func (s *Server) remember(id uint64, requestID, fingerprint string, result Subscription) {
	if requestID == "" {
		return
	}
	ledger := s.requests[id]
	if ledger == nil {
		ledger = &requestLedger{done: make(map[string]completion)}
		s.requests[id] = ledger
	}
	if _, exists := ledger.done[requestID]; !exists {
		if len(ledger.order) == requestHistory {
			delete(ledger.done, ledger.order[0])
			ledger.order = ledger.order[1:]
		}
		ledger.order = append(ledger.order, requestID)
	}
	ledger.done[requestID] = completion{fingerprint: fingerprint, response: result}
}
