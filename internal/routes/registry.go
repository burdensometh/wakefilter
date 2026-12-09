package routes

import (
	"fmt"
	"math"
	"sort"
	"time"
)

type Registry struct {
	items      map[uint64]*Subscription
	lastID     uint64
	limit      int
	eventLimit int
	byteLimit  int
	index      matchIndex
}

type Reject struct {
	ID     uint64   `json:"subscription"`
	Reason Pressure `json:"reason"`
}

type Match struct {
	Targets []*Subscription
	Rejects []Reject
}

type MatchView struct {
	Subscription uint64    `json:"subscription"`
	Generation   uint64    `json:"generation"`
	State        State     `json:"state"`
	Queue        QueueView `json:"queue"`
}

func New(limit, events, bytes int) *Registry {
	return &Registry{
		items:      make(map[uint64]*Subscription),
		limit:      limit,
		eventLimit: events,
		byteLimit:  bytes,
	}
}

func (r *Registry) Add(name string, filter Filter, now time.Time) (*Subscription, error) {
	if len(name) > 96 {
		return nil, fmt.Errorf("%w: subscription name exceeds 96 bytes", ErrName)
	}
	for _, ch := range name {
		if ch < 32 || ch == 127 {
			return nil, fmt.Errorf("%w: subscription name contains a control character", ErrName)
		}
	}
	if len(r.items) >= r.limit {
		return nil, ErrLimit
	}
	if r.lastID == math.MaxUint64 {
		return nil, ErrSequenceSpace
	}
	r.lastID++
	sub := &Subscription{
		id:         r.lastID,
		generation: 1,
		state:      Active,
		name:       name,
		filter:     filter,
		closed:     make(chan struct{}),
		queue:      queue{eventLimit: r.eventLimit, byteLimit: r.byteLimit},
		created:    now,
		modified:   now,
	}
	r.items[sub.id] = sub
	r.index.dirty = true
	return sub, nil
}

func (r *Registry) Get(id uint64) (*Subscription, error) {
	sub, ok := r.items[id]
	if !ok {
		return nil, ErrUnknown
	}
	return sub, nil
}

func (r *Registry) Delete(id uint64, now time.Time) (View, error) {
	sub, err := r.Get(id)
	if err != nil {
		return View{}, err
	}
	sub.retire(now)
	delete(r.items, id)
	r.index.dirty = true
	return sub.View(false), nil
}

// Replace swaps a subscription selector and invalidates the match index so the
// next admission, preview, or plan reflects the new generation.
func (r *Registry) Replace(id, expected uint64, next Filter, now time.Time) (*Subscription, error) {
	sub, err := r.Get(id)
	if err != nil {
		return nil, err
	}
	if err := sub.Replace(expected, next, now); err != nil {
		return nil, err
	}
	r.index.dirty = true
	return sub, nil
}

func (r *Registry) All() []*Subscription {
	result := make([]*Subscription, 0, len(r.items))
	for _, sub := range r.items {
		result = append(result, sub)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].id < result[j].id })
	return result
}

func (r *Registry) Match(topic Topic, eventCost int) Match {
	result := Match{}
	for _, sub := range r.candidates(topic) {
		result.Targets = append(result.Targets, sub)
		if pressure := sub.queue.pressure(eventCost); pressure != NoPressure {
			result.Rejects = append(result.Rejects, Reject{ID: sub.id, Reason: pressure})
		}
	}
	sort.Slice(result.Rejects, func(i, j int) bool {
		return result.Rejects[i].ID < result.Rejects[j].ID
	})
	return result
}

func (r *Registry) Preview(topic Topic) []MatchView {
	matched := r.candidates(topic)
	result := make([]MatchView, 0, len(matched))
	for _, sub := range matched {
		result = append(result, MatchView{
			Subscription: sub.id,
			Generation:   sub.generation,
			State:        sub.state,
			Queue:        sub.queue.view(),
		})
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Subscription < result[j].Subscription
	})
	return result
}
