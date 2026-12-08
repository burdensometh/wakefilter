// Package wake contains per-stream notification and wait accounting.
package wake

import (
	"context"
	"runtime"
	"sync/atomic"
	"time"

	"wakefilter/internal/policy"
)

type Position uint32

const (
	Running Position = iota
	Parked
	IntervalWait
	Yielding
)

func (p Position) String() string {
	switch p {
	case Parked:
		return "parked"
	case IntervalWait:
		return "interval"
	case Yielding:
		return "yielding"
	default:
		return "running"
	}
}

type Bell struct {
	pending   chan struct{}
	warm      atomic.Bool
	position  atomic.Uint32
	signals   atomic.Uint64
	coalesced atomic.Uint64
	parks     atomic.Uint64
	yields    atomic.Uint64
	timers    atomic.Uint64
	kicks     atomic.Uint64
	idleSince atomic.Int64
}

type Stats struct {
	Position             string `json:"position"`
	Signals              uint64 `json:"signals"`
	Coalesced            uint64 `json:"coalesced"`
	Parks                uint64 `json:"parks"`
	Yields               uint64 `json:"yields"`
	TimerWakes           uint64 `json:"timer_wakes"`
	SignalWakes          uint64 `json:"signal_wakes"`
	WaitingSinceUnixNano int64  `json:"waiting_since_unix_nano,omitempty"`
}

func New() *Bell {
	return &Bell{pending: make(chan struct{}, 1)}
}

func (b *Bell) Signal() {
	b.signals.Add(1)
	select {
	case b.pending <- struct{}{}:
	default:
		b.coalesced.Add(1)
	}
}

func (b *Bell) SelectorChanged() {
	b.warm.Store(true)
	b.Signal()
}

func (b *Bell) Progress() {
	b.warm.Store(false)
}

func (b *Bell) Reconfigure() {
	b.warm.Store(false)
	b.Signal()
}

func (b *Bell) Stats() Stats {
	return Stats{
		Position:             Position(b.position.Load()).String(),
		Signals:              b.signals.Load(),
		Coalesced:            b.coalesced.Load(),
		Parks:                b.parks.Load(),
		Yields:               b.yields.Load(),
		TimerWakes:           b.timers.Load(),
		SignalWakes:          b.kicks.Load(),
		WaitingSinceUnixNano: b.idleSince.Load(),
	}
}

// Wait has one consumer. Producers only touch the Bell through Signal and the
// lifecycle methods. The subscription queue remains the owner of actual work.
//
// The warm pass is a one-shot: SelectorChanged arms it so the single reader
// gets one extra scheduling pass to re-check the queue after a generation
// change. The armed flag is consumed here (and also cleared by Progress and
// Reconfigure), so an empty queue can never leave the adaptive path spinning:
// after the single yield the next Wait blocks on the notification channel,
// timer, or shutdown instead of looping.
func (b *Bell) Wait(ctx context.Context, closed <-chan struct{}, settings policy.Wait, paused bool) bool {
	if ctx.Err() != nil {
		return false
	}
	select {
	case <-closed:
		return false
	default:
	}
	if settings.Mode == policy.Adaptive && !paused && b.warm.CompareAndSwap(true, false) {
		b.position.Store(uint32(Yielding))
		runtime.Gosched()
		b.yields.Add(1)
		b.position.Store(uint32(Running))
		return true
	}
	return b.block(ctx, closed, settings, paused)
}

func (b *Bell) block(ctx context.Context, closed <-chan struct{}, settings policy.Wait, paused bool) bool {
	position := Parked
	var timer *time.Timer
	var tick <-chan time.Time
	if settings.Mode == policy.Interval && !paused {
		position = IntervalWait
		timer = time.NewTimer(settings.Interval())
		tick = timer.C
		defer timer.Stop()
	}
	b.parks.Add(1)
	b.idleSince.Store(time.Now().UnixNano())
	b.position.Store(uint32(position))
	defer func() {
		b.position.Store(uint32(Running))
		b.idleSince.Store(0)
	}()
	select {
	case <-closed:
		return false
	case <-ctx.Done():
		return false
	case <-b.pending:
		b.kicks.Add(1)
		return true
	case <-tick:
		b.timers.Add(1)
		return true
	}
}
