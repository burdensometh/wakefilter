package wake

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"wakefilter/internal/policy"
)

// emptyLoop drives Bell.Wait exactly like relay Stream.Next does while the
// subscription queue stays empty: every successful Wait returns to the caller,
// which re-checks the queue and calls Wait again. The regression this guards
// against is the sticky warm flag that turned a selector change into an
// unbounded runtime.Gosched spin at ~one full CPU core.
func runEmptyLoop(b *Bell, ctx context.Context, closed <-chan struct{}, settings policy.Wait, returns *atomic.Uint64, done chan<- struct{}) {
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			if !b.Wait(ctx, closed, settings, false) {
				return
			}
			returns.Add(1)
		}
	}()
}

func TestSelectorChangedWarmPassIsOneShot(t *testing.T) {
	b := New()
	closed := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	settings := policy.Wait{Mode: policy.Adaptive, IntervalMS: 500}

	done := make(chan struct{})
	var returns atomic.Uint64
	runEmptyLoop(b, ctx, closed, settings, &returns, done)

	// Let the loop park once before arming the selector-change warm pass.
	deadline := time.Now().Add(time.Second)
	for b.Stats().Position != Parked.String() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := b.Stats().Position; got != Parked.String() {
		t.Fatalf("initial position = %q, want parked", got)
	}

	b.SelectorChanged()

	// A correct implementation performs at most the warm yield plus the token
	// wake and then blocks. The defective sticky-warm loop returns hundreds of
	// thousands of times in this window.
	time.Sleep(300 * time.Millisecond)
	if n := returns.Load(); n > 4 {
		t.Fatalf("bell spun after SelectorChanged: %d Wait returns in 300ms", n)
	}
	if y := b.Stats().Yields; y > 2 {
		t.Fatalf("warm yields not bounded: %d", y)
	}
	if got := b.Stats().Position; got != Parked.String() {
		t.Fatalf("position after selector change = %q, want parked", got)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("wait loop did not exit after context cancellation")
	}
}

func TestSignalWakesParkedBell(t *testing.T) {
	b := New()
	closed := make(chan struct{})
	ctx := context.Background()
	settings := policy.Wait{Mode: policy.Adaptive, IntervalMS: 500}

	result := make(chan bool, 1)
	go func() { result <- b.Wait(ctx, closed, settings, false) }()

	deadline := time.Now().Add(time.Second)
	for b.Stats().Position != Parked.String() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := b.Stats().Position; got != Parked.String() {
		t.Fatalf("position = %q, want parked", got)
	}

	b.Signal()
	select {
	case ok := <-result:
		if !ok {
			t.Fatal("Wait returned false after Signal")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("parked Bell did not wake within 2s")
	}
	if b.Stats().SignalWakes != 1 {
		t.Fatalf("signal wakes = %d, want 1", b.Stats().SignalWakes)
	}
}

func TestIntervalTimerWakesWithoutSignal(t *testing.T) {
	b := New()
	closed := make(chan struct{})
	ctx := context.Background()
	// Bell does not validate the 250ms minimum; a short timer keeps the test fast.
	settings := policy.Wait{Mode: policy.Interval, IntervalMS: 10}

	start := time.Now()
	ok := b.Wait(ctx, closed, settings, false)
	elapsed := time.Since(start)
	if !ok {
		t.Fatal("interval Wait returned false")
	}
	if elapsed > time.Second {
		t.Fatalf("interval wait took %v, timer did not fire promptly", elapsed)
	}
	if b.Stats().TimerWakes != 1 {
		t.Fatalf("timer wakes = %d, want 1", b.Stats().TimerWakes)
	}
}

func TestClosedChannelEndsWait(t *testing.T) {
	b := New()
	closed := make(chan struct{})
	ctx := context.Background()
	settings := policy.Wait{Mode: policy.Adaptive, IntervalMS: 500}

	result := make(chan bool, 1)
	go func() { result <- b.Wait(ctx, closed, settings, false) }()
	time.Sleep(50 * time.Millisecond)
	close(closed)
	select {
	case ok := <-result:
		if ok {
			t.Fatal("Wait returned true after closed channel")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Wait did not return after closed channel")
	}
}
