package relay

import (
	"context"
	"testing"
	"time"

	"wakefilter/internal/journal"
	"wakefilter/internal/policy"
	"wakefilter/internal/routes"
)

// startCollectingReader drives Stream.Next in a goroutine exactly like the
// wire stream handler does and forwards every frame to the returned channel.
func startCollectingReader(t *testing.T, stream *Stream) (context.CancelFunc, <-chan routes.Frame, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	frames := make(chan routes.Frame, 64)
	errs := make(chan error, 1)
	go func() {
		for {
			frame, err := stream.Next(ctx)
			if err != nil {
				errs <- err
				return
			}
			stream.Result(frame.Event.Sequence, true)
			select {
			case frames <- frame:
			case <-ctx.Done():
				return
			}
		}
	}()
	return cancel, frames, errs
}

func waitWakePosition(t *testing.T, broker *Server, id uint64, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last Subscription
	for time.Now().Before(deadline) {
		view, err := broker.View(id)
		if err != nil {
			t.Fatal(err)
		}
		last = view
		if view.Wake.Position == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("wake position never reached %q (last=%q yields=%d signals=%d)",
		want, last.Wake.Position, last.Wake.Yields, last.Wake.Signals)
}

// TestAdaptiveResumeDeliversRetainedBacklog is the regression for the lost
// resume wake: in adaptive mode a paused subscription accumulates receipted
// frames with no timer armed. Resuming must kick the parked reader and drain
// the backlog once, in admission order. The old signalStateChange suppression
// left the reader parked forever and the collector timed out.
func TestAdaptiveResumeDeliversRetainedBacklog(t *testing.T) {
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 64, MaxBytes: 1 << 20, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	settings := policy.Defaults() // adaptive wait, 500ms interval default
	broker := New(settings, ledger)
	defer broker.Stop()

	sub, err := broker.Create(Create{Selector: routes.Selector{Include: []string{"resume.**"}}})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := broker.Attach(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	cancel, frames, errs := startCollectingReader(t, stream)
	defer cancel()

	waitWakePosition(t, broker, sub.ID, "parked", time.Second)

	if _, err := broker.SetState(sub.ID, routes.Paused); err != nil {
		t.Fatal(err)
	}
	const count = 12
	want := make([]uint64, 0, count)
	for i := 0; i < count; i++ {
		receipt, err := broker.Publish(routes.Input{
			Topic:   "resume.item",
			Payload: []byte(`{"i":` + itoa(i) + `}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, receipt.Sequence)
	}

	if _, err := broker.SetState(sub.ID, routes.Active); err != nil {
		t.Fatal(err)
	}

	ctx, timeoutCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer timeoutCancel()
	got := make([]uint64, 0, count)
	for i := 0; i < count; i++ {
		select {
		case frame := <-frames:
			got = append(got, frame.Event.Sequence)
			if frame.Generation != 1 {
				t.Fatalf("frame %d generation = %d, want 1", i, frame.Generation)
			}
		case err := <-errs:
			t.Fatalf("reader exited before backlog drain: %v", err)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for frame %d/%d; got=%v", i, count, got)
		}
	}
	for i, seq := range want {
		if got[i] != seq {
			t.Fatalf("backlog order at %d: got seq %d, want %d (full got=%v)", i, got[i], seq, got)
		}
	}

	// The reader must settle back into a parked adaptive wait with no spin.
	waitWakePosition(t, broker, sub.ID, "parked", time.Second)
	view, err := broker.View(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Wake.Yields != 0 {
		t.Fatalf("resume path must not arm the warm yield; yields=%d", view.Wake.Yields)
	}

	// No duplicate or trailing frame.
	select {
	case frame := <-frames:
		t.Fatalf("unexpected extra frame after drain: seq=%d", frame.Event.Sequence)
	case <-time.After(150 * time.Millisecond):
	}
	cancel()
	select {
	case <-errs:
	case <-time.After(time.Second):
	}
}

// TestSelectorChangeDoesNotSpin guards the CPU regression: after replacing a
// selector on an idle adaptive subscription the reader gets exactly one warm
// yield pass and then parks; the sticky-warm implementation spun here at
// ~10^6 Gosched iterations per second.
func TestSelectorChangeDoesNotSpin(t *testing.T) {
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 16, MaxBytes: 1 << 20, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	broker := New(policy.Defaults(), ledger)
	defer broker.Stop()

	sub, err := broker.Create(Create{Selector: routes.Selector{Include: []string{"spin.old.**"}}})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := broker.Attach(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	cancel, frames, errs := startCollectingReader(t, stream)
	defer cancel()

	waitWakePosition(t, broker, sub.ID, "parked", time.Second)

	if _, err := broker.Replace(sub.ID, Replace{
		Expected: 1,
		Selector: routes.Selector{Include: []string{"spin.new.**"}},
	}); err != nil {
		t.Fatal(err)
	}

	// Give any spin time to accumulate. The fixed implementation settles
	// quickly; the defective one keeps incrementing yields without bound.
	time.Sleep(300 * time.Millisecond)
	view, err := broker.View(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Wake.Yields > 2 {
		t.Fatalf("selector change caused unbounded warm spin: yields=%d", view.Wake.Yields)
	}
	waitWakePosition(t, broker, sub.ID, "parked", time.Second)

	// A publication matching the new selector still reaches the reader.
	receipt, err := broker.Publish(routes.Input{Topic: "spin.new.event", Payload: []byte(`{"ok":true}`)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, timeoutCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer timeoutCancel()
	select {
	case frame := <-frames:
		if frame.Event.Sequence != receipt.Sequence || frame.Generation != 2 {
			t.Fatalf("post-change frame = seq %d gen %d, want seq %d gen 2",
				frame.Event.Sequence, frame.Generation, receipt.Sequence)
		}
	case err := <-errs:
		t.Fatalf("reader error after selector change: %v", err)
	case <-ctx.Done():
		t.Fatal("post-selector publication was not delivered")
	}

	cancel()
	select {
	case <-errs:
	case <-time.After(time.Second):
	}
}

// TestPolicyRoundTripKeepsReaderLive exercises requirement 3 at unit level:
// switching adaptive -> interval -> adaptive through the policy store and
// notifying bells must not disrupt the attached reader, and events keep
// flowing through both modes.
func TestPolicyRoundTripKeepsReaderLive(t *testing.T) {
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 16, MaxBytes: 1 << 20, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	broker := New(policy.Defaults(), ledger)
	defer broker.Stop()

	sub, err := broker.Create(Create{Selector: routes.Selector{Include: []string{"pol.**"}}})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := broker.Attach(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	cancel, frames, errs := startCollectingReader(t, stream)
	defer cancel()
	waitWakePosition(t, broker, sub.ID, "parked", time.Second)

	rev := broker.Policy().Number
	if _, err := broker.Update(policy.Change{Expected: rev, Mode: policy.Interval, IntervalMS: 250}); err != nil {
		t.Fatal(err)
	}
	// Interval mode delivers via the 250ms timer even without a publish signal.
	receipt1, err := broker.Publish(routes.Input{Topic: "pol.one", Payload: []byte(`{"n":1}`)})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case frame := <-frames:
		if frame.Event.Sequence != receipt1.Sequence {
			t.Fatalf("interval delivery seq=%d want %d", frame.Event.Sequence, receipt1.Sequence)
		}
	case err := <-errs:
		t.Fatalf("reader error in interval mode: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("interval mode did not deliver within two timer periods")
	}

	current := broker.Policy().Number
	if _, err := broker.Update(policy.Change{Expected: current, Mode: policy.Adaptive}); err != nil {
		t.Fatal(err)
	}
	receipt2, err := broker.Publish(routes.Input{Topic: "pol.two", Payload: []byte(`{"n":2}`)})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case frame := <-frames:
		if frame.Event.Sequence != receipt2.Sequence {
			t.Fatalf("adaptive delivery seq=%d want %d", frame.Event.Sequence, receipt2.Sequence)
		}
	case err := <-errs:
		t.Fatalf("reader error after return to adaptive: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("adaptive mode after round trip did not deliver")
	}
	waitWakePosition(t, broker, sub.ID, "parked", time.Second)
	cancel()
	select {
	case <-errs:
	case <-time.After(time.Second):
	}
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var buf [20]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(buf[pos:])
}
