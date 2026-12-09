package relay

import (
	"context"
	"errors"
	"testing"
	"time"

	"wakefilter/internal/journal"
	"wakefilter/internal/policy"
	"wakefilter/internal/routes"
)

func newHandoffBroker(t *testing.T) (*Server, policy.Settings) {
	t.Helper()
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 16, MaxBytes: 1 << 20, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ledger.Close() })
	settings := policy.Defaults()
	settings.Wait.Mode = policy.Interval
	settings.Wait.IntervalMS = 250
	broker := New(settings, ledger)
	t.Cleanup(broker.Stop)
	return broker, settings
}

func waitFrame(t *testing.T, stream *Stream, want uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	frame, err := stream.Next(ctx)
	if err != nil {
		t.Fatalf("next: %v", err)
	}
	if frame.Event.Sequence != want {
		t.Fatalf("got sequence %d, want %d", frame.Event.Sequence, want)
	}
	stream.Result(want, true)
}

func TestHandoffTransfersQueueInOrderOnce(t *testing.T) {
	broker, _ := newHandoffBroker(t)
	sub, err := broker.Create(Create{Selector: routes.Selector{Include: []string{"in.**"}}})
	if err != nil {
		t.Fatal(err)
	}
	old, err := broker.Attach(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	item := routes.Input{Topic: "in.one", Payload: []byte("42")}
	receipts := make([]uint64, 6)
	for i := range receipts {
		receipt, err := broker.Publish(item)
		if err != nil {
			t.Fatal(err)
		}
		receipts[i] = receipt.Sequence
	}
	// Incumbent consumes the first half.
	for _, seq := range receipts[:3] {
		waitFrame(t, old, seq)
	}

	type result struct {
		stream *Stream
		err    error
	}
	done := make(chan result, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		stream, err := broker.AttachHandoff(ctx, sub.ID, time.Second)
		done <- result{stream, err}
	}()

	select {
	case <-done:
		t.Fatal("handoff completed before incumbent released the stream")
	case <-time.After(50 * time.Millisecond):
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := old.Next(ctx); !errors.Is(err, routes.ErrHandoff) {
		t.Fatalf("incumbent Next error = %v, want ErrHandoff", err)
	}
	info, ok := old.CommitHandoff()
	if !ok {
		t.Fatal("CommitHandoff rejected while a successor was waiting")
	}
	if info.From != old.reader || info.To == info.From || info.LastSequence != receipts[2] {
		t.Fatalf("bad handoff info: %+v", info)
	}
	old.Close()

	var res result
	select {
	case res = <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("successor never attached")
	}
	if res.err != nil {
		t.Fatalf("AttachHandoff: %v", res.err)
	}
	newStream := res.stream
	defer newStream.Close()
	hand := newStream.Handoff()
	if hand == nil || hand.From != info.From || hand.To != newStream.reader ||
		hand.LastSequence != receipts[2] {
		t.Fatalf("successor open handoff info mismatch: %+v", hand)
	}
	view, err := broker.View(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Reader != newStream.reader {
		t.Fatalf("subscription reader = %d, want successor %d", view.Reader, newStream.reader)
	}
	// The successor drains the remaining queue exactly once, in order.
	for _, seq := range receipts[3:] {
		waitFrame(t, newStream, seq)
	}
	status := broker.Status()
	if status.Counters.HandoffsCompleted != 1 || status.Counters.HandoffsTimedOut != 0 ||
		status.Counters.HandoffsCancelled != 0 {
		t.Fatalf("handoff counters: %+v", status.Counters)
	}
}

func TestHandoffTimeoutKeepsIncumbent(t *testing.T) {
	broker, _ := newHandoffBroker(t)
	sub, _ := broker.Create(Create{Selector: routes.Selector{Include: []string{"in.**"}}})
	old, err := broker.Attach(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	if _, err := broker.Publish(routes.Input{Topic: "in.one", Payload: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	waitFrame(t, old, 1)

	// Keep one frame queued so the incumbent is parked in Next waiting for the
	// bell signal that a handoff or a rollback emits.
	secondReceipt, err := broker.Publish(routes.Input{Topic: "in.two", Payload: []byte("2")})
	if err != nil {
		t.Fatal(err)
	}
	oldNext := make(chan frameOrErr, 1)
	go func() {
		frame, err := old.Next(context.Background())
		oldNext <- frameOrErr{frame, err}
	}()
	time.Sleep(50 * time.Millisecond)

	handoffCtx, handoffCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer handoffCancel()
	start := time.Now()
	_, err = broker.AttachHandoff(handoffCtx, sub.ID, 200*time.Millisecond)
	if !errors.Is(err, ErrHandoffTimeout) {
		t.Fatalf("handoff error = %v, want ErrHandoffTimeout", err)
	}
	if elapsed := time.Since(start); elapsed < 150*time.Millisecond || elapsed > time.Second {
		t.Fatalf("timeout fired after %v", elapsed)
	}

	// The rollback re-signals the bell: the parked incumbent wakes, finds no
	// pending handoff, dequeues the frame and keeps its original connection.
	select {
	case res := <-oldNext:
		if res.err != nil || res.frame.Event.Sequence != secondReceipt.Sequence {
			t.Fatalf("incumbent after rollback: %+v, %v", res.frame, res.err)
		}
		old.Result(secondReceipt.Sequence, true)
	case <-time.After(2 * time.Second):
		t.Fatal("incumbent blocked after handoff timeout")
	}

	// A subsequent delivery still reaches the same reader.
	receipt, err := broker.Publish(routes.Input{Topic: "in.three", Payload: []byte("3")})
	if err != nil {
		t.Fatal(err)
	}
	waitFrame(t, old, receipt.Sequence)
	status := broker.Status()
	if status.Counters.HandoffsTimedOut != 1 || status.Counters.HandoffsCompleted != 0 {
		t.Fatalf("counters: %+v", status.Counters)
	}
}

func TestHandoffCancellationKeepsIncumbent(t *testing.T) {
	broker, _ := newHandoffBroker(t)
	sub, _ := broker.Create(Create{Selector: routes.Selector{Include: []string{"in.**"}}})
	old, err := broker.Attach(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := broker.AttachHandoff(ctx, sub.ID, 5*time.Second)
		done <- err
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled handoff error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled handoff did not return")
	}

	// Incumbent survives and keeps its reader identity.
	view, err := broker.View(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Reader != old.reader {
		t.Fatalf("reader changed to %d after cancellation", view.Reader)
	}
	receipt, err := broker.Publish(routes.Input{Topic: "in.one", Payload: []byte("1")})
	if err != nil {
		t.Fatal(err)
	}
	waitFrame(t, old, receipt.Sequence)
	if broker.Status().Counters.HandoffsCancelled != 1 {
		t.Fatal("cancelled handoff not counted")
	}

	// A later handoff must work after the rollback.
	secondDone := make(chan result1, 1)
	go func() {
		inner, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		stream, err := broker.AttachHandoff(inner, sub.ID, time.Second)
		secondDone <- result1{stream, err}
	}()
	time.Sleep(50 * time.Millisecond)
	nextCtx, nextCancel := context.WithTimeout(context.Background(), time.Second)
	defer nextCancel()
	if _, err := old.Next(nextCtx); !errors.Is(err, routes.ErrHandoff) {
		t.Fatalf("second handoff not delivered: %v", err)
	}
	if _, ok := old.CommitHandoff(); !ok {
		t.Fatal("second CommitHandoff failed")
	}
	old.Close()
	res := <-secondDone
	if res.err != nil {
		t.Fatalf("second handoff: %v", res.err)
	}
	res.stream.Close()
}

func TestConcurrentHandoffsConflict(t *testing.T) {
	broker, _ := newHandoffBroker(t)
	sub, _ := broker.Create(Create{Selector: routes.Selector{Include: []string{"in.**"}}})
	old, err := broker.Attach(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()

	first := make(chan result1, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		stream, err := broker.AttachHandoff(ctx, sub.ID, time.Second)
		first <- result1{stream, err}
	}()
	time.Sleep(50 * time.Millisecond)

	// A second handoff while one is already pending must be refused or fail;
	// it must never steal the pending slot.
	conflictCtx, conflictCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer conflictCancel()
	if _, err := broker.AttachHandoff(conflictCtx, sub.ID, 300*time.Millisecond); err == nil {
		t.Fatal("second concurrent handoff was accepted")
	} else if !errors.Is(err, routes.ErrHandoffBusy) && !errors.Is(err, ErrHandoffTimeout) {
		t.Fatalf("second handoff error = %v", err)
	}

	// The original pending handoff remains valid and completes normally.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := old.Next(ctx); !errors.Is(err, routes.ErrHandoff) {
		t.Fatalf("incumbent: %v", err)
	}
	if _, ok := old.CommitHandoff(); !ok {
		t.Fatal("CommitHandoff lost the pending successor")
	}
	old.Close()
	select {
	case res := <-first:
		if res.err != nil {
			t.Fatalf("first handoff: %v", res.err)
		}
		defer res.stream.Close()
	case <-time.After(2 * time.Second):
		t.Fatal("first handoff never completed")
	}
}

func TestHandoffWithoutIncumbentAttachesDirectly(t *testing.T) {
	broker, _ := newHandoffBroker(t)
	sub, _ := broker.Create(Create{Selector: routes.Selector{Include: []string{"in.**"}}})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	stream, err := broker.AttachHandoff(ctx, sub.ID, time.Second)
	if err != nil {
		t.Fatalf("direct handoff attach: %v", err)
	}
	defer stream.Close()
	if stream.Handoff() != nil {
		t.Fatal("direct attach must not report handoff boundary")
	}
	receipt, err := broker.Publish(routes.Input{Topic: "in.one", Payload: []byte("1")})
	if err != nil {
		t.Fatal(err)
	}
	waitFrame(t, stream, receipt.Sequence)
}

func TestHandoffAcrossRetirementWakesSuccessor(t *testing.T) {
	broker, _ := newHandoffBroker(t)
	sub, _ := broker.Create(Create{Selector: routes.Selector{Include: []string{"in.**"}}})
	old, err := broker.Attach(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err := broker.AttachHandoff(ctx, sub.ID, time.Second)
		done <- err
	}()
	time.Sleep(50 * time.Millisecond)
	if _, err := broker.Delete(sub.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, routes.ErrRetired) {
			t.Fatalf("successor error = %v, want ErrRetired", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("retirement did not wake the successor")
	}
	// The incumbent's Next also reports retirement on its parked loop.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := old.Next(ctx); !errors.Is(err, routes.ErrRetired) {
		t.Fatalf("incumbent error = %v, want ErrRetired", err)
	}
}

func TestHandoffOnPausedSubscription(t *testing.T) {
	broker, _ := newHandoffBroker(t)
	sub, _ := broker.Create(Create{Selector: routes.Selector{Include: []string{"in.**"}}})
	old, err := broker.Attach(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := broker.SetState(sub.ID, routes.Paused); err != nil {
		t.Fatal(err)
	}
	if _, err := broker.Publish(routes.Input{Topic: "in.one", Payload: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	done := make(chan *Stream, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		stream, err := broker.AttachHandoff(ctx, sub.ID, time.Second)
		if err != nil {
			t.Errorf("handoff while paused: %v", err)
			done <- nil
			return
		}
		done <- stream
	}()
	time.Sleep(50 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := old.Next(ctx); !errors.Is(err, routes.ErrHandoff) {
		t.Fatalf("paused incumbent: %v", err)
	}
	info, ok := old.CommitHandoff()
	if !ok {
		t.Fatal("CommitHandoff failed while paused")
	}
	old.Close()
	var next *Stream
	select {
	case next = <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("successor did not attach")
	}
	if next == nil {
		t.Fatal("successor failed")
	}
	defer next.Close()
	if next.Info().State != routes.Paused {
		t.Fatalf("successor state = %s, want paused", next.Info().State)
	}
	if _, err := broker.SetState(sub.ID, routes.Active); err != nil {
		t.Fatal(err)
	}
	waitFrame(t, next, 1)
	if info.LastSequence != 0 {
		t.Fatalf("boundary = %d, want 0 before any dequeue", info.LastSequence)
	}
}

func TestHandoffDoesNotDisturbOtherSubscriptions(t *testing.T) {
	broker, _ := newHandoffBroker(t)
	first, _ := broker.Create(Create{Selector: routes.Selector{Include: []string{"a.**"}}})
	second, _ := broker.Create(Create{Selector: routes.Selector{Include: []string{"b.**"}}})
	old, err := broker.Attach(first.ID)
	if err != nil {
		t.Fatal(err)
	}
	other, err := broker.Attach(second.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()

	done := make(chan *Stream, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		stream, err := broker.AttachHandoff(ctx, first.ID, time.Second)
		if err != nil {
			t.Errorf("handoff: %v", err)
			done <- nil
			return
		}
		done <- stream
	}()
	time.Sleep(50 * time.Millisecond)
	// The unrelated subscription keeps delivering throughout the handoff.
	receipt, err := broker.Publish(routes.Input{Topic: "b.one", Payload: []byte("1")})
	if err != nil {
		t.Fatal(err)
	}
	waitFrame(t, other, receipt.Sequence)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := old.Next(ctx); !errors.Is(err, routes.ErrHandoff) {
		t.Fatalf("incumbent: %v", err)
	}
	old.CommitHandoff()
	old.Close()
	select {
	case next := <-done:
		if next == nil {
			t.Fatal("handoff failed")
		}
		defer next.Close()
	case <-time.After(2 * time.Second):
		t.Fatal("handoff never completed")
	}
	receipt2, err := broker.Publish(routes.Input{Topic: "b.two", Payload: []byte("2")})
	if err != nil {
		t.Fatal(err)
	}
	waitFrame(t, other, receipt2.Sequence)
}

func TestIncumbentDeathCompletesWaitingHandoff(t *testing.T) {
	broker, _ := newHandoffBroker(t)
	sub, _ := broker.Create(Create{Selector: routes.Selector{Include: []string{"in.**"}}})
	old, err := broker.Attach(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := broker.Publish(routes.Input{Topic: "in.one", Payload: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	done := make(chan result1, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		stream, err := broker.AttachHandoff(ctx, sub.ID, time.Second)
		done <- result1{stream, err}
	}()
	time.Sleep(50 * time.Millisecond)
	old.Close() // simulates the incumbent connection breaking
	var res result1
	select {
	case res = <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handoff did not complete after incumbent death")
	}
	if res.err != nil {
		t.Fatalf("successor: %v", res.err)
	}
	defer res.stream.Close()
	waitFrame(t, res.stream, 1)
}

type result1 struct {
	stream *Stream
	err    error
}

type frameOrErr struct {
	frame routes.Frame
	err   error
}
