package relay

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"wakefilter/internal/journal"
	"wakefilter/internal/policy"
	"wakefilter/internal/routes"
)

func newTrialBroker(t *testing.T, mutate func(*policy.Settings)) (*Server, *journal.Store) {
	t.Helper()
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 64, MaxBytes: 1 << 20, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	settings := policy.Defaults()
	if mutate != nil {
		mutate(&settings)
	}
	broker := New(settings, ledger)
	t.Cleanup(func() {
		broker.Stop()
		_ = ledger.Close()
	})
	return broker, ledger
}

func waitForTrialStatus(t *testing.T, broker *Server, id uint64, want policy.TrialStatus, timeout time.Duration) policy.Trial {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		trial, err := broker.Trial(id)
		if err == nil && trial.Status == want {
			return trial
		}
		time.Sleep(5 * time.Millisecond)
	}
	trial, err := broker.Trial(id)
	if err != nil {
		t.Fatalf("trial %d never reached %s: %v", id, want, err)
	}
	t.Fatalf("trial %d status=%s want %s (%+v)", id, trial.Status, want, trial)
	return trial
}

func TestTrialExpiryRestoresBaseAndRecords(t *testing.T) {
	broker, _ := newTrialBroker(t, nil)

	trial, err := broker.StartTrial(policy.TrialRequest{
		ExpectedRevision: 1, Mode: policy.Interval, IntervalMS: 250,
		DurationMS: 120, Reason: "evaluate faster interval",
	})
	if err != nil || trial.ID != 1 || trial.Status != policy.TrialTrialing {
		t.Fatalf("start trial: %+v, %v", trial, err)
	}
	if got := broker.EffectiveWait(); got.Mode != policy.Interval || got.IntervalMS != 250 {
		t.Fatalf("effective wait during trial: %+v", got)
	}

	// Poll the committed revision through Policy(), which does not sweep trial
	// state: only the background reaper can append the automatic restore here.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if current := broker.Policy(); current.Number == 2 {
			if current.Wait.Mode != policy.Adaptive || current.Wait.IntervalMS != 500 {
				t.Fatalf("automatic restore wait: %+v", current.Wait)
			}
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	current := broker.Policy()
	if current.Number != 2 || current.Wait.Mode != policy.Adaptive || current.Wait.IntervalMS != 500 {
		t.Fatalf("automatic restore revision: %+v", current)
	}

	record := waitForTrialStatus(t, broker, 1, policy.TrialExpired, time.Second)
	if record.RestoredRevision != 2 || record.BaseRevision != 1 {
		t.Fatalf("expiry record: %+v", record)
	}
	history := broker.History()
	if history.Current != 2 || len(history.Revisions) != 2 {
		t.Fatalf("history after expiry: %+v", history)
	}
	restored := history.Revisions[1]
	if restored.Number != 2 || restored.TrialID != 1 || restored.Wait.Mode != policy.Adaptive {
		t.Fatalf("restore revision not linked to trial: %+v", restored)
	}
	if list := broker.TrialList(); list.Active != nil || len(list.Trials) != 1 || list.Trials[0].Status != policy.TrialExpired {
		t.Fatalf("trial list after expiry: %+v", list)
	}
	if got := broker.EffectiveWait(); got.Mode != policy.Adaptive || got.IntervalMS != 500 {
		t.Fatalf("effective wait after expiry: %+v", got)
	}
}

func TestTrialConfirmKeepsCandidateAndCancelRestores(t *testing.T) {
	broker, _ := newTrialBroker(t, nil)

	trial, err := broker.StartTrial(policy.TrialRequest{
		ExpectedRevision: 1, Mode: policy.Interval, IntervalMS: 300, DurationMS: 5000,
	})
	if err != nil {
		t.Fatal(err)
	}
	confirmed, err := broker.ConfirmTrial(trial.ID)
	if err != nil || confirmed.Status != policy.TrialConfirmed || confirmed.ConfirmedRevision != 2 {
		t.Fatalf("confirm: %+v, %v", confirmed, err)
	}
	current := broker.Policy()
	if current.Number != 2 || current.Wait.Mode != policy.Interval || current.Wait.IntervalMS != 300 || current.TrialID != 1 {
		t.Fatalf("confirmed policy: %+v", current)
	}
	if got := broker.EffectiveWait(); got != current.Wait {
		t.Fatalf("effective wait after confirm: %+v vs %+v", got, current.Wait)
	}
	if _, err := broker.ConfirmTrial(trial.ID); !errors.Is(err, policy.ErrTrialFinished) {
		t.Fatalf("double confirm: %v", err)
	}

	// A new trial is allowed once the first finished. Its base is revision 2.
	second, err := broker.StartTrial(policy.TrialRequest{
		ExpectedRevision: 2, Mode: policy.Adaptive, DurationMS: 5000,
	})
	if err != nil {
		t.Fatal(err)
	}
	cancelled, err := broker.CancelTrial(second.ID)
	if err != nil || cancelled.Status != policy.TrialCancelled || cancelled.RestoredRevision != 3 {
		t.Fatalf("cancel: %+v, %v", cancelled, err)
	}
	restored := broker.Policy()
	if restored.Number != 3 || restored.Wait.Mode != policy.Interval || restored.Wait.IntervalMS != 300 || restored.TrialID != 2 {
		t.Fatalf("cancel restore: %+v", restored)
	}
	if _, err := broker.CancelTrial(second.ID); !errors.Is(err, policy.ErrTrialFinished) {
		t.Fatalf("double cancel: %v", err)
	}
	if _, err := broker.Trial(42); !errors.Is(err, policy.ErrTrialUnknown) {
		t.Fatalf("unknown trial: %v", err)
	}
}

func TestTrialExpiryDoesNotOverwriteReplacement(t *testing.T) {
	broker, _ := newTrialBroker(t, nil)

	trial, err := broker.StartTrial(policy.TrialRequest{
		ExpectedRevision: 1, Mode: policy.Interval, IntervalMS: 250, DurationMS: 500,
		Reason: "stale candidate",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Another operator successfully replaces the committed config while the
	// trial is still running.
	replaced, err := broker.Update(policy.Change{
		Expected: 1, Mode: policy.Adaptive, IntervalMS: 1000, Reason: "other operator",
	})
	if err != nil || replaced.Number != 2 || replaced.Wait.IntervalMS != 1000 {
		t.Fatalf("concurrent replacement: %+v, %v", replaced, err)
	}

	// Let the trial deadline pass; the lifecycle must settle it as superseded
	// without appending a restore revision.
	record := waitForTrialStatus(t, broker, trial.ID, policy.TrialSuperseded, 5*time.Second)
	if record.SupersededRevision != 2 || record.RestoredRevision != 0 {
		t.Fatalf("superseded record: %+v", record)
	}

	current := broker.Policy()
	if current.Number != 2 || current.Wait.Mode != policy.Adaptive || current.Wait.IntervalMS != 1000 {
		t.Fatalf("replacement was overwritten by expired trial: %+v", current)
	}
	history := broker.History()
	if history.Current != 2 || len(history.Revisions) != 2 {
		t.Fatalf("expired trial must not add a revision: %+v", history)
	}
	if _, err := broker.ConfirmTrial(trial.ID); !errors.Is(err, policy.ErrTrialFinished) {
		t.Fatalf("superseded trial must not be confirmable: %v", err)
	}
	if got := broker.EffectiveWait(); got.IntervalMS != 1000 || got.Mode != policy.Adaptive {
		t.Fatalf("effective wait should follow replacement: %+v", got)
	}
}

func TestTrialCASAndSingleActive(t *testing.T) {
	broker, _ := newTrialBroker(t, nil)

	if _, err := broker.StartTrial(policy.TrialRequest{
		ExpectedRevision: 99, Mode: policy.Interval, DurationMS: 500,
	}); !errors.Is(err, policy.ErrConflict) {
		t.Fatalf("stale trial base: %v", err)
	}
	trial, err := broker.StartTrial(policy.TrialRequest{
		ExpectedRevision: 1, Mode: policy.Interval, IntervalMS: 250, DurationMS: 5000,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := broker.StartTrial(policy.TrialRequest{
		ExpectedRevision: 1, Mode: policy.Adaptive, DurationMS: 5000,
	}); !errors.Is(err, policy.ErrTrialActive) {
		t.Fatalf("parallel trial accepted: %v", err)
	}
	// A normal policy update still works against the committed revision while
	// a trial is active.
	if _, err := broker.Update(policy.Change{
		Expected: 1, Mode: policy.Interval, IntervalMS: 500,
	}); err != nil {
		t.Fatalf("committed update during trial: %v", err)
	}
	// The running trial still governs the effective wait until it settles.
	if got := broker.EffectiveWait(); got.IntervalMS != 250 {
		t.Fatalf("trial overlay not effective: %+v", got)
	}
	if _, err := broker.CancelTrial(trial.ID); err != nil {
		t.Fatalf("cancel: %v", err)
	}
}

func TestTrialTransitionsPreserveOrderedStream(t *testing.T) {
	broker, _ := newTrialBroker(t, func(settings *policy.Settings) {
		settings.Limits.QueueEvents = 512
		settings.Limits.QueueBytes = 4 << 20
	})

	sub, err := broker.Create(Create{
		Name:     "order",
		Selector: routes.Selector{Include: []string{"ord.**"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := broker.Attach(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sequences := make(chan uint64, 128)
	readerDone := make(chan error, 1)
	go func() {
		for {
			frame, err := stream.Next(ctx)
			if err != nil {
				readerDone <- err
				return
			}
			sequences <- frame.Event.Sequence
			stream.Result(frame.Event.Sequence, true)
		}
	}()

	publish := func(i int) uint64 {
		receipt, err := broker.Publish(routes.Input{
			Topic:   fmt.Sprintf("ord.event.%d", i),
			Payload: []byte(fmt.Sprintf(`{"i":%d}`, i)),
		})
		if err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
		return receipt.Sequence
	}
	collectNext := func(n int) []uint64 {
		got := make([]uint64, 0, n)
		deadline := time.Now().Add(15 * time.Second)
		for len(got) < n {
			select {
			case seq := <-sequences:
				got = append(got, seq)
			case <-time.After(time.Until(deadline)):
				t.Fatalf("collected %d/%d frames: %v", len(got), n, got)
			}
		}
		return got
	}

	// Phase 1: adaptive base traffic.
	expected := make([]uint64, 0, 40)
	for i := 0; i < 10; i++ {
		expected = append(expected, publish(i))
	}
	if got := collectNext(10); !equalUint64(got, expected[:10]) {
		t.Fatalf("phase 1 order: got %v want %v", got, expected[:10])
	}

	// Start a long interval trial, keep publishing, then confirm it.
	trial1, err := broker.StartTrial(policy.TrialRequest{
		ExpectedRevision: 1, Mode: policy.Interval, IntervalMS: 250, DurationMS: 3000,
		Reason: "ordering during trial",
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 10; i < 20; i++ {
		expected = append(expected, publish(i))
	}
	if got := collectNext(10); !equalUint64(got, expected[10:20]) {
		t.Fatalf("phase 2 order across trial start: got %v want %v", got, expected[10:20])
	}
	if _, err := broker.ConfirmTrial(trial1.ID); err != nil {
		t.Fatalf("confirm trial: %v", err)
	}
	for i := 20; i < 30; i++ {
		expected = append(expected, publish(i))
	}
	if got := collectNext(10); !equalUint64(got, expected[20:30]) {
		t.Fatalf("phase 3 order across confirm: got %v want %v", got, expected[20:30])
	}

	// A short trial that expires on its own while traffic continues; the
	// automatic restore must not perturb the stream or the sequence order.
	trial2, err := broker.StartTrial(policy.TrialRequest{
		ExpectedRevision: 2, Mode: policy.Interval, IntervalMS: 400, DurationMS: 250,
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 30; i < 40; i++ {
		expected = append(expected, publish(i))
	}
	if got := collectNext(10); !equalUint64(got, expected[30:40]) {
		t.Fatalf("phase 4 order across expiry: got %v want %v", got, expected[30:40])
	}
	waitForTrialStatus(t, broker, trial2.ID, policy.TrialExpired, 3*time.Second)

	// The same reader identity owns the subscription throughout: no reattach.
	view, err := broker.View(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Reader != stream.Info().Reader || stream.Info().Reader != 1 {
		t.Fatalf("reader identity changed: view=%d info=%d", view.Reader, stream.Info().Reader)
	}
	if view.Counters.Dequeued != 40 || view.Counters.Flushed != 40 {
		t.Fatalf("delivery counters: %+v", view.Counters)
	}

	cancel()
	select {
	case err := <-readerDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("reader exit: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("reader goroutine did not stop after cancel")
	}
}

func equalUint64(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
