package relay

import (
	"errors"
	"testing"

	"wakefilter/internal/journal"
	"wakefilter/internal/policy"
	"wakefilter/internal/routes"
)

func newTestBroker(t *testing.T) *Server {
	t.Helper()
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 16, MaxBytes: 1 << 20, Sync: false})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ledger.Close() })
	broker := New(policy.Defaults(), ledger)
	t.Cleanup(broker.Stop)
	return broker
}

func pausedSelector() routes.Selector {
	return routes.Selector{Include: []string{"in.**"}}
}

func TestVersionAdvancesOnEveryActualChange(t *testing.T) {
	broker := newTestBroker(t)
	sub, err := broker.Create(Create{Selector: pausedSelector()})
	if err != nil {
		t.Fatal(err)
	}
	if sub.Version != 1 || sub.Generation != 1 {
		t.Fatalf("new subscription: version=%d generation=%d", sub.Version, sub.Generation)
	}

	paused, err := broker.SetState(sub.ID, SetState{State: routes.Paused})
	if err != nil {
		t.Fatal(err)
	}
	if paused.Version != 2 || paused.State != routes.Paused {
		t.Fatalf("pause: %+v", paused.View)
	}

	// A repeated no-op transition must not advance the version.
	repeated, err := broker.SetState(sub.ID, SetState{State: routes.Paused})
	if err != nil {
		t.Fatal(err)
	}
	if repeated.Version != 2 {
		t.Fatalf("no-op pause advanced version: %d", repeated.Version)
	}

	resumed, err := broker.SetState(sub.ID, SetState{State: routes.Active})
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Version != 3 {
		t.Fatalf("resume: version=%d", resumed.Version)
	}

	replaced, err := broker.Replace(sub.ID, Replace{
		Expected: 1, Selector: routes.Selector{Include: []string{"out.**"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if replaced.Version != 4 || replaced.Generation != 2 {
		t.Fatalf("selector replace: version=%d generation=%d", replaced.Version, replaced.Generation)
	}

	retired, err := broker.Delete(sub.ID, Retire{})
	if err != nil {
		t.Fatal(err)
	}
	if retired.Version != 5 || retired.State != routes.Retired {
		t.Fatalf("retire: version=%d state=%s", retired.Version, retired.State)
	}
}

func TestStaleExpectedVersionIsRejectedWithoutStateChange(t *testing.T) {
	broker := newTestBroker(t)
	sub, err := broker.Create(Create{Selector: pausedSelector()})
	if err != nil {
		t.Fatal(err)
	}

	// Operator B changes the selector while A holds version 1.
	newer, err := broker.Replace(sub.ID, Replace{
		Expected: 1, Selector: routes.Selector{Include: []string{"other.**"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if newer.Version != 2 {
		t.Fatalf("version after replace: %d", newer.Version)
	}

	// A's prepared pause arrives late and must be rejected.
	_, err = broker.SetState(sub.ID, SetState{ExpectedVersion: 1, State: routes.Paused})
	if !errors.Is(err, routes.ErrVersion) {
		t.Fatalf("stale pause: %v", err)
	}
	view, err := broker.View(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Version != 2 || view.State != routes.Active {
		t.Fatalf("stale pause changed state: %+v", view.View)
	}

	// Late resume and delete requests share the same fate.
	_, err = broker.SetState(sub.ID, SetState{ExpectedVersion: 1, State: routes.Active})
	if !errors.Is(err, routes.ErrVersion) {
		t.Fatalf("stale resume: %v", err)
	}
	_, err = broker.Delete(sub.ID, Retire{ExpectedVersion: 1})
	if !errors.Is(err, routes.ErrVersion) {
		t.Fatalf("stale delete: %v", err)
	}
	view, err = broker.View(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Version != 2 || view.State != routes.Active {
		t.Fatalf("stale delete changed state: %+v", view.View)
	}

	// A refreshes its view; a request based on the current version succeeds.
	paused, err := broker.SetState(sub.ID, SetState{ExpectedVersion: 2, State: routes.Paused})
	if err != nil {
		t.Fatal(err)
	}
	if paused.Version != 3 {
		t.Fatalf("fresh pause: version=%d", paused.Version)
	}
}

func TestPauseThenResumeInvalidatesPreparedRequests(t *testing.T) {
	broker := newTestBroker(t)
	sub, err := broker.Create(Create{Selector: pausedSelector()})
	if err != nil {
		t.Fatal(err)
	}

	paused, err := broker.SetState(sub.ID, SetState{ExpectedVersion: 1, State: routes.Paused})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := broker.SetState(sub.ID, SetState{ExpectedVersion: paused.Version, State: routes.Active}); err != nil {
		t.Fatal(err)
	}

	// The pause request prepared against the paused state now targets a
	// superseded version and cannot pause the subscription a second time.
	_, err = broker.SetState(sub.ID, SetState{ExpectedVersion: paused.Version, State: routes.Paused})
	if !errors.Is(err, routes.ErrVersion) {
		t.Fatalf("post-resume pause: %v", err)
	}
	view, err := broker.View(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.State != routes.Active {
		t.Fatalf("subscription ended %s", view.State)
	}
}

func TestSelectorGenerationConflictAlsoRejects(t *testing.T) {
	broker := newTestBroker(t)
	sub, err := broker.Create(Create{Selector: pausedSelector()})
	if err != nil {
		t.Fatal(err)
	}
	first := routes.Selector{Include: []string{"a.**"}}
	second := routes.Selector{Include: []string{"b.**"}}
	if _, err := broker.Replace(sub.ID, Replace{Expected: 1, Selector: first}); err != nil {
		t.Fatal(err)
	}
	_, err = broker.Replace(sub.ID, Replace{Expected: 1, Selector: second})
	if !errors.Is(err, routes.ErrGeneration) {
		t.Fatalf("stale generation: %v", err)
	}
	view, err := broker.View(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Generation != 2 || view.Version != 2 {
		t.Fatalf("failed replacement changed state: %+v", view.View)
	}
}

func TestIdempotentStateChangeReplaysOriginalResult(t *testing.T) {
	broker := newTestBroker(t)
	sub, err := broker.Create(Create{Selector: pausedSelector()})
	if err != nil {
		t.Fatal(err)
	}

	first, err := broker.SetState(sub.ID, SetState{RequestID: "op-1", State: routes.Paused})
	if err != nil {
		t.Fatal(err)
	}
	if first.Version != 2 {
		t.Fatalf("first pause: version=%d", first.Version)
	}

	// Another operator resumes the subscription in between.
	if _, err := broker.SetState(sub.ID, SetState{State: routes.Active}); err != nil {
		t.Fatal(err)
	}

	// Retrying the completed pause returns its original result and does not
	// pause again, so no second state change occurs.
	replay, err := broker.SetState(sub.ID, SetState{RequestID: "op-1", State: routes.Paused})
	if err != nil {
		t.Fatal(err)
	}
	if replay.Version != first.Version || replay.State != routes.Paused {
		t.Fatalf("replay result %+v, original %+v", replay.View, first.View)
	}
	view, err := broker.View(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.State != routes.Active || view.Version != 3 {
		t.Fatalf("replay produced a state change: %+v", view.View)
	}
}

func TestIdempotentDeleteReplaysAfterRetirement(t *testing.T) {
	broker := newTestBroker(t)
	sub, err := broker.Create(Create{Selector: pausedSelector()})
	if err != nil {
		t.Fatal(err)
	}
	first, err := broker.Delete(sub.ID, Retire{RequestID: "del-1", ExpectedVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	if first.State != routes.Retired {
		t.Fatalf("delete result: %+v", first.View)
	}

	// The subscription is gone from the live registry.
	if _, err := broker.View(sub.ID); !errors.Is(err, routes.ErrUnknown) {
		t.Fatalf("retired view: %v", err)
	}

	// A retry returns the original retirement result instead of "not found".
	replay, err := broker.Delete(sub.ID, Retire{RequestID: "del-1"})
	if err != nil {
		t.Fatal(err)
	}
	if replay.ID != first.ID || replay.State != routes.Retired || replay.Version != first.Version {
		t.Fatalf("delete replay: %+v original: %+v", replay.View, first.View)
	}

	// A different request on the retired subscription is still not found.
	if _, err := broker.Delete(sub.ID, Retire{RequestID: "del-2"}); !errors.Is(err, routes.ErrUnknown) {
		t.Fatalf("fresh delete after retirement: %v", err)
	}
}

func TestIdempotentSelectorReplay(t *testing.T) {
	broker := newTestBroker(t)
	sub, err := broker.Create(Create{Selector: pausedSelector()})
	if err != nil {
		t.Fatal(err)
	}
	selector := routes.Selector{Include: []string{"a.**"}}
	first, err := broker.Replace(sub.ID, Replace{RequestID: "sel-1", Expected: 1, Selector: selector})
	if err != nil {
		t.Fatal(err)
	}
	// A second, different replacement lands before the retry.
	if _, err := broker.Replace(sub.ID, Replace{Expected: 2, Selector: routes.Selector{Include: []string{"b.**"}}}); err != nil {
		t.Fatal(err)
	}
	replay, err := broker.Replace(sub.ID, Replace{RequestID: "sel-1", Expected: 1, Selector: selector})
	if err != nil {
		t.Fatal(err)
	}
	if replay.Generation != first.Generation || replay.Version != first.Version {
		t.Fatalf("selector replay: %+v original: %+v", replay.View, first.View)
	}
	view, err := broker.View(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Generation != 3 || view.Version != 3 {
		t.Fatalf("replay applied another generation: %+v", view.View)
	}
}

func TestReusedRequestIDWithDifferentBodyRejected(t *testing.T) {
	broker := newTestBroker(t)
	sub, err := broker.Create(Create{Selector: pausedSelector()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := broker.SetState(sub.ID, SetState{RequestID: "op-9", State: routes.Paused}); err != nil {
		t.Fatal(err)
	}
	_, err = broker.SetState(sub.ID, SetState{RequestID: "op-9", State: routes.Active})
	if !errors.Is(err, ErrInput) {
		t.Fatalf("reused request_id: %v", err)
	}
	view, err := broker.View(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.State != routes.Paused {
		t.Fatalf("conflicting replay changed state: %s", view.State)
	}
}

func TestRequestIDValidation(t *testing.T) {
	broker := newTestBroker(t)
	sub, err := broker.Create(Create{Selector: pausedSelector()})
	if err != nil {
		t.Fatal(err)
	}
	long := make([]byte, maxRequestID+1)
	for i := range long {
		long[i] = 'x'
	}
	if _, err := broker.SetState(sub.ID, SetState{RequestID: string(long), State: routes.Paused}); !errors.Is(err, ErrInput) {
		t.Fatalf("oversized request_id: %v", err)
	}
}

func TestConflictingRequestNeverBumpsVersion(t *testing.T) {
	broker := newTestBroker(t)
	sub, err := broker.Create(Create{Selector: pausedSelector()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := broker.SetState(sub.ID, SetState{State: routes.Paused}); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		if _, err := broker.SetState(sub.ID, SetState{ExpectedVersion: 1, State: routes.Active}); !errors.Is(err, routes.ErrVersion) {
			t.Fatal("expected version conflict")
		}
	}
	view, err := broker.View(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Version != 2 {
		t.Fatalf("conflicts advanced version: %d", view.Version)
	}
}
