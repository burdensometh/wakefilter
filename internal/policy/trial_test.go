package policy

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func trialBase() Revision {
	return NewStore(Defaults().Wait, time.Unix(1000, 0)).Current()
}

func TestTrialRequestValidation(t *testing.T) {
	base := trialBase()

	if _, err := (TrialRequest{Mode: Interval, DurationMS: 500}).Validate(base); err == nil {
		t.Fatal("missing expected revision must be rejected")
	} else {
		var invalid *Invalid
		if !errors.As(err, &invalid) || invalid.Field != "expected_revision" {
			t.Fatalf("missing expected revision must be an invalid field error, got %v", err)
		}
	}
	stale := TrialRequest{ExpectedRevision: 99, Mode: Interval, IntervalMS: 250, DurationMS: 500}
	if _, err := stale.Validate(base); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale base must conflict, got %v", err)
	}
	for _, duration := range []int{0, MinTrialDurationMS - 1, MaxTrialDurationMS + 1, -5} {
		req := TrialRequest{ExpectedRevision: base.Number, Mode: Interval, IntervalMS: 250, DurationMS: duration}
		if _, err := req.Validate(base); err == nil {
			t.Errorf("duration %d accepted", duration)
		}
	}
	badMode := TrialRequest{ExpectedRevision: base.Number, Mode: "spin", DurationMS: 500}
	if _, err := badMode.Validate(base); err == nil {
		t.Fatal("bad mode accepted")
	}
	badInterval := TrialRequest{ExpectedRevision: base.Number, Mode: Interval, IntervalMS: 10, DurationMS: 500}
	if _, err := badInterval.Validate(base); err == nil {
		t.Fatal("interval below range accepted")
	}
	longReason := TrialRequest{ExpectedRevision: base.Number, Mode: Adaptive, DurationMS: 500, Reason: strings.Repeat("x", 257)}
	if _, err := longReason.Validate(base); err == nil {
		t.Fatal("oversized reason accepted")
	}

	// A zero interval inherits the base interval.
	req := TrialRequest{ExpectedRevision: base.Number, Mode: Interval, DurationMS: 1000}
	candidate, err := req.Validate(base)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.IntervalMS != base.Wait.IntervalMS {
		t.Fatalf("zero interval did not inherit base: %+v", candidate)
	}
}

func TestTrialBookStartAndSingleActive(t *testing.T) {
	book := NewTrialBook()
	base := trialBase()
	now := time.Unix(3000, 0)
	first, err := book.Start(TrialRequest{
		ExpectedRevision: base.Number, Mode: Interval, IntervalMS: 250, DurationMS: 1000, Reason: "probe",
	}, base, now)
	if err != nil || first.ID != 1 || first.Status != TrialTrialing {
		t.Fatalf("start: %+v, %v", first, err)
	}
	if !first.DeadlineAt.Equal(now.Add(time.Second)) {
		t.Fatalf("deadline %s", first.DeadlineAt)
	}
	if !first.RunningAt(now.Add(time.Millisecond)) {
		t.Fatal("trial should be running inside its window")
	}
	if first.RunningAt(now.Add(time.Second)) {
		t.Fatal("trial must not be running at its deadline")
	}
	if _, err := book.Start(TrialRequest{
		ExpectedRevision: base.Number, Mode: Adaptive, DurationMS: 1000,
	}, base, now.Add(time.Millisecond)); !errors.Is(err, ErrTrialActive) {
		t.Fatalf("second concurrent trial: %v", err)
	}
	if active, ok := book.Active(); !ok || active.ID != 1 {
		t.Fatalf("active: %+v ok=%v", active, ok)
	}
	if due := book.Due(now.Add(999 * time.Millisecond)); due != nil {
		t.Fatal("trial due before deadline")
	}
	if due := book.Due(now.Add(time.Second)); len(due) != 1 || due[0].ID != 1 {
		t.Fatalf("due at deadline: %+v", due)
	}
}

func TestTrialBookOutcomes(t *testing.T) {
	book := NewTrialBook()
	base := trialBase()
	now := time.Unix(4000, 0)
	trial, err := book.Start(TrialRequest{
		ExpectedRevision: base.Number, Mode: Interval, IntervalMS: 300, DurationMS: 500,
	}, base, now)
	if err != nil {
		t.Fatal(err)
	}

	confirmed, err := book.MarkConfirmed(trial.ID, now.Add(100*time.Millisecond), 2)
	if err != nil || confirmed.Status != TrialConfirmed || confirmed.ConfirmedRevision != 2 {
		t.Fatalf("confirm: %+v %v", confirmed, err)
	}
	if _, ok := book.Active(); ok {
		t.Fatal("active trial remains after confirm")
	}
	if _, err := book.MarkConfirmed(trial.ID, now.Add(200*time.Millisecond), 3); !errors.Is(err, ErrTrialFinished) {
		t.Fatalf("double confirm: %v", err)
	}
	if _, err := book.Get(999); !errors.Is(err, ErrTrialUnknown) {
		t.Fatalf("unknown get: %v", err)
	}

	// A second trial can run and expire with a restore revision.
	second, err := book.Start(TrialRequest{
		ExpectedRevision: 2, Mode: Adaptive, DurationMS: 200,
	}, Revision{Number: 2, Wait: Wait{Mode: Interval, IntervalMS: 300}}, now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	expired, err := book.MarkExpired(second.ID, now.Add(1200*time.Millisecond), 3)
	if err != nil || expired.Status != TrialExpired || expired.RestoredRevision != 3 {
		t.Fatalf("expire: %+v %v", expired, err)
	}
	list := book.List()
	if list.Active != nil || len(list.Trials) != 2 || list.Trials[0].ID != 2 || list.Trials[1].ID != 1 {
		t.Fatalf("list order/contents: %+v", list)
	}
	got, err := book.Get(1)
	if err != nil || got.Status != TrialConfirmed {
		t.Fatalf("get record: %+v %v", got, err)
	}

	// Superseded and cancelled transitions.
	third, err := book.Start(TrialRequest{
		ExpectedRevision: 3, Mode: Interval, IntervalMS: 400, DurationMS: 200,
	}, Revision{Number: 3, Wait: Wait{Mode: Adaptive, IntervalMS: 500}}, now.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	superseded, err := book.MarkSuperseded(third.ID, now.Add(2200*time.Millisecond), 4)
	if err != nil || superseded.Status != TrialSuperseded || superseded.SupersededRevision != 4 {
		t.Fatalf("supersede: %+v %v", superseded, err)
	}
	fourth, err := book.Start(TrialRequest{
		ExpectedRevision: 4, Mode: Interval, IntervalMS: 250, DurationMS: 5000,
	}, Revision{Number: 4, Wait: Wait{Mode: Adaptive, IntervalMS: 500}}, now.Add(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	cancelled, err := book.MarkCancelled(fourth.ID, now.Add(3100*time.Millisecond), 5)
	if err != nil || cancelled.Status != TrialCancelled || cancelled.RestoredRevision != 5 {
		t.Fatalf("cancel: %+v %v", cancelled, err)
	}
}

func TestTrialRequestStrictJSON(t *testing.T) {
	raw := `{"expected_revision":7,"mode":"interval","interval_ms":250,"duration_ms":1500,"reason":"probe"}`
	var request TrialRequest
	if err := DecodeObject([]byte(raw), &request); err != nil {
		t.Fatalf("canonical decode: %v", err)
	}
	if request.ExpectedRevision != 7 || request.Mode != Interval || request.IntervalMS != 250 || request.DurationMS != 1500 {
		t.Fatalf("decoded request: %+v", request)
	}
	base := Revision{Number: 7, Wait: Defaults().Wait}
	candidate, err := request.Validate(base)
	if err != nil || candidate.IntervalMS != 250 {
		t.Fatalf("validate: %+v %v", candidate, err)
	}

	// Unknown fields and duplicate keys remain rejected at the boundary.
	for _, input := range []string{
		`{"expected_revision":1,"mode":"adaptive","duration_ms":500,"bogus":true}`,
		`{"expected_revision":1,"mode":"adaptive","duration_ms":500,"duration_ms":600}`,
		`{"expected_revision":1,"mode":"adaptive","duration_ms":500} trailing`,
	} {
		if err := DecodeObject([]byte(input), &request); err == nil {
			t.Errorf("accepted invalid trial JSON %s", input)
		}
	}

	// Trial records marshal with stable JSON field names.
	trial := Trial{ID: 3, Status: TrialTrialing, BaseRevision: 1, Mode: Interval, IntervalMS: 250, DurationMS: 500, StartedAt: time.Unix(1, 0)}
	data, err := json.Marshal(trial)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"id":3`, `"status":"trialing"`, `"base_revision":1`, `"mode":"interval"`, `"duration_ms":500`} {
		if !strings.Contains(string(data), key) {
			t.Errorf("marshaled trial missing %s: %s", key, data)
		}
	}
}

func TestTrialHistoryBounded(t *testing.T) {
	book := NewTrialBook()
	base := trialBase()
	now := time.Unix(5000, 0)
	for i := uint64(1); i <= trialHistoryLimit+10; i++ {
		trial, err := book.Start(TrialRequest{
			ExpectedRevision: i, Mode: Adaptive, DurationMS: 100,
		}, Revision{Number: i, Wait: base.Wait}, now.Add(time.Duration(i)*time.Second))
		if err != nil {
			t.Fatalf("start %d: %v", i, err)
		}
		if _, err := book.MarkConfirmed(trial.ID, now.Add(time.Duration(i)*time.Second+1), i+1); err != nil {
			t.Fatalf("finish %d: %v", i, err)
		}
	}
	list := book.List()
	if len(list.Trials) != trialHistoryLimit {
		t.Fatalf("retained %d records, want %d", len(list.Trials), trialHistoryLimit)
	}
	if list.Trials[0].ID != trialHistoryLimit+10 || list.Trials[len(list.Trials)-1].ID != 11 {
		t.Fatalf("retention window ids: newest=%d oldest=%d", list.Trials[0].ID, list.Trials[len(list.Trials)-1].ID)
	}
}
