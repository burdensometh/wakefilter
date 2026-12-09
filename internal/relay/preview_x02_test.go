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

// These tests exercise the preview-binding commit contract added for the
// batch preview/subscription-drift task. Symbol names carry the task prefix so
// they cannot collide with externally supplied test files in the package.

func x02Broker(t *testing.T, tune func(*policy.Settings)) (*Server, *journal.Store) {
	t.Helper()
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 64, MaxBytes: 1 << 20, Sync: true})
	if err != nil {
		t.Fatalf("open journal: %v", err)
	}
	t.Cleanup(func() { _ = ledger.Close() })
	settings := policy.Defaults()
	settings.Wait.Mode = policy.Interval
	settings.Wait.IntervalMS = 250
	if tune != nil {
		tune(&settings)
	}
	broker := New(settings, ledger)
	t.Cleanup(broker.Stop)
	return broker, ledger
}

func x02Input(topic, payload string) routes.Input {
	return routes.Input{Topic: topic, Payload: []byte(payload)}
}

func x02PreviewOne(t *testing.T, broker *Server, topic string) BatchPlan {
	t.Helper()
	plan, err := broker.PreviewBatch(BatchRequest{Events: []routes.Input{x02Input(topic, `{"n":1}`)}})
	if err != nil {
		t.Fatalf("preview: %v", err)
	}
	if !plan.Bindable || plan.PreviewID == "" {
		t.Fatalf("expected bindable ticket, got %+v", plan)
	}
	return plan
}

func x02PreviewError(t *testing.T, err error) *PreviewError {
	t.Helper()
	var denied *PreviewError
	if !errors.As(err, &denied) {
		t.Fatalf("expected *PreviewError, got %T: %v", err, err)
	}
	return denied
}

func TestX02BoundCommitDeliversPreviewPlanInOrder(t *testing.T) {
	broker, _ := x02Broker(t, nil)
	sub, err := broker.Create(Create{Name: "north", Selector: routes.Selector{Include: []string{"sensor.north.**"}}})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := broker.Attach(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(reader.Close)

	batch := BatchRequest{Events: []routes.Input{
		x02Input("sensor.north.temp", `{"c":19}`),
		x02Input("sensor.north.humidity", `{"h":40}`),
	}}
	plan, err := broker.PreviewBatch(batch)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Items) != 2 {
		t.Fatalf("items = %d, want 2", len(plan.Items))
	}
	for i, item := range plan.Items {
		if item.Targets != 1 || len(item.Bindings) != 1 {
			t.Fatalf("item %d bindings: %+v", i, item)
		}
		binding := item.Bindings[0]
		if binding.Subscription != sub.ID || binding.Generation != 1 {
			t.Fatalf("item %d binding = %+v, want sub %d gen 1", i, binding, sub.ID)
		}
	}

	// Token-only commit: the server commits the exact previewed content.
	receipt, err := broker.CommitBatch(CommitBatchRequest{PreviewID: plan.PreviewID})
	if err != nil {
		t.Fatalf("bound commit: %v", err)
	}
	if receipt.FirstSequence != 1 || receipt.LastSequence != 2 || len(receipt.Receipts) != 2 {
		t.Fatalf("bad receipt range: %+v", receipt)
	}
	if receipt.Revision != 1 {
		t.Fatalf("policy revision = %d, want 1", receipt.Revision)
	}
	if newest := broker.Status().Journal.Bounds.Newest; newest != 2 {
		t.Fatalf("journal newest = %d, want 2", newest)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for i, wantSeq := range []uint64{1, 2} {
		frame, err := reader.Next(ctx)
		if err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
		if frame.Event.Sequence != wantSeq || frame.Generation != 1 {
			t.Fatalf("frame %d = seq %d gen %d, want seq %d gen 1", i, frame.Event.Sequence, frame.Generation, wantSeq)
		}
		if frame.Event.Topic != batch.Events[i].Topic {
			t.Fatalf("frame order topic = %q, want %q", frame.Event.Topic, batch.Events[i].Topic)
		}
		reader.Result(frame.Event.Sequence, true)
	}

	// The ticket is single-use.
	if _, err := broker.CommitBatch(CommitBatchRequest{PreviewID: plan.PreviewID}); !errors.As(err, new(*PreviewError)) {
		t.Fatalf("repeat commit should be an unknown preview, got %v", err)
	} else {
		denied := x02PreviewError(t, err)
		if denied.Code != PreviewUnknown {
			t.Fatalf("repeat code = %q, want %q", denied.Code, PreviewUnknown)
		}
	}
}

func TestX02GenerationChangeRejectsWholeBatchWithoutSideEffects(t *testing.T) {
	broker, _ := x02Broker(t, nil)
	sub, err := broker.Create(Create{Selector: routes.Selector{Include: []string{"in.**"}}})
	if err != nil {
		t.Fatal(err)
	}
	batch := BatchRequest{Events: []routes.Input{
		x02Input("in.a", `{"i":1}`),
		x02Input("in.b", `{"i":2}`),
	}}
	plan, err := broker.PreviewBatch(batch)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := broker.Replace(sub.ID, Replace{
		Expected: 1,
		Selector: routes.Selector{Include: []string{"in.**", "extra.**"}},
	}); err != nil {
		t.Fatal(err)
	}

	_, err = broker.CommitBatch(CommitBatchRequest{PreviewID: plan.PreviewID, Events: batch.Events})
	denied := x02PreviewError(t, err)
	if denied.Code != PreviewChanged {
		t.Fatalf("code = %q, want %q (err %v)", denied.Code, PreviewChanged, err)
	}
	details, ok := denied.Details.(map[string]any)
	if !ok {
		t.Fatalf("details = %T", denied.Details)
	}
	items, ok := details["items"].([]ItemChange)
	if !ok || len(items) != 2 {
		t.Fatalf("expected two item changes, got %+v", details["items"])
	}
	for _, change := range items {
		if len(change.Changes) != 1 || change.Changes[0].Change != "generation_changed" {
			t.Fatalf("unexpected changes for item %d: %+v", change.Index, change.Changes)
		}
		target := change.Changes[0]
		if target.Subscription != sub.ID || target.ExpectedGeneration != 1 || target.ActualGeneration != 2 {
			t.Fatalf("bad generation diff: %+v", target)
		}
	}
	if newest := broker.Status().Journal.Bounds.Newest; newest != 0 {
		t.Fatalf("rejected batch consumed sequences: newest=%d", newest)
	}
	view, err := broker.View(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Queue.Events != 0 {
		t.Fatalf("rejected batch enqueued %d frames", view.Queue.Events)
	}
	if broker.Status().Counters.PreviewStale != 1 {
		t.Fatalf("preview_stale counter = %d", broker.Status().Counters.PreviewStale)
	}
}

func TestX02SameMatchCountDifferentTargetsRejected(t *testing.T) {
	broker, _ := x02Broker(t, nil)
	swap1, err := broker.Create(Create{Selector: routes.Selector{Include: []string{"swap.one"}}})
	if err != nil {
		t.Fatal(err)
	}
	swap2, err := broker.Create(Create{Selector: routes.Selector{Include: []string{"swap.**"}}})
	if err != nil {
		t.Fatal(err)
	}
	plan := x02PreviewOne(t, broker, "swap.one")
	bindingIDs := []uint64{plan.Items[0].Bindings[0].Subscription, plan.Items[0].Bindings[1].Subscription}
	if bindingIDs[0] != swap1.ID || bindingIDs[1] != swap2.ID {
		t.Fatalf("preview bindings = %v, want [%d %d]", bindingIDs, swap1.ID, swap2.ID)
	}

	// Operator reroutes: swap1 leaves the topic (generation bump), swap3 takes
	// its place. The match count stays two but the target batch is different.
	if _, err := broker.Replace(swap1.ID, Replace{
		Expected: 1,
		Selector: routes.Selector{Include: []string{"swap.two"}},
	}); err != nil {
		t.Fatal(err)
	}
	swap3, err := broker.Create(Create{Selector: routes.Selector{Include: []string{"swap.one"}}})
	if err != nil {
		t.Fatal(err)
	}

	_, err = broker.CommitBatch(CommitBatchRequest{PreviewID: plan.PreviewID, Events: []routes.Input{x02Input("swap.one", `{"n":1}`)}})
	denied := x02PreviewError(t, err)
	if denied.Code != PreviewChanged {
		t.Fatalf("code = %q, want %q", denied.Code, PreviewChanged)
	}
	items := denied.Details.(map[string]any)["items"].([]ItemChange)
	changes := items[0].Changes
	kinds := map[string]TargetChange{}
	for _, change := range changes {
		kinds[change.Change+":"+x02Itoa(change.Subscription)] = change
	}
	if _, ok := kinds["removed:"+x02Itoa(swap1.ID)]; !ok {
		t.Fatalf("missing removed swap1 in %+v", changes)
	}
	if added, ok := kinds["added:"+x02Itoa(swap3.ID)]; !ok || added.ActualGeneration != 1 {
		t.Fatalf("missing added swap3 in %+v", changes)
	}
	if newest := broker.Status().Journal.Bounds.Newest; newest != 0 {
		t.Fatalf("rejected rerouted batch wrote receipt, newest=%d", newest)
	}
	for _, id := range []uint64{swap1.ID, swap2.ID, swap3.ID} {
		view, err := broker.View(id)
		if err != nil {
			t.Fatal(err)
		}
		if view.Queue.Events != 0 {
			t.Fatalf("subscription %d has %d queued frames after rejection", id, view.Queue.Events)
		}
	}

	// Re-previewing selects the new target batch and commits cleanly.
	fresh, err := broker.PreviewBatch(BatchRequest{Events: []routes.Input{x02Input("swap.one", `{}`)}})
	if err != nil {
		t.Fatal(err)
	}
	if !fresh.Bindable {
		t.Fatalf("re-preview not bindable: %+v", fresh.Blocked)
	}
	gotIDs := []uint64{fresh.Items[0].Bindings[0].Subscription, fresh.Items[0].Bindings[1].Subscription}
	if gotIDs[0] != swap2.ID || gotIDs[1] != swap3.ID {
		t.Fatalf("fresh bindings = %v, want [%d %d]", gotIDs, swap2.ID, swap3.ID)
	}
	receipt, err := broker.CommitBatch(CommitBatchRequest{PreviewID: fresh.PreviewID})
	if err != nil {
		t.Fatalf("re-preview commit: %v", err)
	}
	if receipt.Receipts[0].Targets != 2 {
		t.Fatalf("targets = %d, want 2", receipt.Receipts[0].Targets)
	}
	for id, want := range map[uint64]int{swap1.ID: 0, swap2.ID: 1, swap3.ID: 1} {
		view, err := broker.View(id)
		if err != nil {
			t.Fatal(err)
		}
		if view.Queue.Events != want {
			t.Fatalf("subscription %d queue = %d, want %d", id, view.Queue.Events, want)
		}
	}
}

func TestX02UnrelatedSubscriptionChangesDoNotBlock(t *testing.T) {
	broker, _ := x02Broker(t, nil)
	target, err := broker.Create(Create{Name: "target", Selector: routes.Selector{Include: []string{"in.**"}}})
	if err != nil {
		t.Fatal(err)
	}
	unrelated, err := broker.Create(Create{Name: "other", Selector: routes.Selector{Include: []string{"other.**"}}})
	if err != nil {
		t.Fatal(err)
	}
	plan := x02PreviewOne(t, broker, "in.one")
	if got := plan.Items[0].Bindings; len(got) != 1 || got[0].Subscription != target.ID {
		t.Fatalf("unexpected bindings: %+v", got)
	}

	// Operator revises an unrelated subscription and the wait policy. Neither
	// is part of the previewed routing plan.
	if _, err := broker.Replace(unrelated.ID, Replace{
		Expected: 1,
		Selector: routes.Selector{Include: []string{"other.changed.**"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := broker.Update(policy.Change{Expected: 1, Mode: policy.Interval, IntervalMS: 300}); err != nil {
		t.Fatal(err)
	}

	receipt, err := broker.CommitBatch(CommitBatchRequest{PreviewID: plan.PreviewID, Events: []routes.Input{x02Input("in.one", `{"n":1}`)}})
	if err != nil {
		t.Fatalf("unrelated changes must not block: %v", err)
	}
	if receipt.Revision != 2 {
		t.Fatalf("receipt policy revision = %d, want commit-time revision 2", receipt.Revision)
	}
	targetView, err := broker.View(target.ID)
	if err != nil {
		t.Fatal(err)
	}
	if targetView.Queue.Events != 1 {
		t.Fatalf("target queue = %d, want 1", targetView.Queue.Events)
	}
	otherView, err := broker.View(unrelated.ID)
	if err != nil {
		t.Fatal(err)
	}
	if otherView.Queue.Events != 0 {
		t.Fatalf("unrelated queue = %d, want 0", otherView.Queue.Events)
	}
}

func TestX02CapacityAtCommitRejectsAndTicketRemainsRetryable(t *testing.T) {
	broker, _ := x02Broker(t, func(settings *policy.Settings) {
		settings.Limits.QueueEvents = 2
	})
	sub, err := broker.Create(Create{Selector: routes.Selector{Include: []string{"cap.**"}}})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := broker.Attach(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(reader.Close)

	batchEvents := []routes.Input{x02Input("cap.one", `{"n":1}`)}
	plan, err := broker.PreviewBatch(BatchRequest{Events: batchEvents})
	if err != nil {
		t.Fatal(err)
	}

	// Fill the two-slot queue after the preview passed.
	for _, topic := range []string{"cap.a", "cap.b"} {
		if _, err := broker.Publish(x02Input(topic, `{"n":2}`)); err != nil {
			t.Fatalf("fill publish %s: %v", topic, err)
		}
	}
	if view, _ := broker.View(sub.ID); view.Queue.Events != 2 {
		t.Fatalf("setup queue = %d, want 2", view.Queue.Events)
	}
	if newest := broker.Status().Journal.Bounds.Newest; newest != 2 {
		t.Fatalf("setup newest = %d, want 2", newest)
	}

	_, err = broker.CommitBatch(CommitBatchRequest{PreviewID: plan.PreviewID, Events: batchEvents})
	var blocked *AdmissionError
	if !errors.As(err, &blocked) || blocked.Reason != "queue_pressure" {
		t.Fatalf("expected queue_pressure AdmissionError, got %v", err)
	}
	if len(blocked.Blocked) != 1 || blocked.Blocked[0].ID != sub.ID || blocked.Blocked[0].Reason != routes.EventLimit {
		t.Fatalf("unexpected blocked detail: %+v", blocked.Blocked)
	}
	if newest := broker.Status().Journal.Bounds.Newest; newest != 2 {
		t.Fatalf("capacity rejection wrote receipt, newest=%d", newest)
	}

	// Drain the backlog, then retry the same still-valid ticket.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for wantSeq := uint64(1); wantSeq <= 2; wantSeq++ {
		frame, err := reader.Next(ctx)
		if err != nil {
			t.Fatalf("drain seq %d: %v", wantSeq, err)
		}
		if frame.Event.Sequence != wantSeq {
			t.Fatalf("drained seq %d, want %d", frame.Event.Sequence, wantSeq)
		}
		reader.Result(frame.Event.Sequence, true)
	}
	receipt, err := broker.CommitBatch(CommitBatchRequest{PreviewID: plan.PreviewID})
	if err != nil {
		t.Fatalf("retry after drain: %v", err)
	}
	if receipt.FirstSequence != 3 || receipt.LastSequence != 3 {
		t.Fatalf("retry receipt range = [%d,%d]", receipt.FirstSequence, receipt.LastSequence)
	}
	frame, err := reader.Next(ctx)
	if err != nil {
		t.Fatalf("retry frame: %v", err)
	}
	if frame.Event.Sequence != 3 || frame.Generation != 1 {
		t.Fatalf("retry frame = seq %d gen %d", frame.Event.Sequence, frame.Generation)
	}
	reader.Result(frame.Event.Sequence, true)
}

func TestX02ContentMismatchUnknownAndExpiredTickets(t *testing.T) {
	broker, _ := x02Broker(t, nil)
	if _, err := broker.Create(Create{Selector: routes.Selector{Include: []string{"in.**"}}}); err != nil {
		t.Fatal(err)
	}
	plan := x02PreviewOne(t, broker, "in.a")

	_, err := broker.CommitBatch(CommitBatchRequest{
		PreviewID: plan.PreviewID,
		Events:    []routes.Input{x02Input("in.a", `{"different":true}`)},
	})
	denied := x02PreviewError(t, err)
	if denied.Code != PreviewContentMismatch {
		t.Fatalf("content code = %q, want %q", denied.Code, PreviewContentMismatch)
	}
	if newest := broker.Status().Journal.Bounds.Newest; newest != 0 {
		t.Fatalf("mismatch commit wrote receipt, newest=%d", newest)
	}

	if _, err := broker.CommitBatch(CommitBatchRequest{PreviewID: "pv_does_not_exist"}); err == nil {
		t.Fatal("unknown ticket accepted")
	} else {
		x02PreviewError(t, err)
		if x02PreviewError(t, err).Code != PreviewUnknown {
			t.Fatalf("unknown code wrong: %v", err)
		}
	}

	ticket := broker.previews[plan.PreviewID]
	if ticket == nil {
		t.Fatal("ticket missing after rejected content commit")
	}
	ticket.expiresAt = time.Now().Add(-time.Second)
	_, err = broker.CommitBatch(CommitBatchRequest{PreviewID: plan.PreviewID})
	denied = x02PreviewError(t, err)
	if denied.Code != PreviewExpired {
		t.Fatalf("expiry code = %q, want %q", denied.Code, PreviewExpired)
	}
	if _, ok := broker.previews[plan.PreviewID]; ok {
		t.Fatal("expired ticket was not removed")
	}
	if broker.Status().Counters.PreviewExpired != 1 {
		t.Fatalf("preview_expired counter = %d", broker.Status().Counters.PreviewExpired)
	}

	if _, err := broker.CommitBatch(CommitBatchRequest{}); !errors.Is(err, ErrInput) {
		t.Fatalf("empty id should be ErrInput, got %v", err)
	}
}

func TestX02PublishBatchHonorsPreviewIDAndLegacyPathStillLive(t *testing.T) {
	broker, _ := x02Broker(t, nil)
	sub, err := broker.Create(Create{Selector: routes.Selector{Include: []string{"legacy.**"}}})
	if err != nil {
		t.Fatal(err)
	}
	batch := BatchRequest{Events: []routes.Input{x02Input("legacy.one", `{"ok":true}`)}}
	plan, err := broker.PreviewBatch(batch)
	if err != nil {
		t.Fatal(err)
	}

	// The extended /v1/batches request with preview_id performs a bound commit.
	receipt, err := broker.PublishBatch(BatchRequest{PreviewID: plan.PreviewID, Events: batch.Events})
	if err != nil {
		t.Fatalf("PublishBatch with preview_id: %v", err)
	}
	if receipt.FirstSequence != 1 {
		t.Fatalf("sequence = %d, want 1", receipt.FirstSequence)
	}
	view, _ := broker.View(sub.ID)
	if view.Queue.Events != 1 {
		t.Fatalf("queue = %d, want 1", view.Queue.Events)
	}

	// Without a ticket, PublishBatch keeps re-planning live: a selector change
	// reroutes the plain batch instead of failing.
	if _, err := broker.Replace(sub.ID, Replace{Expected: 1, Selector: routes.Selector{Include: []string{"nowhere.**"}}}); err != nil {
		t.Fatal(err)
	}
	legacy, err := broker.PublishBatch(BatchRequest{Events: []routes.Input{x02Input("legacy.one", `{"ok":true}`)}})
	if err != nil {
		t.Fatalf("legacy live batch: %v", err)
	}
	if legacy.LastSequence != 2 || legacy.Receipts[0].Targets != 0 {
		t.Fatalf("legacy batch should be accepted with zero live targets: %+v", legacy)
	}
}

func TestX02DiffTargets(t *testing.T) {
	wanted := []PreviewTarget{
		{Subscription: 1, Generation: 3},
		{Subscription: 2, Generation: 1},
		{Subscription: 4, Generation: 9},
	}
	actual := []PreviewTarget{
		{Subscription: 1, Generation: 3}, // unchanged
		{Subscription: 2, Generation: 2}, // generation changed
		{Subscription: 3, Generation: 1}, // added
		// 4 removed
	}
	changes := diffTargets(wanted, actual)
	byID := map[uint64]TargetChange{}
	for _, change := range changes {
		byID[change.Subscription] = change
	}
	if len(changes) != 3 {
		t.Fatalf("changes = %+v", changes)
	}
	if byID[2].Change != "generation_changed" || byID[2].ExpectedGeneration != 1 || byID[2].ActualGeneration != 2 {
		t.Fatalf("gen change wrong: %+v", byID[2])
	}
	if byID[3].Change != "added" || byID[3].ActualGeneration != 1 {
		t.Fatalf("add wrong: %+v", byID[3])
	}
	if byID[4].Change != "removed" || byID[4].ExpectedGeneration != 9 {
		t.Fatalf("remove wrong: %+v", byID[4])
	}
	if _, ok := byID[1]; ok {
		t.Fatal("unchanged target reported as change")
	}
}

// x02Itoa is a tiny helper to keep the test table readable without strconv at
// every call site.
func x02Itoa(value uint64) string {
	if value == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for value > 0 {
		i--
		buf[i] = byte('0' + value%10)
		value /= 10
	}
	return string(buf[i:])
}
