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

func TestAdmissionCommitAndUnchangedBacklog(t *testing.T) {
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 16, MaxBytes: 1 << 20, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	settings := policy.Defaults()
	settings.Wait.Mode = policy.Interval
	settings.Limits.QueueEvents = 2
	broker := New(settings, ledger)
	defer broker.Stop()
	sub, err := broker.Create(Create{Selector: routes.Selector{Include: []string{"in.**"}}})
	if err != nil {
		t.Fatal(err)
	}
	read, err := broker.Attach(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Close()
	if _, err := broker.SetState(sub.ID, routes.Paused); err != nil {
		t.Fatal(err)
	}
	item := routes.Input{Topic: "in.one", Payload: []byte("42")}
	first, err := broker.Publish(item)
	if err != nil {
		t.Fatal(err)
	}
	_, err = broker.PublishBatch(BatchRequest{Events: []routes.Input{item, item}})
	var blocked *AdmissionError
	if !errors.As(err, &blocked) || blocked.BatchIndex == nil || *blocked.BatchIndex != 1 {
		t.Fatalf("unexpected denial: %v", err)
	}
	status := broker.Status()
	if status.Journal.Bounds.Newest != first.Sequence || status.QueueEvents != 1 {
		t.Fatalf("partial batch changed state: %+v", status)
	}
	if _, err := broker.Replace(sub.ID, Replace{Expected: 1, Selector: routes.Selector{Include: []string{"in.two"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := broker.SetState(sub.ID, routes.Active); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	frame, err := read.Next(ctx)
	if err != nil || frame.Generation != 1 || frame.Event.Sequence != first.Sequence {
		t.Fatalf("old queued frame: %+v, %v", frame, err)
	}
	read.Result(frame.Event.Sequence, routes.WriteFlushed)
	if broker.Status().Counters.Flushed != 1 {
		t.Fatal("missing flushed result")
	}
}

func TestRetiredRecordTracksPostRetirementWrite(t *testing.T) {
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 16, MaxBytes: 1 << 20, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	settings := policy.Defaults()
	settings.Wait.Mode = policy.Interval
	broker := New(settings, ledger)
	defer broker.Stop()
	sub, err := broker.Create(Create{Selector: routes.Selector{Include: []string{"in.**"}}})
	if err != nil {
		t.Fatal(err)
	}
	read, err := broker.Attach(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := broker.Publish(routes.Input{Topic: "in.one", Payload: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	frame, err := read.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Retire while the write outcome is still unknown, then report it. The
	// retired listing must reflect the eventual settlement rather than the
	// stale snapshot taken at retirement.
	if _, err := broker.Delete(sub.ID); err != nil {
		t.Fatal(err)
	}
	retired := broker.List(true).Retired
	if len(retired) != 1 || retired[0].Counters.Inflight != 1 {
		t.Fatalf("retired snapshot lost the unsettled frame: %+v", retired)
	}
	read.Result(frame.Event.Sequence, routes.WriteFlushed)
	retired = broker.List(true).Retired
	counter := retired[0].Counters
	if counter.Flushed != 1 || counter.Inflight != 0 {
		t.Fatalf("retired record did not follow the late write: %+v", counter)
	}
	if counter.Enqueued != counter.Flushed+counter.Unconfirmed+counter.WriteFailed+counter.Discarded+counter.Inflight {
		t.Fatalf("retired counters do not reconcile: %+v", counter)
	}
	if status := broker.Status(); !status.Reconciled {
		t.Fatalf("aggregate counters do not reconcile: %+v", status.Counters)
	}
}

// TestRetireDoesNotDoubleCountAdmissionRaceDiscards proves the aggregate
// discarded total counts the cleared backlog once, not also the copies that
// were already folded in when an admission raced retirement.
func TestRetireDoesNotDoubleCountAdmissionRaceDiscards(t *testing.T) {
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 16, MaxBytes: 1 << 20, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	settings := policy.Defaults()
	settings.Wait.Mode = policy.Interval
	broker := New(settings, ledger)
	defer broker.Stop()
	sub, err := broker.Create(Create{Selector: routes.Selector{Include: []string{"in.**"}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := broker.Publish(routes.Input{Topic: "in.one", Payload: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	if discarded := broker.Status().Counters.Discarded; discarded != 0 {
		t.Fatalf("unexpected discard before retirement: %d", discarded)
	}
	if _, err := broker.Delete(sub.ID); err != nil {
		t.Fatal(err)
	}
	// The single queued copy is discarded by retirement exactly once.
	if discarded := broker.Status().Counters.Discarded; discarded != 1 {
		t.Fatalf("retirement double-counted discarded copies: %d", discarded)
	}
	status := broker.Status()
	if !status.Reconciled {
		t.Fatalf("aggregate counters do not reconcile: %+v", status.Counters)
	}
}
