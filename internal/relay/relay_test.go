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
	if _, err := broker.SetState(sub.ID, SetState{State: routes.Paused}); err != nil {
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
	if _, err := broker.SetState(sub.ID, SetState{State: routes.Active}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	frame, err := read.Next(ctx)
	if err != nil || frame.Generation != 1 || frame.Event.Sequence != first.Sequence {
		t.Fatalf("old queued frame: %+v, %v", frame, err)
	}
	read.Result(frame.Event.Sequence, true)
	if broker.Status().Counters.Flushed != 1 {
		t.Fatal("missing flushed result")
	}
}
