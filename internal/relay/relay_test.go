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

func TestAutoCleanFreesSpaceAndKeepsStream(t *testing.T) {
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 64, MaxBytes: 4096, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	settings := policy.Defaults()
	settings.Journal.Retention = policy.Retention{MaxAgeMS: policy.MinRetentionAgeMS}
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
	item := routes.Input{Topic: "in.one", Payload: []byte("42")}
	published := 0
	for {
		_, err := broker.Publish(item)
		if errors.Is(err, journal.ErrFull) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		published++
		if published > 1000 {
			t.Fatal("journal never filled")
		}
	}
	// Every receipt is still inside the retention window, so the refusal
	// above is the explicit rejection and nothing was cleaned away.
	if cleans := ledger.Cleans(); len(cleans) != 0 {
		t.Fatalf("cleaned inside the retention window: %+v", cleans)
	}
	time.Sleep(time.Duration(policy.MinRetentionAgeMS)*time.Millisecond + 200*time.Millisecond)
	receipt, err := broker.Publish(item)
	if err != nil {
		t.Fatalf("auto-clean did not make room: %v", err)
	}
	if receipt.Sequence != uint64(published)+1 {
		t.Fatalf("watermark moved: got %d after %d", receipt.Sequence, published)
	}
	cleans := ledger.Cleans()
	if len(cleans) != 1 || cleans[0].Origin != journal.CleanOriginAuto || cleans[0].RemovedThrough != uint64(published) {
		t.Fatalf("cleans: %+v", cleans)
	}
	status := broker.Status()
	if status.Journal.FilePrevious != uint64(published) || status.Journal.Bounds.Newest != receipt.Sequence {
		t.Fatalf("journal status: %+v", status.Journal)
	}
	if _, err := ledger.Get(1); !errors.Is(err, journal.ErrGone) {
		t.Fatalf("cleaned receipt still served: %v", err)
	}
	if _, err := ledger.Get(receipt.Sequence); err != nil {
		t.Fatalf("fresh receipt missing: %v", err)
	}
	// The attached stream still delivers every event in order.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for want := uint64(1); want <= receipt.Sequence; want++ {
		frame, err := read.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if frame.Event.Sequence != want {
			t.Fatalf("stream sequence %d, want %d", frame.Event.Sequence, want)
		}
	}
}

func TestAutoCleanKeepsBatchAtomic(t *testing.T) {
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 64, MaxBytes: 4096, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	settings := policy.Defaults()
	settings.Journal.Retention = policy.Retention{MaxAgeMS: policy.MinRetentionAgeMS}
	broker := New(settings, ledger)
	defer broker.Stop()
	item := routes.Input{Topic: "in.one", Payload: []byte("42")}
	published := 0
	for {
		_, err := broker.Publish(item)
		if errors.Is(err, journal.ErrFull) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		published++
		if published > 1000 {
			t.Fatal("journal never filled")
		}
	}
	time.Sleep(time.Duration(policy.MinRetentionAgeMS)*time.Millisecond + 200*time.Millisecond)
	// The batch fits only once the aged prefix has been cleaned away.
	batch := BatchRequest{Events: []routes.Input{item, item, item}}
	receipts, err := broker.PublishBatch(batch)
	if err != nil {
		t.Fatalf("batch after clean: %v", err)
	}
	if receipts.FirstSequence != uint64(published)+1 || receipts.LastSequence != uint64(published)+3 {
		t.Fatalf("batch range: %+v", receipts)
	}
	// A batch that cannot fit even after cleaning is refused as a whole.
	big := BatchRequest{Events: make([]routes.Input, journal.MaxBatch)}
	for i := range big.Events {
		big.Events[i] = item
	}
	if _, err := broker.PublishBatch(big); !errors.Is(err, journal.ErrFull) {
		t.Fatalf("oversized batch: %v", err)
	}
	next, err := broker.Publish(item)
	if err != nil {
		t.Fatal(err)
	}
	if next.Sequence != receipts.LastSequence+1 {
		t.Fatalf("refused batch consumed sequences: %+v", next)
	}
}

func TestRetentionUpdateCAS(t *testing.T) {
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 8, MaxBytes: 1 << 20, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	settings := policy.Defaults()
	settings.Journal.Recent = 8
	broker := New(settings, ledger)
	defer broker.Stop()
	initial := broker.Retention()
	if initial.Revision != 1 || initial.Retention.MaxAgeMS != 0 || initial.Reason != "startup" {
		t.Fatalf("initial: %+v", initial)
	}
	if _, err := broker.UpdateRetention(RetentionChange{Expected: 2, MaxAgeMS: 3600000}); !errors.Is(err, ErrRetentionConflict) {
		t.Fatalf("stale update: %v", err)
	}
	var invalid *policy.Invalid
	if _, err := broker.UpdateRetention(RetentionChange{Expected: 1, MaxAgeMS: 10}); !errors.As(err, &invalid) {
		t.Fatalf("short retention age: %v", err)
	}
	if _, err := broker.UpdateRetention(RetentionChange{Expected: 1, MaxAgeMS: 3600000, MinKeep: 9}); !errors.As(err, &invalid) {
		t.Fatalf("floor above recent: %v", err)
	}
	next, err := broker.UpdateRetention(RetentionChange{Expected: 1, MaxAgeMS: 3600000, MinKeep: 2, Reason: "ops"})
	if err != nil || next.Revision != 2 || next.Retention.MinKeep != 2 || next.Reason != "ops" {
		t.Fatalf("update: %+v, %v", next, err)
	}
	unchanged, err := broker.UpdateRetention(RetentionChange{Expected: 2, MaxAgeMS: 3600000, MinKeep: 2})
	if err != nil || unchanged.Revision != 2 {
		t.Fatalf("unchanged update bumped revision: %+v, %v", unchanged, err)
	}
}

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
	read.Result(frame.Event.Sequence, true)
	if broker.Status().Counters.Flushed != 1 {
		t.Fatal("missing flushed result")
	}
}
