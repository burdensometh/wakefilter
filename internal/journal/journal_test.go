package journal

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func example(sequence uint64) Receipt {
	return Receipt{
		Sequence:       sequence,
		Topic:          "test.signal",
		PayloadBytes:   9,
		PayloadSHA256:  strings.Repeat("ab", 32),
		Targets:        2,
		PolicyRevision: 1,
		AcceptedAt:     time.Unix(25, 0).UTC(),
	}
}

func TestBatchExportSnapshotAndCompact(t *testing.T) {
	directory := t.TempDir()
	store, err := Open(directory, Options{Recent: 4, MaxBytes: 1 << 20, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.AppendBatch(3, func(_ int, sequence uint64) Receipt { return example(sequence) }); err != nil {
		t.Fatal(err)
	}
	first, err := store.Export(context.Background(), "", 1, 1<<20)
	if err != nil || len(first.Receipts) != 1 || first.Receipts[0].Sequence != 1 || first.Next == "" {
		t.Fatalf("first: %+v, %v", first, err)
	}
	if _, err := store.Append(example); err != nil {
		t.Fatal(err)
	}
	tail, err := store.Export(context.Background(), first.Next, 3, 1<<20)
	if err != nil || !tail.Complete || len(tail.Receipts) != 2 || tail.Receipts[1].Sequence != 3 {
		t.Fatalf("tail: %+v, %v", tail, err)
	}
	report, err := store.Check(context.Background(), 1<<20)
	if err != nil || !report.Complete || report.Records != 4 || report.Batches != 1 || report.RouteCopies != 8 {
		t.Fatalf("check: %+v, %v", report, err)
	}
	retained, err := store.Compact(2)
	if err != nil || !retained.Installed || retained.Bounds.Oldest != 3 {
		t.Fatalf("compact: %+v, %v", retained, err)
	}
	if _, err := store.Export(context.Background(), first.Next, 3, 1<<20); !errors.Is(err, ErrGone) {
		t.Fatalf("cursor after compaction: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(directory, Options{Recent: 4, MaxBytes: 1 << 20, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	next, err := store.Append(example)
	if err != nil || next.Sequence != 5 {
		t.Fatalf("after reopen: %+v, %v", next, err)
	}
}

func TestReopenDropsOnlyTornFrame(t *testing.T) {
	directory := t.TempDir()
	options := Options{Recent: 16, MaxBytes: 1 << 20, Sync: true}
	store, err := Open(directory, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Append(example); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	log, err := os.OpenFile(filepath.Join(directory, "events.log"), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.Write([]byte{0, 0, 0}); err != nil {
		log.Close()
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(directory, options)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	status := store.Status()
	if status.Recovery.TruncatedBytes != 3 || status.Bounds.Newest != 1 {
		t.Fatalf("bad recovery: %+v", status)
	}
	second, err := store.Append(example)
	if err != nil || second.Sequence != 2 {
		t.Fatalf("bad next receipt: %+v, %v", second, err)
	}
}

func TestTrimKeepsRetentionWindowAndWatermark(t *testing.T) {
	directory := t.TempDir()
	options := Options{Recent: 4, MaxBytes: 1 << 20, Sync: true}
	store, err := Open(directory, options)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Unix(1000, 0).UTC()
	appendAt := func(minutes int) Receipt {
		receipt, err := store.Append(func(sequence uint64) Receipt {
			record := example(sequence)
			record.AcceptedAt = base.Add(time.Duration(minutes) * time.Minute)
			return record
		})
		if err != nil {
			t.Fatal(err)
		}
		return receipt
	}
	for minutes := 0; minutes < 10; minutes++ {
		appendAt(minutes)
	}
	if noop, err := store.Trim(base, 0); err != nil || noop.Installed {
		t.Fatalf("trim before any receipt aged out: %+v, %v", noop, err)
	}
	// Receipts 1-3 aged out; 4-10 stay, including the ones beyond the index.
	trimmed, err := store.Trim(base.Add(3*time.Minute), 0)
	if err != nil || !trimmed.Installed || trimmed.FilePrevious != 3 {
		t.Fatalf("trim: %+v, %v", trimmed, err)
	}
	status := store.Status()
	if status.Bounds.Oldest != 7 || status.Bounds.Newest != 10 || status.Bounds.Retained != 4 {
		t.Fatalf("bounds after trim: %+v", status.Bounds)
	}
	report, err := store.Check(context.Background(), 1<<20)
	if err != nil || !report.Complete || report.Records != 7 || report.FirstSequence != 4 {
		t.Fatalf("check after trim: %+v, %v", report, err)
	}
	exported, err := store.Export(context.Background(), "", 10, 1<<20)
	if err != nil || !exported.Complete || len(exported.Receipts) != 7 || exported.Receipts[0].Sequence != 4 {
		t.Fatalf("export after trim: %+v, %v", exported, err)
	}
	if _, err := store.Get(3); !errors.Is(err, ErrGone) {
		t.Fatalf("cleaned receipt still served: %v", err)
	}
	cleans := store.Cleans()
	if len(cleans) != 1 || cleans[0].Origin != CleanOriginAuto || cleans[0].RemovedThrough != 3 || cleans[0].Removed != 3 {
		t.Fatalf("clean history: %+v", cleans)
	}
	if cleans[0].AfterBytes >= cleans[0].BeforeBytes {
		t.Fatalf("clean event freed nothing: %+v", cleans[0])
	}
	eleventh := appendAt(10)
	if eleventh.Sequence != 11 {
		t.Fatalf("watermark moved by trim: %+v", eleventh)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(directory, options)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if status := store.Status(); status.FilePrevious != 3 || status.Bounds.Newest != 11 {
		t.Fatalf("reopen after trim: %+v", status)
	}
	if _, err := store.AppendBatch(2, func(_ int, sequence uint64) Receipt {
		record := example(sequence)
		record.AcceptedAt = base.Add(11 * time.Minute)
		return record
	}); err != nil {
		t.Fatal(err)
	}
	// The shared batch timestamp keeps the frame whole at the cut boundary.
	trimmed, err = store.Trim(base.Add(11*time.Minute), 0)
	if err != nil || !trimmed.Installed || trimmed.FilePrevious != 11 {
		t.Fatalf("trim to batch frame: %+v, %v", trimmed, err)
	}
	report, err = store.Check(context.Background(), 1<<20)
	if err != nil || report.Records != 2 || report.Batches != 1 {
		t.Fatalf("batch frame split: %+v, %v", report, err)
	}
	// The floor covers every receipt, so nothing can be cleaned.
	if noop, err := store.Trim(base.Add(time.Hour), 3); err != nil || noop.Installed {
		t.Fatalf("floor above total: %+v, %v", noop, err)
	}
	// The newest receipt shares its batch frame with an older one, so the
	// floor keeps the whole frame and there is still nothing to drop.
	if noop, err := store.Trim(base.Add(time.Hour), 1); err != nil || noop.Installed {
		t.Fatalf("floor inside batch frame: %+v, %v", noop, err)
	}
	appendAt(12)
	// Everything is aged out; the floor retains only the newest receipt.
	trimmed, err = store.Trim(base.Add(time.Hour), 1)
	if err != nil || !trimmed.Installed || trimmed.FilePrevious != 13 {
		t.Fatalf("floor trim: %+v, %v", trimmed, err)
	}
	if _, err := store.Get(14); err != nil {
		t.Fatalf("floor lost newest receipt: %v", err)
	}
	// The clean history is process-local; the reopened store starts a new
	// one while file_previous keeps the cumulative cleaned-through point.
	cleans = store.Cleans()
	if len(cleans) != 2 {
		t.Fatalf("clean history after reopen: %+v", cleans)
	}
	for i, want := range []struct {
		through uint64
		removed uint64
	}{{11, 8}, {13, 2}} {
		if cleans[i].Origin != CleanOriginAuto || cleans[i].RemovedThrough != want.through || cleans[i].Removed != want.removed {
			t.Fatalf("clean event %d: %+v", i, cleans[i])
		}
		if cleans[i].AfterBytes >= cleans[i].BeforeBytes {
			t.Fatalf("clean event %d freed nothing: %+v", i, cleans[i])
		}
	}
	next, err := store.Append(example)
	if err != nil || next.Sequence != 15 {
		t.Fatalf("append after trims: %+v, %v", next, err)
	}
}
