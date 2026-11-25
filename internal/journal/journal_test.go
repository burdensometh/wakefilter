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
