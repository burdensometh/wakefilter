package policy

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestDecodePolicy(t *testing.T) {
	config, err := Decode(strings.NewReader(`{"wait":{"mode":"interval","interval_ms":300}}`))
	if err != nil || config.Wait.Mode != Interval || config.Limits.QueueEvents != Defaults().Limits.QueueEvents {
		t.Fatalf("partial config: %+v, %v", config, err)
	}
	retained, err := Decode(strings.NewReader(`{"journal":{"retention":{"max_age_ms":3600000,"min_keep":100}}}`))
	if err != nil || retained.Journal.Retention.MaxAgeMS != 3600000 || retained.Journal.Retention.MinKeep != 100 {
		t.Fatalf("retention config: %+v, %v", retained.Journal.Retention, err)
	}
	for _, input := range []string{
		`{"schema":2}`,
		`{"wait":{"interval_ms":10}}`,
		`{"wait":{"mode":"adaptive","Mode":"interval"}}`,
		`{"limits":{"subscriptions":1}}`,
		`{"observe":{"unknown":3}}`,
		`{"journal":{"retention":{"max_age_ms":10}}}`,
		`{"journal":{"retention":{"max_age_ms":-5}}}`,
		`{"journal":{"retention":{"min_keep":-1}}}`,
		`{"journal":{"retention":{"min_keep":32768}}}`,
		`{"journal":{"retention":{"age_ms":1000}}}`,
		`{} {}`,
	} {
		if _, err := Decode(strings.NewReader(input)); err == nil {
			t.Errorf("accepted %s", input)
		}
	}
}

func TestPolicyCASAndRollback(t *testing.T) {
	now := time.Unix(1000, 0)
	store := NewStore(Defaults().Wait, now)
	change := Change{Expected: 1, Mode: Interval, IntervalMS: 250}
	second, err := store.Update(change, now.Add(time.Second))
	if err != nil || second.Number != 2 {
		t.Fatalf("update: %+v, %v", second, err)
	}
	if _, err := store.Update(change, now); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale update: %v", err)
	}
	restore, err := store.Restore(Restore{Expected: 2, From: 1}, now.Add(2*time.Second))
	if err != nil || restore.Number != 3 || restore.RestoredFrom != 1 || restore.Wait.Mode != Adaptive {
		t.Fatalf("restore: %+v, %v", restore, err)
	}
	got := store.History()
	if len(got.Revisions) != 3 || got.Current != 3 || got.Oldest != 1 {
		t.Fatalf("history: %+v", got)
	}
}
