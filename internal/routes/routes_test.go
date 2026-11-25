package routes

import (
	"testing"
	"time"
)

func TestSelectorOverlapAndExclusion(t *testing.T) {
	filter, err := Compile(Selector{
		Include: []string{"site.*.temp", "site.north.**"},
		Exclude: []string{"site.north.private.**"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]bool{
		"site.north":              true,
		"site.north.temp":         true,
		"site.south.temp":         true,
		"site.north.private":      false,
		"site.north.private.temp": false,
		"site.south.flag":         false,
	} {
		topic, err := ParseTopic(name)
		if err != nil || filter.Matches(topic) != want {
			t.Errorf("%s: match=%v err=%v", name, filter.Matches(topic), err)
		}
	}
	if _, err := Compile(Selector{Include: []string{"site.**.temp"}}); err == nil {
		t.Fatal("accepted non-terminal recursive wildcard")
	}
}

func TestReplacementAndRingWrap(t *testing.T) {
	registry := New(2, 3, 4096)
	old, _ := Compile(Selector{Include: []string{"old"}})
	newFilter, _ := Compile(Selector{Include: []string{"new"}})
	sub, err := registry.Add("sensor", old, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.Attach(1); err != nil {
		t.Fatal(err)
	}
	for seq := uint64(1); seq <= 3; seq++ {
		sub.Enqueue(Event{Sequence: seq}, 200)
	}
	if _, _, err := sub.Take(1); err != nil {
		t.Fatal(err)
	}
	if err := sub.Replace(1, newFilter, time.Now()); err != nil {
		t.Fatal(err)
	}
	sub.Enqueue(Event{Sequence: 4}, 200)
	spans := sub.View(true).Spans
	if len(spans) != 2 || spans[0].FirstSequence != 2 || spans[0].LastSequence != 3 ||
		spans[1].FirstSequence != 4 || spans[1].Generation != 2 {
		t.Fatalf("bad generation spans: %+v", spans)
	}
	for seq := uint64(2); seq <= 4; seq++ {
		frame, ok, err := sub.Take(1)
		if !ok || err != nil || frame.Event.Sequence != seq {
			t.Fatalf("take %d: %+v, %v, %v", seq, frame, ok, err)
		}
	}
}

func TestBatchAccountsForRepeatedMatch(t *testing.T) {
	registry := New(3, 2, 1024)
	filter, _ := Compile(Selector{Include: []string{"x.**"}})
	sub, err := registry.Add("observer", filter, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	item, err := Prepare(Input{Topic: "x.a", Payload: []byte("42")})
	if err != nil {
		t.Fatal(err)
	}
	plan := registry.Plan([]Draft{item, item, item, item}, 3)
	if len(plan) != 3 || len(plan[0].Rejects) != 0 || len(plan[2].Rejects) != 1 ||
		plan[2].Rejects[0] != (Reject{ID: sub.ID(), Reason: EventLimit}) || sub.Pending() != 0 {
		t.Fatalf("bad nonmutating plan: %+v", plan)
	}
}
