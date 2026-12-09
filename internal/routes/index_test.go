package routes

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"
	"time"
)

func matchedIDs(registry *Registry, topic Topic) []uint64 {
	match := registry.Match(topic, 1)
	ids := make([]uint64, 0, len(match.Targets))
	for _, sub := range match.Targets {
		ids = append(ids, sub.id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func bruteForceIDs(registry *Registry, topic Topic) []uint64 {
	ids := make([]uint64, 0)
	for _, sub := range registry.All() {
		if sub.filter.Matches(topic) {
			ids = append(ids, sub.id)
		}
	}
	return ids
}

func previewIDs(registry *Registry, topic Topic) []uint64 {
	views := registry.Preview(topic)
	ids := make([]uint64, 0, len(views))
	for _, view := range views {
		ids = append(ids, view.Subscription)
	}
	return ids
}

func TestIndexMatchesBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(20261209))
	words := []string{"site", "north", "south", "temp", "door", "motion", "a", "b", "x1", "y_2", "z-3"}
	expression := func() string {
		parts := make([]string, 0, 4)
		for len(parts) == 0 || (len(parts) < 4 && rng.Intn(3) > 0) {
			switch rng.Intn(5) {
			case 0:
				parts = append(parts, "*")
			default:
				parts = append(parts, words[rng.Intn(len(words))])
			}
		}
		if rng.Intn(3) == 0 {
			parts = append(parts, "**")
		}
		out := parts[0]
		for _, part := range parts[1:] {
			out += "." + part
		}
		return out
	}
	selector := func() Selector {
		spec := Selector{}
		seen := map[string]bool{}
		for len(spec.Include) == 0 || (len(spec.Include)+len(spec.Exclude) < 6 && rng.Intn(2) == 0) {
			raw := expression()
			if seen[raw] {
				continue
			}
			seen[raw] = true
			if len(spec.Include) == 0 || rng.Intn(4) > 0 {
				spec.Include = append(spec.Include, raw)
			} else {
				spec.Exclude = append(spec.Exclude, raw)
			}
		}
		return spec
	}

	registry := New(512, 8, 1<<20)
	now := time.Now()
	var live []uint64
	add := func() {
		filter, err := Compile(selector())
		if err != nil {
			t.Fatal(err)
		}
		sub, err := registry.Add(fmt.Sprintf("sub-%d", len(live)), filter, now)
		if err != nil {
			t.Fatal(err)
		}
		live = append(live, sub.ID())
	}
	for i := 0; i < 160; i++ {
		add()
	}

	topics := make([]Topic, 0, 300)
	for i := 0; i < 300; i++ {
		name := words[rng.Intn(len(words))]
		for parts := 1 + rng.Intn(4); parts > 1; parts-- {
			name += "." + words[rng.Intn(len(words))]
		}
		topic, err := ParseTopic(name)
		if err != nil {
			t.Fatal(err)
		}
		topics = append(topics, topic)
	}

	verify := func(round string) {
		t.Helper()
		for _, topic := range topics {
			want := bruteForceIDs(registry, topic)
			if got := matchedIDs(registry, topic); fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("%s: Match(%s) = %v, want %v", round, topic, got, want)
			}
			got := previewIDs(registry, topic)
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("%s: Preview(%s) = %v, want %v", round, topic, got, want)
			}
			if !sort.SliceIsSorted(got, func(i, j int) bool { return got[i] < got[j] }) {
				t.Fatalf("%s: Preview(%s) not sorted: %v", round, topic, got)
			}
		}
	}
	verify("initial")

	// Online replacement: swap selectors on half the subscriptions and confirm
	// the next evaluations reflect the new generation's matching.
	for i, id := range live {
		if i%2 != 0 {
			continue
		}
		filter, err := Compile(selector())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := registry.Replace(id, 0, filter, now); err != nil {
			t.Fatal(err)
		}
	}
	verify("after replace")

	// Retirement: delete a third of the remaining subscriptions.
	kept := live[:0]
	for i, id := range live {
		if i%3 == 0 {
			if _, err := registry.Delete(id, now); err != nil {
				t.Fatal(err)
			}
			continue
		}
		kept = append(kept, id)
	}
	live = kept
	verify("after delete")

	// Fresh subscriptions created after matches ran must also be found.
	for i := 0; i < 40; i++ {
		add()
	}
	verify("after add")
}

func TestIndexDeliversOverlappingIncludeOnce(t *testing.T) {
	registry := New(4, 8, 1<<20)
	filter, err := Compile(Selector{
		Include: []string{"site.**", "site.north.**", "site.*.temp", "site.north.temp"},
	})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := registry.Add("overlap", filter, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	topic, err := ParseTopic("site.north.temp")
	if err != nil {
		t.Fatal(err)
	}
	match := registry.Match(topic, 1)
	if len(match.Targets) != 1 || match.Targets[0] != sub {
		t.Fatalf("overlapping includes delivered %d targets, want exactly one", len(match.Targets))
	}
	plan := registry.Plan([]Draft{{Topic: topic, Cost: 1}}, 4)
	if len(plan) != 1 || len(plan[0].Targets) != 1 {
		t.Fatalf("plan targets = %+v, want exactly one", plan)
	}
}

func TestIndexExcludeWinsOverInclude(t *testing.T) {
	registry := New(4, 8, 1<<20)
	filter, err := Compile(Selector{
		Include: []string{"site.**"},
		Exclude: []string{"site.private.**", "site.*.temp"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Add("guarded", filter, time.Now()); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]int{
		"site.public":        1,
		"site.private":       0,
		"site.private.temp":  0,
		"site.north.temp":    0,
		"site.north.status":  1,
		"other.north.status": 0,
	} {
		topic, err := ParseTopic(name)
		if err != nil {
			t.Fatal(err)
		}
		if got := len(registry.Match(topic, 1).Targets); got != want {
			t.Errorf("Match(%s) targets = %d, want %d", name, got, want)
		}
	}
}

func TestIndexReflectsReplacement(t *testing.T) {
	registry := New(4, 8, 1<<20)
	old, _ := Compile(Selector{Include: []string{"old.**"}})
	sub, err := registry.Add("swap", old, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	oldTopic, _ := ParseTopic("old.one")
	newTopic, _ := ParseTopic("new.one")
	if got := len(registry.Match(oldTopic, 1).Targets); got != 1 {
		t.Fatalf("before replace: old topic targets = %d", got)
	}
	next, _ := Compile(Selector{Include: []string{"new.**"}, Exclude: []string{"new.hidden"}})
	if _, err := registry.Replace(sub.ID(), 1, next, time.Now()); err != nil {
		t.Fatal(err)
	}
	if got := len(registry.Match(oldTopic, 1).Targets); got != 0 {
		t.Errorf("after replace: old topic still matched %d targets", got)
	}
	if got := len(registry.Match(newTopic, 1).Targets); got != 1 {
		t.Errorf("after replace: new topic matched %d targets", got)
	}
	hidden, _ := ParseTopic("new.hidden")
	if got := len(registry.Match(hidden, 1).Targets); got != 0 {
		t.Errorf("after replace: excluded topic matched %d targets", got)
	}
	if views := registry.Preview(newTopic); len(views) != 1 || views[0].Generation != 2 {
		t.Errorf("preview after replace = %+v, want one target at generation 2", views)
	}
}

func TestIndexCapacityRejectPreserved(t *testing.T) {
	registry := New(4, 2, 1<<20)
	filter, _ := Compile(Selector{Include: []string{"hit.**"}})
	sub, err := registry.Add("full", filter, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	sub.Enqueue(Event{Sequence: 1}, 10)
	sub.Enqueue(Event{Sequence: 2}, 10)
	topic, _ := ParseTopic("hit.one")
	match := registry.Match(topic, 10)
	if len(match.Targets) != 1 || len(match.Rejects) != 1 ||
		match.Rejects[0] != (Reject{ID: sub.ID(), Reason: EventLimit}) {
		t.Fatalf("full queue match = %+v, want one target and one event_limit reject", match)
	}
	plan := registry.Plan([]Draft{{Topic: topic, Cost: 10}}, 4)
	if len(plan) != 1 || len(plan[0].Rejects) != 1 || plan[0].Rejects[0].Reason != EventLimit {
		t.Fatalf("full queue plan = %+v, want one event_limit reject", plan)
	}
}

func BenchmarkMatchSparseFanout(b *testing.B) {
	registry := New(1024, 64, 1<<20)
	now := time.Now()
	for i := 0; i < 1000; i++ {
		filter, err := Compile(Selector{
			Include: []string{fmt.Sprintf("sensor.zone%d.**", i%50), "sensor.common.*"},
			Exclude: []string{fmt.Sprintf("sensor.zone%d.hidden.**", i%50)},
		})
		if err != nil {
			b.Fatal(err)
		}
		if _, err := registry.Add(fmt.Sprintf("sub-%d", i), filter, now); err != nil {
			b.Fatal(err)
		}
	}
	topic, err := ParseTopic("sensor.zone7.temp")
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		registry.Match(topic, 200)
	}
}
