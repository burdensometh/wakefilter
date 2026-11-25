package routes

import "sort"

type quota struct {
	events int
	bytes  int
}

// Plan uses the same matcher as single item admission and reserves capacity in
// request order. It does not modify a subscription until the relay commits.
func (r *Registry) Plan(items []Draft, fanout int) []Match {
	quotas := make(map[uint64]quota)
	plan := make([]Match, 0, len(items))
	for _, item := range items {
		match := Match{}
		for _, sub := range r.items {
			if !sub.filter.Matches(item.Topic) {
				continue
			}
			match.Targets = append(match.Targets, sub)
			taken := quotas[sub.id]
			if reason := sub.queue.pressureAfter(taken.events, taken.bytes, item.Cost); reason != NoPressure {
				match.Rejects = append(match.Rejects, Reject{ID: sub.id, Reason: reason})
			}
		}
		plan = append(plan, match)
		if len(match.Targets) > fanout || len(match.Rejects) != 0 {
			sort.Slice(match.Rejects, func(i, j int) bool { return match.Rejects[i].ID < match.Rejects[j].ID })
			break
		}
		for _, sub := range match.Targets {
			q := quotas[sub.id]
			q.events++
			q.bytes += item.Cost
			quotas[sub.id] = q
		}
	}
	return plan
}
