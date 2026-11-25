package relay

type Activity struct {
	Revision     uint64
	LastSequence uint64
	Counters     Counters
}

// Activity avoids enumerating subscriptions on each raw process sample.
func (s *Server) Activity() Activity {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Activity{
		Revision:     s.policy.Current().Number,
		LastSequence: s.journal.Status().Bounds.Newest,
		Counters:     s.counts,
	}
}
