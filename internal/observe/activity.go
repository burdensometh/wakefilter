package observe

import "time"

// Activity brackets process accounting with application and data-socket counters.
type Activity struct {
	At             time.Time `json:"at"`
	Policy         uint64    `json:"policy_revision"`
	LastSequence   uint64    `json:"last_sequence"`
	Accepted       uint64    `json:"accepted"`
	Queued         uint64    `json:"queued"`
	Flushed        uint64    `json:"flushed"`
	Unconfirmed    uint64    `json:"unconfirmed"`
	WriteFailed    uint64    `json:"write_failed"`
	Discarded      uint64    `json:"discarded"`
	Inflight       uint64    `json:"inflight"`
	StreamsOpened  uint64    `json:"streams_opened"`
	StreamsClosed  uint64    `json:"streams_closed"`
	DataReadBytes  uint64    `json:"data_read_bytes"`
	DataWriteBytes uint64    `json:"data_write_bytes"`
}

type Bracket struct {
	Before Activity `json:"before"`
	After  Activity `json:"after"`
}

type CountRange struct {
	Min uint64 `json:"min"`
	Max uint64 `json:"max"`
}

type ActivityWindow struct {
	FirstPolicy    uint64     `json:"first_policy_revision"`
	LastPolicy     uint64     `json:"last_policy_revision"`
	FirstSequence  uint64     `json:"first_last_sequence"`
	LastSequence   uint64     `json:"last_last_sequence"`
	Accepted       CountRange `json:"accepted"`
	Queued         CountRange `json:"queued"`
	Flushed        CountRange `json:"flushed"`
	Unconfirmed    CountRange `json:"unconfirmed"`
	WriteFailed    CountRange `json:"write_failed"`
	Discarded      CountRange `json:"discarded"`
	Inflight       CountRange `json:"inflight"`
	StreamsOpened  CountRange `json:"streams_opened"`
	StreamsClosed  CountRange `json:"streams_closed"`
	DataReadBytes  CountRange `json:"data_read_bytes"`
	DataWriteBytes CountRange `json:"data_write_bytes"`
}

func compareActivity(from, to *Bracket) *ActivityWindow {
	if from == nil || to == nil {
		return nil
	}
	early, earlyInner := from.Before, from.After
	lateInner, late := to.Before, to.After
	if lateInner.At.Before(earlyInner.At) || late.Policy < early.Policy || late.LastSequence < early.LastSequence {
		return nil
	}
	result := &ActivityWindow{
		FirstPolicy:   early.Policy,
		LastPolicy:    late.Policy,
		FirstSequence: early.LastSequence,
		LastSequence:  late.LastSequence,
	}
	for _, item := range []struct {
		early      uint64
		earlyInner uint64
		lateInner  uint64
		late       uint64
		rangeOut   *CountRange
		monotonic  bool
	}{
		{early.Accepted, earlyInner.Accepted, lateInner.Accepted, late.Accepted, &result.Accepted, true},
		{early.Queued, earlyInner.Queued, lateInner.Queued, late.Queued, &result.Queued, true},
		{early.Flushed, earlyInner.Flushed, lateInner.Flushed, late.Flushed, &result.Flushed, true},
		{early.Unconfirmed, earlyInner.Unconfirmed, lateInner.Unconfirmed, late.Unconfirmed, &result.Unconfirmed, true},
		{early.WriteFailed, earlyInner.WriteFailed, lateInner.WriteFailed, late.WriteFailed, &result.WriteFailed, true},
		{early.Discarded, earlyInner.Discarded, lateInner.Discarded, late.Discarded, &result.Discarded, true},
		{early.Inflight, earlyInner.Inflight, lateInner.Inflight, late.Inflight, &result.Inflight, false},
		{early.StreamsOpened, earlyInner.StreamsOpened, lateInner.StreamsOpened, late.StreamsOpened, &result.StreamsOpened, true},
		{early.StreamsClosed, earlyInner.StreamsClosed, lateInner.StreamsClosed, late.StreamsClosed, &result.StreamsClosed, true},
		{early.DataReadBytes, earlyInner.DataReadBytes, lateInner.DataReadBytes, late.DataReadBytes, &result.DataReadBytes, true},
		{early.DataWriteBytes, earlyInner.DataWriteBytes, lateInner.DataWriteBytes, late.DataWriteBytes, &result.DataWriteBytes, true},
	} {
		if item.monotonic {
			// Bracket and endpoint totals only move forward; a decrease means
			// the readings overlap another capture and cannot be subtracted.
			if item.early > item.earlyInner || item.earlyInner > item.lateInner || item.lateInner > item.late {
				return nil
			}
			*item.rangeOut = CountRange{Min: item.lateInner - item.earlyInner, Max: item.late - item.early}
			continue
		}
		// A gauge such as inflight rises and falls. Report the span between
		// the two bracketed readings instead of a delta.
		low := min(item.early, item.earlyInner, item.lateInner, item.late)
		high := max(item.early, item.earlyInner, item.lateInner, item.late)
		*item.rangeOut = CountRange{Min: low, Max: high}
	}
	return result
}
