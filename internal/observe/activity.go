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
	WriteFailed    uint64    `json:"write_failed"`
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
	WriteFailed    CountRange `json:"write_failed"`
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
	}{
		{early.Accepted, earlyInner.Accepted, lateInner.Accepted, late.Accepted, &result.Accepted},
		{early.Queued, earlyInner.Queued, lateInner.Queued, late.Queued, &result.Queued},
		{early.Flushed, earlyInner.Flushed, lateInner.Flushed, late.Flushed, &result.Flushed},
		{early.WriteFailed, earlyInner.WriteFailed, lateInner.WriteFailed, late.WriteFailed, &result.WriteFailed},
		{early.StreamsOpened, earlyInner.StreamsOpened, lateInner.StreamsOpened, late.StreamsOpened, &result.StreamsOpened},
		{early.StreamsClosed, earlyInner.StreamsClosed, lateInner.StreamsClosed, late.StreamsClosed, &result.StreamsClosed},
		{early.DataReadBytes, earlyInner.DataReadBytes, lateInner.DataReadBytes, late.DataReadBytes, &result.DataReadBytes},
		{early.DataWriteBytes, earlyInner.DataWriteBytes, lateInner.DataWriteBytes, late.DataWriteBytes, &result.DataWriteBytes},
	} {
		if item.early > item.earlyInner || item.earlyInner > item.lateInner || item.lateInner > item.late {
			return nil
		}
		*item.rangeOut = CountRange{Min: item.lateInner - item.earlyInner, Max: item.late - item.early}
	}
	return result
}
