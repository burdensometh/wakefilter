package routes

type entry struct {
	frame Frame
	cost  int
}

type queue struct {
	entries    []entry
	head       int
	length     int
	bytes      int
	eventLimit int
	byteLimit  int
}

type Pressure string

const (
	NoPressure Pressure = ""
	EventLimit Pressure = "event_limit"
	ByteLimit  Pressure = "byte_limit"
)

type QueueView struct {
	Events        int    `json:"events"`
	Bytes         int    `json:"bytes"`
	EventLimit    int    `json:"event_limit"`
	ByteLimit     int    `json:"byte_limit"`
	FirstSequence uint64 `json:"first_sequence,omitempty"`
	LastSequence  uint64 `json:"last_sequence,omitempty"`
}

type Span struct {
	Generation    uint64 `json:"generation"`
	Events        int    `json:"events"`
	FirstSequence uint64 `json:"first_sequence"`
	LastSequence  uint64 `json:"last_sequence"`
}

func (q *queue) pressure(cost int) Pressure {
	return q.pressureAfter(0, 0, cost)
}

func (q *queue) pressureAfter(events, bytes, cost int) Pressure {
	if q.length+events >= q.eventLimit {
		return EventLimit
	}
	if cost > q.byteLimit-q.bytes-bytes {
		return ByteLimit
	}
	return NoPressure
}

func (q *queue) push(frame Frame, cost int) {
	if q.length == len(q.entries) {
		q.grow()
	}
	slot := (q.head + q.length) % len(q.entries)
	q.entries[slot] = entry{frame: frame, cost: cost}
	q.length++
	q.bytes += cost
}

func (q *queue) grow() {
	size := min(max(len(q.entries)*2, 8), q.eventLimit)
	next := make([]entry, size)
	for i := 0; i < q.length; i++ {
		next[i] = q.at(i)
	}
	q.entries = next
	q.head = 0
}

func (q *queue) at(offset int) entry {
	return q.entries[(q.head+offset)%len(q.entries)]
}

func (q *queue) pop() (Frame, bool) {
	if q.length == 0 {
		return Frame{}, false
	}
	e := q.entries[q.head]
	q.entries[q.head] = entry{}
	q.head = (q.head + 1) % len(q.entries)
	q.length--
	q.bytes -= e.cost
	if q.length == 0 {
		q.head = 0
		if len(q.entries) > 64 {
			q.entries = nil
		}
	}
	return e.frame, true
}

func (q *queue) view() QueueView {
	result := QueueView{
		Events:     q.length,
		Bytes:      q.bytes,
		EventLimit: q.eventLimit,
		ByteLimit:  q.byteLimit,
	}
	if q.length > 0 {
		result.FirstSequence = q.at(0).frame.Event.Sequence
		result.LastSequence = q.at(q.length - 1).frame.Event.Sequence
	}
	return result
}

func (q *queue) spans() []Span {
	spans := make([]Span, 0)
	for i := 0; i < q.length; i++ {
		frame := q.at(i).frame
		seq := frame.Event.Sequence
		if len(spans) > 0 && spans[len(spans)-1].Generation == frame.Generation {
			span := &spans[len(spans)-1]
			span.Events++
			span.LastSequence = seq
			continue
		}
		spans = append(spans, Span{
			Generation:    frame.Generation,
			Events:        1,
			FirstSequence: seq,
			LastSequence:  seq,
		})
	}
	return spans
}

func (q *queue) clear() int {
	count := q.length
	q.entries = nil
	q.bytes = 0
	q.length = 0
	q.head = 0
	return count
}
