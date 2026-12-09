package routes

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const (
	MaxKeyBytes     = 96
	MaxPayloadBytes = 32 << 10
	frameOverhead   = 128
)

type Input struct {
	Topic   string          `json:"topic"`
	Key     string          `json:"key,omitempty"`
	Payload json.RawMessage `json:"payload"`
}

type Draft struct {
	Topic   Topic
	Key     string
	Payload json.RawMessage
	Cost    int
}

type Event struct {
	Sequence   uint64          `json:"sequence"`
	Topic      string          `json:"topic"`
	Key        string          `json:"key,omitempty"`
	Payload    json.RawMessage `json:"payload"`
	AcceptedAt time.Time       `json:"accepted_at"`
	stream     json.RawMessage
}

// CacheStreamJSON stores the event's canonical stream encoding, computed once
// at dispatch so every reader reuses it instead of re-encoding per frame.
func (e *Event) CacheStreamJSON(raw json.RawMessage) { e.stream = raw }

// StreamJSON returns the cached stream encoding, or nil when the event was
// not admitted through dispatch (for example in tests).
func (e Event) StreamJSON() json.RawMessage { return e.stream }

type Frame struct {
	Generation uint64 `json:"generation"`
	Event      Event  `json:"event"`
}

func Prepare(input Input) (Draft, error) {
	topic, err := ParseTopic(input.Topic)
	if err != nil {
		return Draft{}, err
	}
	if len(input.Key) > MaxKeyBytes {
		return Draft{}, fmt.Errorf("key exceeds %d bytes", MaxKeyBytes)
	}
	for _, ch := range input.Key {
		if ch < 32 || ch == 127 {
			return Draft{}, errors.New("key contains a control character")
		}
	}
	if len(input.Payload) == 0 || len(input.Payload) > MaxPayloadBytes {
		return Draft{}, fmt.Errorf("payload must contain 1 to %d bytes of JSON", MaxPayloadBytes)
	}
	var payload bytes.Buffer
	if err := json.Compact(&payload, input.Payload); err != nil {
		return Draft{}, fmt.Errorf("invalid payload: %w", err)
	}
	return Draft{
		Topic:   topic,
		Key:     input.Key,
		Payload: payload.Bytes(),
		Cost:    len(topic.name) + len(input.Key) + payload.Len() + frameOverhead,
	}, nil
}

func (d Draft) Stamp(sequence uint64, time time.Time) Event {
	return Event{
		Sequence:   sequence,
		Topic:      d.Topic.name,
		Key:        d.Key,
		Payload:    d.Payload,
		AcceptedAt: time,
	}
}
