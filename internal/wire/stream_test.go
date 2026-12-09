package wire

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"wakefilter/internal/routes"
)

// The hand-assembled event frame envelope must match the reflection encoder
// byte for byte, including HTML-sensitive payloads and unicode keys.
func TestEventFrameEnvelopeMatchesReflection(t *testing.T) {
	events := []routes.Event{
		{
			Sequence:   41,
			Topic:      "site.north.temp",
			Key:        "probe",
			Payload:    json.RawMessage(`{"celsius":19}`),
			AcceptedAt: time.Date(2026, 12, 9, 1, 2, 3, 456789, time.UTC),
		},
		{
			Sequence:   7,
			Topic:      "a.b",
			Key:        `quote"back\slash and ünïcode`,
			Payload:    json.RawMessage(`{"html":"<b>&amp;</b>","nested":{"x":[1,2,3]}}`),
			AcceptedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			Sequence:   1<<63 + 5,
			Topic:      "z",
			Payload:    json.RawMessage(`"plain"`),
			AcceptedAt: time.Date(2026, 6, 30, 23, 59, 59, 999999999, time.UTC),
		},
	}
	for _, event := range events {
		var cached bytes.Buffer
		encoder := json.NewEncoder(&cached)
		encoder.SetEscapeHTML(false)
		if err := encoder.Encode(event); err != nil {
			t.Fatal(err)
		}
		event.CacheStreamJSON(bytes.TrimSuffix(cached.Bytes(), []byte("\n")))

		frame := routes.Frame{Generation: 9, Event: event}
		var want bytes.Buffer
		reference := json.NewEncoder(&want)
		reference.SetEscapeHTML(false)
		if err := reference.Encode(eventFrame{Type: "event", Frame: frame}); err != nil {
			t.Fatal(err)
		}

		out := &streamWriter{writer: &bytes.Buffer{}}
		var got bytes.Buffer
		out.writer = &got
		if err := out.eventFrame(&frame); err != nil {
			t.Fatal(err)
		}
		if got.String() != want.String() {
			t.Errorf("envelope mismatch:\n got: %s\nwant: %s", got.String(), want.String())
		}
		if !strings.HasPrefix(got.String(), `{"type":"event","generation":9,"event":`) {
			t.Errorf("unexpected envelope shape: %s", got.String())
		}
	}
}

// Frames without a dispatch-cached encoding fall back to the reflection
// encoder and stay identical to the historical output.
func TestEventFrameFallbackWithoutCache(t *testing.T) {
	frame := routes.Frame{
		Generation: 2,
		Event: routes.Event{
			Sequence:   3,
			Topic:      "x.y",
			Payload:    json.RawMessage(`{"a":1}`),
			AcceptedAt: time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC),
		},
	}
	var want bytes.Buffer
	reference := json.NewEncoder(&want)
	reference.SetEscapeHTML(false)
	if err := reference.Encode(eventFrame{Type: "event", Frame: frame}); err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	out := &streamWriter{encoder: json.NewEncoder(&got), writer: &got}
	out.encoder.SetEscapeHTML(false)
	if err := out.eventFrame(&frame); err != nil {
		t.Fatal(err)
	}
	if got.String() != want.String() {
		t.Errorf("fallback mismatch:\n got: %s\nwant: %s", got.String(), want.String())
	}
}
