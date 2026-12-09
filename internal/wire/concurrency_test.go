package wire

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"wakefilter/internal/journal"
	"wakefilter/internal/observe"
	"wakefilter/internal/policy"
	"wakefilter/internal/relay"
)

type harness struct {
	broker *relay.Server
	server *httptest.Server
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 64, MaxBytes: 1 << 20, Sync: false})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ledger.Close() })
	settings := policy.Defaults()
	settings.Wait.Mode = policy.Interval
	settings.Wait.IntervalMS = 250
	broker := relay.New(settings, ledger)
	t.Cleanup(broker.Stop)
	reader, err := observe.NewReader(settings.Observe.TaskLimit)
	if err != nil {
		t.Fatal(err)
	}
	api := New(broker, reader, settings, log.New(io.Discard, "", 0))
	server := httptest.NewServer(api.Data())
	t.Cleanup(server.Close)
	return &harness{broker: broker, server: server}
}

func (h *harness) do(t *testing.T, method, path string, body any, wantStatus int) (map[string]any, *http.Response) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, h.server.URL+path, reader)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != wantStatus {
		t.Fatalf("%s %s: expected %d, got %d: %s", method, path, wantStatus, resp.StatusCode, raw)
	}
	var decoded map[string]any
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &decoded); err != nil {
			t.Fatalf("decode %s: %v", raw, err)
		}
	}
	return decoded, resp
}

func asUint(t *testing.T, decoded map[string]any, key string) uint64 {
	t.Helper()
	value, ok := decoded[key].(float64)
	if !ok {
		t.Fatalf("response missing numeric %q: %v", key, decoded)
	}
	return uint64(value)
}

func TestHTTPVersionPreconditionConflict(t *testing.T) {
	h := newHarness(t)
	created, _ := h.do(t, "POST", "/v1/subscriptions", map[string]any{
		"selector": map[string]any{"include": []string{"in.**"}},
	}, http.StatusCreated)
	id := asUint(t, created, "id")
	if asUint(t, created, "version") != 1 {
		t.Fatalf("new subscription version: %v", created["version"])
	}
	path := "/v1/subscriptions/" + strings.TrimSpace(jsonNumber(id))

	paused, _ := h.do(t, "PUT", path+"/state", map[string]any{
		"expected_version": 1, "state": "paused",
	}, http.StatusOK)
	if asUint(t, paused, "version") != 2 {
		t.Fatalf("pause version: %v", paused["version"])
	}

	// A stale request prepared against version 1 is rejected with 409.
	problem, _ := h.do(t, "PUT", path+"/state", map[string]any{
		"expected_version": 1, "state": "active",
	}, http.StatusConflict)
	if problem["code"] != "conflict" {
		t.Fatalf("problem body: %v", problem)
	}

	// Requests without a precondition still work for backward compatibility.
	active, _ := h.do(t, "PUT", path+"/state", map[string]any{"state": "active"}, http.StatusOK)
	if asUint(t, active, "version") != 3 {
		t.Fatalf("resume version: %v", active["version"])
	}

	// Stale delete against the superseded version 2.
	h.do(t, "DELETE", path, map[string]any{"expected_version": 2}, http.StatusConflict)
	stillThere, _ := h.do(t, "GET", path, nil, http.StatusOK)
	if asUint(t, stillThere, "version") != 3 || stillThere["state"] != "active" {
		t.Fatalf("stale delete altered subscription: %v", stillThere)
	}
}

func TestHTTPIdempotentReplayAcrossInterveningChange(t *testing.T) {
	h := newHarness(t)
	created, _ := h.do(t, "POST", "/v1/subscriptions", map[string]any{
		"selector": map[string]any{"include": []string{"in.**"}},
	}, http.StatusCreated)
	id := asUint(t, created, "id")
	path := "/v1/subscriptions/" + jsonNumber(id)

	first, _ := h.do(t, "PUT", path+"/state", map[string]any{
		"request_id": "pause-1", "expected_version": 1, "state": "paused",
	}, http.StatusOK)
	if asUint(t, first, "version") != 2 {
		t.Fatalf("first pause: %v", first)
	}

	// Intervening resume by another operator.
	h.do(t, "PUT", path+"/state", map[string]any{"state": "active"}, http.StatusOK)

	// Retry returns the original paused result, while live state stays active.
	replay, _ := h.do(t, "PUT", path+"/state", map[string]any{
		"request_id": "pause-1", "expected_version": 1, "state": "paused",
	}, http.StatusOK)
	if asUint(t, replay, "version") != 2 || replay["state"] != "paused" {
		t.Fatalf("replay should return original result: %v", replay)
	}
	live, _ := h.do(t, "GET", path, nil, http.StatusOK)
	if live["state"] != "active" || asUint(t, live, "version") != 3 {
		t.Fatalf("replay changed live state: %v", live)
	}

	// Reused request_id with a different body is a 400.
	h.do(t, "PUT", path+"/state", map[string]any{
		"request_id": "pause-1", "state": "active",
	}, http.StatusBadRequest)
}

func TestHTTPDeleteIdempotencyAndUnknownFields(t *testing.T) {
	h := newHarness(t)
	created, _ := h.do(t, "POST", "/v1/subscriptions", map[string]any{
		"selector": map[string]any{"include": []string{"in.**"}},
	}, http.StatusCreated)
	id := asUint(t, created, "id")
	path := "/v1/subscriptions/" + jsonNumber(id)

	first, _ := h.do(t, "DELETE", path, map[string]any{
		"request_id": "delete-1", "expected_version": 1,
	}, http.StatusOK)
	if first["state"] != "retired" {
		t.Fatalf("delete result: %v", first)
	}
	// Retry after retirement returns the original result, not 404.
	replay, _ := h.do(t, "DELETE", path, map[string]any{"request_id": "delete-1"}, http.StatusOK)
	if replay["state"] != "retired" || asUint(t, replay, "version") != asUint(t, first, "version") {
		t.Fatalf("delete replay: %v original: %v", replay, first)
	}
	// A fresh delete without idempotency key is not found.
	h.do(t, "DELETE", path, nil, http.StatusNotFound)
	// Unknown fields remain rejected by the strict decoder.
	h.do(t, "DELETE", path, map[string]any{"bogus": 1}, http.StatusBadRequest)
}

func TestHTTPDeleteRequiresJSONContentTypeForBody(t *testing.T) {
	h := newHarness(t)
	created, _ := h.do(t, "POST", "/v1/subscriptions", map[string]any{
		"selector": map[string]any{"include": []string{"in.**"}},
	}, http.StatusCreated)
	id := asUint(t, created, "id")
	path := "/v1/subscriptions/" + jsonNumber(id)

	req, err := http.NewRequest(http.MethodDelete, h.server.URL+path, strings.NewReader(`{"expected_version":1}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "text/plain")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 415, got %d: %s", resp.StatusCode, raw)
	}

	// A bodyless DELETE still works without any Content-Type.
	h.do(t, "DELETE", path, nil, http.StatusOK)
}

func TestHTTPConflictDoesNotDisturbStreamOrReceipts(t *testing.T) {
	h := newHarness(t)
	created, _ := h.do(t, "POST", "/v1/subscriptions", map[string]any{
		"selector": map[string]any{"include": []string{"in.**"}},
	}, http.StatusCreated)
	id := asUint(t, created, "id")
	path := "/v1/subscriptions/" + jsonNumber(id)

	streamReq, err := http.NewRequest(http.MethodGet, h.server.URL+path+"/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := http.DefaultTransport.RoundTrip(streamReq)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Body.Close()
	decoder := json.NewDecoder(conn.Body)
	var open map[string]any
	if err := decoder.Decode(&open); err != nil {
		t.Fatal(err)
	}
	if open["type"] != "open" {
		t.Fatalf("open frame: %v", open)
	}

	// Pause to build a backlog, then fire a stale conflicting request.
	h.do(t, "PUT", path+"/state", map[string]any{"state": "paused"}, http.StatusOK)
	receipt, _ := h.do(t, "POST", "/v1/events", map[string]any{
		"topic": "in.one", "payload": map[string]any{"c": 1},
	}, http.StatusAccepted)
	h.do(t, "PUT", path+"/state", map[string]any{
		"expected_version": 1, "state": "active",
	}, http.StatusConflict)

	// The existing connection must still be attached and able to resume.
	h.do(t, "PUT", path+"/state", map[string]any{"state": "active"}, http.StatusOK)
	frame := make(chan map[string]any, 1)
	go func() {
		var event map[string]any
		_ = decoder.Decode(&event)
		frame <- event
	}()
	select {
	case event := <-frame:
		if event["type"] != "event" {
			t.Fatalf("event frame: %v", event)
		}
		eventBody, _ := event["event"].(map[string]any)
		if asUint(t, eventBody, "sequence") != asUint(t, receipt, "sequence") {
			t.Fatalf("stream lost event: %v", event)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not deliver the queued event after conflict")
	}
}

func jsonNumber(value uint64) string {
	data, _ := json.Marshal(value)
	return string(data)
}
