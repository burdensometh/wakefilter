// Package intervalcheck exercises the observation-interval HTTP contract
// through the real wire.API router. It lives in a separate package directory
// so its helpers cannot collide with tests dropped into package wire.
package intervalcheck

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"wakefilter/internal/journal"
	"wakefilter/internal/observe"
	"wakefilter/internal/policy"
	"wakefilter/internal/relay"
	"wakefilter/internal/wire"
)

type testHarness struct {
	server *httptest.Server
	api    *wire.API
	broker *relay.Server
	ledger *journal.Store
}

func newHarness(t *testing.T, mutate func(*policy.Settings)) *testHarness {
	t.Helper()
	settings := policy.Defaults()
	settings.Observe.Intervals = 4
	settings.Observe.IntervalSamples = 16
	settings.Observe.IntervalRetentionMS = 60000
	if mutate != nil {
		mutate(&settings)
	}
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 64, MaxBytes: 1 << 20, Sync: false})
	if err != nil {
		t.Fatalf("journal: %v", err)
	}
	broker := relay.New(settings, ledger)
	reader, err := observe.NewReader(64)
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	api := wire.New(broker, reader, settings, log.New(io.Discard, "test ", 0))
	server := httptest.NewServer(api.Control())
	t.Cleanup(server.Close)
	t.Cleanup(api.CloseObservation)
	t.Cleanup(broker.Stop)
	t.Cleanup(func() { _ = ledger.Close() })
	return &testHarness{server: server, api: api, broker: broker, ledger: ledger}
}

func (h *testHarness) do(t *testing.T, method, path string, body any, wantStatus int) map[string]any {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, h.server.URL+path, reader)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	client := &http.Client{Timeout: 10 * time.Second}
	response, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	raw, _ := io.ReadAll(response.Body)
	if response.StatusCode != wantStatus {
		t.Fatalf("%s %s: want %d got %d: %s", method, path, wantStatus, response.StatusCode, string(raw))
	}
	var decoded map[string]any
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &decoded); err != nil {
			t.Fatalf("decode %s: %v body=%s", path, err, string(raw))
		}
	}
	return decoded
}

func TestHTTPIntervalLifecycleAndRecompute(t *testing.T) {
	h := newHarness(t, nil)

	index := h.do(t, http.MethodGet, "/v1/observe/intervals", nil, 200)
	limits, ok := index["limits"].(map[string]any)
	if !ok || limits["max_intervals"].(float64) != 4 {
		t.Fatalf("index limits: %+v", index["limits"])
	}

	created := h.do(t, http.MethodPost, "/v1/observe/intervals",
		map[string]any{"name": "alpha", "max_samples": 4, "retention_ms": 5000}, 201)
	id := uint64(created["id"].(float64))
	if created["status"] != "active" || created["sample_count"].(float64) != 1 ||
		created["start_sequence"].(float64) != 1 || created["mode"] != "manual" {
		t.Fatalf("create view: %+v", created)
	}

	first := h.do(t, http.MethodPost, "/v1/observe/intervals/"+itoa(id)+"/samples", nil, 201)
	if first["id"].(float64) != 2 {
		t.Fatalf("first interval sample: %+v", first)
	}
	h.do(t, http.MethodPost, "/v1/observe/intervals/"+itoa(id)+"/samples", nil, 201)
	// max_samples=4 reserves the closing slot: two interiors fill the allowed
	// interior budget (start + 2 interiors + end). A third is an explicit quota.
	problem := h.do(t, http.MethodPost, "/v1/observe/intervals/"+itoa(id)+"/samples", nil, 409)
	if problem["code"] != "interval_sample_capacity" {
		t.Fatalf("capacity problem: %+v", problem)
	}

	closed := h.do(t, http.MethodPost, "/v1/observe/intervals/"+itoa(id)+"/finish", nil, 200)
	if closed["status"] != "closed" || closed["finish_reason"] != "manual" ||
		closed["sample_count"].(float64) != 4 || closed["end_sequence"].(float64) != 4 ||
		closed["quota_exceeded"] != true {
		t.Fatalf("finish view: %+v", closed)
	}

	window := h.do(t, http.MethodGet, "/v1/observe/intervals/"+itoa(id)+"/window", nil, 200)
	if window["from"].(float64) != 1 || window["to"].(float64) != 4 ||
		window["pid"].(float64) == 0 || window["elapsed_ns"].(float64) <= 0 {
		t.Fatalf("interval window: %+v", window)
	}
	if _, ok := window["cpu_one_core_percent"].(float64); !ok {
		t.Fatalf("cpu percent missing: %+v", window)
	}
	if _, ok := window["task_coverage_partial"].(bool); !ok {
		t.Fatalf("coverage flag missing: %+v", window)
	}

	bridged := h.do(t, http.MethodGet, "/v1/observe/window?interval="+itoa(id), nil, 200)
	if bridged["to"].(float64) != 4 {
		t.Fatalf("bridge window: %+v", bridged)
	}

	series := h.do(t, http.MethodGet, "/v1/observe/intervals/"+itoa(id)+"/series?step=1", nil, 200)
	intervals, _ := series["intervals"].([]any)
	if len(intervals) != 3 {
		t.Fatalf("series intervals: %d", len(intervals))
	}

	raw := h.do(t, http.MethodGet, "/v1/observe/intervals/"+itoa(id)+"/samples/1", nil, 200)
	if raw["id"].(float64) != 1 || raw["process"] == nil {
		t.Fatalf("raw sample: %+v", raw)
	}
	listSamples := h.do(t, http.MethodGet, "/v1/observe/intervals/"+itoa(id)+"/samples", nil, 200)
	if listSamples["count"].(float64) != 4 {
		t.Fatalf("sample list: %+v", listSamples)
	}

	// Alias resource names expose the same contract.
	alias := h.do(t, http.MethodGet, "/v1/observe/sessions/"+itoa(id), nil, 200)
	if uint64(alias["id"].(float64)) != id {
		t.Fatalf("session alias: %+v", alias)
	}
	ranges := h.do(t, http.MethodGet, "/v1/observe/ranges", nil, 200)
	if _, ok := ranges["intervals"].([]any); !ok {
		t.Fatalf("range alias index: %+v", ranges)
	}

	// Unknown and malformed references are explicit.
	h.do(t, http.MethodGet, "/v1/observe/intervals/99999", nil, 404)
	h.do(t, http.MethodPost, "/v1/observe/intervals", map[string]any{"max_samples": 1}, 400)
	h.do(t, http.MethodGet, "/v1/observe/intervals/notanid", nil, 400)

	// The ordinary global sample ring keeps working independently.
	sample := h.do(t, http.MethodPost, "/v1/observe/samples", nil, 201)
	if sample["id"].(float64) != 1 {
		t.Fatalf("global sample id should be independent: %+v", sample)
	}
	h.do(t, http.MethodGet, "/v1/observe/samples", nil, 200)
	status := h.do(t, http.MethodGet, "/v1/status", nil, 200)
	if obs, ok := status["observation_intervals"].(map[string]any); !ok || obs["active"].(float64) != 0 {
		t.Fatalf("status observation block: %+v", status["observation_intervals"])
	}
}

func TestHTTPIntervalExpiryReturns410(t *testing.T) {
	h := newHarness(t, nil)
	created := h.do(t, http.MethodPost, "/v1/observe/intervals",
		map[string]any{"retention_ms": 20}, 201)
	id := uint64(created["id"].(float64))
	h.do(t, http.MethodPost, "/v1/observe/intervals/"+itoa(id)+"/finish", nil, 200)
	time.Sleep(80 * time.Millisecond)
	problem := h.do(t, http.MethodGet, "/v1/observe/intervals/"+itoa(id), nil, 410)
	if problem["code"] != "expired" {
		t.Fatalf("expiry problem: %+v", problem)
	}
	h.do(t, http.MethodGet, "/v1/observe/intervals/"+itoa(id)+"/window", nil, 410)
}

func TestHTTPIntervalQuotaAndDeleteRelease(t *testing.T) {
	h := newHarness(t, func(s *policy.Settings) {
		s.Observe.Intervals = 1
	})
	first := h.do(t, http.MethodPost, "/v1/observe/intervals", map[string]any{"name": "one"}, 201)
	id := uint64(first["id"].(float64))
	problem := h.do(t, http.MethodPost, "/v1/observe/intervals", map[string]any{"name": "two"}, 429)
	if problem["code"] != "interval_quota" {
		t.Fatalf("quota problem: %+v", problem)
	}
	h.do(t, http.MethodDelete, "/v1/observe/intervals/"+itoa(id), nil, 200)
	second := h.do(t, http.MethodPost, "/v1/observe/intervals", map[string]any{"name": "two"}, 201)
	if second["id"].(float64) != 2 {
		t.Fatalf("new interval after delete: %+v", second)
	}
	h.do(t, http.MethodGet, "/v1/observe/intervals/"+itoa(id), nil, 404)
}

func itoa(id uint64) string {
	return strconv.FormatUint(id, 10)
}
