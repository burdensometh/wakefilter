package wire

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"wakefilter/internal/journal"
	"wakefilter/internal/observe"
	"wakefilter/internal/policy"
	"wakefilter/internal/relay"
)

type trialHTTPFixture struct {
	api    *API
	server *httptest.Server
	broker *relay.Server
	ledger *journal.Store
}

func newTrialHTTPFixture(t *testing.T) *trialHTTPFixture {
	t.Helper()
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 64, MaxBytes: 1 << 20, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	settings := policy.Defaults()
	reader, err := observe.NewReader(settings.Observe.TaskLimit)
	if err != nil {
		t.Fatal(err)
	}
	broker := relay.New(settings, ledger)
	api := New(broker, reader, settings, log.New(io.Discard, "", 0))
	server := httptest.NewServer(api.Control())
	t.Cleanup(func() {
		server.Close()
		broker.Stop()
		_ = ledger.Close()
	})
	return &trialHTTPFixture{api: api, server: server, broker: broker, ledger: ledger}
}

func (f *trialHTTPFixture) do(t *testing.T, method, path string, body any) (int, map[string]any, http.Header) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, f.server.URL+path, reader)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	raw, _ := io.ReadAll(response.Body)
	var decoded map[string]any
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &decoded); err != nil {
			t.Fatalf("decode %s %s: %v (body %s)", method, path, err, raw)
		}
	}
	return response.StatusCode, decoded, response.Header
}

func TestTrialHTTPLifecycle(t *testing.T) {
	f := newTrialHTTPFixture(t)

	// Empty record page.
	status, list, _ := f.do(t, http.MethodGet, "/v1/policy/trials", nil)
	if status != http.StatusOK || list["active"] != nil {
		t.Fatalf("initial list: %d %+v", status, list)
	}
	trials, ok := list["trials"].([]any)
	if !ok || len(trials) != 0 {
		t.Fatalf("initial trials: %+v", list["trials"])
	}

	// Missing content type is rejected.
	req, _ := http.NewRequest(http.MethodPost, f.server.URL+"/v1/policy/trials", bytes.NewReader([]byte(`{}`)))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("content-type status %d", resp.StatusCode)
	}

	// Create a canonical trial.
	status, trial, headers := f.do(t, http.MethodPost, "/v1/policy/trials", map[string]any{
		"expected_revision": 1, "mode": "interval", "interval_ms": 250,
		"duration_ms": 5000, "reason": "http probe",
	})
	if status != http.StatusCreated {
		t.Fatalf("create trial status %d body %+v", status, trial)
	}
	if headers.Get("Location") != "/v1/policy/trials/1" {
		t.Fatalf("location %q", headers.Get("Location"))
	}
	if trial["id"].(float64) != 1 || trial["status"] != "trialing" || trial["mode"] != "interval" ||
		trial["interval_ms"].(float64) != 250 || trial["base_revision"].(float64) != 1 {
		t.Fatalf("trial body: %+v", trial)
	}
	if wait, ok := trial["base_wait"].(map[string]any); !ok || wait["mode"] != "adaptive" {
		t.Fatalf("base_wait snapshot: %+v", trial["base_wait"])
	}

	// Duplicate active trial conflicts; stale base conflicts; bad duration 400.
	if status, body, _ := f.do(t, http.MethodPost, "/v1/policy/trials", map[string]any{
		"expected_revision": 1, "mode": "adaptive", "duration_ms": 5000,
	}); status != http.StatusConflict || body["code"] != "conflict" {
		t.Fatalf("duplicate trial: %d %+v", status, body)
	}
	if status, body, _ := f.do(t, http.MethodPost, "/v1/policy/trials", map[string]any{
		"expected_revision": 99, "mode": "interval", "duration_ms": 5000,
	}); status != http.StatusConflict {
		t.Fatalf("stale base: %d %+v", status, body)
	}
	if status, body, _ := f.do(t, http.MethodPost, "/v1/policy/trials", map[string]any{
		"expected_revision": 1, "mode": "interval", "interval_ms": 250, "duration_ms": 5,
	}); status != http.StatusBadRequest || body["code"] != "invalid" {
		t.Fatalf("bad duration: %d %+v", status, body)
	}
	if status, body, _ := f.do(t, http.MethodPost, "/v1/policy/trials", map[string]any{
		"expected_revision": 1, "mode": "interval", "duration_ms": 5000, "unknown": 1,
	}); status != http.StatusBadRequest {
		t.Fatalf("unknown field: %d %+v", status, body)
	}

	// Read one record and the status exposure.
	if status, got, _ := f.do(t, http.MethodGet, "/v1/policy/trials/1", nil); status != 200 || got["status"] != "trialing" {
		t.Fatalf("get trial: %d %+v", status, got)
	}
	if status, active, _ := f.do(t, http.MethodGet, "/v1/policy/trials/active", nil); status != 200 || active["id"].(float64) != 1 {
		t.Fatalf("active trial: %d %+v", status, active)
	}
	if status, st, _ := f.do(t, http.MethodGet, "/v1/status", nil); status != 200 {
		t.Fatalf("status: %d", status)
	} else if active, ok := st["trial"].(map[string]any); !ok || active["id"].(float64) != 1 {
		t.Fatalf("status trial: %+v", st["trial"])
	}
	if status, _, _ := f.do(t, http.MethodGet, "/v1/policy/trials/42", nil); status != http.StatusNotFound {
		t.Fatalf("unknown trial get status %d", status)
	}

	// Confirm through the sub-resource action.
	status, confirmed, _ := f.do(t, http.MethodPost, "/v1/policy/trials/1/confirm", map[string]any{})
	if status != 200 || confirmed["status"] != "confirmed" || confirmed["confirmed_revision"].(float64) != 2 {
		t.Fatalf("confirm: %d %+v", status, confirmed)
	}
	if status, policyView, _ := f.do(t, http.MethodGet, "/v1/policy", nil); status != 200 {
		t.Fatalf("get policy: %d", status)
	} else if policyView["revision"].(float64) != 2 {
		t.Fatalf("policy revision after confirm: %+v", policyView)
	} else if wait, ok := policyView["wait"].(map[string]any); !ok || wait["mode"] != "interval" || wait["interval_ms"].(float64) != 250 {
		t.Fatalf("policy wait after confirm: %+v", policyView["wait"])
	}
	// Confirming again is a conflict.
	if status, _, _ := f.do(t, http.MethodPost, "/v1/policy/trials/1/confirm", map[string]any{}); status != http.StatusConflict {
		t.Fatalf("re-confirm status %d", status)
	}
	// No active trial remains after confirmation.
	if status, _, _ := f.do(t, http.MethodGet, "/v1/policy/trials/active", nil); status != http.StatusNotFound {
		t.Fatalf("active after confirm status %d", status)
	}

	// Singular alias path with a duration spelling alias and nested wait.
	status, second, _ := f.do(t, http.MethodPost, "/v1/policy/trial", map[string]any{
		"expected_revision": 2,
		"wait":              map[string]any{"mode": "adaptive"},
		"ttl_ms":            5000,
	})
	if status != http.StatusCreated || second["id"].(float64) != 2 || second["mode"] != "adaptive" {
		t.Fatalf("alias create: %d %+v", status, second)
	}
	// Collection-level confirm by body.
	status, done, _ := f.do(t, http.MethodPost, "/v1/policy/trials/confirm", map[string]any{"trial_id": 2})
	if status != 200 || done["status"] != "confirmed" || done["confirmed_revision"].(float64) != 3 {
		t.Fatalf("body confirm: %d %+v", status, done)
	}
}

func TestTrialHTTPExpiryViaControlPlane(t *testing.T) {
	f := newTrialHTTPFixture(t)

	status, trial, _ := f.do(t, http.MethodPost, "/v1/policy/trials", map[string]any{
		"expected_revision": 1, "mode": "interval", "interval_ms": 250, "duration_ms": 120,
	})
	if status != 201 {
		t.Fatalf("create: %d %+v", status, trial)
	}
	id := int(trial["id"].(float64))

	deadline := time.Now().Add(3 * time.Second)
	var record map[string]any
	for time.Now().Before(deadline) {
		if status, got, _ := f.do(t, http.MethodGet, fmt.Sprintf("/v1/policy/trials/%d", id), nil); status == 200 {
			record = got
			if got["status"] == "expired" {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if record["status"] != "expired" {
		t.Fatalf("trial did not expire via HTTP: %+v", record)
	}
	if record["restored_revision"].(float64) != 2 {
		t.Fatalf("expiry record: %+v", record)
	}
	if status, policyView, _ := f.do(t, http.MethodGet, "/v1/policy", nil); status != 200 || policyView["revision"].(float64) != 2 {
		t.Fatalf("policy after expiry: %d %+v", status, policyView)
	}
}

func TestTrialHTTPDecisionAlias(t *testing.T) {
	f := newTrialHTTPFixture(t)

	status, trial, _ := f.do(t, http.MethodPost, "/v1/policy/trials", map[string]any{
		"expected_revision": 1, "mode": "interval", "interval_ms": 250, "duration_ms": 5000,
	})
	if status != 201 {
		t.Fatalf("create: %d %+v", status, trial)
	}
	id := int(trial["id"].(float64))

	// Generic decision endpoint with the confirm synonym.
	status, decided, _ := f.do(t, http.MethodPost, fmt.Sprintf("/v1/policy/trials/%d/decision", id),
		map[string]any{"decision": "keep"})
	if status != 200 || decided["status"] != "confirmed" || decided["confirmed_revision"].(float64) != 2 {
		t.Fatalf("decision keep: %d %+v", status, decided)
	}

	// A second trial resolved through the singular decision route with cancel.
	status, second, _ := f.do(t, http.MethodPost, "/v1/policy/trial", map[string]any{
		"expected_revision": 2, "mode": "adaptive", "duration_ms": 5000,
	})
	if status != 201 {
		t.Fatalf("create second: %d %+v", status, second)
	}
	status, cancelled, _ := f.do(t, http.MethodPost, "/v1/policy/trial/2/decision", map[string]any{"action": "reject"})
	if status != 200 || cancelled["status"] != "cancelled" || cancelled["restored_revision"].(float64) != 3 {
		t.Fatalf("decision reject: %d %+v", status, cancelled)
	}

	// Unknown decision values are invalid input.
	status, _, _ = f.do(t, http.MethodPost, "/v1/policy/trials/2/decision", map[string]any{"decision": "maybe"})
	if status != http.StatusBadRequest {
		t.Fatalf("bad decision status %d", status)
	}
}

func TestTrialHTTPFenceAgainstOtherOperator(t *testing.T) {
	f := newTrialHTTPFixture(t)

	_, trial, _ := f.do(t, http.MethodPost, "/v1/policy/trials", map[string]any{
		"expected_revision": 1, "mode": "interval", "interval_ms": 250, "duration_ms": 400,
	})
	id := int(trial["id"].(float64))

	// Other operator replaces the policy with CAS on revision 1.
	status, updated, _ := f.do(t, http.MethodPut, "/v1/policy", map[string]any{
		"expected_revision": 1, "mode": "adaptive", "interval_ms": 1000, "reason": "other",
	})
	if status != 200 || updated["revision"].(float64) != 2 {
		t.Fatalf("other operator update: %d %+v", status, updated)
	}

	deadline := time.Now().Add(3 * time.Second)
	var record map[string]any
	for time.Now().Before(deadline) {
		if status, got, _ := f.do(t, http.MethodGet, fmt.Sprintf("/v1/policy/trials/%d", id), nil); status == 200 {
			record = got
			if got["status"] == "superseded" {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if record["status"] != "superseded" || record["superseded_revision"].(float64) != 2 {
		t.Fatalf("fence record: %+v", record)
	}
	status, policyView, _ := f.do(t, http.MethodGet, "/v1/policy", nil)
	if status != 200 || policyView["revision"].(float64) != 2 {
		t.Fatalf("replacement must survive expiry: %d %+v", status, policyView)
	}
	if wait := policyView["wait"].(map[string]any); wait["interval_ms"].(float64) != 1000 {
		t.Fatalf("replacement wait overwritten: %+v", wait)
	}
	historyStatus, history, _ := f.do(t, http.MethodGet, "/v1/policy/history", nil)
	if historyStatus != 200 || history["current_revision"].(float64) != 2 {
		t.Fatalf("history after fenced expiry: %d %+v", historyStatus, history)
	}
}
