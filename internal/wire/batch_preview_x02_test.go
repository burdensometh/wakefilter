package wire

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"testing"

	"wakefilter/internal/journal"
	"wakefilter/internal/observe"
	"wakefilter/internal/policy"
	"wakefilter/internal/relay"
	"wakefilter/internal/routes"
)

// HTTP-contract tests for preview-bound batch commits. Names carry the X02
// task prefix to avoid collisions with externally supplied test files.

type x02Problem struct {
	Code    string          `json:"code"`
	Message string          `json:"message"`
	Details json.RawMessage `json:"details"`
}

func x02WireAPI(t *testing.T) (*API, *relay.Server) {
	t.Helper()
	ledger, err := journal.Open(t.TempDir(), journal.Options{Recent: 32, MaxBytes: 1 << 20, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ledger.Close() })
	settings := policy.Defaults()
	reader, err := observe.NewReader(settings.Observe.TaskLimit)
	if err != nil {
		t.Fatal(err)
	}
	broker := relay.New(settings, ledger)
	t.Cleanup(broker.Stop)
	api := New(broker, reader, settings, log.New(io.Discard, "x02-test ", 0))
	return api, broker
}

func x02PostJSON(t *testing.T, handler http.Handler, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1"+path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	return recorder
}

func x02Decode[T any](t *testing.T, recorder *httptest.ResponseRecorder) T {
	t.Helper()
	var value T
	if err := json.Unmarshal(recorder.Body.Bytes(), &value); err != nil {
		t.Fatalf("decode %q: %v (body %s)", recorder.Body.String(), err, recorder.Body.String())
	}
	return value
}

func TestX02WirePreviewCommitLifecycleAndConflict(t *testing.T) {
	api, broker := x02WireAPI(t)
	handler := api.Data()

	sub, err := broker.Create(relay.Create{Selector: routes.Selector{Include: []string{"wire.**"}}})
	if err != nil {
		t.Fatal(err)
	}

	previewBody := map[string]any{"events": []map[string]any{
		{"topic": "wire.one", "payload": map[string]int{"n": 1}},
	}}
	recorder := x02PostJSON(t, handler, "/v1/batches/preview", previewBody)
	if recorder.Code != http.StatusOK {
		t.Fatalf("preview status = %d body=%s", recorder.Code, recorder.Body.String())
	}
	plan := x02Decode[relay.BatchPlan](t, recorder)
	if !plan.Bindable || plan.PreviewID == "" || len(plan.Items[0].Bindings) != 1 {
		t.Fatalf("bad plan: %+v", plan)
	}
	if plan.Items[0].Bindings[0].Subscription != sub.ID || plan.Items[0].Bindings[0].Generation != 1 {
		t.Fatalf("bad binding: %+v", plan.Items[0].Bindings)
	}

	// Drift the target generation while the topic still matches, then commit
	// with the same events: the generation change alone must reject.
	if _, err := broker.Replace(sub.ID, relay.Replace{
		Expected: 1,
		Selector: routes.Selector{Include: []string{"wire.**", "wire.extra.**"}},
	}); err != nil {
		t.Fatal(err)
	}
	recorder = x02PostJSON(t, handler, "/v1/batches/commit", map[string]any{
		"preview_id": plan.PreviewID,
		"events":     previewBody["events"],
	})
	if recorder.Code != http.StatusConflict {
		t.Fatalf("conflict status = %d body=%s", recorder.Code, recorder.Body.String())
	}
	problem := x02Decode[x02Problem](t, recorder)
	if problem.Code != relay.PreviewChanged {
		t.Fatalf("problem code = %q, want %q", problem.Code, relay.PreviewChanged)
	}
	var details struct {
		Items []relay.ItemChange `json:"items"`
	}
	if err := json.Unmarshal(problem.Details, &details); err != nil || len(details.Items) != 1 {
		t.Fatalf("bad details %s: %v", problem.Details, err)
	}
	if changes := details.Items[0].Changes; len(changes) != 1 || changes[0].Change != "generation_changed" {
		t.Fatalf("bad changes: %+v", details.Items[0].Changes)
	}
	if broker.Status().Journal.Bounds.Newest != 0 {
		t.Fatal("conflicting commit consumed a sequence")
	}

	// Unknown ticket is 404 with the stable code.
	recorder = x02PostJSON(t, handler, "/v1/batches/commit", map[string]any{"preview_id": "pv_missing"})
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("unknown status = %d", recorder.Code)
	}
	if problem := x02Decode[x02Problem](t, recorder); problem.Code != relay.PreviewUnknown {
		t.Fatalf("unknown code = %q", problem.Code)
	}

	// A fresh preview against the new generation commits token-only via the
	// extended /v1/batches endpoint and the token alias.
	fresh := x02PostJSON(t, handler, "/v1/batches/preview", previewBody)
	if fresh.Code != http.StatusOK {
		t.Fatalf("fresh preview = %d %s", fresh.Code, fresh.Body.String())
	}
	freshPlan := x02Decode[relay.BatchPlan](t, fresh)
	if freshPlan.Items[0].Bindings[0].Generation != 2 {
		t.Fatalf("fresh binding gen = %+v", freshPlan.Items[0].Bindings[0])
	}
	recorder = x02PostJSON(t, handler, "/v1/batches", map[string]any{"token": freshPlan.PreviewID})
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("alias commit status = %d body=%s", recorder.Code, recorder.Body.String())
	}
	receipt := x02Decode[relay.BatchReceipt](t, recorder)
	if receipt.FirstSequence != 1 || receipt.LastSequence != 1 || receipt.Receipts[0].Targets != 1 {
		t.Fatalf("bad receipt: %+v", receipt)
	}
}

func TestX02WireCommitRequiresReference(t *testing.T) {
	api, _ := x02WireAPI(t)
	recorder := x02PostJSON(t, api.Data(), "/v1/batches/commit", map[string]any{
		"events": []map[string]any{{"topic": "wire.x", "payload": 1}},
	})
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d body=%s", recorder.Code, recorder.Body.String())
	}
	problem := x02Decode[x02Problem](t, recorder)
	if problem.Code != "invalid" {
		t.Fatalf("code = %q, want invalid", problem.Code)
	}
}

func TestX02WirePreviewReferenceAliases(t *testing.T) {
	api, broker := x02WireAPI(t)
	handler := api.Data()
	sub, err := broker.Create(relay.Create{Selector: routes.Selector{Include: []string{"alias.**"}}})
	if err != nil {
		t.Fatal(err)
	}
	events := []map[string]any{{"topic": "alias.one", "payload": map[string]int{"v": 1}}}
	previewBody := map[string]any{"events": events}

	first := x02PostJSON(t, handler, "/v1/batches/preview", previewBody)
	if first.Code != http.StatusOK {
		t.Fatalf("preview 1: %d %s", first.Code, first.Body.String())
	}
	firstPlan := x02Decode[relay.BatchPlan](t, first)

	// Object-form reference: {"preview": {"preview_id": ...}} with no events.
	recorder := x02PostJSON(t, handler, "/v1/batches/commit", map[string]any{
		"preview": map[string]string{"preview_id": firstPlan.PreviewID},
	})
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("object alias commit = %d body=%s", recorder.Code, recorder.Body.String())
	}
	if receipt := x02Decode[relay.BatchReceipt](t, recorder); receipt.FirstSequence != 1 {
		t.Fatalf("object alias receipt: %+v", receipt)
	}

	// Header reference with the batch events in the body.
	second := x02PostJSON(t, handler, "/v1/batches/preview", previewBody)
	secondPlan := x02Decode[relay.BatchPlan](t, second)
	raw, _ := json.Marshal(previewBody)
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/batches", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-WakeFilter-Preview-Id", secondPlan.PreviewID)
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("header alias commit = %d body=%s", recorder.Code, recorder.Body.String())
	}
	receipt := x02Decode[relay.BatchReceipt](t, recorder)
	if receipt.FirstSequence != 2 || receipt.Receipts[0].Targets != 1 {
		t.Fatalf("header alias receipt: %+v", receipt)
	}
	view, err := broker.View(sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Queue.Events != 2 {
		t.Fatalf("target queue = %d, want 2", view.Queue.Events)
	}
}
