package wire

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"wakefilter/internal/journal"
	"wakefilter/internal/observe"
	"wakefilter/internal/policy"
	"wakefilter/internal/relay"
)

type harness struct {
	api        *API
	broker     *relay.Server
	dataServer *http.Server
	ctrlServer *http.Server
	dataURL    string
	controlURL string
}

func newHarness(t *testing.T, settings policy.Settings) *harness {
	t.Helper()
	ledger, err := journal.Open(t.TempDir(), journal.Options{
		Recent:   settings.Journal.Recent,
		MaxBytes: settings.Journal.MaxBytes,
		Sync:     settings.Journal.Sync,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ledger.Close() })
	reader, err := observe.NewReader(settings.Observe.TaskLimit)
	if err != nil {
		t.Fatal(err)
	}
	broker := relay.New(settings, ledger)
	api := New(broker, reader, settings, log.New(io.Discard, "", 0))
	dataListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	controlListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dataServer := &http.Server{Handler: api.Data()}
	ctrlServer := &http.Server{Handler: api.Control()}
	go dataServer.Serve(dataListener)
	go ctrlServer.Serve(controlListener)
	t.Cleanup(func() {
		broker.Stop()
		dataServer.Close()
		ctrlServer.Close()
	})
	return &harness{
		api:        api,
		broker:     broker,
		dataServer: dataServer,
		ctrlServer: ctrlServer,
		dataURL:    "http://" + dataListener.Addr().String(),
		controlURL: "http://" + controlListener.Addr().String(),
	}
}

func (h *harness) do(t *testing.T, method, path string, body any) (int, map[string]any) {
	t.Helper()
	var payload io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		payload = strings.NewReader(string(raw))
	}
	request, err := http.NewRequest(method, h.dataURL+path, payload)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var decoded map[string]any
	if err := json.NewDecoder(response.Body).Decode(&decoded); err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, decoded
}

func (h *harness) subscribe(t *testing.T, include string) uint64 {
	t.Helper()
	status, created := h.do(t, http.MethodPost, "/v1/subscriptions", map[string]any{
		"selector": map[string]any{"include": []string{include}},
	})
	if status != http.StatusCreated {
		t.Fatalf("create subscription: %d %v", status, created)
	}
	return uint64(created["id"].(float64))
}

func (h *harness) publish(t *testing.T, topic string, size int) (uint64, bool) {
	t.Helper()
	payload := strings.Repeat("x", size)
	request, err := http.NewRequest(http.MethodPost, h.dataURL+"/v1/events",
		strings.NewReader(fmt.Sprintf(`{"topic":%q,"payload":{"v":%q}}`, topic, payload)))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusAccepted {
		return 0, false
	}
	var receipt map[string]any
	if err := json.NewDecoder(response.Body).Decode(&receipt); err != nil {
		t.Fatal(err)
	}
	return uint64(receipt["sequence"].(float64)), true
}

// openStream attaches a reader and consumes the opening frame. The caller
// controls whether further frames are read.
func (h *harness) openStream(t *testing.T, id uint64) (*http.Response, *bufio.Reader, map[string]any) {
	t.Helper()
	response, err := http.Get(fmt.Sprintf("%s/v1/subscriptions/%d/stream", h.dataURL, id))
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("stream status %d", response.StatusCode)
	}
	reader := bufio.NewReader(response.Body)
	return response, reader, readJSON(t, reader)
}

func readJSON(t *testing.T, reader *bufio.Reader) map[string]any {
	t.Helper()
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	var frame map[string]any
	if err := json.Unmarshal([]byte(line), &frame); err != nil {
		t.Fatalf("frame %q: %v", line, err)
	}
	return frame
}

func (h *harness) view(t *testing.T, id uint64) map[string]any {
	t.Helper()
	status, sub := h.do(t, http.MethodGet, fmt.Sprintf("/v1/subscriptions/%d", id), nil)
	if status != http.StatusOK {
		return nil
	}
	return sub
}

func (h *harness) listRetired() []map[string]any {
	response, err := http.Get(h.controlURL + "/v1/subscriptions?retired=true")
	if err != nil {
		return nil
	}
	defer response.Body.Close()
	var decoded struct {
		Retired []map[string]any `json:"retired"`
	}
	if json.NewDecoder(response.Body).Decode(&decoded) != nil {
		return nil
	}
	return decoded.Retired
}

func retiredRow(h *harness, id uint64) map[string]any {
	for _, row := range h.listRetired() {
		if uint64(row["id"].(float64)) == id {
			return row
		}
	}
	return nil
}

func countersOf(t *testing.T, row map[string]any) map[string]any {
	t.Helper()
	if row == nil {
		t.Fatal("missing subscription record")
	}
	counters, ok := row["counters"].(map[string]any)
	if !ok {
		t.Fatalf("missing counters in %v", row)
	}
	return counters
}

func assertReconciled(t *testing.T, counters map[string]any) {
	t.Helper()
	enqueued := counters["enqueued"].(float64)
	sum := 0.0
	for _, key := range []string{"flushed", "unconfirmed", "write_failed", "discarded", "inflight"} {
		sum += counters[key].(float64)
	}
	if enqueued != sum {
		t.Fatalf("counters do not reconcile: enqueued=%v accounted=%v in %v", enqueued, sum, counters)
	}
}

// TestRetirementDuringWriteStopsDispatchAndSettlesOnce closes a subscription
// while a frame is blocked in the writer and verifies that no further event
// is dispatched to it, that the attempted frame is booked as unconfirmed
// exactly once, that the queued backlog is discarded, and that a neighbouring
// subscription keeps its own reader and delivery.
func TestRetirementDuringWriteStopsDispatchAndSettlesOnce(t *testing.T) {
	settings := policy.Defaults()
	settings.Wait.Mode = policy.Interval
	settings.Wait.IntervalMS = 250
	settings.Limits.Streams = 2
	settings.Limits.WriteTimeoutMS = 500
	settings.Limits.QueueEvents = 512
	settings.Limits.QueueBytes = 8 << 20
	h := newHarness(t, settings)

	slow := h.subscribe(t, "site.**")
	neighbor := h.subscribe(t, "site.**")

	// The slow reader takes the opening frame and then stops reading, so the
	// server's writes eventually block on a full socket buffer.
	slowResp, _, slowOpen := h.openStream(t, slow)
	defer slowResp.Body.Close()

	// The neighbour keeps consuming its stream throughout.
	neighborResp, neighborReader, neighborOpen := h.openStream(t, neighbor)
	defer neighborResp.Body.Close()
	if neighborOpen["reader"].(float64) == slowOpen["reader"].(float64) {
		t.Fatalf("streams shared a reader identity: %+v", neighborOpen)
	}
	neighborSeen := make(chan uint64, 1024)
	go func() {
		for {
			frame, err := readJSONErr(neighborReader)
			if err != nil {
				close(neighborSeen)
				return
			}
			if event, ok := frame["event"].(map[string]any); ok {
				neighborSeen <- uint64(event["sequence"].(float64))
			}
		}
	}()

	// Push enough payload that the slow socket fills and a write is in
	// flight while the handler is blocked.
	for i := 0; i < 200; i++ {
		if _, ok := h.publish(t, "site.north", 30000); !ok {
			break
		}
	}
	// Wait until the slow subscription has taken a frame it cannot flush.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		c := countersOf(t, h.view(t, slow))
		if c["inflight"].(float64) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if c := countersOf(t, h.view(t, slow)); c["inflight"].(float64) == 0 {
		if got := countersOf(t, h.view(t, slow))["dequeued"].(float64); got == 0 {
			t.Fatalf("slow stream never consumed a frame: %v", got)
		}
	}
	// Confirm the neighbour kept receiving frames while the slow one stalled.
	select {
	case seq := <-neighborSeen:
		if seq == 0 {
			t.Fatal("neighbour stream did not receive an event")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("neighbour stream stayed silent")
	}

	// Retire the slow subscription mid-write.
	status, deleted := h.do(t, http.MethodDelete, fmt.Sprintf("/v1/subscriptions/%d", slow), nil)
	if status != http.StatusOK || deleted["state"] != "retired" {
		t.Fatalf("delete: %d %v", status, deleted)
	}
	// Publishing again must not dispatch to the retired subscription.
	before := countersOf(t, retiredRow(h, slow))["enqueued"].(float64)
	if _, ok := h.publish(t, "site.north", 30000); ok {
		after := countersOf(t, retiredRow(h, slow))["enqueued"].(float64)
		if after != before {
			t.Fatalf("retired subscription accepted a new dispatch: %v -> %v", before, after)
		}
	}
	// A neighbour stream must still be attached under its own identity and
	// keep receiving fresh events after the slow reader is retired.
	if got, ok := h.view(t, neighbor)["reader"]; !ok || uint64(got.(float64)) != uint64(neighborOpen["reader"].(float64)) {
		t.Fatalf("neighbour reader changed after slow retirement: %v", got)
	}
	fresh, ok := h.publish(t, "site.east", 64)
	if !ok {
		t.Fatal("fresh publish was refused")
	}
	// Drain any events the neighbour had buffered ahead of the fresh one.
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case seq, open := <-neighborSeen:
			if !open {
				t.Fatal("neighbour stream closed after slow retirement")
			}
			if seq == fresh {
				goto drained
			}
		case <-time.After(20 * time.Millisecond):
		}
	}
	t.Fatal("neighbour did not receive the fresh frame")
drained:

	// Wait for the blocked write's deadline to fire and settlement to land.
	deadline = time.Now().Add(8 * time.Second)
	var settled map[string]any
	for time.Now().Before(deadline) {
		row := retiredRow(h, slow)
		if row != nil {
			settled = countersOf(t, row)
			if settled["inflight"].(float64) == 0 {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if settled == nil {
		t.Fatal("retired subscription never appeared")
	}
	assertReconciled(t, settled)
	if settled["inflight"].(float64) != 0 {
		t.Fatalf("retired write stayed unsettled: %v", settled)
	}
	if settled["unconfirmed"].(float64) != 1 {
		t.Fatalf("expected exactly one unconfirmed attempt, got %v", settled)
	}
	if settled["discarded"].(float64) == 0 {
		t.Fatalf("expected queued backlog discarded, got %v", settled)
	}
	if row := retiredRow(h, slow); row != nil && row["settled"].(bool) != true {
		t.Fatalf("retired record not marked settled: %v", row)
	}
	if status := h.broker.Status(); !status.Reconciled {
		t.Fatalf("aggregate counters do not reconcile: %+v", status.Counters)
	}
	if got := uint64(h.view(t, neighbor)["reader"].(float64)); got != uint64(neighborOpen["reader"].(float64)) {
		t.Fatalf("neighbour reader changed during settlement: %d", got)
	}
}

func TestNormalEndReportsSettledReader(t *testing.T) {
	settings := policy.Defaults()
	settings.Wait.Mode = policy.Interval
	settings.Wait.IntervalMS = 250
	h := newHarness(t, settings)

	id := h.subscribe(t, "site.**")
	response, reader, opened := h.openStream(t, id)
	defer response.Body.Close()

	h.publish(t, "site.north", 64)
	if frame := readJSON(t, reader); frame["type"] != "event" {
		t.Fatalf("wanted an event, got %v", frame)
	}
	status, deleted := h.do(t, http.MethodDelete, fmt.Sprintf("/v1/subscriptions/%d", id), nil)
	if status != http.StatusOK || deleted["state"] != "retired" {
		t.Fatalf("delete: %d %v", status, deleted)
	}
	end := readJSON(t, reader)
	if end["type"] != "end" || end["reason"] != "retired" {
		t.Fatalf("normal end frame: %v", end)
	}
	if end["reader"].(float64) != opened["reader"].(float64) {
		t.Fatalf("end frame named the wrong reader: %v", end)
	}
	if end["settled"] != true {
		t.Fatalf("normal end reported an unsettled reader: %v", end)
	}
	if _, ok := end["inflight"]; ok {
		t.Fatalf("settled end should omit inflight: %v", end)
	}
}

func TestSlowWriteTimeoutIsDistinctFromRetirement(t *testing.T) {
	settings := policy.Defaults()
	settings.Wait.Mode = policy.Interval
	settings.Wait.IntervalMS = 250
	settings.Limits.WriteTimeoutMS = 300
	settings.Limits.Streams = 2
	settings.Limits.QueueBytes = 8 << 20
	settings.Limits.QueueEvents = 512
	h := newHarness(t, settings)

	slow := h.subscribe(t, "site.**")
	neighbor := h.subscribe(t, "site.**")
	slowResp, _, _ := h.openStream(t, slow)
	defer slowResp.Body.Close()

	neighborResp, neighborReader, neighborOpen := h.openStream(t, neighbor)
	defer neighborResp.Body.Close()
	neighborSeen := make(chan uint64, 1024)
	go func() {
		for {
			frame, err := readJSONErr(neighborReader)
			if err != nil {
				close(neighborSeen)
				return
			}
			if event, ok := frame["event"].(map[string]any); ok {
				neighborSeen <- uint64(event["sequence"].(float64))
			}
		}
	}()

	for i := 0; i < 100; i++ {
		if _, ok := h.publish(t, "site.north", 30000); !ok {
			break
		}
	}

	// The slow reader times out but the subscription itself stays live: only
	// the reader is released, so a later publish still matches it and becomes
	// a queued backlog that a new reader can drain.
	deadline := time.Now().Add(3 * time.Second)
	var timedOut bool
	for time.Now().Before(deadline) {
		if view := h.view(t, slow); view != nil && view["reader"] == nil {
			timedOut = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !timedOut {
		t.Fatal("slow reader was never released by the write deadline")
	}
	if view := h.view(t, slow); view == nil || view["state"] != "active" {
		t.Fatalf("write timeout retired the subscription: %v", view)
	}
	if counters := countersOf(t, h.view(t, slow)); counters["unconfirmed"].(float64) != 1 {
		t.Fatalf("slow timeout did not book one unconfirmed attempt: %v", counters)
	}
	// The slow subscription stays attached to the fanout, so a new event is
	// queued rather than dispatched to a reader that no longer exists.
	queued, ok := h.publish(t, "site.north", 64)
	if !ok {
		t.Fatal("publish refused after slow timeout")
	}
	if queue := h.view(t, slow)["queue"].(map[string]any)["events"].(float64); queue < 1 {
		t.Fatalf("timed-out subscription is no longer receiving: %v", h.view(t, slow))
	}
	// The neighbour is unaffected in identity and continues to receive.
	if got, ok := h.view(t, neighbor)["reader"]; !ok || uint64(got.(float64)) != uint64(neighborOpen["reader"].(float64)) {
		t.Fatalf("neighbour reader changed after slow timeout: %v", got)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case seq, open := <-neighborSeen:
			if !open {
				t.Fatal("neighbour stream closed after slow timeout")
			}
			if seq == queued {
				return
			}
		case <-time.After(20 * time.Millisecond):
		}
	}
	t.Fatal("neighbour stopped receiving after slow timeout")
}

func readJSONErr(reader *bufio.Reader) (map[string]any, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return nil, err
	}
	var frame map[string]any
	if err := json.Unmarshal([]byte(line), &frame); err != nil {
		return nil, err
	}
	return frame, nil
}
