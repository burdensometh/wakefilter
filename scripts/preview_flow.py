"""End-to-end checks for preview-bound batch commit (task 142-wakefilter-X02).

Runs one temporary WakeFilter service with a small queue limit and exercises:
  * preview returns a ticket with per-item target ids/generations;
  * token-only and event-resending bound commits deliver in batch order;
  * selector generation / target-set drift rejects the whole batch with no
    receipt and no queued frame (409 preview_changed);
  * same match count but a different subscription set is rejected;
  * unrelated subscription and policy changes do not block;
  * live capacity failure rejects (429 queue_pressure) and the ticket stays
    retryable after the backlog drains;
  * unknown tickets 404 and the legacy ticketless /v1/batches flow still works.
"""

import argparse
import contextlib
import http.client
import json
from pathlib import Path
import selectors
import subprocess
import tempfile
import urllib.error
import urllib.request


CONFIG = {
    "schema": 1,
    "wait": {"mode": "interval", "interval_ms": 250},
    "limits": {
        "subscriptions": 32,
        "streams": 32,
        "fanout": 24,
        "queue_events": 4,
        "queue_bytes": 262144,
        "body_bytes": 65536,
        "write_timeout_ms": 3000,
    },
    "journal": {"sync": True, "recent": 1024, "max_bytes": 16777216},
    "observe": {"samples": 48, "task_limit": 128},
}


def request(base, path, method="GET", payload=None, headers=None):
    body = None
    hdrs = {}
    if payload is not None:
        body = json.dumps(payload, separators=(",", ":")).encode()
        hdrs["Content-Type"] = "application/json"
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(base + path, data=body, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            raw = resp.read()
            status = resp.status
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        status = exc.code
    try:
        parsed = json.loads(raw) if raw else None
    except json.JSONDecodeError:
        parsed = raw.decode(errors="replace")
    return status, parsed


def expect(status, got_status, obj, label="request"):
    if got_status != status:
        raise AssertionError(f"{label}: expected HTTP {status}, got {got_status}: {obj}")
    return obj


@contextlib.contextmanager
def launch(binary):
    with tempfile.TemporaryDirectory(prefix="wakefilter-preview-") as directory:
        config_path = Path(directory) / "config.json"
        config_path.write_text(json.dumps(CONFIG), encoding="utf-8")
        child = subprocess.Popen(
            [binary, "-data", "127.0.0.1:0", "-control", "127.0.0.1:0",
             "-state-dir", directory, "-config", str(config_path)],
            stdout=subprocess.PIPE, text=True,
        )
        try:
            with selectors.DefaultSelector() as wait:
                wait.register(child.stdout, selectors.EVENT_READ)
                if not wait.select(5):
                    raise RuntimeError("service did not announce its listeners")
            ready = json.loads(child.stdout.readline())
            assert ready["pid"] == child.pid, ready
            yield ready
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
            child.stdout.close()


def open_stream(data, sub_id):
    host, port = data.replace("http://", "").split(":")
    conn = http.client.HTTPConnection(host, int(port), timeout=5)
    conn.request("GET", f"/v1/subscriptions/{sub_id}/stream")
    response = conn.getresponse()
    if response.status != 200:
        raise RuntimeError(f"stream open failed: {response.status} {response.read()}")
    opened = json.loads(response.readline())
    assert opened["type"] == "open", opened
    return conn, response, opened


def read_frame(response):
    raw = response.readline()
    if not raw:
        raise RuntimeError("stream closed before expected frame")
    return json.loads(raw)


def preview_flow(ready):
    data, control = ready["data_url"], ready["control_url"]
    notes = {}

    # --- Subscriptions -----------------------------------------------------
    north = expect(201, *request(data, "/v1/subscriptions", "POST", {
        "name": "north",
        "selector": {"include": ["flow.north.**"]},
    }), "create north")
    north_id = north["id"]
    other = expect(201, *request(data, "/v1/subscriptions", "POST", {
        "name": "other",
        "selector": {"include": ["flow.other.**"]},
    }), "create other")
    other_id = other["id"]

    north_conn, north_resp, north_open = open_stream(data, north_id)
    assert north_open["generation"] == 1, north_open

    try:
        # --- Scenario A: preview binds, token-only commit, ordered delivery --
        batch_a = {"events": [
            {"topic": "flow.north.temp", "key": "t", "payload": {"c": 19}},
            {"topic": "flow.north.hum", "payload": {"h": 40}},
        ]}
        plan_a = expect(200, *request(data, "/v1/batches/preview", "POST", batch_a), "preview A")
        assert plan_a["bindable"] is True, plan_a
        pid_a = plan_a["preview_id"]
        assert pid_a.startswith("pv_") and plan_a.get("expires_at"), plan_a
        assert plan_a["token"] == pid_a and plan_a["ticket_id"] == pid_a, plan_a
        assert len(plan_a["items"]) == 2, plan_a
        for item in plan_a["items"]:
            assert item["targets"] == 1, item
            assert item["bindings"] == [{"subscription": north_id, "generation": 1}], item
        commit_a = expect(202, *request(
            data, "/v1/batches/commit", "POST", {"preview_id": pid_a}), "commit A token-only")
        assert commit_a["first_sequence"] == 1 and commit_a["last_sequence"] == 2, commit_a
        assert [r["sequence"] for r in commit_a["receipts"]] == [1, 2]
        assert [r["topic"] for r in commit_a["receipts"]] == [
            "flow.north.temp", "flow.north.hum"], commit_a
        got1 = read_frame(north_resp)
        got2 = read_frame(north_resp)
        assert got1["type"] == "event" and got1["event"]["sequence"] == 1 and got1["generation"] == 1, got1
        assert got2["event"]["sequence"] == 2 and got2["generation"] == 1, got2
        assert got1["event"]["topic"] == "flow.north.temp"
        assert got2["event"]["topic"] == "flow.north.hum"
        receipt1 = expect(200, *request(control, "/v1/receipts/1"), "receipt 1")
        assert receipt1 == commit_a["receipts"][0], (receipt1, commit_a["receipts"][0])

        # --- Scenario B: generation drift -> whole batch rejected ----------
        event_b = {"topic": "flow.north.pressure", "payload": {"p": 1}}
        plan_b = expect(200, *request(data, "/v1/batches/preview", "POST", {"events": [event_b]}), "preview B")
        pid_b = plan_b["preview_id"]
        assert plan_b["items"][0]["bindings"][0]["generation"] == 1, plan_b
        replaced = expect(200, *request(
            data, f"/v1/subscriptions/{north_id}/selector", "PUT",
            {"expected_generation": 1, "selector": {"include": ["flow.north.**", "flow.extra.**"]}}),
            "replace north selector")
        assert replaced["generation"] == 2, replaced

        status_bad, body_bad = request(data, "/v1/batches", "POST", {
            "preview_id": pid_b, "events": [event_b]})
        assert status_bad == 409, (status_bad, body_bad)
        assert body_bad["code"] == "preview_changed", body_bad
        changes = body_bad["details"]["items"][0]["changes"]
        assert any(c["subscription"] == north_id and c["change"] == "generation_changed"
                   and c["expected_generation"] == 1 and c["actual_generation"] == 2
                   for c in changes), changes
        status = expect(200, *request(control, "/v1/status"), "status after B")
        assert status["journal"]["bounds"]["newest"] == 2, status["journal"]
        north_view = expect(200, *request(data, f"/v1/subscriptions/{north_id}"), "north view after B")
        assert north_view["queue"]["events"] == 0, north_view["queue"]
        assert status["counters"]["preview_stale"] >= 1, status["counters"]
        status_404, _ = request(control, "/v1/receipts/3")
        assert status_404 == 404, f"rejected batch consumed sequence 3: {status_404}"

        # --- Scenario C: unrelated sub + policy change do not block --------
        event_c = {"topic": "flow.north.dry", "payload": {"d": 0}}
        plan_c = expect(200, *request(data, "/v1/batches/preview", "POST", {"events": [event_c]}), "preview C")
        pid_c = plan_c["preview_id"]
        assert plan_c["items"][0]["bindings"] == [{"subscription": north_id, "generation": 2}], plan_c
        expect(200, *request(data, f"/v1/subscriptions/{other_id}/selector", "PUT", {
            "expected_generation": 1, "selector": {"include": ["flow.other.changed.**"]}}),
            "replace unrelated selector")
        policy = expect(200, *request(control, "/v1/policy"), "policy before change")
        expect(200, *request(control, "/v1/policy", "PUT", {
            "expected_revision": policy["revision"], "mode": "interval", "interval_ms": 300}),
            "policy change")
        commit_c = expect(202, *request(data, "/v1/batches", "POST", {
            "preview_id": pid_c, "events": [event_c]}), "commit C via /v1/batches")
        assert commit_c["first_sequence"] == 3 and commit_c["policy_revision"] == 2, commit_c
        frame_c = read_frame(north_resp)
        assert frame_c["event"]["sequence"] == 3 and frame_c["generation"] == 2, frame_c
        assert frame_c["event"]["topic"] == "flow.north.dry"
        other_view = expect(200, *request(data, f"/v1/subscriptions/{other_id}"), "other view after C")
        assert other_view["queue"]["events"] == 0, other_view["queue"]

        # --- Scenario D: same match count, different targets --------------
        s1 = expect(201, *request(data, "/v1/subscriptions", "POST", {
            "selector": {"include": ["flow.swap.one"]}}), "create swap1")["id"]
        s2 = expect(201, *request(data, "/v1/subscriptions", "POST", {
            "selector": {"include": ["flow.swap.**"]}}), "create swap2")["id"]
        event_d = {"topic": "flow.swap.one", "payload": {"z": 1}}
        plan_d = expect(200, *request(data, "/v1/batches/preview", "POST", {"events": [event_d]}), "preview D")
        pid_d = plan_d["preview_id"]
        bindings_d = plan_d["items"][0]["bindings"]
        assert [b["subscription"] for b in bindings_d] == sorted([s1, s2]), bindings_d
        assert all(b["generation"] == 1 for b in bindings_d), bindings_d

        expect(200, *request(data, f"/v1/subscriptions/{s1}/selector", "PUT", {
            "expected_generation": 1, "selector": {"include": ["flow.swap.two"]}}), "reroute swap1")
        s3 = expect(201, *request(data, "/v1/subscriptions", "POST", {
            "selector": {"include": ["flow.swap.one"]}}), "create swap3")["id"]

        status_d, body_d = request(data, "/v1/batches/commit", "POST", {
            "preview_id": pid_d, "events": [event_d]})
        assert status_d == 409 and body_d["code"] == "preview_changed", (status_d, body_d)
        dc = body_d["details"]["items"][0]["changes"]
        assert any(c["subscription"] == s1 and c["change"] == "removed" for c in dc), dc
        assert any(c["subscription"] == s3 and c["change"] == "added" for c in dc), dc
        status = expect(200, *request(control, "/v1/status"), "status after D reject")
        assert status["journal"]["bounds"]["newest"] == 3, status["journal"]
        for sid in (s1, s2, s3):
            view = expect(200, *request(data, f"/v1/subscriptions/{sid}"), f"swap {sid} view")
            assert view["queue"]["events"] == 0, (sid, view["queue"])

        fresh_d = expect(200, *request(data, "/v1/batches/preview", "POST", {"events": [event_d]}), "re-preview D")
        assert [b["subscription"] for b in fresh_d["items"][0]["bindings"]] == sorted([s2, s3]), fresh_d
        commit_d = expect(202, *request(data, "/v1/batches/commit", "POST", {
            "preview_id": fresh_d["preview_id"]}), "commit re-preview D")
        assert commit_d["first_sequence"] == 4 and commit_d["receipts"][0]["targets"] == 2, commit_d
        assert expect(200, *request(data, f"/v1/subscriptions/{s2}"))["queue"]["events"] == 1
        assert expect(200, *request(data, f"/v1/subscriptions/{s3}"))["queue"]["events"] == 1
        assert expect(200, *request(data, f"/v1/subscriptions/{s1}"))["queue"]["events"] == 0

        # --- Scenario E: capacity failure at commit, retry after drain -----
        cap_id = expect(201, *request(data, "/v1/subscriptions", "POST", {
            "selector": {"include": ["flow.cap.**"]}}), "create cap")["id"]
        event_e = {"topic": "flow.cap.one", "payload": {"n": 1}}
        plan_e = expect(200, *request(data, "/v1/batches/preview", "POST", {"events": [event_e]}), "preview E")
        pid_e = plan_e["preview_id"]
        for i, topic in enumerate(("flow.cap.a", "flow.cap.b", "flow.cap.c", "flow.cap.d"), start=5):
            published = expect(202, *request(data, "/v1/events", "POST", {
                "topic": topic, "payload": {"i": i}}), f"fill {topic}")
            assert published["sequence"] == i, published

        status_e, body_e = request(data, "/v1/batches/commit", "POST", {
            "preview_id": pid_e, "events": [event_e]})
        assert status_e == 429, (status_e, body_e)
        assert body_e["code"] == "queue_pressure", body_e
        blocked = body_e["details"]["blocked"]
        assert blocked[0]["subscription"] == cap_id and blocked[0]["reason"] == "event_limit", blocked
        status = expect(200, *request(control, "/v1/status"), "status after E reject")
        assert status["journal"]["bounds"]["newest"] == 8, status["journal"]
        assert expect(200, *request(data, f"/v1/subscriptions/{cap_id}"))["queue"]["events"] == 4

        cap_conn, cap_resp, cap_open = open_stream(data, cap_id)
        assert cap_open["subscription"] == cap_id
        try:
            for want_seq in range(5, 9):
                frame = read_frame(cap_resp)
                assert frame["event"]["sequence"] == want_seq, frame
            assert expect(200, *request(data, f"/v1/subscriptions/{cap_id}"))["queue"]["events"] == 0
            retry_e = expect(202, *request(data, "/v1/batches/commit", "POST", {"preview_id": pid_e}),
                             "retry E after drain")
            assert retry_e["first_sequence"] == 9, retry_e
            frame_e = read_frame(cap_resp)
            assert frame_e["event"]["sequence"] == 9, frame_e
        finally:
            cap_conn.close()

        # --- Misc: unknown ticket and legacy ticketless batch --------------
        status_u, body_u = request(data, "/v1/batches/commit", "POST", {"preview_id": "pv_nope"})
        assert status_u == 404 and body_u["code"] == "preview_unknown", (status_u, body_u)

        leg_id = expect(201, *request(data, "/v1/subscriptions", "POST", {
            "selector": {"include": ["flow.legacy.**"]}}), "create legacy")["id"]
        legacy = expect(202, *request(data, "/v1/batches", "POST", {"events": [
            {"topic": "flow.legacy.x", "payload": {"ok": True}}]}), "legacy batch")
        assert legacy["first_sequence"] == 10 and legacy["receipts"][0]["targets"] == 1, legacy
        assert expect(200, *request(data, f"/v1/subscriptions/{leg_id}"))["queue"]["events"] == 1

        status = expect(200, *request(control, "/v1/status"), "final status")
        counters = status["counters"]
        # A (token-only), C (via /v1/batches), D re-preview, and E retry.
        assert counters["preview_commits"] == 4, counters
        assert counters["preview_stale"] == 2, counters
        notes = {"counters": counters, "receipt_range": [1, 10]}
    finally:
        north_conn.close()

    print(json.dumps({"status": "preview flow passed", **notes}, sort_keys=True))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    options = parser.parse_args()
    with launch(options.binary) as service:
        preview_flow(service)
