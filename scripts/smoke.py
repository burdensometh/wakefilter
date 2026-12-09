"""Exercise the public API and a real HTTP stream under a live policy switch."""

import argparse
import contextlib
import http.client
import json
from pathlib import Path
import selectors
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request


def call(base, path, method="GET", payload=None, status=200):
    headers = {}
    body = None
    if payload is not None:
        body = json.dumps(payload, separators=(",", ":")).encode()
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(base + path, data=body, method=method, headers=headers)
    try:
        response = urllib.request.urlopen(request, timeout=5)
    except urllib.error.HTTPError as exc:
        response = exc
    with response:
        result = json.load(response)
        if response.status != status:
            raise RuntimeError(f"{method} {path}: expected {status}, got {response.status}: {result}")
    return result


@contextlib.contextmanager
def launch(binary):
    fixture = Path(__file__).resolve().parents[1] / "fixtures" / "loopback.json"
    with tempfile.TemporaryDirectory(prefix="wakefilter-smoke-") as directory:
        child = subprocess.Popen(
            [binary, "-data", "127.0.0.1:0", "-control", "127.0.0.1:0",
             "-state-dir", directory, "-config", str(fixture)],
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


def frame(response):
    raw = response.readline()
    if not raw:
        raise RuntimeError("stream closed before the expected frame")
    return json.loads(raw)


def handoff_smoke(data, control):
    """Exercise an online reader handoff on a second subscription."""
    sub = call(data, "/v1/subscriptions", "POST", {
        "name": "handoff",
        "selector": {"include": ["site.handoff.**"]},
    }, 201)
    path = f"/v1/subscriptions/{sub['id']}"
    destination = urllib.parse.urlsplit(data)

    def connect():
        conn = http.client.HTTPConnection(destination.hostname, destination.port, timeout=6)
        conn.request("GET", path + "/stream")
        response = conn.getresponse()
        assert response.status == 200, response.status
        return conn, response

    old_conn, old_stream = connect()
    try:
        opened = frame(old_stream)
        assert opened["type"] == "open" and "handoff" not in opened, opened
        old_reader = opened["reader"]

        # A second plain attach while the incumbent is online is still refused.
        # The stream endpoint frames every response as NDJSON, so read its
        # single error frame directly instead of expecting a bounded HTTP body.
        refused = http.client.HTTPConnection(destination.hostname, destination.port, timeout=6)
        try:
            refused.request("GET", path + "/stream", headers={"Connection": "close"})
            response = refused.getresponse()
            body = json.loads(response.readline())
            assert response.status == 409 and body["code"] == "conflict", body
        finally:
            refused.close()

        # Timeout rollback against an unresponsive incumbent is covered by
        # the Go unit tests; a healthy incumbent always drains the handoff
        # signal promptly, so an HTTP timeout cannot be forced deterministically.

        kept = call(data, "/v1/events", "POST", {
            "topic": "site.handoff.keep", "payload": {"v": 1},
        }, 202)
        assert frame(old_stream)["event"]["sequence"] == kept["sequence"]

        expected = [kept["sequence"]]
        # Queue a backlog behind the incumbent before the successor arrives.
        backlog = call(data, "/v1/batches", "POST", {"events": [
            {"topic": "site.handoff.a", "payload": {"v": 2}},
            {"topic": "site.handoff.b", "payload": {"v": 3}},
        ]}, 202)
        expected.extend(row["sequence"] for row in backlog["receipts"])

        # The successor registers while backlog frames are still queued. The
        # handoff boundary is whatever the incumbent has dequeued by then.
        new_conn = http.client.HTTPConnection(destination.hostname, destination.port, timeout=6)
        new_conn.request("GET", path + "/stream?handoff=true&timeout_ms=5000")
        new_stream = new_conn.getresponse()
        assert new_stream.status == 200, new_stream.status

        # The incumbent drains whatever it still owns, then is asked to leave.
        incumbent_seen = [kept["sequence"]]
        while True:
            item = frame(old_stream)
            if item["type"] == "end":
                ending = item
                break
            incumbent_seen.append(item["event"]["sequence"])
        assert ending["reason"] == "handoff", ending
        assert ending["handoff"]["from_reader"] == old_reader, ending
        boundary = ending["handoff"]["last_sequence"]
        assert boundary == incumbent_seen[-1], (boundary, incumbent_seen)
        new_reader = ending["handoff"]["to_reader"]

        new_open = frame(new_stream)
        assert new_open["type"] == "open", new_open
        assert new_open["reader"] == new_reader and new_open["reader"] != old_reader, new_open
        assert new_open["handoff"] == ending["handoff"], (new_open, ending)

        # The successor drains every frame the incumbent did not dequeue, in
        # sequence order, followed by events admitted after the handoff.
        later = call(data, "/v1/events", "POST", {
            "topic": "site.handoff.c", "payload": {"v": 4},
        }, 202)
        expected.append(later["sequence"])
        successor_seen = []
        for _ in range(len(expected) - len(incumbent_seen)):
            item = frame(new_stream)
            assert item["type"] == "event", item
            successor_seen.append(item["event"]["sequence"])

        covered = incumbent_seen + successor_seen
        assert covered == expected, (covered, expected)
        assert len(set(covered)) == len(covered), f"duplicate sequence: {covered}"

        view = call(data, path)
        assert view["reader"] == new_reader, view
        status = call(control, "/v1/status")
        assert status["counters"]["handoffs_completed"] >= 1, status["counters"]

        # Retiring the subscription ends the successor's stream as before.
        call(data, path, "DELETE")
        assert frame(new_stream) == {"type": "end", "reason": "retired"}
    finally:
        old_conn.close()


def smoke(ready):
    data, control = ready["data_url"], ready["control_url"]
    sub = call(data, "/v1/subscriptions", "POST", {
        "name": "smoke",
        "selector": {"include": ["site.**"], "exclude": ["site.private.**"]},
    }, 201)
    path = f"/v1/subscriptions/{sub['id']}"
    destination = urllib.parse.urlsplit(data)
    connection = http.client.HTTPConnection(destination.hostname, destination.port, timeout=4)
    try:
        connection.request("GET", path + "/stream")
        with connection.getresponse() as response:
            assert response.status == 200, response.status
            opened = frame(response)
            assert opened["type"] == "open" and opened["connection"] > 0, opened
            value = {"topic": "site.north.status", "key": "first", "payload": {"value": 17}}
            first = call(data, "/v1/events", "POST", value, 202)
            first_frame = frame(response)
            assert first_frame["event"]["sequence"] == first["sequence"], first_frame
            assert first_frame["generation"] == 1, first_frame
            assert call(control, f"/v1/receipts/{first['sequence']}") == first

            old = call(control, "/v1/policy")
            revised = call(control, "/v1/policy", "PUT", {
                "expected_revision": old["revision"], "mode": "interval", "interval_ms": 300,
            })
            assert revised["revision"] == old["revision"] + 1, revised
            call(control, "/v1/policy", "PUT", {"expected_revision": old["revision"], "mode": "adaptive"}, 409)

            call(data, path + "/state", "PUT", {"state": "paused"})
            batch = {"events": [
                {"topic": "site.door", "payload": {"state": "closed"}},
                {"topic": "site.motion", "payload": {"state": "still"}},
            ]}
            plan = call(data, "/v1/batches/preview", "POST", batch)
            assert plan["bindable"] and len(plan["items"]) == 2, plan
            receipts = call(data, "/v1/batches", "POST", batch, 202)
            assert receipts["first_sequence"] + 1 == receipts["last_sequence"], receipts
            view = call(data, path)
            assert view["queue"]["events"] == 2 and view["reader"] == opened["reader"], view
            call(data, path + "/state", "PUT", {"state": "active"})
            assert [frame(response)["event"]["sequence"] for _ in range(2)] == [
                row["sequence"] for row in receipts["receipts"]
            ]

            conn = call(control, f"/v1/connections/{opened['connection']}")
            assert conn["streaming"] and conn["last_reader"] == opened["reader"], conn
            assert conn["write_bytes"] > 0 and conn["state"] == "active", conn
            a = call(control, "/v1/observe/samples", "POST", status=201)
            time.sleep(0.08)
            b = call(control, "/v1/observe/samples", "POST", status=201)
            sample = call(control, f"/v1/observe/window?from={a['id']}&to={b['id']}")
            assert sample["pid"] == ready["pid"] and sample["elapsed_ns"] > 0, sample

            journal = call(control, "/v1/journal/check")
            assert journal["complete"] and journal["records"] == 3 and journal["batches"] == 1, journal
            export = call(control, "/v1/journal/export?limit=1")
            assert export["receipts"] == [first] and export["next"], export
            cursor = urllib.parse.quote(export["next"], safe="")
            rest = call(control, f"/v1/journal/export?cursor={cursor}")
            assert rest["complete"] and rest["receipts"] == receipts["receipts"], rest
            call(data, path, "DELETE")
            assert frame(response) == {"type": "end", "reason": "retired"}
    finally:
        connection.close()
    handoff_smoke(data, control)
    print(json.dumps({
        "pid": ready["pid"],
        "connection": opened["connection"],
        "receipt_range": [first["sequence"], receipts["last_sequence"]],
        "policies": [old["revision"], revised["revision"]],
        "status": "public smoke passed",
    }, sort_keys=True))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    options = parser.parse_args()
    with launch(options.binary) as service:
        smoke(service)
