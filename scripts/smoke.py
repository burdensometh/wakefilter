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
    print(json.dumps({
        "pid": ready["pid"],
        "connection": opened["connection"],
        "receipt_range": [first["sequence"], receipts["last_sequence"]],
        "policies": [old["revision"], revised["revision"]],
        "status": "public smoke passed",
    }, sort_keys=True))


def concurrency(ready):
    data = ready["data_url"]
    sub = call(data, "/v1/subscriptions", "POST", {
        "name": "concurrent",
        "selector": {"include": ["site.**"]},
    }, 201)
    path = f"/v1/subscriptions/{sub['id']}"
    assert sub["version"] == 1 and sub["generation"] == 1, sub

    # Pause with an observed-version precondition; a stale prepared request
    # must then be rejected without changing live state.
    paused = call(data, path + "/state", "PUT", {
        "expected_version": 1, "request_id": "pause-a", "state": "paused",
    })
    assert paused["version"] == 2, paused
    call(data, path + "/state", "PUT", {
        "expected_version": 1, "state": "active",
    }, 409)
    assert call(data, path)["state"] == "paused"

    # Retrying the completed pause, even after another operator resumes,
    # replays the original result and causes no second state change.
    call(data, path + "/state", "PUT", {"state": "active"})
    replay = call(data, path + "/state", "PUT", {
        "expected_version": 1, "request_id": "pause-a", "state": "paused",
    })
    assert replay["version"] == 2 and replay["state"] == "paused", replay
    live = call(data, path)
    assert live["version"] == 3 and live["state"] == "active", live

    # A reused request id with a different operation body is a 400, not a replay.
    call(data, path + "/state", "PUT", {
        "request_id": "pause-a", "state": "active",
    }, 400)

    # Selector replacement bumps both generation and resource version; stale
    # generation and stale version preconditions are independently rejected.
    replaced = call(data, path + "/selector", "PUT", {
        "expected_generation": 1, "expected_version": 3,
        "request_id": "selector-a",
        "selector": {"include": ["site.north.**"]},
    })
    assert replaced["generation"] == 2 and replaced["version"] == 4, replaced
    call(data, path + "/selector", "PUT", {
        "expected_generation": 1, "selector": {"include": ["site.south.**"]},
    }, 409)
    call(data, path + "/selector", "PUT", {
        "expected_version": 3, "selector": {"include": ["site.south.**"]},
    }, 409)
    selector_replay = call(data, path + "/selector", "PUT", {
        "expected_generation": 1, "expected_version": 3,
        "request_id": "selector-a",
        "selector": {"include": ["site.north.**"]},
    })
    assert selector_replay["generation"] == 2 and selector_replay["version"] == 4, selector_replay

    # Idempotent delete survives retirement: the retry returns the original
    # result while a fresh delete reports the subscription as missing.
    retired = call(data, path, "DELETE", {
        "expected_version": 4, "request_id": "delete-a",
    })
    assert retired["state"] == "retired" and retired["version"] == 5, retired
    delete_replay = call(data, path, "DELETE", {"request_id": "delete-a"})
    assert delete_replay == retired, delete_replay
    call(data, path, "DELETE", None, 404)
    print(json.dumps({
        "pid": ready["pid"],
        "subscription": sub["id"],
        "final_version": retired["version"],
        "status": "concurrency smoke passed",
    }, sort_keys=True))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    options = parser.parse_args()
    with launch(options.binary) as service:
        smoke(service)
        concurrency(service)
