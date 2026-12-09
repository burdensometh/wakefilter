"""End-to-end scenario for parallel observation intervals.

Two operators observe scheduling and traffic at the same time. Operator B's
start anchor is captured first; operator A then hammers the shared sample ring
with short-period samples and runs its own interval. The script proves that:

* each interval keeps private, non-overwriting evidence;
* a finished interval recomputes real CPU, task coverage and RX/TX activity
  from its original pinned anchors (CPU is independently recomputed here);
* expiry is an explicit 410 and quota exhaustion is an explicit 429/409;
* the ordinary sample ring and the data publish/stream path keep working.

Run: python3 -B scripts/interval_smoke.py --binary /tmp/wakefilter
"""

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


def request(base, path, method="GET", payload=None, timeout=10):
    headers = {}
    body = None
    if payload is not None:
        body = json.dumps(payload, separators=(",", ":")).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=body, method=method, headers=headers)
    try:
        response = urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as exc:
        response = exc
    with response:
        raw = response.read()
        try:
            decoded = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            decoded = {"_raw": raw.decode(errors="replace")}
    return response.status, decoded


def expect(base, path, method="GET", payload=None, status=200):
    code, body = request(base, path, method, payload)
    if code != status:
        raise RuntimeError(f"{method} {path}: expected {status}, got {code}: {body}")
    return body


@contextlib.contextmanager
def launch(binary):
    fixture = Path(__file__).resolve().parents[1] / "fixtures" / "loopback.json"
    with tempfile.TemporaryDirectory(prefix="wakefilter-interval-") as directory:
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


def parse_nano(value):
    """Parse an RFC3339Nano timestamp into integer nanoseconds since epoch."""
    text = value
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    date_part, _, time_part = text.partition("T")
    clock, _, offset = time_part.partition("+")
    if not offset:
        clock, _, offset = time_part.rpartition("-")
        offset = "-" + offset
    if "." in clock:
        hms, frac = clock.split(".", 1)
        frac = (frac + "000000000")[:9]
    else:
        hms, frac = clock, "000000000"
    y, m, d = (int(x) for x in date_part.split("-"))
    hh, mm, ss = (int(x) for x in hms.split(":"))
    # Days since epoch (civil date algorithm, good enough for comparisons).
    year = y
    if m <= 2:
        year -= 1
    era = year // 400
    yoe = year - era * 400
    doy = (153 * (m + (-3 if m > 2 else 9)) + 2) // 5 + d - 1
    doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
    days = era * 146097 + doe - 719468
    nano = ((days * 86400 + hh * 3600 + mm * 60 + ss) * 10**9) + int(frac)
    if offset:
        sign = 1 if offset[0] == "+" else -1
        oh, om = (int(x) for x in offset[1:].split(":"))
        nano -= sign * (oh * 3600 + om * 60) * 10**9
    return nano


def recompute_cpu(start_sample, end_sample):
    start_ns = parse_nano(start_sample["captured_at"])
    end_ns = parse_nano(end_sample["captured_at"])
    elapsed_s = (end_ns - start_ns) / 1e9
    ticks = (end_sample["process"]["user_ticks"] - start_sample["process"]["user_ticks"]) + \
            (end_sample["process"]["system_ticks"] - start_sample["process"]["system_ticks"])
    hz = end_sample["ticks_per_second"]
    return ticks * 100.0 / (hz * elapsed_s)


def run(ready):
    data, control = ready["data_url"], ready["control_url"]

    # A real subscriber and stream so the interval reports genuine TX bytes.
    sub = expect(data, "/v1/subscriptions", "POST", {
        "name": "interval-traffic",
        "selector": {"include": ["obs.**"]},
    }, 201)
    destination = urllib.parse.urlsplit(data)
    connection = http.client.HTTPConnection(destination.hostname, destination.port, timeout=6)
    opened = None
    try:
        connection.request("GET", f"/v1/subscriptions/{sub['id']}/stream")
        response = connection.getresponse()
        assert response.status == 200, response.status
        opened = frame(response)
        assert opened["type"] == "open" and opened["connection"] > 0, opened

        # Operator B claims its interval and its pinned start anchor FIRST.
        b = expect(control, "/v1/observe/intervals", "POST",
                   {"name": "operator-b", "max_samples": 16}, 201)
        bid = b["id"]
        assert b["status"] == "active" and b["sample_count"] == 1, b

        # Operator A floods the SHARED ring with short-period samples; with the
        # fixture ring of 48 this advances past B's would-be global start.
        for _ in range(60):
            code, body = request(control, "/v1/observe/samples", "POST")
            assert code == 201, (code, body)
        index = expect(control, "/v1/observe/samples")
        assert index["newest"] == 60 and len(index["samples"]) == 48, \
            f"shared ring should have wrapped to 48: newest={index['newest']} len={len(index['samples'])}"

        # Operator A runs its own parallel interval with frequent private points.
        a = expect(control, "/v1/observe/intervals", "POST",
                   {"name": "operator-a", "max_samples": 32}, 201)
        aid = a["id"]
        for _ in range(8):
            expect(control, f"/v1/observe/intervals/{aid}/samples", "POST", None, 201)
            time.sleep(0.005)

        # Operator B takes one mid point, then real RX/TX traffic flows.
        expect(control, f"/v1/observe/intervals/{bid}/samples", "POST", None, 201)
        for i in range(3):
            receipt = expect(data, "/v1/events", "POST", {
                "topic": f"obs.node.temp{i}", "key": f"k{i}",
                "payload": {"value": i},
            }, 202)
            event_frame = frame(response)
            assert event_frame["event"]["sequence"] == receipt["sequence"], event_frame

        # Finish B and recompute from its ORIGINAL anchors.
        closed_b = expect(control, f"/v1/observe/intervals/{bid}/finish", "POST", None, 200)
        assert closed_b["status"] == "closed" and closed_b["finish_reason"] == "manual", closed_b
        b_count = closed_b["sample_count"]
        assert b_count == 3 and closed_b["end_sequence"] == 3, closed_b

        window_b = expect(control, f"/v1/observe/intervals/{bid}/window")
        assert window_b["pid"] == ready["pid"], window_b
        assert window_b["elapsed_ns"] > 0 and window_b["from"] == 1 and window_b["to"] == 3, window_b
        assert isinstance(window_b["cpu_one_core_percent"], float), window_b
        assert isinstance(window_b["task_coverage_partial"], bool), window_b
        assert isinstance(window_b["task_deltas"], list), window_b
        activity = window_b.get("activity")
        assert activity is not None, "interval window must carry activity brackets"
        assert activity["data_write_bytes"]["max"] > 0, activity
        assert activity["data_read_bytes"]["max"] > 0, activity
        assert activity["accepted"]["max"] >= 3, activity

        start_raw = expect(control, f"/v1/observe/intervals/{bid}/samples/1")
        end_raw = expect(control, f"/v1/observe/intervals/{bid}/samples/{b_count}")
        assert start_raw["id"] == 1 and end_raw["id"] == b_count
        recomputed = recompute_cpu(start_raw, end_raw)
        reported = window_b["cpu_one_core_percent"]
        assert abs(recomputed - reported) <= max(0.05, reported * 1e-3), \
            f"CPU recompute mismatch: report={reported} recomputed={recomputed}"

        # A's independent evidence log is untouched by B and the ring flood.
        closed_a = expect(control, f"/v1/observe/intervals/{aid}/finish", "POST", None, 200)
        assert closed_a["sample_count"] == 10 and closed_a["end_sequence"] == 10, closed_a
        window_a = expect(control, f"/v1/observe/intervals/{aid}/window")
        assert window_a["from"] == 1 and window_a["to"] == 10 and window_a["pid"] == ready["pid"], window_a
        series_a = expect(control, f"/v1/observe/intervals/{aid}/series?step=1")
        assert len(series_a["intervals"]) == 9, series_a

        # The legacy global window bridge also resolves interval anchors.
        bridged = expect(control, f"/v1/observe/window?interval={bid}")
        assert bridged["to"] == 3 and bridged["pid"] == ready["pid"], bridged

        # Alias resource names serve the same contract.
        assert expect(control, f"/v1/observe/sessions/{bid}")["id"] == bid
        assert "intervals" in expect(control, "/v1/observe/ranges")

        # Explicit expiry: a short-retention finished interval becomes 410.
        exp = expect(control, "/v1/observe/intervals", "POST",
                     {"name": "ephemeral", "retention_ms": 25}, 201)
        eid = exp["id"]
        expect(control, f"/v1/observe/intervals/{eid}/finish", "POST", None, 200)
        time.sleep(0.12)
        code, body = request(control, f"/v1/observe/intervals/{eid}")
        assert code == 410 and body["code"] == "expired", (code, body)
        code, _ = request(control, f"/v1/observe/intervals/{eid}/window")
        assert code == 410, code

        # Quota is explicit. Fixture allows 4 retained intervals; A and B are
        # closed-but-retained, the expired one no longer counts.
        d = expect(control, "/v1/observe/intervals", "POST", {"name": "d"}, 201)
        e = expect(control, "/v1/observe/intervals", "POST", {"name": "e"}, 201)
        code, body = request(control, "/v1/observe/intervals", "POST", {"name": "f"})
        assert code == 429 and body["code"] == "interval_quota", (code, body)
        # Deleting a slot releases the quota immediately.
        expect(control, f"/v1/observe/intervals/{d['id']}", "DELETE", None, 200)
        g = expect(control, "/v1/observe/intervals", "POST", {"name": "g"}, 201)
        assert g["id"] > e["id"], (d, e, g)

        # Per-interval sample capacity is an explicit conflict, not silent loss.
        expect(control, f"/v1/observe/intervals/{e['id']}", "DELETE", None, 200)
        q = expect(control, "/v1/observe/intervals", "POST",
                   {"name": "capped", "max_samples": 3}, 201)
        qid = q["id"]
        expect(control, f"/v1/observe/intervals/{qid}/samples", "POST", None, 201)
        code, body = request(control, f"/v1/observe/intervals/{qid}/samples", "POST")
        assert code == 409 and body["code"] == "interval_sample_capacity", (code, body)
        expect(control, f"/v1/observe/intervals/{qid}/finish", "POST", None, 200)
        expect(control, f"/v1/observe/intervals/{qid}/window")

        # Ordinary sampling and the data path still have full resources.
        ordinary = expect(control, "/v1/observe/samples", "POST", None, 201)
        assert ordinary["id"] == 61, ordinary
        late = expect(data, "/v1/events", "POST",
                     {"topic": "obs.late", "payload": {"ok": True}}, 202)
        late_frame = frame(response)
        assert late_frame["event"]["sequence"] == late["sequence"], late_frame
        assert expect(data, "/health")["ready"] is True
        assert expect(control, "/health")["ready"] is True
        status = expect(control, "/v1/status")
        assert "observation_intervals" in status and status["running"] is True, status

        # Retire the subscription and observe the end frame.
        expect(data, f"/v1/subscriptions/{sub['id']}", "DELETE", None, 200)
        assert frame(response) == {"type": "end", "reason": "retired"}
    finally:
        connection.close()

    print(json.dumps({
        "pid": ready["pid"],
        "operator_b_interval": bid,
        "operator_a_interval": aid,
        "b_recomputed_cpu": round(recomputed, 6),
        "b_reported_cpu": round(reported, 6),
        "global_ring_newest": 61,
        "status": "interval scenario passed",
    }, sort_keys=True))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    options = parser.parse_args()
    with launch(options.binary) as service:
        run(service)
