"""Compare process CPU of two wakefilter binaries under identical load.

Same subscriptions, same events, same receiver for both. Measures process CPU
ticks (user+system) via /v1/observe/window during a steady publish+delivery
window, then checks delivery semantics: duplicate includes deliver once,
excludes apply, online selector replacement is reflected in preview/receipts/
stream, and capacity shortage rejects a whole batch without consuming sequence.
"""

import argparse
import contextlib
import http.client
import json
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ZONES = 5
BULK_ZONES = 45
MEASURE_BATCHES = 900
BATCH = 32

CONFIG = {
    "schema": 1,
    "wait": {"mode": "adaptive", "interval_ms": 500},
    "limits": {
        "subscriptions": 1024,
        "streams": 32,
        "fanout": 64,
        "queue_events": 4096,
        "queue_bytes": 262144,
    },
    "journal": {"sync": True, "recent": 32768, "max_bytes": 268435456},
    "observe": {"samples": 64, "task_limit": 256},
}


def expr_parts(raw):
    return raw.split(".")


def expr_match(parts, topic):
    for i, part in enumerate(parts):
        if part == "**":
            return True
        if i >= len(topic):
            return False
        if part != "*" and part != topic[i]:
            return False
    return len(parts) == len(topic)


def selector_matches(spec, topic_name):
    topic = topic_name.split(".")
    for raw in spec.get("exclude") or []:
        if expr_match(expr_parts(raw), topic):
            return False
    for raw in spec["include"]:
        if expr_match(expr_parts(raw), topic):
            return True
    return False


def build_subscriptions():
    """Deterministic subscription set: (name, selector) pairs."""
    subs = []
    for i in range(BULK_ZONES):
        zone = f"bench.zone{i + ZONES}"
        for k in range(21):
            selector = {"include": [f"{zone}.**", "bench.shared.*"]}
            if k % 3 == 0:
                selector["exclude"] = [f"{zone}.hidden.**"]
            if k % 7 == 0:
                selector["include"].append(f"{zone}.sensor.temp")
            subs.append((f"bulk-{i}-{k}", selector))
    subs.append(("overlap", {"include": ["bench.**", "bench.zone0.**", "bench.zone0.sensor.temp"]}))
    for z in range(ZONES):
        subs.append((f"zone-{z}", {"include": [f"bench.zone{z}.**"]}))
    subs.append(("pattern-a", {"include": ["bench.*.sensor.temp"]}))
    subs.append(("pattern-b", {"include": ["bench.*.sensor.temp", "bench.zone2.**"]}))
    subs.append(("guarded", {"include": ["bench.**"], "exclude": ["bench.private.**", "bench.zone3.**"]}))
    subs.append(("swap", {"include": ["other.**"]}))
    return subs


def event_topics():
    """The exact topic sequence published to every binary, cycling deterministically."""
    topics = []
    for i in range(MEASURE_BATCHES * BATCH):
        if i % 97 == 96:
            topics.append("bench.private.x")
        else:
            topics.append(f"bench.zone{i % ZONES}.sensor.temp")
    return topics


def batches_of(topics):
    for start in range(0, len(topics), BATCH):
        yield [
            {"topic": name, "key": f"k{start // BATCH}", "payload": {"n": start, "v": "x" * 24}}
            for name in topics[start:start + BATCH]
        ]


class Client:
    def __init__(self, base):
        self.base = base
        parsed = urllib.parse.urlsplit(base)
        self.address = (parsed.hostname, parsed.port)
        self.conn = self._connect()

    def _connect(self):
        return http.client.HTTPConnection(*self.address, timeout=30)

    def call(self, method, path, payload=None, expect=200):
        body = None
        headers = {}
        if payload is not None:
            body = json.dumps(payload, separators=(",", ":")).encode()
            headers["Content-Type"] = "application/json"
        for attempt in range(2):
            try:
                self.conn.request(method, path, body=body, headers=headers)
                response = self.conn.getresponse()
                data = response.read()
                break
            except (BrokenPipeError, ConnectionResetError, http.client.HTTPException):
                if attempt == 1:
                    raise
                self.conn = self._connect()
        if response.status != expect:
            raise RuntimeError(f"{method} {path}: {response.status}: {data[:400]}")
        return json.loads(data) if data else None


class Receiver:
    """Reads one NDJSON stream in a background thread and records frames."""

    def __init__(self, base, sub_id):
        host = urllib.parse.urlsplit(base)
        self.conn = http.client.HTTPConnection(host.hostname, host.port, timeout=30)
        self.conn.request("GET", f"/v1/subscriptions/{sub_id}/stream")
        self.response = self.conn.getresponse()
        assert self.response.status == 200, self.response.status
        self.opened = json.loads(self.response.readline())
        self.events = []
        self.lock = threading.Lock()
        self.done = threading.Event()
        self.thread = threading.Thread(target=self._pump, daemon=True)
        self.thread.start()

    def _pump(self):
        try:
            while True:
                line = self.response.readline()
                if not line:
                    break
                frame = json.loads(line)
                if frame.get("type") == "event":
                    with self.lock:
                        self.events.append(frame)
                elif frame.get("type") == "end":
                    break
        finally:
            self.done.set()

    def count(self):
        with self.lock:
            return len(self.events)

    def snapshot(self):
        with self.lock:
            return list(self.events)

    def close(self):
        self.conn.close()


@contextlib.contextmanager
def launch(binary, config_path):
    with tempfile.TemporaryDirectory(prefix="wakefilter-bench-") as directory:
        child = subprocess.Popen(
            [binary, "-data", "127.0.0.1:0", "-control", "127.0.0.1:0",
             "-state-dir", directory, "-config", str(config_path)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            line = child.stdout.readline()
            if not line:
                raise RuntimeError(f"no readiness line: rc={child.poll()} err={child.stderr.read()}")
            ready = json.loads(line)
            yield ready
        finally:
            child.terminate()
            try:
                child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
            child.stdout.close()
            rest = child.stderr.read()
            if rest.strip():
                print(f"server stderr ({binary}):\n{rest[-2000:]}")
            child.stderr.close()


def sample(client):
    return client.call("POST", "/v1/observe/samples", expect=201)


def window(client, a, b):
    return client.call("GET", f"/v1/observe/window?from={a['id']}&to={b['id']}")


def run_one(binary, config_path, subs, topics):
    with launch(binary, config_path) as ready:
        data = Client(ready["data_url"])
        control = Client(ready["control_url"])

        ids = {}
        for name, selector in subs:
            created = data.call("POST", "/v1/subscriptions",
                                {"name": name, "selector": selector}, expect=201)
            ids[name] = created["id"]

        selectors = {name: selector for name, selector in subs}
        # Every subscription that can match the published topics gets a reader,
        # mirroring the receiver set of a real deployment; undrained queues
        # would (correctly) exert backpressure otherwise.
        matched_names = [name for name, spec in subs
                         if any(selector_matches(spec, topic) for topic in topics[:BATCH * 8])]
        receivers = {name: Receiver(ready["data_url"], ids[name]) for name in matched_names}
        expected = {name: 0 for name in matched_names}
        try:
            published = []  # (sequence, topic) for every accepted event

            def publish_batch(items):
                receipt = data.call("POST", "/v1/batches", {"events": items}, expect=202)
                for row, item in zip(receipt["receipts"], items):
                    published.append((row["sequence"], item["topic"]))
                    for name in matched_names:
                        if selector_matches(selectors[name], item["topic"]):
                            expected[name] += 1
                return receipt

            def drain():
                deadline = time.time() + 30
                while time.time() < deadline:
                    if all(receivers[name].count() >= expected[name] for name in matched_names):
                        return
                    time.sleep(0.02)
                raise AssertionError(
                    "drain: " + json.dumps({name: [receivers[name].count(), expected[name]]
                                            for name in matched_names}))

            warmup = list(batches_of(topics[:BATCH * 40]))
            for batch in warmup:
                publish_batch(batch)
            drain()

            first = sample(control)
            t0 = time.monotonic()
            for batch in batches_of(topics[BATCH * 40:]):
                publish_batch(batch)
            drain()
            elapsed = time.monotonic() - t0
            second = sample(control)
            span = window(control, first, second)
            ticks = span["user_ticks"] + span["system_ticks"]
            measured_events = len(published) - len(warmup) * BATCH

            checks = correctness(data, control, receivers["overlap"], ids, subs, published)
            return {
                "pid": ready["pid"],
                "ticks": ticks,
                "user_ticks": span["user_ticks"],
                "system_ticks": span["system_ticks"],
                "ticks_per_second": span["ticks_per_second"],
                "measured_events": measured_events,
                "elapsed_s": round(elapsed, 2),
                "cpu_per_1k_events": round(ticks / span["ticks_per_second"] / measured_events * 1000, 4),
                "checks": checks,
            }
        finally:
            for receiver in receivers.values():
                receiver.close()


def correctness(data, control, receiver, ids, subs, published):
    """Verify delivery semantics on the binary under test. Returns {name: detail}."""
    checks = {}
    selectors = {name: selector for name, selector in subs}

    # Duplicate inclusion delivers exactly once: the overlap subscription has
    # three include expressions covering every published topic.
    sequences = [frame["event"]["sequence"] for frame in receiver.snapshot()]
    assert len(sequences) == len(set(sequences)), "duplicate frame delivered"
    assert sorted(sequences) == [seq for seq, _ in published], "receiver missed or invented events"
    checks["deliver_once"] = len(sequences)

    # Every receipt's target count matches a brute-force evaluation, including
    # the exclude rules on the guarded subscription. Published topics cycle
    # through a handful of names, so evaluate each distinct topic once.
    want_by_topic = {
        topic: sum(1 for name, spec in selectors.items() if selector_matches(spec, topic))
        for _, topic in published
    }
    checked = 0
    for sequence, topic in published[::7]:
        receipt = control.call("GET", f"/v1/receipts/{sequence}")
        assert receipt["targets"] == want_by_topic[topic], \
            f"receipt {sequence} ({topic}): targets={receipt['targets']} want={want_by_topic[topic]}"
        checked += 1
    checks["receipt_targets"] = checked

    preview = control.call("GET", "/v1/routes/preview?topic=bench.private.x")
    preview_ids = {row["subscription"] for row in preview["targets"]}
    assert ids["guarded"] not in preview_ids, "exclude rule lost in preview"
    assert ids["overlap"] in preview_ids
    checks["exclude_preview"] = sorted(preview_ids)

    # Online replacement: swap the idle subscription's selector and confirm
    # preview, receipts, and a live stream all reflect the new generation.
    replaced = data.call("PUT", f"/v1/subscriptions/{ids['swap']}/selector",
                         {"expected_generation": 1,
                          "selector": {"include": ["bench.new.**"],
                                       "exclude": ["bench.new.hidden"]}})
    assert replaced["generation"] == 2, replaced
    selectors["swap"] = {"include": ["bench.new.**"], "exclude": ["bench.new.hidden"]}

    after = control.call("GET", "/v1/routes/preview?topic=bench.new.1")
    after_ids = {row["subscription"] for row in after["targets"]}
    assert ids["swap"] in after_ids, "preview did not reflect replacement"
    stale = control.call("GET", "/v1/routes/preview?topic=other.x")
    assert ids["swap"] not in {row["subscription"] for row in stale["targets"]}, \
        "preview kept stale selector"
    hidden = control.call("GET", "/v1/routes/preview?topic=bench.new.hidden")
    assert ids["swap"] not in {row["subscription"] for row in hidden["targets"]}, \
        "replacement exclude lost"

    swapper = Receiver(data.base, ids["swap"])
    try:
        receipt = data.call("POST", "/v1/events",
                            {"topic": "bench.new.1", "payload": {"ok": True}}, expect=202)
        want = sum(1 for spec in selectors.values() if selector_matches(spec, "bench.new.1"))
        assert receipt["targets"] == want, f"receipt targets={receipt['targets']} want={want}"
        deadline = time.time() + 10
        while swapper.count() < 1 and time.time() < deadline:
            time.sleep(0.02)
        frames = swapper.snapshot()
        assert len(frames) == 1 and frames[0]["event"]["sequence"] == receipt["sequence"], frames
        assert frames[0]["generation"] == 2, frames
    finally:
        swapper.close()
    checks["replacement"] = {"generation": replaced["generation"], "streamed": True}

    # Capacity: a full target rejects the whole batch and consumes no sequence.
    cap = data.call("POST", "/v1/subscriptions",
                    {"name": "cap", "selector": {"include": ["cap.**"]}}, expect=201)
    data.call("PUT", f"/v1/subscriptions/{cap['id']}/state", {"state": "paused"})
    fill = [{"topic": "cap.fill", "payload": {"i": i}} for i in range(BATCH)]
    rejected = None
    for _ in range(200):
        try:
            data.call("POST", "/v1/batches", {"events": fill}, expect=202)
        except RuntimeError as exc:
            assert "429" in str(exc), exc
            rejected = exc
            break
    assert rejected is not None, "queue never filled: capacity rejection missing"
    status = control.call("GET", "/v1/status")
    assert status["counters"]["pressure_refused"] > 0, status["counters"]
    newest = control.call("GET", "/v1/journal")["bounds"]["newest"]
    probe = data.call("POST", "/v1/events",
                      {"topic": "bench.zone0.sensor.temp", "payload": {"after": "full"}}, expect=202)
    assert probe["sequence"] == newest + 1, \
        f"rejected batch consumed sequence: probe={probe['sequence']} newest={newest}"
    checks["capacity_reject"] = {"newest": newest, "probe": probe["sequence"]}
    return checks


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", required=True)
    parser.add_argument("--new", required=True)
    parser.add_argument("--check-only", action="store_true",
                        help="run both phases but report only correctness checks")
    options = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="wakefilter-bench-cfg-") as tmp:
        config_path = Path(tmp) / "config.json"
        config_path.write_text(json.dumps(CONFIG))

        subs = build_subscriptions()
        topics = event_topics()
        print(f"subscriptions={len(subs)} measured_events={len(topics) - BATCH * 40}")

        results = {}
        for label, binary in (("baseline", options.baseline), ("new", options.new)):
            results[label] = run_one(binary, config_path, subs, topics)
            print(f"{label}: {json.dumps(results[label], sort_keys=True)}")

    base, new = results["baseline"], results["new"]
    assert base["measured_events"] == new["measured_events"]
    ratio = new["ticks"] / base["ticks"]
    print(json.dumps({
        "baseline_ticks": base["ticks"],
        "new_ticks": new["ticks"],
        "cpu_ratio": round(ratio, 3),
        "target": "<= 0.5",
        "verdict": "PASS" if ratio <= 0.5 else "FAIL",
    }, sort_keys=True))


if __name__ == "__main__":
    main()
