#!/usr/bin/env python3
"""End-to-end verification of bounded policy trials.

Runs one real WakeFilter process and keeps a single long-lived NDJSON stream
open across trial start, confirmation, automatic expiry restore, and the
cross-operator replacement fence. It asserts:

* the stream connection and reader identity never change (no reconnect);
* every delivered event sequence matches publication order;
* an unconfirmed trial is auto-restored to the base revision with records;
* a confirmed trial becomes a permanent revision;
* an expired trial never overwrites a later successful replacement.
"""

import argparse
import http.client
import json
import sys
import time
import urllib.parse

import smoke  # reuse the public launcher / HTTP helpers


def frame(response):
    raw = response.readline()
    if not raw:
        raise RuntimeError("stream closed before the expected frame")
    return json.loads(raw)


def wait_trial(control, trial_id, wanted, timeout=6.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = smoke.call(control, f"/v1/policy/trials/{trial_id}")
        if last["status"] == wanted:
            return last
        if last["status"] not in ("trialing",):
            raise RuntimeError(f"trial {trial_id} reached {last['status']}, wanted {wanted}: {last}")
        time.sleep(0.02)
    raise RuntimeError(f"trial {trial_id} did not reach {wanted}; last={last}")


def publish(data, topic, index):
    receipt = smoke.call(data, "/v1/events", "POST", {
        "topic": topic,
        "key": f"k-{index}",
        "payload": {"i": index, "topic": topic},
    }, 202)
    return receipt["sequence"]


def read_events(response, count, expected_sequences, label):
    for offset, wanted in enumerate(expected_sequences):
        got = frame(response)
        if got.get("type") != "event":
            raise RuntimeError(f"{label}: expected event frame, got {got}")
        sequence = got["event"]["sequence"]
        if sequence != wanted:
            raise RuntimeError(
                f"{label}: out-of-order delivery at offset {offset}: "
                f"got sequence {sequence}, expected {wanted}")
        if got.get("generation") != 1:
            raise RuntimeError(f"{label}: unexpected generation {got.get('generation')}")


def run(ready):
    data, control = ready["data_url"], ready["control_url"]
    sub = smoke.call(data, "/v1/subscriptions", "POST", {
        "name": "trial-e2e",
        "selector": {"include": ["trial.**"]},
    }, 201)
    sub_path = f"/v1/subscriptions/{sub['id']}"
    destination = urllib.parse.urlsplit(data)
    connection = http.client.HTTPConnection(destination.hostname, destination.port, timeout=15)
    connection.request("GET", sub_path + "/stream")
    response = connection.getresponse()
    if response.status != 200:
        raise RuntimeError(f"stream attach failed: {response.status}")
    opened = frame(response)
    if opened["type"] != "open" or not opened.get("connection"):
        raise RuntimeError(f"bad open frame: {opened}")
    connection_id = opened["connection"]
    reader_id = opened["reader"]
    print(f"stream open: connection={connection_id} reader={reader_id} "
          f"opening_revision={opened['policy_revision']}")

    def assert_connection_identity(label):
        view = smoke.call(control, f"/v1/connections/{connection_id}")
        if not view.get("streaming") or view.get("last_reader") != reader_id:
            raise RuntimeError(f"{label}: connection identity/stream state changed: {view}")
        if view.get("state") != "active":
            raise RuntimeError(f"{label}: connection state {view.get('state')}")

    delivered = []
    try:
        # --- Phase A: baseline traffic, then an unconfirmed trial that expires.
        base_policy = smoke.call(control, "/v1/policy")
        base_revision = base_policy["revision"]
        if base_policy["wait"]["mode"] != "adaptive":
            raise RuntimeError(f"fixture base should be adaptive: {base_policy['wait']}")

        seqs = [publish(data, f"trial.base.{i}", i) for i in range(3)]
        read_events(response, 3, seqs, "phase-a-baseline")
        delivered.extend(seqs)

        trial1 = smoke.call(control, "/v1/policy/trials", "POST", {
            "expected_revision": base_revision,
            "mode": "interval",
            "interval_ms": 250,
            "duration_ms": 1200,
            "reason": "e2e expiry restore",
        }, 201)
        if trial1["id"] != 1 or trial1["status"] != "trialing":
            raise RuntimeError(f"trial1 create: {trial1}")
        status = smoke.call(control, "/v1/status")
        if not status.get("trial") or status["trial"]["id"] != trial1["id"]:
            raise RuntimeError(f"status must expose active trial: {status.get('trial')}")

        mid = [publish(data, f"trial.try.{i}", 100 + i) for i in range(4)]
        read_events(response, 4, mid, "phase-a-trial-traffic")
        delivered.extend(mid)
        assert_connection_identity("during trial1")

        record1 = wait_trial(control, trial1["id"], "expired")
        if record1["base_revision"] != base_revision or record1["restored_revision"] != base_revision + 1:
            raise RuntimeError(f"trial1 expiry record wrong: {record1}")
        restored_policy = smoke.call(control, "/v1/policy")
        if restored_policy["revision"] != base_revision + 1:
            raise RuntimeError(f"restore revision {restored_policy['revision']} != {base_revision + 1}")
        if restored_policy["wait"] != base_policy["wait"]:
            raise RuntimeError(f"base strategy not restored: {restored_policy['wait']} vs {base_policy['wait']}")
        history = smoke.call(control, "/v1/policy/history")
        latest = history["revisions"][-1]
        if latest["revision"] != restored_policy["revision"] or latest.get("trial_id") != trial1["id"]:
            raise RuntimeError(f"restore revision not linked to trial: {latest}")
        listing = smoke.call(control, "/v1/policy/trials")
        if listing["active"] is not None or not any(t["id"] == trial1["id"] and t["status"] == "expired" for t in listing["trials"]):
            raise RuntimeError(f"trial list must retain expired record: {listing}")

        after_expiry = [publish(data, f"trial.restored.{i}", 200 + i) for i in range(3)]
        read_events(response, 3, after_expiry, "phase-a-after-expiry")
        delivered.extend(after_expiry)
        assert_connection_identity("after trial1 expiry")
        print(f"phase A ok: trial {trial1['id']} expired and restored revision {restored_policy['revision']}")

        # --- Phase B: confirm a trial; the candidate becomes permanent.
        current = smoke.call(control, "/v1/policy")
        trial2 = smoke.call(control, "/v1/policy/trials", "POST", {
            "expected_revision": current["revision"],
            "mode": "interval",
            "interval_ms": 300,
            "duration_ms": 5000,
            "reason": "e2e confirm",
        }, 201)
        confirm_seqs = [publish(data, f"trial.confirm.{i}", 300 + i) for i in range(3)]
        read_events(response, 3, confirm_seqs, "phase-b-before-confirm")
        delivered.extend(confirm_seqs)

        confirmed = smoke.call(control, f"/v1/policy/trials/{trial2['id']}/confirm", "POST", {})
        if confirmed["status"] != "confirmed" or confirmed["confirmed_revision"] != current["revision"] + 1:
            raise RuntimeError(f"confirm response: {confirmed}")
        kept = smoke.call(control, "/v1/policy")
        if kept["revision"] != current["revision"] + 1 or kept["wait"] != {"mode": "interval", "interval_ms": 300}:
            raise RuntimeError(f"confirmed candidate not live: {kept}")
        confirm_after = [publish(data, f"trial.kept.{i}", 400 + i) for i in range(3)]
        read_events(response, 3, confirm_after, "phase-b-after-confirm")
        delivered.extend(confirm_after)
        assert_connection_identity("after trial2 confirm")
        print(f"phase B ok: trial {trial2['id']} confirmed as revision {kept['revision']}")

        # --- Phase C: another operator replaces config; expiry must not overwrite.
        current = smoke.call(control, "/v1/policy")
        trial3 = smoke.call(control, "/v1/policy/trials", "POST", {
            "expected_revision": current["revision"],
            "mode": "interval",
            "interval_ms": 250,
            "duration_ms": 600,
            "reason": "e2e fence",
        }, 201)
        replaced = smoke.call(control, "/v1/policy", "PUT", {
            "expected_revision": current["revision"],
            "mode": "adaptive",
            "interval_ms": 1000,
            "reason": "another operator replacement",
        })
        if replaced["revision"] != current["revision"] + 1:
            raise RuntimeError(f"other operator revision: {replaced}")

        fence_seqs = [publish(data, f"trial.fence.{i}", 500 + i) for i in range(2)]
        read_events(response, 2, fence_seqs, "phase-c-during-fence-trial")
        delivered.extend(fence_seqs)

        record3 = wait_trial(control, trial3["id"], "superseded")
        if record3["superseded_revision"] != replaced["revision"] or record3.get("restored_revision"):
            raise RuntimeError(f"fence record wrong: {record3}")
        surviving = smoke.call(control, "/v1/policy")
        if surviving["revision"] != replaced["revision"] or surviving["wait"] != replaced["wait"]:
            raise RuntimeError(f"later replacement was overwritten: {surviving}")
        history = smoke.call(control, "/v1/policy/history")
        if history["current_revision"] != replaced["revision"]:
            raise RuntimeError("history current moved after fenced expiry")
        if any(r.get("trial_id") == trial3["id"] for r in history["revisions"]):
            raise RuntimeError("fenced expiry must not append a restore revision")

        fence_after = [publish(data, f"trial.survives.{i}", 600 + i) for i in range(2)]
        read_events(response, 2, fence_after, "phase-c-after-fence")
        delivered.extend(fence_after)
        assert_connection_identity("after fenced expiry")
        print(f"phase C ok: trial {trial3['id']} superseded by revision {surviving['revision']}; replacement survived")

        # --- Phase D: explicit early cancel restores the trial base.
        current = smoke.call(control, "/v1/policy")
        trial4 = smoke.call(control, "/v1/policy/trials", "POST", {
            "expected_revision": current["revision"],
            "mode": "interval",
            "interval_ms": 250,
            "duration_ms": 10000,
        }, 201)
        cancel_seqs = [publish(data, "trial.cancel.0", 700)]
        read_events(response, 1, cancel_seqs, "phase-d-before-cancel")
        delivered.extend(cancel_seqs)
        cancelled = smoke.call(control, f"/v1/policy/trials/{trial4['id']}/cancel", "POST", {})
        if cancelled["status"] != "cancelled" or cancelled["restored_revision"] != current["revision"] + 1:
            raise RuntimeError(f"cancel response: {cancelled}")
        after_cancel = [publish(data, "trial.cancelled.0", 701)]
        read_events(response, 1, after_cancel, "phase-d-after-cancel")
        delivered.extend(after_cancel)
        assert_connection_identity("after trial4 cancel")
        print(f"phase D ok: trial {trial4['id']} cancelled; restore revision {cancelled['restored_revision']}")

        # --- Retire the subscription and expect the single end frame.
        smoke.call(data, sub_path, "DELETE", None, 200)
        end = frame(response)
        if end != {"type": "end", "reason": "retired"}:
            raise RuntimeError(f"expected retired end frame, got {end}")
        print("stream ended with retired frame on the original connection")
    finally:
        connection.close()

    # Global order check: the stream delivered exactly the published sequences
    # in publication order (each read was already checked, this is a belt-and-
    # braces invariant over the whole scenario).
    if len(delivered) != 22 or len(set(delivered)) != len(delivered):
        raise RuntimeError(f"delivery sequence set invalid: {delivered}")
    print(json.dumps({
        "connection": connection_id,
        "reader": reader_id,
        "events_delivered": len(delivered),
        "trials": [1, 2, 3, 4],
        "final_revision": smoke.call(control, "/v1/policy")["revision"],
        "status": "trial smoke passed",
    }, sort_keys=True))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    args = parser.parse_args()
    with smoke.launch(args.binary) as ready:
        run(ready)


if __name__ == "__main__":
    sys.exit(main())
