# WakeFilter

WakeFilter forwards locally published events to topic subscribers on Linux. The data listener accepts JSON and streams NDJSON over long-lived HTTP connections. The operator listener exposes revisioned waiting policy, receipt reconciliation, and raw process and connection observations. Both listeners require literal loopback addresses. Run it under a dedicated local account when other processes share the host.

## Run

```sh
go build -trimpath -o /tmp/wakefilter ./cmd/wakefilter
/tmp/wakefilter -data 127.0.0.1:7420 -control 127.0.0.1:7421 \
  -state-dir /tmp/wakefilter-state -config fixtures/loopback.json
```

The first stdout line is one JSON readiness record with the PID and both bound URLs. Port 0 requests an unused port. The state directory belongs to one process at a time. Runtime logs go to stderr. SIGTERM closes subscription lifetimes and allows the HTTP handlers to exit within the configured grace period.

```sh
curl -fsS -H 'Content-Type: application/json' \
  -d '{"name":"north","selector":{"include":["sensor.north.**"]}}' \
  http://127.0.0.1:7420/v1/subscriptions
curl -N http://127.0.0.1:7420/v1/subscriptions/1/stream
```

Run the publisher from a second terminal.

```sh
curl -fsS -H 'Content-Type: application/json' \
  -d '{"topic":"sensor.north.temp","key":"probe","payload":{"celsius":19}}' \
  http://127.0.0.1:7420/v1/events
curl -fsS http://127.0.0.1:7421/v1/receipts/1
```

## Data listener

| Endpoint | Contract |
| --- | --- |
| `POST /v1/events` | Accept one `{topic,key?,payload}`. The response is its journal receipt. |
| `POST /v1/batches` | Accept `{events:[...]}` with up to 32 items. All items share one admission decision and receive a contiguous sequence range in array order. |
| `POST /v1/batches/preview` | Read per-item matched counts and the first capacity failure. A later commit evaluates live capacity again. |
| `POST /v1/subscriptions` | Create `{name?,selector:{include:[...],exclude?:[...]}}`. |
| `GET /v1/subscriptions/{id}` | Read selector generation, queue sequence range, per-generation spans, write counters, and wait state. |
| `PUT /v1/subscriptions/{id}/selector` | Set `{expected_generation?,selector}`. The new generation applies to subsequent admissions. |
| `PUT /v1/subscriptions/{id}/state` | Set `{"state":"paused"}` or `{"state":"active"}`. Paused subscriptions continue to accept matches and retain their connected reader. |
| `GET /v1/subscriptions/{id}/stream` | Attach one reader and receive `open`, `event`, and on retirement an `end` frame. |
| `DELETE /v1/subscriptions/{id}` | Retire the subscription, discard its queued backlog, and terminate its stream. |
| `GET /health` | Return data admission readiness. |

Topics are dot-separated nonempty lower-case components with digits, underscores and hyphens allowed. `*` matches one component and terminal `**` matches zero or more. An exclude rule wins over includes. A match is counted once per subscription even if several expressions cover it.

An event receives its sequence after all current matches have capacity and the receipt has been added to the journal. One full target rejects the publication in its entirety. Rejection consumes no sequence. Accepted events with zero target subscriptions still have a receipt. A queued entry retains the generation it matched. A selector change does not rematch old entries. Payloads are best-effort, in-memory deliveries and only receipt metadata persists. When a connection breaks during an event write, the attempted frame has an uncertain client outcome and is not put back automatically. Read identity and connection identity are in the opening frame; an event frame contains its admission sequence and match generation.

## Operator listener

| Endpoint | Contract |
| --- | --- |
| `GET /v1/status` | Live limits, queue totals, counters, configuration revision and journal bounds. |
| `GET /v1/policy` and `/v1/policy/history` | Current wait policy and the latest 32 applied revisions. |
| `PUT /v1/policy` | Set `{expected_revision,mode,interval_ms?,reason?}`. A stale revision yields 409. Unchanged values preserve the revision. |
| `POST /v1/policy/restore` | Set `{expected_revision,from_revision,reason?}` to restore an earlier wait configuration as a new revision. |
| `GET /v1/policy/trials` | The active trial (`active`, or `null`) and up to 64 retained trial records, newest first. |
| `GET /v1/policy/trials/active` | The currently running trial record; 404 when no trial is running. |
| `GET /v1/policy/trials/{id}` | One trial record: base and candidate waits, window, deadline, status, and outcome revisions. |
| `POST /v1/policy/trials` | Start a trial `{expected_revision,mode,interval_ms?,duration_ms,reason?}`. `duration_ms` is 100–600000. Returns 201 with the trial; stale `expected_revision` or an already running trial yields 409; invalid fields yield 400. |
| `POST /v1/policy/trials/{id}/confirm` | Keep the candidate: commit it as a new policy revision and mark the trial `confirmed` with `confirmed_revision`. |
| `POST /v1/policy/trials/{id}/cancel` | End the trial early and commit the base wait again as a new revision; mark the trial `cancelled` with `restored_revision`. |
| `GET /v1/subscriptions?retired=true` | Live subscriptions and up to 128 recently retired entries. |
| `GET /v1/routes/preview?topic=...` | Identify subscriptions a topic would match now. |
| `GET /v1/receipts?after=0&limit=100` | Recent receipts in sequence order. After an expired nonzero cursor, the response is 410 with current bounds in response headers. |
| `GET /v1/receipts/{sequence}` | Fetch a recent receipt. The digest is SHA-256 over the compact JSON payload. |
| `GET /v1/journal` | Local file status, used bytes, watermark and boot recovery details. |
| `GET /v1/journal/check?bytes=...` | Read a bounded on-disk prefix and check frame integrity and sequence continuity without taking a long admission lock. |
| `GET /v1/journal/export?cursor=...&limit=...&bytes=...` | Read a fixed on-disk receipt range, including entries outside the recent index. Follow `next` until complete. Compaction can expire the cursor. A process restart invalidates in-flight cursors. |
| `POST /v1/journal/compact` | Set `{keep}` to retain up to that many recent records. The sequence watermark survives a compacted empty file. |
| `GET /v1/connections?role=data&active=true` | Read connection identities, active transitions and actual socket read/write counters. |
| `GET /v1/connections/{connection}` | Observe one connection by the identity from the opening frame. |
| `GET /v1/observe/capacity` | Read CPU affinity, process clock tick frequency, Go capacity, and PID. |
| `POST /v1/observe/samples` | Capture a sample with an empty body. |
| `GET /v1/observe/samples` and `/v1/observe/samples/{sample}` | List stored samples or read the raw counters of one sample. |
| `GET /v1/observe/window?from=...&to=...` | Compare two sample IDs using process CPU ticks and stable task identities. |
| `GET /v1/observe/series?from=...&to=...&step=1` | Compare consecutive sampled windows plus their combined span. |

Adaptive waiting suits sparse, latency-sensitive feeds. Interval mode checks an active queue on the configured 250–5000 ms interval. Wait settings can be changed while subscriptions and data connections remain active. The online configuration is process-local. Restarting loads the startup file and creates a new revision history.

A wait strategy change can be trialed in the original process before it is kept. `POST /v1/policy/trials` takes the same wait fields as `PUT /v1/policy` plus a bounded `duration_ms` window and the current `expected_revision`; at most one trial runs at a time. While a trial is running, its candidate wait is the effective wait used by every stream loop and by publication signaling, while the committed policy revision (and the `policy_revision` stamped on receipts) stays on the base revision. Confirming a running trial commits the candidate as the next revision and it stays effective (`confirmed_revision` links the record to that revision). If the deadline passes without confirmation, the base wait is committed again as a new revision and the trial becomes `expired` with `restored_revision`; the trial record and the policy history (the restore revision carries `trial_id`) are both queryable. Expiry restoration is fenced by the base revision: if another operator successfully replaced the committed policy after the trial started, expiry marks the trial `superseded` with `superseded_revision`, adds no revision, and never overwrites the newer configuration. Trial start, confirm, cancel, and expiry only reconfigure the per-subscription wait bells; they never close or reopen a data stream. The opening `open` frame, connection identity, and reader identity therefore persist across every transition, and queued and newly accepted events keep their admission sequence order on each stream. Trial records are process-local and retained for the latest 64 trials; like the revision history they are rebuilt from the startup file after a restart.

CPU percentages use one logical CPU as 100%. Process totals come from Linux stat. Task switches and scheduler counters cover common task identities at both endpoints and can be a lower bound when the task set changes. Activity count ranges bracket the process reads and expose concurrent deliveries near the endpoints. An operator can compare these counters with the sequence and connection identifiers independently received by a client.

The receipt file uses a versioned header, length-delimited checksummed frames and contiguous sequences. Synchronous journal writes are enabled by default. Reopen truncates a partial final frame and reports the byte count. Invalid checksums and noncontiguous complete frames cause startup to fail. Compaction writes a separate file and replaces the current path only after the new content is synchronized.

## Development

```sh
go test -count=1 ./...
go build -trimpath -o /tmp/wakefilter ./cmd/wakefilter
python3 -B scripts/smoke.py --binary /tmp/wakefilter
python3 -B scripts/trial_smoke.py --binary /tmp/wakefilter
```

The build and runtime use only the Go standard library. The public smoke test runs one temporary service, uses real loopback streams, and cleans up the child and its temporary state directory. `scripts/trial_smoke.py` drives the trial lifecycle (expiry restore, confirm, cross-operator fence, early cancel) over one persistent stream and checks sequence order and unchanged connection identity.
