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
| `POST /v1/observe/intervals` | Open a private observation interval. Body `{name?, duration_ms?, period_ms?, retention_ms?, max_samples?}`. The start anchor is captured before the response and owned by the interval. |
| `GET /v1/observe/intervals` | List retained intervals with status, counters and the effective quotas. |
| `GET /v1/observe/intervals/{id}` | Read one interval's metadata and per-point summaries. |
| `POST /v1/observe/intervals/{id}/samples` | Capture one additional point into this interval's private log (201 raw sample). |
| `POST /v1/observe/intervals/{id}/finish` | Capture the closing anchor and finalize the interval (`manual`). |
| `DELETE /v1/observe/intervals/{id}` | Discard the interval and its evidence and release its quota slot. |
| `GET /v1/observe/intervals/{id}/samples` and `.../samples/{seq}` | Read the interval's ordered raw samples or one by interval-local sequence. |
| `GET /v1/observe/intervals/{id}/window` | Recompute the original interval window (pinned start and closing anchors by default; `from_seq`/`to_seq` select points). |
| `GET /v1/observe/intervals/{id}/series?step=1` | Consecutive-window series over the interval's own points. |
| `GET /v1/observe/window?interval={id}` and `/v1/observe/series?interval={id}` | Bridge the legacy window/series endpoints to an interval's evidence. |

The interval tree is also mounted under `/v1/observe/sessions`, `/v1/observe/ranges`, `/v1/observe/interval` and `/v1/observe/windows`; the finish action accepts `/close` and `/stop`, and the sample action accepts `/capture`. Create bodies accept the equivalent aliases `interval_ms`/`sample_interval_ms`/`sample_period_ms` for the period and `ttl_ms`/`retention`/`ttl_seconds` for retention.

## Observation intervals

The shared sample ring (`/v1/observe/samples`) is a fixed-capacity history: one operator's short-period captures can evict another operator's start sample. Observation intervals solve this by giving each declared range its own bounded evidence log. The start anchor is captured atomically at creation and the closing anchor at finish; neither can be evicted by other intervals or by the shared ring. Parallel intervals keep separate slices and per-interval capture locks, so their evidence never overwrites one another.

An interval is **manual** when no `duration_ms`/`period_ms` is given: the operator posts points and calls `finish`. With `period_ms` the service captures on a background ticker (a single in-interval capture chain, so slow `/proc` reads never overlap or pile up); with `duration_ms` the interval finishes itself at the deadline with `finish_reason:"duration"`. If the per-interval sample cap is reached first, collection stops with `finish_reason:"sample_quota"` and `quota_exceeded:true`; the closing anchor is still preserved.

After finish, `GET .../window` and `.../series` recompute the same `Window`/`Series` shapes as the global endpoints from the interval's original anchors: real process CPU (one logical CPU = 100%), stable-task coverage with appeared/missing/unmeasured accounting, and the bracketed activity ranges for acceptance, queue, flush, write failures, stream transitions and data socket read/write bytes. The interval-local sequence starts at 1 for the pinned start; raw points are available for an independent recomputation.

Lifecycle limits are explicit:

* `observe.intervals` (default 8, 1–64) bounds retained intervals holding evidence. Creating one beyond the limit returns `429 interval_quota`; deleting or finishing-and-expiring an interval releases the slot.
* `observe.interval_samples` (default 96, 2–1024) bounds `max_samples` per interval (start and closing anchors included; the request value may not exceed it). A capture past the reserved interior budget returns `409 interval_sample_capacity`.
* `observe.interval_retention_ms` (default 600000, 1000–86400000) is the default evidence retention after finish; a per-interval `retention_ms` overrides it. Once retention elapses the evidence is purged and reads return `410 expired`; a record explicitly deleted with `DELETE` returns `404 not_found` afterwards. Unknown IDs return `404`.
* The configuration validates a combined task-row budget (`intervals * (interval_samples + 2) * task_limit <= 262144`), and each sample still reads at most `observe.task_limit` tasks. Background runners are bounded by the interval count and are stopped on shutdown.

The interval store is independent of the shared sample ring: ordinary `POST /v1/observe/samples` keeps its own ring and IDs, and interval captures never consume ring capacity. Interval sampling only takes brief application counters and read-only `/proc` files; the data listener's admission, journal and stream paths are unaffected by long-running intervals. `/v1/status` includes an `observation_intervals` block with live counts and the effective limits.

Adaptive waiting suits sparse, latency-sensitive feeds. Interval mode checks an active queue on the configured 250–5000 ms interval. Wait settings can be changed while subscriptions and data connections remain active. The online configuration is process-local. Restarting loads the startup file and creates a new revision history.

CPU percentages use one logical CPU as 100%. Process totals come from Linux stat. Task switches and scheduler counters cover common task identities at both endpoints and can be a lower bound when the task set changes. Activity count ranges bracket the process reads and expose concurrent deliveries near the endpoints. An operator can compare these counters with the sequence and connection identifiers independently received by a client.

The receipt file uses a versioned header, length-delimited checksummed frames and contiguous sequences. Synchronous journal writes are enabled by default. Reopen truncates a partial final frame and reports the byte count. Invalid checksums and noncontiguous complete frames cause startup to fail. Compaction writes a separate file and replaces the current path only after the new content is synchronized.

## Development

```sh
go test -count=1 ./...
go build -trimpath -o /tmp/wakefilter ./cmd/wakefilter
python3 -B scripts/smoke.py --binary /tmp/wakefilter
python3 -B scripts/interval_smoke.py --binary /tmp/wakefilter
```

The build and runtime use only the Go standard library. The public smoke test runs one temporary service, uses real loopback streams, and cleans up the child and its temporary state directory. `scripts/interval_smoke.py` runs the two-operator interval scenario: a ring-flooding operator alongside a parallel interval, real publish/stream traffic, an independent CPU recomputation from raw anchors, and the 410/429/409 quota and expiry paths.
