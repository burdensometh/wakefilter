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
| `GET /v1/journal/retention` | Current automatic retention rule and its revision. |
| `PUT /v1/journal/retention` | Set `{expected_revision,max_age_ms,min_keep?,reason?}`. A stale revision yields 409. Unchanged values preserve the revision. A `max_age_ms` of zero disables automatic cleaning. |
| `GET /v1/journal/cleans` | Latest 32 installed cleanups with origin (`auto` or `manual`), removed sequence range and byte counts. |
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

CPU percentages use one logical CPU as 100%. Process totals come from Linux stat. Task switches and scheduler counters cover common task identities at both endpoints and can be a lower bound when the task set changes. Activity count ranges bracket the process reads and expose concurrent deliveries near the endpoints. An operator can compare these counters with the sequence and connection identifiers independently received by a client.

The receipt file uses a versioned header, length-delimited checksummed frames and contiguous sequences. Synchronous journal writes are enabled by default. Reopen truncates a partial final frame and reports the byte count. Invalid checksums and noncontiguous complete frames cause startup to fail. Compaction writes a separate file and replaces the current path only after the new content is synchronized.

Automatic retention frees receipt file space without operator intervention. When an append would exceed the file limit, receipts accepted more than `max_age_ms` ago are dropped as one prefix and the append is retried once. Receipts inside the retention window — including ones already outside the recent index — are never dropped, and `min_keep` always retains that many of the newest receipts as a floor. The rule is process-local like the wait policy: set it online with `PUT /v1/journal/retention` or at startup under `journal.retention` in the configuration file. Every installed cleanup appears in `GET /v1/journal/cleans` for the process lifetime, and `file_previous` in the journal status names the cumulative cleaned-through sequence across restarts. Cleaning never moves the high watermark: the next accepted event continues the sequence without gaps, attached streams stay connected, and a batch is still accepted or refused as a whole. When nothing old enough can be freed, the publication is refused with 507 as before.

## Development

```sh
go test -count=1 ./...
go build -trimpath -o /tmp/wakefilter ./cmd/wakefilter
python3 -B scripts/smoke.py --binary /tmp/wakefilter
```

The build and runtime use only the Go standard library. The public smoke test runs one temporary service, uses real loopback streams, and cleans up the child and its temporary state directory.
