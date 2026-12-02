# Durable Buffer Processor Telemetry

<!-- markdownlint-disable MD013 -->

This document lists telemetry emitted directly by the `durable_buffer_processor`
module (`crates/otap/src/durable_buffer_processor/`).
It includes metric instruments registered via `DurableBufferMetrics` and log
events emitted via `otel_*` log macros.

## Metrics

Each metric set has its own scope. Bounded item dimensions are emitted as
OpenTelemetry attributes rather than encoded in instrument names.

| Scope | Instrument(s) | Datapoint attributes | Description |
| --- | --- | --- | --- |
| `processor.durable_buffer` | `read.errors`, `storage.bytes.used`, `storage.bytes.cap`, `retries.scheduled`, `in.flight`, `flush.failures`, `storage.utilization`, `wal.syncs`, `wal.sync.failures`, `early.forwards` | None | Operational storage, retry, flush, and WAL sync health. `wal.syncs` and `wal.sync.failures` count WAL sync barriers run to release held upstream ACKs when `upstream_ack` is `after_wal_sync`. `early.forwards` counts bundles sent downstream right after ingest when `forward_after_ingest` is enabled; ingested bundles not counted there are delivered from their finalized segment. `in.flight` includes early-forwarded bundles. |
| `processor.durable_buffer.bundles` | `resolved` | `outcome=acked\|deferred\|permanently_rejected` | Bundle resolution by downstream outcome. |
| `processor.durable_buffer.ingest` | `failures` | `failure=error\|backpressure` | Failed ingest attempts by failure kind. |
| `processor.durable_buffer.items` | `rejected`, `consumed`, `produced`, `requeued`, `queued` | `signal=traces\|metrics\|logs` | Item operations and queued gauges by OpenTelemetry signal. |
| `processor.durable_buffer.reclaimed` | `segments`, `bytes` | `reason=drop_oldest\|expired` | Physical segment files and persisted storage removed by retention. |
| `processor.durable_buffer.loss` | `bundles`, `bytes` | `reason=drop_oldest\|expired` | Unresolved logical telemetry attributed to retention loss. |
| `processor.durable_buffer.loss` | `items` | `signal=traces\|metrics\|logs`, `reason=drop_oldest\|expired` | Items in bundles attributed to retention loss; for expiry, already-resolved bundles are excluded. |

## Logs

All events are emitted from
`crates/core-nodes/src/processors/durable_buffer_processor/mod.rs`.

### Engine Lifecycle

| Event name | Level | Description |
| --- | --- | --- |
| `durable_buffer.engine.init` | `info` | Engine initialization started for this core instance; reports data path, size cap, retention policy, `max_segment_open_duration`, and `max_age`. |
| `durable_buffer.engine.ready` | `info` | Engine and subscriber successfully initialized and ready to process data. |
| `durable_buffer.engine.ownership_refused` | `error` | The engine could not open because another instance owns this core's storage directory and the node is not waiting for it. Reports the holder's owner ID, host, PID, heartbeat age, and whether it is in this process. |
| `durable_buffer.engine.handoff_wait` | `warn` | Another engine in this process owns this core's storage directory, for example the old instance during a live reconfiguration `replace`. The node holds the first data message, pauses pdata delivery, and retries the open on each poll tick for up to `ownership.handoff_timeout`. |
| `durable_buffer.engine.handoff_retry` | `debug` | A retry of the open while waiting found the directory still owned. |
| `durable_buffer.engine.handoff_complete` | `info` | The directory was released and the engine opened; reports how long the node waited. The held data message is then ingested. |
| `durable_buffer.engine.handoff_failed` | `error` | The directory was not released within `ownership.handoff_timeout`, or the retry failed with another error. The held data message is NACKed as retryable and the node fails. |
| `durable_buffer.engine.handoff_abandoned` | `warn` | The node shut down while waiting for the directory; the held data message is NACKed as retryable. |
| `durable_buffer.engine.unavailable` | `error` | Engine not available when attempting to ingest data (e.g. initialization failure); upstream is NACKed. |
| `durable_buffer.data_dir.fenced` | `error` | Another instance claimed this core's storage directory. Logged once with the engine error, which names the new owner when known. From then on every ingest is NACKed and never ACKed, held ACKs are NACKed, and stored bundles are left to the new owner. |
| `durable_buffer.timer.started` | `debug` | Periodic poll timer started on first message processed. |
| `durable_buffer.config.update` | `debug` | Config update received via `NodeControlMsg::Config`. |

### Startup Queued-Counter Seeding

| Event name | Level | Description |
| --- | --- | --- |
| `durable_buffer.queued.seeded` | `info` | Queued-item counters (logs/metrics/traces) successfully seeded from existing durable storage segments after restart. |
| `durable_buffer.queued.seed_error` | `warn` | Failed to read bundle metadata from a durable storage segment during seed; queued gauges may under-count for that segment. |

### Ingest (Upstream -> durable storage)

| Event name | Level | Description |
| --- | --- | --- |
| `durable_buffer.ingest.backpressure` | `warn` | Storage soft cap exceeded; the upstream bundle is NACKed. Rate-limited to at most once per `WARN_RATE_LIMIT` interval. |
| `durable_buffer.ingest.failed` | `error` | Non-backpressure ingest error; the upstream bundle is NACKed. |
| `durable_buffer.otlp.adapter_failed` | `error` | `OtlpBytesAdapter` creation failed in `PassThrough` mode; the upstream bundle is NACKed with the original bytes. |
| `durable_buffer.otlp.conversion_failed` | `error` | OTLP->Arrow conversion failed in `ConvertToArrow` mode; the upstream bundle is NACKed with the original bytes. |
| `durable_buffer.representation.unsupported` | `error` | A pluggable Arrow record set exceeds the Quiver table count or manifest size limit, or has a multi-batch table, representation metadata, or an empty semantic signal set that the manifest cannot store; the upstream bundle is permanently NACKed with the original record set. |

### Upstream ACK after WAL sync

These events only occur when `upstream_ack` is `after_wal_sync`.

| Event name | Level | Description |
| --- | --- | --- |
| `durable_buffer.wal_sync.failed` | `error` | The WAL sync barrier failed; every held upstream ACK is replaced by a retryable NACK. Reports the error and the number of NACKed bundles. |
| `durable_buffer.wal_sync.arm_failed` | `warn` | The WAL sync deadline wakeup could not be scheduled; the node syncs the WAL and releases held ACKs immediately. |
| `durable_buffer.wal_sync.stale_wakeup` | `debug` | A WAL sync deadline wakeup arrived after its held ACKs were already released by an earlier sync; it is ignored. |

### Forward after ingest

These events only occur when `forward_after_ingest` is `true`.

| Event name | Level | Description |
| --- | --- | --- |
| `durable_buffer.forward_after_ingest.skipped` | `debug` | The downstream channel was full or closed, so the bundle was not forwarded right after ingest; it is delivered from its finalized segment instead. Bundles skipped because `max_in_flight` is reached are not logged. |
| `durable_buffer.early_outcome.claim_failed` | `debug` | Could not claim an early-forwarded bundle to apply the ACK or permanent NACK that downstream sent before its segment was finalized. |
| `durable_buffer.early_outcome.segment_unavailable` | `debug` | The segment of an early-forwarded bundle answered by downstream will never become visible (its finalization failed); the recorded outcome is dropped and the data is only recoverable from the WAL on restart. |
| `durable_buffer.retry.awaiting_segment` | `debug` | A retry of an early-forwarded bundle is due but its segment is not finalized yet; re-scheduled with `poll_interval` delay. |
| `durable_buffer.retry.segment_unavailable` | `debug` | A retry of an early-forwarded bundle is due but its segment will never become visible (its finalization failed); the retry is dropped. |

### Flush and Maintenance

| Event name | Level | Description |
| --- | --- | --- |
| `durable_buffer.flush.failed` | `warn` | `engine.flush()` failed during a timer tick. Rate-limited to at most once per `WARN_RATE_LIMIT` interval. |
| `durable_buffer.maintenance.failed` | `warn` | `engine.maintain()` failed during a timer tick (subscriber progress flush or segment cleanup). |

### Drain Loop (Timer Tick)

| Event name | Level | Description |
| --- | --- | --- |
| `durable_buffer.drain.budget_exhausted` | `debug` | Drain loop consumed its time budget (50% of `poll_interval`); yields back to process incoming data. |
| `durable_buffer.drain.at_capacity` | `debug` | Drain loop halted because `max_in_flight` bundles are already in-flight. |
| `durable_buffer.drain.all_blocked` | `debug` | All available bundles are either in-flight or scheduled for retry; loop exits to avoid busy-spinning. |
| `durable_buffer.drain.backpressure` | `debug` | Downstream channel is full; drain loop halted and bundle is deferred for the next tick. |
| `durable_buffer.poll.failed` | `error` | `poll_next_bundle()` returned an error during the drain loop. |

### Bundle Lifecycle

| Event name | Level | Description |
| --- | --- | --- |
| `durable_buffer.bundle.forwarded` | `debug` | Bundle successfully sent downstream; reports segment sequence, bundle index, and retry count. |
| `durable_buffer.bundle.duplicate` | `warn` | `poll_next_bundle()` returned a bundle that is already tracked as in-flight with a handle (should not occur in normal operation). A bundle forwarded right after ingest is expected to be polled while in flight and does not log this event. |
| `durable_buffer.bundle.conversion_failed` | `error` | Failed to convert a reconstructed Quiver bundle to `OtapPdata`; bundle is rejected and counted as a read error. |
| `durable_buffer.bundle.acked` | `debug` | Bundle ACKed by downstream and cleaned up from the in-flight map. |
| `durable_buffer.bundle.nacked` | `debug` | Bundle transiently NACKed by downstream; retry scheduled with exponential backoff. |
| `durable_buffer.bundle.rejected_permanent` | `warn` | Bundle permanently NACKed by downstream; items are counted as rejected and the bundle is not retried. |
| `durable_buffer.ack.unknown_bundle` | `warn` | ACK received for a bundle that is not in the in-flight map (unexpected). |
| `durable_buffer.nack.unknown_bundle` | `warn` | NACK received for a bundle that is not in the in-flight map (unexpected). |

### Retry

| Event name | Level | Description |
| --- | --- | --- |
| `durable_buffer.retry.sent` | `debug` | Retry attempt successfully forwarded downstream. |
| `durable_buffer.retry.deferred` | `debug` | Retry deferred because `max_in_flight` is at capacity; re-scheduled with `poll_interval` delay. |
| `durable_buffer.retry.backpressure` | `debug` | Retry halted due to downstream backpressure; bundle re-scheduled with `poll_interval` delay. |
| `durable_buffer.retry.claim_failed` | `debug` | Could not re-claim bundle from Quiver for retry (bundle may have been resolved or segment dropped). |
| `durable_buffer.retry.skipped` | `warn` | Just-claimed retry bundle was unexpectedly skipped (should not occur in normal operation). |
| `durable_buffer.retry.schedule_failed` | `warn` | Failed to schedule a retry wakeup for a transiently NACKed bundle. |
| `durable_buffer.retry.reschedule_failed` | `warn` | Failed to re-schedule a deferred retry; bundle removed from `retry_scheduled` to allow poll to pick it up. |

### Shutdown

| Event name | Level | Description |
| --- | --- | --- |
| `durable_buffer.shutdown.start` | `info` | Shutdown sequence started; reports the deadline. |
| `durable_buffer.shutdown.wal_sync_release_failed` | `warn` | Sending the held upstream ACKs or NACKs failed during shutdown. A failed WAL sync is reported by `durable_buffer.wal_sync.failed`. |
| `durable_buffer.shutdown.flushing` | `info` | About to call `engine.flush()` to finalize any open segment before draining. |
| `durable_buffer.shutdown.drained` | `info` | Reports the number of bundles drained to downstream during shutdown. |
| `durable_buffer.shutdown.complete` | `info` | Engine shutdown completed successfully. |
| `durable_buffer.shutdown.deadline_exceeded` | `warn` | Shutdown deadline already passed before the flush/drain sequence; flush and drain are skipped. |
| `durable_buffer.shutdown.drain_deadline` | `warn` | Shutdown drain loop exceeded its deadline; remaining bundles are not forwarded. |
| `durable_buffer.shutdown.backpressure` | `warn` | Downstream channel full during shutdown drain; drain halted. |
| `durable_buffer.shutdown.bundle_error` | `warn` | Bundle processing error during shutdown drain; drain continues. |
| `durable_buffer.shutdown.poll_error` | `warn` | `poll_next_bundle()` error during shutdown drain; drain halted. |
| `durable_buffer.shutdown.flush_failed` | `error` | `engine.flush()` failed during shutdown (data durability is still ensured by `engine.shutdown()`). |
| `durable_buffer.shutdown.engine_failed` | `error` | `engine.shutdown()` failed; open segment may not have been finalized. |
| `durable_buffer.shutdown.flush_progress_failed` | `warn` | With `forward_after_ingest: true`, saving subscriber progress after the engine shutdown failed; bundles whose downstream outcome was recorded since the last timer tick may be delivered again after a restart. |

## Maintenance

When adding or changing telemetry in this module:

1. **Metrics**
     - Declare metric sets, attributes, and instruments in
       `crates/core-nodes/src/processors/durable_buffer_processor/metrics.rs`,
       then add/update the corresponding row in the **Metrics** table.
     - The effective emitted metric name is `<scope>.<instrument>` (for
       example, `processor.durable_buffer.items.consumed`). The scope is set
       by `#[metric_set(name = "...")]`; the instrument name is derived from
       the field name or overridden by `#[metric(name = "...")]`.
     - Note the instrument type (`Counter`, `Gauge`, or `ObserveCounter`) in
       the **Instrument** column.

2. **Logs**
     - If you add `otel_info!`, `otel_warn!`, `otel_error!`, `otel_debug!`,
       or `otel_trace!` calls in this module, add/update a row in the
       appropriate subsection of the **Logs** table.
     - Keep event names exact (first macro argument), include the log level,
       and describe the condition that triggers the event.

3. **Review checklist (quick)**
     - Search for new metric fields: `#[metric(` in
       `crates/core-nodes/src/processors/durable_buffer_processor/metrics.rs`.
     - Search for new log events: `otel_(trace|debug|info|warn|error)!(` in
       `crates/core-nodes/src/processors/durable_buffer_processor/**`.
     - Confirm this document still matches current source files.
