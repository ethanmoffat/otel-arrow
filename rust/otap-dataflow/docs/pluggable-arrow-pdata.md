# Pluggable Arrow pipeline data

This document describes the first production slice of pluggable Arrow pipeline
data tracked by
[open-telemetry/otel-arrow#3875](https://github.com/open-telemetry/otel-arrow/issues/3875).
It establishes the in-memory carrier, codec registration, and fail-closed
wiring behavior needed by a future Arrow Flight receiver, and durable
persistence through the durable-buffer processor. It does not implement the
Flight server, a Delta exporter, or mixed-signal envelopes.

## In-memory representation

`PdataArrowRecordSet` owns a named and versioned set of Arrow tables. Each
table preserves:

- a format-local `u32` table ID;
- an adapter-defined schema ID;
- the exact 256-bit schema fingerprint supplied by the adapter; and
- one or more owned `RecordBatch` values, in order.

All batches of one table share its schema ID and fingerprint and must have
exactly the same Arrow schema, including field and schema metadata.
`PdataArrowTable::from_batches` rejects a table with no batches
(`RepresentationError::EmptyTable`) or with a batch whose schema differs from
the first (`RepresentationError::TableSchemaMismatch`, naming the table and
batch index). Batches are never concatenated, and there is no limit on how many
a table holds in memory. `PdataArrowTable::new` is a shorthand for a
single-batch table.

A record set can also carry opaque representation metadata, attached with
`PdataArrowRecordSet::with_metadata` and read with `metadata()`. The
representation contract defines its meaning; the carrier stores it as `Bytes`
and never interprets it. Empty metadata means none. The metadata is bounded at
16 KiB (`PdataArrowRecordSet::MAX_METADATA_BYTES`); larger values fail with
`RepresentationError::MetadataTooLarge`. Do not encode bundle identity or
routing information in schema IDs, fingerprints, or Arrow schema metadata.

The carrier does not depend on OTAP protobuf payload enums or an
application-specific protocol crate. The representation adapter defines the
meaning of table IDs, schema IDs, root-item counts, metadata, and table
relationships. The root-item count covers every batch of every table. Logical
Arrow size sums every batch, and retained memory sums every batch's buffers
plus the metadata length.

Cloning the carrier clones Arrow's reference-counted schema and array handles
and the metadata's reference-counted buffer. It does not copy array buffers or
metadata bytes. This makes the carrier suitable for ordinary bounded DFE
channels and fan-out while preserving the existing ownership model.

```rust,ignore
use bytes::Bytes;
use otel_arrow_dfe_config::SignalType;
use otel_arrow_dfe_pdata::{
    PdataArrowRecordSet, PdataArrowTable, PdataRepresentation,
    PdataRepresentationId, PdataSchemaId, RepresentationVersion,
    SchemaFingerprint,
};

let representation = PdataRepresentation::new(
    PdataRepresentationId::new("example.logs"),
    RepresentationVersion::new(1, 0),
);
let table = PdataArrowTable::from_batches(
    7,
    PdataSchemaId::new("example.logs.root"),
    SchemaFingerprint::new(adapter_fingerprint),
    record_batches,
)?;
let records = PdataArrowRecordSet::new(
    representation,
    SignalType::Logs,
    root_item_count,
    [table],
)?
.with_metadata(Bytes::from(encoded_metadata))?;
```

`PdataPayload` (exported from `otel-arrow-dfe-pdata-codec`, with `OtapPayload`
as its transitional alias) carries this value next to its encoded-bytes and
native OTAP storage. Construct it with `PdataPayload::from_pdata_arrow` or
`From<PdataArrowRecordSet>`, borrow it with `pdata_arrow_ref`, and recover it
with `into_pdata_arrow`. `PdataPayload::format()` reports
`PdataFormat::PluggableArrow` for these payloads. Semantic signals,
representation identity, item count, logical Arrow size, and retained memory
remain available without protobuf or Arrow IPC serialization. Encoded bytes
and native `OtapArrowRecords` remain the optimized storage forms.
`PdataPayload::representation()` exposes their compatibility identities through
the same identity model.

OTAP-only consumers use the existing `CodecService` paths (`view`,
`try_into_otap`, `materialize_otap`, and encoding for output). For a pluggable
Arrow payload these paths convert through the registered `PdataArrowDecoder`
via `CodecService::decode_arrow`. When no decoder is registered they return a
typed codec error that keeps the original payload recoverable, and the node
Nacks the message instead of panicking.

## Semantic signals

A semantic signal states what OpenTelemetry data means (traces, metrics, or
logs). It is a different axis from the representation, which states how the
data is carried. Each pdata message has a semantic signal set,
`otel_arrow_dfe_config::SignalSet`. Standard OTLP and OTAP payloads always
carry exactly one signal. A pluggable Arrow record set carries either one
signal or an empty set; the empty set is for a registered representation whose
contract carries no semantic signal, such as non-signal source observations.
There is no neutral `SignalType` value, and the carrier never assigns a signal
to content that has none. Mixed signal sets cannot be constructed yet.

`PdataArrowRecordSet::new` takes the set: pass a `SignalType` for content with
one signal, or `SignalSet::empty()` for content without one.

```rust,ignore
let records = PdataArrowRecordSet::new(
    representation,
    SignalSet::empty(),
    root_item_count,
    [table],
)?;
```

`OtapPdata`, `PdataPayload`, and `PdataArrowRecordSet` report
`semantic_signals()` and `single_signal()`. `single_signal()` returns `None`
for an empty set. There is no infallible `signal_type()` on these types;
native records and views keep theirs because they always hold one signal.
A consumer that needs exactly one signal calls `require_single_signal()`, which
returns `CodecError::SingleSignalRequired` otherwise:

- Processors and exporters that need one signal reject the message with a
  permanent NACK that carries the typed error.
- Codec paths that need one signal, such as encoding, batching, and Arrow
  decoding to native OTAP, return the typed error.
- Processors that act on selected signals and forward everything else (for
  example the log parser, log sampling, temporal reaggregation, and transform
  processors) forward the message unchanged.
- Metrics attributed by signal skip the message instead of counting it under a
  guessed signal. This covers flow metrics, node item and outcome metrics,
  channel metrics, and node-specific counters.

Startup wiring validation keeps pluggable Arrow content away from
standard-only nodes, including across topics, as long as each node type
declares its contract accurately and each topic declares the representations
it carries (see [Wiring validation](#wiring-validation)). For standard-only
nodes this handling is a fail-closed backstop for content that reaches them
anyway, for example from a component that declares the wrong contract.

## Waiting for outcomes in a receiver

A receiver that holds a request open until its pdata is acknowledged routes
each Ack and Nack back to the waiting request. The OTLP receiver keeps one
subscription map per signal because it serves one service per signal. A
receiver of any other representation, including one without a semantic signal,
uses `AckRegistry::single` from `otel_arrow_dfe_otap::receiver::ack`. It routes
every Ack and Nack by its call data and never reads a signal:

```rust,ignore
let slot = AckSlot::new(max_in_flight);
let registry = AckRegistry::single(slot.clone(), EXAMPLE_REPRESENTATION)?;

// For each request:
let (calldata, waiter) = slot.subscribe().ok_or(TooManyRequests)?;
effect_handler.subscribe_to(Interests::ACKS | Interests::NACKS, calldata, &mut pdata);
effect_handler.send_message(pdata).await?;
// Ok(Ok(())) for an Ack, Ok(Err(nack)) for a Nack.
let outcome = waiter.await;

// In the control loop:
NodeControlMsg::Ack(ack) => _ = route_ack_response(&registry, ack),
NodeControlMsg::Nack(nack) => _ = route_nack_response(&registry, nack),
```

Dropping an `AckWaiter`, for example when the transport drops the request,
frees its slot, and a late Ack or Nack for it is reported as
`RouteResponse::Expired`. On shutdown, or when a `DrainIngress` deadline
passes, `registry.force_shutdown(reason)` fails every outstanding waiter with a
Nack whose payload is an empty record set of the registry's representation
with no semantic signal.

## Registration and conversion

`otel-arrow-dfe-pdata-codec` provides `register_pdata_arrow_codec!`.
Registration always enables identity discovery and pass-through. Conversion to
or from native OTAP is optional:

```rust,ignore
use otel_arrow_dfe_pdata_codec::{
    ArrowCodecMetadata, ArrowCodecRegistration, register_pdata_arrow_codec,
};

static EXAMPLE_METADATA: ArrowCodecMetadata = ArrowCodecMetadata::new(
    EXAMPLE_REPRESENTATION,
    &[SignalType::Logs],
);

register_pdata_arrow_codec!(
    EXAMPLE_CODEC,
    ArrowCodecRegistration::new(&EXAMPLE_METADATA)
        .with_decoder(create_decoder)
        .with_encoder(create_encoder),
);
```

The signal slice lists the semantic signals the representation can carry. An
empty slice (`ArrowCodecMetadata::new(REPRESENTATION, &[])`) registers a
representation that carries no semantic signal. `CodecService::admit_arrow`
admits a record set with an empty signal set only for a representation
registered with no signals, and a record set with a signal only when that
signal is registered; anything else fails with `CodecError::UnsupportedArrow`.
Content without a signal can pass through the pipeline, but cannot be decoded
to native OTAP.

A pass-through-only representation omits both factories. `CodecService`
creates registered mutable codec instances lazily per pipeline when a caller
uses `decode_arrow` or `encode_arrow`. Looking up an unregistered identity
returns `RegistryError::ArrowNotFound`; requesting a missing conversion
direction returns a typed unsupported-operation error.

The built-in OTLP byte codec now publishes structured version `1.0` and its
bidirectional capabilities through `CodecMetadata::representation()` and
`ResolvedCodec::capabilities()`. Native OTAP remains a direct compatibility
variant rather than being wrapped in a pluggable record set. Migrating native
OTAP table operations into the generalized registry is deliberately deferred.

## Wiring validation

Node factories declare one of these coarse startup contracts:

- `PdataWiringContract::STANDARD` for existing OTAP/OTLP-specific nodes;
- `PdataWiringContract::PASSTHROUGH` for nodes that preserve any
  representation;
- `PdataWiringContract::PLUGGABLE_ARROW_SOURCE` for a future Arrow receiver;
- `PdataWiringContract::PLUGGABLE_ARROW_SINK` for an Arrow-only exporter;
- `PdataWiringContract::ACCEPT_ALL` for a representation-agnostic sink; or
- `PdataWiringContract::resolved_by(resolver)` for a node type whose contract
  depends on its configuration. Wiring validation calls the resolver for each
  node with the node's configuration and a `WiringContext` that lists the
  topics visible to the pipeline and the representations each one carries.

The pipeline builder propagates possible representation families through the
graph. A pass-through processor preserves the incoming family. If pluggable
Arrow data can reach a standard-only processor or exporter, pipeline
construction fails with `Error::IncompatiblePdataWiring`.

The fan-out, retry, and signal-type router processors declare pass-through
behavior, the noop exporter accepts all representations, and the topic
exporter and receiver take their contracts from the topic they name. Other
existing processors and exporters remain standard-only until they implement an
explicit Arrow capability. The batch processor has no batching plan for
pluggable Arrow record sets and permanently NACKs them if one reaches it.

Fan-out and retry forward a record set with an empty signal set unchanged. The
signal-type router cannot route it, so it sends a permanent NACK with
`NackCause::Refused` instead of picking a port.

A topic declares the representation families it carries with
`representations`: `standard` (the default), `pluggable_arrow`, or `all`:

```yaml
topics:
  bundles:
    representations: pluggable_arrow
```

A topic exporter accepts exactly the families of its topic, and a topic
receiver produces exactly them, so wiring validation follows content across
the topic hop. Publishing pluggable Arrow content to a `standard` topic, or
following the receiver of a `pluggable_arrow` topic with a standard-only node,
fails at startup with `Error::IncompatiblePdataWiring`. Existing topics
without the field stay standard-only. A running engine cannot change a topic's
`representations`; that needs a restart, like the topic's policies.

Balanced, keyed balanced, and broadcast topics publish and deliver a record set
with an empty signal set like any other pdata, and bridge its Ack or Nack back
with the Nack's permanence and cause.

The following is a topology example only. The component URNs do not exist yet:

```yaml
# Not runnable until the dependent Flight receiver and Delta exporter work lands.
nodes:
  flight:
    type: receiver:arrow_flight
  retry:
    type: processor:retry
  delta:
    type: exporter:delta
connections:
  - from: flight
    to: retry
  - from: retry
    to: delta
```

The future receiver factory must declare
`PLUGGABLE_ARROW_SOURCE`. The future exporter must declare
`PLUGGABLE_ARROW_SINK` before this topology can validate. The startup wiring
contract is intentionally coarse-grained in this slice; exact representation
identity and version support is resolved through the codec registry and
component configuration/runtime validation.

## Quiver persistence

The durable-buffer processor persists pluggable Arrow record sets through
Quiver and replays them unchanged:

- Each table is stored in its own Quiver slot with the adapter-supplied schema
  fingerprint. The first table uses a signal-specific slot (46 for logs, 47
  for metrics, 48 for traces) and the remaining tables use slots 49-59, all
  outside the OTAP and OTLP slot assignments. A record set may therefore hold
  at most 12 tables.
- A versioned manifest stored as Quiver bundle metadata records the
  representation identity and version, the signal, the root item count, and
  every table's ID, schema ID, and schema fingerprint. Quiver keeps the
  manifest in its write-ahead log and segment manifest, so it survives crash
  replay. The encoded manifest is bounded to 64 KiB.
- On replay the processor rebuilds an identical `PdataArrowRecordSet` and
  forwards it as a `PdataPayload` whose format is `PdataFormat::PluggableArrow`
  (built with `PdataPayload::from_pdata_arrow`; downstream nodes read it with
  `pdata_arrow_ref` or `into_pdata_arrow`). A corrupted or unknown manifest
  fails reconstruction with `BundleConversionError::InvalidPluggableManifest`
  rather than producing a record set with lost or misattributed identity; the
  processor counts a read error and rejects that bundle.
- Record sets that exceed the table-count or manifest-size limit are rejected
  with `BundleConversionError::PersistenceLimitExceeded` and permanently NACKed
  with the original payload.
- The manifest stores one batch per table, no representation metadata, and
  exactly one signal. Record sets with a multi-batch table, with metadata, or
  with an empty signal set are rejected with
  `BundleConversionError::UnsupportedPluggableContent` and permanently NACKed
  with the original payload until a manifest version that persists them
  exists. The processor never assigns a signal to content that has none.
  Because the processor declares a pass-through wiring contract, this happens
  at runtime when such a record set arrives, not when the pipeline is built.
  In-memory support for multi-batch tables, metadata, and empty signal sets
  does not imply durable storage or replay support.

The processor declares `PdataWiringContract::PASSTHROUGH`, so a topology such
as pluggable receiver -> `processor:durable_buffer` -> pluggable exporter
validates. Upstream is acknowledged after the write-ahead-log append. Set the
processor's `wal_flush_interval` to `0s` when an acknowledgement must imply
that the record set was fsynced.

Storing the manifest does not change the Quiver segment format version. Quiver
writes a separate WAL entry type only for bundles that carry metadata, and
finalized segments gain a nullable `bundle_metadata` manifest column only when
some bundle carries metadata. Releases that predate bundle metadata stop WAL
replay at the first such entry and ignore the column, so a downgrade drops the
manifest and those releases cannot replay pluggable record sets.

## Integration boundary for the Flight receiver

The next worker can:

1. decode or adapt an incoming Flight batch into `PdataArrowTable` values;
2. preserve the sender or adapter schema fingerprint exactly;
3. construct `PdataArrowRecordSet` with the registered identity, semantic
   signal set, and root count;
4. call `CodecService::admit_arrow` to fail closed if the identity/version is
   not registered or the signal set does not match the registration;
5. wrap it with `PdataPayload::from_pdata_arrow` (or `.into()`); and
6. send the resulting `OtapPdata` through the normal bounded effect-handler
   channel.

The receiver must not claim native OTAP conversion unless a registered
`PdataArrowDecoder` actually implements it.
