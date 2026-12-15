# Quiver - Arrow-Based Persistence for OTAP Dataflow - Architecture

## Problem Statement

`otap-dataflow` currently operates purely in-memory. We anticipate users needing
**durability**: the ability to survive process crashes and network outages
without data loss.

## Proposed Solution: Quiver

Quiver is a standalone, embeddable Arrow-based segment store packaged as a
reusable Rust crate. This document defines its design, scope, and implementation
details. While Quiver is being developed first for `otap-dataflow`, it is designed
to be decoupled so it can integrate into other telemetry pipelines or streaming
systems that need durable buffering around Apache Arrow.

Throughout the proposal we use **RecordBundle** to describe the logical unit
Quiver persists. In OTAP terms this corresponds to an `OtapArrowRecords`
value: a fixed set of payload slots (`Logs`, `LogAttrs`, `ScopeAttrs`,
`ResourceAttrs`, etc.) that may or may not be populated for a given RecordBundle.

### Core Concepts

**Segment Store**: Immutable files containing multiple Arrow IPC file streams
with batches of telemetry.
Each segment file:

- Groups multiple `RecordBundle` arrivals (32MB default target size) and persists
 the per-slot Arrow streams they reference.
- Supports many payload types and evolving schemas inside the same segment via
  a stream directory + batch manifest.
- Contains metadata: time ranges, signal type (via adapter), schema fingerprints,
  checksum, and per-stream statistics.
- Supports zero-copy memory-mapped reads.

**Write-Ahead Log (WAL)**: Append-only log for crash recovery

- Records batches before segment finalization
- Configurable flush behavior (durability vs. latency trade-off)
- Explicit sync barrier (`sync_wal()`) so an embedding layer can acknowledge a
  group of bundles after one fsync
- Truncated after segments are persisted

**Open Segment Buffer (In-Memory)**: Bounded in-memory accumulation

- Each incoming `RecordBundle` is appended to the WAL for durability and also
  to the current open segment's per-stream accumulators.
- Buffer size capped by `segment.target_size` (and optionally
  `segment.max_open_duration` for time slicing).
- On finalize trigger (size, duration, shutdown, or retention pressure) Quiver
  flushes each accumulator to its Arrow IPC stream slice and writes the segment
  directory + manifest.
- After the segment file + metadata are durable, the corresponding WAL region
  becomes eligible for truncation.
- Early finalize under pressure reduces memory footprint; metrics expose
  open segment bytes.

Write path overview:

1. Append `RecordBundle` to WAL (optionally flush/fdatasync per policy).
2. Send Ack to upstream producer. An embedding layer that needs the Ack to
  imply power-loss durability calls `sync_wal()` first, either per bundle or
  once for a group of bundles.
3. Encode bundle payload slots into their stream accumulators (in-memory Arrow
  streaming writers). The first bundle of an open segment reserves its
  `segment_seq`, so `ingest_with_ref()` can return the bundle's final
  `BundleRef` (`segment_seq` plus manifest index) right away.
4. Finalize: seal builders, write segment file + metadata under the reserved
  `segment_seq`.
5. Notify subscribers for each finalized `RecordBundle`; begin per-bundle
  Ack/Nack lifecycle.

**WAL Truncation Safety**:
"Safe" means the WAL entries you are removing are no longer needed for crash
recovery of segment data. Concretely:

1. All batches up to the boundary of one or more finalized segments have been
  serialized into a segment file AND that file plus its metadata have been
  made durable (written and flushed per the configured flush/fsync policy).
2. Those WAL entries are not part of the current open (still accumulating)
  segment.
3. The segment finalization was successful (no partial/corrupt write detected).

Subscriber ACKs are *not* required for truncation-the segment file is the
durable source for replay until retention deletes it. Truncation never removes
WAL entries belonging to:

- The active open segment.
- A segment whose file/metadata durability has not been confirmed.

<!-- markdownlint-disable MD013 -->
#### WAL File Format & Rotation

- **Single append-only file per core**: each persistence instance writes to
  `wal/quiver.wal`, rolling into numbered siblings (`.1`, `.2`, ...) only when
  rotation triggers as described below. The steady-state design keeps writes
  sequential for simplicity and page-cache locality.
- **File header**: variable-width preamble starting with magic (`b"QUIVER\0WAL"`),
  version, header size, segment configuration hash, and WAL position start.
  Concretely the header is `{magic: [u8;10], version: u16, header_size: u16,
  segment_cfg_hash: [u8;16], wal_position_start: u64}` (38 bytes for version 1)
  and is always little-endian. The `header_size` field allows future versions to
  add fields without breaking backwards compatibility; readers should read
  `header_size` bytes total and ignore any unknown trailing fields. We bump
  `version` for any incompatible encoding change so older binaries can
  decisively reject files they cannot interpret and newer binaries can interpret
  the older file format.
  `segment_cfg_hash` is a 128-bit digest (e.g., truncated
  BLAKE3) over the adapter-owned layout contract: slot id -> payload mappings,
  per-slot ordering, checksum policy toggles, and any other settings that a
  particular adapter (OTAP today) uses to interpret RecordBundle payloads.
  `wal_position_start` records the WAL stream position at the start of this
  file; on rotation the new file's header captures the previous file's
  `wal_position_end` so that positions remain stable even after older rotated
  files are purged. On restart each file's range comes from its own header,
  never from a sum that starts at 0. If a crash lands between renaming the
  active file and writing the new header, restart finds a missing or empty
  `quiver.wal`; Quiver recreates it starting at the newest rotated file's end
  and syncs the header and directory before any cursor update can purge that
  rotated file. A header that starts behind the previous file's end (written
  by older versions after such a crash) is logged as a warning, and both the
  writer and replay continue positions from the previous file's end; the file
  is not rewritten. If the previous file was already purged, the regression
  cannot be detected and the WAL is not repaired. We
  treat operational knobs such as `segment.target_size`, flush cadence, or
  retention caps as *out of scope* for the hash so mundane tuning never
  invalidates an otherwise healthy WAL. On replay a hash mismatch is treated the
  same as an unknown format version: Quiver refuses to ingest the WAL and asks
  operators either to finish draining with the previous adapter build or to
  migrate the data (e.g., replay through the old binary and regenerate segments)
  before rolling forward.
- **Ownership-aware rotation ids**: With data-directory ownership enabled, rotated file ids are `(generation << 40) | counter`. Normal rotations use a positive counter; counter zero is reserved for an active WAL moved aside during claim recovery. Readers and writers order files by header start, then empty files, claim-moved files, and rotation id, with the active file last. Each file's range is capped at the next file's start, and replay omits entries that cross that cap. The reserved id and tie-break depend on claim-moved files being named by claim recovery; any other file relocation must preserve this convention or update the ordering.
- **Framed entries**: every `RecordBundle` append writes a length-prefixed
  record:
  - 4-byte little-endian length of the entire entry (header + payloads)
  - Entry header (`u8 entry_type`: `0 = RecordBundle`,
    `1 = RecordBundle with bundle metadata`; see
    [Bundle Metadata](#bundle-metadata))
  - Ingestion timestamp (`i64` nanos UTC) and per-core sequence number
    (`u64`, monotonically increasing per WAL writer)
  - Slot bitmap (currently a single `u64`) followed by `slot_count` metadata
    blocks. Each block contains `payload_type_id: u16`,
    `schema_fingerprint: [u8;32]`, `row_count: u32`, and
    `payload_len: u32`.
  - The slot bitmap tracks which logical `RecordBundle` slots are populated;
    bit `n` corresponds to slot `n`. Metadata blocks are emitted in ascending
    slot order for every set bit so the reader can deterministically associate
    each block with its slot without storing redundant ids.
  - Pseudo-layout for a `RecordBundle` entry, showing the precise write order
    (length and CRC fields are not covered by the checksum as noted below):

    ```text
    // Little-endian, sequential on disk
    u32 entry_len;                   // prefix (covers header..payload)
    EntryHeader {
        u8  entry_type;              // 0 = RecordBundle, 1 = with metadata
        i64 ingestion_ts_nanos;
        u64 per_core_sequence;
        u64 slot_bitmap;             // current encoding fits <= 64 slots
    }
    if entry_type == 1 {
        u32 metadata_len;            // <= 64 KiB
        [u8;metadata_len] metadata;  // opaque adapter bytes
    }
    for slot in slots_present(slot_bitmap) {
        SlotMeta {
            u16 payload_type_id;
            [u8;32] schema_fingerprint;
            u32 row_count;
            u32 payload_len;        // bytes of following Arrow IPC stream
        }
        [u8;payload_len] arrow_payload;  // streaming IPC bytes for the slot
    }
    u32 crc32;                       // trailer; covers EntryHeader..payloads
    ```

  - Arrow payload blobs are serialized in the **streaming** IPC format. For each
    populated slot we write exactly one contiguous IPC stream containing the
    chunk(s) belonging to that `Option<RecordBatch>` value. The blob for a slot
    immediately follows its metadata block, so the serialized representation of
    a single `RecordBundle` is `[entry header][slot bitmap][metadata0][payload0]
    [metadata1][payload1]...` Absent slots (bitmap bit cleared) contribute neither
    metadata nor bytes; they are implicitly `None` when reconstructing the
    bundle.
  - Every entry ends with a 4-byte little-endian CRC32 (IEEE polynomial)
    checksum that covers the entry header, bitmap, metadata blocks, and payload
    bytes (everything except
    the leading length field and the checksum itself). Replay verifies the CRC
    before decoding Arrow IPC bytes; a mismatch marks the WAL as corrupted and
    triggers truncation back to the last known-good offset.
  - Because the metadata describes the length of every blob, unknown entry
    types (future versions) can be skipped using the recorded length.
  - Each WAL append encodes the bundle's payload chunks once; crash replay
    decodes those IPC bytes back into `RecordBatch`es before reinserting them
    into the in-memory segment accumulators.
- **Replay model**: on startup we scan sequentially, validating the WAL header (preamble bytes + version), then iterating `length -> entry` until EOF. Each entry is parsed, checksum-verified, and dispatched by `entry_type` to rebuild open-segment state. If we encounter a partial entry (e.g., due to a crash mid-write) we truncate the file back to the last successful offset before continuing. Replay stops at the tail once the last partial segment is reconstituted. If opening the WAL reader fails with an error other than `NotFound`, engine startup fails instead of treating the failed recovery as an empty WAL.
- **Versioning / evolvability**: because the header encodes a version, we can
  introduce new entry types (e.g., periodic checkpoints) or swap serialization
  without breaking older data; unknown entry types are skipped using the recorded
  length. A checkpoint entry (`entry_type = 1`) would embed the current
  open-segment manifest, `logical_offset`, and high-water sequence numbers so
  recovery can jump directly to the latest checkpoint instead of replaying the
  entire log.

<!-- markdownlint-enable MD013 -->
##### Cursor persistence & rotation mechanics

- **Track cursor progress**: After a segment finalizes and its metadata + file
  are flushed, we advance a *logical* cursor that tracks position in the WAL
  stream. This `wal_position` represents "the earliest WAL data still needed for
  crash recovery." We persist that `u64` into a tiny sidecar file (e.g.,
  `wal/quiver.wal.cursor`) immediately after advancing it and fsync the sidecar
  so crash recovery can resume from that logical position without rescanning
  finalized entries.
- **Cursor sidecar format**: The sidecar is a variable-width struct (24 bytes
  for version 1) written in little-endian order. The `size` field enables future
  versions to add fields while maintaining backward compatibility; a v1 reader
  can read a v2+ file by extracting the v1-compatible fields and skipping unknown
  trailing bytes:

  ```text
  CursorSidecar (v1, 24 bytes) {
      [u8; 8] magic = b"QUIVER\0T";  // distinguishes from WAL proper
      u16 version = 1;                // bump if layout changes
      u16 size = 24;                  // total encoded size (enables variable-width)
      u64 wal_position;               // position in the WAL stream
      u32 crc32;                      // covers magic..wal_position (everything except CRC)
  }
  ```

  We write updates via `quiver.wal.cursor.tmp`: encode the struct, compute the CRC,
  `pwrite`+`fdatasync`, then `renameat` over the live file so readers see either
  the old or new position. On startup we verify the magic, version, and checksum
  before trusting the recorded position; failure falls back to scanning from the
  beginning of `quiver.wal`.
- **Record prefix reclamation**: When higher layers report a safe cursor, we
  translate it into the logical coordinate space and persist it via the sidecar
  while leaving the active WAL file unchanged. The pointer simply marks how far
  readers have progressed through the concatenated stream.
- **Drop reclaimed prefixes**: Once the active file grows beyond
  `rotation_target_bytes` we rotate it to `quiver.wal.N` (where N is a
  monotonically increasing rotation id), start a fresh WAL, and remember the
  byte span covered by the retired file. When the persisted consumer cursor
  fully covers a rotated file we delete the file outright. Until a rotation
  occurs the reclaimed bytes remain in the active file even though they are
  logically safe to discard.
  *Note:* We may revisit direct hole punching in the future as a disk-space
  optimization if production workloads show that waiting for rotation leaves too
  much reclaimed data stranded in the active file.
- **Rotate on size**: `wal.max_size` caps the *aggregate* footprint of the active
  WAL plus every still-referenced rotated sibling. We keep a running total of the
  active file and the byte spans tracked for `quiver.wal.N`; when the next append
  would push the aggregate over the configured cap we rotate immediately: rename
  `wal/quiver.wal` to `quiver.wal.{next_rotation_id}` and reopen a fresh
  `quiver.wal` whose header is synced to disk along with its directory. Each
  rotation records the byte span covered by the retired file
  so cleanup can later delete `quiver.wal.N` only after the persisted logical
  cursor exceeds that span's upper bound. We never rewrite rotated files; they
  are deleted wholesale once fully covered by the durability pointer, avoiding
  rewrites of large historical blobs while keeping the total WAL footprint
  bounded by `wal.max_size`. To keep per-core directory fan-out predictable we
  retain at most `wal.max_rotated_files` files (default `10`, counting the
  active WAL plus rotated siblings). Operators can override the default. Hitting
  the rotated file cap is treated like hitting the byte cap: the next append
  that *would* require a rotation instead trips backpressure (or `drop_oldest`,
  if selected) until either compaction reclaims an older rotated file or the
  limit is raised. We never create more files in the background because doing so
  would undermine the predictive bound the knob is meant to provide.
- **Durability-only dependency**: Because WAL truncation depends solely on segment
  durability, exporter ACK lag never blocks WAL cleanup; segments themselves
  remain on disk until subscribers advance, but the WAL only needs to cover the
  currently open segment.

**Per-Subscriber Progress Files (`quiver.sub.<id>`)**: Each subscriber maintains
an independent progress file that records its current state.

##### Subscriber ID Naming Constraints

Subscriber IDs become part of the filename (`quiver.sub.<id>`), so they must be
filesystem-safe:

- **Non-empty**: At least one character
- **Max length**: 64 characters (conservative for cross-platform compatibility)
- **Character set**: ASCII alphanumeric, hyphen, underscore (`[a-zA-Z0-9_-]`)
- **No reserved names**: Cannot be `.`, `..`, or Windows reserved names
  (CON, PRN, etc.)

Examples: `exporter-otlp`, `backup_s3`, `metrics-1`

##### Progress File Format (v1)

The binary format is designed for forward and backward compatibility:

```text
Header (fixed size for v1 = 32 bytes):
+----------+---------+-------------+----------+-----------------------+-------------+----------+
| magic    | version | header_size | flags    | oldest_incomplete_seg | entry_count | reserved |
| (8B)     | (2B LE) | (2B LE)     | (2B LE)  | (8B LE)               | (4B LE)     | (6B)     |
+----------+---------+-------------+----------+-----------------------+-------------+----------+

Body (entry_count segment entries):
+------------+--------------+---------------+-----------------+
| seg_seq    | bundle_count | bitmap_words  | acked_bitmap    |
| (8B LE)    | (4B LE)      | (2B LE)       | (bitmap_words * 8B) |
+------------+--------------+---------------+-----------------+

Footer:
+----------+
| crc32    |
| (4B LE)  |
+----------+
```

Field descriptions:

- `magic`: `"QUIVSUB\0"` (8 bytes) - identifies file type
- `version`: Format version (currently 1)
- `header_size`: Total header bytes (32 for v1); allows skipping unknown fields
- `flags`: Reserved for future per-file options (must be 0 for v1)
- `oldest_incomplete_seg`: Segment sequence of oldest incomplete segment
- `entry_count`: Number of segment entries in body
- `reserved`: Zero-filled; available for future header fields
- `seg_seq`: Segment sequence number for this entry
- `bundle_count`: Total bundles in segment (for validation)
- `bitmap_words`: Number of 8-byte words in the bitmap
- `acked_bitmap`: Bit vector of acked bundles (1 = acked, LSB = bundle 0)
- `crc32`: CRC32C of all preceding bytes (header + body)

##### Compatibility Guarantees

- **Forward compatibility** (old reader, new writer):
  - `header_size` lets old readers skip unknown header extensions
  - Unknown trailing bytes after known fields are ignored
  - Unknown non-zero `flags` should warn but not fail

- **Backward compatibility** (new reader, old writer):
  - Version field identifies format; v1 readers reject v0 or unknown versions
  - Shorter-than-expected files are rejected as corrupted

- **Integrity**: CRC32C covers entire file; mismatches indicate corruption

##### File Semantics

- **Atomic updates**: Progress is written via
  `write temp -> fsync -> rename -> directory flush`, ensuring crash-safe
  updates without append-only log compaction. See
  [Crash Durability of File Updates](#crash-durability-of-file-updates).
- **Batched I/O**: In-memory state is updated on each ack; file writes are
  batched via the `maintain()` API. The embedding layer calls `maintain()`
  periodically (e.g., every 25-100ms) to flush dirty progress files and
  clean up completed segments.
- **Compact representation**: Only partially-complete segments are tracked.
  Once all bundles in a segment are acked, `oldest_incomplete_segment` advances
  and the segment entry is removed.

##### Recovery Semantics

- **Startup**: Read each `quiver.sub.<id>` file to restore that subscriber's
  state. No log replay required--file contains current state.
- **CRC validation**: If CRC fails, the file is considered corrupted. Recovery
  options: (1) start fresh from latest segment, (2) fail startup, or (3) use
  backup if available. Policy is configurable.
- **Sequence floor**: Before WAL replay, the next segment sequence is set
  above both the highest segment filename and the highest segment referenced
  by any loaded progress file. Restored acknowledgements therefore never
  apply to new segments whose older files were already cleaned up.
- **Cleanup coordination**: Before deleting a segment, all subscriber progress
  files must be flushed and show `oldest_incomplete_segment > deleted_segment`.

**Dual Time & Ordering Semantics**:

- **Event Time**: Timestamp embedded in telemetry (from source).
- **Ingestion Timestamp** (`ingestion_time`): Wall-clock timestamp (UTC) captured
  when data arrives; drives retention windows, metrics, and diagnostics.
- **Ingestion Sequence** (`segment_seq`): Monotonically increasing counter
  reserved when an open segment receives its first bundle and used when that
  segment is finalized; drives delivery ordering, high-water marks, and gap
  detection, independent of wall-clock adjustments. If finalization fails, the
  reserved number is never registered and leaves a gap; the next open segment
  reserves a higher one. `segment_visibility(seq)` reports whether a segment
  is still pending, visible to subscribers, or unavailable.

Retention and queries can use event time (semantic) or ingestion timestamp
(system). The ingestion sequence remains authoritative for stable replay
ordering and tie-breaking. Indexing directly on event time is lower priority
and will follow query feature implementation.

**Notification Model**: Quiver uses push notification with pull-based data
retrieval.

- **Push notification**: When bundles are finalized, Quiver invokes a callback
  (or sends to a channel) to signal the embedding layer. This ensures low
  latency without polling.
- **Pull data retrieval**: The embedding layer calls `next_bundle()` or
  `claim_bundle()` to fetch data. This provides natural backpressure and keeps
  the Quiver API simple.
- **Acknowledgement**: After processing, the embedding layer resolves the bundle
  via `ack()` (success) or `reject()` (permanent failure).

The notification contains minimal information (e.g., segment sequence);
the embedding layer decides when and how to read the data.

**Bundle Lifecycle**: Each bundle transitions through well-defined states:

```text
                  +---> Acked (terminal, logged)
                  |
Pending --> Claimed
                  |
                  +---> Rejected (terminal, logged as Dropped)
                  |
                  +---> Pending (via defer or implicit drop)
```

- **Pending**: Available for consumption via `next_bundle()`.
- **Claimed**: Returned to a subscriber, awaiting resolution.
- **Acked**: Successfully processed (terminal).
- **Rejected**: Permanently failed (terminal, logged as `Dropped`).

Calling `defer()` or allowing the handle to drop returns the bundle to Pending.
The embedding layer manages retry timing by holding a lightweight `BundleRef`
and scheduling retries via its own delay mechanism. When the retry fires, it
calls `claim_bundle(bundle_ref)` to re-acquire the bundle from storage. This
keeps memory bounded during extended retry periods since the actual data is
read on-demand from memory-mapped segment files.

**Multi-Subscriber Tracking**: Each subscriber maintains per-segment bundle
progress; data is deleted only when every subscriber has acknowledged every
bundle (or retention policy overrides).

Quiver uses a hybrid tracking model that supports both in-order and out-of-order
(priority-based) delivery:

- **Per-segment completion**: Track which bundles are acked within each segment,
  allowing acknowledgements to arrive in any order.
- **Oldest incomplete segment**: A derived value equivalent to the traditional
  high-water mark (HWM), representing the oldest segment with pending bundles.
- **Segment deletion**: A segment becomes eligible for deletion when all
  subscribers have acked all its bundles, regardless of delivery order.

This model supports priority delivery (newest data first, backfill old data
later) while maintaining accurate progress tracking.

Each subscriber maintains a progress file (`quiver.sub.<id>`) that snapshots
its current state. Progress files are atomically updated via write-fsync-rename,
avoiding the compaction complexity of append-only logs. Recovery reads each
progress file directly--no log replay required. Segment cleanup is coordinated
by checking that all subscriber progress files show `oldest_incomplete_segment`
past the segment to be deleted.

### Layering: Quiver vs Embedding Layer

Quiver is a standalone persistence library with no knowledge of the embedding
pipeline's control flow semantics. Responsibilities are split as follows:

| Concern | Quiver (Library) | Embedding Layer (e.g., durable_buffer_processor) |
| ------- | ---------------- | --------------------------------------------- |
| WAL + Segment storage | Yes | |
| Per-subscriber progress files | Yes | |
| Subscriber state (per-segment tracking) | Yes | |
| Retry policy and backoff | | Yes |
| NACK handling | | Yes |
| Dispatch via pipeline | | Yes |
| Startup coordination | | Yes |

Quiver's `record_outcome()` accepts only terminal states (`Ack` or `Dropped`).
Transient failures (NACKs) are handled entirely by the embedding layer, which
may re-read bundles from Quiver and retry with backoff. This separation keeps
Quiver reusable across different pipeline implementations.

### Integration with OTAP Dataflow

Quiver can be placed at different points in the pipeline depending on use case:

#### Option A: Early Persistence (after receiver)

```text
Receiver -> [Quiver Persistence] -> [Signal Processor] -> [Exporters]
                    v
              [WAL + Segments]
```

Protects all raw data; useful during network outages before processing

#### Option B: Late Persistence (after signal processing)

```text
Receiver -> [Signal Processor] -> [Quiver Persistence] -> [Exporters]
                                        v
                                  [WAL + Segments]
```

Protects processed data; smaller footprint, buffers during downstream outages

- **Optional**: The durable buffer processor is an optional component.
- **Per-Core**: Each core has its own Quiver instance (no cross-core locking).
- **Durability**: When enabled, data is acknowledged after the WAL append, or
  after a WAL sync covering it when `upstream_ack` is `after_wal_sync`; segment
  finalization happens after.
  (Acknowledgement refers to durability, not subscriber delivery; delivery
  notifications occur only after segment finalization. Memory use is bounded by
  the open segment's configured target size.)

### Key Design Choices

1. **Standalone Crate**: Separate Rust library with minimal dependencies;
  embeddable in any telemetry pipeline.
2. **Arrow-Native**: Leverage Arrow IPC format for zero-copy, language-agnostic
  storage.
3. **Immutable Segments**: Once finalized, segments never change.
4. **Single Writer**: Each Quiver instance has one writer.
5. **Bounded Resources**: Configurable caps on WAL size, segment count,
  retention window.
6. **Cross-Platform**: Works on Linux, Windows, and macOS with minimal
  dependencies.
7. **Dual Persistence Path**: WAL provides first durability; open segment
  builders hold data in memory until segment finalization. This avoids reading
  back WAL bytes to build Arrow structures, trading bounded memory for lower
  finalize latency.
8. **Default Strict Durability**: `backpressure` is the default size-cap
  policy, guaranteeing no segment loss prior to acknowledgement; `drop_oldest`
  must be explicitly selected to allow controlled loss.
9. **Configurable Durability Mode**: The `DurabilityMode` setting controls
  whether WAL is used at all, enabling operators to trade durability for
  throughput.

### Durability Modes

Quiver supports two durability modes, configured via `QuiverConfig::durability`:

| Mode           | Throughput | Data Loss on Crash    | Use Case                       |
| -------------- | ---------- | --------------------- | ------------------------------ |
| `Wal` (default)| Baseline   | Since last WAL fsync  | Production, critical data      |
| `SegmentOnly`  | ~3x higher | Entire open segment   | High-throughput, loss-tolerant |

#### `DurabilityMode::Wal` (Default)

Each `RecordBundle` is written to the WAL before acknowledgement. On crash,
only bundles written since the last WAL fsync are lost (controlled by
`WalConfig::flush_interval`).

The flush policy only runs when a bundle is appended, so an idle WAL is not
synced until the next append. `QuiverEngine::sync_wal()` is an explicit
barrier: when it returns `Ok`, every bundle whose `ingest()` returned `Ok`
before the call started is durable in the WAL. It returns an error if any WAL
write or sync since the previous call failed, including those run by
`ingest()`. A failed write can be reported by a later append, and some
operating systems report a failed fsync only once and may drop the unsynced
data, so a later fsync can succeed without making earlier appends durable. It
does not finalize the open segment, and it skips the fsync when every append
was already synced. Callers that acknowledge only after `sync_wal()` get
power-loss durability for acknowledged data while sharing one fsync across
many bundles. In `SegmentOnly` mode there is no WAL, so `sync_wal()` returns
`Ok` without making anything durable.

```rust
let config = QuiverConfig::default();
// config.durability == DurabilityMode::Wal
```

#### `DurabilityMode::SegmentOnly`

WAL writes are skipped entirely. Data is only durable after segment
finalization. Provides approximately 3x higher throughput but a crash loses
the entire open segment (potentially thousands of bundles).

Use this when:

- Throughput is more important than durability
- Data can be re-fetched from upstream on crash
- You have other durability guarantees (e.g., upstream acknowledgement)

```rust
use otel_arrow_dfe_quiver::{QuiverConfig, DurabilityMode};

let mut config = QuiverConfig::default();
config.durability = DurabilityMode::SegmentOnly;
```

### Compression

`WalConfig::compression` and `SegmentConfig::compression` select Arrow IPC
buffer compression for the record batches Quiver persists. Each takes an
`IpcCompression` value:

- `None` (default): uncompressed buffers. The bytes on disk are identical to
  those written before compression support existed.
- `Lz4`: LZ4 frame compression. Fast, with a moderate compression ratio.
- `Zstd { level }`: Zstandard compression. `level` is optional; when omitted,
  the Arrow IPC writer's default level is used. Out-of-range levels are
  rejected by `QuiverConfig::validate()` and when the engine opens.

With the `serde` feature the value is an object tagged by `codec`, for example
`{"codec": "lz4"}` or `{"codec": "zstd", "level": 3}`.

The WAL and segments are configured separately because they have different
costs. The WAL encodes every bundle on the ingest path before it is
acknowledged, so compression there adds CPU time to each ingest. Segments are
encoded once at finalization on a blocking thread and read back by every
subscriber, so compression there trades read-time decompression for disk
space.

The codec is recorded per record batch inside the Arrow IPC message, and the
Arrow readers decompress automatically. Compression therefore needs no change
to the WAL entry layout, the WAL header, or the segment format version. The
setting can change between restarts: WAL files and segments written with any
codec, including `None`, are still replayed and read. Compression settings do
not contribute to the WAL segment configuration hash for the same reason.
The segment stream directory and manifest stay uncompressed; only the Arrow
buffers inside each record batch are compressed.

Size limits keep their existing meaning:

- WAL `max_size_bytes` and `rotation_target_bytes` count bytes written to the
  WAL files, which are compressed bytes when WAL compression is on.
- Segment `target_size_bytes` is compared to the uncompressed in-memory size of
  the open segment, so compressed segment files are usually smaller than the
  target.
- The disk budget charges the bytes actually written to WAL and segment files.

Note that compressed segment buffers are decompressed into new allocations on
every read. Memory-mapped reads (`SegmentReadMode::Mmap`) remain zero-copy only
for uncompressed segments.

> **Warning:** LZ4 decoding requires the arrow-ipc `lz4` feature, which earlier
> Quiver builds did not enable. Such a build cannot replay LZ4-compressed WAL
> files or read LZ4-compressed segments. Before rolling back to one, switch
> the codec away from `Lz4` and let subscribers consume the existing LZ4 data.
> Zstandard decoding was already enabled, so `Zstd` data does not have this
> hazard.

### Crash Durability of File Updates

Quiver creates files (WAL files, segments) and replaces small state files
(subscriber progress files and the WAL cursor sidecar). Replacements write a
temporary file, sync it, and rename it over the destination. A create or
replacement is reported as successful only after the file contents and the
parent directory entry have both been flushed, so the change survives a machine
crash or power loss as well as a process crash. Every writer uses the same
helper module (`durable_fs`) for this.

The parent directory flush depends on the platform:

- **Unix**: The directory is opened read-only and `fsync`ed.
- **Windows**: The directory is opened with write access and
  `FILE_FLAG_BACKUP_SEMANTICS`, which [CreateFileW] requires for a directory
  handle, and flushed with [FlushFileBuffers]. Flushing a directory handle asks
  the file system to write the directory's metadata and the storage device to
  flush its cache ([NtFlushBuffersFileEx], [IRP_MJ_FLUSH_BUFFERS]). Quiver does
  not rely on `MOVEFILE_WRITE_THROUGH`, which [MoveFileExW] documents only for
  moves performed as a copy and delete, or on `REPLACEFILE_WRITE_THROUGH`,
  which [ReplaceFileW] documents as unsupported.

Failures from the temporary file write, its sync, the rename, or the directory
flush are returned to the caller. When the directory flush fails, the
replacement is already visible but may not survive a machine crash. Readers,
including recovery after a crash, see either the previous file or the complete
new file and never a mix of the two. The subscriber registry keeps a subscriber
whose progress write failed in the dirty set and retries it on the next flush.

Each replacement (a subscriber progress write or a cursor sidecar write) runs
as one blocking task that holds a write lock until the rename and directory
flush finish. The subscriber registry owns the lock for progress files and the
WAL writer owns the lock for its cursor sidecar. If the caller's future is
dropped, the task still completes and releases the lock afterwards, so the next
replacement of the same file cannot overlap it or share its temporary file.

Supported environments:

- Linux and other Unix systems on local file systems that persist a directory
  `fsync` (e.g., ext4, XFS).
- Windows on local NTFS or ReFS volumes.
- Storage devices, controllers, and virtual disks that honor flush requests.

Limitations:

- Network file systems (NFS, SMB shares) are not covered, since their flush and
  rename behavior depends on the server.
- FAT and exFAT do not journal metadata, so a rename may not be atomic across a
  machine crash.
- Devices or hypervisors that acknowledge flushes without persisting data
  void the guarantee.
- Durability of file deletion (segment and WAL cleanup, progress file removal
  on unregister) is tracked separately in
  [#4137](https://github.com/open-telemetry/otel-arrow/issues/4137).

[CreateFileW]: https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-createfilew
[FlushFileBuffers]: https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-flushfilebuffers
[NtFlushBuffersFileEx]: https://learn.microsoft.com/en-us/windows-hardware/drivers/ddi/ntifs/nf-ntifs-ntflushbuffersfileex
[IRP_MJ_FLUSH_BUFFERS]: https://learn.microsoft.com/en-us/windows-hardware/drivers/ifs/irp-mj-flush-buffers
[MoveFileExW]: https://learn.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-movefileexw
[ReplaceFileW]: https://learn.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-replacefilew

### Data Directory Ownership

Two engines writing the same data directory would corrupt each other's WAL,
segments, and progress files. This can happen when two processes on one host
are configured with the same path, or when instances on different hosts share
storage and a new instance starts before the old one has stopped. Quiver
therefore allows at most one live engine to own a data directory.
`QuiverEngine::open` claims the directory before it creates or reads any WAL,
segment, or progress file, and fails with `QuiverError::DataDirOwned` when
another live instance owns it or is claiming it. The error names the holder's
owner ID, host, PID, and heartbeat age when they are known, and
`DataDirHolder::same_process` reports whether the holder is another engine in
the current process (same host, PID namespace, PID, and process start time).
Such a holder releases the directory when that engine is dropped, so a caller
that replaces one engine with another in the same process can wait for it.
`open` does not wait or retry; the caller or its supervisor decides when to try
again.

Every claim starts a new **generation**. An owner that is still running after
another instance claimed the directory (for example after a pause longer than
`stale_after`) is **fenced**: it detects the newer claim before it writes,
deletes, or reports data as durable, and from then on every mutating call fails
with `QuiverError::Fenced`. Fencing is permanent for that engine; the
application must close it.

#### Ownership Files

Ownership uses these files directly under the data directory:

- `quiver.gen.<n>` is the **generation file** of generation `n` (zero-padded
  to 20 digits; readers accept any number of digits). A claim creates the next
  generation file with an exclusive create, which fails if the file exists,
  writes its identity and claim time into it, and syncs the file and the
  directory. It then removes the generation files below its own. The current
  owner's generation file is the only one left in a settled directory.
- `quiver.owner` is the **ownership marker**. It records the holder's owner ID
  (`OwnershipConfig::owner_id`, default: the host name), host name, PID,
  process start time, PID namespace (Linux only), whether the holder holds the
  OS lock, its generation, the claim time, the time of the last heartbeat, and
  whether the holder released the directory. The marker is replaced with the
  same temporary file, sync, rename, and directory flush sequence as other
  state files. A claim removes temporary marker files left by an earlier
  crash.
- `quiver.lock` is an empty file that the owner locks with an OS file lock for
  as long as it owns the directory. It is never replaced or deleted, because a
  lock belongs to an open file and a replaced file could be locked a second
  time under the same name.

The marker and generation files are plain text so an operator can read them,
for example:

```text
version=2
owner_id=collector-a
host=node-1
pid=4242
pid_start_time=1767225600
pid_namespace=pid:[4026531836]
lock_held=true
generation=7
claimed_unix_ms=1767225600123
heartbeat_unix_ms=1767225605123
released=false
```

Readers ignore unknown keys, so later releases can add optional fields without
changing the version. Version 1 markers, written by releases that had
ownership but no generations, are read as generation 0 and upgraded to version
2 by the next claim. A marker that cannot be decoded (corrupt, or written by a
newer format version) fails `open` with `QuiverError::InvalidOwnershipMarker`
and is left untouched. After confirming that no other instance uses the
directory, the operator deletes `quiver.owner` and restarts.

#### Claim Rule

At open, Quiver tries the lock without blocking, then reads the marker and the
newest generation file. A generation file whose generation is above the
marker's is a **claim in progress**: its claimer has created it but has not
written its marker yet, or stopped in between. A claim in progress is checked
first:

1. The lock was acquired and the generation file says its claimer held the
   lock: the claimer is gone, so its claim is abandoned.
2. The lock is held by another process and the claimer is provably running on
   this host: refuse.
3. Otherwise refuse while the claim time in the generation file is not older
   than `OwnershipConfig::stale_after`, and treat the claim as abandoned once
   it is. A generation file that is empty or cannot be decoded, because its
   claimer stopped before writing it, is aged by its modification time.

When no claim is in progress, or it was abandoned, the marker decides with the
first matching rule:

1. No marker: claim.
2. The marker says its holder released the directory: claim.
3. The lock was acquired and the marker says its holder held the lock: the
   holder is gone, because the OS releases the lock when a process exits for
   any reason, including a crash or a kill. Claim immediately.
4. The lock is held by another process and the holder is provably running on
   this host: refuse. Provably running means the same host name, the same PID
   namespace, and a live process with the recorded PID whose start time matches
   the recorded one, so a reused PID does not count.
5. Otherwise the heartbeat decides: claim if the marker's heartbeat is older
   than `stale_after` (default 30 seconds), and refuse if it is not. A
   heartbeat in the future counts as fresh.

A claim then proceeds in this order:

1. Create the generation file one above the highest generation seen in the
   marker or in a generation file. Two openers that apply the rule at the same
   moment pick the same generation, and the exclusive create lets only one of
   them succeed.
2. The opener whose create failed applies the claim rule once more. The
   winner's generation file is now a claim in progress (or the winner's marker
   is already written), so the rule refuses while the winner's claim is fresh.
   If the rule allows a claim again, the opener tries the next generation once
   and fails fast if that create fails too.
3. List the generation files. If a newer one exists, a later claim has already
   started: remove this generation file and refuse. Otherwise remove the older
   generation files, which fences any previous holder that is still running.
4. Write the marker, then rotate the active WAL file (see below) and replay.

A claim that takes over from a previous holder logs a warning with the
previous holder's details. A refusal logs at debug level, because it is
returned to the caller, which decides whether it is an error (a caller waiting
for a handoff in the same process may retry many times). A claimer that stops
between steps 1 and 4 leaves a claim in progress, which the next opener treats
as abandoned once it is older than `stale_after` (or at once on the same host
through the lock), so it never blocks the directory for good.

The lock is only a liveness hint. On a local file system it is reliable, but on
network file systems locks may be unsupported, may be visible only to the host
that took them, or may be lost when a client reconnects. If the lock call
fails for any reason other than the lock being held, Quiver logs a warning and
the heartbeat decides. Rule 3 also requires the marker to record that the
holder held the lock, because a free lock proves nothing about a holder that
never had it. A lock held by another process without a marker or a generation
file to go with it does not block a claim. The generation file decides between
concurrent claimers, so a lock that a crashed network client left on the
server cannot keep the directory unowned.

#### Heartbeat

`QuiverEngine::maintain()` rewrites the marker with the current time once at
least `OwnershipConfig::heartbeat_interval` (default 5 seconds) has passed
since the previous heartbeat. Callers must call `maintain()` more often than
`heartbeat_interval`. A caller that stalls stops heartbeating, which is
intended: a holder that cannot make progress becomes eligible for takeover once
its heartbeat is older than `stale_after`. `stale_after` must be at least
twice `heartbeat_interval` so that one late heartbeat does not make a live
holder stale.

`open` also heartbeats while it replays the WAL, so a replay that takes longer
than `stale_after` does not make the new owner look stale.

Before each heartbeat the owner runs the fence check below and reads the marker
back. If its generation file is gone, or the marker is missing, cannot be
decoded, or names a claim of the same or a later generation, another instance
has taken over and the owner is fenced. A marker of an earlier generation was
rewritten by a fenced holder that had not noticed yet, and the heartbeat
replaces it. If the check or the read fails with an I/O error, or writing the
new marker fails, the owner logs a warning and retries at the next interval. It
never writes a marker it could not read first, so a read failure cannot
overwrite another claim.

Dropping the engine releases the directory: if the engine is not fenced and the
marker still names this claim, it rewrites the marker with `released=true` and
then releases the lock, so a clean restart claims at once. The generation file
stays so the next claim continues the sequence. After a crash or a kill the OS
releases the lock, and the next open on the same host claims at once through
rule 3.

<!-- markdownlint-disable MD013 -->
#### Fencing

A holder of generation `n` is fenced once `quiver.gen.<n>` no longer exists, because every later claim removes it. The **fence check** is one `stat` call (Unix) or one `GetFileAttributesW` call (Windows) on a path built at open. It allocates nothing and caches nothing except the fenced state itself, which is sticky. An I/O error from the check fails the current call without fencing, and the next call checks again. A forced check opens the generation file instead, bypassing a client-side attribute cache on shared storage.

The engine checks the fence at these points:

- `ingest`: before the WAL append, and again after the bundle is in the WAL and the open segment, before returning `Ok`. With a zero WAL flush interval, this final check is forced; otherwise it uses the ordinary stat check.
- `sync_wal`: before the sync, and a forced check after it, before returning `Ok`, so bundles whose acknowledgement waits for a WAL sync are not acknowledged when the takeover is visible to the forced check.
- Segment finalization: before writing the segment file, with forced checks before publishing it under its final name and before advancing the WAL cursor (which may delete rotated WAL files).
- WAL rotation: a forced check immediately before renaming the active file and before creating its replacement.
- Deletes and progress writes: `cleanup_completed_segments`, `cleanup_expired_segments`, `force_drop_oldest_pending_segments` (which drops nothing when fenced), and `flush_progress`.
- Every heartbeat, as described above.

So per call, `ingest` adds two checks, `sync_wal` two, a segment finalization three, and a heartbeat, a cleanup, or a progress flush one each. Some checks are forced at durability boundaries; ordinary checks still use stat. A fenced engine fails these calls with `QuiverError::Fenced` (or `SubscriberError::Fenced` for the subscriber calls). The error names the new owner when its marker was already written, and the engine logs one error when it becomes fenced. Reads keep working, but a fenced engine must not be used to deliver data, because the new owner replays the same WAL and segments.

On shared storage, an `after_wal_append` acknowledgement with a nonzero WAL flush interval can pass an ordinary stat check while the filesystem still caches the old generation file. The old holder can keep acknowledging until a heartbeat reads the new ownership marker, typically within `ownership.heartbeat_interval` plus one `poll_interval`. Use `upstream_ack: after_wal_sync` or `wal_flush_interval: 0s` to use the forced check at the acknowledgement boundary.

There is a window between a fence check and the write it guards. Three
mechanisms limit what a holder that is fenced inside that window can do to the
new owner's data:

- **WAL rotation on claim.** The new owner renames the inherited active WAL before replay and never appends to that inode again. It reserves rotation id `(generation << 40) | 0` for this file, retains it when it has entries, and removes it after the rename when it contains only a header. The replacement active WAL starts at the end of the last valid inherited entry. A previous holder can keep appending through its open handle; the reader caps the moved file at the next file's start so those late writes cannot extend across newer entries. Depending on timing, a late entry may be replayed or fall beyond that cap. With `after_wal_append` and a nonzero flush interval, a previous holder can acknowledge such a write before a heartbeat detects the takeover; see [Ownership Limitations](#ownership-limitations). This rotation ignores `wal.max_rotated_files`, so the number of rotated files can exceed the cap until the cursor advances.
- **No-replace publish.** Segment files are written under a temporary name
  (`<seq>.qseg.tmp`, unique per sequence number) and published with a rename
  that fails if the final name exists, so two holders can never replace each
  other's segments. On Linux with glibc this is `renameat2` with
  `RENAME_NOREPLACE`. On macOS and other Unix systems (including Linux with
  musl), and on Linux file systems that reject that flag, it is a hard link to
  the final name followed by removing the temporary name; the link fails if
  the final name exists. On Windows it is `MoveFileExW` without
  `MOVEFILE_REPLACE_EXISTING`, and paths longer than `MAX_PATH` use the hard
  link method. A file system that supports neither method fails the publish
  with an I/O error, which fails the flush.
- **Per-generation sequences and temporary files.** Segment sequence numbers
  are `(generation << 40) | counter`, so two generations never pick the same
  segment name (see [Segment File Naming](#segment-file-naming)). Temporary
  progress and WAL cursor files carry the generation in their name (for
  example `quiver.sub.<id>.g7.tmp`), so two holders never write the same
  temporary file. `open` removes temporary segment, progress, and cursor files
  left by earlier holders.

Progress files and the WAL cursor are still replaced in place. A fenced holder
that replaces one inside the window can only move a position backwards, which
causes duplicate delivery, and deletes only remove data that is fully
finalized into segments or fully acknowledged.

<!-- markdownlint-enable MD013 -->
<!-- markdownlint-disable MD013 -->
#### Network File Systems

An NFS client caches lookups and file attributes, by default for up to 60 seconds (`acdirmax`). An ordinary stat fence check can therefore keep seeing a removed generation file until the cache expires. Forced open-based checks bypass that cache at selected durability boundaries, but `after_wal_append` with a nonzero WAL flush interval can still acknowledge until a heartbeat detects the takeover; see [Fencing](#fencing). Mount directories shared between hosts with `lookupcache=none`, or with `lookupcache=positive` and a low `actimeo`, to bound ordinary checks well below `stale_after`.

<!-- markdownlint-enable MD013 -->
#### Upgrade and Downgrade

A data directory written by a release without ownership (no marker, no lock
file, no generation file) is claimed normally, as is one with a version 1
marker. Downgrading to a release with ownership but without generations fails
`open` with `QuiverError::InvalidOwnershipMarker`, because that release does
not know marker version 2. To downgrade, stop every instance that uses the
directory, delete `quiver.owner` and the `quiver.gen.*` files, then start the
older release. Releases without ownership ignore all three files, so
downgrading to one removes the protection.

<!-- markdownlint-disable MD013 -->
#### Ownership Limitations

- A holder that is alive but hung keeps the lock, and the claim rule refuses on
  the same host for as long as its process exists, even after its heartbeat is
  stale. The operator must stop that process.
- Heartbeat ages compare the holder's clock with the reader's clock. Hosts that
  share a directory need clocks synchronized well within `stale_after`; a
  reader whose clock runs ahead can take over a live holder early. The holder
  is then fenced, so the result is an early takeover; the data stays intact.
- On network file systems whose locks are local to each host (for example NFS
  mounted with `local_lock` or `nolock`), a second host can acquire the lock
  while the holder is alive and claim through rule 3. The holder is then
  fenced. Do not share a directory between hosts on such a mount.
- A fence check and the write it guards are separate steps, so a holder can
  write once more after a takeover. See [Fencing](#fencing) for what that
  write can and cannot affect, and [Network File
  Systems](#network-file-systems) for how long the window lasts on NFS.
- Deleting `quiver.gen.*` files while an engine runs fences that engine.
- A previous holder can append to the moved WAL inode after takeover. The new active file's start caps the moved file during replay: entries before the cap remain readable, while entries at or beyond it are ignored. A late write can therefore be replayed or omitted depending on whether it completed before the new owner recorded the inherited WAL end. With `after_wal_append` and a nonzero flush interval, an acknowledgement can race ahead of takeover detection; use `after_wal_sync` or `wal_flush_interval: 0s` when that risk is unacceptable.
- A data directory supports `2^24 - 1` generations (claims) and `2^40`
  segments per generation. Exhausting the generations fails `open` with
  `QuiverError::GenerationsExhausted`, and exhausting the segments of a
  generation fails the ingest or flush with
  `QuiverError::SegmentSequenceExhausted`.

<!-- markdownlint-enable MD013 -->
### Subscriber Lifecycle

Quiver supports dynamic subscriber management with explicit registration.

#### Registration

- `register(id)`: Add a subscriber. Quiver automatically determines the
  starting position based on whether a progress file exists for the subscriber:
  - **Known subscriber** (progress file exists): Resume from last position,
    receive all pending bundles.
  - **New subscriber** (no progress file): Start from latest, receive only
    newly-finalized bundles going forward.

This simplifies the API - the embedding layer just calls `register(id)` and
Quiver handles the rest.

#### Deregistration

- `unregister(id)`: Remove subscriber, mark all pending bundles as `Dropped`

Unregistration is final and intended for permanent removal from configuration.
The subscriber's progress file is updated to mark all pending bundles as
`Dropped`, then the file is deleted. This allows segment cleanup to proceed.
If a subscriber needs to return after unregistration, it registers fresh with
`StartPosition::Latest`.

During normal shutdown/restart, subscribers do NOT call `unregister()`. They
simply stop consuming. On restart, they call `register(id, Resume)` and receive
all pending bundles, including any that arrived during the shutdown window.
This ensures zero data loss across restarts.

#### Startup / Recovery

`QuiverEngine::open` and the builder await a blocking recovery worker. Directory
claiming, WAL initialization/rotation, segment scans, progress restoration,
retention, WAL decoding/replay, and their error cleanup run off the pipeline
thread. Other nodes and catalog I/O on the same single-thread runtime can make
progress, but no engine is returned for ingestion until recovery finishes.

Cancelling the waiting future does not cancel an already-running blocking
worker. The worker keeps the directory claim and WAL handles through recovery
and cleanup; only then can another opener acquire the directory. Existing
ownership/fencing checks and recovery order still apply. Embedders must keep the
Tokio runtime alive until blocking work drains; runtime shutdown can wait for
filesystem recovery to finish. Each opening engine occupies one blocking worker
and its async filesystem calls also use Tokio's blocking pool.

Two-phase initialization handles the gap between recovery and active operation:

1. **Load phase**: Quiver scans for `quiver.sub.*` progress files. Subscribers
   with existing progress files are marked `PendingReregistration`.
2. **Registration phase**: Embedding layer registers expected subscribers via
   `register(id)`. Quiver automatically resumes known subscribers and starts
   new subscribers from latest.
3. **Activate phase**: Embedding layer calls `activate()`. Subscribers still in
   `PendingReregistration` become orphans.

*Future work*: Explicit orphan resolution API (e.g., `drop_orphan(id)`) could
be added to allow the embedding layer to explicitly handle orphaned subscribers,
recording `Dropped` for all their pending bundles. Currently, orphaned
subscribers are tracked but require manual cleanup.

This design keeps Quiver agnostic to configuration sources while enabling the
embedding layer to coordinate startup properly.

#### Operational Requirements

**Full Flush Shutdown**: For planned maintenance where all pending data must be
delivered before shutdown:

1. Stop accepting new data (embedding layer stops calling `ingest()`)
2. Force-finalize any open segment via `flush()`
3. Wait for all subscribers to ack all pending bundles (monitor via
   `oldest_incomplete_segment()` on the registry)
4. Shut down cleanly

*Future work*: Convenience APIs like `pending_bundle_count()` and
`all_subscribers_drained()` could be added for the embedding layer to more
easily monitor shutdown progress.

**Recovery from Offline Period**: When a node recovers after extended downtime,
the most recent data is typically highest priority. Quiver supports this via:

- Per-segment completion tracking: Bundles can be acked in any order; segment
  deletion is based on completion, not delivery order.
- `segment_store().segment_sequences()`: Lists available segments for custom
  ordering.
- `claim_bundle(BundleRef)`: Claims specific bundles by segment/index, enabling
  the embedding layer to implement priority policies.

*Future work (if needed)*: A convenience API like
`pending_bundles_in_range(subscriber, segment_range)` could be added to fetch
pending bundles within a specific segment range, but the existing primitives
are sufficient for most priority delivery scenarios.

The embedding layer implements the priority policy (e.g., newest first with
interleaved backfill) while Quiver tracks completion accurately.

### Terminology

- **RecordBundle**: The generic ingestion unit Quiver stores in a segment.
  Conceptually, it is a fixed-width array of optional payload type slots (e.g.,
  slot 0 = root records, slot 1 = resource attributes). The type only exposes
  `arrow::record_batch::RecordBatch` values plus metadata needed to compute a
  schema fingerprint and row count.
- **Payload Type Slot**: A stable identifier within a `RecordBundle`. Each slot
  maps to exactly one logical payload kind for the embedding system. OTAP assigns
  slots to `Logs`, `LogAttrs`, `ResourceAttrs`, etc.; another integration can
  provide its own slot table.
- **Stream**: The ordered sequence of Arrow IPC messages Quiver writes for a
  `(slot, schema_fingerprint)` pairing inside a segment.
- **Chunk**: A single Arrow `RecordBatch` within a stream. Each `RecordBundle`
  payload slot that matches the stream's `(slot, schema)` key contributes one
  chunk. Chunks share the stream's unified dictionary vocabulary and are
  individually addressable via the batch manifest.
- **Stream Directory**: The header table that records every stream's id, slot,
  schema fingerprint, byte offset, byte length, and statistics.
- **Batch Manifest**: The ordered list of `RecordBundle` arrivals. Each entry
  lists the `(stream_id, chunk_index)` to read for every payload slot that was
  present in the bundle.
- **Adapter**: A thin crate-specific shim that converts between the embedding
  project's structs (for OTAP: `OtapArrowRecords`) and Quiver's generic
  `RecordBundle` interface.

### OTAP RecordBundle Primer

- Each OTAP batch (an `OtapArrowRecords` value) maps to a `RecordBundle`
  through the OTAP adapter.
- Slots correspond to OTAP payload types (`Logs`, `LogAttrs`, `ScopeAttrs`,
  `ResourceAttrs`, etc.).
- During persistence, each slot's `RecordBatch` is encoded into a stream
  whenever it is present.

```mermaid
graph LR
    subgraph Bundle0[RecordBundle 0]
      B0L[Logs<br/>rows: 37<br/>schema L1]
      B0A[LogAttrs<br/>rows: 37<br/>schema A1]
      B0S[ScopeAttrs<br/>missing]
      B0R[ResourceAttrs<br/>missing]
    end
    subgraph Bundle1[RecordBundle 1]
      B1L[Logs<br/>rows: 54<br/>schema L1]
      B1A[LogAttrs<br/>rows: 54<br/>schema A1]
      B1S[ScopeAttrs<br/>rows: 2<br/>schema S1]
      B1R[ResourceAttrs<br/>rows: 1<br/>schema R1]
    end
    subgraph Bundle2[RecordBundle 2]
      B2L[Logs<br/>rows: 49<br/>schema L2<br/>+ column]
      B2A[LogAttrs<br/>rows: 49<br/>schema A2]
      B2S[ScopeAttrs<br/>missing]
      B2R[ResourceAttrs<br/>rows: 1<br/>schema R1]
    end
    classDef missing fill:#eee,stroke:#bbb,stroke-dasharray:4 2
    class B0S,B0R,B2S missing
    classDef variant fill:#cfe3ff,stroke:#004488,stroke-width:2px
    class B2L,B2A variant
```

The example highlights three consecutive `RecordBundle`s.
Bundle 0 omits the `ScopeAttrs` and `ResourceAttrs` slots entirely,
so those payloads never emit a stream chunk.
Bundle 1 carries the full set of payloads;
each slot already has its own fingerprint (L1, A1, S1, R1)
even though none changed between bundle 0 and 1.
Bundle 2 shows schema drift for the `Logs` slot (`schema L2` with an
additional column) and for `LogAttrs` (`schema A2`), while `ResourceAttrs`
remains on R1 and `ScopeAttrs` is still absent.
Quiver writes separate Arrow streams for every `(slot, schema)` combination
and uses the batch manifest to link each bundle back to the correct stream
chunks when reading segment files.

<!-- markdownlint-disable MD013 -->
```mermaid
graph TD
  subgraph Streams[Segment Streams]
    SL1[Logs schema L1<br/>RB0 chunk0 rows 37<br/>RB1 chunk1 rows 54<br/>total rows 91]
    SL2[Logs schema L2<br/>RB2 chunk0 rows 49<br/>total rows 49]
    SA1[LogAttrs schema A1<br/>RB0 chunk0 rows 37<br/>RB1 chunk1 rows 54<br/>total rows 91]
    SA2[LogAttrs schema A2<br/>RB2 chunk0 rows 49<br/>total rows 49]
    SS1[ScopeAttrs schema S1<br/>RB1 chunk0 rows 2<br/>total rows 2]
    SR1[ResourceAttrs schema R1<br/>RB1 chunk0 rows 1<br/>RB2 chunk1 rows 1<br/>total rows 2]
  end
  subgraph Manifest[Batch Manifest]
    M0[RecordBundle 0<br/>SL1 chunk0<br/>SA1 chunk0]
    M1[RecordBundle 1<br/>SL1 chunk1<br/>SA1 chunk1<br/>SS1 chunk0<br/>SR1 chunk0]
    M2[RecordBundle 2<br/>SL2 chunk0<br/>SA2 chunk0<br/>SR1 chunk1]
  end
  M0 --> SL1
  M0 --> SA1
  M1 --> SL1
  M1 --> SA1
  M1 --> SS1
  M1 --> SR1
  M2 --> SL2
  M2 --> SA2
  M2 --> SR1
```
<!-- markdownlint-enable MD013 -->

Each stream holds the serialized Arrow `RecordBatch` messages for a
particular `(slot, schema)` fingerprint. The manifest references those
batches by stream id and chunk index so the reader can reassemble the
original `RecordBundle` values.

### Multi-Schema Segment Format

Quiver segments are containers around Arrow IPC streams plus a manifest
that describes how those streams reassemble back into the `RecordBundle`
abstraction used by the embedding pipeline.

#### Why a Custom Format Instead of Plain Arrow IPC?

Arrow IPC (both streaming and file formats) requires all `RecordBatch`es in a
single stream to share the same schema. This constraint conflicts with OTAP's
data model in several ways:

1. **Multiple payload types per bundle**: Each `RecordBundle` (OTAP batch)
   contains multiple payload slots (`Logs`, `LogAttrs`, `ScopeAttrs`,
   `ResourceAttrs`, etc.), each with a completely different schema. These
   cannot coexist in a single Arrow IPC stream.

2. **Schema evolution within a payload type**: Even for a single payload slot,
   the schema can change from one bundle to the next:
   - Optional columns may appear or disappear (e.g., `str` attribute column
     omitted when no string attributes are present)
   - Dictionary-encoded columns may switch between `Dictionary<u8, Utf8>`,
     `Dictionary<u16, Utf8>`, or native `Utf8` based on cardinality

3. **Optional payloads**: Some slots may be absent entirely for a given bundle
   (e.g., no `ScopeAttrs` when scope attributes are empty).

Alternative approaches considered:

- **One Arrow IPC file per payload type**: Simple format, but explodes the
  number of files to manage (one per slot x schema variation x segment).
- **One Arrow IPC stream per `RecordBatch`**: Maximum flexibility, but repeats
  schema metadata for every batch and prevents dictionary delta encoding.

The Quiver segment format takes a middle path: interleave multiple Arrow IPC
*file* streams (one per `(slot, schema_fingerprint)` pair) inside a single
container file, with a manifest that records how to reconstruct each original
`RecordBundle`. This preserves:

- **Standard Arrow IPC reading**: Each stream is a valid Arrow IPC file that
  can be handed directly to `arrow_ipc::FileReader` (via memory-mapped slice).
- **Efficient storage**: Batches with the same schema share a stream, enabling
  dictionary delta encoding and avoiding repeated schema metadata.
- **Zero-copy access**: The entire segment can be memory-mapped; readers seek
  to stream offsets without copying data.
- **Bundle reconstruction**: The batch manifest records `(stream_id, chunk_index)`
  per slot, allowing readers to reassemble the original `RecordBundle` ordering.

#### Envelope Overview

- The segment header contains two primary sections:
  - `stream_directory`: one entry per `(payload_type, schema_signature)`
    pairing with stream id, payload kind (Logs, LogAttrs, ScopeAttrs,
    ResourceAttrs, etc.), schema fingerprint, byte offset, and byte
    length.
  - `batch_manifest`: ordered entries for every `OtapArrowRecords` that
    arrived while the segment was open. Each manifest row lists, per
    payload slot, `stream_id` + `chunk_index` pairs pointing back into the
    directory.
- Writers reuse a stream id whenever a payload arrives with the same schema
  fingerprint; schema evolution during the segment allocates a new stream id.
- No control records are serialized; the manifest fully describes the replay
  order without embedding markers inside the Arrow buffers.

```mermaid
graph TD
  subgraph SegmentWriter
    A[Incoming RecordBundles] --> B["StreamAccumulator (per payload/schema)"]
        B --> |Arrow IPC| C[Segment Data Chunks]
        B --> |Stream metadata| D[Stream Directory]
    A --> |Batch manifest entries| E[Batch Manifest]
    end
    C --> F[Segment File]
    D --> F
    E --> F
    F --> |mmap| G[Segment Reader]
```

#### Segment File Layout

A segment file uses a variable-size footer with a fixed-size trailer, enabling
future versions to extend the footer without breaking backwards compatibility:

```text
+-------------------------------------------------------------------------+
|                         Stream Data Region                              |
|  Stream 0: Arrow IPC File bytes                                         |
|  Stream 1: Arrow IPC File bytes                                         |
|  ...                                                                    |
+-------------------------------------------------------------------------+
|                         Stream Directory                                |
|  Encoded as Arrow IPC (self-describing schema)                          |
|  Columns: stream_id, slot_id, schema_fingerprint, byte_offset,          |
|           byte_length, row_count, chunk_count                           |
+-------------------------------------------------------------------------+
|                         Batch Manifest                                  |
|  Encoded as Arrow IPC (self-describing schema)                          |
|  Columns: bundle_index, item_count, byte_count (optional),              |
|           bundle_metadata (optional), slot_refs (List<Struct>)          |
+-------------------------------------------------------------------------+
|                         Footer (variable size, version-dependent)       |
|  Version 1 (34 bytes):                                                  |
|    - version: u16                                                       |
|    - stream_count: u32                                                  |
|    - bundle_count: u32                                                  |
|    - directory_offset: u64                                              |
|    - directory_length: u32                                              |
|    - manifest_offset: u64                                               |
|    - manifest_length: u32                                               |
|  (Future versions may add fields here)                                  |
+-------------------------------------------------------------------------+
|                         Trailer (fixed 16 bytes)                        |
|    - footer_size: u32 (size of footer, not including trailer)           |
|    - magic: b"QUIVER\0S" (8 bytes)                                      |
|    - crc32: u32 (covers entire file from start through trailer,         |
|                  except the CRC field itself)                           |
+-------------------------------------------------------------------------+
```

**Reading a segment file:**

1. Seek to end of file, read the fixed 16-byte trailer
2. Validate magic bytes (`QUIVER\0S`)
3. Read `footer_size` to determine footer location
4. Seek back `footer_size` bytes, read the variable-size footer
5. Parse version from footer to determine how to interpret remaining fields
6. Use directory/manifest offsets to locate metadata sections

#### Segment File Naming

Segment files are named using a sequence number zero-padded to at least 16
digits, with the `.qseg` extension:

```text
{segment_seq:016}.qseg
```

The sequence number is `(generation << 40) | counter`, where `generation` is
the data directory generation of the engine that wrote the segment (see
[Data Directory Ownership](#data-directory-ownership)) and `counter` counts
segments within it. At open the next sequence number is the highest of the
sequence after the newest segment on disk, the sequence after the newest
position in any progress file, and `generation << 40`.

Examples:

- `0000000000000001.qseg` (sequence 1, generation 0)
- `0001099511627776.qseg` (generation 1, first segment)
- `10000058254622720.qseg` (generation 9095, first segment)

From generation 9095 on, sequence numbers have more than 16 digits. Quiver
parses any number of digits and orders segments by their numeric sequence
number, so it never relies on the lexicographic order of file names. The
`SegmentSeq::to_filename_component()` method generates this format.

#### Read-Only Enforcement

Finalized segment files are immutable by design. After writing completes,
`SegmentWriter` calls `sync_all()` (fsync) to ensure data is persisted to
disk, then sets restrictive file permissions to prevent accidental modification:

- **Unix**: Permissions are set to `0o440` (read-only for owner and group,
  no access for others). This provides defense-in-depth against accidental
  writes while still allowing the process and admin group to read.
- **Non-Unix**: Uses the platform's `set_readonly(true)` mechanism.

This immutability guarantee is critical for:

- **CRC integrity**: Any modification would invalidate the file's checksum
- **mmap safety**: Memory-mapped reads assume file contents don't change
- **Concurrent readers**: Background processes can safely read segments without
  coordination (though additional work is needed for safe deletion of segments
  that may still be in use)

#### Slot Reference Encoding

The batch manifest stores slot references using Arrow's native `List<Struct>`
type. Each manifest entry has a `slot_refs` column containing a list of
structs, where each struct maps a slot to a specific chunk within a stream:

```text
slot_refs: List<Struct<slot_id: UInt16, stream_id: UInt32, chunk_index: UInt32>>
```

Each struct in the list contains:

- `slot_id` (UInt16): The logical payload slot (e.g., Logs=1, LogAttrs=2)
- `stream_id` (UInt32): Index into the stream directory
- `chunk_index` (UInt32): Which Arrow RecordBatch within that stream

Example: A bundle with 4 slots would have a `slot_refs` list containing:

| slot_id | stream_id | chunk_index |
|---------|-----------|-------------|
| 1       | 0         | 0           |
| 2       | 1         | 0           |
| 30      | 2         | 0           |
| 31      | 3         | 0           |

Using Arrow's nested types avoids string parsing and leverages the existing
IPC decoder. The struct field types use the `ArrowPrimitive` trait to ensure
type synchronization between the Rust newtypes (`SlotId`, `StreamId`,
`ChunkIndex`) and their Arrow schema representation.

#### Bundle Metadata

Adapters can attach opaque bytes to each bundle through
`RecordBundle::metadata()`. Quiver never interprets them; it persists them
verbatim and returns them from `ReconstructedBundle::metadata()`. This lets an
adapter persist identity that does not belong in a payload slot, for example
the representation manifest of a pluggable Arrow pdata record set (its
representation identity and version, and per-table IDs and schema IDs).

- Metadata is bounded to 64 KiB per bundle (`MAX_BUNDLE_METADATA_BYTES`).
  Writers reject larger values; readers treat larger persisted values as
  corruption.
- **WAL**: bundles with metadata use entry type `1`. The `u32` length and the
  bytes follow the entry header and precede the slot blocks, so they are
  covered by the entry CRC. Bundles without metadata keep entry type `0`.
- **Segments**: the batch manifest gains a nullable `bundle_metadata` Binary
  column only when at least one bundle in the segment carries metadata. The
  segment format version does not change; like `byte_count`, the column is
  optional and readers treat its absence as "no metadata".
- **Compatibility**: readers accept both WAL entry types. Older readers reject
  WAL entry type `1`. Older segment readers ignore the `bundle_metadata`
  column, so a downgrade drops metadata from finalized segments; adapters that
  depend on metadata must not be downgraded below the version that wrote it.

#### Error Handling and Recovery

Segment files are designed to be safely detectable as corrupt or incomplete:

| Error Condition | Detection Mechanism | Recovery Action |
| --------------- | ------------------- | --------------- |
| Truncated file | File too short for trailer (< 16 bytes) | `SegmentError::Truncated` - skip file |
| Invalid magic | Trailer magic bytes mismatch | `SegmentError::InvalidFormat` - skip file |
| CRC mismatch | Computed CRC != stored CRC | `SegmentError::ChecksumMismatch` - skip file |
| Partial write | CRC mismatch (write interrupted) | `SegmentError::ChecksumMismatch` - skip file |
| Invalid IPC | Arrow decoder failure | `SegmentError::Arrow` - skip file |
| Missing stream | Stream ID not in directory | `SegmentError::StreamNotFound` |
| Missing slot | Slot not in manifest entry | `SegmentError::SlotNotInBundle` |

**Partial write safety**: The CRC32 at the end of the file is written last.
If a write is interrupted (crash, power loss), one of three outcomes occurs:

1. File is too short to contain a valid trailer -> detected as truncated
2. File has garbage at the end -> CRC mismatch
3. File was written completely -> CRC validates

This design ensures that partially written segment files are never mistaken
for valid data. The engine can safely skip corrupt segments during startup
and continue operating with the valid ones.

#### Arrow IPC Encoding

- While a segment is open, Quiver appends messages to each stream using the
  Arrow **streaming** format so we can keep adding batches without rewriting
  footers.
- On finalize, each stream flushes any buffered messages and writes an Arrow
  **file** footer. When writing to disk, each stream is aligned to a 64-byte
  boundary. This ensures optimal cache-line alignment for zero-copy mmap reads
  and efficient SIMD/AVX-512 access patterns. Arrow IPC uses 8-byte alignment
  internally for data buffers; our 64-byte stream alignment ensures those
  offsets remain optimally aligned in the mmap region for modern CPU
  architectures.
- During replay, the reader consults the manifest to rebuild each
  `RecordBundle`, hydrating only the payloads the consumer requested.

```mermaid
sequenceDiagram
  participant M as Manifest Entry (RecordBundle)
  participant SD as Stream Directory
  participant S as Stream Chunks
  participant R as Reassembled Bundle

  M->>SD: lookup stream_id for payload slot
  SD-->>M: schema fingerprint & chunk count
  M->>S: fetch chunk N from stream_id
  S-->>M: Arrow RecordBatch bytes
  M->>R: insert payload batch into RecordBundle
  R-->>M: RecordBundle returned to adapter
```

#### Dictionary Handling

When a `(slot, schema)` stream accumulates multiple `RecordBatch`es that contain
dictionary-encoded columns, Quiver **unifies** the per-batch dictionaries before
writing the Arrow IPC file.  Without unification, Arrow's `FileWriter` rejects
batches whose dictionary values differ from the first batch's dictionary
("dictionary replacement"), causing segment finalization to fail silently and
resulting in data loss.

**Unification strategy:**

1. For each dictionary-encoded column (including dictionary fields nested
   inside `Struct` columns), the values arrays from every batch in the
   stream are concatenated into a single *unified* values array.
2. Each batch's dictionary keys are offset so they index into the unified array
   at the correct position.
3. If the total number of dictionary values exceeds the original key type's
   capacity (e.g., more than 256 values for `UInt8` keys), the key type is
   widened (e.g., `UInt8` -> `UInt16`).
4. For `Struct` columns, each dictionary child is unified independently while
   non-dictionary children pass through unchanged. The struct is then rebuilt
   with the unified children. This covers OTAP schemas where fields like
   `resource.schema_url`, `scope.name`, `scope.version`, `body.str`, and
   `status.status_message` are dictionary-encoded inside struct columns.

If key type widening would exceed the maximum supported key width, the
dictionary encoding is stripped and the column is stored as the native value
type (e.g., plain `Utf8` instead of `Dict(UInt16, Utf8)`).  This ensures
segment finalization succeeds regardless of dictionary cardinality.

The maximum key width is currently hardcoded to `UInt16` to match the OTAP
reader stack (`pdata::arrays`), which only supports `UInt8` and `UInt16`
dictionary keys.  A future enhancement will make this configurable via
`QuiverConfig` so non-OTAP embeddings can set a different limit.

**Trade-offs:**

- *Pro*: Guarantees segment finalization succeeds regardless of dictionary
  content across batches -- prevents silent data loss.
- *Pro*: The unified dictionary is written once in the IPC file (not repeated
  per batch), since Arrow's `DictionaryTracker` detects that all batches
  share the same dictionary and skips redundant writes.
- *Con*: Key type widening changes the schema seen by readers when cardinality
  exceeds the original key type's capacity. In practice this is rare since
  segments typically finalize before accumulating enough batches to overflow
  `UInt16` (65,535 values).
- *Con*: When cardinality exceeds `UInt16` capacity, dictionary encoding is
  dropped entirely for that column, increasing storage size. This is an
  extreme edge case that indicates the segment should be finalized sooner
  (reduce `segment.target_size` or `segment.max_open_duration`).

**Supported nesting patterns:**

| Column type | Dictionary unification | Status |
| --- | --- | --- |
| Top-level `Dictionary(K, V)` | Yes | Fully supported |
| `Struct` -> `Dictionary(K, V)` | Yes (one level) | Fully supported; covers all OTAP schemas |
| `List` / `LargeList` -> `Dictionary` | No | Not needed by OTAP; will error on IPC write |
| `Map` -> `Dictionary` | No | Not needed by OTAP; will error on IPC write |
| `Struct` -> `Struct` -> `Dictionary` | No | Not present in current OTAP schemas |
| `Union` -> `Dictionary` | No | Not used by OTAP |

OTAP schemas use only the first two patterns. If future schemas introduce
dictionary-encoded fields inside `List`, `Map`, or `Union`
columns, the unification logic in `StreamAccumulator` must be extended to
handle them.

#### DataFusion Integration

- otap-dataflow will eventually ship a `FileFormat` that exposes one payload type
  at a time. `infer_schema()` returns the **representative schema** for that payload:
  the union of all columns observed in the segment (or across selected segments)
  with types promoted to the widest compatible Arrow type.
- During reads the DataFusion/quiver adapter reorders columns, inserts placeholder
  arrays for omitted fields, and casts as needed so DataFusion receives a stable
  schema even when telemetry batches vary.
- Representative schemas live alongside the stream directory, allowing a table
  provider to merge schemas across multiple segments without touching the
  underlying Arrow buffers.

### OTAP Payload Representation in Quiver

- The otap-dataflow crate provides an adapter that implements Quiver's
  `RecordBundle` interface on top of `OtapArrowRecords`, mapping slot ids to
  the OTAP payload enum (`Logs`, `LogAttrs`, `ScopeAttrs`, etc.).
- Each `OtapArrowRecords` value is treated as a bundle of payload-specific
  `RecordBatch` values. Within a segment, the manifest records the ordering of
  payloads so replay reconstructs the familiar `[Option<RecordBatch>; N]`
  structure for logs, traces, or metrics before handing control back to the
  adapter.
- Optional payloads simply do not emit a stream for that batch. Optional
  columns drop from the schema signature; when the column reappears it yields a
  new stream id with the expanded schema.
- Per-segment dictionaries reset at segment boundaries, matching today's
  in-memory lifetime: high-cardinality attributes force an early finalize and
  avoid unbounded growth.
- Segment metadata keeps per-stream statistics (row count, column omit bitmap)
  so readers can quickly decide which payload types to materialize.
- When many segments are queried together, the table provider unions their
  representative schemas per payload type, ensuring DataFusion sees a single,
  coherent schema without re-serializing the Arrow buffers.

### Retention & Size Cap Policy

Quiver keeps disk usage low with two layers of cleanup:

- **Steady-state cleanup** (runs continuously): when a segment's outstanding count
  drops to zero, it is queued for deletion. Each core drains its queue during the
  next finalize or maintenance tick and deletes the oldest fully processed segments
  immediately. Optional knob `retention.steady_state_headroom` can reserve a tiny
  buffer (default near zero) if operators want a small on-disk spool even in
  healthy operation.

- **Size-cap safety net** (invoked when usage still exceeds the configured cap):

  1. Evict oldest fully processed segments until usage <= cap.
  1. If still over cap:

  - `backpressure` (default): slow or reject ingestion until step 1 becomes
    possible (strict durability: no pre-ack loss).
  - `drop_oldest`: remove oldest unprocessed data (prefer finalized; else WAL /
    open buffers) to preserve throughput under emergencies.

  1. Optionally finalize a large open segment early so it becomes eligible for the
     next cleanup pass.

Only `drop_oldest` permits deleting finalized-but-unprocessed data; otherwise
Quiver preserves data and throttles intake until subscribers catch up.

Config key:

```yaml
retention.size_cap_policy: backpressure | drop_oldest  # default: backpressure
```

Metrics to observe:

```text
quiver.gc.evictions_total{reason="size"}
quiver.retention.size_emergency_total  # future
quiver.ingest.throttle_total           # when backpressure triggers
```

Durability guarantee (default policy): With the default `backpressure` policy
Quiver guarantees zero segment loss prior to subscriber acknowledgement.
Segments are deleted only after all subscribers have acked every bundle within
them (or they age out per retention time windows). Choosing the optional
`drop_oldest` policy
explicitly authorizes controlled segment loss during size emergencies; each
evicted segment is recorded as a synthetic `dropped` outcome for affected
subscribers and surfaced via metrics.

#### Gap Set Interaction with `drop_oldest`

`drop_oldest` must not leave subscribers with permanent, unfillable gaps. If a
size emergency forces eviction of a finalized segment that still has unacked
bundles for any subscriber, Quiver updates each affected subscriber's progress
file with synthetic `dropped` outcomes for each outstanding
`(segment_seq, bundle_index)` before deletion.

- `dropped` is treated like an `ack` for advancing the high-water mark (HWM)
  and immediately removes the bundle from the subscriber's gap set.
- HWM only advances across a contiguous run of bundles with `ack` or
  `dropped`; real gaps still block.
- Without this, deleting a gap bundle would freeze the subscriber's HWM
  forever and distort lag metrics.

Metrics:

```text
quiver.subscriber.dropped_bundles_total    # increments per subscriber per
                                           # dropped bundle
quiver.segment.dropped_total               # unique segments that lost
                                           # bundles pre-ack
```

Operators that require strict delivery semantics (never convert missing data to
`dropped`) must select `backpressure`; that policy retains unprocessed segments
and throttles instead of synthesizing outcomes.

### Multi-Core Coordination

`otap-dataflow` runs one persistence instance per core but all cores share a
single storage directory. Steady-state cleanup happens locally. Size-cap
enforcement will initially be a simple scheme of dividing the cap evenly per core.
A more sophisticated algorithm (Phase 2) will require a small amount of coordination.

#### Phase 1: Per-Core Static Cap (Initial Implementation)

Initial approach: divide `retention.size_cap` evenly across N cores
(`per_core_cap = total_cap / N`). Each core enforces its slice exactly like a
single-core instance; no shared atomics or coordination. On hitting its cap a
core applies `drop_oldest` or `backpressure` locally.

Pros: zero cross-core contention, simplest code, fastest path to prototype.
Cons: global usage can temporarily exceed total cap by up to roughly
`(N - 1) * segment_target_size`; reclaimable fully processed segments may sit
on idle cores while a hot core throttles.

Metrics: `quiver.core.bytes{core_id}`, `quiver.core.cap_fraction` to spot
imbalance.

#### Phase 2: Fair Eviction with Minimal Coordination (to be designed)

Phase 2 (TBD) will introduce a fair eviction approach instead of
a naive per-core cap. Preliminary goals:

- Distribute eviction work (no single-core dependency).
- Accomodate fair eviction when some threads may be blocked on other work.
- Minimal coordination overhead (brief atomic claims, no long-lived tokens).
- Preserve ordering; escalate to unprocessed deletion only under `drop_oldest`.
- Limit transient overshoot to ~one segment per concurrently finalizing core.

### Complete otap-dataflow Durable Buffer Configuration Example

```yaml
nodes:
  otlp_receiver:
    type: "urn:otel:receiver:otlp"
    config:
      listening_addr: "127.0.0.1:4317"
      # Required: channel buffer capacity (number of messages)
      response_stream_channel_size: 256

  otap_receiver:
    type: "urn:otel:receiver:otap"
    config:
      listening_addr: "127.0.0.1:4318"
      # Required: channel buffer capacity (number of messages)
      response_stream_channel_size: 256

  durable_buffer:
    type: "urn:otel:processor:durable_buffer"
    config:
      # Platform-appropriate persistent storage location
      path: /var/lib/otap/buffer
      # Maximum time between WAL fsyncs
      wal_flush_interval: 25ms
      # Optional: delete segments older than this (omit for no time limit)
      # max_age: 72h
      retention_size_cap: 500GB
      # or backpressure
      size_cap_policy: drop_oldest

  otap_exporter:
    type: "urn:otel:exporter:otap"
    config:
      grpc_endpoint: "http://{{backend_hostname}}:1235"
      compression_method: zstd
      arrow:
        payload_compression: none
  otlp_grpc_exporter:
    type: "urn:otel:exporter:otlp_grpc"
    config:
      grpc_endpoint: "http://127.0.0.1:4318"
      # Optional: timeout for RPC requests
      # timeout: "15s"

connections:
  - from: otlp_receiver
    to: durable_buffer
  - from: otap_receiver
    to: durable_buffer
  - from: durable_buffer
    to: otap_exporter
  - from: durable_buffer
    to: otlp_grpc_exporter
```

### Example: Dual Exporters with Completion Tracking

Consider a single `durable_buffer` node feeding both a Parquet exporter (local file
writer) and an OTLP exporter (remote endpoint). Each exporter is a Quiver
subscriber with its own cursor and participates in the OTAP Ack/Nack protocol.

Happy-path flow for segment `seg-120` (4 MiB, 3 `RecordBundle`s):

1. Incoming batches append to the WAL and accumulate in the in-memory open
  segment until finalize triggers; then the data is written as `seg-120.arrow`.
1. Quiver enqueues a notification for `parquet_exporter` and `otlp_grpc_exporter`.
1. Each exporter drains the segment's three bundles in order and, after
  finishing each bundle, emits `Ack(segment_seq, bundle_index)` (or `Nack`) back
  to Quiver. The consumer-side cursor only advances to the next bundle once the
  acknowledgement for the current bundle is recorded.
1. On each Ack, Quiver updates the subscriber's in-memory progress state.
  The embedding layer periodically calls `maintain()` to flush dirty progress
  files and clean up completed segments. For example, after processing seg-120:

  ```text
  quiver.sub.parquet_exporter:
    oldest_incomplete_segment: 121
    (no segment entries - seg-120 complete)

  quiver.sub.otlp_grpc_exporter:
    oldest_incomplete_segment: 121
    (no segment entries - seg-120 complete)
  ```

1. Once every subscriber has acknowledged all bundles in `seg-120` (i.e.,
  `oldest_incomplete_segment > 120` for all subscribers), the segment becomes
  eligible for eviction according to the retention policy.
1. During crash recovery Quiver reads each subscriber's progress file to
  restore per-subscriber state directly--no log replay required.

Nack handling is owned by the embedding layer, not Quiver. When an exporter
returns a NACK, the embedding layer (e.g., durable_buffer_processor):

1. Computes retry delay using its backoff policy
2. Schedules retry via the pipeline's delay mechanism
3. Re-reads the bundle from Quiver when the retry fires
4. Only calls `record_outcome(..., Dropped)` after all retries are exhausted

Quiver's progress files never see transient NACKs, only final outcomes (`Ack`
or `Dropped`). This keeps Quiver decoupled from retry policy decisions.

### Async API Design

Quiver provides an async API designed for integration with otap-dataflow's
async-first, thread-per-core architecture. Since otap-dataflow is the primary
consumer of quiver, we take a direct dependency on tokio and provide async APIs
as the primary interface.

#### Background: otap-dataflow's Execution Model

otap-dataflow uses a **thread-per-core** architecture where:

- Each CPU core runs a **single-threaded tokio runtime** (`new_current_thread()`)
- Processors use `async_trait(?Send)` allowing `!Send` futures
- No work-stealing occurs between cores
- Each core has its own pipeline instance with its own Quiver engine

This is *not* the typical multi-threaded tokio model with work-stealing. The
single-threaded runtime per core means:

- `spawn_blocking()` would move work to a different thread pool, breaking
  core-affinity benefits
- Blocking operations on the async runtime starve other tasks on that core
- We should prefer async I/O or short synchronous operations

Quiver uses `tokio::fs` for cross-platform async file I/O. Internally,
this dispatches blocking syscalls to tokio's thread pool rather than using
platform-specific async I/O APIs (io_uring on Linux, IOCP on Windows).

This is a deliberate tradeoff:

- Consistent cross-platform behavior
- Simpler implementation and testing
- I/O latency (disk) dominates over thread-hop latency (microseconds)
- Strict thread-per-core affinity broken during I/O waits

For Quiver's workload (WAL/segment writes with fsync), disk latency typically
dominates, making the blocking pool overhead negligible in practice.

**Future optimization**: Platform-specific async I/O (io_uring, IOCP) could
be evaluated if profiling shows blocking pool contention as a bottleneck.

**`!Send` Compatibility**

Quiver's async APIs return futures that can be awaited from `!Send` contexts.
While the returned futures themselves happen to be `Send` (due to tokio::fs internals),
Quiver does not require callers to hold `Send` data across await points. This allows
integration with otap-dataflow's `#[async_trait(?Send)]` patterns.

#### Design Principles

1. **Async-first**: All I/O operations are async. This fits naturally with
   otap-dataflow's async runtime and avoids blocking the single-threaded
   executor.

2. **Meaningful completion semantics**: Async operations complete when data is
   *durably* persisted, not just queued. This enables correct ACK propagation.

#### Ingest: Durability-Aware Completion

The key insight for async ingest is that **completion should mean durability**.

`ingest().await` completes after the WAL append. The append is fsynced before
`ingest()` returns when `WalConfig::flush_interval` is zero; otherwise it is
fsynced by the flush policy on a later append, or by an explicit
`sync_wal().await`, which completes only after every earlier append is durable
on disk.

This design provides:

- **Correct ACK semantics**: The durable buffer processor can ACK upstream
  after `ingest().await` completes, or after a later `sync_wal().await` when
  the ACK must imply that the data survives power loss.
- **Natural backpressure**: Slow disk I/O = slow `await` completion = upstream
  gets throttled automatically. No separate backpressure mechanism needed.
- **Simpler mental model**: No separate flush interval configuration for
  durability guarantees.

```rust
/// Ingests a bundle, completing only after WAL fsync.
///
/// The future completes when the data is durably persisted to the WAL.
/// Segment finalization may occur during this call if thresholds are exceeded.
///
/// # Backpressure
///
/// If the disk budget is exhausted, returns `StorageAtCapacity` error.
/// The caller should apply backpressure to upstream (e.g., by not ACKing).
pub async fn ingest<B: RecordBundle>(&self, bundle: &B) -> Result<()>
```

**Implementation**:

- Uses `tokio::fs::File` for WAL writes with `file.sync_data().await`
- Cross-platform (Windows, macOS, Linux)
- File I/O runs on tokio's blocking thread pool internally, which is fine -
  the async task yields while I/O happens

#### Consume: Async Notification

```rust
/// Waits asynchronously for the next bundle.
///
/// Returns when a bundle is available, timeout expires, or cancellation is requested.
pub async fn next_bundle(
    self: &Arc<Self>,
    id: &SubscriberId,
    timeout: Option<Duration>,
    cancel: Option<&CancellationToken>,
) -> Result<Option<BundleHandle<...>>>
```

**Implementation**:

- Uses `tokio::sync::Notify` for efficient async waiting
- On segment finalization, call `notify.notify_waiters()`
- Async consumers await the notification, then check for available bundles

#### Cancellation Support

Quiver supports cooperative cancellation via `tokio_util::sync::CancellationToken`,
which is re-exported as `otel_arrow_dfe_quiver::CancellationToken` for convenience.

**Use cases**:

- **Graceful shutdown**: Cancel waiting consumers without waiting for timeout
- **Task cancellation**: Abort long-running consume loops when needed
- **Resource cleanup**: Signal tasks to clean up and exit promptly

#### Example: Graceful shutdown pattern

```rust
use otel_arrow_dfe_quiver::CancellationToken;
use std::time::Duration;

// Create a shared cancellation token
let shutdown = CancellationToken::new();
let shutdown_clone = shutdown.clone();

// Consumer task
let consumer = tokio::spawn(async move {
    loop {
        match engine.next_bundle(&sub_id, Some(Duration::from_secs(5)), Some(&shutdown_clone)).await {
            Ok(Some(handle)) => {
                // Process bundle...
                handle.ack();
            }
            Ok(None) => {
                // Timeout - loop again (or check other conditions)
            }
            Err(e) if e.is_cancelled() => {
                // Graceful shutdown requested
                break;
            }
            Err(e) => {
                // Real error - handle appropriately
                break;
            }
        }
    }
});

// Later, when shutdown is needed:
shutdown.cancel();  // All waiting next_bundle calls wake immediately
consumer.await.expect("consumer should complete");
```

**Cancellation semantics**:

- Cancellation is checked at the start of each wait loop and in `tokio::select!`
- Returns `Err(SubscriberError::Cancelled { .. })` when cancelled
- `error.is_cancelled()` returns `true` for cancelled errors
- Cancellation is immediate - does not wait for timeout to expire

#### Maintenance and Flush

```rust
/// Performs maintenance: refreshes the ownership heartbeat, flushes progress
/// files, and cleans up completed segments.
pub async fn maintain(&self) -> Result<MaintenanceStats>

/// Forces finalization of the current open segment.
pub async fn flush(&self) -> Result<()>

/// Syncs the WAL so every bundle ingested before the call is durable,
/// without finalizing the open segment.
pub async fn sync_wal(&self) -> Result<()>
```

These operations involve file I/O and should be async to avoid blocking.

#### Sync Operations

Some operations remain synchronous (no I/O or fast enough):

- `claim_bundle()`: Memory lookup + mmap read
- `BundleHandle::ack()`, `reject()`, `defer()`: In-memory state updates
- Configuration accessors

#### Dependencies

```toml
[dependencies]
tokio = { workspace = true, features = ["fs", "sync", "time"] }
tokio-util = { workspace = true }
memmap2 = { workspace = true }
```

Quiver takes a direct dependency on tokio since its primary (and currently
only) consumer is otap-dataflow, which uses tokio. This simplifies the API
and avoids the complexity of maintaining both sync and async code paths.

#### API Summary

| Operation | API |
| --------- | --- |
| Ingest | `ingest().await` - returns after WAL append (fsync per flush policy) |
| Ingest with ref | `ingest_with_ref().await` - same as `ingest()`, returns the bundle's `BundleRef` |
| WAL sync | `sync_wal().await` - earlier ingests are durable (safe to ACK) |
| Consume | `next_bundle(timeout, cancel).await` - waits for data with optional cancellation |
| Poll | `poll_next_bundle()` - non-blocking check for data |
| Claim | `claim_bundle()` - sync (memory lookup) |
| Maintenance | `maintain().await` - async |
| Flush | `flush().await` - async |

#### Durable Buffer Processor Integration Pattern

With the async API and cancellation support, the durable buffer processor integration
becomes straightforward:

```rust
use otel_arrow_dfe_quiver::CancellationToken;
use std::time::Duration;

struct DurableBuffer {
    engine: Arc<QuiverEngine>,
    subscriber_id: SubscriberId,
    shutdown: CancellationToken,
}

impl DurableBuffer {
    // Ingest path (receiving upstream data)
    async fn handle_pdata(&mut self, data: OtapPdata) -> Result<()> {
        // ingest().await completes after the WAL append. For power-loss
        // durability, call sync_wal().await (or batch several ingests behind
        // one sync_wal) before ACKing upstream.
        self.engine.ingest(&data).await?;
        self.effect_handler.notify_ack(AckMsg::new(data)).await
    }

    // Consume path (sending to downstream)
    async fn consume_loop(&mut self) -> Result<()> {
        loop {
            // Wait for bundle with cancellation support
            let handle = match self.engine
                .next_bundle(&self.subscriber_id, Some(Duration::from_secs(5)), Some(&self.shutdown))
                .await
            {
                Ok(Some(h)) => h,
                Ok(None) => continue,  // Timeout, loop again
                Err(e) if e.is_cancelled() => break,  // Graceful shutdown
                Err(e) => return Err(e.into()),
            };

            match self.send_downstream(handle.data()).await {
                Ok(()) => handle.ack(),
                Err(e) if e.is_retryable() => {
                    let bundle_ref = handle.defer();
                    self.schedule_retry(bundle_ref);
                }
                Err(_) => handle.reject(),
            }
        }
        Ok(())
    }
}
```

### Future Enhancements

- Ability to query over persisted data (e.g., per-node aggregations,
  DataFusion, etc.).
- Indexing.
- Configurable policy for recovery prioritization (new arrivals vs. old data,
  forward vs. reverse replay, etc.).
- Consider support for storing finalized immutable Arrow IPC segments in an
  object store.
- Kubernetes support (review for any k8s specific requirements for configuring
  and/or supporting a quiver store).

### FAQ

**How does this differ from Kafka?**: Quiver is an in-process Arrow segment
buffer embedded in `otap-dataflow`. It keeps data local, uses existing pipeline
channels and Arrow IPC, and has no broker cluster, network protocol, or
multi-topic replication. Kafka is a distributed log service. Quiver is a
lightweight durability layer for one collector.

**Do I need to run extra services?**: No. Quiver ships as a Rust crate inside the
collector. Storage lives on the same node; coordination is via shared memory
atomics, not external daemons.

**What happens on crash recovery?**: On restart we replay the data WAL to rebuild
segments, read each `quiver.sub.<id>` progress file to restore subscriber state,
and immediately resume dispatch. Segments whose every bundle was acknowledged by
all subscribers before the crash are eligible for deletion as soon as the
steady-state sweeper runs.

## Success Criteria

- Zero data loss across process restarts and network outages
- Automatic retry/forwarding once downstream systems recover
- Minimal performance impact on streaming path (<5% overhead)
- Aggressive cleanup: data deleted as soon as all exporters confirm receipt

## Next Steps

1. Community feedback on this proposal
2. Proof-of-concept: Basic WAL + segment creation + replay
3. Benchmark: Measure overhead on streaming pipeline
4. Iterate: Refine based on real-world usage patterns

### Open Questions

- ~~Subscriber lifecycle: how do we register/deregister subscribers and clean up
  state when exporters are removed permanently?~~ (Addressed in Subscriber
  Lifecycle section: dynamic register/unregister with two-phase startup and
  orphan detection.)
- ~~Ack log scale: what rotation/checkpoint policy keeps replay time bounded under
  heavy churn?~~ (Addressed: per-subscriber progress files replace the append-only
  log. Each file contains current state snapshot, not a log to replay. No rotation
  or compaction needed--files are atomically overwritten.)
- Observability: which metrics/logs expose progress file state, incomplete segment
  count, and eviction/backpressure activity so operators can react early?
- Policy interaction: how does time-based retention interact with the size-cap
  safety net and steady-state sweeper - should one take precedence?
- Failure handling: what safeguards do we need if progress files or metadata become
  corrupted (checksums, repair tools, etc.)?
