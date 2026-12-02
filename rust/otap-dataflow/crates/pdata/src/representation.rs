// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Stable identities and owned payloads for pluggable Arrow representations.

use std::borrow::{Borrow, Cow};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow::array::RecordBatch;
use bytes::Bytes;
use otel_arrow_dfe_config::{SignalSet, SignalType};

use crate::otap::memory;

/// Stable name of a pdata representation contract.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PdataRepresentationId(Cow<'static, str>);

impl PdataRepresentationId {
    /// Built-in native OTAP Arrow representation.
    pub const OTAP_ARROW: Self = Self::new("otap-arrow");

    /// Built-in OTLP protobuf byte representation.
    pub const OTLP_BYTES: Self = Self::new("otlp-bytes");

    /// Declares a compile-time representation identifier.
    #[must_use]
    pub const fn new(id: &'static str) -> Self {
        Self(Cow::Borrowed(id))
    }

    /// Returns the stable configuration and diagnostic identifier.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn validate(&self) -> Result<(), RepresentationError> {
        let id = self.as_str();
        if id.is_empty() {
            return Err(RepresentationError::EmptyRepresentationId);
        }
        if !id.bytes().all(|byte| {
            byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(byte, b'.' | b'_' | b'-' | b':')
        }) {
            return Err(RepresentationError::InvalidRepresentationId { id: self.clone() });
        }
        Ok(())
    }
}

impl Borrow<str> for PdataRepresentationId {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl From<String> for PdataRepresentationId {
    fn from(id: String) -> Self {
        Self(Cow::Owned(id))
    }
}

impl fmt::Display for PdataRepresentationId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Version of a pdata representation contract.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RepresentationVersion {
    major: u16,
    minor: u16,
}

impl RepresentationVersion {
    /// Creates a representation version.
    #[must_use]
    pub const fn new(major: u16, minor: u16) -> Self {
        Self { major, minor }
    }

    /// Incompatible contract version.
    #[must_use]
    pub const fn major(self) -> u16 {
        self.major
    }

    /// Backward-compatible contract version.
    #[must_use]
    pub const fn minor(self) -> u16 {
        self.minor
    }
}

impl fmt::Display for RepresentationVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}.{}", self.major, self.minor)
    }
}

/// Stable representation identifier and contract version.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PdataRepresentation {
    id: PdataRepresentationId,
    version: RepresentationVersion,
}

impl PdataRepresentation {
    /// Current compatibility identity for native OTAP Arrow records.
    pub const NATIVE_OTAP: Self = Self::new(
        PdataRepresentationId::OTAP_ARROW,
        RepresentationVersion::new(1, 0),
    );

    /// Current compatibility identity for OTLP protobuf bytes.
    pub const OTLP_BYTES: Self = Self::new(
        PdataRepresentationId::OTLP_BYTES,
        RepresentationVersion::new(1, 0),
    );

    /// Declares a representation identity.
    #[must_use]
    pub const fn new(id: PdataRepresentationId, version: RepresentationVersion) -> Self {
        Self { id, version }
    }

    /// Stable representation contract identifier.
    #[must_use]
    pub const fn id(&self) -> &PdataRepresentationId {
        &self.id
    }

    /// Representation contract version.
    #[must_use]
    pub const fn version(&self) -> RepresentationVersion {
        self.version
    }

    fn validate(&self) -> Result<(), RepresentationError> {
        self.id.validate()
    }
}

impl fmt::Display for PdataRepresentation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}@{}", self.id, self.version)
    }
}

/// Stable schema identity supplied by a representation adapter.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PdataSchemaId(Cow<'static, str>);

impl PdataSchemaId {
    /// Declares a compile-time schema identity.
    #[must_use]
    pub const fn new(id: &'static str) -> Self {
        Self(Cow::Borrowed(id))
    }

    /// Returns the adapter-defined schema identity.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn validate(&self) -> Result<(), RepresentationError> {
        if self.as_str().is_empty() {
            Err(RepresentationError::EmptySchemaId)
        } else {
            Ok(())
        }
    }
}

impl Borrow<str> for PdataSchemaId {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl From<String> for PdataSchemaId {
    fn from(id: String) -> Self {
        Self(Cow::Owned(id))
    }
}

impl fmt::Display for PdataSchemaId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Adapter-supplied 256-bit schema fingerprint.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SchemaFingerprint([u8; 32]);

impl SchemaFingerprint {
    /// Creates a schema fingerprint without recomputing or interpreting it.
    #[must_use]
    pub const fn new(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Returns the exact adapter-supplied fingerprint bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl From<[u8; 32]> for SchemaFingerprint {
    fn from(bytes: [u8; 32]) -> Self {
        Self::new(bytes)
    }
}

/// One format-local table in a pluggable Arrow representation.
///
/// A table holds one or more record batches in order. All batches share the
/// table's schema ID and fingerprint and have identical Arrow schemas. The
/// batches are never concatenated.
#[derive(Clone, Debug, PartialEq)]
pub struct PdataArrowTable {
    table_id: u32,
    schema_id: PdataSchemaId,
    schema_fingerprint: SchemaFingerprint,
    batches: Vec<RecordBatch>,
}

impl PdataArrowTable {
    /// Creates a single-batch format-local table while preserving adapter
    /// metadata verbatim.
    pub fn new(
        table_id: u32,
        schema_id: PdataSchemaId,
        schema_fingerprint: SchemaFingerprint,
        batch: RecordBatch,
    ) -> Result<Self, RepresentationError> {
        Self::from_batches(table_id, schema_id, schema_fingerprint, [batch])
    }

    /// Creates a format-local table from ordered batches that all have the
    /// same Arrow schema, including field and schema metadata.
    pub fn from_batches(
        table_id: u32,
        schema_id: PdataSchemaId,
        schema_fingerprint: SchemaFingerprint,
        batches: impl IntoIterator<Item = RecordBatch>,
    ) -> Result<Self, RepresentationError> {
        schema_id.validate()?;
        let batches: Vec<RecordBatch> = batches.into_iter().collect();
        let Some(first) = batches.first() else {
            return Err(RepresentationError::EmptyTable { table_id });
        };
        let schema = first.schema_ref();
        if let Some(batch_index) = batches.iter().position(|batch| {
            let other = batch.schema_ref();
            !Arc::ptr_eq(schema, other) && schema != other
        }) {
            return Err(RepresentationError::TableSchemaMismatch {
                table_id,
                batch_index,
            });
        }
        Ok(Self {
            table_id,
            schema_id,
            schema_fingerprint,
            batches,
        })
    }

    /// Identifier interpreted only by the named representation contract.
    #[must_use]
    pub const fn table_id(&self) -> u32 {
        self.table_id
    }

    /// Adapter-defined schema identity.
    #[must_use]
    pub const fn schema_id(&self) -> &PdataSchemaId {
        &self.schema_id
    }

    /// Adapter-supplied schema fingerprint.
    #[must_use]
    pub const fn schema_fingerprint(&self) -> SchemaFingerprint {
        self.schema_fingerprint
    }

    /// Owned Arrow batches in order. Never empty.
    #[must_use]
    pub fn batches(&self) -> &[RecordBatch] {
        &self.batches
    }

    /// Returns the batch of a single-batch table, or `None` when the table
    /// holds several batches.
    #[must_use]
    pub fn single_batch(&self) -> Option<&RecordBatch> {
        match self.batches.as_slice() {
            [batch] => Some(batch),
            _ => None,
        }
    }

    /// Consumes the table and returns all adapter metadata with the owned batches.
    #[must_use]
    pub fn into_parts(self) -> (u32, PdataSchemaId, SchemaFingerprint, Vec<RecordBatch>) {
        (
            self.table_id,
            self.schema_id,
            self.schema_fingerprint,
            self.batches,
        )
    }
}

/// A named, versioned set of format-local Arrow tables.
///
/// A record set may also carry opaque representation metadata. Its meaning is
/// defined by the representation contract; this type stores and carries it
/// without interpreting it.
#[derive(Clone, Debug, PartialEq)]
pub struct PdataArrowRecordSet {
    representation: PdataRepresentation,
    signals: SignalSet,
    root_items: usize,
    tables: BTreeMap<u32, PdataArrowTable>,
    metadata: Bytes,
}

impl PdataArrowRecordSet {
    /// Maximum size of the opaque representation metadata, in bytes.
    ///
    /// 16 KiB keeps the metadata well inside the 64 KiB per-bundle metadata
    /// bound of durable storage, leaving room for a storage manifest beside it.
    pub const MAX_METADATA_BYTES: usize = 16 * 1024;

    /// Creates a validated pluggable Arrow record set without metadata.
    ///
    /// `signals` is the record set's semantic signal set: a single
    /// [`SignalType`] for content with standard telemetry meaning, or
    /// [`SignalSet::empty()`] for a representation whose contract carries no
    /// semantic signal. `root_items` is the format-defined item count across
    /// all tables and all of their batches.
    pub fn new(
        representation: PdataRepresentation,
        signals: impl Into<SignalSet>,
        root_items: usize,
        tables: impl IntoIterator<Item = PdataArrowTable>,
    ) -> Result<Self, RepresentationError> {
        representation.validate()?;

        let mut table_map = BTreeMap::new();
        for table in tables {
            let table_id = table.table_id();
            if table_map.insert(table_id, table).is_some() {
                return Err(RepresentationError::DuplicateTableId { table_id });
            }
        }

        Ok(Self {
            representation,
            signals: signals.into(),
            root_items,
            tables: table_map,
            metadata: Bytes::new(),
        })
    }

    /// Attaches opaque representation metadata, replacing any existing value.
    /// Empty metadata means none.
    pub fn with_metadata(mut self, metadata: Bytes) -> Result<Self, RepresentationError> {
        if metadata.len() > Self::MAX_METADATA_BYTES {
            return Err(RepresentationError::MetadataTooLarge {
                actual: metadata.len(),
                max: Self::MAX_METADATA_BYTES,
            });
        }
        self.metadata = metadata;
        Ok(self)
    }

    /// Opaque representation metadata. Empty when the record set has none.
    #[must_use]
    pub const fn metadata(&self) -> &Bytes {
        &self.metadata
    }

    /// Stable representation identity and version.
    #[must_use]
    pub const fn representation(&self) -> &PdataRepresentation {
        &self.representation
    }

    /// Semantic signals carried outside the representation-specific tables.
    #[must_use]
    pub const fn semantic_signals(&self) -> SignalSet {
        self.signals
    }

    /// Returns the semantic signal when the record set carries exactly one.
    #[must_use]
    pub fn single_signal(&self) -> Option<SignalType> {
        self.semantic_signals().single_signal()
    }

    /// Format-defined number of root items.
    #[must_use]
    pub const fn num_items(&self) -> usize {
        self.root_items
    }

    /// Returns whether the representation has no root items.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.root_items == 0
    }

    /// Returns a format-local table.
    #[must_use]
    pub fn table(&self, table_id: u32) -> Option<&PdataArrowTable> {
        self.tables.get(&table_id)
    }

    /// Iterates over format-local tables in table-ID order.
    #[must_use]
    pub fn tables(&self) -> impl ExactSizeIterator<Item = &PdataArrowTable> {
        self.tables.values()
    }

    /// Consumes the record set and returns its identity, semantic signals,
    /// accounting, tables, and metadata.
    #[must_use]
    pub fn into_parts(
        self,
    ) -> (
        PdataRepresentation,
        SignalSet,
        usize,
        Vec<PdataArrowTable>,
        Bytes,
    ) {
        (
            self.representation,
            self.signals,
            self.root_items,
            self.tables.into_values().collect(),
            self.metadata,
        )
    }

    fn batches(&self) -> impl Iterator<Item = &RecordBatch> {
        self.tables.values().flat_map(PdataArrowTable::batches)
    }

    /// Logical Arrow bytes across all batches of all tables.
    pub fn logical_arrow_bytes(&self) -> crate::error::Result<usize> {
        self.batches().try_fold(0usize, |total, batch| {
            let batch_bytes = memory::record_batch_logical_bytes(batch)
                .map_err(|source| crate::error::Error::LogicalArrowSize { source })?;
            total
                .checked_add(batch_bytes)
                .ok_or_else(|| crate::error::Error::LogicalArrowSize {
                    source: arrow::error::ArrowError::ComputeError(
                        "integer overflow computing pluggable Arrow byte size".to_owned(),
                    ),
                })
        })
    }

    /// Deduplicated retained Arrow buffer capacity across all batches of all
    /// tables, plus the metadata length.
    #[must_use]
    pub fn retained_memory_bytes(&self) -> usize {
        let mut seen = memory::CountedAllocations::default();
        let arrow_bytes: usize = self
            .batches()
            .map(|batch| memory::record_batch_pinned_bytes(batch, &mut seen))
            .sum();
        arrow_bytes.saturating_add(self.metadata.len())
    }

    /// Takes the tables, root-item count, and metadata, leaving an empty record
    /// set with the same representation and semantic signals behind.
    #[must_use]
    pub fn take_payload(&mut self) -> Self {
        Self {
            representation: self.representation.clone(),
            signals: self.signals,
            root_items: std::mem::take(&mut self.root_items),
            tables: std::mem::take(&mut self.tables),
            metadata: std::mem::take(&mut self.metadata),
        }
    }
}

/// Error constructing or using a pluggable representation.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum RepresentationError {
    /// The representation ID is empty.
    #[error("pdata representation ID must not be empty")]
    EmptyRepresentationId,
    /// The representation ID does not satisfy the stable identity syntax.
    #[error(
        "invalid pdata representation ID `{id}`; use lowercase ASCII letters, digits, '.', '_', '-', or ':'"
    )]
    InvalidRepresentationId {
        /// Invalid representation ID.
        id: PdataRepresentationId,
    },
    /// The adapter supplied an empty schema identity.
    #[error("pdata Arrow schema ID must not be empty")]
    EmptySchemaId,
    /// A format-local Arrow table ID occurs more than once.
    #[error("duplicate pdata Arrow table ID {table_id}")]
    DuplicateTableId {
        /// Duplicate format-local table ID.
        table_id: u32,
    },
    /// A table was created without any record batches.
    #[error("pdata Arrow table {table_id} must contain at least one record batch")]
    EmptyTable {
        /// Format-local table ID.
        table_id: u32,
    },
    /// A table batch has a different Arrow schema than the table's first batch.
    #[error(
        "pdata Arrow table {table_id} batch {batch_index} has a different Arrow schema than batch 0"
    )]
    TableSchemaMismatch {
        /// Format-local table ID.
        table_id: u32,
        /// Zero-based index of the first mismatching batch.
        batch_index: usize,
    },
    /// The opaque representation metadata exceeds its size bound.
    #[error("pdata representation metadata is {actual} bytes; the maximum is {max}")]
    MetadataTooLarge {
        /// Metadata length in bytes.
        actual: usize,
        /// Maximum supported length in bytes.
        max: usize,
    },
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, UInt32Array};
    use arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    fn batch(values: Vec<u32>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::UInt32,
                false,
            )])),
            vec![Arc::new(UInt32Array::from(values)) as ArrayRef],
        )
        .expect("valid test batch")
    }

    fn table(table_id: u32, schema_id: &str, fingerprint: u8) -> PdataArrowTable {
        PdataArrowTable::new(
            table_id,
            schema_id.to_owned().into(),
            SchemaFingerprint::new([fingerprint; 32]),
            batch(vec![1, 2, 3]),
        )
        .expect("valid test table")
    }

    /// Scenario: An adapter supplies table identity, schema identity, and a schema fingerprint.
    /// Guarantees: The record set preserves all adapter metadata without protocol-specific mapping.
    #[test]
    fn preserves_table_and_schema_identity() {
        let records = PdataArrowRecordSet::new(
            PdataRepresentation::new(
                PdataRepresentationId::new("example.logs"),
                RepresentationVersion::new(2, 3),
            ),
            SignalType::Logs,
            3,
            [table(7, "example.logs.root", 0xA5)],
        )
        .expect("valid representation");

        let stored = records.table(7).expect("table must be present");
        assert_eq!(records.representation().id().as_str(), "example.logs");
        assert_eq!(
            records.representation().version(),
            RepresentationVersion::new(2, 3)
        );
        assert_eq!(stored.schema_id().as_str(), "example.logs.root");
        assert_eq!(stored.schema_fingerprint().as_bytes(), &[0xA5; 32]);
    }

    /// Scenario: A pluggable Arrow record set is cloned for channel fan-out.
    /// Guarantees: Cloning shares Arrow arrays and their value buffer instead of deep-copying data.
    #[test]
    fn clone_shares_arrow_array_ownership() {
        let records = PdataArrowRecordSet::new(
            PdataRepresentation::new(
                PdataRepresentationId::new("example.logs"),
                RepresentationVersion::new(1, 0),
            ),
            SignalType::Logs,
            3,
            [table(7, "example.logs.root", 1)],
        )
        .expect("valid representation");
        let cloned = records.clone();

        let original_column = records.table(7).expect("table").batches()[0].column(0);
        let cloned_column = cloned.table(7).expect("table").batches()[0].column(0);
        assert!(Arc::ptr_eq(original_column, cloned_column));

        let original_values = original_column
            .as_any()
            .downcast_ref::<UInt32Array>()
            .expect("uint32 array")
            .values();
        let cloned_values = cloned_column
            .as_any()
            .downcast_ref::<UInt32Array>()
            .expect("uint32 array")
            .values();
        assert_eq!(original_values.as_ptr(), cloned_values.as_ptr());
    }

    /// Scenario: Two Arrow tables use the same format-local table ID.
    /// Guarantees: Construction fails instead of replacing one table silently.
    #[test]
    fn rejects_duplicate_table_ids() {
        let result = PdataArrowRecordSet::new(
            PdataRepresentation::new(
                PdataRepresentationId::new("example.logs"),
                RepresentationVersion::new(1, 0),
            ),
            SignalType::Logs,
            1,
            [
                table(7, "example.logs.root", 1),
                table(7, "example.logs.other", 2),
            ],
        );

        assert_eq!(
            result.expect_err("duplicate table ID must fail"),
            RepresentationError::DuplicateTableId { table_id: 7 }
        );
    }

    fn representation() -> PdataRepresentation {
        PdataRepresentation::new(
            PdataRepresentationId::new("example.logs"),
            RepresentationVersion::new(1, 0),
        )
    }

    fn multi_batch_table(table_id: u32, batch_count: u32) -> PdataArrowTable {
        PdataArrowTable::from_batches(
            table_id,
            PdataSchemaId::new("example.logs.root"),
            SchemaFingerprint::new([1; 32]),
            (0..batch_count).map(|index| batch(vec![index; index as usize + 1])),
        )
        .expect("valid multi-batch table")
    }

    /// Scenario: A table is built from 13 batches with different row counts.
    /// Guarantees: The table keeps every batch in input order without concatenating
    /// them, and a multi-batch table reports no single batch.
    #[test]
    fn multi_batch_table_preserves_batch_order() {
        let table = multi_batch_table(7, 13);

        let row_counts = table
            .batches()
            .iter()
            .map(RecordBatch::num_rows)
            .collect::<Vec<_>>();
        assert_eq!(row_counts, (1..=13).collect::<Vec<_>>());
        assert!(table.single_batch().is_none());
        assert!(multi_batch_table(1, 1).single_batch().is_some());
    }

    /// Scenario: A table is built from an empty batch sequence.
    /// Guarantees: Construction fails with a typed error naming the table.
    #[test]
    fn rejects_table_without_batches() {
        let result = PdataArrowTable::from_batches(
            9,
            PdataSchemaId::new("example.logs.root"),
            SchemaFingerprint::new([1; 32]),
            [],
        );

        assert_eq!(
            result.expect_err("empty table must fail"),
            RepresentationError::EmptyTable { table_id: 9 }
        );
    }

    /// Scenario: One batch in a table differs from the first batch only by field
    /// name, and another only by schema metadata.
    /// Guarantees: Each mismatch fails with the table ID and the index of the
    /// first mismatching batch, so schemas must be strictly equal.
    #[test]
    fn rejects_batches_with_different_schemas() {
        let renamed = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "other",
                DataType::UInt32,
                false,
            )])),
            vec![Arc::new(UInt32Array::from(vec![1])) as ArrayRef],
        )
        .expect("valid renamed batch");
        let with_metadata = RecordBatch::try_new(
            Arc::new(
                Schema::new(vec![Field::new("value", DataType::UInt32, false)]).with_metadata(
                    [("producer".to_owned(), "example".to_owned())]
                        .into_iter()
                        .collect(),
                ),
            ),
            vec![Arc::new(UInt32Array::from(vec![1])) as ArrayRef],
        )
        .expect("valid batch with schema metadata");

        for (mismatch, batch_index) in [(renamed, 2), (with_metadata, 1)] {
            let mut batches = vec![batch(vec![1]); batch_index];
            batches.push(mismatch);
            let result = PdataArrowTable::from_batches(
                4,
                PdataSchemaId::new("example.logs.root"),
                SchemaFingerprint::new([1; 32]),
                batches,
            );
            assert_eq!(
                result.expect_err("schema mismatch must fail"),
                RepresentationError::TableSchemaMismatch {
                    table_id: 4,
                    batch_index
                }
            );
        }
    }

    /// Scenario: Metadata exactly at the 16 KiB bound and one byte over it is
    /// attached to a record set.
    /// Guarantees: The bound is inclusive, and oversized metadata fails with the
    /// actual and maximum lengths.
    #[test]
    fn metadata_is_bounded_at_16_kib() {
        let records = || {
            PdataArrowRecordSet::new(representation(), SignalType::Logs, 0, [])
                .expect("valid record set")
        };

        let at_bound = Bytes::from(vec![7; 16 * 1024]);
        let records_at_bound = records()
            .with_metadata(at_bound.clone())
            .expect("metadata at the bound");
        assert_eq!(records_at_bound.metadata(), &at_bound);

        let result = records().with_metadata(Bytes::from(vec![7; 16 * 1024 + 1]));
        assert_eq!(
            result.expect_err("oversized metadata must fail"),
            RepresentationError::MetadataTooLarge {
                actual: 16 * 1024 + 1,
                max: 16 * 1024
            }
        );
    }

    /// Scenario: A record set holds a multi-batch table, a single-batch table,
    /// and metadata.
    /// Guarantees: Logical bytes sum every batch of every table, and retained
    /// memory sums every batch's buffers plus the metadata length.
    #[test]
    fn accounting_sums_all_batches_and_metadata() {
        let tables = [multi_batch_table(1, 3), table(2, "example.logs.other", 2)];
        let batches = tables
            .iter()
            .flat_map(PdataArrowTable::batches)
            .cloned()
            .collect::<Vec<_>>();
        let metadata = Bytes::from_static(b"bundle header");
        let records = PdataArrowRecordSet::new(representation(), SignalType::Logs, 4, tables)
            .expect("valid record set")
            .with_metadata(metadata.clone())
            .expect("valid metadata");

        let mut logical = 0;
        let mut seen = memory::CountedAllocations::default();
        let mut retained = 0;
        for batch in &batches {
            logical += memory::record_batch_logical_bytes(batch).expect("logical bytes");
            retained += memory::record_batch_pinned_bytes(batch, &mut seen);
        }
        assert_eq!(batches.len(), 4);
        assert_eq!(
            records.logical_arrow_bytes().expect("logical bytes"),
            logical
        );
        assert_eq!(records.retained_memory_bytes(), retained + metadata.len());
        assert_eq!(records.num_items(), 4);
    }

    /// Scenario: A record set with a multi-batch table and metadata is cloned,
    /// then its payload is taken.
    /// Guarantees: Every batch and the metadata share their buffers with the
    /// original instead of being copied, and taking the payload moves them all.
    #[test]
    fn clone_and_take_share_batches_and_metadata() {
        let mut records = PdataArrowRecordSet::new(
            representation(),
            SignalType::Logs,
            3,
            [multi_batch_table(7, 13)],
        )
        .expect("valid record set")
        .with_metadata(Bytes::from(vec![5; 64]))
        .expect("valid metadata");
        let cloned = records.clone();

        let original = records.table(7).expect("table").batches();
        let copy = cloned.table(7).expect("table").batches();
        for (original, copy) in original.iter().zip(copy) {
            assert!(Arc::ptr_eq(original.column(0), copy.column(0)));
        }
        assert_eq!(records.metadata().as_ptr(), cloned.metadata().as_ptr());

        let taken = records.take_payload();
        assert_eq!(taken, cloned);
        assert!(records.metadata().is_empty());
        assert_eq!(records.tables().len(), 0);
        let (_, _, _, tables, metadata) = taken.into_parts();
        assert_eq!(tables[0].batches().len(), 13);
        assert_eq!(metadata.as_ptr(), cloned.metadata().as_ptr());
    }

    /// Scenario: Record sets are built with an empty semantic signal set and
    /// with a single signal, and the empty one has its payload taken.
    /// Guarantees: The empty set reports no single signal and the single-signal
    /// set reports its signal; taking the payload keeps the empty set instead
    /// of assigning a signal.
    #[test]
    fn record_set_carries_its_semantic_signal_set() {
        let mut empty = PdataArrowRecordSet::new(
            representation(),
            SignalSet::empty(),
            3,
            [table(7, "example.logs.root", 1)],
        )
        .expect("valid record set without signals");
        assert!(empty.semantic_signals().is_empty());
        assert_eq!(empty.single_signal(), None);

        let taken = empty.take_payload();
        assert!(empty.semantic_signals().is_empty());
        let (_, signals, root_items, _, _) = taken.into_parts();
        assert!(signals.is_empty());
        assert_eq!(root_items, 3);

        let logs = PdataArrowRecordSet::new(representation(), SignalType::Logs, 0, [])
            .expect("valid logs record set");
        assert_eq!(logs.semantic_signals(), SignalSet::single(SignalType::Logs));
        assert_eq!(logs.single_signal(), Some(SignalType::Logs));
    }
}
