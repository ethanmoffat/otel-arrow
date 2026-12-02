// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Pipeline-local lifecycle and access for mutable codec implementations.
//!
//! [`CodecServiceBuilder`] resolves optional per-encoding bindings against a
//! validated registry and prepares immutable factories with fresh runtime state. Cloned [`CodecService`] handles share that
//! pipeline, while decoder, encoder, and batcher instances are created lazily
//! and reused. Each selected decode policy is applied at decoder creation; payload
//! admission and matching-format forwarding therefore require neither codec
//! construction nor mutable runtime access.
//!
//! Synchronous codec operations hold the service runtime lock for their
//! duration and, for prepared output, for
//! the synchronous consumer callback. Nested access from that callback returns
//! an error instead of blocking on the same lock. A panic while state is
//! borrowed poisons the service; later operations report that state as
//! unavailable instead of continuing with possibly corrupted codec state. No
//! codec borrow crosses an async suspension. [`EncodeOutput::into_bytes`]
//! detaches owned bytes before an asynchronous transport send, but it does not
//! make encoding asynchronous.
//! [`CodecService::decode_cooperative`] starts a synchronous decode or an owned
//! incremental job under the lock, then releases the lock before driving that
//! job. The engine supplies scheduler-aware yielding between work segments.
//! There is no worker thread, spawned conversion task, or hidden pending queue.
//! Ordinary decoders still execute synchronously; bounded offloading for work
//! that cannot cooperate requires a separate execution policy.

use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};

use bytes::Bytes;
use otel_arrow_dfe_config::codecs::{
    CodecBinding, CodecConfiguration, DecodeConfig, DecodeValidation as ConfigValidation,
    ResolvedCodecsConfig,
};
use otel_arrow_dfe_config::{SignalSet, SignalType};
use otel_arrow_dfe_pdata::{
    OtapArrowRecords, OtapPayloadHelpers, PdataArrowRecordSet, PdataRepresentation,
};

use crate::{
    AcceptedEncodings, BatchSettings, CodecBatches, CodecError, CodecOperation, CodecRegistry,
    DecodeBudget, DecodePolicy, DecodeTask, EncodeOutput, EncodedPdata, EncodingPlan,
    PdataArrowDecoder, PdataArrowEncoder, PdataBatcher, PdataDecoder, PdataEncoder, PdataView,
    RegistryError, ResolvedArrowCodec, ResolvedCodec,
};

struct PreparedCodec {
    slot: usize,
    codec: ResolvedCodec,
    policy: DecodePolicy,
    factory: Arc<dyn crate::PreparedCodecFactory>,
    forwarding: bool,
}

struct EncoderInstance {
    policy: crate::EncodePolicy,
    encoder: Box<dyn PdataEncoder>,
}

struct ArrowDecoderInstance {
    codec: ResolvedArrowCodec,
    decoder: Box<dyn PdataArrowDecoder>,
}

struct ArrowEncoderInstance {
    codec: ResolvedArrowCodec,
    encoder: Box<dyn PdataArrowEncoder>,
}

#[derive(Default)]
struct CodecInstances {
    decoder: Option<Box<dyn PdataDecoder>>,
    encoders: Vec<EncoderInstance>,
    batcher: Option<Box<dyn PdataBatcher>>,
}

struct CodecRuntime {
    instances: Vec<CodecInstances>,
    arrow_decoders: Vec<ArrowDecoderInstance>,
    arrow_encoders: Vec<ArrowEncoderInstance>,
}

struct PreparedCodecs {
    registry: CodecRegistry,
    codecs: Vec<PreparedCodec>,
    canonical_configuration: ResolvedCodecsConfig,
}

/// Builds a pipeline-local codec service from a validated registry.
pub struct CodecServiceBuilder {
    registry: Arc<CodecRegistry>,
    decode_policy: DecodePolicy,
    configuration: ResolvedCodecsConfig,
}

impl CodecServiceBuilder {
    /// Validates and selects the process-wide link-time registry.
    pub fn from_global_registry() -> Result<Self, RegistryError> {
        Ok(Self {
            registry: CodecRegistry::global()?,
            decode_policy: DecodePolicy::default(),
            configuration: ResolvedCodecsConfig::default(),
        })
    }

    /// Selects an already validated registry.
    #[must_use]
    pub fn from_registry(registry: Arc<CodecRegistry>) -> Self {
        Self {
            registry,
            decode_policy: DecodePolicy::default(),
            configuration: ResolvedCodecsConfig::default(),
        }
    }

    /// Sets a programmatic baseline for decoders; explicit encoding bindings take precedence.
    #[must_use]
    pub const fn with_decode_policy(mut self, decode_policy: DecodePolicy) -> Self {
        self.decode_policy = decode_policy;
        self
    }

    /// Supplies scope-resolved bindings. Build validates names, capabilities and options.
    #[must_use]
    pub fn with_configuration(mut self, configuration: ResolvedCodecsConfig) -> Self {
        self.configuration = configuration;
        self
    }

    /// Validates all configuration and prepares factories without creating mutable instances.
    pub fn build(self) -> Result<CodecService, CodecError> {
        let PreparedCodecs {
            registry,
            codecs: prepared,
            ..
        } = self.prepare_configuration()?;
        let instances = (0..prepared.len())
            .map(|_| CodecInstances::default())
            .collect();
        Ok(CodecService {
            registry: Arc::new(registry),
            prepared: prepared.into(),
            runtime: Arc::new(Mutex::new(CodecRuntime {
                instances,
                arrow_decoders: Vec::new(),
                arrow_encoders: Vec::new(),
            })),
        })
    }

    /// Validates declarations and resolves defaults for control-plane comparisons.
    ///
    /// The result contains one inline binding per selected encoding, with an
    /// explicit implementation and common decode policy. Unused named definitions
    /// are validated before being discarded. Implementation-owned options remain
    /// as declared: only their implementation can interpret their defaults.
    /// Immutable preparation may allocate, but creates no mutable codec instances.
    pub fn canonical_configuration(self) -> Result<ResolvedCodecsConfig, CodecError> {
        Ok(self.prepare_configuration()?.canonical_configuration)
    }

    fn prepare_configuration(self) -> Result<PreparedCodecs, CodecError> {
        let mut registry = (*self.registry).clone();
        // Even unused definitions must not hide typos. Preparing immutable resources
        // does not activate a decoder; selected named factories are reused below.
        let mut named = std::collections::BTreeMap::new();
        for (name, config) in &self.configuration.configurations {
            let id = config.implementation.as_deref().ok_or_else(|| {
                CodecError::configuration(format!(
                    "codecs.configurations.{name}: implementation is required"
                ))
            })?;
            let codec = registry.implementation(id)?;
            let prepared = prepare(codec, config, self.decode_policy).map_err(|error| {
                CodecError::configuration(format!("codecs.configurations.{name}: {error}"))
            })?;
            _ = named.insert(name.as_str(), prepared);
        }
        let bindings = self
            .configuration
            .effective_bindings()
            .map_err(CodecError::configuration)?;
        for (encoding, config) in &bindings {
            let encoding = crate::PdataEncoding::from(encoding.clone());
            let codec = match config.implementation.as_deref() {
                Some(id) => registry.implementation(id)?,
                None => registry.resolve(&encoding)?,
            };
            if codec.encoding() != &encoding {
                return Err(CodecError::configuration(format!(
                    "codecs.bindings.{encoding}: implementation `{}` supports `{}`",
                    codec.implementation(),
                    codec.encoding()
                )));
            }
            registry.select(codec);
        }
        let mut prepared = Vec::new();
        let mut canonical_configuration = ResolvedCodecsConfig::default();
        for candidate in registry.codecs() {
            let codec = registry.resolve(candidate.encoding())?;
            if prepared
                .iter()
                .any(|entry: &PreparedCodec| entry.codec.encoding() == codec.encoding())
            {
                continue;
            }
            let config = bindings
                .get(codec.encoding().as_str())
                .cloned()
                .unwrap_or_default();
            let mut entry = match self.configuration.bindings.get(codec.encoding().as_str()) {
                Some(CodecBinding::Named(reference)) => {
                    let source = named
                        .get(reference.configuration.as_str())
                        .ok_or_else(|| CodecError::configuration("missing named configuration"))?;
                    PreparedCodec {
                        slot: prepared.len(),
                        codec,
                        policy: source.policy,
                        factory: source.factory.clone(),
                        forwarding: source.forwarding,
                    }
                }
                _ => prepare(codec, &config, self.decode_policy).map_err(|error| {
                    CodecError::configuration(format!(
                        "codecs.bindings.{}: {error}",
                        codec.encoding()
                    ))
                })?,
            };
            entry.slot = prepared.len();
            let canonical = CodecConfiguration {
                implementation: Some(codec.implementation().to_owned()),
                decode: codec.can_decode().then_some(DecodeConfig {
                    validation: match entry.policy.validation() {
                        crate::DecodeValidation::BestEffort => ConfigValidation::BestEffort,
                        crate::DecodeValidation::Strict => ConfigValidation::Strict,
                    },
                }),
                options: config.options,
            };
            _ = canonical_configuration.bindings.insert(
                codec.encoding().as_str().to_owned(),
                CodecBinding::Inline(canonical),
            );
            prepared.push(entry);
        }
        Ok(PreparedCodecs {
            registry,
            codecs: prepared,
            canonical_configuration,
        })
    }
}

/// Scoped access to mutable codec instances owned by one pipeline runtime.
///
/// Synchronous operations release the runtime lock before returning. Incremental
/// decode jobs own their state and release service access before suspension.
/// Callers must detach prepared output before awaiting asynchronous work.
#[derive(Clone)]
pub struct CodecService {
    registry: Arc<CodecRegistry>,
    prepared: Arc<[PreparedCodec]>,
    runtime: Arc<Mutex<CodecRuntime>>,
}

impl CodecService {
    /// Creates a service after validating the process registry.
    pub fn new() -> Result<Self, CodecError> {
        CodecServiceBuilder::from_global_registry()?.build()
    }

    /// Validated immutable registry used by this pipeline.
    #[must_use]
    pub fn registry(&self) -> &CodecRegistry {
        &self.registry
    }

    fn prepared(&self, codec: ResolvedCodec) -> Result<&PreparedCodec, CodecError> {
        self.prepared
            .iter()
            .find(|entry| entry.codec == codec || entry.codec.encoding() == codec.encoding())
            .ok_or_else(|| {
                RegistryError::NotFound {
                    encoding: codec.encoding().clone(),
                }
                .into()
            })
    }

    /// Effective decode policy for one encoding, independent of the admission implementation.
    pub fn decode_policy_for(&self, codec: ResolvedCodec) -> Result<DecodePolicy, CodecError> {
        Ok(self.prepared(codec)?.policy)
    }

    /// Checks whether compatible bytes satisfy the selected implementation's output settings.
    pub(crate) fn allows_encoded_forwarding(
        &self,
        plan: &EncodingPlan,
        signal: SignalType,
    ) -> Result<bool, CodecError> {
        let prepared = self.prepared(plan.codec())?;
        prepared.codec.require_encoder(signal)?;
        Ok(prepared.forwarding)
    }

    /// Admits a known Arrow representation for pass-through without conversion.
    ///
    /// The record set's semantic signals must match the registration: an
    /// empty set is admitted only for a representation registered without
    /// semantic signals.
    pub fn admit_arrow(
        &self,
        records: &PdataArrowRecordSet,
    ) -> Result<ResolvedArrowCodec, CodecError> {
        self.registry
            .resolve_arrow_passthrough(records.representation(), records.semantic_signals())
    }

    fn lock(&self) -> Result<MutexGuard<'_, CodecRuntime>, CodecError> {
        match self.runtime.try_lock() {
            Ok(runtime) => Ok(runtime),
            Err(TryLockError::WouldBlock) => Err(CodecError::ServiceBusy),
            Err(TryLockError::Poisoned(_)) => Err(CodecError::ServicePoisoned),
        }
    }

    /// Decodes admitted bytes through a lazily reused decoder instance.
    pub fn decode(&self, encoded: &EncodedPdata) -> Result<OtapArrowRecords, CodecError> {
        self.decode_parts(encoded.codec(), encoded.signal_type(), encoded.bytes())
    }

    /// Decodes encoded parts without constructing an envelope.
    pub fn decode_parts(
        &self,
        codec: ResolvedCodec,
        signal: SignalType,
        bytes: &Bytes,
    ) -> Result<OtapArrowRecords, CodecError> {
        let prepared = self.prepared(codec)?;
        let codec = prepared.codec;
        codec.require_decoder(signal)?;
        let mut runtime = self.lock()?;
        let records = runtime
            .decoder(prepared)?
            .decode(signal, bytes)
            .map_err(|error| {
                error.with_operation_context(codec.encoding(), CodecOperation::Decode)
            })?;
        if records.signal_type() != signal {
            return Err(CodecError::SignalChanged {
                encoding: codec.encoding().clone(),
                expected: signal,
                actual: records.signal_type(),
            });
        }
        Ok(records)
    }

    /// Decodes without keeping mutable service access across scheduling points.
    ///
    /// Ordinary codecs finish synchronously. Incremental jobs are driven by the
    /// caller future: there is no spawned task, worker thread, or hidden queue.
    /// Existing node concurrency and channel backpressure bound admitted jobs.
    /// The engine supplies its scheduler-aware yield operation: immediately
    /// self-waking can repeatedly poll a LocalSet without driving I/O or timers.
    pub async fn decode_cooperative<Y: Future<Output = ()>>(
        &self,
        encoded: &EncodedPdata,
        mut yield_to_runtime: impl FnMut() -> Y,
    ) -> Result<OtapArrowRecords, CodecError> {
        let prepared = self.prepared(encoded.codec())?;
        let codec = prepared.codec;
        let signal = encoded.signal_type();
        codec.require_decoder(signal)?;
        let task = {
            let mut runtime = self.lock()?;
            runtime
                .decoder(prepared)?
                .start_decode(signal, encoded.bytes())
                .map_err(|error| {
                    error.with_operation_context(codec.encoding(), CodecOperation::Decode)
                })?
        };
        let records = match task {
            DecodeTask::Ready(records) => records,
            DecodeTask::Incremental(mut job) => loop {
                match job.step(DecodeBudget::default()).map_err(|error| {
                    error.with_operation_context(codec.encoding(), CodecOperation::Decode)
                })? {
                    Some(records) => break records,
                    None => yield_to_runtime().await,
                }
            },
        };
        if records.signal_type() != signal {
            return Err(CodecError::SignalChanged {
                encoding: codec.encoding().clone(),
                expected: signal,
                actual: records.signal_type(),
            });
        }
        Ok(records)
    }

    /// Decodes a pluggable Arrow record set through a lazily reused codec.
    pub fn decode_arrow(
        &self,
        records: &PdataArrowRecordSet,
    ) -> Result<OtapArrowRecords, CodecError> {
        let signal = arrow_single_signal(records)?;
        let codec = self
            .registry
            .resolve_arrow_decoder(records.representation(), signal)?;
        let mut runtime = self.lock()?;
        let decoded = runtime
            .arrow_decoder(codec)?
            .decode(records)
            .map_err(|error| {
                error.with_arrow_operation_context(records.representation(), CodecOperation::Decode)
            })?;
        if decoded.signal_type() != signal {
            return Err(CodecError::ArrowSignalChanged {
                representation: records.representation().clone(),
                expected: records.semantic_signals(),
                actual: SignalSet::single(decoded.signal_type()),
            });
        }
        Ok(decoded)
    }

    /// Returns encoded bytes when accepted, otherwise decoded native records.
    pub fn view<'a>(
        &self,
        encoded: &'a EncodedPdata,
        accepted_encodings: &AcceptedEncodings,
    ) -> Result<PdataView<'a>, CodecError> {
        self.view_parts(
            encoded.codec(),
            encoded.signal_type(),
            encoded.bytes(),
            accepted_encodings,
        )
    }

    /// Views encoded parts without constructing an envelope.
    pub fn view_parts<'a>(
        &self,
        codec: ResolvedCodec,
        signal: SignalType,
        bytes: &'a Bytes,
        accepted_encodings: &AcceptedEncodings,
    ) -> Result<PdataView<'a>, CodecError> {
        // Direct access borrows already-admitted bytes; the selected implementation
        // needs a decoder only when this consumer requires native fallback.
        if accepted_encodings.accepts(codec) {
            return Ok(PdataView::Encoded(crate::EncodedView::new(
                codec.encoding(),
                signal,
                bytes,
            )));
        }
        self.decode_parts(codec, signal, bytes)
            .map(|records| PdataView::Native(std::borrow::Cow::Owned(records)))
    }

    /// Runs a synchronous consumer while prepared output may borrow scratch.
    pub fn with_encoded_output<R>(
        &self,
        records: &mut OtapArrowRecords,
        plan: &EncodingPlan,
        consume: impl FnOnce(EncodeOutput<'_>) -> R,
    ) -> Result<R, CodecError> {
        let prepared = self.prepared(plan.codec())?;
        let codec = prepared.codec;
        codec.require_encoder(records.signal_type())?;
        let mut runtime = self.lock()?;
        let encoder = runtime.encoder(*plan, prepared).map_err(|error| {
            error.with_operation_context(codec.encoding(), CodecOperation::Encode)
        })?;
        let output = encoder.prepare_encode(records).map_err(|error| {
            error.with_operation_context(codec.encoding(), CodecOperation::Encode)
        })?;
        Ok(consume(output))
    }

    /// Detaches owned bytes before a caller performs an asynchronous send.
    pub fn encode_bytes(
        &self,
        records: &mut OtapArrowRecords,
        plan: &EncodingPlan,
    ) -> Result<Bytes, CodecError> {
        self.with_encoded_output(records, plan, |output| output.into_bytes())
    }

    /// Re-batches independently decodable inputs with reused runtime-local state.
    pub fn batch(
        &self,
        codec: ResolvedCodec,
        signal: SignalType,
        settings: &BatchSettings,
        inputs: Vec<Bytes>,
    ) -> Result<CodecBatches, CodecError> {
        let prepared = self.prepared(codec)?;
        let codec = prepared.codec;
        codec.require_batcher(signal)?;
        let mut runtime = self.lock()?;
        let batcher = runtime.batcher(prepared).map_err(|error| {
            error.with_operation_context(codec.encoding(), CodecOperation::Batch)
        })?;
        batcher
            .batch(signal, settings, inputs)
            .map_err(|error| error.with_operation_context(codec.encoding(), CodecOperation::Batch))
    }

    /// Encodes native OTAP as a registered pluggable Arrow representation.
    pub fn encode_arrow(
        &self,
        records: OtapArrowRecords,
        representation: &PdataRepresentation,
    ) -> Result<PdataArrowRecordSet, CodecError> {
        let signal = records.signal_type();
        let codec = self
            .registry
            .resolve_arrow_encoder(representation, signal)?;
        let mut runtime = self.lock()?;
        let encoded = runtime
            .arrow_encoder(codec)?
            .encode(records)
            .map_err(|error| {
                error.with_arrow_operation_context(representation, CodecOperation::Encode)
            })?;
        if encoded.representation() != representation {
            return Err(CodecError::ArrowRepresentationChanged {
                expected: representation.clone(),
                actual: encoded.representation().clone(),
            });
        }
        if encoded.semantic_signals() != SignalSet::single(signal) {
            return Err(CodecError::ArrowSignalChanged {
                representation: representation.clone(),
                expected: SignalSet::single(signal),
                actual: encoded.semantic_signals(),
            });
        }
        Ok(encoded)
    }

    /// Returns whether two handles address the same pipeline-owned state.
    #[must_use]
    pub fn shares_state_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.runtime, &other.runtime)
    }

    /// Number of lazily created mutable instances.
    #[cfg(any(test, feature = "testing"))]
    pub fn test_instance_count(&self) -> Result<usize, CodecError> {
        let runtime = self.lock()?;
        Ok(runtime
            .instances
            .iter()
            .map(|entry| {
                usize::from(entry.decoder.is_some())
                    + entry.encoders.len()
                    + usize::from(entry.batcher.is_some())
            })
            .sum::<usize>()
            + runtime.arrow_decoders.len()
            + runtime.arrow_encoders.len())
    }
}

fn arrow_single_signal(records: &PdataArrowRecordSet) -> Result<SignalType, CodecError> {
    let signals = records.semantic_signals();
    signals
        .single_signal()
        .ok_or_else(|| CodecError::SingleSignalRequired {
            representation: records.representation().clone(),
            signals,
        })
}

fn prepare(
    codec: ResolvedCodec,
    config: &CodecConfiguration,
    fallback: DecodePolicy,
) -> Result<PreparedCodec, CodecError> {
    let policy = if let Some(decode) = &config.decode {
        if !codec.can_decode() {
            return Err(CodecError::configuration(
                "decode settings require a decoder",
            ));
        }
        DecodePolicy::new(match decode.validation {
            ConfigValidation::BestEffort => crate::DecodeValidation::BestEffort,
            ConfigValidation::Strict => crate::DecodeValidation::Strict,
        })
    } else {
        fallback
    };
    let factory = codec.prepare(config)?;
    let forwarding = factory.allows_encoded_forwarding();
    Ok(PreparedCodec {
        slot: 0,
        codec,
        policy,
        factory,
        forwarding,
    })
}

impl CodecRuntime {
    fn decoder(&mut self, prepared: &PreparedCodec) -> Result<&mut dyn PdataDecoder, CodecError> {
        let entry = &mut self.instances[prepared.slot];
        if entry.decoder.is_none() {
            entry.decoder = Some(
                prepared
                    .factory
                    .create_decoder(prepared.codec, prepared.policy)?,
            );
        }
        // SAFETY: The branch above either installs the decoder or returns its error.
        Ok(entry.decoder.as_deref_mut().expect("decoder initialized"))
    }

    fn encoder(
        &mut self,
        plan: EncodingPlan,
        prepared: &PreparedCodec,
    ) -> Result<&mut dyn PdataEncoder, CodecError> {
        let encoders = &mut self.instances[prepared.slot].encoders;
        let index = match encoders
            .iter()
            .position(|instance| instance.policy == plan.policy())
        {
            Some(index) => index,
            None => {
                let encoder = prepared
                    .factory
                    .create_encoder(prepared.codec, plan.policy())?;
                let index = encoders.len();
                encoders.push(EncoderInstance {
                    policy: plan.policy(),
                    encoder,
                });
                index
            }
        };
        Ok(encoders[index].encoder.as_mut())
    }

    fn batcher(&mut self, prepared: &PreparedCodec) -> Result<&mut dyn PdataBatcher, CodecError> {
        let entry = &mut self.instances[prepared.slot];
        if entry.batcher.is_none() {
            entry.batcher = Some(prepared.factory.create_batcher(prepared.codec)?);
        }
        // SAFETY: The branch above either installs the batcher or returns its error.
        Ok(entry.batcher.as_deref_mut().expect("batcher initialized"))
    }

    fn arrow_decoder(
        &mut self,
        codec: ResolvedArrowCodec,
    ) -> Result<&mut dyn PdataArrowDecoder, CodecError> {
        let index = match self
            .arrow_decoders
            .iter()
            .position(|instance| instance.codec == codec)
        {
            Some(index) => index,
            None => {
                let index = self.arrow_decoders.len();
                self.arrow_decoders.push(ArrowDecoderInstance {
                    codec,
                    decoder: codec.create_decoder()?,
                });
                index
            }
        };
        Ok(self.arrow_decoders[index].decoder.as_mut())
    }

    fn arrow_encoder(
        &mut self,
        codec: ResolvedArrowCodec,
    ) -> Result<&mut dyn PdataArrowEncoder, CodecError> {
        let index = match self
            .arrow_encoders
            .iter()
            .position(|instance| instance.codec == codec)
        {
            Some(index) => index,
            None => {
                let index = self.arrow_encoders.len();
                self.arrow_encoders.push(ArrowEncoderInstance {
                    codec,
                    encoder: codec.create_encoder()?,
                });
                index
            }
        };
        Ok(self.arrow_encoders[index].encoder.as_mut())
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;

    use prost::Message;

    use super::*;
    use crate::{
        ArrowCodecMetadata, ArrowCodecRegistration, CodecMetadata, CodecRegistration, EncodePolicy,
        PdataEncoding,
    };
    use otel_arrow_dfe_config::SignalType;
    use otel_arrow_dfe_pdata::{
        PdataRepresentationId, RepresentationVersion,
        testing::fixtures::{
            logs_with_full_resource_and_scope, metrics_sum_with_full_resource_and_scope,
        },
    };

    const LOGS_ONLY_ENCODING: PdataEncoding = PdataEncoding::new("logs-only-test-v1");
    static LOGS_ONLY_METADATA: CodecMetadata =
        CodecMetadata::new(LOGS_ONLY_ENCODING, &[SignalType::Logs]);
    static LOGS_ONLY_REGISTRATIONS: [CodecRegistration; 1] =
        [CodecRegistration::new(&LOGS_ONLY_METADATA)
            .with_decoder(|_| Box::new(FailingDecoder))
            .with_encoder(|_| Ok(Box::new(PanicEncoder)))
            .with_item_counter(|_, _| Some(0))];
    static NO_BYTE_REGISTRATIONS: [CodecRegistration; 0] = [];

    const TEST_ARROW_REPRESENTATION: PdataRepresentation = PdataRepresentation::new(
        PdataRepresentationId::new("test-arrow"),
        RepresentationVersion::new(1, 0),
    );
    static TEST_ARROW_METADATA: ArrowCodecMetadata =
        ArrowCodecMetadata::new(TEST_ARROW_REPRESENTATION, &[SignalType::Logs]);
    static TEST_ARROW_REGISTRATIONS: [ArrowCodecRegistration; 1] =
        [ArrowCodecRegistration::new(&TEST_ARROW_METADATA)
            .with_decoder(|| Box::new(EmptyArrowDecoder))
            .with_encoder(|| Box::new(EmptyArrowEncoder))];

    const UNSIGNALED_ARROW_REPRESENTATION: PdataRepresentation = PdataRepresentation::new(
        PdataRepresentationId::new("test-arrow-unsignaled"),
        RepresentationVersion::new(1, 0),
    );
    static UNSIGNALED_ARROW_METADATA: ArrowCodecMetadata =
        ArrowCodecMetadata::new(UNSIGNALED_ARROW_REPRESENTATION, &[]);
    static MIXED_SIGNAL_ARROW_REGISTRATIONS: [ArrowCodecRegistration; 2] = [
        ArrowCodecRegistration::new(&UNSIGNALED_ARROW_METADATA),
        ArrowCodecRegistration::new(&TEST_ARROW_METADATA)
            .with_decoder(|| Box::new(EmptyArrowDecoder)),
    ];

    const METADATA_ARROW_REPRESENTATION: PdataRepresentation = PdataRepresentation::new(
        PdataRepresentationId::new("test-arrow-metadata"),
        RepresentationVersion::new(1, 0),
    );
    static METADATA_ARROW_METADATA: ArrowCodecMetadata =
        ArrowCodecMetadata::new(METADATA_ARROW_REPRESENTATION, &[SignalType::Logs]);
    static METADATA_ARROW_REGISTRATIONS: [ArrowCodecRegistration; 1] =
        [ArrowCodecRegistration::new(&METADATA_ARROW_METADATA)
            .with_decoder(|| Box::new(EmptyArrowDecoder))
            .with_encoder(|| Box::new(MultiBatchMetadataEncoder))];
    const ROUND_TRIP_METADATA: &[u8] = b"opaque representation metadata";
    const ROUND_TRIP_BATCHES: u32 = 13;

    struct FailingDecoder;

    impl PdataDecoder for FailingDecoder {
        fn decode(
            &mut self,
            _signal: SignalType,
            _bytes: &Bytes,
        ) -> Result<OtapArrowRecords, CodecError> {
            Err(CodecError::ServiceBusy)
        }
    }

    struct PanicEncoder;

    impl PdataEncoder for PanicEncoder {
        fn encode(&mut self, _records: OtapArrowRecords) -> Result<Bytes, CodecError> {
            panic!("signal validation must run before this test encoder")
        }
    }

    struct EmptyArrowDecoder;

    impl PdataArrowDecoder for EmptyArrowDecoder {
        fn decode(
            &mut self,
            _records: &PdataArrowRecordSet,
        ) -> Result<OtapArrowRecords, CodecError> {
            Ok(OtapArrowRecords::Logs(Default::default()))
        }
    }

    struct EmptyArrowEncoder;

    impl PdataArrowEncoder for EmptyArrowEncoder {
        fn encode(&mut self, records: OtapArrowRecords) -> Result<PdataArrowRecordSet, CodecError> {
            PdataArrowRecordSet::new(
                TEST_ARROW_REPRESENTATION,
                records.signal_type(),
                records.num_items(),
                [],
            )
            .map_err(|error| {
                CodecError::arrow_operation(
                    &TEST_ARROW_REPRESENTATION,
                    CodecOperation::Encode,
                    error,
                )
            })
        }
    }

    struct MultiBatchMetadataEncoder;

    impl PdataArrowEncoder for MultiBatchMetadataEncoder {
        fn encode(&mut self, records: OtapArrowRecords) -> Result<PdataArrowRecordSet, CodecError> {
            use arrow::array::{RecordBatch, UInt32Array};
            use arrow::datatypes::{DataType, Field, Schema};
            use otel_arrow_dfe_pdata::{PdataArrowTable, PdataSchemaId, SchemaFingerprint};

            let schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::UInt32,
                false,
            )]));
            let batches = (0..ROUND_TRIP_BATCHES).map(|value| {
                RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(UInt32Array::from(vec![value]))],
                )
                .expect("valid batch")
            });
            PdataArrowTable::from_batches(
                1,
                PdataSchemaId::new("test.root"),
                SchemaFingerprint::new([1; 32]),
                batches,
            )
            .and_then(|table| {
                PdataArrowRecordSet::new(
                    METADATA_ARROW_REPRESENTATION,
                    records.signal_type(),
                    ROUND_TRIP_BATCHES as usize,
                    [table],
                )
            })
            .and_then(|records| records.with_metadata(Bytes::from_static(ROUND_TRIP_METADATA)))
            .map_err(|error| {
                CodecError::arrow_operation(
                    &METADATA_ARROW_REPRESENTATION,
                    CodecOperation::Encode,
                    error,
                )
            })
        }
    }

    fn service_for(registrations: &'static [CodecRegistration]) -> CodecService {
        let registry = CodecRegistry::validate(registrations).expect("valid test registry");
        CodecServiceBuilder::from_registry(Arc::new(registry))
            .build()
            .unwrap()
    }

    fn arrow_service() -> CodecService {
        let registry =
            CodecRegistry::validate_with_arrow(&NO_BYTE_REGISTRATIONS, &TEST_ARROW_REGISTRATIONS)
                .expect("valid Arrow test registry");
        CodecServiceBuilder::from_registry(Arc::new(registry))
            .build()
            .expect("valid Arrow test service")
    }

    fn arrow_records(representation: PdataRepresentation) -> PdataArrowRecordSet {
        PdataArrowRecordSet::new(representation, SignalType::Logs, 0, [])
            .expect("valid empty Arrow record set")
    }

    fn records(signal: SignalType) -> OtapArrowRecords {
        let bytes: Bytes = match signal {
            SignalType::Logs => logs_with_full_resource_and_scope().encode_to_vec().into(),
            SignalType::Metrics => metrics_sum_with_full_resource_and_scope()
                .encode_to_vec()
                .into(),
            SignalType::Traces => unreachable!("runtime service tests do not request traces"),
        };
        let service = CodecService::new().expect("valid built-in registry");
        let codec = service
            .registry()
            .resolve_decoder(&PdataEncoding::OTLP, signal)
            .expect("built-in OTLP decoder");
        let encoded = codec.admit(signal, bytes).expect("supported OTLP signal");
        service.decode(&encoded).expect("valid OTLP fixture")
    }

    fn otlp_plan(service: &CodecService) -> EncodingPlan {
        EncodingPlan::resolve(
            service.registry(),
            &PdataEncoding::OTLP,
            EncodePolicy::default(),
        )
        .expect("built-in OTLP encoder")
    }

    /// Scenario: A logs-only output plan receives native metrics records.
    /// Guarantees: Runtime signal validation rejects the payload before creating or invoking the encoder.
    #[test]
    fn encoding_plan_validates_the_actual_records_signal() {
        let service = service_for(&LOGS_ONLY_REGISTRATIONS);
        let plan = EncodingPlan::resolve(
            service.registry(),
            &LOGS_ONLY_ENCODING,
            EncodePolicy::default(),
        )
        .unwrap();
        let mut metrics = records(SignalType::Metrics);

        assert!(matches!(
            service.encode_bytes(&mut metrics, &plan),
            Err(CodecError::Unsupported {
                operation: CodecOperation::Encode,
                signal: SignalType::Metrics,
                ..
            })
        ));
        assert_eq!(service.test_instance_count().unwrap(), 0);
    }

    /// Scenario: A decoder returns an error without the resolved codec identity.
    /// Guarantees: The codec service adds the actual identity and operation exactly once.
    #[test]
    fn decoder_failures_receive_service_owned_context() {
        let service = service_for(&LOGS_ONLY_REGISTRATIONS);
        let codec = service
            .registry()
            .resolve_decoder(&LOGS_ONLY_ENCODING, SignalType::Logs)
            .unwrap();
        let encoded = codec.admit(SignalType::Logs, Bytes::new()).unwrap();

        assert!(matches!(
            service.decode(&encoded),
            Err(CodecError::Operation {
                encoding,
                operation: CodecOperation::Decode,
                ..
            }) if encoding == LOGS_ONLY_ENCODING
        ));
    }

    /// Scenario: A prepared-output callback attempts another operation on the same service.
    /// Guarantees: Nested codec access returns an error instead of deadlocking the pipeline runtime.
    #[test]
    fn prepared_output_callback_cannot_reenter_the_service() {
        let service = CodecService::new().unwrap();
        let plan = otlp_plan(&service);
        let mut outer = records(SignalType::Logs);
        let mut nested = records(SignalType::Logs);

        let nested_result = service
            .with_encoded_output(&mut outer, &plan, |_| {
                service.encode_bytes(&mut nested, &plan)
            })
            .unwrap();

        assert!(matches!(nested_result, Err(CodecError::ServiceBusy)));
    }

    /// Scenario: A prepared-output consumer panics while holding codec runtime state.
    /// Guarantees: Later operations report poisoned state instead of reusing potentially corrupted buffers.
    #[test]
    fn poisoned_codec_state_is_not_reused() {
        let service = CodecService::new().unwrap();
        let plan = otlp_plan(&service);
        let mut records = records(SignalType::Logs);

        let panic = catch_unwind(AssertUnwindSafe(|| {
            let _ = service.with_encoded_output(&mut records, &plan, |_| -> () {
                panic!("poison codec service for the test")
            });
        }));
        assert!(panic.is_err());

        assert!(matches!(
            service.encode_bytes(&mut records, &plan),
            Err(CodecError::ServicePoisoned)
        ));
    }

    /// Scenario: The built-in OTLP byte codec is inspected through generalized representation metadata.
    /// Guarantees: Its stable identity, version, and bidirectional capabilities are discoverable without changing the optimized byte payload.
    #[test]
    fn built_in_otlp_exposes_generalized_representation_metadata() {
        let service = CodecService::new().expect("valid built-in registry");
        let codec = service
            .registry()
            .resolve(&PdataEncoding::OTLP)
            .expect("built-in OTLP codec");

        assert_eq!(
            codec.metadata().representation(),
            Some(PdataRepresentation::OTLP_BYTES)
        );
        assert!(codec.capabilities().can_decode_to_otap());
        assert!(codec.capabilities().can_encode_from_otap());
    }

    /// Scenario: A payload names an Arrow representation that is not linked into the binary.
    /// Guarantees: Admission returns a typed unavailable-codec error without inspecting its tables.
    #[test]
    fn missing_arrow_codec_is_reported_clearly() {
        let service = service_for(&NO_BYTE_REGISTRATIONS);
        let missing = PdataRepresentation::new(
            PdataRepresentationId::new("missing-arrow"),
            RepresentationVersion::new(1, 0),
        );
        let input = arrow_records(missing.clone());

        assert!(matches!(
            service.admit_arrow(&input),
            Err(CodecError::Registry(RegistryError::ArrowNotFound {
                representation
            })) if representation == missing
        ));
        assert_eq!(service.test_instance_count().unwrap(), 0);
    }

    /// Scenario: A registered Arrow representation supports conversion in both directions.
    /// Guarantees: Capabilities are discoverable and pipeline-local codec instances are reused.
    #[test]
    fn arrow_codec_capabilities_and_state_are_reused() {
        let service = arrow_service();
        let codec = service
            .registry()
            .resolve_arrow(&TEST_ARROW_REPRESENTATION)
            .expect("registered Arrow codec");
        assert!(codec.capabilities().can_decode_to_otap());
        assert!(codec.capabilities().can_encode_from_otap());

        let input = arrow_records(TEST_ARROW_REPRESENTATION);
        assert_eq!(
            service
                .admit_arrow(&input)
                .expect("admit registered Arrow records"),
            codec
        );
        assert_eq!(service.test_instance_count().unwrap(), 0);
        let decoded = service.decode_arrow(&input).expect("decode Arrow records");
        assert_eq!(decoded.signal_type(), SignalType::Logs);
        assert_eq!(service.test_instance_count().unwrap(), 1);
        let _ = service.decode_arrow(&input).expect("reuse Arrow decoder");
        assert_eq!(service.test_instance_count().unwrap(), 1);

        let encoded = service
            .encode_arrow(decoded, &TEST_ARROW_REPRESENTATION)
            .expect("encode Arrow records");
        assert_eq!(encoded.representation(), &TEST_ARROW_REPRESENTATION);
        assert_eq!(service.test_instance_count().unwrap(), 2);
    }

    /// Scenario: An Arrow encoder emits a record set with a 13-batch table and opaque
    /// metadata; it is admitted, wrapped as a pipeline payload, taken, recovered, and
    /// decoded.
    /// Guarantees: The codec and payload APIs carry every batch in order and the exact
    /// metadata unchanged, sharing the original buffers instead of copying them.
    #[test]
    fn arrow_codec_and_payload_preserve_batches_and_metadata() {
        let registry = CodecRegistry::validate_with_arrow(
            &NO_BYTE_REGISTRATIONS,
            &METADATA_ARROW_REGISTRATIONS,
        )
        .expect("valid Arrow test registry");
        let service = CodecServiceBuilder::from_registry(Arc::new(registry))
            .build()
            .expect("valid Arrow test service");

        let encoded = service
            .encode_arrow(
                OtapArrowRecords::Logs(Default::default()),
                &METADATA_ARROW_REPRESENTATION,
            )
            .expect("encode Arrow records");
        let _ = service
            .admit_arrow(&encoded)
            .expect("admit Arrow records with metadata");
        let metadata_ptr = encoded.metadata().as_ptr();
        let first_column = encoded.table(1).expect("table").batches()[0]
            .column(0)
            .clone();

        let mut payload = crate::PdataPayload::from_pdata_arrow(encoded);
        let taken = payload.take_payload();
        let records = taken.into_pdata_arrow().expect("pluggable Arrow payload");

        assert_eq!(records.metadata().as_ref(), ROUND_TRIP_METADATA);
        assert_eq!(records.metadata().as_ptr(), metadata_ptr);
        let batches = records.table(1).expect("table").batches();
        assert_eq!(batches.len(), ROUND_TRIP_BATCHES as usize);
        assert!(Arc::ptr_eq(batches[0].column(0), &first_column));
        let values = batches
            .iter()
            .map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::UInt32Array>()
                    .expect("uint32 column")
                    .value(0)
            })
            .collect::<Vec<_>>();
        assert_eq!(values, (0..ROUND_TRIP_BATCHES).collect::<Vec<_>>());
        let decoded = service
            .decode_arrow(&records)
            .expect("decode Arrow records with metadata");
        assert_eq!(decoded.signal_type(), SignalType::Logs);
    }

    /// Scenario: One representation is registered without semantic signals and
    /// another for logs; record sets with an empty signal set and with logs are
    /// admitted against both, and the empty-set record set is decoded.
    /// Guarantees: Registration without signals is valid. Admission accepts an
    /// empty set only for the representation registered without signals and
    /// logs only for the logs registration, and rejects the other pairs with a
    /// typed pass-through error. Decoding empty-set content to native OTAP fails
    /// with a typed error instead of assuming a signal.
    #[test]
    fn arrow_admission_matches_registered_semantic_signals() {
        let registry = CodecRegistry::validate_with_arrow(
            &NO_BYTE_REGISTRATIONS,
            &MIXED_SIGNAL_ARROW_REGISTRATIONS,
        )
        .expect("registration without semantic signals is valid");
        let service = CodecServiceBuilder::from_registry(Arc::new(registry))
            .build()
            .expect("valid Arrow test service");
        let records = |representation, signals: SignalSet| {
            PdataArrowRecordSet::new(representation, signals, 0, []).expect("valid record set")
        };
        let unsignaled = records(UNSIGNALED_ARROW_REPRESENTATION, SignalSet::empty());
        let logs = records(TEST_ARROW_REPRESENTATION, SignalType::Logs.into());

        let admitted = service
            .admit_arrow(&unsignaled)
            .expect("admit content without semantic signals");
        assert_eq!(admitted.representation(), &UNSIGNALED_ARROW_REPRESENTATION);
        let _ = service.admit_arrow(&logs).expect("admit logs content");

        for (representation, signals) in [
            (TEST_ARROW_REPRESENTATION, SignalSet::empty()),
            (UNSIGNALED_ARROW_REPRESENTATION, SignalType::Logs.into()),
        ] {
            let input = records(representation.clone(), signals);
            assert!(matches!(
                service.admit_arrow(&input),
                Err(CodecError::UnsupportedArrow {
                    representation: rejected,
                    operation: CodecOperation::PassThrough,
                    signals: rejected_signals,
                }) if rejected == representation && rejected_signals == signals
            ));
        }

        let empty_logs = records(TEST_ARROW_REPRESENTATION, SignalSet::empty());
        assert!(matches!(
            service.decode_arrow(&empty_logs),
            Err(CodecError::SingleSignalRequired { signals, .. }) if signals.is_empty()
        ));
        assert_eq!(service.test_instance_count().unwrap(), 0);
    }
}
