// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Metric attribution for pdata without a semantic signal.
//!
//! Flow, node, and channel metrics attribute each pdata message to the closed
//! `signal` measurement attribute. Content with an empty semantic signal set
//! has no signal, so it is counted on separate metric-set entities instead:
//! one per bucket of a bounded registry of pdata representations that is built
//! once when the pipeline is built. Each of these entities composes the scope
//! attributes of the signal-attributed entity it mirrors with a
//! `pdata.representation` scope attribute. Its value is a representation ID
//! registered with the codec registry, or `other` for anything else. The
//! metric sets on these entities keep the metric names and units of their
//! signal-attributed counterparts and have no `signal` attribute.
//!
//! The registry and the attribution rules are kept in this module so the
//! mechanism can be replaced without changing the metric call sites.

use std::borrow::Cow;
use std::sync::{Arc, Mutex, PoisonError};

use otel_arrow_dfe_config::SignalType;
use otel_arrow_dfe_pdata::PdataRepresentationId;
use otel_arrow_dfe_pdata_codec::CodecRegistry;
use otel_arrow_dfe_telemetry::attributes::{AttributeSetHandler, AttributeValue};
use otel_arrow_dfe_telemetry::common_attributes::{Outcome, OutcomeAttributes};
use otel_arrow_dfe_telemetry::descriptor::{
    AttributeField, AttributeValueType, AttributesDescriptor,
};
use otel_arrow_dfe_telemetry::error::Error as TelemetryError;
use otel_arrow_dfe_telemetry::instrument::{Counter, HistogramDetailed, HistogramNormal, Mmsc};
use otel_arrow_dfe_telemetry::metrics::{MeasurementMetricSet, MetricSet, MetricSetSnapshot};
use otel_arrow_dfe_telemetry::registry::EntityKey;
use otel_arrow_dfe_telemetry::registry::TelemetryRegistryHandle;
use otel_arrow_dfe_telemetry::reporter::MetricsReporter;
use otel_arrow_dfe_telemetry_macros::metric_set;

use crate::Interests;
use crate::channel_metrics::{ChannelSendErrorType, ChannelSendFailureAttributes};
use crate::context::PipelineContext;
use crate::entity_context::NodeTelemetryHandle;

/// Scope attribute key that names the representation of an attributed entity.
pub const REPRESENTATION_ATTRIBUTE_KEY: &str = "pdata.representation";

/// Bucket label for representations that are not registered with the codec registry.
pub const OTHER_REPRESENTATION: &str = "other";

/// What node, channel, and flow metrics attribute a pdata message to.
// Both variants fit in two words; boxing the reference would cost more.
#[allow(variant_size_differences)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricSubject<'a> {
    /// The content carries exactly one semantic signal.
    Signal(SignalType),
    /// The content carries no semantic signal; its representation identifies it.
    Representation(&'a PdataRepresentationId),
}

/// Dense index of a bucket in a [`RepresentationMetricRegistry`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RepresentationIndex(u16);

impl RepresentationIndex {
    /// Position of the bucket, usable as an index into per-bucket metric sets.
    #[must_use]
    pub const fn get(self) -> usize {
        self.0 as usize
    }
}

/// Attribution of one metric observation: a signal, or a representation bucket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricAttribution {
    /// Counted on the signal-attributed metric sets.
    Signal(SignalType),
    /// Counted on the representation-attributed metric sets of this bucket.
    Representation(RepresentationIndex),
}

/// Bounded, immutable registry of the representation buckets of one pipeline.
///
/// Each Arrow representation ID registered with the codec registry gets one
/// bucket, regardless of version, and the last bucket is `other`. Lookups of
/// any other representation resolve to `other`, so metric labels never grow
/// after the pipeline is built.
#[derive(Clone, Debug)]
pub struct RepresentationMetricRegistry {
    labels: Arc<[PdataRepresentationId]>,
}

impl Default for RepresentationMetricRegistry {
    fn default() -> Self {
        Self::new([])
    }
}

impl RepresentationMetricRegistry {
    /// Builds a registry with one bucket per distinct representation ID plus `other`.
    #[must_use]
    pub fn new<'a>(representations: impl IntoIterator<Item = &'a PdataRepresentationId>) -> Self {
        let mut labels: Vec<PdataRepresentationId> = Vec::new();
        for representation in representations {
            // A registered ID spelled like the fallback bucket shares that bucket.
            if representation.as_str() != OTHER_REPRESENTATION
                && !labels.contains(representation)
                && labels.len() < usize::from(u16::MAX)
            {
                labels.push(representation.clone());
            }
        }
        labels.push(PdataRepresentationId::new(OTHER_REPRESENTATION));
        Self {
            labels: labels.into(),
        }
    }

    /// Builds the registry from every Arrow representation in `registry`.
    #[must_use]
    pub fn from_codec_registry(registry: &CodecRegistry) -> Self {
        Self::new(
            registry
                .arrow_codecs()
                .map(|codec| codec.representation().id()),
        )
    }

    /// Number of buckets, including `other`.
    #[must_use]
    pub fn bucket_count(&self) -> usize {
        self.labels.len()
    }

    /// Scope attribute value of a bucket.
    #[must_use]
    pub fn label(&self, index: RepresentationIndex) -> Option<&str> {
        self.labels
            .get(index.get())
            .map(PdataRepresentationId::as_str)
    }

    /// Bucket of a representation ID, or `other` when it is not registered.
    #[must_use]
    pub fn index_of(&self, representation: &PdataRepresentationId) -> RepresentationIndex {
        let other = self.labels.len().saturating_sub(1);
        let position = self.labels[..other]
            .iter()
            .position(|label| label == representation)
            .unwrap_or(other);
        RepresentationIndex(u16::try_from(position).unwrap_or(u16::MAX))
    }

    /// Resolves a metric subject to its attribution.
    #[must_use]
    pub fn attribute(&self, subject: MetricSubject<'_>) -> MetricAttribution {
        match subject {
            MetricSubject::Signal(signal) => MetricAttribution::Signal(signal),
            MetricSubject::Representation(representation) => {
                MetricAttribution::Representation(self.index_of(representation))
            }
        }
    }
}

/// Extracts the metric subject of a channel message.
pub(crate) type MetricSubjectFn<T> = fn(&T) -> Option<MetricSubject<'_>>;

/// Resolves the attribution of channel messages with the pipeline's registry.
pub(crate) struct MetricAttributor<T> {
    subject: MetricSubjectFn<T>,
    registry: RepresentationMetricRegistry,
}

impl<T> Clone for MetricAttributor<T> {
    fn clone(&self) -> Self {
        Self {
            subject: self.subject,
            registry: self.registry.clone(),
        }
    }
}

impl<T> MetricAttributor<T> {
    pub(crate) const fn new(
        subject: MetricSubjectFn<T>,
        registry: RepresentationMetricRegistry,
    ) -> Self {
        Self { subject, registry }
    }

    pub(crate) fn attribute(&self, message: &T) -> Option<MetricAttribution> {
        (self.subject)(message).map(|subject| self.registry.attribute(subject))
    }
}

/// Scope attributes of a base entity followed by `pdata.representation`.
struct RepresentationScopeAttributeSet {
    descriptor: &'static AttributesDescriptor,
    values: Vec<AttributeValue>,
}

impl AttributeSetHandler for RepresentationScopeAttributeSet {
    fn descriptor(&self) -> &'static AttributesDescriptor {
        self.descriptor
    }

    fn attribute_values(&self) -> Cow<'_, [AttributeValue]> {
        Cow::Borrowed(&self.values)
    }
}

/// Returns the descriptor of `base` extended with `pdata.representation`.
fn representation_descriptor(base: &'static AttributesDescriptor) -> &'static AttributesDescriptor {
    // Descriptors must be 'static. One is leaked per distinct base descriptor,
    // and base descriptors come from a fixed set of attribute-set types, so the
    // cache is bounded. It is used only while pipelines are built, possibly on
    // several pipeline threads at once, hence the process-wide mutex.
    static CACHE: Mutex<Vec<(&'static AttributesDescriptor, &'static AttributesDescriptor)>> =
        Mutex::new(Vec::new());
    let mut cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some((_, descriptor)) = cache.iter().find(|(key, _)| std::ptr::eq(*key, base)) {
        return descriptor;
    }
    let mut fields = base.fields.to_vec();
    fields.push(AttributeField {
        key: REPRESENTATION_ATTRIBUTE_KEY,
        brief: "Registered pdata representation ID of content without a semantic signal, or `other`",
        r#type: AttributeValueType::String,
    });
    let descriptor: &'static AttributesDescriptor = Box::leak(Box::new(AttributesDescriptor {
        name: Box::leak(format!("{}.representation", base.name).into_boxed_str()),
        fields: Box::leak(fields.into_boxed_slice()),
    }));
    cache.push((base, descriptor));
    descriptor
}

/// Registers one entity per registry bucket, indexed by [`RepresentationIndex`].
///
/// Each entity composes the scope attributes of `base` with
/// `pdata.representation`. Registrations are tracked on `telemetry`, when
/// given, so node teardown releases them. Returns no entities when `base` is
/// not registered.
pub(crate) fn register_representation_entities(
    context: &PipelineContext,
    base: EntityKey,
    telemetry: Option<&NodeTelemetryHandle>,
) -> Box<[EntityKey]> {
    let telemetry_registry = context.metrics_registry();
    let Some((descriptor, values)) = telemetry_registry.visit_entity(base, |attrs| {
        (attrs.descriptor(), attrs.attribute_values().into_owned())
    }) else {
        return Box::default();
    };
    let descriptor = representation_descriptor(descriptor);
    context
        .representation_metrics()
        .labels
        .iter()
        .map(|label| {
            let mut entity_values = values.clone();
            entity_values.push(AttributeValue::String(label.as_str().to_owned()));
            let key = telemetry_registry.register_entity(RepresentationScopeAttributeSet {
                descriptor,
                values: entity_values,
            });
            if let Some(telemetry) = telemetry {
                telemetry.track_entity(key);
            }
            key
        })
        .collect()
}

fn register_measurement_set<M>(
    context: &PipelineContext,
    telemetry: Option<&NodeTelemetryHandle>,
    entity: EntityKey,
) -> MeasurementMetricSet<M>
where
    M: otel_arrow_dfe_telemetry::metrics::MeasurementMetricSetHandler
        + std::fmt::Debug
        + Send
        + Sync,
{
    let metrics = context
        .metrics_registry()
        .register_metric_set_with_measurement_attributes_for_entity::<M>(entity);
    if let Some(telemetry) = telemetry {
        telemetry.track_metric_set(metrics.metric_set_key());
    }
    metrics
}

fn register_set<M>(
    context: &PipelineContext,
    telemetry: Option<&NodeTelemetryHandle>,
    entity: EntityKey,
) -> MetricSet<M>
where
    M: otel_arrow_dfe_telemetry::metrics::MetricSetHandler
        + Default
        + std::fmt::Debug
        + Send
        + Sync,
{
    let metrics = context
        .metrics_registry()
        .register_metric_set_for_entity::<M>(entity);
    if let Some(telemetry) = telemetry {
        telemetry.track_metric_set(metrics.metric_set_key());
    }
    metrics
}

// ---------------------------------------------------------------------------
// Channel metrics
// ---------------------------------------------------------------------------

/// PData channel send attempts for content without a semantic signal, grouped by outcome.
#[metric_set(name = "channel.sender", measurement_attributes = OutcomeAttributes)]
#[derive(Debug, Default, Clone)]
pub(crate) struct RepresentationChannelSenderMetrics {
    /// Messages whose immediate channel send attempt terminated.
    #[metric(unit = "{message}")]
    pub(crate) messages: Counter<u64>,
}

/// PData channel send failures for content without a semantic signal, grouped by error category.
#[metric_set(
    name = "channel.sender",
    measurement_attributes = ChannelSendFailureAttributes
)]
#[derive(Debug, Default, Clone)]
pub(crate) struct RepresentationChannelSenderFailureMetrics {
    /// Failed or refused immediate send attempts.
    #[metric(unit = "{message}")]
    pub(crate) failures: Counter<u64>,
}

/// Dequeued PData messages for content without a semantic signal.
#[metric_set(name = "channel.receiver")]
#[derive(Debug, Default, Clone)]
pub(crate) struct RepresentationChannelReceiverMetrics {
    /// Messages successfully dequeued from the channel.
    #[metric(unit = "{message}")]
    pub(crate) messages: Counter<u64>,
}

/// Representation-attributed send metrics of one channel sender bucket.
pub(crate) struct RepresentationChannelSenderMetricSets {
    pub(crate) messages: MeasurementMetricSet<RepresentationChannelSenderMetrics>,
    pub(crate) failures: MeasurementMetricSet<RepresentationChannelSenderFailureMetrics>,
}

impl RepresentationChannelSenderMetricSets {
    /// Registers one set per bucket on the representation entities of `base`.
    pub(crate) fn register(
        context: &PipelineContext,
        telemetry: Option<&NodeTelemetryHandle>,
        base: EntityKey,
    ) -> Box<[Self]> {
        register_representation_entities(context, base, telemetry)
            .iter()
            .map(|&entity| Self {
                messages: register_measurement_set(context, telemetry, entity),
                failures: register_measurement_set(context, telemetry, entity),
            })
            .collect()
    }

    pub(crate) fn record(&mut self, outcome: Outcome, error_type: Option<ChannelSendErrorType>) {
        self.messages
            .with(OutcomeAttributes { outcome })
            .messages
            .inc();
        if let Some(error_type) = error_type {
            self.failures
                .with(ChannelSendFailureAttributes { error_type })
                .failures
                .inc();
        }
    }

    pub(crate) fn report(&mut self, reporter: &mut MetricsReporter) -> Result<(), TelemetryError> {
        reporter.report_measurement(&mut self.messages)?;
        reporter.report_measurement(&mut self.failures)
    }

    pub(crate) fn terminal_snapshots(&mut self) -> Vec<MetricSetSnapshot> {
        let mut snapshots = self.messages.terminal_snapshots();
        snapshots.extend(self.failures.terminal_snapshots());
        snapshots
    }
}

/// Registers one receiver set per bucket on the representation entities of `base`.
pub(crate) fn register_channel_receiver_metrics(
    context: &PipelineContext,
    telemetry: Option<&NodeTelemetryHandle>,
    base: EntityKey,
) -> Box<[MetricSet<RepresentationChannelReceiverMetrics>]> {
    register_representation_entities(context, base, telemetry)
        .iter()
        .map(|&entity| register_set(context, telemetry, entity))
        .collect()
}

// ---------------------------------------------------------------------------
// Node metrics
// ---------------------------------------------------------------------------

/// Node input messages, items, and size for content without a semantic signal.
#[metric_set(name = "node.input", measurement_attributes = OutcomeAttributes)]
#[derive(Debug, Default, Clone)]
pub(crate) struct RepresentationNodeInputMetrics {
    /// Input messages, grouped by `outcome`.
    #[metric(unit = "{message}")]
    pub(crate) messages: Counter<u64>,
    /// Input items, as counted by the representation, grouped by `outcome`.
    #[metric(unit = "{item}")]
    pub(crate) items: Counter<u64>,
    /// Input logical payload size, grouped by `outcome`.
    #[metric(unit = "By")]
    pub(crate) size: Counter<u64>,
}

/// Node output messages, items, and size for content without a semantic signal.
#[metric_set(name = "node.output", measurement_attributes = OutcomeAttributes)]
#[derive(Debug, Default, Clone)]
pub(crate) struct RepresentationNodeOutputMetrics {
    /// Output messages, grouped by `outcome`.
    #[metric(unit = "{message}")]
    pub(crate) messages: Counter<u64>,
    /// Output items, as counted by the representation, grouped by `outcome`.
    #[metric(unit = "{item}")]
    pub(crate) items: Counter<u64>,
    /// Output logical payload size, grouped by `outcome`.
    #[metric(unit = "By")]
    pub(crate) size: Counter<u64>,
}

/// Ack/nack completion duration for content without a semantic signal.
#[metric_set(name = "node.completion", measurement_attributes = OutcomeAttributes)]
#[derive(Debug, Default, Clone)]
pub(crate) struct RepresentationNodeCompletionMetrics {
    /// Duration from the tracked node boundary until the corresponding
    /// terminal ack or nack is routed, in seconds.
    #[metric(unit = "s")]
    pub(crate) duration: HistogramNormal,
}

/// Which node metric families a node registers, mirroring its signal-attributed handles.
pub(crate) struct NodeRepresentationPlan<'a> {
    /// Input channel entity of the node, if it has an input.
    pub(crate) input: Option<EntityKey>,
    /// Output channel entities of the node, sorted by port name.
    pub(crate) outputs: &'a [EntityKey],
    /// Whether the node records input messages, items, or size.
    pub(crate) input_counts: bool,
    /// Whether the node records completion duration at its input.
    pub(crate) input_completion: bool,
    /// Whether the node records output messages, items, or size.
    pub(crate) output_counts: bool,
    /// Whether the node records completion duration at its outputs.
    pub(crate) output_completion: bool,
}

/// Representation-attributed node metrics of one bucket.
pub(crate) struct RepresentationNodeMetrics {
    pub(crate) input: Option<MeasurementMetricSet<RepresentationNodeInputMetrics>>,
    pub(crate) input_completion: Option<MeasurementMetricSet<RepresentationNodeCompletionMetrics>>,
    pub(crate) outputs: Vec<MeasurementMetricSet<RepresentationNodeOutputMetrics>>,
    pub(crate) output_completion: Vec<MeasurementMetricSet<RepresentationNodeCompletionMetrics>>,
}

impl RepresentationNodeMetrics {
    /// Registers one set of node metrics per bucket.
    pub(crate) fn register(
        context: &PipelineContext,
        telemetry: Option<&NodeTelemetryHandle>,
        plan: &NodeRepresentationPlan<'_>,
    ) -> Box<[Self]> {
        let input = plan
            .input
            .filter(|_| plan.input_counts || plan.input_completion);
        let outputs = if plan.output_counts || plan.output_completion {
            plan.outputs
        } else {
            &[]
        };
        if input.is_none() && outputs.is_empty() {
            return Box::default();
        }
        let entities = |base: EntityKey| register_representation_entities(context, base, telemetry);
        let input_entities = input.map(entities);
        let output_entities: Vec<_> = outputs.iter().copied().map(entities).collect();
        let on_input = |enabled: bool, bucket: usize| {
            input_entities
                .as_deref()
                .filter(|_| enabled)
                .and_then(|entities| entities.get(bucket).copied())
        };
        let on_outputs = |enabled: bool, bucket: usize| -> Vec<EntityKey> {
            output_entities
                .iter()
                .filter(|_| enabled)
                .filter_map(|entities| entities.get(bucket).copied())
                .collect()
        };
        // Like the signal-attributed node sets, these are released by
        // `unregister` when the node's metric handles drop, not by telemetry
        // cleanup, so late completions can still be recorded and reported.
        (0..context.representation_metrics().bucket_count())
            .map(|bucket| Self {
                input: on_input(plan.input_counts, bucket)
                    .map(|entity| register_measurement_set(context, None, entity)),
                input_completion: on_input(plan.input_completion, bucket)
                    .map(|entity| register_measurement_set(context, None, entity)),
                outputs: on_outputs(plan.output_counts, bucket)
                    .into_iter()
                    .map(|entity| register_measurement_set(context, None, entity))
                    .collect(),
                output_completion: on_outputs(plan.output_completion, bucket)
                    .into_iter()
                    .map(|entity| register_measurement_set(context, None, entity))
                    .collect(),
            })
            .collect()
    }

    /// Unregisters every metric set of this bucket.
    pub(crate) fn unregister(&self, registry: &TelemetryRegistryHandle) {
        let keys = self
            .input
            .iter()
            .map(MeasurementMetricSet::metric_set_key)
            .chain(
                self.input_completion
                    .iter()
                    .map(MeasurementMetricSet::metric_set_key),
            )
            .chain(
                self.outputs
                    .iter()
                    .map(MeasurementMetricSet::metric_set_key),
            )
            .chain(
                self.output_completion
                    .iter()
                    .map(MeasurementMetricSet::metric_set_key),
            );
        for key in keys {
            let _ = registry.unregister_metric_set(key);
        }
    }

    /// Records one unwound frame, mirroring the signal-attributed node metrics.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_frame(
        &mut self,
        interests: Interests,
        port: usize,
        input_items: u32,
        output_items: u32,
        input_size: u64,
        output_size: u64,
        outcome: Outcome,
        completion_seconds: Option<f64>,
    ) {
        let attributes = OutcomeAttributes { outcome };
        let input_message = interests.contains(Interests::NODE_INPUT_METRICS);
        if let Some(input) = &mut self.input
            && (input_message || input_items > 0 || input_size > 0)
        {
            let input = input.with(attributes);
            if input_message {
                input.messages.inc();
            }
            input.items.add(u64::from(input_items));
            input.size.add(input_size);
        }
        let output_message = interests.contains(Interests::NODE_OUTPUT_METRICS);
        if let Some(output) = self.outputs.get_mut(port)
            && (output_message || output_items > 0 || output_size > 0)
        {
            let output = output.with(attributes);
            if output_message {
                output.messages.inc();
            }
            output.items.add(u64::from(output_items));
            output.size.add(output_size);
        }
        if let Some(duration) = completion_seconds {
            if let Some(input_completion) = &mut self.input_completion {
                input_completion.with(attributes).duration.record(duration);
            } else if let Some(output_completion) = self.output_completion.get_mut(port) {
                output_completion.with(attributes).duration.record(duration);
            }
        }
    }

    pub(crate) fn report(&mut self, reporter: &mut MetricsReporter) -> Result<(), TelemetryError> {
        if let Some(input) = &mut self.input {
            reporter.report_measurement(input)?;
        }
        if let Some(input_completion) = &mut self.input_completion {
            reporter.report_measurement(input_completion)?;
        }
        for output in &mut self.outputs {
            reporter.report_measurement(output)?;
        }
        for output_completion in &mut self.output_completion {
            reporter.report_measurement(output_completion)?;
        }
        Ok(())
    }

    pub(crate) fn terminal_snapshots(&mut self) -> Vec<MetricSetSnapshot> {
        let mut snapshots = Vec::new();
        if let Some(input) = &mut self.input {
            snapshots.extend(input.terminal_snapshots());
        }
        if let Some(input_completion) = &mut self.input_completion {
            snapshots.extend(input_completion.terminal_snapshots());
        }
        for output in &mut self.outputs {
            snapshots.extend(output.terminal_snapshots());
        }
        for output_completion in &mut self.output_completion {
            snapshots.extend(output_completion.terminal_snapshots());
        }
        snapshots
    }
}

// ---------------------------------------------------------------------------
// Flow metrics
// ---------------------------------------------------------------------------

/// Messages, items, and size entering a flow, for content without a semantic signal.
#[metric_set(name = "flow.input")]
#[derive(Debug, Default, Clone)]
pub(crate) struct RepresentationFlowInputMetrics {
    /// Number of PData messages entering the flow range.
    #[metric(unit = "{message}")]
    pub(crate) messages: Counter<u64>,
    /// Number of items, as counted by the representation, entering the flow range.
    #[metric(unit = "{item}")]
    pub(crate) items: Counter<u64>,
    /// Logical payload bytes entering the flow range.
    #[metric(unit = "By")]
    pub(crate) size: Counter<u64>,
}

/// Messages, items, and size leaving a flow, for content without a semantic signal.
#[metric_set(name = "flow.output")]
#[derive(Debug, Default, Clone)]
pub(crate) struct RepresentationFlowOutputMetrics {
    /// Number of PData messages leaving the flow range.
    #[metric(unit = "{message}")]
    pub(crate) messages: Counter<u64>,
    /// Number of items, as counted by the representation, leaving the flow range.
    #[metric(unit = "{item}")]
    pub(crate) items: Counter<u64>,
    /// Logical payload bytes leaving the flow range.
    #[metric(unit = "By")]
    pub(crate) size: Counter<u64>,
}

/// Basic-tier flow duration for content without a semantic signal.
#[metric_set(name = "flow.compute")]
#[derive(Debug, Default, Clone)]
pub(crate) struct RepresentationFlowDurationBasicMetrics {
    /// Sum of per-node compute durations, in seconds, for messages traversing the flow range.
    #[metric(unit = "s")]
    pub(crate) duration: Mmsc,
}

/// Normal-tier flow duration for content without a semantic signal.
#[metric_set(name = "flow.compute")]
#[derive(Debug, Default, Clone)]
pub(crate) struct RepresentationFlowDurationNormalMetrics {
    /// Sum of per-node compute durations, in seconds, for messages traversing the flow range.
    #[metric(unit = "s")]
    pub(crate) duration: HistogramNormal,
}

/// Detailed-tier flow duration for content without a semantic signal.
#[metric_set(name = "flow.compute")]
#[derive(Debug, Default, Clone)]
pub(crate) struct RepresentationFlowDurationDetailedMetrics {
    /// Sum of per-node compute durations, in seconds, for messages traversing the flow range.
    #[metric(unit = "s")]
    pub(crate) duration: HistogramDetailed,
}

/// Flow duration metric set of one bucket, at the flow's configured tier.
#[derive(Clone)]
pub(crate) enum RepresentationFlowDurationSet {
    Basic(MetricSet<RepresentationFlowDurationBasicMetrics>),
    Normal(MetricSet<RepresentationFlowDurationNormalMetrics>),
    Detailed(MetricSet<RepresentationFlowDurationDetailedMetrics>),
}

impl RepresentationFlowDurationSet {
    fn record(&mut self, seconds: f64) {
        match self {
            Self::Basic(metrics) => metrics.duration.record(seconds),
            Self::Normal(metrics) => metrics.duration.record(seconds),
            Self::Detailed(metrics) => metrics.duration.record(seconds),
        }
    }

    fn report(&mut self, reporter: &mut MetricsReporter) -> Result<(), TelemetryError> {
        match self {
            Self::Basic(metrics) => reporter.report(metrics),
            Self::Normal(metrics) => reporter.report(metrics),
            Self::Detailed(metrics) => reporter.report(metrics),
        }
    }

    fn terminal_snapshots(&mut self) -> Vec<MetricSetSnapshot> {
        match self {
            Self::Basic(metrics) => metrics.terminal_snapshots(),
            Self::Normal(metrics) => metrics.terminal_snapshots(),
            Self::Detailed(metrics) => metrics.terminal_snapshots(),
        }
    }
}

/// Representation-attributed metric sets of one flow, registered at pipeline build.
#[derive(Default)]
pub(crate) struct RepresentationFlowSets {
    /// Input sets per bucket, taken by the flow's start node.
    pub(crate) input: Option<Box<[MetricSet<RepresentationFlowInputMetrics>]>>,
    /// Output sets per bucket, taken by the flow's end node.
    pub(crate) output: Option<Box<[MetricSet<RepresentationFlowOutputMetrics>]>>,
    /// Duration sets per bucket, taken by the flow's end node.
    pub(crate) duration: Option<Box<[RepresentationFlowDurationSet]>>,
}

impl RepresentationFlowSets {
    /// Registers the sets a flow needs on the representation entities of its entity.
    pub(crate) fn register(
        context: &PipelineContext,
        flow_entity: EntityKey,
        input: bool,
        output: bool,
        duration: Option<otel_arrow_dfe_config::policy::DistributionTier>,
    ) -> Self {
        use otel_arrow_dfe_config::policy::DistributionTier;

        if !input && !output && duration.is_none() {
            return Self::default();
        }
        let entities = register_representation_entities(context, flow_entity, None);
        Self {
            input: input.then(|| {
                entities
                    .iter()
                    .map(|&entity| register_set(context, None, entity))
                    .collect()
            }),
            output: output.then(|| {
                entities
                    .iter()
                    .map(|&entity| register_set(context, None, entity))
                    .collect()
            }),
            duration: duration.map(|tier| {
                entities
                    .iter()
                    .map(|&entity| match tier {
                        DistributionTier::Basic => RepresentationFlowDurationSet::Basic(
                            register_set(context, None, entity),
                        ),
                        DistributionTier::Normal => RepresentationFlowDurationSet::Normal(
                            register_set(context, None, entity),
                        ),
                        DistributionTier::Detailed => RepresentationFlowDurationSet::Detailed(
                            register_set(context, None, entity),
                        ),
                    })
                    .collect()
            }),
        }
    }
}

/// One flow measurement for content without a semantic signal.
#[derive(Clone, Copy, Debug)]
pub(crate) enum FlowMeasurement {
    InputMessage,
    InputItems(u64),
    InputSize(u64),
    OutputMessage,
    OutputItems(u64),
    OutputSize(u64),
    DurationSeconds(f64),
}

/// Representation-attributed flow metrics held by one flow start or end node.
#[derive(Clone)]
pub(crate) struct RepresentationFlowMetrics {
    registry: RepresentationMetricRegistry,
    input: Box<[MetricSet<RepresentationFlowInputMetrics>]>,
    output: Box<[MetricSet<RepresentationFlowOutputMetrics>]>,
    duration: Box<[RepresentationFlowDurationSet]>,
}

impl RepresentationFlowMetrics {
    /// Combines the input sets of the flow this node starts with the output and
    /// duration sets of the flow it ends. Returns `None` when there are none.
    pub(crate) fn for_node(
        registry: RepresentationMetricRegistry,
        input: Option<Box<[MetricSet<RepresentationFlowInputMetrics>]>>,
        output: Option<Box<[MetricSet<RepresentationFlowOutputMetrics>]>>,
        duration: Option<Box<[RepresentationFlowDurationSet]>>,
    ) -> Option<Self> {
        if input.is_none() && output.is_none() && duration.is_none() {
            return None;
        }
        Some(Self {
            registry,
            input: input.unwrap_or_default(),
            output: output.unwrap_or_default(),
            duration: duration.unwrap_or_default(),
        })
    }

    /// Records a measurement for the bucket of `representation`.
    pub(crate) fn record(
        &mut self,
        representation: &PdataRepresentationId,
        measurement: FlowMeasurement,
    ) {
        let bucket = self.registry.index_of(representation).get();
        match measurement {
            FlowMeasurement::InputMessage => {
                if let Some(metrics) = self.input.get_mut(bucket) {
                    metrics.messages.inc();
                }
            }
            FlowMeasurement::InputItems(items) => {
                if let Some(metrics) = self.input.get_mut(bucket) {
                    metrics.items.add(items);
                }
            }
            FlowMeasurement::InputSize(size) => {
                if let Some(metrics) = self.input.get_mut(bucket) {
                    metrics.size.add(size);
                }
            }
            FlowMeasurement::OutputMessage => {
                if let Some(metrics) = self.output.get_mut(bucket) {
                    metrics.messages.inc();
                }
            }
            FlowMeasurement::OutputItems(items) => {
                if let Some(metrics) = self.output.get_mut(bucket) {
                    metrics.items.add(items);
                }
            }
            FlowMeasurement::OutputSize(size) => {
                if let Some(metrics) = self.output.get_mut(bucket) {
                    metrics.size.add(size);
                }
            }
            FlowMeasurement::DurationSeconds(seconds) => {
                if let Some(metrics) = self.duration.get_mut(bucket) {
                    metrics.record(seconds);
                }
            }
        }
    }

    pub(crate) fn report(&mut self, reporter: &mut MetricsReporter) -> Result<(), TelemetryError> {
        for metrics in &mut self.input {
            reporter.report(metrics)?;
        }
        for metrics in &mut self.output {
            reporter.report(metrics)?;
        }
        for metrics in &mut self.duration {
            metrics.report(reporter)?;
        }
        Ok(())
    }

    pub(crate) fn terminal_snapshots(&mut self) -> Vec<MetricSetSnapshot> {
        let mut snapshots = Vec::new();
        for metrics in &mut self.input {
            snapshots.extend(metrics.terminal_snapshots());
        }
        for metrics in &mut self.output {
            snapshots.extend(metrics.terminal_snapshots());
        }
        for metrics in &mut self.duration {
            snapshots.extend(metrics.terminal_snapshots());
        }
        snapshots
    }
}

/// Representation registered by [`test_pipeline_ctx_with_representation`].
#[cfg(test)]
pub(crate) const TEST_REGISTERED_REPRESENTATION: &str = "test.registered";

/// Test pipeline context whose codec registry registers one Arrow
/// representation, [`TEST_REGISTERED_REPRESENTATION`].
#[cfg(test)]
pub(crate) fn test_pipeline_ctx_with_representation() -> (PipelineContext, TelemetryRegistryHandle)
{
    use otel_arrow_dfe_pdata::{PdataRepresentation, RepresentationVersion};
    use otel_arrow_dfe_pdata_codec::{
        ArrowCodecMetadata, ArrowCodecRegistration, CodecRegistration,
    };

    static METADATA: ArrowCodecMetadata = ArrowCodecMetadata::new(
        PdataRepresentation::new(
            PdataRepresentationId::new(TEST_REGISTERED_REPRESENTATION),
            RepresentationVersion::new(1, 0),
        ),
        &[],
    );
    static ARROW_REGISTRATIONS: [ArrowCodecRegistration; 1] =
        [ArrowCodecRegistration::new(&METADATA)];
    static BYTE_REGISTRATIONS: [CodecRegistration; 0] = [];

    let codecs = CodecRegistry::validate_with_arrow(&BYTE_REGISTRATIONS, &ARROW_REGISTRATIONS)
        .expect("valid test codec registry");
    let (mut ctx, registry) = crate::testing::test_pipeline_ctx();
    ctx.set_codec_registry(Arc::new(codecs));
    (ctx, registry)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attributes::{ChannelImplementation, ChannelKind, ChannelMode, ChannelType};

    /// Scenario: A pipeline's codec registry registers one Arrow
    /// representation, and metrics resolve a standard signal, that
    /// representation, and a representation that is not registered.
    /// Guarantees: The signal keeps its signal attribution, the registered
    /// representation resolves to its own bucket labeled with its ID, and the
    /// unregistered one resolves to the `other` bucket.
    #[test]
    fn registry_attributes_signals_and_registered_or_other_representations() {
        let (ctx, _) = test_pipeline_ctx_with_representation();
        let registry = ctx.representation_metrics();
        assert_eq!(registry.bucket_count(), 2);

        assert_eq!(
            registry.attribute(MetricSubject::Signal(SignalType::Logs)),
            MetricAttribution::Signal(SignalType::Logs)
        );

        let registered = PdataRepresentationId::new(TEST_REGISTERED_REPRESENTATION);
        let MetricAttribution::Representation(index) =
            registry.attribute(MetricSubject::Representation(&registered))
        else {
            panic!("a representation subject must resolve to a bucket");
        };
        assert_eq!(registry.label(index), Some(TEST_REGISTERED_REPRESENTATION));

        let unregistered = PdataRepresentationId::new("test.unregistered");
        let MetricAttribution::Representation(index) =
            registry.attribute(MetricSubject::Representation(&unregistered))
        else {
            panic!("a representation subject must resolve to a bucket");
        };
        assert_eq!(registry.label(index), Some(OTHER_REPRESENTATION));
    }

    /// Scenario: Representation entities are registered for a pdata channel
    /// entity in a pipeline with one registered Arrow representation.
    /// Guarantees: One entity per bucket is registered under the descriptor
    /// `<base>.representation`, carrying every scope attribute of the channel
    /// entity followed by `pdata.representation` set to the registered ID or
    /// `other`.
    #[test]
    fn representation_entities_extend_base_scope_attributes() {
        let (ctx, telemetry) = test_pipeline_ctx_with_representation();
        let base = ctx.register_node_channel_entity(
            "channel".into(),
            "out".into(),
            ChannelKind::Pdata,
            ChannelMode::Local,
            ChannelType::Mpsc,
            ChannelImplementation::Internal,
        );
        let describe = |key: EntityKey| {
            telemetry
                .visit_entity(key, |attrs| {
                    let descriptor = attrs.descriptor();
                    let keys: Vec<_> = descriptor.fields.iter().map(|field| field.key).collect();
                    (descriptor.name, keys, attrs.attribute_values().into_owned())
                })
                .expect("registered entity")
        };
        let (base_name, base_keys, base_values) = describe(base);

        let entities = register_representation_entities(&ctx, base, None);
        assert_eq!(entities.len(), 2);
        for (&entity, label) in entities
            .iter()
            .zip([TEST_REGISTERED_REPRESENTATION, OTHER_REPRESENTATION])
        {
            let (name, keys, values) = describe(entity);
            assert_eq!(name, format!("{base_name}.representation"));
            assert_eq!(keys[..base_keys.len()], base_keys[..]);
            assert_eq!(keys[base_keys.len()..], [REPRESENTATION_ATTRIBUTE_KEY]);
            assert_eq!(values[..base_values.len()], base_values[..]);
            assert_eq!(
                values[base_values.len()..],
                [AttributeValue::String(label.to_owned())]
            );
        }
    }
}
