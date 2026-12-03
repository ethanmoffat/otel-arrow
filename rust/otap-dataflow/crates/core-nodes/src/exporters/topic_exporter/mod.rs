// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Topic exporter.

mod metrics;

otel_arrow_dfe_telemetry::otel_component_scope!(
    urn = TOPIC_EXPORTER_URN,
    target = "otel.exporter.topic",
);

use async_trait::async_trait;
use futures::stream::{FuturesUnordered, StreamExt};
use linkme::distributed_slice;
use metrics::{TopicExporterMetrics, TopicRejectionReason, TopicTrackedResult};
use otel_arrow_dfe_config::context::ContextEntryName;
use otel_arrow_dfe_config::error::Error as ConfigError;
use otel_arrow_dfe_config::node::NodeUserConfig;
use otel_arrow_dfe_config::topic::{TopicAckPropagationMode, TopicQueueOnFullPolicy};
use otel_arrow_dfe_config::{PipelineGroupId, PipelineId, TopicName};
use otel_arrow_dfe_engine::config::ExporterConfig;
use otel_arrow_dfe_engine::context::PipelineContext;
use otel_arrow_dfe_engine::control::{AckMsg, NackMsg, NodeControlMsg};
use otel_arrow_dfe_engine::error::Error;
use otel_arrow_dfe_engine::exporter::ExporterWrapper;
use otel_arrow_dfe_engine::local::exporter::{EffectHandler, Exporter};
use otel_arrow_dfe_engine::message::{ExporterInbox, Message};
use otel_arrow_dfe_engine::node::NodeId;
use otel_arrow_dfe_engine::pdata_context::{
    ConfigNodeContextDeclaration, ContextConsumerSelector, ContextDeclaration,
    ContextDeclarationProvider, ContextDomain, ContextEntrySelector, ContextEntrySelectorForm,
    ContextEntryTake, ContextEntryTarget, ContextNameMatching, NodeContextDeclarations, ValueRead,
};
use otel_arrow_dfe_engine::terminal_state::TerminalState;
use otel_arrow_dfe_engine::topic::{
    PublishOutcome, RoutingKey, TopicHandle, TrackedPublishOutcome, TrackedPublishReceipt,
    TrackedTryPublishOutcome,
};
use otel_arrow_dfe_engine::wiring_contract::{
    PdataOutputContract, PdataRepresentationSet, PdataWiringContract, WiringContext, WiringContract,
};
use otel_arrow_dfe_engine::{ConsumerEffectHandlerExtension, ExporterFactory};
use otel_arrow_dfe_otap::OTAP_EXPORTER_FACTORIES;
use otel_arrow_dfe_otap::metrics::ExporterAttempt;
use otel_arrow_dfe_otap::pdata::OtapPdata;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// URN for the topic exporter.
pub const TOPIC_EXPORTER_URN: &str = "urn:otel:exporter:topic";

/// Topic exporter configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TopicExporterConfig {
    /// Topic name to publish to.
    pub topic: TopicName,
    /// Optional local override for publish behavior when topic queue is full.
    /// If omitted, runtime falls back to the topic declaration policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_on_full: Option<TopicQueueOnFullPolicy>,
    /// Optional transport header whose first value is the routing key for
    /// keyed balanced delivery. Requires a topic declared with
    /// `balanced.keyed_routing`. Messages without the header are unkeyed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_key_from_transport_header: Option<ContextEntryName>,
}

impl ConfigNodeContextDeclaration for TopicExporterConfig {
    fn context_declarations(&self) -> Result<NodeContextDeclarations, ConfigError> {
        Ok(self
            .routing_key_from_transport_header
            .iter()
            .map(|name| ContextDeclaration::Consumes {
                selector: ContextConsumerSelector::Entries {
                    entries: vec![TopicExporter::routing_key_selector(name)].into_boxed_slice(),
                },
            })
            .collect())
    }
}

/// Exporter for topic publishing.
pub struct TopicExporter {
    topic: TopicHandle<OtapPdata>,
    queue_on_full: TopicQueueOnFullPolicy,
    ack_propagation_mode: TopicAckPropagationMode,
    routing_key: Option<ValueRead>,
    metrics: TopicExporterMetrics,
}

/// One upstream pdata message currently blocked in the topic runtime under
/// `queue_on_full: block`.
struct BlockedPublish {
    data: OtapPdata,
    attempt: Option<ExporterAttempt>,
    future: Pin<Box<dyn Future<Output = Result<BlockedPublishCompletion, Error>>>>,
}

#[derive(Debug)]
enum TopicAttemptError {
    Runtime(Error),
    Rejected(TopicRejectionReason),
}

/// Completion of one blocked publish after the topic runtime has admitted it.
enum BlockedPublishCompletion {
    Untracked,
    Tracked(TrackedPublishReceipt),
}

/// Declares the topic exporter as a local exporter factory.
#[allow(unsafe_code)]
#[otel_arrow_dfe_engine::component_inventory(category = Exporter)]
#[distributed_slice(OTAP_EXPORTER_FACTORIES)]
pub static TOPIC_EXPORTER: ExporterFactory<OtapPdata> = ExporterFactory {
    name: TOPIC_EXPORTER_URN,
    create:
        |pipeline: PipelineContext,
         node: NodeId,
         node_config: Arc<NodeUserConfig>,
         exporter_config: &ExporterConfig,
         _capabilities: &otel_arrow_dfe_engine::capability::registry::Capabilities| {
            let config = TopicExporter::parse_config(&node_config.config)?;
            let topic_set = pipeline
                .topic_set::<OtapPdata>()
                .ok_or_else(TopicExporter::topic_set_unavailable)?;
            let topic_binding = topic_set.get_required(&config.topic).map_err(|_| {
                TopicExporter::unknown_topic(
                    &config.topic,
                    &pipeline.pipeline_group_id(),
                    &pipeline.pipeline_id(),
                )
            })?;
            let queue_on_full = config
                .queue_on_full
                .clone()
                .unwrap_or_else(|| topic_binding.default_queue_on_full());
            let ack_propagation_mode = topic_binding.default_ack_propagation_mode();
            let topic = topic_binding.into_handle();
            let routing_key = TopicExporter::routing_key_read(&pipeline, &config, &topic)?;
            let metrics = TopicExporterMetrics::register(&pipeline, topic.name().to_string());
            Ok(ExporterWrapper::local(
                TopicExporter {
                    topic,
                    queue_on_full,
                    ack_propagation_mode,
                    routing_key,
                    metrics,
                },
                node,
                node_config,
                exporter_config,
            ))
        },
    context_declarations: Some(ContextDeclarationProvider::from_typed_config::<
        TopicExporterConfig,
    >()),
    wiring_contract: WiringContract::UNRESTRICTED.with_pdata(PdataWiringContract::resolved_by(
        TopicExporter::resolve_pdata_contract,
    )),
    validate_config: |config| TopicExporter::parse_config(config).map(|_| ()),
};

impl TopicExporter {
    /// Parses and validates topic exporter configuration.
    pub fn parse_config(config: &Value) -> Result<TopicExporterConfig, ConfigError> {
        serde_json::from_value(config.clone()).map_err(|e| ConfigError::InvalidUserConfig {
            error: format!("Failed to parse topic exporter config: {e}"),
        })
    }

    fn topic_set_unavailable() -> ConfigError {
        ConfigError::InvalidUserConfig {
            error: "Topic set is not available in pipeline context".to_owned(),
        }
    }

    fn unknown_topic(
        topic: &TopicName,
        pipeline_group_id: &PipelineGroupId,
        pipeline_id: &PipelineId,
    ) -> ConfigError {
        ConfigError::InvalidUserConfig {
            error: format!(
                "Unknown topic `{topic}` for topic exporter (pipeline `{pipeline_group_id}`/`{pipeline_id}`)",
            ),
        }
    }

    /// Resolves the exporter's pdata contract during wiring validation: it
    /// accepts exactly the representation families its topic carries.
    fn resolve_pdata_contract(
        config: &Value,
        wiring: &WiringContext,
    ) -> Result<PdataWiringContract, ConfigError> {
        let config = Self::parse_config(config)?;
        if !wiring.has_topics() {
            return Err(Self::topic_set_unavailable());
        }
        let representations = wiring.topic_representations(&config.topic).ok_or_else(|| {
            Self::unknown_topic(
                &config.topic,
                wiring.pipeline_group_id(),
                wiring.pipeline_id(),
            )
        })?;
        Ok(PdataWiringContract::new(
            representations,
            PdataOutputContract::Produces(PdataRepresentationSet::empty()),
        ))
    }

    /// Selects the first case-insensitive header match used as the routing key.
    fn routing_key_selector(name: &ContextEntryName) -> ContextEntrySelector {
        ContextEntrySelector {
            target: ContextEntryTarget::Primitive {
                domain: ContextDomain::TransportHeader,
                name: name.clone(),
                matching: ContextNameMatching::AsciiCaseInsensitive,
            },
            form: ContextEntrySelectorForm::Value,
            take: ContextEntryTake::First,
        }
    }

    /// Resolves the compiled routing key read, if one is configured, and checks
    /// that the topic routes by key.
    fn routing_key_read(
        pipeline: &PipelineContext,
        config: &TopicExporterConfig,
        topic: &TopicHandle<OtapPdata>,
    ) -> Result<Option<ValueRead>, ConfigError> {
        let Some(name) = &config.routing_key_from_transport_header else {
            return Ok(None);
        };
        if !topic.keyed_routing() {
            return Err(ConfigError::InvalidUserConfig {
                error: format!(
                    "topic exporter `routing_key_from_transport_header` requires topic `{}` to \
                     declare `balanced.keyed_routing`",
                    topic.name()
                ),
            });
        }
        config.validate_context_declarations(pipeline)?;
        let bindings = pipeline
            .node_bindings()
            .ok_or_else(|| ConfigError::InvalidUserConfig {
                error: "topic exporter context bindings are not available".to_owned(),
            })?;
        Ok(Some(
            bindings.value(&Self::routing_key_selector(name))?.clone(),
        ))
    }

    /// Reads the routing key from the message context. A missing header leaves
    /// the message unkeyed.
    fn routing_key(read: Option<&ValueRead>, data: &OtapPdata) -> Option<RoutingKey> {
        // A transport header read never reports a context mismatch, so an error
        // is treated as a missing key.
        let selected = read?.read(data.metadata()).ok()??;
        let mut key = None;
        selected.visit_members(|member| {
            if key.is_none() {
                key = member
                    .values()
                    .next()
                    .map(|value| RoutingKey::from_bytes(value.bytes));
            }
        });
        key
    }

    /// Convert one admitted tracked publish receipt into the exporter-owned
    /// pending outcome bookkeeping.
    fn record_tracked_publish(
        receipt: TrackedPublishReceipt,
        data: OtapPdata,
        pending_messages: &mut HashMap<u64, OtapPdata>,
        pending_outcomes: &mut FuturesUnordered<
            Pin<Box<dyn Future<Output = (u64, TrackedPublishOutcome)> + Send>>,
        >,
    ) {
        let message_id = receipt.message_id();
        _ = pending_messages.insert(message_id, data);
        pending_outcomes.push(Box::pin(async move {
            (message_id, receipt.wait_for_outcome().await)
        }));
    }

    /// Fail all publish work still owned by the exporter during shutdown.
    async fn flush_shutdown_pending(
        effect_handler: &EffectHandler<OtapPdata>,
        metrics: &mut TopicExporterMetrics,
        blocked_publish: Option<BlockedPublish>,
        pending_messages: &mut HashMap<u64, OtapPdata>,
    ) -> Result<(), Error> {
        if let Some(blocked_publish) = blocked_publish {
            let _ = Self::record_attempt_result::<()>(
                metrics,
                blocked_publish.attempt,
                Err(TopicAttemptError::Rejected(TopicRejectionReason::Shutdown)),
            )
            .expect_err("shutdown publish must be refused");
            effect_handler
                .notify_nack(NackMsg::new(
                    "topic exporter shutdown before topic admission",
                    blocked_publish.data,
                ))
                .await?;
        }
        for (_, data) in pending_messages.drain() {
            if let Some(signal) = data.single_signal() {
                metrics.record_tracked(signal, TopicTrackedResult::Shutdown);
            }
            effect_handler
                .notify_nack(NackMsg::new(
                    "topic exporter shutdown before downstream ack",
                    data,
                ))
                .await?;
        }
        Ok(())
    }

    /// Start one topic-owned blocked publish future after the immediate fast
    /// path has already reported backpressure.
    fn start_blocked_publish(
        data: OtapPdata,
        attempt: Option<ExporterAttempt>,
        tracked_publisher: Option<&otel_arrow_dfe_engine::topic::TrackedTopicPublisher<OtapPdata>>,
        routing_key: Option<RoutingKey>,
        topic: &TopicHandle<OtapPdata>,
    ) -> BlockedPublish {
        let published = Arc::new(data.clone_without_context());
        let future: Pin<Box<dyn Future<Output = Result<BlockedPublishCompletion, Error>>>> =
            if let Some(tracked_publisher) = tracked_publisher.cloned() {
                Box::pin(async move {
                    tracked_publisher
                        .publish_keyed(published, routing_key)
                        .await
                        .map(BlockedPublishCompletion::Tracked)
                })
            } else {
                let topic = topic.clone();
                Box::pin(async move {
                    topic.publish(published).await?;
                    Ok(BlockedPublishCompletion::Untracked)
                })
            };
        BlockedPublish {
            data,
            attempt,
            future,
        }
    }

    /// Starts the per-signal attempt for one message. Attempts are counted
    /// per signal, so pdata without exactly one semantic signal has none and
    /// is published without attempt metrics.
    fn start_attempt(
        metrics: &TopicExporterMetrics,
        data: &mut OtapPdata,
    ) -> Option<ExporterAttempt> {
        let signal = data.single_signal()?;
        let mut attempt = metrics.boundary.attempt(signal);
        attempt.set_item_count_with(|| data.num_items() as u64);
        Some(attempt)
    }

    /// Records the attempt's outcome, if the message has an attempt, and
    /// returns `result` unchanged.
    fn record_attempt_result<T>(
        metrics: &mut TopicExporterMetrics,
        attempt: Option<ExporterAttempt>,
        result: Result<T, TopicAttemptError>,
    ) -> Result<T, TopicAttemptError> {
        let Some(attempt) = attempt else {
            return result;
        };
        let signal = attempt.signal();
        let classified = match result {
            Ok(value) => Ok(value),
            Err(error @ TopicAttemptError::Runtime(_)) => Err(attempt.failed(error)),
            Err(error @ TopicAttemptError::Rejected(_)) => Err(attempt.refused(error)),
        };
        let result = metrics.boundary.record(attempt.complete(classified));
        if let Err(TopicAttemptError::Rejected(reason)) = &result {
            metrics.record_rejection(signal, *reason);
        }
        result
    }

    fn expect_runtime_error(result: Result<(), TopicAttemptError>) -> Error {
        match result {
            Err(TopicAttemptError::Runtime(error)) => error,
            Ok(()) | Err(TopicAttemptError::Rejected(_)) => {
                unreachable!("a runtime publish error must retain its classification")
            }
        }
    }

    async fn record_tracked_outcome(
        data: OtapPdata,
        outcome: TrackedPublishOutcome,
        effect_handler: &EffectHandler<OtapPdata>,
        metrics: &mut TopicExporterMetrics,
    ) -> Result<(), Error> {
        let result = match &outcome {
            TrackedPublishOutcome::Ack => TopicTrackedResult::Ack,
            TrackedPublishOutcome::Nack(_) => TopicTrackedResult::Nack,
            TrackedPublishOutcome::TimedOut => TopicTrackedResult::Timeout,
            TrackedPublishOutcome::TopicClosed => TopicTrackedResult::TopicClosed,
        };
        // Tracked outcomes are counted per signal; pdata without exactly one
        // signal is not counted.
        if let Some(signal) = data.single_signal() {
            metrics.record_tracked(signal, result);
        }
        match outcome {
            TrackedPublishOutcome::Ack => {
                effect_handler.notify_ack(AckMsg::new(data)).await?;
            }
            TrackedPublishOutcome::Nack(nack) => {
                effect_handler.notify_nack(nack.into_nack_msg(data)).await?;
            }
            TrackedPublishOutcome::TimedOut => {
                effect_handler
                    .notify_nack(NackMsg::new("topic publish outcome timed out", data))
                    .await?;
            }
            TrackedPublishOutcome::TopicClosed => {
                effect_handler
                    .notify_nack(NackMsg::new("topic closed", data))
                    .await?;
            }
        }
        Ok(())
    }

    /// Handle one incoming pdata message, using an immediate non-blocking fast
    /// path and retaining a single blocked publish only when block mode must
    /// wait inside the topic runtime.
    async fn handle_pdata_message(
        mut data: OtapPdata,
        queue_on_full: &TopicQueueOnFullPolicy,
        ack_propagation_mode: TopicAckPropagationMode,
        topic: &TopicHandle<OtapPdata>,
        tracked_publisher: Option<&otel_arrow_dfe_engine::topic::TrackedTopicPublisher<OtapPdata>>,
        routing_key: Option<&ValueRead>,
        effect_handler: &EffectHandler<OtapPdata>,
        metrics: &mut TopicExporterMetrics,
        pending_messages: &mut HashMap<u64, OtapPdata>,
        pending_outcomes: &mut FuturesUnordered<
            Pin<Box<dyn Future<Output = (u64, TrackedPublishOutcome)> + Send>>,
        >,
    ) -> Result<Option<BlockedPublish>, Error> {
        let routing_key = Self::routing_key(routing_key, &data);
        // A keyed message is always tracked: its key stays assigned to one
        // consumer until the message reaches a terminal outcome.
        let should_track_end_to_end = ack_propagation_mode == TopicAckPropagationMode::Auto
            && (routing_key.is_some() || data.has_ack_or_nack_interests());
        let attempt = Self::start_attempt(metrics, &mut data);

        match queue_on_full {
            TopicQueueOnFullPolicy::Block => {
                let published = Arc::new(data.clone_without_context());
                // Preserve a cheap uncontended fast path: only retain a blocked
                // publish when the topic runtime reports real backpressure.
                if should_track_end_to_end {
                    let tracked_publisher = tracked_publisher
                        .expect("tracked publisher should exist when ack propagation is auto");
                    match tracked_publisher.try_publish_keyed(published, routing_key) {
                        Err(error) => Err(Self::expect_runtime_error(
                            Self::record_attempt_result::<()>(
                                metrics,
                                attempt,
                                Err(TopicAttemptError::Runtime(error)),
                            ),
                        )),
                        Ok(TrackedTryPublishOutcome::Published(receipt)) => {
                            let receipt =
                                Self::record_attempt_result(metrics, attempt, Ok(receipt))
                                    .expect("successful publish cannot fail");
                            Self::record_tracked_publish(
                                receipt,
                                data,
                                pending_messages,
                                pending_outcomes,
                            );
                            Ok(None)
                        }
                        Ok(
                            TrackedTryPublishOutcome::DroppedOnFull
                            | TrackedTryPublishOutcome::MaxInFlightReached,
                        ) => Ok(Some(Self::start_blocked_publish(
                            data,
                            attempt,
                            Some(tracked_publisher),
                            routing_key,
                            topic,
                        ))),
                    }
                } else {
                    match topic.try_publish(published) {
                        Err(error) => Err(Self::expect_runtime_error(
                            Self::record_attempt_result::<()>(
                                metrics,
                                attempt,
                                Err(TopicAttemptError::Runtime(error)),
                            ),
                        )),
                        Ok(PublishOutcome::Published) => {
                            Self::record_attempt_result(metrics, attempt, Ok(()))
                                .expect("successful publish cannot fail");
                            effect_handler.notify_ack(AckMsg::new(data)).await?;
                            Ok(None)
                        }
                        Ok(PublishOutcome::DroppedOnFull) => Ok(Some(Self::start_blocked_publish(
                            data, attempt, None, None, topic,
                        ))),
                    }
                }
            }
            TopicQueueOnFullPolicy::DropNewest => {
                let published = Arc::new(data.clone_without_context());
                if should_track_end_to_end {
                    let tracked_publisher = tracked_publisher
                        .expect("tracked publisher should exist when ack propagation is auto");
                    match tracked_publisher.try_publish_keyed(published, routing_key) {
                        Err(error) => {
                            return Err(Self::expect_runtime_error(
                                Self::record_attempt_result::<()>(
                                    metrics,
                                    attempt,
                                    Err(TopicAttemptError::Runtime(error)),
                                ),
                            ));
                        }
                        Ok(TrackedTryPublishOutcome::Published(receipt)) => {
                            let receipt =
                                Self::record_attempt_result(metrics, attempt, Ok(receipt))
                                    .expect("successful publish cannot fail");
                            Self::record_tracked_publish(
                                receipt,
                                data,
                                pending_messages,
                                pending_outcomes,
                            );
                        }
                        Ok(TrackedTryPublishOutcome::DroppedOnFull) => {
                            let _ = Self::record_attempt_result::<()>(
                                metrics,
                                attempt,
                                Err(TopicAttemptError::Rejected(TopicRejectionReason::QueueFull)),
                            )
                            .expect_err("queue-full publish must be refused");
                            let exporter_id = effect_handler.exporter_id();
                            otel_warn!(
                                "topic_exporter.drop_newest",
                                node = exporter_id.name.as_ref(),
                                topic = topic.name().as_ref(),
                                message = "Dropping message because topic queue is full"
                            );
                            effect_handler
                                .notify_nack(NackMsg::new("topic queue full: dropped newest", data))
                                .await?;
                        }
                        Ok(TrackedTryPublishOutcome::MaxInFlightReached) => {
                            let _ = Self::record_attempt_result::<()>(
                                metrics,
                                attempt,
                                Err(TopicAttemptError::Rejected(
                                    TopicRejectionReason::OutcomeCapacity,
                                )),
                            )
                            .expect_err("outcome-capacity publish must be refused");
                            let exporter_id = effect_handler.exporter_id();
                            otel_warn!(
                                "topic_exporter.outcome_capacity_full",
                                node = exporter_id.name.as_ref(),
                                topic = topic.name().as_ref(),
                                message = "Dropping message because tracked publish outcome capacity is exhausted"
                            );
                            effect_handler
                                .notify_nack(NackMsg::new(
                                    "topic publish outcome capacity exhausted",
                                    data,
                                ))
                                .await?;
                        }
                    }
                } else {
                    match topic.try_publish(published) {
                        Err(error) => {
                            return Err(Self::expect_runtime_error(
                                Self::record_attempt_result::<()>(
                                    metrics,
                                    attempt,
                                    Err(TopicAttemptError::Runtime(error)),
                                ),
                            ));
                        }
                        Ok(PublishOutcome::Published) => {
                            Self::record_attempt_result(metrics, attempt, Ok(()))
                                .expect("successful publish cannot fail");
                            effect_handler.notify_ack(AckMsg::new(data)).await?;
                        }
                        Ok(PublishOutcome::DroppedOnFull) => {
                            let _ = Self::record_attempt_result::<()>(
                                metrics,
                                attempt,
                                Err(TopicAttemptError::Rejected(TopicRejectionReason::QueueFull)),
                            )
                            .expect_err("queue-full publish must be refused");
                            let exporter_id = effect_handler.exporter_id();
                            otel_warn!(
                                "topic_exporter.drop_newest",
                                node = exporter_id.name.as_ref(),
                                topic = topic.name().as_ref(),
                                message = "Dropping message because topic queue is full"
                            );
                            effect_handler
                                .notify_nack(NackMsg::new("topic queue full: dropped newest", data))
                                .await?;
                        }
                    }
                }
                Ok(None)
            }
        }
    }
}

#[async_trait(?Send)]
impl Exporter<OtapPdata> for TopicExporter {
    async fn start(
        self: Box<Self>,
        mut msg_chan: ExporterInbox<OtapPdata>,
        effect_handler: EffectHandler<OtapPdata>,
    ) -> Result<TerminalState, Error> {
        let TopicExporter {
            topic,
            queue_on_full,
            ack_propagation_mode,
            routing_key,
            mut metrics,
        } = *self;

        let mut pending_messages: HashMap<u64, OtapPdata> = HashMap::new();
        let mut pending_outcomes: FuturesUnordered<
            Pin<Box<dyn Future<Output = (u64, TrackedPublishOutcome)> + Send>>,
        > = FuturesUnordered::new();
        // The exporter owns at most one blocked publish at a time. While that
        // future is waiting inside the topic runtime, the inbox is switched to
        // control-only reads so shutdown stays responsive and ownership of the
        // blocked pdata remains unambiguous.
        let mut blocked_publish: Option<BlockedPublish> = None;
        let tracked_publisher = (ack_propagation_mode == TopicAckPropagationMode::Auto)
            .then(|| topic.tracked_publisher());

        let exporter_id = effect_handler.exporter_id();
        otel_info!(
            "topic_exporter.start",
            node = exporter_id.name.as_ref(),
            topic = topic.name().as_ref(),
            queue_on_full = format!("{queue_on_full:?}"),
            ack_propagation = format!("{ack_propagation_mode:?}"),
            message = "Topic exporter started"
        );

        let shutdown_deadline = async {
            loop {
                if let Some(blocked) = blocked_publish.as_mut() {
                    tokio::select! {
                        biased;

                        maybe_outcome = pending_outcomes.next(), if !pending_outcomes.is_empty() => {
                            if let Some((message_id, outcome)) = maybe_outcome
                                && let Some(data) = pending_messages.remove(&message_id)
                            {
                                Self::record_tracked_outcome(
                                    data,
                                    outcome,
                                    &effect_handler,
                                    &mut metrics,
                                )
                                .await?;
                            }
                        }

                        msg = msg_chan.recv_when(false) => match msg? {
                            Message::Control(NodeControlMsg::CollectTelemetry {
                                mut metrics_reporter,
                            }) => {
                                metrics.set_tracked_in_flight(pending_messages.len());
                                _ = metrics.report(&mut metrics_reporter);
                            }
                            Message::Control(NodeControlMsg::Shutdown { deadline, .. }) => {
                                Self::flush_shutdown_pending(
                                    &effect_handler,
                                    &mut metrics,
                                    blocked_publish.take(),
                                    &mut pending_messages,
                                )
                                .await?;
                                break Ok::<_, Error>(deadline);
                            }
                            Message::Control(_) => {}
                            Message::PData(mut data) => {
                                // Exporter inboxes force-drain buffered pdata during shutdown
                                // even when normal exporter admission is closed. While one
                                // publish is already blocked inside the topic runtime, any
                                // additional pdata surfaced this way must be rejected promptly
                                // rather than treated as unreachable.
                                let attempt = Self::start_attempt(&metrics, &mut data);
                                let _ = Self::record_attempt_result::<()>(
                                    &mut metrics,
                                    attempt,
                                    Err(TopicAttemptError::Rejected(
                                        TopicRejectionReason::Shutdown,
                                    )),
                                )
                                .expect_err("shutdown publish must be refused");
                                effect_handler
                                    .notify_nack(NackMsg::new(
                                        "topic exporter shutdown before topic admission",
                                        data,
                                    ))
                                    .await?;
                            }
                        },

                        result = blocked.future.as_mut() => {
                            let blocked = blocked_publish.take().expect("blocked publish should exist");
                            let completion = match Self::record_attempt_result(
                                &mut metrics,
                                blocked.attempt,
                                result.map_err(TopicAttemptError::Runtime),
                            ) {
                                Ok(completion) => completion,
                                Err(TopicAttemptError::Runtime(error)) => return Err(error),
                                Err(TopicAttemptError::Rejected(_)) => {
                                    unreachable!("blocked publishes are refused only by shutdown")
                                }
                            };
                            match completion {
                                BlockedPublishCompletion::Untracked => {
                                    effect_handler.notify_ack(AckMsg::new(blocked.data)).await?;
                                }
                                BlockedPublishCompletion::Tracked(receipt) => {
                                    Self::record_tracked_publish(
                                        receipt,
                                        blocked.data,
                                        &mut pending_messages,
                                        &mut pending_outcomes,
                                    );
                                }
                            }
                            tokio::task::consume_budget().await;
                        }
                    }
                } else {
                    tokio::select! {
                        biased;

                        maybe_outcome = pending_outcomes.next(), if !pending_outcomes.is_empty() => {
                            if let Some((message_id, outcome)) = maybe_outcome
                                && let Some(data) = pending_messages.remove(&message_id)
                            {
                                Self::record_tracked_outcome(
                                    data,
                                    outcome,
                                    &effect_handler,
                                    &mut metrics,
                                )
                                .await?;
                            }
                        }

                        msg = msg_chan.recv() => match msg? {
                            Message::Control(NodeControlMsg::CollectTelemetry {
                                mut metrics_reporter,
                            }) => {
                                metrics.set_tracked_in_flight(pending_messages.len());
                                _ = metrics.report(&mut metrics_reporter);
                            }
                            Message::Control(NodeControlMsg::Shutdown { deadline, .. }) => {
                                Self::flush_shutdown_pending(
                                    &effect_handler,
                                    &mut metrics,
                                    blocked_publish.take(),
                                    &mut pending_messages,
                                )
                                .await?;
                                break Ok::<_, Error>(deadline);
                            }
                            Message::PData(data) => {
                                blocked_publish = Self::handle_pdata_message(
                                    data,
                                    &queue_on_full,
                                    ack_propagation_mode,
                                    &topic,
                                    tracked_publisher.as_ref(),
                                    routing_key.as_ref(),
                                    &effect_handler,
                                    &mut metrics,
                                    &mut pending_messages,
                                    &mut pending_outcomes,
                                )
                                .await?;
                                tokio::task::consume_budget().await;
                            }
                            Message::Control(_) => {}
                        }
                    }
                }
            }
        }
        .await?;

        metrics.set_tracked_in_flight(0);
        Ok(TerminalState::new(
            shutdown_deadline,
            metrics.terminal_snapshots(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::{TOPIC_EXPORTER, TOPIC_EXPORTER_URN, TopicExporter};
    use otel_arrow_dfe_config::SignalSet;
    use otel_arrow_dfe_config::error::Error as ConfigError;
    use otel_arrow_dfe_config::node::NodeUserConfig;
    use otel_arrow_dfe_config::topic::{TopicAckPropagationMode, TopicQueueOnFullPolicy};
    use otel_arrow_dfe_engine::Interests;
    use otel_arrow_dfe_engine::config::ExporterConfig;
    use otel_arrow_dfe_engine::control::NackCause;
    use otel_arrow_dfe_engine::control::{
        Controllable, NodeControlMsg, PipelineCompletionMsg, pipeline_completion_msg_channel,
        runtime_ctrl_msg_channel,
    };
    use otel_arrow_dfe_engine::local::message::LocalReceiver;
    use otel_arrow_dfe_engine::message::Receiver as PDataReceiver;
    use otel_arrow_dfe_engine::node::NodeWithPDataReceiver;
    use otel_arrow_dfe_engine::testing::exporter::create_test_pipeline_context;
    use otel_arrow_dfe_engine::testing::{create_not_send_channel, setup_test_runtime, test_node};
    use otel_arrow_dfe_engine::topic::{
        PipelineTopicBinding, SubscriberOptions, SubscriptionMode, TopicBroadcastAckMode,
        TopicBroadcastOnLagPolicy, TopicBroker, TopicNack, TopicOptions, TopicSet,
    };
    use otel_arrow_dfe_engine::wiring_contract::{PdataRepresentationSet, WiringContext};
    use otel_arrow_dfe_otap::pdata::OtapPdata;
    use otel_arrow_dfe_otap::testing::{TestCallData, create_test_pdata, next_ack, next_nack};
    use otel_arrow_dfe_pdata::{
        PdataArrowRecordSet, PdataRepresentation, PdataRepresentationId, RepresentationVersion,
    };
    use otel_arrow_dfe_pdata_codec::OtapPayload;
    use otel_arrow_dfe_telemetry::metrics::MetricSetSnapshot;
    use otel_arrow_dfe_telemetry::reporter::MetricsReporter;
    use serde_json::json;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    fn metric_value(
        snapshots: &[MetricSetSnapshot],
        set_name: &str,
        metric_name: &str,
        attributes: &[(&str, &str)],
    ) -> u64 {
        let snapshot = snapshots
            .iter()
            .find(|snapshot| {
                snapshot.descriptor().name == set_name
                    && attributes.iter().all(|(key, value)| {
                        snapshot.measurement_attribute_value(key) == Some(*value)
                    })
            })
            .expect("matching metric snapshot");
        let metric = snapshot
            .descriptor()
            .metrics
            .iter()
            .position(|metric| metric.name == metric_name)
            .expect("metric exists");
        snapshot.get_metrics()[metric].to_u64_lossy()
    }

    /// Scenario: Wiring validation resolves the topic exporter's pdata
    /// contract for a topic that carries pluggable Arrow content, for an
    /// undeclared topic, and for a pipeline without topics.
    /// Guarantees: The exporter accepts exactly the topic's representation
    /// families, and an unresolvable topic fails with the configuration error
    /// variant that node creation reports for it.
    #[test]
    fn resolves_pdata_contract_from_topic_representations() {
        let contract = TOPIC_EXPORTER.wiring_contract.pdata;
        let config = json!({"topic": "bundles"});
        let wiring = WiringContext::new("g".into(), "p".into()).with_topics([(
            otel_arrow_dfe_config::TopicName::parse("bundles").expect("valid topic name"),
            PdataRepresentationSet::PLUGGABLE_ARROW,
        )]);

        let resolved = contract
            .resolve(&config, &wiring)
            .expect("a declared topic resolves");
        assert_eq!(
            resolved.accepted_inputs(),
            PdataRepresentationSet::PLUGGABLE_ARROW
        );
        assert!(matches!(
            contract.resolve(&json!({"topic": "other"}), &wiring),
            Err(ConfigError::InvalidUserConfig { .. })
        ));
        assert!(matches!(
            contract.resolve(&config, &WiringContext::new("g".into(), "p".into())),
            Err(ConfigError::InvalidUserConfig { .. })
        ));
    }

    /// Scenario: A topic exporter specifies only its required topic name.
    /// Guarantees: Minimal configuration preserves the topic and inherits queue policy.
    #[test]
    fn parse_config_accepts_minimal_topic() {
        let cfg = TopicExporter::parse_config(&json!({"topic": "raw"})).expect("valid config");
        assert_eq!(cfg.topic.as_ref(), "raw");
        assert!(cfg.queue_on_full.is_none());
    }

    /// Scenario: A topic exporter overrides the topic queue-full policy.
    /// Guarantees: The configured bounded policy is retained for runtime use.
    #[test]
    fn parse_config_accepts_local_queue_on_full_override() {
        let cfg = TopicExporter::parse_config(&json!({
            "topic": "raw",
            "queue_on_full": "drop_newest"
        }))
        .expect("valid config");
        assert_eq!(cfg.topic.as_ref(), "raw");
        assert_eq!(cfg.queue_on_full, Some(TopicQueueOnFullPolicy::DropNewest));
    }

    /// Scenario: A topic exporter uses an unsupported queue-full policy value.
    /// Guarantees: Configuration rejects unknown variants before runtime startup.
    #[test]
    fn parse_config_rejects_unknown_queue_on_full_variant() {
        let err = TopicExporter::parse_config(&json!({
            "topic": "raw",
            "queue_on_full": "unknown_variant"
        }))
        .expect_err("unknown queue_on_full should fail");
        assert!(err.to_string().contains("unknown variant"));
    }

    /// Scenario: A topic exporter is configured with an empty topic name.
    /// Guarantees: Configuration rejects the invalid topic before runtime startup.
    #[test]
    fn parse_config_rejects_empty_topic() {
        let err = TopicExporter::parse_config(&json!({"topic": "   "}))
            .expect_err("empty topic should fail");
        assert!(err.to_string().contains("topic name must be non-empty"));
    }

    /// Scenario: A topic exporter names a transport header as its routing key.
    /// Guarantees: The exporter declares exactly one first-value,
    /// case-insensitive read of that header so the context compiler binds it.
    #[test]
    fn routing_key_declares_one_header_read() {
        use otel_arrow_dfe_engine::pdata_context::ConfigNodeContextDeclaration;

        let cfg = TopicExporter::parse_config(&json!({
            "topic": "raw",
            "routing_key_from_transport_header": "Tenant"
        }))
        .expect("valid config");
        let name = cfg
            .routing_key_from_transport_header
            .clone()
            .expect("routing key name");
        let expected: otel_arrow_dfe_engine::pdata_context::NodeContextDeclarations = [
            otel_arrow_dfe_engine::pdata_context::ContextDeclaration::Consumes {
                selector: otel_arrow_dfe_engine::pdata_context::ContextConsumerSelector::Entries {
                    entries: vec![TopicExporter::routing_key_selector(&name)].into_boxed_slice(),
                },
            },
        ]
        .into_iter()
        .collect();
        assert_eq!(
            cfg.context_declarations()
                .expect("valid context declarations"),
            expected
        );

        let plain = TopicExporter::parse_config(&json!({"topic": "raw"})).expect("valid config");
        assert_eq!(
            plain
                .context_declarations()
                .expect("valid context declarations"),
            otel_arrow_dfe_engine::pdata_context::NodeContextDeclarations::default()
        );
    }

    /// Scenario: A topic exporter configures a routing key for a topic that
    /// does not declare keyed routing.
    /// Guarantees: Exporter creation fails with an error that names the topic
    /// and the missing `balanced.keyed_routing` policy.
    #[test]
    fn routing_key_requires_keyed_topic() {
        let broker = TopicBroker::<OtapPdata>::new();
        let topic_name =
            otel_arrow_dfe_config::TopicName::parse("ingress").expect("topic name should parse");
        let handle = broker
            .create_in_memory_topic(
                topic_name.clone(),
                TopicOptions::BalancedOnly { capacity: 4 },
            )
            .expect("topic should be created");
        let topic_set = TopicSet::new("exporter-set");
        _ = topic_set.insert(
            topic_name,
            PipelineTopicBinding::from(handle)
                .with_default_ack_propagation_mode(TopicAckPropagationMode::Auto),
        );
        let mut exporter_ctx = create_test_pipeline_context();
        exporter_ctx.set_topic_set(topic_set);
        let mut exporter_user_cfg = NodeUserConfig::new_exporter_config(TOPIC_EXPORTER_URN);
        exporter_user_cfg.config = json!({
            "topic": "ingress",
            "routing_key_from_transport_header": "tenant"
        });

        let err = match (TOPIC_EXPORTER.create)(
            exporter_ctx,
            test_node("topic_exporter"),
            Arc::new(exporter_user_cfg),
            &ExporterConfig::new("topic_exporter"),
            &otel_arrow_dfe_engine::capability::registry::Capabilities::empty(),
        ) {
            Ok(_) => panic!("unkeyed topic must reject a routing key"),
            Err(err) => err.to_string(),
        };
        assert!(err.contains("`ingress`"), "{err}");
        assert!(err.contains("balanced.keyed_routing"), "{err}");
    }

    /// Scenario: A tracked topic publish receives a downstream acknowledgement.
    /// Guarantees: The exporter bridges the acknowledgement to the original upstream subscriber.
    #[test]
    fn bridges_topic_ack_event_back_to_upstream_when_enabled() {
        let rt = setup_test_runtime();
        rt.block_on(async move {
            let broker = TopicBroker::<OtapPdata>::new();
            let topic_name = otel_arrow_dfe_config::TopicName::parse("ingress")
                .expect("topic name should parse");
            let base_handle = broker
                .create_in_memory_topic(
                    topic_name.clone(),
                    TopicOptions::Mixed {
                        balanced_capacity: 16,
                        broadcast_capacity: 16,
                        on_lag: TopicBroadcastOnLagPolicy::DropOldest,
                        ack_mode: TopicBroadcastAckMode::First,
                    },
                )
                .expect("topic should be created");
            let exporter_handle = PipelineTopicBinding::from(base_handle.clone())
                .with_default_ack_propagation_mode(TopicAckPropagationMode::Auto);

            let topic_set = TopicSet::new("exporter-set");
            _ = topic_set.insert(topic_name.clone(), exporter_handle);

            let mut exporter_ctx = create_test_pipeline_context();
            exporter_ctx.set_topic_set(topic_set);

            let exporter_node = test_node("topic_exporter");
            let mut exporter_user_cfg = NodeUserConfig::new_exporter_config(TOPIC_EXPORTER_URN);
            exporter_user_cfg.config = json!({
                "topic": "ingress",
                "queue_on_full": "block"
            });

            let mut exporter = (TOPIC_EXPORTER.create)(
                exporter_ctx,
                exporter_node.clone(),
                Arc::new(exporter_user_cfg),
                &ExporterConfig::new("topic_exporter"),
                &otel_arrow_dfe_engine::capability::registry::Capabilities::empty(),
            )
            .expect("topic exporter should be created");

            let (exporter_input_tx, exporter_input_rx) = create_not_send_channel::<OtapPdata>(8);
            exporter
                .set_pdata_receiver(
                    exporter_node.clone(),
                    PDataReceiver::Local(LocalReceiver::mpsc(exporter_input_rx)),
                )
                .expect("exporter input channel should be wired");

            let exporter_ctrl = exporter.control_sender();
            let (runtime_ctrl_tx, _runtime_ctrl_rx) = runtime_ctrl_msg_channel::<OtapPdata>(32);
            let (pipeline_completion_tx, mut pipeline_completion_rx) =
                pipeline_completion_msg_channel::<OtapPdata>(32);
            let (_metrics_rx, metrics_reporter) = MetricsReporter::create_new_and_receiver(64);
            let exporter_task = tokio::task::spawn_local(async move {
                exporter
                    .start(
                        runtime_ctrl_tx,
                        pipeline_completion_tx,
                        metrics_reporter,
                        Interests::empty(),
                        otel_arrow_dfe_engine::testing::test_pipeline_runtime_services(),
                    )
                    .await
            });

            let mut subscriber = base_handle
                .subscribe(
                    SubscriptionMode::Balanced {
                        group: "workers".into(),
                    },
                    SubscriberOptions::default(),
                )
                .expect("topic subscriber should be created");

            let upstream_calldata = TestCallData::default();
            exporter_input_tx
                .send(create_test_pdata().test_subscribe_to(
                    Interests::ACKS,
                    upstream_calldata.clone().into(),
                    4242,
                ))
                .expect("failed to send pdata to topic exporter");

            let envelope = match tokio::time::timeout(Duration::from_secs(2), subscriber.recv())
                .await
                .expect("timed out waiting for topic message")
                .expect("topic subscription closed unexpectedly")
            {
                otel_arrow_dfe_engine::topic::RecvItem::Message(env) => env,
                other => panic!("unexpected topic receive item: {other:?}"),
            };
            subscriber
                .ack(envelope.id)
                .expect("topic ack should succeed");

            let delivered = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let msg = pipeline_completion_rx
                        .recv()
                        .await
                        .expect("pipeline-completion channel closed unexpectedly");
                    if matches!(msg, PipelineCompletionMsg::DeliverAck { .. }) {
                        break msg;
                    }
                }
            })
            .await
            .expect("timed out waiting for upstream ack control");
            match delivered {
                PipelineCompletionMsg::DeliverAck { ack } => {
                    let (node_id, ack) =
                        next_ack(ack).expect("ack should route to exporter subscriber");
                    assert_eq!(node_id, 4242);
                    let got: TestCallData = ack
                        .unwind
                        .route
                        .calldata
                        .try_into()
                        .expect("ack calldata should parse");
                    assert_eq!(got, upstream_calldata);
                }
                other => panic!("expected DeliverAck, got: {other:?}"),
            }

            exporter_ctrl
                .send(NodeControlMsg::Shutdown {
                    deadline: Instant::now() + Duration::from_secs(1),
                    reason: "test shutdown".to_owned(),
                })
                .await
                .expect("exporter shutdown should be sent");
            let terminal = exporter_task
                .await
                .expect("exporter task should join")
                .expect("exporter should stop cleanly");
            assert_eq!(
                metric_value(
                    terminal.metrics(),
                    "exporter.topic.tracked",
                    "messages",
                    &[("result", "ack")],
                ),
                1
            );
        });
    }

    /// Scenario: An upstream node subscribed to Acks and Nacks sends a
    /// pluggable Arrow record set without a semantic signal to a tracked topic
    /// publish, and the topic subscriber nacks it permanently with a cause.
    /// Guarantees: The record set is published instead of refused, the Nack
    /// reaches the upstream subscriber with its reason, permanence and cause,
    /// and no per-signal attempt or tracked-outcome metric counts it.
    #[test]
    fn publishes_signalless_pdata_and_bridges_nack_details_upstream() {
        let rt = setup_test_runtime();
        rt.block_on(async move {
            let broker = TopicBroker::<OtapPdata>::new();
            let topic_name = otel_arrow_dfe_config::TopicName::parse("ingress")
                .expect("topic name should parse");
            let base_handle = broker
                .create_in_memory_topic(
                    topic_name.clone(),
                    TopicOptions::BalancedOnly { capacity: 16 },
                )
                .expect("topic should be created");
            let topic_set = TopicSet::new("exporter-set");
            _ = topic_set.insert(
                topic_name,
                PipelineTopicBinding::from(base_handle.clone())
                    .with_default_ack_propagation_mode(TopicAckPropagationMode::Auto),
            );
            let mut exporter_ctx = create_test_pipeline_context();
            exporter_ctx.set_topic_set(topic_set);
            let exporter_node = test_node("topic_exporter");
            let mut exporter_user_cfg = NodeUserConfig::new_exporter_config(TOPIC_EXPORTER_URN);
            exporter_user_cfg.config = json!({"topic": "ingress"});
            let mut exporter = (TOPIC_EXPORTER.create)(
                exporter_ctx,
                exporter_node.clone(),
                Arc::new(exporter_user_cfg),
                &ExporterConfig::new("topic_exporter"),
                &otel_arrow_dfe_engine::capability::registry::Capabilities::empty(),
            )
            .expect("topic exporter should be created");
            let (exporter_input_tx, exporter_input_rx) = create_not_send_channel::<OtapPdata>(8);
            exporter
                .set_pdata_receiver(
                    exporter_node,
                    PDataReceiver::Local(LocalReceiver::mpsc(exporter_input_rx)),
                )
                .expect("exporter input channel should be wired");
            let exporter_ctrl = exporter.control_sender();
            let (runtime_ctrl_tx, _runtime_ctrl_rx) = runtime_ctrl_msg_channel::<OtapPdata>(32);
            let (pipeline_completion_tx, mut pipeline_completion_rx) =
                pipeline_completion_msg_channel::<OtapPdata>(32);
            let (_metrics_rx, metrics_reporter) = MetricsReporter::create_new_and_receiver(64);
            let exporter_task = tokio::task::spawn_local(async move {
                exporter
                    .start(
                        runtime_ctrl_tx,
                        pipeline_completion_tx,
                        metrics_reporter,
                        Interests::NODE_INPUT_METRICS,
                        otel_arrow_dfe_engine::testing::test_pipeline_runtime_services(),
                    )
                    .await
            });
            let mut subscriber = base_handle
                .subscribe(
                    SubscriptionMode::Balanced {
                        group: "workers".into(),
                    },
                    SubscriberOptions::default(),
                )
                .expect("topic subscriber should be created");

            let records = PdataArrowRecordSet::new(
                PdataRepresentation::new(
                    PdataRepresentationId::new("test.signalless"),
                    RepresentationVersion::new(1, 0),
                ),
                SignalSet::empty(),
                1,
                std::iter::empty(),
            )
            .expect("valid record set without a signal");
            let upstream_calldata = TestCallData::default();
            exporter_input_tx
                .send(
                    OtapPdata::new_todo_context(OtapPayload::from_pdata_arrow(records))
                        .test_subscribe_to(
                            Interests::ACKS | Interests::NACKS,
                            upstream_calldata.clone().into(),
                            4242,
                        ),
                )
                .expect("failed to send pdata to topic exporter");

            let envelope = match tokio::time::timeout(Duration::from_secs(2), subscriber.recv())
                .await
                .expect("timed out waiting for topic message")
                .expect("topic subscription closed unexpectedly")
            {
                otel_arrow_dfe_engine::topic::RecvItem::Message(env) => env,
                other => panic!("unexpected topic receive item: {other:?}"),
            };
            assert_eq!(envelope.payload.semantic_signals(), SignalSet::empty());
            subscriber
                .nack_with(
                    envelope.id,
                    TopicNack {
                        reason: Arc::from("bundle refused"),
                        permanent: true,
                        cause: NackCause::Refused,
                    },
                )
                .expect("topic nack should succeed");

            let nack = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let msg = pipeline_completion_rx
                        .recv()
                        .await
                        .expect("pipeline-completion channel closed unexpectedly");
                    if let PipelineCompletionMsg::DeliverNack { nack } = msg {
                        break nack;
                    }
                }
            })
            .await
            .expect("timed out waiting for upstream nack control");
            let (node_id, nack) = next_nack(nack).expect("nack should route to the subscriber");
            assert_eq!(node_id, 4242);
            assert_eq!(nack.reason, "bundle refused");
            assert!(nack.permanent);
            assert_eq!(nack.cause, NackCause::Refused);
            assert_eq!(nack.refused.semantic_signals(), SignalSet::empty());
            let got: TestCallData = nack
                .unwind
                .route
                .calldata
                .try_into()
                .expect("nack calldata should parse");
            assert_eq!(got, upstream_calldata);

            exporter_ctrl
                .send(NodeControlMsg::Shutdown {
                    deadline: Instant::now() + Duration::from_secs(1),
                    reason: "test shutdown".to_owned(),
                })
                .await
                .expect("exporter shutdown should be sent");
            let terminal = exporter_task
                .await
                .expect("exporter task should join")
                .expect("exporter should stop cleanly");
            assert!(
                terminal
                    .metrics()
                    .iter()
                    .all(|snapshot| { snapshot.measurement_attribute_value("signal").is_none() }),
                "no per-signal metric may count pdata without a signal"
            );
        });
    }

    /// Scenario: shutdown reaches a topic exporter while one untracked publish
    /// is still waiting for queue space under `queue_on_full: block`.
    /// Guarantees: the exporter stops retrying that publish, nacks the blocked
    /// upstream pdata, and exits promptly.
    #[test]
    fn shutdown_interrupts_blocked_untracked_publish_with_block_policy() {
        let rt = setup_test_runtime();
        rt.block_on(async move {
            let broker = TopicBroker::<OtapPdata>::new();
            let topic_name = otel_arrow_dfe_config::TopicName::parse("ingress")
                .expect("topic name should parse");
            let handle = broker
                .create_in_memory_topic(
                    topic_name.clone(),
                    TopicOptions::Mixed {
                        balanced_capacity: 1,
                        broadcast_capacity: 1,
                        on_lag: TopicBroadcastOnLagPolicy::DropOldest,
                        ack_mode: TopicBroadcastAckMode::First,
                    },
                )
                .expect("topic should be created");

            let topic_set = TopicSet::new("exporter-set");
            _ = topic_set.insert(
                topic_name.clone(),
                PipelineTopicBinding::from(handle.clone()),
            );

            let mut exporter_ctx = create_test_pipeline_context();
            exporter_ctx.set_topic_set(topic_set);

            let exporter_node = test_node("topic_exporter");
            let mut exporter_user_cfg = NodeUserConfig::new_exporter_config(TOPIC_EXPORTER_URN);
            exporter_user_cfg.config = json!({
                "topic": "ingress",
                "queue_on_full": "block"
            });

            let mut exporter = (TOPIC_EXPORTER.create)(
                exporter_ctx,
                exporter_node.clone(),
                Arc::new(exporter_user_cfg),
                &ExporterConfig::new("topic_exporter"),
                &otel_arrow_dfe_engine::capability::registry::Capabilities::empty(),
            )
            .expect("topic exporter should be created");

            let (exporter_input_tx, exporter_input_rx) = create_not_send_channel::<OtapPdata>(8);
            exporter
                .set_pdata_receiver(
                    exporter_node.clone(),
                    PDataReceiver::Local(LocalReceiver::mpsc(exporter_input_rx)),
                )
                .expect("exporter input channel should be wired");

            let exporter_ctrl = exporter.control_sender();
            let (runtime_ctrl_tx, _runtime_ctrl_rx) = runtime_ctrl_msg_channel::<OtapPdata>(32);
            let (pipeline_completion_tx, mut pipeline_completion_rx) =
                pipeline_completion_msg_channel::<OtapPdata>(32);
            let (_metrics_rx, metrics_reporter) = MetricsReporter::create_new_and_receiver(64);
            let exporter_task = tokio::task::spawn_local(async move {
                exporter
                    .start(
                        runtime_ctrl_tx,
                        pipeline_completion_tx,
                        metrics_reporter,
                        Interests::empty(),
                        otel_arrow_dfe_engine::testing::test_pipeline_runtime_services(),
                    )
                    .await
            });

            let _subscriber = handle
                .subscribe(
                    SubscriptionMode::Balanced {
                        group: "workers".into(),
                    },
                    SubscriberOptions::default(),
                )
                .expect("topic subscriber should be created");

            let first_call_data = TestCallData::new_with(1, 1);
            exporter_input_tx
                .send(create_test_pdata().test_subscribe_to(
                    Interests::ACKS | Interests::NACKS,
                    first_call_data.clone().into(),
                    1001,
                ))
                .expect("failed to send first pdata to topic exporter");

            let first_completion = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if let PipelineCompletionMsg::DeliverAck { ack } = pipeline_completion_rx
                        .recv()
                        .await
                        .expect("pipeline-completion channel closed unexpectedly")
                    {
                        break ack;
                    }
                }
            })
            .await
            .expect("timed out waiting for first ack");
            let (node_id, ack) = next_ack(first_completion).expect("ack should be routable");
            assert_eq!(node_id, 1001);
            let got: TestCallData = ack
                .unwind
                .route
                .calldata
                .try_into()
                .expect("ack calldata should parse");
            assert_eq!(got, first_call_data);

            let second_call_data = TestCallData::new_with(2, 2);
            exporter_input_tx
                .send(create_test_pdata().test_subscribe_to(
                    Interests::ACKS | Interests::NACKS,
                    second_call_data.clone().into(),
                    1002,
                ))
                .expect("failed to send second pdata to topic exporter");

            tokio::time::sleep(Duration::from_millis(100)).await;
            exporter_ctrl
                .send(NodeControlMsg::Shutdown {
                    deadline: Instant::now() + Duration::from_secs(1),
                    reason: "test shutdown".to_owned(),
                })
                .await
                .expect("exporter shutdown should be sent");

            let second_completion = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if let PipelineCompletionMsg::DeliverNack { nack } = pipeline_completion_rx
                        .recv()
                        .await
                        .expect("pipeline-completion channel closed unexpectedly")
                    {
                        break nack;
                    }
                }
            })
            .await
            .expect("timed out waiting for second nack");
            let (node_id, nack) = next_nack(second_completion).expect("nack should be routable");
            assert_eq!(node_id, 1002);
            let got: TestCallData = nack
                .unwind
                .route
                .calldata
                .try_into()
                .expect("nack calldata should parse");
            assert_eq!(got, second_call_data);
            assert!(
                nack.reason
                    .contains("topic exporter shutdown before topic admission")
            );

            let terminal = tokio::time::timeout(Duration::from_secs(2), exporter_task)
                .await
                .expect("exporter should exit promptly after shutdown")
                .expect("exporter task should join")
                .expect("exporter should stop cleanly");
            assert_eq!(
                metric_value(
                    terminal.metrics(),
                    "exporter.topic.rejections",
                    "messages",
                    &[("reason", "shutdown")],
                ),
                1
            );
        });
    }

    /// Scenario: shutdown reaches a topic exporter while one untracked publish
    /// is blocked in the topic runtime and a second buffered pdata is force-
    /// drained from the exporter inbox during shutdown.
    /// Guarantees: both non-admitted pdata messages are nacked instead of
    /// panicking the exporter loop, and the exporter exits cleanly.
    #[test]
    fn shutdown_nacks_force_drained_buffered_pdata_while_blocked_publish_is_in_flight() {
        let rt = setup_test_runtime();
        rt.block_on(async move {
            let broker = TopicBroker::<OtapPdata>::new();
            let topic_name = otel_arrow_dfe_config::TopicName::parse("ingress")
                .expect("topic name should parse");
            let handle = broker
                .create_in_memory_topic(
                    topic_name.clone(),
                    TopicOptions::Mixed {
                        balanced_capacity: 1,
                        broadcast_capacity: 1,
                        on_lag: TopicBroadcastOnLagPolicy::DropOldest,
                        ack_mode: TopicBroadcastAckMode::First,
                    },
                )
                .expect("topic should be created");

            let topic_set = TopicSet::new("exporter-set");
            _ = topic_set.insert(
                topic_name.clone(),
                PipelineTopicBinding::from(handle.clone()),
            );

            let mut exporter_ctx = create_test_pipeline_context();
            exporter_ctx.set_topic_set(topic_set);

            let exporter_node = test_node("topic_exporter");
            let mut exporter_user_cfg = NodeUserConfig::new_exporter_config(TOPIC_EXPORTER_URN);
            exporter_user_cfg.config = json!({
                "topic": "ingress",
                "queue_on_full": "block"
            });

            let mut exporter = (TOPIC_EXPORTER.create)(
                exporter_ctx,
                exporter_node.clone(),
                Arc::new(exporter_user_cfg),
                &ExporterConfig::new("topic_exporter"),
                &otel_arrow_dfe_engine::capability::registry::Capabilities::empty(),
            )
            .expect("topic exporter should be created");

            let (exporter_input_tx, exporter_input_rx) = create_not_send_channel::<OtapPdata>(8);
            exporter
                .set_pdata_receiver(
                    exporter_node.clone(),
                    PDataReceiver::Local(LocalReceiver::mpsc(exporter_input_rx)),
                )
                .expect("exporter input channel should be wired");

            let exporter_ctrl = exporter.control_sender();
            let (runtime_ctrl_tx, _runtime_ctrl_rx) = runtime_ctrl_msg_channel::<OtapPdata>(32);
            let (pipeline_completion_tx, mut pipeline_completion_rx) =
                pipeline_completion_msg_channel::<OtapPdata>(32);
            let (_metrics_rx, metrics_reporter) = MetricsReporter::create_new_and_receiver(64);
            let exporter_task = tokio::task::spawn_local(async move {
                exporter
                    .start(
                        runtime_ctrl_tx,
                        pipeline_completion_tx,
                        metrics_reporter,
                        Interests::empty(),
                        otel_arrow_dfe_engine::testing::test_pipeline_runtime_services(),
                    )
                    .await
            });

            let _subscriber = handle
                .subscribe(
                    SubscriptionMode::Balanced {
                        group: "workers".into(),
                    },
                    SubscriberOptions::default(),
                )
                .expect("topic subscriber should be created");

            let first_call_data = TestCallData::new_with(1, 1);
            exporter_input_tx
                .send(create_test_pdata().test_subscribe_to(
                    Interests::ACKS | Interests::NACKS,
                    first_call_data.clone().into(),
                    3001,
                ))
                .expect("failed to send first pdata to topic exporter");

            let first_completion = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if let PipelineCompletionMsg::DeliverAck { ack } = pipeline_completion_rx
                        .recv()
                        .await
                        .expect("pipeline-completion channel closed unexpectedly")
                    {
                        break ack;
                    }
                }
            })
            .await
            .expect("timed out waiting for first ack");
            let (node_id, ack) = next_ack(first_completion).expect("ack should be routable");
            assert_eq!(node_id, 3001);
            let got: TestCallData = ack
                .unwind
                .route
                .calldata
                .try_into()
                .expect("ack calldata should parse");
            assert_eq!(got, first_call_data);

            let second_call_data = TestCallData::new_with(2, 2);
            exporter_input_tx
                .send(create_test_pdata().test_subscribe_to(
                    Interests::ACKS | Interests::NACKS,
                    second_call_data.clone().into(),
                    3002,
                ))
                .expect("failed to send second pdata to topic exporter");

            let third_call_data = TestCallData::new_with(3, 3);
            exporter_input_tx
                .send(create_test_pdata().test_subscribe_to(
                    Interests::ACKS | Interests::NACKS,
                    third_call_data.clone().into(),
                    3003,
                ))
                .expect("failed to send third pdata to topic exporter");

            tokio::time::sleep(Duration::from_millis(100)).await;
            exporter_ctrl
                .send(NodeControlMsg::Shutdown {
                    deadline: Instant::now() + Duration::from_secs(1),
                    reason: "test shutdown".to_owned(),
                })
                .await
                .expect("exporter shutdown should be sent");

            let mut seen = std::collections::HashMap::new();
            while seen.len() < 2 {
                let nack = tokio::time::timeout(Duration::from_secs(2), async {
                    loop {
                        if let PipelineCompletionMsg::DeliverNack { nack } = pipeline_completion_rx
                            .recv()
                            .await
                            .expect("pipeline-completion channel closed unexpectedly")
                        {
                            break nack;
                        }
                    }
                })
                .await
                .expect("timed out waiting for shutdown nacks");
                let (node_id, nack) = next_nack(nack).expect("nack should be routable");
                let got: TestCallData = nack
                    .unwind
                    .route
                    .calldata
                    .try_into()
                    .expect("nack calldata should parse");
                _ = seen.insert(node_id, got);
                assert!(
                    nack.reason
                        .contains("topic exporter shutdown before topic admission")
                );
            }

            assert_eq!(seen.get(&3002), Some(&second_call_data));
            assert_eq!(seen.get(&3003), Some(&third_call_data));

            let exporter_result = tokio::time::timeout(Duration::from_secs(2), exporter_task)
                .await
                .expect("exporter should exit promptly after shutdown")
                .expect("exporter task should join");
            assert!(exporter_result.is_ok(), "exporter should stop cleanly");
        });
    }

    /// Scenario: shutdown reaches a topic exporter while one tracked publish is
    /// already pending downstream outcome and another tracked publish is still
    /// waiting for queue space under `queue_on_full: block`.
    /// Guarantees: shutdown nacks both the in-hand blocked publish and the
    /// already-admitted tracked publish, then exits promptly.
    #[test]
    fn shutdown_interrupts_blocked_tracked_publish_with_block_policy() {
        let rt = setup_test_runtime();
        rt.block_on(async move {
            let broker = TopicBroker::<OtapPdata>::new();
            let topic_name = otel_arrow_dfe_config::TopicName::parse("ingress")
                .expect("topic name should parse");
            let base_handle = broker
                .create_in_memory_topic(
                    topic_name.clone(),
                    TopicOptions::Mixed {
                        balanced_capacity: 1,
                        broadcast_capacity: 1,
                        on_lag: TopicBroadcastOnLagPolicy::DropOldest,
                        ack_mode: TopicBroadcastAckMode::First,
                    },
                )
                .expect("topic should be created");
            let exporter_handle = PipelineTopicBinding::from(base_handle.clone())
                .with_default_ack_propagation_mode(TopicAckPropagationMode::Auto);

            let topic_set = TopicSet::new("exporter-set");
            _ = topic_set.insert(topic_name.clone(), exporter_handle);

            let mut exporter_ctx = create_test_pipeline_context();
            exporter_ctx.set_topic_set(topic_set);

            let exporter_node = test_node("topic_exporter");
            let mut exporter_user_cfg = NodeUserConfig::new_exporter_config(TOPIC_EXPORTER_URN);
            exporter_user_cfg.config = json!({
                "topic": "ingress",
                "queue_on_full": "block"
            });

            let mut exporter = (TOPIC_EXPORTER.create)(
                exporter_ctx,
                exporter_node.clone(),
                Arc::new(exporter_user_cfg),
                &ExporterConfig::new("topic_exporter"),
                &otel_arrow_dfe_engine::capability::registry::Capabilities::empty(),
            )
            .expect("topic exporter should be created");

            let (exporter_input_tx, exporter_input_rx) = create_not_send_channel::<OtapPdata>(8);
            exporter
                .set_pdata_receiver(
                    exporter_node.clone(),
                    PDataReceiver::Local(LocalReceiver::mpsc(exporter_input_rx)),
                )
                .expect("exporter input channel should be wired");

            let exporter_ctrl = exporter.control_sender();
            let (runtime_ctrl_tx, _runtime_ctrl_rx) = runtime_ctrl_msg_channel::<OtapPdata>(32);
            let (pipeline_completion_tx, mut pipeline_completion_rx) =
                pipeline_completion_msg_channel::<OtapPdata>(32);
            let (_metrics_rx, metrics_reporter) = MetricsReporter::create_new_and_receiver(64);
            let exporter_task = tokio::task::spawn_local(async move {
                exporter
                    .start(
                        runtime_ctrl_tx,
                        pipeline_completion_tx,
                        metrics_reporter,
                        Interests::empty(),
                        otel_arrow_dfe_engine::testing::test_pipeline_runtime_services(),
                    )
                    .await
            });

            let _subscriber = base_handle
                .subscribe(
                    SubscriptionMode::Balanced {
                        group: "workers".into(),
                    },
                    SubscriberOptions::default(),
                )
                .expect("topic subscriber should be created");

            let first_call_data = TestCallData::new_with(11, 1);
            exporter_input_tx
                .send(create_test_pdata().test_subscribe_to(
                    Interests::ACKS | Interests::NACKS,
                    first_call_data.clone().into(),
                    2001,
                ))
                .expect("failed to send first pdata to topic exporter");

            tokio::time::sleep(Duration::from_millis(100)).await;

            let second_call_data = TestCallData::new_with(22, 2);
            exporter_input_tx
                .send(create_test_pdata().test_subscribe_to(
                    Interests::ACKS | Interests::NACKS,
                    second_call_data.clone().into(),
                    2002,
                ))
                .expect("failed to send second pdata to topic exporter");

            tokio::time::sleep(Duration::from_millis(100)).await;
            exporter_ctrl
                .send(NodeControlMsg::Shutdown {
                    deadline: Instant::now() + Duration::from_secs(1),
                    reason: "test shutdown".to_owned(),
                })
                .await
                .expect("exporter shutdown should be sent");

            let mut seen_nodes = Vec::new();
            let mut reasons = Vec::new();
            for _ in 0..2 {
                let completion = tokio::time::timeout(Duration::from_secs(2), async {
                    loop {
                        if let PipelineCompletionMsg::DeliverNack { nack } = pipeline_completion_rx
                            .recv()
                            .await
                            .expect("pipeline-completion channel closed unexpectedly")
                        {
                            break nack;
                        }
                    }
                })
                .await
                .expect("timed out waiting for shutdown nacks");
                let (node_id, nack) = next_nack(completion).expect("nack should be routable");
                let got: TestCallData = nack
                    .unwind
                    .route
                    .calldata
                    .try_into()
                    .expect("nack calldata should parse");
                seen_nodes.push((node_id, got));
                reasons.push(nack.reason);
            }
            assert!(seen_nodes.contains(&(2001, first_call_data)));
            assert!(seen_nodes.contains(&(2002, second_call_data)));
            assert!(
                reasons
                    .iter()
                    .any(|reason| reason.contains("topic exporter shutdown before downstream ack"))
            );
            assert!(reasons
                .iter()
                .any(|reason| reason.contains("topic exporter shutdown before topic admission")));

            let exporter_result = tokio::time::timeout(Duration::from_secs(2), exporter_task)
                .await
                .expect("exporter should exit promptly after shutdown")
                .expect("exporter task should join");
            assert!(exporter_result.is_ok(), "exporter should stop cleanly");
        });
    }
}
