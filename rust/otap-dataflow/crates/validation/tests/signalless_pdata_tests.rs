// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! End-to-end tests for pluggable Arrow pdata without a semantic signal.
//!
//! A test receiver, in local and shared variants, sends record sets with an
//! empty signal set, subscribes each one to Acks and Nacks through
//! `AckSlot::subscribe`, and reports every waiter's outcome. It uses
//! `AckRegistry::single`, so neither the receiver nor the routing reads a
//! signal. A scripted exporter acks, nacks or holds each message according to
//! the label carried in the record set's metadata.

use async_trait::async_trait;
use linkme::distributed_slice;
use otel_arrow_dfe_config::context::ContextEntryName;
use otel_arrow_dfe_config::context::transport_headers::{
    TransportHeader, TransportHeaders, ValueKind,
};
use otel_arrow_dfe_config::engine::OtelDataflowSpec;
use otel_arrow_dfe_config::node::NodeUserConfig;
use otel_arrow_dfe_config::observed_state::{ObservedStateSettings, SendPolicy};
use otel_arrow_dfe_config::pipeline::{PipelineConfig, PipelineConfigBuilder, PipelineType};
use otel_arrow_dfe_config::policy::{ChannelCapacityPolicy, TelemetryPolicy};
use otel_arrow_dfe_config::{
    DeployedPipelineKey, PipelineGroupId, PipelineId, SignalSet, TopicName,
};
use otel_arrow_dfe_controller::startup;
use otel_arrow_dfe_core_nodes::exporters::console_exporter::CONSOLE_EXPORTER_URN;
use otel_arrow_dfe_core_nodes::exporters::noop_exporter::NOOP_EXPORTER_URN;
use otel_arrow_dfe_core_nodes::exporters::topic_exporter::TOPIC_EXPORTER_URN;
use otel_arrow_dfe_core_nodes::receivers::topic_receiver::TOPIC_RECEIVER_URN;
use otel_arrow_dfe_engine::config::{ExporterConfig, ReceiverConfig};
use otel_arrow_dfe_engine::context::{ControllerContext, PipelineContext};
use otel_arrow_dfe_engine::control::{
    AckMsg, NackCause, NackMsg, NodeControlMsg, RuntimeControlMsg, RuntimeCtrlMsgSender,
    pipeline_completion_msg_channel, runtime_ctrl_msg_channel,
};
use otel_arrow_dfe_engine::entity_context::set_pipeline_entity_key;
use otel_arrow_dfe_engine::error::Error;
use otel_arrow_dfe_engine::exporter::ExporterWrapper;
use otel_arrow_dfe_engine::local::exporter::{EffectHandler as ExporterEffectHandler, Exporter};
use otel_arrow_dfe_engine::local::receiver as local;
use otel_arrow_dfe_engine::message::{ExporterInbox, Message};
use otel_arrow_dfe_engine::node::NodeId;
use otel_arrow_dfe_engine::receiver::ReceiverWrapper;
use otel_arrow_dfe_engine::runtime_pipeline::RuntimePipeline;
use otel_arrow_dfe_engine::shared::receiver as shared;
use otel_arrow_dfe_engine::terminal_state::TerminalState;
use otel_arrow_dfe_engine::testing::install_test_context_bindings;
use otel_arrow_dfe_engine::testing::receiver::TestRuntime;
use otel_arrow_dfe_engine::topic::{
    PipelineTopicBinding, TopicAckPropagationMode, TopicBroker, TopicOptions, TopicSet,
};
use otel_arrow_dfe_engine::wiring_contract::{
    PdataRepresentationSet, PdataWiringContract, WiringContract,
};
use otel_arrow_dfe_engine::{
    ConsumerEffectHandlerExtension, ExporterFactory, Interests, ProducerEffectHandlerExtension,
    ReceiverFactory,
};
use otel_arrow_dfe_otap::pdata::OtapPdata;
use otel_arrow_dfe_otap::receiver::ack::{
    AckRegistry, AckSlot, AckWaiter, AckWaiterClosed, route_ack_response, route_nack_response,
};
use otel_arrow_dfe_otap::{
    OTAP_EXPORTER_FACTORIES, OTAP_PIPELINE_FACTORY, OTAP_RECEIVER_FACTORIES,
};
use otel_arrow_dfe_pdata::arrow::array::{ArrayRef, Int64Array};
use otel_arrow_dfe_pdata::arrow::datatypes::{DataType, Field, Schema};
use otel_arrow_dfe_pdata::arrow::record_batch::RecordBatch;
use otel_arrow_dfe_pdata::{
    PdataArrowRecordSet, PdataArrowTable, PdataRepresentation, PdataRepresentationId,
    PdataSchemaId, RepresentationVersion, SchemaFingerprint,
};
use otel_arrow_dfe_pdata_codec::{OtapPayload, PdataFormat};
use otel_arrow_dfe_state::store::ObservedStateStore;
use otel_arrow_dfe_telemetry::InternalTelemetrySystem;
use otel_arrow_dfe_telemetry::metrics::MetricSetSnapshot;
use otel_arrow_dfe_telemetry::registry::{EntityKey, TelemetryRegistryHandle};
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::task::Poll;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};

const LOCAL_RECEIVER_URN: &str = "urn:otel:receiver:signalless_test_local";
const SHARED_RECEIVER_URN: &str = "urn:otel:receiver:signalless_test_shared";
const SCRIPTED_EXPORTER_URN: &str = "urn:otel:exporter:signalless_test_scripted";

/// Header the receiver uses to carry a message's routing key.
const ROUTING_KEY_HEADER: &str = "x-route-key";

/// Failure guard for waits on pipeline progress; never reached when the
/// scenario behaves.
const EVENT_TIMEOUT: Duration = Duration::from_secs(30);

const PERMANENT_REASON: &str = "scripted permanent refusal";
const TRANSIENT_REASON: &str = "scripted transient refusal";

fn representation() -> PdataRepresentation {
    PdataRepresentation::new(
        PdataRepresentationId::new("test.signalless"),
        RepresentationVersion::new(1, 0),
    )
}

/// Builds a one-row record set without a semantic signal whose metadata is `label`.
fn signalless_pdata(label: &str) -> OtapPdata {
    let schema = Arc::new(Schema::new(vec![Field::new("row", DataType::Int64, false)]));
    let column: ArrayRef = Arc::new(Int64Array::from(vec![1_i64]));
    let batch = RecordBatch::try_new(schema, vec![column]).expect("valid batch");
    let table = PdataArrowTable::new(
        0,
        PdataSchemaId::new("test.signalless.rows"),
        SchemaFingerprint::new([7; 32]),
        batch,
    )
    .expect("valid table");
    let records = PdataArrowRecordSet::new(representation(), SignalSet::empty(), 1, [table])
        .expect("valid record set")
        .with_metadata(label.as_bytes().to_vec().into())
        .expect("small metadata");
    OtapPdata::new_todo_context(OtapPayload::from_pdata_arrow(records))
}

fn label_of(pdata: &OtapPdata) -> Option<String> {
    let records = pdata.payload_ref().pdata_arrow_ref()?;
    String::from_utf8(records.metadata().to_vec()).ok()
}

/* -------- Per-test fixture shared with the test nodes -------- */

/// Outcome of one receiver waiter.
type WaiterResult = Result<Result<(), NackMsg<OtapPdata>>, AckWaiterClosed>;

/// Something a test node observed.
enum TestEvent {
    /// A receiver waiter completed.
    Outcome { label: String, result: WaiterResult },
    /// The scripted exporter received a message.
    Exported { exporter: String, label: String },
}

/// Channels a test shares with the nodes whose config names its fixture.
#[derive(Clone)]
struct FixtureLinks {
    events: mpsc::UnboundedSender<TestEvent>,
    release: watch::Receiver<bool>,
}

static FIXTURES: LazyLock<Mutex<HashMap<String, FixtureLinks>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn fixture_links(id: &str) -> Option<FixtureLinks> {
    FIXTURES.lock().get(id).cloned()
}

/// Per-test channels, registered under a unique ID until dropped.
struct Fixture {
    id: String,
    events: mpsc::UnboundedReceiver<TestEvent>,
    release: watch::Sender<bool>,
}

impl Fixture {
    fn new(id: &str) -> Self {
        let (events_tx, events) = mpsc::unbounded_channel();
        let (release, release_rx) = watch::channel(false);
        let previous = FIXTURES.lock().insert(
            id.to_owned(),
            FixtureLinks {
                events: events_tx,
                release: release_rx,
            },
        );
        assert!(previous.is_none(), "fixture ID `{id}` must be unique");
        Self {
            id: id.to_owned(),
            events,
            release,
        }
    }

    /// Lets the scripted exporters ack every held message.
    fn release_held(&self) {
        let _ = self.release.send(true);
    }

    async fn next_event(&mut self) -> TestEvent {
        tokio::time::timeout(EVENT_TIMEOUT, self.events.recv())
            .await
            .expect("timed out waiting for a test node event")
            .expect("event channel stays open while the fixture is registered")
    }

    /// Collects `count` waiter outcomes keyed by label.
    async fn outcomes(&mut self, count: usize) -> HashMap<String, WaiterResult> {
        let mut outcomes = HashMap::new();
        while outcomes.len() < count {
            if let TestEvent::Outcome { label, result } = self.next_event().await {
                assert!(
                    outcomes.insert(label.clone(), result).is_none(),
                    "waiter `{label}` completed twice"
                );
            }
        }
        outcomes
    }

    /// Collects `count` exported labels in arrival order, per exporter.
    async fn exported(&mut self, count: usize) -> HashMap<String, Vec<String>> {
        let mut exported: HashMap<String, Vec<String>> = HashMap::new();
        let mut seen = 0;
        while seen < count {
            if let TestEvent::Exported { exporter, label } = self.next_event().await {
                exported.entry(exporter).or_default().push(label);
                seen += 1;
            }
        }
        exported
    }
}

/// Runs `future` on a current-thread runtime for tests driven from a plain thread.
fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("test runtime")
        .block_on(future)
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = FIXTURES.lock().remove(&self.id);
    }
}

/* -------- Test receiver -------- */

#[derive(Debug, Deserialize)]
struct ReceiverMessage {
    label: String,
    #[serde(default)]
    routing_key: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SignallessReceiverConfig {
    fixture: String,
    messages: Vec<ReceiverMessage>,
}

/// Receiver that sends one record set without a semantic signal per configured
/// message and waits for each outcome. It contains no signal-specific code.
struct SignallessReceiver {
    config: SignallessReceiverConfig,
    events: Option<mpsc::UnboundedSender<TestEvent>>,
}

impl SignallessReceiver {
    fn from_config(
        node_config: &NodeUserConfig,
    ) -> Result<Self, otel_arrow_dfe_config::error::Error> {
        let config: SignallessReceiverConfig = serde_json::from_value(node_config.config.clone())
            .map_err(|error| {
            otel_arrow_dfe_config::error::Error::InvalidUserConfig {
                error: error.to_string(),
            }
        })?;
        let events = fixture_links(&config.fixture).map(|links| links.events);
        Ok(Self { config, events })
    }

    fn pdata(message: &ReceiverMessage) -> OtapPdata {
        let pdata = signalless_pdata(&message.label);
        match &message.routing_key {
            Some(key) => {
                let mut headers = TransportHeaders::new();
                headers.push(TransportHeader::new(
                    ContextEntryName::try_from(ROUTING_KEY_HEADER).expect("valid header name"),
                    ValueKind::Text,
                    key.as_bytes(),
                ));
                pdata.with_transport_headers(headers)
            }
            None => pdata,
        }
    }

    fn registry(&self) -> Result<AckRegistry, Error> {
        AckRegistry::single(
            AckSlot::new(self.config.messages.len().max(1)),
            representation(),
        )
        .map_err(|error| Error::InternalError {
            message: error.to_string(),
        })
    }

    fn report(&self, label: String, result: WaiterResult) {
        if let Some(events) = &self.events {
            let _ = events.send(TestEvent::Outcome { label, result });
        }
    }
}

/// Resolves with the first completed waiter, removing it from `waiters`.
async fn next_completed(waiters: &mut Vec<(String, AckWaiter)>) -> (String, WaiterResult) {
    std::future::poll_fn(|cx| {
        for index in 0..waiters.len() {
            if let Poll::Ready(result) = Pin::new(&mut waiters[index].1).poll(cx) {
                let (label, _) = waiters.swap_remove(index);
                return Poll::Ready((label, result));
            }
        }
        Poll::Pending
    })
    .await
}

/// Expands the receiver loop for the local and shared receiver traits, which
/// differ only in their control channel and effect handler types.
macro_rules! signalless_receiver_loop {
    ($self:ident, $ctrl_chan:ident, $effect_handler:ident) => {{
        let registry = $self.registry()?;
        let slot = registry
            .single_slot()
            .expect("single registry has a slot")
            .clone();
        let mut waiters = Vec::new();
        for message in &$self.config.messages {
            let (calldata, waiter) = slot.subscribe().ok_or_else(|| Error::InternalError {
                message: "no free ack slot".to_owned(),
            })?;
            let mut pdata = SignallessReceiver::pdata(message);
            $effect_handler.subscribe_to(Interests::ACKS | Interests::NACKS, calldata, &mut pdata);
            $effect_handler.send_message(pdata).await?;
            waiters.push((message.label.clone(), waiter));
        }

        let mut drain: Option<(Instant, String)> = None;
        loop {
            if let Some((deadline, _)) = &drain
                && waiters.is_empty()
            {
                $effect_handler.notify_receiver_drained().await?;
                return Ok(TerminalState::new(
                    *deadline,
                    Vec::<MetricSetSnapshot>::new(),
                ));
            }
            let drain_deadline = drain.as_ref().map(|(deadline, _)| *deadline);
            tokio::select! {
                biased;

                msg = $ctrl_chan.recv() => match msg? {
                    NodeControlMsg::Ack(ack) => {
                        let _ = route_ack_response(&registry, ack);
                    }
                    NodeControlMsg::Nack(nack) => {
                        let _ = route_nack_response(&registry, nack);
                    }
                    NodeControlMsg::DrainIngress { deadline, reason } => {
                        if Instant::now() >= deadline {
                            registry.force_shutdown(&reason);
                        }
                        drain = Some((deadline, reason));
                    }
                    NodeControlMsg::Shutdown { deadline, reason } => {
                        registry.force_shutdown(&reason);
                        while !waiters.is_empty() {
                            let (label, result) = next_completed(&mut waiters).await;
                            $self.report(label, result);
                        }
                        return Ok(TerminalState::new(deadline, Vec::<MetricSetSnapshot>::new()));
                    }
                    _ => {}
                },

                (label, result) = next_completed(&mut waiters), if !waiters.is_empty() => {
                    $self.report(label, result);
                }

                _ = async {
                    match drain_deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                        None => std::future::pending().await,
                    }
                } => {
                    if let Some((_, reason)) = &drain {
                        registry.force_shutdown(reason);
                    }
                }
            }
        }
    }};
}

#[async_trait(?Send)]
impl local::Receiver<OtapPdata> for SignallessReceiver {
    async fn start(
        self: Box<Self>,
        mut ctrl_chan: local::ControlChannel<OtapPdata>,
        effect_handler: local::EffectHandler<OtapPdata>,
    ) -> Result<TerminalState, Error> {
        signalless_receiver_loop!(self, ctrl_chan, effect_handler)
    }
}

/// Shared variant of [`SignallessReceiver`].
struct SharedSignallessReceiver(SignallessReceiver);

#[async_trait]
impl shared::Receiver<OtapPdata> for SharedSignallessReceiver {
    async fn start(
        self: Box<Self>,
        mut ctrl_chan: shared::ControlChannel<OtapPdata>,
        effect_handler: shared::EffectHandler<OtapPdata>,
    ) -> Result<TerminalState, Error> {
        let receiver = &self.0;
        signalless_receiver_loop!(receiver, ctrl_chan, effect_handler)
    }
}

const SOURCE_WIRING: WiringContract =
    WiringContract::UNRESTRICTED.with_pdata(PdataWiringContract::PLUGGABLE_ARROW_SOURCE);

#[allow(unsafe_code)]
#[distributed_slice(OTAP_RECEIVER_FACTORIES)]
static LOCAL_SIGNALLESS_RECEIVER: ReceiverFactory<OtapPdata> = ReceiverFactory {
    name: LOCAL_RECEIVER_URN,
    create:
        |_pipeline: PipelineContext,
         node: NodeId,
         node_config: Arc<NodeUserConfig>,
         receiver_config: &ReceiverConfig,
         _capabilities: &otel_arrow_dfe_engine::capability::registry::Capabilities| {
            Ok(ReceiverWrapper::local(
                SignallessReceiver::from_config(&node_config)?,
                node,
                node_config,
                receiver_config,
            ))
        },
    context_declarations: None,
    wiring_contract: SOURCE_WIRING,
    validate_config: |_| Ok(()),
};

#[allow(unsafe_code)]
#[distributed_slice(OTAP_RECEIVER_FACTORIES)]
static SHARED_SIGNALLESS_RECEIVER: ReceiverFactory<OtapPdata> = ReceiverFactory {
    name: SHARED_RECEIVER_URN,
    create:
        |_pipeline: PipelineContext,
         node: NodeId,
         node_config: Arc<NodeUserConfig>,
         receiver_config: &ReceiverConfig,
         _capabilities: &otel_arrow_dfe_engine::capability::registry::Capabilities| {
            Ok(ReceiverWrapper::shared(
                SharedSignallessReceiver(SignallessReceiver::from_config(&node_config)?),
                node,
                node_config,
                receiver_config,
            ))
        },
    context_declarations: None,
    wiring_contract: SOURCE_WIRING,
    validate_config: |_| Ok(()),
};

/* -------- Scripted exporter -------- */

/// Exporter that reports every message to its fixture and then acts on its
/// label: `permanent-*` and `transient-*` nack with distinct causes, `hold-*`
/// is acked once the test releases held messages, and anything else is acked.
/// It accepts only pluggable Arrow content at wiring validation.
struct ScriptedExporter {
    name: String,
    links: Option<FixtureLinks>,
}

#[allow(unsafe_code)]
#[distributed_slice(OTAP_EXPORTER_FACTORIES)]
static SCRIPTED_EXPORTER: ExporterFactory<OtapPdata> = ExporterFactory {
    name: SCRIPTED_EXPORTER_URN,
    create:
        |_pipeline: PipelineContext,
         node: NodeId,
         node_config: Arc<NodeUserConfig>,
         exporter_config: &ExporterConfig,
         _capabilities: &otel_arrow_dfe_engine::capability::registry::Capabilities| {
            let field = |name: &str| {
                node_config
                    .config
                    .get(name)
                    .and_then(|value| value.as_str())
                    .unwrap_or_default()
                    .to_owned()
            };
            let exporter = ScriptedExporter {
                name: field("name"),
                links: fixture_links(&field("fixture")),
            };
            Ok(ExporterWrapper::local(
                exporter,
                node,
                node_config,
                exporter_config,
            ))
        },
    context_declarations: None,
    wiring_contract: WiringContract::UNRESTRICTED
        .with_pdata(PdataWiringContract::PLUGGABLE_ARROW_SINK),
    validate_config: |_| Ok(()),
};

#[async_trait(?Send)]
impl Exporter<OtapPdata> for ScriptedExporter {
    async fn start(
        self: Box<Self>,
        mut msg_chan: ExporterInbox<OtapPdata>,
        effect_handler: ExporterEffectHandler<OtapPdata>,
    ) -> Result<TerminalState, Error> {
        let mut release = self.links.as_ref().map(|links| links.release.clone());
        let mut held = Vec::new();
        loop {
            tokio::select! {
                msg = msg_chan.recv() => match msg? {
                    Message::Control(NodeControlMsg::Shutdown { .. }) => break,
                    Message::PData(data) => {
                        let label = label_of(&data).unwrap_or_default();
                        if let Some(links) = &self.links {
                            let _ = links.events.send(TestEvent::Exported {
                                exporter: self.name.clone(),
                                label: label.clone(),
                            });
                        }
                        if label.starts_with("permanent") {
                            effect_handler
                                .notify_nack(NackMsg::new_permanent_with_cause(
                                    PERMANENT_REASON,
                                    data,
                                    NackCause::Refused,
                                ))
                                .await?;
                        } else if label.starts_with("transient") {
                            effect_handler
                                .notify_nack(NackMsg::new_with_cause(
                                    TRANSIENT_REASON,
                                    data,
                                    NackCause::RouteFull,
                                ))
                                .await?;
                        } else if label.starts_with("hold")
                            && !release.as_ref().is_some_and(|release| *release.borrow())
                        {
                            held.push(data);
                        } else {
                            effect_handler.notify_ack(AckMsg::new(data)).await?;
                        }
                    }
                    Message::Control(_) => {}
                },
                released = async {
                    match release.as_mut() {
                        Some(release) => release.wait_for(|released| *released).await.is_ok(),
                        None => std::future::pending().await,
                    }
                }, if !held.is_empty() => {
                    if released {
                        for data in held.drain(..) {
                            effect_handler.notify_ack(AckMsg::new(data)).await?;
                        }
                    }
                }
            }
        }
        Ok(TerminalState::default())
    }
}

/* -------- Pipeline harness -------- */

/// Builds a pipeline the way the controller does: its context carries the
/// topic set, and wiring validation runs before any node is created.
fn build_pipeline(
    registry: &TelemetryRegistryHandle,
    group_id: &PipelineGroupId,
    pipeline_id: &PipelineId,
    core_id: usize,
    config: PipelineConfig,
    topics: Option<TopicSet<OtapPdata>>,
) -> Result<(PipelineContext, EntityKey, RuntimePipeline<OtapPdata>), Error> {
    let controller_ctx = ControllerContext::new(registry.clone());
    let mut pipeline_ctx = controller_ctx.pipeline_context_with(
        group_id.clone(),
        pipeline_id.clone(),
        core_id,
        1,
        core_id,
    );
    install_test_context_bindings(&mut pipeline_ctx, &OTAP_PIPELINE_FACTORY, config.clone())?;
    if let Some(topics) = topics {
        pipeline_ctx.set_topic_set(topics);
    }
    let pipeline_entity_key = pipeline_ctx.register_pipeline_entity();
    let pipeline = OTAP_PIPELINE_FACTORY.build(
        pipeline_ctx.clone(),
        config,
        ChannelCapacityPolicy::default(),
        TelemetryPolicy::default(),
        Default::default(),
        std::collections::BTreeMap::new(),
        None,
        None,
    )?;
    Ok((pipeline_ctx, pipeline_entity_key, pipeline))
}

/// One pipeline running on its own thread until it is shut down.
struct RunningPipeline {
    control: RuntimeCtrlMsgSender<OtapPdata>,
    thread: std::thread::JoinHandle<Result<(), String>>,
}

impl RunningPipeline {
    /// Builds a pipeline on a new thread and returns once every node has
    /// been created, so topic subscriptions made by the factories exist.
    fn start(
        name: &str,
        core_id: usize,
        config: impl FnOnce(&PipelineGroupId, &PipelineId) -> PipelineConfig,
        topics: Option<TopicSet<OtapPdata>>,
    ) -> Self {
        let group_id: PipelineGroupId = "signalless".into();
        let pipeline_id: PipelineId = name.to_owned().into();
        let config = config(&group_id, &pipeline_id);
        let channel_capacity_policy = ChannelCapacityPolicy::default();
        let (control, control_rx) =
            runtime_ctrl_msg_channel(channel_capacity_policy.control.pipeline);
        let control_tx = control.clone();
        let (built_tx, built_rx) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            let telemetry_system = InternalTelemetrySystem::default();
            let registry = telemetry_system.registry();
            let built = build_pipeline(&registry, &group_id, &pipeline_id, core_id, config, topics);
            let (pipeline_ctx, pipeline_entity_key, runtime_pipeline) = match built {
                Ok(built) => {
                    let _ = built_tx.send(Ok(()));
                    built
                }
                Err(error) => {
                    let _ = built_tx.send(Err(error.to_string()));
                    return Err(error.to_string());
                }
            };
            let (completion_tx, completion_rx) =
                pipeline_completion_msg_channel(channel_capacity_policy.control.completion);
            let observed_state_store =
                ObservedStateStore::new(&ObservedStateSettings::default(), registry.clone());
            let pipeline_key = DeployedPipelineKey {
                pipeline_group_id: group_id,
                pipeline_id,
                core_id,
                deployment_generation: 0,
            };
            let _pipeline_entity_guard =
                set_pipeline_entity_key(pipeline_ctx.metrics_registry(), pipeline_entity_key);
            let (_memory_pressure_tx, memory_pressure_rx) = watch::channel(
                otel_arrow_dfe_engine::memory_limiter::MemoryPressureChanged::initial(),
            );
            runtime_pipeline
                .run_forever(
                    pipeline_key,
                    pipeline_ctx,
                    observed_state_store.reporter(SendPolicy::default()),
                    telemetry_system.reporter(),
                    Duration::from_secs(1),
                    memory_pressure_rx,
                    control_tx,
                    control_rx,
                    completion_tx,
                    completion_rx,
                )
                .map(|_| ())
                .map_err(|error| error.to_string())
        });
        match built_rx.recv() {
            Ok(Ok(())) => {}
            Ok(Err(error)) => panic!("pipeline `{name}` failed to build: {error}"),
            Err(_) => panic!(
                "pipeline `{name}` thread exited before building: {:?}",
                thread.join()
            ),
        }
        Self { control, thread }
    }

    /// Requests a graceful shutdown and checks that the pipeline stopped cleanly.
    fn shutdown(self) {
        let Self { control, thread } = self;
        control
            .try_send(RuntimeControlMsg::Shutdown {
                deadline: Instant::now() + EVENT_TIMEOUT,
                reason: "test complete".to_owned(),
            })
            .expect("shutdown request is accepted");
        // The pipeline controller stops once every control sender is gone.
        drop(control);
        let result = thread.join().expect("pipeline thread does not panic");
        assert!(result.is_ok(), "pipeline stopped with an error: {result:?}");
    }
}

fn receiver_urn(shared: bool) -> &'static str {
    if shared {
        SHARED_RECEIVER_URN
    } else {
        LOCAL_RECEIVER_URN
    }
}

fn receiver_config(fixture: &str, messages: &[(&str, Option<&str>)]) -> serde_json::Value {
    let messages: Vec<_> = messages
        .iter()
        .map(|(label, key)| json!({"label": label, "routing_key": key}))
        .collect();
    json!({"fixture": fixture, "messages": messages})
}

fn scripted_exporter_config(fixture: &str, name: &str) -> serde_json::Value {
    json!({"fixture": fixture, "name": name})
}

/// Builds `receiver -> exporter`.
fn direct_pipeline(
    receiver_urn: &'static str,
    receiver_config: serde_json::Value,
    exporter_urn: &'static str,
    exporter_config: Option<serde_json::Value>,
) -> impl FnOnce(&PipelineGroupId, &PipelineId) -> PipelineConfig {
    move |group_id, pipeline_id| {
        PipelineConfigBuilder::new()
            .add_receiver("receiver", receiver_urn, Some(receiver_config))
            .add_exporter("exporter", exporter_urn, exporter_config)
            .one_of("receiver", ["exporter"])
            .build(PipelineType::Otap, group_id.clone(), pipeline_id.clone())
            .expect("pipeline config builds")
    }
}

fn assert_ack(outcomes: &HashMap<String, WaiterResult>, label: &str) {
    assert!(
        matches!(outcomes.get(label), Some(Ok(Ok(())))),
        "waiter `{label}` must be acked"
    );
}

/// Checks a Nack that reached a waiter: reason, permanence and cause as sent
/// by the exporter, and a refused payload of the receiver's representation
/// without a semantic signal.
fn assert_nack(
    outcomes: &HashMap<String, WaiterResult>,
    label: &str,
    reason: &str,
    permanent: bool,
    cause: NackCause,
) {
    let Some(Ok(Err(nack))) = outcomes.get(label) else {
        panic!("waiter `{label}` must be nacked");
    };
    assert_eq!(nack.reason, reason);
    assert_eq!(nack.permanent, permanent);
    assert_eq!(nack.cause, cause);
    let refused = nack.refused.payload_ref();
    assert_eq!(refused.format(), PdataFormat::PluggableArrow);
    assert_eq!(refused.representation(), representation());
    assert_eq!(refused.semantic_signals(), SignalSet::empty());
}

/* -------- Tests: receiver -> exporter -------- */

fn run_direct_ack(shared: bool) {
    let fixture_id = format!("direct-ack-{shared}");
    let mut fixture = Fixture::new(&fixture_id);
    let pipeline = RunningPipeline::start(
        &fixture_id,
        0,
        direct_pipeline(
            receiver_urn(shared),
            receiver_config(&fixture_id, &[("ack-0", None), ("ack-1", None)]),
            NOOP_EXPORTER_URN,
            None,
        ),
        None,
    );
    let outcomes = block_on(fixture.outcomes(2));
    pipeline.shutdown();
    assert_ack(&outcomes, "ack-0");
    assert_ack(&outcomes, "ack-1");
}

fn run_direct_nacks(shared: bool) {
    let fixture_id = format!("direct-nacks-{shared}");
    let mut fixture = Fixture::new(&fixture_id);
    let pipeline = RunningPipeline::start(
        &fixture_id,
        0,
        direct_pipeline(
            receiver_urn(shared),
            receiver_config(&fixture_id, &[("permanent-0", None), ("transient-0", None)]),
            SCRIPTED_EXPORTER_URN,
            None,
        ),
        None,
    );
    let outcomes = block_on(fixture.outcomes(2));
    pipeline.shutdown();
    assert_nack(
        &outcomes,
        "permanent-0",
        PERMANENT_REASON,
        true,
        NackCause::Refused,
    );
    assert_nack(
        &outcomes,
        "transient-0",
        TRANSIENT_REASON,
        false,
        NackCause::RouteFull,
    );
}

/// Scenario: a local receiver sends two record sets without a semantic signal,
/// subscribed to Acks and Nacks, straight to the noop exporter.
/// Guarantees: both waiters complete with an Ack routed by call data alone.
#[test]
fn local_receiver_to_noop_exporter_acks_signalless_pdata() {
    run_direct_ack(false);
}

/// Scenario: a shared receiver sends two record sets without a semantic
/// signal, subscribed to Acks and Nacks, straight to the noop exporter.
/// Guarantees: both waiters complete with an Ack routed by call data alone.
#[test]
fn shared_receiver_to_noop_exporter_acks_signalless_pdata() {
    run_direct_ack(true);
}

/// Scenario: a local receiver sends record sets without a semantic signal to
/// an exporter that nacks one permanently and one transiently, each with a
/// cause.
/// Guarantees: each waiter gets its Nack with reason, permanence and cause
/// unchanged, and the refused payload keeps its representation and empty
/// signal set.
#[test]
fn local_receiver_waiters_get_permanent_and_transient_nacks() {
    run_direct_nacks(false);
}

/// Scenario: a shared receiver sends record sets without a semantic signal to
/// an exporter that nacks one permanently and one transiently, each with a
/// cause.
/// Guarantees: each waiter gets its Nack with reason, permanence and cause
/// unchanged, and the refused payload keeps its representation and empty
/// signal set.
#[test]
fn shared_receiver_waiters_get_permanent_and_transient_nacks() {
    run_direct_nacks(true);
}

/* -------- Tests: receiver -> topic -> exporter -------- */

const TOPIC: &str = "signalless";

/// Creates one in-memory topic carrying `representations`, bound with Ack and
/// Nack propagation, that producer and consumer pipelines share.
fn topic_set(
    options: TopicOptions,
    representations: PdataRepresentationSet,
) -> (TopicBroker<OtapPdata>, TopicSet<OtapPdata>) {
    let broker = TopicBroker::new();
    let name = TopicName::parse(TOPIC).expect("valid topic name");
    let handle = broker
        .create_in_memory_topic(name.clone(), options)
        .expect("topic is created");
    let topics = TopicSet::new("signalless");
    _ = topics.insert(
        name,
        PipelineTopicBinding::new(handle)
            .with_default_ack_propagation_mode(TopicAckPropagationMode::Auto)
            .with_representations(representations),
    );
    (broker, topics)
}

/// Builds `receiver -> topic exporter`.
fn producer_pipeline(
    receiver_urn: &'static str,
    receiver_config: serde_json::Value,
    exporter_config: serde_json::Value,
) -> impl FnOnce(&PipelineGroupId, &PipelineId) -> PipelineConfig {
    direct_pipeline(
        receiver_urn,
        receiver_config,
        TOPIC_EXPORTER_URN,
        Some(exporter_config),
    )
}

/// Builds `topic receiver -> exporter` in the `workers` consumer group.
fn consumer_pipeline(
    exporter_urn: &'static str,
    exporter_config: Option<serde_json::Value>,
) -> impl FnOnce(&PipelineGroupId, &PipelineId) -> PipelineConfig {
    direct_pipeline(
        TOPIC_RECEIVER_URN,
        json!({"topic": TOPIC, "subscription": {"mode": "balanced", "group": "workers"}}),
        exporter_urn,
        exporter_config,
    )
}

fn run_topic_ack(shared: bool) {
    let fixture_id = format!("topic-ack-{shared}");
    let mut fixture = Fixture::new(&fixture_id);
    let (_broker, topics) = topic_set(
        TopicOptions::BalancedOnly { capacity: 16 },
        PdataRepresentationSet::PLUGGABLE_ARROW,
    );
    // The consumer subscribes while it is built, before anything is published.
    let consumer = RunningPipeline::start(
        &format!("{fixture_id}-consumer"),
        1,
        consumer_pipeline(NOOP_EXPORTER_URN, None),
        Some(topics.clone()),
    );
    let producer = RunningPipeline::start(
        &format!("{fixture_id}-producer"),
        0,
        producer_pipeline(
            receiver_urn(shared),
            receiver_config(&fixture_id, &[("ack-0", None), ("ack-1", None)]),
            json!({"topic": TOPIC}),
        ),
        Some(topics),
    );
    let outcomes = block_on(fixture.outcomes(2));
    producer.shutdown();
    consumer.shutdown();
    assert_ack(&outcomes, "ack-0");
    assert_ack(&outcomes, "ack-1");
}

fn run_topic_nacks(shared: bool) {
    let fixture_id = format!("topic-nacks-{shared}");
    let mut fixture = Fixture::new(&fixture_id);
    let (_broker, topics) = topic_set(
        TopicOptions::BalancedOnly { capacity: 16 },
        PdataRepresentationSet::PLUGGABLE_ARROW,
    );
    let consumer = RunningPipeline::start(
        &format!("{fixture_id}-consumer"),
        1,
        consumer_pipeline(
            SCRIPTED_EXPORTER_URN,
            Some(scripted_exporter_config(&fixture_id, "consumer")),
        ),
        Some(topics.clone()),
    );
    let producer = RunningPipeline::start(
        &format!("{fixture_id}-producer"),
        0,
        producer_pipeline(
            receiver_urn(shared),
            receiver_config(&fixture_id, &[("permanent-0", None), ("transient-0", None)]),
            json!({"topic": TOPIC}),
        ),
        Some(topics),
    );
    let outcomes = block_on(fixture.outcomes(2));
    producer.shutdown();
    consumer.shutdown();
    assert_nack(
        &outcomes,
        "permanent-0",
        PERMANENT_REASON,
        true,
        NackCause::Refused,
    );
    assert_nack(
        &outcomes,
        "transient-0",
        TRANSIENT_REASON,
        false,
        NackCause::RouteFull,
    );
}

/// Scenario: a local receiver sends record sets without a semantic signal,
/// subscribed to Acks and Nacks, through a topic exporter and a topic receiver
/// in another pipeline to the noop exporter.
/// Guarantees: the topic publishes and delivers them, and each Ack returns
/// across the topic to the receiver's waiter.
#[test]
fn local_receiver_through_topic_to_noop_exporter_acks_signalless_pdata() {
    run_topic_ack(false);
}

/// Scenario: a shared receiver sends record sets without a semantic signal,
/// subscribed to Acks and Nacks, through a topic exporter and a topic receiver
/// in another pipeline to the noop exporter.
/// Guarantees: the topic publishes and delivers them, and each Ack returns
/// across the topic to the receiver's waiter.
#[test]
fn shared_receiver_through_topic_to_noop_exporter_acks_signalless_pdata() {
    run_topic_ack(true);
}

/// Scenario: a local receiver sends record sets without a semantic signal
/// through a topic to an exporter in another pipeline that nacks one
/// permanently and one transiently, each with a cause.
/// Guarantees: each Nack returns across the topic to its waiter with reason,
/// permanence and cause unchanged.
#[test]
fn local_receiver_through_topic_gets_permanent_and_transient_nacks() {
    run_topic_nacks(false);
}

/// Scenario: a shared receiver sends record sets without a semantic signal
/// through a topic to an exporter in another pipeline that nacks one
/// permanently and one transiently, each with a cause.
/// Guarantees: each Nack returns across the topic to its waiter with reason,
/// permanence and cause unchanged.
#[test]
fn shared_receiver_through_topic_gets_permanent_and_transient_nacks() {
    run_topic_nacks(true);
}

/// Scenario: a receiver publishes four record sets without a semantic signal
/// for routing key `a`, then four for key `b`, through a key-routed balanced
/// topic consumed by two pipelines. The consumers hold every message until
/// all eight have arrived, then ack them.
/// Guarantees: each key's messages reach one consumer in publish order, the
/// second key goes to the other consumer because the first is at its load
/// cap, and every Ack returns to the publishing receiver's waiter.
#[test]
fn keyed_topic_keeps_signalless_keys_sticky_and_returns_acks() {
    const PER_KEY: usize = 4;
    let fixture_id = "keyed-topic";
    let mut fixture = Fixture::new(fixture_id);
    let (_broker, topics) = topic_set(
        TopicOptions::KeyedBalanced {
            capacity: 16,
            load_factor_percent: 125,
        },
        PdataRepresentationSet::PLUGGABLE_ARROW,
    );
    let consumers: Vec<_> = (0..2)
        .map(|index| {
            RunningPipeline::start(
                &format!("{fixture_id}-consumer-{index}"),
                index + 1,
                consumer_pipeline(
                    SCRIPTED_EXPORTER_URN,
                    Some(scripted_exporter_config(
                        fixture_id,
                        &format!("consumer-{index}"),
                    )),
                ),
                Some(topics.clone()),
            )
        })
        .collect();

    let labels = |key: &str| -> Vec<String> {
        (0..PER_KEY)
            .map(|seq| format!("hold-{key}-{seq}"))
            .collect()
    };
    let (labels_a, labels_b) = (labels("a"), labels("b"));
    let messages: Vec<(&str, Option<&str>)> = labels_a
        .iter()
        .map(|label| (label.as_str(), Some("a")))
        .chain(labels_b.iter().map(|label| (label.as_str(), Some("b"))))
        .collect();
    let producer = RunningPipeline::start(
        &format!("{fixture_id}-producer"),
        0,
        producer_pipeline(
            LOCAL_RECEIVER_URN,
            receiver_config(fixture_id, &messages),
            json!({"topic": TOPIC, "routing_key_from_transport_header": ROUTING_KEY_HEADER}),
        ),
        Some(topics),
    );

    let exported = block_on(fixture.exported(2 * PER_KEY));
    fixture.release_held();
    let outcomes = block_on(fixture.outcomes(2 * PER_KEY));
    producer.shutdown();
    for consumer in consumers {
        consumer.shutdown();
    }

    let received: Vec<&Vec<String>> = exported.values().collect();
    assert!(
        received.len() == 2
            && ((received[0] == &labels_a && received[1] == &labels_b)
                || (received[0] == &labels_b && received[1] == &labels_a)),
        "each key must stay on one consumer in publish order and the keys \
         must be spread: {exported:?}"
    );
    for label in labels_a.iter().chain(&labels_b) {
        assert_ack(&outcomes, label);
    }
}

/* -------- Tests: topic representations at startup -------- */

const PRODUCER_YAML: &str = r#"
      producer:
        nodes:
          source:
            type: "urn:otel:receiver:signalless_test_local"
            config: {fixture: unused, messages: []}
          publish:
            type: "urn:otel:exporter:topic"
            config: {topic: signalless}
        connections:
          - from: source
            to: publish
"#;

/// YAML for a pipeline `consumer` of group `g`: `topic receiver -> sink`.
fn consumer_yaml(sink_urn: &str) -> String {
    format!(
        r#"
      consumer:
        nodes:
          subscribe:
            type: "urn:otel:receiver:topic"
            config: {{topic: signalless, subscription: {{mode: balanced, group: workers}}}}
          sink:
            type: "{sink_urn}"
            config: {{}}
        connections:
          - from: subscribe
            to: sink
"#
    )
}

/// Runs controller startup validation for one global topic declared with
/// `topic_yaml` and the pipelines of group `g`.
fn validate_engine(topic_yaml: &str, pipelines: &str) -> Result<(), Box<dyn std::error::Error>> {
    let spec = OtelDataflowSpec::from_yaml(&format!(
        "version: otel_dataflow/v1\ntopics:\n  {TOPIC}: {topic_yaml}\ngroups:\n  g:\n    pipelines:{pipelines}"
    ))
    .expect("engine config parses");
    startup::validate_engine_components(&spec, &OTAP_PIPELINE_FACTORY)
}

/// Builds one pipeline of group `g` against `topics` without running it.
fn build_with_topics(
    pipeline_id: &str,
    config: impl FnOnce(&PipelineGroupId, &PipelineId) -> PipelineConfig,
    topics: TopicSet<OtapPdata>,
) -> Result<(), Error> {
    let group_id: PipelineGroupId = "g".into();
    let pipeline_id: PipelineId = pipeline_id.to_owned().into();
    let config = config(&group_id, &pipeline_id);
    let registry = InternalTelemetrySystem::default().registry();
    build_pipeline(&registry, &group_id, &pipeline_id, 0, config, Some(topics)).map(|_| ())
}

/// Asserts that startup rejected `node` because pluggable Arrow content can
/// reach it while it accepts only `accepted`.
fn assert_rejects_pluggable(error: &Error, node: &str, accepted: PdataRepresentationSet) {
    match error {
        Error::IncompatiblePdataWiring {
            node: rejected,
            incoming,
            accepted: rejected_accepts,
        } => {
            assert_eq!(rejected.as_ref(), node);
            assert_eq!(*incoming, PdataRepresentationSet::PLUGGABLE_ARROW);
            assert_eq!(*rejected_accepts, accepted);
        }
        other => panic!("expected incompatible wiring at `{node}`, got {other:?}"),
    }
}

fn static_error(result: Result<(), Box<dyn std::error::Error>>) -> Error {
    let error = result.expect_err("startup validation must fail");
    match error.downcast::<Error>() {
        Ok(error) => *error,
        Err(other) => panic!("expected an engine error, got {other}"),
    }
}

/// Scenario: a topic declared without `representations` is published to by a
/// receiver that produces pluggable Arrow record sets; controller startup
/// validation checks the engine configuration and the engine builds the
/// pipeline against a topic binding with default settings.
/// Guarantees: both reject the topic exporter with an incompatible-wiring
/// error before any node runs, so an undeclared topic stays standard-only.
#[test]
fn standard_topic_rejects_pluggable_publisher_at_startup() {
    assert_rejects_pluggable(
        &static_error(validate_engine("{}", PRODUCER_YAML)),
        "publish",
        PdataRepresentationSet::STANDARD,
    );

    let broker = TopicBroker::<OtapPdata>::new();
    let name = TopicName::parse(TOPIC).expect("valid topic name");
    let handle = broker
        .create_in_memory_topic(name.clone(), TopicOptions::BalancedOnly { capacity: 16 })
        .expect("topic is created");
    let topics = TopicSet::new("signalless");
    _ = topics.insert(name, PipelineTopicBinding::new(handle));
    let error = build_with_topics(
        "producer",
        producer_pipeline(
            LOCAL_RECEIVER_URN,
            receiver_config("unused", &[]),
            json!({"topic": TOPIC}),
        ),
        topics,
    )
    .expect_err("build must fail");
    assert_rejects_pluggable(&error, "exporter", PdataRepresentationSet::STANDARD);
}

/// Scenario: a topic declared `pluggable_arrow` carries record sets from a
/// pluggable Arrow receiver to a topic receiver followed by an exporter that
/// accepts only pluggable Arrow content.
/// Guarantees: controller startup validation and pipeline build accept both
/// the publishing and the consuming pipeline.
#[test]
fn pluggable_topic_accepts_pluggable_only_node_after_receiver() {
    let pipelines = format!("{PRODUCER_YAML}{}", consumer_yaml(SCRIPTED_EXPORTER_URN));
    validate_engine("{representations: pluggable_arrow}", &pipelines)
        .expect("startup validation accepts the pipelines");

    let (_broker, topics) = topic_set(
        TopicOptions::BalancedOnly { capacity: 16 },
        PdataRepresentationSet::PLUGGABLE_ARROW,
    );
    build_with_topics(
        "consumer",
        consumer_pipeline(SCRIPTED_EXPORTER_URN, None),
        topics.clone(),
    )
    .expect("the consumer builds");
    build_with_topics(
        "producer",
        producer_pipeline(
            LOCAL_RECEIVER_URN,
            receiver_config("unused", &[]),
            json!({"topic": TOPIC}),
        ),
        topics,
    )
    .expect("the producer builds");
}

/// Scenario: a topic declared `pluggable_arrow` is consumed by a topic
/// receiver followed by the standard-only console exporter.
/// Guarantees: controller startup validation and pipeline build reject the
/// console exporter with an incompatible-wiring error instead of letting
/// pluggable Arrow content reach it.
#[test]
fn pluggable_topic_rejects_standard_only_node_after_receiver_at_startup() {
    let pipelines = format!("{PRODUCER_YAML}{}", consumer_yaml(CONSOLE_EXPORTER_URN));
    assert_rejects_pluggable(
        &static_error(validate_engine(
            "{representations: pluggable_arrow}",
            &pipelines,
        )),
        "sink",
        PdataRepresentationSet::STANDARD,
    );

    let (_broker, topics) = topic_set(
        TopicOptions::BalancedOnly { capacity: 16 },
        PdataRepresentationSet::PLUGGABLE_ARROW,
    );
    let error = build_with_topics(
        "consumer",
        consumer_pipeline(CONSOLE_EXPORTER_URN, Some(json!({}))),
        topics,
    )
    .expect_err("build must fail");
    assert_rejects_pluggable(&error, "exporter", PdataRepresentationSet::STANDARD);
}

/* -------- Tests: receiver drain and shutdown -------- */

/// How the receiver is stopped while its waiter is outstanding.
#[derive(Clone, Copy, Debug)]
enum Stop {
    /// `DrainIngress` whose deadline has already passed.
    DrainDeadline,
    /// `Shutdown`.
    Shutdown,
}

fn run_stop_with_outstanding_waiter(shared: bool, stop: Stop) {
    let fixture_id = format!("stop-{shared}-{stop:?}");
    let mut fixture = Fixture::new(&fixture_id);
    let mut node_config = NodeUserConfig::new_receiver_config(receiver_urn(shared));
    node_config.config = receiver_config(&fixture_id, &[("held-0", None)]);
    let node_config = Arc::new(node_config);
    let receiver_config = ReceiverConfig::new("receiver");
    let node = otel_arrow_dfe_engine::testing::test_node("receiver");
    let receiver = if shared {
        ReceiverWrapper::shared(
            SharedSignallessReceiver(
                SignallessReceiver::from_config(&node_config).expect("valid config"),
            ),
            node,
            node_config,
            &receiver_config,
        )
    } else {
        ReceiverWrapper::local(
            SignallessReceiver::from_config(&node_config).expect("valid config"),
            node,
            node_config,
            &receiver_config,
        )
    };

    let reason = format!("{stop:?} with an outstanding waiter");
    let control_reason = reason.clone();
    let outcomes = TestRuntime::new()
        .set_receiver(receiver)
        .run_test(|_| async {})
        .run_validation_concurrent(move |mut context| async move {
            // The receiver has subscribed and sent the message; nothing acks it.
            let sent = context.recv().await.expect("receiver sends its message");
            assert_eq!(label_of(&sent).as_deref(), Some("held-0"));
            let message = match stop {
                Stop::DrainDeadline => NodeControlMsg::DrainIngress {
                    deadline: Instant::now(),
                    reason: control_reason,
                },
                Stop::Shutdown => NodeControlMsg::Shutdown {
                    deadline: Instant::now() + EVENT_TIMEOUT,
                    reason: control_reason,
                },
            };
            context
                .send_control_msg(message)
                .await
                .expect("stop message is delivered");
            fixture.outcomes(1).await
        });
    let Some(Ok(Err(nack))) = outcomes.get("held-0") else {
        panic!("the outstanding waiter must be nacked");
    };
    assert_eq!(nack.reason, reason);
    let refused = nack.refused.payload_ref();
    assert_eq!(refused.format(), PdataFormat::PluggableArrow);
    assert_eq!(refused.representation(), representation());
    assert_eq!(refused.semantic_signals(), SignalSet::empty());
}

/// Scenario: a local receiver gets `DrainIngress` with an expired deadline
/// while its waiter for a record set without a semantic signal is outstanding.
/// Guarantees: the waiter fails with the drain reason and a refused payload of
/// the receiver's representation with no signal; none is fabricated.
#[test]
fn local_receiver_drain_deadline_fails_signalless_waiter() {
    run_stop_with_outstanding_waiter(false, Stop::DrainDeadline);
}

/// Scenario: a shared receiver gets `DrainIngress` with an expired deadline
/// while its waiter for a record set without a semantic signal is outstanding.
/// Guarantees: the waiter fails with the drain reason and a refused payload of
/// the receiver's representation with no signal; none is fabricated.
#[test]
fn shared_receiver_drain_deadline_fails_signalless_waiter() {
    run_stop_with_outstanding_waiter(true, Stop::DrainDeadline);
}

/// Scenario: a local receiver is shut down while its waiter for a record set
/// without a semantic signal is outstanding.
/// Guarantees: the waiter fails with the shutdown reason and a refused payload
/// of the receiver's representation with no signal; none is fabricated.
#[test]
fn local_receiver_shutdown_fails_signalless_waiter() {
    run_stop_with_outstanding_waiter(false, Stop::Shutdown);
}

/// Scenario: a shared receiver is shut down while its waiter for a record set
/// without a semantic signal is outstanding.
/// Guarantees: the waiter fails with the shutdown reason and a refused payload
/// of the receiver's representation with no signal; none is fabricated.
#[test]
fn shared_receiver_shutdown_fails_signalless_waiter() {
    run_stop_with_outstanding_waiter(true, Stop::Shutdown);
}
