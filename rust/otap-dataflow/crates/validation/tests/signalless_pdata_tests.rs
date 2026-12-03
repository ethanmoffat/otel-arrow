// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! End-to-end tests for pluggable Arrow pdata without a semantic signal.
//!
//! A test receiver, in local and shared variants, sends record sets with an
//! empty signal set, subscribes each one to Acks and Nacks through
//! `AckSlot::subscribe`, and reports every waiter's outcome. It uses
//! `AckRegistry::single`, so neither the receiver nor the routing reads a
//! signal. A scripted exporter acks or nacks each message according to the
//! label carried in the record set's metadata.

use async_trait::async_trait;
use linkme::distributed_slice;
use otel_arrow_dfe_config::context::ContextEntryName;
use otel_arrow_dfe_config::context::transport_headers::{
    TransportHeader, TransportHeaders, ValueKind,
};
use otel_arrow_dfe_config::node::NodeUserConfig;
use otel_arrow_dfe_config::observed_state::{ObservedStateSettings, SendPolicy};
use otel_arrow_dfe_config::pipeline::{PipelineConfig, PipelineConfigBuilder, PipelineType};
use otel_arrow_dfe_config::policy::{ChannelCapacityPolicy, TelemetryPolicy};
use otel_arrow_dfe_config::{DeployedPipelineKey, PipelineGroupId, PipelineId, SignalSet};
use otel_arrow_dfe_core_nodes::exporters::noop_exporter::NOOP_EXPORTER_URN;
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
use otel_arrow_dfe_engine::shared::receiver as shared;
use otel_arrow_dfe_engine::terminal_state::TerminalState;
use otel_arrow_dfe_engine::testing::install_test_context_bindings;
use otel_arrow_dfe_engine::testing::receiver::TestRuntime;
use otel_arrow_dfe_engine::topic::TopicSet;
use otel_arrow_dfe_engine::wiring_contract::{PdataWiringContract, WiringContract};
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
}

/// Channels a test shares with the nodes whose config names its fixture.
#[derive(Clone)]
struct FixtureLinks {
    events: mpsc::UnboundedSender<TestEvent>,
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
}

impl Fixture {
    fn new(id: &str) -> Self {
        let (events_tx, events) = mpsc::unbounded_channel();
        let previous = FIXTURES
            .lock()
            .insert(id.to_owned(), FixtureLinks { events: events_tx });
        assert!(previous.is_none(), "fixture ID `{id}` must be unique");
        Self {
            id: id.to_owned(),
            events,
        }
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
            let TestEvent::Outcome { label, result } = self.next_event().await;
            assert!(
                outcomes.insert(label.clone(), result).is_none(),
                "waiter `{label}` completed twice"
            );
        }
        outcomes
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

/// Exporter that acts on each message's label: `permanent-*` and
/// `transient-*` nack with distinct causes, and anything else is acked.
struct ScriptedExporter;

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
            Ok(ExporterWrapper::local(
                ScriptedExporter,
                node,
                node_config,
                exporter_config,
            ))
        },
    context_declarations: None,
    wiring_contract: WiringContract::UNRESTRICTED.with_pdata(PdataWiringContract::ACCEPT_ALL),
    validate_config: |_| Ok(()),
};

#[async_trait(?Send)]
impl Exporter<OtapPdata> for ScriptedExporter {
    async fn start(
        self: Box<Self>,
        mut msg_chan: ExporterInbox<OtapPdata>,
        effect_handler: ExporterEffectHandler<OtapPdata>,
    ) -> Result<TerminalState, Error> {
        loop {
            match msg_chan.recv().await? {
                Message::Control(NodeControlMsg::Shutdown { .. }) => break,
                Message::PData(data) => {
                    let label = label_of(&data).unwrap_or_default();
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
                    } else {
                        effect_handler.notify_ack(AckMsg::new(data)).await?;
                    }
                }
                Message::Control(_) => {}
            }
        }
        Ok(TerminalState::default())
    }
}

/* -------- Pipeline harness -------- */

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
            let controller_ctx = ControllerContext::new(registry.clone());
            let mut pipeline_ctx = controller_ctx.pipeline_context_with(
                group_id.clone(),
                pipeline_id.clone(),
                core_id,
                1,
                core_id,
            );
            install_test_context_bindings(
                &mut pipeline_ctx,
                &OTAP_PIPELINE_FACTORY,
                config.clone(),
            )
            .map_err(|error| error.to_string())?;
            if let Some(topics) = topics {
                pipeline_ctx.set_topic_set(topics);
            }
            let pipeline_entity_key = pipeline_ctx.register_pipeline_entity();
            let built = OTAP_PIPELINE_FACTORY.build(
                pipeline_ctx.clone(),
                config,
                channel_capacity_policy.clone(),
                TelemetryPolicy::default(),
                Default::default(),
                std::collections::BTreeMap::new(),
                None,
                None,
            );
            let runtime_pipeline = match built {
                Ok(pipeline) => {
                    let _ = built_tx.send(Ok(()));
                    pipeline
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
