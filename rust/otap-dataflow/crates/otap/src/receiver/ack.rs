// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Transport-independent request subscriptions and ACK/NACK routing.
//!
//! A receiver that waits for the outcome of the pdata it sends allocates a
//! subscription with [`AckSlot::subscribe`], subscribes the pdata with the
//! returned call data, and awaits the [`AckWaiter`]. Its control loop routes
//! each `Ack` and `Nack` back with [`route_ack_response`] and
//! [`route_nack_response`], and fails outstanding waiters with
//! [`AckRegistry::force_shutdown`] on shutdown or at a `DrainIngress`
//! deadline.
//!
//! The OTLP receiver serves one service per signal and keeps one subscription
//! map per signal. A receiver whose pdata may carry no semantic signal uses
//! [`AckRegistry::single`], which routes by call data alone.

use crate::accessory::slots::{Key as SlotKey, State as SlotsState};
use crate::pdata::OtapPdata;
use otel_arrow_dfe_config::{SignalSet, SignalType};
use otel_arrow_dfe_engine::control::{AckMsg, CallData, NackMsg};
use otel_arrow_dfe_pdata::{PdataArrowRecordSet, PdataRepresentation, RepresentationError};
use otel_arrow_dfe_pdata_codec::OtapPayload;
use parking_lot::Mutex;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context as TaskContext, Poll};
use tokio::sync::oneshot;

type SlotMap = Mutex<SlotsState<oneshot::Sender<Result<(), NackMsg<OtapPdata>>>>>;

/// Tracks outstanding request subscriptions.
#[derive(Clone)]
pub struct AckSlot(
    // Transport tasks and the receiver event loop route completions across threads.
    // parking_lot preserves the existing non-poisoning behavior.
    pub(crate) Arc<SlotMap>,
);

/// Receiver side of a wait-for-result subscription slot.
pub type AckSlotReceiver = oneshot::Receiver<Result<(), NackMsg<OtapPdata>>>;

impl AckSlot {
    /// Build a new slot map sized for the configured concurrency.
    #[must_use]
    pub fn new(max_size: usize) -> Self {
        Self(Arc::new(Mutex::new(SlotsState::new(max_size))))
    }

    /// Returns true when there are no outstanding wait-for-result slots.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.lock().is_empty()
    }

    /// Completes all outstanding waiters with a shutdown Nack.
    pub fn force_shutdown(&self, signal: SignalType, reason: &str) {
        self.fail_all(reason, || OtapPayload::empty(signal));
    }

    /// Completes all outstanding waiters with a Nack carrying `reason` and a
    /// payload built by `refused`.
    fn fail_all(&self, reason: &str, refused: impl Fn() -> OtapPayload) {
        self.0.lock().drain(|sender| {
            let _ = sender.send(Err(NackMsg::new(
                reason,
                OtapPdata::new_todo_context(refused()),
            )));
        });
    }

    /// Allocate a raw slot key plus its paired receiver.
    pub(crate) fn allocate_slot(&self) -> Option<(SlotKey, AckSlotReceiver)> {
        let mut guard = self.0.lock();
        guard.allocate(oneshot::channel)
    }

    /// Allocate a wait-for-result subscription in calldata form.
    ///
    /// The caller owns the slot until an outcome is routed to it. Prefer
    /// [`Self::subscribe`], which also releases the slot when the waiting
    /// request is dropped.
    #[must_use]
    pub fn allocate_waiter(&self) -> Option<(CallData, AckSlotReceiver)> {
        self.allocate_slot().map(|(key, rx)| (key.into(), rx))
    }

    /// Allocates a wait-for-result subscription that is cancelled when its
    /// waiter is dropped.
    ///
    /// Subscribe the request's pdata to `Interests::ACKS | Interests::NACKS`
    /// with the returned call data, then await the [`AckWaiter`]. Returns
    /// `None` when every slot is in use.
    #[must_use]
    pub fn subscribe(&self) -> Option<(CallData, AckWaiter)> {
        let (key, rx) = self.allocate_slot()?;
        let waiter = AckWaiter {
            rx,
            key,
            slots: Arc::downgrade(&self.0),
        };
        Some((key.into(), waiter))
    }

    /// Cancel an outstanding wait-for-result subscription.
    pub(crate) fn cancel_slot(&self, key: SlotKey) {
        self.0.lock().cancel(key);
    }

    /// Routes the final outcome into the registered slot matching the provided `CallData`.
    #[must_use]
    pub fn route_response(
        &self,
        calldata: CallData,
        result: Result<(), NackMsg<OtapPdata>>,
    ) -> RouteResponse {
        let key: SlotKey = match calldata.try_into() {
            Ok(data) => data,
            Err(_) => return RouteResponse::Invalid,
        };
        let chan = self.0.lock().take(key);

        if chan.and_then(|sender| sender.send(result).ok()).is_some() {
            RouteResponse::Sent
        } else {
            RouteResponse::Expired
        }
    }
}

/// The outcome from routing an ACK/NACK to a request.
pub enum RouteResponse {
    /// The Ack/Nack was sent.
    Sent,
    /// The Ack/Nack may have timed out.
    Expired,
    /// No subscription was found.
    None,
    /// The Ack/Nack had invalid call data.
    Invalid,
}

/// Cancels a subscription when its waiting request is dropped.
pub(crate) struct SlotGuard {
    pub(crate) key: SlotKey,
    pub(crate) state: AckSlot,
}

impl Drop for SlotGuard {
    fn drop(&mut self) {
        self.state.cancel_slot(self.key);
    }
}

/// Waits for the Ack or Nack routed to one subscription from
/// [`AckSlot::subscribe`].
///
/// Resolves to `Ok(Ok(()))` for an Ack, `Ok(Err(nack))` for a Nack, and
/// `Err(AckWaiterClosed)` when every handle to the subscription map was
/// dropped without routing an outcome. Dropping the waiter first cancels its
/// slot: the slot becomes free for a new request and a late Ack or Nack for it
/// is reported as [`RouteResponse::Expired`].
#[must_use = "dropping the waiter cancels its subscription"]
pub struct AckWaiter {
    rx: AckSlotReceiver,
    key: SlotKey,
    // Weak so that a waiter does not keep a dropped subscription map alive.
    slots: Weak<SlotMap>,
}

impl Drop for AckWaiter {
    fn drop(&mut self) {
        if let Some(slots) = self.slots.upgrade() {
            slots.lock().cancel(self.key);
        }
    }
}

/// Error from an [`AckWaiter`] whose subscription ended without an Ack or Nack.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("ack subscription closed without an outcome")]
pub struct AckWaiterClosed;

impl Future for AckWaiter {
    type Output = Result<Result<(), NackMsg<OtapPdata>>, AckWaiterClosed>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.rx).poll(cx).map_err(|_| AckWaiterClosed)
    }
}

/// A subscription map that routes by call data alone, with the empty payload
/// its shutdown Nacks carry.
#[derive(Clone)]
struct SingleAckSlot {
    slot: AckSlot,
    shutdown_payload: PdataArrowRecordSet,
}

/// Aggregates the ACK subscription maps that let us route responses back to callers.
///
/// A registry built with [`Self::new`] keeps one map per signal and routes by
/// the signal of the returned pdata. A registry built with [`Self::single`]
/// keeps one map, routes every Ack and Nack by call data alone, and leaves the
/// per-signal fields unused.
#[derive(Clone, Default)]
pub struct AckRegistry {
    /// Subscription map for log acknowledgements.
    pub logs: Option<AckSlot>,
    /// Subscription map for metric acknowledgements.
    pub metrics: Option<AckSlot>,
    /// Subscription map for trace acknowledgements.
    pub traces: Option<AckSlot>,
    single: Option<SingleAckSlot>,
}

impl AckRegistry {
    /// Creates a new bundle of optional per-signal subscription maps.
    #[must_use]
    pub const fn new(
        logs: Option<AckSlot>,
        metrics: Option<AckSlot>,
        traces: Option<AckSlot>,
    ) -> Self {
        Self {
            logs,
            metrics,
            traces,
            single: None,
        }
    }

    /// Creates a registry with one subscription map for a receiver of any
    /// pdata representation, including pdata without a semantic signal.
    ///
    /// Every Ack and Nack is routed to `slot` by its call data, without
    /// reading the payload's signal. [`Self::force_shutdown`] fails
    /// outstanding waiters with a Nack whose payload is an empty pluggable
    /// Arrow record set of `representation` with no semantic signal.
    ///
    /// Returns an error when `representation` is not a valid representation
    /// identity.
    pub fn single(
        slot: AckSlot,
        representation: PdataRepresentation,
    ) -> Result<Self, RepresentationError> {
        let shutdown_payload =
            PdataArrowRecordSet::new(representation, SignalSet::empty(), 0, std::iter::empty())?;
        Ok(Self {
            logs: None,
            metrics: None,
            traces: None,
            single: Some(SingleAckSlot {
                slot,
                shutdown_payload,
            }),
        })
    }

    /// Returns the subscription map of a registry built with [`Self::single`].
    #[must_use]
    pub fn single_slot(&self) -> Option<&AckSlot> {
        self.single.as_ref().map(|single| &single.slot)
    }

    /// Returns true when all subscription maps are empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.logs.as_ref().is_none_or(AckSlot::is_empty)
            && self.metrics.as_ref().is_none_or(AckSlot::is_empty)
            && self.traces.as_ref().is_none_or(AckSlot::is_empty)
            && self
                .single
                .as_ref()
                .is_none_or(|single| single.slot.is_empty())
    }

    /// Completes all outstanding wait-for-result slots with a shutdown Nack.
    pub fn force_shutdown(&self, reason: &str) {
        if let Some(slot) = &self.logs {
            slot.force_shutdown(SignalType::Logs, reason);
        }
        if let Some(slot) = &self.metrics {
            slot.force_shutdown(SignalType::Metrics, reason);
        }
        if let Some(slot) = &self.traces {
            slot.force_shutdown(SignalType::Traces, reason);
        }
        if let Some(single) = &self.single {
            single.slot.fail_all(reason, || {
                OtapPayload::from_pdata_arrow(single.shutdown_payload.clone())
            });
        }
    }
}

/// Routes an Ack message to the subscription map that owns its call data.
#[must_use]
pub fn route_ack_response(states: &AckRegistry, ack: AckMsg<OtapPdata>) -> RouteResponse {
    let calldata = ack.unwind.route.calldata;
    let resp = Ok(());
    if let Some(single) = &states.single {
        return single.slot.route_response(calldata, resp);
    }
    // Per-signal maps serve standard telemetry, which always has one signal.
    let Some(signal) = ack.accepted.single_signal() else {
        return RouteResponse::None;
    };
    let state = match signal {
        SignalType::Logs => states.logs.as_ref(),
        SignalType::Metrics => states.metrics.as_ref(),
        SignalType::Traces => states.traces.as_ref(),
    };

    state
        .map(|s| s.route_response(calldata, resp))
        .unwrap_or(RouteResponse::None)
}

/// Routes a Nack message to the subscription map that owns its call data.
#[must_use]
pub fn route_nack_response(states: &AckRegistry, mut nack: NackMsg<OtapPdata>) -> RouteResponse {
    let calldata = std::mem::take(&mut nack.unwind.route.calldata);
    if let Some(single) = &states.single {
        return single.slot.route_response(calldata, Err(nack));
    }
    let Some(signal_type) = nack.refused.single_signal() else {
        return RouteResponse::None;
    };
    let resp = Err(nack);
    let state = match signal_type {
        SignalType::Logs => states.logs.as_ref(),
        SignalType::Metrics => states.metrics.as_ref(),
        SignalType::Traces => states.traces.as_ref(),
    };

    state
        .map(|s| s.route_response(calldata, resp))
        .unwrap_or(RouteResponse::None)
}
/// Handles the outcome from routing an Ack/Nack response.
pub fn handle_route_response<T, F, G>(
    resp: RouteResponse,
    state: &mut T,
    mut on_sent: F,
    mut on_expired_or_invalid: G,
) where
    F: FnMut(&mut T),
    G: FnMut(&mut T),
{
    match resp {
        RouteResponse::Sent => on_sent(state),
        RouteResponse::Expired | RouteResponse::Invalid => on_expired_or_invalid(state),
        RouteResponse::None => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;
    use otel_arrow_dfe_engine::control::NackCause;
    use otel_arrow_dfe_pdata::{PdataRepresentationId, RepresentationVersion};
    use otel_arrow_dfe_pdata_codec::PdataFormat;

    fn bundle_representation() -> PdataRepresentation {
        PdataRepresentation::new(
            PdataRepresentationId::new("test.bundle"),
            RepresentationVersion::new(1, 0),
        )
    }

    fn signalless_pdata() -> OtapPdata {
        let records = PdataArrowRecordSet::new(
            bundle_representation(),
            SignalSet::empty(),
            1,
            std::iter::empty(),
        )
        .expect("valid record set without a signal");
        OtapPdata::new_todo_context(OtapPayload::from_pdata_arrow(records))
    }

    fn ack_to(calldata: CallData) -> AckMsg<OtapPdata> {
        let mut ack = AckMsg::new(signalless_pdata());
        ack.unwind.route.calldata = calldata;
        ack
    }

    fn nack_to(
        calldata: CallData,
        permanent: bool,
        cause: NackCause,
        reason: &str,
    ) -> NackMsg<OtapPdata> {
        let mut nack = NackMsg::new_with_cause(reason, signalless_pdata(), cause);
        nack.permanent = permanent;
        nack.unwind.route.calldata = calldata;
        nack
    }

    fn single_registry(max_size: usize) -> AckRegistry {
        AckRegistry::single(AckSlot::new(max_size), bundle_representation())
            .expect("valid representation")
    }

    /// Scenario: a waiting transport request is dropped and its slot is reused.
    /// Guarantees: cancellation frees capacity and a late response cannot complete the new waiter.
    #[test]
    fn cancelled_slot_does_not_route_to_replacement() {
        let state = AckSlot::new(1);
        let (key, mut cancelled_rx) = state.allocate_slot().unwrap();
        let cancelled_data: CallData = key.into();
        let guard = SlotGuard {
            key,
            state: state.clone(),
        };
        assert!(state.allocate_waiter().is_none());
        drop(guard);
        assert_eq!(
            cancelled_rx.try_recv().unwrap_err(),
            oneshot::error::TryRecvError::Closed
        );

        let (replacement_data, mut replacement_rx) = state.allocate_waiter().unwrap();
        assert!(matches!(
            state.route_response(cancelled_data, Ok(())),
            RouteResponse::Expired
        ));
        assert_eq!(
            replacement_rx.try_recv().unwrap_err(),
            oneshot::error::TryRecvError::Empty
        );
        assert!(matches!(
            state.route_response(replacement_data, Ok(())),
            RouteResponse::Sent
        ));
        assert!(replacement_rx.try_recv().unwrap().is_ok());
        assert!(state.is_empty());
    }

    /// Scenario: a receiver shuts down with outstanding subscriptions for every signal.
    /// Guarantees: all waiters receive a NACK with their signal and reason, and the registry drains.
    #[test]
    fn registry_shutdown_completes_all_signals() {
        let registry = AckRegistry::new(
            Some(AckSlot::new(1)),
            Some(AckSlot::new(1)),
            Some(AckSlot::new(1)),
        );
        let mut waiters = [
            (SignalType::Logs, registry.logs.as_ref().unwrap()),
            (SignalType::Metrics, registry.metrics.as_ref().unwrap()),
            (SignalType::Traces, registry.traces.as_ref().unwrap()),
        ]
        .map(|(signal, slot)| (signal, slot.allocate_waiter().unwrap().1));

        assert!(!registry.is_empty());
        registry.force_shutdown("receiver stopped");
        assert!(registry.is_empty());
        for (signal, rx) in &mut waiters {
            let nack = rx.try_recv().unwrap().unwrap_err();
            assert_eq!(nack.refused.single_signal(), Some(*signal));
            assert_eq!(nack.reason, "receiver stopped");
        }
    }

    /// Scenario: a single-map registry routes an Ack, a permanent Nack and a
    /// transient Nack whose pdata carries no semantic signal.
    /// Guarantees: each outcome reaches the waiter subscribed with its call
    /// data, the Nacks keep their reason, permanence and cause, and every slot
    /// is released.
    #[test]
    fn single_registry_routes_signalless_outcomes_by_calldata() {
        let registry = single_registry(3);
        let slot = registry.single_slot().expect("single registry has a slot");
        let (ack_data, ack_waiter) = slot.subscribe().expect("free slot");
        let (permanent_data, permanent_waiter) = slot.subscribe().expect("free slot");
        let (transient_data, transient_waiter) = slot.subscribe().expect("free slot");

        assert!(matches!(
            route_nack_response(
                &registry,
                nack_to(transient_data, false, NackCause::RouteFull, "busy")
            ),
            RouteResponse::Sent
        ));
        assert!(matches!(
            route_ack_response(&registry, ack_to(ack_data)),
            RouteResponse::Sent
        ));
        assert!(matches!(
            route_nack_response(
                &registry,
                nack_to(permanent_data, true, NackCause::Refused, "bad bundle")
            ),
            RouteResponse::Sent
        ));
        assert!(registry.is_empty());

        assert!(matches!(ack_waiter.now_or_never(), Some(Ok(Ok(())))));
        let permanent = permanent_waiter
            .now_or_never()
            .expect("outcome routed")
            .expect("subscription open")
            .expect_err("nack");
        assert!(permanent.permanent);
        assert_eq!(permanent.cause, NackCause::Refused);
        assert_eq!(permanent.reason, "bad bundle");
        assert_eq!(permanent.refused.single_signal(), None);
        let transient = transient_waiter
            .now_or_never()
            .expect("outcome routed")
            .expect("subscription open")
            .expect_err("nack");
        assert!(!transient.permanent);
        assert_eq!(transient.cause, NackCause::RouteFull);
        assert_eq!(transient.reason, "busy");
    }

    /// Scenario: a waiter from `AckSlot::subscribe` is dropped before its Ack
    /// arrives, and the freed slot is reused by a new waiter.
    /// Guarantees: dropping the waiter frees capacity, the late Ack is
    /// reported as expired, and the replacement waiter completes only from
    /// its own Ack.
    #[test]
    fn dropped_waiter_frees_slot_and_late_ack_expires() {
        let registry = single_registry(1);
        let slot = registry.single_slot().expect("single registry has a slot");
        let (dropped_data, dropped_waiter) = slot.subscribe().expect("free slot");
        assert!(slot.subscribe().is_none());
        drop(dropped_waiter);
        assert!(registry.is_empty());

        let (replacement_data, mut replacement_waiter) = slot.subscribe().expect("freed slot");
        assert!(matches!(
            route_ack_response(&registry, ack_to(dropped_data)),
            RouteResponse::Expired
        ));
        assert!((&mut replacement_waiter).now_or_never().is_none());
        assert!(matches!(
            route_ack_response(&registry, ack_to(replacement_data)),
            RouteResponse::Sent
        ));
        assert!(matches!(
            replacement_waiter.now_or_never(),
            Some(Ok(Ok(())))
        ));
        assert!(registry.is_empty());
    }

    /// Scenario: a single-map registry is shut down while waiters for pdata
    /// without a semantic signal are outstanding.
    /// Guarantees: every waiter receives a Nack with the shutdown reason whose
    /// payload is an empty pluggable Arrow record set of the registry's
    /// representation with no semantic signal, and the registry drains.
    #[test]
    fn single_registry_shutdown_nacks_without_a_signal() {
        let registry = single_registry(2);
        let slot = registry.single_slot().expect("single registry has a slot");
        let waiters = [
            slot.subscribe().expect("free slot").1,
            slot.subscribe().expect("free slot").1,
        ];

        registry.force_shutdown("receiver stopped");
        assert!(registry.is_empty());
        for waiter in waiters {
            let nack = waiter
                .now_or_never()
                .expect("shutdown completes the waiter")
                .expect("subscription open")
                .expect_err("shutdown nack");
            assert_eq!(nack.reason, "receiver stopped");
            assert!(!nack.permanent);
            let payload = nack.refused.payload_ref();
            assert_eq!(payload.format(), PdataFormat::PluggableArrow);
            assert_eq!(payload.representation(), bundle_representation());
            assert_eq!(payload.semantic_signals(), SignalSet::empty());
            assert!(payload.is_empty());
        }
    }

    /// Scenario: the subscription map owning a waiter is dropped before any
    /// outcome is routed.
    /// Guarantees: the waiter resolves to `AckWaiterClosed` instead of hanging.
    #[test]
    fn waiter_reports_closed_when_slot_map_is_dropped() {
        let registry = single_registry(1);
        let (_calldata, waiter) = registry
            .single_slot()
            .expect("single registry has a slot")
            .subscribe()
            .expect("free slot");
        drop(registry);
        assert!(matches!(waiter.now_or_never(), Some(Err(AckWaiterClosed))));
    }

    /// Scenario: a single-map registry is built for a representation whose ID
    /// is not a valid identity.
    /// Guarantees: construction fails with the typed representation error
    /// instead of deferring the failure to shutdown.
    #[test]
    fn single_registry_rejects_invalid_representation() {
        let invalid = PdataRepresentation::new(
            PdataRepresentationId::new("Not Valid"),
            RepresentationVersion::new(1, 0),
        );
        assert!(matches!(
            AckRegistry::single(AckSlot::new(1), invalid),
            Err(RepresentationError::InvalidRepresentationId { .. })
        ));
    }
}
