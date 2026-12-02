// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! OTAP data plane configuration.
//!
//! Data Model:
//! - data plane
//!   - pipeline groups
//!     - pipelines
//!       - nodes
//!
//! A data plane is a collection of pipeline groups, where each group can have multiple pipelines.
//! A pipeline is a collection of nodes interconnected in a directed acyclic graph (DAG).

use serde::{Deserialize, Serialize, ser::Serializer};
use std::borrow::Cow;
use std::hash::Hash;

pub mod byte_units;
pub mod codecs;
/// Config URI providers for resolving configuration from file:, env:, or bare paths.
pub mod config_provider;
pub mod context;
pub mod conversion;
pub mod engine;
/// Environment variable substitution for raw config text.
pub mod env_substitution;
pub mod error;
pub mod extension;
pub mod extension_urn;
pub mod health;
pub mod node;
/// Node type URN value object.
pub mod node_urn;
pub mod observed_state;
pub mod pipeline;
pub mod pipeline_group;
pub mod policy;
/// Engine telemetry settings.
pub mod settings;
/// TLS configuration.
pub mod tls;
pub mod topic;
/// Shared URN parsing primitives used by [`node_urn`] and [`extension_urn`].
mod urn;
pub use topic::{
    SubscriptionGroupName, TopicAckPropagationMode, TopicAckPropagationPolicies, TopicBackendKind,
    TopicBroadcastOnLagPolicy, TopicImplSelectionPolicy, TopicName,
};
pub mod validation;

pub use context::{ContextEntryName, ContextEntryRef};
pub use conversion::ConversionOptions;

/// Signal types
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SignalType {
    /// Signal representing a stream of spans.
    Traces,
    /// Signal representing a stream of metrics.
    Metrics,
    /// Signal representing a stream of logs.
    Logs,
}

/// The set of semantic signals carried by one pdata message.
///
/// A semantic signal states what OpenTelemetry data means, independent of how
/// the message is physically represented. Standard telemetry always carries
/// exactly one signal. An empty set is valid only for a registered pluggable
/// Arrow representation whose contract carries non-signal content.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct SignalSet(u8);

impl SignalSet {
    const ALL: [SignalType; 3] = [SignalType::Traces, SignalType::Metrics, SignalType::Logs];

    /// Returns the set with no semantic signals.
    #[must_use]
    pub const fn empty() -> Self {
        Self(0)
    }

    /// Returns the set containing exactly one semantic signal.
    #[must_use]
    pub const fn single(signal: SignalType) -> Self {
        Self(Self::bit(signal))
    }

    /// Returns true when the set contains no semantic signals.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// Returns true when the set contains `signal`.
    #[must_use]
    pub const fn contains(self, signal: SignalType) -> bool {
        self.0 & Self::bit(signal) != 0
    }

    /// Iterates the signals in the set in traces, metrics, logs order.
    pub fn iter(self) -> impl Iterator<Item = SignalType> {
        Self::ALL
            .into_iter()
            .filter(move |signal| self.contains(*signal))
    }

    /// Returns the signal when the set contains exactly one, otherwise `None`.
    #[must_use]
    pub fn single_signal(self) -> Option<SignalType> {
        let mut signals = self.iter();
        match (signals.next(), signals.next()) {
            (Some(signal), None) => Some(signal),
            _ => None,
        }
    }

    const fn bit(signal: SignalType) -> u8 {
        match signal {
            SignalType::Traces => 1,
            SignalType::Metrics => 1 << 1,
            SignalType::Logs => 1 << 2,
        }
    }
}

impl From<SignalType> for SignalSet {
    fn from(signal: SignalType) -> Self {
        Self::single(signal)
    }
}

impl std::fmt::Debug for SignalSet {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_set().entries(self.iter()).finish()
    }
}

/// The id of a pipeline group.
pub type PipelineGroupId = Cow<'static, str>;

/// The id of a pipeline.
pub type PipelineId = Cow<'static, str>;

/// The id of a node in the pipeline.
pub type NodeId = Cow<'static, str>;

/// The id of an extension in the pipeline.
///
/// Extensions have a separate ID namespace from nodes -- an extension and a
/// node may share the same name without collision.
pub type ExtensionId = Cow<'static, str>;

/// The id of a capability binding (e.g., "bearer_token_provider").
pub type CapabilityId = Cow<'static, str>;

/// The URN of a node type.
pub use node_urn::NodeUrn;

/// MetricLevel is widely used.
pub use policy::MetricLevel;

/// The name of a node output port in the pipeline.
pub type PortName = Cow<'static, str>;

/// The description of a pipeline or a node.
pub type Description = Cow<'static, str>;

/// Type alias for CPU core identifier.
/// Note: Not using core_affinity::CoreId directly to avoid dependency leakage in this public API
pub type CoreId = usize;

/// Unique key for identifying a pipeline within a pipeline group.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct PipelineKey {
    pipeline_group_id: PipelineGroupId,
    pipeline_id: PipelineId,
}

impl PipelineKey {
    /// Construct a new PipelineKey from group and pipeline ids.
    #[must_use]
    pub const fn new(pipeline_group_id: PipelineGroupId, pipeline_id: PipelineId) -> Self {
        Self {
            pipeline_group_id,
            pipeline_id,
        }
    }

    /// Returns the pipeline group identifier.
    #[must_use]
    pub const fn pipeline_group_id(&self) -> &PipelineGroupId {
        &self.pipeline_group_id
    }

    /// Returns the pipeline identifier.
    #[must_use]
    pub const fn pipeline_id(&self) -> &PipelineId {
        &self.pipeline_id
    }

    /// Returns a `group_id:pipeline_id` string representation.
    #[must_use]
    pub fn as_string(&self) -> String {
        format!("{}:{}", self.pipeline_group_id, self.pipeline_id)
    }
}

impl Serialize for PipelineKey {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let s = self.as_string();
        serializer.serialize_str(&s)
    }
}

/// Unique key for identifying a pipeline running on a specific core.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, Hash)]
pub struct DeployedPipelineKey {
    /// The unique ID of the pipeline group the pipeline belongs to.
    pub pipeline_group_id: PipelineGroupId,

    /// The unique ID of the pipeline within its group.
    pub pipeline_id: PipelineId,

    /// The CPU core ID the pipeline is pinned to.
    pub core_id: CoreId,

    /// Monotonic deployment generation for this logical pipeline.
    ///
    /// Generation `0` is the initial startup deployment. Higher generations are
    /// created by live reconfiguration rollouts.
    #[serde(default)]
    pub deployment_generation: u64,
}

#[cfg(test)]
mod tests {
    use super::{SignalSet, SignalType};

    /// Scenario: Empty and single-signal sets are built for every signal type.
    /// Guarantees: An empty set contains no signal and has no single signal, and
    /// a single-signal set contains and reports exactly the signal it was built from.
    #[test]
    fn signal_set_empty_and_single() {
        let empty = SignalSet::empty();
        assert!(empty.is_empty());
        assert_eq!(empty.iter().count(), 0);
        assert_eq!(empty.single_signal(), None);

        for signal in [SignalType::Traces, SignalType::Metrics, SignalType::Logs] {
            let set = SignalSet::single(signal);
            assert!(!set.is_empty());
            assert_eq!(set.iter().collect::<Vec<_>>(), [signal]);
            assert_eq!(set.single_signal(), Some(signal));
            assert_eq!(
                [SignalType::Traces, SignalType::Metrics, SignalType::Logs]
                    .into_iter()
                    .filter(|other| set.contains(*other))
                    .collect::<Vec<_>>(),
                [signal]
            );
        }
    }
}
