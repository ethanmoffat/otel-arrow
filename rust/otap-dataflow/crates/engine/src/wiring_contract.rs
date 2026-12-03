// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Node wiring contracts used to validate connection-level topology constraints.

use crate::error::Error;
use crate::node::NodeName;
use otel_arrow_dfe_config::topic::TopicRepresentations;
use otel_arrow_dfe_config::{PipelineGroupId, PipelineId, PortName, TopicName};
use std::collections::HashMap;
use std::fmt;

bitflags::bitflags! {
    /// Coarse representation families used for static pipeline compatibility.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct PdataRepresentationSet: u8 {
        /// Existing native OTAP Arrow records and OTLP protobuf bytes.
        const STANDARD = 0b0000_0001;
        /// Named, versioned pluggable Arrow record sets.
        const PLUGGABLE_ARROW = 0b0000_0010;
        /// Every representation family currently known by the engine.
        const ALL = Self::STANDARD.bits() | Self::PLUGGABLE_ARROW.bits();
    }
}

impl fmt::Display for PdataRepresentationSet {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut first = true;
        if self.contains(Self::STANDARD) {
            formatter.write_str("standard OTAP/OTLP")?;
            first = false;
        }
        if self.contains(Self::PLUGGABLE_ARROW) {
            if !first {
                formatter.write_str(", ")?;
            }
            formatter.write_str("pluggable Arrow")?;
            first = false;
        }
        if first {
            formatter.write_str("none")?;
        }
        Ok(())
    }
}

impl From<TopicRepresentations> for PdataRepresentationSet {
    fn from(representations: TopicRepresentations) -> Self {
        match representations {
            TopicRepresentations::Standard => Self::STANDARD,
            TopicRepresentations::PluggableArrow => Self::PLUGGABLE_ARROW,
            TopicRepresentations::All => Self::ALL,
        }
    }
}

/// How a node determines the representations emitted on its outputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PdataOutputContract {
    /// The node always produces the declared representation families.
    Produces(PdataRepresentationSet),
    /// The node preserves every admitted representation unchanged.
    PreservesInput,
}

/// Resolves one node's pdata contract during wiring validation from the
/// node's configuration and what the pipeline being validated declares.
pub type PdataContractResolver =
    fn(
        node_config: &serde_json::Value,
        wiring: &WiringContext,
    ) -> Result<PdataWiringContract, otel_arrow_dfe_config::error::Error>;

/// Static pdata compatibility contract for one node type.
///
/// A node type whose representations depend on its configuration, such as a
/// node that refers to a topic, declares [`PdataWiringContract::resolved_by`]
/// instead, and wiring validation resolves the contract for each node.
#[derive(Debug, Clone, Copy)]
pub struct PdataWiringContract {
    accepted_inputs: PdataRepresentationSet,
    output: PdataOutputContract,
    resolver: Option<PdataContractResolver>,
}

impl PartialEq for PdataWiringContract {
    fn eq(&self, other: &Self) -> bool {
        self.accepted_inputs == other.accepted_inputs
            && self.output == other.output
            && match (self.resolver, other.resolver) {
                (None, None) => true,
                (Some(left), Some(right)) => std::ptr::fn_addr_eq(left, right),
                _ => false,
            }
    }
}

impl Eq for PdataWiringContract {}

impl PdataWiringContract {
    /// Existing OTAP-specific behavior: accept and produce only standard pdata.
    pub const STANDARD: Self = Self::new(
        PdataRepresentationSet::STANDARD,
        PdataOutputContract::Produces(PdataRepresentationSet::STANDARD),
    );

    /// Representation-agnostic behavior: accept and preserve every family.
    pub const PASSTHROUGH: Self = Self::new(
        PdataRepresentationSet::ALL,
        PdataOutputContract::PreservesInput,
    );

    /// Source behavior for a future receiver producing pluggable Arrow records.
    pub const PLUGGABLE_ARROW_SOURCE: Self = Self::new(
        PdataRepresentationSet::empty(),
        PdataOutputContract::Produces(PdataRepresentationSet::PLUGGABLE_ARROW),
    );

    /// Sink behavior for a component that accepts pluggable Arrow records only.
    pub const PLUGGABLE_ARROW_SINK: Self = Self::new(
        PdataRepresentationSet::PLUGGABLE_ARROW,
        PdataOutputContract::Produces(PdataRepresentationSet::empty()),
    );

    /// Sink behavior for a component that discards or handles every representation.
    pub const ACCEPT_ALL: Self = Self::new(
        PdataRepresentationSet::ALL,
        PdataOutputContract::Produces(PdataRepresentationSet::empty()),
    );

    /// Creates an explicit pdata contract.
    #[must_use]
    pub const fn new(accepted_inputs: PdataRepresentationSet, output: PdataOutputContract) -> Self {
        Self {
            accepted_inputs,
            output,
            resolver: None,
        }
    }

    /// Creates a contract that wiring validation resolves for each node with
    /// `resolver`. Until it is resolved, it behaves as [`Self::STANDARD`].
    #[must_use]
    pub const fn resolved_by(resolver: PdataContractResolver) -> Self {
        Self {
            resolver: Some(resolver),
            ..Self::STANDARD
        }
    }

    /// Returns the contract that applies to one node: the resolver's result
    /// for a contract built with [`Self::resolved_by`], otherwise `self`.
    pub fn resolve(
        self,
        node_config: &serde_json::Value,
        wiring: &WiringContext,
    ) -> Result<Self, otel_arrow_dfe_config::error::Error> {
        match self.resolver {
            Some(resolve) => resolve(node_config, wiring),
            None => Ok(self),
        }
    }

    /// Representation families accepted on node inputs.
    #[must_use]
    pub const fn accepted_inputs(self) -> PdataRepresentationSet {
        self.accepted_inputs
    }

    /// Computes possible output representations for the current inputs.
    #[must_use]
    pub const fn outputs_for(self, inputs: PdataRepresentationSet) -> PdataRepresentationSet {
        match self.output {
            PdataOutputContract::Produces(outputs) => outputs,
            PdataOutputContract::PreservesInput => inputs,
        }
    }
}

/// What wiring validation knows about the pipeline it validates, for
/// contracts built with [`PdataWiringContract::resolved_by`].
#[derive(Clone, Debug)]
pub struct WiringContext {
    pipeline_group_id: PipelineGroupId,
    pipeline_id: PipelineId,
    topics: Option<HashMap<TopicName, PdataRepresentationSet>>,
}

impl WiringContext {
    /// Creates a context for a pipeline without a topic namespace.
    #[must_use]
    pub const fn new(pipeline_group_id: PipelineGroupId, pipeline_id: PipelineId) -> Self {
        Self {
            pipeline_group_id,
            pipeline_id,
            topics: None,
        }
    }

    /// Sets the topics visible to the pipeline and the representation
    /// families each one carries.
    #[must_use]
    pub fn with_topics(
        mut self,
        topics: impl IntoIterator<Item = (TopicName, PdataRepresentationSet)>,
    ) -> Self {
        self.topics = Some(topics.into_iter().collect());
        self
    }

    /// Pipeline group of the pipeline being validated.
    #[must_use]
    pub const fn pipeline_group_id(&self) -> &PipelineGroupId {
        &self.pipeline_group_id
    }

    /// ID of the pipeline being validated.
    #[must_use]
    pub const fn pipeline_id(&self) -> &PipelineId {
        &self.pipeline_id
    }

    /// Returns whether the pipeline has a topic namespace.
    #[must_use]
    pub const fn has_topics(&self) -> bool {
        self.topics.is_some()
    }

    /// Representation families carried by a topic visible to the pipeline,
    /// or `None` when the pipeline cannot see a topic with that name.
    #[must_use]
    pub fn topic_representations(&self, topic: &TopicName) -> Option<PdataRepresentationSet> {
        self.topics.as_ref()?.get(topic).copied()
    }
}

/// Per-output fanout rule for a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OutputFanoutRule {
    /// No destination-count limit per output.
    #[default]
    Unrestricted,
    /// The number of destinations per output must be <= this limit.
    AtMostPerOutput(usize),
}

/// Contract describing wiring constraints for a node type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WiringContract {
    /// Constraint on per-output destination fanout.
    pub output_fanout: OutputFanoutRule,
    /// Static compatibility with pdata representation families.
    pub pdata: PdataWiringContract,
}

impl WiringContract {
    /// Unrestricted wiring contract (no per-output destination limit).
    pub const UNRESTRICTED: Self = Self {
        output_fanout: OutputFanoutRule::Unrestricted,
        pdata: PdataWiringContract::STANDARD,
    };

    /// Creates an unrestricted wiring contract.
    #[must_use]
    pub const fn unrestricted() -> Self {
        Self::UNRESTRICTED
    }

    /// Creates a contract with a per-output destination cap.
    #[must_use]
    pub const fn at_most_per_output(max: usize) -> Self {
        Self {
            output_fanout: OutputFanoutRule::AtMostPerOutput(max),
            pdata: PdataWiringContract::STANDARD,
        }
    }

    /// Replaces the pdata compatibility portion of this wiring contract.
    #[must_use]
    pub const fn with_pdata(mut self, pdata: PdataWiringContract) -> Self {
        self.pdata = pdata;
        self
    }

    /// Validates a source output against this contract.
    pub fn validate_output_destinations(
        &self,
        node: &NodeName,
        output: &PortName,
        destinations: &[NodeName],
    ) -> Result<(), Error> {
        match self.output_fanout {
            OutputFanoutRule::Unrestricted => Ok(()),
            OutputFanoutRule::AtMostPerOutput(max) if destinations.len() <= max => Ok(()),
            OutputFanoutRule::AtMostPerOutput(max) => Err(Error::InvalidNodeWiring {
                node: node.clone(),
                output: output.clone(),
                max_destinations: max,
                actual_destinations: destinations.to_vec(),
            }),
        }
    }
}

impl Default for WiringContract {
    fn default() -> Self {
        Self::UNRESTRICTED
    }
}
