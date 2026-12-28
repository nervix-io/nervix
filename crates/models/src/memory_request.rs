//! The memory an operator asks Nervix to plan a graph node with.
//!
//! Layer: vocabulary.
//! - **Owns.** The size a statement requests for one running copy of its node, the change an
//!   `ALTER` makes to it, and which Models take one.
//! - **Depends on.** The Models of graph nodes and the text of a byte count.
//! - **Must not know.** How a request is multiplied, which server is chosen for the node, or what
//!   the node uses once it runs.
//!
//! A request is an expectation. It limits nothing and reserves nothing, so no plan that runs a node
//! reads it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{fmt, num::NonZeroU64};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{ByteSize, Model, ModelKind};

/// `MEMORY REQUEST <bytes>`: the memory one running copy of a graph node is expected to use. A
/// copy is one branch of a node that runs per branch, one instance of an emitter, and otherwise the
/// node itself.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct MemoryRequest(NonZeroU64);

impl MemoryRequest {
    pub const fn new(bytes: NonZeroU64) -> Self {
        Self(bytes)
    }

    pub const fn bytes(self) -> NonZeroU64 {
        self.0
    }
}

/// The clause as a statement writes it.
impl fmt::Display for MemoryRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "MEMORY REQUEST {}", ByteSize(self.0.get()))
    }
}

/// The change one operation of an `ALTER` makes to a graph node's memory request.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum MemoryRequestAlteration {
    /// `SET MEMORY REQUEST <bytes>`: the node is planned with this request, whether it had one or
    /// not.
    Set { request: MemoryRequest },
    /// `DROP MEMORY REQUEST`: the node is planned with the most it can hold, as a node that never
    /// had a request.
    Drop,
}

impl MemoryRequestAlteration {
    /// The request the node writes after this change.
    pub const fn request(self) -> Option<MemoryRequest> {
        match self {
            Self::Set { request } => Some(request),
            Self::Drop => None,
        }
    }
}

/// The operation as a statement writes it.
impl fmt::Display for MemoryRequestAlteration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Set { request } => write!(formatter, "SET {request}"),
            Self::Drop => formatter.write_str("DROP MEMORY REQUEST"),
        }
    }
}

impl ModelKind {
    /// Whether a statement of this kind can write a memory request. Each of these kinds is a graph
    /// node that holds host memory alone and that an `ALTER` can change.
    pub const fn takes_memory_request(self) -> bool {
        matches!(
            self,
            Self::Relay
                | Self::Ingestor
                | Self::Reingestor
                | Self::Generator
                | Self::Junction
                | Self::Deduplicator
                | Self::Reorderer
                | Self::Correlator
                | Self::WindowProcessor
                | Self::WasmProcessor
                | Self::Emitter
        )
    }
}

impl<Version> Model<Version> {
    /// The memory request the statement writes. A kind that no `MEMORY REQUEST` describes has none.
    pub const fn memory_request(&self) -> Option<MemoryRequest> {
        match self {
            Self::Relay(model) => model.memory_request,
            Self::Ingestor(model) => model.memory_request,
            Self::Reingestor(model) => model.memory_request,
            Self::Generator(model) => model.memory_request,
            Self::Junction(model) => model.memory_request,
            Self::Deduplicator(model) => model.memory_request,
            Self::Reorderer(model) => model.memory_request,
            Self::Correlator(model) => model.memory_request,
            Self::WindowProcessor(model) => model.memory_request,
            Self::WasmProcessor(model) => model.memory_request,
            Self::Emitter(model) => model.memory_request,
            _ => None,
        }
    }

    /// The place this kind of Model keeps its memory request in, when it takes one.
    pub const fn memory_request_mut(&mut self) -> Option<&mut Option<MemoryRequest>> {
        match self {
            Self::Relay(model) => Some(&mut model.memory_request),
            Self::Ingestor(model) => Some(&mut model.memory_request),
            Self::Reingestor(model) => Some(&mut model.memory_request),
            Self::Generator(model) => Some(&mut model.memory_request),
            Self::Junction(model) => Some(&mut model.memory_request),
            Self::Deduplicator(model) => Some(&mut model.memory_request),
            Self::Reorderer(model) => Some(&mut model.memory_request),
            Self::Correlator(model) => Some(&mut model.memory_request),
            Self::WindowProcessor(model) => Some(&mut model.memory_request),
            Self::WasmProcessor(model) => Some(&mut model.memory_request),
            Self::Emitter(model) => Some(&mut model.memory_request),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests;
