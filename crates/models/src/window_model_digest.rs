//! The identity of the window processor model a window's retained state was built under.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The digest of one window processor model's canonical Plexus.
//! - **Depends on.** Canonical Plexus rendering and BLAKE3.
//! - **Must not know.** How a window keeps, archives or restores its state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::fmt;

use crate::{CanonicalPlexusError, CreateWindowProcessor};

/// The BLAKE3 digest of a window processor model's canonical Plexus.
///
/// A window's retained rows, argument columns and histogram state mean what the model that built
/// them says, so state is carried to a model only when the digests are equal. Digests are compared
/// only for equality; no byte pattern of one means anything of its own.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct WindowModelDigest([u8; 32]);

impl WindowModelDigest {
    /// The digest whose bytes are `digest`.
    pub const fn from_digest(digest: [u8; 32]) -> Self {
        Self(digest)
    }

    /// The digest's bytes, as an archive record encodes them.
    pub const fn as_digest(&self) -> &[u8; 32] {
        &self.0
    }
}

impl CreateWindowProcessor {
    /// The digest of this model's canonical Plexus, which changes with any change to the window's
    /// inputs, bounds, state limit, branch, routes or aggregates. The memory the window is planned
    /// with says nothing about its state, so a change of its memory request keeps the digest.
    /// Non-security BLAKE3: identifies admitted window configuration for state matching.
    pub fn model_digest(&self) -> error_stack::Result<WindowModelDigest, CanonicalPlexusError> {
        let mut configuration = self.clone();
        configuration.memory_request = None;
        let text = configuration.configuration_to_canonical_plexus()?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"nervix/window-processor-model");
        hasher.update(text.as_bytes());
        Ok(WindowModelDigest(*hasher.finalize().as_bytes()))
    }
}

/// A digest reads as lowercase hexadecimal, the form `b3sum` prints.
impl fmt::Display for WindowModelDigest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(formatter, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for WindowModelDigest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "WindowModelDigest({self})")
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use meticulous::{OptionExt as _, ResultExt as _};

    use crate::{
        AckMode, CreateWindowProcessor, FlushPolicy, NodeParametrization, ProcessorInputs,
        ProcessorOutput, ProcessorOutputs, WindowBound, WindowStateLimit,
    };

    fn named<N>(raw: &str) -> N
    where
        N: for<'a> TryFrom<&'a str>,
        for<'a> <N as TryFrom<&'a str>>::Error: std::fmt::Debug,
    {
        N::try_from(raw).assured("the test name is valid")
    }

    fn window() -> CreateWindowProcessor {
        CreateWindowProcessor {
            labels: Default::default(),
            memory_request: None,
            name: named("latency_window"),
            from: ProcessorInputs::single(named("metrics")),
            output_routes: ProcessorOutputs::new(vec![ProcessorOutput::with_flush_policy(
                named("summaries"),
                FlushPolicy::Immediate,
            )]),
            parametrized_by: NodeParametrization::unparametrized(),
            width: WindowBound {
                messages: Some(2),
                duration: None,
            },
            step: WindowBound {
                messages: Some(1),
                duration: None,
            },
            state_limit: WindowStateLimit::Unbounded,
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
            error_arms: crate::ErrorArms::NONE,
        }
    }

    #[test]
    fn equal_models_share_a_digest_and_any_change_moves_it() {
        let base = window();
        let digest = base.model_digest().assured("the test window renders");
        assert_eq!(
            window().model_digest().assured("an equal window renders"),
            digest
        );
        let mut wider = window();
        wider.width.messages = Some(3);
        let mut limited = window();
        limited.state_limit =
            WindowStateLimit::MaxBytes(NonZeroU64::new(1024).assured("1024 is positive"));
        let mut detached = window();
        detached.mode = AckMode::Detached;
        for changed in [wider, limited, detached] {
            assert_ne!(
                changed.model_digest().assured("a changed window renders"),
                digest
            );
        }
        let mut requested = window();
        requested.memory_request = Some(crate::MemoryRequest::new(
            NonZeroU64::new(1024).assured("1024 is positive"),
        ));
        assert_eq!(
            requested
                .model_digest()
                .assured("a window with a memory request renders"),
            digest,
            "how much memory is planned for a window says nothing about the state it retains"
        );
        assert_eq!(format!("{digest}").len(), 64);
        assert!(format!("{digest:?}").starts_with("WindowModelDigest("));
        assert_eq!(
            super::WindowModelDigest::from_digest(*digest.as_digest()),
            digest
        );
    }
}
