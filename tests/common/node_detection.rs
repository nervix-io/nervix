//! The properties a test node starts with in place of probing its host.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** The properties of a host with one CPU model, no GPU and an ONNX Runtime without a
//!   CUDA provider.
//! - **Depends on.** The vocabulary's property types.
//! - **Must not know.** What one scenario reports instead, or how a deployed node probes its host.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "supplies test node properties through the composition root"
    )
)]

use std::io;

use nervix_models::{
    CudaProviderRegistration, Detected, ExecutionProviders, GpuInventory, NodeProperties,
    OnnxRuntime, PropertyText, UndetectedReason,
};

/// What a host without a GPU reports.
pub(crate) fn cpu_only_host() -> io::Result<NodeProperties> {
    Ok(NodeProperties {
        architecture: text(std::env::consts::ARCH)?,
        cpu_model: Detected::Value(text("Scenario CPU")?),
        gpus: GpuInventory::Undetected(UndetectedReason::LibraryUnavailable),
        onnx: onnx_runtime(
            &["CPUExecutionProvider"],
            CudaProviderRegistration::NotInLibrary,
        )?,
    })
}

/// A loaded runtime with these execution providers.
pub(crate) fn onnx_runtime(
    names: &[&str],
    cuda: CudaProviderRegistration,
) -> io::Result<OnnxRuntime> {
    let mut providers = Vec::new();
    for name in names {
        providers.push(text(name)?);
    }
    Ok(OnnxRuntime {
        version: Detected::Value(text("scenario")?),
        providers: Detected::Value(
            ExecutionProviders::try_from(providers).map_err(io::Error::other)?,
        ),
        cuda,
    })
}

pub(crate) fn text(text: &str) -> io::Result<PropertyText> {
    PropertyText::new(text).map_err(io::Error::other)
}
