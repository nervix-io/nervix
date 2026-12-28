//! What one scenario node reports about its host in place of a host without a GPU.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** The properties a scenario names for one node: its GPUs, by their count or one by
//!   one, the CUDA execution provider and the CPU model.
//! - **Depends on.** The properties of the plain test host and the composition root's detection
//!   input.
//! - **Must not know.** How a deployed node probes its host.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "supplies scenario node properties through the composition root"
    )
)]

use std::{collections::BTreeMap, io, num::NonZeroU64};

use nervix_models::{
    CudaProviderRegistration, Detected, GpuDevice, GpuDevices, GpuInventory, GpuMemory, GpuUuid,
    OnnxRuntime,
};
use nervix_server::application::NodeDetection;

use super::node_detection::{cpu_only_host, onnx_runtime, text};

/// The memory of its own that every GPU a scenario names by their count alone has.
const COUNTED_GPU_MEMORY_BYTES: u64 = 16 << 30;

/// What one scenario node reports in place of a host without a GPU.
#[derive(Debug, Clone, Default)]
pub(crate) struct NodeReports {
    /// `gpu.count`, `onnx.cuda` and `cpu.model`, each by its name as `DESCRIBE CLUSTER` prints it.
    properties: BTreeMap<String, String>,
    /// The GPUs a scenario names one by one, in the order the driver lists them. They stand in
    /// place of a `gpu.count`.
    gpus: Option<Vec<GpuDevice>>,
}

impl NodeReports {
    pub(crate) fn report_property(&mut self, property: String, value: String) {
        self.properties.insert(property, value);
    }

    pub(crate) fn report_gpus(&mut self, gpus: Vec<GpuDevice>) {
        self.gpus = Some(gpus);
    }

    /// The GPUs a scenario named one by one, for it to change.
    pub(crate) fn named_gpus_mut(&mut self) -> Option<&mut Vec<GpuDevice>> {
        self.gpus.as_mut()
    }

    /// Reports what `later` names over what these name.
    pub(crate) fn extend(&mut self, later: Self) {
        self.properties.extend(later.properties);
        if let Some(gpus) = later.gpus {
            self.gpus = Some(gpus);
        }
    }

    /// The detection the node starts with.
    pub(crate) fn detection(&self) -> io::Result<NodeDetection> {
        let mut properties = cpu_only_host()?;
        for (property, value) in &self.properties {
            match property.as_str() {
                "gpu.count" => properties.gpus = inventory(counted_gpus(value)?)?,
                "onnx.cuda" => properties.onnx = onnx(value)?,
                "cpu.model" => properties.cpu_model = Detected::Value(text(value)?),
                other => {
                    return Err(io::Error::other(format!(
                        "a detection double reports gpu.count, onnx.cuda or cpu.model, not \
                         '{other}'"
                    )));
                }
            }
        }
        if let Some(gpus) = &self.gpus {
            properties.gpus = inventory(gpus.clone())?;
        }
        Ok(NodeDetection::Supplied(properties))
    }
}

/// `devices` with a driver; no driver when there is none.
fn inventory(devices: Vec<GpuDevice>) -> io::Result<GpuInventory> {
    if devices.is_empty() {
        return Ok(GpuInventory::NoDevice);
    }
    Ok(GpuInventory::Devices {
        devices: GpuDevices::try_from(devices).map_err(io::Error::other)?,
        driver: Detected::Value(text("scenario-driver")?),
    })
}

/// As many GPUs of one model as `count` says, told apart by their identifiers alone.
fn counted_gpus(count: &str) -> io::Result<Vec<GpuDevice>> {
    let count = count
        .parse::<u32>()
        .map_err(|error| io::Error::other(format!("gpu.count '{count}': {error}")))?;
    let mut devices = Vec::new();
    for number in 1..=count {
        devices.push(GpuDevice {
            model: Detected::Value(text("Scenario GPU")?),
            uuid: Detected::Value(
                GpuUuid::from_bytes(u128::from(number).to_be_bytes())
                    .ok_or_else(|| io::Error::other("GPUs are numbered from one"))?,
            ),
            memory: GpuMemory::Dedicated {
                bytes: Detected::Value(
                    NonZeroU64::new(COUNTED_GPU_MEMORY_BYTES)
                        .ok_or_else(|| io::Error::other("a reported GPU has memory"))?,
                ),
            },
        });
    }
    Ok(devices)
}

/// A runtime whose CUDA execution provider registers, or one whose library has none.
fn onnx(cuda: &str) -> io::Result<OnnxRuntime> {
    match cuda {
        "true" => onnx_runtime(
            &["CUDAExecutionProvider", "CPUExecutionProvider"],
            CudaProviderRegistration::Registered,
        ),
        "false" => onnx_runtime(
            &["CPUExecutionProvider"],
            CudaProviderRegistration::NotInLibrary,
        ),
        other => Err(io::Error::other(format!(
            "onnx.cuda is true or false, not '{other}'"
        ))),
    }
}
