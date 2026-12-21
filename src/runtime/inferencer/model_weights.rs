//! The weights an ONNX model stores in its own file, read once on a node for every session of the
//! model there.
//!
//! Layer: data plane.
//! Owns: reading the initializers a model stores in its file into tensors that every session of the
//! model on this node is given in place of a copy of its own; which initializers can be given that
//! way; and the ONNX schema they are read by.
//! Depends on: the ONNX IR's protobuf schema (`onnx.proto` of ONNX 1.24.0, embedded unchanged),
//! protox and prost-reflect to read it, and ONNX Runtime's tensors.
//! Must not know: sessions, branches, Models, how a session runs or how its memory is counted.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "reads the weights the sessions of one model share on a node"
    )
)]

use std::{borrow::Cow, path::Path};

use ahash::{HashSet, HashSetExt as _};
use bytes::Bytes;
use error_stack::{Report, ResultExt as _};
use nervix_primitives::sync::StdArc;
use nervix_recovery::Reported as _;
use ort::{
    session::builder::SessionBuilder,
    value::{DynValue, PrimitiveTensorElementType, Tensor},
};
use prost_reflect::{DynamicMessage, EnumDescriptor, MessageDescriptor, Value};

/// The ONNX IR's protobuf schema, exactly as ONNX 1.24.0 publishes it in `onnx/onnx.proto`
/// (Apache-2.0), SHA-256 `197604f4cb940271f18f832b4ccadacc8f8eba74c7361443d1f6958374b35865`.
const ONNX_SCHEMA: &str = include_str!("onnx.proto");

/// The name the embedded schema is compiled under.
const ONNX_SCHEMA_FILE: &str = "onnx.proto";

/// Why a model's weights could not be read for its sessions to share. Every case leaves the model
/// to ONNX Runtime, which loads its weights for each session as it always did.
#[derive(Debug, thiserror::Error)]
pub(super) enum ModelWeightsError {
    #[error("the ONNX schema Nervix embeds does not compile")]
    Schema,
    #[error("the model's file could not be read")]
    Read,
    #[error("the model's file is not an ONNX model the schema reads")]
    Decode,
    #[error("ONNX Runtime could not hold the model's initializer '{name}'")]
    Tensor { name: String },
}

/// The schema a model's file is read by, compiled once for the node.
pub(super) struct OnnxSchema {
    model: MessageDescriptor,
    data_types: EnumDescriptor,
}

/// Opens the one file the embedded schema consists of. It imports nothing.
struct EmbeddedOnnxSchema;

impl protox::file::FileResolver for EmbeddedOnnxSchema {
    fn open_file(&self, name: &str) -> Result<protox::file::File, protox::Error> {
        if name == ONNX_SCHEMA_FILE {
            protox::file::File::from_source(name, ONNX_SCHEMA)
        } else {
            Err(protox::Error::file_not_found(name))
        }
    }
}

impl OnnxSchema {
    /// Compiles the embedded schema.
    pub(super) fn compile() -> error_stack::Result<Self, ModelWeightsError> {
        let mut compiler = protox::Compiler::with_file_resolver(EmbeddedOnnxSchema);
        compiler
            .open_file(ONNX_SCHEMA_FILE)
            .change_context(ModelWeightsError::Schema)?;
        let pool = compiler.descriptor_pool();
        let model = pool
            .get_message_by_name("onnx.ModelProto")
            .ok_or_else(|| Report::new(ModelWeightsError::Schema))?;
        let data_types = pool
            .get_enum_by_name("onnx.TensorProto.DataType")
            .ok_or_else(|| Report::new(ModelWeightsError::Schema))?;
        Ok(Self { model, data_types })
    }
}

/// One weight every session of the model is given.
struct SharedInitializer {
    name: String,
    value: StdArc<DynValue>,
}

/// The weights a model stores in its own file that its sessions on this node share, each held once.
pub(super) struct ModelWeights {
    initializers: Vec<SharedInitializer>,
}

/// The element types whose initializers every session of a model can be given: those ONNX stores as
/// little-endian numbers of a fixed width that a Rust number holds exactly. ONNX Runtime keeps
/// loading every other type for each session: 8-bit and 4-bit floats, 4-bit integers, booleans,
/// strings and complex numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SharedElement {
    F16,
    Bf16,
    F32,
    F64,
    I8,
    I16,
    I32,
    I64,
    U8,
    U16,
    U32,
    U64,
}

impl SharedElement {
    /// The element type of the ONNX data type numbered `data_type`, when its initializers can be
    /// shared.
    fn of(schema: &OnnxSchema, data_type: i32) -> Option<Self> {
        let value = schema.data_types.get_value(data_type)?;
        let element = match value.name() {
            "FLOAT16" => Self::F16,
            "BFLOAT16" => Self::Bf16,
            "FLOAT" => Self::F32,
            "DOUBLE" => Self::F64,
            "INT8" => Self::I8,
            "INT16" => Self::I16,
            "INT32" => Self::I32,
            "INT64" => Self::I64,
            "UINT8" => Self::U8,
            "UINT16" => Self::U16,
            "UINT32" => Self::U32,
            "UINT64" => Self::U64,
            _ => return None,
        };
        Some(element)
    }

    /// The bytes ONNX stores each element in.
    fn width(self) -> usize {
        match self {
            Self::I8 | Self::U8 => 1,
            Self::F16 | Self::Bf16 | Self::I16 | Self::U16 => 2,
            Self::F32 | Self::I32 | Self::U32 => 4,
            Self::F64 | Self::I64 | Self::U64 => 8,
        }
    }

    /// One tensor over `shape` holding the elements `raw` stores, in a buffer this process owns, as
    /// ONNX Runtime requires of an initializer it is given.
    fn tensor(self, shape: Vec<i64>, raw: &[u8]) -> Result<DynValue, ort::Error> {
        match self {
            Self::F16 => Self::owned(shape, Self::decoded(raw, half::f16::from_le_bytes)),
            Self::Bf16 => Self::owned(shape, Self::decoded(raw, half::bf16::from_le_bytes)),
            Self::F32 => Self::owned(shape, Self::decoded(raw, f32::from_le_bytes)),
            Self::F64 => Self::owned(shape, Self::decoded(raw, f64::from_le_bytes)),
            Self::I8 => Self::owned(shape, Self::decoded(raw, i8::from_le_bytes)),
            Self::I16 => Self::owned(shape, Self::decoded(raw, i16::from_le_bytes)),
            Self::I32 => Self::owned(shape, Self::decoded(raw, i32::from_le_bytes)),
            Self::I64 => Self::owned(shape, Self::decoded(raw, i64::from_le_bytes)),
            Self::U8 => Self::owned(shape, Self::decoded(raw, u8::from_le_bytes)),
            Self::U16 => Self::owned(shape, Self::decoded(raw, u16::from_le_bytes)),
            Self::U32 => Self::owned(shape, Self::decoded(raw, u32::from_le_bytes)),
            Self::U64 => Self::owned(shape, Self::decoded(raw, u64::from_le_bytes)),
        }
    }

    /// The elements `raw` stores, `WIDTH` little-endian bytes each; a float keeps every bit.
    fn decoded<const WIDTH: usize, T>(raw: &[u8], decode: fn([u8; WIDTH]) -> T) -> Vec<T> {
        let mut values = Vec::with_capacity(raw.len() / WIDTH);
        for chunk in raw.chunks_exact(WIDTH) {
            let mut bytes = [0; WIDTH];
            bytes.copy_from_slice(chunk);
            values.push(decode(bytes));
        }
        values
    }

    /// A tensor of `values` over `shape`, whose buffer the tensor keeps for as long as it lives.
    fn owned<T: PrimitiveTensorElementType + std::fmt::Debug + Clone + 'static>(
        shape: Vec<i64>,
        values: Vec<T>,
    ) -> Result<DynValue, ort::Error> {
        Ok(Tensor::from_array((shape, values))?.into_dyn())
    }
}

/// An initializer that every session of the model can be given: stored in the model's own file,
/// as raw little-endian bytes of an element type it shares, and not a graph input a run may
/// override.
struct Candidate {
    name: String,
    element: SharedElement,
    dims: Vec<i64>,
    raw: Bytes,
}

impl ModelWeights {
    /// No weights to share: every session of the model loads its own, as ONNX Runtime does.
    pub(super) fn none() -> Self {
        Self {
            initializers: Vec::new(),
        }
    }

    /// Reads the weights of the model at `path` that its sessions can share. A file this reader
    /// cannot read is reported and shares nothing: ONNX Runtime then loads its weights for each
    /// session, as it always did, and reports whatever keeps it from loading the model.
    pub(super) fn of_file(schema: &OnnxSchema, path: &Path) -> Self {
        let read = match std::fs::read(path) {
            Ok(model) => Self::read(schema, Bytes::from(model)),
            Err(error) => Err(Report::new(error).change_context(ModelWeightsError::Read)),
        };
        match read {
            Ok(weights) => weights,
            Err(error) => {
                Err::<(), _>(error)
                    .reported("read an inference model's weights for its sessions to share");
                Self::none()
            }
        }
    }

    /// Reads the initializers that every session of the model whose file holds `model` can be
    /// given, each into one tensor ONNX Runtime allocates.
    pub(super) fn read(
        schema: &OnnxSchema,
        model: Bytes,
    ) -> error_stack::Result<Self, ModelWeightsError> {
        let candidates = Candidate::all(schema, model)?;
        let mut initializers = Vec::with_capacity(candidates.len());
        for candidate in candidates {
            initializers.push(candidate.into_shared()?);
        }
        Ok(Self { initializers })
    }

    /// Gives a session these weights in place of the copies it would load from the model.
    pub(super) fn give(
        &self,
        builder: SessionBuilder,
    ) -> error_stack::Result<SessionBuilder, ort::Error> {
        let mut builder = builder;
        for initializer in &self.initializers {
            builder = builder
                .with_initializer(&initializer.name, StdArc::clone(&initializer.value))
                .map_err(ort::Error::<()>::from)?;
        }
        Ok(builder)
    }
}

impl Candidate {
    /// Every initializer of the model whose file holds `model` that its sessions can share, in the
    /// order the model stores them. A model without a graph shares none.
    fn all(schema: &OnnxSchema, model: Bytes) -> error_stack::Result<Vec<Self>, ModelWeightsError> {
        let model = DynamicMessage::decode(schema.model.clone(), model)
            .change_context(ModelWeightsError::Decode)?;
        let Some(graph) = message_field(&model, "graph") else {
            return Ok(Vec::new());
        };
        let mut inputs = HashSet::new();
        for input in repeated_field(graph, "input") {
            if let Value::Message(input) = input
                && let Some(name) = string_field(input, "name")
            {
                inputs.insert(name);
            }
        }
        let mut candidates = Vec::new();
        for initializer in repeated_field(graph, "initializer") {
            if let Value::Message(initializer) = initializer
                && let Some(candidate) = Self::of(schema, initializer, &inputs)
            {
                candidates.push(candidate);
            }
        }
        Ok(candidates)
    }

    /// The initializer `tensor` as one the sessions can share, or `None` when ONNX Runtime keeps
    /// loading it for each session: a graph input a run may override, a tensor stored beside the
    /// model, in typed fields or empty, or one whose type or shape its bytes do not fill exactly.
    fn of(schema: &OnnxSchema, tensor: &DynamicMessage, inputs: &HashSet<&str>) -> Option<Self> {
        let name = string_field(tensor, "name")?;
        if name.is_empty() || inputs.contains(name) {
            return None;
        }
        match tensor.get_field_by_name("data_location").as_deref() {
            Some(Value::EnumNumber(0)) => {}
            // Stored in a file beside the model, which ONNX Runtime maps or packs for itself.
            _ => return None,
        }
        let raw = match tensor.get_field_by_name("raw_data") {
            Some(Cow::Borrowed(Value::Bytes(raw))) if !raw.is_empty() => raw.clone(),
            _ => return None,
        };
        let data_type = match tensor.get_field_by_name("data_type").as_deref() {
            Some(Value::I32(data_type)) => *data_type,
            _ => return None,
        };
        let element = SharedElement::of(schema, data_type)?;
        let mut dims = Vec::new();
        let mut count = 1_usize;
        for dim in repeated_field(tensor, "dims") {
            let Value::I64(dim) = dim else {
                return None;
            };
            let extent = usize::try_from(*dim).ok()?;
            count = count.checked_mul(extent)?;
            dims.push(*dim);
        }
        if count.checked_mul(element.width())? != raw.len() {
            return None;
        }
        Some(Self {
            name: name.to_owned(),
            element,
            dims,
            raw,
        })
    }

    /// The tensor every session of the model is given in place of this initializer.
    fn into_shared(self) -> error_stack::Result<SharedInitializer, ModelWeightsError> {
        let Self {
            name,
            element,
            dims,
            raw,
        } = self;
        let value = element
            .tensor(dims, &raw)
            .change_context_lazy(|| ModelWeightsError::Tensor { name: name.clone() })?;
        Ok(SharedInitializer {
            name,
            value: StdArc::new(value),
        })
    }
}

/// The message field `name` of `message`, when the message sets it.
fn message_field<'a>(message: &'a DynamicMessage, name: &str) -> Option<&'a DynamicMessage> {
    match message.get_field_by_name(name) {
        Some(Cow::Borrowed(Value::Message(field))) => Some(field),
        _ => None,
    }
}

/// The string field `name` of `message`, when the message sets it.
fn string_field<'a>(message: &'a DynamicMessage, name: &str) -> Option<&'a str> {
    match message.get_field_by_name(name) {
        Some(Cow::Borrowed(Value::String(field))) => Some(field.as_str()),
        _ => None,
    }
}

/// The values of the repeated field `name` of `message`, none when it holds none.
fn repeated_field<'a>(message: &'a DynamicMessage, name: &str) -> &'a [Value] {
    match message.get_field_by_name(name) {
        Some(Cow::Borrowed(Value::List(values))) => values,
        _ => &[],
    }
}

#[cfg(test)]
mod tests;
