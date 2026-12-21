//! Layer: harness.
//! Owns: evidence that the weights a model's sessions share are exactly the initializers stored in
//! the model's own file as raw numbers of a type a Rust number holds exactly, that each holds every
//! bit its model stores, and that no file makes the reader fail otherwise.
//! Depends on: the production reader, the embedded schema and generated models.
//! Must not know: sessions, branches or how a session's memory is counted.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks what a model's sessions share")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use prost::Message as _;

use super::*;

/// The ONNX data types the generated models store their initializers as, numbered as ONNX 1.24.0
/// numbers them: every type the reader shares, and the others it leaves to ONNX Runtime, from
/// strings and booleans to 8-bit floats and four-bit numbers.
const DATA_TYPES: [i32; 23] = [
    1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
];

fn schema() -> OnnxSchema {
    OnnxSchema::compile().assured("the embedded schema compiles")
}

/// One initializer a generated model stores.
struct Stored {
    name: String,
    data_type: i32,
    dims: Vec<i64>,
    raw: Option<Vec<u8>>,
    external: bool,
    input: bool,
}

impl Stored {
    /// Whether the reader shares it, by the rule this module documents.
    fn shared(&self, schema: &OnnxSchema) -> bool {
        let Some(raw) = &self.raw else {
            return false;
        };
        let Some(element) = SharedElement::of(schema, self.data_type) else {
            return false;
        };
        let mut count = 1_usize;
        for dim in &self.dims {
            let Ok(extent) = usize::try_from(*dim) else {
                return false;
            };
            count = match count.checked_mul(extent) {
                Some(count) => count,
                None => return false,
            };
        }
        !self.name.is_empty()
            && !self.input
            && !self.external
            && !raw.is_empty()
            && count.checked_mul(element.width()) == Some(raw.len())
    }
}

/// The ONNX model file holding `stored`, encoded through the embedded schema.
fn model_file(schema: &OnnxSchema, stored: &[Stored]) -> Vec<u8> {
    let pool = schema.model.parent_pool();
    let message = |name: &str| {
        DynamicMessage::new(
            pool.get_message_by_name(name)
                .assured("the embedded schema declares every message a model needs"),
        )
    };
    let mut graph = message("onnx.GraphProto");
    let mut initializers = Vec::new();
    let mut inputs = Vec::new();
    for tensor in stored {
        let mut initializer = message("onnx.TensorProto");
        initializer.set_field_by_name("name", Value::String(tensor.name.clone()));
        initializer.set_field_by_name("data_type", Value::I32(tensor.data_type));
        initializer.set_field_by_name(
            "dims",
            Value::List(tensor.dims.iter().copied().map(Value::I64).collect()),
        );
        if let Some(raw) = &tensor.raw {
            initializer.set_field_by_name("raw_data", Value::Bytes(Bytes::from(raw.clone())));
        }
        if tensor.external {
            initializer.set_field_by_name("data_location", Value::EnumNumber(1));
        }
        initializers.push(Value::Message(initializer));
        if tensor.input {
            let mut input = message("onnx.ValueInfoProto");
            input.set_field_by_name("name", Value::String(tensor.name.clone()));
            inputs.push(Value::Message(input));
        }
    }
    graph.set_field_by_name("initializer", Value::List(initializers));
    graph.set_field_by_name("input", Value::List(inputs));
    let mut model = DynamicMessage::new(schema.model.clone());
    model.set_field_by_name("ir_version", Value::I64(8));
    model.set_field_by_name("graph", Value::Message(graph));
    model.encode_to_vec()
}

#[test]
fn the_embedded_schema_compiles_and_names_every_data_type_the_reader_shares() {
    let schema = schema();
    for name in [
        "FLOAT16", "BFLOAT16", "FLOAT", "DOUBLE", "INT8", "INT16", "INT32", "INT64", "UINT8",
        "UINT16", "UINT32", "UINT64",
    ] {
        let value = schema
            .data_types
            .get_value_by_name(name)
            .verified("ONNX 1.24.0 declares every listed data type");
        assert!(
            SharedElement::of(&schema, value.number()).is_some(),
            "{name} is shared"
        );
    }
    for name in [
        "UNDEFINED",
        "STRING",
        "BOOL",
        "COMPLEX64",
        "COMPLEX128",
        "FLOAT8E4M3FN",
        "FLOAT8E4M3FNUZ",
        "FLOAT8E5M2",
        "FLOAT8E5M2FNUZ",
        "UINT4",
        "INT4",
    ] {
        let value = schema
            .data_types
            .get_value_by_name(name)
            .verified("ONNX 1.24.0 declares every listed data type");
        assert!(
            SharedElement::of(&schema, value.number()).is_none(),
            "{name} is left to ONNX Runtime"
        );
    }
}

/// A shared initializer holds exactly the elements its model stores, every bit of a float included.
#[test]
fn a_shared_initializer_holds_exactly_the_elements_its_model_stores() {
    crate::runtime::loaded_onnx_environment();
    let floats = [f32::from_bits(0x7fc0_1234), -0.0, f32::MIN_POSITIVE, 1.5];
    let mut raw = Vec::new();
    for value in floats {
        raw.extend_from_slice(&value.to_le_bytes());
    }
    let tensor = SharedElement::F32
        .tensor(vec![2, 2], &raw)
        .assured("four floats fill a tensor of two by two");
    let (shape, values) = tensor
        .try_extract_tensor::<f32>()
        .assured("the tensor holds F32 elements");
    assert_eq!(&**shape, &[2, 2]);
    let bits: Vec<u32> = values.iter().map(|value| value.to_bits()).collect();
    let stored: Vec<u32> = floats.iter().map(|value| value.to_bits()).collect();
    assert_eq!(bits, stored);
    let mut raw = Vec::new();
    for value in [i64::MIN, -1, i64::MAX] {
        raw.extend_from_slice(&value.to_le_bytes());
    }
    let tensor = SharedElement::I64
        .tensor(vec![3], &raw)
        .assured("three integers fill a tensor of three");
    let (_, values) = tensor
        .try_extract_tensor::<i64>()
        .assured("the tensor holds I64 elements");
    assert_eq!(values, [i64::MIN, -1, i64::MAX]);
    let tensor = SharedElement::U8
        .tensor(vec![3], &[0, 7, 255])
        .assured("three bytes fill a tensor of three");
    let (_, values) = tensor
        .try_extract_tensor::<u8>()
        .assured("the tensor holds U8 elements");
    assert_eq!(values, [0, 7, 255]);
    let halves = [0x7e01_u16, 0x8000, 0x3c00];
    let mut raw = Vec::new();
    for bits in halves {
        raw.extend_from_slice(&bits.to_le_bytes());
    }
    let tensor = SharedElement::F16
        .tensor(vec![3], &raw)
        .assured("three halves fill a tensor of three");
    let (_, values) = tensor
        .try_extract_tensor::<half::f16>()
        .assured("the tensor holds F16 elements");
    let bits: Vec<u16> = values.iter().map(|value| value.to_bits()).collect();
    assert_eq!(bits, halves);
    let tensor = SharedElement::Bf16
        .tensor(vec![3], &raw)
        .assured("three brain floats fill a tensor of three");
    let (_, values) = tensor
        .try_extract_tensor::<half::bf16>()
        .assured("the tensor holds BF16 elements");
    let bits: Vec<u16> = values.iter().map(|value| value.to_bits()).collect();
    assert_eq!(bits, halves);
}

#[test]
fn the_reader_shares_raw_fixed_width_initializers_and_leaves_every_other_one() {
    let schema = schema();
    let stored = vec![
        Stored {
            name: "table".to_string(),
            data_type: 1,
            dims: vec![2, 3],
            raw: Some(vec![7; 24]),
            external: false,
            input: false,
        },
        Stored {
            name: "packed".to_string(),
            data_type: 22,
            dims: vec![3],
            raw: Some(vec![0x21, 0x03]),
            external: false,
            input: false,
        },
        Stored {
            name: "typed".to_string(),
            data_type: 7,
            dims: vec![1],
            raw: None,
            external: false,
            input: false,
        },
        Stored {
            name: "beside".to_string(),
            data_type: 1,
            dims: vec![1],
            raw: Some(vec![0; 4]),
            external: true,
            input: false,
        },
        Stored {
            name: "overridable".to_string(),
            data_type: 1,
            dims: vec![1],
            raw: Some(vec![0; 4]),
            external: false,
            input: true,
        },
        Stored {
            name: "short".to_string(),
            data_type: 1,
            dims: vec![2],
            raw: Some(vec![0; 4]),
            external: false,
            input: false,
        },
        Stored {
            name: "words".to_string(),
            data_type: 8,
            dims: vec![1],
            raw: Some(vec![1]),
            external: false,
            input: false,
        },
    ];
    let candidates = Candidate::all(&schema, Bytes::from(model_file(&schema, &stored)))
        .assured("a generated model decodes");
    let names: Vec<&str> = candidates
        .iter()
        .map(|candidate| candidate.name.as_str())
        .collect();
    assert_eq!(names, ["table"]);
    assert_eq!(candidates[0].element, SharedElement::F32);
    assert_eq!(candidates[0].dims, [2, 3]);
    assert_eq!(candidates[0].raw.as_ref(), &[7; 24]);
}

#[test]
fn a_file_that_is_not_a_model_is_refused_and_a_model_without_a_graph_shares_nothing() {
    let schema = schema();
    let refused = Candidate::all(&schema, Bytes::from_static(&[0xff, 0xff, 0xff]));
    assert!(refused.is_err());
    let empty = Candidate::all(&schema, Bytes::new()).assured("an empty message decodes");
    assert!(empty.is_empty());
}

/// Every generated model shares exactly the initializers the rule admits, each with its stored
/// name, type, dimensions and bytes, in the order the model stores them.
#[test]
fn bolero_model_weights_share_exactly_the_initializers_sessions_can_take() {
    let schema = schema();
    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .for_each(|bytes: &[u8]| {
            let mut entropy = nervix_arbitrary::Entropy::new(bytes);
            let count = entropy.count(8);
            let mut stored = Vec::with_capacity(count);
            for index in 0..count {
                let data_type = entropy.pick(DATA_TYPES);
                let rank = entropy.count(3);
                let mut dims = Vec::with_capacity(rank);
                for _ in 0..rank {
                    // Mostly small extents, sometimes one below zero, which no tensor has.
                    let extent = i64::from(entropy.byte() % 4)
                        .checked_sub(i64::from(entropy.flag()))
                        .assured("a small extent less one fits an i64");
                    dims.push(extent);
                }
                let raw = if entropy.flag() {
                    let length = entropy.count(40);
                    Some((0..length).map(|_| entropy.byte()).collect())
                } else {
                    None
                };
                stored.push(Stored {
                    name: if entropy.byte() % 8 == 0 {
                        String::new()
                    } else {
                        format!("weight_{index}")
                    },
                    data_type,
                    dims,
                    raw,
                    external: entropy.byte() % 6 == 0,
                    input: entropy.byte() % 6 == 0,
                });
            }
            let candidates = Candidate::all(&schema, Bytes::from(model_file(&schema, &stored)))
                .assured("a generated model decodes");
            let expected: Vec<&Stored> = stored
                .iter()
                .filter(|tensor| tensor.shared(&schema))
                .collect();
            assert_eq!(candidates.len(), expected.len());
            for (candidate, tensor) in candidates.iter().zip(expected) {
                assert_eq!(candidate.name, tensor.name);
                assert_eq!(candidate.dims, tensor.dims);
                let raw = tensor
                    .raw
                    .as_deref()
                    .verified("a shared initializer stores bytes");
                assert_eq!(candidate.raw.as_ref(), raw);
                let element = SharedElement::of(&schema, tensor.data_type)
                    .verified("a shared initializer has a type the reader shares");
                assert_eq!(candidate.element, element);
            }
        });
}

/// Whatever a file holds, the reader refuses it or shares only initializers whose bytes fill
/// exactly the tensor their type and dimensions describe.
#[test]
fn bolero_model_weights_refuse_or_share_only_consistent_initializers_from_any_file() {
    let schema = schema();
    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .for_each(|bytes: &[u8]| {
            let Ok(candidates) = Candidate::all(&schema, Bytes::copy_from_slice(bytes)) else {
                return;
            };
            for candidate in candidates {
                assert!(!candidate.name.is_empty());
                let mut count = 1_usize;
                for dim in &candidate.dims {
                    let extent =
                        usize::try_from(*dim).verified("the reader shares no negative extent");
                    count = count
                        .checked_mul(extent)
                        .verified("the reader shares no shape past memory");
                }
                assert_eq!(
                    count.checked_mul(candidate.element.width()),
                    Some(candidate.raw.len())
                );
                assert!(!candidate.raw.is_empty());
            }
        });
}
