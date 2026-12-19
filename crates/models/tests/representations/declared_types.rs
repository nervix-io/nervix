//! A declared type keeps itself through the Arrow data type it is carried as, and an Arrow data type
//! reads as the declared type it represents, or fails with a typed refusal.
//!
//! The valid domain is every type a schema field declares: a scalar, or a `VEC` or fixed `ARRAY` of
//! declared types nested to the generator's depth, each fixed length from 1 to `i32::MAX`, the
//! longest fixed-size list Arrow carries. Reading an Arrow type is canonicalizing: a nanosecond
//! timestamp is a `DATETIME` whatever zone it names, and a list element's field name and
//! nullability are not part of the declared type. That contract is tested on arbitrary Arrow types
//! against a reference reading.

use arrow_schema::{DataType, Field, TimeUnit};
use nervix_arbitrary::{Arbitrary, Domain, Entropy};
use nervix_models::{ParseAsType, UndeclaredArrowType};
use nervix_primitives::sync::StdArc;

/// How deep the arbitrary Arrow types nest lists. Deep enough for a list of lists of lists, which
/// is past every depth a refusal or a canonical reading behaves differently at.
const ARROW_TYPE_DEPTH: u8 = 3;

#[test]
fn bolero_declared_types_round_trip_through_their_arrow_representation() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Plexus);
            let declared = arbitrary.declared_type();
            let data_type = declared.arrow_data_type();
            assert_eq!(
                ParseAsType::try_from(&data_type),
                Ok(declared.clone()),
                "{declared} is carried as {data_type}"
            );
        });
}

#[test]
fn bolero_arrow_types_read_as_the_declared_type_they_represent_or_are_refused() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .for_each(|bytes: &[u8]| {
            let mut entropy = Entropy::new(bytes);
            let data_type = arbitrary_data_type(&mut entropy, ARROW_TYPE_DEPTH);
            let read = ParseAsType::try_from(&data_type);
            assert_eq!(read, reference_reading(&data_type), "{data_type}");
            if let Ok(declared) = read {
                assert_eq!(
                    ParseAsType::try_from(&declared.arrow_data_type()),
                    Ok(declared.clone()),
                    "{declared} read from {data_type} must be a fixed point"
                );
            }
        });
}

/// An Arrow type built from the leaves a declared type is carried as, leaves no declared type is
/// carried as, and lists and fixed-size lists of them with any field name, nullability and length.
fn arbitrary_data_type(entropy: &mut Entropy<'_>, depth: u8) -> DataType {
    let Some(below) = depth.checked_sub(1) else {
        return arbitrary_leaf(entropy);
    };
    match entropy.byte() % 4 {
        0 => DataType::List(arbitrary_element(entropy, below)),
        1 => {
            let element = arbitrary_element(entropy, below);
            DataType::FixedSizeList(element, arbitrary_length(entropy))
        }
        _ => arbitrary_leaf(entropy),
    }
}

/// The field of a list element: either the name and nullability a declared type is carried with, or
/// another name and a nullable element.
fn arbitrary_element(entropy: &mut Entropy<'_>, depth: u8) -> StdArc<Field> {
    let data_type = arbitrary_data_type(entropy, depth);
    let field = if entropy.flag() {
        Field::new("item", data_type, false)
    } else {
        Field::new("element", data_type, true)
    };
    StdArc::new(field)
}

/// A fixed-size list length: the boundaries of the positive range and the non-positive lengths an
/// Arrow type can hold.
fn arbitrary_length(entropy: &mut Entropy<'_>) -> i32 {
    entropy.pick([1, 2, 3, i32::MAX, 0, -1, i32::MIN])
}

fn arbitrary_leaf(entropy: &mut Entropy<'_>) -> DataType {
    match entropy.up_to(22) {
        0 => DataType::UInt8,
        1 => DataType::Int8,
        2 => DataType::UInt16,
        3 => DataType::Int16,
        4 => DataType::UInt32,
        5 => DataType::Int32,
        6 => DataType::UInt64,
        7 => DataType::Int64,
        8 => DataType::Float32,
        9 => DataType::Float64,
        10 => DataType::Boolean,
        11 => DataType::Utf8,
        12 => DataType::Binary,
        13 => DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
        14 => DataType::Timestamp(TimeUnit::Nanosecond, None),
        15 => DataType::Timestamp(TimeUnit::Nanosecond, Some("Europe/Berlin".into())),
        16 => DataType::Duration(TimeUnit::Nanosecond),
        17 => DataType::Date32,
        18 => DataType::LargeUtf8,
        19 => DataType::Timestamp(TimeUnit::Millisecond, None),
        20 => DataType::Duration(TimeUnit::Second),
        21 => DataType::Float16,
        _ => DataType::Null,
    }
}

/// The declared type `data_type` represents, read independently of the vocabulary: a list checks
/// its length before its element, and the innermost type no declared type is carried as is the one
/// refused.
fn reference_reading(data_type: &DataType) -> Result<ParseAsType, UndeclaredArrowType> {
    let declared = match data_type {
        DataType::UInt8 => ParseAsType::U8,
        DataType::Int8 => ParseAsType::I8,
        DataType::UInt16 => ParseAsType::U16,
        DataType::Int16 => ParseAsType::I16,
        DataType::UInt32 => ParseAsType::U32,
        DataType::Int32 => ParseAsType::I32,
        DataType::UInt64 => ParseAsType::U64,
        DataType::Int64 => ParseAsType::I64,
        DataType::Float32 => ParseAsType::F32,
        DataType::Float64 => ParseAsType::F64,
        DataType::Boolean => ParseAsType::Bool,
        DataType::Utf8 => ParseAsType::String,
        DataType::Binary => ParseAsType::Bytes,
        DataType::Timestamp(TimeUnit::Nanosecond, _) => ParseAsType::Datetime,
        DataType::Duration(TimeUnit::Nanosecond) => ParseAsType::Duration,
        DataType::List(element) => ParseAsType::Vec {
            element: Box::new(reference_reading(element.data_type())?),
        },
        DataType::FixedSizeList(element, length) => {
            let positive = match u32::try_from(*length) {
                Ok(length) => std::num::NonZeroU32::new(length),
                Err(_) => None,
            };
            let Some(len) = positive else {
                return Err(UndeclaredArrowType::NonPositiveLength(*length));
            };
            ParseAsType::Array {
                element: Box::new(reference_reading(element.data_type())?),
                len,
            }
        }
        unrepresented => return Err(UndeclaredArrowType::Unrepresented(unrepresented.clone())),
    };
    Ok(declared)
}
