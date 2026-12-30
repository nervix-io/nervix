//! The store-encoding declarations of every row store and the type positions they are read at.
//!
//! Layer: test harness.
//! - **Owns.** Evidence that every row store declares one encoding for every Nervix type at every
//!   depth, and the declared domains each store's representation holds.
//! - **Depends on.** The store-encoding vocabulary and each row store's declaration.
//! - **Must not know.** Drivers, the registry or runtime batches.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "qualifies the store-encoding declarations")
)]

use std::num::NonZeroU32;

use meticulous::{OptionExt as _, ResultExt as _};

use super::*;
use crate::{
    CLICKHOUSE_STORE_ENCODINGS, ICEBERG_STORE_ENCODINGS, MONGODB_STORE_ENCODINGS,
    MYSQL_STORE_ENCODINGS, POSTGRES_STORE_ENCODINGS, SNOWFLAKE_STORE_ENCODINGS,
};

/// Every row store's declaration, named by its emitter entity.
const STORES: [(&str, &StoreEncodings); 6] = [
    ("CLICKHOUSE TABLE", &CLICKHOUSE_STORE_ENCODINGS),
    ("ICEBERG TABLE", &ICEBERG_STORE_ENCODINGS),
    ("MONGODB COLLECTION", &MONGODB_STORE_ENCODINGS),
    ("MYSQL TABLE", &MYSQL_STORE_ENCODINGS),
    ("POSTGRES TABLE", &POSTGRES_STORE_ENCODINGS),
    ("SNOWFLAKE TABLE", &SNOWFLAKE_STORE_ENCODINGS),
];

fn scalar_type(scalar: StoreScalar) -> ParseAsType {
    match scalar {
        StoreScalar::Bool => ParseAsType::Bool,
        StoreScalar::U8 => ParseAsType::U8,
        StoreScalar::I8 => ParseAsType::I8,
        StoreScalar::U16 => ParseAsType::U16,
        StoreScalar::I16 => ParseAsType::I16,
        StoreScalar::U32 => ParseAsType::U32,
        StoreScalar::I32 => ParseAsType::I32,
        StoreScalar::U64 => ParseAsType::U64,
        StoreScalar::I64 => ParseAsType::I64,
        StoreScalar::F32 => ParseAsType::F32,
        StoreScalar::F64 => ParseAsType::F64,
        StoreScalar::String => ParseAsType::String,
        StoreScalar::Bytes => ParseAsType::Bytes,
        StoreScalar::Datetime => ParseAsType::Datetime,
        StoreScalar::Duration => ParseAsType::Duration,
        StoreScalar::Decimal => ParseAsType::Decimal(
            crate::DecimalType::new(10, 2).assured("ten digits, two after the point"),
        ),
    }
}

/// `scalar` nested in lists as `shape` describes, outermost first: `true` for a fixed `ARRAY` of
/// two, `false` for a `VEC`.
fn nested(scalar: StoreScalar, shape: &[bool]) -> ParseAsType {
    let length = NonZeroU32::new(2).assured("two is positive");
    let mut ty = scalar_type(scalar);
    for array in shape.iter().rev() {
        ty = match array {
            true => ParseAsType::Array {
                element: Box::new(ty),
                len: length,
            },
            false => ParseAsType::Vec {
                element: Box::new(ty),
            },
        };
    }
    ty
}

#[test]
fn every_scalar_is_listed_once_in_the_order_its_index_names() {
    for (index, scalar) in StoreScalar::ALL.iter().enumerate() {
        assert_eq!(scalar.index(), index, "{scalar}");
    }
    for (store, encodings) in STORES {
        for table in [encodings.top_levels(), encodings.elements()] {
            let listed: Vec<StoreScalar> = table.iter().map(|entry| entry.scalar).collect();
            assert_eq!(listed, StoreScalar::ALL, "{store}");
        }
    }
}

#[test]
#[should_panic(expected = "every scalar type once")]
fn a_table_that_lists_a_type_out_of_order_is_refused() {
    let mut table = MONGODB_STORE_ENCODINGS.top_level;
    table.swap(0, 1);
    std::hint::black_box(StoreEncodings::new(
        table,
        "Array",
        MONGODB_STORE_ENCODINGS.elements,
    ));
}

#[test]
#[should_panic(expected = "names the type it narrows")]
fn a_domain_that_narrows_another_type_is_refused() {
    let mut table = MONGODB_STORE_ENCODINGS.top_level;
    table[StoreScalar::Bool.index()] = ScalarEncoding::new(
        StoreScalar::Bool,
        StoreEncoding::narrowed("Boolean", StorePrecision::Finite),
    );
    std::hint::black_box(StoreEncodings::new(
        table,
        "Array",
        MONGODB_STORE_ENCODINGS.elements,
    ));
}

#[test]
fn every_store_refuses_a_duration_at_every_depth() {
    for (store, encodings) in STORES {
        for shape in [&[][..], &[false], &[true, false]] {
            let ty = nested(StoreScalar::Duration, shape);
            assert!(
                matches!(encodings.of(&ty), StoreEncoding::Rejected { .. }),
                "{store}: {ty}"
            );
        }
    }
}

#[test]
fn each_store_declares_the_values_its_representation_cannot_hold() {
    let refused = |encodings: &StoreEncodings, ty: &ParseAsType| match encodings.of(ty) {
        StoreEncoding::Native { precision, .. } => Ok(precision),
        StoreEncoding::Rejected { reason } => Err(reason),
    };
    let float = nested(StoreScalar::F64, &[]);
    let floats = nested(StoreScalar::F64, &[false]);
    let instant = nested(StoreScalar::Datetime, &[]);
    let instants = nested(StoreScalar::Datetime, &[true, false]);
    let unsigned = nested(StoreScalar::U64, &[]);
    let unsigned_list = nested(StoreScalar::U64, &[false]);

    for ty in [&float, &floats] {
        assert_eq!(
            refused(&POSTGRES_STORE_ENCODINGS, ty),
            Ok(StorePrecision::Exact)
        );
    }
    for ty in [&instant, &instants] {
        assert_eq!(
            refused(&POSTGRES_STORE_ENCODINGS, ty),
            Ok(StorePrecision::WholeMicroseconds)
        );
    }
    for ty in [&unsigned, &unsigned_list] {
        assert_eq!(
            refused(&POSTGRES_STORE_ENCODINGS, ty),
            Ok(StorePrecision::SignedSixtyFourBit)
        );
    }

    // MySQL holds no non-finite double at either level.
    assert_eq!(
        refused(&MYSQL_STORE_ENCODINGS, &float),
        Ok(StorePrecision::Finite)
    );
    assert_eq!(
        refused(&MYSQL_STORE_ENCODINGS, &floats),
        Ok(StorePrecision::Finite)
    );

    // ClickHouse's native floats preserve non-finite values at either level.
    assert_eq!(
        refused(&CLICKHOUSE_STORE_ENCODINGS, &float),
        Ok(StorePrecision::Exact)
    );
    assert_eq!(
        refused(&CLICKHOUSE_STORE_ENCODINGS, &floats),
        Ok(StorePrecision::Exact)
    );

    // BSON keeps every float, whole milliseconds and the signed 64-bit range, at every depth.
    assert_eq!(
        refused(&MONGODB_STORE_ENCODINGS, &floats),
        Ok(StorePrecision::Exact)
    );
    assert_eq!(
        refused(&MONGODB_STORE_ENCODINGS, &instants),
        Ok(StorePrecision::WholeMilliseconds)
    );
    assert_eq!(
        refused(&MONGODB_STORE_ENCODINGS, &unsigned_list),
        Ok(StorePrecision::SignedSixtyFourBit)
    );

    // Iceberg keeps every float and whole microseconds, and has no unsigned 64-bit type.
    assert_eq!(
        refused(&ICEBERG_STORE_ENCODINGS, &floats),
        Ok(StorePrecision::Exact)
    );
    assert_eq!(
        refused(&ICEBERG_STORE_ENCODINGS, &instants),
        Ok(StorePrecision::WholeMicroseconds)
    );
    assert!(refused(&ICEBERG_STORE_ENCODINGS, &unsigned).is_err());
    assert!(refused(&ICEBERG_STORE_ENCODINGS, &unsigned_list).is_err());

    // Snowflake keeps every 64-bit float, instant and integer at every depth, and holds a 32-bit
    // float only as a 64-bit one, which is another type.
    for ty in [
        &float,
        &floats,
        &instant,
        &instants,
        &unsigned,
        &unsigned_list,
    ] {
        assert_eq!(
            refused(&SNOWFLAKE_STORE_ENCODINGS, ty),
            Ok(StorePrecision::Exact),
            "{ty}"
        );
    }
    for shape in [&[][..], &[false], &[true, false]] {
        let single = nested(StoreScalar::F32, shape);
        let reason = refused(&SNOWFLAKE_STORE_ENCODINGS, &single)
            .expect_err("Snowflake has no 32-bit float");
        assert!(reason.contains("convert the value to F64"), "{reason}");
    }
}

#[cfg(feature = "arrow")]
#[test]
fn a_type_and_its_arrow_shape_name_the_same_position() {
    for scalar in StoreScalar::ALL {
        for shape in [&[][..], &[false], &[true], &[false, true, false]] {
            let ty = nested(scalar, shape);
            assert_eq!(
                StoreScalar::innermost_of(&ty.arrow_data_type()),
                Some(StoreScalar::innermost(&ty)),
                "{ty}"
            );
        }
    }
    assert_eq!(StoreScalar::innermost_of(&DataType::Null), None);
}

#[cfg(feature = "arrow")]
#[test]
fn decimal_type_admission_uses_the_declared_precision_at_every_list_depth() {
    let stores = [
        (&CLICKHOUSE_STORE_ENCODINGS, 76),
        (&MONGODB_STORE_ENCODINGS, 34),
        (&ICEBERG_STORE_ENCODINGS, 38),
    ];
    for precision in 1..=76 {
        for scale in 0..=precision {
            let decimal = DecimalType::new(u64::from(precision), u64::from(scale))
                .assured("each scale is within the current decimal type's precision");
            let scalar = ParseAsType::Decimal(decimal);
            let list = ParseAsType::Vec {
                element: Box::new(ParseAsType::Array {
                    element: Box::new(scalar.clone()),
                    len: NonZeroU32::new(2).assured("the test array has two elements"),
                }),
            };
            for (ty, nested) in [(&scalar, false), (&list, true)] {
                // A Snowflake NUMBER holds 38 digits, and at most 37 of them after the point.
                let expected = if precision > 38 {
                    Some(StoreTypeRefusal::DecimalPrecision {
                        decimal,
                        maximum_digits: 38,
                        nested,
                    })
                } else if scale > 37 {
                    Some(StoreTypeRefusal::DecimalScale {
                        decimal,
                        maximum_scale: 37,
                        nested,
                    })
                } else {
                    None
                };
                let actual = SNOWFLAKE_STORE_ENCODINGS.type_refusal(&ty.arrow_data_type());
                assert_eq!(actual, expected, "{ty} in Snowflake");
            }
            for (encoding, maximum_digits) in stores {
                for (ty, nested) in [(&scalar, false), (&list, true)] {
                    let actual = encoding.type_refusal(&ty.arrow_data_type());
                    let expected = (precision > maximum_digits).then_some(
                        StoreTypeRefusal::DecimalPrecision {
                            decimal,
                            maximum_digits,
                            nested,
                        },
                    );
                    assert_eq!(actual, expected, "{ty} with limit {maximum_digits}");
                }
            }
        }
    }
}

#[cfg(feature = "arrow")]
#[test]
fn a_type_that_nests_more_lists_than_its_store_writes_is_refused() {
    let maximum_levels = crate::SNOWFLAKE_LIST_LEVELS;
    let mut ty = ParseAsType::I64;
    for levels in 1..=maximum_levels + 1 {
        // Both kinds of list count, and a list of lists counts each of them.
        ty = if levels % 2 == 0 {
            ParseAsType::Array {
                element: Box::new(ty),
                len: NonZeroU32::new(3).assured("the test array has three elements"),
            }
        } else {
            ParseAsType::Vec {
                element: Box::new(ty),
            }
        };
        let expected = (levels > maximum_levels).then_some(StoreTypeRefusal::ListLevels {
            levels,
            maximum_levels,
        });
        for (store, encodings) in STORES {
            let refused = encodings.type_refusal(&ty.arrow_data_type());
            match encodings.maximum_list_levels() {
                Some(_) => assert_eq!(refused, expected, "{store}: {levels} levels"),
                None => assert_eq!(refused, None, "{store}: {levels} levels"),
            }
        }
    }
    assert_eq!(
        SNOWFLAKE_STORE_ENCODINGS.maximum_list_levels(),
        Some(maximum_levels)
    );
}

#[test]
fn bolero_every_type_resolves_to_its_innermost_scalars_one_encoding_in_every_store() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(16)
        .with_type::<(u8, Vec<bool>)>()
        .for_each(|(selector, shape)| {
            let scalar = StoreScalar::ALL[usize::from(*selector) % StoreScalar::COUNT];
            let depth = shape.len().min(6);
            let shape = &shape[..depth];
            let ty = nested(scalar, shape);
            let position = StoreScalar::innermost(&ty);
            assert_eq!(position.scalar, scalar);
            assert_eq!(position.nested, depth > 0);
            for (store, encodings) in STORES {
                let expected = match depth {
                    0 => encodings.top_level(scalar),
                    _ => encodings.element(scalar),
                };
                assert_eq!(encodings.of(&ty), expected, "{store}: {ty}");
                if let StoreEncoding::Native { precision, .. } = expected {
                    assert!(precision.describes(scalar), "{store}: {ty}");
                }
            }
        });
}
