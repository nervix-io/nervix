//! Field descriptions through the typed field list, as a binding passes a host's description one
//! type level at a time.
//!
//! A field is described by its levels from its own type inwards, each a `FieldType` with the
//! element count of a fixed-size list or, for a decimal, its digits, and the list yields the
//! original field. Every scalar level names its scalar back through the type's kind.

use std::{num::NonZeroU32, ops::RangeInclusive};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain, Entropy};
use nervix_models::{DecimalType, FieldName, ParseAsType, SchemaField};

use crate::{FieldType, Fields, TypeKind, TypeLevels};

/// The most lists the field list lets one field nest.
const MAX_LISTS: u64 = 32;

/// The most elements a fixed-size list level holds: `INT32_MAX`.
const MAX_FIXED_LENGTH: u32 = i32::MAX.cast_unsigned();

/// The most fields one generated list holds.
const FIELDS: usize = 4;

/// One level of a field's type as a binding passes it: its type, and the element count of a
/// fixed-size list, which is zero for every other level, or a decimal's digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TypedLevel {
    field_type: FieldType,
    length: u32,
    decimal: Option<DecimalType>,
}

impl TypedLevel {
    fn of(ty: &ParseAsType) -> Self {
        let length = match ty {
            ParseAsType::Array { len, .. } => len.get(),
            _ => 0,
        };
        let decimal = match ty {
            ParseAsType::Decimal(decimal) => Some(*decimal),
            _ => None,
        };
        Self {
            field_type: FieldType::from(ty),
            length,
            decimal,
        }
    }
}

/// The levels of `ty`, from its own type inwards, as a binding passes them.
fn levels(ty: &ParseAsType) -> Vec<TypedLevel> {
    let levels = TypeLevels::of(ty);
    let mut typed = Vec::with_capacity(levels.count());
    for level in 0..levels.count() {
        let level = levels
            .get(level)
            .assured("every level below the count exists");
        typed.push(TypedLevel::of(level));
    }
    typed
}

/// Any scalar the vocabulary has, a decimal of any digits included.
fn scalar(arbitrary: &mut Arbitrary<'_>) -> ParseAsType {
    arbitrary.scalar_type()
}

/// An element count from `range`, either end as likely as the rest.
fn length_within(entropy: &mut Entropy<'_>, range: RangeInclusive<u32>) -> u32 {
    let (low, high) = range.into_inner();
    let drawn = entropy.boundary_biased(u64::from(low)..=u64::from(high));
    u32::try_from(drawn).verified("a value drawn between two u32 ends fits in a u32")
}

/// A list of `element`: a variable-length list, or a fixed-size list of a few elements or of one
/// to `INT32_MAX`, either end as likely as the rest.
fn generated_list(entropy: &mut Entropy<'_>, element: ParseAsType) -> ParseAsType {
    let element = Box::new(element);
    let length = match entropy.byte() % 3 {
        0 => return ParseAsType::Vec { element },
        1 => length_within(entropy, 2..=8),
        _ => length_within(entropy, 1..=MAX_FIXED_LENGTH),
    };
    let len = NonZeroU32::new(length).verified("every element count drawn here is positive");
    ParseAsType::Array { element, len }
}

/// A field named by the whole name rule, of any scalar inside up to [`MAX_LISTS`] lists, nullable
/// or not and sensitive or not.
fn generated_field(arbitrary: &mut Arbitrary<'_>) -> SchemaField {
    let name = arbitrary.rule_name::<FieldName>();
    let mut ty = scalar(arbitrary);
    let entropy = arbitrary.entropy();
    for _ in 0..entropy.boundary_biased(0..=MAX_LISTS) {
        ty = generated_list(entropy, ty);
    }
    SchemaField {
        name,
        ty,
        optional: entropy.flag(),
        sensitive: entropy.flag(),
    }
}

/// Describes `field` to `list` one level at a time: its own level starts it, and every other
/// level is the element of the list before it.
fn describe(list: &mut Fields, field: &SchemaField) {
    let levels = levels(&field.ty);
    let Some((own, elements)) = levels.split_first() else {
        panic!("every type has its own level");
    };
    let started = match own.decimal {
        Some(decimal) => list.add_decimal(
            field.name.as_str(),
            decimal.precision(),
            decimal.scale(),
            field.optional,
            field.sensitive,
        ),
        None => list.add(
            field.name.as_str(),
            own.field_type,
            own.length,
            field.optional,
            field.sensitive,
        ),
    };
    started.assured("a generated field's own level starts it");
    for element in elements {
        let placed = match element.decimal {
            Some(decimal) => list.element_decimal(decimal.precision(), decimal.scale()),
            None => list.element(element.field_type, element.length),
        };
        placed.assured("a generated field's next level is the element of its innermost list");
    }
}

/// Asserts that every scalar level of `field` names its scalar back through its type's kind, and
/// every list level its kind of list.
fn assert_levels_name_their_types(field: &SchemaField) {
    let levels = TypeLevels::of(&field.ty);
    for level in 0..levels.count() {
        let ty = levels
            .get(level)
            .assured("every level below the count exists");
        match (ty, FieldType::from(ty).kind()) {
            (ParseAsType::Vec { .. }, TypeKind::List) => {}
            (ParseAsType::Array { .. }, TypeKind::FixedList) => {}
            (ParseAsType::Decimal(decimal), TypeKind::Decimal) => assert_eq!(
                levels
                    .decimal(level)
                    .assured("a decimal level names its digits"),
                *decimal,
                "level {level}"
            ),
            (ty, TypeKind::Scalar(scalar)) => assert_eq!(&scalar, ty, "level {level}"),
            (ty, _) => panic!("level {level} of type {ty:?} names another kind"),
        }
    }
}

#[test]
fn bolero_typed_field_descriptions_round_trip() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(2048)
        .for_each(|input: &[u8]| {
            let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
            let count = arbitrary.entropy().count(FIELDS);
            let mut fields = Vec::with_capacity(count);
            for _ in 0..count {
                fields.push(generated_field(&mut arbitrary));
            }
            let mut list = Fields::default();
            for field in &fields {
                assert_levels_name_their_types(field);
                describe(&mut list, field);
            }
            let described = list
                .schema_fields()
                .assured("every description ends its field with a scalar");
            assert_eq!(described, fields);
        });
}

#[test]
fn a_decimal_level_names_its_digits_or_is_refused() {
    let mut list = Fields::default();
    let refused = list
        .add("price", FieldType::Decimal, 0, false, false)
        .err()
        .assured("a DECIMAL level without its digits is refused");
    assert!(
        refused.message().contains("names its precision and scale"),
        "{refused:?}"
    );
    for (precision, scale) in [(0, 0), (77, 0), (10, 11)] {
        let refused = list
            .add_decimal("price", precision, scale, false, false)
            .err()
            .assured("digits no decimal declares are refused");
        assert!(refused.message().contains("digits"), "{refused:?}");
    }
    list.add("prices", FieldType::List, 0, false, false)
        .assured("a list starts a field");
    list.element_decimal(40, 4)
        .assured("a decimal ends the list's field");
    list.add_decimal("price", 10, 2, true, false)
        .assured("a decimal is a field of its own");
    let fields = list.schema_fields().assured("both fields are complete");
    let decimal = |precision, scale| {
        ParseAsType::Decimal(DecimalType::new(precision, scale).assured("valid test digits"))
    };
    assert_eq!(
        fields[0].ty,
        ParseAsType::Vec {
            element: Box::new(decimal(40, 4)),
        }
    );
    assert_eq!(fields[1].ty, decimal(10, 2));
    assert!(fields[1].optional);
    let refused = TypeLevels::of(&fields[0].ty)
        .decimal(0)
        .err()
        .assured("a list level holds no decimal digits");
    assert_eq!(refused.kind(), crate::FailureKind::Type);
}
