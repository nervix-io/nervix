//! The fields a host expects an endpoint to have.
//!
//! - **Owns.** Building a field list one type level at a time from the field types a host names,
//!   and refusing a field whose type is not complete or cannot be a Nervix type.
//! - **Depends on.** The vocabulary's schema fields, types and names, and the field types a host
//!   names.
//! - **Must not know.** Which endpoint the fields are for, or what the server compares them with.
//!
//! A host cannot pass a nested type as one value, so a field starts with its outermost type and
//! each list around an element is followed by that element, until a scalar ends the field.

use std::num::NonZeroU32;

use nervix_models::{DecimalType, FieldName, ParseAsType, SchemaField};

use crate::{
    failure::Failure,
    schema::{FieldType, TypeKind},
};

/// The most list levels one field may nest before its scalar: far more than any schema declares,
/// and few enough that every recursion over the type stays shallow.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the client host bindings chapter lets a host-built field type nest at most 32 \
                  list levels"
    )
)]
const MAX_LIST_LEVELS: usize = 32;

/// The largest element count of a fixed-size list: an Arrow fixed-size list counts its elements
/// in an `i32`.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "an Arrow fixed-size list declares its element count as an i32"
    )
)]
const MAX_FIXED_LIST_LENGTH: u32 = i32::MAX.cast_unsigned();

/// A field list a host is building.
#[derive(Debug, Default, Clone)]
pub struct Fields {
    fields: Vec<FieldDraft>,
}

/// One field as far as the host has described it.
#[derive(Debug, Clone)]
struct FieldDraft {
    name: FieldName,
    nullable: bool,
    sensitive: bool,
    /// The lists around the field's element, from the outside in.
    lists: Vec<ListLevel>,
    /// The scalar the innermost list holds, or the field's own type when it is no list. The field
    /// is complete once it has one.
    element: Option<ParseAsType>,
}

/// One list level of a field's type.
#[derive(Debug, Clone, Copy)]
enum ListLevel {
    List,
    FixedList(NonZeroU32),
}

/// One type level a host named, before it is placed in a field.
enum Level {
    List(ListLevel),
    Scalar(ParseAsType),
}

impl Level {
    /// The level a type and length name. Only a fixed-size list has a length.
    fn of(field_type: FieldType, length: u32) -> Result<Self, Failure> {
        match field_type.kind() {
            TypeKind::List => {
                if length != 0 {
                    return Err(Failure::invalid_argument(
                        "length",
                        "must be zero for a LIST level",
                    ));
                }
                Ok(Self::List(ListLevel::List))
            }
            TypeKind::FixedList => {
                let Some(length) = NonZeroU32::new(length) else {
                    return Err(Failure::invalid_argument(
                        "length",
                        "must be positive for a FIXED_LIST level",
                    ));
                };
                if length.get() > MAX_FIXED_LIST_LENGTH {
                    return Err(Failure::invalid_argument(
                        "length",
                        "exceeds the element count an Arrow fixed-size list holds",
                    ));
                }
                Ok(Self::List(ListLevel::FixedList(length)))
            }
            TypeKind::Scalar(scalar) => {
                if length != 0 {
                    return Err(Failure::invalid_argument(
                        "length",
                        "must be zero for a scalar level",
                    ));
                }
                Ok(Self::Scalar(scalar))
            }
            TypeKind::Decimal => Err(Failure::invalid_argument(
                "type",
                "is DECIMAL, which names its precision and scale: add it as a decimal level",
            )),
        }
    }

    /// The decimal level of `precision` digits, `scale` of them after the point, refused when no
    /// decimal declares those digits.
    fn decimal(precision: u8, scale: u8) -> Result<Self, Failure> {
        match DecimalType::new(u64::from(precision), u64::from(scale)) {
            Ok(decimal) => Ok(Self::Scalar(ParseAsType::Decimal(decimal))),
            Err(refusal) => Err(Failure::invalid_argument("digits", &refusal.to_string())),
        }
    }
}

impl FieldDraft {
    fn place(&mut self, level: Level) -> Result<(), Failure> {
        match level {
            Level::Scalar(scalar) => {
                self.element = Some(scalar);
                Ok(())
            }
            Level::List(list) => {
                if self.lists.len() >= MAX_LIST_LEVELS {
                    return Err(Failure::invalid_argument(
                        "type",
                        &format!(
                            "nests field '{}' in more than {MAX_LIST_LEVELS} lists",
                            self.name.as_str()
                        ),
                    ));
                }
                self.lists.push(list);
                Ok(())
            }
        }
    }

    fn schema_field(&self) -> Result<SchemaField, Failure> {
        let Some(element) = &self.element else {
            return Err(Failure::invalid_argument(
                "fields",
                &format!(
                    "leaves the type of field '{}' without its innermost element",
                    self.name.as_str()
                ),
            ));
        };
        let mut ty = element.clone();
        for list in self.lists.iter().rev() {
            ty = match list {
                ListLevel::List => ParseAsType::Vec {
                    element: Box::new(ty),
                },
                ListLevel::FixedList(len) => ParseAsType::Array {
                    element: Box::new(ty),
                    len: *len,
                },
            };
        }
        Ok(SchemaField {
            name: self.name.clone(),
            ty,
            optional: self.nullable,
            sensitive: self.sensitive,
        })
    }
}

impl Fields {
    /// Starts a field whose type begins with `field_type`.
    pub fn add(
        &mut self,
        name: &str,
        field_type: FieldType,
        length: u32,
        nullable: bool,
        sensitive: bool,
    ) -> Result<(), Failure> {
        let level = Level::of(field_type, length)?;
        self.start(name, level, nullable, sensitive)
    }

    /// Adds a field of a `DECIMAL` of `precision` digits, `scale` of them after the point.
    pub fn add_decimal(
        &mut self,
        name: &str,
        precision: u8,
        scale: u8,
        nullable: bool,
        sensitive: bool,
    ) -> Result<(), Failure> {
        let level = Level::decimal(precision, scale)?;
        self.start(name, level, nullable, sensitive)
    }

    /// Starts a field whose type begins with `level`.
    fn start(
        &mut self,
        name: &str,
        level: Level,
        nullable: bool,
        sensitive: bool,
    ) -> Result<(), Failure> {
        if let Some(last) = self.fields.last()
            && last.element.is_none()
        {
            return Err(Failure::invalid_argument(
                "fields",
                &format!(
                    "still needs the innermost element of field '{}'",
                    last.name.as_str()
                ),
            ));
        }
        let name = match FieldName::try_from(name) {
            Ok(name) => name,
            Err(error) => return Err(Failure::invalid_argument("name", &error.to_string())),
        };
        let mut field = FieldDraft {
            name,
            nullable,
            sensitive,
            lists: Vec::new(),
            element: None,
        };
        field.place(level)?;
        self.fields.push(field);
        Ok(())
    }

    /// Adds the element of the innermost list of the last field.
    pub fn element(&mut self, field_type: FieldType, length: u32) -> Result<(), Failure> {
        let level = Level::of(field_type, length)?;
        self.place_element(level)
    }

    /// Adds a `DECIMAL` of `precision` digits, `scale` of them after the point, as the element of
    /// the innermost list of the last field.
    pub fn element_decimal(&mut self, precision: u8, scale: u8) -> Result<(), Failure> {
        let level = Level::decimal(precision, scale)?;
        self.place_element(level)
    }

    fn place_element(&mut self, level: Level) -> Result<(), Failure> {
        let Some(last) = self.fields.last_mut() else {
            return Err(Failure::invalid_argument(
                "fields",
                "has no field whose element this could be",
            ));
        };
        if last.element.is_some() {
            return Err(Failure::invalid_argument(
                "fields",
                &format!(
                    "already ends field '{}' with its scalar",
                    last.name.as_str()
                ),
            ));
        }
        last.place(level)
    }

    /// The fields in the order they were added, each with its complete type.
    pub fn schema_fields(&self) -> Result<Vec<SchemaField>, Failure> {
        let mut fields = Vec::with_capacity(self.fields.len());
        for field in &self.fields {
            fields.push(field.schema_field()?);
        }
        Ok(fields)
    }
}
