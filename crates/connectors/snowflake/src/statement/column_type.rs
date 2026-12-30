//! The types of a Snowflake table's columns that a mapped value can be written to.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Reading the type `DESCRIBE TABLE` gives a column, and writing a type into the casts
//!   of a statement.
//! - **Depends on.** `sqlparser`, which reads and writes the text of a type.
//! - **Must not know.** Which Nervix type is written to which column, or any statement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the types of Snowflake table columns")
)]

use std::fmt::{self, Display};

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use sqlparser::{
    ast::{
        ArrayElemTypeDef, CharacterLength, DataType, ExactNumberInfo, Ident, ObjectName,
        TypeModifier,
    },
    dialect::SnowflakeDialect,
    keywords::Keyword,
    tokenizer::Token,
};
use thiserror::Error;

/// Snowflake's own name of its exact numbers, whose digits before and after the point are declared.
const NUMBER: &str = "NUMBER";
/// Snowflake's own name of an instant shown in the reader's time zone.
const TIMESTAMP_LTZ: &str = "TIMESTAMP_LTZ";

/// The type of a column, with everything that decides whether a value fits it exactly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ColumnType {
    Boolean,
    /// `precision` digits in all, `scale` of them after the point.
    Number {
        precision: u8,
        scale: u8,
    },
    /// A 64-bit float.
    Double,
    /// At most `characters` Unicode characters.
    Text {
        characters: u64,
    },
    /// At most `bytes` bytes.
    Binary {
        bytes: u64,
    },
    /// An instant with `digits` digits after the seconds.
    Instant {
        digits: u8,
    },
    /// A structured array, whose elements all have the type `element`.
    Array {
        element: Box<ColumnType>,
        /// Whether the column declares its elements `NOT NULL`.
        required: bool,
    },
}

/// Why the type of a column cannot take a mapped value.
#[derive(Debug, Error)]
pub(crate) enum ColumnTypeError {
    #[error("the type of the column could not be read")]
    Unreadable,
    /// The type is one no Nervix value is written to, or it leaves out what must be checked, as an
    /// `ARRAY` that does not declare the type of its elements does.
    #[error("no value can be written exactly to a column of this type")]
    Unsupported,
}

impl ColumnType {
    /// Reads the type `DESCRIBE TABLE` shows for a column, such as `NUMBER(38,0)`.
    pub(crate) fn read(text: &str) -> error_stack::Result<Self, ColumnTypeError> {
        let dialect = SnowflakeDialect {};
        let mut parser =
            super::reader_of(&dialect, text).change_context(ColumnTypeError::Unreadable)?;
        let data_type = parser
            .parse_data_type()
            .change_context(ColumnTypeError::Unreadable)?;
        // A collation orders and compares text. It stores the text unchanged.
        if parser.parse_keyword(Keyword::COLLATE) {
            parser
                .parse_literal_string()
                .change_context(ColumnTypeError::Unreadable)?;
        }
        parser
            .expect_token(&Token::EOF)
            .change_context(ColumnTypeError::Unreadable)?;
        Self::of(&data_type)
    }

    fn of(data_type: &DataType) -> error_stack::Result<Self, ColumnTypeError> {
        let unsupported = || Report::new(ColumnTypeError::Unsupported);
        Ok(match data_type {
            DataType::Boolean => Self::Boolean,
            DataType::Float(ExactNumberInfo::None) => Self::Double,
            DataType::Varchar(Some(CharacterLength::IntegerLength { length, unit: None })) => {
                Self::Text {
                    characters: *length,
                }
            }
            DataType::Binary(Some(length)) => Self::Binary { bytes: *length },
            DataType::Array(ArrayElemTypeDef::ParenthesisNotNull(element)) => Self::Array {
                element: Box::new(Self::of(element)?),
                required: true,
            },
            DataType::Array(ArrayElemTypeDef::Parenthesis(element)) => Self::Array {
                element: Box::new(Self::of(element)?),
                required: false,
            },
            DataType::Custom(name, modifiers) => {
                let [part] = name.0.as_slice() else {
                    return Err(unsupported());
                };
                let Some(name) = part.as_ident() else {
                    return Err(unsupported());
                };
                match (name.value.as_str(), modifiers.as_slice()) {
                    (NUMBER, [precision, scale]) => Self::Number {
                        precision: Self::digits(precision)?,
                        scale: Self::digits(scale)?,
                    },
                    (TIMESTAMP_LTZ, [digits]) => Self::Instant {
                        digits: Self::digits(digits)?,
                    },
                    _ => return Err(unsupported()),
                }
            }
            _ => return Err(unsupported()),
        })
    }

    fn digits(modifier: &TypeModifier) -> error_stack::Result<u8, ColumnTypeError> {
        let TypeModifier::Number(digits, false) = modifier else {
            return Err(Report::new(ColumnTypeError::Unsupported));
        };
        digits
            .parse::<u8>()
            .change_context(ColumnTypeError::Unsupported)
    }

    /// The type as a statement writes it.
    pub(super) fn data_type(&self) -> DataType {
        match self {
            Self::Boolean => DataType::Boolean,
            Self::Number { precision, scale } => {
                Self::sized(NUMBER, &[u64::from(*precision), u64::from(*scale)])
            }
            Self::Double => DataType::Float(ExactNumberInfo::None),
            Self::Text { characters } => DataType::Varchar(Some(CharacterLength::IntegerLength {
                length: *characters,
                unit: None,
            })),
            Self::Binary { bytes } => DataType::Binary(Some(*bytes)),
            Self::Instant { digits } => Self::sized(TIMESTAMP_LTZ, &[u64::from(*digits)]),
            Self::Array { element, required } => {
                let element = Box::new(element.data_type());
                DataType::Array(match required {
                    true => ArrayElemTypeDef::ParenthesisNotNull(element),
                    false => ArrayElemTypeDef::Parenthesis(element),
                })
            }
        }
    }

    fn sized(name: &str, sizes: &[u64]) -> DataType {
        let mut modifiers = Vec::with_capacity(sizes.len());
        for size in sizes {
            modifiers.push(TypeModifier::Number(size.to_string(), false));
        }
        DataType::Custom(ObjectName::from(vec![Ident::new(name)]), modifiers)
    }

    /// The type of the innermost elements, and how many array levels lie above it. A type that is
    /// no array is its own innermost type, at depth 0.
    pub(crate) fn innermost(&self) -> (&Self, usize) {
        let mut leaf = self;
        let mut depth = 0_usize;
        while let Self::Array { element, .. } = leaf {
            leaf = element;
            depth = depth
                .checked_add(1)
                .assured("every level of the type is held in memory");
        }
        (leaf, depth)
    }
}

/// The type as a statement writes it, which is how Snowflake shows it as well.
impl Display for ColumnType {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        Display::fmt(&self.data_type(), formatter)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_arbitrary::Entropy;
    use nervix_models::SNOWFLAKE_LIST_LEVELS;

    use super::*;
    use crate::test_catalog::{GeneratedSizes, described};

    fn array(element: ColumnType, required: bool) -> ColumnType {
        ColumnType::Array {
            element: Box::new(element),
            required,
        }
    }

    #[test]
    fn the_types_describe_table_shows_are_read() {
        for (text, expected) in [
            ("BOOLEAN", ColumnType::Boolean),
            ("FLOAT", ColumnType::Double),
            (
                "NUMBER(38,0)",
                ColumnType::Number {
                    precision: 38,
                    scale: 0,
                },
            ),
            (
                "NUMBER(38,37)",
                ColumnType::Number {
                    precision: 38,
                    scale: 37,
                },
            ),
            (
                "VARCHAR(16777216)",
                ColumnType::Text {
                    characters: 16_777_216,
                },
            ),
            (
                "VARCHAR(20) COLLATE 'en-ci'",
                ColumnType::Text { characters: 20 },
            ),
            ("BINARY(8388608)", ColumnType::Binary { bytes: 8_388_608 }),
            ("TIMESTAMP_LTZ(9)", ColumnType::Instant { digits: 9 }),
            ("TIMESTAMP_LTZ(0)", ColumnType::Instant { digits: 0 }),
            (
                "ARRAY(NUMBER(20,0) NOT NULL)",
                array(
                    ColumnType::Number {
                        precision: 20,
                        scale: 0,
                    },
                    true,
                ),
            ),
            (
                "ARRAY(ARRAY(VARCHAR(7)) NOT NULL)",
                array(array(ColumnType::Text { characters: 7 }, false), true),
            ),
        ] {
            let read = ColumnType::read(text).expect("the type is supported");
            assert_eq!(read, expected, "{text}");
        }
    }

    #[test]
    fn a_type_without_exact_values_or_declared_elements_is_refused() {
        for text in [
            "ARRAY",
            "VARIANT",
            "OBJECT",
            "OBJECT(a NUMBER(38,0))",
            "MAP(VARCHAR(16777216), NUMBER(38,0))",
            "ARRAY(VARIANT)",
            "TIMESTAMP_NTZ(9)",
            "TIMESTAMP_TZ(9)",
            "DATE",
            "TIME(9)",
            "GEOGRAPHY",
            "VECTOR(FLOAT, 3)",
            "NUMBER",
            "NUMBER(300,0)",
        ] {
            let refused = ColumnType::read(text).expect_err("the type is refused");
            assert!(
                matches!(
                    refused.current_context(),
                    ColumnTypeError::Unsupported | ColumnTypeError::Unreadable
                ),
                "{text}: {refused:?}"
            );
        }
    }

    #[test]
    fn text_after_a_type_is_refused() {
        for text in [
            "",
            "NUMBER(38,0) NUMBER(38,0)",
            "FLOAT; DROP TABLE T",
            "FLOAT NOT NULL",
        ] {
            let refused = ColumnType::read(text).expect_err("the text is no type");
            assert!(
                matches!(refused.current_context(), ColumnTypeError::Unreadable),
                "{text}: {refused:?}"
            );
        }
    }

    #[test]
    fn a_written_type_reads_back_as_itself() {
        let number = ColumnType::Number {
            precision: 20,
            scale: 5,
        };
        for column_type in [
            number.clone(),
            ColumnType::Boolean,
            ColumnType::Double,
            ColumnType::Text { characters: 20 },
            ColumnType::Binary { bytes: 8 },
            ColumnType::Instant { digits: 3 },
            array(number.clone(), true),
            array(number.clone(), false),
            array(array(number, true), true),
        ] {
            let written = column_type.data_type().to_string();
            let read = ColumnType::read(&written).expect("the written type is read");
            assert_eq!(read, column_type, "{written}");
        }
    }

    #[test]
    fn bolero_every_type_a_column_can_have_reads_back() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(64)
            .for_each(|bytes: &[u8]| {
                let mut entropy = Entropy::new(bytes);
                let column_type =
                    GeneratedSizes::Any.column_type(&mut entropy, SNOWFLAKE_LIST_LEVELS);
                for text in [described(&column_type), column_type.to_string()] {
                    let read = ColumnType::read(&text).expect("values can be written to the type");
                    assert_eq!(read, column_type, "{text}");
                }
            });
    }

    /// What types are written with, and what does not belong into one.
    const PIECES: [&str; 24] = [
        "ARRAY(",
        ")",
        " NOT NULL",
        "NUMBER(",
        "NUMBER",
        "38",
        ",",
        "300",
        "-1",
        "18446744073709551616",
        "VARCHAR(",
        "BINARY(",
        "TIMESTAMP_LTZ(",
        "FLOAT",
        "BOOLEAN",
        "VARIANT",
        "OBJECT(a ",
        "MAP(",
        " COLLATE ",
        "'en-ci'",
        "'",
        "\"",
        ";",
        "\u{2028}",
    ];

    #[test]
    fn bolero_any_other_text_is_refused_as_a_type() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(128)
            .for_each(|bytes: &[u8]| {
                let mut entropy = Entropy::new(bytes);
                let column_type = GeneratedSizes::Any.column_type(&mut entropy, 60);
                let mut text = described(&column_type);
                for _ in 0..entropy.count(4) {
                    // Every type is written in ASCII, and a piece is put in whole, so what is left
                    // of the text is cut at the start of a character.
                    let mut place = entropy.count(text.len());
                    while !text.is_char_boundary(place) {
                        place -= 1;
                    }
                    match entropy.byte() % 3 {
                        0 => text.truncate(place),
                        1 => drop(text.drain(..place)),
                        _ => text.insert_str(place, entropy.pick(PIECES)),
                    }
                }
                // A text that still is a type is that type, however it is written.
                if let Ok(read) = ColumnType::read(&text) {
                    let written = described(&read);
                    let again = ColumnType::read(&written).expect("the type was read before");
                    assert_eq!(again, read, "{text} is read as {written}");
                }
            });
    }

    #[test]
    fn the_innermost_type_lies_below_every_array_level() {
        let deep = array(array(array(ColumnType::Double, true), true), false);
        assert_eq!(deep.innermost(), (&ColumnType::Double, 3));
        assert_eq!(ColumnType::Boolean.innermost(), (&ColumnType::Boolean, 0));
    }
}
