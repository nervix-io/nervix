//! MySQL and MariaDB decimal bindings and destination metadata.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Binding decimal numbers as exact text and checking the columns that will store
//!   that text or a JSON list of decimal numbers.
//! - **Depends on.** Arrow, MySQL's prepared-statement driver, and the SQL decimal contract.
//! - **Must not know.** Graphs, emitter scheduling, or batching policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the MySQL decimal encoding boundary")
)]

use std::{collections::BTreeMap, future::Future, ops::Range};

use arrow_array::{Array, Decimal128Array, Decimal256Array, FixedSizeListArray, ListArray};
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use mysql_async::{Value, prelude::Queryable};
use nervix_connector::{ConfiguredDeadline, SqlDecimalDigits, SqlDecimalRefusal, SqlDecimalShape};
use nervix_primitives::time::timeout;

use super::{MYSQL, MySqlTableEmitter, MySqlWriteError, table_location};

pub(super) enum DecimalColumn<'a> {
    Decimal128(&'a Decimal128Array),
    Decimal256(&'a Decimal256Array),
    List {
        offsets: &'a ListArray,
        elements: Box<Self>,
    },
    FixedList {
        offsets: &'a FixedSizeListArray,
        elements: Box<Self>,
    },
}

impl<'a> DecimalColumn<'a> {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "Arrow supplies the typed array for a mapped decimal column")
    )]
    pub(super) fn new(array: &'a dyn Array) -> Option<Self> {
        let typed = array.as_any();
        if let Some(values) = typed.downcast_ref::<Decimal128Array>() {
            return Some(Self::Decimal128(values));
        }
        if let Some(values) = typed.downcast_ref::<Decimal256Array>() {
            return Some(Self::Decimal256(values));
        }
        if let Some(offsets) = typed.downcast_ref::<ListArray>() {
            let elements = Self::new(offsets.values().as_ref())?;
            return Some(Self::List {
                offsets,
                elements: Box::new(elements),
            });
        }
        let offsets = typed.downcast_ref::<FixedSizeListArray>()?;
        let elements = Self::new(offsets.values().as_ref())?;
        Some(Self::FixedList {
            offsets,
            elements: Box::new(elements),
        })
    }

    pub(super) fn value(&self, row: usize) -> Value {
        if self.is_null(row) {
            return Value::NULL;
        }
        let mut text = String::new();
        self.write_number_or_list(row, &mut text);
        Value::Bytes(text.into_bytes())
    }

    pub(super) fn is_null(&self, row: usize) -> bool {
        match self {
            Self::Decimal128(values) => values.is_null(row),
            Self::Decimal256(values) => values.is_null(row),
            Self::List { offsets, .. } => offsets.is_null(row),
            Self::FixedList { offsets, .. } => offsets.is_null(row),
        }
    }

    fn write_number_or_list(&self, row: usize, text: &mut String) {
        if self.is_null(row) {
            text.push_str("null");
            return;
        }
        match self {
            Self::Decimal128(values) => text.push_str(&values.value_as_string(row)),
            Self::Decimal256(values) => text.push_str(&values.value_as_string(row)),
            Self::List { offsets, elements } => {
                let bounds = offsets.value_offsets();
                let start =
                    usize::try_from(bounds[row]).assured("Arrow list offsets are nonnegative");
                let end =
                    usize::try_from(bounds[row + 1]).assured("Arrow list offsets are nonnegative");
                elements.write_items(start..end, text);
            }
            Self::FixedList { offsets, elements } => {
                let start = usize::try_from(offsets.value_offset(row))
                    .assured("Arrow fixed-size list offsets are nonnegative");
                let length = usize::try_from(offsets.value_length())
                    .assured("Arrow fixed-size list lengths are nonnegative");
                let end = start
                    .checked_add(length)
                    .assured("the list addresses existing elements");
                elements.write_items(start..end, text);
            }
        }
    }

    fn write_items(&self, items: Range<usize>, text: &mut String) {
        text.push('[');
        let first = items.start;
        for index in items {
            if index != first {
                text.push(',');
            }
            self.write_number_or_list(index, text);
        }
        text.push(']');
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum DecimalDestinationError {
    #[error("{MYSQL} VALUES column '{column}' must be a DECIMAL column for a DECIMAL value")]
    Scalar { column: String },
    #[error("{MYSQL} VALUES column '{column}' must store decimal lists as JSON text")]
    List { column: String },
}

pub(super) struct DecimalDestination {
    pub(super) index: usize,
    storage: DecimalStorage,
}

enum DecimalStorage {
    Numeric {
        digits: SqlDecimalDigits,
        unsigned: bool,
    },
    JsonText {
        characters: u64,
    },
}

#[derive(Debug, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "the caller refuses only the row containing the value"
    )
)]
pub(super) enum DecimalWriteRefusal {
    #[error(transparent)]
    Digits(#[from] SqlDecimalRefusal),
    #[error("the JSON text exceeds the column's character limit of {maximum}")]
    TextLength { maximum: u64 },
    #[error("the mapped decimal has no exact text encoding")]
    Value,
}

impl DecimalDestination {
    pub(super) fn check(&self, value: &Value) -> Result<(), DecimalWriteRefusal> {
        let bytes = match value {
            Value::NULL => return Ok(()),
            Value::Bytes(bytes) => bytes,
            _ => return Err(DecimalWriteRefusal::Value),
        };
        match self.storage {
            DecimalStorage::Numeric { digits, unsigned } => {
                let text = std::str::from_utf8(bytes).map_err(|_| DecimalWriteRefusal::Value)?;
                if unsigned && text.starts_with('-') {
                    return Err(SqlDecimalRefusal::Unsigned.into());
                }
                digits.check(text)?;
            }
            DecimalStorage::JsonText { characters } => {
                // A nested decimal list contains only ASCII digits, punctuation and null tokens.
                let length = u64::try_from(bytes.len()).assured("the JSON text is in memory");
                if length > characters {
                    return Err(DecimalWriteRefusal::TextLength {
                        maximum: characters,
                    });
                }
            }
        }
        Ok(())
    }
}

struct CatalogColumn {
    data_type: String,
    column_type: String,
    precision: Option<u16>,
    scale: Option<i16>,
    characters: Option<u64>,
}

impl CatalogColumn {
    fn storage(&self, shape: SqlDecimalShape) -> Option<DecimalStorage> {
        match shape {
            SqlDecimalShape::Scalar if self.data_type == "decimal" => {
                let digits = SqlDecimalDigits {
                    precision: self.precision?,
                    scale: self.scale?,
                };
                let unsigned = self
                    .column_type
                    .split_ascii_whitespace()
                    .any(|word| word == "unsigned");
                Some(DecimalStorage::Numeric { digits, unsigned })
            }
            SqlDecimalShape::List
                if matches!(
                    self.data_type.as_str(),
                    "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext"
                ) =>
            {
                Some(DecimalStorage::JsonText {
                    characters: self.characters?,
                })
            }
            _ => None,
        }
    }
}

const COLUMN_DIGITS_SQL: &str = "SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, NUMERIC_PRECISION, \
                                 NUMERIC_SCALE, CHARACTER_MAXIMUM_LENGTH FROM \
                                 information_schema.COLUMNS WHERE TABLE_SCHEMA = COALESCE(?, \
                                 DATABASE()) AND TABLE_NAME = ?";

impl MySqlTableEmitter {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the MySQL driver reads the destination catalog rows")
    )]
    pub(super) async fn decimal_destinations(
        &self,
        connection: &mut impl Queryable,
        deadline: Option<ConfiguredDeadline>,
    ) -> error_stack::Result<Vec<DecimalDestination>, MySqlWriteError> {
        let query = connection.exec_map(
            COLUMN_DIGITS_SQL,
            table_location(&self.table),
            |(name, data_type, column_type, precision, scale, characters): (
                String,
                String,
                String,
                Option<u16>,
                Option<i16>,
                Option<u64>,
            )| {
                (
                    name.to_lowercase(),
                    CatalogColumn {
                        data_type,
                        column_type,
                        precision,
                        scale,
                        characters,
                    },
                )
            },
        );
        let read = decimal_command(deadline, "reading decimal column types", query).await?;
        let catalog: BTreeMap<_, _> = read.into_iter().collect();
        let mut destinations = Vec::with_capacity(self.decimals.len());
        for mapped in &self.decimals {
            let column = &self.columns[mapped.index];
            let storage = match catalog.get(&column.to_lowercase()) {
                Some(found) => found.storage(mapped.shape),
                None => None,
            };
            let Some(storage) = storage else {
                let error = match mapped.shape {
                    SqlDecimalShape::Scalar => DecimalDestinationError::Scalar {
                        column: column.clone(),
                    },
                    SqlDecimalShape::List => DecimalDestinationError::List {
                        column: column.clone(),
                    },
                };
                return Err(Report::new(MySqlWriteError::DecimalDestination(error)));
            };
            destinations.push(DecimalDestination {
                index: mapped.index,
                storage,
            });
        }
        Ok(destinations)
    }
}

pub(super) async fn decimal_command<T>(
    deadline: Option<ConfiguredDeadline>,
    operation: &'static str,
    command: impl Future<Output = mysql_async::Result<T>>,
) -> error_stack::Result<T, MySqlWriteError> {
    let result = match deadline {
        Some(deadline) => match nervix_primitives::declare_timer!(
            deadline,
            "Bounds a decimal write's database command by its configured deadline",
            timeout(deadline.bound(), command)
        )
        .await
        {
            Ok(result) => result,
            Err(_) => return Err(MySqlWriteError::report_deadline(deadline, operation)),
        },
        None => command.await,
    };
    result.map_err(MySqlWriteError::report_execute)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn destination_digits_apply_to_bound_decimal_text() {
        let metadata = CatalogColumn {
            data_type: "decimal".to_owned(),
            column_type: "decimal(5,2) unsigned".to_owned(),
            precision: Some(5),
            scale: Some(2),
            characters: None,
        };
        let destination = DecimalDestination {
            index: 0,
            storage: metadata.storage(SqlDecimalShape::Scalar).unwrap(),
        };
        let check = |text: &str| destination.check(&Value::Bytes(text.as_bytes().to_vec()));
        assert!(check("123.4500").is_ok());
        assert!(destination.check(&Value::NULL).is_ok());
        assert!(matches!(
            check("-1.25"),
            Err(DecimalWriteRefusal::Digits(SqlDecimalRefusal::Unsigned))
        ));
        assert!(matches!(
            check("1.234"),
            Err(DecimalWriteRefusal::Digits(SqlDecimalRefusal::Rounding))
        ));
        assert!(matches!(
            check("1000.00"),
            Err(DecimalWriteRefusal::Digits(SqlDecimalRefusal::Range))
        ));
    }

    #[test]
    fn decimal_lists_require_text_storage_with_room_for_the_json() {
        let mut column = CatalogColumn {
            data_type: "json".to_owned(),
            column_type: "json".to_owned(),
            precision: None,
            scale: None,
            characters: Some(7),
        };
        assert!(column.storage(SqlDecimalShape::List).is_none());
        column.data_type = "varchar".to_owned();
        column.column_type = "varchar(7)".to_owned();
        assert!(column.storage(SqlDecimalShape::Scalar).is_none());
        let destination = DecimalDestination {
            index: 0,
            storage: column.storage(SqlDecimalShape::List).unwrap(),
        };
        assert!(
            destination
                .check(&Value::Bytes(b"[1.234]".to_vec()))
                .is_ok()
        );
        assert!(matches!(
            destination.check(&Value::Bytes(b"[-1.234]".to_vec())),
            Err(DecimalWriteRefusal::TextLength { maximum: 7 })
        ));
    }
}
