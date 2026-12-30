//! Outside the layer order: tables as Snowflake shows them.
//!
//! - **Owns.** What `DESCRIBE TABLE` and the views of `INFORMATION_SCHEMA` say about a table, the
//!   form in which they write a type, the answers to the lookups of a check, the insert a check of
//!   the table gives, and generated tables.
//! - **Depends on.** The answers of the scripted account, the types of a table's columns, the
//!   insert statement, and the choices a property makes.
//! - **Must not know.** What a test expects of a lookup, a check or a write.

use nervix_arbitrary::{Arbitrary, Entropy};
use nervix_test_environment::snowflake::ScriptedReply;

use crate::{
    statement::{ColumnFacts, ColumnType, InsertColumn, InsertPlan, TableFacts, TableReference},
    test_account::{Cells, cells, finished},
};

/// When the table was last changed, in nanoseconds of the Unix epoch.
pub(crate) const LAST_DDL: i64 = 1_796_515_200_123_456_789;
/// The columns the lookup of a table's facts asks for, in its order.
pub(crate) const FACTS: [&str; 8] = [
    "TABLE_TYPE",
    "LAST_DDL",
    "COLUMN_NAME",
    "DATA_TYPE",
    "NUMERIC_PRECISION",
    "NUMERIC_SCALE",
    "CHARACTER_MAXIMUM_LENGTH",
    "IS_IDENTITY",
];
/// The columns `DESCRIBE TABLE` answers with, in its order.
pub(crate) const DESCRIPTION: [&str; 12] = [
    "name",
    "type",
    "kind",
    "null?",
    "default",
    "primary key",
    "unique key",
    "check",
    "expression",
    "comment",
    "policy name",
    "privacy domain",
];

/// The columns `SHOW PARAMETERS` answers with, in its order.
pub(crate) const PARAMETERS: [&str; 6] =
    ["key", "value", "default", "level", "description", "type"];

/// The row of `SHOW PARAMETERS` for the parameter `key`.
pub(crate) fn parameter_row(key: &str, value: &str) -> Cells {
    cells(&[key, value, "true", "", "what it does", "BOOLEAN"])
}

/// The answer to the question how `AUTOCOMMIT` is set.
pub(crate) fn autocommit(value: &str) -> ScriptedReply {
    finished(&PARAMETERS, &[parameter_row("AUTOCOMMIT", value)])
}

/// A column as both lookups show it.
#[derive(Debug, Clone)]
pub(crate) struct ShownColumn {
    pub(crate) name: String,
    /// The type as `DESCRIBE TABLE` writes it.
    pub(crate) described_type: String,
    /// The type, the precision, the scale and the length `INFORMATION_SCHEMA` states.
    pub(crate) data_type: String,
    pub(crate) sizes: [Option<i64>; 3],
    pub(crate) kind: String,
    pub(crate) is_nullable: bool,
    pub(crate) default: Option<String>,
    pub(crate) is_identity: bool,
}

impl ShownColumn {
    fn of(name: &str, described_type: String, data_type: &str, sizes: [Option<i64>; 3]) -> Self {
        Self {
            name: name.to_owned(),
            described_type,
            data_type: data_type.to_owned(),
            sizes,
            kind: "COLUMN".to_owned(),
            is_nullable: true,
            default: None,
            is_identity: false,
        }
    }

    /// A column of the type `column_type`.
    pub(crate) fn of_type(name: &str, column_type: &ColumnType) -> Self {
        let length =
            |length: u64| Some(i64::try_from(length).expect("a column has a small length"));
        let (data_type, sizes) = match column_type {
            ColumnType::Boolean => ("BOOLEAN", [None; 3]),
            ColumnType::Number { precision, scale } => (
                "NUMBER",
                [Some(i64::from(*precision)), Some(i64::from(*scale)), None],
            ),
            ColumnType::Double => ("FLOAT", [None; 3]),
            ColumnType::Text { characters } => ("TEXT", [None, None, length(*characters)]),
            ColumnType::Binary { bytes } => ("BINARY", [None, None, length(*bytes)]),
            ColumnType::Instant { .. } => ("TIMESTAMP_LTZ", [None; 3]),
            ColumnType::Array { .. } => ("ARRAY", [None; 3]),
        };
        Self::of(name, described(column_type), data_type, sizes)
    }

    pub(crate) fn number(name: &str, precision: u8, scale: u8) -> Self {
        Self::of_type(name, &ColumnType::Number { precision, scale })
    }

    pub(crate) fn text(name: &str, characters: u64) -> Self {
        Self::of_type(name, &ColumnType::Text { characters })
    }

    /// A column whose type `INFORMATION_SCHEMA` states without any size.
    pub(crate) fn typed(name: &str, described_type: &str, data_type: &str) -> Self {
        Self::of(name, described_type.to_owned(), data_type, [None; 3])
    }

    pub(crate) fn required(mut self) -> Self {
        self.is_nullable = false;
        self
    }
}

/// The type as `DESCRIBE TABLE` writes it.
pub(crate) fn described(column_type: &ColumnType) -> String {
    match column_type {
        ColumnType::Boolean => "BOOLEAN".to_owned(),
        ColumnType::Number { precision, scale } => format!("NUMBER({precision},{scale})"),
        ColumnType::Double => "FLOAT".to_owned(),
        ColumnType::Text { characters } => format!("VARCHAR({characters})"),
        ColumnType::Binary { bytes } => format!("BINARY({bytes})"),
        ColumnType::Instant { digits } => format!("TIMESTAMP_LTZ({digits})"),
        ColumnType::Array { element, required } => {
            let element = described(element);
            match required {
                true => format!("ARRAY({element} NOT NULL)"),
                false => format!("ARRAY({element})"),
            }
        }
    }
}

/// The sizes that generated types have.
#[derive(Debug, Clone, Copy)]
pub(crate) enum GeneratedSizes {
    /// Lengths of a few characters or bytes, which short values reach.
    Short,
    /// Every length the views can state.
    Any,
}

impl GeneratedSizes {
    fn length(self, entropy: &mut Entropy<'_>) -> u64 {
        match self {
            Self::Short => entropy.between(1..=6),
            Self::Any => entropy.boundary_biased(1..=i64::MAX.unsigned_abs()),
        }
    }

    /// A type that values can be written to, with at most `deepest` lists inside one another.
    pub(crate) fn column_type(self, entropy: &mut Entropy<'_>, deepest: usize) -> ColumnType {
        let small = |number: u64| u8::try_from(number).expect("the choice is a small number");
        let mut column_type = match entropy.byte() % 6 {
            0 => ColumnType::Boolean,
            1 => {
                let precision = small(entropy.boundary_biased(1..=38));
                ColumnType::Number {
                    precision,
                    scale: match entropy.flag() {
                        true => small(entropy.boundary_biased(0..=u64::from(precision.min(37)))),
                        false => 0,
                    },
                }
            }
            2 => ColumnType::Double,
            3 => ColumnType::Text {
                characters: self.length(entropy),
            },
            4 => ColumnType::Binary {
                bytes: self.length(entropy),
            },
            _ => ColumnType::Instant {
                digits: small(entropy.up_to(9)),
            },
        };
        for _ in 0..entropy.count(deepest) {
            column_type = ColumnType::Array {
                element: Box::new(column_type),
                required: entropy.flag(),
            };
        }
        column_type
    }
}

/// A table as both lookups show it.
#[derive(Debug, Clone)]
pub(crate) struct ShownTable {
    pub(crate) table_type: String,
    pub(crate) last_ddl: Option<i64>,
    pub(crate) columns: Vec<ShownColumn>,
}

impl ShownTable {
    pub(crate) fn with(columns: Vec<ShownColumn>) -> Self {
        Self {
            table_type: "BASE TABLE".to_owned(),
            last_ddl: Some(LAST_DDL),
            columns,
        }
    }

    /// The rows that answer the lookup of the table's facts.
    pub(crate) fn fact_rows(&self) -> Vec<Cells> {
        let number = |number: i64| number.to_string();
        let mut rows = Vec::new();
        for column in &self.columns {
            let mut row = vec![
                Some(self.table_type.clone()),
                self.last_ddl.map(number),
                Some(column.name.clone()),
                Some(column.data_type.clone()),
            ];
            row.extend(column.sizes.map(|size| size.map(number)));
            row.push(Some(yes_or_no(column.is_identity, "YES", "NO")));
            rows.push(row);
        }
        rows
    }

    /// The rows that answer `DESCRIBE TABLE`.
    pub(crate) fn description_rows(&self) -> Vec<Cells> {
        let mut rows = Vec::new();
        for column in &self.columns {
            let mut row = vec![
                Some(column.name.clone()),
                Some(column.described_type.clone()),
                Some(column.kind.clone()),
                Some(yes_or_no(column.is_nullable, "Y", "N")),
                column.default.clone(),
                Some("N".to_owned()),
                Some("N".to_owned()),
            ];
            row.resize(DESCRIPTION.len(), None);
            rows.push(row);
        }
        rows
    }

    pub(crate) fn facts(&self) -> ScriptedReply {
        finished(&FACTS, &self.fact_rows())
    }

    pub(crate) fn description(&self) -> ScriptedReply {
        finished(&DESCRIPTION, &self.description_rows())
    }

    /// The answers to one check of the table.
    pub(crate) fn lookups(&self) -> [ScriptedReply; 3] {
        [autocommit("true"), self.facts(), self.description()]
    }

    /// The insert that fills every column of the table, which is called `table`, as a check of it
    /// gives it.
    pub(crate) fn plan(&self, table: TableReference) -> InsertPlan {
        let mut facts = Vec::new();
        let mut columns = Vec::new();
        for column in &self.columns {
            facts.push(ColumnFacts {
                name: column.name.clone(),
                data_type: column.data_type.clone(),
                sizes: column.sizes,
            });
            columns.push(InsertColumn {
                name: column.name.clone(),
                column_type: ColumnType::read(&column.described_type)
                    .expect("values can be written to the column"),
                is_required: !column.is_nullable,
            });
        }
        let facts = TableFacts {
            table_type: self.table_type.clone(),
            last_ddl: self.last_ddl,
            columns: facts,
        };
        InsertPlan::new(table, facts, columns)
    }
}

/// A table of an account.
#[derive(Debug, Clone)]
pub(crate) struct AccountTable {
    pub(crate) name: TableReference,
    pub(crate) shown: ShownTable,
}

impl AccountTable {
    /// A table with one to `most` columns, each with a name of its own. No column has more than
    /// `deepest` lists inside one another. A name takes a byte for every few characters, so all
    /// names are read from bytes of their own and leave those of `entropy` to the other choices.
    pub(crate) fn generated(
        names: &mut Arbitrary<'_>,
        entropy: &mut Entropy<'_>,
        sizes: GeneratedSizes,
        most: usize,
        deepest: usize,
    ) -> Self {
        let mut columns: Vec<ShownColumn> = Vec::new();
        for number in 0..=entropy.count(most - 1) {
            let mut name = names.snowflake_table_name().as_str().to_owned();
            if columns.iter().any(|column| column.name == name) {
                name = format!("{number}");
            }
            let column_type = sizes.column_type(entropy, deepest);
            let mut column = ShownColumn::of_type(&name, &column_type);
            column.is_nullable = entropy.byte() % 4 != 1;
            columns.push(column);
        }
        let mut name = || names.snowflake_table_name().as_str().to_owned();
        Self {
            name: TableReference {
                table: name(),
                schema: name(),
                database: name(),
            },
            shown: ShownTable::with(columns),
        }
    }
}

pub(crate) fn yes_or_no(is_so: bool, yes: &str, no: &str) -> String {
    match is_so {
        true => yes.to_owned(),
        false => no.to_owned(),
    }
}
