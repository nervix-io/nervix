//! The schema a subscription's rows, or an endpoint's batches, follow, and the fields a host
//! expects an endpoint to have.
//!
//! - **Owns.** Reading a schema's fields, the levels of each field's type and its parametrizer, and
//!   describing the fields a host expects one type level at a time.
//! - **Depends on.** The host session runtime's schema, field types and field descriptions.
//! - **Must not know.** Where a schema came from or what the server compares fields with.

use nervix_client_host as host;
use nervix_models::{ParseAsType, SchemaField};
use pyo3::prelude::*;

use crate::{
    enums::{FieldType, Part},
    errors,
};

/// One level of a field's type: its type, the element count of a fixed-size list, which is zero
/// for every other level, and a decimal's precision and scale, which every other level lacks.
#[pyclass(frozen, eq, hash, module = "nervix_client")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Level {
    field_type: FieldType,
    length: u32,
    precision: Option<u8>,
    scale: Option<u8>,
}

#[pymethods]
impl Level {
    #[new]
    #[pyo3(signature = (field_type, length = 0, precision = None, scale = None))]
    fn new(
        field_type: FieldType,
        length: u32,
        precision: Option<u8>,
        scale: Option<u8>,
    ) -> PyResult<Self> {
        crate::errors::guarded_value(None, || Self {
            field_type,
            length,
            precision,
            scale,
        })
    }

    #[getter(r#type)]
    fn field_type(&self) -> PyResult<FieldType> {
        crate::errors::guarded_value(None, || self.field_type)
    }

    #[getter]
    fn length(&self) -> PyResult<u32> {
        crate::errors::guarded_value(None, || self.length)
    }

    /// The digits a `DECIMAL` level holds in all, or `None` for any other level.
    #[getter]
    fn precision(&self) -> PyResult<Option<u8>> {
        crate::errors::guarded_value(None, || self.precision)
    }

    /// The digits after the point a `DECIMAL` level holds, or `None` for any other level.
    #[getter]
    fn scale(&self) -> PyResult<Option<u8>> {
        crate::errors::guarded_value(None, || self.scale)
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        crate::errors::guarded(None, || {
            let field_type = Bound::new(py, self.field_type)?;
            let field_type = field_type.as_any().repr()?;
            if let (Some(precision), Some(scale)) = (self.precision, self.scale) {
                return Ok(format!(
                    "Level({field_type}, precision={precision}, scale={scale})"
                ));
            }
            Ok(format!("Level({field_type}, {})", self.length))
        })
    }
}

impl Level {
    /// The level `ty` names.
    fn of(ty: &ParseAsType) -> Self {
        let length = match ty {
            ParseAsType::Array { len, .. } => len.get(),
            _ => 0,
        };
        let (precision, scale) = match ty {
            ParseAsType::Decimal(decimal) => (Some(decimal.precision()), Some(decimal.scale())),
            _ => (None, None),
        };
        Self {
            field_type: FieldType::from(host::FieldType::from(ty)),
            length,
            precision,
            scale,
        }
    }
}

/// One field of a schema.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct Field {
    field: SchemaField,
}

#[pymethods]
impl Field {
    #[getter]
    fn name(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.field.name.as_str())
    }

    /// The type of the field's own level: its scalar, or the kind of list it is.
    #[getter(r#type)]
    fn field_type(&self) -> PyResult<FieldType> {
        crate::errors::guarded_value(None, || {
            FieldType::from(host::FieldType::from(&self.field.ty))
        })
    }

    /// The levels of the field's type, from the field's own type down to its innermost scalar.
    #[getter]
    fn levels(&self) -> PyResult<Vec<Level>> {
        crate::errors::guarded_value(None, || {
            let mut levels = Vec::new();
            let mut ty = &self.field.ty;
            loop {
                levels.push(Level::of(ty));
                match ty {
                    ParseAsType::Array { element, .. } | ParseAsType::Vec { element } => {
                        ty = element
                    }
                    _ => return levels,
                }
            }
        })
    }

    #[getter]
    fn nullable(&self) -> PyResult<bool> {
        crate::errors::guarded_value(None, || self.field.optional)
    }

    #[getter]
    fn sensitive(&self) -> PyResult<bool> {
        crate::errors::guarded_value(None, || self.field.sensitive)
    }

    fn __repr__(&self) -> PyResult<String> {
        crate::errors::guarded_value(None, || format!("Field({:?})", self.field.name.as_str()))
    }
}

/// The schema a subscription's rows, or an endpoint's batches, follow.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct Schema {
    schema: host::Schema,
}

impl Schema {
    pub(crate) fn new(schema: host::Schema) -> Self {
        Self { schema }
    }

    pub(crate) fn host(&self) -> &host::Schema {
        &self.schema
    }

    fn part(&self, part: Part) -> Vec<Field> {
        self.schema
            .fields(host::Part::from(part))
            .iter()
            .map(|field| Field {
                field: field.clone(),
            })
            .collect()
    }
}

#[pymethods]
impl Schema {
    /// The fields of every row.
    #[getter]
    fn fields(&self) -> PyResult<Vec<Field>> {
        crate::errors::guarded_value(None, || self.part(Part::Rows))
    }

    /// The fields of the branch key, which an unparametrized relay's rows do not have.
    #[getter]
    fn key_fields(&self) -> PyResult<Vec<Field>> {
        crate::errors::guarded_value(None, || self.part(Part::BranchKey))
    }

    /// The name of the parametrizer the rows' branch belongs to, or `None` for an unparametrized relay.
    #[getter]
    fn parametrizer(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.schema.parametrizer())
    }
}

/// The fields a host expects an endpoint to have, described one type level at a time.
///
/// A field starts with its outermost type, and each list around an element is followed by that
/// element, until a scalar ends the field.
#[pyclass(module = "nervix_client")]
pub(crate) struct Fields {
    fields: host::Fields,
}

impl Fields {
    pub(crate) fn host(&self) -> &host::Fields {
        &self.fields
    }
}

#[pymethods]
impl Fields {
    #[new]
    fn new() -> PyResult<Self> {
        crate::errors::guarded_value(None, || Self {
            fields: host::Fields::default(),
        })
    }

    /// Starts a field whose type begins with `field_type`. Only a fixed-size list has a length.
    #[pyo3(signature = (name, field_type, length = 0, *, nullable = false, sensitive = false))]
    fn add(
        &mut self,
        py: Python<'_>,
        name: &str,
        field_type: FieldType,
        length: u32,
        nullable: bool,
        sensitive: bool,
    ) -> PyResult<()> {
        crate::errors::guarded(None, || {
            let added = self.fields.add(
                name,
                host::FieldType::from(field_type),
                length,
                nullable,
                sensitive,
            );
            match added {
                Ok(()) => Ok(()),
                Err(failure) => Err(errors::raise(py, failure)),
            }
        })
    }

    /// Adds the element of the innermost list of the last field.
    #[pyo3(signature = (field_type, length = 0))]
    fn element(&mut self, py: Python<'_>, field_type: FieldType, length: u32) -> PyResult<()> {
        crate::errors::guarded(None, || {
            let added = self
                .fields
                .element(host::FieldType::from(field_type), length);
            match added {
                Ok(()) => Ok(()),
                Err(failure) => Err(errors::raise(py, failure)),
            }
        })
    }

    /// Adds a field of a `DECIMAL` of `precision` digits, `scale` of them after the point.
    #[pyo3(signature = (name, precision, scale, *, nullable = false, sensitive = false))]
    fn add_decimal(
        &mut self,
        py: Python<'_>,
        name: &str,
        precision: u8,
        scale: u8,
        nullable: bool,
        sensitive: bool,
    ) -> PyResult<()> {
        crate::errors::guarded(None, || {
            let added = self
                .fields
                .add_decimal(name, precision, scale, nullable, sensitive);
            match added {
                Ok(()) => Ok(()),
                Err(failure) => Err(errors::raise(py, failure)),
            }
        })
    }

    /// Adds a `DECIMAL` of `precision` digits, `scale` of them after the point, as the element of
    /// the innermost list of the last field.
    fn element_decimal(&mut self, py: Python<'_>, precision: u8, scale: u8) -> PyResult<()> {
        crate::errors::guarded(None, || {
            match self.fields.element_decimal(precision, scale) {
                Ok(()) => Ok(()),
                Err(failure) => Err(errors::raise(py, failure)),
            }
        })
    }
}

/// Adds the schema and field description classes to the module.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Schema>()?;
    module.add_class::<Field>()?;
    module.add_class::<Level>()?;
    module.add_class::<Fields>()?;
    Ok(())
}
