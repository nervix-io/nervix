//! Compiled jaq programs and the schemaless wire formats they read and write.
//!
//! Codecs, websocket signaling protocols and the response arms of HTTP requests all express boundary
//! behavior as jaq programs over self-describing payloads. This crate owns compiling those programs
//! once, running them, and converting each supported format to and from the JSON values programs
//! operate on.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The compiled program, its execution, and the conversion of every supported
//!   schemaless format to and from the JSON values a program operates on.
//! - **Depends on.** `jaq` and the wire-format crates.
//! - **Must not know.** Schemas, relays or branches. Its callers decide what a program means; this
//!   crate only runs it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{borrow::Cow, io, str::FromStr};

use bytes::Bytes;
use error_stack::{Report, ResultExt as _};
use jaq_core::{
    Compiler as JaqCompiler, Ctx as JaqCtx, Filter as JaqFilter, ValXs as JaqValXs,
    Vars as JaqVars, data,
    load::{Arena, File, Loader},
    unwrap_valr,
};
use jaq_fmts::{
    Format as JaqFormat, read as jaq_read,
    write::{self as jaq_write, Writer as JaqWriter},
};
use jaq_json::{Num as JaqNum, Val as JaqVal};
use nervix_models::{CodecJaqFormat, HttpResponseFormat};
use serde::Deserialize as _;
use serde_json::{Map as JsonMap, Value as JsonValue, value::RawValue};
use strum::IntoStaticStr;
use thiserror::Error;

mod exact_json;
mod streaming;

pub use streaming::{JaqStreamingFormat, PieceReach, PieceValue, PieceValues};

/// Why a program could not be compiled or run, or its value could not be read as JSON.
///
/// A conversion that a typed error refuses keeps that error as the frame beneath, recorded once.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum JaqProgramError {
    /// The program does not compile. jaq's loader and compiler describe the failure with values
    /// that borrow the program text and implement no error trait, so that description is the
    /// reason, and no frame lies beneath it.
    #[error("invalid jaq program: {reason}")]
    Compile { reason: String },
    #[error("jaq program produced no output")]
    NoOutput,
    #[error("jaq program produced multiple outputs")]
    MultipleOutputs,
    /// The program raised an error while it ran. jaq's evaluation error holds jaq values and
    /// implements no error trait, so its description is the reason, and no frame lies beneath it.
    /// The description can quote the values the program failed on.
    #[error("jaq program evaluation failed: {reason}")]
    Eval { reason: String },
    /// The JSON value a program runs on could not become a jaq value. The conversion's error is
    /// beneath.
    #[error("failed to convert the program input to a jaq value")]
    InputConversion,
    /// The state document a program reads through [`STATE_VAR`] could not become a jaq value. The
    /// conversion's error is beneath.
    #[error("failed to convert the program state to a jaq value")]
    StateConversion,
    #[error("jaq output contains a binary string, which is not valid JSON")]
    BinaryStringNotJson,
    /// A text string is not valid UTF-8. The UTF-8 error beneath states where; the fields carry the
    /// same position for a caller that acts on it.
    #[error("jaq output text is not valid UTF-8")]
    InvalidJsonText {
        valid_up_to: usize,
        error_len: Option<usize>,
    },
    #[error("jaq JSON object key expected {expected}, found {found}")]
    JsonObjectKeyType {
        expected: JaqValueKind,
        found: JaqValueKind,
    },
    /// A number has no JSON form. The parse error beneath states why; the fields carry its
    /// category and position for a caller that acts on them.
    #[error("jaq number is not valid JSON")]
    InvalidJsonNumber {
        issue: JsonNumberIssue,
        line: usize,
        column: usize,
    },
    #[error("jaq output could not be written as exact JSON")]
    ExactJson,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub enum JaqValueKind {
    #[strum(serialize = "NULL")]
    Null,
    #[strum(serialize = "BOOL")]
    Bool,
    #[strum(serialize = "NUMBER")]
    Number,
    #[strum(serialize = "BINARY STRING")]
    BinaryString,
    #[strum(serialize = "STRING")]
    TextString,
    #[strum(serialize = "ARRAY")]
    Array,
    #[strum(serialize = "OBJECT")]
    Object,
}

impl JaqValueKind {
    fn of(value: &JaqVal) -> Self {
        match value {
            JaqVal::Null => Self::Null,
            JaqVal::Bool(_) => Self::Bool,
            JaqVal::Num(_) => Self::Number,
            JaqVal::BStr(_) => Self::BinaryString,
            JaqVal::TStr(_) => Self::TextString,
            JaqVal::Arr(_) => Self::Array,
            JaqVal::Obj(_) => Self::Object,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub enum JsonNumberIssue {
    #[strum(serialize = "I/O failure")]
    Io,
    #[strum(serialize = "invalid syntax")]
    Syntax,
    #[strum(serialize = "incompatible data")]
    Data,
    #[strum(serialize = "unexpected end of input")]
    Eof,
}

impl From<serde_json::error::Category> for JsonNumberIssue {
    fn from(category: serde_json::error::Category) -> Self {
        match category {
            serde_json::error::Category::Io => Self::Io,
            serde_json::error::Category::Syntax => Self::Syntax,
            serde_json::error::Category::Data => Self::Data,
            serde_json::error::Category::Eof => Self::Eof,
        }
    }
}

/// One value read from a payload, in the form a program runs on. A clone shares what the value
/// holds, so several programs can run on one payload without reading it again.
#[derive(Debug, Clone)]
pub struct JaqInput(JaqVal);

impl JaqInput {
    /// The `null` a program runs on where a payload holds nothing to read.
    pub fn null() -> Self {
        Self(JaqVal::Null)
    }
}

impl TryFrom<JsonValue> for JaqInput {
    type Error = Report<JaqProgramError>;

    fn try_from(value: JsonValue) -> Result<Self, Self::Error> {
        let value =
            serde_json::from_value(value).change_context(JaqProgramError::InputConversion)?;
        Ok(Self(value))
    }
}

/// One value a program produced, before it is read as JSON.
#[derive(Debug)]
pub struct JaqOutput(JaqVal);

impl JaqOutput {
    /// A JSON document that keeps decimal number text and the exact value of a binary float.
    pub fn into_exact_json(self) -> error_stack::Result<Box<RawValue>, JaqProgramError> {
        serde_json::value::to_raw_value(&exact_json::Exact(&self.0))
            .change_context(JaqProgramError::ExactJson)
    }
}

/// The exact JSON number of a binary float passed into a codec program.
///
/// A non-finite float has no JSON number and serializes as null, as in the standard JSON view.
pub struct ExactJsonFloat(pub f64);

impl serde::Serialize for ExactJsonFloat {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::Error as _;

        let Some(text) = exact_json::binary_float_text(self.0) else {
            return serializer.serialize_unit();
        };
        let value = RawValue::from_string(text).map_err(S::Error::custom)?;
        serde::Serialize::serialize(&value, serializer)
    }
}

impl TryFrom<JaqOutput> for JsonValue {
    type Error = Report<JaqProgramError>;

    fn try_from(output: JaqOutput) -> Result<Self, Self::Error> {
        jaq_value_to_json(output.0)
    }
}

/// A jaq program compiled once and reusable across payloads.
pub struct CompiledJaqProgram {
    source: String,
    filter: JaqFilter<data::JustLut<JaqVal>>,
}

impl std::fmt::Debug for CompiledJaqProgram {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompiledJaqProgram")
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

impl CompiledJaqProgram {
    pub fn compile(source: &str) -> error_stack::Result<Self, JaqProgramError> {
        compile_filter(source, &[]).map(|filter| Self {
            source: source.to_string(),
            filter,
        })
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    /// Run the program and require exactly one output.
    pub fn run_single(&self, input: JsonValue) -> error_stack::Result<JsonValue, JaqProgramError> {
        run_single(&self.filter, JaqInput::try_from(input)?, Vec::new())
    }

    /// Run the program and require one output without projecting its numbers through serde.
    pub fn run_single_output(
        &self,
        input: JaqInput,
    ) -> error_stack::Result<JaqOutput, JaqProgramError> {
        single_output(run(&self.filter, input, Vec::new()))
    }

    /// Run the program and take its first output, if it produces any.
    ///
    /// Matchers probe payloads they were not written for, so an absent output is an ordinary
    /// answer rather than a failure.
    pub fn run_first(
        &self,
        input: JsonValue,
    ) -> error_stack::Result<Option<JsonValue>, JaqProgramError> {
        run_first(&self.filter, JaqInput::try_from(input)?, Vec::new())
    }

    /// Whether the program, written as a matcher, accepts `input`: the first value it yields is
    /// neither `null` nor `false`.
    ///
    /// Matchers probe payloads they were not written for, so a program that yields nothing, or
    /// fails, does not accept the payload rather than failing its caller.
    pub fn accepts(&self, input: JaqInput) -> bool {
        match self.outputs(input).next() {
            Some(Ok(JaqOutput(JaqVal::Null | JaqVal::Bool(false)))) | Some(Err(_)) | None => false,
            Some(Ok(JaqOutput(_))) => true,
        }
    }

    /// Run the program on one input value and yield its outputs in the order it produces them.
    ///
    /// Each output is produced only when it is read, so a caller that stops reading stops the
    /// program.
    pub fn outputs(&self, input: JaqInput) -> JaqOutputs<'_> {
        run(&self.filter, input, Vec::new())
    }
}

/// The variable through which a program reads handshake state.
pub const STATE_VAR: &str = "$state";

/// A jaq program that reads a state document through [`STATE_VAR`].
///
/// The variable must be declared at compile time and bound at run time, and the two must agree —
/// so this type owns both halves and callers only supply the state value.
pub struct StatefulJaqProgram {
    source: String,
    filter: JaqFilter<data::JustLut<JaqVal>>,
}

impl std::fmt::Debug for StatefulJaqProgram {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatefulJaqProgram")
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

impl StatefulJaqProgram {
    pub fn compile(source: &str) -> error_stack::Result<Self, JaqProgramError> {
        compile_filter(source, &[STATE_VAR]).map(|filter| Self {
            source: source.to_string(),
            filter,
        })
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    pub fn run_single(
        &self,
        input: JsonValue,
        state: &JsonValue,
    ) -> error_stack::Result<JsonValue, JaqProgramError> {
        run_single(&self.filter, JaqInput::try_from(input)?, self.bind(state)?)
    }

    pub fn run_first(
        &self,
        input: JsonValue,
        state: &JsonValue,
    ) -> error_stack::Result<Option<JsonValue>, JaqProgramError> {
        run_first(&self.filter, JaqInput::try_from(input)?, self.bind(state)?)
    }

    fn bind(&self, state: &JsonValue) -> error_stack::Result<Vec<JaqVal>, JaqProgramError> {
        let state: JaqVal = serde_json::from_value(state.clone())
            .change_context(JaqProgramError::StateConversion)?;
        Ok(vec![state])
    }
}

fn compile_filter(
    source: &str,
    global_vars: &[&str],
) -> error_stack::Result<JaqFilter<data::JustLut<JaqVal>>, JaqProgramError> {
    let defs = jaq_core::defs()
        .chain(jaq_std::defs())
        .chain(jaq_json::defs());
    let funs = jaq_core::funs()
        .chain(jaq_std::funs())
        .chain(jaq_json::funs())
        .chain(jaq_fmts::funs());
    let loader = Loader::new(defs);
    let arena = Arena::default();
    let modules = loader
        .load(
            &arena,
            File {
                code: source,
                path: (),
            },
        )
        .map_err(|errors| {
            Report::new(JaqProgramError::Compile {
                reason: format!("{errors:?}"),
            })
        })?;
    JaqCompiler::default()
        .with_funs(funs)
        .with_global_vars(global_vars.iter().copied())
        .compile(modules)
        .map_err(|errors| {
            Report::new(JaqProgramError::Compile {
                reason: format!("{errors:?}"),
            })
        })
}

fn run<'a>(
    filter: &'a JaqFilter<data::JustLut<JaqVal>>,
    input: JaqInput,
    vars: Vec<JaqVal>,
) -> JaqOutputs<'a> {
    let ctx = JaqCtx::<data::JustLut<JaqVal>>::new(&filter.lut, JaqVars::new(vars));
    JaqOutputs {
        outputs: filter.id.run((ctx, input.0)),
    }
}

fn run_single(
    filter: &JaqFilter<data::JustLut<JaqVal>>,
    input: JaqInput,
    vars: Vec<JaqVal>,
) -> error_stack::Result<JsonValue, JaqProgramError> {
    JsonValue::try_from(single_output(run(filter, input, vars))?)
}

fn single_output(mut outputs: JaqOutputs<'_>) -> error_stack::Result<JaqOutput, JaqProgramError> {
    let Some(output) = outputs.next() else {
        return Err(Report::new(JaqProgramError::NoOutput));
    };
    let output = output?;
    if outputs.next().is_some() {
        return Err(Report::new(JaqProgramError::MultipleOutputs));
    }
    Ok(output)
}

fn run_first(
    filter: &JaqFilter<data::JustLut<JaqVal>>,
    input: JaqInput,
    vars: Vec<JaqVal>,
) -> error_stack::Result<Option<JsonValue>, JaqProgramError> {
    let Some(output) = run(filter, input, vars).next() else {
        return Ok(None);
    };
    let output = output?;
    JsonValue::try_from(output).map(Some)
}

/// Why a payload could not be read in its format, or a value could not be written in it.
///
/// The context names the format and whether the payload was decoded or encoded. The reader's, the
/// writer's or the value conversion's own error is the frame beneath it, recorded once; a failure
/// that has none is a variant of its own. No variant quotes the payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum JaqFormatError {
    /// A value of the payload could not be read, or a value it holds is not JSON. The reader's
    /// error, or the conversion's, is beneath.
    #[error("failed to decode {} payload", .format.name())]
    Decode { format: JaqNativeFormat },
    /// The payload holds no value where exactly one is read.
    #[error("failed to decode {} payload: it holds no value", .format.name())]
    NoValue { format: JaqNativeFormat },
    /// The payload holds more than one value where exactly one is read.
    #[error("failed to decode {} payload: it holds more than one value", .format.name())]
    MultipleValues { format: JaqNativeFormat },
    /// The value could not be written in the format. The writer's error, or the conversion's, is
    /// beneath.
    #[error("failed to encode {} payload", .format.name())]
    Encode { format: JaqNativeFormat },
    /// A `RAW` payload is written from a string value only, and the value was not one.
    #[error("failed to encode RAW payload: the value is not a string")]
    RawRequiresString,
    #[error("failed to encode {} payload: a number would lose digits", .format.name())]
    InexactNumber { format: JaqNativeFormat },
}

/// A YAML scalar its tag cannot type, the cause beneath [`JaqFormatError::Decode`].
///
/// The YAML reader's own error quotes the scalar, which is payload content, so it is not kept:
/// this cause stands in for it with the scalar's position and its tag alone.
#[derive(Debug, Clone, Error)]
#[error("scalar at {span} is incompatible with tag {tag}")]
pub struct YamlScalarTagConflict {
    /// The tag the scalar was declared with.
    pub tag: Cow<'static, str>,
    /// Where the scalar starts.
    pub span: jaq_read::yaml::Span,
}

macro_rules! declare_jaq_native_formats {
    (
        common {$($Common:ident => $common_binary:literal,)+}
        whole_payload {$($WholePayload:ident => $whole_binary:literal,)+}
    ) => {
        /// A self-describing wire format that jaq programs read from and write to.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, IntoStaticStr)]
        #[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
        pub enum JaqNativeFormat {
            $($Common,)+
            $($WholePayload,)+
        }

        impl JaqNativeFormat {
            pub fn name(self) -> &'static str {
                self.into()
            }

            /// Whether values of this format travel as binary rather than text frames.
            pub fn is_binary(self) -> bool {
                match self {
                    $(Self::$Common => $common_binary,)+
                    $(Self::$WholePayload => $whole_binary,)+
                }
            }

            fn jaq_format(self) -> JaqFormat {
                match self {
                    $(Self::$Common => JaqFormat::$Common,)+
                    $(Self::$WholePayload => JaqFormat::$WholePayload,)+
                }
            }
        }

        impl From<CodecJaqFormat> for JaqNativeFormat {
            fn from(format: CodecJaqFormat) -> Self {
                match format {
                    $(CodecJaqFormat::$Common => Self::$Common,)+
                }
            }
        }

        impl From<HttpResponseFormat> for JaqNativeFormat {
            fn from(format: HttpResponseFormat) -> Self {
                match format {
                    $(HttpResponseFormat::$Common => Self::$Common,)+
                    $(HttpResponseFormat::$WholePayload => Self::$WholePayload,)+
                }
            }
        }
    };
}

declare_jaq_native_formats! {
    common {
        Json => false,
        Yaml => false,
        Toml => false,
        Xml => false,
        Cbor => true,
    }
    whole_payload {
        Raw => false,
    }
}

impl JaqNativeFormat {
    /// Read the values `payload` holds, in payload order.
    ///
    /// `RAW` slurps the whole payload into one string rather than splitting it into lines, because
    /// a payload is one message. A text payload that is not valid UTF-8 holds one malformed value,
    /// and an `XML` payload holds only its root element, as [`JaqPayloadValues`] describes.
    pub fn read_values(self, payload: &Bytes) -> JaqPayloadValues<'_> {
        let format = self.jaq_format();
        let slurp = self == Self::Raw;
        let values: Box<dyn Iterator<Item = io::Result<JaqVal>> + '_> =
            match jaq_read::bytes_str(format, payload) {
                Ok(source) => jaq_read::parse(format, payload, source, slurp),
                Err(error) => Box::new(std::iter::once(Err(error))),
            };
        JaqPayloadValues {
            format: self,
            values,
        }
    }

    /// Read the single value `payload` represents, in the form a program runs on.
    pub fn read_single_input(
        self,
        payload: &Bytes,
    ) -> error_stack::Result<JaqInput, JaqFormatError> {
        let mut values = self.read_values(payload);
        let Some(value) = values.next() else {
            return Err(Report::new(JaqFormatError::NoValue { format: self }));
        };
        let value = value?;
        if values.next().is_some() {
            return Err(Report::new(JaqFormatError::MultipleValues { format: self }));
        }
        Ok(value)
    }

    /// Decode a payload into the single value it represents.
    pub fn read_single_value(
        self,
        payload: &[u8],
    ) -> error_stack::Result<JsonValue, JaqFormatError> {
        let value = self.read_single_input(&Bytes::copy_from_slice(payload))?;
        jaq_value_to_json(value.0).change_context(JaqFormatError::Decode { format: self })
    }

    /// Whether a value the reader produced is one of the payload's values.
    ///
    /// The XML reader also yields the declaration, document type, comments, and processing
    /// instructions around the root element. Only an element, which jaq reads as an object that
    /// carries its tag in `t`, is a value of the payload.
    fn holds_value(self, value: &JaqVal) -> bool {
        match self {
            Self::Xml => {
                let JaqVal::Obj(fields) = value else {
                    return false;
                };
                fields.contains_key(&JaqVal::from(String::from("t")))
            }
            Self::Json | Self::Yaml | Self::Toml | Self::Cbor | Self::Raw => true,
        }
    }

    /// The report of a failure to read one value: [`JaqFormatError::Decode`] above the reader's
    /// error.
    ///
    /// A YAML scalar its tag cannot type is the exception, because the reader's error quotes the
    /// scalar: [`YamlScalarTagConflict`] stands beneath in its place, and the scalar is not kept.
    fn read_failure(self, error: io::Error) -> Report<JaqFormatError> {
        let context = JaqFormatError::Decode { format: self };
        if let Some(source) = error.get_ref()
            && let Some(jaq_read::yaml::Error::Scalar(tag, _, span)) =
                source.downcast_ref::<jaq_read::yaml::Error>()
        {
            let conflict = YamlScalarTagConflict {
                tag: tag.clone(),
                span: *span,
            };
            return Report::new(conflict).change_context(context);
        }
        Report::new(error).change_context(context)
    }

    /// Encode one value as a payload of this format.
    pub fn write_value(self, value: JsonValue) -> error_stack::Result<Vec<u8>, JaqFormatError> {
        let mut encoded = Vec::new();
        self.write_value_into(&value, &mut encoded)?;
        Ok(encoded)
    }

    /// Encode one value as a payload of this format, streaming it into `output`.
    ///
    /// The writer receives the encoding piece by piece as the format writes it, so a writer that
    /// refuses to grow past a limit stops the encoding at that point.
    pub fn write_value_into(
        self,
        value: &JsonValue,
        output: &mut impl io::Write,
    ) -> error_stack::Result<(), JaqFormatError> {
        let context = JaqFormatError::Encode { format: self };
        if self == Self::Raw {
            let JsonValue::String(value) = value else {
                return Err(Report::new(JaqFormatError::RawRequiresString));
            };
            return output.write_all(value.as_bytes()).change_context(context);
        }
        let value = JaqVal::deserialize(value).change_context(context)?;
        self.write_jaq_value(&value, output)
    }

    /// Writes the exact number text of a program result under this format's numeric limits.
    pub fn write_exact_value_into(
        self,
        value: &RawValue,
        output: &mut impl io::Write,
    ) -> error_stack::Result<(), JaqFormatError> {
        let context = JaqFormatError::Encode { format: self };
        let input = Self::Json
            .read_single_input(&Bytes::copy_from_slice(value.get().as_bytes()))
            .change_context(context)?;
        if self == Self::Raw {
            let JaqVal::TStr(value) = input.0 else {
                return Err(Report::new(JaqFormatError::RawRequiresString));
            };
            return output.write_all(&value).change_context(context);
        }
        if matches!(self, Self::Toml | Self::Cbor)
            && !exact_json::numbers_fit(&input.0, self == Self::Toml)
        {
            return Err(Report::new(JaqFormatError::InexactNumber { format: self }));
        }
        self.write_jaq_value(&input.0, output)
    }

    fn write_jaq_value(
        self,
        value: &JaqVal,
        output: &mut impl io::Write,
    ) -> error_stack::Result<(), JaqFormatError> {
        let context = JaqFormatError::Encode { format: self };
        let writer = JaqWriter {
            // JSON-compatible YAML flow syntax quotes every string, preserving its contents.
            format: match self {
                Self::Yaml => JaqFormat::Json,
                _ => self.jaq_format(),
            },
            pp: jaq_json::write::Pp {
                sep_space: true,
                ..Default::default()
            },
            join: true,
        };
        jaq_write::write(output, &writer, value).change_context(context)
    }
}

/// The values one payload holds, read lazily in payload order.
///
/// A value is parsed only when it is read, and reading stops being meaningful after the first
/// malformed value. A text payload that is not valid UTF-8 yields one malformed value. An `XML`
/// payload yields its root element alone: the declaration, document type, comments, and processing
/// instructions outside it are skipped, and a second root element is malformed.
pub struct JaqPayloadValues<'a> {
    format: JaqNativeFormat,
    values: Box<dyn Iterator<Item = io::Result<JaqVal>> + 'a>,
}

impl Iterator for JaqPayloadValues<'_> {
    type Item = error_stack::Result<JaqInput, JaqFormatError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let value = match self.values.next()? {
                Ok(value) => value,
                Err(error) => return Some(Err(self.format.read_failure(error))),
            };
            if self.format.holds_value(&value) {
                return Some(Ok(JaqInput(value)));
            }
        }
    }
}

/// The outputs one run of a program produces for one input value, in the order it produces them.
///
/// An output is computed only when it is read, so a caller that stops reading stops the program.
pub struct JaqOutputs<'a> {
    outputs: JaqValXs<'a, JaqVal>,
}

impl Iterator for JaqOutputs<'_> {
    type Item = error_stack::Result<JaqOutput, JaqProgramError>;

    fn next(&mut self) -> Option<Self::Item> {
        let output = self.outputs.next()?;
        match unwrap_valr(output) {
            Ok(value) => Some(Ok(JaqOutput(value))),
            Err(error) => Some(Err(Report::new(JaqProgramError::Eval {
                reason: error.to_string(),
            }))),
        }
    }
}

fn jaq_value_to_json(value: JaqVal) -> error_stack::Result<JsonValue, JaqProgramError> {
    jaq_value_to_json_inner(value)
}

fn jaq_value_to_json_inner(value: JaqVal) -> error_stack::Result<JsonValue, JaqProgramError> {
    match value {
        JaqVal::Null => Ok(JsonValue::Null),
        JaqVal::Bool(value) => Ok(JsonValue::Bool(value)),
        JaqVal::Num(value) => jaq_num_to_json(value),
        JaqVal::BStr(_) => Err(error_stack::Report::new(
            JaqProgramError::BinaryStringNotJson,
        )),
        JaqVal::TStr(value) => {
            let mapping_input = String::from_utf8(value.to_vec()).map(JsonValue::String);
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(error) => Err({
                    let utf8 = error.utf8_error();
                    error_stack::Report::new(utf8).change_context(
                        JaqProgramError::InvalidJsonText {
                            valid_up_to: utf8.valid_up_to(),
                            error_len: utf8.error_len(),
                        },
                    )
                }),
            }
        }
        JaqVal::Arr(values) => values
            .iter()
            .cloned()
            .map(jaq_value_to_json_inner)
            .collect::<error_stack::Result<Vec<_>, JaqProgramError>>()
            .map(JsonValue::Array),
        JaqVal::Obj(values) => {
            let mut object = JsonMap::new();
            for (key, value) in values.iter() {
                let key = match key {
                    JaqVal::TStr(key) => {
                        let mapping_input = String::from_utf8(key.to_vec());
                        match mapping_input {
                            Ok(mapped_value) => Ok(mapped_value),
                            Err(error) => Err({
                                let utf8 = error.utf8_error();
                                error_stack::Report::new(utf8).change_context(
                                    JaqProgramError::InvalidJsonText {
                                        valid_up_to: utf8.valid_up_to(),
                                        error_len: utf8.error_len(),
                                    },
                                )
                            }),
                        }
                    }?,
                    _ => {
                        return Err(error_stack::Report::new(
                            JaqProgramError::JsonObjectKeyType {
                                expected: JaqValueKind::TextString,
                                found: JaqValueKind::of(key),
                            },
                        ));
                    }
                };
                object.insert(key, jaq_value_to_json_inner(value.clone())?);
            }
            Ok(JsonValue::Object(object))
        }
    }
}

fn jaq_num_to_json(value: JaqNum) -> error_stack::Result<JsonValue, JaqProgramError> {
    let rendered = value.to_string();
    {
        let mapping_input = serde_json::Number::from_str(&rendered).map(JsonValue::Number);
        match mapping_input {
            Ok(mapped_value) => Ok(mapped_value),
            Err(error) => Err({
                let issue = error.classify().into();
                let line = error.line();
                let column = error.column();
                error_stack::Report::new(error).change_context(JaqProgramError::InvalidJsonNumber {
                    issue,
                    line,
                    column,
                })
            }),
        }
    }
}

#[cfg(test)]
mod number_properties;

#[cfg(test)]
mod string_properties;

#[cfg(test)]
mod streaming_properties;

#[cfg(test)]
mod tests {
    use std::io;

    use serde_json::json;

    use super::*;

    #[test]
    fn program_failures_keep_report_context() {
        let compile =
            CompiledJaqProgram::compile("invalid(").expect_err("invalid program should fail");
        assert!(matches!(
            compile.current_context(),
            JaqProgramError::Compile { .. }
        ));

        let program = CompiledJaqProgram::compile("select(.ok)").expect("program should compile");
        let execution = program
            .run_single(json!({"ok": false}))
            .expect_err("filtered program should produce no output");
        assert!(matches!(
            execution.current_context(),
            JaqProgramError::NoOutput
        ));
    }

    #[test]
    fn evaluator_failures_remain_distinct_from_empty_output() {
        let program = CompiledJaqProgram::compile("error(\"evaluation failed\")")
            .expect("the error builtin is valid Jaq syntax");
        let report = program
            .run_single(json!(null))
            .expect_err("the program deliberately raises an evaluation error");
        assert!(matches!(
            report.current_context(),
            JaqProgramError::Eval { reason } if reason.contains("evaluation failed")
        ));
    }

    #[test]
    fn single_value_decoding_rejects_empty_and_multi_value_payloads() {
        let empty = JaqNativeFormat::Json
            .read_single_value(b"")
            .expect_err("a JSON payload must contain one value");
        assert_eq!(
            empty.current_context(),
            &JaqFormatError::NoValue {
                format: JaqNativeFormat::Json
            }
        );
        assert_eq!(
            rendered_chain(&empty),
            "failed to decode JSON payload: it holds no value"
        );

        let multiple = JaqNativeFormat::Json
            .read_single_value(b"1\n2")
            .expect_err("two JSON values are not one payload value");
        assert_eq!(
            multiple.current_context(),
            &JaqFormatError::MultipleValues {
                format: JaqNativeFormat::Json
            }
        );
        assert_eq!(
            rendered_chain(&multiple),
            "failed to decode JSON payload: it holds more than one value"
        );
    }

    #[test]
    fn writer_failures_keep_format_and_io_source() {
        for (format, value) in [
            (JaqNativeFormat::Raw, json!("raw bytes")),
            (JaqNativeFormat::Json, json!({"value": 1})),
        ] {
            let report = format
                .write_value_into(&value, &mut RefusingWriter)
                .expect_err("the writer rejects encoded bytes");
            assert_eq!(report.current_context(), &JaqFormatError::Encode { format });
            assert!(report.contains::<io::Error>());
        }
    }

    /// A writer that refuses every byte, as a writer held to an exhausted limit does.
    struct RefusingWriter;

    impl io::Write for RefusingWriter {
        fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
            Err(io::Error::other("output limit reached"))
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// Every context of `report`, outermost first, as a reporting boundary renders it.
    fn rendered_chain<C>(report: &Report<C>) -> String {
        format!("{report:#}")
    }

    #[test]
    fn a_decoded_value_that_is_not_json_names_its_conversion_failure_once() {
        let mut payload = Vec::new();
        ciborium::into_writer(&ciborium::Value::Bytes(vec![1, 2]), &mut payload)
            .expect("a CBOR byte string should encode");

        let report = JaqNativeFormat::Cbor
            .read_single_value(&payload)
            .expect_err("a byte string has no JSON value");

        assert_eq!(
            report.current_context(),
            &JaqFormatError::Decode {
                format: JaqNativeFormat::Cbor
            }
        );
        assert_eq!(
            report.downcast_ref::<JaqProgramError>(),
            Some(&JaqProgramError::BinaryStringNotJson)
        );
        assert_eq!(
            rendered_chain(&report),
            "failed to decode CBOR payload: jaq output contains a binary string, which is not \
             valid JSON"
        );
    }

    #[test]
    fn a_malformed_payload_names_its_reader_failure_once() {
        let bytes = Bytes::from_static(b"{\"id\":");
        let Some(Err(report)) = JaqNativeFormat::Json.read_values(&bytes).next() else {
            panic!("a truncated JSON value must fail to read");
        };
        let Some(reader_failure) = report.downcast_ref::<io::Error>() else {
            panic!("the reader's failure must stay beneath the decode context: {report:?}");
        };

        assert_eq!(
            rendered_chain(&report),
            format!("failed to decode JSON payload: {reader_failure}")
        );
    }

    #[test]
    fn a_refused_write_names_its_writer_failure_once() {
        for (format, value) in [
            (JaqNativeFormat::Raw, json!("raw bytes")),
            (JaqNativeFormat::Json, json!({"value": 1})),
        ] {
            let report = format
                .write_value_into(&value, &mut RefusingWriter)
                .expect_err("the writer refuses every byte");

            assert_eq!(
                rendered_chain(&report),
                format!(
                    "failed to encode {} payload: output limit reached",
                    format.name()
                )
            );
        }
    }

    #[test]
    fn a_value_with_no_json_form_leaves_the_conversion_details_to_its_cause() {
        let text = jaq_value_to_json(JaqVal::utf8_str(Bytes::from_static(b"\xff")))
            .expect_err("invalid UTF-8 is outside JSON");
        let Some(utf8) = text.downcast_ref::<std::str::Utf8Error>() else {
            panic!("the UTF-8 error must stay beneath: {text:?}");
        };
        assert_eq!(
            rendered_chain(&text),
            format!("jaq output text is not valid UTF-8: {utf8}")
        );

        let number = jaq_num_to_json(JaqNum::Float(f64::NAN))
            .expect_err("non-finite numbers are outside JSON");
        let Some(parse) = number.downcast_ref::<serde_json::Error>() else {
            panic!("the number's parse error must stay beneath: {number:?}");
        };
        assert_eq!(
            rendered_chain(&number),
            format!("jaq number is not valid JSON: {parse}")
        );
    }

    #[test]
    fn no_context_of_a_yaml_tag_conflict_quotes_the_scalar() {
        let bytes = Bytes::from_static(b"id: !!int confidential\n");
        let Some(Err(report)) = JaqNativeFormat::Yaml.read_values(&bytes).next() else {
            panic!("a scalar that conflicts with its tag must fail to read");
        };
        let chain = rendered_chain(&report);

        assert!(
            chain.starts_with("failed to decode YAML payload: scalar at "),
            "{chain}"
        );
        assert!(chain.contains("is incompatible with tag"), "{chain}");
        assert!(!chain.contains("confidential"), "{chain}");
    }

    #[test]
    fn json_conversion_failures_keep_typed_value_details() {
        assert_eq!(
            jaq_value_to_json(JaqVal::byte_str(Bytes::from_static(b"\xff")))
                .expect_err("binary strings are outside JSON")
                .current_context(),
            &JaqProgramError::BinaryStringNotJson
        );
        assert_eq!(
            jaq_value_to_json(JaqVal::utf8_str(Bytes::from_static(b"\xff")))
                .expect_err("invalid UTF-8 is outside JSON")
                .current_context(),
            &JaqProgramError::InvalidJsonText {
                valid_up_to: 0,
                error_len: Some(1),
            }
        );

        let mut invalid_key = jaq_json::Map::default();
        invalid_key.insert(JaqVal::utf8_str(Bytes::from_static(b"\xff")), JaqVal::Null);
        let report = jaq_value_to_json(JaqVal::obj(invalid_key))
            .expect_err("JSON object keys must contain valid UTF-8");
        assert_eq!(
            report.current_context(),
            &JaqProgramError::InvalidJsonText {
                valid_up_to: 0,
                error_len: Some(1),
            }
        );
        assert!(report.contains::<std::str::Utf8Error>());

        let mut object = jaq_json::Map::default();
        object.insert(JaqVal::Bool(true), JaqVal::Null);
        assert_eq!(
            jaq_value_to_json(JaqVal::obj(object))
                .expect_err("JSON object keys must be strings")
                .current_context(),
            &JaqProgramError::JsonObjectKeyType {
                expected: JaqValueKind::TextString,
                found: JaqValueKind::Bool,
            }
        );

        let error = jaq_num_to_json(JaqNum::Float(f64::NAN))
            .expect_err("non-finite numbers are outside JSON");
        assert!(matches!(
            error.current_context(),
            JaqProgramError::InvalidJsonNumber {
                issue: JsonNumberIssue::Syntax,
                ..
            }
        ));
    }

    #[test]
    fn jaq_value_and_json_number_categories_are_typed() {
        let values = [
            (JaqVal::Null, JaqValueKind::Null),
            (JaqVal::Bool(true), JaqValueKind::Bool),
            (JaqVal::Num(JaqNum::Int(1)), JaqValueKind::Number),
            (JaqVal::byte_str(Bytes::new()), JaqValueKind::BinaryString),
            (JaqVal::utf8_str(Bytes::new()), JaqValueKind::TextString),
            (JaqVal::Arr(Vec::new().into()), JaqValueKind::Array),
            (JaqVal::obj(jaq_json::Map::default()), JaqValueKind::Object),
        ];
        for (value, expected) in values {
            assert_eq!(JaqValueKind::of(&value), expected);
        }

        let categories = [
            (serde_json::error::Category::Io, JsonNumberIssue::Io),
            (serde_json::error::Category::Syntax, JsonNumberIssue::Syntax),
            (serde_json::error::Category::Data, JsonNumberIssue::Data),
            (serde_json::error::Category::Eof, JsonNumberIssue::Eof),
        ];
        for (category, expected) in categories {
            assert_eq!(JsonNumberIssue::from(category), expected);
        }
    }

    #[test]
    fn runs_a_program_with_a_single_output() {
        let program = CompiledJaqProgram::compile(".payload").expect("program should compile");

        assert_eq!(
            program
                .run_single(json!({"payload": {"user_id": 7}}))
                .expect("program should run"),
            json!({"user_id": 7})
        );
    }

    #[test]
    fn exact_json_keeps_a_written_decimal_and_exposes_the_stored_binary_fraction() {
        let original = br#"{"amount":1234567890123456.78}"#;
        let input = JaqNativeFormat::Json
            .read_single_input(&Bytes::from_static(original))
            .expect("the JSON input is valid");
        let program = CompiledJaqProgram::compile(".").expect("identity compiles");
        let value = program
            .run_single_output(input)
            .expect("identity returns one value")
            .into_exact_json()
            .expect("the output is a JSON object");
        assert_eq!(value.get().as_bytes(), original);

        let input = JaqInput::try_from(json!(0.1)).expect("a float is a JAQ input");
        let value = program
            .run_single_output(input)
            .expect("identity returns one value")
            .into_exact_json()
            .expect("the binary fraction has an exact decimal expansion");
        assert_eq!(
            value.get(),
            "0.1000000000000000055511151231257827021181583404541015625",
        );
    }

    #[test]
    fn toml_and_cbor_refuse_a_number_their_jaq_writer_would_round() {
        let lossy = RawValue::from_string(r#"{"amount":19.99}"#.to_string())
            .expect("the value is valid JSON");
        let exact = RawValue::from_string(r#"{"amount":19.75}"#.to_string())
            .expect("the value is valid JSON");
        for format in [JaqNativeFormat::Toml, JaqNativeFormat::Cbor] {
            let refused = format
                .write_exact_value_into(&lossy, &mut io::sink())
                .expect_err("the format cannot keep 19.99 as its float");
            assert_eq!(
                refused.current_context(),
                &JaqFormatError::InexactNumber { format }
            );
            format
                .write_exact_value_into(&exact, &mut io::sink())
                .expect("a binary float holds 19.75 exactly");
        }
    }

    #[test]
    fn rejects_a_program_producing_multiple_outputs() {
        let program = CompiledJaqProgram::compile(".[]").expect("program should compile");

        assert!(matches!(
            program.run_single(json!([1, 2])),
            Err(error) if matches!(error.current_context(), JaqProgramError::MultipleOutputs)
        ));
    }

    #[test]
    fn rejects_a_program_producing_no_output() {
        let program = CompiledJaqProgram::compile("select(.ok)").expect("program should compile");

        assert!(matches!(
            program.run_single(json!({"ok": false})),
            Err(error) if matches!(error.current_context(), JaqProgramError::NoOutput)
        ));
    }

    #[test]
    fn reports_no_first_output_for_a_filtered_probe() {
        let program = CompiledJaqProgram::compile("select(.ok)").expect("program should compile");

        assert_eq!(
            program
                .run_first(json!({"ok": false}))
                .expect("probe should run"),
            None
        );
    }

    #[test]
    fn reads_state_through_the_state_variable() {
        let program =
            StatefulJaqProgram::compile("{token: $state.token, id: .id}").expect("compiles");

        assert_eq!(
            program
                .run_single(json!({"id": 1}), &json!({"token": "tok-7f3a"}))
                .expect("program should run"),
            json!({"token": "tok-7f3a", "id": 1})
        );
    }

    #[test]
    fn matches_a_frame_against_captured_state() {
        let matcher = StatefulJaqProgram::compile(".id == $state.pending").expect("compiles");

        assert_eq!(
            matcher
                .run_first(json!({"id": 7}), &json!({"pending": 7}))
                .expect("matcher should run"),
            Some(json!(true))
        );
        assert_eq!(
            matcher
                .run_first(json!({"id": 8}), &json!({"pending": 7}))
                .expect("matcher should run"),
            Some(json!(false))
        );
    }

    #[test]
    fn a_stateful_program_may_ignore_the_state_variable() {
        let program = StatefulJaqProgram::compile("{id: 1}").expect("compiles");

        assert_eq!(
            program
                .run_single(JsonValue::Null, &json!({}))
                .expect("program should run"),
            json!({"id": 1})
        );
    }

    #[test]
    fn a_stateless_program_cannot_reference_state() {
        assert!(matches!(
            CompiledJaqProgram::compile("$state.token"),
            Err(error) if matches!(error.current_context(), JaqProgramError::Compile { .. })
        ));
    }

    #[test]
    fn rejects_an_invalid_program() {
        assert!(matches!(
            CompiledJaqProgram::compile(".["),
            Err(error) if matches!(error.current_context(), JaqProgramError::Compile { .. })
        ));
    }

    #[test]
    fn round_trips_values_through_every_structured_format() {
        for format in [
            JaqNativeFormat::Json,
            JaqNativeFormat::Yaml,
            JaqNativeFormat::Toml,
            JaqNativeFormat::Cbor,
        ] {
            let value = json!({"id": 1, "name": "nervix"});
            let encoded = format
                .write_value(value.clone())
                .unwrap_or_else(|error| panic!("{} encode failed: {error}", format.name()));
            let decoded = format
                .read_single_value(&encoded)
                .unwrap_or_else(|error| panic!("{} decode failed: {error}", format.name()));

            assert_eq!(decoded, value, "{} round trip", format.name());
        }
    }

    #[test]
    fn writes_json_with_a_separator_space_and_declaration_order() {
        assert_eq!(
            String::from_utf8(
                JaqNativeFormat::Json
                    .write_value(json!({"method": "SUBSCRIBE", "id": 1}))
                    .expect("json encode should succeed")
            )
            .expect("json output is utf-8"),
            r#"{"method": "SUBSCRIBE", "id": 1}"#
        );
    }

    #[test]
    fn reads_a_whole_raw_payload_as_one_string() {
        assert_eq!(
            JaqNativeFormat::Raw
                .read_single_value(b"first\nsecond")
                .expect("raw decode should succeed"),
            json!("first\nsecond")
        );
    }

    #[test]
    fn writes_a_raw_payload_verbatim() {
        assert_eq!(
            JaqNativeFormat::Raw
                .write_value(json!("WELCOME"))
                .expect("raw encode should succeed"),
            b"WELCOME".to_vec()
        );
    }

    #[test]
    fn rejects_a_non_string_raw_payload() {
        let report = JaqNativeFormat::Raw
            .write_value(json!({"id": 1}))
            .expect_err("a RAW payload is written from a string");

        assert_eq!(report.current_context(), &JaqFormatError::RawRequiresString);
        assert_eq!(
            rendered_chain(&report),
            "failed to encode RAW payload: the value is not a string"
        );
    }

    /// Reads every value of `payload` as JSON, for tests that assert on what a payload holds.
    fn read_json_values(format: JaqNativeFormat, payload: &[u8]) -> Vec<JsonValue> {
        let bytes = Bytes::copy_from_slice(payload);
        let mut values = Vec::new();
        for value in format.read_values(&bytes) {
            let value = value.expect("every value of the payload should parse");
            values.push(jaq_value_to_json(value.0).expect("every value should be JSON"));
        }
        values
    }

    #[test]
    fn reads_every_value_of_a_json_sequence() {
        assert_eq!(
            read_json_values(JaqNativeFormat::Json, b"{\"id\":1}\n{\"id\":2} {\"id\":3}"),
            vec![json!({"id": 1}), json!({"id": 2}), json!({"id": 3})]
        );
    }

    #[test]
    fn reads_every_document_of_a_yaml_stream() {
        assert_eq!(
            read_json_values(JaqNativeFormat::Yaml, b"id: 1\n---\nid: 2\n"),
            vec![json!({"id": 1}), json!({"id": 2})]
        );
    }

    #[test]
    fn reads_every_item_of_a_cbor_sequence() {
        let mut payload = Vec::new();
        for id in 1..=2 {
            ciborium::into_writer(&json!({"id": id}), &mut payload)
                .expect("a CBOR item should encode");
        }

        assert_eq!(
            read_json_values(JaqNativeFormat::Cbor, &payload),
            vec![json!({"id": 1}), json!({"id": 2})]
        );
    }

    #[test]
    fn reads_the_root_element_of_an_xml_payload_without_its_prolog() {
        assert_eq!(
            read_json_values(
                JaqNativeFormat::Xml,
                b"<?xml version=\"1.0\"?>\n<!-- batch -->\n<order id=\"7\"/>\n<!-- end -->\n",
            ),
            vec![json!({"t": "order", "a": {"id": "7"}})]
        );
    }

    #[test]
    fn rejects_a_second_xml_root_element() {
        let bytes = Bytes::from_static(b"<first/><second/>");
        let mut values = JaqNativeFormat::Xml.read_values(&bytes);

        assert!(matches!(values.next(), Some(Ok(_))));
        assert!(matches!(
            values.next(),
            Some(Err(error)) if matches!(error.current_context(), JaqFormatError::Decode { .. })
        ));
    }

    #[test]
    fn reads_no_value_from_an_empty_payload_of_a_sequence_format() {
        for format in [
            JaqNativeFormat::Json,
            JaqNativeFormat::Yaml,
            JaqNativeFormat::Xml,
            JaqNativeFormat::Cbor,
        ] {
            assert_eq!(
                read_json_values(format, b""),
                Vec::<JsonValue>::new(),
                "an empty {} payload holds no value",
                format.name()
            );
        }
    }

    #[test]
    fn reads_an_empty_toml_payload_as_one_empty_document() {
        assert_eq!(
            read_json_values(JaqNativeFormat::Toml, b""),
            vec![json!({})]
        );
    }

    #[test]
    fn stops_reading_at_the_first_malformed_value() {
        let bytes = Bytes::from_static(b"{\"id\":1}\n{\"id\":");
        let mut values = JaqNativeFormat::Json.read_values(&bytes);

        assert!(matches!(values.next(), Some(Ok(_))));
        assert!(matches!(
            values.next(),
            Some(Err(error)) if matches!(error.current_context(), JaqFormatError::Decode { .. })
        ));
    }

    #[test]
    fn describes_a_yaml_scalar_that_conflicts_with_its_tag_by_position_and_tag() {
        let bytes = Bytes::from_static(b"id: !!int confidential\n");
        let mut values = JaqNativeFormat::Yaml.read_values(&bytes);
        let Some(Err(error)) = values.next() else {
            panic!("a scalar that conflicts with its tag must fail to read");
        };
        let Some(conflict) = error.downcast_ref::<YamlScalarTagConflict>() else {
            panic!("the conflict must be the cause beneath the decode context: {error:?}");
        };

        assert_eq!(
            error.current_context(),
            &JaqFormatError::Decode {
                format: JaqNativeFormat::Yaml
            }
        );
        assert_eq!(conflict.tag, "int");
        assert_eq!(conflict.span.to_string(), "1:10");
        assert!(
            !error.contains::<io::Error>(),
            "the reader's error quotes the scalar and is not kept: {error:?}"
        );
    }

    #[test]
    fn reads_a_text_payload_that_is_not_utf8_as_one_malformed_value() {
        let bytes = Bytes::from_static(b"id: \xff\n");
        let mut values = JaqNativeFormat::Yaml.read_values(&bytes);

        assert!(matches!(
            values.next(),
            Some(Err(error)) if matches!(error.current_context(), JaqFormatError::Decode { .. })
        ));
        assert!(values.next().is_none());
    }

    #[test]
    fn yields_every_output_of_a_program_in_order() {
        let program = CompiledJaqProgram::compile(".[]").expect("program should compile");
        let input = JaqInput::try_from(json!([1, 2, 3])).expect("the input should convert");
        let mut outputs = Vec::new();
        for output in program.outputs(input) {
            let output = output.expect("every output should evaluate");
            outputs.push(JsonValue::try_from(output).expect("every output should be JSON"));
        }

        assert_eq!(outputs, vec![json!(1), json!(2), json!(3)]);
    }

    #[test]
    fn yields_no_output_for_a_value_the_program_rejects() {
        let program = CompiledJaqProgram::compile("select(.ok)").expect("program should compile");
        let input = JaqInput::try_from(json!({"ok": false})).expect("the input should convert");

        assert_eq!(program.outputs(input).count(), 0);
    }

    #[test]
    fn stops_an_unbounded_program_when_its_outputs_are_no_longer_read() {
        let program = CompiledJaqProgram::compile("repeat(1)").expect("program should compile");
        let input = JaqInput::try_from(JsonValue::Null).expect("the input should convert");

        assert_eq!(program.outputs(input).take(3).count(), 3);
    }

    /// The first value a matcher yields decides, and only `null` and `false` refuse the payload:
    /// zero and an empty string accept it, as jaq's own `select` reads them. A matcher that yields
    /// nothing, or fails before its first value, was not written for the payload.
    #[test]
    fn a_matcher_accepts_a_payload_by_the_first_value_it_yields() {
        for (matcher, accepted) in [
            (".error", true),
            (".count", true),
            (".note", true),
            (".error, false", true),
            ("true, error(\"unread\")", true),
            (".ok", false),
            (".missing", false),
            ("false, .error", false),
            ("select(.ok)", false),
            ("error(\"refused\")", false),
            (".error.code", false),
        ] {
            let input = JaqInput::try_from(json!({
                "ok": false,
                "error": "full",
                "count": 0,
                "note": ""
            }))
            .expect("the input should convert");

            assert_eq!(
                CompiledJaqProgram::compile(matcher)
                    .expect("program should compile")
                    .accepts(input),
                accepted,
                "{matcher}"
            );
        }
    }

    /// The first value `source` yields for `input`, as JSON.
    fn first_output(source: &str, input: JaqInput) -> JsonValue {
        CompiledJaqProgram::compile(source)
            .expect("program should compile")
            .outputs(input)
            .next()
            .expect("the program yields a value")
            .expect("the program runs")
            .try_into()
            .expect("the value is JSON")
    }

    #[test]
    fn several_programs_run_on_one_reading_of_a_payload() {
        let payload = Bytes::from_static(br#"{"ok": false, "error": "full"}"#);
        let input = JaqNativeFormat::Json
            .read_single_input(&payload)
            .expect("the payload holds one JSON value");

        assert_eq!(first_output(".ok", input.clone()), json!(false));
        assert_eq!(first_output(".error", input), json!("full"));
        assert_eq!(first_output(".error", JaqInput::null()), json!(null));
    }

    #[test]
    fn a_raw_payload_that_is_not_text_is_still_one_input() {
        let payload = Bytes::from_static(b"\xff\xfe private");
        let input = JaqNativeFormat::Raw
            .read_single_input(&payload)
            .expect("RAW reads every payload");

        assert!(
            CompiledJaqProgram::compile("contains(\"private\")")
                .expect("program should compile")
                .accepts(input)
        );
    }

    #[test]
    fn every_response_format_reads_as_the_format_of_its_name() {
        for format in HttpResponseFormat::ALL {
            assert_eq!(JaqNativeFormat::from(format).name(), format.keyword());
        }
    }

    #[test]
    fn reports_only_cbor_as_a_binary_format() {
        assert!(JaqNativeFormat::Cbor.is_binary());
        assert!(!JaqNativeFormat::Json.is_binary());
        assert!(!JaqNativeFormat::Raw.is_binary());
    }
}
