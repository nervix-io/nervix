//! Wire-schema codec declaration grammar in the language layer.
//!
//! - **Owns.** JSON, CBOR and AVRO codec heads and their exact wire-schema references.
//! - **Depends on.** Shared Plexus grammar primitives and codec vocabulary.
//! - **Must not know.** Registry validation, codec execution or transport state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns wire codec declaration grammar")
)]

use chumsky::prelude::*;
use nervix_models::{
    AlterCodec, AlterCodecOperation, CodecEncodingRule, CodecName, CodecWireFormat, CreateCodec,
    RequestedResourceVersion, WireCodecKind, WireSchemaName,
};

use super::{encoding, encoding_rules, target_schema};
use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        ParseError, boxed_choice, codec_name, codec_ref, field_ref, kw, kw_phrase2, kw_phrase3,
        schema_ref, tok, wire_avro_schema_ref, wire_cbor_schema_ref, wire_json_schema_ref,
    },
};

struct NamedWireFormat {
    name: CodecName,
    wire_format: CodecWireFormat<RequestedResourceVersion>,
}

fn head_and_reference<'src>(
    format: Identifier,
    reference: impl Parser<'src, &'src [Token], WireSchemaName, extra::Err<ParseError<'src>>>
    + Clone
    + 'src,
    wire_format: impl Fn(WireSchemaName) -> CodecWireFormat<RequestedResourceVersion> + Clone + 'src,
) -> impl Parser<'src, &'src [Token], NamedWireFormat, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase3(Identifier::Wire, format, Identifier::Codec)
        .ignore_then(codec_name())
        .then_ignore(kw(Identifier::From))
        .then_ignore(kw(Identifier::Wire))
        .then_ignore(kw(Identifier::Schema))
        .then(reference)
        .map(move |(name, wire_schema)| NamedWireFormat {
            name,
            wire_format: wire_format(wire_schema),
        })
        .boxed()
}

pub(super) fn create<'src>()
-> impl Parser<'src, &'src [Token], CreateCodec<RequestedResourceVersion>, extra::Err<ParseError<'src>>>
+ Clone {
    let json = head_and_reference(Identifier::Json, wire_json_schema_ref(), |wire_schema| {
        CodecWireFormat::Json { wire_schema }
    });
    let cbor = head_and_reference(Identifier::Cbor, wire_cbor_schema_ref(), |wire_schema| {
        CodecWireFormat::Cbor { wire_schema }
    });
    let avro = head_and_reference(Identifier::Avro, wire_avro_schema_ref(), |wire_schema| {
        CodecWireFormat::Avro { wire_schema }
    });
    choice((json, cbor, avro))
        .then(target_schema())
        .then(encoding_rules())
        .map(|((declared, schema), encoding_rules)| CreateCodec {
            labels: Default::default(),
            name: declared.name,
            wire_format: declared.wire_format,
            schema,
            encoding_rules,
        })
        .boxed()
}

fn alter_operation<'src>(
    wire_schema_reference: impl Parser<
        'src,
        &'src [Token],
        WireSchemaName,
        extra::Err<ParseError<'src>>,
    > + Clone
    + 'src,
) -> impl Parser<'src, &'src [Token], AlterCodecOperation, extra::Err<ParseError<'src>>> + Clone {
    let set_wire_schema = kw_phrase3(Identifier::Set, Identifier::Wire, Identifier::Schema)
        .ignore_then(wire_schema_reference)
        .map(|wire_schema| AlterCodecOperation::SetWireSchema { wire_schema });
    let set_schema = kw_phrase2(Identifier::Set, Identifier::Schema)
        .ignore_then(schema_ref())
        .map(|schema| AlterCodecOperation::SetSchema { schema });
    let set_encode = kw_phrase2(Identifier::Set, Identifier::Encode)
        .ignore_then(field_ref())
        .then_ignore(kw(Identifier::As))
        .then(encoding())
        .map(|(field, encoding)| AlterCodecOperation::SetEncode {
            rule: CodecEncodingRule { field, encoding },
        });
    let drop_encode = kw_phrase2(Identifier::Drop, Identifier::Encode)
        .ignore_then(field_ref())
        .map(|field| AlterCodecOperation::DropEncode { field });
    boxed_choice!(set_wire_schema, set_schema, set_encode, drop_encode)
}

fn alter_kind<'src>(
    format: Identifier,
    kind: WireCodecKind,
    wire_schema_reference: impl Parser<
        'src,
        &'src [Token],
        WireSchemaName,
        extra::Err<ParseError<'src>>,
    > + Clone
    + 'src,
) -> impl Parser<'src, &'src [Token], AlterCodec, extra::Err<ParseError<'src>>> + Clone {
    let operations = alter_operation(wire_schema_reference)
        .separated_by(tok(Token::Comma))
        .allow_trailing()
        .at_least(1)
        .collect::<Vec<_>>();
    kw(Identifier::Alter)
        .ignore_then(kw(Identifier::Wire))
        .ignore_then(kw(format))
        .ignore_then(kw(Identifier::Codec))
        .ignore_then(codec_ref())
        .then(operations)
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(move |(codec, operations)| AlterCodec {
            kind,
            codec,
            operations,
        })
        .boxed()
}

pub(super) fn alter<'src>()
-> impl Parser<'src, &'src [Token], AlterCodec, extra::Err<ParseError<'src>>> + Clone {
    boxed_choice!(
        alter_kind(
            Identifier::Json,
            WireCodecKind::Json,
            wire_json_schema_ref()
        ),
        alter_kind(
            Identifier::Cbor,
            WireCodecKind::Cbor,
            wire_cbor_schema_ref()
        ),
        alter_kind(
            Identifier::Avro,
            WireCodecKind::Avro,
            wire_avro_schema_ref()
        ),
    )
}
