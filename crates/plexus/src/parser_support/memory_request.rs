//! The grammar of the memory an operator asks Nervix to plan a graph node with.
//!
//! Layer: language.
//! - **Owns.** The `MEMORY REQUEST` clause of a `CREATE`, the change an `ALTER` makes to it, and
//!   the operations of an `ALTER` of a processor that uses host memory alone and whose construction
//!   no `ALTER` changes.
//! - **Depends on.** Shared language tokens, the shared whole-byte size and error-arm grammars and
//!   vocabulary models.
//! - **Must not know.** Which statement holds a request, how a request is multiplied, or registry
//!   state.
//!
//! Every graph node that takes a request writes the same clause at the same place: after everything
//! else that is about the whole node, before the node's own error arms and its first `TO`.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use chumsky::prelude::*;
use nervix_models::{AlterHostProcessorOperation, MemoryRequest, MemoryRequestAlteration};

use super::{
    ParseError, alter_op_separator, error_arms::alter_error_arms_operation, kw, kw_phrase2,
    payload_size_lit,
};
use crate::lexer::{Identifier, Token};

type Grammar<'src, Output> = Boxed<'src, 'src, &'src [Token], Output, extra::Err<ParseError<'src>>>;

/// `MEMORY REQUEST <bytes>`, which a node may leave out. The size is a whole number greater than
/// zero followed by its unit, refused here rather than rounded.
pub(crate) fn memory_request<'src>() -> Grammar<'src, Option<MemoryRequest>> {
    requested_memory().or_not().boxed()
}

fn requested_memory<'src>() -> Grammar<'src, MemoryRequest> {
    kw_phrase2(Identifier::Memory, Identifier::Request)
        .ignore_then(payload_size_lit("MEMORY REQUEST"))
        .map(|size| MemoryRequest::new(size.bytes()))
        .boxed()
}

/// `SET MEMORY REQUEST <bytes>` or `DROP MEMORY REQUEST` inside an `ALTER`.
pub(crate) fn memory_request_alteration<'src>() -> Grammar<'src, MemoryRequestAlteration> {
    let set = kw(Identifier::Set)
        .ignore_then(requested_memory())
        .map(|request| MemoryRequestAlteration::Set { request });
    let drop = kw(Identifier::Drop)
        .ignore_then(kw_phrase2(Identifier::Memory, Identifier::Request))
        .to(MemoryRequestAlteration::Drop);
    choice((set.boxed(), drop.boxed())).boxed()
}

/// The operations of an `ALTER` of a window processor, a correlator or a WASM processor, at least
/// one, separated as every `ALTER` separates them.
pub(crate) fn alter_host_processor_operations<'src>()
-> Grammar<'src, Vec<AlterHostProcessorOperation>> {
    let error_arms = alter_error_arms_operation().map(AlterHostProcessorOperation::ErrorArms);
    let memory_request = memory_request_alteration()
        .map(|alteration| AlterHostProcessorOperation::AlterMemoryRequest { alteration });
    choice((error_arms.boxed(), memory_request.boxed()))
        .separated_by(alter_op_separator())
        .at_least(1)
        .collect::<Vec<_>>()
        .boxed()
}

#[cfg(test)]
#[path = "memory_request_tests.rs"]
mod tests;
