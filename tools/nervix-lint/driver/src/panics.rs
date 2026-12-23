//! Repository tooling, outside the product layer order.
//! Owns: the resolved panic operations product code may not use, and the declared panic
//! boundaries that may use each of them.
//! Depends on: resolved callees and function values, and the source contract attributes.
//! Must not know: which product function is a boundary, or how a boundary reports a panic.

use rustc_attr_ir::AttrItem;
use rustc_hir::{Expr, ExprKind, HirId};
use rustc_lint::LateContext;
use rustc_lint_defs::declare_tool_lint;
use rustc_middle::ty::{self, TyCtxt};
use rustc_span::{Symbol, def_id::DefId};

use crate::contracts::{
    Flow, INVALID_CONTRACT, Message, contract_attribute, meta_items, tool_attributes,
};

declare_tool_lint! { pub nervix::CAUGHT_PANIC, Deny, "a panic ends the process where it starts; only a declared panic boundary observes one", @report_in_external_macro = true }

/// What a declared boundary is for, and so which panic operations it may use.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Boundary {
    /// The endpoint an executable installs first: it reports a panic and ends the process.
    Process,
    /// A client binding's entry into a host language, which turns a panic into the host's fatal
    /// client error and poisons the instance.
    Client,
    /// The WASM guest SDK's own entry, which turns a guest's panic into its documented trap.
    Guest,
    /// The task join that re-raises in its awaiting task a panic the runtime caught.
    Join,
}

impl Boundary {
    fn name(self) -> &'static str {
        match self {
            Self::Process => "process",
            Self::Client => "client",
            Self::Guest => "guest",
            Self::Join => "join",
        }
    }
}

/// One way code observes a panic.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Operation {
    /// Containing a panic: `catch_unwind` and its future and stream adapters.
    Catch,
    /// Re-raising a panic that something caught.
    Rethrow,
    /// Installing or taking the process's panic hook.
    Hook,
    /// Reading a task's panic out of its join error.
    JoinPanic,
    /// A host binding's own conversion of a panic.
    Adapter,
}

impl Operation {
    fn permitted(self, boundary: Boundary) -> bool {
        matches!(
            (self, boundary),
            (Self::Hook, Boundary::Process)
                | (Self::Catch | Self::Adapter, Boundary::Client)
                | (Self::Catch, Boundary::Guest)
                | (Self::JoinPanic | Self::Rethrow, Boundary::Join)
        )
    }

    fn refusal(self, callee: &str, boundary: Option<Boundary>) -> String {
        let what = match self {
            Self::Catch => format!(
                "`{callee}` contains a panic below the process's top level, where the code that \
                 panicked may have left shared or saved state half changed. Let the panic end the \
                 process; only a client binding's entry or the WASM guest SDK's entry, declared \
                 `nervix::panic_boundary(client | guest, reason = \"...\")`, catches one"
            ),
            Self::Rethrow => format!(
                "`{callee}` re-raises a panic that something caught: catch-and-rethrow keeps the \
                 panic alive below the top level. Remove the catch so the panic ends the process \
                 where it starts; only the task join, declared `nervix::panic_boundary(join, \
                 reason = \"...\")`, re-raises a panic its runtime caught"
            ),
            Self::Hook => format!(
                "`{callee}` changes the process's panic hook, its top-level panic endpoint. Only \
                 the endpoint an executable installs first, declared \
                 `nervix::panic_boundary(process, reason = \"...\")`, sets it"
            ),
            Self::JoinPanic => format!(
                "`{callee}` reads a task's panic out of its join error, which recovers from the \
                 panic. A task's panic ends the process; only the task join, declared \
                 `nervix::panic_boundary(join, reason = \"...\")`, re-raises it in its awaiting \
                 task"
            ),
            Self::Adapter => format!(
                "`{callee}` decides what a host sees after a panic. Only a client binding's \
                 entry, declared `nervix::panic_boundary(client, reason = \"...\")`, adapts one"
            ),
        };
        match boundary {
            None => what,
            Some(boundary) => format!(
                "{what}. This function is a `{}` panic boundary, which may not do this",
                boundary.name()
            ),
        }
    }
}

/// The panic operation `definition` performs, if any. Matched by the complete resolved owner,
/// never by the name through which a caller imported it.
fn operation(tcx: TyCtxt<'_>, definition: DefId) -> Option<Operation> {
    match crate::definition_path(tcx, definition).as_str() {
        "std::panic::catch_unwind" => return Some(Operation::Catch),
        "std::panic::resume_unwind" => return Some(Operation::Rethrow),
        "std::panicking::set_hook"
        | "std::panicking::take_hook"
        | "std::panicking::update_hook" => {
            return Some(Operation::Hook);
        }
        _ => {}
    }
    let name = tcx.item_name(definition);
    if let Some(declaring) = tcx.trait_of_assoc(definition) {
        let krate = tcx.crate_name(declaring.krate);
        let owner = tcx.item_name(declaring);
        return match (krate.as_str(), owner.as_str(), name.as_str()) {
            ("futures_util", "FutureExt" | "StreamExt", "catch_unwind") => Some(Operation::Catch),
            ("jni", "ErrorPolicy", "on_panic") => Some(Operation::Adapter),
            _ => None,
        };
    }
    let implementation = tcx.inherent_impl_of_assoc(definition)?;
    let ty::Adt(adt, _) = tcx
        .type_of(implementation)
        .instantiate_identity()
        .skip_norm_wip()
        .kind()
    else {
        return None;
    };
    let krate = tcx.crate_name(adt.did().krate);
    let owner = tcx.item_name(adt.did());
    // Shuttle's Tokio surface defines its join error in an implementation crate of its own.
    let tokio = krate.as_str() == "tokio" || krate.as_str().starts_with("shuttle_tokio");
    match (owner.as_str(), name.as_str()) {
        ("JoinError", "is_panic" | "into_panic" | "try_into_panic") if tokio => {
            Some(Operation::JoinPanic)
        }
        ("Error", "from_panic") if krate.as_str() == "magnus" => Some(Operation::Adapter),
        _ => None,
    }
}

fn parse_boundary(attribute: &AttrItem) -> Option<Boundary> {
    let arguments = meta_items(attribute)?;
    if arguments.len() != 2 {
        return None;
    }
    let kind = arguments[0].meta_item()?;
    if !kind.is_word() {
        return None;
    }
    let reason = arguments[1].meta_item()?;
    if !reason.has_name(Symbol::intern("reason"))
        || !reason
            .value_str()
            .is_some_and(|text| !text.as_str().trim().is_empty())
    {
        return None;
    }
    [
        Boundary::Process,
        Boundary::Client,
        Boundary::Guest,
        Boundary::Join,
    ]
    .into_iter()
    .find(|boundary| kind.has_name(Symbol::intern(boundary.name())))
}

/// The boundary the function owning `node` declares on itself. A closure belongs to the function
/// that writes it; an enclosing module, impl or outer function declares nothing for it.
fn declared(cx: &LateContext<'_>, node: HirId) -> Option<Boundary> {
    let attribute = contract_attribute(cx.tcx, node.owner.def_id.to_def_id(), "panic_boundary")?;
    parse_boundary(attribute)
}

/// Refuses a malformed or misplaced `nervix::panic_boundary`: it names one of its kinds and a
/// meaningful reason, once, on the exact function that observes the panic.
pub fn validate_boundary(cx: &LateContext<'_>, node: HirId, attribute: &AttrItem) {
    let placement = matches!(
        cx.tcx.hir_node(node),
        rustc_hir::Node::Item(rustc_hir::Item {
            kind: rustc_hir::ItemKind::Fn { .. },
            ..
        }) | rustc_hir::Node::ImplItem(rustc_hir::ImplItem {
            kind: rustc_hir::ImplItemKind::Fn(..),
            ..
        })
    );
    let path = [Symbol::intern("nervix"), Symbol::intern("panic_boundary")];
    let count = tool_attributes(cx.tcx, node, &path).len();
    if !placement || parse_boundary(attribute).is_none() || count != 1 {
        cx.tcx.emit_node_span_lint(
            INVALID_CONTRACT,
            node,
            attribute.span,
            Message {
                message: "panic_boundary requires one of process, client, guest or join and a \
                          meaningful reason, once, on the exact function that observes the panic; \
                          a module, impl, type or closure declares none"
                    .into(),
            },
        );
    }
}

/// Refuses an authored use of a panic operation, called or taken as a function value, outside the
/// declared boundary that may use it.
pub fn expression(cx: &LateContext<'_>, expression: &Expr<'_>, flow: &mut Flow) {
    if cx.tcx.sess.opts.test {
        return;
    }
    let typeck = cx.typeck_results();
    let (definition, span) = match expression.kind {
        ExprKind::Path(_) => {
            let ty::FnDef(definition, _) = *typeck.expr_ty(expression).kind() else {
                return;
            };
            (definition, expression.span)
        }
        ExprKind::MethodCall(segment, ..) => {
            let Some(definition) = typeck.type_dependent_def_id(expression.hir_id) else {
                return;
            };
            (definition, segment.ident.span)
        }
        _ => return,
    };
    let Some(operation) = operation(cx.tcx, definition) else {
        return;
    };
    let boundary = declared(cx, expression.hir_id);
    if boundary.is_some_and(|boundary| operation.permitted(boundary)) {
        return;
    }
    let callee = crate::definition_path(cx.tcx, definition);
    flow.diagnostic(
        cx,
        expression.hir_id,
        span,
        CAUGHT_PANIC,
        operation.refusal(&callee, boundary),
    );
}
