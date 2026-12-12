//! Repository tooling, outside the product layer order.
//! Owns: checking the kind and scope of each resolved timer operation.
//! Depends on: compiler definitions, source contracts and the finite timer API catalog.
//! Must not know: what an individual product timer does or which task will remove it.

use ahash::{HashMap, HashSet, HashSetExt as _};
use nervix_lint_report::{TimerDisposition, TimerKind, rules};
use rustc_attr_ir::AttrItem;
use rustc_hir::{
    Expr, ExprKind, HirId, ImplItem, ImplItemKind, Item, ItemKind, Node, TraitFn, TraitItem,
    TraitItemKind,
    def::{DefKind, Res},
};
use rustc_lint::LateContext;
use rustc_lint_defs::declare_tool_lint;
use rustc_middle::ty::{self, TyCtxt};
use rustc_span::{Span, def_id::DefId};

use crate::{
    contracts::{INVALID_CONTRACT, Message, contract_attribute, meta_items},
    definition_path,
};

declare_tool_lint! { pub nervix::UNDECLARED_TIMER, Deny, "a timer wait requires a kind and a reason", @report_in_external_macro = true }

#[derive(Clone, Copy)]
enum Contract {
    Kind(TimerKind),
    Caller,
}

struct Declaration {
    interface: bool,
    contract: Contract,
    node: HirId,
    operations: HashSet<Span>,
}

#[derive(Default)]
pub struct TimerContracts {
    by_node: HashMap<HirId, Span>,
    declarations: HashMap<Span, Declaration>,
    definitions: HashMap<DefId, Option<String>>,
}

impl TimerContracts {
    pub fn declare(&mut self, cx: &LateContext<'_>, node: HirId, attribute: &AttrItem) {
        let Some(contract) = parse(attribute) else {
            invalid(
                cx,
                node,
                attribute.span,
                "timer requires one kind and a nonempty reason, and retry also requires its \
                 setting",
            );
            return;
        };
        if !placement(cx.tcx.hir_node(node), contract) {
            invalid(
                cx,
                node,
                attribute.span,
                "timer belongs on one operation or its binding; timer(caller) belongs on a \
                 function",
            );
            return;
        }
        if let Some(previous) = self.by_node.insert(node, attribute.span)
            && previous != attribute.span
        {
            invalid(cx, node, attribute.span, "duplicate timer source contract");
        }
        // Lowering can attach the same written attribute to both a statement and its binding.
        self.declarations
            .entry(attribute.span)
            .or_insert_with(|| Declaration {
                interface: matches!(
                    cx.tcx.hir_node(node),
                    Node::TraitItem(TraitItem {
                        kind: TraitItemKind::Fn(_, TraitFn::Required(_)),
                        ..
                    })
                ),
                contract,
                node,
                operations: HashSet::new(),
            });
    }

    pub fn operation(
        &mut self,
        cx: &LateContext<'_>,
        expression: &Expr<'_>,
    ) -> Option<(&str, Span)> {
        let (definition, span) = resolved(cx, expression)?;
        self.definitions
            .entry(definition)
            .or_insert_with(|| operation(cx.tcx, definition))
            .as_deref()
            .map(|operation| (operation, span))
    }

    pub fn disposition(
        &mut self,
        cx: &LateContext<'_>,
        node: HirId,
        span: Span,
    ) -> TimerDisposition {
        for owner in std::iter::once(node).chain(cx.tcx.hir_parent_iter(node).map(|(id, _)| id)) {
            if let Some(attribute) = self.by_node.get(&owner)
                && let Some(declaration) = self.declarations.get_mut(attribute)
            {
                declaration.operations.insert(span);
                return match declaration.contract {
                    Contract::Kind(kind) => TimerDisposition::Declared { kind },
                    Contract::Caller => TimerDisposition::Delegated,
                };
            }
            if callable(cx.tcx.hir_node(owner)) {
                break;
            }
        }
        if let Some(id) = cx
            .tcx
            .lint_level_spec_at_node(UNDECLARED_TIMER, node)
            .lint_id()
            && let Some(reason) = cx
                .tcx
                .lint_expectations(())
                .iter()
                .find_map(|(key, entry)| (*key == id).then_some(entry.reason).flatten())
        {
            let reason = reason.as_str();
            if !reason
                .split_once("https://app.clickup.com/t/")
                .is_some_and(|(purpose, _)| !purpose.trim().is_empty())
                || nervix_lint_report::branch_repair_task(reason).is_none()
            {
                invalid(
                    cx,
                    node,
                    span,
                    "a timer expectation must name the ClickUp task that removes that wait",
                );
            }
            return TimerDisposition::Expected {
                reason: reason.to_owned(),
            };
        }
        TimerDisposition::Undeclared
    }

    pub fn finish(&self, cx: &LateContext<'_>) {
        for (&attribute, declaration) in &self.declarations {
            if !declaration.interface && declaration.operations.len() != 1 {
                invalid(
                    cx,
                    declaration.node,
                    attribute,
                    "a timer source contract must cover exactly one resolved timer operation",
                );
            }
        }
    }
}

fn invalid(cx: &LateContext<'_>, node: HirId, span: Span, message: &str) {
    cx.tcx.emit_node_span_lint(
        INVALID_CONTRACT,
        node,
        span,
        Message {
            message: message.into(),
        },
    );
}

fn parse(attribute: &AttrItem) -> Option<Contract> {
    let arguments = meta_items(attribute)?;
    let mut kind = None;
    let mut reason = None;
    let mut setting = None;
    for argument in &arguments {
        let item = argument.meta_item()?;
        let name = item.ident()?.name;
        let slot = match name.as_str() {
            "reason" => &mut reason,
            "setting" => &mut setting,
            _ if item.is_word() => {
                if kind.replace(name).is_some() {
                    return None;
                }
                continue;
            }
            _ => return None,
        };
        let value = item.value_str()?;
        if value.as_str().trim().is_empty() || slot.replace(value).is_some() {
            return None;
        }
    }
    reason?;
    match (kind?.as_str(), setting) {
        ("caller", None) => Some(Contract::Caller),
        ("silence", None) => Some(Contract::Kind(TimerKind::Silence)),
        ("deadline", None) => Some(Contract::Kind(TimerKind::Deadline)),
        ("cadence", None) => Some(Contract::Kind(TimerKind::Cadence)),
        ("measurement", None) => Some(Contract::Kind(TimerKind::Measurement)),
        ("outside", None) => Some(Contract::Kind(TimerKind::Outside)),
        ("pacing", None) => Some(Contract::Kind(TimerKind::Pacing)),
        ("retry", Some(_)) => Some(Contract::Kind(TimerKind::Retry)),
        _ => None,
    }
}

fn callable(node: Node<'_>) -> bool {
    matches!(
        node,
        Node::Item(Item {
            kind: ItemKind::Fn { .. },
            ..
        }) | Node::ImplItem(ImplItem {
            kind: ImplItemKind::Fn(..),
            ..
        }) | Node::TraitItem(TraitItem {
            kind: TraitItemKind::Fn(..),
            ..
        })
    )
}

fn placement(node: Node<'_>, contract: Contract) -> bool {
    match contract {
        Contract::Caller => callable(node),
        Contract::Kind(_) => matches!(node, Node::Expr(_) | Node::LetStmt(_) | Node::Stmt(_)),
    }
}

fn resolved(cx: &LateContext<'_>, expression: &Expr<'_>) -> Option<(DefId, Span)> {
    match expression.kind {
        ExprKind::MethodCall(segment, ..) => {
            let definition = cx
                .typeck_results()
                .type_dependent_def_id(expression.hir_id)?;
            Some((definition, segment.ident.span))
        }
        ExprKind::Call(function, _) => {
            let typeck = cx.typeck_results();
            if let ExprKind::Path(ref path) = function.kind
                && matches!(typeck.qpath_res(path, function.hir_id), Res::Local(_))
            {
                // A local function value is classified where it takes the timer reference.
                return None;
            }
            let ty::FnDef(definition, _) = *typeck.expr_ty(function).kind() else {
                return None;
            };
            Some((definition, function.span))
        }
        ExprKind::Path(ref path) => {
            let Res::Def(DefKind::Fn | DefKind::AssocFn, definition) =
                cx.typeck_results().qpath_res(path, expression.hir_id)
            else {
                return None;
            };
            if let Node::Expr(Expr {
                kind: ExprKind::Call(function, _),
                ..
            }) = cx.tcx.parent_hir_node(expression.hir_id)
                && function.hir_id == expression.hir_id
            {
                return None;
            }
            Some((definition, expression.span))
        }
        _ => None,
    }
}

fn caller_contract(tcx: TyCtxt<'_>, definition: DefId) -> bool {
    contract_attribute(tcx, definition, "timer")
        .and_then(parse)
        .is_some_and(|contract| matches!(contract, Contract::Caller))
}

fn operation(tcx: TyCtxt<'_>, definition: DefId) -> Option<String> {
    if !matches!(tcx.def_kind(definition), DefKind::Fn | DefKind::AssocFn) {
        return None;
    }
    if caller_contract(tcx, definition) {
        return Some(definition_path(tcx, definition));
    }
    if let Some(trait_method) = tcx
        .opt_associated_item(definition)
        .and_then(|item| item.trait_item_def_id())
        && caller_contract(tcx, trait_method)
    {
        return Some(definition_path(tcx, trait_method));
    }
    let name = tcx.opt_item_name(definition)?;
    let parent = tcx.opt_parent(definition)?;
    let owner = match tcx.inherent_impl_of_assoc(definition) {
        Some(implementation) => {
            let ty::Adt(owner, _) = tcx
                .type_of(implementation)
                .instantiate_identity()
                .skip_norm_wip()
                .kind()
            else {
                return None;
            };
            owner.did()
        }
        None => parent,
    };
    let family = rules::timer_family(&definition_path(tcx, owner), name.as_str())?;
    Some(format!("{family}::{name}"))
}
