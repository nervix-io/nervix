//! Repository tooling, outside the product layer order.
//! Owns: source contract validation, inheritance and supported compiler-visible call effects.
//! Depends on: HIR, definition metadata and generated report vocabulary.
//! Must not know: file-based classifications or whole-program runtime ownership.

use std::collections::BTreeMap;

use ahash::{HashMap, HashMapExt, HashSet, HashSetExt};
use meticulous::OptionExt as _;
use nervix_lint_report::{Context, ContractProblem, ReportError};
use rustc_ast::{MetaItemInner, MetaItemKind};
use rustc_attr_ir::{
    AttrArgs, AttrItem, Attribute, AttributeKind,
    lint::{LintCheck, LintCheckKind},
};
use rustc_errors::{Diag, Diagnostic};
use rustc_hir::{Expr, HirId, def::DefKind};
use rustc_lint::LateContext;
use rustc_lint_defs::{Lint, StableLintExpectationId, declare_tool_lint};
use rustc_middle::ty::{self, TyCtxt};
use rustc_span::{
    Span, Symbol,
    def_id::{DefId, LocalDefId},
};
use thin_vec::ThinVec;

declare_tool_lint! { pub nervix::SYNC_ACQUISITION, Deny, "recurring synchronization requires a bounded source contract", @report_in_external_macro = true }
declare_tool_lint! { pub nervix::LIFECYCLE_CALL, Deny, "recurring execution cannot enter a lifecycle-only contract", @report_in_external_macro = true }
declare_tool_lint! { pub nervix::UNKNOWN_EFFECT, Deny, "unknown synchronization or callback effects require a source contract", @report_in_external_macro = true }
declare_tool_lint! { pub nervix::INVALID_CONTRACT, Deny, "source contracts and narrow expectations must be valid", @report_in_external_macro = true }

pub struct Message {
    pub message: String,
}

impl<'a> Diagnostic<'a> for Message {
    fn into_diag(
        self,
        dcx: rustc_errors::DiagCtxtHandle<'a>,
        level: rustc_errors::Level,
    ) -> Diag<'a> {
        Diag::new(dcx, level, self.message)
    }
}

#[derive(Default)]
pub struct Flow {
    pub timers: crate::timers::TimerContracts,
    nodes: HashSet<LocalDefId>,
    edges: HashMap<LocalDefId, HashSet<LocalDefId>>,
    calls: Vec<Call>,
    acquisitions: Vec<Operation>,
    validated: HashSet<HirId>,
    diagnostics: Vec<(HirId, &'static Lint)>,
}

struct Call {
    owner: LocalDefId,
    target: Option<DefId>,
    node: HirId,
    span: Span,
    indirect: bool,
}

struct Operation {
    owner: LocalDefId,
    node: HirId,
    span: Span,
    finding: usize,
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct ExpectationKey {
    attribute: rustc_ast::AttrId,
    lint_index: u16,
}

#[derive(Eq, Hash, PartialEq)]
struct ExpectedLint {
    expectation: ExpectationKey,
    lint: String,
}

struct ReviewedOperations {
    expectation: StableLintExpectationId,
    operations: HashSet<HirId>,
}

type ExpectationCounts = HashMap<ExpectedLint, ReviewedOperations>;

/// The `nervix::<name>` source contract `definition` declares, if any.
///
/// Every contract lookup reads through here. An `extern` block holds no contract: placement
/// validation rejects one there, and crate metadata keeps no attributes for another crate's
/// block, so asking for them panics the compiler. A walk from a foreign item therefore goes on
/// to the module that holds its block.
pub fn contract_attribute<'tcx>(
    tcx: TyCtxt<'tcx>,
    definition: DefId,
    name: &str,
) -> Option<&'tcx AttrItem> {
    if tcx.def_kind(definition) == DefKind::ForeignMod {
        return None;
    }
    let path = [Symbol::intern("nervix"), Symbol::intern(name)];
    tcx.tool_attrs(definition, &path).next()
}

/// The tool attributes at `path` written on `node`, in written order. Built-in attributes are
/// parsed by the compiler and never match a tool path.
pub fn tool_attributes<'tcx>(
    tcx: TyCtxt<'tcx>,
    node: HirId,
    path: &[Symbol],
) -> Vec<&'tcx AttrItem> {
    let mut found = Vec::new();
    for attribute in tcx.hir_attrs(node) {
        if let Attribute::Tool { item, .. } = attribute
            && item.path.segments.iter().eq(path)
        {
            found.push(&**item);
        }
    }
    found
}

/// The meta items of a delimited tool attribute, such as `#[nervix::context(kind, reason = "")]`,
/// parsed from its tokens as the compiler parses an attribute's arguments.
pub fn meta_items(attribute: &AttrItem) -> Option<ThinVec<MetaItemInner>> {
    match &attribute.args {
        AttrArgs::Delimited(arguments) => MetaItemKind::list_from_tokens(arguments.tokens.clone()),
        AttrArgs::Empty | AttrArgs::Eq { .. } => None,
    }
}

/// The lint checks of every lint-level attribute written on `node`, flattened in written order.
/// The compiler lowers all of a node's `allow`, `expect`, `warn`, `deny` and `forbid` attributes
/// into this one list.
fn lint_checks<'tcx>(tcx: TyCtxt<'tcx>, node: HirId) -> &'tcx [LintCheck] {
    for attribute in tcx.hir_attrs(node) {
        if let Attribute::Parsed(AttributeKind::LintCheck(checks)) = attribute {
            return checks;
        }
    }
    &[]
}

/// One written lint-level attribute: the run of a node's lint checks that came from it.
struct LevelAttribute<'a> {
    kind: LintCheckKind,
    span: Span,
    reason: Option<Symbol>,
    checks: &'a [LintCheck],
}

/// The written lint-level attributes behind a node's flattened checks, in written order. The
/// checks of one attribute are contiguous and share its identity, level, reason and span.
fn level_attributes(checks: &[LintCheck]) -> Vec<LevelAttribute<'_>> {
    let mut attributes = Vec::new();
    for written in checks.chunk_by(|left, right| left.attr_id.attr_id == right.attr_id.attr_id) {
        let first = written
            .first()
            .assured("chunk_by yields only non-empty runs");
        attributes.push(LevelAttribute {
            kind: first.kind,
            span: first.attr_span,
            reason: first.reason,
            checks: written,
        });
    }
    attributes
}

/// Narrowest metadata contract wins. Parent contracts supply defaults for their definitions;
/// call reachability can make a helper recurring even when its inherited default is cold.
pub fn context(tcx: TyCtxt<'_>, mut definition: DefId) -> Option<Context> {
    loop {
        if let Some(attribute) = contract_attribute(tcx, definition, "context") {
            return parse_context(attribute).ok();
        }
        if let Some(value) = binding_context(tcx, definition) {
            return Some(value);
        }
        // An implementation inherits a trait's method contract before its module default.
        if let Some(item) = tcx.opt_associated_item(definition)
            && let Some(trait_item) = item.trait_item_def_id()
            && let Some(value) = context(tcx, trait_item)
        {
            return Some(value);
        }
        if matches!(tcx.def_kind(definition), DefKind::Impl { .. })
            && let ty::Adt(adt, _) = tcx
                .type_of(definition)
                .instantiate_identity()
                .skip_norm_wip()
                .kind()
            && let Some(attribute) = contract_attribute(tcx, adt.did(), "context")
        {
            return parse_context(attribute).ok();
        }
        // Derives implement data operations, not the module's task entry contract. An explicit
        // type or method contract above still applies; acquisitions remain independently checked.
        if matches!(tcx.def_kind(definition), DefKind::Impl { .. })
            && tcx.is_automatically_derived(definition)
        {
            return None;
        }
        definition = tcx.opt_parent(definition)?;
    }
}

/// The declared contract, or recurring reachability from a recurring caller.
pub fn effective_context(
    tcx: TyCtxt<'_>,
    owner: LocalDefId,
    recurring: &HashSet<LocalDefId>,
) -> Option<Context> {
    let declared = context(tcx, owner.to_def_id());
    if recurring.contains(&owner) && !declared.as_ref().is_some_and(Context::is_recurring) {
        return Some(Context::Recurring {
            reason: "reachable from a recurring source contract".into(),
        });
    }
    declared
}

/// Module/crate frequency defaults seed analysis; a supported local caller can refine them.
/// A callable, trait, impl or type's lifecycle contract is an installation boundary instead.
fn lifecycle_boundary(tcx: TyCtxt<'_>, mut definition: DefId) -> bool {
    if !definition.is_local() {
        return context(tcx, definition).is_some_and(|value| value.is_lifecycle());
    }
    loop {
        if matches!(tcx.def_kind(definition), DefKind::Mod) {
            return false;
        }
        if let Some(attribute) = contract_attribute(tcx, definition, "context") {
            return parse_context(attribute).is_ok_and(|value| value.is_lifecycle());
        }
        if let Some(value) = binding_context(tcx, definition) {
            return value.is_lifecycle();
        }
        if let Some(item) = tcx.opt_associated_item(definition)
            && let Some(trait_item) = item.trait_item_def_id()
            && lifecycle_boundary(tcx, trait_item)
        {
            return true;
        }
        if matches!(tcx.def_kind(definition), DefKind::Impl { .. })
            && let ty::Adt(adt, _) = tcx
                .type_of(definition)
                .instantiate_identity()
                .skip_norm_wip()
                .kind()
            && let Some(attribute) = contract_attribute(tcx, adt.did(), "context")
        {
            return parse_context(attribute).is_ok_and(|value| value.is_lifecycle());
        }
        let Some(parent) = tcx.opt_parent(definition) else {
            return false;
        };
        definition = parent;
    }
}

/// Dynamic or generic dispatch needs a callable/trait/type contract, not an inherited cold
/// module default. Local concrete bodies are followed independently by the call graph.
pub fn has_callee_contract(tcx: TyCtxt<'_>, mut definition: DefId) -> bool {
    loop {
        if matches!(tcx.def_kind(definition), DefKind::Mod) {
            return false;
        }
        if contract_attribute(tcx, definition, "context").is_some() {
            return true;
        }
        if let Some(item) = tcx.opt_associated_item(definition)
            && let Some(trait_item) = item.trait_item_def_id()
            && has_callee_contract(tcx, trait_item)
        {
            return true;
        }
        let Some(parent) = tcx.opt_parent(definition) else {
            return false;
        };
        definition = parent;
    }
}

/// Whether `attribute` is the `nervix::<name>` source contract.
fn is_contract(attribute: &AttrItem, name: &str) -> bool {
    matches!(&*attribute.path.segments, [tool, contract]
        if tool.as_str() == "nervix" && contract.as_str() == name)
}

fn validate_context(cx: &LateContext<'_>, node: HirId, placement: bool, attribute: &AttrItem) {
    let anonymous_body =
        binding(cx.tcx.hir_node(node)).is_some_and(|local| local.init.is_some_and(owns_one_body));
    let problem = if !placement && !anonymous_body {
        Some(
            "context belongs on a function, closure, trait, type, impl, module, crate or binding \
             owning one anonymous body"
                .into(),
        )
    } else {
        parse_context(attribute)
            .err()
            .map(|error| error.current_context().to_string())
    };
    if let Some(message) = problem {
        cx.tcx
            .emit_node_span_lint(INVALID_CONTRACT, node, attribute.span, Message { message });
    }
    if let rustc_hir::Node::ImplItem(implementation) = cx.tcx.hir_node(node)
        && let Some(item) = cx
            .tcx
            .opt_associated_item(implementation.owner_id.to_def_id())
        && let Some(trait_item) = item.trait_item_def_id()
        && parse_context(attribute).is_ok_and(|value| !value.is_recurring())
        && context(cx.tcx, trait_item).is_some_and(|value| value.is_recurring())
    {
        cx.tcx.emit_node_span_lint(
            INVALID_CONTRACT,
            node,
            attribute.span,
            Message {
                message: "an implementation cannot weaken its recurring trait method to a \
                          non-recurring context"
                    .into(),
            },
        );
    }
}

fn validate_dispatch(cx: &LateContext<'_>, node: HirId, attribute: &AttrItem) {
    let arguments = meta_items(attribute);
    let valid = arguments.as_ref().is_some_and(|items| {
        items.len() == 1
            && items[0].meta_item().is_some_and(|item| {
                item.has_name(Symbol::intern("reason"))
                    && item
                        .value_str()
                        .is_some_and(|reason| !reason.as_str().trim().is_empty())
            })
    });
    let callable = matches!(
        cx.tcx.hir_node(node),
        rustc_hir::Node::Expr(rustc_hir::Expr {
            kind: rustc_hir::ExprKind::Closure(..),
            ..
        }) | rustc_hir::Node::Item(rustc_hir::Item {
            kind: rustc_hir::ItemKind::Fn { .. },
            ..
        }) | rustc_hir::Node::ImplItem(rustc_hir::ImplItem {
            kind: rustc_hir::ImplItemKind::Fn(..),
            ..
        }) | rustc_hir::Node::TraitItem(rustc_hir::TraitItem {
            kind: rustc_hir::TraitItemKind::Fn(..),
            ..
        })
    );
    if !callable || !valid {
        cx.tcx.emit_node_span_lint(
            INVALID_CONTRACT,
            node,
            attribute.span,
            Message {
                message: "dispatch requires a reason on its owning function or closure".into(),
            },
        );
    }
}

/// A Nervix exception is a reason-bearing `expect` on one operation or declaration. Lint levels
/// for other tools and for the compiler's own lints are not governed, except `warnings`, which
/// would cap every Nervix diagnostic.
fn validate_level(cx: &LateContext<'_>, node: HirId, written: &LevelAttribute<'_>) {
    let allow = match written.kind {
        LintCheckKind::Allow => true,
        LintCheckKind::Expect => false,
        LintCheckKind::Warn => {
            if written.checks.iter().any(|check| {
                let lint = &check.lint_name;
                match lint.tool {
                    Some(tool) => {
                        tool.as_str() == "nervix" && lint.name.as_str() == "undeclared_timer"
                    }
                    None => matches!(lint.name.as_str(), "warnings" | "nervix"),
                }
            }) {
                cx.tcx.emit_node_span_lint(
                    INVALID_CONTRACT,
                    node,
                    written.span,
                    Message {
                        message: "a source lint level cannot downgrade an undeclared timer".into(),
                    },
                );
            }
            return;
        }
        LintCheckKind::Deny | LintCheckKind::Forbid => return,
    };
    let mut warnings = false;
    let mut governed = false;
    let mut only_branch_inversion = true;
    let mut only_hidden_tunable = true;
    for check in written.checks {
        let name = check.lint_name.name.as_str();
        match check.lint_name.tool {
            Some(tool) => {
                let nervix = tool.as_str() == "nervix";
                governed |= nervix;
                only_branch_inversion &= nervix && name == "branch_inversion";
                only_hidden_tunable &= nervix && name == "hidden_tunable";
            }
            None => {
                warnings |= name == "warnings";
                governed |= name == "nervix";
                only_branch_inversion = false;
                only_hidden_tunable = false;
            }
        }
    }
    if !warnings && !governed {
        return;
    }
    let reason = match written.reason {
        Some(reason) => !reason.as_str().trim().is_empty(),
        None => false,
    };
    // A normal expect records at least one occurrence, not its exact cardinality. Restrict it
    // to an operation expression or its binding so unrelated new operations cannot inherit a
    // function/module-wide suppression.
    let branch_declaration =
        matches!(cx.tcx.hir_node(node), rustc_hir::Node::Field(_)) && only_branch_inversion;
    // A retained hidden tunable is one constant declaration, named with its debt.
    let tunable_declaration = matches!(
        cx.tcx.hir_node(node),
        rustc_hir::Node::Item(rustc_hir::Item {
            kind: rustc_hir::ItemKind::Const(..),
            ..
        }) | rustc_hir::Node::ImplItem(rustc_hir::ImplItem {
            kind: rustc_hir::ImplItemKind::Const(..),
            ..
        }) | rustc_hir::Node::TraitItem(rustc_hir::TraitItem {
            kind: rustc_hir::TraitItemKind::Const(..),
            ..
        })
    ) && only_hidden_tunable;
    let narrow = branch_declaration
        || tunable_declaration
        || matches!(
            cx.tcx.hir_node(node),
            rustc_hir::Node::Expr(_) | rustc_hir::Node::LetStmt(_) | rustc_hir::Node::Stmt(_)
        );
    if allow || warnings || !reason || !narrow {
        cx.tcx.emit_node_span_lint(
            INVALID_CONTRACT,
            node,
            written.span,
            Message {
                message: "Nervix exceptions require a reason-bearing expect on one operation or \
                          declaration; blanket suppression is forbidden"
                    .into(),
            },
        );
    }
}

fn parse_context(attribute: &AttrItem) -> Result<Context, error_stack::Report<ReportError>> {
    let invalid = |problem| error_stack::Report::new(ReportError::InvalidContract { problem });
    let Some(arguments) = meta_items(attribute) else {
        return Err(invalid(ContractProblem::MissingArguments));
    };
    let mut kind = None;
    let mut values = BTreeMap::new();
    for argument in &arguments {
        let Some(item) = argument.meta_item() else {
            return Err(invalid(ContractProblem::UnnamedArgument));
        };
        let Some(name) = item.ident() else {
            return Err(invalid(ContractProblem::QualifiedArgument));
        };
        if item.is_word() {
            if kind.replace(name.name.to_string()).is_some() {
                return Err(invalid(ContractProblem::MultipleKinds));
            }
        } else {
            let Some(value) = item.value_str() else {
                return Err(invalid(ContractProblem::NonStringValue {
                    argument: name.name.to_string(),
                }));
            };
            if values
                .insert(name.name.to_string(), value.to_string())
                .is_some()
            {
                return Err(invalid(ContractProblem::DuplicateArgument {
                    argument: name.name.to_string(),
                }));
            }
        }
    }
    let Some(kind) = kind else {
        return Err(invalid(ContractProblem::MissingKind));
    };
    let Some(reason) = values.remove("reason") else {
        return Err(invalid(ContractProblem::MissingReason));
    };
    let key = values.remove("key");
    let bound = values.remove("bound");
    if let Some((argument, _)) = values.first_key_value() {
        return Err(invalid(ContractProblem::UnknownArgument {
            argument: argument.clone(),
        }));
    }
    Context::from_parts(&kind, reason, key, bound)
}

impl Flow {
    pub fn diagnostic(
        &mut self,
        cx: &LateContext<'_>,
        node: HirId,
        span: Span,
        lint: &'static Lint,
        message: String,
    ) {
        self.diagnostics.push((node, lint));
        cx.tcx
            .emit_node_span_lint(lint, node, span, Message { message });
    }

    pub fn validate(&mut self, cx: &LateContext<'_>, node: HirId, placement: bool) {
        if !self.validated.insert(node) {
            return;
        }
        let mut contexts = 0;
        let mut dispatches = 0;
        for attribute in cx.tcx.hir_attrs(node) {
            match attribute {
                Attribute::Tool { item, .. } => {
                    let path = &item.path.segments;
                    if path.first().is_some_and(|name| name.as_str() == "nervix")
                        && (path.len() != 2
                            || !matches!(
                                path[1].as_str(),
                                "context"
                                    | "dispatch"
                                    | "error_boundary"
                                    | "panic_boundary"
                                    | "layer"
                                    | "value"
                                    | "identity"
                                    | "state"
                                    | "input"
                                    | "connector"
                                    | "constant"
                                    | "host_service"
                                    | "host_services"
                                    | "timer"
                            ))
                    {
                        cx.tcx.emit_node_span_lint(
                            INVALID_CONTRACT,
                            node,
                            item.span,
                            Message {
                                message: "unknown Nervix source annotation; use an execution, \
                                          error or architectural contract"
                                    .into(),
                            },
                        );
                    }
                    if path.first().is_some_and(|name| name.as_str() == "nervix")
                        && path.get(1).is_some_and(|name| {
                            matches!(
                                name.as_str(),
                                "layer"
                                    | "value"
                                    | "identity"
                                    | "state"
                                    | "input"
                                    | "connector"
                                    | "constant"
                                    | "host_service"
                                    | "host_services"
                            )
                        })
                    {
                        crate::architecture::validate(cx, node, item);
                    }
                    if is_contract(item, "error_boundary") {
                        crate::errors::validate_boundary(cx, node, item);
                    }
                    if is_contract(item, "panic_boundary") {
                        crate::panics::validate_boundary(cx, node, item);
                    }
                    if is_contract(item, "timer") {
                        self.timers.declare(cx, node, item);
                    }
                    if is_contract(item, "context") {
                        contexts += 1;
                        validate_context(cx, node, placement, item);
                    }
                    if is_contract(item, "dispatch") {
                        dispatches += 1;
                        validate_dispatch(cx, node, item);
                    }
                }
                Attribute::Parsed(AttributeKind::LintCheck(checks)) => {
                    for written in level_attributes(checks) {
                        validate_level(cx, node, &written);
                    }
                }
                Attribute::Parsed(_) | Attribute::DeriveHelper(_) => {}
            }
        }
        if contexts > 1 {
            cx.tcx.emit_node_span_lint(
                INVALID_CONTRACT,
                node,
                cx.tcx.hir_span(node),
                Message {
                    message: "conflicting context contracts on the same owner".into(),
                },
            );
        }
        if dispatches > 1 {
            cx.tcx.emit_node_span_lint(
                INVALID_CONTRACT,
                node,
                cx.tcx.hir_span(node),
                Message {
                    message: "conflicting dispatch contracts on the same owner".into(),
                },
            );
        }
    }

    pub fn body(&mut self, cx: &LateContext<'_>, body: &rustc_hir::Body<'_>) {
        let owner = cx.tcx.hir_body_owner_def_id(body.id());
        for parameter in body.params {
            self.validate(cx, parameter.hir_id, false);
        }
        self.nodes.insert(owner);
        let kind = cx.tcx.def_kind(owner);
        if matches!(kind, DefKind::Closure | DefKind::SyntheticCoroutineBody)
            && let Some(parent) = cx
                .tcx
                .opt_parent(owner.to_def_id())
                .and_then(DefId::as_local)
        {
            self.edges.entry(parent).or_default().insert(owner);
        }
    }

    pub fn call(
        &mut self,
        cx: &LateContext<'_>,
        expression: &Expr<'_>,
        target: Option<DefId>,
        indirect: bool,
        authored: bool,
    ) {
        if target.is_some_and(|target| {
            !matches!(
                cx.tcx.def_kind(target),
                DefKind::Fn | DefKind::AssocFn | DefKind::Closure
            )
        }) {
            return;
        }
        let owner = cx.tcx.hir_enclosing_body_owner(expression.hir_id);
        self.nodes.insert(owner);
        if let Some(local) = target.and_then(DefId::as_local) {
            self.edges.entry(owner).or_default().insert(local);
        }
        if !authored || expression.span.desugaring_kind() == Some(rustc_span::DesugaringKind::Await)
        {
            return;
        }
        self.calls.push(Call {
            owner,
            target,
            node: expression.hir_id,
            span: expression.span,
            indirect,
        });
    }

    pub fn acquisition(
        &mut self,
        cx: &LateContext<'_>,
        expression: &Expr<'_>,
        span: Span,
        finding: usize,
    ) {
        let owner = cx.tcx.hir_enclosing_body_owner(expression.hir_id);
        self.nodes.insert(owner);
        self.acquisitions.push(Operation {
            owner,
            node: expression.hir_id,
            span,
            finding,
        });
    }

    pub fn nodes(&self) -> impl Iterator<Item = LocalDefId> + '_ {
        self.nodes.iter().copied()
    }

    /// Local bodies whose supported calls resolve to `target`.
    pub fn callers(&self, target: LocalDefId) -> usize {
        let mut count = 0;
        for callees in self.edges.values() {
            if callees.contains(&target) {
                count += 1;
            }
        }
        count
    }

    pub fn callees(&self, owner: LocalDefId) -> impl Iterator<Item = LocalDefId> + '_ {
        self.edges.get(&owner).into_iter().flatten().copied()
    }

    pub fn recurring_owners(&self, tcx: TyCtxt<'_>) -> HashSet<LocalDefId> {
        let mut recurring = HashSet::new();
        for owner in &self.nodes {
            if context(tcx, owner.to_def_id()).is_some_and(|value| value.is_recurring()) {
                recurring.insert(*owner);
            }
        }
        // Finite local call graph, revisited for this compilation. Unannotated helpers and
        // closure bodies inherit the hottest supported caller rather than a stored review.
        loop {
            let mut changed = false;
            for (caller, callees) in &self.edges {
                if recurring.contains(caller) {
                    for callee in callees {
                        // A lifecycle contract is an explicit call boundary. Diagnose its caller
                        // below; do not also reclassify the installation's internal operations.
                        if !lifecycle_boundary(tcx, callee.to_def_id()) {
                            changed |= recurring.insert(*callee);
                        }
                    }
                }
            }
            if !changed {
                break;
            }
        }
        recurring
    }

    pub fn finish(&self, cx: &LateContext<'_>, findings: &mut [nervix_lint_report::Finding]) {
        let recurring = self.recurring_owners(cx.tcx);
        let mut expectations = HashMap::new();
        for &(node, lint) in &self.diagnostics {
            self.count_expectation(cx, &mut expectations, node, lint);
        }
        for operation in &self.acquisitions {
            let actual = effective_context(cx.tcx, operation.owner, &recurring);
            let finding = &mut findings[operation.finding];
            finding.context = actual.clone();
            match actual {
                Some(value) if !value.permits_acquisition() => {
                    self.count_expectation(cx, &mut expectations, operation.node, SYNC_ACQUISITION);
                    cx.tcx.emit_node_span_lint(
                        SYNC_ACQUISITION,
                        operation.node,
                        operation.span,
                        Message {
                            message: format!(
                                "recurring {}::{} acquires synchronization; retain the resolved \
                                 handle or document its bounded protocol",
                                finding.receiver, finding.operation
                            ),
                        },
                    );
                }
                None => {
                    self.count_expectation(cx, &mut expectations, operation.node, UNKNOWN_EFFECT);
                    cx.tcx.emit_node_span_lint(
                        UNKNOWN_EFFECT,
                        operation.node,
                        operation.span,
                        Message {
                            message: "synchronization owner has no execution contract; declare \
                                      its actual caller frequency"
                                .into(),
                        },
                    );
                }
                _ => {}
            }
        }
        for call in &self.calls {
            if !recurring.contains(&call.owner) {
                continue;
            }
            if let Some(target) = call.target
                && lifecycle_boundary(cx.tcx, target)
            {
                self.count_expectation(cx, &mut expectations, call.node, LIFECYCLE_CALL);
                cx.tcx.emit_node_span_lint(
                    LIFECYCLE_CALL,
                    call.node,
                    call.span,
                    Message {
                        message: format!(
                            "recurring caller enters lifecycle-only {}; retain its installed \
                             result before recurring execution",
                            cx.tcx.def_path_str(target)
                        ),
                    },
                );
            }
            if call.indirect && !self.has_dispatch(cx.tcx, call.owner) {
                self.count_expectation(cx, &mut expectations, call.node, UNKNOWN_EFFECT);
                cx.tcx.emit_node_span_lint(
                    UNKNOWN_EFFECT,
                    call.node,
                    call.span,
                    Message {
                        message: format!(
                            "indirect dispatch in {} has unknown effects; put a context on its \
                             trait/callee or a reason-bearing dispatch contract on its owner",
                            cx.tcx.def_path_str(call.owner)
                        ),
                    },
                );
            }
        }
        let fulfilled: HashSet<_> = expectations
            .keys()
            .map(|expected| expected.expectation)
            .collect();
        for (expectation, contract) in cx.tcx.lint_expectations(()) {
            if contract.lint_tool == Some(Symbol::intern("nervix"))
                && !fulfilled.contains(&expectation_key(cx.tcx, *expectation))
            {
                // Rust's builtin unfulfilled lint omits external macro expansions. Nervix
                // operation macros carry the same obligation, including when their body changes.
                cx.tcx.emit_node_span_lint(
                    INVALID_CONTRACT,
                    expectation.hir_id,
                    contract.emission_span,
                    Message {
                        message: "Nervix expectation is unfulfilled; remove the expectation or \
                                  restore its reviewed operation"
                            .into(),
                    },
                );
            }
        }
        for (expected, reviewed) in expectations {
            if reviewed.operations.len() > 1 {
                cx.tcx.emit_node_span_lint(
                    INVALID_CONTRACT,
                    reviewed.expectation.hir_id,
                    cx.tcx.hir_span(reviewed.expectation.hir_id),
                    Message {
                        message: format!(
                            "expect({}) covers {} distinct operations; attach an expectation to \
                             each reviewed operation",
                            expected.lint,
                            reviewed.operations.len()
                        ),
                    },
                );
            }
        }
    }

    fn count_expectation(
        &self,
        cx: &LateContext<'_>,
        counts: &mut ExpectationCounts,
        node: HirId,
        lint: &'static Lint,
    ) {
        // Ask Rust's effective lint level: macro expansion and HIR lowering can place the
        // expectation outside the syntactic ancestor list. Its compiler ID is authoritative.
        if let Some(expectation) = cx.tcx.lint_level_spec_at_node(lint, node).lint_id() {
            counts
                .entry(ExpectedLint {
                    expectation: expectation_key(cx.tcx, expectation),
                    lint: lint.name_lower(),
                })
                .or_insert_with(|| ReviewedOperations {
                    expectation,
                    operations: HashSet::new(),
                })
                .operations
                .insert(node);
        }
    }

    fn has_dispatch(&self, tcx: TyCtxt<'_>, owner: LocalDefId) -> bool {
        let mut definition = owner.to_def_id();
        loop {
            if contract_attribute(tcx, definition, "dispatch").is_some() {
                return true;
            }
            if let Some(item) = tcx.opt_associated_item(definition)
                && let Some(trait_item) = item.trait_item_def_id()
                && contract_attribute(tcx, trait_item, "dispatch").is_some()
            {
                return true;
            }
            if !matches!(
                tcx.def_kind(definition),
                DefKind::Closure | DefKind::SyntheticCoroutineBody
            ) {
                return false;
            }
            let Some(parent) = tcx.opt_parent(definition) else {
                return false;
            };
            definition = parent;
        }
    }
}

fn expectation_key(tcx: TyCtxt<'_>, expectation: StableLintExpectationId) -> ExpectationKey {
    // Like rustc's expectation check, canonicalize copied HIR attributes from one expansion: the
    // expectation indexes its node's flattened lint checks, and each check keeps the identity of
    // the attribute it was written in.
    let check = lint_checks(tcx, expectation.hir_id)
        .get(usize::from(expectation.lint_index))
        .assured("a stable expectation indexes the lint checks of the node it names");
    ExpectationKey {
        attribute: check.attr_id.attr_id,
        lint_index: expectation.lint_index,
    }
}

fn binding_context(tcx: TyCtxt<'_>, definition: DefId) -> Option<Context> {
    if !matches!(
        tcx.def_kind(definition),
        DefKind::Closure | DefKind::SyntheticCoroutineBody
    ) {
        return None;
    }
    let local = definition.as_local()?;
    let path = [Symbol::intern("nervix"), Symbol::intern("context")];
    for (parent, node) in tcx.hir_parent_iter(tcx.local_def_id_to_hir_id(local)) {
        if binding(node).is_some() {
            let attribute = tool_attributes(tcx, parent, &path).first().copied()?;
            return parse_context(attribute).ok();
        }
        if matches!(
            node,
            rustc_hir::Node::Item(_) | rustc_hir::Node::ImplItem(_) | rustc_hir::Node::TraitItem(_)
        ) {
            break;
        }
    }
    None
}

fn binding(node: rustc_hir::Node<'_>) -> Option<&rustc_hir::LetStmt<'_>> {
    match node {
        rustc_hir::Node::LetStmt(local) => Some(local),
        rustc_hir::Node::Stmt(rustc_hir::Stmt {
            kind: rustc_hir::StmtKind::Let(local),
            ..
        }) => Some(local),
        _ => None,
    }
}

fn owns_one_body(expression: &Expr<'_>) -> bool {
    struct Bodies(usize);
    impl<'hir> rustc_hir::intravisit::Visitor<'hir> for Bodies {
        fn visit_expr(&mut self, expression: &'hir Expr<'hir>) {
            if matches!(expression.kind, rustc_hir::ExprKind::Closure(..)) {
                self.0 += 1;
            } else {
                rustc_hir::intravisit::walk_expr(self, expression);
            }
        }
    }
    let mut bodies = Bodies(0);
    rustc_hir::intravisit::Visitor::visit_expr(&mut bodies, expression);
    bodies.0 == 1
}
