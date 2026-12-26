use cubenativeutils::CubeError;
use itertools::Itertools;

use crate::planner::{Case, CubeId, CubeRef, MemberId, SqlCall};

use super::common::CompiledMemberPath;
use super::deps::{self, DepVisitor, DepVisitorMut, SymbolDeps};
use super::{
    DimensionSymbol, MeasureSymbol, MemberExpressionSymbol, RefSymbol, TimeDimensionSymbol,
};
use std::fmt::Debug;
use std::ops::ControlFlow;
use std::rc::Rc;

/// First-class business object of the planner: the atomic unit of
/// query planning, identifying one thing the query can select, filter,
/// group or order by. The same `MemberSymbol` value carries through
/// every layer — logical planning, physical-plan construction and SQL
/// rendering.
///
/// A symbol is either bound to the data model — `Dimension` / `Measure`
/// declared on a cube — or derived at query time: `TimeDimension`
/// (a dimension at a chosen granularity and date range) or
/// `MemberExpression` (synthetic, built from a SQL expression or a
/// patched symbol). `Ref` is a member with an identity of its own whose
/// value is another member's (a view member). Identity is `full_name` +
/// variant.
///
/// Indivisible: renders as a single SQL expression. A symbol may depend
/// on other symbols (`get_dependencies`); whether those deps are
/// inlined or pushed into a CTE / subquery is a physical-plan decision.
///
/// Matches over the variants list every variant, with no `_ =>` arm, so
/// that a new variant fails to compile wherever a decision depends on it.
#[derive(Clone)]
pub enum MemberSymbol {
    Dimension(Rc<DimensionSymbol>),
    TimeDimension(Rc<TimeDimensionSymbol>),
    Measure(Rc<MeasureSymbol>),
    MemberExpression(Rc<MemberExpressionSymbol>),
    Ref(Rc<RefSymbol>),
}

impl Debug for MemberSymbol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Dimension(_) => f.debug_tuple("Dimension").field(&self.full_name()).finish(),
            Self::TimeDimension(_) => f
                .debug_tuple("TimeDimension")
                .field(&self.full_name())
                .finish(),
            Self::Measure(_) => f.debug_tuple("Measure").field(&self.full_name()).finish(),
            Self::MemberExpression(_) => f
                .debug_tuple("MemberExpression")
                .field(&self.full_name())
                .finish(),
            Self::Ref(_) => f.debug_tuple("Ref").field(&self.full_name()).finish(),
        }
    }
}

/// Member identity: two symbols are equal when they refer to the same
/// data-model member (same `full_name`) as the same variant. The
/// symbol *content* does not participate — derived forms of a member
/// (a time shift, a state aggregation, a stripped join prefix) compare
/// equal to the original. Do not use this equality to distinguish
/// forms; it answers "the same member?", not "the same symbol?".
impl PartialEq for MemberSymbol {
    fn eq(&self, other: &Self) -> bool {
        self.id() == other.id() && std::mem::discriminant(self) == std::mem::discriminant(other)
    }
}

impl MemberSymbol {
    pub fn new_measure(symbol: Rc<MeasureSymbol>) -> Rc<Self> {
        Rc::new(Self::Measure(symbol))
    }

    pub fn new_dimension(symbol: Rc<DimensionSymbol>) -> Rc<Self> {
        Rc::new(Self::Dimension(symbol))
    }

    pub fn new_member_expression(symbol: Rc<MemberExpressionSymbol>) -> Rc<Self> {
        Rc::new(Self::MemberExpression(symbol))
    }

    pub fn new_time_dimension(symbol: Rc<TimeDimensionSymbol>) -> Rc<Self> {
        Rc::new(Self::TimeDimension(symbol))
    }

    pub fn new_ref(symbol: Rc<RefSymbol>) -> Rc<Self> {
        Rc::new(Self::Ref(symbol))
    }

    /// A symbol that reads `origin` from `name` of `source` instead of
    /// computing it.
    pub fn new_column_ref(
        origin: &Rc<MemberSymbol>,
        source: Option<String>,
        name: String,
    ) -> Rc<Self> {
        Self::new_ref(RefSymbol::new_column(origin, source, name))
    }

    /// A symbol that renders `origin` as the string literal `value`.
    pub fn new_literal_ref(origin: &Rc<MemberSymbol>, value: String) -> Rc<Self> {
        Self::new_ref(RefSymbol::new_literal(origin, value))
    }

    /// True for a column or literal reference, which is never substituted again.
    pub fn is_terminal_ref(&self) -> bool {
        matches!(self, Self::Ref(r) if r.is_terminal())
    }

    pub fn compiled_path(&self) -> &CompiledMemberPath {
        match self {
            Self::Dimension(d) => d.compiled_path(),
            Self::TimeDimension(d) => d.compiled_path(),
            Self::Measure(m) => m.compiled_path(),
            Self::MemberExpression(e) => e.compiled_path(),
            Self::Ref(r) => r.compiled_path(),
        }
    }

    /// Full unique identifier of the symbol: cube path, member name
    /// and any suffix that distinguishes one symbol from another.
    pub fn full_name(&self) -> String {
        self.compiled_path().full_name().clone()
    }

    pub fn id(&self) -> &MemberId {
        self.compiled_path().id()
    }

    /// Optional SQL expression that wraps the rendered member output to
    /// mask its value (data hiding / column-level masking).
    pub fn mask_sql(&self) -> Option<&Rc<SqlCall>> {
        match self {
            Self::Dimension(d) => d.mask_sql().as_ref(),
            Self::TimeDimension(td) => td.base_symbol().mask_sql(),
            Self::Measure(m) => m.mask_sql().as_ref(),
            Self::Ref(r) => r.mask_sql().as_ref(),
            Self::MemberExpression(_) => None,
        }
    }

    pub fn alias(&self) -> String {
        self.compiled_path().alias().clone()
    }

    /// The name of the member's column in a pre-aggregation table: its alias with no
    /// override asked for it, as the query that built the table asked for none
    pub fn canonical_alias(&self) -> String {
        self.compiled_path().canonical_alias().clone()
    }

    pub fn name(&self) -> String {
        self.compiled_path().name().clone()
    }

    pub fn cube_id(&self) -> CubeId {
        self.compiled_path().cube_id().clone()
    }

    pub fn path(&self) -> &Vec<CubeId> {
        self.compiled_path().path()
    }

    /// Join-path metadata proxied from the owning cube definition.
    pub fn join_map(&self) -> &Option<Vec<Vec<String>>> {
        self.compiled_path().join_map()
    }

    pub fn is_multi_stage(&self) -> bool {
        match self {
            Self::Dimension(d) => d.is_multi_stage(),
            Self::TimeDimension(d) => d.is_multi_stage(),
            Self::Measure(m) => m.is_multi_stage(),
            Self::Ref(r) => r.target_member().is_some_and(|t| t.is_multi_stage()),
            Self::MemberExpression(_) => false,
        }
    }

    /// Case-expression body, if the member is declared via `case:`.
    pub fn case(&self) -> Option<&Case> {
        match self {
            MemberSymbol::Dimension(dimension_symbol) => dimension_symbol.case(),
            MemberSymbol::Measure(measure_symbol) => measure_symbol.case(),
            MemberSymbol::TimeDimension(time_dimension_symbol) => {
                time_dimension_symbol.base_symbol().case()
            }
            MemberSymbol::MemberExpression(_) | MemberSymbol::Ref(_) => None,
        }
    }

    /// A `Ref` answers for its target.
    pub fn is_measure(&self) -> bool {
        match self {
            Self::Measure(_) => true,
            Self::Ref(r) => r.target_member().is_some_and(|t| t.is_measure()),
            Self::Dimension(_) | Self::TimeDimension(_) | Self::MemberExpression(_) => false,
        }
    }

    /// True for both `Dimension` and `TimeDimension`. A `Ref` answers for
    /// its target.
    pub fn is_dimension(&self) -> bool {
        match self {
            Self::Dimension(_) | Self::TimeDimension(_) => true,
            Self::Ref(r) => r.target_member().is_some_and(|t| t.is_dimension()),
            Self::Measure(_) | Self::MemberExpression(_) => false,
        }
    }

    /// Applies `f` to this symbol, then recurses into the dependencies of
    /// the result returned by `f` — not of the original symbol.
    pub fn apply_recursive<F: Fn(&Rc<MemberSymbol>) -> Result<Rc<MemberSymbol>, CubeError>>(
        self: &Rc<Self>,
        f: &F,
    ) -> Result<Rc<MemberSymbol>, CubeError> {
        deps::apply_recursive(self, f)
    }

    pub fn get_dependencies(&self) -> Vec<Rc<MemberSymbol>> {
        deps::collect_deps(self)
    }

    pub fn get_cube_refs(&self) -> Vec<CubeRef> {
        deps::collect_cube_refs(self)
    }

    /// True if the symbol is a transparent alias for another member, with
    /// no calculation of its own.
    pub fn is_reference(&self) -> bool {
        match self {
            Self::Dimension(d) => d.is_reference(),
            Self::TimeDimension(d) => d.is_reference(),
            Self::Measure(m) => m.is_reference(),
            Self::MemberExpression(e) => e.is_reference(),
            Self::Ref(_) => true,
        }
    }

    /// True for a member expression built from dimensions alone, with no
    /// measure to aggregate.
    pub fn is_dimension_only_expression(&self) -> Result<bool, CubeError> {
        match self {
            Self::MemberExpression(e) => Ok(e
                .clone()
                .cube_names_if_dimension_only_expression()?
                .is_some()),
            _ => Ok(false),
        }
    }

    /// The member this one references, or `None` if it is not a reference.
    pub fn reference_member(&self) -> Option<Rc<MemberSymbol>> {
        match self {
            Self::Dimension(d) => d.reference_member(),
            Self::TimeDimension(d) => d.reference_member(),
            Self::Measure(m) => m.reference_member(),
            Self::MemberExpression(e) => e.reference_member(),
            Self::Ref(r) => Some(r.referenced_member().clone()),
        }
    }

    /// Follows `reference_member` repeatedly and returns the first symbol
    /// in the chain that is not itself a reference.
    pub fn resolve_reference_chain(self: Rc<Self>) -> Rc<MemberSymbol> {
        let mut current = self;
        while let Some(reference) = current.reference_member() {
            current = reference;
        }
        current
    }

    /// Follows `Ref` targets only (no in-cube proxies, unlike `resolve_reference_chain`)
    /// and stops at the first non-`Ref` or a terminal `Ref`. A time dimension is
    /// returned as is: use `base_symbol()` to look into it.
    pub fn peel_refs(self: &Rc<Self>) -> Rc<MemberSymbol> {
        let mut current = self.clone();
        while let Self::Ref(r) = current.as_ref() {
            match r.target_member() {
                Some(target) => current = target.clone(),
                None => break,
            }
        }
        current
    }

    /// Whether the member reads a `local_time` dimension, which no query timezone
    /// converts: the dimension itself, a view re-export of it, or it at a granularity.
    pub fn is_local_time(self: &Rc<Self>) -> bool {
        match self.peel_refs().as_ref() {
            Self::Dimension(d) => d.local_time(),
            Self::TimeDimension(td) => td.base_symbol().is_local_time(),
            Self::Measure(_) | Self::MemberExpression(_) | Self::Ref(_) => false,
        }
    }

    /// Like `as_time_dimension`, but looks through a terminal reference.
    pub fn time_dimension_behind_references(&self) -> Option<Rc<TimeDimensionSymbol>> {
        match self {
            Self::TimeDimension(td) => Some(td.clone()),
            Self::Ref(r) if r.is_terminal() => {
                r.referenced_member().time_dimension_behind_references()
            }
            Self::Ref(_) => None,
            Self::Dimension(_) | Self::Measure(_) | Self::MemberExpression(_) => None,
        }
    }

    /// True if `member` is this symbol or any symbol reachable via
    /// `reference_member`. Self is included.
    pub fn has_member_in_reference_chain(&self, member: &Rc<MemberSymbol>) -> bool {
        if self.id() == member.id() {
            return true;
        }

        let mut current = self.reference_member();
        while let Some(reference) = current {
            if reference.id() == member.id() {
                return true;
            }
            current = reference.reference_member();
        }
        false
    }

    /// Whether this projected member is targeted by a grain reference
    /// (`reduce_by` / `group_by`). Behaves like `has_member_in_reference_chain`,
    /// but a time dimension also matches through its underlying base dimension:
    /// a projected time dimension carries a granularity suffix in its full name
    /// (`created_at_month`) while grain references point at the bare dimension
    /// (`created_at`), so a grain reference removes the time dimension from the
    /// grain regardless of the granularity it is queried at.
    pub fn matches_grain_reference(&self, member: &Rc<MemberSymbol>) -> bool {
        if self.has_member_in_reference_chain(member) {
            return true;
        }
        if let Self::TimeDimension(td) = self {
            return td.base_symbol().has_member_in_reference_chain(member);
        }
        false
    }

    /// `MemberExpression` symbols are never owned by a cube; for the other
    /// variants, the answer comes from the underlying member definition.
    pub fn owned_by_cube(&self) -> bool {
        match self {
            Self::Dimension(d) => d.owned_by_cube(),
            Self::TimeDimension(d) => d.owned_by_cube(),
            Self::Measure(m) => m.owned_by_cube(),
            Self::MemberExpression(_) | Self::Ref(_) => false,
        }
    }

    /// The first member at or below this one that is owned by a cube,
    /// following time dimensions to their base, `Ref`s to their target and
    /// unowned members to their single dependency.
    pub fn owned_by_cube_child(self: &Rc<Self>) -> Result<Rc<MemberSymbol>, CubeError> {
        self.owned_by_cube_child_impl(&self.full_name())
    }

    fn owned_by_cube_child_impl(
        self: &Rc<Self>,
        origin_name: &str,
    ) -> Result<Rc<MemberSymbol>, CubeError> {
        match self.as_ref() {
            Self::Dimension(dimension) => {
                if dimension.owned_by_cube() {
                    Ok(self.clone())
                } else {
                    self.owned_by_cube_child_of_single_dep(origin_name)
                }
            }
            Self::TimeDimension(time_dimension) => time_dimension
                .base_symbol()
                .owned_by_cube_child_impl(origin_name),
            Self::Measure(measure) => {
                if measure.owned_by_cube() {
                    Ok(self.clone())
                } else {
                    self.owned_by_cube_child_of_single_dep(origin_name)
                }
            }
            Self::Ref(ref_symbol) => match ref_symbol.target_member() {
                Some(target) => target.owned_by_cube_child_impl(origin_name),
                None => self.owned_by_cube_child_of_single_dep(origin_name),
            },
            Self::MemberExpression(_) => Err(CubeError::internal(format!(
                "Cannot find owned by cube child for member expression {}",
                self.full_name()
            ))),
        }
    }

    fn owned_by_cube_child_of_single_dep(
        &self,
        origin_name: &str,
    ) -> Result<Rc<MemberSymbol>, CubeError> {
        let deps = self.get_dependencies();
        if deps.len() == 1 {
            deps[0].owned_by_cube_child_impl(origin_name)
        } else {
            Err(CubeError::internal(format!(
                "Cannot find owned by cube child for {}",
                origin_name
            )))
        }
    }

    /// The measures, dimensions and `Ref`s this member is built from, looking
    /// through time dimensions and member expressions on the way. With
    /// `resolve_references`, each one is replaced by its resolved reference chain.
    pub fn child_members(&self, resolve_references: bool) -> Vec<Rc<MemberSymbol>> {
        let mut childs = vec![];
        for dep in self.get_dependencies() {
            Self::collect_child_members(&dep, &mut childs);
        }
        if resolve_references {
            childs
                .into_iter()
                .map(|child| child.resolve_reference_chain())
                .collect()
        } else {
            childs
        }
    }

    fn collect_child_members(node: &Rc<MemberSymbol>, childs: &mut Vec<Rc<MemberSymbol>>) {
        match node.as_ref() {
            Self::Measure(_) | Self::Dimension(_) | Self::Ref(_) => childs.push(node.clone()),
            Self::TimeDimension(_) | Self::MemberExpression(_) => {
                for dep in node.get_dependencies() {
                    Self::collect_child_members(&dep, childs);
                }
            }
        }
    }

    pub fn as_time_dimension(&self) -> Result<Rc<TimeDimensionSymbol>, CubeError> {
        match self {
            Self::TimeDimension(d) => Ok(d.clone()),
            Self::Dimension(_) | Self::Measure(_) | Self::MemberExpression(_) | Self::Ref(_) => {
                Err(CubeError::internal(format!(
                    "{} is not a time dimension",
                    self.full_name()
                )))
            }
        }
    }

    pub fn as_dimension(&self) -> Result<Rc<DimensionSymbol>, CubeError> {
        match self {
            Self::Dimension(d) => Ok(d.clone()),
            Self::TimeDimension(_)
            | Self::Measure(_)
            | Self::MemberExpression(_)
            | Self::Ref(_) => Err(CubeError::internal(format!(
                "{} is not a dimension",
                self.full_name()
            ))),
        }
    }

    pub fn as_measure(&self) -> Result<Rc<MeasureSymbol>, CubeError> {
        match self {
            Self::Measure(m) => Ok(m.clone()),
            Self::Dimension(_)
            | Self::TimeDimension(_)
            | Self::MemberExpression(_)
            | Self::Ref(_) => Err(CubeError::internal(format!(
                "{} is not a measure",
                self.full_name()
            ))),
        }
    }

    pub fn as_ref_symbol(&self) -> Result<Rc<RefSymbol>, CubeError> {
        match self {
            Self::Ref(r) => Ok(r.clone()),
            Self::Dimension(_)
            | Self::TimeDimension(_)
            | Self::Measure(_)
            | Self::MemberExpression(_) => Err(CubeError::internal(format!(
                "{} is not a reference",
                self.full_name()
            ))),
        }
    }

    pub fn as_member_expression(&self) -> Result<Rc<MemberExpressionSymbol>, CubeError> {
        match self {
            Self::MemberExpression(m) => Ok(m.clone()),
            Self::Dimension(_) | Self::TimeDimension(_) | Self::Measure(_) | Self::Ref(_) => Err(
                CubeError::internal(format!("{} is not a member expression", self.full_name())),
            ),
        }
    }

    /// Granularity suffix appended to the alias of `TimeDimension`; `None`
    /// for all other variants.
    pub fn alias_suffix(&self) -> Option<String> {
        match self {
            Self::TimeDimension(d) => Some(d.alias_suffix()),
            Self::Dimension(_) | Self::Measure(_) | Self::MemberExpression(_) | Self::Ref(_) => {
                None
            }
        }
    }

    /// Checks the SQL-call dependencies: regular members may only
    /// reference their own cube; multi-stage members may only reference
    /// other members, and must reference at least one.
    pub fn validate(&self) -> Result<(), CubeError> {
        self.validate_cube_refs()
    }

    fn validate_cube_refs(&self) -> Result<(), CubeError> {
        let sql_calls = match self {
            Self::Dimension(dim) => dim.iter_sql_calls(),
            Self::Measure(meas) => meas.iter_sql_calls(),
            Self::TimeDimension(_) | Self::MemberExpression(_) | Self::Ref(_) => {
                Box::new(std::iter::empty())
            }
        };
        if self.is_multi_stage() {
            for call in sql_calls {
                self.validate_multi_stage_cube_refs(call)?;
            }
        } else {
            for call in sql_calls {
                self.validate_regular_member_cube_refs(call)?;
            }
        }
        Ok(())
    }
    fn validate_multi_stage_cube_refs(&self, sql_call: &Rc<SqlCall>) -> Result<(), CubeError> {
        let sql_cube_deps = sql_call.cube_name_deps();
        if !sql_cube_deps.is_empty() {
            Err(CubeError::user(format!(
                "Multi stage member '{}' references cubes {}. Multi stage members can only reference other members.",
                self.full_name(), sql_cube_deps.iter().map(|dep| dep.cube_id()).join(", ")
            )))
        } else if sql_call.dependencies_count() == 0 {
            Err(CubeError::user(format!(
                "Multi stage member '{}' doesn't reference other members.",
                self.full_name()
            )))
        } else {
            Ok(())
        }
    }
    fn validate_regular_member_cube_refs(&self, sql_call: &Rc<SqlCall>) -> Result<(), CubeError> {
        let cube_name = self.cube_id();
        let sql_cube_deps = sql_call.cube_name_deps();
        if sql_cube_deps.iter().any(|dep| dep.cube_id() != &cube_name) {
            Err(CubeError::user(format!(
                "Member '{}' references foreign cubes: {}. Please split and move this definition to corresponding cubes.",
                self.full_name(), sql_cube_deps.iter().filter_map(|dep|
                    if dep.cube_id() != &cube_name {
                        Some(dep.cube_id())
                    } else {
                        None
                    }

                ).join(", ")
            )))
        } else {
            Ok(())
        }
    }
}

impl SymbolDeps for MemberSymbol {
    fn visit_deps(&self, visitor: &mut dyn DepVisitor) -> ControlFlow<()> {
        match self {
            Self::Dimension(d) => d.as_ref().visit_deps(visitor),
            Self::TimeDimension(d) => d.as_ref().visit_deps(visitor),
            Self::Measure(m) => m.as_ref().visit_deps(visitor),
            Self::MemberExpression(e) => e.as_ref().visit_deps(visitor),
            Self::Ref(r) => r.as_ref().visit_deps(visitor),
        }
    }

    fn visit_deps_mut(&mut self, visitor: &mut dyn DepVisitorMut) -> Result<(), CubeError> {
        match self {
            Self::Dimension(d) => {
                let mut body = (**d).clone();
                body.visit_deps_mut(visitor)?;
                *d = Rc::new(body);
            }
            Self::TimeDimension(d) => {
                let mut body = (**d).clone();
                body.visit_deps_mut(visitor)?;
                *d = Rc::new(body);
            }
            Self::Measure(m) => {
                let mut body = (**m).clone();
                body.visit_deps_mut(visitor)?;
                *m = Rc::new(body);
            }
            Self::MemberExpression(e) => {
                let mut body = (**e).clone();
                body.visit_deps_mut(visitor)?;
                *e = Rc::new(body);
            }
            Self::Ref(r) => {
                let mut body = (**r).clone();
                body.visit_deps_mut(visitor)?;
                *r = Rc::new(body);
            }
        }
        Ok(())
    }
}

impl crate::utils::debug::DebugSql for MemberSymbol {
    fn debug_sql(&self, expand_deps: bool) -> String {
        match self {
            MemberSymbol::Dimension(d) => d.debug_sql(expand_deps),
            MemberSymbol::Measure(m) => m.debug_sql(expand_deps),
            MemberSymbol::TimeDimension(t) => t.debug_sql(expand_deps),
            MemberSymbol::MemberExpression(e) => e.debug_sql(expand_deps),
            MemberSymbol::Ref(r) => r.debug_sql(expand_deps),
        }
    }
}
