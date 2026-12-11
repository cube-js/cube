use super::query_properties::QueryProperties;
use super::symbols::transforms;
use super::{MemberId, MemberSymbol, RefSymbol};
use cubenativeutils::CubeError;
use itertools::Itertools;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

/// The shared dimensions of a query, each with the dimension it stands for:
/// the remaps of a view member whose shared dimension the query uses.
/// Ordered by dimension, so equal sets compare equal.
#[derive(Clone, Default)]
pub struct AppliedRemaps {
    items: Vec<(MemberId, MemberId)>,
    targets: Vec<Rc<MemberSymbol>>,
    excluded: Vec<MemberId>,
}

impl PartialEq for AppliedRemaps {
    fn eq(&self, other: &Self) -> bool {
        self.items == other.items && self.excluded == other.excluded
    }
}

impl AppliedRemaps {
    pub fn is_empty(&self) -> bool {
        self.items.is_empty() && self.excluded.is_empty()
    }

    /// The remaps of `member` whose shared dimension is in `used`.
    pub fn for_member(member: &Rc<MemberSymbol>, used: &HashSet<MemberId>) -> Self {
        let Ok(reference) = member.as_ref_symbol() else {
            return Self::default();
        };
        let mut result = Self::default();
        for remap in reference
            .dimension_remap()
            .iter()
            .filter(|o| used.contains(&o.dimension))
        {
            match &remap.target {
                Some(target) => {
                    result
                        .items
                        .push((remap.dimension.clone(), target.id().clone()));
                    result.targets.push(target.clone());
                }
                None => result.excluded.push(remap.dimension.clone()),
            }
        }
        result
    }

    /// `query` with each shared dimension standing for its remap,
    /// under its own name, wherever the query groups, filters or orders by it.
    /// The excluded ones are dropped: their filters place no condition.
    pub fn apply(&self, query: &QueryProperties) -> Result<Rc<QueryProperties>, CubeError> {
        let query = self.drop_excluded(query)?;
        let used = used_dimensions(&query);
        let mut replacements = HashMap::new();
        for ((dimension, _), target) in self.items.iter().zip(&self.targets) {
            let Some(symbol) = used
                .iter()
                .find(|symbol| symbol.id() == dimension && is_shared(symbol))
            else {
                continue;
            };
            let replacement = MemberSymbol::new_ref(RefSymbol::new_member(
                symbol.compiled_path().clone(),
                target.clone(),
            ));
            replacements.insert(dimension.clone(), replacement);
        }
        query.map_dimension_symbols(&|symbol| transforms::substitute_by_name(symbol, &replacements))
    }

    fn drop_excluded(&self, query: &QueryProperties) -> Result<Rc<QueryProperties>, CubeError> {
        query
            .without_dimensions(&|member| self.reads_excluded(member))
            .map_err(|member| {
                CubeError::user(format!(
                    "Filter on {} can't be ignored inside an OR group: a measure of the query is from an include that excludes it",
                    member.full_name()
                ))
            })
    }

    fn reads_excluded(&self, member: &Rc<MemberSymbol>) -> bool {
        !self.excluded.is_empty()
            && dimension_trees(vec![member.clone()])
                .iter()
                .any(|symbol| self.excluded.contains(symbol.id()))
    }

    fn has_dimension(&self, dimension: &MemberId) -> bool {
        self.items.iter().any(|(d, _)| d == dimension) || self.excluded.contains(dimension)
    }
}

/// Measures of a query that agree on the remaps applying to them. Their leg
/// isn't grouped by the shared dimensions they exclude, so its values repeat
/// across the groups of the legs that are.
pub struct RemapPartition {
    remaps: AppliedRemaps,
    measures: Vec<Rc<MemberSymbol>>,
}

impl RemapPartition {
    pub fn measures(&self) -> &[Rc<MemberSymbol>] {
        &self.measures
    }

    pub fn has_remaps(&self) -> bool {
        !self.remaps.is_empty()
    }

    /// `query` with this partition's remaps applied.
    pub fn apply(&self, query: &QueryProperties) -> Result<Rc<QueryProperties>, CubeError> {
        self.remaps.apply(query)
    }

    /// The leg of `query` computing this partition's measures.
    pub fn leg(&self, query: &QueryProperties) -> Result<Rc<QueryProperties>, CubeError> {
        self.apply(&query.leg_for_measures(self.measures.clone()))
    }
}

/// The query's measures split by the remaps that apply to them,
/// in the order the measures come. A query without measures has no partitions.
pub fn partition_by_dimension_remap(
    query: &QueryProperties,
) -> Result<Vec<RemapPartition>, CubeError> {
    let used_symbols = used_dimensions(query);
    let used = used_symbols
        .iter()
        .map(|symbol| symbol.id().clone())
        .collect::<HashSet<_>>();
    let shared = used_symbols
        .iter()
        .filter(|symbol| is_shared(symbol))
        .collect::<Vec<_>>();
    let mut partitions: Vec<RemapPartition> = Vec::new();
    let mut leaves: Vec<Rc<MemberSymbol>> = Vec::new();
    for measure in query.all_used_measures()? {
        for leaf in view_composite_leaves(&measure) {
            if !leaves.iter().any(|l| l.id() == leaf.id()) {
                leaves.push(leaf);
            }
        }
    }
    // Remaps are of shared dimensions only: without one, nothing applies.
    if shared.is_empty() {
        return Ok(if leaves.is_empty() {
            vec![]
        } else {
            vec![RemapPartition {
                remaps: AppliedRemaps::default(),
                measures: leaves,
            }]
        });
    }
    if leaves.is_empty() {
        let remaps = dimension_only_remaps(&used_symbols, &shared)?;
        if remaps.is_empty() {
            return Ok(vec![]);
        }
        let partitions = vec![RemapPartition {
            remaps,
            measures: vec![],
        }];
        check_excluded_grouping(query, &shared, &partitions)?;
        return Ok(partitions);
    }
    for measure in leaves {
        if let Some(nested) = nested_remapped_measure(&measure, &used) {
            return Err(CubeError::user(format!(
                "Measure {} is built on {}, whose remaps apply to this query, which is not supported yet",
                measure.full_name(),
                nested.full_name()
            )));
        }
        let remaps = AppliedRemaps::for_member(&measure, &used);
        if let Some(dimension) = shared.iter().find(|d| !remaps.has_dimension(d.id())) {
            return Err(CubeError::user(format!(
                "Measure {} has no remap of shared dimension {}",
                measure.full_name(),
                dimension.full_name()
            )));
        }
        match partitions.iter_mut().find(|p| p.remaps == remaps) {
            Some(partition) => partition.measures.push(measure),
            None => partitions.push(RemapPartition {
                remaps,
                measures: vec![measure],
            }),
        }
    }
    check_excluded_grouping(query, &shared, &partitions)?;
    if query.ungrouped() && partitions.len() > 1 {
        return Err(CubeError::user(
            "An ungrouped query can't have measures that need different dimensions".to_string(),
        ));
    }
    Ok(partitions)
}

// Excluded shared dimensions don't group a leg: the groups come from a leg
// grouped by every dimension of the query.
fn check_excluded_grouping(
    query: &QueryProperties,
    shared: &[&Rc<MemberSymbol>],
    partitions: &[RemapPartition],
) -> Result<(), CubeError> {
    let mut grouping = query.dimensions().clone();
    grouping.extend(query.time_dimensions().iter().cloned());
    grouping.extend(query.extract_dimensions_from_order());
    let grouped = dimension_trees(grouping)
        .into_iter()
        .filter(|symbol| shared.iter().any(|s| s.id() == symbol.id()))
        .collect_vec();
    let excludes = |partition: &RemapPartition, dimension: &Rc<MemberSymbol>| {
        partition.remaps.excluded.contains(dimension.id())
    };
    for dimension in grouped.iter() {
        if partitions.iter().all(|p| excludes(p, dimension)) {
            let measures = partitions
                .iter()
                .flat_map(|p| &p.measures)
                .map(|m| m.full_name())
                .join(", ");
            return Err(CubeError::user(if measures.is_empty() {
                format!(
                    "The query can't be grouped by shared dimension {}: the includes of its dimensions exclude it",
                    dimension.full_name()
                )
            } else {
                format!(
                    "Measures {} can't be grouped by shared dimension {}: their includes exclude it. Add a measure whose include remaps it",
                    measures,
                    dimension.full_name()
                )
            }));
        }
    }
    let has_full_leg = partitions
        .iter()
        .any(|p| !grouped.iter().any(|dimension| excludes(p, dimension)));
    if !has_full_leg {
        return Err(CubeError::user(format!(
            "No measure of the query is from an include that remaps all of the shared dimensions {} it is grouped by",
            grouped.iter().map(|d| d.full_name()).join(", ")
        )));
    }
    Ok(())
}

/// A measure a view declares over view measures only, computed over the
/// merged legs of its leaves rather than in one of them.
pub fn is_view_composite(measure: &Rc<MemberSymbol>) -> bool {
    let Ok(symbol) = measure.as_measure() else {
        return false;
    };
    let dependencies = measure.get_dependencies();
    symbol.is_view()
        && !symbol.is_multi_stage()
        && !dependencies.is_empty()
        && dependencies
            .iter()
            .all(|d| d.peel_refs().as_measure().is_ok() && d.cube_id() == measure.cube_id())
}

// The measures `measure` is computed from: itself, or the leaves of the view
// composites it is.
fn view_composite_leaves(measure: &Rc<MemberSymbol>) -> Vec<Rc<MemberSymbol>> {
    if !is_view_composite(measure) {
        return vec![measure.clone()];
    }
    measure
        .get_dependencies()
        .iter()
        .flat_map(view_composite_leaves)
        .collect()
}

/// Whether every remap of `measures` that applies to `dimensions` is
/// applied to them. A query merging measures of different remaps is not:
/// only its legs are.
pub fn are_remaps_applied(measures: &[Rc<MemberSymbol>], dimensions: &[Rc<MemberSymbol>]) -> bool {
    let dimensions = dimension_trees(dimensions.to_vec());
    let used = dimensions
        .iter()
        .map(|symbol| symbol.id().clone())
        .collect::<HashSet<_>>();
    measures.iter().all(|measure| {
        let remaps = AppliedRemaps::for_member(measure, &used);
        remaps.excluded.is_empty()
            && remaps
                .items
                .iter()
                .zip(&remaps.targets)
                .all(|((dimension, _), target)| {
                    dimensions
                        .iter()
                        .filter(|symbol| symbol.id() == dimension)
                        .all(|symbol| {
                            symbol
                                .as_ref_symbol()
                                .ok()
                                .and_then(|reference| reference.target_member().cloned())
                                .is_some_and(|member| member.id() == target.id())
                        })
                })
    })
}

/// Whether a remap of `measures` applies to `dimensions`: the query is a
/// leg of measures under remaps.
pub fn has_remaps_for(measures: &[Rc<MemberSymbol>], dimensions: &[Rc<MemberSymbol>]) -> bool {
    if !measures.iter().any(has_remaps) {
        return false;
    }
    let used = dimension_trees(dimensions.to_vec())
        .iter()
        .map(|symbol| symbol.id().clone())
        .collect::<HashSet<_>>();
    measures
        .iter()
        .any(|measure| !AppliedRemaps::for_member(measure, &used).is_empty())
}

// The dimensions a query groups, filters or orders by, with the dimensions
// they are built on: a dimension a view declares over a remapped one is
// remapped with it.
fn used_dimensions(query: &QueryProperties) -> Vec<Rc<MemberSymbol>> {
    let mut members = query.dimensions().clone();
    members.extend(query.time_dimensions().iter().cloned());
    for item in query
        .dimensions_filters()
        .iter()
        .chain(query.time_dimensions_filters())
        .chain(query.segments())
    {
        item.find_all_member_evaluators(&mut members);
    }
    members.extend(query.extract_dimensions_from_order());
    dimension_trees(members)
}

// A view dimension's reference is not walked: the model member behind it can't
// name a view dimension.
fn dimension_trees(roots: Vec<Rc<MemberSymbol>>) -> Vec<Rc<MemberSymbol>> {
    let mut result = Vec::new();
    let mut seen = HashSet::new();
    let mut pending = roots;
    while let Some(member) = pending.pop() {
        if !seen.insert(member.id().clone()) {
            continue;
        }
        // Its dependencies see through the view dimension it is a granularity of.
        if let Ok(time_dimension) = member.as_time_dimension() {
            pending.push(time_dimension.base_symbol().clone());
        }
        if !matches!(member.as_ref(), MemberSymbol::Ref(_)) {
            pending.extend(
                member
                    .get_dependencies()
                    .into_iter()
                    .filter(|dependency| dependency.peel_refs().as_measure().is_err()),
            );
        }
        result.push(member);
    }
    result
}

// A view measure with remaps applying to the query, found under another
// measure: its remaps would be lost there.
fn nested_remapped_measure(
    measure: &Rc<MemberSymbol>,
    used: &HashSet<MemberId>,
) -> Option<Rc<MemberSymbol>> {
    let mut seen = HashSet::new();
    let mut pending = measure.get_dependencies();
    while let Some(member) = pending.pop() {
        if !seen.insert(member.id().clone()) {
            continue;
        }
        if !AppliedRemaps::for_member(&member, used).is_empty() {
            return Some(member);
        }
        pending.extend(member.get_dependencies());
    }
    None
}

/// Whether `symbol` is a view member remapping shared dimensions.
pub fn has_remaps(symbol: &Rc<MemberSymbol>) -> bool {
    symbol
        .as_ref_symbol()
        .is_ok_and(|reference| !reference.dimension_remap().is_empty())
}

fn is_shared(symbol: &Rc<MemberSymbol>) -> bool {
    symbol
        .as_dimension()
        .is_ok_and(|dimension| dimension.kind().is_shared())
}

// Without measures, a shared dimension stands for what the includes of the
// query's other dimensions remap it to, which has to be one dimension. When
// they all exclude it, it is excluded.
fn dimension_only_remaps(
    used: &[Rc<MemberSymbol>],
    shared: &[&Rc<MemberSymbol>],
) -> Result<AppliedRemaps, CubeError> {
    let mut result = AppliedRemaps::default();
    for dimension in shared {
        let mut targets: Vec<Rc<MemberSymbol>> = Vec::new();
        let remaps = used
            .iter()
            .filter_map(|symbol| symbol.as_ref_symbol().ok())
            .flat_map(|reference| reference.dimension_remap().to_vec())
            .filter(|remap| &remap.dimension == dimension.id())
            .collect_vec();
        for target in remaps.iter().filter_map(|remap| remap.target.clone()) {
            if !targets.iter().any(|t| t.id() == target.id()) {
                targets.push(target);
            }
        }
        match targets.as_slice() {
            [] if !remaps.is_empty() => result.excluded.push(dimension.id().clone()),
            [] => {
                return Err(CubeError::user(format!(
                    "Shared dimension {} needs a measure or a dimension of an include of the view in the query",
                    dimension.full_name()
                )))
            }
            [target] => {
                result.items.push((dimension.id().clone(), target.id().clone()));
                result.targets.push(target.clone());
            }
            _ => {
                return Err(CubeError::user(format!(
                    "Shared dimension {} stands for different dimensions in the includes of the query's dimensions: {}",
                    dimension.full_name(),
                    targets.iter().map(|t| t.full_name()).join(", ")
                )))
            }
        }
    }
    Ok(result)
}
