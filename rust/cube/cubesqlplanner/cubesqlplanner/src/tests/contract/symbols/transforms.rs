//! Transforms that derive symbols. A row lists every fact a transform changes,
//! so whatever is not listed is preserved; the transform is then applied
//! again to its own result to tell whether it is idempotent.

use super::{case_form, kind, modifier_name, opt_syms, strings, sym, syms, QueryModel};
use crate::planner::symbols::transforms::{
    mark_tz_converted_at_source, measure_over_reference, measures_as_state,
    measures_render_modifier, patch_measure, strip_rolling_window, substitute_by_name,
    unroll_rolling, Specializer,
};
use crate::planner::symbols::RollingWindow;
use crate::planner::symbols::{MeasureRenderModifier, MultiStageProperties};
use crate::planner::{Case, MemberSymbol, QueryNodeContext};
use crate::tests::contract::table::check_table;
use cubenativeutils::CubeError;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

fn modifier(modifier: Option<&MeasureRenderModifier>) -> String {
    modifier.map_or("none", modifier_name).to_string()
}

fn case(case: Option<&Case>) -> String {
    match case {
        None => "none".to_string(),
        Some(Case::CaseSwitch(s)) => format!(
            "when {:?}, else {}",
            s.items.iter().map(|i| i.value.as_str()).collect::<Vec<_>>(),
            if s.else_sql.is_some() {
                "kept"
            } else {
                "dropped"
            }
        ),
        Some(other) => case_form(other).to_string(),
    }
}

fn multi_stage(properties: Option<&MultiStageProperties>) -> String {
    let Some(p) = properties else {
        return "none".to_string();
    };
    let mut parts = vec![format!("{:?}", p.grain_declaration)];
    for (name, members) in [
        ("exclude", &p.grain.exclude),
        ("keep_only", &p.grain.keep_only),
        ("include", &p.grain.include),
    ] {
        if let Some(members) = opt_syms(members) {
            parts.push(format!("{name} {members:?}"));
        }
    }
    if let Some(f) = &p.filter {
        parts.push(format!(
            "filter {:?} exclude {:?} keep_only {:?}",
            f.mode,
            opt_syms(&f.exclude),
            opt_syms(&f.keep_only)
        ));
    }
    if let Some(shift) = &p.time_shift {
        parts.push(format!("time_shift {shift:?}"));
    }
    parts.join(", ")
}

fn rolling_window(window: &Option<RollingWindow>) -> String {
    let Some(w) = window else {
        return "none".to_string();
    };
    [
        ("trailing", &w.trailing),
        ("leading", &w.leading),
        ("offset", &w.offset),
        ("type", &w.rolling_type),
        ("granularity", &w.granularity),
    ]
    .iter()
    .filter_map(|(name, value)| value.as_ref().map(|v| format!("{name} {v}")))
    .collect::<Vec<_>>()
    .join(", ")
}

/// Everything a transform may change, by name.
fn facts(symbol: &Rc<MemberSymbol>) -> Vec<(&'static str, String)> {
    let mut facts = vec![
        ("symbol", sym(symbol)),
        (
            "dependencies",
            format!("{:?}", syms(&symbol.get_dependencies())),
        ),
        ("owned_by_cube", symbol.owned_by_cube().to_string()),
        ("is_multi_stage", symbol.is_multi_stage().to_string()),
        ("case", case(symbol.case())),
    ];
    match symbol.as_ref() {
        MemberSymbol::Measure(m) => {
            facts.push(("kind", kind(m.kind())));
            facts.push(("is_rolling_window", m.is_rolling_window().to_string()));
            facts.push(("rolling_window", rolling_window(m.rolling_window())));
            facts.push(("time_shift", format!("{:?}", m.time_shift())));
            facts.push(("multi_stage", multi_stage(m.multi_stage())));
            facts.push(("render_modifier", modifier(m.render_modifier())));
            facts.push(("measure_filters", m.measure_filters().len().to_string()));
            facts.push((
                "measure_drill_filters",
                m.measure_drill_filters().len().to_string(),
            ));
            facts.push(("measure_order_by", m.measure_order_by().len().to_string()));
            facts.push(("is_reference", m.is_reference().to_string()));
            let dependency_forms = symbol
                .get_dependencies()
                .iter()
                .filter_map(|d| d.as_measure().ok())
                .map(|d| format!("{} {}", kind(d.kind()), modifier(d.render_modifier())))
                .collect::<Vec<_>>();
            facts.push(("measure dependencies", format!("{dependency_forms:?}")));
        }
        MemberSymbol::TimeDimension(td) => {
            facts.push((
                "tz_converted_at_source",
                td.tz_converted_at_source().to_string(),
            ));
            facts.push(("base_symbol", sym(td.base_symbol())));
            facts.push(("granularity", format!("{:?}", td.granularity())));
            facts.push(("date_range", format!("{:?}", td.date_range_vec())));
            facts.push(("alias", td.alias()));
        }
        MemberSymbol::Dimension(d) => {
            facts.push(("multi_stage", multi_stage(d.multi_stage())));
        }
        MemberSymbol::MemberExpression(_) | MemberSymbol::Ref(_) => {}
    }
    facts
}

fn changes(before: &Rc<MemberSymbol>, after: &Rc<MemberSymbol>) -> Vec<String> {
    let after = facts(after);
    let before = facts(before);
    let before_by_name = before.iter().cloned().collect::<HashMap<_, _>>();
    let after_names = after.iter().map(|(name, _)| *name).collect::<HashSet<_>>();
    let mut changes = after
        .into_iter()
        .filter_map(|(name, value)| match before_by_name.get(name) {
            Some(old) if *old == value => None,
            Some(old) => Some(format!("{name}: {old} → {value}")),
            None => Some(format!("{name}: → {value}")),
        })
        .collect::<Vec<_>>();
    changes.extend(
        before
            .into_iter()
            .filter(|(name, _)| !after_names.contains(name))
            .map(|(name, old)| format!("{name}: {old} →")),
    );
    changes
}

enum Modifier {
    RawValue,
    RollingMerge,
}

/// One transform, with the arguments that pick its case.
enum Transform {
    /// Replaces the member at the first path by the member at the second.
    SubstituteByName(&'static str, &'static str),
    MeasuresRenderModifier(Modifier),
    MeasuresAsState,
    /// Over a column ref standing for the measure itself.
    MeasureOverReference,
    /// Marks the time dimension at the path.
    MarkTzConvertedAtSource(&'static str),
    StripRollingWindow,
    UnrollRolling,
    /// A new measure type, and whether a measure filter is added.
    PatchMeasure(Option<&'static str>, bool),
    /// Specialized for a query filtering `base.switch` to one value.
    Specialize {
        switch_value: &'static str,
        plans_multi_stage: bool,
    },
}

fn apply(
    model: &QueryModel,
    transform: &Transform,
    symbol: &Rc<MemberSymbol>,
) -> Result<Rc<MemberSymbol>, CubeError> {
    let measure = || symbol.as_measure().unwrap();
    match transform {
        Transform::SubstituteByName(from, to) => {
            let replacements = HashMap::from([(model.member(from).id().clone(), model.member(to))]);
            substitute_by_name(symbol, &replacements)
        }
        Transform::MeasuresRenderModifier(m) => {
            let m = match m {
                Modifier::RawValue => MeasureRenderModifier::RawValue,
                Modifier::RollingMerge => MeasureRenderModifier::RollingMerge,
            };
            measures_render_modifier(symbol, &m)
        }
        Transform::MeasuresAsState => measures_as_state(symbol),
        Transform::MeasureOverReference => {
            let column =
                MemberSymbol::new_column_ref(symbol, Some("source".to_string()), "c".to_string());
            Ok(MemberSymbol::new_measure(measure_over_reference(
                &measure(),
                column,
            )))
        }
        Transform::MarkTzConvertedAtSource(path) => {
            let ids = HashSet::from([model.member(path).id().clone()]);
            mark_tz_converted_at_source(symbol, &ids)
        }
        Transform::StripRollingWindow => {
            Ok(MemberSymbol::new_measure(strip_rolling_window(&measure())))
        }
        Transform::UnrollRolling => Ok(MemberSymbol::new_measure(unroll_rolling(&measure()))),
        Transform::PatchMeasure(new_type, add_filter) => {
            let filters = if *add_filter {
                vec![model
                    .member("base.filtered")
                    .as_measure()
                    .unwrap()
                    .measure_filters()[0]
                    .clone()]
            } else {
                vec![]
            };
            patch_measure(&measure(), new_type.map(str::to_string), filters)
                .map(MemberSymbol::new_measure)
        }
        Transform::Specialize {
            switch_value,
            plans_multi_stage,
        } => {
            let query = model.context().create_query_properties(&format!(
                "dimensions:\n  - base.col\nfilters:\n  - member: base.switch\n    operator: equals\n    values:\n      - {switch_value}\n"
            ))?;
            let specializer = Specializer::for_query(
                query.dimensions_filters().clone(),
                query.all_filter_items(),
                || QueryNodeContext::from_node(&query, &query),
                *plans_multi_stage,
            );
            specializer.specialize(symbol)
        }
    }
}

struct Row {
    member: &'static str,
    /// Transforms that set up the case before the one the row is about.
    setup: &'static [Transform],
    transform: Transform,
    /// Every fact the transform changes, as `fact: before → after`; `error`
    /// when it refuses.
    changes: &'static [&'static str],
    idempotent: bool,
}

const ROWS: &[(&str, Row)] = &[
    (
        "substitute_by_name: a dependency",
        Row {
            member: "base.calc",
            setup: &[],
            transform: Transform::SubstituteByName("base.count", "base.sum"),
            changes: &[
                r#"dependencies: ["Measure(\"base.count_distinct_approx\")", "Measure(\"base.count\")"] → ["Measure(\"base.count_distinct_approx\")", "Measure(\"base.sum\")"]"#,
                r#"measure dependencies: ["countDistinctApprox · approx count distinct none", "count · count() none"] → ["countDistinctApprox · approx count distinct none", "sum · sum() none"]"#,
            ],
            idempotent: true,
        },
    ),
    (
        "substitute_by_name: the member itself",
        Row {
            member: "base.count",
            setup: &[],
            transform: Transform::SubstituteByName("base.count", "base.sum"),
            changes: &[
                r#"symbol: Measure("base.count") → Measure("base.sum")"#,
                "kind: count · count() → sum · sum()",
            ],
            idempotent: true,
        },
    ),
    (
        "substitute_by_name: a member that is not there",
        Row {
            member: "base.calc",
            setup: &[],
            transform: Transform::SubstituteByName("base.col", "base.col_time"),
            changes: &[],
            idempotent: true,
        },
    ),
    (
        "measures_render_modifier: a measure it applies to",
        Row {
            member: "base.rolling",
            setup: &[],
            transform: Transform::MeasuresRenderModifier(Modifier::RollingMerge),
            changes: &["render_modifier: none → RollingMerge"],
            idempotent: true,
        },
    ),
    (
        "measures_render_modifier: a measure it does not apply to",
        Row {
            member: "base.sum",
            setup: &[],
            transform: Transform::MeasuresRenderModifier(Modifier::RollingMerge),
            changes: &[],
            idempotent: true,
        },
    ),
    (
        "measures_render_modifier: the measure and its measure dependencies",
        Row {
            member: "base.calc",
            setup: &[],
            transform: Transform::MeasuresRenderModifier(Modifier::RawValue),
            changes: &[
                "render_modifier: none → RawValue",
                r#"measure dependencies: ["countDistinctApprox · approx count distinct none", "count · count() none"] → ["countDistinctApprox · approx count distinct RawValue", "count · count() RawValue"]"#,
            ],
            idempotent: true,
        },
    ),
    (
        "measures_render_modifier: over a modifier already stamped",
        Row {
            member: "base.rolling",
            setup: &[Transform::MeasuresRenderModifier(Modifier::RollingMerge)],
            transform: Transform::MeasuresRenderModifier(Modifier::RawValue),
            changes: &[],
            idempotent: true,
        },
    ),
    (
        "measures_as_state: a kind with a state form",
        Row {
            member: "base.count_distinct_approx",
            setup: &[],
            transform: Transform::MeasuresAsState,
            changes: &["kind: countDistinctApprox · approx count distinct → countDistinctApprox · approx state"],
            idempotent: true,
        },
    ),
    (
        "measures_as_state: measure dependencies",
        Row {
            member: "base.calc",
            setup: &[],
            transform: Transform::MeasuresAsState,
            changes: &[r#"measure dependencies: ["countDistinctApprox · approx count distinct none", "count · count() none"] → ["countDistinctApprox · approx state none", "count · count() none"]"#],
            idempotent: true,
        },
    ),
    (
        "measure_over_reference: filters and ordering",
        Row {
            member: "base.filtered",
            setup: &[],
            transform: Transform::MeasureOverReference,
            changes: &[
                r#"dependencies: ["Dimension(\"base.col\")", "Dimension(\"base.col\")", "Dimension(\"base.col_time\")"] → ["Ref(\"base.filtered\")", "Dimension(\"base.col_time\")"]"#,
                "owned_by_cube: true → false",
                "measure_filters: 1 → 0",
                "measure_drill_filters: 1 → 0",
            ],
            idempotent: true,
        },
    ),
    (
        "measure_over_reference: a case",
        Row {
            member: "base.case_measure",
            setup: &[],
            transform: Transform::MeasureOverReference,
            changes: &[
                r#"dependencies: ["Dimension(\"base.switch\")"] → ["Ref(\"base.case_measure\")"]"#,
                "owned_by_cube: true → false",
                r#"case: when ["a"], else kept → none"#,
            ],
            idempotent: true,
        },
    ),
    (
        "mark_tz_converted_at_source: a time dimension listed",
        Row {
            member: "base.col_time.day",
            setup: &[],
            transform: Transform::MarkTzConvertedAtSource("base.col_time.day"),
            changes: &["tz_converted_at_source: false → true"],
            idempotent: true,
        },
    ),
    (
        "mark_tz_converted_at_source: a time dimension not listed",
        Row {
            member: "base.col_time.day",
            setup: &[],
            transform: Transform::MarkTzConvertedAtSource("base.col_time.month"),
            changes: &[],
            idempotent: true,
        },
    ),
    (
        "strip_rolling_window",
        Row {
            member: "base.multi_stage_rolling",
            setup: &[Transform::MeasuresRenderModifier(Modifier::RollingMerge)],
            transform: Transform::StripRollingWindow,
            changes: &[
                "is_rolling_window: true → false",
                "rolling_window: trailing 7 day → none",
                "render_modifier: RollingMerge → none",
            ],
            idempotent: true,
        },
    ),
    (
        "unroll_rolling: a rolling window",
        Row {
            member: "base.rolling",
            setup: &[Transform::MeasuresRenderModifier(Modifier::RollingMerge)],
            transform: Transform::UnrollRolling,
            changes: &[
                "is_rolling_window: true → false",
                "rolling_window: trailing 7 day → none",
                "render_modifier: RollingMerge → none",
            ],
            idempotent: true,
        },
    ),
    (
        "unroll_rolling: a multi-stage rolling window",
        Row {
            member: "base.multi_stage_rolling",
            setup: &[],
            transform: Transform::UnrollRolling,
            changes: &[
                "is_multi_stage: true → false",
                "kind: sum · sum() → number · as is",
                "is_rolling_window: true → false",
                "rolling_window: trailing 7 day → none",
                "multi_stage: Grain → none",
            ],
            idempotent: true,
        },
    ),
    (
        "unroll_rolling: no rolling window",
        Row {
            member: "base.sum",
            setup: &[],
            transform: Transform::UnrollRolling,
            changes: &[],
            idempotent: true,
        },
    ),
    (
        "patch_measure: a type in the same group",
        Row {
            member: "base.sum",
            setup: &[],
            transform: Transform::PatchMeasure(Some("avg"), false),
            changes: &["kind: sum · sum() → avg · avg()"],
            idempotent: true,
        },
    ),
    (
        "patch_measure: sum to a distinct count",
        Row {
            member: "base.sum",
            setup: &[],
            transform: Transform::PatchMeasure(Some("count_distinct"), false),
            changes: &["kind: sum · sum() → countDistinct · count distinct"],
            idempotent: true,
        },
    ),
    (
        "patch_measure: a distinct count to a sum",
        Row {
            member: "base.count_distinct_approx",
            setup: &[],
            transform: Transform::PatchMeasure(Some("sum"), false),
            changes: &["error: Unsupported measure type replacement for count_distinct_approx: countDistinctApprox => sum"],
            idempotent: false,
        },
    ),
    (
        "patch_measure: a count",
        Row {
            member: "base.count",
            setup: &[],
            transform: Transform::PatchMeasure(Some("sum"), false),
            changes: &["error: Unsupported measure type replacement for count: count => sum"],
            idempotent: false,
        },
    ),
    (
        "patch_measure: a filter",
        Row {
            member: "base.sum",
            setup: &[],
            transform: Transform::PatchMeasure(None, true),
            changes: &[
                r#"dependencies: [] → ["Dimension(\"base.col\")"]"#,
                "measure_filters: 0 → 1",
            ],
            idempotent: false,
        },
    ),
    (
        "patch_measure: a filter on a calculated measure",
        Row {
            member: "base.calc",
            setup: &[],
            transform: Transform::PatchMeasure(None, true),
            changes: &["error: Unsupported additional filters for measure calc type number"],
            idempotent: false,
        },
    ),
    (
        "Specializer: a switch case the filter narrows",
        Row {
            member: "base.case_switch",
            setup: &[],
            transform: Transform::Specialize {
                switch_value: "a",
                plans_multi_stage: false,
            },
            changes: &[r#"case: when ["a", "b"], else kept → when ["a"], else dropped"#],
            idempotent: true,
        },
    ),
    (
        "Specializer: a value the else branch covers",
        Row {
            member: "base.case_switch",
            setup: &[],
            transform: Transform::Specialize {
                switch_value: "c",
                plans_multi_stage: false,
            },
            changes: &[r#"case: when ["a", "b"], else kept → when [], else kept"#],
            idempotent: true,
        },
    ),
    (
        "Specializer: a value the switch cannot take",
        Row {
            member: "base.case_switch",
            setup: &[],
            transform: Transform::Specialize {
                switch_value: "z",
                plans_multi_stage: false,
            },
            changes: &[],
            idempotent: true,
        },
    ),
    (
        "Specializer: a measure case",
        Row {
            member: "base.case_measure",
            setup: &[],
            transform: Transform::Specialize {
                switch_value: "a",
                plans_multi_stage: false,
            },
            changes: &[r#"case: when ["a"], else kept → when ["a"], else dropped"#],
            idempotent: true,
        },
    ),
    (
        "Specializer: a multi-stage case narrowed to one branch",
        Row {
            member: "base.case_switch_multi_stage",
            setup: &[],
            transform: Transform::Specialize {
                switch_value: "a",
                plans_multi_stage: true,
            },
            changes: &[
                r#"dependencies: ["Dimension(\"base.switch\")", "Measure(\"base.count\")", "Measure(\"base.sum\")", "Measure(\"base.sum\")"] → ["Dimension(\"base.switch\")", "Measure(\"base.count\")"]"#,
                "is_multi_stage: true → false",
                r#"case: when ["a", "b"], else kept → when ["a"], else dropped"#,
                "multi_stage: GroupByKeys → none",
            ],
            idempotent: true,
        },
    ),
    (
        "Specializer: a subquery dimension",
        Row {
            member: "base.case_switch_sub_query",
            setup: &[],
            transform: Transform::Specialize {
                switch_value: "a",
                plans_multi_stage: false,
            },
            changes: &[],
            idempotent: true,
        },
    ),
];

#[test]
fn test_transforms() {
    let model = QueryModel::new("transforms");
    check_table("transforms", ROWS, |_, expected, cells| {
        let mut symbol = model.member(expected.member);
        for step in expected.setup {
            symbol = apply(&model, step, &symbol).unwrap();
        }
        let (changed, idempotent) = match apply(&model, &expected.transform, &symbol) {
            Ok(once) => {
                let twice = apply(&model, &expected.transform, &once);
                let idempotent = twice.is_ok_and(|twice| changes(&once, &twice).is_empty());
                (changes(&symbol, &once), idempotent)
            }
            Err(e) => (vec![format!("error: {}", e.message)], false),
        };
        cells.eq("changes", changed, strings(expected.changes));
        cells.eq("idempotent", idempotent, expected.idempotent);
    });
}
