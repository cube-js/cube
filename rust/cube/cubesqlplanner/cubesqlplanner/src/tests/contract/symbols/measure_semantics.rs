//! What a measure's aggregation guarantees: whether it rolls up, survives a
//! row-multiplying join, merges from a stored state, and which render forms
//! it can take.

use super::{kind, modifier_name, owned, strings, sym, wrap, Model};
use crate::planner::symbols::transforms::{into_multiplied, measures_as_state};
use crate::planner::symbols::{MeasureRenderModifier, RowCombination, SingleRow};
use crate::planner::{MeasureSymbol, MemberSymbol};
use crate::tests::contract::table::check_table;
use std::rc::Rc;

/// A measure, or a render form of it written `transform(member)`.
fn measure_form(model: &mut Model, row: &str) -> Rc<MeasureSymbol> {
    let (transform, member) = match row.split_once('(') {
        Some((transform, rest)) => (Some(transform), rest.trim_end_matches(')')),
        None => (None, row),
    };
    let measure = model.member(member).as_measure().unwrap();
    let form = match transform {
        None => return measure,
        Some("into_multiplied") => into_multiplied(&measure),
        Some("as_state") => measures_as_state(&MemberSymbol::new_measure(measure)).unwrap(),
        Some(other) => panic!("unknown transform {other}"),
    };
    form.as_measure().unwrap()
}

/// What the aggregation kind guarantees, per measure type and per form a
/// planner switches a kind to.
struct KindAnswers {
    is_additive: bool,
    is_calculated: bool,
    is_stored_as_state: bool,
    survives_row_multiplication: bool,
    regular_in_multiplied: Option<&'static str>,
    /// `None` when `into_multiplied` leaves the kind as it is.
    into_multiplied_changes_to: Option<&'static str>,
}

const NO_GUARANTEE: KindAnswers = KindAnswers {
    is_additive: false,
    is_calculated: false,
    is_stored_as_state: false,
    survives_row_multiplication: false,
    regular_in_multiplied: None,
    into_multiplied_changes_to: None,
};

const COUNT: KindAnswers = KindAnswers {
    is_additive: true,
    into_multiplied_changes_to: Some("count · count distinct"),
    ..NO_GUARANTEE
};

const CALCULATED: KindAnswers = KindAnswers {
    is_calculated: true,
    ..NO_GUARANTEE
};

const KINDS: &[(&str, (&str, KindAnswers))] = &[
    // A count over the primary keys can switch to a distinct count of them.
    (
        "base.count",
        (
            "count · count()",
            KindAnswers {
                regular_in_multiplied: Some("count · count distinct"),
                ..COUNT
            },
        ),
    ),
    (
        "composite_pk.count",
        (
            "count · count()",
            KindAnswers {
                regular_in_multiplied: Some("count · count distinct"),
                ..COUNT
            },
        ),
    ),
    ("no_pk.count", ("count · count()", COUNT)),
    ("base.count_sql", ("count · count()", COUNT)),
    (
        "base.sum",
        (
            "sum · sum()",
            KindAnswers {
                is_additive: true,
                ..NO_GUARANTEE
            },
        ),
    ),
    ("base.avg", ("avg · avg()", NO_GUARANTEE)),
    (
        "base.min",
        (
            "min · min()",
            KindAnswers {
                is_additive: true,
                survives_row_multiplication: true,
                ..NO_GUARANTEE
            },
        ),
    ),
    (
        "base.max",
        (
            "max · max()",
            KindAnswers {
                is_additive: true,
                survives_row_multiplication: true,
                ..NO_GUARANTEE
            },
        ),
    ),
    (
        "base.count_distinct",
        (
            "countDistinct · count distinct",
            KindAnswers {
                survives_row_multiplication: true,
                regular_in_multiplied: Some("countDistinct · count distinct"),
                ..NO_GUARANTEE
            },
        ),
    ),
    (
        "base.count_distinct_approx",
        (
            "countDistinctApprox · approx count distinct",
            KindAnswers {
                is_additive: true,
                is_stored_as_state: true,
                survives_row_multiplication: true,
                regular_in_multiplied: Some("countDistinctApprox · approx count distinct"),
                ..NO_GUARANTEE
            },
        ),
    ),
    ("base.number_agg", ("numberAgg · as is", NO_GUARANTEE)),
    ("base.number", ("number · as is", CALCULATED)),
    ("base.string", ("string · as is", CALCULATED)),
    ("base.time", ("time · as is", CALCULATED)),
    ("base.boolean", ("boolean · as is", CALCULATED)),
    ("base.rank", ("rank · as is", NO_GUARANTEE)),
    (
        "into_multiplied(base.count)",
        (
            "count · count distinct",
            KindAnswers {
                is_additive: true,
                ..NO_GUARANTEE
            },
        ),
    ),
    (
        "as_state(base.count_distinct_approx)",
        (
            "countDistinctApprox · approx state",
            KindAnswers {
                is_additive: true,
                is_stored_as_state: true,
                survives_row_multiplication: true,
                regular_in_multiplied: Some("countDistinctApprox · approx state"),
                ..NO_GUARANTEE
            },
        ),
    ),
];

#[test]
fn test_kinds() {
    let mut model = Model::new("measure_semantics");
    check_table("kinds", KINDS, |row, (label, expected), cells| {
        let measure = measure_form(&mut model, row);
        let measure_kind = measure.kind();
        cells.eq("kind", kind(measure_kind), label.to_string());
        cells.eq(
            "measure_type",
            measure.measure_type(),
            label.split(" · ").next().unwrap(),
        );
        cells.eq(
            "is_additive",
            measure_kind.is_additive(),
            expected.is_additive,
        );
        cells.eq(
            "is_calculated",
            measure_kind.is_calculated(),
            expected.is_calculated,
        );
        cells.eq(
            "is_stored_as_state",
            measure_kind.is_stored_as_state(),
            expected.is_stored_as_state,
        );
        cells.eq(
            "survives_row_multiplication",
            measure_kind.survives_row_multiplication(),
            expected.survives_row_multiplication,
        );
        cells.eq(
            "regular_in_multiplied",
            measure_kind.regular_in_multiplied().map(|k| kind(&k)),
            owned(expected.regular_in_multiplied),
        );
        cells.eq(
            "into_multiplied",
            kind(&measure_kind.into_multiplied()),
            expected
                .into_multiplied_changes_to
                .unwrap_or(label)
                .to_string(),
        );
    });
}

/// How the aggregate of each kind behaves over a single row, over partial
/// aggregates and over a rollup column.
struct AggregationForms {
    on_single_row: SingleRow,
    partial_merge: Option<&'static str>,
    pre_aggregate_wrap: &'static str,
}

const AGGREGATION_FORMS: &[(&str, AggregationForms)] = &[
    (
        "base.count",
        AggregationForms {
            on_single_row: SingleRow::NotNullIndicator,
            partial_merge: Some("sum()"),
            pre_aggregate_wrap: "sum()",
        },
    ),
    (
        "composite_pk.count",
        AggregationForms {
            on_single_row: SingleRow::NotNullIndicator,
            partial_merge: Some("sum()"),
            pre_aggregate_wrap: "sum()",
        },
    ),
    (
        "no_pk.count",
        AggregationForms {
            on_single_row: SingleRow::NotNullIndicator,
            partial_merge: Some("sum()"),
            pre_aggregate_wrap: "sum()",
        },
    ),
    (
        "base.count_sql",
        AggregationForms {
            on_single_row: SingleRow::NotNullIndicator,
            partial_merge: Some("sum()"),
            pre_aggregate_wrap: "sum()",
        },
    ),
    (
        "base.sum",
        AggregationForms {
            on_single_row: SingleRow::Value,
            partial_merge: Some("sum()"),
            pre_aggregate_wrap: "sum()",
        },
    ),
    (
        "base.avg",
        AggregationForms {
            on_single_row: SingleRow::Value,
            partial_merge: None,
            pre_aggregate_wrap: "sum()",
        },
    ),
    (
        "base.min",
        AggregationForms {
            on_single_row: SingleRow::Value,
            partial_merge: Some("min()"),
            pre_aggregate_wrap: "min()",
        },
    ),
    (
        "base.max",
        AggregationForms {
            on_single_row: SingleRow::Value,
            partial_merge: Some("max()"),
            pre_aggregate_wrap: "max()",
        },
    ),
    (
        "base.count_distinct",
        AggregationForms {
            on_single_row: SingleRow::NotNullIndicator,
            partial_merge: None,
            pre_aggregate_wrap: "sum()",
        },
    ),
    (
        "base.count_distinct_approx",
        AggregationForms {
            on_single_row: SingleRow::NotNullIndicator,
            partial_merge: Some("approx count distinct"),
            pre_aggregate_wrap: "approx count distinct",
        },
    ),
    (
        "base.number_agg",
        AggregationForms {
            on_single_row: SingleRow::Value,
            partial_merge: None,
            pre_aggregate_wrap: "sum()",
        },
    ),
    (
        "base.number",
        AggregationForms {
            on_single_row: SingleRow::Value,
            partial_merge: None,
            pre_aggregate_wrap: "sum()",
        },
    ),
    (
        "base.string",
        AggregationForms {
            on_single_row: SingleRow::Value,
            partial_merge: None,
            pre_aggregate_wrap: "max()",
        },
    ),
    (
        "base.time",
        AggregationForms {
            on_single_row: SingleRow::Value,
            partial_merge: None,
            pre_aggregate_wrap: "max()",
        },
    ),
    (
        "base.boolean",
        AggregationForms {
            on_single_row: SingleRow::Value,
            partial_merge: None,
            pre_aggregate_wrap: "max()",
        },
    ),
    (
        "base.rank",
        AggregationForms {
            on_single_row: SingleRow::Value,
            partial_merge: None,
            pre_aggregate_wrap: "sum()",
        },
    ),
    (
        "into_multiplied(base.count)",
        AggregationForms {
            on_single_row: SingleRow::NotNullIndicator,
            partial_merge: None,
            pre_aggregate_wrap: "sum()",
        },
    ),
    (
        "as_state(base.count_distinct_approx)",
        AggregationForms {
            on_single_row: SingleRow::NotNullIndicator,
            partial_merge: Some("approx count distinct"),
            pre_aggregate_wrap: "approx state",
        },
    ),
];

#[test]
fn test_aggregation_forms() {
    let mut model = Model::new("measure_semantics");
    check_table(
        "aggregation forms",
        AGGREGATION_FORMS,
        |row, expected, cells| {
            let measure = measure_form(&mut model, row);
            let measure_kind = measure.kind();
            cells.eq(
                "on_single_row",
                measure_kind.aggregate_wrap().on_single_row(),
                expected.on_single_row,
            );
            cells.eq(
                "partial_merge",
                measure_kind.partial_merge().map(|w| wrap(&w)),
                owned(expected.partial_merge),
            );
            cells.eq(
                "pre_aggregate_wrap",
                wrap(&measure_kind.pre_aggregate_wrap()),
                expected.pre_aggregate_wrap.to_string(),
            );
        },
    );
}

/// How each kind turns the rows it reads into its value.
struct RowReading {
    row_combination: RowCombination,
    is_state_form: bool,
    aggregates_rows_into_value: bool,
}

const AGGREGATE: RowReading = RowReading {
    row_combination: RowCombination::Aggregate,
    is_state_form: false,
    aggregates_rows_into_value: true,
};

const EXPRESSION: RowReading = RowReading {
    row_combination: RowCombination::Expression,
    is_state_form: false,
    aggregates_rows_into_value: false,
};

const RANK: RowReading = RowReading {
    row_combination: RowCombination::Rank,
    is_state_form: false,
    aggregates_rows_into_value: false,
};

const ROW_READINGS: &[(&str, RowReading)] = &[
    ("base.count", AGGREGATE),
    ("composite_pk.count", AGGREGATE),
    ("no_pk.count", AGGREGATE),
    ("base.count_sql", AGGREGATE),
    ("base.sum", AGGREGATE),
    ("base.avg", AGGREGATE),
    ("base.min", AGGREGATE),
    ("base.max", AGGREGATE),
    ("base.count_distinct", AGGREGATE),
    ("base.count_distinct_approx", AGGREGATE),
    ("base.number_agg", AGGREGATE),
    ("base.number", EXPRESSION),
    ("base.string", EXPRESSION),
    ("base.time", EXPRESSION),
    ("base.boolean", EXPRESSION),
    ("base.rank", RANK),
    ("into_multiplied(base.count)", AGGREGATE),
    (
        "as_state(base.count_distinct_approx)",
        RowReading {
            is_state_form: true,
            aggregates_rows_into_value: false,
            ..AGGREGATE
        },
    ),
];

#[test]
fn test_row_readings() {
    let mut model = Model::new("measure_semantics");
    check_table("row readings", ROW_READINGS, |row, expected, cells| {
        let measure_kind = measure_form(&mut model, row).kind().clone();
        cells.eq(
            "row_combination",
            measure_kind.row_combination(),
            expected.row_combination,
        );
        cells.eq(
            "is_state_form",
            measure_kind.is_state_form(),
            expected.is_state_form,
        );
        cells.eq(
            "aggregates_rows_into_value",
            measure_kind.aggregates_rows_into_value(),
            expected.aggregates_rows_into_value,
        );
    });
}

/// What the measure as a whole answers, on top of its kind: a multi-stage
/// measure, a rolling window and a time-shift proxy change the answers.
struct MeasureAnswers {
    is_rollup_additive: bool,
    is_calculated: bool,
    is_rolling_window: bool,
    time_shift_proxy_target: Option<&'static str>,
    rollup_kind: &'static str,
}

const PLAIN_SUM: MeasureAnswers = MeasureAnswers {
    is_rollup_additive: true,
    is_calculated: false,
    is_rolling_window: false,
    time_shift_proxy_target: None,
    rollup_kind: "sum · sum()",
};

const NUMBER_OVER_SUM: MeasureAnswers = MeasureAnswers {
    is_rollup_additive: false,
    is_calculated: true,
    rollup_kind: "number · as is",
    ..PLAIN_SUM
};

/// A time-shift proxy reading `base.sum`: it rolls up like the sum it reads.
const SHIFTED_SUM: MeasureAnswers = MeasureAnswers {
    is_calculated: true,
    time_shift_proxy_target: Some(r#"Measure("base.sum")"#),
    ..PLAIN_SUM
};

const MEASURES: &[(&str, MeasureAnswers)] = &[
    ("base.sum", PLAIN_SUM),
    ("base.number", NUMBER_OVER_SUM),
    (
        "base.rolling",
        MeasureAnswers {
            is_rollup_additive: false,
            is_rolling_window: true,
            ..PLAIN_SUM
        },
    ),
    (
        "base.multi_stage",
        MeasureAnswers {
            is_rollup_additive: false,
            ..PLAIN_SUM
        },
    ),
    ("base.multi_stage_number", NUMBER_OVER_SUM),
    (
        "base.multi_stage_rolling",
        MeasureAnswers {
            is_rollup_additive: false,
            is_rolling_window: true,
            ..PLAIN_SUM
        },
    ),
    ("base.shifted", SHIFTED_SUM),
    (
        "base.shifted_sum",
        MeasureAnswers {
            is_calculated: false,
            ..SHIFTED_SUM
        },
    ),
    (
        "base.shifted_count_distinct",
        MeasureAnswers {
            is_rollup_additive: false,
            rollup_kind: "countDistinct · count distinct",
            ..PLAIN_SUM
        },
    ),
    (
        "base.shifted_approx",
        MeasureAnswers {
            time_shift_proxy_target: Some(r#"Measure("base.count_distinct_approx")"#),
            rollup_kind: "countDistinctApprox · approx count distinct",
            ..SHIFTED_SUM
        },
    ),
    // A proxy over a proxy rolls up by the measure at the end of the chain.
    (
        "base.shifted_shifted",
        MeasureAnswers {
            time_shift_proxy_target: Some(r#"Measure("base.shifted")"#),
            ..SHIFTED_SUM
        },
    ),
    (
        "base.shifted_rolling",
        MeasureAnswers {
            is_rollup_additive: false,
            time_shift_proxy_target: Some(r#"Measure("base.rolling")"#),
            ..SHIFTED_SUM
        },
    ),
    ("base.shifted_expression", NUMBER_OVER_SUM),
    ("base.shifted_grain", NUMBER_OVER_SUM),
    ("base.shifted_filtered", NUMBER_OVER_SUM),
];

#[test]
fn test_measures() {
    let mut model = Model::new("measure_semantics");
    check_table("measures", MEASURES, |member, expected, cells| {
        let measure = model.member(member).as_measure().unwrap();
        cells.eq(
            "is_rollup_additive",
            measure.is_rollup_additive(),
            expected.is_rollup_additive,
        );
        cells.eq(
            "is_calculated",
            measure.is_calculated(),
            expected.is_calculated,
        );
        cells.eq(
            "is_rolling_window",
            measure.is_rolling_window(),
            expected.is_rolling_window,
        );
        cells.eq(
            "is_cumulative",
            measure.is_cumulative(),
            expected.is_rolling_window,
        );
        cells.eq(
            "time_shift_proxy_target",
            measure.time_shift_proxy_target().as_ref().map(sym),
            owned(expected.time_shift_proxy_target),
        );
        cells.eq(
            "rollup_kind",
            kind(&measure.rollup_kind()),
            expected.rollup_kind.to_string(),
        );
    });
}

/// The filters and ordering a measure carries besides its value.
struct Modifiers {
    measure_filters: usize,
    measure_drill_filters: usize,
    measure_order_by: &'static [&'static str],
}

const NO_MODIFIERS: Modifiers = Modifiers {
    measure_filters: 0,
    measure_drill_filters: 0,
    measure_order_by: &[],
};

const MODIFIERS: &[(&str, Modifiers)] = &[
    ("base.sum", NO_MODIFIERS),
    (
        "base.filtered",
        Modifiers {
            measure_filters: 2,
            ..NO_MODIFIERS
        },
    ),
    (
        "base.drill_filtered",
        Modifiers {
            measure_drill_filters: 1,
            ..NO_MODIFIERS
        },
    ),
    (
        "base.ordered",
        Modifiers {
            measure_order_by: &["asc", "desc"],
            ..NO_MODIFIERS
        },
    ),
    (
        "base.multi_stage_rank",
        Modifiers {
            measure_order_by: &["desc"],
            ..NO_MODIFIERS
        },
    ),
];

#[test]
fn test_modifiers() {
    let mut model = Model::new("measure_semantics");
    check_table("modifiers", MODIFIERS, |member, expected, cells| {
        let measure = model.member(member).as_measure().unwrap();
        cells.eq(
            "measure_filters",
            measure.measure_filters().len(),
            expected.measure_filters,
        );
        cells.eq(
            "measure_drill_filters",
            measure.measure_drill_filters().len(),
            expected.measure_drill_filters,
        );
        cells.eq(
            "measure_order_by",
            measure
                .measure_order_by()
                .iter()
                .map(|order| order.direction().clone())
                .collect::<Vec<_>>(),
            strings(expected.measure_order_by),
        );
    });
}

fn render_modifiers() -> Vec<MeasureRenderModifier> {
    vec![
        MeasureRenderModifier::RollingMerge,
        MeasureRenderModifier::MultiStageRank { partition: vec![] },
        MeasureRenderModifier::MultiStageWindow { partition: vec![] },
    ]
}

/// Which render forms a measure takes beyond `RawValue` and
/// `UngroupedFinal`, which every measure takes.
const RENDER_MODIFIERS: &[(&str, &[&str])] = &[
    ("base.sum", &[]),
    ("base.count", &[]),
    ("base.rank", &[]),
    ("base.rolling", &["RollingMerge"]),
    ("base.multi_stage", &["MultiStageWindow"]),
    ("base.multi_stage_number", &[]),
    (
        "base.multi_stage_rank",
        &["MultiStageRank", "MultiStageWindow"],
    ),
    (
        "base.multi_stage_rolling",
        &["RollingMerge", "MultiStageWindow"],
    ),
];

#[test]
fn test_render_modifiers() {
    let mut model = Model::new("measure_semantics");
    check_table(
        "render modifiers",
        RENDER_MODIFIERS,
        |member, expected, cells| {
            let measure = model.member(member).as_measure().unwrap();
            for always in [
                MeasureRenderModifier::RawValue,
                MeasureRenderModifier::UngroupedFinal,
            ] {
                cells.eq(
                    modifier_name(&always),
                    always.ensure_applies_to(&measure).is_ok(),
                    true,
                );
            }
            cells.eq(
                "ensure_applies_to",
                render_modifiers()
                    .iter()
                    .filter(|modifier| modifier.ensure_applies_to(&measure).is_ok())
                    .map(modifier_name)
                    .collect::<Vec<_>>(),
                expected.to_vec(),
            );
        },
    );
}
