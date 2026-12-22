//! The filters a multi-stage member's `filter.include` adds to its stage, from
//! the member to what the stage planner reads, and when an invalid one is reported.

use super::{tree, Filters};
use crate::planner::filter::{FilterItem, IncludeFilters};
use crate::planner::{MemberSymbol, MultiStageFilter};
use crate::tests::contract::table::check_table;
use std::rc::Rc;

fn directive(member: &Rc<MemberSymbol>) -> MultiStageFilter {
    let multi_stage = match member.as_measure() {
        Ok(measure) => measure.multi_stage().cloned(),
        Err(_) => member.as_dimension().unwrap().multi_stage().cloned(),
    };
    multi_stage.and_then(|m| m.filter).unwrap()
}

/// The trees of each bucket, in order.
struct Included {
    dimension: &'static [&'static str],
    time: &'static [&'static str],
    measure: &'static [&'static str],
}

const INCLUDED: &[(&str, Included)] = &[
    (
        "base.no_include",
        Included {
            dimension: &[],
            time: &[],
            measure: &[],
        },
    ),
    (
        "base.mixed",
        Included {
            dimension: &[
                r#"MemberExpression("base.segment") Equal ["true"]"#,
                r#"OR(Dimension("base.col") Equal ["a"]; Dimension("base.col") NotSet [])"#,
            ],
            time: &[
                r#"TimeDimension("base.col_time_day")[no granularity]{2024-01-01..2024-01-31T23:59:59.999} InDateRange ["2024-01-01", "2024-01-31"]"#,
            ],
            measure: &[r#"Measure("base.count") Gt ["1"]"#],
        },
    ),
    (
        "base.dim_mixed",
        Included {
            dimension: &[
                r#"Dimension("base.col") NotEqual ["archived"]"#,
                r#"MemberExpression("base.segment") Equal ["true"]"#,
            ],
            time: &[],
            measure: &[],
        },
    ),
];

#[test]
fn test_included() {
    let model = Filters::new("include");
    check_table("included", INCLUDED, |member, expected, cells| {
        let filter = directive(&model.member(member));
        let included = IncludeFilters::compile(&filter.include, &model.query_tools()).unwrap();
        let trees = |items: &[FilterItem]| items.iter().map(tree).collect::<Vec<_>>();
        cells.eq(
            "dimension",
            trees(&included.dimension),
            expected.dimension.iter().map(|t| t.to_string()).collect(),
        );
        cells.eq(
            "time",
            trees(&included.time_dimension),
            expected.time.iter().map(|t| t.to_string()).collect(),
        );
        cells.eq(
            "measure",
            trees(&included.measure),
            expected.measure.iter().map(|t| t.to_string()).collect(),
        );
    });
}

/// The step of a query that reports an invalid `include`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Step {
    Symbol,
    Planning,
}

const INVALID: &[(&str, (Step, &str))] = &[
    (
        "base.unknown_member",
        (Step::Symbol, "Cannot resolve: missing"),
    ),
    (
        "base.no_operator",
        (
            Step::Symbol,
            "Member and operator attributes is required for filter",
        ),
    ),
    (
        "base.unknown_operator",
        (Step::Planning, "Unknown filter operator matches"),
    ),
    (
        "base.mixed_group",
        (
            Step::Planning,
            "You cannot use dimension and measure in same condition",
        ),
    ),
    (
        "base.bad_date",
        (
            Step::Planning,
            "Can't parse date '01/02/2024'. Use an absolute date or one of: this / last / next <unit>, last / next <n> <units>, today, yesterday, tomorrow",
        ),
    ),
    (
        "base.bad_number",
        (
            Step::Planning,
            "Invalid value 'abc' in a filter on the number member 'base.col_number': expected a decimal number such as 42, -1.5 or 1e3",
        ),
    ),
];

#[test]
fn test_invalid() {
    let model = Filters::new("include");
    check_table("invalid", INVALID, |member, (step, message), cells| {
        let symbol = model.context().create_symbol(member).err();
        let reported_by = match symbol {
            Some(_) => Step::Symbol,
            None => Step::Planning,
        };
        cells.eq("reported by", reported_by, *step);
        let query = format!("measures:\n  - {member}\ndimensions:\n  - base.col\n");
        cells.eq(
            "query error",
            model.context().build_sql(&query).err().map(|e| e.message),
            Some(message.to_string()),
        );
    });
}
