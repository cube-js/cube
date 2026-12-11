//! `FILTER_PARAMS` puts param markers (`$_N_$`) into a member's SQL, and every
//! place that decides whether that SQL needs parentheses scans it. A marker has
//! the shape of a dollar-quote opener: read as one, it hides the SQL after it
//! from the scan, operators included. The members below put their operator
//! after the first marker for that reason.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

fn schema() -> MockSchema {
    MockSchema::from_yaml(indoc! {"
        cubes:
            - name: orders
              sql: \"SELECT * FROM orders\"
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
                  - name: event_date
                    type: time
                    sql: event_date
                  - name: stage
                    type: string
                    sql: \"CASE WHEN {FILTER_PARAMS:orders.event_date:[CUBE.event_date] >= %0} THEN '导入期' ELSE '成熟期' END\"
                  - name: in_range
                    type: boolean
                    sql: \"{FILTER_PARAMS:orders.event_date:[CUBE.event_date] >= %0} AND {FILTER_PARAMS:orders.event_date:[CUBE.event_date] <= %1}\"
                  - name: out_of_range
                    type: boolean
                    sql: \"NOT {CUBE.in_range}\"
                  - name: range_start_next_day
                    type: time
                    sql: \"{FILTER_PARAMS:orders.event_date:%0::timestamp} + interval '1 day'\"
              measures:
                  - name: count
                    type: count
                  - name: range_days
                    type: number
                    case:
                      when: []
                      else:
                        label:
                          sql: \"{FILTER_PARAMS:orders.event_date:%1::date} - {FILTER_PARAMS:orders.event_date:%0::date}\"
                  - name: range_weeks
                    type: number
                    sql: \"{range_days} / 7\"
    "})
    .unwrap()
}

const DATE_RANGE: &str = indoc! {"
    time_dimensions:
      - dimension: orders.event_date
        dateRange:
          - \"2026-12-01\"
          - \"2026-12-09\"
"};

fn build(query: &str) -> String {
    let ctx = TestContext::new(schema()).unwrap();
    let (sql, _) = ctx
        .build_sql_and_params(&format!("{}{}", query, DATE_RANGE))
        .unwrap();
    sql
}

fn assert_contains(sql: &str, expected: &str) {
    assert!(
        sql.contains(expected),
        "expected: {}\nsql: {}",
        expected,
        sql
    );
}

// https://github.com/cube-js/cube/issues/13458: the scan for the closing
// delimiter panicked inside the multi-byte literal.
#[test]
fn filter_on_member_with_marker_before_non_ascii_literal() {
    let sql = build(indoc! {"
        measures:
          - orders.count
        filters:
          - member: orders.stage
            operator: equals
            values:
              - \"成熟期\"
    "});

    assert_contains(
        &sql,
        "(CASE WHEN (\"orders\".event_date >= $3) THEN '导入期' ELSE '成熟期' END = $4)",
    );
}

// Unparenthesized, `=` would bind to the last comparison only.
#[test]
fn filter_on_compound_member_starting_with_marker() {
    let sql = build(indoc! {"
        measures:
          - orders.count
        filters:
          - member: orders.in_range
            operator: equals
            values:
              - \"true\"
    "});

    assert_contains(
        &sql,
        "(((\"orders\".event_date >= $3) AND (\"orders\".event_date <= $4)) = $5::boolean)",
    );
}

#[test]
fn reference_to_compound_member_starting_with_marker() {
    let sql = build(indoc! {"
        measures:
          - orders.count
        dimensions:
          - orders.out_of_range
    "});

    assert_contains(
        &sql,
        "NOT ((\"orders\".event_date >= $1) AND (\"orders\".event_date <= $2)) \"orders__out_of_range\"",
    );
}

// The time zone conversion appends a cast, which binds tighter than `+`.
#[test]
fn time_zone_conversion_of_compound_member_starting_with_marker() {
    let ctx = TestContext::new(schema()).unwrap();
    let (sql, _) = ctx
        .build_sql_and_params(indoc! {"
            measures:
              - orders.count
            time_dimensions:
              - dimension: orders.event_date
                dateRange:
                  - \"2026-12-01\"
                  - \"2026-12-09\"
              - dimension: orders.range_start_next_day
                granularity: day
        "})
        .unwrap();

    assert_contains(
        &sql,
        "((($1::timestamp) + interval '1 day')::timestamptz AT TIME ZONE 'UTC')",
    );
}

#[test]
fn branchless_case_value_starting_with_marker() {
    let sql = build(indoc! {"
        measures:
          - orders.range_weeks
    "});

    assert_contains(
        &sql,
        "(($1::date) - ($2::date)) / 7 \"orders__range_weeks\"",
    );
}
