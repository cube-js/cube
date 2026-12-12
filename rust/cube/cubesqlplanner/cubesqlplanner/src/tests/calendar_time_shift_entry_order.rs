//! A measure that shifts by `type` and `interval` uses the calendar entry with
//! `sql` for them, even when a named entry with the same `type` and `interval`
//! is listed first.

use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::formatdoc;

const NAMED: &str = "{ name: prior_calendar_year, type: prior, interval: 1 year }";
const MAPPED: &str = r#"{ type: prior, interval: 1 year, sql: "{CUBE}.same_weekday_last_year" }"#;

/// Narrows the scan of `orders` only where `prior_calendar_year` is applied.
const BINDING: &str = "FILTER_PARAMS:fiscal_calendar.date@prior_calendar_year:\
                       created_at >= (%0)::date - 365 AND created_at <= (%1)::date - 365";
const BAND: &str = "created_at >= ";

fn context(entries: &[&str]) -> TestContext {
    let entries = entries.join(", ");
    let yaml = formatdoc! {r#"
        cubes:
          - name: fiscal_calendar
            calendar: true
            sql: "SELECT * FROM fiscal_calendar"
            dimensions:
              - name: date
                sql: calendar_date
                type: time
                primary_key: true
                time_shift: [{entries}]

          - name: orders
            sql: "SELECT * FROM orders WHERE {{{BINDING}}}"
            joins:
              - name: fiscal_calendar
                relationship: many_to_one
                sql: "{{CUBE}}.created_at = {{fiscal_calendar.date}}"
            dimensions:
              - name: id
                sql: id
                type: number
                primary_key: true
            measures:
              - name: revenue
                sql: amount
                type: sum
              - name: revenue_prior_year
                multi_stage: true
                sql: "{{revenue}}"
                type: number
                time_shift:
                  - type: prior
                    interval: 1 year
              - name: revenue_prior_calendar_year
                multi_stage: true
                sql: "{{revenue}}"
                type: number
                time_shift:
                  - name: prior_calendar_year
    "#};
    TestContext::new(MockSchema::from_yaml(&yaml).unwrap()).unwrap()
}

fn sql_for(entries: &[&str], measure: &str) -> String {
    let query = formatdoc! {r#"
        measures:
          - orders.{measure}
        time_dimensions:
          - dimension: fiscal_calendar.date
            granularity: month
            dateRange:
              - "2025-01-01"
              - "2025-03-31"
    "#};
    context(entries).build_sql(&query).unwrap()
}

const MAPPED_JOIN: &str = "= \"fiscal_calendar\".same_weekday_last_year";
const INTERVAL_JOIN: &str = "\"fiscal_calendar\".calendar_date + interval";

fn assert_reads_mapped_column(sql: &str) {
    assert!(sql.contains(MAPPED_JOIN), "missing the mapped join:\n{sql}");
    assert!(
        !sql.contains(INTERVAL_JOIN),
        "unexpected interval join:\n{sql}"
    );
}

fn assert_adds_interval(sql: &str) {
    assert!(
        sql.contains(INTERVAL_JOIN),
        "missing the interval join:\n{sql}"
    );
    assert!(!sql.contains(MAPPED_JOIN), "unexpected mapped join:\n{sql}");
}

#[test]
fn interval_measure_reads_the_mapped_column_in_either_order() {
    let named_first = sql_for(&[NAMED, MAPPED], "revenue_prior_year");
    let mapped_first = sql_for(&[MAPPED, NAMED], "revenue_prior_year");
    assert_reads_mapped_column(&named_first);
    assert_reads_mapped_column(&mapped_first);
    assert_eq!(named_first, mapped_first);
}

#[test]
fn named_measure_shifts_by_the_interval_of_its_entry() {
    for entries in [[NAMED, MAPPED], [MAPPED, NAMED]] {
        assert_adds_interval(&sql_for(&entries, "revenue_prior_calendar_year"));
    }
}

#[test]
fn interval_measure_falls_back_to_the_named_entry_without_a_mapped_one() {
    assert_adds_interval(&sql_for(&[NAMED], "revenue_prior_year"));
}

#[test]
fn a_binding_for_the_named_entry_follows_the_entry_the_measure_uses() {
    for entries in [[NAMED, MAPPED], [MAPPED, NAMED]] {
        assert!(!sql_for(&entries, "revenue_prior_year").contains(BAND));
        assert!(sql_for(&entries, "revenue_prior_calendar_year").contains(BAND));
    }
    assert!(sql_for(&[NAMED], "revenue_prior_year").contains(BAND));
}
