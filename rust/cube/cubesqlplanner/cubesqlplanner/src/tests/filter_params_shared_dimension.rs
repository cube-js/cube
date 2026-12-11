use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

// One fact with two date roles, each pushed down into the fact's `sql` by its
// own FILTER_PARAMS binding. The view's shared `day` is remapped per role.
fn own_dates_schema() -> MockSchema {
    MockSchema::from_yaml(indoc! {"
        cubes:
            - name: tickets
              sql: \"SELECT * FROM tickets WHERE {FILTER_PARAMS_COLUMN:tickets.opened_at:opened_at} AND {FILTER_PARAMS_COLUMN:tickets.resolved_at:resolved_at}\"
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
                  - name: opened_at
                    type: time
                    sql: opened_at
                  - name: resolved_at
                    type: time
                    sql: resolved_at
              measures:
                  - name: count
                    type: count
        views:
            - name: support
              dimensions:
                  - name: day
                    shared: true
              cubes:
                  - join_path: tickets
                    alias: opened
                    prefix: true
                    includes:
                        - count
                    dimension_remap:
                        day: tickets.opened_at
                  - join_path: tickets
                    alias: resolved
                    prefix: true
                    includes:
                        - count
                    dimension_remap:
                        day: tickets.resolved_at
    "})
    .unwrap()
}

// A fact whose `sql` pushes a calendar filter down onto its own date column,
// with the view's shared `day` remapped to that calendar.
fn calendar_schema() -> MockSchema {
    MockSchema::from_yaml(indoc! {"
        cubes:
            - name: calendar
              sql_table: calendar
              dimensions:
                  - name: date
                    type: time
                    sql: date
                    primary_key: true
            - name: tickets
              sql: \"SELECT * FROM tickets WHERE {FILTER_PARAMS_COLUMN:calendar.date:opened_at}\"
              joins:
                  - name: calendar
                    sql: \"{CUBE}.opened_at = {calendar.date}\"
                    relationship: many_to_one
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
              measures:
                  - name: count
                    type: count
        views:
            - name: support
              dimensions:
                  - name: day
                    shared: true
              cubes:
                  - join_path: tickets
                    includes:
                        - count
                    dimension_remap:
                        day: tickets.calendar.date
    "})
    .unwrap()
}

const DATE_RANGE: &str = "dateRange: [\"2026-01-01\", \"2026-01-31\"]";

fn time_dimension_query(measures: &[&str]) -> String {
    let measures = measures
        .iter()
        .map(|m| format!("  - {m}\n"))
        .collect::<String>();
    format!(
        "measures:\n{measures}time_dimensions:\n  - dimension: support.day\n    granularity: day\n    {DATE_RANGE}\n"
    )
}

fn fact_scans(sql: &str) -> Vec<&str> {
    sql.match_indices("SELECT * FROM tickets WHERE ")
        .map(|(start, _)| {
            let scan = &sql[start..];
            &scan[..scan.find(")  AS").unwrap_or(scan.len())]
        })
        .collect()
}

#[test]
fn each_role_pushes_the_shared_dimension_filter_into_its_own_binding() {
    let ctx = TestContext::new(own_dates_schema()).unwrap();
    let (sql, _) = ctx
        .build_sql_and_params(&time_dimension_query(&[
            "support.opened_count",
            "support.resolved_count",
        ]))
        .unwrap();

    let scans = fact_scans(&sql);
    assert_eq!(scans.len(), 2, "one fact scan per role\nsql: {sql}");
    let opened = scans.iter().find(|s| s.contains("(opened_at >=")).unwrap();
    let resolved = scans
        .iter()
        .find(|s| s.contains("(resolved_at >="))
        .unwrap();
    assert!(
        opened.ends_with("AND 1 = 1"),
        "the opened leg must leave the resolved binding open\nscan: {opened}"
    );
    assert!(
        resolved.contains("WHERE 1 = 1 AND"),
        "the resolved leg must leave the opened binding open\nscan: {resolved}"
    );
}

#[test]
fn one_role_pushes_the_shared_dimension_filter_into_its_binding_only() {
    let ctx = TestContext::new(own_dates_schema()).unwrap();
    let (sql, _) = ctx
        .build_sql_and_params(&time_dimension_query(&["support.resolved_count"]))
        .unwrap();

    let scans = fact_scans(&sql);
    assert_eq!(scans.len(), 1, "sql: {sql}");
    assert!(
        scans[0].contains("WHERE 1 = 1 AND (resolved_at >="),
        "scan: {}",
        scans[0]
    );
}

#[test]
fn shared_dimension_remapped_to_a_calendar_pushes_its_filter_into_the_fact() {
    let ctx = TestContext::new(calendar_schema()).unwrap();
    let (sql, _) = ctx
        .build_sql_and_params(&time_dimension_query(&["support.count"]))
        .unwrap();

    let scans = fact_scans(&sql);
    assert_eq!(scans.len(), 1, "sql: {sql}");
    assert!(
        scans[0].contains("WHERE (opened_at >="),
        "the calendar filter must render inside the fact's sql\nscan: {}",
        scans[0]
    );
}
