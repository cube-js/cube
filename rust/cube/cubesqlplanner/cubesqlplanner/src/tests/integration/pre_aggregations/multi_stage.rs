use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;
use itertools::Itertools;

const SEED: &str = "integration_multi_stage_tables.sql";
const YAML: &str = "common/integration_multi_stage_multiplied_pre_agg.yaml";

#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_time_shift_pre_agg_with_leaf_measure() {
    // Pre-aggregation stores only the base (leaf) measure total_lifetime_value.
    // The matcher refuses simple-match for the multi-stage measure (so its
    // time_shift semantics is preserved) and falls back to multi-stage leaf
    // rewrite: two CTEs are produced (shifted + non-shifted), each backed by
    // the same pre-aggregation with its own date_range.
    let schema = MockSchema::from_yaml_file(YAML)
        .only_pre_aggregations(&["customers_lifetime_by_returns_month"]);
    let ctx = TestContext::new(schema).unwrap();

    let query = indoc! {r#"
        measures:
          - customers.total_lifetime_value
          - customers.total_lifetime_value_prev_month_by_returns
        time_dimensions:
          - dimension: returns.created_at
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
        order:
          - id: returns.created_at
    "#};

    let (_sql, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    let names: Vec<&str> = pre_aggrs.iter().map(|u| u.name().as_str()).collect();

    assert_eq!(
        pre_aggrs.len(),
        2,
        "Expected 2 usages (shifted + unshifted leaf); got {:?}",
        names
    );
    assert!(
        names
            .iter()
            .all(|n| *n == "customers_lifetime_by_returns_month"),
        "Both usages must be customers_lifetime_by_returns_month; got {:?}",
        names
    );

    let shifted_range = Some((
        "2023-12-01T00:00:00.000".to_string(),
        "2024-02-29T23:59:59.999".to_string(),
    ));
    let original_range = Some((
        "2024-01-01T00:00:00.000".to_string(),
        "2024-03-31T23:59:59.999".to_string(),
    ));
    let shifted = pre_aggrs
        .iter()
        .find(|u| u.date_range == shifted_range)
        .expect("Expected a usage with shifted date_range");
    let unshifted = pre_aggrs
        .iter()
        .find(|u| u.date_range == original_range)
        .expect("Expected a usage with original date_range");
    assert_ne!(
        shifted.index, unshifted.index,
        "Shifted and unshifted usages must have different usage indexes"
    );

    if let Some(result) = ctx.try_execute(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_time_shift_pre_agg_with_leaf_measure_via_view() {
    // Same shape as test_multi_stage_time_shift_pre_agg_with_leaf_measure, but
    // through a view: the time dimension filter is view-qualified while the
    // accumulated time shifts are keyed by the underlying cube member. The
    // shifted leaf must still get its own widened date_range.
    //
    // The widened range only decides which rollup partitions are loaded, so
    // the assertions on the usages are what guard it; the executed rows are a
    // parity check against the cube-level query.
    let schema = MockSchema::from_yaml_file(YAML)
        .only_pre_aggregations(&["customers_lifetime_by_returns_month"]);
    let ctx = TestContext::new(schema).unwrap();

    let query = indoc! {r#"
        measures:
          - customers_view.total_lifetime_value
          - customers_view.total_lifetime_value_prev_month_by_returns
        time_dimensions:
          - dimension: customers_view.created_at
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
        order:
          - id: customers_view.created_at
    "#};

    let (_sql, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    let names: Vec<&str> = pre_aggrs.iter().map(|u| u.name().as_str()).collect();

    assert_eq!(
        pre_aggrs.len(),
        2,
        "Expected 2 usages (shifted + unshifted leaf); got {:?}",
        names
    );
    assert!(
        names
            .iter()
            .all(|n| *n == "customers_lifetime_by_returns_month"),
        "Both usages must be customers_lifetime_by_returns_month; got {:?}",
        names
    );

    let shifted_range = Some((
        "2023-12-01T00:00:00.000".to_string(),
        "2024-02-29T23:59:59.999".to_string(),
    ));
    let original_range = Some((
        "2024-01-01T00:00:00.000".to_string(),
        "2024-03-31T23:59:59.999".to_string(),
    ));
    let shifted = pre_aggrs
        .iter()
        .find(|u| u.date_range == shifted_range)
        .expect("Expected a usage with shifted date_range");
    let unshifted = pre_aggrs
        .iter()
        .find(|u| u.date_range == original_range)
        .expect("Expected a usage with original date_range");
    assert_ne!(
        shifted.index, unshifted.index,
        "Shifted and unshifted usages must have different usage indexes"
    );

    if let Some(result) = ctx.try_execute(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_time_shift_pre_agg_with_multi_stage_measure() {
    let schema = MockSchema::from_yaml_file(YAML)
        .only_pre_aggregations(&["customers_lifetime_prev_month_pre_agg"]);
    let ctx = TestContext::new(schema).unwrap();

    let query = indoc! {r#"
        measures:
          - customers.total_lifetime_value_prev_month_by_returns
        time_dimensions:
          - dimension: returns.created_at
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
        order:
          - id: returns.created_at
    "#};

    let (_sql, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    let names: Vec<&str> = pre_aggrs.iter().map(|u| u.name().as_str()).collect();

    assert_eq!(
        pre_aggrs.len(),
        1,
        "Expected single pre-agg usage when pre-agg directly stores the multi-stage measure; got {:?}",
        names
    );
    assert_eq!(pre_aggrs[0].name(), "customers_lifetime_prev_month_pre_agg");

    if let Some(result) = ctx.try_execute(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_rolling_window_pre_agg_with_multiplied_leaf() {
    // Pre-aggregation stores the base measure at returns.created_at month
    // grain; the query asks for a to_date rolling window whose leaf is an
    // AggregateMultipliedSubquery over the same grain.
    let schema = MockSchema::from_yaml_file(YAML)
        .only_pre_aggregations(&["customers_lifetime_by_returns_month"]);
    let ctx = TestContext::new(schema).unwrap();

    let query = indoc! {r#"
        measures:
          - customers.total_lifetime_value_ytd
        time_dimensions:
          - dimension: returns.created_at
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
    "#};

    let (_sql, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    // The rolling-window leaf measure is the unrolled `*_ytd` symbol whose
    // sql is a raw column, so the matcher can match it neither by name nor
    // by member decomposition — the query goes to raw tables.
    assert!(
        pre_aggrs.is_empty(),
        "Rolling-window leaf is not matchable by name; got {:?}",
        pre_aggrs
            .iter()
            .map(|u| u.name().clone())
            .collect::<Vec<_>>()
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_pre_agg_with_filter_multiplied_leaf() {
    // The filter on returns pulls a one_to_many join into the leaf, so
    // sum(amount) becomes multiplied. The pre-aggregation has no returns
    // members and cannot cover the filter.
    let schema =
        MockSchema::from_yaml_file(YAML).only_pre_aggregations(&["orders_amount_by_month"]);
    let ctx = TestContext::new(schema).unwrap();

    let query = indoc! {r#"
        measures:
          - orders.total_amount
          - orders.amount_prev_month
        filters:
          - member: returns.customer_id
            operator: set
        time_dimensions:
          - dimension: orders.created_at
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
    "#};

    let (_sql, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    assert!(
        pre_aggrs.is_empty(),
        "Pre-agg without the filter dimension must not match; got {:?}",
        pre_aggrs
            .iter()
            .map(|u| u.name().clone())
            .collect::<Vec<_>>()
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_pre_agg_covering_multiplying_filter() {
    // Same query, but the pre-aggregation also stores returns.customer_id —
    // the dimension the multiplying filter applies to, below the one_to_many
    // edge where one order carries several of its values.
    let schema = MockSchema::from_yaml_file(YAML)
        .only_pre_aggregations(&["orders_amount_by_month_and_return_customer"]);
    let ctx = TestContext::new(schema).unwrap();

    let query = indoc! {r#"
        measures:
          - orders.total_amount
          - orders.amount_prev_month
        filters:
          - member: returns.customer_id
            operator: set
        time_dimensions:
          - dimension: orders.created_at
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
    "#};

    let (_sql, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    assert!(
        pre_aggrs.is_empty(),
        "A multiplied rollup must not be summed across a filter-only member; got {:?}",
        pre_aggrs
            .iter()
            .map(|u| u.name().clone())
            .collect::<Vec<_>>()
    );

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}

const DERIVED_YAML: &str = "common/integration_derived_time_dim_shift_pre_agg.yaml";
const DERIVED_SEED: &str = "integration_derived_time_dim_shift_tables.sql";

#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_time_shift_pre_agg_on_derived_time_dimension() {
    // The shift is declared on a time dimension derived from another cube's
    // time dimension, and the pre-aggregation materializes that derived
    // dimension. The shift must reach both the widened date_range and the
    // rollup column the shifted leaf reads.
    let schema = MockSchema::from_yaml_file(DERIVED_YAML)
        .only_pre_aggregations(&["value_by_return_day_month"]);
    let ctx = TestContext::new(schema).unwrap();

    let query = indoc! {r#"
        measures:
          - pa_customers.total_value
          - pa_customers.total_value_prev_month
        time_dimensions:
          - dimension: pa_customers.return_day
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
        order:
          - id: pa_customers.return_day
    "#};

    let (sql, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    let names: Vec<&str> = pre_aggrs.iter().map(|u| u.name().as_str()).collect();

    assert_eq!(
        pre_aggrs.len(),
        2,
        "Expected 2 usages (shifted + unshifted leaf); got {:?}",
        names
    );

    let shifted_range = Some((
        "2023-12-01T00:00:00.000".to_string(),
        "2024-02-29T23:59:59.999".to_string(),
    ));
    let original_range = Some((
        "2024-01-01T00:00:00.000".to_string(),
        "2024-03-31T23:59:59.999".to_string(),
    ));
    assert!(
        pre_aggrs.iter().any(|u| u.date_range == shifted_range),
        "Expected a usage with shifted date_range; got {:?}",
        pre_aggrs.iter().map(|u| u.date_range.clone()).collect_vec()
    );
    assert!(
        pre_aggrs.iter().any(|u| u.date_range == original_range),
        "Expected a usage with original date_range; got {:?}",
        pre_aggrs.iter().map(|u| u.date_range.clone()).collect_vec()
    );

    // The shifted leaf reads the rollup column, so the interval has to be
    // applied to that column — the derived member's own SQL is never
    // expanded here and cannot carry the shift. Every occurrence must sit
    // directly on the column: one landing on an already shifted expression
    // would mean the interval was added twice.
    let shifts = sql.matches("interval '1 month'").count();
    let shifts_on_column = sql
        .matches(r#""pa_customers__return_day_month" + interval '1 month'"#)
        .count();
    assert!(
        shifts > 0,
        "Shifted leaf must offset the pre-aggregation column:\n{}",
        sql
    );
    assert_eq!(
        shifts_on_column, shifts,
        "Every shift must be applied to the rollup column itself:\n{}",
        sql
    );

    if let Some(result) = ctx.try_execute(query, DERIVED_SEED).await {
        insta::assert_snapshot!(result);
    }
}

const MULTI_DEP_YAML: &str = "common/integration_multi_dep_time_dim_shift_pre_agg.yaml";
const MULTI_DEP_SEED: &str = "integration_multi_dep_time_dim_shift_tables.sql";

// A rollup stores one column for a time dimension built from two owned time
// dimensions, while the shift covers only one of them. Offsetting the stored
// column would move every row, including those the shift must leave in place,
// so no offset of that column can reproduce the shifted values and the rollup
// cannot serve the shifted leaf at all.
#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_time_shift_pre_agg_on_partially_shifted_time_dimension() {
    let schema = MockSchema::from_yaml_file(MULTI_DEP_YAML)
        .only_pre_aggregations(&["total_by_effective_month"]);
    let ctx = TestContext::new(schema).unwrap();

    let query = indoc! {r#"
        measures:
          - mdd_events.total
          - mdd_events.total_prev_month
        time_dimensions:
          - dimension: mdd_events.effective_at
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
        order:
          - id: mdd_events.effective_at
    "#};

    let (_sql, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    assert!(
        pre_aggrs.is_empty(),
        "Rollup cannot represent the shifted leaf, so the query must fall back to base SQL; got {:?}",
        pre_aggrs.iter().map(|u| u.name().clone()).collect_vec()
    );

    // Snapshot holds the values the same query produces from base SQL.
    if let Some(result) = ctx.try_execute(query, MULTI_DEP_SEED).await {
        insta::assert_snapshot!(result);
    }
}

// Same partially shifted dimension, but stored under the rollup's `dimensions:`
// while its time dimension carries no shift. A stored dimension is substituted
// by column exactly like a stored time dimension, so reading it unshifted is
// just as wrong and the rollup must be rejected here too.
#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_time_shift_pre_agg_on_partially_shifted_stored_dimension() {
    let schema = MockSchema::from_yaml_file(MULTI_DEP_YAML)
        .only_pre_aggregations(&["total_by_batch_month_with_effective"]);
    let ctx = TestContext::new(schema).unwrap();

    let query = indoc! {r#"
        measures:
          - mdd_events.total
          - mdd_events.total_prev_month
        dimensions:
          - mdd_events.effective_at
        time_dimensions:
          - dimension: mdd_events.batch_at
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
        order:
          - id: mdd_events.batch_at
          - id: mdd_events.effective_at
    "#};

    let (_sql, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    assert!(
        pre_aggrs.is_empty(),
        "Rollup stores the partially shifted dimension as a column, so it cannot serve the shifted leaf; got {:?}",
        pre_aggrs.iter().map(|u| u.name().clone()).collect_vec()
    );

    // Base SQL keeps the row with no happened_at where it is while shifting
    // the rest, which is what no offset of a stored column can reproduce.
    if let Some(result) = ctx.try_execute(query, MULTI_DEP_SEED).await {
        insta::assert_snapshot!(result);
    }
}

// The partially shifted dimension reaches the rollup through a segment this
// time. A stored segment is substituted by column as well, so the same
// rejection applies.
#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_time_shift_pre_agg_on_partially_shifted_stored_segment() {
    let schema = MockSchema::from_yaml_file(MULTI_DEP_YAML)
        .only_pre_aggregations(&["total_by_batch_month_with_segment"]);
    let ctx = TestContext::new(schema).unwrap();

    let query = indoc! {r#"
        measures:
          - mdd_events.total
          - mdd_events.total_prev_month
        segments:
          - mdd_events.recent_effective
        time_dimensions:
          - dimension: mdd_events.batch_at
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
        order:
          - id: mdd_events.batch_at
    "#};

    let (_sql, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    assert!(
        pre_aggrs.is_empty(),
        "Rollup stores a segment built from the partially shifted dimension; got {:?}",
        pre_aggrs.iter().map(|u| u.name().clone()).collect_vec()
    );

    if let Some(result) = ctx.try_execute(query, MULTI_DEP_SEED).await {
        insta::assert_snapshot!(result);
    }
}

// The shifted time dimension is read inside a measure's own SQL this time.
// The rollup stores that measure aggregated from unshifted values, which no
// offset recovers, so it cannot serve the shifted leaf either.
#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_time_shift_pre_agg_on_measure_reading_shifted_dimension() {
    let schema = MockSchema::from_yaml_file(MULTI_DEP_YAML)
        .only_pre_aggregations(&["late_total_by_batch_month"]);
    let ctx = TestContext::new(schema).unwrap();

    let query = indoc! {r#"
        measures:
          - mdd_events.late_total
          - mdd_events.late_prev_month
        time_dimensions:
          - dimension: mdd_events.batch_at
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
        order:
          - id: mdd_events.batch_at
    "#};

    let (_sql, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    assert!(
        pre_aggrs.is_empty(),
        "Rollup stores a measure computed from the shifted dimension; got {:?}",
        pre_aggrs.iter().map(|u| u.name().clone()).collect_vec()
    );

    if let Some(result) = ctx.try_execute(query, MULTI_DEP_SEED).await {
        insta::assert_snapshot!(result);
    }
}

// The stored dimension is a plain reference to the shifted one. Its column
// holds unshifted values and the renderer resolves the reference through to
// what it points at rather than offsetting the column, so the rollup cannot
// serve the shifted leaf.
#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_time_shift_pre_agg_on_stored_reference_dimension() {
    let schema = MockSchema::from_yaml_file(MULTI_DEP_YAML)
        .only_pre_aggregations(&["total_by_batch_month_with_ref"]);
    let ctx = TestContext::new(schema).unwrap();

    let query = indoc! {r#"
        measures:
          - mdd_events.total
          - mdd_events.total_prev_month
        dimensions:
          - mdd_events.happened_at_ref
        time_dimensions:
          - dimension: mdd_events.batch_at
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
        order:
          - id: mdd_events.batch_at
          - id: mdd_events.happened_at_ref
    "#};

    let (_sql, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    assert!(
        pre_aggrs.is_empty(),
        "Rollup stores a reference to the shifted dimension; got {:?}",
        pre_aggrs.iter().map(|u| u.name().clone()).collect_vec()
    );

    if let Some(result) = ctx.try_execute(query, MULTI_DEP_SEED).await {
        insta::assert_snapshot!(result);
    }
}

// The rollup stores a member the shift reaches, but the query never selects
// it, so nothing ever reads that column and the stored measures are still
// usable. Rejecting on a member the query does not read costs a rollup for
// no correctness gain.
#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_time_shift_pre_agg_keeps_rollup_when_unshiftable_member_unused() {
    let schema = MockSchema::from_yaml_file(MULTI_DEP_YAML)
        .only_pre_aggregations(&["total_by_batch_month_with_ref"]);
    let ctx = TestContext::new(schema).unwrap();

    let query = indoc! {r#"
        measures:
          - mdd_events.total
          - mdd_events.total_prev_month
        time_dimensions:
          - dimension: mdd_events.batch_at
            granularity: month
            dateRange:
              - "2024-01-01"
              - "2024-03-31"
        order:
          - id: mdd_events.batch_at
    "#};

    let (_sql, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    assert_eq!(
        pre_aggrs.len(),
        2,
        "Rollup stores happened_at_ref but the query does not select it, so it stays usable"
    );

    // Same values the query produces from base SQL, so keeping the rollup
    // costs nothing in correctness.
    if let Some(result) = ctx.try_execute(query, MULTI_DEP_SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_value_types_combined_over_rollup() {
    // A measure missing for one key (amount_mid_week at completed/NULL) stays NULL
    // without hiding the others on that row, whatever their value type.
    const MULTI_FACT_SEED: &str = "integration_multi_fact_tables.sql";
    let yaml = "common/integration_multi_stage_value_types_pre_agg.yaml";
    let query = indoc! {"
        measures:
          - orders.amount_total
          - orders.amount_label
          - orders.last_order_at
          - orders.has_many_orders
          - orders.amount_mid_week
        dimensions:
          - orders.status
          - orders.size
        order:
          - id: orders.status
          - id: orders.size
        cubestore_union_full_key_aggregate: true
    "};

    let ctx = TestContext::new(MockSchema::from_yaml_file(yaml)).unwrap();
    let (_sql, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    assert!(
        !pre_aggrs.is_empty()
            && pre_aggrs
                .iter()
                .all(|u| u.name() == "orders_by_status_size_day"),
        "Every leaf must read the rollup; got {:?}",
        pre_aggrs.iter().map(|u| u.name()).collect_vec()
    );

    // Same values as the query over the source tables on Postgres.
    if let Some(result) = ctx.try_execute(query, MULTI_FACT_SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_union_combine_with_time_dimension_key() {
    // A time dimension with granularity is one of the keys the branches are combined on.
    const MULTI_FACT_SEED: &str = "integration_multi_fact_tables.sql";
    let yaml = "common/integration_multi_stage_value_types_pre_agg.yaml";
    let query = indoc! {"
        measures:
          - orders.amount_total
          - orders.amount_label
          - orders.amount_mid_week
        dimensions:
          - orders.status
        time_dimensions:
          - dimension: orders.created_at
            granularity: day
        order:
          - id: orders.created_at
          - id: orders.status
        cubestore_union_full_key_aggregate: true
    "};

    let ctx = TestContext::new_with_external_cubestore(MockSchema::from_yaml_file(yaml)).unwrap();
    let sql = ctx.build_sql(query).unwrap();
    assert!(sql.contains("UNION ALL") && !sql.contains("JOIN"), "{sql}");

    // Same values as the query over the source tables on Postgres.
    if let Some(result) = ctx.try_execute(query, MULTI_FACT_SEED).await {
        insta::assert_snapshot!(result);
    }
}

#[test]
fn test_multi_stage_union_combine_can_be_turned_off() {
    let yaml = "common/integration_multi_stage_value_types_pre_agg.yaml";
    let query = |union: bool| {
        format!(
            indoc! {"
                measures:
                  - orders.amount_total
                  - orders.amount_label
                  - orders.amount_mid_week
                dimensions:
                  - orders.status
                  - orders.size
                order:
                  - id: orders.status
                  - id: orders.size
                cubestore_union_full_key_aggregate: {}
            "},
            union
        )
    };

    let ctx = TestContext::new_with_external_cubestore(MockSchema::from_yaml_file(yaml)).unwrap();
    let union_sql = ctx.build_sql(&query(true)).unwrap();
    let join_sql = ctx.build_sql(&query(false)).unwrap();
    assert!(!union_sql.contains("JOIN"), "{union_sql}");
    assert!(join_sql.contains("JOIN"), "{join_sql}");
}

fn union_combine_query(options: &str) -> String {
    format!(
        indoc! {"
            measures:
              - orders.amount_total
              - orders.amount_mid_week
            dimensions:
              - orders.status
              - orders.size
            order:
              - id: orders.status
              - id: orders.size
            {}
        "},
        options
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_union_combine_on_data_source_matches_join() {
    // Served from the source tables, so the data source's own dialect combines the
    // branches. Two branches only: Postgres types a bare NULL as text once two
    // branches in a row pad the same column, which Trino does not.
    const MULTI_FACT_SEED: &str = "integration_multi_fact_tables.sql";
    let schema =
        MockSchema::from_yaml_file("common/integration_multi_stage_value_types_pre_agg.yaml")
            .only_pre_aggregations(&[]);
    let ctx = TestContext::new_with_union_full_key_aggregate(schema).unwrap();

    let union_query = union_combine_query("");
    let join_query = union_combine_query("union_full_key_aggregate: false");
    let union_sql = ctx.build_sql(&union_query).unwrap();
    let join_sql = ctx.build_sql(&join_query).unwrap();
    assert!(
        union_sql.contains("UNION ALL") && !union_sql.contains("JOIN"),
        "{union_sql}"
    );
    assert!(join_sql.contains("JOIN"), "{join_sql}");

    let union_result = ctx.try_execute(&union_query, MULTI_FACT_SEED).await;
    let join_result = ctx.try_execute(&join_query, MULTI_FACT_SEED).await;
    assert_eq!(union_result, join_result);
}

#[test]
fn test_ungrouped_query_is_combined_by_join() {
    // The union groups by the dimensions, which would merge rows that share them.
    let schema =
        MockSchema::from_yaml_file("common/integration_multi_stage_value_types_pre_agg.yaml")
            .only_pre_aggregations(&[]);
    let ctx = TestContext::new_with_union_full_key_aggregate(schema).unwrap();

    let sql = ctx
        .build_sql(&union_combine_query("ungrouped: true"))
        .unwrap();
    let join_sql = ctx
        .build_sql(&union_combine_query(
            "ungrouped: true\nunion_full_key_aggregate: false",
        ))
        .unwrap();
    assert!(sql.contains("JOIN"), "{sql}");
    assert_eq!(sql, join_sql);
}

#[test]
fn test_multi_stage_union_combine_switches_are_independent() {
    let yaml = "common/integration_multi_stage_value_types_pre_agg.yaml";

    let data_source = TestContext::new_with_union_full_key_aggregate(
        MockSchema::from_yaml_file(yaml).only_pre_aggregations(&[]),
    )
    .unwrap();
    let sql = data_source
        .build_sql(&union_combine_query(
            "cubestore_union_full_key_aggregate: false",
        ))
        .unwrap();
    assert!(!sql.contains("JOIN"), "{sql}");

    let cubestore =
        TestContext::new_with_external_cubestore(MockSchema::from_yaml_file(yaml)).unwrap();
    let sql = cubestore
        .build_sql(&union_combine_query("union_full_key_aggregate: false"))
        .unwrap();
    assert!(!sql.contains("JOIN"), "{sql}");
}

// A view dimension included twice (plain and aliased) next to a measure whose
// grain drops it, served from a rollup: the keys side of the multi-stage join
// must keep the two view members as separate columns.
#[tokio::test(flavor = "multi_thread")]
async fn test_multi_stage_pre_agg_view_aliased_duplicate_dimension() {
    let schema = MockSchema::from_yaml_file("common/integration_view_aliased_include_pre_agg.yaml");
    let ctx = TestContext::new(schema).unwrap();

    let query = indoc! {r#"
        measures:
          - orders_alias_view.amount_by_category
          - orders_alias_view.total_amount
        dimensions:
          - orders_alias_view.category
          - orders_alias_view.status_copy
          - orders_alias_view.status
        order:
          - id: orders_alias_view.category
          - id: orders_alias_view.status
    "#};

    let (sql, pre_aggrs) = ctx.build_sql_with_used_pre_aggregations(query).unwrap();
    assert!(
        pre_aggrs.iter().all(|u| u.name() == "by_category_status") && !pre_aggrs.is_empty(),
        "expected every leaf to read `by_category_status`"
    );
    // Some engines accept a projection repeating one name, so the result alone
    // does not show the two view members collapsing into one column.
    assert!(
        sql.contains(
            r#""fk_aggregate_keys"."orders_alias_view__status" "orders_alias_view__status""#
        ),
        "expected `status` to be read from its own keys column, got SQL:\n{sql}"
    );

    if let Some(result) = ctx.try_execute(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}
