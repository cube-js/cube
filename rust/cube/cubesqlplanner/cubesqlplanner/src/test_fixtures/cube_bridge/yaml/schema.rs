use crate::test_fixtures::cube_bridge::yaml::{
    YamlDimensionDefinition, YamlMeasureDefinition, YamlPreAggregationDefinition,
    YamlSegmentDefinition,
};
use crate::test_fixtures::cube_bridge::{
    MockCubeDefinition, MockJoinItemDefinition, MockSchema, MockSchemaBuilder,
    MockViewFilterDefinition, ViewCube,
};
use cubenativeutils::CubeError;
use serde::Deserialize;
use std::collections::HashMap;
use std::rc::Rc;

#[derive(Debug, Deserialize)]
pub struct YamlSchema {
    cubes: Vec<YamlCube>,
    #[serde(default)]
    views: Vec<YamlView>,
}

#[derive(Debug, Deserialize)]
struct YamlCube {
    name: String,
    #[serde(default)]
    sql: Option<String>,
    #[serde(default)]
    sql_table: Option<String>,
    #[serde(default)]
    sql_alias: Option<String>,
    #[serde(default)]
    calendar: Option<bool>,
    #[serde(default)]
    joins: Vec<YamlJoin>,
    #[serde(default)]
    dimensions: Vec<YamlDimensionEntry>,
    #[serde(default)]
    measures: Vec<YamlMeasureEntry>,
    #[serde(default)]
    segments: Vec<YamlSegmentEntry>,
    #[serde(default)]
    pre_aggregations: Vec<YamlPreAggregationEntry>,
}

#[derive(Debug, Deserialize)]
struct YamlJoin {
    name: String,
    #[serde(default)]
    alias: Option<String>,
    sql: String,
    relationship: String,
}

#[derive(Debug, Deserialize)]
struct YamlDimensionEntry {
    name: String,
    #[serde(flatten)]
    definition: YamlDimensionDefinition,
}

#[derive(Debug, Deserialize)]
struct YamlMeasureEntry {
    name: String,
    #[serde(flatten)]
    definition: YamlMeasureDefinition,
}

#[derive(Debug, Deserialize)]
struct YamlSegmentEntry {
    name: String,
    #[serde(flatten)]
    definition: YamlSegmentDefinition,
}

#[derive(Debug, Deserialize)]
struct YamlPreAggregationEntry {
    name: String,
    #[serde(flatten)]
    definition: YamlPreAggregationDefinition,
}

#[derive(Debug, Deserialize)]
struct YamlView {
    name: String,
    cubes: Vec<YamlViewCube>,
    #[serde(default)]
    default_filters: Vec<YamlViewDefaultFilter>,
    #[serde(default)]
    pre_aggregations: Vec<YamlPreAggregationEntry>,
    #[serde(default)]
    dimensions: Vec<YamlDimensionEntry>,
    #[serde(default)]
    measures: Vec<YamlMeasureEntry>,
}

#[derive(Debug, Deserialize)]
struct YamlViewDefaultFilter {
    member: String,
    operator: String,
    #[serde(default)]
    values: Option<Vec<Option<String>>>,
    #[serde(default)]
    unless: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum YamlIncludes {
    All(String),
    List(Vec<YamlInclude>),
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum YamlInclude {
    Name(String),
    Aliased { name: String, alias: String },
}

#[derive(Debug, Deserialize)]
struct YamlViewCube {
    join_path: String,
    #[serde(default)]
    includes: Option<YamlIncludes>,
    #[serde(default)]
    prefix: Option<bool>,
    #[serde(default)]
    alias: Option<String>,
    #[serde(default)]
    dimension_remap: Option<HashMap<String, YamlDimensionRemap>>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum YamlDimensionRemap {
    Path(String),
    Dimension { dimension: String },
    Exclude { exclude: bool },
}

impl YamlDimensionRemap {
    fn target(self) -> Option<String> {
        match self {
            Self::Path(dimension) | Self::Dimension { dimension } => Some(dimension),
            Self::Exclude { exclude } => {
                assert!(exclude, "Only `exclude: true` excludes a shared dimension");
                None
            }
        }
    }
}

impl YamlSchema {
    pub fn build(self) -> Result<MockSchema, CubeError> {
        let mut builder = MockSchemaBuilder::new();

        for cube in self.cubes {
            let joins = cube
                .joins
                .into_iter()
                .map(|join| {
                    MockJoinItemDefinition::builder()
                        .name(join.name)
                        .alias_opt(join.alias)
                        .relationship(join.relationship)
                        .sql(join.sql)
                        .build()
                })
                .collect::<Vec<_>>();

            let cube_def = MockCubeDefinition::builder()
                .name(cube.name.clone())
                .sql_opt(cube.sql.clone())
                .sql_table_opt(cube.sql_table.clone())
                .sql_alias(cube.sql_alias.clone())
                .is_calendar(cube.calendar)
                .joins(joins)
                .build();

            let mut cube_builder = builder.add_cube(cube.name).cube_def(cube_def);

            for dim_entry in cube.dimensions {
                let result = dim_entry.definition.build();
                cube_builder =
                    cube_builder.add_dimension(dim_entry.name.clone(), result.definition);
                for (gran_name, gran_def) in result.granularities {
                    cube_builder =
                        cube_builder.add_granularity(&dim_entry.name, &gran_name, gran_def);
                }
            }

            for meas_entry in cube.measures {
                let meas_rc = meas_entry
                    .definition
                    .build_with_cube_name(Some(&cube_builder.cube_name()));
                let meas_def = Rc::try_unwrap(meas_rc)
                    .ok()
                    .expect("Rc should have single owner");
                cube_builder = cube_builder.add_measure(meas_entry.name, meas_def);
            }

            for seg_entry in cube.segments {
                let seg_rc = seg_entry.definition.build();
                let seg_def = Rc::try_unwrap(seg_rc)
                    .ok()
                    .expect("Rc should have single owner");
                cube_builder = cube_builder.add_segment(seg_entry.name, seg_def);
            }

            for pre_agg_entry in cube.pre_aggregations {
                let pre_agg_rc = pre_agg_entry.definition.build(pre_agg_entry.name.clone());
                let pre_agg_def = Rc::try_unwrap(pre_agg_rc)
                    .ok()
                    .expect("Rc should have single owner");
                cube_builder = cube_builder.add_pre_aggregation(pre_agg_entry.name, pre_agg_def);
            }

            builder = cube_builder.finish_cube();
        }

        for view in self.views {
            let view_name = view.name.clone();
            let mut view_builder = builder.add_view(view.name);

            for dim_entry in view.dimensions {
                let result = dim_entry.definition.build();
                view_builder =
                    view_builder.add_dimension(dim_entry.name.clone(), result.definition);
                for (gran_name, gran_def) in result.granularities {
                    view_builder =
                        view_builder.add_granularity(&dim_entry.name, &gran_name, gran_def);
                }
            }

            for meas_entry in view.measures {
                let meas_rc = meas_entry.definition.build_with_cube_name(Some(&view_name));
                let meas_def = Rc::try_unwrap(meas_rc)
                    .ok()
                    .expect("Rc should have single owner");
                view_builder = view_builder.add_measure(meas_entry.name, meas_def);
            }

            for view_cube in view.cubes {
                let mut includes = vec![];
                let mut aliased_includes = vec![];
                match view_cube.includes {
                    Some(YamlIncludes::All(s)) if s != "*" => {
                        panic!("View includes must be \"*\" or a list, got {s:?}")
                    }
                    Some(YamlIncludes::List(list)) => {
                        for include in list {
                            match include {
                                YamlInclude::Name(name) => includes.push(name),
                                YamlInclude::Aliased { name, alias } => {
                                    aliased_includes.push((name, alias))
                                }
                            }
                        }
                    }
                    _ => {}
                }
                view_builder = view_builder.include_view_cube(ViewCube {
                    join_path: view_cube.join_path,
                    includes,
                    aliased_includes,
                    prefix: view_cube.prefix.unwrap_or(false),
                    alias: view_cube.alias,
                    dimension_remap: view_cube.dimension_remap.map(|remap| {
                        remap
                            .into_iter()
                            .map(|(name, remap)| (name, remap.target()))
                            .collect()
                    }),
                });
            }

            for filter in view.default_filters {
                let mock_filter = MockViewFilterDefinition::builder()
                    .operator(filter.operator)
                    .member_reference(filter.member)
                    .values_references(filter.values)
                    .unless_references(filter.unless)
                    .build();
                view_builder = view_builder.add_default_filter(mock_filter);
            }

            for pre_agg_entry in view.pre_aggregations {
                let pre_agg_rc = pre_agg_entry.definition.build(pre_agg_entry.name.clone());
                let pre_agg_def = Rc::try_unwrap(pre_agg_rc)
                    .ok()
                    .expect("Rc should have single owner");
                view_builder = view_builder.add_pre_aggregation(pre_agg_entry.name, pre_agg_def);
            }

            builder = view_builder.finish_view();
        }

        Ok(builder.build())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cube_bridge::dimension_definition::DimensionDefinition;
    use crate::cube_bridge::evaluator::CubeEvaluator;
    use crate::cube_bridge::measure_definition::MeasureDefinition;
    use crate::cube_bridge::member_sql::SqlTemplate;
    use crate::cube_bridge::pre_aggregation_description::PreAggregationDescription;
    use crate::test_fixtures::cube_bridge::mock_compiled;
    use indoc::indoc;

    #[test]
    fn test_parse_basic_cube() {
        let yaml = indoc! {r#"
            cubes:
              - name: orders
                sql: "SELECT * FROM orders"
                dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
                  - name: status
                    type: string
                    sql: status
                measures:
                  - name: count
                    type: count
        "#};

        let yaml_schema: YamlSchema = serde_yaml::from_str(yaml).unwrap();
        let schema = yaml_schema.build().unwrap();

        assert!(schema.get_cube("orders").is_some());

        let id_dim = schema.get_dimension("orders", "id").unwrap();
        assert_eq!(id_dim.static_data().dimension_type, "number");
        assert_eq!(id_dim.static_data().primary_key, Some(true));

        let count_measure = schema.get_measure("orders", "count").unwrap();
        assert_eq!(count_measure.static_data().measure_type, "count");
    }

    #[test]
    fn test_parse_cube_with_joins() {
        let yaml = indoc! {r#"
            cubes:
              - name: orders
                sql: "SELECT * FROM orders"
                joins:
                  - name: users
                    sql: "{CUBE}.user_id = {users.id}"
                    relationship: many_to_one
                dimensions:
                  - name: id
                    type: number
                    sql: id
        "#};

        let yaml_schema: YamlSchema = serde_yaml::from_str(yaml).unwrap();
        let schema = yaml_schema.build().unwrap();

        let cube = schema.get_cube("orders").unwrap();
        assert_eq!(cube.definition.join_definitions().len(), 1);
        assert!(cube.definition.get_join("users").is_some());
    }

    #[test]
    fn test_parse_aliased_joins_to_same_cube() {
        let yaml = indoc! {r#"
            cubes:
              - name: orders
                sql: "SELECT * FROM orders"
                joins:
                  - name: users
                    alias: customer
                    sql: "{CUBE}.customer_id = {users.id}"
                    relationship: many_to_one
                  - name: users
                    alias: manager
                    sql: "{CUBE}.manager_id = {users.id}"
                    relationship: many_to_one
                dimensions:
                  - name: id
                    type: number
                    sql: id
        "#};

        let yaml_schema: YamlSchema = serde_yaml::from_str(yaml).unwrap();
        let schema = yaml_schema.build().unwrap();

        let cube = schema.get_cube("orders").unwrap();
        assert_eq!(cube.definition.join_definitions().len(), 2);
        assert!(cube.definition.get_join("users").is_none());
        for alias in ["customer", "manager"] {
            let join = cube.definition.get_join(alias).unwrap().static_data();
            assert_eq!(join.name, "users");
            assert_eq!(join.alias.as_deref(), Some(alias));
        }
    }

    #[test]
    fn test_parse_view() {
        let yaml = indoc! {r#"
            cubes:
              - name: orders
                sql: "SELECT * FROM orders"
                dimensions:
                  - name: id
                    type: number
                    sql: id
                measures:
                  - name: count
                    type: count
            views:
              - name: orders_view
                cubes:
                  - join_path: orders
                    includes:
                      - id
                      - count
        "#};

        let yaml_schema: YamlSchema = serde_yaml::from_str(yaml).unwrap();
        let schema = yaml_schema.build().unwrap();

        assert!(schema.get_cube("orders_view").is_some());

        let view_cube = schema.get_cube("orders_view").unwrap();
        assert!(view_cube.definition.static_data().is_view == Some(true));

        assert!(schema.get_dimension("orders_view", "id").is_some());
        assert!(schema.get_measure("orders_view", "count").is_some());
    }

    #[test]
    fn test_parse_view_dimension_remap() {
        let yaml = indoc! {r#"
            cubes:
              - name: calendar
                sql: "SELECT * FROM calendar"
                dimensions:
                  - name: dt_ts
                    type: time
                    sql: dt_ts
                    primary_key: true
                  - name: dt_year
                    type: string
                    sql: dt_year
              - name: subscriptions
                sql: "SELECT * FROM subscriptions"
                joins:
                  - name: calendar
                    alias: purchase_cal
                    relationship: many_to_one
                    sql: "{CUBE}.purchase_date = {purchase_cal.dt_ts}"
                  - name: calendar
                    alias: cancel_cal
                    relationship: many_to_one
                    sql: "{CUBE}.cancel_date = {cancel_cal.dt_ts}"
                dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
                measures:
                  - name: count
                    type: count
            views:
              - name: biz
                cubes:
                  - join_path: calendar
                    includes: [dt_year]
                  - join_path: subscriptions
                    alias: purchases
                    prefix: true
                    includes: [count]
                    dimension_remap:
                      dt_year: subscriptions.purchase_cal.dt_year
                  - join_path: subscriptions
                    alias: cancellations
                    prefix: true
                    includes: [count]
                    dimension_remap:
                      dt_year:
                        dimension: subscriptions.cancel_cal.dt_year
                  - join_path: subscriptions
                    alias: snapshot
                    prefix: true
                    includes: [count]
                    dimension_remap:
                      dt_year:
                        exclude: true
        "#};

        let yaml_schema: YamlSchema = serde_yaml::from_str(yaml).unwrap();
        let schema = yaml_schema.build().unwrap();

        let mappings = |measure: &str| {
            schema
                .get_measure("biz", measure)
                .unwrap()
                .static_data()
                .dimension_remap
                .clone()
        };
        assert_eq!(
            mappings("purchases_count"),
            Some(HashMap::from([(
                "dt_year".to_string(),
                Some("subscriptions.purchase_cal.dt_year".to_string())
            )]))
        );
        assert_eq!(
            mappings("cancellations_count"),
            Some(HashMap::from([(
                "dt_year".to_string(),
                Some("subscriptions.cancel_cal.dt_year".to_string())
            )]))
        );
        assert_eq!(
            mappings("snapshot_count"),
            Some(HashMap::from([("dt_year".to_string(), None)]))
        );
    }

    #[test]
    fn test_parse_view_with_wildcard_includes() {
        let yaml = indoc! {r#"
            cubes:
              - name: orders
                sql: "SELECT * FROM orders"
                dimensions:
                  - name: id
                    type: number
                    sql: id
                  - name: status
                    type: string
                    sql: status
                measures:
                  - name: count
                    type: count
                  - name: total
                    type: sum
                    sql: amount
            views:
              - name: orders_view
                cubes:
                  - join_path: orders
                    includes: "*"
        "#};

        let yaml_schema: YamlSchema = serde_yaml::from_str(yaml).unwrap();
        let schema = yaml_schema.build().unwrap();

        assert!(schema.get_cube("orders_view").is_some());

        let view_cube = schema.get_cube("orders_view").unwrap();
        assert!(view_cube.definition.static_data().is_view == Some(true));

        assert!(schema.get_dimension("orders_view", "id").is_some());
        assert!(schema.get_dimension("orders_view", "status").is_some());
        assert!(schema.get_measure("orders_view", "count").is_some());
        assert!(schema.get_measure("orders_view", "total").is_some());
    }

    #[test]
    fn test_parse_sub_query_dimension() {
        let yaml = indoc! {r#"
            cubes:
              - name: orders
                sql: "SELECT * FROM orders"
                dimensions:
                  - name: amount
                    type: number
                    sql: "{line_items.total}"
                    sub_query: true
        "#};

        let yaml_schema: YamlSchema = serde_yaml::from_str(yaml).unwrap();
        let schema = yaml_schema.build().unwrap();

        let dim = schema.get_dimension("orders", "amount").unwrap();
        assert_eq!(dim.static_data().sub_query, Some(true));
    }

    #[test]
    fn test_parse_cube_with_pre_aggregations() {
        let yaml = indoc! {r#"
            cubes:
              - name: orders
                sql: "SELECT * FROM orders"
                dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
                  - name: status
                    type: string
                    sql: status
                  - name: created_at
                    type: time
                    sql: created_at
                measures:
                  - name: count
                    type: count
                  - name: total_amount
                    type: sum
                    sql: amount
                pre_aggregations:
                  - name: main
                    type: rollup
                    measures:
                      - count
                      - total_amount
                    dimensions:
                      - status
                    time_dimension: created_at
                    granularity: day
                  - name: by_status
                    measures:
                      - count
                    dimensions:
                      - status
        "#};

        let yaml_schema: YamlSchema = serde_yaml::from_str(yaml).unwrap();
        let schema = yaml_schema.build().unwrap();

        assert!(schema.get_cube("orders").is_some());

        let main_pre_agg = schema.get_pre_aggregation("orders", "main").unwrap();
        assert_eq!(main_pre_agg.static_data().pre_aggregation_type, "rollup");
        assert_eq!(
            main_pre_agg.static_data().granularity,
            Some("day".to_string())
        );
        assert!(main_pre_agg.has_measure_references().unwrap());
        assert!(main_pre_agg.has_dimension_references().unwrap());
        assert!(main_pre_agg.has_time_dimension_reference().unwrap());

        let by_status_pre_agg = schema.get_pre_aggregation("orders", "by_status").unwrap();
        assert_eq!(
            by_status_pre_agg.static_data().pre_aggregation_type,
            "rollup"
        );
        assert!(by_status_pre_agg.has_measure_references().unwrap());
        assert!(by_status_pre_agg.has_dimension_references().unwrap());
        assert!(!by_status_pre_agg.has_time_dimension_reference().unwrap());
    }

    #[test]
    fn test_parse_pre_aggregation_with_all_options() {
        let yaml = indoc! {r#"
            cubes:
              - name: sales
                sql: "SELECT * FROM sales"
                dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
                  - name: region
                    type: string
                    sql: region
                  - name: created_at
                    type: time
                    sql: created_at
                measures:
                  - name: count
                    type: count
                  - name: revenue
                    type: sum
                    sql: amount
                pre_aggregations:
                  - name: sales_rollup
                    type: rollup
                    measures:
                      - count
                      - revenue
                    dimensions:
                      - region
                    time_dimension: created_at
                    granularity: month
                    external: true
                    allow_non_strict_date_range_match: false
                  - name: original_sql_pre_agg
                    type: original_sql
                    sql_alias: sales_original
        "#};

        let yaml_schema: YamlSchema = serde_yaml::from_str(yaml).unwrap();
        let schema = yaml_schema.build().unwrap();

        let sales_rollup = schema.get_pre_aggregation("sales", "sales_rollup").unwrap();
        assert_eq!(sales_rollup.static_data().pre_aggregation_type, "rollup");
        assert_eq!(
            sales_rollup.static_data().granularity,
            Some("month".to_string())
        );
        assert_eq!(sales_rollup.static_data().external, Some(true));
        assert_eq!(
            sales_rollup.static_data().allow_non_strict_date_range_match,
            Some(false)
        );

        let original_sql = schema
            .get_pre_aggregation("sales", "original_sql_pre_agg")
            .unwrap();
        assert_eq!(
            original_sql.static_data().pre_aggregation_type,
            "original_sql"
        );
        assert_eq!(
            original_sql.static_data().sql_alias,
            Some("sales_original".to_string())
        );
    }

    #[test]
    fn test_pre_aggregation_references_compile_correctly() {
        let yaml = indoc! {r#"
            cubes:
              - name: orders
                sql: "SELECT * FROM orders"
                joins:
                  - name: line_items
                    sql: "{CUBE}.id = {line_items}.order_id"
                    relationship: one_to_many
                dimensions:
                  - name: status
                    type: string
                    sql: status
                  - name: created_at
                    type: time
                    sql: created_at
                measures:
                  - name: count
                    type: count
                  - name: total_amount
                    type: sum
                    sql: amount
                pre_aggregations:
                  - name: main
                    dimensions:
                      - orders.status
                    measures:
                      - orders.count
                      - orders.total_amount
                    time_dimension: orders.created_at
                    granularity: day
              - name: line_items
                sql: "SELECT * FROM line_items"
                dimensions:
                  - name: product_id
                    type: number
                    sql: product_id
        "#};

        let yaml_schema: YamlSchema = serde_yaml::from_str(yaml).unwrap();
        let schema = yaml_schema.build().unwrap();

        let main_pre_agg = schema.get_pre_aggregation("orders", "main").unwrap();

        let measure_refs = main_pre_agg.measure_references().unwrap().unwrap();
        let dim_refs = main_pre_agg.dimension_references().unwrap().unwrap();
        let time_dim_ref = main_pre_agg.time_dimension_reference().unwrap().unwrap();

        assert_eq!(measure_refs.args_names(), &vec!["orders"]);
        assert_eq!(dim_refs.args_names(), &vec!["orders"]);
        assert_eq!(time_dim_ref.args_names(), &vec!["orders"]);

        let (measure_template, measure_args) = mock_compiled(measure_refs);
        let (dim_template, dim_args) = mock_compiled(dim_refs);
        let (time_template, time_args) = mock_compiled(time_dim_ref);

        match measure_template {
            SqlTemplate::StringVec(vec) => {
                assert_eq!(vec.len(), 2);
                assert_eq!(vec[0], "{arg:0}");
                assert_eq!(vec[1], "{arg:1}");
            }
            _ => panic!("Expected StringVec for measures"),
        }
        assert_eq!(measure_args.symbol_paths.len(), 2);
        assert_eq!(measure_args.symbol_paths[0], vec!["orders", "count"]);
        assert_eq!(measure_args.symbol_paths[1], vec!["orders", "total_amount"]);

        match dim_template {
            SqlTemplate::StringVec(vec) => {
                assert_eq!(vec.len(), 1);
                assert_eq!(vec[0], "{arg:0}");
            }
            _ => panic!("Expected StringVec for dimensions"),
        }
        assert_eq!(dim_args.symbol_paths.len(), 1);
        assert_eq!(dim_args.symbol_paths[0], vec!["orders", "status"]);

        match time_template {
            SqlTemplate::String(s) => {
                assert_eq!(s, "{arg:0}");
            }
            _ => panic!("Expected String for time dimension"),
        }
        assert_eq!(time_args.symbol_paths.len(), 1);
        assert_eq!(time_args.symbol_paths[0], vec!["orders", "created_at"]);
    }

    #[test]
    fn test_pre_aggregation_with_multiple_cubes() {
        let yaml = indoc! {r#"
            cubes:
              - name: orders
                sql: "SELECT * FROM orders"
                joins:
                  - name: line_items
                    sql: "{CUBE}.id = {line_items}.order_id"
                    relationship: one_to_many
                dimensions:
                  - name: status
                    type: string
                    sql: status
                  - name: created_at
                    type: time
                    sql: created_at
                measures:
                  - name: count
                    type: count
                  - name: total_qty
                    type: sum
                    sql: amount
                pre_aggregations:
                  - name: pre_agg_with_multiplied_measures
                    dimensions:
                      - orders.status
                      - line_items.product_id
                    measures:
                      - orders.count
                      - orders.total_qty
                    time_dimension: orders.created_at
                    granularity: month
              - name: line_items
                sql: "SELECT * FROM line_items"
                dimensions:
                  - name: product_id
                    type: number
                    sql: product_id
        "#};

        let yaml_schema: YamlSchema = serde_yaml::from_str(yaml).unwrap();
        let schema = yaml_schema.build().unwrap();

        let pre_agg = schema
            .get_pre_aggregation("orders", "pre_agg_with_multiplied_measures")
            .unwrap();

        let measure_refs = pre_agg.measure_references().unwrap().unwrap();
        let dim_refs = pre_agg.dimension_references().unwrap().unwrap();
        let time_dim_ref = pre_agg.time_dimension_reference().unwrap().unwrap();

        assert_eq!(measure_refs.args_names(), &vec!["orders"]);
        assert_eq!(dim_refs.args_names(), &vec!["orders", "line_items"]);
        assert_eq!(time_dim_ref.args_names(), &vec!["orders"]);

        let (dim_template, dim_args) = mock_compiled(dim_refs);

        match dim_template {
            SqlTemplate::StringVec(vec) => {
                assert_eq!(vec.len(), 2);
                assert_eq!(vec[0], "{arg:0}");
                assert_eq!(vec[1], "{arg:1}");
            }
            _ => panic!("Expected StringVec for dimensions"),
        }
        assert_eq!(dim_args.symbol_paths.len(), 2);
        assert_eq!(dim_args.symbol_paths[0], vec!["orders", "status"]);
        assert_eq!(dim_args.symbol_paths[1], vec!["line_items", "product_id"]);
    }

    #[test]
    fn test_multi_stage_example() {
        let yaml = indoc! {r#"
            cubes:
              - name: orders
                sql: "SELECT * FROM orders"
                joins:
                  - name: line_items
                    sql: "{CUBE}.ID = {line_items}.order_id"
                    relationship: many_to_one
                dimensions:
                  - name: id
                    type: number
                    sql: ID
                    primary_key: true
                  - name: status
                    type: string
                    sql: STATUS
                  - name: date
                    type: time
                    sql: CREATED_AT
                  - name: amount
                    type: number
                    sql: "{line_items.total_amount}"
                    sub_query: true
                measures:
                  - name: count
                    type: count
                  - name: revenue
                    type: sum
                    sql: "CASE WHEN {CUBE}.status = 'completed' THEN {CUBE.amount} END"

              - name: line_items
                sql: "SELECT * FROM line_items"
                joins:
                  - name: products
                    sql: "{CUBE}.PRODUCT_ID = {products}.ID"
                    relationship: many_to_one
                dimensions:
                  - name: id
                    type: number
                    sql: ID
                    primary_key: true
                  - name: price
                    type: number
                    sql: "{products.price}"
                measures:
                  - name: count
                    type: count
                  - name: total_amount
                    type: sum
                    sql: "{price}"

              - name: products
                sql: "SELECT * FROM products"
                dimensions:
                  - name: id
                    type: number
                    sql: ID
                    primary_key: true
                  - name: price
                    type: number
                    sql: PRICE
                measures:
                  - name: count
                    type: count

            views:
              - name: orders_view
                cubes:
                  - join_path: orders
                    includes:
                      - date
                      - revenue
                  - join_path: line_items.products
                    includes:
                      - price
        "#};

        let yaml_schema: YamlSchema = serde_yaml::from_str(yaml).unwrap();
        let schema = yaml_schema.build().unwrap();

        assert!(schema.get_cube("orders").is_some());
        assert!(schema.get_cube("line_items").is_some());
        assert!(schema.get_cube("products").is_some());
        assert!(schema.get_cube("orders_view").is_some());

        let orders_cube = schema.get_cube("orders").unwrap();
        assert_eq!(orders_cube.definition.join_definitions().len(), 1);

        let line_items_cube = schema.get_cube("line_items").unwrap();
        assert_eq!(line_items_cube.definition.join_definitions().len(), 1);

        let amount_dim = schema.get_dimension("orders", "amount").unwrap();
        assert_eq!(amount_dim.static_data().sub_query, Some(true));

        let view_date = schema.get_dimension("orders_view", "date").unwrap();
        let date_sql = view_date.sql().unwrap().unwrap();
        assert_eq!(date_sql.args_names(), &vec!["orders"]);

        let view_revenue = schema.get_measure("orders_view", "revenue").unwrap();
        let revenue_sql = view_revenue.sql().unwrap().unwrap();
        assert_eq!(revenue_sql.args_names(), &vec!["orders"]);

        let view_price = schema.get_dimension("orders_view", "price").unwrap();
        let price_sql = view_price.sql().unwrap().unwrap();
        assert_eq!(price_sql.args_names(), &vec!["line_items"]);
    }

    #[test]
    fn test_pre_aggregations_preserve_order() {
        let yaml = indoc! {r#"
            cubes:
              - name: orders
                sql: "SELECT * FROM orders"
                dimensions:
                  - name: status
                    type: string
                    sql: status
                  - name: created_at
                    type: time
                    sql: created_at
                measures:
                  - name: count
                    type: count
                pre_aggregations:
                  - name: first_rollup
                    type: rollup
                    measures:
                      - count
                    dimensions:
                      - status
                    time_dimension: created_at
                    granularity: day
                  - name: second_rollup
                    type: rollup
                    measures:
                      - count
                    time_dimension: created_at
                    granularity: month
                  - name: third_rollup
                    type: rollup
                    measures:
                      - count
                    time_dimension: created_at
                    granularity: year
        "#};

        let schema = MockSchema::from_yaml(yaml).unwrap();
        let evaluator = schema.create_evaluator();

        // Check that pre_aggregations_for_cube_as_array returns pre-aggregations in the same order
        // as they are defined in YAML
        let pre_aggs = evaluator
            .pre_aggregations_for_cube_as_array("orders".to_string())
            .unwrap();

        assert_eq!(pre_aggs.len(), 3);
        assert_eq!(pre_aggs[0].static_data().name, "first_rollup");
        assert_eq!(
            pre_aggs[0].static_data().granularity,
            Some("day".to_string())
        );
        assert_eq!(pre_aggs[1].static_data().name, "second_rollup");
        assert_eq!(
            pre_aggs[1].static_data().granularity,
            Some("month".to_string())
        );
        assert_eq!(pre_aggs[2].static_data().name, "third_rollup");
        assert_eq!(
            pre_aggs[2].static_data().granularity,
            Some("year".to_string())
        );
    }
}
