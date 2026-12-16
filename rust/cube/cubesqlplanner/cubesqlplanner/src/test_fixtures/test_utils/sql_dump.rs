//! With `TESSERACT_SQL_DUMP=<dir>` set, every query a test plans through
//! `TestContext` is written to `<dir>/<test path>/<NNN>.sql`, or to `.err`
//! when planning fails, so two runs can be diffed file by file. Needs the
//! `integration-cubestore` feature, as some tests plan later queries only after a result.

use crate::cube_bridge::base_query_options::{BaseQueryOptions, FilterValue};
use crate::cube_bridge::options_member::OptionsMember;
use crate::logical_plan::PreAggregationUsage;
use crate::planner::{MemberSymbol, QueryProperties};
use cubenativeutils::CubeError;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Mutex;

const DUMP_DIR_ENV: &str = "TESSERACT_SQL_DUMP";

pub fn dump_dir() -> Option<PathBuf> {
    std::env::var_os(DUMP_DIR_ENV)
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
}

pub struct PlannedQuery<'a> {
    pub properties: &'a QueryProperties,
    pub usages: &'a [PreAggregationUsage],
    pub sql: &'a str,
    pub params: &'a [FilterValue],
}

pub fn record_planned(dir: PathBuf, options: &dyn BaseQueryOptions, query: PlannedQuery) {
    let mut out = header(options);
    let features = feature_labels(query.properties, query.usages);
    out.push_str(&format!(
        "-- features: {}\n",
        features.into_iter().collect::<Vec<_>>().join(", ")
    ));
    for usage in query.usages {
        let pre_aggregation = &usage.pre_aggregation;
        out.push_str(&format!(
            "-- pre_aggregation: {}.{}{}\n",
            pre_aggregation.cube_name(),
            pre_aggregation.name(),
            if pre_aggregation.external() {
                " (external)"
            } else {
                ""
            }
        ));
    }
    out.push_str(&format!(
        "-- params: {}\n\n",
        serde_json::to_string(query.params).unwrap()
    ));
    out.push_str(query.sql);
    out.push('\n');
    write(dir, "sql", out);
}

pub fn record_error(dir: PathBuf, options: &dyn BaseQueryOptions, error: &CubeError) {
    let mut out = header(options);
    out.push_str(&format!("\n{}\n", error.message));
    write(dir, "err", out);
}

fn header(options: &dyn BaseQueryOptions) -> String {
    let mut query = serde_json::to_value(options.static_data()).unwrap();
    let fields = query.as_object_mut().unwrap();
    fields.retain(|_, value| !(value.is_null() || *value == serde_json::Value::Bool(false)));
    for (key, members) in [
        ("measures", options.measures()),
        ("dimensions", options.dimensions()),
        ("segments", options.segments()),
    ] {
        if let Some(members) = members.ok().flatten().filter(|m| !m.is_empty()) {
            let members = members.iter().map(member_json).collect();
            fields.insert(key.to_string(), serde_json::Value::Array(members));
        }
    }
    let yaml = serde_yaml::to_string(&query).unwrap();
    let mut out = String::from("-- query:\n");
    for line in yaml.lines() {
        out.push_str(&format!("--   {}\n", line));
    }
    out
}

fn member_json(member: &OptionsMember) -> serde_json::Value {
    match member {
        OptionsMember::MemberName(name) => serde_json::Value::String(name.clone()),
        OptionsMember::MemberExpression(expression) => {
            serde_json::json!({ "expression": expression.static_data() })
        }
    }
}

/// Planner features the query exercises, its members' dependencies included.
fn feature_labels(
    properties: &QueryProperties,
    usages: &[PreAggregationUsage],
) -> BTreeSet<&'static str> {
    let mut labels = BTreeSet::new();
    let query_flags = [
        (properties.ungrouped(), "ungrouped"),
        (
            properties.is_pre_aggregation_query(),
            "pre_aggregation_query",
        ),
        (!usages.is_empty(), "pre_aggregation"),
        (!properties.segments().is_empty(), "segment"),
        (!properties.measures_filters().is_empty(), "measure_filter"),
        (!properties.time_dimensions().is_empty(), "time_dimension"),
    ];
    add_labels(&mut labels, query_flags);

    let mut stack: Vec<Rc<MemberSymbol>> = properties.all_used_symbols().unwrap_or_default();
    let mut seen = HashSet::new();
    while let Some(symbol) = stack.pop() {
        if !seen.insert(symbol.full_name()) {
            continue;
        }
        match symbol.as_ref() {
            MemberSymbol::Measure(m) => {
                let flags = [
                    (m.is_multi_stage(), "multi_stage_measure"),
                    (m.is_rolling_window(), "rolling_window"),
                    (m.time_shift().is_some(), "time_shift"),
                    (m.is_calculated(), "calculated_measure"),
                    (!m.measure_filters().is_empty(), "filtered_measure"),
                    (m.case().is_some(), "case"),
                    (m.is_view(), "view"),
                ];
                add_labels(&mut labels, flags);
            }
            MemberSymbol::Dimension(d) => {
                let flags = [
                    (d.is_multi_stage(), "multi_stage_dimension"),
                    (d.is_sub_query(), "subquery_dimension"),
                    (d.is_calc_group(), "calc_group"),
                    (d.is_switch(), "switch"),
                    (d.is_case(), "case"),
                    (d.is_view(), "view"),
                ];
                add_labels(&mut labels, flags);
            }
            MemberSymbol::MemberExpression(_) => {
                labels.insert("member_expression");
            }
            MemberSymbol::TimeDimension(_) | MemberSymbol::Ref(_) => {}
        }
        stack.extend(symbol.get_dependencies());
    }
    labels
}

fn add_labels<const N: usize>(
    labels: &mut BTreeSet<&'static str>,
    flags: [(bool, &'static str); N],
) {
    labels.extend(
        flags
            .into_iter()
            .filter_map(|(on, label)| on.then_some(label)),
    );
}

static QUERY_ORDINALS: Mutex<BTreeMap<String, usize>> = Mutex::new(BTreeMap::new());

// libtest names each test's thread after the test path; a helper thread that
// plans for a test must take the same name.
fn write(dir: PathBuf, extension: &str, content: String) {
    let test = std::thread::current()
        .name()
        .filter(|name| *name != "main")
        .expect("SQL dump: a query was planned on a thread not named after its test")
        .to_string();
    let ordinal = {
        let mut ordinals = QUERY_ORDINALS.lock().unwrap();
        let ordinal = ordinals.entry(test.clone()).or_default();
        *ordinal += 1;
        *ordinal
    };
    let test_dir = dir.join(test.replace("::", "/"));
    std::fs::create_dir_all(&test_dir)
        .unwrap_or_else(|e| panic!("Failed to create {}: {}", test_dir.display(), e));
    let path = test_dir.join(format!("{:03}.{}", ordinal, extension));
    std::fs::write(&path, content)
        .unwrap_or_else(|e| panic!("Failed to write {}: {}", path.display(), e));
}
