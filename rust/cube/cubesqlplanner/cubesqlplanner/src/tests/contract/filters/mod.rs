mod compilation;
mod members;
mod operators;
mod pruning;
mod tree;

use crate::cube_bridge::base_query_options::{
    FilterItem as NativeFilterItem, FilterValue, MaskedMemberItem,
};
use crate::cube_bridge::member_expression::MemberExpressionExpressionDef;
use crate::cube_bridge::member_sql::MemberSql;
use crate::cube_bridge::options_member::OptionsMember;
use crate::planner::filter::base_filter::FilterType;
use crate::planner::filter::{
    BaseFilter, BaseSegment, FilterGroup, FilterGroupOperator, FilterItem, FilterOperator,
};
use crate::planner::query_tools::QueryTools;
use crate::planner::{Compiler, MemberSymbol, QueryProperties};
use crate::test_fixtures::cube_bridge::{
    MockMemberExpressionDefinition, MockMemberSql, MockSchema,
};
use crate::test_fixtures::test_utils::TestContext;
use itertools::Itertools;
use std::cell::RefMut;
use std::rc::Rc;

/// A filter tree spelled out in a table row.
pub enum Node {
    /// A filter on a member; the value `NULL` stands for a null value.
    Filter(&'static str, FilterOperator, &'static [&'static str]),
    /// A query's `dateRange` on a time dimension at an optional granularity.
    DateRange(&'static str, Option<&'static str>),
    Segment(&'static str),
    /// An ad-hoc segment of a query, written as SQL over `cube`.
    Expression {
        cube: &'static str,
        name: &'static str,
        sql: &'static str,
    },
    And(&'static [Node]),
    Or(&'static [Node]),
}

pub const fn eq(member: &'static str) -> Node {
    Node::Filter(member, FilterOperator::Equal, &["a"])
}

/// A compiled fixture model with the planner state filters are built in.
pub struct Filters {
    ctx: TestContext,
}

impl Filters {
    /// Compiles `contract/filters/<fixture>.yaml`.
    pub fn new(fixture: &str) -> Self {
        let schema = MockSchema::from_yaml_file(&format!("contract/filters/{fixture}.yaml"));
        Self {
            ctx: TestContext::new(schema).unwrap(),
        }
    }

    /// A dimension (with an optional granularity suffix), measure or segment.
    pub fn member(&self, path: &str) -> Rc<MemberSymbol> {
        self.ctx
            .create_symbol(path)
            .unwrap_or_else(|e| panic!("{path} does not compile: {}", e.message))
    }

    /// The query compiled the way the planner compiles a request.
    pub fn query(&self, yaml: &str) -> QueryProperties {
        self.query_with_segments(yaml, vec![])
    }

    fn query_with_segments(&self, yaml: &str, segments: Vec<OptionsMember>) -> QueryProperties {
        self.ctx
            .create_query_properties_with_segments(yaml, segments)
            .unwrap_or_else(|e| panic!("query does not compile: {}\n{yaml}", e.message))
            .as_ref()
            .clone()
    }

    pub fn build(&self, node: &Node) -> FilterItem {
        match node {
            Node::Filter(member, operator, values) => {
                FilterItem::Item(self.filter(self.member(member), operator.clone(), values))
            }
            Node::DateRange(member, granularity) => {
                let time_dimension = self
                    .ctx
                    .create_time_dimension(member, *granularity)
                    .unwrap();
                FilterItem::Item(self.filter(
                    time_dimension,
                    FilterOperator::InDateRange,
                    &["2024-01-01", "2024-12-31"],
                ))
            }
            Node::Segment(path) => FilterItem::Segment(self.segment(path)),
            Node::Expression { cube, name, sql } => {
                FilterItem::Segment(self.expression_segment(cube, name, sql))
            }
            Node::And(items) => group(FilterGroupOperator::And, self.build_all(items)),
            Node::Or(items) => group(FilterGroupOperator::Or, self.build_all(items)),
        }
    }

    pub fn build_all(&self, nodes: &[Node]) -> Vec<FilterItem> {
        nodes.iter().map(|node| self.build(node)).collect()
    }

    fn filter(
        &self,
        member: Rc<MemberSymbol>,
        operator: FilterOperator,
        values: &[&str],
    ) -> Rc<BaseFilter> {
        let filter_type = if member.as_measure().is_ok() {
            FilterType::Measure
        } else {
            FilterType::Dimension
        };
        let values = values
            .iter()
            .map(|value| match *value {
                "NULL" => FilterValue::Null,
                value => FilterValue::Str(value.to_string()),
            })
            .collect();
        BaseFilter::try_new(
            self.ctx.query_tools().query_tools().clone(),
            member,
            filter_type,
            operator,
            Some(values),
            None,
        )
        .unwrap()
    }

    fn segment(&self, path: &str) -> Rc<BaseSegment> {
        let query = self.query(&format!("measures: [base.count]\nsegments: [{path}]"));
        only_segment(&query)
    }

    fn expression_segment(&self, cube: &str, name: &str, sql: &str) -> Rc<BaseSegment> {
        let member_sql: Rc<dyn MemberSql> = Rc::new(MockMemberSql::new(sql).unwrap());
        let expression = MockMemberExpressionDefinition::builder()
            .expression_name(Some(name.to_string()))
            .name(Some(name.to_string()))
            .cube_name(Some(cube.to_string()))
            .expression(MemberExpressionExpressionDef::Sql(member_sql))
            .build();
        let query = self.query_with_segments(
            "measures: [base.count]",
            vec![OptionsMember::MemberExpression(Rc::new(expression))],
        );
        only_segment(&query)
    }
}

fn only_segment(query: &QueryProperties) -> Rc<BaseSegment> {
    match query.segments().as_slice() {
        [FilterItem::Segment(segment)] => segment.clone(),
        _ => panic!("expected exactly one segment"),
    }
}

pub fn group(operator: FilterGroupOperator, items: Vec<FilterItem>) -> FilterItem {
    FilterItem::Group(Rc::new(FilterGroup::new(operator, items)))
}

/// The tree with every filter as the member it was built on, every segment as
/// `segment(..)` and every group as `and(..)` / `or(..)`.
pub fn shape(items: &[FilterItem]) -> String {
    format!("[{}]", items.iter().map(item_shape).join(", "))
}

pub fn item_shape(item: &FilterItem) -> String {
    match item {
        FilterItem::Item(filter) => filter.raw_member_evaluator().full_name(),
        FilterItem::Segment(segment) => format!("segment({})", segment.full_name()),
        FilterItem::Group(group) => {
            let operator = match group.operator {
                FilterGroupOperator::And => "and",
                FilterGroupOperator::Or => "or",
            };
            format!(
                "{operator}({})",
                group.items.iter().map(item_shape).join(", ")
            )
        }
    }
}

/// A compiled fixture model with the query tools filters are built against.
pub struct Model {
    ctx: TestContext,
}

impl Model {
    /// Compiles `contract/filters/<fixture>.yaml`.
    pub fn new(fixture: &str) -> Self {
        Self {
            ctx: TestContext::new(schema(fixture)).unwrap(),
        }
    }

    /// The fixture compiled for a query that masks `members`, each with an
    /// optional request-shaped mask filter.
    pub fn with_masks(fixture: &str, members: &[(&str, Option<&str>)]) -> Self {
        let items = members
            .iter()
            .map(|(member, filter)| MaskedMemberItem {
                member: member.to_string(),
                filter: filter.map(item),
            })
            .collect();
        Self {
            ctx: TestContext::new_with_masked_member_items(schema(fixture), items).unwrap(),
        }
    }

    pub fn query_tools(&self) -> Rc<QueryTools> {
        self.ctx.query_tools().query_tools().clone()
    }

    pub fn compiler(&self) -> RefMut<'_, Compiler> {
        self.ctx.query_tools().compiler().borrow_mut()
    }

    /// A dimension (with an optional granularity suffix), measure or segment.
    pub fn member(&self, path: &str) -> Rc<MemberSymbol> {
        self.compiler()
            .add_auto_resolved_member_evaluator(path.to_string())
            .unwrap_or_else(|e| panic!("{path} does not compile: {}", e.message))
    }

    pub fn mask_filter(&self, member: &str) -> Option<FilterItem> {
        self.ctx.query_tools().member_mask_filter(member)
    }
}

fn schema(fixture: &str) -> MockSchema {
    MockSchema::from_yaml_file(&format!("contract/filters/{fixture}.yaml"))
}

/// A request filter item from its JSON form, as the API delivers it.
pub fn item(json: &str) -> NativeFilterItem {
    serde_json::from_str(json).unwrap_or_else(|e| panic!("bad filter item {json}: {e}"))
}

pub fn value(value: &FilterValue) -> String {
    match value {
        FilterValue::Str(s) => format!("{s:?}"),
        FilterValue::Num(n) => n.to_string(),
        FilterValue::Bool(b) => b.to_string(),
        FilterValue::Null => "null".to_string(),
    }
}

pub fn values(values: &[FilterValue]) -> String {
    format!(
        "[{}]",
        values.iter().map(value).collect::<Vec<_>>().join(", ")
    )
}

/// A leaf as `Variant("member") Operator [values]`, the member as given. A
/// time dimension also shows its granularity and, when it carries one, its
/// date range as `{from..to}`: its name alone reads `_day` without a
/// granularity too.
pub fn leaf(filter: &BaseFilter) -> String {
    let member = filter.raw_member_evaluator();
    let time_dimension = match member.as_time_dimension() {
        Ok(td) => {
            let granularity = match td.granularity() {
                Some(granularity) => format!("[{granularity}]"),
                None => "[no granularity]".to_string(),
            };
            let date_range = match td.date_range_vec() {
                Some(range) => format!("{{{}}}", range.join("..")),
                None => String::new(),
            };
            format!("{granularity}{date_range}")
        }
        Err(_) => String::new(),
    };
    format!(
        "{member:?}{time_dimension} {:?} {}",
        filter.filter_operator(),
        values(filter.values())
    )
}

/// A filter tree as `AND(..; ..)` / `OR(..; ..)` over leaves and segments.
pub fn tree(item: &FilterItem) -> String {
    match item {
        FilterItem::Item(filter) => leaf(filter),
        FilterItem::Segment(segment) => {
            format!("Segment({:?})", segment.member_evaluator().full_name())
        }
        FilterItem::Group(group) => format!(
            "{}({})",
            group.operator,
            group.items.iter().map(tree).collect::<Vec<_>>().join("; ")
        ),
    }
}
