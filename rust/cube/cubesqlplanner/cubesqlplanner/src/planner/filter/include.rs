use super::base_filter::{BaseFilter, FilterType};
use super::{FilterGroup, FilterGroupOperator, FilterItem, FilterOperator};
use crate::cube_bridge::base_query_options::FilterValue;
use crate::planner::query_tools::QueryTools;
use crate::planner::time_dimension::{resolve_relative_date_range, QueryDateTimeHelper};
use crate::planner::{IncludeFilter, IncludeFilterValue, MemberSymbol, TimeDimensionSymbol};
use cubenativeutils::CubeError;
use std::rc::Rc;
use std::str::FromStr;

/// A multi-stage `filter.include` compiled into the filters its stage adds.
#[derive(Default)]
pub struct IncludeFilters {
    pub dimension: Vec<FilterItem>,
    /// Date ranges on time dimensions, which bound rolling windows like a
    /// query's `dateRange`.
    pub time_dimension: Vec<FilterItem>,
    pub measure: Vec<FilterItem>,
}

impl IncludeFilters {
    pub fn compile(
        include: &[IncludeFilter],
        query_tools: &Rc<QueryTools>,
    ) -> Result<Self, CubeError> {
        let mut result = Self::default();
        for filter in include {
            result.add(filter, query_tools)?;
        }
        Ok(result)
    }

    fn add(
        &mut self,
        filter: &IncludeFilter,
        query_tools: &Rc<QueryTools>,
    ) -> Result<(), CubeError> {
        // Include entries are ANDed already, so a top-level `and` splits into them.
        if let IncludeFilter::And(items) = filter {
            for item in items {
                self.add(item, query_tools)?;
            }
            return Ok(());
        }
        let Some(filter_type) = filter_type(filter)? else {
            return Ok(());
        };
        let compiled = compile_item(filter, &filter_type, query_tools)?;
        match filter_type {
            FilterType::Measure => self.measure.push(compiled),
            FilterType::Dimension => match as_time_dimension_date_range(&compiled, query_tools)? {
                Some(date_range) => self.time_dimension.push(date_range),
                None => self.dimension.push(compiled),
            },
        }
        Ok(())
    }
}

fn filter_type(filter: &IncludeFilter) -> Result<Option<FilterType>, CubeError> {
    match filter {
        IncludeFilter::And(items) | IncludeFilter::Or(items) => {
            items.iter().try_fold(None, |common, item| {
                FilterType::unify_in_group(common, filter_type(item)?)
            })
        }
        IncludeFilter::Member {
            member, operator, ..
        } => {
            let operator = FilterOperator::from_str(operator)?;
            Ok(Some(FilterType::classify(member.is_measure(), &operator)))
        }
    }
}

fn compile_item(
    filter: &IncludeFilter,
    filter_type: &FilterType,
    query_tools: &Rc<QueryTools>,
) -> Result<FilterItem, CubeError> {
    let group = |operator, items: &[IncludeFilter]| -> Result<FilterItem, CubeError> {
        let items = items
            .iter()
            .map(|item| compile_item(item, filter_type, query_tools))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(FilterItem::Group(Rc::new(FilterGroup::new(
            operator, items,
        ))))
    };
    match filter {
        IncludeFilter::And(items) => group(FilterGroupOperator::And, items),
        IncludeFilter::Or(items) => group(FilterGroupOperator::Or, items),
        IncludeFilter::Member {
            member,
            operator,
            values,
        } => {
            let operator = FilterOperator::from_str(operator)?;
            let values = values.iter().map(filter_value).collect();
            let values = if operator.compares_dates() {
                resolve_dates(&operator, values, query_tools)?
            } else {
                values
            };
            Ok(FilterItem::Item(BaseFilter::try_new(
                query_tools.clone(),
                member.clone(),
                filter_type.clone(),
                operator,
                Some(values),
                None,
            )?))
        }
    }
}

fn filter_value(value: &IncludeFilterValue) -> FilterValue {
    match value {
        IncludeFilterValue::Str(value) => FilterValue::Str(value.clone()),
        IncludeFilterValue::Bool(value) => FilterValue::Bool(*value),
        IncludeFilterValue::Num(value) => FilterValue::Num(*value),
        IncludeFilterValue::Null => FilterValue::Null,
    }
}

/// A single relative date value (`this month`, `last 7 days`, ...) becomes
/// absolute bounds in the query's time zone, as the REST API resolves it.
fn resolve_dates(
    operator: &FilterOperator,
    values: Vec<FilterValue>,
    query_tools: &Rc<QueryTools>,
) -> Result<Vec<FilterValue>, CubeError> {
    if let [FilterValue::Str(value)] = values.as_slice() {
        if let Some((start, end)) = resolve_relative_date_range(value, query_tools.timezone())? {
            let resolved = match operator {
                FilterOperator::BeforeDate | FilterOperator::AfterOrOnDate => vec![start],
                FilterOperator::BeforeOrOnDate | FilterOperator::AfterDate => vec![end],
                _ => vec![start, end],
            };
            return Ok(resolved.into_iter().map(FilterValue::Str).collect());
        }
    }
    // Anything else has to be an absolute date, or it reaches the database as text.
    for value in values.iter() {
        if let FilterValue::Str(value) = value {
            if QueryDateTimeHelper::parse_native_date_time(value).is_err() {
                return Err(CubeError::user(format!(
                    "Can't parse date '{}'. Use an absolute date or one of: this / last / next <unit>, last / next <n> <units>, today, yesterday, tomorrow",
                    value
                )));
            }
        }
    }
    Ok(values)
}

/// The filter re-targeted at the time dimension without granularity, the
/// member a query's `dateRange` filters, so rollups match it as well.
fn as_time_dimension_date_range(
    item: &FilterItem,
    query_tools: &Rc<QueryTools>,
) -> Result<Option<FilterItem>, CubeError> {
    let FilterItem::Item(filter) = item else {
        return Ok(None);
    };
    let member = filter.member_evaluator();
    let is_time = member
        .clone()
        .resolve_reference_chain()
        .as_dimension()
        .is_ok_and(|dimension| dimension.is_time());
    if !is_time || !matches!(filter.filter_operator(), FilterOperator::InDateRange) {
        return Ok(None);
    }
    // The range's alignment decides which stored grain can serve it.
    let date_range = match filter.values().as_slice() {
        [FilterValue::Str(from), FilterValue::Str(to)] => {
            Some((from.clone(), QueryDateTimeHelper::inclusive_to_date(to)?))
        }
        _ => None,
    };
    let time_dimension =
        MemberSymbol::new_time_dimension(TimeDimensionSymbol::new(member, None, None, date_range));
    Ok(Some(FilterItem::Item(BaseFilter::try_new(
        query_tools.clone(),
        time_dimension,
        FilterType::Dimension,
        FilterOperator::InDateRange,
        Some(filter.values().clone()),
        None,
    )?)))
}
