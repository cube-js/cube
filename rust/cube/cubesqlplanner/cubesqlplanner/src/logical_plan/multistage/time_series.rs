use crate::logical_plan::*;
use crate::planner::{InputId, MemberSymbol};
use cubenativeutils::CubeError;
use std::rc::Rc;
use typed_builder::TypedBuilder;

/// Query over the calendar cube supplying the period each series point
/// belongs to, for `to_date` windows whose granularity defines its own SQL.
#[derive(Clone)]
pub struct CalendarSource {
    query: Rc<Query>,
    /// The series time dimension on the calendar cube itself: the column of
    /// `query` the series points are read from.
    time_dimension: Rc<MemberSymbol>,
}

impl CalendarSource {
    pub fn new(query: Rc<Query>, time_dimension: Rc<MemberSymbol>) -> Self {
        Self {
            query,
            time_dimension,
        }
    }

    pub fn query(&self) -> &Rc<Query> {
        &self.query
    }

    pub fn time_dimension(&self) -> &Rc<MemberSymbol> {
        &self.time_dimension
    }
}

/// Date-axis subquery for a rolling window — generates the series of
/// points the rolling computation walks over. The range comes
/// either from a literal `date_range` or from a sibling
/// `MultiStageGetDateRange` subquery (`get_date_range_multistage_ref`).
#[derive(TypedBuilder)]
pub struct MultiStageTimeSeries {
    /// Name of the subquery the series is rendered as. A recursive series refers
    /// to itself by it.
    name: String,
    time_dimension: Rc<MemberSymbol>,
    #[builder(default)]
    date_range: Option<Vec<String>>,
    #[builder(default)]
    get_date_range_multistage_ref: Option<Rc<SubqueryRef>>,
    /// `None` when every window on this series bounds itself by interval math.
    #[builder(default)]
    calendar_source: Option<CalendarSource>,
    /// The time dimension at each granularity `calendar_source` projects a
    /// period for.
    #[builder(default)]
    period_dimensions: Vec<Rc<MemberSymbol>>,
}

impl MultiStageTimeSeries {
    pub fn name(&self) -> &String {
        &self.name
    }

    pub fn time_dimension(&self) -> &Rc<MemberSymbol> {
        &self.time_dimension
    }

    pub fn date_range(&self) -> &Option<Vec<String>> {
        &self.date_range
    }

    pub fn get_date_range_multistage_ref(&self) -> &Option<Rc<SubqueryRef>> {
        &self.get_date_range_multistage_ref
    }

    pub fn calendar_source(&self) -> &Option<CalendarSource> {
        &self.calendar_source
    }

    pub fn period_dimensions(&self) -> &Vec<Rc<MemberSymbol>> {
        &self.period_dimensions
    }
}

impl PrettyPrint for MultiStageTimeSeries {
    fn pretty_print(&self, result: &mut PrettyPrintResult, state: &PrettyPrintState) {
        result.println("Time Series", state);
        let state = state.new_level();
        result.println(
            &format!("time_dimension: {}", self.time_dimension().full_name()),
            &state,
        );
        if let Some(date_range) = self.date_range() {
            result.println(
                &format!("date_range: [{}, {}]", date_range[0], date_range[1]),
                &state,
            );
        }
        if !self.period_dimensions.is_empty() {
            result.println(
                &format!(
                    "period_dimensions: {}",
                    self.period_dimensions
                        .iter()
                        .map(|d| d.full_name())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                &state,
            );
        }
        if let Some(calendar_source) = self.calendar_source() {
            result.println(
                &format!(
                    "calendar_time_dimension: {}",
                    calendar_source.time_dimension().full_name()
                ),
                &state,
            );
            result.println("calendar_source:", &state);
            calendar_source
                .query()
                .pretty_print(result, &state.new_level());
        }
        if let Some(get_date_range_multistage_ref) = self.get_date_range_multistage_ref() {
            result.println(
                &format!(
                    "get_date_range_multistage_ref: {} {}",
                    get_date_range_multistage_ref.name(),
                    get_date_range_multistage_ref.id()
                ),
                &state,
            );
        }
    }
}

impl LogicalNode for MultiStageTimeSeries {
    fn as_plan_node(self: &Rc<Self>) -> PlanNode {
        PlanNode::MultiStageTimeSeries(self.clone())
    }

    fn inputs(&self) -> Vec<PlanNode> {
        self.calendar_source
            .iter()
            .map(|source| source.query().as_plan_node())
            .collect()
    }

    fn with_inputs(self: Rc<Self>, inputs: Vec<PlanNode>) -> Result<Rc<Self>, CubeError> {
        let expected = if self.calendar_source.is_some() { 1 } else { 0 };
        check_inputs_len(&inputs, expected, self.node_name())?;
        if let (Some(source), Some(calendar_source)) =
            (inputs.into_iter().next(), &self.calendar_source)
        {
            Ok(Rc::new(Self {
                name: self.name.clone(),
                time_dimension: self.time_dimension.clone(),
                date_range: self.date_range.clone(),
                get_date_range_multistage_ref: self.get_date_range_multistage_ref.clone(),
                calendar_source: Some(CalendarSource::new(
                    source.into_logical_node()?,
                    calendar_source.time_dimension().clone(),
                )),
                period_dimensions: self.period_dimensions.clone(),
            }))
        } else {
            Ok(self)
        }
    }

    fn referenced_inputs(&self) -> Vec<InputId> {
        self.get_date_range_multistage_ref
            .iter()
            .map(|r| r.id())
            .collect()
    }

    fn with_forwarded_input(
        self: Rc<Self>,
        forwards: &InputForwards,
    ) -> Result<Rc<Self>, CubeError> {
        if !forwards.replaces_any(&self.referenced_inputs()) {
            return Ok(self);
        }
        Ok(Rc::new(Self {
            name: self.name.clone(),
            time_dimension: self.time_dimension.clone(),
            date_range: self.date_range.clone(),
            get_date_range_multistage_ref: self
                .get_date_range_multistage_ref
                .as_ref()
                .map(|input| input.forwarded(forwards)),
            calendar_source: self.calendar_source.clone(),
            period_dimensions: self.period_dimensions.clone(),
        }))
    }

    fn node_name(&self) -> &'static str {
        "MultiStageTimeSeries"
    }

    fn try_from_plan_node(plan_node: PlanNode) -> Result<Rc<Self>, CubeError> {
        if let PlanNode::MultiStageTimeSeries(item) = plan_node {
            Ok(item)
        } else {
            Err(cast_error(&plan_node, "MultiStageTimeSeries"))
        }
    }
}
