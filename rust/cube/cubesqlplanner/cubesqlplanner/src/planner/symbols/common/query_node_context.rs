/// The query node a QUERY_CONTEXT condition is checked against: full `cube.member` paths,
/// the filter leaves that constrain the whole node (`or` groups are left out), the segments
/// it applies.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct QueryNodeContext {
    pub dimensions: Vec<String>,
    pub time_dimensions: Vec<QueryNodeTimeDimension>,
    pub measures: Vec<String>,
    pub filters: Vec<QueryNodeFilter>,
    pub segments: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryNodeTimeDimension {
    pub dimension: String,
    pub granularity: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryNodeFilter {
    pub member: String,
    pub operator: String,
    pub values: Option<Vec<Option<String>>>,
}
