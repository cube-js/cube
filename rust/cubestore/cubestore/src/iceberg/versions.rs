use crate::iceberg::metadata_tables::MetadataTable;
use crate::iceberg::table::IcebergTable;
use chrono::{DateTime, Utc};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::{plan_err, DFSchema, ScalarValue, TableReference};
use datafusion::datasource::{provider_as_source, source_as_provider, TableProvider};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{Expr, LogicalPlanBuilder};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use iceberg::spec::SnapshotRef;
use iceberg::table::Table;
use iceberg::util::snapshot::snapshot_id_as_of_time;
use sqlparser::ast::{TableFactor, TableVersion};
use std::sync::Arc;

/// Plans tables with `FOR VERSION AS OF` or `FOR TIMESTAMP AS OF`.
#[derive(Debug)]
pub struct TableVersions {
    /// The time that NOW() returns in the query.
    pub started_at: Option<DateTime<Utc>>,
}

impl RelationPlanner for TableVersions {
    fn plan_relation(
        &self,
        mut relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> Result<RelationPlanning> {
        let TableFactor::Table {
            name,
            alias,
            version: version @ Some(_),
            ..
        } = &mut relation
        else {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        };
        let Some(version) = version.take() else {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        };
        let version = self.version(version, context)?;
        let name = context.object_name_to_table_reference(name.clone())?;
        let source = context.context_provider().get_table_source(name.clone())?;
        let provider = source_as_provider(&source)?;
        let (at_version, snapshot): (Arc<dyn TableProvider>, _) =
            if let Some(table) = provider.downcast_ref::<IcebergTable>() {
                let snapshot = version.find(table.table())?;
                let id = snapshot.snapshot_id();
                (Arc::new(table.at(snapshot)?), id)
            } else if let Some(metadata) = provider.downcast_ref::<MetadataTable>() {
                let snapshot = version.find(metadata.table())?;
                let id = snapshot.snapshot_id();
                (Arc::new(metadata.at(snapshot)?), id)
            } else {
                return plan_err!("'{name}' can't be read as of a version or time");
            };
        // DataFusion takes scans of the same name for equal, whatever they read, and runs equal
        // subqueries once.
        let scan_name = format!("{name} FOR VERSION AS OF {snapshot}");
        let scan_name = TableReference::bare(scan_name);
        let plan = LogicalPlanBuilder::scan(scan_name, provider_as_source(at_version), None)?
            .alias(name)?
            .build()?;
        let planned = PlannedRelation::new(plan, alias.take());
        Ok(RelationPlanning::Planned(Box::new(planned)))
    }
}

impl TableVersions {
    fn version(
        &self,
        version: TableVersion,
        context: &mut dyn RelationPlannerContext,
    ) -> Result<Version> {
        match version {
            // How the parser returns `FOR VERSION AS OF`.
            TableVersion::ForSystemTimeAsOf(version) => {
                match self.constant(version, context)? {
                    Some(ScalarValue::Int64(Some(id))) => Ok(Version::Snapshot(id)),
                    Some(ScalarValue::Utf8(Some(name))) => Ok(Version::Reference(name)),
                    _ => plan_err!("VERSION AS OF takes the id of a snapshot, or the name of a branch or tag in single quotes"),
                }
            }
            TableVersion::TimestampAsOf(time) => {
                let time = self.constant(time, context)?.filter(|time| {
                    matches!(
                        time.data_type(),
                        DataType::Timestamp(_, _) | DataType::Date32 | DataType::Utf8
                    )
                });
                let millis = DataType::Timestamp(TimeUnit::Millisecond, Some("+00:00".into()));
                match time.map(|time| time.cast_to(&millis)).transpose()? {
                    Some(ScalarValue::TimestampMillisecond(Some(millis), _)) => {
                        Ok(Version::Time(millis))
                    }
                    _ => plan_err!("TIMESTAMP AS OF takes a date or a timestamp that doesn't depend on rows"),
                }
            }
            version => plan_err!("Unsupported version of a table: {version}"),
        }
    }

    /// `None` if the value is known only when the query runs.
    fn constant(
        &self,
        expr: sqlparser::ast::Expr,
        context: &mut dyn RelationPlannerContext,
    ) -> Result<Option<ScalarValue>> {
        let expr = context.sql_to_expr(expr, &DFSchema::empty())?;
        let simplify = SimplifyContext::builder()
            .with_query_execution_start_time(self.started_at)
            .build();
        match ExprSimplifier::new(simplify).simplify(expr)? {
            Expr::Literal(value, _) => Ok(Some(value)),
            _ => Ok(None),
        }
    }
}

#[derive(Debug)]
enum Version {
    Snapshot(i64),
    /// A branch or a tag.
    Reference(String),
    /// Milliseconds since 1970 in UTC.
    Time(i64),
}

impl Version {
    fn find(&self, table: &Table) -> Result<SnapshotRef> {
        let metadata = table.metadata();
        let (snapshot, what) = match self {
            Self::Snapshot(id) => (metadata.snapshot_by_id(*id), format!("snapshot {id}")),
            Self::Reference(name) => (
                metadata.snapshot_for_ref(name),
                format!("branch or tag '{name}'"),
            ),
            Self::Time(millis) => {
                let id = snapshot_id_as_of_time(&table.metadata_ref(), *millis).ok();
                let time = DateTime::<Utc>::from_timestamp_millis(*millis);
                let time = time.map_or_else(|| millis.to_string(), |time| time.to_rfc3339());
                (
                    // The log has snapshots that are expired too.
                    id.and_then(|id| metadata.snapshot_by_id(id)),
                    format!("snapshot as of {time}"),
                )
            }
        };
        snapshot.cloned().ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Iceberg table '{}' has no {}, or it has expired",
                table.identifier(),
                what
            ))
        })
    }
}
