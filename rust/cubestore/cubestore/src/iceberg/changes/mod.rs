//! `DELETE`, `UPDATE` and `MERGE` of Iceberg tables. A statement runs as a query that returns the
//! changed rows: workers write their new versions to data files, and gather the positions of the old
//! ones. This node writes the files that delete these positions, and commits both together.

mod deletes;
mod exec;
mod rewrite;

pub use exec::{ChangeWriteExec, WrittenChanges};
pub use rewrite::{changed_table, TARGET};

use crate::iceberg::changes::deletes::{write_deletes, Deletes};
use crate::iceberg::changes::exec::{IS_WRITTEN_COLUMN, MATCHED_TWICE};
use crate::iceberg::changes::rewrite::{rewrite, Action, ChangeKind, ROW_ID_COLUMN};
use crate::iceberg::commit::{CommitError, TableChange};
use crate::iceberg::table::IcebergTable;
use crate::iceberg::write::PartitionValuesExec;
use crate::CubeError;
use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::Column;
use datafusion::datasource::{provider_as_source, TableProvider, TableType};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{
    lit, Case, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Volatility,
};
use datafusion::physical_expr::expressions::Column as PhysicalColumn;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use datafusion::prelude::SessionConfig;
use datafusion::scalar::ScalarValue;
use futures::StreamExt;
use iceberg::arrow::PROJECTED_PARTITION_VALUE_COLUMN;
use iceberg::expr::Predicate;
use iceberg::metadata_columns::{
    RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS, RESERVED_COL_NAME_ROW_ID,
};
use iceberg::spec::{read_data_files_from_avro, DataFile, FormatVersion, Operation, Transform};
use iceberg::table::Table;
use iceberg::{Error, ErrorKind};
use iceberg_datafusion::write::PartitionExpr;
use sqlparser::ast::{visit_relations, ObjectName, Query, Statement};
use std::ops::ControlFlow;
use std::sync::Arc;

/// Files that are deleted at a time after a conflict.
const CLEANUP_CONCURRENCY: usize = 16;

/// A statement that changes rows, as it was planned for one snapshot of its table.
pub struct Change {
    kind: ChangeKind,
    target: IcebergTable,
    actions: Vec<Action>,
    keeps_row_ids: bool,
    /// The first column of the query with a value for a row.
    first_value: usize,
    /// The statement reads the table in another place too, where it isn't known which rows of
    /// others would change its result.
    reads_all_rows: bool,
}

impl Change {
    /// Returns the change with the query for its rows, which reads `target` by the name `TARGET`.
    pub fn new(
        statement: Statement,
        target: IcebergTable,
        is_volatile: impl Fn(&str) -> bool,
    ) -> std::result::Result<(Self, Box<Query>), CubeError> {
        let metadata = target.table().metadata();
        if metadata.format_version() < FormatVersion::V2 {
            return Err(CubeError::user(format!(
                "Rows of the iceberg table '{}' can't be changed, because it has format version 1. Upgrade it to version 2.",
                target.table().identifier()
            )));
        }
        let name = changed_table(&statement).cloned();
        let schema = target.schema();
        let columns = schema.fields().iter().map(|f| f.name().as_str());
        let columns = columns.collect::<Vec<_>>();
        let changes = rewrite(statement, &columns, target.has_row_ids(), is_volatile)?;
        let reads_all_rows = name.is_some_and(|name| reads(&changes.query, &name));
        let change = Self {
            kind: changes.kind,
            target: target.with_positions(changes.keeps_row_ids)?,
            first_value: changes.first_value(),
            keeps_row_ids: changes.keeps_row_ids,
            actions: changes.actions,
            reads_all_rows,
        };
        Ok((change, changes.query))
    }

    pub fn target(&self) -> &IcebergTable {
        &self.target
    }

    /// Turns the plan of the query into one that writes what it returns.
    pub fn plan(&self, query: LogicalPlan) -> Result<LogicalPlan> {
        let columns = query.schema().iter().map(Column::from).collect::<Vec<_>>();
        let column = |index: usize| match columns.get(index) {
            Some(column) => Ok(Expr::Column(column.clone())),
            None => Err(DataFusionError::Internal(
                "The query for changed rows lacks a column".to_string(),
            )),
        };
        let action = column(0)?;
        let writes_rows = self.actions.iter().any(|a| matches!(a, Action::Write(_)));
        let mut fields = Vec::new();
        let mut exprs = Vec::new();
        if writes_rows {
            for (i, field) in self.target.table_schema().fields().iter().enumerate() {
                let value = |action: &Action| {
                    let index = match action {
                        Action::Write(values) => values.get(i).copied().flatten(),
                        Action::Delete => None,
                    };
                    match index {
                        Some(index) => column(self.first_value + index)?
                            .cast_to(field.data_type(), query.schema()),
                        None => Ok(lit(ScalarValue::try_from(field.data_type())?)),
                    }
                };
                exprs.push(self.by_action(&action, value)?.alias(field.name()));
                fields.push(field.as_ref().clone().with_nullable(true));
            }
        }
        let is_written = |action: &Action| Ok(lit(matches!(action, Action::Write(_))));
        exprs.push(column(1)?.alias(RESERVED_COL_NAME_FILE));
        exprs.push(column(2)?.alias(RESERVED_COL_NAME_POS));
        exprs.push(
            self.by_action(&action, is_written)?
                .alias(IS_WRITTEN_COLUMN),
        );
        fields.push(Field::new(RESERVED_COL_NAME_FILE, DataType::Utf8View, true));
        fields.push(Field::new(RESERVED_COL_NAME_POS, DataType::Int64, true));
        fields.push(Field::new(IS_WRITTEN_COLUMN, DataType::Boolean, true));
        if self.keeps_row_ids {
            exprs.push(column(ROW_ID_COLUMN)?.alias(RESERVED_COL_NAME_ROW_ID));
            fields.push(Field::new(RESERVED_COL_NAME_ROW_ID, DataType::Int64, true));
        }
        let input = LogicalPlanBuilder::from(query).project(exprs)?.build()?;
        let writer = ChangeWriter {
            table: self.target.table().clone(),
            schema: Arc::new(Schema::new(fields)),
            writes_rows,
        };
        LogicalPlanBuilder::insert_into(
            input,
            TARGET,
            provider_as_source(Arc::new(writer)),
            InsertOp::Append,
        )?
        .build()
    }

    /// The value for the action of each row.
    fn by_action(&self, action: &Expr, value: impl Fn(&Action) -> Result<Expr>) -> Result<Expr> {
        if let [only] = self.actions.as_slice() {
            return value(only);
        }
        let cases = self.actions.iter().zip(1i64..);
        let cases = cases
            .map(|(of, number)| {
                let is_it = action.clone().eq(lit(number));
                Ok((Box::new(is_it), Box::new(value(of)?)))
            })
            .collect::<Result<Vec<_>>>()?;
        if cases.is_empty() {
            return Err(DataFusionError::Plan(
                "MERGE needs at least one WHEN clause".to_string(),
            ));
        }
        Ok(Expr::Case(Case::new(None, cases, None)))
    }

    /// Commits what the parts of the statement wrote. Returns the number of changed rows.
    pub async fn commit(&self, changes: WrittenChanges) -> std::result::Result<u64, CommitError> {
        let table = self.target.table();
        let rows = changes.rows;
        let mut written = Vec::new();
        let result = self.try_commit(changes, &mut written).await;
        if matches!(
            result,
            Err(CommitError::Conflict(_)) | Err(CommitError::Failed(_))
        ) {
            delete_files(table, &written).await;
        }
        result.map(|()| rows)
    }

    async fn try_commit(
        &self,
        changes: WrittenChanges,
        written: &mut Vec<String>,
    ) -> std::result::Result<(), CommitError> {
        let table = self.target.table();
        let results = changes.data_files.iter().map(|result| result.as_slice());
        let data_files = read_data_files(table, results)?;
        written.extend(data_files.iter().map(|f| f.file_path().to_string()));
        if changes.has_repeated {
            return Err(Error::new(ErrorKind::DataInvalid, MATCHED_TWICE).into());
        }
        let Deletes {
            removed_data_files,
            removed_delete_files,
            added,
            changed_data_files,
        } = write_deletes(table, changes.positions, &changes.memory, written).await?;
        let operation = if data_files.is_empty() {
            Operation::Delete
        } else {
            Operation::Overwrite
        };
        let moves_rows = !data_files.is_empty();
        let mut change = TableChange::new(table.clone(), operation)
            .add_data_files(data_files)
            .remove_data_files(removed_data_files)
            .remove_delete_files(removed_delete_files)
            .add_delete_files(added, changed_data_files);
        if self.is_serializable()? {
            change = if self.reads_all_rows {
                change.reads_table()
            } else {
                let rows = self.target.scanned_rows();
                change.read_rows(rows.unwrap_or(Predicate::AlwaysTrue))
            };
            if moves_rows {
                change = change.moves_rows();
            }
        } else {
            // Rows that others moved to new files stay, so it has to run again on these.
            change = change.moves_rows();
        }
        change.commit(self.target.catalog().as_ref()).await?;
        Ok(())
    }

    /// Whether rows that others add in the meantime matter, by the settings of the table.
    fn is_serializable(&self) -> iceberg::Result<bool> {
        let property = match self.kind {
            ChangeKind::Delete => "write.delete.isolation-level",
            ChangeKind::Update => "write.update.isolation-level",
            ChangeKind::Merge => "write.merge.isolation-level",
        };
        let properties = self.target.table().metadata().properties();
        match properties
            .get(property)
            .map(|v| v.to_lowercase())
            .as_deref()
        {
            None | Some("serializable") => Ok(true),
            Some("snapshot") => Ok(false),
            Some(other) => Err(Error::new(
                ErrorKind::DataInvalid,
                format!("Unknown value '{}' of {}", other, property),
            )),
        }
    }
}

fn reads(query: &Query, table: &ObjectName) -> bool {
    let is_read = visit_relations(query, |name| {
        let parts = name.0.iter().zip(&table.0);
        let mut same = parts.map(|(a, b)| {
            let (a, b) = (a.as_ident(), b.as_ident());
            a.zip(b).is_some_and(|(a, b)| a.value == b.value)
        });
        if name.0.len() == table.0.len() && same.all(|same| same) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    });
    is_read.is_break()
}

/// Whether a function can return something else for the same row.
pub fn is_volatile(state: &dyn Session, name: &str) -> bool {
    let function = state.scalar_functions().get(&name.to_lowercase());
    function.is_some_and(|f| f.signature().volatility == Volatility::Volatile)
}

/// Reads what the writers of a statement returned.
pub fn read_data_files<'a>(
    table: &Table,
    results: impl Iterator<Item = &'a [u8]>,
) -> iceberg::Result<Vec<DataFile>> {
    let metadata = table.metadata();
    let mut files = Vec::new();
    for mut result in results {
        files.extend(read_data_files_from_avro(
            &mut result,
            metadata.current_schema(),
            metadata.default_partition_spec_id(),
            metadata.default_partition_type(),
            metadata.format_version(),
        )?);
    }
    Ok(files)
}

/// Deletes files that didn't get into the table. What stays is found by a later cleanup.
async fn delete_files(table: &Table, paths: &[String]) {
    let deletions = paths.iter().map(|path| async move {
        if let Err(e) = table.file_io().delete(path).await {
            log::warn!("Can't delete the unused Iceberg file {}: {}", path, e);
        }
    });
    futures::stream::iter(deletions.collect::<Vec<_>>())
        .buffer_unordered(CLEANUP_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
}

/// Stands for the table at the end of the plan, where the changed rows go.
#[derive(Debug)]
struct ChangeWriter {
    table: Table,
    schema: SchemaRef,
    writes_rows: bool,
}

impl ChangeWriter {
    /// Divides the rows as an insert does: each file is for one partition of the table.
    fn divide(
        &self,
        input: Arc<dyn ExecutionPlan>,
        config: &SessionConfig,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let metadata = self.table.metadata();
        let spec = metadata.default_partition_spec();
        let partitions = config.target_partitions();
        if spec.is_unpartitioned() {
            let partitioning = Partitioning::RoundRobinBatch(partitions);
            return Ok(Arc::new(RepartitionExec::try_new(input, partitioning)?));
        }
        let values = PartitionExpr::try_new(spec.clone(), metadata.current_schema().clone())?;
        let input = Arc::new(PartitionValuesExec::try_new(values, input)?);
        let index = input.schema().index_of(PROJECTED_PARTITION_VALUE_COLUMN)?;
        let value = Arc::new(PhysicalColumn::new(PROJECTED_PARTITION_VALUE_COLUMN, index));
        // Other transforms have few values, which would leave most partitions without rows.
        let has_many_values =
            |t: &Transform| matches!(t, Transform::Identity | Transform::Bucket(_));
        let partitioning = if spec.fields().iter().any(|f| has_many_values(&f.transform)) {
            Partitioning::Hash(vec![value.clone()], partitions)
        } else {
            Partitioning::RoundRobinBatch(partitions)
        };
        Ok(Arc::new(RepartitionExec::try_new(input, partitioning)?))
    }
}

#[async_trait]
impl TableProvider for ChangeWriter {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        _projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Err(DataFusionError::Internal(
            "Changed rows can only be written".to_string(),
        ))
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        _insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input = if self.writes_rows {
            self.divide(input, state.config())?
        } else {
            input
        };
        let write = ChangeWriteExec::new(self.table.clone(), input, self.writes_rows);
        Ok(Arc::new(CoalescePartitionsExec::new(Arc::new(write))))
    }
}
