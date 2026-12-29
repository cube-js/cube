use crate::metastore::source::{Source, SourceCredentials};
use crate::metastore::IdRow;
use crate::queryplanner::{InfoSchemaTableDef, InfoSchemaTableDefContext};
use crate::CubeError;
use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, StringArray, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field};
use std::sync::Arc;

/// Sources by name. Their settings are left out, because they have secrets.
pub struct SystemSourcesTableDef;

#[async_trait]
impl InfoSchemaTableDef for SystemSourcesTableDef {
    type T = IdRow<Source>;

    async fn rows(
        &self,
        ctx: InfoSchemaTableDefContext,
        _limit: Option<usize>,
    ) -> Result<Vec<Self::T>, CubeError> {
        ctx.meta_store.all_sources().await
    }

    fn schema(&self) -> Vec<Field> {
        vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("type", DataType::Utf8, false),
        ]
    }

    fn columns(&self, rows: Vec<Self::T>) -> Vec<ArrayRef> {
        let source_type = |row: &IdRow<Source>| match row.get_row().source_type() {
            SourceCredentials::KSql { .. } => "ksql",
            SourceCredentials::Kafka { .. } => "kafka",
            SourceCredentials::Iceberg(_) => "iceberg",
        };
        vec![
            Arc::new(UInt64Array::from_iter_values(
                rows.iter().map(|row| row.get_id()),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row.get_row().name()),
            )),
            Arc::new(StringArray::from_iter_values(rows.iter().map(source_type))),
        ]
    }
}

crate::base_info_schema_table_def!(SystemSourcesTableDef);
