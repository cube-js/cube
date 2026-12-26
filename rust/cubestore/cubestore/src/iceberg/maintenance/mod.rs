//! Statements that maintain an Iceberg table: `ALTER TABLE ... EXECUTE procedure(...)`.
//!
//! They delete files for good, so a file goes only if it can't be needed: by a snapshot that
//! stays, by a query or a write that may still run, or by another table or catalog whose metadata
//! is in the same place.

mod expire;
mod files;
mod listing;
mod options;
mod orphans;

pub use options::Procedure;

use crate::iceberg::storage::IcebergStorageFactory;
use crate::metastore::{Column, ColumnType};
use crate::store::DataFrame;
use crate::table::{Row, TableValue};
use iceberg::io::FileIO;
use iceberg::table::Table;
use iceberg::{Catalog, Error, ErrorKind, Result, Runtime, TableIdent};
use std::sync::Arc;

/// Files to read or delete at the same time, or in one request.
const CONCURRENCY: usize = 8;
const DELETE_BATCH: usize = 1000;

/// A table to maintain.
pub struct Maintenance {
    pub catalog: Arc<dyn Catalog>,
    pub ident: TableIdent,
    pub storage: Arc<IcebergStorageFactory>,
    pub runtime: Runtime,
}

/// What a procedure did, as names and counts.
pub type Metrics = Vec<(&'static str, usize)>;

impl Maintenance {
    pub async fn run(&self, procedure: Procedure) -> Result<Metrics> {
        match procedure {
            Procedure::ExpireSnapshots(options) => self.expire_snapshots(options).await,
            Procedure::RemoveOrphanFiles(options) => self.remove_orphan_files(options).await,
        }
    }

    /// Loads the table, unless its owner says that others need its files.
    async fn load_table(&self) -> Result<Table> {
        let table = self.catalog.load_table(&self.ident).await?;
        if !table.metadata().table_properties().gc_enabled()? {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                format!(
                    "Files of table {} can't be deleted, because its property gc.enabled is false",
                    self.ident
                ),
            ));
        }
        Ok(table)
    }
}

pub fn metrics_to_dataframe(metrics: Metrics) -> DataFrame {
    let columns = [
        ("metric_name", ColumnType::String),
        ("metric_value", ColumnType::Int),
    ];
    let columns = columns.into_iter().enumerate();
    let rows = metrics.into_iter().map(|(name, value)| {
        Row::new(vec![
            TableValue::String(name.to_string()),
            TableValue::Int(value as i64),
        ])
    });
    DataFrame::new(
        columns
            .map(|(i, (name, t))| Column::new(name.to_string(), t, i))
            .collect(),
        rows.collect(),
    )
}

/// Deletes files that nothing refers to anymore. If some can't be deleted, the others still are.
async fn delete_files(file_io: &FileIO, paths: Vec<String>) -> Result<()> {
    let mut failed = None;
    for batch in paths.chunks(DELETE_BATCH) {
        let deleted = file_io
            .delete_stream(futures::stream::iter(batch.to_vec()))
            .await;
        if let Err(e) = deleted {
            log::warn!("Unable to delete files of an Iceberg table: {}", e);
            failed.get_or_insert(e);
        }
    }
    match failed {
        None => Ok(()),
        Some(e) => Err(Error::new(
            e.kind(),
            "Some files that the table doesn't need anymore could not be deleted. The table is not affected. Run remove_orphan_files later to delete them",
        )
        .with_source(e)),
    }
}
