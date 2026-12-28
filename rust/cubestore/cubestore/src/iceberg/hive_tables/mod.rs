//! Reads tables of a Hive Metastore that are not in the Iceberg format: Parquet files in a
//! directory for each partition. The metastore knows the columns and the partitions, but not the
//! files. Other programs add, replace and delete these at any time.

mod definition;
mod partitions;
mod table;
mod types;

pub use definition::{refusal, Definition};
pub use table::{forget_files, reads_hive_files, HiveTable};
