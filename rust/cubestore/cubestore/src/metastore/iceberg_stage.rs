//! Results of stages of Iceberg queries that are kept for later queries. The files are in the
//! storage of Cube Store, like those of pre-aggregations.

use super::{IndexId, RocksSecondaryIndex, TableId};
use crate::base_rocks_secondary_index;
use crate::metastore::RocksEntity;
use crate::rocks_table_impl;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize};

/// What one task of a stage returned.
#[derive(Clone, Serialize, Deserialize, Debug, Hash, Eq, PartialEq)]
pub struct IcebergStage {
    /// Hash of what the task runs and of the files it reads.
    key: String,
    /// Differs each time the task runs. Stages that read this one name it in their `inputs`.
    run_id: String,
    /// The runs that the task has read. Rows can have another order in another run, or differ if
    /// the query leaves a choice, so results of different runs don't go together.
    inputs: String,
    file_size: u64,
    used_at: DateTime<Utc>,
}

impl RocksEntity for IcebergStage {}

impl IcebergStage {
    pub fn new(key: String, run_id: String, inputs: String, file_size: u64) -> Self {
        Self {
            key,
            run_id,
            inputs,
            file_size,
            used_at: Utc::now(),
        }
    }

    pub fn key(&self) -> &String {
        &self.key
    }

    pub fn run_id(&self) -> &String {
        &self.run_id
    }

    pub fn inputs(&self) -> &String {
        &self.inputs
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    pub fn used_at(&self) -> &DateTime<Utc> {
        &self.used_at
    }

    pub fn with_used_at(&self, used_at: DateTime<Utc>) -> Self {
        Self {
            used_at,
            ..self.clone()
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum IcebergStageRocksIndex {
    Key = 1,
}

base_rocks_secondary_index!(IcebergStage, IcebergStageRocksIndex);

rocks_table_impl!(
    IcebergStage,
    IcebergStageRocksTable,
    TableId::IcebergStages,
    { vec![Box::new(IcebergStageRocksIndex::Key)] }
);

#[derive(Hash, Clone, Debug)]
pub enum IcebergStageIndexKey {
    Key(String),
}

impl RocksSecondaryIndex<IcebergStage, IcebergStageIndexKey> for IcebergStageRocksIndex {
    fn typed_key_by(&self, row: &IcebergStage) -> IcebergStageIndexKey {
        match self {
            Self::Key => IcebergStageIndexKey::Key(row.key.clone()),
        }
    }

    fn key_to_bytes(&self, key: &IcebergStageIndexKey) -> Vec<u8> {
        match key {
            IcebergStageIndexKey::Key(key) => key.as_bytes().to_vec(),
        }
    }

    fn is_unique(&self) -> bool {
        match self {
            Self::Key => true,
        }
    }

    fn version(&self) -> u32 {
        1
    }

    fn get_id(&self) -> IndexId {
        *self as IndexId
    }
}
