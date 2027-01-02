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
    /// Hash of what the task runs, without the files. Only if it aggregates each split of them
    /// apart from the others, so that a query which reads some of them can use their results.
    #[serde(default)]
    steps: Option<String>,
    /// The splits whose results the file has.
    #[serde(default)]
    parts: Vec<String>,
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
            steps: None,
            parts: Vec::new(),
        }
    }

    pub fn with_parts(self, steps: String, parts: Vec<String>) -> Self {
        Self {
            steps: Some(steps),
            parts,
            ..self
        }
    }

    pub fn steps(&self) -> &Option<String> {
        &self.steps
    }

    pub fn parts(&self) -> &Vec<String> {
        &self.parts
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
    Steps = 2,
}

base_rocks_secondary_index!(IcebergStage, IcebergStageRocksIndex);

rocks_table_impl!(
    IcebergStage,
    IcebergStageRocksTable,
    TableId::IcebergStages,
    {
        vec![
            Box::new(IcebergStageRocksIndex::Key),
            Box::new(IcebergStageRocksIndex::Steps),
        ]
    }
);

#[derive(Hash, Clone, Debug)]
pub enum IcebergStageIndexKey {
    Key(String),
    Steps(String),
}

impl RocksSecondaryIndex<IcebergStage, IcebergStageIndexKey> for IcebergStageRocksIndex {
    fn typed_key_by(&self, row: &IcebergStage) -> IcebergStageIndexKey {
        match self {
            Self::Key => IcebergStageIndexKey::Key(row.key.clone()),
            Self::Steps => IcebergStageIndexKey::Steps(row.steps.clone().unwrap_or_default()),
        }
    }

    fn key_to_bytes(&self, key: &IcebergStageIndexKey) -> Vec<u8> {
        match key {
            IcebergStageIndexKey::Key(key) | IcebergStageIndexKey::Steps(key) => {
                key.as_bytes().to_vec()
            }
        }
    }

    fn is_unique(&self) -> bool {
        match self {
            Self::Key => true,
            Self::Steps => false,
        }
    }

    fn should_index_row(&self, row: &IcebergStage) -> bool {
        match self {
            Self::Key => true,
            Self::Steps => row.steps.is_some(),
        }
    }

    fn version(&self) -> u32 {
        1
    }

    fn get_id(&self) -> IndexId {
        *self as IndexId
    }
}
