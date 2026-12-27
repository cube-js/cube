//! The built-in Iceberg catalog: namespaces, and tables with the location of their current
//! metadata file. The files themselves are in object storage.

use super::{IndexId, RocksSecondaryIndex, TableId};
use crate::base_rocks_secondary_index;
use crate::metastore::RocksEntity;
use crate::rocks_table_impl;
use byteorder::{BigEndian, WriteBytesExt};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;
use std::fmt;

/// Why the catalog refused a request.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum IcebergCatalogError {
    NamespaceNotFound,
    NamespaceExists,
    NamespaceNotEmpty,
    TableNotFound,
    TableExists,
    /// The table changed since the version that the commit is based on.
    CommitConflict,
}

impl fmt::Display for IcebergCatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NamespaceNotFound => "Namespace is not found",
            Self::NamespaceExists => "Namespace already exists",
            Self::NamespaceNotEmpty => "Namespace is not empty",
            Self::TableNotFound => "Table is not found",
            Self::TableExists => "Table already exists",
            Self::CommitConflict => "Table was changed by another commit",
        })
    }
}

pub type IcebergCatalogResult<T> = Result<T, IcebergCatalogError>;

#[derive(Clone, Serialize, Deserialize, Debug, Hash, Eq, PartialEq)]
pub struct IcebergNamespace {
    /// Name of the source that the catalog belongs to.
    catalog: String,
    levels: Vec<String>,
    #[serde(default)]
    properties: BTreeMap<String, String>,
}

impl RocksEntity for IcebergNamespace {}

impl IcebergNamespace {
    pub fn new(catalog: String, levels: Vec<String>, properties: BTreeMap<String, String>) -> Self {
        Self {
            catalog,
            levels,
            properties,
        }
    }

    pub fn levels(&self) -> &Vec<String> {
        &self.levels
    }

    pub fn properties(&self) -> &BTreeMap<String, String> {
        &self.properties
    }

    pub fn with_properties(&self, properties: BTreeMap<String, String>) -> Self {
        Self {
            properties,
            ..self.clone()
        }
    }
}

#[derive(Clone, Serialize, Deserialize, Debug, Hash, Eq, PartialEq)]
pub struct IcebergTable {
    namespace_id: u64,
    name: String,
    metadata_location: String,
    /// Views are here too, because tables and views share their names.
    #[serde(default)]
    is_view: bool,
}

impl RocksEntity for IcebergTable {}

impl IcebergTable {
    pub fn new(namespace_id: u64, name: String, metadata_location: String) -> Self {
        Self {
            namespace_id,
            name,
            metadata_location,
            is_view: false,
        }
    }

    pub fn new_view(namespace_id: u64, name: String, metadata_location: String) -> Self {
        Self {
            is_view: true,
            ..Self::new(namespace_id, name, metadata_location)
        }
    }

    pub fn is_view(&self) -> bool {
        self.is_view
    }

    pub fn name(&self) -> &String {
        &self.name
    }

    pub fn metadata_location(&self) -> &String {
        &self.metadata_location
    }

    pub fn with_metadata_location(&self, metadata_location: String) -> Self {
        Self {
            metadata_location,
            ..self.clone()
        }
    }

    pub fn renamed(&self, namespace_id: u64, name: String) -> Self {
        Self {
            namespace_id,
            name,
            ..self.clone()
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum IcebergNamespaceRocksIndex {
    Name = 1,
    Catalog = 2,
}

base_rocks_secondary_index!(IcebergNamespace, IcebergNamespaceRocksIndex);

rocks_table_impl!(
    IcebergNamespace,
    IcebergNamespaceRocksTable,
    TableId::IcebergNamespaces,
    {
        vec![
            Box::new(IcebergNamespaceRocksIndex::Name),
            Box::new(IcebergNamespaceRocksIndex::Catalog),
        ]
    }
);

#[derive(Hash, Clone, Debug)]
pub enum IcebergNamespaceIndexKey {
    Name(String, Vec<String>),
    Catalog(String),
}

impl RocksSecondaryIndex<IcebergNamespace, IcebergNamespaceIndexKey>
    for IcebergNamespaceRocksIndex
{
    fn typed_key_by(&self, row: &IcebergNamespace) -> IcebergNamespaceIndexKey {
        match self {
            Self::Name => IcebergNamespaceIndexKey::Name(row.catalog.clone(), row.levels.clone()),
            Self::Catalog => IcebergNamespaceIndexKey::Catalog(row.catalog.clone()),
        }
    }

    fn key_to_bytes(&self, key: &IcebergNamespaceIndexKey) -> Vec<u8> {
        let mut buf = Vec::new();
        match key {
            IcebergNamespaceIndexKey::Name(catalog, levels) => {
                write_string(&mut buf, catalog);
                for level in levels {
                    write_string(&mut buf, level);
                }
            }
            IcebergNamespaceIndexKey::Catalog(catalog) => write_string(&mut buf, catalog),
        }
        buf
    }

    fn is_unique(&self) -> bool {
        match self {
            Self::Name => true,
            Self::Catalog => false,
        }
    }

    fn version(&self) -> u32 {
        1
    }

    fn get_id(&self) -> IndexId {
        *self as IndexId
    }
}

#[derive(Clone, Copy, Debug)]
pub enum IcebergTableRocksIndex {
    Name = 1,
    NamespaceId = 2,
}

base_rocks_secondary_index!(IcebergTable, IcebergTableRocksIndex);

rocks_table_impl!(
    IcebergTable,
    IcebergTableRocksTable,
    TableId::IcebergTables,
    {
        vec![
            Box::new(IcebergTableRocksIndex::Name),
            Box::new(IcebergTableRocksIndex::NamespaceId),
        ]
    }
);

#[derive(Hash, Clone, Debug)]
pub enum IcebergTableIndexKey {
    Name(u64, String),
    NamespaceId(u64),
}

impl RocksSecondaryIndex<IcebergTable, IcebergTableIndexKey> for IcebergTableRocksIndex {
    fn typed_key_by(&self, row: &IcebergTable) -> IcebergTableIndexKey {
        match self {
            Self::Name => IcebergTableIndexKey::Name(row.namespace_id, row.name.clone()),
            Self::NamespaceId => IcebergTableIndexKey::NamespaceId(row.namespace_id),
        }
    }

    fn key_to_bytes(&self, key: &IcebergTableIndexKey) -> Vec<u8> {
        let mut buf = Vec::new();
        match key {
            IcebergTableIndexKey::Name(namespace_id, name) => {
                buf.write_u64::<BigEndian>(*namespace_id).unwrap();
                write_string(&mut buf, name);
            }
            IcebergTableIndexKey::NamespaceId(namespace_id) => {
                buf.write_u64::<BigEndian>(*namespace_id).unwrap();
            }
        }
        buf
    }

    fn is_unique(&self) -> bool {
        match self {
            Self::Name => true,
            Self::NamespaceId => false,
        }
    }

    fn version(&self) -> u32 {
        1
    }

    fn get_id(&self) -> IndexId {
        *self as IndexId
    }
}

/// The length keeps apart strings that are written one after another.
fn write_string(buf: &mut Vec<u8>, value: &str) {
    buf.write_u32::<BigEndian>(value.len() as u32).unwrap();
    buf.extend_from_slice(value.as_bytes());
}
