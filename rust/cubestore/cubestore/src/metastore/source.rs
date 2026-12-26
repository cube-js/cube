use super::{IndexId, RocksSecondaryIndex, TableId};
use crate::base_rocks_secondary_index;
use crate::metastore::{DataFrameValue, RocksEntity};
use crate::rocks_table_impl;
use byteorder::{BigEndian, WriteBytesExt};

use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::io::{Cursor, Write};

#[derive(Clone, Serialize, Deserialize, Debug, Hash)]
pub enum SourceCredentials {
    KSql {
        user: Option<String>,
        password: Option<String>,
        url: String,
    },
    Kafka {
        user: Option<String>,
        password: Option<String>,
        host: String,
        use_ssl: bool,
    },
    Iceberg(IcebergCatalogSettings),
}

/// An Iceberg catalog and the properties to open it and its storage with.
#[derive(Clone, Serialize, Deserialize, Hash, PartialEq, Eq)]
pub struct IcebergCatalogSettings {
    pub catalog_type: String,
    pub properties: BTreeMap<String, String>,
}

/// Properties that are safe to print. Any other may hold a secret, under names this version may
/// not know.
const PRINTABLE_ICEBERG_PROPERTIES: &[&str] = &[
    "warehouse",
    "prefix",
    "catalog_id",
    "region_name",
    "s3.region",
    "s3.path-style-access",
    "gcs.project-id",
    "adls.account-name",
];

impl fmt::Debug for IcebergCatalogSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let properties = self
            .properties
            .iter()
            .map(|(key, value)| {
                let printable = PRINTABLE_ICEBERG_PROPERTIES.contains(&key.as_str());
                (key, if printable { value.as_str() } else { "***" })
            })
            .collect::<BTreeMap<_, _>>();
        f.debug_struct("IcebergCatalogSettings")
            .field("catalog_type", &self.catalog_type)
            .field("properties", &properties)
            .finish()
    }
}

impl DataFrameValue<String> for SourceCredentials {
    fn value(v: &Self) -> String {
        format!("{:?}", v)
    }
}

crate::data_frame_from! {
#[derive(Clone, Serialize, Deserialize, Debug, Hash)]
pub struct Source {
    name: String,
    source_credentials: SourceCredentials
}
}

impl RocksEntity for Source {}

impl Source {
    pub fn new(name: String, source_credentials: SourceCredentials) -> Self {
        Self {
            name,
            source_credentials,
        }
    }

    pub fn name(&self) -> &String {
        &self.name
    }

    pub fn source_type(&self) -> &SourceCredentials {
        &self.source_credentials
    }
}

#[derive(Clone, Copy, Debug)]
pub enum SourceRocksIndex {
    Name = 1,
}

base_rocks_secondary_index!(Source, SourceRocksIndex);

rocks_table_impl!(Source, SourceRocksTable, TableId::Sources, {
    vec![Box::new(SourceRocksIndex::Name)]
});

#[derive(Hash, Clone, Debug)]
pub enum SourceIndexKey {
    Name(String),
}

impl RocksSecondaryIndex<Source, SourceIndexKey> for SourceRocksIndex {
    fn typed_key_by(&self, row: &Source) -> SourceIndexKey {
        match self {
            SourceRocksIndex::Name => SourceIndexKey::Name(row.name.to_string()),
        }
    }

    fn key_to_bytes(&self, key: &SourceIndexKey) -> Vec<u8> {
        match key {
            SourceIndexKey::Name(name) => {
                let mut buf = Cursor::new(Vec::new());
                buf.write_u32::<BigEndian>(name.len() as u32).unwrap();
                buf.write_all(name.as_bytes()).unwrap();
                buf.into_inner()
            }
        }
    }

    fn is_unique(&self) -> bool {
        match self {
            SourceRocksIndex::Name => true,
        }
    }

    fn version(&self) -> u32 {
        match self {
            SourceRocksIndex::Name => 1,
        }
    }

    fn get_id(&self) -> IndexId {
        *self as IndexId
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iceberg_properties_are_redacted() {
        let credentials = SourceCredentials::Iceberg(IcebergCatalogSettings {
            catalog_type: "rest".to_string(),
            properties: [
                ("warehouse", "main"),
                ("uri", "https://user:hidden@example.com"),
                ("s3.secret-access-key", "hidden"),
                ("unheard-of", "hidden"),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        });
        let printed = SourceCredentials::value(&credentials);
        assert!(printed.contains("main"), "{}", printed);
        assert!(!printed.contains("hidden"), "{}", printed);
    }
}
