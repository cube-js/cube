// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Cube: tests for the legacy CubeStore Parquet encryption format.

use arrow::record_batch::RecordBatchReader;
use arrow_array::{Array, ArrayRef, Decimal128Array, Int64Array, RecordBatch, StringArray};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::{
    ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection, RowSelector,
};
use parquet::encryption::decrypt::{FileDecryptionProperties, KeyRetriever};
use parquet::encryption::encrypt::FileEncryptionProperties;
use parquet::errors::{ParquetError, Result};
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::properties::WriterProperties;
use std::sync::Arc;

const KEY: [u8; 32] = [7u8; 32];

/// The Sha3-224 hash of `KEY`, which the former implementation stored as footer key metadata.
const KEY_HASH: [u8; 28] = [
    0x4f, 0xc3, 0xfe, 0x83, 0x26, 0xff, 0xf0, 0x5b, 0x4c, 0xde, 0xc0, 0x89, 0x8d, 0xf0, 0x91, 0x93,
    0x08, 0x86, 0xea, 0xa1, 0x1d, 0xe6, 0x9e, 0xce, 0x5e, 0x2e, 0x75, 0x6d,
];

/// Selects the key by its hash, as CubeStore does with several keys during key rotation.
struct HashKeyRetriever;

impl KeyRetriever for HashKeyRetriever {
    fn retrieve_key(&self, key_metadata: &[u8]) -> Result<Vec<u8>> {
        if key_metadata == KEY_HASH {
            Ok(KEY.to_vec())
        } else {
            Err(ParquetError::General("unknown key".to_string()))
        }
    }
}

fn read(
    data: Bytes,
    decryption: Arc<FileDecryptionProperties>,
    selection: Option<RowSelection>,
) -> RecordBatch {
    let options = ArrowReaderOptions::new()
        .with_file_decryption_properties(decryption)
        .with_page_index_policy(PageIndexPolicy::Required);
    let mut builder = ParquetRecordBatchReaderBuilder::try_new_with_options(data, options).unwrap();
    if let Some(selection) = selection {
        builder = builder.with_row_selection(selection);
    }
    let reader = builder.build().unwrap();
    let schema = reader.schema();
    let batches = reader.collect::<std::result::Result<Vec<_>, _>>().unwrap();
    arrow::compute::concat_batches(&schema, &batches).unwrap()
}

fn expected_rows(rows: impl Iterator<Item = usize> + Clone) -> RecordBatch {
    let a: ArrayRef = Arc::new(Int64Array::from_iter(
        rows.clone().map(|i| (i % 7 != 0).then_some(i as i64)),
    ));
    let b: ArrayRef = Arc::new(StringArray::from_iter(
        rows.clone().map(|i| Some(format!("s{}", i % 10))),
    ));
    let d: ArrayRef = Arc::new(
        Decimal128Array::from_iter(
            rows.map(|i| (i % 5 != 0).then_some(i as i128 * 1_000_000_000_000_000 - 7)),
        )
        .with_precision_and_scale(20, 2)
        .unwrap(),
    );
    RecordBatch::try_from_iter([("a", a), ("b", b), ("d", d)]).unwrap()
}

/// `tests/data/cube_legacy_encrypted.parquet` was written by CubeStore's former Parquet
/// encryption implementation (cube-js/arrow-rs, branch cube-46.0.1): 1000 rows in four row
/// groups, 50-row pages with page indexes, a dictionary-encoded column, nulls and an INT96
/// decimal.
fn legacy_file() -> Bytes {
    let path = format!(
        "{}/tests/data/cube_legacy_encrypted.parquet",
        env!("CARGO_MANIFEST_DIR")
    );
    Bytes::from(std::fs::read(path).unwrap())
}

#[test]
fn test_read_cube_legacy_encrypted_file() {
    let data = legacy_file();
    assert_eq!(&data[data.len() - 4..], b"PARE");

    let by_key = FileDecryptionProperties::builder(KEY.to_vec())
        .build()
        .unwrap();
    let by_hash = FileDecryptionProperties::with_key_retriever(Arc::new(HashKeyRetriever))
        .build()
        .unwrap();
    for decryption in [by_key, by_hash] {
        let batch = read(data.clone(), decryption.clone(), None);
        assert_eq!(batch, expected_rows(0..1000));

        // Page-level skipping reads (and decrypts) the offset index and individual pages.
        let selection = RowSelection::from(vec![
            RowSelector::skip(260),
            RowSelector::select(30),
            RowSelector::skip(500),
            RowSelector::select(10),
        ]);
        let batch = read(data.clone(), decryption, Some(selection));
        assert_eq!(batch, expected_rows((260..290).chain(790..800)));
    }
}

#[test]
fn test_read_cube_legacy_encrypted_file_wrong_key() {
    let decryption = FileDecryptionProperties::builder(vec![8u8; 32])
        .build()
        .unwrap();
    let options = ArrowReaderOptions::new().with_file_decryption_properties(decryption);
    let err = ParquetRecordBatchReaderBuilder::try_new_with_options(legacy_file(), options)
        .unwrap_err()
        .to_string();
    assert!(err.contains("unable to decrypt parquet footer"), "{err}");
}

fn write(encryption: Arc<FileEncryptionProperties>) -> Bytes {
    let batch = expected_rows(0..1000);
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(250))
        .set_data_page_row_count_limit(50)
        .set_write_batch_size(50)
        .with_file_encryption_properties(encryption)
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    Bytes::from(buf)
}

#[test]
fn test_write_cube_legacy_encrypted_file() {
    let encryption = FileEncryptionProperties::builder(KEY.to_vec())
        .with_footer_key_metadata(KEY_HASH.to_vec())
        .with_cube_legacy_format(true)
        .build()
        .unwrap();
    let data = write(encryption);
    assert_eq!(&data[data.len() - 4..], b"PARE");

    let decryption = FileDecryptionProperties::with_key_retriever(Arc::new(HashKeyRetriever))
        .build()
        .unwrap();
    let batch = read(data.clone(), decryption.clone(), None);
    assert_eq!(batch, expected_rows(0..1000));
    assert_eq!(batch.column(0).null_count(), 143);
    assert_eq!(batch.column(2).null_count(), 200);

    // The legacy format does not record column crypto metadata in the file.
    let options = ArrowReaderOptions::new().with_file_decryption_properties(decryption);
    let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(data, options).unwrap();
    let column = builder.metadata().row_group(0).column(0);
    // ... but the reader fills it in, so that column data is decrypted.
    assert!(column.crypto_metadata().is_some());
}

#[test]
fn test_cube_legacy_format_requires_uniform_encryption() {
    let err = FileEncryptionProperties::builder(KEY.to_vec())
        .with_cube_legacy_format(true)
        .with_column_key("a", vec![1u8; 16])
        .build()
        .unwrap_err()
        .to_string();
    assert!(err.contains("Cube legacy encryption format"), "{err}");
}
