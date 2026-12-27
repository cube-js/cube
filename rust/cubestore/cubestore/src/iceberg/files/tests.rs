use super::*;
use crate::iceberg::files::source::ReadLimits;
use arrow_avro::writer::format::AvroOcfFormat;
use arrow_avro::writer::WriterBuilder;
use datafusion::arrow::array::{ArrayRef, AsArray, Int32Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::DataFusionError;
use datafusion::execution::memory_pool::{GreedyMemoryPool, UnboundedMemoryPool};
use datafusion::parquet::arrow::ArrowWriter;
use iceberg::expr::{Bind, Predicate, Reference};
use iceberg::metadata_columns::{file_field, row_id_field, spec_id_field};
use iceberg::spec::{
    Datum, NestedField, PartitionSpec, PrimitiveType, Schema as TableSchema, Type,
};
use itertools::Itertools;
use orc_rust::ArrowWriterBuilder;

const DATA: &str = "memory:/data";
const ROWS_PER_BLOCK: i64 = 10;

fn field(id: i32, name: &str, to: PrimitiveType) -> NestedFieldRef {
    NestedField::optional(id, name, Type::Primitive(to)).into()
}

fn table_schema() -> TableSchema {
    let fields = [
        field(1, "id", PrimitiveType::Long),
        field(2, "name", PrimitiveType::String),
    ];
    TableSchema::builder().with_fields(fields).build().unwrap()
}

/// A block of an Avro file or a stripe of an ORC file for each batch.
fn encode(batches: &[RecordBatch], format: DataFileFormat) -> Vec<u8> {
    let schema = batches[0].schema();
    let mut bytes = Vec::new();
    if format == DataFileFormat::Avro {
        let writer = WriterBuilder::new(schema.as_ref().clone());
        let mut writer = writer.build::<_, AvroOcfFormat>(&mut bytes).unwrap();
        for batch in batches {
            writer.write(batch).unwrap();
        }
        writer.finish().unwrap();
    } else if format == DataFileFormat::Parquet {
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
        for batch in batches {
            writer.write(batch).unwrap();
            writer.flush().unwrap();
        }
        writer.close().unwrap();
    } else {
        let mut writer = ArrowWriterBuilder::new(&mut bytes, schema)
            .try_build()
            .unwrap();
        for batch in batches {
            writer.write(batch).unwrap();
            writer.flush_stripe().unwrap();
        }
        writer.close().unwrap();
    }
    bytes
}

fn numbered(blocks: i64) -> Vec<RecordBatch> {
    let blocks = (0..blocks).map(|block| {
        let ids = block * ROWS_PER_BLOCK..(block + 1) * ROWS_PER_BLOCK;
        let names = ids.clone().map(|i| format!("n{}", i % 7));
        RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(ids)) as ArrayRef,
            ),
            ("name", Arc::new(StringArray::from_iter_values(names))),
        ])
        .unwrap()
    });
    blocks.collect()
}

struct Files {
    io: FileIO,
    reader: FileReader,
    size: u64,
    format: DataFileFormat,
    predicate: Option<Predicate>,
    memory: Arc<dyn MemoryPool>,
}

impl Files {
    async fn new(format: DataFileFormat, data: Vec<u8>) -> Self {
        let io = FileIO::new_with_memory();
        let size = data.len() as u64;
        io.new_output(DATA)
            .unwrap()
            .write(data.into())
            .await
            .unwrap();
        let runtime = iceberg::Runtime::try_current().unwrap();
        let parquet = ArrowReaderBuilder::new(io.clone(), runtime);
        let config = SessionConfig::new().with_batch_size(7);
        Self {
            reader: FileReader::new(&config, io.clone(), parquet),
            io,
            size,
            format,
            predicate: None,
            memory: Arc::new(UnboundedMemoryPool::default()),
        }
    }

    /// As a new scan.
    fn forget_deletes(&mut self) {
        self.reader.deletes = Arc::new(DeleteFiles::new(self.io.clone(), 7));
    }

    async fn delete(
        &self,
        file_type: DataContentType,
        columns: Vec<(&str, ArrayRef)>,
        ids: Option<Vec<i32>>,
    ) -> FileScanTaskDeleteFile {
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let bytes = encode(&[batch], self.format);
        let path = format!("memory:/{}", uuid::Uuid::new_v4());
        let size = bytes.len() as u64;
        let output = self.io.new_output(&path).unwrap();
        output.write(bytes.into()).await.unwrap();
        FileScanTaskDeleteFile::builder()
            .with_file_path(path)
            .with_file_size_in_bytes(size)
            .with_file_type(file_type)
            .with_file_format(self.format)
            .with_partition_spec_id(0)
            .with_equality_ids(ids)
            .build()
            .unwrap()
    }

    async fn read(
        &self,
        range: Range<u64>,
        columns: &[NestedFieldRef],
        deletes: Vec<FileScanTaskDeleteFile>,
    ) -> Result<Vec<RecordBatch>> {
        let schema = Arc::new(table_schema());
        let predicate = self.predicate.clone();
        let predicate = predicate.map(|p| p.bind(schema.clone(), true).unwrap());
        let split = FileScanTask::builder()
            .with_predicate(predicate)
            .with_file_size_in_bytes(self.size)
            .with_start(range.start)
            .with_length(range.end - range.start)
            .with_data_file_path(DATA.to_string())
            .with_data_file_format(self.format)
            .with_schema(schema)
            .with_project_field_ids(columns.iter().map(|c| c.id).collect())
            .with_partition_spec(Some(Arc::new(PartitionSpec::unpartition_spec())))
            .with_first_row_id(Some(100))
            .with_data_sequence_number(Some(1))
            .with_deletes(deletes)
            .with_case_sensitive(true)
            .build()
            .unwrap();
        let fields = columns.iter().map(|c| {
            let data_type = match c.id {
                // Its type in scans that find rows to delete.
                RESERVED_FIELD_ID_FILE => DataType::RunEndEncoded(
                    Field::new("run_ends", DataType::Int32, false).into(),
                    Field::new("values", DataType::Utf8, true).into(),
                ),
                _ => type_to_arrow_type(&c.field_type).unwrap(),
            };
            Field::new(&c.name, data_type, true)
        });
        let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
        self.reader
            .open(split, &schema, &self.memory)
            .await?
            .try_collect()
            .await
    }

    async fn ids(&self, range: Range<u64>, deletes: Vec<FileScanTaskDeleteFile>) -> Vec<i64> {
        let columns = [field(1, "id", PrimitiveType::Long)];
        let batches = self.read(range, &columns, deletes).await.unwrap();
        let ids = batches
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec());
        ids.collect()
    }
}

#[tokio::test]
async fn parts_of_a_file_have_all_rows_once() {
    for format in [DataFileFormat::Avro, DataFileFormat::Orc] {
        let files = Files::new(format, encode(&numbered(5), format)).await;
        let all = (0..5 * ROWS_PER_BLOCK).collect::<Vec<_>>();
        assert_eq!(files.ids(0..files.size, vec![]).await, all);
        let mut cuts = Vec::new();
        for cut in 1..files.size {
            let mut ids = files.ids(0..cut, vec![]).await;
            cuts.push(ids.len());
            ids.extend(files.ids(cut..files.size, vec![]).await);
            assert_eq!(ids, all, "{} cut at {}", format, cut);
        }
        cuts.dedup();
        // The first stripe starts right after the first bytes, so it's always in the first part.
        let expected = [0, 10, 20, 30, 40, 50];
        assert!(cuts.ends_with(&expected[1..]), "{}: {:?}", format, cuts);

        let no_columns = files.read(0..files.size, &[], vec![]).await.unwrap();
        assert_eq!(no_columns.iter().map(|b| b.num_rows()).sum::<usize>(), 50);
    }
}

#[tokio::test]
async fn columns_that_are_not_in_the_file() {
    for format in [DataFileFormat::Avro, DataFileFormat::Orc] {
        let files = Files::new(format, encode(&numbered(2), format)).await;
        let columns = [
            iceberg::metadata_columns::pos_field().clone(),
            row_id_field().clone(),
            field(1, "id", PrimitiveType::Long),
            file_field().clone(),
            spec_id_field().clone(),
        ];
        let result = files.read(0..files.size, &columns, vec![]).await.unwrap();
        let rows = result.iter().flat_map(|b| {
            let column = |i: usize| b.column(i).as_primitive::<Int64Type>().values().to_vec();
            itertools::izip!(column(0), column(1), column(2)).collect::<Vec<_>>()
        });
        let expected = (0..20).map(|i| (i, 100 + i, i)).collect::<Vec<_>>();
        assert_eq!(rows.collect::<Vec<_>>(), expected);
        let first = pretty_format_batches(&[result[0].slice(0, 1).project(&[3, 4]).unwrap()]);
        let first = first.unwrap().to_string();
        assert!(first.contains("| memory:/data | 0        |"), "{}", first);
    }
}

#[tokio::test]
async fn deleted_rows_are_left_out() {
    for format in [DataFileFormat::Avro, DataFileFormat::Orc] {
        let files = Files::new(format, encode(&numbered(3), format)).await;
        let paths = StringArray::from(vec!["memory:/another", DATA, DATA, DATA]);
        let positions = Int64Array::from(vec![5, 0, 13, 29]);
        let by_position = files
            .delete(
                DataContentType::PositionDeletes,
                vec![("file_path", Arc::new(paths)), ("pos", Arc::new(positions))],
                None,
            )
            .await;
        // A narrower type than that of the column, which isn't read otherwise.
        let by_value = files
            .delete(
                DataContentType::EqualityDeletes,
                vec![
                    (
                        "name",
                        Arc::new(StringArray::from(vec![Some("n1"), Some("n2"), None])),
                    ),
                    ("id", Arc::new(Int32Array::from(vec![1, 1, 2]))),
                ],
                Some(vec![2, 1]),
            )
            .await;
        let by_name = files
            .delete(
                DataContentType::EqualityDeletes,
                vec![("name", Arc::new(StringArray::from(vec!["n6"])))],
                Some(vec![2]),
            )
            .await;
        let all = 0..files.size;
        let expected = |deleted: &[i64]| {
            let kept = (0..30).filter(|i| !deleted.contains(i));
            kept.collect::<Vec<_>>()
        };
        assert_eq!(
            files.ids(all.clone(), vec![by_position.clone()]).await,
            expected(&[0, 13, 29])
        );
        assert_eq!(
            files.ids(all.clone(), vec![by_value.clone()]).await,
            expected(&[1])
        );
        assert_eq!(
            files
                .ids(all.clone(), vec![by_position, by_value, by_name.clone()])
                .await,
            expected(&[0, 1, 6, 13, 20, 27, 29])
        );
        let part = files.ids(4..files.size, vec![by_name]).await;
        assert!(!part.is_empty() && part.iter().all(|i| i % 7 != 6));

        // Not a file that has the column by which rows are deleted.
        let wrong = files
            .delete(
                DataContentType::EqualityDeletes,
                vec![("other", Arc::new(Int64Array::from(vec![1])))],
                Some(vec![1]),
            )
            .await;
        let columns = [field(1, "id", PrimitiveType::Long)];
        let error = files.read(all, &columns, vec![wrong]).await.unwrap_err();
        assert!(
            error.to_string().contains("lacks the column id"),
            "{}",
            error
        );
    }
}

/// Stripes that are not read count too.
#[tokio::test]
async fn positions_in_parts_of_orc_files() {
    // Unlike the writer of the other tests, that of this file adds statistics.
    let bytes = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../cubestore-sql-tests/testdata/iceberg/stripes.orc"
    ));
    let mut files = Files::new(DataFileFormat::Orc, bytes.to_vec()).await;
    let paths = StringArray::from(vec![DATA; 3]);
    let positions = Int64Array::from(vec![0, 13, 29]);
    let delete = files
        .delete(
            DataContentType::PositionDeletes,
            vec![("file_path", Arc::new(paths)), ("pos", Arc::new(positions))],
            None,
        )
        .await;
    let expected = |rows: Range<i64>| {
        let kept = rows.filter(|i| ![0, 13, 29].contains(i));
        kept.collect::<Vec<_>>()
    };
    for cut in 1..files.size {
        let mut ids = files.ids(0..cut, vec![delete.clone()]).await;
        ids.extend(files.ids(cut..files.size, vec![delete.clone()]).await);
        assert_eq!(ids, expected(0..30), "cut at {}", cut);
    }
    // Leaves out the first stripe, not single rows.
    files.predicate = Some(Reference::new("id").greater_than(Datum::long(12)));
    let ids = files.ids(0..files.size, vec![delete]).await;
    assert_eq!(ids, expected(10..30));
}

#[tokio::test]
async fn deletes_count_against_the_memory_limit() {
    const ROWS: usize = 50_000;
    for format in [
        DataFileFormat::Avro,
        DataFileFormat::Orc,
        DataFileFormat::Parquet,
    ] {
        let data = if format == DataFileFormat::Avro {
            DataFileFormat::Avro
        } else {
            DataFileFormat::Orc
        };
        let mut files = Files::new(data, encode(&numbered(1), data)).await;
        files.format = format;
        let numbers = Arc::new(Int64Array::from_iter_values(5..5 + ROWS as i64)) as ArrayRef;
        let paths = Arc::new(StringArray::from(vec![DATA; ROWS])) as ArrayRef;
        let equal = vec![("id", numbers.clone())];
        let equal = files.delete(DataContentType::EqualityDeletes, equal, Some(vec![1]));
        let positions = vec![("file_path", paths), ("pos", numbers)];
        let positions = files.delete(DataContentType::PositionDeletes, positions, None);
        // An encoded key has 9 bytes, and a dense part of the positions one bit per row.
        let cases = [
            (equal.await, 32 * ROWS..64 * ROWS),
            (positions.await, ROWS / 8..ROWS / 4),
        ];
        files.format = data;
        for (delete, expected) in cases {
            files.memory = Arc::new(GreedyMemoryPool::new(8 << 20));
            let ids = files.ids(0..files.size, vec![delete.clone()]).await;
            assert_eq!(ids, [0, 1, 2, 3, 4]);
            let held = files.memory.reserved();
            assert!(expected.contains(&held), "{}: {}", format, held);

            files.memory = Arc::new(GreedyMemoryPool::new(expected.start / 2));
            files.forget_deletes();
            let columns = [field(1, "id", PrimitiveType::Long)];
            let result = files.read(0..files.size, &columns, vec![delete]).await;
            let error = result.unwrap_err();
            let error = error.find_root();
            assert!(
                matches!(error, DataFusionError::ResourcesExhausted(_)),
                "{}",
                error
            );
            assert_eq!(files.memory.reserved(), 0);
        }
    }
}

/// The reader of the library tells the positions, and our filter compares them.
#[tokio::test]
async fn positions_in_parts_of_parquet_files() {
    let bytes = encode(&numbered(3), DataFileFormat::Parquet);
    let mut files = Files::new(DataFileFormat::Parquet, bytes).await;
    files.format = DataFileFormat::Orc;
    let paths = StringArray::from(vec![DATA; 3]);
    let positions = Int64Array::from(vec![0, 13, 29]);
    let delete = files
        .delete(
            DataContentType::PositionDeletes,
            vec![("file_path", Arc::new(paths)), ("pos", Arc::new(positions))],
            None,
        )
        .await;
    files.format = DataFileFormat::Parquet;
    let kept = (0..30).filter(|i| ![0, 13, 29].contains(i));
    let kept = kept.collect::<Vec<i64>>();
    for cut in 1..files.size {
        let mut ids = files.ids(0..cut, vec![delete.clone()]).await;
        ids.extend(files.ids(cut..files.size, vec![delete.clone()]).await);
        assert_eq!(ids, kept, "cut at {}", cut);
    }
    // Skips the first row group, and rows of the second one.
    files.predicate = Some(Reference::new("id").greater_than(Datum::long(12)));
    let ids = files.ids(0..files.size, vec![delete]).await;
    assert_eq!(ids, kept[12..]);
}

#[test]
fn orc_types_are_a_tree() {
    let check = |children: Vec<Vec<u32>>| {
        let types = children.into_iter().map(|subtypes| orc_rust::proto::Type {
            subtypes,
            ..Default::default()
        });
        orc::check_types(&types.collect::<Vec<_>>())
    };
    check(vec![vec![1, 3], vec![2], vec![], vec![]]).unwrap();
    check(vec![vec![1], vec![1]]).unwrap_err();
    check(vec![vec![1], vec![2], vec![1]]).unwrap_err();
    check(vec![vec![1], vec![2, 2], vec![]]).unwrap_err();
    check(vec![vec![1]]).unwrap_err();
    let chain = |depth: u32| (1..=depth).map(|i| vec![i]).chain([vec![]]).collect();
    check(chain(100)).unwrap();
    check(chain(101)).unwrap_err();
}

/// Large footers and blocks take more than one read.
#[tokio::test]
async fn large_footers_and_blocks() {
    const ROWS: i64 = 1000;
    let ids = || Arc::new(Int64Array::from_iter_values(0..ROWS)) as ArrayRef;
    // Not a column of the table.
    let large = StringArray::from_iter_values((0..ROWS).map(|i| format!("{:010000}", i)));
    let long_name = "x".repeat(orc::TAIL_SIZE as usize);
    let batch =
        RecordBatch::try_from_iter([("id", ids()), (long_name.as_str(), Arc::new(large))]).unwrap();
    for format in [DataFileFormat::Avro, DataFileFormat::Orc] {
        let bytes = encode(&[batch.clone(), batch.clone()], format);
        if format == DataFileFormat::Avro {
            assert!(bytes.len() as u64 > 2 * avro::READ_SIZE);
        }
        let files = Files::new(format, bytes).await;
        let expected = (0..ROWS).chain(0..ROWS).collect::<Vec<_>>();
        assert_eq!(files.ids(0..files.size, vec![]).await, expected);
    }
}

/// Reads only the streams of a stripe that the columns need, as from a large one.
#[tokio::test]
async fn some_columns_of_a_stripe() {
    let bytes = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../cubestore-sql-tests/testdata/iceberg/types.orc"
    ));
    let files = Files::new(DataFileFormat::Orc, bytes.to_vec()).await;
    let read = |field_ids: Vec<i32>, limits: Option<ReadLimits>| {
        let (io, size) = (files.io.clone(), files.size);
        async move {
            let mut source = FileSource::open(&io, DATA, size).await?;
            source.limits = limits.unwrap_or_default();
            let request = FileRequest {
                range: 0..size,
                field_ids,
                fields: vec![],
                name_mapping: None,
                table: table_schema().as_struct().clone(),
                predicate: None,
                batch_size: 3,
            };
            let file = open_file(source, DataFileFormat::Orc, request).await?;
            let columns = file.columns;
            let batches = file.batches.try_collect::<Vec<_>>().await?;
            Ok::<_, DataFusionError>((columns, batches))
        }
    };
    let (all, _) = read((0..100).collect(), None).await.unwrap();
    let ids = all.iter().filter_map(|c| c.id).collect::<Vec<_>>();
    assert!(all.iter().any(|c| c.children.len() > 1) && ids.len() > 10);
    let exact = ReadLimits {
        max_gap: 0,
        small_stripe: 0,
    };
    let pairs = ids.iter().tuple_combinations().map(|(a, b)| vec![*a, *b]);
    for field_ids in pairs.chain(ids.iter().map(|id| vec![*id])) {
        let whole = read(field_ids.clone(), None).await.unwrap();
        assert_eq!(whole.0.len(), field_ids.len());
        assert_eq!(read(field_ids, Some(exact)).await.unwrap(), whole);
    }
}

/// A blob `deletion-vector-v1` of a Puffin file.
fn deletion_vector(positions: &[u16]) -> Vec<u8> {
    let mut body = b"\xd1\xd3\x39\x64".to_vec();
    // One bitmap for positions that start with 32 zero bits, with one array for 16 more.
    body.extend(1u64.to_le_bytes());
    body.extend(0u32.to_le_bytes());
    body.extend(12346u32.to_le_bytes());
    body.extend(1u32.to_le_bytes());
    body.extend(0u16.to_le_bytes());
    body.extend((positions.len() as u16 - 1).to_le_bytes());
    body.extend(16u32.to_le_bytes());
    body.extend(positions.iter().flat_map(|p| p.to_le_bytes()));
    let crc = body.iter().fold(!0u32, |crc, byte| {
        (0..8).fold(crc ^ u32::from(*byte), |crc, _| {
            (crc >> 1) ^ (0xedb88320 * (crc & 1))
        })
    });
    let mut blob = (body.len() as u32).to_be_bytes().to_vec();
    blob.extend(body);
    blob.extend((!crc).to_be_bytes());
    blob
}

#[tokio::test]
async fn deletion_vectors_of_one_file() {
    let vectors = [
        (DATA, deletion_vector(&[0, 13, 29]), 3),
        ("memory:/another", deletion_vector(&[5]), 1),
        (DATA, deletion_vector(&[7, 8]), 2),
    ];
    let mut puffin = b"PFA1".to_vec();
    let mut offsets = Vec::new();
    for (_, blob, _) in &vectors {
        offsets.push(puffin.len() as u64);
        puffin.extend(blob);
    }
    for format in [DataFileFormat::Avro, DataFileFormat::Orc] {
        let mut files = Files::new(format, encode(&numbered(3), format)).await;
        files.memory = Arc::new(GreedyMemoryPool::new(300));
        let output = files.io.new_output("memory:/puffin").unwrap();
        output.write(puffin.clone().into()).await.unwrap();
        let delete = |i: usize, record_count: u64| {
            let (path, blob, _) = &vectors[i];
            FileScanTaskDeleteFile::builder()
                .with_file_path("memory:/puffin".to_string())
                .with_file_size_in_bytes(puffin.len() as u64)
                .with_file_type(DataContentType::PositionDeletes)
                .with_file_format(DataFileFormat::Puffin)
                .with_partition_spec_id(0)
                .with_referenced_data_file(Some(path.to_string()))
                .with_content_offset(Some(offsets[i]))
                .with_content_size_in_bytes(Some(blob.len() as u64))
                .with_record_count(Some(record_count))
                .build()
                .unwrap()
        };
        let columns = [field(1, "id", PrimitiveType::Long)];
        let wrong = files
            .read(0..files.size, &columns, vec![delete(0, 4)])
            .await;
        assert!(wrong.is_err());
        // The same reader, which has no memory for the vectors of all files.
        for (i, deleted) in [(0, vec![0, 13, 29]), (1, vec![]), (2, vec![7, 8])] {
            let ids = files
                .ids(0..files.size, vec![delete(i, vectors[i].2)])
                .await;
            let expected = (0..30).filter(|id| !deleted.contains(id));
            assert_eq!(ids, expected.collect::<Vec<_>>(), "{} {}", format, i);
            assert_eq!(files.memory.reserved(), 0);
        }
    }
}

#[tokio::test]
async fn broken_files_are_errors() {
    for format in [DataFileFormat::Avro, DataFileFormat::Orc] {
        let data = encode(&numbered(2), format);
        let columns = [field(1, "id", PrimitiveType::Long)];
        for size in [0, 1, 3, data.len() / 2, data.len() - 1] {
            let files = Files::new(format, data[..size].to_vec()).await;
            let result = files.read(0..files.size, &columns, vec![]).await;
            assert!(result.is_err(), "{} of {} bytes", format, size);
        }
    }
}

/// `b` has the type that `a` defines, which isn't read.
#[tokio::test]
async fn avro_types_are_found_by_name() {
    let json = r#"{"type": "record", "name": "row", "namespace": "x", "fields": [
        {"name": "a", "field-id": 7, "type": {"type": "record", "name": "point", "fields": [
            {"name": "n", "type": "long", "field-id": 8}]}},
        {"name": "id", "field-id": 6, "type": "long"},
        {"name": "b", "field-id": 1, "type": ["null", "long"], "default": null},
        {"name": "c", "field-id": 9, "type": ["null", "point"], "default": null}]}"#;
    let point = Field::new("n", datafusion::arrow::datatypes::DataType::Int64, false);
    let points = |values: Vec<i64>| -> ArrayRef {
        Arc::new(datafusion::arrow::array::StructArray::from(vec![(
            Arc::new(point.clone()),
            Arc::new(Int64Array::from(values)) as ArrayRef,
        )]))
    };
    let columns = vec![
        ("a", points(vec![1, 2]), false),
        (
            "id",
            Arc::new(Int64Array::from(vec![3, 4])) as ArrayRef,
            false,
        ),
        ("b", Arc::new(Int64Array::from(vec![Some(5), None])), true),
        ("c", points(vec![7, 8]), true),
    ];
    let batch = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
    let source_columns = avro::columns_of_schema(json).unwrap();
    assert_eq!(source_columns[3].children, source_columns[0].children);
    assert_eq!(source_columns[3].children[0].id, Some(8));

    // The writer has no way to set ids, so this gives its rows another header.
    let bytes = encode(&[batch], DataFileFormat::Avro);
    let info = arrow_avro::reader::read_header_info(bytes.as_slice()).unwrap();
    let mut file = b"Obj\x01\x02\x16avro.schema".to_vec();
    let length = json.len() * 2;
    file.extend([length as u8 | 0x80, (length >> 7) as u8]);
    file.extend(json.as_bytes());
    file.push(0);
    file.extend(info.sync());
    file.extend(&bytes[info.header_len() as usize..]);

    let files = Files::new(DataFileFormat::Avro, file).await;
    // Column `b` by its id, not the one that is called `id`.
    let columns = [field(1, "id", PrimitiveType::Long)];
    let result = files.read(0..files.size, &columns, vec![]).await.unwrap();
    let ids = result[0].column(0).as_primitive::<Int64Type>();
    assert_eq!(ids, &Int64Array::from(vec![Some(5), None]));

    // Both columns that share a type.
    let source = FileSource::open(&files.io, DATA, files.size).await.unwrap();
    let request = FileRequest {
        range: 0..files.size,
        field_ids: vec![7, 9],
        fields: vec![],
        name_mapping: None,
        table: table_schema().as_struct().clone(),
        predicate: None,
        batch_size: 10,
    };
    let file = open_file(source, DataFileFormat::Avro, request)
        .await
        .unwrap();
    let batches = file.batches.try_collect::<Vec<_>>().await.unwrap();
    let values = |i: usize| {
        let point = batches[0].1.column(i).as_struct();
        point
            .column(0)
            .as_primitive::<Int64Type>()
            .values()
            .to_vec()
    };
    assert_eq!((values(0), values(1)), (vec![1, 2], vec![7, 8]));
}
