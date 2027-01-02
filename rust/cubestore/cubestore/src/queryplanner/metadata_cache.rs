use bytes::Bytes;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::config::TableParquetOptions;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::DefaultParquetFileReaderFactory;
use datafusion::datasource::physical_plan::ParquetFileReaderFactory;
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::execution::parquet_encryption::EncryptionFactory;
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::prelude::SessionConfig;
use futures_util::future::BoxFuture;
use futures_util::FutureExt;
use std::fmt;
use std::fmt::{Debug, Formatter};
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

/// Constructs the desired types of caches for Parquet Metadata.
pub trait MetadataCacheFactory: Sync + Send {
    /// Makes a noop cache (which doesn't cache)
    fn make_noop_cache(&self) -> Arc<dyn ParquetFileReaderFactory>;
    /// Makes an LRU-based cache.
    fn make_lru_cache(
        &self,
        max_capacity: u64,
        time_to_idle: Duration,
    ) -> Arc<dyn ParquetFileReaderFactory>;
    fn make_session_config(&self) -> SessionConfig {
        SessionConfig::new()
    }
}
/// Default MetadataCache, does not cache anything
#[derive(Debug)]
pub struct NoopParquetMetadataCache {
    default_factory: DefaultParquetFileReaderFactory,
}

impl NoopParquetMetadataCache {
    /// Creates a new DefaultMetadataCache
    pub fn new() -> Arc<Self> {
        Arc::new(NoopParquetMetadataCache {
            default_factory: DefaultParquetFileReaderFactory::new(Arc::new(
                object_store::local::LocalFileSystem::new(),
            )),
        })
    }
}

impl ParquetFileReaderFactory for NoopParquetMetadataCache {
    fn create_reader(
        &self,
        partition_index: usize,
        file_meta: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> datafusion::common::Result<Box<dyn AsyncFileReader + Send>> {
        self.default_factory
            .create_reader(partition_index, file_meta, metadata_size_hint, metrics)
    }
}

/// LruMetadataCache, caches parquet metadata.
pub struct LruParquetMetadataCacheFactory {
    default_factory: Arc<dyn ParquetFileReaderFactory>,
    cache: Arc<moka::sync::Cache<object_store::path::Path, Arc<ParquetMetaData>>>,
}

impl LruParquetMetadataCacheFactory {
    /// Creates a new LruMetadataCache
    pub fn new(max_capacity: u64, time_to_idle: Duration) -> Arc<Self> {
        Arc::new(Self {
            default_factory: Arc::new(DefaultParquetFileReaderFactory::new(Arc::new(
                object_store::local::LocalFileSystem::new(),
            ))),
            cache: Arc::new(
                moka::sync::Cache::builder()
                    .weigher(|_, value: &Arc<ParquetMetaData>| value.memory_size() as u32)
                    .max_capacity(max_capacity)
                    .time_to_idle(time_to_idle)
                    .build(),
            ),
        })
    }
}

impl ParquetFileReaderFactory for LruParquetMetadataCacheFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        file_meta: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> datafusion::common::Result<Box<dyn AsyncFileReader + Send>> {
        let path = file_meta.object_meta.location.clone();
        let reader = self.default_factory.create_reader(
            partition_index,
            file_meta,
            metadata_size_hint,
            metrics,
        )?;

        Ok(Box::new(LruCachingFileReader {
            path,
            reader,
            cache: self.cache.clone(),
        }))
    }
}

/// Constructs regular Noop or Lru MetadataCacheFactory objects.
pub struct BasicMetadataCacheFactory {}

impl BasicMetadataCacheFactory {
    /// Constructor
    pub fn new() -> BasicMetadataCacheFactory {
        BasicMetadataCacheFactory {}
    }
}

impl MetadataCacheFactory for BasicMetadataCacheFactory {
    fn make_noop_cache(&self) -> Arc<dyn ParquetFileReaderFactory> {
        NoopParquetMetadataCache::new()
    }

    fn make_lru_cache(
        &self,
        max_capacity: u64,
        time_to_idle: Duration,
    ) -> Arc<dyn ParquetFileReaderFactory> {
        LruParquetMetadataCacheFactory::new(max_capacity, time_to_idle)
    }
}

pub struct LruCachingFileReader {
    path: object_store::path::Path,
    reader: Box<dyn AsyncFileReader>,
    cache: Arc<moka::sync::Cache<object_store::path::Path, Arc<ParquetMetaData>>>,
}

impl LruCachingFileReader {
    pub fn new(
        path: object_store::path::Path,
        reader: Box<dyn AsyncFileReader>,
        cache: Arc<moka::sync::Cache<object_store::path::Path, Arc<ParquetMetaData>>>,
    ) -> LruCachingFileReader {
        LruCachingFileReader {
            path,
            reader,
            cache,
        }
    }
}

impl AsyncFileReader for LruCachingFileReader {
    fn get_bytes(
        &mut self,
        range: Range<u64>,
    ) -> BoxFuture<'_, datafusion::parquet::errors::Result<Bytes>> {
        self.reader.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, datafusion::parquet::errors::Result<Vec<Bytes>>> {
        self.reader.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, datafusion::parquet::errors::Result<Arc<ParquetMetaData>>> {
        let cache = self.cache.clone();
        let path = self.path.clone();
        async move {
            match cache.get(&path) {
                Some(metadata) => Ok(metadata),
                None => {
                    let metadata = self.reader.get_metadata(options).await?;
                    cache.insert(path, metadata.clone());
                    Ok(metadata)
                }
            }
        }
        .boxed()
    }
}

impl Debug for LruParquetMetadataCacheFactory {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("LruParquetMetadataCacheFactory")
            .field("cache", &"<moka::sync::Cache>")
            .field("default_factory", &self.default_factory)
            .finish()
    }
}

/// A `SessionConfig` extension that supplies Parquet decryption (and encryption) properties to
/// the scans CubeStore builds, via DataFusion's [`EncryptionFactory`].
pub struct ParquetEncryptionFactoryConfig {
    pub factory: Arc<dyn EncryptionFactory>,
}

/// Builds the `ParquetSource` for a CubeStore scan: the table options, the metadata cache (as the
/// file reader factory) and the encryption factory from the session config, if any.
pub fn new_parquet_source(
    schema: SchemaRef,
    options: TableParquetOptions,
    session_config: &SessionConfig,
    reader_factory: Arc<dyn ParquetFileReaderFactory>,
) -> ParquetSource {
    let source = ParquetSource::new(schema)
        .with_table_parquet_options(options)
        .with_parquet_file_reader_factory(reader_factory);
    match session_config.get_extension::<ParquetEncryptionFactoryConfig>() {
        Some(config) => source.with_encryption_factory(config.factory.clone()),
        None => source,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::config::EncryptionFactoryOptions;
    use datafusion::datasource::physical_plan::FileScanConfigBuilder;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::execution::TaskContext;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::encryption::decrypt::FileDecryptionProperties;
    use datafusion::parquet::encryption::encrypt::FileEncryptionProperties;
    use datafusion::parquet::file::properties::WriterProperties;
    use datafusion::physical_plan::collect;

    const KEY: &[u8] = b"0123456789012345";

    /// Reads encrypted files only, as a deployment without the unencrypted mode does.
    #[derive(Debug)]
    struct TestEncryptionFactory;

    #[async_trait]
    impl EncryptionFactory for TestEncryptionFactory {
        async fn get_file_encryption_properties(
            &self,
            _config: &EncryptionFactoryOptions,
            _schema: &SchemaRef,
            _file_path: &object_store::path::Path,
        ) -> datafusion::error::Result<Option<Arc<FileEncryptionProperties>>> {
            Ok(None)
        }

        async fn get_file_decryption_properties(
            &self,
            _config: &EncryptionFactoryOptions,
            _file_path: &object_store::path::Path,
        ) -> datafusion::error::Result<Option<Arc<FileDecryptionProperties>>> {
            Ok(Some(
                FileDecryptionProperties::builder(KEY.to_vec())
                    .with_encrypted_footer_required(true)
                    .build()?,
            ))
        }
    }

    async fn read(
        path: &std::path::Path,
        schema: SchemaRef,
        session_config: &SessionConfig,
        reader_factory: Arc<dyn ParquetFileReaderFactory>,
    ) -> datafusion::error::Result<Vec<RecordBatch>> {
        let source = new_parquet_source(
            schema,
            TableParquetOptions::default(),
            session_config,
            reader_factory,
        );
        let scan = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
            .with_file(PartitionedFile::from_path(
                path.to_str().unwrap().to_string(),
            )?)
            .build();
        let exec = Arc::new(DataSourceExec::new(Arc::new(scan)));
        collect(exec, Arc::new(TaskContext::default())).await
    }

    #[tokio::test]
    async fn scans_decrypt_with_the_factory_from_the_session_config() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let column: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let batch = RecordBatch::try_new(schema.clone(), vec![column]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, properties: WriterProperties| {
            let path = dir.path().join(name);
            let file = std::fs::File::create(&path).unwrap();
            let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(properties)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            path
        };
        let encryption = FileEncryptionProperties::builder(KEY.to_vec())
            .build()
            .unwrap();
        let encrypted = write(
            "encrypted.parquet",
            WriterProperties::builder()
                .with_file_encryption_properties(encryption)
                .build(),
        );
        let plain = write("plain.parquet", WriterProperties::builder().build());

        let without_keys = SessionConfig::new();
        let with_keys =
            SessionConfig::new().with_extension(Arc::new(ParquetEncryptionFactoryConfig {
                factory: Arc::new(TestEncryptionFactory),
            }));

        let caches = BasicMetadataCacheFactory::new();
        // The scans use both kinds of cache. Each read gets a new one, so none sees metadata that
        // an earlier read decrypted.
        let new_cache = |lru| match lru {
            true => caches.make_lru_cache(1 << 20, Duration::from_secs(60)),
            false => caches.make_noop_cache(),
        };
        for lru in [false, true] {
            let rows = read(&encrypted, schema.clone(), &with_keys, new_cache(lru)).await;
            assert_eq!(rows.unwrap(), vec![batch.clone()]);
            let rows = read(&plain, schema.clone(), &without_keys, new_cache(lru)).await;
            assert_eq!(rows.unwrap(), vec![batch.clone()]);

            let error = read(&encrypted, schema.clone(), &without_keys, new_cache(lru)).await;
            let error = error.unwrap_err().to_string();
            assert!(
                error.contains("decryption properties were not provided"),
                "{error}"
            );
            let error = read(&plain, schema.clone(), &with_keys, new_cache(lru)).await;
            let error = error.unwrap_err().to_string();
            assert!(error.contains("is not encrypted"), "{error}");
        }
    }
}
