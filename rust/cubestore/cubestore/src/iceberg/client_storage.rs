//! Files of Iceberg tables that are opened with a client of Cube Store instead of those of the
//! Iceberg library, which can't keep exchanged credentials from one file to the next.

use crate::iceberg::maintenance::listing::ListedFile;
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::StreamExt;
use iceberg::io::{FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage};
use iceberg::{Error, ErrorKind, Result};
use object_store::buffered::BufWriter;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::ops::Range;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;

/// `client` is for the whole bucket. The caller checks that paths are in this bucket.
#[derive(Debug, Clone)]
pub struct ClientStorage {
    client: Arc<dyn ObjectStore>,
}

impl ClientStorage {
    pub fn new(client: Arc<dyn ObjectStore>) -> Self {
        Self { client }
    }

    /// Lists the files under `directory`. `root` is the URL of the bucket.
    pub fn list(
        &self,
        root: &str,
        directory: &str,
    ) -> Result<BoxStream<'static, Result<ListedFile>>> {
        let directory = Path::parse(directory).map_err(invalid_path)?;
        let root = root.to_string();
        let files = self.client.list(Some(&directory)).map(move |file| {
            let file = file.map_err(storage_error)?;
            Ok(ListedFile {
                path: format!("{}{}", root, file.location),
                modified_at: Some(file.last_modified.timestamp_millis()),
                size: file.size,
                etag: file.e_tag,
            })
        });
        Ok(files.boxed())
    }

    pub async fn modified_at(&self, path: &str) -> Result<Option<i64>> {
        let file = self.client.head(&key_of(path)?).await;
        let file = file.map_err(storage_error)?;
        Ok(Some(file.last_modified.timestamp_millis()))
    }
}

/// The name of the file in the bucket, exactly as it is in `path`.
fn key_of(path: &str) -> Result<Path> {
    let key = path
        .split_once("://")
        .and_then(|(_, rest)| rest.split_once('/'))
        .map(|(_, key)| key)
        .filter(|key| !key.is_empty() && !key.ends_with('/'));
    let Some(key) = key else {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!("'{}' doesn't name a file", path),
        ));
    };
    Path::parse(key).map_err(invalid_path)
}

fn invalid_path(error: object_store::path::Error) -> Error {
    Error::new(ErrorKind::DataInvalid, "Invalid path").with_source(error)
}

fn storage_error(error: object_store::Error) -> Error {
    Error::new(ErrorKind::Unexpected, "Failure in doing io operation").with_source(error)
}

fn ignore_missing<T>(deleted: object_store::Result<T>) -> Result<()> {
    match deleted {
        Ok(_) | Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(e) => Err(storage_error(e)),
    }
}

#[async_trait]
#[typetag::serde(name = "CubeStoreClientStorage")]
impl Storage for ClientStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        match self.client.head(&key_of(path)?).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(storage_error(e)),
        }
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        let file = self.client.head(&key_of(path)?).await;
        let size = file.map_err(storage_error)?.size;
        Ok(FileMetadata { size })
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let file = self.client.get(&key_of(path)?).await;
        let content = file.map_err(storage_error)?.bytes().await;
        content.map_err(storage_error)
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        Ok(Box::new(Reader {
            client: self.client.clone(),
            key: key_of(path)?,
        }))
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        let mut writer = self.writer(path).await?;
        writer.write(bs).await?;
        writer.close().await?;
        Ok(())
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        Ok(Box::new(Writer {
            inner: BufWriter::new(self.client.clone(), key_of(path)?),
            size: 0,
        }))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        ignore_missing(self.client.delete(&key_of(path)?).await)
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        let directory = key_of(path.trim_end_matches('/'))?;
        let files = self.client.list(Some(&directory));
        let files = files.map(|file| file.map(|file| file.location)).boxed();
        let mut deleted = self.client.delete_stream(files);
        while let Some(result) = deleted.next().await {
            ignore_missing(result)?;
        }
        Ok(())
    }

    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> Result<()> {
        let keys = paths.map(|path| key_of(&path)).collect::<Vec<_>>().await;
        let keys = keys.into_iter().collect::<Result<Vec<_>>>()?;
        let keys = futures::stream::iter(keys).map(Ok).boxed();
        let mut deleted = self.client.delete_stream(keys);
        while let Some(result) = deleted.next().await {
            ignore_missing(result)?;
        }
        Ok(())
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }
}

/// `Storage` demands this. Other nodes make their own client from their own settings.
impl Serialize for ClientStorage {
    fn serialize<S: Serializer>(&self, _: S) -> std::result::Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom(
            "A client of Cube Store's own storage can't be sent to other nodes",
        ))
    }
}

impl<'de> Deserialize<'de> for ClientStorage {
    fn deserialize<D: Deserializer<'de>>(_: D) -> std::result::Result<Self, D::Error> {
        Err(serde::de::Error::custom(
            "A client of Cube Store's own storage can't be sent to other nodes",
        ))
    }
}

struct Reader {
    client: Arc<dyn ObjectStore>,
    key: Path,
}

#[async_trait]
impl FileRead for Reader {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        // The storage refuses a request for no bytes.
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        let content = self.client.get_range(&self.key, range).await;
        content.map_err(storage_error)
    }
}

struct Writer {
    inner: BufWriter,
    size: u64,
}

#[async_trait]
impl FileWrite for Writer {
    async fn write(&mut self, bs: Bytes) -> Result<()> {
        self.size += bs.len() as u64;
        self.inner.put(bs).await.map_err(storage_error)
    }

    async fn close(&mut self) -> Result<FileMetadata> {
        let closed = self.inner.shutdown().await;
        closed.map_err(|e| {
            Error::new(ErrorKind::Unexpected, "Failure in doing io operation").with_source(e)
        })?;
        Ok(FileMetadata { size: self.size })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::TryStreamExt;
    use object_store::memory::InMemory;

    const ROOT: &str = "abfss://fs@account.dfs.core.windows.net/";

    #[tokio::test]
    async fn files_keep_their_names() {
        let client = Arc::new(InMemory::new());
        let storage = ClientStorage::new(client.clone());
        let path = |name: &str| format!("{}tenant/iceberg-tables/{}", ROOT, name);
        let names = ["t/data/a=1%2F2 b?#c/1.parquet", "t/2.avro", "t-other/3"];
        for name in names {
            storage.write(&path(name), "content".into()).await.unwrap();
            let key = Path::parse(format!("tenant/iceberg-tables/{}", name)).unwrap();
            assert!(client.head(&key).await.is_ok(), "{}", name);
        }

        let first = path(names[0]);
        assert_eq!(storage.metadata(&first).await.unwrap().size, 7);
        assert_eq!(storage.read(&first).await.unwrap(), "content");
        let reader = storage.reader(&first).await.unwrap();
        assert_eq!(reader.read(3..7).await.unwrap(), "tent");
        assert_eq!(reader.read(3..3).await.unwrap(), "");
        assert!(storage.modified_at(&first).await.unwrap().unwrap() > 0);

        let list = async || {
            let files = storage.list(ROOT, "tenant/iceberg-tables/t").unwrap();
            let files: Vec<_> = files.try_collect().await.unwrap();
            let mut paths: Vec<_> = files.into_iter().map(|file| file.path).collect();
            paths.sort();
            paths
        };
        assert_eq!(list().await, [path(names[1]), path(names[0])]);

        let missing = path("missing");
        assert!(!storage.exists(&missing).await.unwrap());
        storage.delete(&missing).await.unwrap();
        let some = futures::stream::iter([first, missing]).boxed();
        storage.delete_stream(some).await.unwrap();
        assert_eq!(list().await, [path(names[1])]);
        storage.delete_prefix(&path("t")).await.unwrap();
        assert!(list().await.is_empty());
        assert!(storage.exists(&path(names[2])).await.unwrap());

        for path in [ROOT, "abfss://fs@account.dfs.core.windows.net", "/f"] {
            assert!(storage.exists(path).await.is_err(), "{}", path);
        }
    }

    #[tokio::test]
    async fn large_files_are_written_in_parts() {
        let storage = ClientStorage::new(Arc::new(InMemory::new()));
        let path = format!("{}f", ROOT);
        let mut writer = storage.writer(&path).await.unwrap();
        let part = Bytes::from(vec![7; 6 << 20]);
        for _ in 0..4 {
            writer.write(part.clone()).await.unwrap();
        }
        assert_eq!(writer.close().await.unwrap().size, 24 << 20);
        let content = storage.read(&path).await.unwrap();
        assert!(content.len() == 24 << 20 && content.iter().all(|b| *b == 7));
    }
}
