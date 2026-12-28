//! Views of Iceberg catalogs: queries with a name, in the format that the engines share.

mod columns;
mod expand;
mod foreign;
mod statements;
mod stored;
mod types;

pub use expand::{check_not_view, is_not_a_table};
pub use stored::definition_of;

use crate::iceberg::catalog::OpenedCatalog;
use crate::iceberg::maintenance::check_directory;

use async_compression::tokio::bufread::GzipDecoder;
use async_trait::async_trait;
use futures::future::BoxFuture;
use iceberg::io::FileIO;
use iceberg::spec::{Schema, ViewMetadata, ViewMetadataBuilder, ViewRepresentations, ViewVersion};
use iceberg::{Error, ErrorKind, NamespaceIdent, Result, TableIdent, ViewCreation, ViewUpdate};
use std::collections::HashMap;
use tokio::io::AsyncReadExt;
use uuid::Uuid;

/// Name of Cube Store's SQL in the metadata of a view.
const DIALECT: &str = "cubestore";
const ENGINE_NAME: &str = "engine-name";
const ENGINE_VERSION: &str = "engine-version";
pub const COMMENT: &str = "comment";
/// Files of other engines are read in the process that serves all queries.
const MAX_METADATA_SIZE: u64 = 32 * 1024 * 1024;
const GZIP_MAGIC: &[u8] = &[0x1f, 0x8b];

/// Requests about views, which the library's catalogs don't have. Views share their names with
/// tables, so a name that is taken gives `TableAlreadyExists` for both.
#[async_trait]
pub trait ViewCatalog: Send + Sync {
    async fn list_views(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>>;

    /// Tables and views, with whether each is a view. `None` if the catalog lists them apart.
    fn list_with_tables<'a>(
        &'a self,
        _namespace: &'a NamespaceIdent,
    ) -> Option<BoxFuture<'a, Result<Vec<(TableIdent, bool)>>>> {
        None
    }

    /// `None` if there is no view with the name.
    async fn load_view(&self, view: &TableIdent) -> Result<Option<ViewMetadata>>;

    /// Doesn't need the metadata file where the catalog knows a view without it: the file can be
    /// gone after a drop that failed, and the view has to be found to drop it again.
    async fn view_exists(&self, view: &TableIdent) -> Result<bool> {
        Ok(self.load_view(view).await?.is_some())
    }

    async fn create_view(&self, view: &TableIdent, new: &NewView) -> Result<()>;

    /// Fails with `CatalogCommitConflicts` if another statement changes the view meanwhile, and
    /// with `TableNotFound` if there is none.
    async fn replace_view(&self, view: &TableIdent, new: &NewView) -> Result<()>;

    /// Fails with `TableNotFound` if there is no view.
    async fn drop_view(&self, view: &TableIdent) -> Result<()>;
}

/// Whether there is a view with the name. For messages only: false if the catalog doesn't answer.
pub async fn is_view(catalog: &OpenedCatalog, ident: &TableIdent) -> bool {
    match &catalog.views {
        Some(views) => views.view_exists(ident).await.unwrap_or(false),
        None => false,
    }
}

/// What a `CREATE VIEW` says about a view.
pub struct NewView {
    pub sql: String,
    pub schema: Schema,
    pub properties: HashMap<String, String>,
}

impl NewView {
    /// Metadata of a view that the catalog doesn't know yet.
    pub fn create(&self, view: &TableIdent, location: String) -> Result<ViewMetadata> {
        let creation = ViewCreation::builder()
            .name(view.name().to_string())
            .location(location)
            .representations(self.representations()?)
            .schema(self.schema.clone())
            .properties(self.properties.clone())
            .default_namespace(view.namespace().clone())
            .summary(summary())
            .build();
        Ok(ViewMetadataBuilder::from_view_creation(creation)?
            .build()?
            .metadata)
    }

    pub fn replace(
        &self,
        view: &TableIdent,
        current: ViewMetadata,
    ) -> Result<(ViewMetadata, Vec<ViewUpdate>)> {
        // The library refuses this too, unless a property allows it. The others could read the
        // view no more.
        let representations = current.current_version().representations().iter();
        let dialects = representations.map(|r| dialect_of(r).0).collect::<Vec<_>>();
        let mut dialects = dialects.into_iter();
        if let Some(dialect) = dialects.find(|d| !d.eq_ignore_ascii_case(DIALECT)) {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                format!(
                    "View {} has SQL in the dialect '{}', which Cube Store can't write. Replace the view with the engine that created it, or drop it first",
                    view, dialect
                ),
            ));
        }
        let version = ViewVersion::builder()
            .with_default_catalog(None)
            .with_default_namespace(view.namespace().clone())
            .with_representations(self.representations()?)
            .with_schema_id(self.schema.schema_id())
            .with_summary(summary())
            .with_timestamp_ms(chrono::Utc::now().timestamp_millis())
            .with_version_id(current.current_version_id())
            .build();
        // Other properties can be those of the catalog.
        let removed =
            current.properties().contains_key(COMMENT) && !self.properties.contains_key(COMMENT);
        let removed = removed.then(|| COMMENT.to_string());
        let built = current
            .into_builder()
            .set_current_version(version, self.schema.clone())?
            .remove_properties(removed.as_slice())
            .set_properties(self.properties.clone())?
            .build()?;
        Ok((built.metadata, built.changes))
    }

    fn representations(&self) -> Result<ViewRepresentations> {
        let sql = serde_json::json!([{"type": "sql", "sql": self.sql, "dialect": DIALECT}]);
        Ok(serde_json::from_value(sql)?)
    }
}

fn summary() -> HashMap<String, String> {
    HashMap::from([
        (ENGINE_NAME.to_string(), "Cube Store".to_string()),
        (
            ENGINE_VERSION.to_string(),
            env!("CARGO_PKG_VERSION").to_string(),
        ),
    ])
}

/// The dialect and the SQL.
pub fn dialect_of(representation: &iceberg::spec::ViewRepresentation) -> (&str, &str) {
    let iceberg::spec::ViewRepresentation::Sql(sql) = representation;
    (&sql.dialect, &sql.sql)
}

pub fn no_view(view: &TableIdent) -> Error {
    Error::new(
        ErrorKind::TableNotFound,
        format!("View {} does not exist", view),
    )
}

pub async fn read_metadata(file_io: &FileIO, location: &str) -> Result<ViewMetadata> {
    let input = file_io.new_input(location)?;
    check_size(input.metadata().await?.size, location)?;
    let content = input.read().await?;
    if !content.starts_with(GZIP_MAGIC) {
        return Ok(serde_json::from_slice(&content)?);
    }
    let mut unpacked = Vec::new();
    let decoder = GzipDecoder::new(content.as_ref());
    let mut decoder = decoder.take(MAX_METADATA_SIZE + 1);
    decoder.read_to_end(&mut unpacked).await?;
    check_size(unpacked.len() as u64, location)?;
    Ok(serde_json::from_slice(&unpacked)?)
}

fn check_size(size: u64, location: &str) -> Result<()> {
    if size <= MAX_METADATA_SIZE {
        return Ok(());
    }
    Err(Error::new(
        ErrorKind::DataInvalid,
        format!(
            "The metadata file {} of a view has more than {} bytes",
            location, MAX_METADATA_SIZE
        ),
    ))
}

/// Writes the metadata of a view to a new file and returns its location. `base` is the one that
/// the change is based on.
pub async fn write_metadata(
    file_io: &FileIO,
    metadata: &ViewMetadata,
    base: Option<&str>,
) -> Result<String> {
    let directory = format!("{}/metadata", metadata.location().trim_end_matches('/'));
    if let Some(base) = base {
        // Dropping the view deletes the directory, which must not be one of others.
        check_directory(base, &directory, "view")?;
    }
    let version = base.map_or(0, |base| version_of(base) + 1);
    let location = format!(
        "{}/{:0>5}-{}.metadata.json",
        directory,
        version,
        Uuid::new_v4()
    );
    let content = serde_json::to_vec(metadata)?;
    // Otherwise nothing could read the view, or replace it.
    check_size(content.len() as u64, &location)?;
    file_io.new_output(&location)?.write(content.into()).await?;
    Ok(location)
}

/// The number that the name of a metadata file starts with.
fn version_of(location: &str) -> u32 {
    let name = location.rsplit('/').next().unwrap_or_default();
    let version = name.split('-').next().unwrap_or_default();
    version.parse().unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_compression::tokio::write::GzipEncoder;
    use iceberg::spec::{NestedField, PrimitiveType, Type};
    use tokio::io::AsyncWriteExt;

    fn new_view(sql: &str, comment: Option<&str>) -> NewView {
        let id = NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long));
        let comment = comment.map(|c| (COMMENT.to_string(), c.to_string()));
        NewView {
            sql: sql.to_string(),
            schema: Schema::builder().with_fields([id.into()]).build().unwrap(),
            properties: comment.into_iter().collect(),
        }
    }

    fn sql_of(metadata: &ViewMetadata) -> Vec<(&str, &str)> {
        let representations = metadata.current_version().representations().iter();
        representations.map(dialect_of).collect()
    }

    async fn gzip(content: &[u8]) -> Vec<u8> {
        let mut encoder = GzipEncoder::new(Vec::new());
        encoder.write_all(content).await.unwrap();
        encoder.shutdown().await.unwrap();
        encoder.into_inner()
    }

    #[tokio::test]
    async fn metadata_files() {
        let directory = tempfile::tempdir().unwrap();
        let location = format!("file://{}/v", directory.path().display());
        let view = TableIdent::from_strs(["db", "v"]).unwrap();
        let first = new_view("SELECT 1", Some("One")).create(&view, location);
        let first = first.unwrap();
        let file_io = FileIO::new_with_fs();
        let base = write_metadata(&file_io, &first, None).await.unwrap();
        assert!(base.contains("/v/metadata/00000-"), "{}", base);
        assert_eq!(read_metadata(&file_io, &base).await.unwrap(), first);

        let second = new_view("SELECT 2", None).replace(&view, first.clone());
        let second = second.unwrap().0;
        assert_eq!(second.uuid(), first.uuid());
        assert_eq!(sql_of(&second), [(DIALECT, "SELECT 2")]);
        assert!(second.properties().is_empty());
        let next = write_metadata(&file_io, &second, Some(&base)).await;
        assert!(next.unwrap().contains("/v/metadata/00001-"));

        // Somebody else can have changed the file.
        let elsewhere = format!("file://{}/other", directory.path().display());
        let moved = second.into_builder().set_location(elsewhere).build();
        let error = write_metadata(&file_io, &moved.unwrap().metadata, Some(&base)).await;
        let error = error.unwrap_err().to_string();
        assert!(error.contains("is not in"), "{}", error);
        assert!(!directory.path().join("other").exists());

        let large = "x".repeat(MAX_METADATA_SIZE as usize);
        let large = new_view(&large, None).replace(&view, first.clone());
        let error = write_metadata(&file_io, &large.unwrap().0, Some(&base)).await;
        let error = error.unwrap_err().to_string();
        assert!(error.contains("has more than"), "{}", error);

        // Other engines can compress it.
        let path = directory.path().join("v/metadata/packed.gz.metadata.json");
        let packed = format!("file://{}", path.display());
        let content = serde_json::to_vec(&first).unwrap();
        std::fs::write(&path, gzip(&content).await).unwrap();
        let read = read_metadata(&file_io, &packed).await;
        assert_eq!(read.unwrap(), first);

        let large = vec![b' '; MAX_METADATA_SIZE as usize + 1];
        for content in [gzip(&large).await, large] {
            std::fs::write(&path, content).unwrap();
            let error = read_metadata(&file_io, &packed).await.unwrap_err();
            assert!(error.to_string().contains("has more than"), "{}", error);
        }
    }

    #[test]
    fn sql_of_other_engines_is_kept() {
        let view = TableIdent::from_strs(["db", "v"]).unwrap();
        let metadata = new_view("SELECT 1", None).create(&view, "file:///v".to_string());
        let mut metadata = serde_json::to_value(metadata.unwrap()).unwrap();
        metadata["versions"][0]["representations"][0]["dialect"] = "trino".into();
        let metadata = serde_json::from_value(metadata).unwrap();
        let error = new_view("SELECT 2", None).replace(&view, metadata);
        let error = error.unwrap_err().to_string();
        assert!(error.contains("'trino'"), "{}", error);
    }
}
