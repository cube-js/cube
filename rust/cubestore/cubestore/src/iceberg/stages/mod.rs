//! Keeps what stages of queries return in files. A stage writes ahead of the stages that read it,
//! which frees its memory, and the files serve later queries and those that lose a worker.
//! Entries are in the metastore, files on the node that wrote them and in the remote storage.

mod key;
mod materialize;
mod parts;
mod plan;
mod spool;
mod store;

pub use key::{hash, split_key};
pub use materialize::{MaterializeExec, Shared, SharedRuns, StageTask};
pub use parts::{DividedSplits, KeptParts, TaskParts};
pub use plan::materialize_stages;
pub use spool::{Spool, SpoolReader, SpoolSpace};
pub use store::{is_missing_file, KeptFile, StageStore};
