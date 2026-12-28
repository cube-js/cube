//! Filters that hash joins make of their build side for the scans on their probe side. Those skip
//! files, row groups and rows whose keys match nothing. A filter only saves work: a scan that gets
//! it late or never reads more, and the join drops the same rows.

mod bloom;
mod build;
mod keys;
mod rows;
mod running;
mod useful;

pub use bloom::bloom_function;
pub use build::{filter_types, finish_without_run, BuildKeys, MAX_VALUES};
pub use keys::{datum, is_ordered};
pub use running::{load_bounds, FileBounds, JoinFilterWait, RunningFilters, ScanFilters};
pub use useful::{filters_set_by, without_unsent_filters, UsefulFilters};
