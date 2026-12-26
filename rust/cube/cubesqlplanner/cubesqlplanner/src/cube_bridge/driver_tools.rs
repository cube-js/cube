use super::sql_templates_render::{NativeSqlTemplatesRender, SqlTemplatesRender};
use cubenativeutils::wrappers::serializer::{
    NativeDeserialize, NativeDeserializer, NativeSerialize,
};
use cubenativeutils::wrappers::NativeContextHolder;
use cubenativeutils::wrappers::NativeObjectHandle;
use cubenativeutils::CubeError;
use std::any::Any;
use std::rc::Rc;

/// Dialect-specific SQL helpers implemented by the JS driver. Used
/// only at SQL-generation time, once the target dialect is known:
/// timezone conversion, granularity-grouped columns, HLL functions,
/// interval arithmetic, type casts.
#[nativebridge::native_bridge]
pub trait DriverTools {
    fn convert_tz(&self, field: String) -> Result<String, CubeError>;
    fn time_grouped_column(
        &self,
        granularity: String,
        dimension: String,
    ) -> Result<String, CubeError>;
    fn sql_templates(&self) -> Result<Rc<dyn SqlTemplatesRender>, CubeError>;
    fn timestamp_precision(&self) -> Result<u32, CubeError>;
    /// Whether a date filter that ends at the last millisecond of a period can
    /// exclude the next millisecond instead. False for a dialect that compares
    /// dates as text.
    fn exclusive_date_range_end(&self) -> Result<bool, CubeError>;
    fn time_stamp_cast(&self, field: String) -> Result<String, CubeError>; //TODO move to templates
    fn date_time_cast(&self, field: String) -> Result<String, CubeError>; //TODO move to templates
    fn in_db_time_zone(&self, date: String) -> Result<String, CubeError>;
    fn get_allocated_params(&self) -> Result<Vec<String>, CubeError>;
    /// The dialect's own answer to whether one param may back several
    /// placeholders. It is an opt-in, not a property of the rendered
    /// placeholder: a dialect whose placeholder omits the param index
    /// (positional `?`) cannot opt in, while one that carries the index is free
    /// to stay opted out and get a param per placeholder instead.
    #[nbridge(field)]
    fn should_reuse_params(&self) -> Result<bool, CubeError>;
    fn subtract_interval(&self, date: String, interval: String) -> Result<String, CubeError>;
    fn add_interval(&self, date: String, interval: String) -> Result<String, CubeError>;
    fn interval_string(&self, interval: String) -> Result<String, CubeError>;
    fn add_timestamp_interval(&self, date: String, interval: String) -> Result<String, CubeError>;
    fn interval_and_minimal_time_unit(&self, interval: String) -> Result<Vec<String>, CubeError>;
    fn hll_init(&self, sql: String) -> Result<String, CubeError>;
    /// Merges HLL states into a state, for a further merge to finalize.
    /// Bridged to `hllMergeOnly`: on most dialects `hllMerge` returns the
    /// cardinality.
    fn hll_merge_only(&self, sql: String) -> Result<String, CubeError>;
    fn hll_cardinality_merge(&self, sql: String) -> Result<String, CubeError>;
    fn count_distinct_approx(&self, sql: String) -> Result<String, CubeError>;
    fn support_generated_series_for_custom_td(&self) -> Result<bool, CubeError>;
    fn date_bin(
        &self,
        interval: String,
        source: String,
        origin: String,
    ) -> Result<String, CubeError>;
}
