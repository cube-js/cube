use crate::planner::SqlInterval;
use cubenativeutils::CubeError;

/// Parses a `time_shift` interval; a `next` shift moves forward, so its interval is negated.
/// Any other or missing type is a `prior` shift.
pub fn parse_time_shift_interval(
    raw: &str,
    shift_type: Option<&str>,
) -> Result<SqlInterval, CubeError> {
    let interval = raw.parse::<SqlInterval>()?;
    Ok(if shift_type == Some("next") {
        -interval
    } else {
        interval
    })
}
