use chrono::{
    DateTime, Datelike, Duration, LocalResult, NaiveDate, NaiveDateTime, TimeZone, Timelike,
};
use chrono_tz::Tz;
use cubenativeutils::CubeError;
use lazy_static::lazy_static;
use regex::Regex;

pub struct QueryDateTimeHelper {}

lazy_static! {
    static ref DATE_TIME_LOCAL_MS_RE: Regex =
        Regex::new(r"^\d\d\d\d-\d\d-\d\dT\d\d:\d\d:\d\d\.\d\d\d$").unwrap();
    static ref DATE_TIME_LOCAL_U_RE: Regex =
        Regex::new(r"^\d\d\d\d-\d\d-\d\dT\d\d:\d\d:\d\d\.\d\d\d\d\d\d$").unwrap();
    static ref DATE_RE: Regex = Regex::new(r"^\d\d\d\d-\d\d-\d\d$").unwrap();
}

impl QueryDateTimeHelper {
    /// A partitioned pre-aggregation's date range bound, substituted by the
    /// orchestrator in the bound params only, never in the SQL text.
    pub fn is_partition_range(value: &str) -> bool {
        value == "__FROM_PARTITION_RANGE" || value == "__TO_PARTITION_RANGE"
    }

    pub fn parse_native_date_time(date: &str) -> Result<NaiveDateTime, CubeError> {
        let formats = &[
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%dT%H:%M:%S",
            "%Y-%m-%d %H:%M:%S%.f",
            "%Y-%m-%dT%H:%M:%S%.f",
        ];

        for format in formats {
            if let Ok(dt) = NaiveDateTime::parse_from_str(date, format) {
                return Ok(dt);
            }
        }

        if let Ok(d) = NaiveDate::parse_from_str(date, "%Y-%m-%d") {
            return Ok(d.and_hms_opt(0, 0, 0).unwrap());
        }

        // Fallback as RFC3339/ISO8601 with 'Z' timezone
        if let Ok(dt) = DateTime::parse_from_rfc3339(date) {
            return Ok(dt.naive_utc());
        }

        Err(CubeError::user(format!("Can't parse date: '{}'", date)))
    }

    /// A date or date-time carrying no UTC offset, read in the query timezone.
    pub fn is_local_date_time(date: &str) -> bool {
        DATE_RE.is_match(date)
            || ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"]
                .iter()
                .any(|format| NaiveDateTime::parse_from_str(date, format).is_ok())
    }

    pub fn resolve_local_result(
        tz: &Tz,
        origin_date: &NaiveDateTime,
        local_result: LocalResult<DateTime<Tz>>,
    ) -> Result<DateTime<Tz>, CubeError> {
        match local_result {
            LocalResult::Single(dt) => Ok(dt),
            LocalResult::Ambiguous(dt, _) => Ok(dt),
            LocalResult::None => Self::resolve_nonexistent(tz, origin_date),
        }
    }

    /// Resolves a nonexistent local time (DST gap) using binary search,
    /// mimicking `moment.tz` behavior — finds the nearest valid local time **after or equal to** the input.
    ///
    /// Assumes that any DST gap is less than 2 hours (true for almost all real-world time zones).
    fn resolve_nonexistent(tz: &Tz, date: &NaiveDateTime) -> Result<DateTime<Tz>, CubeError> {
        // Max time delta to look ahead — generous enough for most DST gaps
        let max_offset = Duration::hours(2);

        let mut low = date.clone();
        let mut high = low + max_offset;

        // Ensure `high` is a valid local time (expand if needed)
        while let LocalResult::None = tz.from_local_datetime(&high) {
            high += max_offset;
        }

        // Binary search for the first valid local time >= `naive`
        while high - low > Duration::seconds(1) {
            let mid = low + (high - low) / 2;
            match tz.from_local_datetime(&mid) {
                LocalResult::None => {
                    // Still in the invalid range — move lower bound up
                    low = mid;
                }
                _ => {
                    // Found a valid or ambiguous time — narrow upper bound
                    high = mid;
                }
            }
        }

        // Return the first valid interpretation
        match tz.from_local_datetime(&high) {
            LocalResult::Single(dt) => Ok(dt),
            LocalResult::Ambiguous(dt, _) => Ok(dt),
            LocalResult::None => Err(CubeError::user(format!(
                "Could not resolve nonexistent time {date} in timezone {}",
                tz
            ))),
        }
    }

    /// The overlap of two date ranges; bounds are compared normalized but kept
    /// as given.
    pub fn intersect_date_ranges(
        a: &(String, String),
        b: &(String, String),
        precision: u32,
    ) -> Result<(String, String), CubeError> {
        let from = if Self::format_from_date(&a.0, precision)?
            >= Self::format_from_date(&b.0, precision)?
        {
            a.0.clone()
        } else {
            b.0.clone()
        };
        let to = if Self::format_to_date(&a.1, precision)? <= Self::format_to_date(&b.1, precision)?
        {
            a.1.clone()
        } else {
            b.1.clone()
        };
        Ok((from, to))
    }

    pub fn format_from_date(date: &str, precision: u32) -> Result<String, CubeError> {
        if precision == 3 {
            if DATE_TIME_LOCAL_MS_RE.is_match(date) {
                return Ok(date.to_string());
            }
        } else if precision == 6 {
            if date.len() == 23 && DATE_TIME_LOCAL_MS_RE.is_match(date) {
                return Ok(format!("{}000", date));
            } else if date.len() == 26 && DATE_TIME_LOCAL_U_RE.is_match(date) {
                return Ok(date.to_string());
            }
        } else {
            return Err(CubeError::user(format!(
                "Unsupported timestamp precision: {}",
                precision
            )));
        }

        if DATE_RE.is_match(date) {
            return Ok(format!(
                "{}T00:00:00.{}",
                date,
                "0".repeat(precision as usize)
            ));
        }
        Ok(date.to_string())
    }

    /// The first millisecond after `date` in the same format, or `None` unless
    /// `date` is the last millisecond of a second, optionally marked as UTC.
    pub fn next_after_last_ms(date: &str) -> Option<String> {
        let (local, zone) = match date.strip_suffix('Z') {
            Some(local) => (local, "Z"),
            None => (date, ""),
        };
        if !DATE_TIME_LOCAL_MS_RE.is_match(local) || !local.ends_with(".999") {
            return None;
        }
        let end = Self::parse_native_date_time(local).ok()? + Duration::milliseconds(1);
        // An open range can end in 9999, the last year that databases accept.
        if end.year() > 9999 {
            return None;
        }
        Some(format!("{}{}", end.format("%Y-%m-%dT%H:%M:%S%.3f"), zone))
    }

    /// An inclusive end bound at millisecond precision: one written to the
    /// second, like `23:59:59`, covers that whole second.
    pub fn inclusive_to_date(date: &str) -> Result<String, CubeError> {
        let to = Self::format_to_date(date, 3)?;
        let mut end = Self::parse_native_date_time(&to)?;
        if end.nanosecond() == 0 {
            end = end.with_nanosecond(999_000_000).unwrap_or(end);
        }
        Ok(end.format("%Y-%m-%dT%H:%M:%S%.3f").to_string())
    }

    pub fn format_to_date(date: &str, precision: u32) -> Result<String, CubeError> {
        if precision == 3 {
            if DATE_TIME_LOCAL_MS_RE.is_match(date) {
                return Ok(date.to_string());
            }
        } else if precision == 6 {
            if date.len() == 23 && DATE_TIME_LOCAL_MS_RE.is_match(date) {
                if date.ends_with(".999") {
                    return Ok(format!("{}999", date));
                }
                return Ok(format!("{}000", date));
            } else if date.len() == 26 && DATE_TIME_LOCAL_U_RE.is_match(date) {
                return Ok(date.to_string());
            }
        } else {
            return Err(CubeError::user(format!(
                "Unsupported timestamp precision: {}",
                precision
            )));
        }

        if DATE_RE.is_match(date) {
            return Ok(format!(
                "{}T23:59:59.{}",
                date,
                "9".repeat(precision as usize)
            ));
        }

        Ok(date.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    #[test]
    fn test_parse_native_date_time() {
        assert_eq!(
            QueryDateTimeHelper::parse_native_date_time("2021-01-01").unwrap(),
            NaiveDate::from_ymd_opt(2021, 1, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
        );
        assert_eq!(
            QueryDateTimeHelper::parse_native_date_time("2021-01-01T12:10:15").unwrap(),
            NaiveDate::from_ymd_opt(2021, 1, 1)
                .unwrap()
                .and_hms_opt(12, 10, 15)
                .unwrap()
        );
        assert_eq!(
            QueryDateTimeHelper::parse_native_date_time("2021-01-01 12:10:15").unwrap(),
            NaiveDate::from_ymd_opt(2021, 1, 1)
                .unwrap()
                .and_hms_opt(12, 10, 15)
                .unwrap()
        );
        assert_eq!(
            QueryDateTimeHelper::parse_native_date_time("2021-01-01 12:10:15.345").unwrap(),
            NaiveDate::from_ymd_opt(2021, 1, 1)
                .unwrap()
                .and_hms_milli_opt(12, 10, 15, 345)
                .unwrap()
        );
        assert_eq!(
            QueryDateTimeHelper::parse_native_date_time("2021-01-01T12:10:15.345").unwrap(),
            NaiveDate::from_ymd_opt(2021, 1, 1)
                .unwrap()
                .and_hms_milli_opt(12, 10, 15, 345)
                .unwrap()
        );
        // Test parsing with 'Z' timezone (UTC)
        assert_eq!(
            QueryDateTimeHelper::parse_native_date_time("2024-01-01T10:15:00Z").unwrap(),
            NaiveDate::from_ymd_opt(2024, 1, 1)
                .unwrap()
                .and_hms_opt(10, 15, 0)
                .unwrap()
        );
        assert_eq!(
            QueryDateTimeHelper::parse_native_date_time("2024-01-01T10:15:00.123Z").unwrap(),
            NaiveDate::from_ymd_opt(2024, 1, 1)
                .unwrap()
                .and_hms_milli_opt(10, 15, 0, 123)
                .unwrap()
        );
    }
}
