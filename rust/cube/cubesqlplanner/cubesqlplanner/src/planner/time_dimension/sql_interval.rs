use cubenativeutils::CubeError;
use itertools::Itertools;
use std::ops::{Add, AddAssign, Neg, Sub};
use std::str::FromStr;

#[derive(Default, Debug, PartialEq, Clone, Hash, Eq)]
pub struct SqlInterval {
    pub year: i32,
    pub quarter: i32,
    pub month: i32,
    pub week: i32,
    pub day: i32,
    pub hour: i32,
    pub minute: i32,
    pub second: i32,
}

impl SqlInterval {
    pub const SECONDS_IN_DAY: i64 = 24 * 60 * 60;

    /// An interval that advances nothing. A bucket walk over one never
    /// terminates, and an alignment to one never converges.
    pub fn is_zero(&self) -> bool {
        self.year == 0
            && self.quarter == 0
            && self.month == 0
            && self.week == 0
            && self.day == 0
            && self.hour == 0
            && self.minute == 0
            && self.second == 0
    }

    pub fn has_time_part(&self) -> bool {
        self.hour != 0 || self.minute != 0 || self.second != 0
    }

    /// The interval as calendar months and seconds of wall-clock time, the two
    /// parts that don't convert into each other.
    pub fn months_and_seconds(&self) -> (i64, i64) {
        let months =
            i64::from(self.year) * 12 + i64::from(self.quarter) * 3 + i64::from(self.month);
        let days = i64::from(self.week) * 7 + i64::from(self.day);
        let time =
            i64::from(self.hour) * 3600 + i64::from(self.minute) * 60 + i64::from(self.second);
        (months, days * Self::SECONDS_IN_DAY + time)
    }

    pub fn new(
        year: i32,
        quarter: i32,
        month: i32,
        week: i32,
        day: i32,
        hour: i32,
        minute: i32,
        second: i32,
    ) -> Self {
        Self {
            year,
            quarter,
            month,
            week,
            day,
            hour,
            minute,
            second,
        }
    }

    pub fn min_granularity(&self) -> Result<String, CubeError> {
        let res = if self.second != 0 {
            "second"
        } else if self.minute != 0 {
            "minute"
        } else if self.hour != 0 {
            "hour"
        } else if self.day != 0 {
            "day"
        } else if self.week != 0 {
            "week"
        } else if self.month != 0 {
            "month"
        } else if self.quarter != 0 {
            "quarter"
        } else if self.year != 0 {
            "year"
        } else {
            return Err(CubeError::internal(
                "Attempt to get granularity from empty SqlInterval".to_string(),
            ));
        };
        Ok(res.to_string())
    }

    pub fn is_week_only(&self) -> bool {
        self.week != 0
            && self.year == 0
            && self.quarter == 0
            && self.month == 0
            && self.day == 0
            && self.hour == 0
            && self.minute == 0
            && self.second == 0
    }

    pub fn is_trivial(&self) -> bool {
        let fields = [
            self.year,
            self.quarter,
            self.month,
            self.week,
            self.day,
            self.hour,
            self.minute,
            self.second,
        ];

        let count_ones = fields.iter().filter(|&&v| v == 1).count();
        let count_nonzeros = fields.iter().filter(|&&v| v != 0).count();

        count_ones == 1 && count_nonzeros == 1
    }

    pub fn to_sql(&self) -> String {
        let mut res = vec![];
        if self.year != 0 {
            res.push(format!("{} year", self.year));
        }
        if self.quarter != 0 {
            res.push(format!("{} quarter", self.quarter));
        }
        if self.month != 0 {
            res.push(format!("{} month", self.month));
        }
        if self.week != 0 {
            res.push(format!("{} week", self.week));
        }
        if self.day != 0 {
            res.push(format!("{} day", self.day));
        }
        if self.hour != 0 {
            res.push(format!("{} hour", self.hour));
        }
        if self.minute != 0 {
            res.push(format!("{} minute", self.minute));
        }
        if self.second != 0 {
            res.push(format!("{} second", self.second));
        }
        res.join(" ")
    }

    pub fn inverse(&self) -> Self {
        Self::new(
            -self.year,
            -self.quarter,
            -self.month,
            -self.week,
            -self.day,
            -self.hour,
            -self.minute,
            -self.second,
        )
    }
}

impl Add for SqlInterval {
    type Output = SqlInterval;
    fn add(self, other: SqlInterval) -> SqlInterval {
        SqlInterval::new(
            self.year + other.year,
            self.quarter + other.quarter,
            self.month + other.month,
            self.week + other.week,
            self.day + other.day,
            self.hour + other.hour,
            self.minute + other.minute,
            self.second + other.second,
        )
    }
}

impl AddAssign<&SqlInterval> for SqlInterval {
    fn add_assign(&mut self, other: &SqlInterval) {
        self.year += other.year;
        self.quarter += other.quarter;
        self.month += other.month;
        self.week += other.week;
        self.day += other.day;
        self.hour += other.hour;
        self.minute += other.minute;
        self.second += other.second;
    }
}

impl AddAssign<SqlInterval> for SqlInterval {
    fn add_assign(&mut self, other: SqlInterval) {
        *self += &other;
    }
}

impl Sub for SqlInterval {
    type Output = SqlInterval;
    fn sub(self, other: SqlInterval) -> SqlInterval {
        SqlInterval::new(
            self.year - other.year,
            self.quarter - other.quarter,
            self.month - other.month,
            self.week - other.week,
            self.day - other.day,
            self.hour - other.hour,
            self.minute - other.minute,
            self.second - other.second,
        )
    }
}

impl Neg for SqlInterval {
    type Output = SqlInterval;
    fn neg(self) -> SqlInterval {
        SqlInterval::new(
            -self.year,
            -self.quarter,
            -self.month,
            -self.week,
            -self.day,
            -self.hour,
            -self.minute,
            -self.second,
        )
    }
}

impl FromStr for SqlInterval {
    type Err = CubeError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut result = SqlInterval::default();
        for (value, unit) in s.split_whitespace().tuples() {
            let value = value
                .parse::<i32>()
                .map_err(|_| CubeError::user(format!("Invalid interval value: {}", value)))?;
            match unit {
                "second" | "seconds" => result.second = value,
                "minute" | "minutes" => result.minute = value,
                "hour" | "hours" => result.hour = value,
                "day" | "days" => result.day = value,
                "week" | "weeks" => result.week = value,
                "month" | "months" => result.month = value,
                "quarter" | "quarters" => result.quarter = value,
                "year" | "years" => result.year = value,
                other => return Err(CubeError::user(format!("Invalid interval unit: {}", other))),
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_from_str() {
        assert_eq!(
            SqlInterval::from_str("1 second").unwrap(),
            SqlInterval::new(0, 0, 0, 0, 0, 0, 0, 1)
        );

        assert_eq!(
            SqlInterval::from_str("1 year 3 months 4 weeks 2 day 4 hours 2 minutes 1 second")
                .unwrap(),
            SqlInterval::new(1, 0, 3, 4, 2, 4, 2, 1)
        );
    }
    #[test]
    fn test_arithmetic() {
        assert_eq!(
            SqlInterval::new(1, 0, 3, 4, 2, 4, 2, 1) + SqlInterval::new(1, 0, 3, 4, 2, 4, 2, 1),
            SqlInterval::new(2, 0, 6, 8, 4, 8, 4, 2)
        );
        assert_eq!(
            SqlInterval::new(1, 0, 3, 4, 2, 4, 2, 1) - SqlInterval::new(1, 0, 4, 4, 2, 2, 2, 1),
            SqlInterval::new(0, 0, -1, 0, 0, 2, 0, 0)
        );
        assert_eq!(
            -SqlInterval::new(1, 0, 3, -4, 2, 4, 2, 1),
            SqlInterval::new(-1, 0, -3, 4, -2, -4, -2, -1)
        );
    }
}
