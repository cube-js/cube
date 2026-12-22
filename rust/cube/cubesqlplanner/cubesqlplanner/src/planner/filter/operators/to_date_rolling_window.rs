use crate::planner::Granularity;
use crate::planner::SeriesSpan;

/// `ToDateRollingWindow` filter operation: bounds a "since the start
/// of <granularity>" window — e.g. month-to-date, year-to-date.
///
/// `time_series` names the series the window walks over.
/// `window_range` holds the span the window reads — the start of the period the
/// series opens in, to the series' own end — when that is known at plan time. A
/// literal span is one an engine can eliminate partitions by; without it both
/// bounds are read back off the series with a scalar sub-select, which is opaque
/// to pruning.
#[derive(Clone)]
pub struct ToDateRollingWindowOp {
    pub(crate) granularity: Granularity,
    pub(crate) time_series: String,
    pub(crate) window_range: Option<SeriesSpan>,
}

impl std::fmt::Debug for ToDateRollingWindowOp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToDateRollingWindowOp")
            .field("granularity", &"<Granularity>")
            .field("time_series", &self.time_series)
            .field("window_range", &self.window_range)
            .finish()
    }
}

impl ToDateRollingWindowOp {
    pub fn new(
        granularity: Granularity,
        time_series: String,
        window_range: Option<SeriesSpan>,
    ) -> Self {
        Self {
            granularity,
            time_series,
            window_range,
        }
    }
}

/// `CalendarToDate` filter operation: a "since the start of <period>" window
/// over a single date range, where the period's boundaries are rows of a
/// calendar. The range has no granularity, so there are no points to walk: the
/// window runs from the start of the period the range opens in to its end.
///
/// `period_series` supplies that start. It gives the calendar's last period a
/// nominal length; a range past that finds its period in `day_series`.
#[derive(Clone, Debug)]
pub struct CalendarToDateOp {
    pub(crate) to: String,
    pub(crate) period: String,
    pub(crate) period_series: String,
    pub(crate) day_series: String,
}

impl CalendarToDateOp {
    pub fn new(to: String, period: String, period_series: String, day_series: String) -> Self {
        Self {
            to,
            period,
            period_series,
            day_series,
        }
    }
}
