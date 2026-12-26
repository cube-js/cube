use crate::planner::time_dimension::{shift_bound_wall_clock, QueryDateTimeHelper};
use crate::planner::{QueryTimeSeries, SeriesSpan};
use chrono_tz::Tz;
use cubenativeutils::CubeError;

/// `RegularRollingWindow` filter operation: trailing and leading
/// interval bounds of a rolling window relative to each time-series
/// point.
///
/// `time_series` names the series the window walks over.
/// `scan_range` holds the span the base scan reads — the series' own bounds
/// with the frame already folded in — when that is known at plan time. A
/// literal span is one an engine can eliminate partitions by; without it the
/// bounds are read back off the series with a scalar sub-select and the frame
/// applied to them in SQL, which is opaque to pruning. An `unbounded` side
/// keeps the unshifted bound and is dropped when the filter renders.
#[derive(Clone, Debug)]
pub struct RegularRollingWindowOp {
    pub(crate) trailing: Option<String>,
    pub(crate) leading: Option<String>,
    pub(crate) time_series: String,
    pub(crate) scan_range: Option<SeriesSpan>,
}

impl RegularRollingWindowOp {
    pub fn new(
        trailing: Option<String>,
        leading: Option<String>,
        time_series: String,
        scan_range: Option<SeriesSpan>,
    ) -> Self {
        Self {
            trailing,
            leading,
            time_series,
            scan_range,
        }
    }
}

/// `RollingWindowOffset` filter operation: a rolling window over a single date
/// range `[from, to]` (no time series / granularity). The window is anchored by
/// `offset` ('start' → `from`, 'end' → `to`); the trailing side is the lower
/// bound, the leading side the upper bound. An `unbounded` side drops its bound,
/// a finite interval shifts it (trailing subtracts, leading adds).
#[derive(Clone, Debug)]
pub struct RollingWindowOffsetOp {
    pub(crate) from: Option<String>,
    pub(crate) to: Option<String>,
    pub(crate) trailing: Option<String>,
    pub(crate) leading: Option<String>,
    pub(crate) offset: String,
}

impl RollingWindowOffsetOp {
    pub fn new(
        from: Option<String>,
        to: Option<String>,
        trailing: Option<String>,
        leading: Option<String>,
        offset: String,
    ) -> Self {
        Self {
            from,
            to,
            trailing,
            leading,
            offset,
        }
    }
}

impl RollingWindowOffsetOp {
    /// Whether the window is anchored at the start of the date range. Its lower
    /// bound is then inclusive and its upper one exclusive; anchored at the
    /// end, it is the other way round.
    pub fn is_anchored_at_start(&self) -> bool {
        self.offset == "start"
    }

    /// The `[from, to]` band the window reads: the anchor moved by the frame.
    /// `None` where either side has no bound to state — an `unbounded` side,
    /// or an anchor the date range does not carry.
    pub fn band(&self, tz: Tz) -> Result<Option<(String, String)>, CubeError> {
        let (lower, upper) = self.bounds(tz)?;
        Ok(lower.zip(upper))
    }

    /// The anchor moved by each side of the frame, `None` for a side with no
    /// bound to state.
    pub fn bounds(&self, tz: Tz) -> Result<(Option<String>, Option<String>), CubeError> {
        let precision = QueryTimeSeries::MILLISECOND_PRECISION;
        let anchor = if self.is_anchored_at_start() {
            self.from
                .as_deref()
                .map(|v| QueryDateTimeHelper::format_from_date(v, precision))
        } else {
            self.to
                .as_deref()
                .map(|v| QueryDateTimeHelper::format_to_date(v, precision))
        };
        let Some(anchor) = anchor.transpose()? else {
            return Ok((None, None));
        };
        Ok((
            shift_bound_wall_clock(tz, &anchor, &self.trailing, true)?,
            shift_bound_wall_clock(tz, &anchor, &self.leading, false)?,
        ))
    }
}
