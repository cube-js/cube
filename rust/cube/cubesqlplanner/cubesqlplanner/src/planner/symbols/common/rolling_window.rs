/// A measure's rolling window as declared in the model: `trailing` / `leading`
/// intervals and `offset`, or a `to_date` window over `granularity`.
#[derive(Debug, PartialEq, Eq, Clone, Default)]
pub struct RollingWindow {
    pub trailing: Option<String>,
    pub leading: Option<String>,
    pub offset: Option<String>,
    pub rolling_type: Option<String>,
    pub granularity: Option<String>,
}
