#[derive(Clone, Debug)]
pub enum DateSingleKind {
    Before,
    BeforeOrOn,
    After,
    AfterOrOn,
}

/// `DateSingle` filter operation: compares the member's date to a
/// single boundary (`Before`, `BeforeOrOn`, `After`, `AfterOrOn`).
#[derive(Clone, Debug)]
pub struct DateSingleOp {
    pub(crate) kind: DateSingleKind,
    pub(crate) value: String,
    /// The member holds its dates as text.
    pub(crate) is_text: bool,
}

impl DateSingleOp {
    pub fn new(kind: DateSingleKind, value: String, is_text: bool) -> Self {
        Self {
            kind,
            value,
            is_text,
        }
    }
}
