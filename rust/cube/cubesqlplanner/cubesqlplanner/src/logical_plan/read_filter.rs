use super::pretty_print::*;
use crate::planner::filter::FilterItem;

/// The rows of the cubes a query reads that the access policies of its user
/// let it see. Kept apart from the query's filters: whatever rewrites those,
/// such as a time shift or `filter.exclude`, must not widen this.
#[derive(Clone, Default)]
pub enum ReadFilter {
    #[default]
    Unrestricted,
    /// Rows every item keeps.
    Rows(Vec<FilterItem>),
    Denied,
}

impl ReadFilter {
    pub fn items(&self) -> &[FilterItem] {
        match self {
            Self::Rows(items) => items,
            Self::Unrestricted | Self::Denied => &[],
        }
    }
}

impl PrettyPrint for ReadFilter {
    fn pretty_print(&self, result: &mut PrettyPrintResult, state: &PrettyPrintState) {
        match self {
            Self::Unrestricted => {}
            Self::Denied => result.println("read filter: denied", state),
            Self::Rows(items) => {
                result.println("read filter:", state);
                let details_state = state.new_level();
                for item in items {
                    pretty_print_filter_item(result, &details_state, item);
                }
            }
        }
    }
}
