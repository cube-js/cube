use super::pretty_print::*;
use super::RootQuery;
use crate::planner::filter::FilterItem;
use crate::planner::MemberSymbol;
use std::rc::Rc;

/// The rows of the cubes a query reads that the access policies of its user
/// let it see. Kept apart from the query's filters: whatever rewrites those,
/// such as a time shift or `filter.exclude`, must not widen this.
#[derive(Clone, Default)]
pub enum ReadFilter {
    #[default]
    Unrestricted,
    /// Rows every item and every semi-join keeps.
    Rows {
        items: Vec<FilterItem>,
        semi_joins: Vec<Rc<SemiJoin>>,
    },
    Denied,
}

impl ReadFilter {
    pub fn new(items: Vec<FilterItem>, semi_joins: Vec<Rc<SemiJoin>>) -> Self {
        if items.is_empty() && semi_joins.is_empty() {
            Self::Unrestricted
        } else {
            Self::Rows { items, semi_joins }
        }
    }

    pub fn items(&self) -> &[FilterItem] {
        match self {
            Self::Rows { items, .. } => items,
            Self::Unrestricted | Self::Denied => &[],
        }
    }

    pub fn semi_joins(&self) -> &[Rc<SemiJoin>] {
        match self {
            Self::Rows { semi_joins, .. } => semi_joins,
            Self::Unrestricted | Self::Denied => &[],
        }
    }
}

/// Keeps the rows whose `keys` are among those `plan` selects: the rows of a
/// cube that `filter` keeps when it reads other cubes, without joining them
/// into the query.
pub struct SemiJoin {
    pub keys: Vec<Rc<MemberSymbol>>,
    pub filter: FilterItem,
    pub plan: Rc<RootQuery>,
}

impl PrettyPrint for ReadFilter {
    fn pretty_print(&self, result: &mut PrettyPrintResult, state: &PrettyPrintState) {
        match self {
            Self::Unrestricted => {}
            Self::Denied => result.println("read filter: denied", state),
            Self::Rows { items, semi_joins } => {
                result.println("read filter:", state);
                let details_state = state.new_level();
                for item in items {
                    pretty_print_filter_item(result, &details_state, item);
                }
                for semi_join in semi_joins {
                    result.println(
                        &format!("semi-join by {}:", print_symbols(&semi_join.keys)),
                        &details_state,
                    );
                    pretty_print_filter_item(result, &details_state.new_level(), &semi_join.filter);
                }
            }
        }
    }
}
