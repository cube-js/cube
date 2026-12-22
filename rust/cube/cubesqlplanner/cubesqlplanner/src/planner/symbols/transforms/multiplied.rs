use super::super::{MeasureSymbol, MemberSymbol};
use std::rc::Rc;

/// `Some(render form)` when the measure, under a row-multiplying
/// join, can still be computed directly in the main query (it stays
/// additive there): a key-based count rolls up as a distinct
/// `MultipliedCount`, distinct aggregations are already immune.
/// `None` when it must be isolated in a multiplied subquery instead, which
/// reads each row once and so computes the measure as it is.
pub fn regular_in_multiplied(measure: &MeasureSymbol) -> Option<Rc<MemberSymbol>> {
    measure.kind.regular_in_multiplied().map(|kind| {
        let mut new = measure.clone();
        new.kind = kind;
        MemberSymbol::new_measure(Rc::new(new))
    })
}
