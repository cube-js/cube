use super::super::{MeasureSymbol, MemberSymbol};
use std::rc::Rc;

/// The measure's form in the main query under a row-multiplying join, or `None`
/// when it moves to a multiplied subquery, which reads each row once and so
/// computes it as it is.
pub fn regular_in_multiplied(measure: &MeasureSymbol) -> Option<Rc<MemberSymbol>> {
    measure.kind.regular_in_multiplied().map(|kind| {
        let mut new = measure.clone();
        new.kind = kind;
        MemberSymbol::new_measure(Rc::new(new))
    })
}
