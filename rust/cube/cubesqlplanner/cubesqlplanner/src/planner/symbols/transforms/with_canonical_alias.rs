use super::super::MemberSymbol;
use std::rc::Rc;

/// Returns a copy of the symbol whose pre-aggregation column is `canonical_alias`.
pub fn with_canonical_alias(
    symbol: &Rc<MemberSymbol>,
    canonical_alias: String,
) -> Rc<MemberSymbol> {
    match symbol.as_ref() {
        MemberSymbol::Dimension(d) => {
            let mut new = (**d).clone();
            new.compiled_path = new.compiled_path.with_canonical_alias(canonical_alias);
            Rc::new(MemberSymbol::Dimension(Rc::new(new)))
        }
        MemberSymbol::TimeDimension(d) => {
            let mut new = (**d).clone();
            new.compiled_path = new.compiled_path.with_canonical_alias(canonical_alias);
            Rc::new(MemberSymbol::TimeDimension(Rc::new(new)))
        }
        MemberSymbol::Measure(m) => {
            let mut new = (**m).clone();
            new.compiled_path = new.compiled_path.with_canonical_alias(canonical_alias);
            Rc::new(MemberSymbol::Measure(Rc::new(new)))
        }
        MemberSymbol::MemberExpression(e) => {
            let mut new = (**e).clone();
            new.compiled_path = new.compiled_path.with_canonical_alias(canonical_alias);
            Rc::new(MemberSymbol::MemberExpression(Rc::new(new)))
        }
        MemberSymbol::Ref(r) => {
            let mut new = (**r).clone();
            new.compiled_path = new.compiled_path.with_canonical_alias(canonical_alias);
            Rc::new(MemberSymbol::Ref(Rc::new(new)))
        }
    }
}
