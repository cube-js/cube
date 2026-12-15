use super::super::common::CompiledMemberPath;
use super::super::MemberSymbol;
use std::rc::Rc;

pub(super) fn map_compiled_path(
    symbol: &Rc<MemberSymbol>,
    map: impl Fn(&CompiledMemberPath) -> CompiledMemberPath,
) -> Rc<MemberSymbol> {
    match symbol.as_ref() {
        MemberSymbol::Dimension(d) => {
            let mut new = (**d).clone();
            new.compiled_path = map(&new.compiled_path);
            Rc::new(MemberSymbol::Dimension(Rc::new(new)))
        }
        MemberSymbol::TimeDimension(d) => {
            let mut new = (**d).clone();
            new.compiled_path = map(&new.compiled_path);
            Rc::new(MemberSymbol::TimeDimension(Rc::new(new)))
        }
        MemberSymbol::Measure(m) => {
            let mut new = (**m).clone();
            new.compiled_path = map(&new.compiled_path);
            Rc::new(MemberSymbol::Measure(Rc::new(new)))
        }
        MemberSymbol::MemberExpression(e) => {
            let mut new = (**e).clone();
            new.compiled_path = map(&new.compiled_path);
            Rc::new(MemberSymbol::MemberExpression(Rc::new(new)))
        }
        MemberSymbol::Ref(r) => {
            let mut new = (**r).clone();
            new.compiled_path = map(&new.compiled_path);
            Rc::new(MemberSymbol::Ref(Rc::new(new)))
        }
    }
}
