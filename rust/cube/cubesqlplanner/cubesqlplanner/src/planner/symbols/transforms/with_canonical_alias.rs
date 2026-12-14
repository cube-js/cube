use super::super::MemberSymbol;
use super::map_compiled_path::map_compiled_path;
use std::rc::Rc;

/// Returns a copy of the symbol whose pre-aggregation column is `canonical_alias`.
pub fn with_canonical_alias(
    symbol: &Rc<MemberSymbol>,
    canonical_alias: String,
) -> Rc<MemberSymbol> {
    map_compiled_path(symbol, |path| {
        path.with_canonical_alias(canonical_alias.clone())
    })
}
