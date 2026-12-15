use super::super::MemberSymbol;
use super::map_compiled_path::map_compiled_path;
use std::rc::Rc;

/// Returns a copy of the symbol with the path reduced to just the
/// owning cube, stripping any join chain prefix (e.g. from views or
/// cross-cube references).
pub fn strip_join_prefix(symbol: &Rc<MemberSymbol>) -> Rc<MemberSymbol> {
    map_compiled_path(symbol, |path| path.strip_join_prefix())
}
