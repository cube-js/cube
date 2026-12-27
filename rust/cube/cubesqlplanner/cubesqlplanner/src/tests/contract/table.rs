use std::fmt::Debug;

/// The cells of one table row, checked one column at a time.
pub struct Cells {
    member: String,
    failures: Vec<String>,
}

impl Cells {
    pub fn eq<T: PartialEq + Debug>(&mut self, column: &str, actual: T, expected: T) {
        if actual != expected {
            self.failures.push(format!(
                "{} · {}: expected {:?}, got {:?}",
                self.member, column, expected, actual
            ));
        }
    }
}

/// Runs `check` over every `(member, expected)` row and fails once, listing
/// every cell that did not match, so a changed contract shows its whole extent.
pub fn check_table<E>(
    table: &str,
    rows: &[(&str, E)],
    mut check: impl FnMut(&str, &E, &mut Cells),
) {
    let mut failures = vec![];
    for (member, expected) in rows {
        let mut cells = Cells {
            member: member.to_string(),
            failures: vec![],
        };
        check(member, expected, &mut cells);
        failures.extend(cells.failures);
    }
    assert!(
        failures.is_empty(),
        "{table}: {} cell(s) differ\n  {}",
        failures.len(),
        failures.join("\n  ")
    );
}
