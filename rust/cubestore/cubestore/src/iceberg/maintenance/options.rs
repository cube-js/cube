use crate::CubeError;
use sqlparser::ast::{Ident, Value};
use std::collections::HashMap;
use std::time::Duration;

const RETENTION: &str = "retention_threshold";
const RETAIN_LAST: &str = "retain_last";
const DRY_RUN: &str = "dry_run";

/// How long files are kept if the statement doesn't say it.
const DEFAULT_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

#[derive(Debug, Clone, PartialEq)]
pub enum Procedure {
    ExpireSnapshots(ExpireOptions),
    RemoveOrphanFiles(OrphanOptions),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExpireOptions {
    /// Snapshots that were replaced longer ago than this are expired.
    pub retention: Duration,
    /// Snapshots to keep whatever their age. By default, the table decides.
    pub retain_last: Option<usize>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrphanOptions {
    /// Files that are not older than this stay.
    pub retention: Duration,
    /// Counts the files, but doesn't delete them.
    pub dry_run: bool,
}

impl Procedure {
    /// Reads `name(argument => value, ...)`. Less than `min_retention` is refused, because queries
    /// and writes that still run may need the files.
    pub fn parse(
        name: &Ident,
        arguments: &[(Ident, Value)],
        min_retention: Duration,
    ) -> Result<Self, CubeError> {
        let mut arguments = Arguments::new(arguments)?;
        let procedure = match name.value.to_ascii_lowercase().as_str() {
            "expire_snapshots" => Self::ExpireSnapshots(ExpireOptions {
                retention: arguments.retention(min_retention)?,
                retain_last: arguments.count(RETAIN_LAST)?,
            }),
            "remove_orphan_files" => Self::RemoveOrphanFiles(OrphanOptions {
                retention: arguments.retention(min_retention)?,
                dry_run: arguments.flag(DRY_RUN)?,
            }),
            _ => {
                return Err(CubeError::user(format!(
                    "Unknown procedure '{}' of an iceberg table, expected expire_snapshots or remove_orphan_files",
                    name.value
                )))
            }
        };
        arguments.finish(&name.value)?;
        Ok(procedure)
    }
}

struct Arguments(HashMap<String, Value>);

impl Arguments {
    fn new(arguments: &[(Ident, Value)]) -> Result<Self, CubeError> {
        let mut values = HashMap::new();
        for (name, value) in arguments {
            let name = name.value.to_ascii_lowercase();
            if values.insert(name.clone(), value.clone()).is_some() {
                return Err(CubeError::user(format!("'{}' is set twice", name)));
            }
        }
        Ok(Self(values))
    }

    fn finish(self, procedure: &str) -> Result<(), CubeError> {
        match self.0.keys().next() {
            None => Ok(()),
            Some(name) => Err(CubeError::user(format!(
                "{} has no argument '{}'",
                procedure, name
            ))),
        }
    }

    fn retention(&mut self, min: Duration) -> Result<Duration, CubeError> {
        let retention = match self.0.remove(RETENTION) {
            None => DEFAULT_RETENTION.max(min),
            Some(Value::SingleQuotedString(text)) => parse_duration(&text)
                .ok_or_else(|| invalid(RETENTION, "a duration, such as '7d' or '12h'"))?,
            Some(_) => return Err(invalid(RETENTION, "a duration, such as '7d' or '12h'")),
        };
        if retention < min {
            return Err(CubeError::user(format!(
                "{} is shorter than {} seconds, the limit set by CUBESTORE_ICEBERG_MIN_RETENTION_SECS. Queries and writes that still run may need newer files.",
                RETENTION,
                min.as_secs()
            )));
        }
        Ok(retention)
    }

    fn count(&mut self, name: &str) -> Result<Option<usize>, CubeError> {
        let expected = || invalid(name, "a number from 1");
        match self.0.remove(name) {
            None => Ok(None),
            Some(Value::Number(n, _)) => match n.parse() {
                Ok(n) if n > 0 => Ok(Some(n)),
                _ => Err(expected()),
            },
            Some(_) => Err(expected()),
        }
    }

    fn flag(&mut self, name: &str) -> Result<bool, CubeError> {
        match self.0.remove(name) {
            None => Ok(false),
            Some(Value::Boolean(flag)) => Ok(flag),
            Some(_) => Err(invalid(name, "true or false")),
        }
    }
}

fn invalid(name: &str, expected: &str) -> CubeError {
    CubeError::user(format!("{} has to be {}", name, expected))
}

/// Reads a duration in the format of Trino, such as `7d`, `1.5h` or `30m`.
fn parse_duration(text: &str) -> Option<Duration> {
    let text = text.trim();
    let unit = text.find(|c: char| c.is_ascii_alphabetic())?;
    let (number, unit) = text.split_at(unit);
    let seconds = match unit.to_ascii_lowercase().as_str() {
        "ms" => 0.001,
        "s" => 1.0,
        "m" => 60.0,
        "h" => 60.0 * 60.0,
        "d" => 24.0 * 60.0 * 60.0,
        _ => return None,
    };
    let number = number.trim().parse::<f64>().ok()?;
    Duration::try_from_secs_f64(number * seconds).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::parser::{CubeStoreParser, Statement};

    const DAY: Duration = Duration::from_secs(24 * 60 * 60);

    fn parse(call: &str) -> Result<Procedure, CubeError> {
        let sql = format!("ALTER TABLE lake.db.t EXECUTE {}", call);
        match CubeStoreParser::new(&sql, None)?.parse_statement()? {
            Statement::ExecuteProcedure {
                table,
                procedure,
                arguments,
            } => {
                assert_eq!(table.to_string(), "lake.db.t");
                Procedure::parse(&procedure, &arguments, DAY)
            }
            s => panic!("Expected a procedure, got {:?}", s),
        }
    }

    #[test]
    fn procedures() {
        let expire = |retention, retain_last| {
            Procedure::ExpireSnapshots(ExpireOptions {
                retention,
                retain_last,
            })
        };
        assert_eq!(parse("expire_snapshots").unwrap(), expire(7 * DAY, None));
        assert_eq!(parse("expire_snapshots()").unwrap(), expire(7 * DAY, None));
        assert_eq!(
            parse("EXPIRE_SNAPSHOTS(retention_threshold => '36h', retain_last => 5);").unwrap(),
            expire(36 * DAY / 24, Some(5))
        );
        assert_eq!(
            parse("remove_orphan_files(RETENTION_THRESHOLD => '1d', dry_run => true)").unwrap(),
            Procedure::RemoveOrphanFiles(OrphanOptions {
                retention: DAY,
                dry_run: true
            })
        );
    }

    #[test]
    fn mistakes() {
        for (call, error) in [
            ("vacuum", "Unknown procedure"),
            ("expire_snapshots(dry_run => true)", "no argument 'dry_run'"),
            (
                "expire_snapshots(retain_last => 1, retain_last => 2)",
                "set twice",
            ),
            ("expire_snapshots(retain_last => 0)", "a number from 1"),
            ("expire_snapshots(retain_last => '1')", "a number from 1"),
            (
                "expire_snapshots(retention_threshold => 7)",
                "has to be a duration",
            ),
            (
                "expire_snapshots(retention_threshold => '-7d')",
                "has to be a duration",
            ),
            (
                "expire_snapshots(retention_threshold => '7 weeks')",
                "has to be a duration",
            ),
            (
                "remove_orphan_files(retention_threshold => '23h')",
                "CUBESTORE_ICEBERG_MIN_RETENTION_SECS",
            ),
            ("remove_orphan_files(dry_run => 1)", "true or false"),
            ("remove_orphan_files(true)", "Expected"),
            ("remove_orphan_files() x", "Expected"),
        ] {
            let message = parse(call).unwrap_err().to_string();
            assert!(message.contains(error), "{}: {}", call, message);
        }
    }

    #[test]
    fn durations() {
        for (text, expected) in [
            ("7d", Some(7 * DAY)),
            (" 1.5 h ", Some(Duration::from_secs(5400))),
            ("30M", Some(Duration::from_secs(1800))),
            ("10s", Some(Duration::from_secs(10))),
            ("250ms", Some(Duration::from_millis(250))),
            ("0s", Some(Duration::ZERO)),
            ("7", None),
            ("d", None),
            ("", None),
            ("inf d", None),
            ("1e300d", None),
        ] {
            assert_eq!(parse_duration(text), expected, "{}", text);
        }
    }
}
