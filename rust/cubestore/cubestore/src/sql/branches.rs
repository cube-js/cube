//! Statements for branches and tags of Iceberg tables, as Trino has them for branches.

use crate::sql::parser::Statement;
use sqlparser::ast::{Ident, Value};
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Span, Token};
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ReferenceKind {
    Branch,
    Tag,
}

impl fmt::Display for ReferenceKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Branch => "branch",
            Self::Tag => "tag",
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum ReferenceSource {
    Snapshot(i64),
    /// A branch or a tag.
    Name(Ident),
}

#[derive(Debug, Clone, PartialEq)]
pub enum ReferenceStatement {
    /// `CREATE [OR REPLACE] BRANCH|TAG [IF NOT EXISTS] name [WITH (property = value, ...)]
    /// IN TABLE table [FROM branch, tag or snapshot]`
    Create {
        kind: ReferenceKind,
        name: Ident,
        or_replace: bool,
        if_not_exists: bool,
        retention: Vec<(Ident, Value)>,
        from: Option<ReferenceSource>,
    },
    /// `DROP BRANCH|TAG [IF EXISTS] name IN TABLE table`
    Drop {
        kind: ReferenceKind,
        name: Ident,
        if_exists: bool,
    },
    /// `ALTER BRANCH branch IN TABLE table FAST FORWARD TO other`
    FastForward { branch: Ident, to: Ident },
}

/// Returns nothing if this is another statement.
pub fn parse_reference_statement(parser: &mut Parser) -> Result<Option<Statement>, ParserError> {
    let is_word = |at: usize, word: &str| {
        matches!(parser.peek_nth_token(at).token, Token::Word(w)
            if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word))
    };
    let kind_at = |at: usize| {
        if is_word(at, "branch") {
            Some(ReferenceKind::Branch)
        } else if is_word(at, "tag") {
            Some(ReferenceKind::Tag)
        } else {
            None
        }
    };
    let or_replace = is_word(0, "create") && is_word(1, "or") && is_word(2, "replace");
    let start = if or_replace { 3 } else { 1 };
    let Some(kind) = kind_at(start) else {
        return Ok(None);
    };
    let is_create = is_word(0, "create");
    let is_drop = is_word(0, "drop");
    let is_alter = is_word(0, "alter") && kind == ReferenceKind::Branch;
    if !is_create && !is_drop && !is_alter {
        return Ok(None);
    }
    for _ in 0..=start {
        parser.next_token();
    }

    let (table, change) = if is_create {
        let if_not_exists = parser.parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
        if or_replace && if_not_exists {
            return Err(ParserError::ParserError(
                "OR REPLACE and IF NOT EXISTS can't be used together".to_string(),
            ));
        }
        let name = parser.parse_identifier()?;
        let mut retention = Vec::new();
        if parser.parse_keyword(Keyword::WITH) {
            parser.expect_token(&Token::LParen)?;
            retention = parser.parse_comma_separated(|parser| {
                let name = parser.parse_identifier()?;
                parser.expect_token(&Token::Eq)?;
                Ok((name, parser.parse_value()?.value))
            })?;
            parser.expect_token(&Token::RParen)?;
        }
        parser.expect_keywords(&[Keyword::IN, Keyword::TABLE])?;
        let table = parser.parse_object_name(false)?;
        let from = match parser.parse_keyword(Keyword::FROM) {
            true => Some(parse_source(parser)?),
            false => None,
        };
        let create = ReferenceStatement::Create {
            kind,
            name,
            or_replace,
            if_not_exists,
            retention,
            from,
        };
        (table, create)
    } else if is_drop {
        let if_exists = parser.parse_keywords(&[Keyword::IF, Keyword::EXISTS]);
        let name = parser.parse_identifier()?;
        parser.expect_keywords(&[Keyword::IN, Keyword::TABLE])?;
        let drop = ReferenceStatement::Drop {
            kind,
            name,
            if_exists,
        };
        (parser.parse_object_name(false)?, drop)
    } else {
        let branch = parser.parse_identifier()?;
        parser.expect_keywords(&[Keyword::IN, Keyword::TABLE])?;
        let table = parser.parse_object_name(false)?;
        for word in ["FAST", "FORWARD", "TO"] {
            let next = parser.next_token();
            if !matches!(&next.token, Token::Word(w) if w.value.eq_ignore_ascii_case(word)) {
                return parser.expected("FAST FORWARD TO", next);
            }
        }
        let to = parser.parse_identifier()?;
        (table, ReferenceStatement::FastForward { branch, to })
    };
    let next = parser.peek_token();
    if !matches!(next.token, Token::EOF | Token::SemiColon) {
        return parser.expected("end of statement", next);
    }
    Ok(Some(Statement::ChangeReference { table, change }))
}

fn parse_source(parser: &mut Parser) -> Result<ReferenceSource, ParserError> {
    let next = parser.peek_token();
    if let Token::Number(id, _) = &next.token {
        let Ok(id) = id.parse() else {
            return parser.expected("the id of a snapshot", next);
        };
        parser.next_token();
        return Ok(ReferenceSource::Snapshot(id));
    }
    Ok(ReferenceSource::Name(parser.parse_identifier()?))
}

/// Takes `@ branch` after the table that a statement changes out of the tokens. The library doesn't
/// know it.
pub fn take_branch(tokens: &mut Vec<Token>) -> Option<Ident> {
    let mut rest = tokens
        .iter()
        .enumerate()
        .filter(|(_, token)| !matches!(token, Token::Whitespace(_)))
        .peekable();
    let keyword = |token: &Token| match token {
        Token::Word(word) => word.keyword,
        _ => Keyword::NoKeyword,
    };
    let into = match keyword(rest.next()?.1) {
        Keyword::INSERT | Keyword::MERGE => Some(Keyword::INTO),
        Keyword::DELETE => Some(Keyword::FROM),
        Keyword::UPDATE => None,
        _ => return None,
    };
    if let Some(into) = into {
        rest.next_if(|(_, token)| keyword(token) == into)?;
    }
    rest.next_if(|(_, token)| keyword(token) == Keyword::TABLE);
    loop {
        rest.next_if(|(_, token)| matches!(token, Token::Word(_)))?;
        if rest
            .next_if(|(_, token)| **token == Token::Period)
            .is_none()
        {
            break;
        }
    }
    let (start, _) = rest.next_if(|(_, token)| **token == Token::AtSign)?;
    let (end, branch) = match rest.next()? {
        (end, Token::Word(word)) => (end, word.clone().into_ident(Span::empty())),
        _ => return None,
    };
    tokens.drain(start..=end);
    Some(branch)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::parser::CubeStoreParser;
    use crate::sql::SqlDialect;
    use pretty_assertions::assert_eq;

    fn parse(sql: &str) -> Result<Statement, ParserError> {
        let legacy = CubeStoreParser::new(sql, None)?.parse_statement();
        let postgres = CubeStoreParser::new_with_dialect(sql, None, SqlDialect::Postgres)?;
        let mut postgres = postgres;
        assert_eq!(postgres.parse_statement().is_ok(), legacy.is_ok(), "{sql}");
        legacy
    }

    fn change(sql: &str) -> ReferenceStatement {
        match parse(sql).unwrap() {
            Statement::ChangeReference { table, change } => {
                assert_eq!(table.to_string(), "lake.db.t");
                change
            }
            s => panic!("Unexpected statement {s:?}"),
        }
    }

    #[test]
    fn branches_and_tags() {
        assert_eq!(
            change("CREATE BRANCH audit IN TABLE lake.db.t"),
            ReferenceStatement::Create {
                kind: ReferenceKind::Branch,
                name: "audit".into(),
                or_replace: false,
                if_not_exists: false,
                retention: vec![],
                from: None,
            }
        );
        assert_eq!(
            change("create or replace tag \"v 1\" with (max_reference_age = '30d') in table lake.db.t from 12;"),
            ReferenceStatement::Create {
                kind: ReferenceKind::Tag,
                name: Ident::with_quote('"', "v 1"),
                or_replace: true,
                if_not_exists: false,
                retention: vec![(
                    "max_reference_age".into(),
                    Value::SingleQuotedString("30d".to_string())
                )],
                from: Some(ReferenceSource::Snapshot(12)),
            }
        );
        let create = change("CREATE BRANCH IF NOT EXISTS dev IN TABLE lake.db.t FROM audit");
        assert!(
            matches!(create, ReferenceStatement::Create { if_not_exists: true, from: Some(ReferenceSource::Name(from)), .. } if from.value == "audit")
        );
        assert_eq!(
            change("DROP TAG IF EXISTS v1 IN TABLE lake.db.t"),
            ReferenceStatement::Drop {
                kind: ReferenceKind::Tag,
                name: "v1".into(),
                if_exists: true,
            }
        );
        assert_eq!(
            change("ALTER BRANCH main IN TABLE lake.db.t FAST FORWARD TO audit"),
            ReferenceStatement::FastForward {
                branch: "main".into(),
                to: "audit".into(),
            }
        );
        for sql in [
            "CREATE OR REPLACE BRANCH IF NOT EXISTS a IN TABLE lake.db.t",
            "CREATE BRANCH a",
            "CREATE TAG a IN TABLE lake.db.t FROM 1.5",
            "CREATE TAG a IN TABLE lake.db.t FROM 1 x",
            "DROP BRANCH a, b IN TABLE lake.db.t",
            "ALTER BRANCH a IN TABLE lake.db.t FAST FORWARD b",
            "ALTER TAG a IN TABLE lake.db.t FAST FORWARD TO b",
        ] {
            assert!(parse(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn writes_to_branches() {
        for (sql, expected) in [
            (
                "INSERT INTO lake.db.t @ audit (a) VALUES (1)",
                "INSERT INTO lake.db.t (a) VALUES (1)",
            ),
            (
                "INSERT INTO lake.db.t@audit SELECT * FROM lake.db.t",
                "INSERT INTO lake.db.t SELECT * FROM lake.db.t",
            ),
            (
                "UPDATE lake . db . t @\"audit\" SET a = 1",
                "UPDATE lake.db.t SET a = 1",
            ),
            (
                "DELETE FROM lake.db.t @audit x WHERE x.a = 1",
                "DELETE FROM lake.db.t x WHERE x.a = 1",
            ),
            (
                "MERGE INTO lake.db.t @ audit AS x USING lake.db.s AS s ON x.a = s.a WHEN MATCHED THEN DELETE",
                "MERGE INTO lake.db.t AS x USING lake.db.s AS s ON x.a = s.a WHEN MATCHED THEN DELETE",
            ),
        ] {
            let Statement::WriteToBranch { statement, branch } = parse(sql).unwrap() else {
                panic!("{sql} doesn't write to a branch");
            };
            assert_eq!(branch.value, "audit");
            let expected = parse(expected).unwrap();
            assert_eq!(Statement::Statement(statement), expected);
        }
        for sql in [
            "INSERT INTO db.t @ audit VALUES (1)",
            "INSERT INTO lake.db.t @ 'audit' VALUES (1)",
            "SELECT * FROM lake.db.t @ audit",
            "DROP TABLE lake.db.t @ audit",
            "DELETE FROM lake.db.t @ 'audit' WHERE a = 1",
            "DELETE FROM lake.db.t x @ audit WHERE x.a = 1",
        ] {
            assert!(parse(sql).is_err(), "{sql}");
        }
    }
}
