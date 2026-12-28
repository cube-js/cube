//! `ALTER TABLE` of Iceberg tables. The words are those of Trino where it has them.

use crate::sql::parser::Statement;
use sqlparser::ast::{DataType, Expr, Ident, ObjectName};
use sqlparser::dialect::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::Token;

#[derive(Debug, Clone, PartialEq)]
pub enum TableAlteration {
    /// A name of one part stays in the namespace, and one of two parts in the source.
    Rename(ObjectName),
    AddColumn(NewColumn),
    DropColumn {
        column: ColumnPath,
        if_exists: bool,
    },
    RenameColumn {
        column: ColumnPath,
        if_exists: bool,
        new_name: Ident,
    },
    SetColumnType {
        column: ColumnPath,
        data_type: DataType,
    },
    DropNotNull {
        column: ColumnPath,
    },
    /// Nothing in `partition_by` stands for a table without partitions.
    SetPartitioning {
        partition_by: Vec<Expr>,
    },
    /// Properties without a value go back to their defaults.
    SetProperties(Vec<(Ident, Option<Expr>)>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct NewColumn {
    pub column: ColumnPath,
    pub data_type: DataType,
    pub if_not_exists: bool,
    pub not_null: bool,
    pub comment: Option<String>,
    pub position: Option<ColumnPosition>,
}

/// `address.city` is the field `city` of the struct `address`.
pub type ColumnPath = Vec<Ident>;

#[derive(Debug, Clone, PartialEq)]
pub enum ColumnPosition {
    First,
    Last,
    After(Ident),
}

/// Parses a statement that starts with `ALTER TABLE`.
pub fn parse_alter_table(parser: &mut Parser) -> Result<Statement, ParserError> {
    parser.expect_keywords(&[Keyword::ALTER, Keyword::TABLE])?;
    let if_exists = parser.parse_keywords(&[Keyword::IF, Keyword::EXISTS]);
    let table = parser.parse_object_name(false)?;
    let statement = if !if_exists && parser.parse_keyword(Keyword::EXECUTE) {
        parse_procedure(parser, table)?
    } else {
        let alteration = parse_alteration(parser)?;
        Statement::AlterTable {
            table,
            if_exists,
            alteration,
        }
    };
    let ends = parser.consume_token(&Token::SemiColon);
    while parser.consume_token(&Token::SemiColon) {}
    let next = parser.peek_token();
    if next.token != Token::EOF {
        // Others would be skipped.
        let expected = match ends {
            true => "one statement in a query",
            false => "the end of ALTER TABLE",
        };
        return parser.expected(expected, next);
    }
    Ok(statement)
}

/// Parses what follows `ALTER TABLE table EXECUTE`.
fn parse_procedure(parser: &mut Parser, table: ObjectName) -> Result<Statement, ParserError> {
    let procedure = parser.parse_identifier()?;
    let mut arguments = Vec::new();
    if parser.consume_token(&Token::LParen) && !parser.consume_token(&Token::RParen) {
        arguments = parser.parse_comma_separated(|parser| {
            let name = parser.parse_identifier()?;
            parser.expect_token(&Token::RArrow)?;
            Ok((name, parser.parse_value()?.value))
        })?;
        parser.expect_token(&Token::RParen)?;
    }
    Ok(Statement::ExecuteProcedure {
        table,
        procedure,
        arguments,
    })
}

fn parse_alteration(parser: &mut Parser) -> Result<TableAlteration, ParserError> {
    if parser.parse_keywords(&[Keyword::RENAME, Keyword::TO]) {
        return parser.parse_object_name(false).map(TableAlteration::Rename);
    }
    if parser.parse_keywords(&[Keyword::ADD, Keyword::COLUMN]) {
        return parse_new_column(parser).map(TableAlteration::AddColumn);
    }
    if parser.parse_keywords(&[Keyword::DROP, Keyword::COLUMN]) {
        let if_exists = parser.parse_keywords(&[Keyword::IF, Keyword::EXISTS]);
        let column = parse_column_path(parser)?;
        return Ok(TableAlteration::DropColumn { column, if_exists });
    }
    if parser.parse_keywords(&[Keyword::RENAME, Keyword::COLUMN]) {
        let if_exists = parser.parse_keywords(&[Keyword::IF, Keyword::EXISTS]);
        let column = parse_column_path(parser)?;
        parser.expect_keyword(Keyword::TO)?;
        return Ok(TableAlteration::RenameColumn {
            column,
            if_exists,
            new_name: parser.parse_identifier()?,
        });
    }
    if parser.parse_keywords(&[Keyword::ALTER, Keyword::COLUMN]) {
        let column = parse_column_path(parser)?;
        if parser.parse_keywords(&[Keyword::DROP, Keyword::NOT, Keyword::NULL]) {
            return Ok(TableAlteration::DropNotNull { column });
        }
        if parser.parse_keywords(&[Keyword::SET, Keyword::DATA, Keyword::TYPE])
            || parser.parse_keyword(Keyword::TYPE)
        {
            let data_type = parser.parse_data_type()?;
            return Ok(TableAlteration::SetColumnType { column, data_type });
        }
        let next = parser.peek_token();
        return parser.expected("SET DATA TYPE or DROP NOT NULL", next);
    }
    if parser.parse_keywords(&[Keyword::SET, Keyword::PARTITION, Keyword::BY]) {
        parser.expect_token(&Token::LParen)?;
        let mut partition_by = Vec::new();
        if !parser.consume_token(&Token::RParen) {
            partition_by = parser.parse_comma_separated(Parser::parse_expr)?;
            parser.expect_token(&Token::RParen)?;
        }
        return Ok(TableAlteration::SetPartitioning { partition_by });
    }
    // Not a keyword of the parser.
    let is_properties = matches!(parser.peek_nth_token(1).token, Token::Word(w) if w.value.eq_ignore_ascii_case("properties"));
    if is_properties && parser.parse_keyword(Keyword::SET) {
        parser.next_token();
        let properties = parser.parse_comma_separated(parse_property)?;
        return Ok(TableAlteration::SetProperties(properties));
    }
    let next = parser.peek_token();
    parser.expected(
        "RENAME TO, ADD COLUMN, DROP COLUMN, RENAME COLUMN, ALTER COLUMN, SET PARTITION BY, SET PROPERTIES or EXECUTE after ALTER TABLE",
        next,
    )
}

fn parse_new_column(parser: &mut Parser) -> Result<NewColumn, ParserError> {
    let if_not_exists = parser.parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
    let mut column = NewColumn {
        column: parse_column_path(parser)?,
        data_type: parser.parse_data_type()?,
        if_not_exists,
        not_null: false,
        comment: None,
        position: None,
    };
    if parser.parse_keywords(&[Keyword::NOT, Keyword::NULL]) {
        column.not_null = true;
    } else {
        let _ = parser.parse_keyword(Keyword::NULL);
    }
    if parser.parse_keyword(Keyword::COMMENT) {
        column.comment = Some(parser.parse_literal_string()?);
    }
    column.position =
        match parser.parse_one_of_keywords(&[Keyword::FIRST, Keyword::LAST, Keyword::AFTER]) {
            Some(Keyword::FIRST) => Some(ColumnPosition::First),
            Some(Keyword::LAST) => Some(ColumnPosition::Last),
            Some(_) => Some(ColumnPosition::After(parser.parse_identifier()?)),
            None => None,
        };
    Ok(column)
}

fn parse_column_path(parser: &mut Parser) -> Result<ColumnPath, ParserError> {
    let mut path = vec![parser.parse_identifier()?];
    while parser.consume_token(&Token::Period) {
        path.push(parser.parse_identifier()?);
    }
    Ok(path)
}

fn parse_property(parser: &mut Parser) -> Result<(Ident, Option<Expr>), ParserError> {
    let name = parser.parse_identifier()?;
    parser.expect_token(&Token::Eq)?;
    if parser.parse_keyword(Keyword::DEFAULT) {
        return Ok((name, None));
    }
    Ok((name, Some(parser.parse_expr()?)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::parser::CubeStoreParser;
    use crate::sql::SqlDialect;
    use pretty_assertions::assert_eq;

    fn parse(sql: &str) -> Result<Statement, ParserError> {
        let sql = format!("ALTER TABLE {}", sql);
        CubeStoreParser::new(&sql, None)?.parse_statement()
    }

    fn alteration(sql: &str) -> TableAlteration {
        match parse(&format!("lake.db.t {}", sql)).unwrap() {
            Statement::AlterTable {
                table,
                if_exists: false,
                alteration,
            } => {
                assert_eq!(table.to_string(), "lake.db.t");
                alteration
            }
            x => panic!("Unexpected statement {:?}", x),
        }
    }

    fn path(names: &[&str]) -> ColumnPath {
        names.iter().map(|name| Ident::new(*name)).collect()
    }

    #[test]
    fn new_table_names() {
        for (name, parts) in [("u", 1), ("db2.u", 2), ("lake.\"a.b\".u", 3)] {
            let sql = format!("RENAME TO {}", name);
            match alteration(&sql) {
                TableAlteration::Rename(new) => {
                    assert_eq!((new.to_string().as_str(), new.0.len()), (name, parts))
                }
                x => panic!("Unexpected change {:?}", x),
            }
        }
        assert!(parse("lake.db.t RENAME u").is_err());
        assert!(parse("lake.db.t RENAME TO u v").is_err());
    }

    #[test]
    fn columns() {
        let mut column = NewColumn {
            column: path(&["c"]),
            data_type: DataType::Int(None),
            if_not_exists: false,
            not_null: false,
            comment: None,
            position: None,
        };
        let added = |column: &NewColumn| TableAlteration::AddColumn(column.clone());
        assert_eq!(alteration("ADD COLUMN c int"), added(&column));
        assert_eq!(alteration("add column c int null;"), added(&column));
        column.position = Some(ColumnPosition::First);
        assert_eq!(alteration("ADD COLUMN c int FIRST"), added(&column));
        column.position = Some(ColumnPosition::Last);
        assert_eq!(alteration("ADD COLUMN c int LAST"), added(&column));
        column.column = path(&["a", "c"]);
        column.if_not_exists = true;
        column.not_null = true;
        column.comment = Some("it's".to_string());
        column.position = Some(ColumnPosition::After(Ident::new("b")));
        let sql = "ADD COLUMN IF NOT EXISTS a.c int NOT NULL COMMENT 'it''s' AFTER b";
        assert_eq!(alteration(sql), added(&column));

        assert_eq!(
            alteration("DROP COLUMN IF EXISTS a.c"),
            TableAlteration::DropColumn {
                column: path(&["a", "c"]),
                if_exists: true
            }
        );
        assert_eq!(
            alteration("RENAME COLUMN a TO c"),
            TableAlteration::RenameColumn {
                column: path(&["a"]),
                if_exists: false,
                new_name: Ident::new("c")
            }
        );
        for sql in [
            "ALTER COLUMN c SET DATA TYPE int",
            "ALTER COLUMN c TYPE int",
        ] {
            assert_eq!(
                alteration(sql),
                TableAlteration::SetColumnType {
                    column: path(&["c"]),
                    data_type: DataType::Int(None)
                }
            );
        }
        assert_eq!(
            alteration("ALTER COLUMN c DROP NOT NULL"),
            TableAlteration::DropNotNull {
                column: path(&["c"])
            }
        );
    }

    #[test]
    fn partitioning_and_properties() {
        let partitioning = |sql: &str| match alteration(sql) {
            TableAlteration::SetPartitioning { partition_by } => {
                let items = partition_by.iter().map(|item| item.to_string());
                items.collect::<Vec<_>>()
            }
            x => panic!("Unexpected change {:?}", x),
        };
        assert_eq!(
            partitioning("SET PARTITION BY (city, bucket(4, id))"),
            ["city", "bucket(4, id)"]
        );
        assert_eq!(partitioning("SET PARTITION BY ()"), Vec::<String>::new());

        let sql = "SET PROPERTIES \"format-version\" = 3, b = DEFAULT, c = 'x'";
        let TableAlteration::SetProperties(properties) = alteration(sql) else {
            panic!("Unexpected change");
        };
        let properties = properties
            .iter()
            .map(|(name, value)| (name.value.as_str(), value.as_ref().map(|v| v.to_string())));
        assert_eq!(
            properties.collect::<Vec<_>>(),
            [
                ("format-version", Some("3".to_string())),
                ("b", None),
                ("c", Some("'x'".to_string()))
            ]
        );
    }

    #[test]
    fn wrong_statements() {
        for (sql, expected) in [
            ("lake.db.t", "ADD COLUMN, DROP COLUMN"),
            ("lake.db.t DROP CONSTRAINT c", "ADD COLUMN, DROP COLUMN"),
            ("lake.db.t ADD COLUMN c", "Expected"),
            ("lake.db.t ADD COLUMN c int DEFAULT 1", "the end of ALTER"),
            ("lake.db.t DROP COLUMN a, DROP COLUMN b", "the end of ALTER"),
            (
                "lake.db.t RENAME TO a; ALTER TABLE lake.db.b RENAME TO t",
                "one statement",
            ),
            ("lake.db.t RENAME COLUMN a b", "Expected"),
            ("lake.db.t ALTER COLUMN a SET NOT NULL", "SET DATA TYPE or"),
            ("lake.db.t SET PROPERTIES a", "Expected"),
            ("IF EXISTS lake.db.t EXECUTE optimize", "ADD COLUMN, DROP"),
        ] {
            let error = parse(sql).unwrap_err().to_string();
            assert!(error.contains(expected), "{}: {}", sql, error);
        }
    }

    #[test]
    fn postgres_dialect() {
        let sql = "ALTER TABLE \"lake\".\"db\".\"t\" ALTER COLUMN \"a b\".c SET DATA TYPE bigint";
        let parser = CubeStoreParser::new_with_dialect(sql, None, SqlDialect::Postgres).unwrap();
        match { parser }.parse_statement().unwrap() {
            Statement::AlterTable {
                alteration: TableAlteration::SetColumnType { column, .. },
                ..
            } => assert_eq!(
                column.iter().map(|c| c.value.as_str()).collect::<Vec<_>>(),
                ["a b", "c"]
            ),
            x => panic!("Unexpected statement {:?}", x),
        }
    }
}
