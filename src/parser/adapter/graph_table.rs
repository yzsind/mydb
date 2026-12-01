//! Preserve embedded GQL as a typed table factor through the SQL parser.
use super::super::{extensions, MYSQL_VERSION_ID};
use crate::sql_lex::{segments, SqlLexMode, SqlSegmentKind};
use sqlparser::parser::ParserError;
use sqlparser::tokenizer::{Location, Token, TokenWithSpan, Word};
use std::ops::Range;

#[derive(Debug)]
pub(in crate::parser) struct Fragment {
    pub body: String,
    pub offset: usize,
    pub first_parameter: usize,
}

pub(super) struct Masked {
    pub sql: String,
    tables: Vec<(Location, Range<usize>)>,
}

pub(super) fn mask(sql: &str, mode: SqlLexMode) -> Result<Option<Masked>, ParserError> {
    if !memchr::memchr2_iter(b'g', b'G', sql.as_bytes()).any(|offset| {
        sql.as_bytes()
            .get(offset..offset + 11)
            .is_some_and(|word| word.eq_ignore_ascii_case(b"GRAPH_TABLE"))
    }) {
        return Ok(None);
    }
    let mut tables = Vec::new();
    let mut masked = String::new();
    let mut end = 0;
    let mut position = Location::new(1, 1);
    for segment in segments(sql, mode, MYSQL_VERSION_ID) {
        let segment = segment.map_err(|error| ParserError::TokenizerError(error.to_string()))?;
        let SqlSegmentKind::GraphTable { body } = segment.kind else {
            continue;
        };
        let start = segment.range.start;
        for ch in sql[end..start].chars() {
            advance(&mut position, ch);
        }
        tables.push((position, body));
        masked.push_str(&sql[end..start + 11]);
        for ch in sql[start + 11..segment.range.end].chars() {
            masked.push(if ch == '\r' || ch == '\n' { ch } else { ' ' });
        }
        for ch in sql[start..segment.range.end].chars() {
            advance(&mut position, ch);
        }
        end = segment.range.end;
    }
    if tables.is_empty() {
        return Ok(None);
    }
    masked.push_str(&sql[end..]);
    Ok(Some(Masked {
        sql: masked,
        tables,
    }))
}

fn advance(position: &mut Location, ch: char) {
    if ch == '\n' {
        position.line += 1;
        position.column = 1;
    } else {
        position.column += 1;
    }
}

impl Masked {
    pub(super) fn assign_parameters(
        &self,
        sql: &str,
        tokens: &mut [TokenWithSpan],
    ) -> Result<(), ParserError> {
        let mut tables = self.tables.iter().peekable();
        let mut next_parameter = 0;
        let mut lateral = false;
        for token in tokens {
            if matches!(token.token, Token::Whitespace(_)) {
                continue;
            }
            if tables
                .peek()
                .is_some_and(|(location, _)| *location == token.span.start)
            {
                if lateral {
                    return Err(ParserError::ParserError(
                        "LATERAL GRAPH_TABLE is not supported".into(),
                    ));
                }
                let (_, body) = tables.next().unwrap();
                let first_parameter = next_parameter;
                next_parameter += crate::sql_lex::graph_table_parameter_count(sql, body.start)
                    .map_err(|error| ParserError::TokenizerError(error.to_string()))?;
                let name = extensions::register(
                    sql,
                    extensions::Extension::GraphTable(std::sync::Arc::new(Fragment {
                        body: sql[body.clone()].to_owned(),
                        offset: body.start,
                        first_parameter,
                    })),
                );
                token.token = Token::Word(Word {
                    value: name,
                    quote_style: None,
                    keyword: sqlparser::keywords::Keyword::NoKeyword,
                });
            } else {
                super::parameters::assign_token(token, &mut next_parameter)?;
            }
            lateral = matches!(&token.token, Token::Word(word)
                if word.quote_style.is_none() && word.keyword == sqlparser::keywords::Keyword::LATERAL);
        }
        if tables.next().is_some() {
            return Err(ParserError::ParserError(
                "Could not bind the GRAPH_TABLE source".into(),
            ));
        }
        Ok(())
    }
}
