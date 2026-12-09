use super::super::{
    current_parser_sql_mode_bits, parse_lex_error, AccountIdent, ParseError, Span, MYSQL_VERSION_ID,
};
use crate::sql_lex::{SqlLexMode, SqlToken, SqlTokenCursor, SqlTokenKind};

/// Grammar operations preserve token kind, quote identity and byte positions.
pub(in crate::parser) struct Cursor<'a> {
    sql: &'a str,
    tokens: SqlTokenCursor<'a>,
    position: usize,
}

impl<'a> Cursor<'a> {
    pub(in crate::parser) fn new(sql: &'a str) -> Self {
        Self {
            sql,
            position: 0,
            tokens: SqlTokenCursor::new(
                sql,
                SqlLexMode::from_parser_bits(current_parser_sql_mode_bits()),
                MYSQL_VERSION_ID,
            ),
        }
    }

    pub(in crate::parser) fn next(&mut self) -> Result<Option<SqlToken>, ParseError> {
        let token = self
            .tokens
            .next()
            .map_err(|err| parse_lex_error(self.sql, err))?;
        if let Some(token) = &token {
            self.position = token.span.end;
        }
        Ok(token)
    }

    pub(in crate::parser) fn peek(&mut self) -> Result<Option<SqlToken>, ParseError> {
        self.tokens
            .peek()
            .map(|token| token.cloned())
            .map_err(|err| parse_lex_error(self.sql, err))
    }

    pub(in crate::parser) fn keyword(&mut self, word: &[u8]) -> Result<bool, ParseError> {
        let token = self
            .tokens
            .eat_keyword_token(word)
            .map_err(|err| parse_lex_error(self.sql, err))?;
        if let Some(token) = &token {
            self.position = token.span.end;
        }
        Ok(token.is_some())
    }

    pub(in crate::parser) fn expect_keyword(&mut self, word: &[u8]) -> Result<(), ParseError> {
        if self.keyword(word)? {
            Ok(())
        } else {
            Err(self.expected(std::str::from_utf8(word).unwrap()))
        }
    }

    pub(in crate::parser) fn symbol(&mut self, symbol: u8) -> Result<bool, ParseError> {
        if self
            .peek()?
            .is_some_and(|token| token.kind == SqlTokenKind::Symbol(symbol))
        {
            self.next()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub(in crate::parser) fn source(&self) -> &'a str {
        self.sql
    }
    pub(in crate::parser) fn quoted_text(&self, token: &SqlToken) -> Result<String, ParseError> {
        self.tokens.decoded_quoted_text(token).ok_or_else(|| {
            ParseError::new(
                self.sql,
                Span {
                    start: token.span.start,
                    end: token.span.end,
                },
                "expected quoted name",
                vec!["quoted name".into()],
            )
        })
    }
    pub(in crate::parser) fn position(&self) -> usize {
        self.position
    }
    pub(in crate::parser) fn text(&self, token: &SqlToken) -> &'a str {
        self.tokens.token_text(token)
    }
    pub(in crate::parser) fn expect_symbol(&mut self, symbol: u8) -> Result<(), ParseError> {
        if self.symbol(symbol)? {
            Ok(())
        } else {
            Err(self.expected(&(symbol as char).to_string()))
        }
    }

    pub(in crate::parser) fn expected(&mut self, expected: &str) -> ParseError {
        let token = self.peek().ok().flatten();
        let span = token.map_or(
            Span {
                start: self.sql.len(),
                end: self.sql.len(),
            },
            |token| Span {
                start: token.span.start,
                end: token.span.end,
            },
        );
        ParseError::new(
            self.sql,
            span,
            format!("expected {expected}"),
            vec![expected.into()],
        )
    }

    fn name(&mut self, strings: bool) -> Result<String, ParseError> {
        let token = self.peek()?.ok_or_else(|| self.expected("identifier"))?;
        if token.kind == SqlTokenKind::Number && !strings {
            // The lightweight cursor groups digit-leading spellings as numbers.
            // Ask the expression grammar only on this uncommon path, so 1abc
            // and 1e remain names while 123, 1e3 and 0xff remain literals.
            let start = token.span.start;
            let end = self.sql[start..]
                .char_indices()
                .take_while(|(_, ch)| {
                    super::super::is_ident_char(*ch) || (!ch.is_ascii() && !ch.is_whitespace())
                })
                .map(|(offset, ch)| start + offset + ch.len_utf8())
                .last()
                .unwrap_or(start);
            let super::super::Expr::Identifier(name) =
                super::super::parse_expr_fragment(&self.sql[start..end])?
            else {
                return Err(self.expected("identifier"));
            };
            while self.position < end {
                self.next()?.ok_or_else(|| self.expected("identifier"))?;
            }
            if self.position != end {
                return Err(self.expected("identifier"));
            }
            return Ok(name);
        }
        let name = match token.kind {
            SqlTokenKind::Word => {
                let name = self.tokens.token_text(&token);
                if !strings
                    && super::super::function_names::reserved_identifier(
                        name,
                        self.sql,
                        token.span.start,
                        token.span.end,
                    )
                {
                    return Err(self.expected("quoted identifier"));
                }
                name.to_owned()
            }
            SqlTokenKind::QuotedIdentifier => self.tokens.decoded_quoted_text(&token).unwrap(),
            SqlTokenKind::String if strings => self.tokens.decoded_quoted_text(&token).unwrap(),
            _ => return Err(self.expected("identifier")),
        };
        self.next()?;
        if !strings && (name.is_empty() || name.contains('\0')) {
            return Err(self.expected("nonempty identifier"));
        }
        Ok(name)
    }

    pub(in crate::parser) fn account_text(&mut self) -> Result<String, ParseError> {
        if let Some(token) = self.peek()? {
            if token.kind == SqlTokenKind::Number {
                self.next()?;
                return Ok(self.text(&token).to_owned());
            }
        }
        self.name(true)
    }

    pub(in crate::parser) fn identifier(&mut self) -> Result<String, ParseError> {
        self.name(false)
    }

    pub(in crate::parser) fn qualified_name(
        &mut self,
    ) -> Result<super::super::QualifiedName, ParseError> {
        let (name, end) = super::super::parse_catalog_name_at(self.sql, self.position)?;
        while self.position < end {
            self.next()?.ok_or_else(|| self.expected("object name"))?;
        }
        if self.position != end {
            return Err(self.expected("[database.]object"));
        }
        Ok(name)
    }

    pub(in crate::parser) fn account(&mut self) -> Result<AccountIdent, ParseError> {
        let user = self.name(true)?;
        let host = if self.symbol(b'@')? {
            self.name(true)?
        } else {
            "%".to_owned()
        };
        Ok(AccountIdent { user, host })
    }

    pub(in crate::parser) fn accounts(&mut self) -> Result<Vec<AccountIdent>, ParseError> {
        let mut accounts = vec![self.account()?];
        while self.symbol(b',')? {
            accounts.push(self.account()?);
        }
        Ok(accounts)
    }

    pub(in crate::parser) fn finish(&mut self) -> Result<(), ParseError> {
        let _ = self.symbol(b';')?;
        if self.peek()?.is_some() {
            Err(self.expected("end of statement"))
        } else {
            Ok(())
        }
    }
}
