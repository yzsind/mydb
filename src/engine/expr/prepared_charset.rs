//! Bind native comparison repertoires once; validate new parameter values
//! without parsing, schema lookup, allocation or row-dependent evaluation.
use super::*;
use crate::parser::visit::{AstVisitor, AstVisitorMut};
use crate::parser::Select;

#[derive(Debug)]
pub(crate) struct ParameterCharsetCheck {
    index: usize,
    charset: &'static crate::charset::CharsetInfo,
    operands: usize,
}

impl ParameterCharsetCheck {
    pub(crate) fn validate(&self) -> Result<(), QueryError> {
        crate::engine::params::with_current_param(self.index, |value| {
            let Some(text) = value.and_then(crate::types::value_str) else {
                return Ok(());
            };
            if text.is_ascii()
                || crate::charset::validate_text_for_charset(self.charset.name, text).is_ok()
            {
                return Ok(());
            }
            let spec = if crate::engine::params::user_parameter_active(self.index) {
                crate::error::catalog::ER_IMPOSSIBLE_STRING_CONVERSION
            } else {
                match self.operands {
                    0..=2 => crate::error::catalog::ER_CANT_AGGREGATE_2COLLATIONS,
                    3 => crate::error::catalog::ER_CANT_AGGREGATE_3COLLATIONS,
                    _ => crate::error::catalog::ER_CANT_AGGREGATE_NCOLLATIONS,
                }
            };
            Err(spec.error(format!(
                "Cannot convert comparison parameter {} to character set '{}'",
                self.index + 1,
                self.charset.name
            )))
        })
    }
}

fn parameter(expr: &Expr) -> Option<usize> {
    match expr {
        Expr::Placeholder(index) => Some(*index),
        Expr::Function { name, args, .. } if name.eq_ignore_ascii_case("__COLLATED_CONST") => {
            args.first().and_then(parameter)
        }
        _ => None,
    }
}

struct Binder {
    tables: Vec<crate::planner::PlanTable>,
    schema: TableSchema,
    checks: Vec<ParameterCharsetCheck>,
}

impl Binder {
    fn source_collation(&self, expr: &Expr) -> Option<ExprCollation> {
        struct Names<'a>(&'a [crate::planner::PlanTable]);
        impl AstVisitorMut for Names<'_> {
            fn enter_expr(&mut self, expr: &mut Expr) {
                let (name, qualifier) = match expr {
                    Expr::Identifier(name) => (name.as_str(), None),
                    Expr::CompoundIdentifier(parts) if parts.len() >= 2 => (
                        parts.last().unwrap().as_str(),
                        Some(parts[parts.len() - 2].as_str()),
                    ),
                    _ => return,
                };
                let mut found = None;
                let mut offset = 0;
                for table in self.0 {
                    let matches = qualifier.is_none_or(|q| {
                        table
                            .alias
                            .as_deref()
                            .unwrap_or(&table.schema.name)
                            .rsplit('.')
                            .next()
                            .is_some_and(|alias| alias.eq_ignore_ascii_case(q))
                    });
                    if matches {
                        if let Some(index) = table.schema.find_column_index(name) {
                            if found.is_some() {
                                return;
                            }
                            found = Some(offset + index);
                        }
                    }
                    offset += table.schema.columns.len();
                }
                if let Some(index) = found {
                    *expr = Expr::Identifier(format!("__charset_column_{index}"));
                }
            }
        }
        let mut source = expr.clone();
        crate::parser::visit::visit_expr_mut(&mut Names(&self.tables), &mut source);
        expr_collation(&source, &self.schema)
    }

    fn bind<'a>(&mut self, operands: impl Iterator<Item = &'a Expr> + Clone) {
        if !operands.clone().any(|expr| parameter(expr).is_some()) {
            return;
        }
        let target = operands
            .clone()
            .filter(|expr| parameter(expr).is_none())
            .filter_map(|expr| self.source_collation(expr))
            .filter(|info| info.coercibility < 4)
            .min_by_key(|info| info.coercibility);
        let Some(target) = target else {
            return;
        };
        if matches!(
            target.charset,
            "binary" | "utf8mb4" | "utf8mb3" | "ucs2" | "utf16" | "utf16le" | "utf32"
        ) {
            return;
        }
        let charset = crate::charset::resolve_charset(target.charset).unwrap();
        let count = operands.clone().count();
        for index in operands.filter_map(parameter) {
            if !self.checks.iter().any(|check| {
                check.index == index
                    && check.charset.name == charset.name
                    && check.operands == count
            }) {
                self.checks.push(ParameterCharsetCheck {
                    index,
                    charset,
                    operands: count,
                });
            }
        }
    }
}

impl AstVisitor for Binder {
    fn enter_expr(&mut self, expr: &Expr) {
        match expr {
            Expr::Binary {
                left,
                op:
                    BinaryOp::Eq
                    | BinaryOp::NullSafeEq
                    | BinaryOp::NotEq
                    | BinaryOp::Lt
                    | BinaryOp::LtEq
                    | BinaryOp::Gt
                    | BinaryOp::GtEq,
                right,
            } => self.bind([left.as_ref(), right.as_ref()].into_iter()),
            Expr::Like { expr, pattern, .. } => {
                self.bind([expr.as_ref(), pattern.as_ref()].into_iter())
            }
            Expr::InList { expr, list, .. } => {
                self.bind(std::iter::once(expr.as_ref()).chain(list.iter()))
            }
            Expr::Between {
                expr, low, high, ..
            } => self.bind([expr.as_ref(), low.as_ref(), high.as_ref()].into_iter()),
            _ => {}
        }
    }
}

pub(crate) fn bind(
    select: &Select,
    physical: &crate::planner::PhysicalPlan,
) -> Vec<ParameterCharsetCheck> {
    let tables = crate::planner::collect_physical_plan_tables(physical);
    let needed = tables.iter().any(|table| {
        table.schema.columns.iter().any(|column| {
            crate::engine::expr_program::resolve_column_collation_id(&table.schema, column)
                .and_then(crate::charset::resolve_collation_id)
                .is_some_and(|info| {
                    !matches!(
                        info.charset,
                        "binary" | "utf8mb4" | "utf8mb3" | "ucs2" | "utf16" | "utf16le" | "utf32"
                    )
                })
        })
    });
    if !needed {
        return Vec::new();
    }
    let mut schema = (*tables[0].schema).clone();
    schema.columns = tables
        .iter()
        .flat_map(|table| {
            table.schema.columns.iter().map(|column| {
                let mut result = column.clone();
                if let Some(info) =
                    crate::engine::expr_program::resolve_column_collation_id(&table.schema, column)
                        .and_then(crate::charset::resolve_collation_id)
                {
                    result.charset = Some(info.charset.into());
                    result.collation = Some(info.name.into());
                }
                result
            })
        })
        .enumerate()
        .map(|(index, mut column)| {
            column.name = format!("__charset_column_{index}");
            column
        })
        .collect();
    let mut binder = Binder {
        tables,
        schema,
        checks: Vec::new(),
    };
    crate::parser::visit::visit_select(&mut binder, select);
    binder.checks
}
