//! Factor a finite-domain anti join over a positional text update. Bind
//! bounded, position-dependent expressions once, then expand surviving rows.

use super::{cte_spill_threshold_bytes, lookup_cte, packed_rows::PackedRows};
use crate::charset::{self, CollationInfo};
use crate::engine::api::{CteResult, StatementWarningSink};
use crate::engine::executor::mem_budget::ScopedCharge;
use crate::engine::executor::memory_footprint::AllocatedBytes;
use crate::engine::expr_program::{EvalScratch, ExprCompiler, InputColumn, InputSchema};
use crate::parser::{BinaryOp, Expr, JoinType, Literal, Select, SelectItem, TableRef};
use crate::planner::PhysicalPlan;
use crate::types::{value_str, Column, ColumnType, QueryError, Value};
use std::{cmp::Ordering, path::Path};

const MAX_TEXT_BYTES: usize = 512;
const MAX_INPUT_ROWS: usize = u64::BITS as usize;
const MAX_INPUT_BYTES: usize = 256 * 1024;
const MAX_BOUND_EVALUATIONS: usize = 64 * 1024;

#[derive(Clone, Copy)]
struct Source<'a> {
    table: &'a TableRef,
    columns: &'a [Column],
}

impl<'a> Source<'a> {
    fn qualifier(self) -> &'a str {
        self.table.alias.as_deref().unwrap_or(&self.table.name)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Field(usize, usize);

fn identifier(expr: &Expr) -> Option<(Option<&str>, &str)> {
    match expr {
        Expr::Identifier(name) => Some((None, name)),
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => Some((Some(&parts[0]), &parts[1])),
        _ => None,
    }
}

fn resolve(expr: &Expr, sources: &[Source<'_>]) -> Option<Field> {
    let (qualifier, name) = identifier(expr)?;
    let mut found = None;
    // An inner column (or an explicitly shadowing inner alias) wins.
    for (index, source) in sources.iter().copied().enumerate().rev() {
        if qualifier.is_some_and(|qualifier| !qualifier.eq_ignore_ascii_case(source.qualifier())) {
            continue;
        }
        if sources.len() == 3 && index == 2 {
            let mut matches = source
                .columns
                .iter()
                .enumerate()
                .filter(|(_, column)| column.name.eq_ignore_ascii_case(name));
            return match matches.next() {
                Some((column, _)) if matches.next().is_none() => Some(Field(index, column)),
                Some(_) => None,
                None if qualifier.is_some() => None,
                None => resolve(expr, &sources[..2]),
            };
        }
        for (column, descriptor) in source.columns.iter().enumerate() {
            if descriptor.name.eq_ignore_ascii_case(name)
                && found.replace(Field(index, column)).is_some()
            {
                return None;
            }
        }
    }
    found
}

fn function<'a>(expr: &'a Expr, names: &[&str]) -> Option<&'a [Expr]> {
    let Expr::Function {
        name,
        args,
        distinct: false,
    } = expr
    else {
        return None;
    };
    names
        .iter()
        .any(|n| name.eq_ignore_ascii_case(n))
        .then_some(args)
}

fn substring(expr: &Expr) -> Option<&[Expr]> {
    function(expr, &["SUBSTR", "SUBSTRING", "MID"])
}

fn binary(expr: &Expr, wanted: BinaryOp) -> Option<(&Expr, &Expr)> {
    let Expr::Binary { left, op, right } = expr else {
        return None;
    };
    (*op == wanted).then_some((left, right))
}

fn integer(expr: &Expr) -> Option<i64> {
    match expr {
        Expr::Literal(Literal::Int(n)) | Expr::BoundValue(Value::Int(n)) => Some(*n),
        _ => None,
    }
}

fn literal_text(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Literal(Literal::String(text)) => Some(text),
        Expr::BoundValue(value) => value_str(value),
        _ => None,
    }
}

fn plain_table(table: &TableRef) -> bool {
    table.generate_series.is_none()
        && table.system_time.is_none()
        && table.sample.is_none()
        && table.index_hints.is_empty()
        && table.partitions.is_empty()
        && table.column_aliases.is_empty()
}

fn plain_select(select: &Select) -> bool {
    // Express the supported clauses positively, including defaults for any
    // newly introduced clauses that might affect execution or diagnostics.
    let mut rest = select.clone();
    rest.projection.clear();
    rest.table = None;
    rest.from.clear();
    rest.joins.clear();
    rest.selection = None;
    rest == Select::default()
}

fn projection_expr(item: &SelectItem) -> Option<&Expr> {
    match item {
        SelectItem::Expr { expr, .. } => Some(expr),
        _ => None,
    }
}

fn signed_integer(column: &Column) -> bool {
    use crate::mysql::protocol::{ENUM_FLAG, SET_FLAG, UNSIGNED_FLAG};
    matches!(
        column.column_type,
        ColumnType::Tiny
            | ColumnType::Short
            | ColumnType::MediumInt
            | ColumnType::Long
            | ColumnType::LongLong
    ) && column.source.flags & (ENUM_FLAG | SET_FLAG | UNSIGNED_FLAG) == 0
        && !column.source.dynamic_parameter
}

fn bounded_input(result: &CteResult) -> bool {
    if result.spill.is_some()
        || result.nrows() > MAX_INPUT_ROWS
        || result.columns.len() > 16
        || !result
            .columns
            .iter()
            .all(|column| signed_integer(column) || column.column_type == ColumnType::VarString)
    {
        return false;
    }
    // VALUES can publish a generic VARCHAR width even for one-byte cells.
    // Bound the actual copied input instead of the wire metadata.
    let bytes = result.store.resident_memory_bytes().or_else(|| {
        result.store.row_major_rows().map(|rows| {
            rows.iter()
                .map(AllocatedBytes::allocated_bytes)
                .sum::<usize>()
        })
    });
    bytes.is_some_and(|bytes| bytes <= MAX_INPUT_BYTES)
}

fn comparison(op: BinaryOp, left: i64, right: i64) -> bool {
    match op {
        BinaryOp::Eq | BinaryOp::NullSafeEq => left == right,
        BinaryOp::NotEq => left != right,
        BinaryOp::Lt => left < right,
        BinaryOp::LtEq => left <= right,
        BinaryOp::Gt => left > right,
        BinaryOp::GtEq => left >= right,
        _ => unreachable!("bound positional comparison"),
    }
}

struct OutputFilter {
    op: BinaryOp,
    value: i64,
    literal_first: bool,
}

impl OutputFilter {
    fn bind(select: &Select, source: Source<'_>, position: usize) -> Option<Self> {
        if !plain_select(select) || !select.joins.is_empty() || !plain_table(source.table) {
            return None;
        }
        for item in &select.projection {
            match item {
                SelectItem::Wildcard => {}
                SelectItem::QualifiedWildcard(name)
                    if name.eq_ignore_ascii_case(source.qualifier()) => {}
                SelectItem::Expr { expr, .. } if resolve(expr, &[source]).is_some() => {}
                _ => return None,
            }
        }
        let Expr::Binary { left, op, right } = select.selection.as_ref()? else {
            return None;
        };
        if !crate::parser::boolean::is_comparison!(*op) {
            return None;
        }
        let (value, literal_first) = if resolve(left, &[source]) == Some(Field(0, position)) {
            (integer(right)?, false)
        } else if resolve(right, &[source]) == Some(Field(0, position)) {
            (integer(left)?, true)
        } else {
            return None;
        };
        Some(Self {
            op: *op,
            value,
            literal_first,
        })
    }

    fn keeps(&self, position: i64) -> bool {
        if self.literal_first {
            comparison(self.op, self.value, position)
        } else {
            comparison(self.op, position, self.value)
        }
    }
}

/// Bind only arithmetic of the state position and inner row. Rebind references
/// to unique slots so a subquery's local names keep their lexical precedence.
fn bind_extent(expr: &Expr, sources: &[Source<'_>], position: usize) -> Option<Expr> {
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
            let Field(table, column) = resolve(expr, sources)?;
            if table == 0 && column == position {
                Some(Expr::Identifier("p".into()))
            } else if table == 2 && signed_integer(&sources[table].columns[column]) {
                Some(Expr::Identifier(format!("r{column}")))
            } else {
                None
            }
        }
        Expr::Literal(Literal::Int(_) | Literal::UInt(_) | Literal::Decimal(_))
        | Expr::BoundValue(
            Value::Int(_) | Value::UInt(_) | Value::DecimalCompact(..) | Value::Decimal128(..),
        ) => Some(expr.clone()),
        Expr::Binary { left, op, right }
            if matches!(
                op,
                BinaryOp::Add
                    | BinaryOp::Sub
                    | BinaryOp::Mul
                    | BinaryOp::Div
                    | BinaryOp::Mod
                    | BinaryOp::IntDiv
            ) =>
        {
            Some(Expr::Binary {
                left: Box::new(bind_extent(left, sources, position)?),
                op: *op,
                right: Box::new(bind_extent(right, sources, position)?),
            })
        }
        Expr::Function {
            name,
            args,
            distinct: false,
        } if args.len() == 1
            && ["FLOOR", "CEIL", "CEILING"]
                .iter()
                .any(|n| name.eq_ignore_ascii_case(n)) =>
        {
            Some(Expr::Function {
                name: name.clone(),
                args: vec![bind_extent(&args[0], sources, position)?],
                distinct: false,
            })
        }
        _ => None,
    }
}

struct BoundStep {
    text: usize,
    position: usize,
    marker: u8,
    collation: &'static CollationInfo,
    domain: Vec<u8>,
    inner_rows: Vec<Vec<Value>>,
    extents: Vec<crate::engine::expr_program::ExprProgram>,
    domain_first: bool,
}

fn scan<'a>(plan: &'a PhysicalPlan, table: &TableRef) -> Option<&'a Option<Expr>> {
    match plan {
        PhysicalPlan::CteScan {
            name,
            alias,
            filter,
            ..
        } if name.eq_ignore_ascii_case(&table.name) && alias == &table.alias => Some(filter),
        _ => None,
    }
}

fn find_domain_order(
    plan: &PhysicalPlan,
    state: &TableRef,
    domain: &TableRef,
    inner: &TableRef,
) -> Option<bool> {
    let PhysicalPlan::Projection {
        input,
        distinct: false,
        ..
    } = plan
    else {
        return None;
    };
    let PhysicalPlan::NestedLoopJoin {
        left,
        right,
        join_type: JoinType::Anti,
        condition: Some(_),
        ..
    } = input.as_ref()
    else {
        return None;
    };
    if scan(right, inner)?.is_some() {
        return None;
    }
    let PhysicalPlan::NestedLoopJoin {
        left,
        right,
        join_type: JoinType::Inner | JoinType::Cross,
        condition: None,
        ..
    } = left.as_ref()
    else {
        return None;
    };
    if scan(left, domain).is_some_and(Option::is_none) && scan(right, state).is_some() {
        Some(true)
    } else if scan(right, domain).is_some_and(Option::is_none) && scan(left, state).is_some() {
        Some(false)
    } else {
        None
    }
}

impl BoundStep {
    fn bind(
        cte_name: &str,
        columns: &[Column],
        step: &Select,
        plan: &PhysicalPlan,
    ) -> Option<Self> {
        if !plain_select(step) || columns.len() != 2 {
            return None;
        }
        let (first, second) = match (step.from.as_slice(), step.joins.as_slice()) {
            ([first, second], []) => (first, second),
            ([first], [join])
                if matches!(join.join_type, JoinType::Cross | JoinType::Inner)
                    && join.condition.is_none()
                    && join.derived.is_none()
                    && !join.natural
                    && join.using_columns.is_empty()
                    && !join.lateral
                    && !join.straight =>
            {
                (first, &join.table)
            }
            _ => return None,
        };
        let (state, domain) = if first.name.eq_ignore_ascii_case(cte_name) {
            (first, second)
        } else if second.name.eq_ignore_ascii_case(cte_name) {
            (second, first)
        } else {
            return None;
        };
        if !plain_table(state) || !plain_table(domain) || domain.name.eq_ignore_ascii_case(cte_name)
        {
            return None;
        }
        let domain_result = lookup_cte(&domain.name)?;
        if !bounded_input(&domain_result) {
            return None;
        }
        let outer = [
            Source {
                table: state,
                columns,
            },
            Source {
                table: domain,
                columns: &domain_result.columns,
            },
        ];
        if outer[0]
            .qualifier()
            .eq_ignore_ascii_case(outer[1].qualifier())
        {
            return None;
        }

        let [first, second] = step.projection.as_slice() else {
            return None;
        };
        let (first, second) = (projection_expr(first)?, projection_expr(second)?);
        let (text, position, replace, next) = if function(first, &["CONCAT"]).is_some() {
            (0, 1, first, second)
        } else {
            (1, 0, second, first)
        };
        let [prefix, value, suffix] = function(replace, &["CONCAT"])? else {
            return None;
        };
        let [search, needle] = function(next, &["INSTR"])? else {
            return None;
        };
        if search != replace {
            return None;
        }
        let [marker] = literal_text(needle)?.as_bytes() else {
            return None;
        };
        if !marker.is_ascii_graphic() {
            return None;
        }
        let [prefix_text, start, len] = substring(prefix)? else {
            return None;
        };
        let [suffix_text, offset] = substring(suffix)? else {
            return None;
        };
        let (before, one_before) = binary(len, BinaryOp::Sub)?;
        let (after, one_after) = binary(offset, BinaryOp::Add)?;
        let Field(1, value_index) = resolve(value, &outer)? else {
            return None;
        };
        if resolve(prefix_text, &outer) != Some(Field(0, text))
            || resolve(suffix_text, &outer) != Some(Field(0, text))
            || resolve(before, &outer) != Some(Field(0, position))
            || resolve(after, &outer) != Some(Field(0, position))
            || [start, one_before, one_after]
                .into_iter()
                .any(|e| integer(e) != Some(1))
            || !signed_integer(&columns[position])
        {
            return None;
        }

        // The concatenation, search and equality use the same text domain.
        // Admit the ASCII byte lane of the default search and binary UTF-8
        // collations. Unicode data and other collation searches use SQL.
        let key = &domain_result.columns[value_index];
        let collation_id = crate::engine::expr::connection_collation_id();
        let collation = charset::resolve_collation_id(collation_id)?;
        let ordinary_text = |column: &Column| {
            column.column_type == ColumnType::VarString
                && column.source.collation_id.unwrap_or(collation_id) == collation_id
                && column.source.flags
                    & (crate::mysql::protocol::ENUM_FLAG | crate::mysql::protocol::SET_FLAG)
                    == 0
                && !column.source.dynamic_parameter
        };
        if !ordinary_text(&columns[text])
            || !ordinary_text(key)
            || collation.charset != "utf8mb4"
            || (!collation.binary && collation.id != charset::default_collation_info().id)
        {
            return None;
        }

        let mut conjuncts = Vec::new();
        crate::parser::boolean::collect_expr_conjuncts(step.selection.as_ref()?, &mut conjuncts);
        let [a, b] = conjuncts.as_slice() else {
            return None;
        };
        let (active, exists) = if matches!(a, Expr::Exists { .. }) {
            (*b, *a)
        } else {
            (*a, *b)
        };
        let (pos, zero) = binary(active, BinaryOp::Gt)?;
        if resolve(pos, &outer) != Some(Field(0, position)) || integer(zero) != Some(0) {
            return None;
        }
        let Expr::Exists {
            subquery,
            negated: true,
        } = exists
        else {
            return None;
        };
        let [inner] = subquery.from.as_slice() else {
            return None;
        };
        if !plain_select(subquery)
            || !subquery.joins.is_empty()
            || !plain_table(inner)
            || inner.name.eq_ignore_ascii_case(cte_name)
            || !subquery.projection.iter().all(|item| {
                matches!(
                    item,
                    SelectItem::Wildcard
                        | SelectItem::Expr {
                            expr: Expr::Literal(_) | Expr::BoundValue(_),
                            ..
                        }
                )
            })
        {
            return None;
        }
        let inner_result = lookup_cte(&inner.name)?;
        if !bounded_input(&inner_result) {
            return None;
        }
        let domain_first = find_domain_order(plan, state, domain, inner)?;
        let sources = [
            outer[0],
            outer[1],
            Source {
                table: inner,
                columns: &inner_result.columns,
            },
        ];
        if outer.iter().any(|source| {
            source
                .qualifier()
                .eq_ignore_ascii_case(sources[2].qualifier())
        }) {
            return None;
        }

        let mut disjuncts = Vec::new();
        crate::parser::boolean::collect_expr_disjuncts(
            subquery.selection.as_ref()?,
            &mut disjuncts,
        );
        if disjuncts.len() > MAX_INPUT_ROWS {
            return None;
        }
        let mut inputs = Vec::with_capacity(1 + inner_result.columns.len());
        let mut bound_types = Vec::with_capacity(inputs.capacity());
        for (name, column) in std::iter::once(("p".into(), &columns[position])).chain(
            inner_result
                .columns
                .iter()
                .enumerate()
                .map(|(index, column)| (format!("r{index}"), column)),
        ) {
            inputs.push(InputColumn {
                table: String::new(),
                alias: None,
                name,
                column_type: column.column_type,
                unsigned: column.source.flags & crate::mysql::protocol::UNSIGNED_FLAG != 0,
                collation_id: column.source.collation_id,
            });
            bound_types.push(crate::engine::expr_type::ExprType::from_column_type(
                column.column_type,
                &column.source,
            ));
        }
        let schema = InputSchema::new_with_bound_types_and_stored_decimals(inputs, bound_types, []);
        let mut extents = Vec::with_capacity(disjuncts.len());
        for expr in disjuncts {
            let (left, right) = binary(expr, BinaryOp::Eq)?;
            let expression = if resolve(left, &sources) == Some(Field(1, value_index)) {
                right
            } else if resolve(right, &sources) == Some(Field(1, value_index)) {
                left
            } else {
                return None;
            };
            let [input, extent, len] = substring(expression)? else {
                return None;
            };
            if resolve(input, &sources) != Some(Field(0, text)) || integer(len) != Some(1) {
                return None;
            }
            let program =
                ExprCompiler::compile(&bind_extent(extent, &sources, position)?, &schema).ok()?;
            if program.capability().legacy_escape {
                return None;
            }
            extents.push(program);
        }

        let mut values = Vec::with_capacity(domain_result.nrows());
        for index in 0..domain_result.nrows() {
            let row = domain_result.store.copy_row(index).ok()??;
            let [byte] = value_str(row.get(value_index)?)?.as_bytes() else {
                return None;
            };
            if !byte.is_ascii_graphic() || marker_matches(*marker, *byte, collation) {
                return None;
            }
            values.push(*byte);
        }
        let mut inner_rows = Vec::with_capacity(inner_result.nrows());
        for index in 0..inner_result.nrows() {
            let row = inner_result.store.copy_row(index).ok()??;
            if row
                .iter()
                .zip(&inner_result.columns)
                .any(|(value, column)| {
                    signed_integer(column) && !matches!(value, Value::Int(_) | Value::Null)
                })
            {
                return None;
            }
            inner_rows.push(row);
        }
        Some(Self {
            text,
            position,
            marker: *marker,
            collation,
            domain: values,
            inner_rows,
            extents,
            domain_first,
        })
    }
}

fn marker_matches(marker: u8, byte: u8, collation: &CollationInfo) -> bool {
    if collation.binary || !charset::default_collation_is_ci() {
        marker == byte
    } else {
        marker.eq_ignore_ascii_case(&byte)
    }
}

struct PositionProbe {
    offsets: Vec<usize>,
    has_empty: bool,
}

impl BoundStep {
    fn prepare_positions(&self, positions: &[usize], width: usize) -> Option<Vec<PositionProbe>> {
        if positions
            .len()
            .saturating_mul(self.inner_rows.len())
            .saturating_mul(self.extents.len())
            > MAX_BOUND_EVALUATIONS
        {
            return None;
        }
        let sink = StatementWarningSink::default();
        let probes = crate::engine::api::with_statement_warning_sink(sink.clone(), || {
            let mut scratch = EvalScratch::default();
            let mut probes = Vec::with_capacity(positions.len());
            for &position in positions {
                let mut offsets = Vec::new();
                let mut has_empty = false;
                for inner in &self.inner_rows {
                    let mut row = Vec::with_capacity(inner.len() + 1);
                    row.push(Value::Int(position as i64 + 1));
                    row.extend_from_slice(inner);
                    for extent in &self.extents {
                        let value = extent.eval_source(&row.as_slice(), &mut scratch).ok()?;
                        if !matches!(value, Value::Null) {
                            let start = crate::engine::expr::string_extent_arg(&value);
                            let (offset, len) = crate::engine::expr::mysql_substring_byte_bounds(
                                width,
                                start,
                                Some(1),
                            );
                            if len == 0 {
                                has_empty = true;
                            } else {
                                offsets.push(offset);
                            }
                        }
                    }
                }
                offsets.sort_unstable();
                offsets.dedup();
                probes.push(PositionProbe { offsets, has_empty });
            }
            Some(probes)
        });
        let clean = sink.lock().total_len() == 0;
        clean.then_some(probes).flatten()
    }

    fn equal_mask(&self, text: &str) -> u64 {
        self.domain
            .iter()
            .enumerate()
            .fold(0, |mask, (index, &byte)| {
                let bytes = [byte];
                let value = std::str::from_utf8(&bytes).expect("ASCII domain");
                if charset::compare_strings_for_info(self.collation, value, text) == Ordering::Equal
                {
                    mask | (1 << index)
                } else {
                    mask
                }
            })
    }
}

fn reserve<T>(values: &mut Vec<T>, needed: usize, charge: &mut ScopedCharge, cap: usize) -> bool {
    let additional = needed.saturating_sub(values.capacity());
    additional == 0
        || (charge.add_within(additional.saturating_mul(std::mem::size_of::<T>()), cap)
            && values.try_reserve_exact(needed - values.len()).is_ok())
}

#[cfg(test)]
pub(in crate::engine::executor) static BITMAP_STEPS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

pub(super) struct BitmapResult {
    pub(super) output: CteResult,
    pub(super) visited: u64,
}

struct BitmapWalk<'a> {
    cte_name: &'a str,
    step: &'a BoundStep,
    positions: &'a [usize],
    probes: &'a [PositionProbe],
    equal: &'a [u64; 128],
    all: u64,
    empty: u64,
    output: &'a OutputFilter,
    depth_limit: u32,
}

impl BitmapWalk<'_> {
    fn candidates(&self, depth: usize, text: &[u8]) -> u64 {
        let probe = &self.probes[depth];
        let mut keep = if probe.has_empty {
            self.all & !self.empty
        } else {
            self.all
        };
        for &other in &probe.offsets {
            keep &= !self.equal[text[other] as usize];
        }
        keep
    }

    fn check_depth(&self, depth: usize) -> Result<(), QueryError> {
        if depth >= self.depth_limit as usize {
            return Err(
                crate::error::catalog::ER_CTE_MAX_RECURSION_DEPTH.error(format!(
                    "recursive CTE '{}' exceeded cte_max_recursion_depth ({})",
                    self.cte_name, self.depth_limit
                )),
            );
        }
        Ok(())
    }

    fn append(
        &self,
        history: &mut PackedRows,
        text: &[u8],
        position: i64,
    ) -> Result<(), QueryError> {
        let mut row = vec![Value::Null; 2];
        row[self.step.text] =
            Value::String(std::str::from_utf8(text).expect("ASCII delta").to_owned());
        row[self.step.position] = Value::Int(position);
        history.push(row)
    }

    /// Continue the admitted frontier instead of discarding it and restarting
    /// the ordinary join graph. Each frame holds only the remaining domain
    /// mask; one text buffer is updated and restored while backtracking.
    /// Output has no ORDER BY, so only its bag of rows is observable.
    fn descend(
        &self,
        current: &mut [u8],
        width: usize,
        start: usize,
        history: &mut PackedRows,
        visited: &mut u64,
    ) -> Result<(), QueryError> {
        let mut progress =
            crate::engine::cancel::enter_work("recursive_cte", "states_expanded", None);
        let mut expanded = 0u64;
        let mut remaining = [0u64; MAX_TEXT_BYTES];
        let mut original = [0u8; MAX_TEXT_BYTES];
        for text in current.chunks_exact_mut(width) {
            crate::engine::cancel::check_cancelled()?;
            original[..width].copy_from_slice(text);
            let mut depth = start;
            remaining[depth] = self.candidates(depth, text);
            loop {
                if remaining[depth] == 0 {
                    text[self.positions[depth]] = original[self.positions[depth]];
                    if depth == start {
                        break;
                    }
                    depth -= 1;
                    continue;
                }
                // Poll every descendant: this also bounds cancellation when
                // there are no output rows or the search is very deep.
                crate::engine::cancel::check_cancelled()?;
                let candidate = remaining[depth].trailing_zeros() as usize;
                remaining[depth] &= remaining[depth] - 1;
                text[self.positions[depth]] = self.step.domain[candidate];
                let child = depth + 1;
                *visited = visited.saturating_add(1);
                expanded += 1;
                if expanded == 1024 {
                    if let Some(progress) = progress.as_mut() {
                        progress.advance(expanded);
                    }
                    expanded = 0;
                }
                let position = self.positions.get(child).map_or(0, |p| *p as i64 + 1);
                if self.output.keeps(position) {
                    self.append(history, text, position)?;
                }
                self.check_depth(child)?;
                if child < self.positions.len() {
                    depth = child;
                    remaining[depth] = self.candidates(depth, text);
                }
            }
        }
        if let Some(progress) = progress.as_mut() {
            progress.advance(expanded);
        }
        Ok(())
    }
}

pub(super) fn try_execute(
    cte_name: &str,
    step: &Select,
    plan: &PhysicalPlan,
    anchor: &CteResult,
    consumer: &Select,
    depth_limit: u32,
    data_dir: &Path,
) -> Result<Option<BitmapResult>, QueryError> {
    if anchor.nrows() == 0 || !bounded_input(anchor) {
        return Ok(None);
    }
    let [table] = consumer.from.as_slice() else {
        return Ok(None);
    };
    let warnings = StatementWarningSink::default();
    let bound = crate::engine::api::with_statement_warning_sink(warnings.clone(), || {
        BoundStep::bind(cte_name, &anchor.columns, step, plan)
    });
    if warnings.lock().total_len() != 0 {
        return Ok(None);
    }
    let Some(step) = bound else {
        return Ok(None);
    };
    let Some(output) = OutputFilter::bind(
        consumer,
        Source {
            table,
            columns: &anchor.columns,
        },
        step.position,
    ) else {
        return Ok(None);
    };

    let mut width = 0;
    let mut positions = Vec::new();
    let mut charge = ScopedCharge::new(0);
    let cap = charge.remaining().min(cte_spill_threshold_bytes());
    let mut current = Vec::<u8>::new();
    for index in 0..anchor.nrows() {
        let Some(row) = anchor.store.copy_row(index)? else {
            return Ok(None);
        };
        let Some(text) = value_str(&row[step.text]) else {
            return Ok(None);
        };
        if text.is_empty()
            || text.len() > MAX_TEXT_BYTES
            || !text.as_bytes().iter().all(u8::is_ascii_graphic)
        {
            return Ok(None);
        }
        let markers = text.bytes().enumerate().filter_map(|(index, byte)| {
            marker_matches(step.marker, byte, step.collation).then_some(index)
        });
        if index == 0 {
            width = text.len();
            positions.extend(markers);
        } else if text.len() != width || !markers.eq(positions.iter().copied()) {
            return Ok(None);
        }
        let first = positions.first().map_or(0, |p| *p as i64 + 1);
        if !matches!(row[step.position], Value::Int(p) if p == first)
            || !reserve(&mut current, width * anchor.nrows(), &mut charge, cap)
        {
            return Ok(None);
        }
        current.extend_from_slice(text.as_bytes());
    }
    // This is the same width check applied by recursive VARCHAR assignment.
    let charset_width =
        charset::resolve_charset(step.collation.charset).map_or(1, |c| u32::from(c.max_len));
    if anchor.columns[step.text]
        .source
        .length
        .is_some_and(|len| width > (len / charset_width) as usize)
        || (anchor.columns[step.position].column_type == ColumnType::Tiny
            && width > i8::MAX as usize)
        || width as u64 > crate::engine::sysvar::builtin::connection::max_allowed_packet_bytes()
    {
        return Ok(None);
    }
    let Some(probes) = step.prepare_positions(&positions, width) else {
        return Ok(None);
    };
    crate::engine::cancel::check_cancelled()?;

    let mut history = PackedRows::new(anchor.columns.clone(), data_dir.to_path_buf());
    let all = u64::MAX
        .checked_shr((u64::BITS as usize - step.domain.len()) as u32)
        .unwrap_or(0);
    let empty = step.equal_mask("");
    let mut equal = [0u64; 128];
    for byte in b'!'..=b'~' {
        let bytes = [byte];
        equal[byte as usize] = step.equal_mask(std::str::from_utf8(&bytes).expect("ASCII input"));
    }
    let walk = BitmapWalk {
        cte_name,
        step: &step,
        positions: &positions,
        probes: &probes,
        equal: &equal,
        all,
        empty,
        output: &output,
        depth_limit,
    };
    let mut next = Vec::<u8>::new();
    let mut masks = Vec::<u64>::new();
    let mut visited = 0u64;
    let mut progress = crate::engine::cancel::enter_work("recursive_cte", "iterations", None);
    for depth in 0..=positions.len() {
        if current.is_empty() {
            break;
        }
        crate::engine::cancel::check_cancelled()?;
        visited = visited.saturating_add((current.len() / width) as u64);
        let position = positions.get(depth).map_or(0, |p| *p as i64 + 1);
        if output.keeps(position) {
            for (index, text) in current.chunks_exact(width).enumerate() {
                if index & 1023 == 0 {
                    crate::engine::cancel::check_cancelled()?;
                }
                walk.append(&mut history, text, position)?;
            }
        }
        walk.check_depth(depth)?;
        if probes.get(depth).is_none() {
            break;
        }
        let offset = positions[depth];
        let rows = current.len() / width;
        let mut admitted = reserve(&mut masks, rows, &mut charge, cap);
        let mut survivors = 0usize;
        if admitted {
            for (index, text) in current.chunks_exact(width).enumerate() {
                if index & 1023 == 0 {
                    crate::engine::cancel::check_cancelled()?;
                }
                let keep = walk.candidates(depth, text);
                masks.push(keep);
                survivors += keep.count_ones() as usize;
            }
            admitted = reserve(&mut next, survivors.saturating_mul(width), &mut charge, cap);
        }
        if !admitted {
            let released = masks.capacity() * std::mem::size_of::<u64>() + next.capacity();
            drop(masks);
            drop(next);
            charge.release_bytes(released);
            walk.descend(&mut current, width, depth, &mut history, &mut visited)?;
            break;
        }

        let mut emit = |text: &[u8], byte| {
            let start = next.len();
            next.extend_from_slice(text);
            next[start + offset] = byte;
        };
        if step.domain_first {
            for (index, &byte) in step.domain.iter().enumerate() {
                crate::engine::cancel::check_cancelled()?;
                let bit = 1 << index;
                for (row, (text, mask)) in current.chunks_exact(width).zip(&masks).enumerate() {
                    if row & 1023 == 0 {
                        crate::engine::cancel::check_cancelled()?;
                    }
                    if mask & bit != 0 {
                        emit(text, byte);
                    }
                }
            }
        } else {
            for (index, (text, &keep)) in current.chunks_exact(width).zip(&masks).enumerate() {
                if index & 1023 == 0 {
                    crate::engine::cancel::check_cancelled()?;
                }
                let mut keep = keep;
                while keep != 0 {
                    let candidate = keep.trailing_zeros() as usize;
                    keep &= keep - 1;
                    emit(text, step.domain[candidate]);
                }
            }
        }
        masks.clear();
        current.clear();
        std::mem::swap(&mut current, &mut next);
        if let Some(progress) = progress.as_mut() {
            progress.advance(1);
        }
    }
    #[cfg(test)]
    BITMAP_STEPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    Ok(Some(BitmapResult {
        output: history.finish()?,
        visited,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn continuation_preserves_duplicates_markers_depth_and_cancellation() {
        let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
        let step = BoundStep {
            text: 1,
            position: 0,
            marker: b'x',
            collation: charset::default_collation_info(),
            domain: vec![b'a', b'b', b'a'],
            inner_rows: Vec::new(),
            extents: Vec::new(),
            domain_first: true,
        };
        let probes: Vec<_> = [vec![], vec![0], vec![1]]
            .into_iter()
            .map(|offsets| PositionProbe {
                offsets,
                has_empty: false,
            })
            .collect();
        let mut equal = [0; 128];
        equal[b'a' as usize] = 5;
        equal[b'b' as usize] = 2;
        let output = OutputFilter {
            op: BinaryOp::GtEq,
            value: 0,
            literal_first: false,
        };
        let mut walk = BitmapWalk {
            cte_name: "trail",
            step: &step,
            positions: &[0, 1, 2],
            probes: &probes,
            equal: &equal,
            all: 7,
            empty: 0,
            output: &output,
            depth_limit: 4,
        };
        let columns = vec![
            Column {
                name: "pos".into(),
                column_type: ColumnType::LongLong,
                ..Default::default()
            },
            Column {
                name: "txt".into(),
                column_type: ColumnType::VarString,
                ..Default::default()
            },
        ];
        let history = || PackedRows::new(columns.clone(), dir.path().to_path_buf());
        let mut rows = history();
        let mut text = *b"XxX!";
        let mut visited = 1;
        walk.descend(&mut text, 4, 0, &mut rows, &mut visited)
            .unwrap();
        assert_eq!(&text, b"XxX!");
        assert_eq!(visited, 14);
        let result = rows.finish().unwrap();
        assert_eq!(result.nrows(), 13);
        let mut actual: Vec<_> = (0..result.nrows())
            .map(|i| {
                let row = result.store.copy_row(i).unwrap().unwrap();
                (row[0].to_display_string(), row[1].to_display_string())
            })
            .collect();
        actual.sort_unstable();
        let mut expected: Vec<_> = [
            ("2", "axX!", 2),
            ("2", "bxX!", 1),
            ("3", "abX!", 2),
            ("3", "baX!", 2),
            ("0", "aba!", 4),
            ("0", "bab!", 2),
        ]
        .into_iter()
        .flat_map(|(p, s, n)| std::iter::repeat_n((p.to_owned(), s.to_owned()), n))
        .collect();
        expected.sort_unstable();
        assert_eq!(actual, expected);

        walk.depth_limit = 3;
        let error = walk
            .descend(&mut text, 4, 0, &mut history(), &mut 1)
            .unwrap_err();
        assert!(error.is(crate::error::catalog::ER_CTE_MAX_RECURSION_DEPTH));
        let token = crate::engine::cancel::QueryCancelToken::noop();
        token.cancel_local();
        let _scope = crate::engine::cancel::enter(token);
        let error = walk
            .descend(&mut text, 4, 0, &mut history(), &mut 1)
            .unwrap_err();
        assert_eq!(error.code(), 1317);
    }
}
