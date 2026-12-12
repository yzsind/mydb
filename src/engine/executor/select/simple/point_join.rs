//! Projection over two exact primary-key probes. The planner still chooses
//! the access paths and proves that the leaf predicates are fully covered.
use super::*;
use crate::engine::cache::ProjectedPointLookupOperator;
use crate::planner::BuildSide;

#[derive(Debug)]
pub struct ProjectedPointJoin {
    left: ProjectedPointLookupOperator,
    right: ProjectedPointLookupOperator,
    build_side: BuildSide,
    equal: Vec<(usize, usize)>,
    output: Vec<Side>,
    columns: Arc<[Column]>,
}

#[derive(Debug)]
enum Side {
    Left(usize),
    Right(usize),
}

struct Probe<'a> {
    table: &'a PlanTable,
    index: &'a IndexSchema,
    key: &'a IndexKey,
    projection: Vec<usize>,
}

impl<'a> Probe<'a> {
    fn new(plan: &'a PhysicalPlan) -> Option<Self> {
        let PhysicalPlan::IndexLookup {
            table,
            index,
            key,
            filter,
            exact: true,
            covering: false,
            ..
        } = plan
        else {
            return None;
        };
        if !index.primary
            || index.columns.len() != key.0.len()
            || !index.included_columns.is_empty()
            || table.schema.is_partitioned()
            || table.schema.row_security.enabled
            || table.sample.is_some()
            || table.system_time.is_some()
            || table.schema.system
            || filter.as_ref().is_some_and(|expr| {
                !index_access_covers_all_conjuncts(&table.schema, index, expr, key)
            })
        {
            return None;
        }
        Some(Self {
            table,
            index,
            key,
            projection: Vec::new(),
        })
    }

    fn column(&self, expr: &Expr) -> Option<usize> {
        let name = match expr {
            Expr::Identifier(name) => name,
            Expr::CompoundIdentifier(parts)
                if parts.len() == 2
                    && self
                        .table
                        .alias
                        .as_ref()
                        .unwrap_or(&self.table.schema.name)
                        .eq_ignore_ascii_case(&parts[0]) =>
            {
                &parts[1]
            }
            _ => return None,
        };
        self.table.schema.column_index(name).ok()
    }

    fn slot(&mut self, column: usize) -> Option<usize> {
        if self.table.schema.columns[column].generated_expr.is_some() {
            return None;
        }
        if let Some(slot) = self.projection.iter().position(|&x| x == column) {
            return Some(slot);
        }
        self.projection.push(column);
        Some(self.projection.len() - 1)
    }

    fn finish(self) -> Option<ProjectedPointLookupOperator> {
        let point = compile_point_projection(
            self.table,
            self.index,
            self.key,
            &self.projection,
            Arc::from([]),
        );
        // This also rules out functional keys and generated key columns.
        point.key_slots.as_ref()?;
        Some(point)
    }
}

pub(crate) fn compile(stmt: &Select, plan: &PhysicalPlan) -> Option<ProjectedPointJoin> {
    let [join] = stmt.joins.as_slice() else {
        return None;
    };
    if stmt.from.len() != 1
        || stmt.derived.is_some()
        || stmt.for_update
        || !stmt.group_by.is_empty()
        || stmt.having.is_some()
        || !stmt.order_by.is_empty()
        || stmt.distinct
        || stmt.sql_calc_found_rows
        || stmt.limit.is_some()
        || stmt.offset.is_some()
        || join.derived.is_some()
        || !join.using_columns.is_empty()
        || join.natural
        || join.join_type != crate::parser::JoinType::Inner
    {
        return None;
    }
    let root = match plan {
        PhysicalPlan::Projection {
            input,
            distinct: false,
            ..
        } => input.as_ref(),
        _ => plan,
    };
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type: crate::parser::JoinType::Inner,
        left_keys,
        right_keys,
        null_safe,
        build_side,
        residual: None,
        ..
    } = root
    else {
        return None;
    };
    if left_keys.is_empty() || left_keys.len() != right_keys.len() || null_safe.iter().any(|&x| x) {
        return None;
    }
    let mut left = Probe::new(left)?;
    let mut right = Probe::new(right)?;
    let mut equal = Vec::with_capacity(left_keys.len());
    for (l, r) in left_keys.iter().zip(right_keys) {
        let a = left.column(l)?;
        let b = right.column(r)?;
        let x = &left.table.schema.columns[a];
        let y = &right.table.schema.columns[b];
        // Collations, mixed domains and NULL-safe equality use the general kernel.
        if x.data_type != y.data_type
            || x.unsigned != y.unsigned
            || !matches!(
                x.data_type,
                DataTypeKind::TinyInt
                    | DataTypeKind::SmallInt
                    | DataTypeKind::MediumInt
                    | DataTypeKind::Int
                    | DataTypeKind::BigInt
            )
        {
            return None;
        }
        equal.push((left.slot(a)?, right.slot(b)?));
    }
    let mut output = Vec::with_capacity(stmt.projection.len());
    for item in &stmt.projection {
        let SelectItem::Expr { expr, .. } = item else {
            return None;
        };
        output.push(match (left.column(expr), right.column(expr)) {
            (Some(col), None) => Side::Left(left.slot(col)?),
            (None, Some(col)) => Side::Right(right.slot(col)?),
            _ => return None,
        });
    }
    let columns = plan::empty_result_columns(stmt, plan).ok()?;
    if columns.len() != output.len() {
        return None;
    }
    Some(ProjectedPointJoin {
        left: left.finish()?,
        right: right.finish()?,
        build_side: *build_side,
        equal,
        output,
        columns: columns.into(),
    })
}

impl ProjectedPointJoin {
    pub(crate) fn can_run_inline(&self, db: &Database, stmt: &Select, compiled: &Select) -> bool {
        self.matches_presentation(stmt, compiled)
            && !db.read_table_requires_worker(&self.left.table.qualified_name())
            && !db.read_table_requires_worker(&self.right.table.qualified_name())
    }

    pub(crate) fn matches_presentation(&self, stmt: &Select, compiled: &Select) -> bool {
        // Handles sharing a physical plan may preserve different column
        // spelling, output labels or source aliases.
        stmt.projection == compiled.projection
            && stmt.from.first().map(|x| &x.alias) == compiled.from.first().map(|x| &x.alias)
            && stmt.joins.first().map(|x| &x.table.alias)
                == compiled.joins.first().map(|x| &x.table.alias)
    }

    pub(crate) fn execute(
        &self,
        db: &Arc<Database>,
        txn: TxnView,
        stmt: &Select,
    ) -> Result<QueryResponse, QueryError> {
        let left = execute_compiled_projected_point_lookup_rows(db, txn, stmt, &self.left)?;
        let right = execute_compiled_projected_point_lookup_rows(db, txn, stmt, &self.right)?;
        let (build, probe) = match self.build_side {
            BuildSide::Left => (left.len(), right.len()),
            BuildSide::Right => (right.len(), left.len()),
        };
        plan::increment_hash_join_count();
        plan::record_hash_join_build_rows(build as u64);
        plan::record_hash_join_probe_rows(probe as u64);
        let mut rows = Vec::new();
        if let (Some(l), Some(r)) = (left.first(), right.first()) {
            if self
                .equal
                .iter()
                .all(|&(a, b)| !matches!(l[a], Value::Null) && l[a] == r[b])
            {
                rows.push(
                    self.output
                        .iter()
                        .map(|slot| match *slot {
                            Side::Left(i) => l[i].clone(),
                            Side::Right(i) => r[i].clone(),
                        })
                        .collect(),
                );
            }
        }
        Ok(QueryResponse::SharedResultSet(
            crate::engine::api::SharedResultSet {
                columns: Arc::clone(&self.columns),
                rows,
            },
        ))
    }
}
