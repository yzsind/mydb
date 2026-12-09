//! Static diagnostics for the executor's per-row LATERAL materialization path.
use super::*;

#[derive(Default)]
struct FindLateral(bool);
impl crate::parser::visit::AstVisitor for FindLateral {
    fn enter_select(&mut self, select: &Select) {
        self.0 |= select
            .joins
            .iter()
            .any(|j| j.lateral && j.derived.is_some());
    }
}

pub(super) fn in_select(select: &Select) -> bool {
    let mut visitor = FindLateral::default();
    crate::parser::visit::visit_select(&mut visitor, select);
    visitor.0
}

pub(super) fn in_statement(statement: &Statement) -> bool {
    let mut visitor = FindLateral::default();
    crate::parser::visit::visit_statement(&mut visitor, statement);
    visitor.0
}

pub(super) fn analyze_error() -> QueryError {
    crate::error::catalog::ER_NOT_SUPPORTED_YET
        .error("EXPLAIN ANALYZE for LATERAL derived joins is not supported; use static EXPLAIN")
}

/// The runtime binds and plans the complete query separately for every outer
/// row. No representative row (including NULL) can prove a fixed access path.
pub(super) fn dependent_rows(query: &SubQuery) -> Vec<planner::ExplainRow> {
    struct Collect(Vec<planner::ExplainRow>);
    impl crate::parser::visit::AstVisitor for Collect {
        fn enter_select(&mut self, select: &Select) {
            let mut rows = correlated_subquery_placeholder(select);
            rows[0].table = select
                .from
                .first()
                .map(|t| t.alias.clone().unwrap_or_else(|| t.name.clone()))
                .unwrap_or_else(|| "<constant>".into());
            for source in select
                .from
                .iter()
                .skip(1)
                .chain(select.joins.iter().map(|j| &j.table))
            {
                let mut row = rows[0].clone();
                row.table = source.alias.clone().unwrap_or_else(|| source.name.clone());
                rows.push(row);
            }
            for row in &mut rows {
                row.select_type = "DEPENDENT DERIVED".into();
                row.access_type = "DEPENDENT".into();
                row.extra = "LATERAL; access path chosen after binding each outer row".into();
            }
            if let Some(filter) = &select.selection {
                append_explain_extra(
                    &mut rows[0].extra,
                    &format!("WHERE {}", planner::expr_to_explain_string(filter)),
                );
            }
            if !select.group_by.is_empty() {
                append_explain_extra(&mut rows[0].extra, "GROUP BY");
            }
            if select_has_window_in_projection(select) {
                append_explain_extra(&mut rows[0].extra, "Window expressions");
            }
            if !select.order_by.is_empty() {
                let order = select
                    .order_by
                    .iter()
                    .map(|o| {
                        format!(
                            "{} {}",
                            planner::expr_to_explain_string(&o.expr),
                            if o.asc { "ASC" } else { "DESC" }
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                append_explain_extra(&mut rows[0].extra, &format!("ORDER BY {order}"));
            }
            if let Some(limit) = &select.limit {
                append_explain_extra(
                    &mut rows[0].extra,
                    &format!(
                        "LIMIT {}",
                        limit
                            .as_usize()
                            .map(|n| n.to_string())
                            .unwrap_or_else(|| "parameter".into())
                    ),
                );
            }
            self.0.extend(rows);
        }
    }
    let mut visitor = Collect(Vec::new());
    crate::parser::visit::visit_query(&mut visitor, query);
    visitor.0
}

pub(super) fn result(mut rows: Vec<planner::ExplainRow>, format: ExplainFormat) -> QueryResponse {
    renumber_explain_rows(&mut rows);
    if matches!(format, ExplainFormat::Traditional) {
        let unknown = rows
            .iter()
            .map(|r| r.access_type == "DEPENDENT")
            .collect::<Vec<_>>();
        let mut values = planner::explain_rows_to_values(rows);
        for (row, unknown) in values.iter_mut().zip(unknown) {
            if unknown {
                for cell in &mut row[5..=10] {
                    *cell = Value::Null;
                }
            }
        }
        return QueryResponse::ResultSet(ResultSet {
            columns: planner::explain_result_columns(),
            rows: values,
        });
    }
    let message =
        "LATERAL structural plan; inner access paths are chosen after binding each outer row";
    let text = match format {
        ExplainFormat::Tree => {
            let mut text = format!("-> {message}");
            for row in rows {
                text.push_str(&format!(
                    "\n    -> {} source {}{}",
                    row.select_type,
                    row.table,
                    if row.extra.is_empty() {
                        String::new()
                    } else {
                        format!(": {}", row.extra)
                    }
                ));
            }
            text
        }
        ExplainFormat::Json => {
            let sources=rows.iter().map(|r|serde_json::json!({
                "select_id":r.id,"select_type":r.select_type,"table_name":r.table,
                "access_type":r.access_type,"key":if r.key.is_empty() {None} else {Some(&r.key)},
                "rows":if r.access_type=="DEPENDENT" {None} else {Some(r.rows)},
                "extra":r.extra
            })).collect::<Vec<_>>();
            serde_json::json!({"query_block":{"plan_kind":"structural","message":message,"sources":sources}}).to_string()
        }
        ExplainFormat::Traditional => unreachable!(),
    };
    QueryResponse::ResultSet(ResultSet {
        columns: vec![Column {
            source: Default::default(),
            name: "EXPLAIN".into(),
            column_type: ColumnType::VarString,
        }],
        rows: vec![vec![Value::String(text)]],
    })
}
