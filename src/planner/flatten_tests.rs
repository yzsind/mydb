//! Regression tests for automatic flattening of an aggregate over a grouped
//! derived table (`src/planner/flatten.rs`).
//!
//! Each test parses real SQL and asserts the rewritten AST. The group-key
//! proof uses the catalog, so a small in-memory engine provides the tables.

use super::*;
use crate::engine::executor::StorageQueryEngine;
use crate::storage::{DurabilityMode, StartupValidationMode, StorageConfig};
use std::time::Duration;

fn test_engine(dir: &std::path::Path) -> StorageQueryEngine {
    StorageQueryEngine::open_with_storage_config_without_background_workers(
        dir,
        StorageConfig {
            durability: DurabilityMode::Memory,
            checkpoint_interval: Duration::from_millis(60_000),
            checkpoint_wal_bytes: 64 * 1024 * 1024,
            lock_wait: Duration::from_millis(1_000),
            group_commit_window: Duration::from_micros(0),
            wal_segment_bytes: 64 * 1024 * 1024,
            buffer_pool_pages: 512,
            buffer_pool_io_threads: 1,
            buffer_pool_prefetch_pages: 0,
            undo_retention: Duration::from_millis(60_000),
            heap_update_reserve_bytes: 2048,
            startup_validation: StartupValidationMode::Off,
            startup_validate_indexes: false,
        },
    )
    .unwrap()
}

fn parse_select(sql: &str) -> Select {
    let crate::parser::Statement::Select(select) =
        crate::parser::parse_statement(sql).unwrap_or_else(|err| panic!("parse failed: {err}"))
    else {
        panic!("expected SELECT: {sql}");
    };
    select
}

fn tables_engine() -> (tempfile::TempDir, StorageQueryEngine) {
    let dir = tempfile::tempdir().unwrap();
    let engine = test_engine(dir.path());
    engine
        .execute("CREATE TABLE t (k INT, x INT, y INT, a INT, b INT, k2 INT)")
        .unwrap();
    (dir, engine)
}

fn flatten_sql(db: &crate::storage::Database, sql: &str) -> (Select, usize) {
    let mut select = parse_select(sql);
    let applied = flatten_grouped_derived(db, &mut select);
    (select, applied)
}

fn projection_exprs(select: &Select) -> Vec<(&Expr, Option<&str>)> {
    select
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::Expr { expr, alias } => (expr, alias.as_deref()),
            other => panic!("unexpected projection item: {other:?}"),
        })
        .collect()
}

fn is_sum_of(expr: &Expr, column: &str) -> bool {
    matches!(
        expr,
        Expr::Function { name, args, distinct: false }
            if name.eq_ignore_ascii_case("SUM")
                && args.len() == 1
                && matches!(&args[0], Expr::Identifier(name) if name.eq_ignore_ascii_case(column))
    )
}

fn contains_sum_over(expr: &Expr, column: &str) -> bool {
    let mut found = false;
    crate::parser::visit::any_expr_matching(
        expr,
        |node| {
            if is_sum_of(node, column) {
                found = true;
            }
            false
        },
        |_| true,
    );
    found
}

#[test]
fn flattens_sum_over_grouped_case_key_and_rollup() {
    let (_dir, engine) = tables_engine();
    let db = engine.db_for_tests();
    let (select, applied) = flatten_sql(
        db,
        "SELECT COALESCE(k2, '合计') AS name, \
                SUM(amount) AS amount, \
                SUM(passAmount) AS passAmount, \
                CASE WHEN SUM(amount) = 0 THEN 0 \
                     ELSE CONCAT(0 + CAST(TRUNCATE(SUM(passAmount) / SUM(amount) * 100, 2) AS CHAR), '%') \
                END AS passRatio \
         FROM (SELECT CASE WHEN k IS NULL THEN '未知' ELSE k END AS k2, \
                      SUM(x) AS amount, \
                      SUM(y) AS passAmount \
               FROM t GROUP BY k) b \
         GROUP BY k2 WITH ROLLUP",
    );
    assert_eq!(applied, 1, "one aggregate-over-derived block must collapse");
    assert!(
        select.derived.is_none(),
        "the grouped derived table must be removed"
    );
    assert_eq!(select.from.len(), 1);
    assert_eq!(select.from[0].name, "t");
    assert_eq!(select.group_by_modifier, GroupByModifier::Rollup);
    assert_eq!(select.group_by.len(), 1);
    let Expr::Case {
        conditions,
        results,
        else_result,
        ..
    } = &select.group_by[0]
    else {
        panic!(
            "group key must be the inner CASE expression: {:?}",
            select.group_by[0]
        );
    };
    assert!(
        matches!(&conditions[0], Expr::IsNull(inner) if matches!(&**inner, Expr::Identifier(name) if name == "k"))
    );
    assert!(matches!(&results[0], Expr::Literal(Literal::String(value)) if value == "未知"));
    assert!(matches!(
        else_result.as_deref(),
        Some(Expr::Identifier(name)) if name == "k"
    ));

    let items = projection_exprs(&select);
    assert_eq!(items.len(), 4);
    assert_eq!(items[0].1, Some("name"));
    assert_eq!(items[1].1, Some("amount"));
    assert!(is_sum_of(items[1].0, "x"), "SUM(amount) must become SUM(x)");
    assert_eq!(items[2].1, Some("passAmount"));
    assert!(
        is_sum_of(items[2].0, "y"),
        "SUM(passAmount) must become SUM(y)"
    );
    assert_eq!(items[3].1, Some("passRatio"));
    let Expr::Case { conditions, .. } = &items[3].0 else {
        panic!("ratio must stay a CASE expression");
    };
    assert!(contains_sum_over(&conditions[0], "x"));
    assert!(contains_sum_over(&items[3].0, "y"));
    // No aggregate over an inner aggregate alias may survive.
    assert!(!contains_sum_over(&items[1].0, "amount"));
    assert!(!contains_sum_over(&items[2].0, "passAmount"));

    // The collapsed query must be a valid single-source aggregate: planning it
    // through the normal planner path must succeed while the outer modifier
    // stays ROLLUP on the merged block.
    let _planned = plan_select(db, &select).expect("merged select plans");
    assert_eq!(select.group_by_modifier, GroupByModifier::Rollup);
}

#[test]
fn flattens_qualified_references_and_two_level_chain() {
    let (_dir, engine) = tables_engine();
    let (select, applied) = flatten_sql(
        engine.db_for_tests(),
        "SELECT d.k, SUM(d.total) AS total \
         FROM (SELECT k, SUM(subtotal) AS total \
               FROM (SELECT k, SUM(x) AS subtotal FROM t GROUP BY k) s \
               GROUP BY k) d \
         GROUP BY d.k",
    );
    assert_eq!(
        applied, 2,
        "a chain of two grouped derived tables collapses"
    );
    assert!(select.derived.is_none());
    let items = projection_exprs(&select);
    assert_eq!(items.len(), 2);
    assert!(matches!(items[0].0, Expr::Identifier(name) if name == "k"));
    assert!(is_sum_of(items[1].0, "x"));
    assert_eq!(items[1].1, Some("total"));
}

#[test]
fn flattens_alias_key_with_unused_aggregate_ratio_column() {
    let (_dir, engine) = tables_engine();
    let (select, applied) = flatten_sql(
        engine.db_for_tests(),
        "SELECT COALESCE(k, '合计') AS name, SUM(amount) AS amount \
         FROM (SELECT CASE WHEN k IS NULL THEN '未知' ELSE k END AS k, \
                      SUM(x) AS amount, \
                      CASE WHEN SUM(x) = 0 THEN 0 \
                           ELSE CONCAT(TRUNCATE(SUM(y) / SUM(x) * 100, 2), '%') \
                      END AS ratio \
               FROM t GROUP BY k) a \
         GROUP BY k WITH ROLLUP",
    );
    assert_eq!(
        applied, 1,
        "the inner ratio column is unused and must not block the merge"
    );
    assert!(select.derived.is_none());
    assert!(matches!(&select.group_by[0], Expr::Case { .. }));
    let items = projection_exprs(&select);
    assert!(is_sum_of(items[1].0, "x"));
}

#[test]
fn flatten_collapses_only_supported_shapes() {
    let cases = [
        // HAVING on the outer block.
        "SELECT k, SUM(v) FROM (SELECT k, SUM(x) AS v FROM t GROUP BY k) d GROUP BY k HAVING SUM(v) > 0",
        // DISTINCT on the outer block.
        "SELECT DISTINCT k, SUM(v) FROM (SELECT k, SUM(x) AS v FROM t GROUP BY k) d GROUP BY k",
        // LIMIT on the outer block.
        "SELECT k, SUM(v) FROM (SELECT k, SUM(x) AS v FROM t GROUP BY k) d GROUP BY k LIMIT 10",
        // Outer aggregate other than SUM-over-SUM.
        "SELECT k, AVG(v) FROM (SELECT k, SUM(x) AS v FROM t GROUP BY k) d GROUP BY k",
        // Outer SUM over a plain (non-aggregate) derived column.
        "SELECT k, SUM(k) FROM (SELECT k, SUM(x) AS v FROM t GROUP BY k) d GROUP BY k",
        // Outer aggregate argument is not the bare derived alias.
        "SELECT k, SUM(v + 1) FROM (SELECT k, SUM(x) AS v FROM t GROUP BY k) d GROUP BY k",
        // Outer joins another relation.
        "SELECT d.k, SUM(d.v) FROM (SELECT k, SUM(x) AS v FROM t GROUP BY k) d JOIN t u ON u.k = d.k GROUP BY d.k",
        // Outer WHERE filter.
        "SELECT k, SUM(v) FROM (SELECT k, SUM(x) AS v FROM t GROUP BY k) d WHERE k > 0 GROUP BY k",
        // Inner HAVING.
        "SELECT k, SUM(v) FROM (SELECT k, SUM(x) AS v FROM t GROUP BY k HAVING SUM(x) > 0) d GROUP BY k",
        // Inner DISTINCT.
        "SELECT k, SUM(v) FROM (SELECT DISTINCT k, SUM(x) AS v FROM t GROUP BY k) d GROUP BY k",
        // Inner LIMIT.
        "SELECT k, SUM(v) FROM (SELECT k, SUM(x) AS v FROM t GROUP BY k LIMIT 5) d GROUP BY k",
        // Inner ROLLUP: its extra super-aggregate rows must not be re-summed.
        "SELECT k2, SUM(v) FROM (SELECT k AS k2, SUM(x) AS v FROM t GROUP BY k WITH ROLLUP) d GROUP BY k2",
        // Outer CUBE modifier (only ROLLUP is preserved by the rewrite).
        "SELECT k, SUM(v) FROM (SELECT k, SUM(x) AS v FROM t GROUP BY k) d GROUP BY k WITH CUBE",
        // Non-grouped derived column is used as the outer group key.
        "SELECT a, SUM(v) FROM (SELECT b AS a, SUM(x) AS v FROM t GROUP BY k) d GROUP BY a",
        // Inner grouped column is passed through but the outer key is a bare
        // non-grouped column (hidden-column semantics).
        "SELECT k, SUM(v) FROM (SELECT k, a AS other, SUM(x) AS v FROM t GROUP BY k) d GROUP BY other",
    ];
    let (_dir, engine) = tables_engine();
    for sql in cases {
        let (select, applied) = flatten_sql(engine.db_for_tests(), sql);
        assert_eq!(applied, 0, "must not rewrite: {sql}");
        assert!(
            select.derived.is_some(),
            "derived table must survive: {sql}"
        );
    }
}
