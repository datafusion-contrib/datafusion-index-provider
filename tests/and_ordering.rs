//! End-to-end check that `AND` arms are joined most selective first: through real SQL (optimizer
//! included), the arm with the smallest `Index::statistics` estimate is the hash join build
//! (left) side, whatever the order of the predicates in the query.
//!
//! Fixture data: `age > 20` matches all 5 rows while `department = 'Sales'` matches 2.
//!
//! Based on [`common::employee_provider`] and [`common::composite_pk_provider`]

mod common;

use datafusion::arrow::array::{Array, StringArray};
use datafusion::error::Result;
use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::SessionContext;

/// Plans and runs `sql`. Returns the displayed physical plan and the `name` column of the result.
async fn run(ctx: &SessionContext, sql: &str) -> Result<(String, Vec<String>)> {
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let displayed = displayable(plan.as_ref()).indent(true).to_string();
    let batches = collect(plan, ctx.task_ctx()).await?;

    let mut names = Vec::new();
    for batch in &batches {
        let column = batch.column_by_name("name").expect("name column");
        let column = column.as_any().downcast_ref::<StringArray>().unwrap();
        names.extend((0..column.len()).map(|row| column.value(row).to_string()));
    }
    Ok((displayed, names))
}

/// Asserts that the plan joins two index scans and that the first one, printed first so the left
/// (build) side of the join, is on `department`, the more selective predicate.
fn assert_department_is_build_side(plan: &str) {
    assert!(plan.contains("HashJoinExec"), "expected a join:\n{plan}");
    let scans: Vec<&str> = plan
        .lines()
        .map(str::trim_start)
        .filter(|line| line.starts_with("IndexScanExec"))
        .collect();
    assert_eq!(scans.len(), 2, "expected two index scans:\n{plan}");
    assert!(
        scans[0].contains("department = Utf8(\"Sales\")") && scans[1].contains("age > Int32(20)"),
        "department scan should be the build side:\n{plan}"
    );
}

async fn assert_and_ordering(ctx: &SessionContext) -> Result<()> {
    for predicate in [
        "age > 20 AND department = 'Sales'",
        "department = 'Sales' AND age > 20",
    ] {
        let sql = format!("SELECT * FROM employees WHERE {predicate} ORDER BY name");
        let (plan, names) = run(ctx, &sql).await?;
        assert_department_is_build_side(&plan);
        assert_eq!(names, ["Bob", "Eve"], "{predicate}");
    }
    Ok(())
}

#[tokio::test]
async fn and_joins_most_selective_arm_first() -> Result<()> {
    assert_and_ordering(&common::setup_test_env()).await
}

#[tokio::test]
async fn composite_pk_and_joins_most_selective_arm_first() -> Result<()> {
    assert_and_ordering(&common::setup_composite_pk_test_env()).await
}
