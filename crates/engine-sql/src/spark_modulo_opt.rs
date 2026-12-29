//! Rewrites integer modulo-by-power-of-two zero comparisons in filter
//! predicates (`(x % 2^k) = 0` / `(x % 2^k) != 0`) into bitwise-AND
//! (`(x & (2^k - 1)) = 0` / `!= 0`).
//!
//! For every signed and unsigned two's-complement integer (`Int8/16/32/64`,
//! `UInt8/16/32/64`) and every positive power of two `p = 2^k`, `x` is
//! divisible by `p` if and only if its lowest `k` bits are zero — including
//! negative numbers, `0`, `MIN`, `MAX`, and `NULL`. Replacing `Operator::Modulo`
//! (`idiv`) with `Operator::BitwiseAnd` (`vpand`) is bit-exact and eliminates
//! millions of division instructions per scan.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::{BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

#[derive(Debug, Default)]
pub(crate) struct SparkModuloPowerOfTwoRule;

impl OptimizerRule for SparkModuloPowerOfTwoRule {
    fn name(&self) -> &str {
        "spark_modulo_power_of_two"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        match plan {
            LogicalPlan::Filter(mut filter) => {
                let schema = filter.input.schema();
                let transformed = rewrite_expr(filter.predicate, schema)?;
                if !transformed.transformed {
                    filter.predicate = transformed.data;
                    return Ok(Transformed::no(LogicalPlan::Filter(filter)));
                }
                filter.predicate = transformed.data;
                Ok(Transformed::yes(LogicalPlan::Filter(filter)))
            }
            LogicalPlan::TableScan(mut scan) => {
                if scan.filters.is_empty() {
                    return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
                }
                let table_schema = DFSchema::try_from_qualified_schema(
                    scan.table_name.clone(),
                    &scan.source.schema(),
                )?;
                let mut changed = false;
                let mut new_filters = Vec::with_capacity(scan.filters.len());
                for expr in scan.filters {
                    let transformed = rewrite_expr(expr, &table_schema)?;
                    changed |= transformed.transformed;
                    new_filters.push(transformed.data);
                }
                scan.filters = new_filters;
                if changed {
                    Ok(Transformed::yes(LogicalPlan::TableScan(scan)))
                } else {
                    Ok(Transformed::no(LogicalPlan::TableScan(scan)))
                }
            }
            LogicalPlan::Join(mut join) => {
                let Some(filter) = join.filter.take() else {
                    return Ok(Transformed::no(LogicalPlan::Join(join)));
                };
                let transformed = rewrite_expr(filter, &join.schema)?;
                join.filter = Some(transformed.data);
                if transformed.transformed {
                    Ok(Transformed::yes(LogicalPlan::Join(join)))
                } else {
                    Ok(Transformed::no(LogicalPlan::Join(join)))
                }
            }
            other => Ok(Transformed::no(other)),
        }
    }
}

fn rewrite_expr(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    expr.transform_up(|expr| {
        let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr else {
            return Ok(Transformed::no(expr));
        };
        if !matches!(
            op,
            Operator::Eq | Operator::NotEq | Operator::IsDistinctFrom | Operator::IsNotDistinctFrom
        ) {
            return Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr::new(
                left, op, right,
            ))));
        }

        if let Some(rewritten_left) = try_rewrite_mod_zero(&left, &right, schema) {
            return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(rewritten_left),
                op,
                right,
            ))));
        }
        if let Some(rewritten_right) = try_rewrite_mod_zero(&right, &left, schema) {
            return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                left,
                op,
                Box::new(rewritten_right),
            ))));
        }

        Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr::new(
            left, op, right,
        ))))
    })
}

fn try_rewrite_mod_zero(mod_side: &Expr, zero_side: &Expr, schema: &DFSchema) -> Option<Expr> {
    let Expr::Literal(zero_scalar, _) = zero_side else {
        return None;
    };
    if !is_integer_zero(zero_scalar) {
        return None;
    }
    let Expr::BinaryExpr(BinaryExpr {
        left: dividend,
        op: Operator::Modulo,
        right: divisor,
    }) = mod_side
    else {
        return None;
    };
    let Expr::Literal(divisor_scalar, meta) = divisor.as_ref() else {
        return None;
    };
    let mask_scalar = power_of_two_mask(divisor_scalar)?;
    // Verify the dividend and zero literal share the exact same integer type
    // (excludes floats/decimals and avoids any unintended cast).
    let target_ty = divisor_scalar.data_type();
    if zero_scalar.data_type() != target_ty || !is_integer_type(&target_ty) {
        return None;
    }
    if dividend.get_type(schema).ok().as_ref() != Some(&target_ty) {
        return None;
    }
    Some(Expr::BinaryExpr(BinaryExpr::new(
        dividend.clone(),
        Operator::BitwiseAnd,
        Box::new(Expr::Literal(mask_scalar, meta.clone())),
    )))
}

fn is_integer_type(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}

fn is_integer_zero(v: &ScalarValue) -> bool {
    matches!(
        v,
        ScalarValue::Int8(Some(0))
            | ScalarValue::Int16(Some(0))
            | ScalarValue::Int32(Some(0))
            | ScalarValue::Int64(Some(0))
            | ScalarValue::UInt8(Some(0))
            | ScalarValue::UInt16(Some(0))
            | ScalarValue::UInt32(Some(0))
            | ScalarValue::UInt64(Some(0))
    )
}

fn power_of_two_mask(v: &ScalarValue) -> Option<ScalarValue> {
    match v {
        ScalarValue::Int8(Some(p)) if *p > 0 && (*p & (*p - 1)) == 0 => {
            Some(ScalarValue::Int8(Some(*p - 1)))
        }
        ScalarValue::Int16(Some(p)) if *p > 0 && (*p & (*p - 1)) == 0 => {
            Some(ScalarValue::Int16(Some(*p - 1)))
        }
        ScalarValue::Int32(Some(p)) if *p > 0 && (*p & (*p - 1)) == 0 => {
            Some(ScalarValue::Int32(Some(*p - 1)))
        }
        ScalarValue::Int64(Some(p)) if *p > 0 && (*p & (*p - 1)) == 0 => {
            Some(ScalarValue::Int64(Some(*p - 1)))
        }
        ScalarValue::UInt8(Some(p)) if *p > 0 && p.is_power_of_two() => {
            Some(ScalarValue::UInt8(Some(*p - 1)))
        }
        ScalarValue::UInt16(Some(p)) if *p > 0 && p.is_power_of_two() => {
            Some(ScalarValue::UInt16(Some(*p - 1)))
        }
        ScalarValue::UInt32(Some(p)) if *p > 0 && p.is_power_of_two() => {
            Some(ScalarValue::UInt32(Some(*p - 1)))
        }
        ScalarValue::UInt64(Some(p)) if *p > 0 && p.is_power_of_two() => {
            Some(ScalarValue::UInt64(Some(*p - 1)))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Array, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    use crate::NativeSession;

    #[tokio::test]
    async fn rewrites_power_of_two_modulo_zero_and_preserves_exact_semantics() {
        let session = NativeSession::new();
        let vals = vec![
            Some(i64::MIN),
            Some(-9),
            Some(-8),
            Some(-4),
            Some(-3),
            Some(-2),
            Some(-1),
            Some(0),
            Some(1),
            Some(2),
            Some(3),
            Some(4),
            Some(8),
            Some(9),
            Some(i64::MAX),
            None,
        ];
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vals.clone()))],
        )
        .expect("batch");
        session
            .register_batches("nums", schema, vec![vec![batch]])
            .expect("reg");

        // Verify the physical plan uses BitwiseAnd (`&`) rather than Modulo (`%`).
        let plan_batches = session
            .sql("EXPLAIN SELECT x FROM nums WHERE x % 4 = 0")
            .await
            .expect("explain")
            .collect()
            .await
            .expect("collect explain");
        let plan_text = format!("{plan_batches:?}");
        assert!(
            plan_text.contains("& 3 = 0"),
            "expected BitwiseAnd rewrite in plan, got:\n{plan_text}"
        );

        // Verify exact result equivalence for `= 0` and `!= 0` across negative, MIN, MAX, NULL.
        let cases: &[(&str, fn(i64) -> bool)] = &[
            ("SELECT x FROM nums WHERE x % 2 = 0 ORDER BY x", |v| v % 2 == 0),
            ("SELECT x FROM nums WHERE x % 2 != 0 ORDER BY x", |v| v % 2 != 0),
            ("SELECT x FROM nums WHERE 0 = x % 4 ORDER BY x", |v| v % 4 == 0),
            ("SELECT x FROM nums WHERE x % 8 = 0 ORDER BY x", |v| v % 8 == 0),
            // Non-power-of-two stays untouched and exact.
            ("SELECT x FROM nums WHERE x % 3 = 0 ORDER BY x", |v| v % 3 == 0),
            // Non-zero remainder stays untouched and exact (negatives!).
            ("SELECT x FROM nums WHERE x % 4 = 1 ORDER BY x", |v| v % 4 == 1),
            ("SELECT x FROM nums WHERE x % 4 = -3 ORDER BY x", |v| v % 4 == -3),
        ];
        for &(sql, pred) in cases {
            let batches = session
                .sql(sql)
                .await
                .expect(sql)
                .collect()
                .await
                .expect(sql);
            let mut got = Vec::new();
            for b in batches {
                let col = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("i64");
                for i in 0..col.len() {
                    if !col.is_null(i) {
                        got.push(col.value(i));
                    }
                }
            }
            let mut want: Vec<i64> = vals.iter().flatten().copied().filter(|&v| pred(v)).collect();
            want.sort();
            assert_eq!(got, want, "mismatch for SQL: {sql}");
        }
    }
}
