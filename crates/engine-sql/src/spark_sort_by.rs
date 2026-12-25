//! Spark's `CLUSTER BY`, `DISTRIBUTE BY` and `SORT BY` in a query: one
//! partition holds the result here, so `SORT BY` / `CLUSTER BY` (sort within
//! each partition) become `ORDER BY` and `DISTRIBUTE BY` has no effect.

use std::ops::ControlFlow;

use sqlparser::ast::{
    OrderBy, OrderByExpr, OrderByKind, OrderByOptions, Query, SetExpr, VisitMut, VisitorMut,
};

pub(crate) fn rewrite_sort_by(sql: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    if !(lower.contains("sort by") || lower.contains("cluster by") || lower.contains("distribute by")) {
        return None;
    }
    struct Rewrite(bool);
    impl VisitorMut for Rewrite {
        type Break = ();
        fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
            let SetExpr::Select(select) = query.body.as_mut() else {
                return ControlFlow::Continue(());
            };
            if select.cluster_by.is_empty() && select.distribute_by.is_empty() && select.sort_by.is_empty() {
                return ControlFlow::Continue(());
            }
            self.0 = true;
            let mut order: Vec<OrderByExpr> = std::mem::take(&mut select.sort_by);
            order.extend(std::mem::take(&mut select.cluster_by).into_iter().map(|expr| OrderByExpr {
                expr,
                options: OrderByOptions { sort: None, nulls_first: None },
                with_fill: None,
            }));
            select.distribute_by.clear();
            if !order.is_empty() && query.order_by.is_none() {
                query.order_by = Some(OrderBy { kind: OrderByKind::Expressions(order), interpolate: None });
            }
            ControlFlow::Continue(())
        }
    }
    let mut statements = crate::spark_names::parse_spark_sql(sql)?;
    let mut rewrite = Rewrite(false);
    let _ = VisitMut::visit(&mut statements, &mut rewrite);
    rewrite.0.then(|| statements.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))
}

#[cfg(test)]
mod tests {
    #[test]
    fn sort_and_cluster_by_become_order_by() {
        assert_eq!(
            super::rewrite_sort_by("SELECT * FROM t DISTRIBUTE BY k SORT BY k, v DESC").unwrap(),
            "SELECT * FROM t ORDER BY k, v DESC"
        );
        assert_eq!(
            super::rewrite_sort_by("SELECT * FROM t CLUSTER BY k").unwrap(),
            "SELECT * FROM t ORDER BY k"
        );
        assert_eq!(super::rewrite_sort_by("SELECT * FROM t DISTRIBUTE BY k").unwrap(), "SELECT * FROM t");
        assert!(super::rewrite_sort_by("SELECT 'sort by' FROM t").is_none());
    }
}
