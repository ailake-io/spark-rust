//! Aggregates over sliding window frames (`ROWS BETWEEN 1 PRECEDING AND
//! 1 FOLLOWING`, `CURRENT ROW AND UNBOUNDED FOLLOWING`, ...). DataFusion
//! needs `retract_batch` there, which many aggregates lack (first, last,
//! mode, corr, string_agg, ...), while Spark evaluates any aggregate over
//! any frame. [`SlidingFallbackRule`] wraps the aggregate of such windows;
//! the wrapper keeps the native sliding accumulator when it can retract and
//! otherwise buffers the frame's rows and re-aggregates them.

use std::collections::VecDeque;
use std::sync::Arc;

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, FieldRef, Schema};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::expr::{WindowFunction, WindowFunctionParams};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Documentation, Expr, LogicalPlan, ReversedUDAF,
    Signature, WindowFrameBound, WindowFunctionDefinition,
};
use datafusion::optimizer::AnalyzerRule;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::PhysicalSortExpr;

#[derive(Debug, Default)]
pub(crate) struct SlidingFallbackRule;

fn sliding(params: &WindowFunctionParams) -> bool {
    !matches!(&params.window_frame.start_bound, WindowFrameBound::Preceding(v) if v.is_null())
}

impl AnalyzerRule for SlidingFallbackRule {
    fn name(&self) -> &str {
        "spark_sliding_aggregate_fallback"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            plan.map_expressions(|expr| {
                expr.transform_up(|expr| {
                    let Expr::WindowFunction(window) = &expr else {
                        return Ok(Transformed::no(expr));
                    };
                    let WindowFunctionDefinition::AggregateUDF(udaf) = &window.fun else {
                        return Ok(Transformed::no(expr));
                    };
                    // (Wrapping twice is harmless: the inner wrapper retracts.)
                    if !sliding(&window.params) || window.params.distinct {
                        return Ok(Transformed::no(expr));
                    }
                    let wrapped = AggregateUDF::new_from_impl(SlidingFallback {
                        inner: udaf.as_ref().clone(),
                    });
                    let mut window = window.as_ref().clone();
                    window.fun = WindowFunctionDefinition::AggregateUDF(Arc::new(wrapped));
                    Ok(Transformed::yes(Expr::WindowFunction(Box::new(window))))
                })
            })
        })
        .map(|transformed| transformed.data)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SlidingFallback {
    inner: AggregateUDF,
}

impl AggregateUDFImpl for SlidingFallback {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn window_function_schema_name(&self, params: &WindowFunctionParams) -> Result<String> {
        self.inner.window_function_schema_name(params)
    }

    fn window_function_display_name(&self, params: &WindowFunctionParams) -> Result<String> {
        self.inner.window_function_display_name(params)
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        self.inner.return_field(arg_fields)
    }

    #[allow(deprecated)]
    fn is_nullable(&self) -> bool {
        self.inner.is_nullable()
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        self.inner.accumulator(args)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        self.inner.state_fields(args)
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let native = self.inner.create_sliding_accumulator(args.clone())?;
        if native.supports_retract_batch() {
            return Ok(native);
        }
        Ok(Box::new(BufferedAccumulator {
            inner: self.inner.clone(),
            args: OwnedArgs::from(&args),
            rows: VecDeque::new(),
        }))
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.inner.inner().order_sensitivity()
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::NotSupported
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }

    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        self.inner.default_value(data_type)
    }

    fn supports_null_handling_clause(&self) -> bool {
        self.inner.inner().supports_null_handling_clause()
    }

    fn supports_within_group_clause(&self) -> bool {
        self.inner.inner().supports_within_group_clause()
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

/// The owned parts of [`AccumulatorArgs`], to create fresh accumulators.
#[derive(Debug)]
struct OwnedArgs {
    return_field: FieldRef,
    schema: Schema,
    ignore_nulls: bool,
    order_bys: Vec<PhysicalSortExpr>,
    is_reversed: bool,
    name: String,
    is_distinct: bool,
    exprs: Vec<Arc<dyn PhysicalExpr>>,
    expr_fields: Vec<FieldRef>,
}

impl OwnedArgs {
    fn from(args: &AccumulatorArgs) -> Self {
        Self {
            return_field: Arc::clone(&args.return_field),
            schema: args.schema.clone(),
            ignore_nulls: args.ignore_nulls,
            order_bys: args.order_bys.to_vec(),
            is_reversed: args.is_reversed,
            name: args.name.to_string(),
            is_distinct: args.is_distinct,
            exprs: args.exprs.to_vec(),
            expr_fields: args.expr_fields.to_vec(),
        }
    }

    fn args(&self) -> AccumulatorArgs<'_> {
        AccumulatorArgs {
            return_field: Arc::clone(&self.return_field),
            schema: &self.schema,
            ignore_nulls: self.ignore_nulls,
            order_bys: &self.order_bys,
            is_reversed: self.is_reversed,
            name: &self.name,
            is_distinct: self.is_distinct,
            exprs: &self.exprs,
            expr_fields: &self.expr_fields,
        }
    }
}

/// Keeps the frame's input rows and aggregates them from scratch on each
/// evaluation. ponytail: O(frame) per row, so O(n * frame) per partition;
/// fine for bounded frames, slow for `CURRENT ROW .. UNBOUNDED FOLLOWING`
/// over very large partitions (native retract would be the upgrade).
#[derive(Debug)]
struct BufferedAccumulator {
    inner: AggregateUDF,
    args: OwnedArgs,
    /// Input rows of the frame, oldest first, one array slice per row.
    rows: VecDeque<Vec<ArrayRef>>,
}

impl Accumulator for BufferedAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let rows = values.first().map_or(0, |array| array.len());
        for row in 0..rows {
            self.rows
                .push_back(values.iter().map(|array| array.slice(row, 1)).collect());
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let rows = values.first().map_or(0, |array| array.len());
        for _ in 0..rows {
            self.rows.pop_front();
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mut accumulator = self.inner.accumulator(self.args.args())?;
        if let Some(first) = self.rows.front() {
            let columns = (0..first.len())
                .map(|column| {
                    let parts: Vec<&dyn datafusion::arrow::array::Array> =
                        self.rows.iter().map(|row| row[column].as_ref()).collect();
                    datafusion::arrow::compute::concat(&parts).map_err(DataFusionError::from)
                })
                .collect::<Result<Vec<_>>>()?;
            accumulator.update_batch(&columns)?;
        }
        accumulator.evaluate()
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self
                .rows
                .iter()
                .flat_map(|row| row.iter())
                .map(|array| array.get_array_memory_size())
                .sum::<usize>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Err(DataFusionError::NotImplemented(
            "buffered sliding aggregates have no partial state".into(),
        ))
    }

    fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<()> {
        Err(DataFusionError::NotImplemented(
            "buffered sliding aggregates cannot merge partial states".into(),
        ))
    }
}
