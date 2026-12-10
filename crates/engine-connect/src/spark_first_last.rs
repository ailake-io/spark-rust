//! Spark-compatible FIRST_VALUE and LAST_VALUE window evaluators.
//!
//! DataFusion's built-in first/last evaluator memoizes results for frames with a
//! fixed start. That optimization is not valid for sliding RANGE frames. These
//! evaluators read each current frame directly and intentionally keep the
//! default no-op `memoize` implementation.

use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::array::Array;
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue, exec_err};
use datafusion::logical_expr::{
    LimitEffect, PartitionEvaluator, ReversedUDWF, Signature, Volatility, WindowUDF, WindowUDFImpl,
};
use datafusion::physical_expr_common::physical_expr::PhysicalExpr;
use datafusion_functions_window_common::field::WindowUDFFieldArgs;
use datafusion_functions_window_common::partition::PartitionEvaluatorArgs;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum FirstLastKind {
    First,
    Last,
}

impl FirstLastKind {
    fn name(self) -> &'static str {
        match self {
            Self::First => "first_value",
            Self::Last => "last_value",
        }
    }

    fn reversed(self) -> Self {
        match self {
            Self::First => Self::Last,
            Self::Last => Self::First,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SparkFirstLast {
    kind: FirstLastKind,
    signature: Signature,
}

impl SparkFirstLast {
    fn new(kind: FirstLastKind) -> Self {
        Self {
            kind,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl WindowUDFImpl for SparkFirstLast {
    fn name(&self) -> &str {
        self.kind.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn partition_evaluator(
        &self,
        args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        let data_type = args
            .input_fields()
            .first()
            .map(|field| field.data_type().clone())
            .ok_or_else(|| {
                DataFusionError::Plan(format!("{} requires an input value", self.kind.name()))
            })?;
        Ok(Box::new(SparkFirstLastEvaluator {
            kind: self.kind,
            ignore_nulls: args.ignore_nulls(),
            data_type,
        }))
    }

    fn field(&self, args: WindowUDFFieldArgs) -> Result<FieldRef> {
        let field = args.input_fields().first().ok_or_else(|| {
            DataFusionError::Plan(format!("{} requires an input value", self.name()))
        })?;
        Ok(field
            .as_ref()
            .clone()
            .with_name(args.name())
            .with_nullable(true)
            .into())
    }

    fn reverse_expr(&self) -> ReversedUDWF {
        ReversedUDWF::Reversed(Arc::new(WindowUDF::from(Self::new(self.kind.reversed()))))
    }

    fn limit_effect(&self, _args: &[Arc<dyn PhysicalExpr>]) -> LimitEffect {
        LimitEffect::Unknown
    }
}

#[derive(Debug)]
struct SparkFirstLastEvaluator {
    kind: FirstLastKind,
    ignore_nulls: bool,
    data_type: DataType,
}

impl PartitionEvaluator for SparkFirstLastEvaluator {
    fn evaluate(&mut self, values: &[ArrayRef], range: &Range<usize>) -> Result<ScalarValue> {
        let Some(value_array) = values.first() else {
            return exec_err!("{} evaluator received no value array", self.kind.name());
        };
        if range.start > range.end || range.end > value_array.len() {
            return exec_err!(
                "{} evaluator received an invalid frame range {:?} for {} rows",
                self.kind.name(),
                range,
                value_array.len()
            );
        }
        if range.is_empty() {
            return ScalarValue::try_from(&self.data_type);
        }

        let indices: Box<dyn Iterator<Item = usize>> = match self.kind {
            FirstLastKind::First => Box::new(range.clone()),
            FirstLastKind::Last => Box::new(range.clone().rev()),
        };
        for index in indices {
            if self.ignore_nulls && value_array.is_null(index) {
                continue;
            }
            return ScalarValue::try_from_array(value_array, index);
        }

        ScalarValue::try_from(&self.data_type)
    }

    fn supports_bounded_execution(&self) -> bool {
        true
    }

    fn uses_window_frame(&self) -> bool {
        true
    }
}

/// Return the Spark FIRST_VALUE window function implementation.
pub fn first_value_udwf() -> Arc<WindowUDF> {
    Arc::new(WindowUDF::from(SparkFirstLast::new(FirstLastKind::First)))
}

/// Return the Spark LAST_VALUE window function implementation.
pub fn last_value_udwf() -> Arc<WindowUDF> {
    Arc::new(WindowUDF::from(SparkFirstLast::new(FirstLastKind::Last)))
}

#[cfg(test)]
mod tests {
    use super::{FirstLastKind, SparkFirstLast, first_value_udwf, last_value_udwf};
    use datafusion::arrow::array::{Array, Int32Array};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::logical_expr::{WindowUDF, WindowUDFImpl};
    use datafusion_functions_window_common::partition::PartitionEvaluatorArgs;
    use std::ops::Range;
    use std::sync::Arc;

    fn evaluate(
        kind: FirstLastKind,
        ignore_nulls: bool,
        values: Vec<Option<i32>>,
        ranges: &[Range<usize>],
    ) -> Vec<Option<i32>> {
        let input = Arc::new(Int32Array::from(values));
        let fields = vec![Arc::new(Field::new("v", DataType::Int32, true))];
        let expressions = Vec::new();
        let mut evaluator = SparkFirstLast::new(kind)
            .partition_evaluator(PartitionEvaluatorArgs::new(
                &expressions,
                &fields,
                false,
                ignore_nulls,
            ))
            .expect("partition evaluator");
        let result = evaluator
            .evaluate_ranges(&[input], ranges)
            .expect("evaluate window frames");
        let result = result
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("result should preserve INT type");
        (0..result.len())
            .map(|row| (!result.is_null(row)).then(|| result.value(row)))
            .collect()
    }

    #[test]
    fn range_sliding_frames_recompute_for_peers_and_nulls() {
        // ORDER BY keys [1, 2, 3, 3, 4], RANGE BETWEEN 1 PRECEDING AND CURRENT ROW.
        // The peer rows with key 3 share the range [row 1, row 4).
        let ranges = [0..1, 0..2, 1..4, 1..4, 2..5];
        let values = vec![Some(10), None, Some(20), Some(21), Some(30)];

        assert_eq!(
            evaluate(FirstLastKind::First, true, values.clone(), &ranges),
            [Some(10), Some(10), Some(20), Some(20), Some(20)]
        );
        assert_eq!(
            evaluate(FirstLastKind::Last, true, values.clone(), &ranges),
            [Some(10), Some(10), Some(21), Some(21), Some(30)]
        );
        assert_eq!(
            evaluate(FirstLastKind::First, false, values.clone(), &ranges),
            [Some(10), Some(10), None, None, Some(20)]
        );
        assert_eq!(
            evaluate(FirstLastKind::Last, false, values, &ranges),
            [Some(10), None, Some(21), Some(21), Some(30)]
        );
    }

    #[test]
    fn rows_sliding_frames_respect_ignore_nulls() {
        let ranges = [0..1, 0..2, 1..3, 2..4];
        let values = vec![Some(10), None, Some(20), Some(30)];

        assert_eq!(
            evaluate(FirstLastKind::First, true, values.clone(), &ranges),
            [Some(10), Some(10), Some(20), Some(20)]
        );
        assert_eq!(
            evaluate(FirstLastKind::Last, true, values.clone(), &ranges),
            [Some(10), Some(10), Some(20), Some(30)]
        );
        assert_eq!(
            evaluate(FirstLastKind::First, false, values.clone(), &ranges),
            [Some(10), Some(10), None, Some(20)]
        );
        assert_eq!(
            evaluate(FirstLastKind::Last, false, values, &ranges),
            [Some(10), None, Some(20), Some(30)]
        );
    }

    #[test]
    fn empty_and_all_null_ignore_nulls_frames_return_typed_nulls() {
        assert_eq!(
            evaluate(FirstLastKind::First, true, vec![Some(7)], &[0..0]),
            [None]
        );
        assert_eq!(
            evaluate(FirstLastKind::Last, true, vec![None, None], &[0..2]),
            [None]
        );
    }

    #[test]
    fn exported_udwfs_have_spark_function_names() {
        let first: Arc<WindowUDF> = first_value_udwf();
        let last: Arc<WindowUDF> = last_value_udwf();
        assert_eq!(first.name(), "first_value");
        assert_eq!(last.name(), "last_value");
    }
}
