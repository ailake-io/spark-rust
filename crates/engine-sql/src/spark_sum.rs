//! Spark's `sum` over NULL-typed input returns a NULL DOUBLE, and string
//! input is cast to DOUBLE; DataFusion's `sum` rejects both. This wraps
//! DataFusion's `sum` and only maps those arguments to DOUBLE.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, ScalarValue};
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, GroupsAccumulator, ReversedUDAF, Signature,
    Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkSum {
    inner: Arc<AggregateUDF>,
    signature: Signature,
}

pub(crate) fn sum() -> AggregateUDF {
    AggregateUDF::new_from_impl(SparkSum {
        inner: sum_udaf(),
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

impl AggregateUDFImpl for SparkSum {
    fn name(&self) -> &str {
        "sum"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        // Spark reads NULL and string input as DOUBLE; a TIMESTAMP too, as
        // seconds (SparkCastRule casts it so before TypeCoercion).
        if matches!(
            arg_types,
            [DataType::Null
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Timestamp(..)]
        ) {
            return Ok(vec![DataType::Float64]);
        }
        let fields = arg_types
            .iter()
            .map(|data_type| Arc::new(Field::new("", data_type.clone(), true)))
            .collect::<Vec<_>>();
        Ok(fields_with_udf(&fields, self.inner.as_ref())?
            .iter()
            .map(|field| field.data_type().clone())
            .collect())
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    /// An interval sum keeps Spark's qualifier (`INTERVAL DAY` stays DAY).
    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        let types = arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let field = Field::new(self.name(), self.return_type(&types)?, true);
        let key = crate::spark_interval_literal_rewrite::SPARK_INTERVAL_TYPE_METADATA;
        Ok(Arc::new(
            match arg_fields.first().and_then(|f| f.metadata().get(key)) {
                Some(kind) => field.with_metadata(std::collections::HashMap::from([(key.to_owned(), kind.clone())])),
                None => field,
            },
        ))
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        self.inner.accumulator(args)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        self.inner.state_fields(args)
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        self.inner.groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        self.inner.create_groups_accumulator(args)
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        self.inner.create_sliding_accumulator(args)
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Identical
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        self.inner.default_value(data_type)
    }
}
