//! Spark's implicit input casts (`ImplicitCastInputTypes`) for built-ins that
//! DataFusion types more strictly: e.g. `sqrt('2')`, `lower(123)`,
//! `factorial(2.5D)`. Each listed function is re-registered as a thin wrapper
//! that maps argument types the Spark way, then defers to the original UDF.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use datafusion::arrow::compute::kernels::cmp::gt;
use datafusion::arrow::compute::{and, is_not_null, not, nullif};
use datafusion::arrow::datatypes::{DataType, Float64Type};
use datafusion::arrow::datatypes::{Field, FieldRef};
use datafusion::common::Result;
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Rule {
    /// Every argument becomes DOUBLE (Spark math functions).
    Double,
    /// Like `Double`; NaN for negatives (DataFusion's sqrt errors instead).
    Sqrt,
    /// Like `Double`, and the result is NULL when any argument is <= 0.
    Logarithm,
    /// STRING / NULL arguments become DOUBLE (`ceil`, `floor`).
    StringToDouble,
    /// `isnan`: DOUBLE input, NULL input yields false.
    IsNan,
    /// Every argument becomes INT (`factorial`).
    Int,
    /// Non-integer arguments become BIGINT (`bin`).
    Bigint,
    /// `width_bucket(DOUBLE, DOUBLE, DOUBLE, BIGINT)`.
    WidthBucket,
    /// Non-string arguments (numbers, booleans, binary, NULL) become STRING.
    Text,
    /// Numbers and booleans become STRING; BINARY stays (UTF-8 validators).
    NumberText,
    /// `substring_index(STRING, STRING, INT)`.
    SubstringIndex,
    /// Only BOOLEAN becomes STRING (`hex(true)` hexes the text "true").
    BooleanText,
    /// `slice(ARRAY, INT, INT)`: STRING positions become INT.
    Slice,
}

const FUNCTIONS: &[(&str, Rule)] = &[
    ("acos", Rule::Double),
    ("acosh", Rule::Double),
    ("asin", Rule::Double),
    ("asinh", Rule::Double),
    ("atan", Rule::Double),
    ("atan2", Rule::Double),
    ("atanh", Rule::Double),
    ("cbrt", Rule::Double),
    ("cos", Rule::Double),
    ("cosh", Rule::Double),
    ("cot", Rule::Double),
    ("csc", Rule::Double),
    ("degrees", Rule::Double),
    ("exp", Rule::Double),
    ("expm1", Rule::Double),
    ("hypot", Rule::Double),
    ("pow", Rule::Double),
    ("radians", Rule::Double),
    ("rint", Rule::Double),
    ("sec", Rule::Double),
    ("signum", Rule::Double),
    ("sin", Rule::Double),
    ("sinh", Rule::Double),
    ("sqrt", Rule::Sqrt),
    ("tan", Rule::Double),
    ("tanh", Rule::Double),
    ("ln", Rule::Logarithm),
    ("log", Rule::Logarithm),
    ("log10", Rule::Logarithm),
    ("log2", Rule::Logarithm),
    ("ceil", Rule::StringToDouble),
    ("floor", Rule::StringToDouble),
    ("isnan", Rule::IsNan),
    ("factorial", Rule::Int),
    ("bin", Rule::Bigint),
    ("width_bucket", Rule::WidthBucket),
    ("lower", Rule::Text),
    ("upper", Rule::Text),
    ("initcap", Rule::Text),
    ("ascii", Rule::Text),
    ("luhn_check", Rule::Text),
    ("unhex", Rule::Text),
    ("unbase64", Rule::Text),
    ("to_binary", Rule::Text),
    ("try_to_binary", Rule::Text),
    ("validate_utf8", Rule::NumberText),
    ("try_validate_utf8", Rule::NumberText),
    ("substring_index", Rule::SubstringIndex),
    ("slice", Rule::Slice),
    ("hex", Rule::BooleanText),
];

fn is_string(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn map_type(rule: Rule, index: usize, data_type: &DataType) -> DataType {
    // Spark rejects BOOLEAN where it expects numbers, but casts it to STRING.
    let numeric_or_text =
        data_type.is_numeric() || is_string(data_type) || data_type == &DataType::Null;
    match rule {
        Rule::Double | Rule::Sqrt | Rule::Logarithm if numeric_or_text => DataType::Float64,
        Rule::StringToDouble | Rule::IsNan
            if is_string(data_type) || data_type == &DataType::Null =>
        {
            DataType::Float64
        }
        Rule::Int if numeric_or_text => DataType::Int32,
        Rule::Bigint if numeric_or_text && !data_type.is_integer() => DataType::Int64,
        Rule::WidthBucket if numeric_or_text => {
            if index == 3 {
                DataType::Int64
            } else {
                DataType::Float64
            }
        }
        Rule::Text
            if !is_string(data_type)
                && (numeric_or_text || is_binary(data_type) || data_type == &DataType::Boolean) =>
        {
            DataType::Utf8
        }
        Rule::SubstringIndex if index == 2 && numeric_or_text && !is_string(data_type) => {
            DataType::Int32
        }
        Rule::SubstringIndex if index < 2 && !is_string(data_type) => DataType::Utf8,
        Rule::NumberText if numeric_or_text || data_type == &DataType::Boolean => {
            if is_string(data_type) {
                data_type.clone()
            } else {
                DataType::Utf8
            }
        }
        Rule::BooleanText if data_type == &DataType::Boolean => DataType::Utf8,
        Rule::Slice if index > 0 && is_string(data_type) => DataType::Int32,
        _ => data_type.clone(),
    }
}

fn is_binary(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView
    )
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkCoerced {
    inner: ScalarUDF,
    rule: Rule,
    signature: Signature,
}

impl ScalarUDFImpl for SparkCoerced {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let fields = arg_types
            .iter()
            .enumerate()
            .map(|(index, data_type)| {
                Arc::new(Field::new(
                    format!("c{index}"),
                    map_type(self.rule, index, data_type),
                    true,
                ))
            })
            .collect::<Vec<FieldRef>>();
        Ok(fields_with_udf(&fields, &self.inner)?
            .iter()
            .map(|field| field.data_type().clone())
            .collect())
    }

    fn simplify(
        &self,
        args: Vec<datafusion::logical_expr::Expr>,
        info: &datafusion::logical_expr::simplify::SimplifyContext,
    ) -> Result<datafusion::logical_expr::simplify::ExprSimplifyResult> {
        // Logarithm/IsNan post-process results, so they must stay wrapped.
        match self.rule {
            Rule::Logarithm | Rule::IsNan => {
                Ok(datafusion::logical_expr::simplify::ExprSimplifyResult::Original(args))
            }
            _ => self.inner.simplify(args, info),
        }
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let field = self.inner.return_field_from_args(args)?;
        Ok(match self.rule {
            Rule::IsNan => Arc::new(field.as_ref().clone().with_nullable(false)),
            _ => field,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        if self.rule == Rule::Sqrt
            && args.args.len() == 1
            && args.args[0].data_type() == DataType::Float64
        {
            return match &args.args[0] {
                ColumnarValue::Scalar(datafusion::common::ScalarValue::Float64(value)) => {
                    Ok(ColumnarValue::Scalar(
                        datafusion::common::ScalarValue::Float64(value.map(f64::sqrt)),
                    ))
                }
                value => {
                    let input = value.to_array(rows)?;
                    let output: datafusion::arrow::array::Float64Array =
                        datafusion::arrow::compute::unary(
                            input.as_primitive::<Float64Type>(),
                            f64::sqrt,
                        );
                    Ok(ColumnarValue::Array(Arc::new(output)))
                }
            };
        }
        let inputs = match self.rule {
            Rule::Logarithm | Rule::IsNan => Some(
                args.args
                    .iter()
                    .map(|arg| arg.to_array(rows))
                    .collect::<Result<Vec<_>>>()?,
            ),
            _ => None,
        };
        let scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let result = self.inner.invoke_with_args(args)?;
        let Some(inputs) = inputs else {
            return Ok(result);
        };
        let output = result.to_array(rows)?;
        let output: ArrayRef = match self.rule {
            // Spark's Logarithm is NULL for non-positive input (and base).
            Rule::Logarithm => {
                let mut positive = BooleanArray::from(vec![true; rows]);
                for input in &inputs {
                    if input.data_type() != &DataType::Float64 {
                        continue;
                    }
                    let zero = datafusion::arrow::array::Float64Array::new_scalar(0.0);
                    let above = gt(input.as_primitive::<Float64Type>(), &zero)?;
                    // NULL inputs already yield NULL; keep them `true` here.
                    let above = datafusion::arrow::compute::kernels::zip::zip(
                        &is_not_null(&above)?,
                        &above,
                        &BooleanArray::new_scalar(true),
                    )?;
                    positive = and(&positive, above.as_boolean())?;
                }
                nullif(&output, &not(&positive)?)?
            }
            Rule::IsNan => Arc::new(
                output
                    .as_boolean()
                    .iter()
                    .map(|value| Some(value.unwrap_or(false)))
                    .collect::<BooleanArray>(),
            ),
            _ => output,
        };
        Ok(if scalar {
            ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&output, 0)?)
        } else {
            ColumnarValue::Array(output)
        })
    }
}

/// Wraps the session's current definition of each listed function.
pub(crate) fn wrap_registered(context: &datafusion::prelude::SessionContext) {
    use datafusion::execution::FunctionRegistry;
    wrap_aggregates(context);
    for (name, rule) in FUNCTIONS {
        let Ok(inner) = context.udf(name) else {
            continue;
        };
        let volatility = inner.signature().volatility;
        context.register_udf(ScalarUDF::new_from_impl(SparkCoerced {
            inner: inner.as_ref().clone(),
            rule: *rule,
            signature: Signature::user_defined(volatility),
        }));
    }
}

/// Aggregates whose STRING inputs Spark casts to DOUBLE.
const AGGREGATES: &[&str] = &[
    "regr_avgx",
    "regr_avgy",
    "regr_count",
    "regr_intercept",
    "regr_slope",
    "try_sum",
];

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkCoercedAggregate {
    inner: datafusion::logical_expr::AggregateUDF,
    signature: Signature,
}

impl datafusion::logical_expr::AggregateUDFImpl for SparkCoercedAggregate {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let fields = arg_types
            .iter()
            .enumerate()
            .map(|(index, data_type)| {
                let data_type = if is_string(data_type) {
                    DataType::Float64
                } else {
                    data_type.clone()
                };
                Arc::new(Field::new(format!("c{index}"), data_type, true))
            })
            .collect::<Vec<FieldRef>>();
        Ok(fields_with_udf(&fields, &self.inner)?
            .iter()
            .map(|field| field.data_type().clone())
            .collect())
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        self.inner.return_field(arg_fields)
    }

    fn accumulator(
        &self,
        args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> Result<Box<dyn datafusion::logical_expr::Accumulator>> {
        self.inner.accumulator(args)
    }

    fn state_fields(
        &self,
        args: datafusion::logical_expr::function::StateFieldsArgs,
    ) -> Result<Vec<FieldRef>> {
        self.inner.state_fields(args)
    }

    fn groups_accumulator_supported(
        &self,
        args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> bool {
        self.inner.groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(
        &self,
        args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> Result<Box<dyn datafusion::logical_expr::GroupsAccumulator>> {
        self.inner.create_groups_accumulator(args)
    }

    fn is_nullable(&self) -> bool {
        self.inner.is_nullable()
    }

    fn default_value(&self, data_type: &DataType) -> Result<datafusion::common::ScalarValue> {
        self.inner.default_value(data_type)
    }
}

fn wrap_aggregates(context: &datafusion::prelude::SessionContext) {
    use datafusion::execution::FunctionRegistry;
    for name in AGGREGATES {
        let Ok(inner) = context.udaf(name) else {
            continue;
        };
        let volatility = inner.signature().volatility;
        context.register_udaf(datafusion::logical_expr::AggregateUDF::new_from_impl(
            SparkCoercedAggregate {
                inner: inner.as_ref().clone(),
                signature: Signature::user_defined(volatility),
            },
        ));
    }
}
