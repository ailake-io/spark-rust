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
    /// `pmod`, like `%`: STRING is BIGINT next to an integral operand,
    /// DOUBLE otherwise.
    Pmod,
    /// `shiftleft`/`shiftright`: STRING becomes INT.
    Shift,
    /// `substring(STRING, INT, INT)`: a number or boolean input is its text.
    TextSlice,
    /// `lpad`/`rpad(STRING, INT, STRING)`.
    Pad,
    /// The first `n` arguments as `NumberText`, the rest STRING -> INT.
    TextThenInt(usize),
    /// `round`/`bround`: a STRING value becomes DOUBLE (the scale stays).
    FirstStringToDouble,
    /// A TIMESTAMP first argument becomes DATE (`last_day`, `trunc`);
    /// with `DateSlice` later STRING arguments become INT (`date_add`).
    DateFirst,
    DateSlice,
    /// No implicit cast: wrapped for Spark's input type check only.
    Keep,
    /// Argument `n` as `NumberText` (`date_format(dt, 1)`).
    TextAt(usize),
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
    ("power", Rule::Double),
    ("radians", Rule::Double),
    ("rint", Rule::Double),
    ("sec", Rule::Double),
    ("signum", Rule::Double),
    ("sign", Rule::Double),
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
    ("negative", Rule::StringToDouble),
    ("positive", Rule::StringToDouble),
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
    ("substr", Rule::TextSlice),
    ("substring", Rule::TextSlice),
    ("lpad", Rule::Pad),
    ("rpad", Rule::Pad),
    ("trim", Rule::NumberText),
    ("ltrim", Rule::NumberText),
    ("rtrim", Rule::NumberText),
    ("btrim", Rule::NumberText),
    ("instr", Rule::TextThenInt(2)),
    ("startswith", Rule::NumberText),
    ("endswith", Rule::NumberText),
    ("contains", Rule::NumberText),
    ("octet_length", Rule::NumberText),
    ("bit_length", Rule::NumberText),
    ("reverse", Rule::NumberText),
    ("locate", Rule::TextThenInt(2)),
    ("left", Rule::TextThenInt(1)),
    ("right", Rule::TextThenInt(1)),
    ("round", Rule::FirstStringToDouble),
    ("to_date", Rule::NumberText),
    ("bround", Rule::FirstStringToDouble),
    ("date_add", Rule::DateSlice),
    ("date_sub", Rule::DateSlice),
    ("add_months", Rule::DateSlice),
    ("last_day", Rule::DateFirst),
    ("trunc", Rule::DateFirst),
    ("next_day", Rule::DateFirst),
    ("length", Rule::NumberText),
    ("char_length", Rule::NumberText),
    ("character_length", Rule::NumberText),
    ("repeat", Rule::TextThenInt(1)),
    ("hex", Rule::BooleanText),
    ("abs", Rule::StringToDouble),
    ("spark_negate", Rule::StringToDouble),
    ("spark_positive", Rule::StringToDouble),
    ("pmod", Rule::Pmod),
    ("shiftleft", Rule::Shift),
    ("shiftright", Rule::Shift),
    ("shiftrightunsigned", Rule::Shift),
    ("hour", Rule::Keep),
    ("minute", Rule::Keep),
    ("second", Rule::Keep),
    ("date_format", Rule::TextAt(1)),
    ("bit_count", Rule::Keep),
    ("unix_timestamp", Rule::Keep),
    ("to_unix_timestamp", Rule::Keep),
    ("from_unixtime", Rule::Keep),
    ("months_between", Rule::Keep),
    ("datediff", Rule::Keep),
    ("base64", Rule::Keep),
    ("make_date", Rule::Keep),
    ("nanvl", Rule::Keep),
];

fn numeric_like(data_type: &DataType) -> bool {
    data_type.is_numeric() || is_string(data_type) || data_type == &DataType::Null
}

fn datetime_like(data_type: &DataType) -> bool {
    is_datetime(data_type)
        || is_string(data_type)
        || matches!(data_type, DataType::Null | DataType::Time32(_) | DataType::Time64(_))
}

/// Spark's required type of argument `index` (the wording of its
/// UNEXPECTED_INPUT_TYPE) and the inputs it casts to it implicitly.
fn spark_input(rule: Rule, name: &str, index: usize, args: usize) -> Option<(&'static str, fn(&DataType) -> bool)> {
    Some(match (name, index) {
        ("ceil" | "floor", 0) if args == 1 => ("(\"DOUBLE\" or \"DECIMAL\" or \"BIGINT\")", numeric_like),
        ("ceil" | "floor", 0) => ("\"DECIMAL\"", numeric_like),
        ("round" | "bround", 0) => ("\"NUMERIC\"", numeric_like),
        ("sign" | "signum", 0) => (
            "(\"DOUBLE\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL DAY TO SECOND\")",
            |t| numeric_like(t) || matches!(t, DataType::Interval(_) | DataType::Duration(_)),
        ),
        ("factorial", 0) | ("make_date", _) => ("\"INT\"", numeric_like),
        ("bin", 0) | ("from_unixtime", 0) => ("\"BIGINT\"", numeric_like),
        ("isnan", 0) | ("nanvl", _) => ("(\"DOUBLE\" or \"FLOAT\")", numeric_like),
        ("width_bucket", 0) => (
            "(\"DOUBLE\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL DAY TO SECOND\")",
            |t| numeric_like(t) || matches!(t, DataType::Interval(_) | DataType::Duration(_)),
        ),
        ("date_add" | "date_sub", 1) => (
            "(\"INT\" or \"SMALLINT\" or \"TINYINT\")",
            |t| matches!(t, DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Null) || is_string(t),
        ),
        ("bit_count", 0) => (
            "(\"INTEGRAL\" or \"BOOLEAN\")",
            |t| t.is_integer() || is_string(t) || matches!(t, DataType::Boolean | DataType::Null),
        ),
        ("date_add" | "date_sub" | "add_months" | "last_day" | "trunc" | "next_day", 0)
        | ("datediff", 0 | 1) => ("\"DATE\"", datetime_like),
        ("hour" | "minute" | "second", 0) => ("\"(TIMESTAMP OR TIMESTAMP WITHOUT TIME ZONE)\"", datetime_like),
        ("date_format", 0) => (
            "(\"TIMESTAMP\" or \"TIME\" or \"(TIMESTAMP_LTZ(P) OR TIMESTAMP_NTZ(P) WITH P IN [7, 9])\")",
            datetime_like,
        ),
        ("unix_timestamp" | "to_unix_timestamp", 0) => (
            "(\"STRING\" or \"DATE\" or \"TIMESTAMP\" or \"TIMESTAMP_NTZ\" or \"(TIMESTAMP_LTZ(P) OR TIMESTAMP_NTZ(P) WITH P IN [7, 9])\")",
            datetime_like,
        ),
        ("date_trunc", 1) => (
            "(\"TIMESTAMP\" or \"(TIMESTAMP_LTZ(P) OR TIMESTAMP_NTZ(P) WITH P IN [7, 9])\")",
            datetime_like,
        ),
        ("months_between", 0 | 1) => ("\"TIMESTAMP\"", datetime_like),
        ("base64", 0) => ("\"BINARY\"", |t| is_binary(t) || is_string(t) || t == &DataType::Null),
        _ if matches!(rule, Rule::Double | Rule::Sqrt | Rule::Logarithm) => ("\"DOUBLE\"", numeric_like),
        _ => return None,
    })
}

/// Spark's UNEXPECTED_INPUT_TYPE for the first argument Spark cannot cast;
/// the SQL error translator puts the call's and argument's texts in.
fn check_spark_inputs(rule: Rule, name: &str, arg_types: &[DataType]) -> Result<()> {
    match input_type_error(rule, name, arg_types) {
        Some(message) => datafusion::common::plan_err!("{message}"),
        None => Ok(()),
    }
}

fn input_type_error(rule: Rule, name: &str, arg_types: &[DataType]) -> Option<String> {
    arg_types.iter().enumerate().find_map(|(index, data_type)| {
        let (required, accepts) = spark_input(rule, name, index, arg_types.len())?;
        (!accepts(data_type)).then(|| format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{name}(?)\" due to data type mismatch: The {} parameter requires the {required} type, however \"?\" has the type \"{}\". SQLSTATE: 42K09",
            crate::spark_error_sql::ordinal(index),
            crate::spark_error_sql::type_sql(data_type)
        ))
    })
}

/// [`input_type_error`] for a function DataFusion's signature refused
/// (`date_trunc`, rebuilt per session time zone, is not wrapped).
pub(crate) fn signature_input_error(name: &str, arg_types: &[DataType]) -> Option<String> {
    let rule = FUNCTIONS
        .iter()
        .find(|(listed, _)| listed.eq_ignore_ascii_case(name))
        .map_or(Rule::Keep, |(_, rule)| *rule);
    input_type_error(rule, &name.to_ascii_lowercase(), arg_types)
}

fn is_string(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn map_type(rule: Rule, index: usize, data_type: &DataType, args: &[DataType]) -> DataType {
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
                && (numeric_or_text
                    || is_binary(data_type)
                    || is_datetime(data_type)
                    || data_type == &DataType::Boolean) =>
        {
            DataType::Utf8
        }
        Rule::SubstringIndex if index == 2 && numeric_or_text && !is_string(data_type) => {
            DataType::Int32
        }
        Rule::SubstringIndex if index < 2 && !is_string(data_type) => DataType::Utf8,
        Rule::NumberText if numeric_or_text || is_datetime(data_type) || data_type == &DataType::Boolean => {
            if is_string(data_type) {
                data_type.clone()
            } else {
                DataType::Utf8
            }
        }
        Rule::BooleanText if data_type == &DataType::Boolean || is_datetime(data_type) => DataType::Utf8,
        Rule::Slice if index > 0 && is_string(data_type) => DataType::Int32,
        Rule::Pmod if is_string(data_type) => {
            if args.get(1 - index.min(1)).is_some_and(DataType::is_integer) {
                DataType::Int64
            } else {
                DataType::Float64
            }
        }
        // Spark's shifts take INT (or BIGINT first): a float, decimal or
        // text becomes INT.
        Rule::Shift
            if is_string(data_type)
                || data_type.is_floating()
                || matches!(data_type, DataType::Decimal128(..) | DataType::Decimal256(..))
                || (index == 1 && data_type == &DataType::Int64) =>
        {
            DataType::Int32
        }
        Rule::TextSlice | Rule::Pad | Rule::TextThenInt(_) => {
            let text = match rule {
                Rule::TextSlice => index == 0,
                Rule::Pad => index != 1,
                Rule::TextThenInt(n) => index < n,
                _ => false,
            };
            if text {
                map_type(Rule::NumberText, index, data_type, args)
            } else if is_string(data_type) {
                DataType::Int32
            } else {
                data_type.clone()
            }
        }
        Rule::FirstStringToDouble if index == 0 && is_string(data_type) => DataType::Float64,
        Rule::DateFirst | Rule::DateSlice if index == 0 && matches!(data_type, DataType::Timestamp(..)) => {
            DataType::Date32
        }
        Rule::DateSlice if index > 0 && is_string(data_type) => DataType::Int32,
        Rule::TextAt(n) if index == n => map_type(Rule::NumberText, index, data_type, args),
        _ => data_type.clone(),
    }
}

/// Whether `name`'s argument `index` is cast to STRING when it is a
/// timestamp (the analyzer then formats it the Spark way first).
pub(crate) fn temporal_as_text(name: &str, index: usize) -> bool {
    let timestamp = DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None);
    FUNCTIONS
        .iter()
        .find(|(listed, _)| listed.eq_ignore_ascii_case(name))
        .is_some_and(|(_, rule)| map_type(*rule, index, &timestamp, &[]) == DataType::Utf8)
}

fn is_datetime(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Date32 | DataType::Date64 | DataType::Timestamp(..))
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
    /// Spark's name of the function (the inner one's may be an alias).
    listed: &'static str,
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
        check_spark_inputs(self.rule, self.listed, arg_types)?;
        let fields = arg_types
            .iter()
            .enumerate()
            .map(|(index, data_type)| {
                Arc::new(Field::new(
                    format!("c{index}"),
                    map_type(self.rule, index, data_type, arg_types),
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

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        // Spark's one-argument `log` is the natural logarithm; DataFusion's
        // is base 10.
        if self.inner.name() == "log" && args.args.len() == 1 {
            args.args.insert(
                0,
                ColumnarValue::Scalar(datafusion::common::ScalarValue::Float64(Some(std::f64::consts::E))),
            );
            args.arg_fields.insert(0, Arc::new(Field::new("base", DataType::Float64, false)));
        }
        if let Some(result) = strict_math(self.inner.name(), &args.args, rows)? {
            return Ok(result);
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
            listed: name,
            rule: *rule,
            signature: Signature::user_defined(volatility),
        }));
    }
}

/// Aggregates whose STRING inputs Spark casts to DOUBLE.
const AGGREGATES: &[&str] = &[
    "regr_avgx",
    "regr_avgy",
    "percentile",
    "regr_count",
    "regr_intercept",
    "regr_slope",
    "try_sum",
    "stddev",
    "stddev_samp",
    "stddev_pop",
    "variance",
    "var_samp",
    "var_pop",
];

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkCoercedAggregate {
    inner: datafusion::logical_expr::AggregateUDF,
    listed: &'static str,
    signature: Signature,
    /// The type a STRING input becomes.
    target: DataType,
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
        if self.listed.starts_with("std") || self.listed.starts_with("var") {
            check_spark_inputs(Rule::Double, self.listed, arg_types)?;
        }
        let fields = arg_types
            .iter()
            .enumerate()
            .map(|(index, data_type)| {
                let data_type = if is_string(data_type)
                    || self.inner.name() == "try_sum" && matches!(data_type, DataType::Timestamp(..))
                {
                    self.target.clone()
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
    // Spark's boolean aggregates cast a STRING input to BOOLEAN.
    let boolean = ["bool_and", "bool_or", "every", "some", "any"];
    for (name, target) in AGGREGATES
        .iter()
        .map(|name| (*name, DataType::Float64))
        .chain(boolean.into_iter().map(|name| (name, DataType::Boolean)))
    {
        let Ok(inner) = context.udaf(name) else {
            continue;
        };
        let volatility = inner.signature().volatility;
        context.register_udaf(datafusion::logical_expr::AggregateUDF::new_from_impl(
            SparkCoercedAggregate {
                inner: inner.as_ref().clone(),
                listed: name,
                signature: Signature::user_defined(volatility),
                target,
            },
        ));
    }
}

/// Spark evaluates these with Java's `StrictMath` (fdlibm); `libm` is the
/// same algorithm, so the last bit matches where the platform libm differs.
fn strict_unary(name: &str) -> Option<fn(f64) -> f64> {
    Some(match name {
        "sin" => libm::sin,
        "cos" => libm::cos,
        "tan" => libm::tan,
        "asin" => libm::asin,
        "acos" => libm::acos,
        "atan" => libm::atan,
        "sinh" => libm::sinh,
        "cosh" => libm::cosh,
        "tanh" => libm::tanh,
        "cbrt" => fdlibm_cbrt,
        "exp" => libm::exp,
        "expm1" => libm::expm1,
        // NaN for negatives (DataFusion's sqrt errors instead).
        "sqrt" => libm::sqrt,
        "csc" => |x| 1.0 / libm::sin(x),
        "sec" => |x| 1.0 / libm::cos(x),
        "cot" => |x| 1.0 / libm::tan(x),
        _ => return None,
    })
}

fn strict_binary(name: &str) -> Option<fn(f64, f64) -> f64> {
    Some(match name {
        "pow" | "power" => libm::pow,
        "atan2" => libm::atan2,
        "hypot" => libm::hypot,
        _ => return None,
    })
}

fn strict_math(name: &str, args: &[ColumnarValue], rows: usize) -> Result<Option<ColumnarValue>> {
    use datafusion::arrow::array::Float64Array;
    use datafusion::common::ScalarValue;
    if !args.iter().all(|arg| arg.data_type() == DataType::Float64) {
        return Ok(None);
    }
    let scalar = |index: usize| match &args[index] {
        ColumnarValue::Scalar(ScalarValue::Float64(value)) => Some(*value),
        _ => None,
    };
    let array = |index: usize| -> Result<Float64Array> {
        Ok(args[index]
            .to_array(rows)?
            .as_primitive::<Float64Type>()
            .clone())
    };
    match (args.len(), strict_unary(name), strict_binary(name)) {
        (1, Some(function), _) => Ok(Some(match scalar(0) {
            Some(value) => ColumnarValue::Scalar(ScalarValue::Float64(value.map(function))),
            None => ColumnarValue::Array(Arc::new(datafusion::arrow::compute::unary::<
                _,
                _,
                Float64Type,
            >(&array(0)?, function))),
        })),
        (2, _, Some(function)) => Ok(Some(match (scalar(0), scalar(1)) {
            (Some(left), Some(right)) => ColumnarValue::Scalar(ScalarValue::Float64(
                left.zip(right).map(|(left, right)| function(left, right)),
            )),
            _ => ColumnarValue::Array(Arc::new(datafusion::arrow::compute::binary::<
                _,
                _,
                _,
                Float64Type,
            >(&array(0)?, &array(1)?, function)?)),
        })),
        _ => Ok(None),
    }
}

/// fdlibm `s_cbrt.c`, which Java's `StrictMath.cbrt` ports (musl/libm use
/// FreeBSD's revised version, which rounds differently).
fn fdlibm_cbrt(x: f64) -> f64 {
    const B1: u32 = 715_094_163;
    const B2: u32 = 696_219_795;
    const C: f64 = 5.428_571_428_571_428_159_06e-01;
    const D: f64 = -7.053_061_224_489_796_110_50e-01;
    const E: f64 = 1.414_285_714_285_714_368_19;
    const F: f64 = 1.607_142_857_142_857_206_30;
    const G: f64 = 3.571_428_571_428_571_507_87e-01;
    let high = |v: f64| (v.to_bits() >> 32) as u32;
    let low = |v: f64| v.to_bits() as u32;
    let with_high = |v: f64, h: u32| f64::from_bits(((h as u64) << 32) | low(v) as u64);
    let with_low = |v: f64, l: u32| f64::from_bits(((high(v) as u64) << 32) | l as u64);

    let mut hx = high(x);
    let sign = hx & 0x8000_0000;
    hx ^= sign;
    if hx >= 0x7ff0_0000 {
        return x + x;
    }
    if (hx | low(x)) == 0 {
        return x;
    }
    let x = with_high(x, hx);
    let mut t = 0.0f64;
    if hx < 0x0010_0000 {
        t = with_high(t, 0x4350_0000);
        t *= x;
        t = with_high(t, high(t) / 3 + B2);
    } else {
        t = with_high(t, hx / 3 + B1);
    }
    let r = t * t / x;
    let s = C + r * t;
    t *= G + F / (s + E + D / s);
    t = with_low(t, 0);
    t = with_high(t, high(t) + 1);
    let s = t * t;
    let mut r = x / s;
    let w = t + t;
    r = (r - t) / (w + r);
    t += t * r;
    with_high(t, high(t) | sign)
}

#[cfg(test)]
mod strict_math_tests {
    #[test]
    fn cbrt_matches_java_strict_math() {
        assert_eq!(super::fdlibm_cbrt(2.5), 1.357_208_808_297_453_2);
        assert_eq!(super::fdlibm_cbrt(-27.0), -3.0);
        assert_eq!(super::fdlibm_cbrt(0.0), 0.0);
    }
}
