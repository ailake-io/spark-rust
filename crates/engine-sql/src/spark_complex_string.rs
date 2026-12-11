//! Spark's `CAST(<array|map|struct> AS STRING)`: `[1, null, 3]`,
//! `{1 -> a, 2 -> b}` and `{1, b}`, with nested values unquoted and nested
//! NULLs printed as `null`. DataFusion cannot cast maps or structs to strings
//! and prints nested NULLs as empty text, so an analyzer rule replaces those
//! casts with a formatting function. Leaf values use the engine's own cast.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result, plan_err};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    Cast, ColumnarValue, Expr, ExprSchemable, LogicalPlan, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, TryCast, Volatility,
};
use datafusion::optimizer::AnalyzerRule;

#[derive(Debug, Default)]
pub(crate) struct SparkComplexStringRule;

impl AnalyzerRule for SparkComplexStringRule {
    fn name(&self) -> &str {
        "spark_complex_to_string"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            let schema = merge_schema(&plan.inputs());
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let rewritten = expr.transform_up(|expr| {
                    let (Expr::Cast(Cast { expr: inner, field })
                    | Expr::TryCast(TryCast { expr: inner, field })) = &expr
                    else {
                        return Ok(Transformed::no(expr));
                    };
                    let data_type = field.data_type();
                    if !matches!(
                        data_type,
                        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                    ) || !inner.get_type(&schema).is_ok_and(|t| is_complex(&t))
                    {
                        return Ok(Transformed::no(expr));
                    }
                    let formatted = Expr::ScalarFunction(ScalarFunction::new_udf(
                        Arc::new(ScalarUDF::new_from_impl(ComplexToString::new())),
                        vec![inner.as_ref().clone()],
                    ));
                    let formatted = if data_type == &DataType::Utf8 {
                        formatted
                    } else {
                        formatted.cast_to(data_type, &schema)?
                    };
                    Ok(Transformed::yes(formatted))
                })?;
                Ok(rewritten.update_data(|expr| name.restore(expr)))
            })
        })
        .map(|transformed| transformed.data)
    }
}

fn is_complex(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(..)
            | DataType::Map(..)
            | DataType::Struct(_)
    )
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ComplexToString {
    signature: Signature,
}

impl ComplexToString {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ComplexToString {
    fn name(&self) -> &str {
        "spark_complex_to_string"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [value] = args.args.as_slice() else {
            return plan_err!("spark_complex_to_string expects one argument");
        };
        let scalar = matches!(value, ColumnarValue::Scalar(_));
        let array = value.to_array(args.number_rows)?;
        let strings: ArrayRef = Arc::new(StringArray::from(format_values(&array)?));
        if scalar {
            datafusion::common::ScalarValue::try_from_array(&strings, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(strings))
        }
    }
}

fn join(values: Vec<Option<String>>) -> String {
    values
        .into_iter()
        .map(|value| value.unwrap_or_else(|| "null".into()))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Spark's `INTERVAL 'd hh:mm:ss[.f]' DAY TO SECOND` text.
fn day_time_interval(nanos: i64) -> String {
    let sign = if nanos < 0 { "-" } else { "" };
    let n = nanos.unsigned_abs();
    let (s, frac) = (n / 1_000_000_000, n % 1_000_000_000);
    let fraction = if frac == 0 {
        String::new()
    } else {
        format!(".{}", format!("{frac:09}").trim_end_matches('0'))
    };
    format!(
        "INTERVAL '{sign}{} {:02}:{:02}:{:02}{fraction}' DAY TO SECOND",
        s / 86_400,
        s / 3600 % 24,
        s / 60 % 60,
        s % 60
    )
}

/// Each row as Spark prints it; `None` for NULL rows.
fn format_values(array: &ArrayRef) -> Result<Vec<Option<String>>> {
    // ponytail: formats nested lists/maps row by row; batch the child once if this gets hot.
    let row = |index: usize, inner: Result<String>| -> Result<Option<String>> {
        if array.is_null(index) {
            Ok(None)
        } else {
            inner.map(Some)
        }
    };
    match array.data_type() {
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            (0..list.len())
                .map(|i| {
                    row(
                        i,
                        format_values(&list.value(i)).map(|v| format!("[{}]", join(v))),
                    )
                })
                .collect()
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            (0..list.len())
                .map(|i| {
                    row(
                        i,
                        format_values(&list.value(i)).map(|v| format!("[{}]", join(v))),
                    )
                })
                .collect()
        }
        DataType::FixedSizeList(..) => {
            let list = array.as_fixed_size_list();
            (0..list.len())
                .map(|i| {
                    row(
                        i,
                        format_values(&list.value(i)).map(|v| format!("[{}]", join(v))),
                    )
                })
                .collect()
        }
        DataType::Map(..) => {
            let map = array.as_map();
            (0..map.len())
                .map(|i| {
                    row(i, {
                        let entries = map.value(i);
                        let keys = format_values(entries.column(0));
                        let values = format_values(entries.column(1));
                        keys.and_then(|keys| {
                            let pairs = keys
                                .into_iter()
                                .zip(values?)
                                .map(|(key, value)| {
                                    format!(
                                        "{} -> {}",
                                        key.unwrap_or_else(|| "null".into()),
                                        value.unwrap_or_else(|| "null".into())
                                    )
                                })
                                .collect::<Vec<_>>();
                            Ok(format!("{{{}}}", pairs.join(", ")))
                        })
                    })
                })
                .collect()
        }
        data_type if crate::spark_variant::is_variant_type(data_type) => {
            crate::spark_variant::cast_strings(array)
        }
        DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano) => {
            let strings = cast(array, &DataType::Utf8)?;
            Ok(array
                .as_primitive::<datafusion::arrow::datatypes::IntervalMonthDayNanoType>()
                .iter()
                .zip(strings.as_string::<i32>().iter())
                .map(|(value, text)| {
                    value.map(|v| match v.months {
                        // Day-time intervals (the only kind without months).
                        0 => day_time_interval(
                            i64::from(v.days) * 86_400_000_000_000 + v.nanoseconds,
                        ),
                        _ => text.unwrap_or_default().to_owned(),
                    })
                })
                .collect())
        }
        DataType::Duration(_) => {
            let nanos = cast(
                array,
                &DataType::Duration(datafusion::arrow::datatypes::TimeUnit::Nanosecond),
            )?;
            Ok(nanos
                .as_primitive::<datafusion::arrow::datatypes::DurationNanosecondType>()
                .iter()
                .map(|value| value.map(day_time_interval))
                .collect())
        }
        DataType::Struct(_) => {
            let fields = array
                .as_struct()
                .columns()
                .iter()
                .map(format_values)
                .collect::<Result<Vec<_>>>()?;
            (0..array.len())
                .map(|i| {
                    let values = fields.iter().map(|field| field[i].clone()).collect();
                    row(i, Ok(format!("{{{}}}", join(values))))
                })
                .collect()
        }
        _ => {
            let strings = cast(array, &DataType::Utf8)?;
            Ok(strings
                .as_string::<i32>()
                .iter()
                .map(|value| value.map(str::to_owned))
                .collect())
        }
    }
}
