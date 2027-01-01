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
    /// Only BOOLEAN and BINARY become STRING (`to_timestamp(true)` parses "true").
    OnlyBooleanText,
    /// Arguments after the first as `NumberText` (`elt(1, ts)`).
    TailText,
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
    /// A first argument that is not an integer becomes BIGINT
    /// (`from_unixtime('7')`).
    FirstBigint,
    /// A STRING first argument becomes DECIMAL(38, 18) (`to_char('7', '999')`).
    FirstTextToDecimal,
    /// `make_timestamp`'s seconds: a STRING becomes DECIMAL(16, 6).
    SecondsDecimal,
    /// `decode(STRING, charset)`: the text becomes BINARY.
    FirstTextToBinary,
    /// A DATE first argument becomes TIMESTAMP (`to_utc_timestamp(dt, tz)`).
    FirstDateToTimestamp,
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
    ("trim", Rule::Text),
    ("ltrim", Rule::Text),
    ("rtrim", Rule::Text),
    ("btrim", Rule::Text),
    ("instr", Rule::TextThenInt(2)),
    ("startswith", Rule::NumberText),
    ("endswith", Rule::NumberText),
    ("contains", Rule::NumberText),
    ("octet_length", Rule::NumberText),
    ("bit_length", Rule::NumberText),
    ("reverse", Rule::NumberText),
    ("locate", Rule::TextThenInt(2)),
    ("left", Rule::TextSlice),
    ("right", Rule::TextThenInt(1)),
    ("round", Rule::FirstStringToDouble),
    ("to_date", Rule::Text),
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
    ("from_unixtime", Rule::FirstBigint),
    ("months_between", Rule::Keep),
    ("datediff", Rule::Keep),
    ("base64", Rule::Keep),
    ("make_date", Rule::Int),
    ("nanvl", Rule::Keep),
    ("replace", Rule::Text),
    ("translate", Rule::Text),
    ("split", Rule::TextThenInt(2)),
    ("regexp_replace", Rule::TextThenInt(3)),
    ("levenshtein", Rule::TextThenInt(2)),
    ("encode", Rule::NumberText),
    ("overlay", Rule::TextAt(0)),
    ("format_string", Rule::Keep),
    ("to_number", Rule::TextAt(0)),
    ("try_to_number", Rule::TextAt(0)),
    ("to_char", Rule::FirstTextToDecimal),
    ("to_varchar", Rule::FirstTextToDecimal),
    ("decode", Rule::FirstTextToBinary),
    ("from_utc_timestamp", Rule::FirstDateToTimestamp),
    ("to_utc_timestamp", Rule::FirstDateToTimestamp),
    ("array_distinct", Rule::Keep),
    ("array_join", Rule::Keep),
    ("flatten", Rule::Keep),
    ("chr", Rule::Keep),
    ("char", Rule::Keep),
    ("soundex", Rule::Keep),
    ("timestampadd", Rule::Keep),
    ("date_from_unix_date", Rule::Int),
    ("array_compact", Rule::Keep),
    ("array_position", Rule::Keep),
    ("spark_array_position", Rule::Keep),
    ("element_at", Rule::Keep),
    ("concat", Rule::Keep),
    ("arrays_zip", Rule::Keep),
    ("map_from_entries", Rule::Keep),
    ("str_to_map", Rule::Keep),
    ("from_json", Rule::Keep),
    ("get_json_object", Rule::Keep),
    ("json_array_length", Rule::Keep),
    ("json_object_keys", Rule::Keep),
    ("conv", Rule::Keep),
    ("find_in_set", Rule::Keep),
    ("space", Rule::Int),
    ("unix_date", Rule::Keep),
    ("unix_seconds", Rule::Keep),
    ("unix_millis", Rule::Keep),
    ("unix_micros", Rule::Keep),
    ("to_timestamp", Rule::OnlyBooleanText),
    ("try_to_timestamp", Rule::OnlyBooleanText),
    ("elt", Rule::TailText),
    ("sequence", Rule::Pmod),
    ("make_timestamp", Rule::SecondsDecimal),
    ("timestamp_seconds", Rule::Keep),
    ("timestamp_millis", Rule::Keep),
    ("timestamp_micros", Rule::Keep),
    ("array_union", Rule::Keep),
    ("array_intersect", Rule::Keep),
    ("array_except", Rule::Keep),
    ("arrays_overlap", Rule::Keep),
    ("array_remove", Rule::Keep),
    ("array_insert", Rule::Keep),
    ("map_contains_key", Rule::Keep),
    ("map_concat", Rule::Keep),
    ("to_json", Rule::Keep),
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
            |t| t.is_integer() || matches!(t, DataType::Boolean | DataType::Null),
        ),
        ("array_distinct", 0) => ("\"ARRAY\"", listish),
        ("array_compact" | "array_position" | "spark_array_position" | "slice", 0) | ("arrays_zip", _) => ("\"ARRAY\"", listish),
        ("map_from_entries", 0) => ("\"ARRAY\" of pair \"STRUCT\"", |t| match t {
            DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
                matches!(item.data_type(), DataType::Struct(fields) if fields.len() == 2)
                    || item.data_type() == &DataType::Null
            }
            other => other == &DataType::Null,
        }),
        ("str_to_map" | "from_json" | "get_json_object" | "json_array_length" | "json_object_keys", 0) => {
            ("\"STRING\"", |t| is_string(t) || t == &DataType::Null)
        }
        (
            "ascii" | "conv" | "find_in_set" | "lpad" | "rpad" | "luhn_check" | "repeat" | "substring_index",
            0,
        ) => ("\"STRING\"", atomic),
        ("hex", 0) => ("(\"BIGINT\" or \"BINARY\" or \"STRING\")", atomic),
        ("space", 0) => ("\"INT\"", numeric_like),
        ("length", 0) => ("(\"STRING\" or \"BINARY\")", atomic),
        ("substring" | "substr", 0) => ("(\"STRING\" or \"BINARY\")", atomic),
        ("instr", 0 | 1) | ("locate" | "position", 0 | 1) => ("\"STRING\"", atomic),
        (
            "split" | "regexp_replace" | "translate" | "initcap" | "trim" | "ltrim" | "rtrim" | "btrim"
            | "startswith" | "endswith" | "contains",
            0,
        ) => ("\"STRING\"", atomic),
        ("reverse", 0) => (
            "(\"STRING\" or \"BINARY\" or \"ARRAY\")",
            |t| !matches!(t, DataType::Map(..) | DataType::Struct(_)),
        ),
        ("concat", _) => (
            "(\"STRING\" or \"BINARY\" or \"ARRAY\")",
            |t| !matches!(t, DataType::Map(..) | DataType::Struct(_)),
        ),
        ("positive", 0) => (
            "(\"NUMERIC\" or \"INTERVAL DAY TO SECOND\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL\")",
            |t| numeric_like(t) || matches!(t, DataType::Interval(_) | DataType::Duration(_)),
        ),
        ("elt", 1..) => ("\"STRING\" or \"BINARY\"", atomic),
        ("date_from_unix_date", 0) => ("\"INT\"", numeric_like),
        ("unix_date", 0) => ("\"DATE\"", |t| matches!(t, DataType::Date32 | DataType::Date64 | DataType::Null)),
        ("unix_seconds" | "unix_millis" | "unix_micros", 0) => (
            "(\"(TIMESTAMP OR TIMESTAMP WITHOUT TIME ZONE)\" or \"(TIMESTAMP_LTZ(P) OR TIMESTAMP_NTZ(P) WITH P IN [7, 9])\")",
            |t| matches!(t, DataType::Timestamp(..) | DataType::Null),
        ),
        ("to_date", 0) => ("(\"STRING\" or \"DATE\" or \"TIMESTAMP\" or \"TIMESTAMP_NTZ\")", atomic),
        ("to_timestamp" | "try_to_timestamp", 0) => (
            "(\"STRING\" or \"DATE\" or \"TIMESTAMP\" or \"TIMESTAMP_NTZ\" or \"NUMERIC\")",
            atomic,
        ),
        ("make_timestamp", 5) => ("\"DECIMAL(16,6)\"", numeric_like),
        ("timestamp_seconds", 0) => ("\"NUMERIC\"", |t| t.is_numeric() || t == &DataType::Null),
        ("timestamp_millis" | "timestamp_micros", 0) => ("\"INTEGRAL\"", |t| t.is_integer() || t == &DataType::Null),
        ("count_if", 0) => ("\"BOOLEAN\"", |t| is_string(t) || matches!(t, DataType::Boolean | DataType::Null)),
        ("corr" | "covar_pop" | "covar_samp", _) => ("\"DOUBLE\"", numeric_like),
        ("try_avg", 0) => (
            "\"NUMERIC\" or \"ANSI INTERVAL\"",
            |t| numeric_like(t) || matches!(t, DataType::Timestamp(..) | DataType::Interval(_) | DataType::Duration(_)),
        ),
        ("approx_percentile" | "percentile_approx", 0) => (
            "(\"NUMERIC\" or \"DATE\" or \"TIMESTAMP\" or \"TIMESTAMP_NTZ\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL DAY TO SECOND\" or \"TIME\")",
            |t| numeric_like(t) || is_datetime(t) || matches!(t, DataType::Interval(_) | DataType::Duration(_) | DataType::Time32(_) | DataType::Time64(_)),
        ),
        ("array_join", 0) => ("\"ARRAY<STRING>\"", listish),
        ("flatten", 0) => ("\"ARRAY\" of \"ARRAY\"", |t| match t {
            DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
                listish(item.data_type())
            }
            other => other == &DataType::Null,
        }),
        ("chr" | "char", 0) => ("\"BIGINT\"", numeric_like),
        ("decode", 0) if args == 2 => ("\"BINARY\"", |t| is_binary(t) || is_string(t) || t == &DataType::Null),
        ("shiftleft" | "shiftright" | "shiftrightunsigned", 0) => ("(\"INT\" or \"BIGINT\")", numeric_like),
        ("soundex", 0) => ("\"STRING\"", |t| is_string(t) || t == &DataType::Null),
        ("to_char" | "to_varchar", 0) => ("\"DECIMAL\"", |t| t != &DataType::Boolean),
        ("from_utc_timestamp" | "to_utc_timestamp", 0) => ("\"TIMESTAMP\"", datetime_like),
        ("timestampadd", 2) => ("\"(TIMESTAMP OR TIMESTAMP WITHOUT TIME ZONE)\"", datetime_like),
        (
            "stddev" | "stddev_samp" | "stddev_pop" | "std" | "variance" | "var_samp" | "var_pop" | "kurtosis"
            | "skewness" | "spark_product",
            0,
        ) => ("\"DOUBLE\"", numeric_like),
        ("bool_and" | "bool_or" | "every" | "some" | "any", 0) => (
            "\"BOOLEAN\"",
            |t| is_string(t) || matches!(t, DataType::Boolean | DataType::Null),
        ),
        ("median" | "percentile", 0) => (
            "((\"NUMERIC\" or \"INTERVAL DAY TO SECOND\" or \"INTERVAL YEAR TO MONTH\") or \"TIME\")",
            |t| numeric_like(t) || matches!(t, DataType::Interval(_) | DataType::Duration(_)),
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
    if let Some(message) = diff_types_error(name, arg_types) {
        return Some(message);
    }
    arg_types.iter().enumerate().find_map(|(index, data_type)| {
        let (required, accepts) = spark_input(rule, name, index, arg_types.len())?;
        if accepts(data_type) {
            return None;
        }
        // Spark's percentile/median cast a DATE or TIMESTAMP to TIME.
        if matches!(name, "median" | "percentile") && is_datetime(data_type) {
            return Some("[UNSUPPORTED_TIME_TYPE] The data type TIME is not supported. SQLSTATE: 0A000".to_owned());
        }
        // The position Spark names: `log(x)` is `LOG(E(), x)`; `timestampadd`'s
        // unit is no argument. `?n` is the call's argument to show.
        let shown = match (name, arg_types.len()) {
            ("log", 1) | ("timestampadd", _) => 1,
            _ => index,
        };
        // A variadic tail is Spark's `second...` parameter.
        let ordinal = crate::spark_error_sql::ordinal(shown);
        let ordinal = if name == "elt" { format!("{ordinal}...") } else { ordinal };
        let name = name.strip_prefix("spark_").unwrap_or(name);
        Some(unexpected_input_type(name, &ordinal, index, required, data_type))
    })
}

/// Spark's UNEXPECTED_INPUT_TYPE of the call's argument `index`; the error
/// translator fills in the call's (`name(?)`) and argument's (`?n`) text.
pub(crate) fn unexpected_input_type(
    name: &str,
    ordinal: &str,
    index: usize,
    required: &str,
    data_type: &DataType,
) -> String {
    format!(
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{name}(?)\" due to data type mismatch: The {ordinal} parameter requires the {required} type, however \"?{index}\" has the type \"{}\". SQLSTATE: 42K09",
        crate::spark_error_sql::type_sql(data_type)
    )
}

/// `format_string('%s', decimal)`: the backend prints the unscaled integer,
/// so a DECIMAL that a `%s` formats becomes its text first.
fn decimal_strings(args: &mut ScalarFunctionArgs) -> Result<()> {
    let Some(ColumnarValue::Scalar(format)) = args.args.first() else {
        return Ok(());
    };
    let Some(Some(format)) = format.try_as_str().map(|f| f.map(str::to_owned)) else {
        return Ok(());
    };
    let (mut next, mut chars) = (1, format.chars().peekable());
    while let Some(c) = chars.next() {
        if c != '%' {
            continue;
        }
        let mut spec = String::new();
        while let Some(&c) = chars.peek() {
            chars.next();
            if c.is_ascii_alphabetic() || c == '%' {
                spec.push(c);
                break;
            }
            spec.push(c);
        }
        let conversion = spec.chars().last().unwrap_or('%');
        if conversion == '%' || conversion == 'n' {
            continue;
        }
        let index = match spec.split_once('$') {
            Some((position, _)) => position.parse().unwrap_or(next),
            None => {
                next += 1;
                next - 1
            }
        };
        let decimal = |arg: &ColumnarValue| {
            matches!(arg.data_type(), DataType::Decimal128(..) | DataType::Decimal256(..))
        };
        if index >= args.args.len() {
            return datafusion::common::exec_err!(
                "[_JVM_EXCEPTION:java.lang.IllegalArgumentException] Format specifier '%{spec}'"
            );
        }
        // Java's Formatter refuses integral and floating conversions of Spark's Decimal.
        if matches!(
            conversion,
            'd' | 'o' | 'x' | 'X' | 'f' | 'e' | 'E' | 'g' | 'G' | 'a' | 'A'
        ) && args.args.get(index).is_some_and(decimal)
        {
            return datafusion::common::exec_err!(
                "[_JVM_EXCEPTION:java.lang.IllegalArgumentException] {conversion} != org.apache.spark.sql.types.Decimal"
            );
        }
        if !matches!(conversion, 's' | 'S') {
            continue;
        }
        if let Some(arg) = args.args.get_mut(index) {
            if matches!(arg.data_type(), DataType::Decimal128(..) | DataType::Decimal256(..)) {
                *arg = arg.cast_to(&DataType::Utf8, None)?;
                args.arg_fields[index] = Arc::new(Field::new("s", DataType::Utf8, true));
            } else if matches!(arg.data_type(), DataType::List(_) | DataType::LargeList(_) | DataType::Map(..) | DataType::Struct(_)) {
                // Spark formats its internal ARRAY/MAP/STRUCT values.
                let array = arg.to_array(args.number_rows)?;
                let texts = (0..array.len())
                    .map(|row| {
                        let value = datafusion::common::ScalarValue::try_from_array(&array, row)?;
                        Ok((!value.is_null()).then(|| internal_text(&value)).transpose()?)
                    })
                    .collect::<Result<datafusion::arrow::array::StringArray>>()?;
                *arg = ColumnarValue::Array(Arc::new(texts));
                args.arg_fields[index] = Arc::new(Field::new("s", DataType::Utf8, true));
            }
        }
    }
    Ok(())
}

/// The `toString` of Spark's internal value (`[1,2]`, `keys: [a], values: [1]`).
fn internal_text(value: &datafusion::common::ScalarValue) -> Result<String> {
    use datafusion::arrow::array::{Array, ArrayRef};
    use datafusion::common::ScalarValue;
    let items = |array: &ArrayRef| -> Result<String> {
        let texts = (0..array.len())
            .map(|row| internal_text(&ScalarValue::try_from_array(array, row)?))
            .collect::<Result<Vec<_>>>()?;
        Ok(format!("[{}]", texts.join(",")))
    };
    Ok(match value {
        value if value.is_null() => "null".to_owned(),
        ScalarValue::List(list) => items(&list.value(0))?,
        ScalarValue::LargeList(list) => items(&list.value(0))?,
        ScalarValue::Struct(row) => {
            let texts = row
                .columns()
                .iter()
                .map(|column| internal_text(&ScalarValue::try_from_array(column, 0)?))
                .collect::<Result<Vec<_>>>()?;
            format!("[{}]", texts.join(","))
        }
        ScalarValue::Map(map) => {
            let entries = map.value(0);
            format!("keys: {}, values: {}", items(entries.column(0))?, items(entries.column(1))?)
        }
        other => other.cast_to(&DataType::Utf8)?.to_string(),
    })
}

/// Spark's refusals that list the argument types (`array_union(1, a)`).
fn diff_types_error(name: &str, types: &[DataType]) -> Option<String> {
    let sql = |t: &DataType| format!("\"{}\"", crate::spark_error_sql::type_sql(t));
    let list = |types: &[&DataType]| types.iter().map(|t| sql(t)).collect::<Vec<_>>().join(", ");
    let is_map = |t: &DataType| matches!(t, DataType::Map(..) | DataType::Null);
    let (condition, text) = match (name, types) {
        ("array_union" | "array_intersect" | "array_except" | "arrays_overlap", [a, b]) if !listish(a) || !listish(b) => (
            "BINARY_ARRAY_DIFF_TYPES",
            format!("Input to function `{name}` should have been two \"ARRAY\" with same element type, but it's [{}].", list(&[a, b])),
        ),
        ("array_remove", [a, b]) | ("array_insert", [a, _, b]) if !listish(a) => (
            "ARRAY_FUNCTION_DIFF_TYPES",
            format!("Input to `{name}` should have been \"ARRAY\" followed by a value with same element type, but it's [{}].", list(&[a, b])),
        ),
        ("map_contains_key", [a, b]) if !is_map(a) => (
            "MAP_FUNCTION_DIFF_TYPES",
            format!("Input to `{name}` should have been \"MAP\" followed by a value with same key type, but it's [{}].", list(&[a, b])),
        ),
        ("map_concat", _) if !types.iter().all(is_map) => (
            "MAP_CONCAT_DIFF_TYPES",
            format!("The `map_concat` should all be of type map, but it's [{}].", list(&types.iter().collect::<Vec<_>>())),
        ),
        ("element_at", [map @ DataType::Map(entries, _), key, ..])
            if key != &DataType::Null && !same_key(entries, key) =>
        (
            "MAP_FUNCTION_DIFF_TYPES",
            format!(
                "Input to `element_at` should have been \"MAP\" followed by a value with same key type, but it's [{}, {}].",
                sql(map),
                sql(key)
            ),
        ),
        ("collect_set", [DataType::Map(..), ..]) => (
            "UNSUPPORTED_INPUT_TYPE",
            "The input of `collect_set` can't be \"MAP\" or \"COLLATED STRING\" type data.".to_owned(),
        ),
        ("sequence", [start, stop, ..]) if !sequence_types(start, stop) => (
            "SEQUENCE_WRONG_INPUT_TYPES",
            "`sequence` uses the wrong parameter type. The parameter type must conform to:\n1. The start and stop expressions must resolve to the same type.\n2. If start and stop expressions resolve to the (\"TIMESTAMP\" or \"TIMESTAMP_NTZ\" or \"DATE\") type, then the step expression must resolve to the (\"INTERVAL\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL DAY TO SECOND\") type.\n3. Otherwise, if start and stop expressions resolve to the \"INTEGRAL\" type, then the step expression must resolve to the same type.".to_owned(),
        ),
        ("to_json", [a, ..]) if !matches!(a, DataType::Struct(_) | DataType::Map(..) | DataType::Null) && !listish(a) => (
            "INVALID_JSON_SCHEMA",
            format!("Input schema {} must be a struct, an array, a map or a variant.", sql(a)),
        ),
        _ => return None,
    };
    Some(format!(
        "[DATATYPE_MISMATCH.{condition}] Cannot resolve \"{name}(?)\" due to data type mismatch: {text} SQLSTATE: 42K09"
    ))
}

/// A map's key and a lookup key of the same type (numbers widen).
fn same_key(entries: &datafusion::arrow::datatypes::FieldRef, key: &DataType) -> bool {
    let DataType::Struct(fields) = entries.data_type() else {
        return true;
    };
    let Some(map_key) = fields.first().map(|field| field.data_type()) else {
        return true;
    };
    map_key == key || map_key.is_numeric() && key.is_numeric() || is_string(map_key) && is_string(key)
}

/// `sequence(start, stop)`: both integral (STRING casts) or both temporal.
fn sequence_types(start: &DataType, stop: &DataType) -> bool {
    let integral = |t: &DataType| t.is_integer() || is_string(t) || t == &DataType::Null;
    let temporal = |t: &DataType| is_datetime(t) || is_string(t) || t == &DataType::Null;
    integral(start) && integral(stop) || temporal(start) && temporal(stop)
}

/// A value Spark casts to STRING (no array, map or struct).
fn atomic(data_type: &DataType) -> bool {
    !data_type.is_nested()
}

fn listish(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..) | DataType::Null
    )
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
            if text && is_binary(data_type) && matches!(rule, Rule::TextThenInt(_)) {
                // BINARY as STRING (`left` keeps it: TextSlice).
                DataType::Utf8
            } else if text {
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
        Rule::OnlyBooleanText if data_type == &DataType::Boolean || is_binary(data_type) => DataType::Utf8,
        Rule::TailText if index > 0 => map_type(Rule::NumberText, index, data_type, args),
        Rule::FirstBigint if index == 0 && numeric_or_text && !data_type.is_integer() => DataType::Int64,
        Rule::FirstTextToDecimal if index == 0 && is_string(data_type) => DataType::Decimal128(38, 18),
        Rule::SecondsDecimal if index == 5 && is_string(data_type) => DataType::Decimal128(16, 6),
        Rule::FirstTextToBinary if index == 0 && args.len() == 2 && is_string(data_type) => DataType::Binary,
        Rule::FirstDateToTimestamp if index == 0 && matches!(data_type, DataType::Date32 | DataType::Date64) => {
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None)
        }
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

    fn with_updated_config(&self, config: &datafusion::config::ConfigOptions) -> Option<ScalarUDF> {
        let inner = self.inner.inner().with_updated_config(config)?;
        Some(ScalarUDF::new_from_impl(SparkCoerced {
            inner,
            listed: self.listed,
            rule: self.rule,
            signature: self.signature.clone(),
        }))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        check_spark_inputs(self.rule, self.listed, arg_types)?;
        // Spark's pmod is a binary operator: no DATE, TIMESTAMP or BOOLEAN.
        if let (Rule::Pmod, "pmod", [left, right]) = (self.rule, self.listed, arg_types) {
            let refused = |t: &DataType| t == &DataType::Boolean || is_datetime(t);
            if refused(left) || refused(right) {
                return datafusion::common::plan_err!(
                    "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"pmod(?)\" due to data type mismatch: the left and right operands of the binary operator have incompatible types (\"{}\" and \"{}\"). SQLSTATE: 42K09",
                    crate::spark_error_sql::type_sql(left),
                    crate::spark_error_sql::type_sql(right)
                );
            }
        }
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
        // Spark's one-argument `log` is the natural logarithm (fdlibm's, as
        // StrictMath); DataFusion's is base 10.
        let natural = self.rule == Rule::Logarithm
            && args.args.iter().all(|arg| arg.data_type() == DataType::Float64);
        if self.inner.name() == "log" && args.args.len() == 1 && !natural {
            args.args.insert(
                0,
                ColumnarValue::Scalar(datafusion::common::ScalarValue::Float64(Some(std::f64::consts::E))),
            );
            args.arg_fields.insert(0, Arc::new(Field::new("base", DataType::Float64, false)));
        }
        if self.listed == "format_string" {
            decimal_strings(&mut args)?;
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
        let result = match natural.then(|| strict_log(self.inner.name(), &args.args, rows)).transpose()? {
            Some(Some(result)) => result,
            _ => self.inner.invoke_with_args(args)?,
        };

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
    "spark_product",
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
    "kurtosis",
    "skewness",
    "median",
    "corr",
    "covar_pop",
    "covar_samp",
    "try_avg",
    "approx_percentile",
    "percentile_approx",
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
        check_spark_inputs(Rule::Keep, self.listed, arg_types)?;
        let fields = arg_types
            .iter()
            .enumerate()
            .map(|(index, data_type)| {
                // Spark's median is a DOUBLE percentile, of a DECIMAL too.
                let data_type = if is_string(data_type)
                    || self.inner.name() == "try_sum" && matches!(data_type, DataType::Timestamp(..))
                    || self.listed == "median" && matches!(data_type, DataType::Decimal128(..) | DataType::Decimal256(..))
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

    #[allow(deprecated)]
    fn is_nullable(&self) -> bool {
        self.inner.is_nullable()
    }

    fn default_value(&self, data_type: &DataType) -> Result<datafusion::common::ScalarValue> {
        self.inner.default_value(data_type)
    }
}

/// Spark's boolean aggregates cast a STRING input to BOOLEAN.
const BOOLEAN_AGGREGATES: [&str; 6] = ["bool_and", "bool_or", "every", "some", "any", "count_if"];

/// Whether `name` (a function's own name) gets Spark's input casts here.
pub(crate) fn listed(name: &str) -> bool {
    FUNCTIONS.iter().any(|(listed, _)| *listed == name)
        || AGGREGATES.contains(&name)
        || BOOLEAN_AGGREGATES.contains(&name)
        || name == "collect_set"
}

fn wrap_aggregates(context: &datafusion::prelude::SessionContext) {
    use datafusion::execution::FunctionRegistry;
    let boolean = BOOLEAN_AGGREGATES;
    for (name, target) in AGGREGATES
        .iter()
        .map(|name| (*name, DataType::Float64))
        .chain(boolean.into_iter().map(|name| (name, DataType::Boolean)))
        // Checked only: a STRING stays one.
        .chain(["collect_set"].into_iter().map(|name| (name, DataType::Utf8)))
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

/// Spark's logarithms are StrictMath's (fdlibm), a last bit off the
/// platform's at times: `ln(3)`.
fn strict_log(name: &str, args: &[ColumnarValue], rows: usize) -> Result<Option<ColumnarValue>> {
    let base: fn(f64) -> f64 = match name {
        "ln" | "log" => libm::log,
        "log10" => libm::log10,
        "log2" => |x| libm::log(x) / libm::log(2.0),
        _ => return Ok(None),
    };
    Ok(match args {
        [x] => Some(map_f64(x, rows, base)?),
        [b, x] if name == "log" => {
            let (b, x) = (b.to_array(rows)?, x.to_array(rows)?);
            Some(ColumnarValue::Array(Arc::new(datafusion::arrow::compute::binary::<_, _, _, Float64Type>(
                x.as_primitive::<Float64Type>(),
                b.as_primitive::<Float64Type>(),
                |x, b| libm::log(x) / libm::log(b),
            )?)))
        }
        _ => None,
    })
}

fn map_f64(value: &ColumnarValue, rows: usize, function: fn(f64) -> f64) -> Result<ColumnarValue> {
    use datafusion::common::ScalarValue;
    Ok(match value {
        ColumnarValue::Scalar(ScalarValue::Float64(value)) => ColumnarValue::Scalar(ScalarValue::Float64(value.map(function))),
        other => ColumnarValue::Array(Arc::new(datafusion::arrow::compute::unary::<_, _, Float64Type>(
            other.to_array(rows)?.as_primitive::<Float64Type>(),
            function,
        ))),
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
