//! Spark's result nullability for built-ins whose definitions here report it
//! differently (DataFusion's default is "always nullable"). Each listed
//! function is re-registered as a thin wrapper that defers everything to the
//! original UDF and only replaces the nullability of its result field.

use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{Result, ScalarValue};
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::preimage::PreimageResult;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion::logical_expr::{
    ColumnarValue, Documentation, Expr, ExpressionPlacement, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, StructFieldMapping,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Rule {
    /// NULL only from a NULL argument (Spark's null-intolerant expressions).
    Strict,
    /// `Strict`, but nullable when an argument at these positions is a
    /// STRING: Spark casts it to a datetime, and that cast may yield NULL.
    Datetime(&'static [usize]),
    /// NULL only when every argument may be NULL (`greatest`, `least`).
    AllArgs,
    /// `if(cond, then, else)`: nullable when either branch is.
    Branches,
    /// Never NULL (`hash`, `typeof`, session constants, generators).
    Never,
    /// Always nullable in Spark, whatever the arguments.
    Always,
    /// `decode(bin, charset)` is always nullable; the CASE-like form keeps
    /// its own nullability.
    Charset,
}

const FUNCTIONS: &[(&str, Rule)] = &[
    // Strings.
    ("regexp_replace", Rule::Strict),
    ("regexp_extract", Rule::Strict),
    ("regexp_like", Rule::Strict),
    ("regexp_count", Rule::Strict),
    ("regexp_instr", Rule::Strict),
    ("md5", Rule::Strict),
    ("hex", Rule::Strict),
    ("unbase64", Rule::Strict),
    ("chr", Rule::Strict),
    ("initcap", Rule::Strict),
    ("instr", Rule::Strict),
    ("locate", Rule::Strict),
    ("position", Rule::Strict),
    ("substring_index", Rule::Strict),
    ("startswith", Rule::Strict),
    ("endswith", Rule::Strict),
    ("contains", Rule::Strict),
    ("collation", Rule::Strict),
    ("right", Rule::Always),
    ("encode", Rule::Always),
    ("decode", Rule::Charset),
    ("format_number", Rule::Always),
    ("luhn_check", Rule::Always),
    ("url_encode", Rule::Always),
    ("url_decode", Rule::Always),
    ("to_json", Rule::Always),
    // Math.
    ("pow", Rule::Strict),
    ("atan2", Rule::Strict),
    ("hypot", Rule::Strict),
    ("positive", Rule::Strict),
    ("negative", Rule::Strict),
    ("floor", Rule::Always),
    ("sign", Rule::Always),
    ("signum", Rule::Always),
    ("log1p", Rule::Always),
    // Conditionals.
    ("greatest", Rule::AllArgs),
    ("least", Rule::AllArgs),
    ("if", Rule::Branches),
    ("zeroifnull", Rule::Never),
    // Date and time.
    ("make_date", Rule::Strict),
    ("make_timestamp", Rule::Strict),
    ("make_timestamp_ntz", Rule::Strict),
    ("make_timestamp_ltz", Rule::Strict),
    ("date_from_unix_date", Rule::Strict),
    ("year", Rule::Datetime(&[0])),
    ("month", Rule::Datetime(&[0])),
    ("day", Rule::Datetime(&[0])),
    ("dayofmonth", Rule::Datetime(&[0])),
    ("dayofweek", Rule::Datetime(&[0])),
    ("dayofyear", Rule::Datetime(&[0])),
    ("weekofyear", Rule::Datetime(&[0])),
    ("quarter", Rule::Datetime(&[0])),
    ("weekday", Rule::Datetime(&[0])),
    ("dayname", Rule::Datetime(&[0])),
    ("hour", Rule::Datetime(&[0])),
    ("minute", Rule::Datetime(&[0])),
    ("second", Rule::Datetime(&[0])),
    ("date_part", Rule::Datetime(&[1])),
    ("date_add", Rule::Datetime(&[0])),
    ("date_sub", Rule::Datetime(&[0])),
    ("last_day", Rule::Datetime(&[0])),
    ("date_format", Rule::Datetime(&[0])),
    ("months_between", Rule::Datetime(&[0, 1])),
    ("timestampadd", Rule::Datetime(&[2])),
    ("timestampdiff", Rule::Datetime(&[1, 2])),
    // Our parsers return NULL for bad text even under ANSI: STRING input
    // (or format) stays nullable.
    ("to_date", Rule::Datetime(&[0, 1])),
    ("unix_timestamp", Rule::Datetime(&[0, 1])),
    ("to_unix_timestamp", Rule::Datetime(&[0, 1])),
    ("trunc", Rule::Always),
    ("current_date", Rule::Never),
    ("current_timezone", Rule::Never),
    // Collections.
    ("array_size", Rule::Strict),
    // Never NULL.
    ("hash", Rule::Never),
    ("typeof", Rule::Never),
    ("uuid", Rule::Never),
    ("rand", Rule::Never),
    ("random", Rule::Never),
    ("randn", Rule::Never),
    ("monotonically_increasing_id", Rule::Never),
    ("input_file_name", Rule::Never),
    ("input_file_block_start", Rule::Never),
    ("version", Rule::Never),
    ("current_user", Rule::Never),
    ("current_database", Rule::Never),
    ("current_catalog", Rule::Never),
    ("e", Rule::Never),
    ("pi", Rule::Never),
];

#[derive(Debug)]
struct SparkNullability {
    inner: ScalarUDF,
    rule: Rule,
    /// `spark.sql.ansi.enabled`. Without ANSI, NULL-on-error casts of
    /// non-NULL arguments may feed these functions: results keep the
    /// original nullability then.
    ansi: Arc<AtomicBool>,
}

impl PartialEq for SparkNullability {
    fn eq(&self, other: &Self) -> bool {
        self.inner == other.inner && self.rule == other.rule
    }
}

impl Eq for SparkNullability {}

impl Hash for SparkNullability {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.inner.hash(state);
        self.rule.hash(state);
    }
}

fn is_string(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

impl SparkNullability {
    fn nullable(&self, args: &[FieldRef], original: bool) -> bool {
        let ansi = self.ansi.load(Ordering::Relaxed);
        let any = || args.iter().any(|field| field.is_nullable());
        match self.rule {
            Rule::Never => false,
            Rule::Always => true,
            Rule::Charset => args.len() == 2 || original,
            _ if !ansi => original,
            Rule::Strict => any(),
            Rule::Datetime(positions) => {
                any()
                    || positions
                        .iter()
                        .any(|&index| args.get(index).is_some_and(|f| is_string(f.data_type())))
            }
            Rule::AllArgs => !args.is_empty() && args.iter().all(|field| field.is_nullable()),
            Rule::Branches => match args {
                [_, then, otherwise] => then.is_nullable() || otherwise.is_nullable(),
                _ => original,
            },
        }
    }
}

impl ScalarUDFImpl for SparkNullability {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        self.inner.inner().schema_name(args)
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn with_updated_config(&self, config: &ConfigOptions) -> Option<ScalarUDF> {
        let inner = self.inner.inner().with_updated_config(config)?;
        Some(ScalarUDF::new_from_impl(Self {
            inner,
            rule: self.rule,
            ansi: Arc::clone(&self.ansi),
        }))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let arg_fields = args.arg_fields;
        let field = self.inner.return_field_from_args(args)?;
        let nullable = self.nullable(arg_fields, field.is_nullable());
        Ok(if nullable == field.is_nullable() {
            field
        } else {
            Arc::new(field.as_ref().clone().with_nullable(nullable))
        })
    }

    fn is_strict(&self) -> bool {
        self.inner.inner().is_strict()
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.inner.invoke_with_args(args)
    }

    fn should_evaluate_const(&self, args: &[&ScalarValue]) -> bool {
        self.inner.inner().should_evaluate_const(args)
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        self.inner.inner().simplify(args, info)
    }

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        self.inner.inner().preimage(args, lit_expr, info)
    }

    fn short_circuits(&self) -> bool {
        self.inner.inner().short_circuits()
    }

    fn conditional_arguments<'a>(
        &self,
        args: &'a [Expr],
    ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        self.inner.inner().conditional_arguments(args)
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        self.inner.inner().evaluate_bounds(input)
    }

    fn propagate_constraints(
        &self,
        interval: &Interval,
        inputs: &[&Interval],
    ) -> Result<Option<Vec<Interval>>> {
        self.inner.inner().propagate_constraints(interval, inputs)
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        self.inner.inner().output_ordering(inputs)
    }

    fn supports_range_key_locality_analysis(
        &self,
        argument_types: &[DataType],
        literal_arguments: &[Option<&ScalarValue>],
    ) -> bool {
        self.inner
            .inner()
            .supports_range_key_locality_analysis(argument_types, literal_arguments)
    }

    fn preserves_lex_ordering(&self, inputs: &[ExprProperties]) -> Result<bool> {
        self.inner.inner().preserves_lex_ordering(inputs)
    }

    fn strictly_order_preserving(&self, inputs: &[ExprProperties]) -> Result<bool> {
        self.inner.inner().strictly_order_preserving(inputs)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.inner().coerce_types(arg_types)
    }

    fn struct_field_mapping(
        &self,
        literal_args: &[Option<ScalarValue>],
    ) -> Option<StructFieldMapping> {
        self.inner.inner().struct_field_mapping(literal_args)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.inner().documentation()
    }

    fn placement(&self, args: &[ExpressionPlacement]) -> ExpressionPlacement {
        self.inner.inner().placement(args)
    }
}

/// Wraps the session's current definition of each listed function.
pub(crate) fn wrap_registered(
    context: &datafusion::prelude::SessionContext,
    ansi: &Arc<AtomicBool>,
) {
    use datafusion::execution::FunctionRegistry;
    for (name, rule) in FUNCTIONS {
        let Ok(inner) = context.udf(name) else {
            continue;
        };
        // An alias of a function wrapped already (`day` / `dayofmonth`).
        if inner.inner().is::<SparkNullability>() {
            continue;
        }
        context.register_udf(ScalarUDF::new_from_impl(SparkNullability {
            inner: inner.as_ref().clone(),
            rule: *rule,
            ansi: Arc::clone(ansi),
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Field;

    #[test]
    fn strict_follows_arguments_under_ansi_only() {
        let ansi = Arc::new(AtomicBool::new(true));
        let md5 = SparkNullability {
            inner: datafusion::functions::crypto::md5().as_ref().clone(),
            rule: Rule::Strict,
            ansi: Arc::clone(&ansi),
        };
        let nullable = |arg_nullable: bool| {
            let fields = [Arc::new(Field::new("s", DataType::Utf8, arg_nullable))];
            md5.return_field_from_args(ReturnFieldArgs {
                arg_fields: &fields,
                scalar_arguments: &[None],
            })
            .unwrap()
            .is_nullable()
        };
        assert!(!nullable(false));
        assert!(nullable(true));
        ansi.store(false, Ordering::Relaxed);
        assert!(nullable(false));
    }
}
