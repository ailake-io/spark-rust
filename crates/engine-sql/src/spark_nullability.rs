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
    /// `Strict`, but nullable for a lone STRING argument: Spark casts it,
    /// and that cast may yield NULL (with a pattern, bad text fails).
    Parse,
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
    /// `Strict`, and nullable when an ARRAY argument may hold NULL elements
    /// (`array_contains`, `arrays_overlap`, `flatten`).
    Elements,
    /// `named_struct(name, value, ...)`: each field NULL only when its
    /// value may be; the struct itself keeps its own nullability.
    Fields,
}

const FUNCTIONS: &[(&str, Rule)] = &[
    // Strings.
    ("regexp_replace", Rule::Strict),
    ("regexp_extract", Rule::Strict),
    ("regexp_extract_all", Rule::Strict),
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
    ("collation", Rule::Never),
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
    ("coalesce", Rule::AllArgs),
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
    ("datediff", Rule::Datetime(&[0, 1])),
    ("add_months", Rule::Datetime(&[0])),
    ("timestamp_seconds", Rule::Strict),
    ("convert_timezone", Rule::Strict),
    ("from_utc_timestamp", Rule::Datetime(&[0])),
    ("to_utc_timestamp", Rule::Datetime(&[0])),
    ("to_date", Rule::Parse),
    ("to_timestamp", Rule::Parse),
    ("to_timestamp_ntz", Rule::Parse),
    ("to_timestamp_ltz", Rule::Parse),
    // A lone STRING is parsed as `yyyy-MM-dd HH:mm:ss`.
    ("unix_timestamp", Rule::Strict),
    ("to_unix_timestamp", Rule::Strict),
    ("trunc", Rule::Always),
    ("current_date", Rule::Never),
    ("current_timezone", Rule::Never),
    // Collections.
    ("array_size", Rule::Strict),
    ("named_struct", Rule::Fields),
    ("array_contains", Rule::Elements),
    ("arrays_overlap", Rule::Elements),
    ("flatten", Rule::Elements),
    // Bitwise and parsing.
    ("~", Rule::Strict),
    ("to_number", Rule::Strict),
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
    ("current_path", Rule::Never),
    ("e", Rule::Never),
    ("pi", Rule::Never),
];

/// Spark's `nullable = if (failOnError) <rule> else true`: without ANSI
/// these return NULL for invalid input.
const NULL_ON_ERROR: &[&str] = &[
    "make_date",
    "make_timestamp",
    "make_timestamp_ntz",
    "make_timestamp_ltz",
    "unix_timestamp",
    "to_unix_timestamp",
    // `GetTimestamp` (to_date/to_timestamp*): NULL for bad text without ANSI.
    "to_date",
    "to_timestamp",
    "to_timestamp_ntz",
    "to_timestamp_ltz",
];

#[derive(Debug)]
struct SparkNullability {
    inner: ScalarUDF,
    rule: Rule,
    /// `spark.sql.ansi.enabled`: without it the functions of
    /// [`NULL_ON_ERROR`] are always nullable.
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

/// `value` as `data_type` when the two differ in nested nullability only:
/// constructors build NULL-tolerant arrays, the plan may promise none.
pub(crate) fn conform(value: ColumnarValue, data_type: &DataType) -> Result<ColumnarValue> {
    use datafusion::arrow::compute::cast;
    if &value.data_type() == data_type {
        return Ok(value);
    }
    Ok(match value {
        ColumnarValue::Array(array) => ColumnarValue::Array(cast(&array, data_type)?),
        ColumnarValue::Scalar(scalar) => ColumnarValue::Scalar(ScalarValue::try_from_array(
            &cast(&scalar.to_array()?, data_type)?,
            0,
        )?),
    })
}

fn list_elements_nullable(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(element) | DataType::LargeList(element) | DataType::FixedSizeList(element, _)
            if element.is_nullable()
    )
}

/// DataFusion's type union of structs keeps each argument's own field
/// nullability, so structs differing only there (`named_struct('a', 1)` and
/// `named_struct('a', NULL)`) stay apart: `array(...)` then panics in
/// `MutableArrayData`, `if(...)` fails planning. Spark's wider type makes a
/// field nullable when any input's is, including fields nested in structs,
/// lists, and maps.
pub(crate) fn unify_struct_nullability(types: &mut [DataType]) {
    if types.len() < 2 {
        return;
    }
    match &types[0] {
        DataType::Struct(first)
            if types.iter().all(
                |ty| matches!(ty, DataType::Struct(fields) if fields.len() == first.len()),
            ) =>
        {
            let mut children = (0..first.len())
                .map(|index| {
                    types
                        .iter()
                        .map(|ty| match ty {
                            DataType::Struct(fields) => fields[index].data_type().clone(),
                            _ => unreachable!("struct shape checked above"),
                        })
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            for field_types in &mut children {
                unify_struct_nullability(field_types);
            }
            let nullable = (0..first.len())
                .map(|index| {
                    types.iter().any(|ty| match ty {
                        DataType::Struct(fields) => fields[index].is_nullable(),
                        _ => unreachable!("struct shape checked above"),
                    })
                })
                .collect::<Vec<_>>();
            for (type_index, ty) in types.iter_mut().enumerate() {
                let DataType::Struct(fields) = ty else {
                    unreachable!()
                };
                *ty = DataType::Struct(
                    fields
                        .iter()
                        .enumerate()
                        .map(|(index, field)| {
                            Arc::new(
                                field
                                    .as_ref()
                                    .clone()
                                    .with_data_type(children[index][type_index].clone())
                                    .with_nullable(nullable[index]),
                            )
                        })
                        .collect(),
                );
            }
        }
        DataType::List(_) if types.iter().all(|ty| matches!(ty, DataType::List(_))) => {
            let mut children = types
                .iter()
                .map(|ty| match ty {
                    DataType::List(field) => field.data_type().clone(),
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>();
            unify_struct_nullability(&mut children);
            for (ty, child) in types.iter_mut().zip(children) {
                let DataType::List(field) = ty else {
                    unreachable!()
                };
                *ty = DataType::List(Arc::new(field.as_ref().clone().with_data_type(child)));
            }
        }
        DataType::LargeList(_) if types.iter().all(|ty| matches!(ty, DataType::LargeList(_))) => {
            let mut children = types
                .iter()
                .map(|ty| match ty {
                    DataType::LargeList(field) => field.data_type().clone(),
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>();
            unify_struct_nullability(&mut children);
            for (ty, child) in types.iter_mut().zip(children) {
                let DataType::LargeList(field) = ty else {
                    unreachable!()
                };
                *ty = DataType::LargeList(Arc::new(field.as_ref().clone().with_data_type(child)));
            }
        }
        DataType::FixedSizeList(_, size)
            if types
                .iter()
                .all(|ty| matches!(ty, DataType::FixedSizeList(_, other) if other == size)) =>
        {
            let mut children = types
                .iter()
                .map(|ty| match ty {
                    DataType::FixedSizeList(field, _) => field.data_type().clone(),
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>();
            unify_struct_nullability(&mut children);
            for (ty, child) in types.iter_mut().zip(children) {
                let DataType::FixedSizeList(field, size) = ty else {
                    unreachable!()
                };
                *ty = DataType::FixedSizeList(
                    Arc::new(field.as_ref().clone().with_data_type(child)),
                    *size,
                );
            }
        }
        DataType::Map(_, _) if types.iter().all(|ty| matches!(ty, DataType::Map(_, _))) => {
            let mut children = types
                .iter()
                .map(|ty| match ty {
                    DataType::Map(field, _) => field.data_type().clone(),
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>();
            unify_struct_nullability(&mut children);
            for (ty, child) in types.iter_mut().zip(children) {
                let DataType::Map(field, sorted) = ty else {
                    unreachable!()
                };
                *ty = DataType::Map(
                    Arc::new(field.as_ref().clone().with_data_type(child)),
                    *sorted,
                );
            }
        }
        _ => {}
    }
}

impl SparkNullability {
    fn nullable(&self, args: &[FieldRef], original: bool) -> bool {
        let ansi = self.ansi.load(Ordering::Relaxed);
        let any = || args.iter().any(|field| field.is_nullable());
        match self.rule {
            Rule::Never => false,
            Rule::Always => true,
            Rule::Charset => args.len() == 2 || original,
            Rule::Fields => original,
            _ if !ansi && NULL_ON_ERROR.contains(&self.inner.name()) => true,
            Rule::Strict => any(),
            Rule::Datetime(positions) => {
                any()
                    || positions
                        .iter()
                        .any(|&index| args.get(index).is_some_and(|f| is_string(f.data_type())))
            }
            Rule::Elements => {
                any()
                    || args
                        .iter()
                        .any(|field| list_elements_nullable(field.data_type()))
            }
            Rule::Parse => any() || matches!(args, [only] if is_string(only.data_type())),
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
        let mut field = self.inner.return_field_from_args(args)?;
        if self.rule == Rule::Fields {
            if let DataType::Struct(fields) = field.data_type() {
                let values = arg_fields.iter().skip(1).step_by(2);
                let fields = fields
                    .iter()
                    .zip(values)
                    .map(|(field, value)| {
                        Arc::new(field.as_ref().clone().with_nullable(value.is_nullable()))
                    })
                    .collect();
                field = Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(DataType::Struct(fields)),
                );
            }
        }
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

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if self.rule != Rule::Fields {
            return self.inner.invoke_with_args(args);
        }
        let declared = args.return_field.data_type().clone();
        let DataType::Struct(fields) = &declared else {
            return self.inner.invoke_with_args(args);
        };
        // DataFusion builds the struct with `StructArray::new`, which panics
        // on a NULL in a non-nullable field: build it with nullable fields,
        // then check the planned type with a cast.
        let relaxed = fields
            .iter()
            .map(|field| Arc::new(field.as_ref().clone().with_nullable(true)))
            .collect();
        args.return_field = Arc::new(
            args.return_field
                .as_ref()
                .clone()
                .with_data_type(DataType::Struct(relaxed)),
        );
        conform(self.inner.invoke_with_args(args)?, &declared)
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
        let mut types = match self.inner.inner().coerce_types(arg_types) {
            // `coalesce(date, '2024-1-1')`: Spark's wider type (DataFusion
            // has none for DATE and STRING, and fails at SQL planning).
            Err(error) if self.inner.name() == "coalesce" => {
                let target = crate::spark_cast_rules::branch_target(
                    arg_types,
                    self.ansi.load(Ordering::Relaxed),
                )
                .ok_or(error)?;
                vec![target; arg_types.len()]
            }
            // `if(c, ts, 'b')`: the branches likewise.
            Err(error) if self.inner.name() == "if" && arg_types.len() == 3 => {
                let target = crate::spark_cast_rules::branch_target(
                    &arg_types[1..],
                    self.ansi.load(Ordering::Relaxed),
                )
                .ok_or(error)?;
                vec![DataType::Boolean, target.clone(), target]
            }
            result => result?,
        };
        if self.rule == Rule::Branches {
            if let Some(branches) = types.get_mut(1..) {
                unify_struct_nullability(branches);
            }
        }
        Ok(types)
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
    fn strict_follows_arguments_with_or_without_ansi() {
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
        // Spark's `md5` cannot fail: ANSI does not change it.
        ansi.store(false, Ordering::Relaxed);
        assert!(!nullable(false));
    }

    #[test]
    fn struct_nullability_is_unified() {
        use datafusion::arrow::datatypes::Fields;
        let st = |nullable: bool| {
            DataType::Struct(Fields::from(vec![Field::new(
                "a",
                DataType::Int64,
                nullable,
            )]))
        };
        let mut types = [st(false), st(true)];
        unify_struct_nullability(&mut types);
        assert_eq!(types, [st(true), st(true)]);
        let mut mixed = [st(false), DataType::Null];
        unify_struct_nullability(&mut mixed);
        assert_eq!(mixed, [st(false), DataType::Null]);
    }

    #[test]
    fn nested_struct_nullability_is_unified_through_lists_and_maps() {
        use datafusion::arrow::datatypes::{Field, Fields};
        let nested = |nullable: bool| {
            DataType::Struct(Fields::from(vec![Field::new(
                "outer",
                DataType::Struct(Fields::from(vec![Field::new(
                    "inner",
                    DataType::Int64,
                    nullable,
                )])),
                false,
            )]))
        };
        let mut structs = [nested(false), nested(true)];
        unify_struct_nullability(&mut structs);
        assert_eq!(structs, [nested(true), nested(true)]);

        let list = |nullable| DataType::List(Arc::new(Field::new("item", nested(nullable), true)));
        let mut lists = [list(false), list(true)];
        unify_struct_nullability(&mut lists);
        assert_eq!(lists, [list(true), list(true)]);
    }

    #[test]
    fn elements_rule_follows_list_element_nullability() {
        let ansi = Arc::new(AtomicBool::new(true));
        let flatten = SparkNullability {
            inner: datafusion::functions_nested::flatten::flatten_udf()
                .as_ref()
                .clone(),
            rule: Rule::Elements,
            ansi,
        };
        let list = |element_nullable: bool| {
            Arc::new(Field::new(
                "a",
                DataType::new_list(DataType::new_list(DataType::Int64, true), element_nullable),
                false,
            ))
        };
        assert!(!flatten.nullable(&[list(false)], true));
        assert!(flatten.nullable(&[list(true)], true));
    }
}
