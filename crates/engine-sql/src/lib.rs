//! Sessão SQL local baseada em DataFusion e Arrow, sem runtime JVM.

mod add_months;
mod any_value;
mod approx_count_distinct;
mod approx_percentile;
mod array_compact;
mod array_contains;
mod array_distinct;
mod array_except;
mod array_extrema;
mod array_indices;
mod array_intersect;
mod array_join;
mod array_position_rewrite;
mod array_repeat;
mod array_union;
mod arrow_checkpoint;
mod bround;
mod byte_lengths;
mod cardinality;
mod central_moment;
mod collect_aggregates;
mod collect_union;
mod concat;
mod conv;
mod count_distinct;
mod date_trunc;
mod decode;
mod empty_map_rewrite;
mod encode;
mod exists_lambda_rewrite;
mod spark_not_operand;
mod find_in_set;
mod first_last;
mod first_last_window;
mod format_number;
mod from_json_schema;
mod get_json_object;
mod getbit;
mod ifnull;
mod json_structural;
mod left_right;
mod levenshtein;
mod like;
mod listagg;
mod luhn_check;
mod map_extractors;
mod map_from_arrays;
mod map_from_entries;
mod math_unary;
mod max_min_by;
mod median_temporal;
mod mode;
mod months_between_rule;
mod null_predicates;
mod orc_reader;
pub mod orc_writer;
pub mod avro_writer;
mod overlay;
mod pad;
mod parse_url;
mod percentile;
mod percentile_interval_rewrite;
mod percentile_within_group;
mod quote;
mod randstr;
mod repeat;
mod replace;
mod reverse;
mod schema_of_json;
mod sort_within_partitions;
mod soundex;
mod space;
mod spark_aes;
mod spark_ailake;
pub mod spark_avro;
pub mod spark_rebase;
mod spark_initcap;
mod spark_regex;
mod spark_extract_value;
mod lambda_reindex;
mod case_idents;
mod scalar_subquery_fallback;
mod session_window;
mod sliding_window;
mod time_type_gate;
mod escaped_literals;
mod sliding_fallback;
mod spark_decimal_arith;
mod spark_pivot;
mod spark_lateral;
mod hadoop_codec;
pub mod spark_input_file;
mod spark_overflow;
mod spark_planning_errors;
mod spark_error_sql;
pub use spark_error_sql::{spark_runtime_fragment, spark_sql_error, sql_context as spark_sql_context};
mod spark_protobuf;

pub use spark_ailake::ailake_vector_search;
mod spark_arg_types;
mod spark_array;
mod spark_avg;
mod spark_bitmap_agg;
mod spark_call_args;
mod spark_ml_index_to_string;
mod spark_ml_max_abs_scaler;
mod spark_ml_min_max_scaler;
mod spark_ml_standard_scaler;
mod spark_ml_idf;
mod spark_ml_count_vectorizer;
mod spark_ml_hashing_tf;
mod spark_ml_normalizer;
mod spark_ml_elementwise_product;
mod spark_ml_dct;
mod spark_ml_polynomial_expansion;
mod spark_ml_vector_slicer;
mod spark_ml_binarizer_vector;
mod spark_ml_ngram;
mod spark_ml_one_hot_encoder;
mod spark_ml_regex_tokenizer;
mod spark_ml_stop_words_remover;
mod spark_ml_string_indexer;
mod spark_names;
mod spark_order_by_all;
mod spark_unpivot;
mod spark_generator_aliases;
mod spark_sort_by;
mod spark_sql_functions;
pub use spark_sql_functions::{SqlFunction, called_functions, expand_sql_functions, name_display_calls};
pub use spark_collation::{
    canonical as canonical_collation, invalid_name as invalid_collation_name, mark_nested_collations,
    unmark_nested_collations,
};

/// Spark configs accepted with no engine effect, read back as set.
const RETAINED_SPARK_CONFIGS: &[&str] = &[
    "spark.sql.streaming.stateStore.providerClass",
    "spark.sql.execution.arrow.maxRecordsPerBatch",
    "spark.sql.shuffle.partitions",
    "spark.default.parallelism",
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.coalescePartitions.enabled",
    "spark.sql.adaptive.skewJoin.enabled",
    "spark.sql.autoBroadcastJoinThreshold",
    "spark.sql.files.maxPartitionBytes",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes",
    "spark.sql.session.localRelationCacheThreshold",
    "spark.sql.session.localRelationSizeLimit",
    "spark.sql.session.localRelationChunkSizeRows",
    "spark.sql.session.localRelationChunkSizeBytes",
    "spark.sql.session.localRelationBatchOfChunksSizeBytes",
    "spark.sql.execution.pandas.convertToArrowArraySafely",
    "spark.sql.execution.pandas.inferPandasDictAsMap",
    "spark.sql.pyspark.inferNestedDictAsStruct.enabled",
    "spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled",
    "spark.sql.pyspark.legacy.inferMapTypeFromFirstPair.enabled",
    "spark.sql.execution.arrow.useLargeVarTypes",
    "spark.sql.avro.compression.codec",
    "spark.sql.avro.deflate.level",
    "spark.sql.avro.xz.level",
    "spark.sql.avro.zstandard.level",
    "spark.sql.avro.zstandard.bufferPool.enabled",
    "spark.sql.avro.datetimeRebaseModeInWrite",
    "spark.sql.avro.filterPushdown.enabled",
    "spark.sql.parquet.outputTimestampType",
    "spark.sql.parquet.datetimeRebaseModeInWrite",
    "spark.sql.parquet.datetimeRebaseModeInRead",
    "spark.sql.parquet.int96RebaseModeInWrite",
    "spark.sql.parquet.int96RebaseModeInRead",
    "spark.sql.orc.compression.codec",
];

/// `sql` with its string literals at their final values (Spark's escapes
/// applied), as every later parse of the engine reads them.
pub fn normalize_spark_literals(sql: &str) -> String {
    spark_string_literals::normalize_string_literals(sql).unwrap_or_else(|| sql.to_owned())
}
mod spark_rejected_syntax;
pub use spark_rejected_syntax::spark_rejected_syntax;
mod spark_variant_colon;
mod spark_session_variables;
pub use spark_session_variables::{
    literal_sql as spark_literal_sql, query_relations, substitute_session_variables, table_names,
    substitute_session_variables_over,
};
pub use spark_error_sql::type_sql as spark_type_sql;
pub use spark_cast_rules::spark_logical_operands;
mod spark_identifier_clause;
pub use spark_identifier_clause::rewrite_identifier_clauses;
mod spark_nondeterministic;
mod spark_nullability;
pub use spark_nondeterministic::{
    spark_check_nondeterministic_expression, spark_expression_is_nondeterministic,
    spark_is_aggregate_function, spark_is_nondeterministic_function,
};
mod spark_object_store;
pub use spark_names::{
    name_select_items as spark_name_select_items, name_select_items_in_zone as spark_name_select_items_in_zone, parse_spark_sql, spark_duplicate_name, spark_expression_name, spark_output_name, spark_output_schema,
};
pub use spark_object_store::{SparkObjectStoreRegistry, is_object_store_path, spark_runtime_env};
mod spark_clock_rewrite;
mod spark_collation;
mod spark_collation_plan;
mod spark_collation_rewrite;
mod spark_complex_string;
mod spark_constants;
pub use spark_constants::namespace_functions;
mod spark_corr;
mod spark_count_min_sketch;
mod spark_counter_diff_rewrite;
mod spark_csv;
mod spark_date_arithmetic;
mod spark_date_part;
mod spark_datetime_format;
mod spark_datetime_parse;
mod spark_decimal_double;
mod spark_delta;
mod spark_json_tuple;
mod spark_unbase64;
pub use spark_delta::DeltaCdfOptions;
mod spark_cast_rules;
mod spark_wider_type;
mod spark_unnest_nullability;
mod spark_ast_rewrite;
mod spark_double_decimal;
mod spark_dialect;
mod spark_zone_names;
mod spark_division;
mod spark_extract_rewrite;
mod spark_file_tables;
mod spark_array_remove;
mod spark_geo;
mod spark_hash;
mod spark_histogram_numeric;
mod spark_hmac;
mod spark_iceberg;
mod spark_implicit_casts;
mod spark_interval_arithmetic;
mod spark_interval_cast;
mod ordered_limit;
pub mod spark_partition_id;
pub mod spark_struct_cast;
pub mod spark_local_scan;
mod spark_broadcast_join;
mod spark_ordered_merge;
pub mod spark_parquet_write;
pub mod parquet_user_schema;
mod spark_file_order;
mod spark_interval_literal_rewrite;
pub use spark_interval_literal_rewrite::SPARK_INTERVAL_TYPE_METADATA;
mod spark_listagg;
mod spark_misc;
pub mod spark_range;
mod spark_rand;
mod spark_reflect;
pub use spark_reflect::{ReflectHook, reflect_without_jvm, set_reflect_hook};
mod spark_round_scale;
mod spark_next_day;
mod spark_sentences;
mod spark_string_datetime_cast;
mod spark_sketch_hll;
mod spark_stable_sort;
mod spark_variance;
mod spark_sketch_kll;
mod spark_sketch_kmv;
mod spark_string_literals;
mod spark_sum;
mod spark_temporal_calls_rewrite;
mod spark_temporal_string;
mod spark_time_cast;
mod spark_time_part;
mod spark_time_window;
mod spark_time_window_rewrite;
mod spark_timestamp_add_diff;
mod spark_timestamp_cast;
mod spark_timestamp_precision;
mod spark_timestamp_types;
mod spark_top_k;
mod spark_typeof;
mod spark_unix_timestamp;
mod spark_values_rewrite;
mod spark_variant;
mod spark_variant_rewrite;
mod spark_xml;
mod split;
mod sql_generator;
mod str_to_map;
mod substring;
mod to_json;
mod to_number;
mod translate;
mod trim;
mod trunc_null;
mod try_arithmetic;
mod try_avg;
mod uniform;
mod url_codec;
mod window_rank_types;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::common::config::CsvOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::MemTable;
use datafusion::datasource::file_format::options::{
    ArrowReadOptions, AvroReadOptions, CsvReadOptions, JsonReadOptions, ParquetReadOptions,
};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::context::{SQLOptions, SessionConfig, SessionContext};
use datafusion::logical_expr::logical_plan::{Aggregate, LogicalPlan};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ExprSchemable,
    HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature, HigherOrderUDF,
    HigherOrderUDFImpl, LambdaParametersProgress, Operator, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, ValueOrLambda, Volatility, registry::FunctionRegistry,
};
pub use datafusion::logical_expr::{Expr, JoinType, SortExpr};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion_spark::SessionStateBuilderSpark;
use engine_rdd::Rdd;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

fn evaluate_indexed_array_lambda(
    input: datafusion::arrow::array::ArrayRef,
    lambda: &datafusion::logical_expr::LambdaArgument,
) -> datafusion::common::Result<(
    datafusion::arrow::array::ArrayRef,
    datafusion::arrow::array::ArrayRef,
    datafusion::arrow::array::Int32Array,
    datafusion::arrow::array::ArrayRef,
    Vec<usize>,
)> {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::{ArrowNativeType, DataType};
    use datafusion::common::utils::{
        adjust_offsets_for_slice, list_values, list_values_row_number, remove_list_null_values,
    };

    let executable = remove_list_null_values(&input)?;
    let values = list_values(executable.as_ref())?;
    let (indexes, offsets): (Vec<i32>, Vec<usize>) = match executable.data_type() {
        DataType::List(_) => {
            let offsets = adjust_offsets_for_slice(executable.as_list::<i32>());
            let mut indexes = Vec::with_capacity(values.len());
            let mut boundaries = Vec::with_capacity(offsets.len());
            boundaries.push(0);
            for window in offsets.windows(2) {
                let length = (window[1] - window[0]).as_usize();
                for index in 0..length {
                    indexes.push(i32::try_from(index).map_err(|_| {
                        DataFusionError::Execution("array lambda index exceeds INT range".into())
                    })?);
                }
                boundaries.push(boundaries.last().copied().unwrap() + length);
            }
            (indexes, boundaries)
        }
        DataType::LargeList(_) => {
            let offsets = adjust_offsets_for_slice(executable.as_list::<i64>());
            let mut indexes = Vec::with_capacity(values.len());
            let mut boundaries = Vec::with_capacity(offsets.len());
            boundaries.push(0);
            for window in offsets.windows(2) {
                let length = (window[1] - window[0]).as_usize();
                for index in 0..length {
                    indexes.push(i32::try_from(index).map_err(|_| {
                        DataFusionError::Execution("array lambda index exceeds INT range".into())
                    })?);
                }
                boundaries.push(boundaries.last().copied().unwrap() + length);
            }
            (indexes, boundaries)
        }
        other => {
            return Err(DataFusionError::Execution(format!(
                "array higher-order function expected list input, got {other}"
            )));
        }
    };
    let indexes = datafusion::arrow::array::Int32Array::from(indexes);
    let values_argument = || Ok(Arc::clone(&values));
    let indexes_argument = || Ok(Arc::new(indexes.clone()) as datafusion::arrow::array::ArrayRef);
    let result = lambda.evaluate(&[&values_argument, &indexes_argument], |captures| {
        let row_numbers = list_values_row_number(executable.as_ref())?;
        Ok(datafusion::arrow::compute::take_arrays(
            captures,
            &row_numbers,
            None,
        )?)
    })?;
    let result = result.into_array(values.len())?;
    Ok((executable, values, indexes, result, offsets))
}

fn fallible_stable_merge_sort<T, F>(
    values: &mut [T],
    scratch: &mut [T],
    compare: &F,
) -> datafusion::common::Result<()>
where
    T: Copy,
    F: Fn(T, T) -> datafusion::common::Result<i32>,
{
    if values.len() < 2 {
        return Ok(());
    }

    let middle = values.len() / 2;
    let (left, right) = values.split_at_mut(middle);
    let (left_scratch, right_scratch) = scratch.split_at_mut(middle);
    fallible_stable_merge_sort(left, left_scratch, compare)?;
    fallible_stable_merge_sort(right, right_scratch, compare)?;

    let left = &values[..middle];
    let right = &values[middle..];
    let (mut left_index, mut right_index) = (0, 0);
    for output_index in 0..values.len() {
        if left_index < left.len()
            && (right_index == right.len() || compare(left[left_index], right[right_index])? <= 0)
        {
            scratch[output_index] = left[left_index];
            left_index += 1;
        } else {
            scratch[output_index] = right[right_index];
            right_index += 1;
        }
    }
    values.copy_from_slice(scratch);
    Ok(())
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkForAllFunction {
    signature: HigherOrderSignature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkMapFilterFunction {
    signature: HigherOrderSignature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkTransformValuesFunction {
    signature: HigherOrderSignature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkTransformKeysFunction {
    signature: HigherOrderSignature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkMapZipWithFunction {
    signature: HigherOrderSignature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkZipWithFunction {
    signature: HigherOrderSignature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkArrayAggregateFunction {
    signature: HigherOrderSignature,
    aliases: Vec<String>,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkArrayTransformFunction {
    signature: HigherOrderSignature,
    aliases: Vec<String>,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkArrayFilterFunction {
    signature: HigherOrderSignature,
    aliases: Vec<String>,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkArrayExistsFunction {
    signature: HigherOrderSignature,
    aliases: Vec<String>,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkArraySortFunction {
    signature: HigherOrderSignature,
}

impl SparkArraySortFunction {
    fn new() -> Self {
        Self {
            signature: HigherOrderSignature::variadic_any(Volatility::Immutable),
        }
    }
}

impl HigherOrderUDFImpl for SparkArraySortFunction {
    fn name(&self) -> &str {
        "array_sort"
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<Vec<datafusion::arrow::datatypes::DataType>> {
        use datafusion::arrow::datatypes::DataType;

        if arg_types.len() != 1 {
            return Err(DataFusionError::Plan(
                "array_sort expects an array and an optional comparator lambda".into(),
            ));
        }
        match &arg_types[0] {
            DataType::List(_) | DataType::LargeList(_) => Ok(arg_types.to_vec()),
            other => Err(DataFusionError::Plan(format!(
                "array_sort expects an array, received {other}"
            ))),
        }
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<
            datafusion::arrow::datatypes::FieldRef,
            Option<datafusion::arrow::datatypes::FieldRef>,
        >],
    ) -> datafusion::common::Result<LambdaParametersProgress> {
        use datafusion::arrow::datatypes::DataType;

        match fields {
            [ValueOrLambda::Value(array)] => match array.data_type() {
                DataType::List(_) | DataType::LargeList(_) => {
                    Ok(LambdaParametersProgress::Complete(vec![]))
                }
                other => Err(DataFusionError::Plan(format!(
                    "array_sort expects an array, received {other}"
                ))),
            },
            [ValueOrLambda::Value(array), ValueOrLambda::Lambda(_)] => {
                let element = match array.data_type() {
                    DataType::List(element) | DataType::LargeList(element) => Arc::clone(element),
                    other => {
                        return Err(DataFusionError::Plan(format!(
                            "array_sort expects an array, received {other}"
                        )));
                    }
                };
                Ok(LambdaParametersProgress::Complete(vec![vec![
                    Arc::clone(&element),
                    element,
                ]]))
            }
            _ => Err(DataFusionError::Plan(
                "array_sort expects an array and an optional comparator lambda".into(),
            )),
        }
    }

    fn return_field_from_args(
        &self,
        args: HigherOrderReturnFieldArgs,
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::FieldRef> {
        use datafusion::arrow::datatypes::DataType;

        let array = match args.arg_fields {
            [ValueOrLambda::Value(array)] => Arc::clone(array),
            [
                ValueOrLambda::Value(array),
                ValueOrLambda::Lambda(comparator),
            ] => {
                if comparator.data_type() != &DataType::Int32 {
                    return Err(DataFusionError::Plan(format!(
                        "array_sort comparator must return INT, received {}",
                        comparator.data_type()
                    )));
                }
                Arc::clone(array)
            }
            _ => {
                return Err(DataFusionError::Plan(
                    "array_sort expects an array and an optional comparator lambda".into(),
                ));
            }
        };
        match array.data_type() {
            DataType::List(_) | DataType::LargeList(_) => Ok(array),
            other => Err(DataFusionError::Plan(format!(
                "array_sort expects an array, received {other}"
            ))),
        }
    }

    fn invoke_with_args(
        &self,
        args: HigherOrderFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, AsArray, UInt64Array};
        use datafusion::arrow::datatypes::{ArrowNativeType, DataType};
        use datafusion::common::ScalarValue;
        use datafusion::common::utils::{
            adjust_offsets_for_slice, list_values, list_values_row_number, remove_list_null_values,
        };
        use datafusion::logical_expr::ValueOrLambda;

        let (input, comparator) = match args.args.as_slice() {
            [ValueOrLambda::Value(input)] => (input, None),
            [
                ValueOrLambda::Value(input),
                ValueOrLambda::Lambda(comparator),
            ] => (input, Some(comparator)),
            _ => {
                return Err(DataFusionError::Execution(
                    "array_sort expects an array and an optional comparator lambda".into(),
                ));
            }
        };
        let original = input.to_array(args.number_rows)?;
        let Some(comparator) = comparator else {
            // Spark's array_sort places null elements last in ascending order.
            let string_field = Arc::new(datafusion::arrow::datatypes::Field::new(
                "",
                DataType::Utf8,
                false,
            ));
            let udf_args = ScalarFunctionArgs {
                args: vec![
                    input.clone(),
                    ColumnarValue::Scalar(ScalarValue::Utf8(Some("ASC".into()))),
                    ColumnarValue::Scalar(ScalarValue::Utf8(Some("NULLS LAST".into()))),
                ],
                arg_fields: vec![
                    match &args.arg_fields[0] {
                        ValueOrLambda::Value(field) => Arc::clone(field),
                        ValueOrLambda::Lambda(_) => {
                            unreachable!("array_sort first argument is a value")
                        }
                    },
                    Arc::clone(&string_field),
                    Arc::clone(&string_field),
                ],
                number_rows: args.number_rows,
                return_field: Arc::clone(&args.return_field),
                config_options: Arc::clone(&args.config_options),
            };
            return datafusion::functions_nested::sort::ArraySort::new().invoke_with_args(udf_args);
        };

        if original.null_count() == original.len() {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(args.return_type(), args.number_rows),
            ));
        }
        let executable = remove_list_null_values(&original)?;
        let values = list_values(executable.as_ref())?;
        let row_numbers = list_values_row_number(executable.as_ref())?;
        let mut sorted_indices = Vec::with_capacity(values.len());

        let compare_indices =
            |left_index: usize, right_index: usize| -> datafusion::common::Result<i32> {
                let left = values.slice(left_index, 1);
                let right = values.slice(right_index, 1);
                let left_argument = || Ok(Arc::clone(&left));
                let right_argument = || Ok(Arc::clone(&right));
                let comparison = comparator
                    .evaluate(&[&left_argument, &right_argument], |captures| {
                        Ok(datafusion::arrow::compute::take_arrays(
                            captures,
                            &row_numbers.slice(left_index, 1),
                            None,
                        )?)
                    })?
                    .into_array(1)?;
                match ScalarValue::try_from_array(&comparison, 0)? {
                    ScalarValue::Int32(Some(order)) => Ok(order),
                    ScalarValue::Int32(None) => Err(DataFusionError::Execution(
                        "array_sort comparator returned NULL".into(),
                    )),
                    value => Err(DataFusionError::Execution(format!(
                        "array_sort comparator must return INT, received {}",
                        value.data_type()
                    ))),
                }
            };
        let mut sort_row = |start: usize, end: usize| -> datafusion::common::Result<()> {
            let mut indices: Vec<usize> = (start..end).collect();
            let mut scratch = vec![0usize; indices.len()];
            fallible_stable_merge_sort(&mut indices, &mut scratch, &compare_indices)?;
            sorted_indices.extend(indices.into_iter().map(|index| index as u64));
            Ok(())
        };

        match executable.data_type() {
            DataType::List(_) => {
                let offsets = adjust_offsets_for_slice(executable.as_list::<i32>());
                for window in offsets.windows(2) {
                    sort_row(window[0].as_usize(), window[1].as_usize())?;
                }
                let sorted_values = datafusion::arrow::compute::take(
                    &values,
                    &UInt64Array::from(sorted_indices),
                    None,
                )?;
                let output_field = match args.return_type() {
                    DataType::List(field) => Arc::clone(field),
                    other => {
                        return Err(DataFusionError::Execution(format!(
                            "array_sort expected list output, received {other}"
                        )));
                    }
                };
                Ok(ColumnarValue::Array(Arc::new(
                    datafusion::arrow::array::ListArray::new(
                        output_field,
                        offsets,
                        sorted_values,
                        original.nulls().cloned(),
                    ),
                )))
            }
            DataType::LargeList(_) => {
                let offsets = adjust_offsets_for_slice(executable.as_list::<i64>());
                for window in offsets.windows(2) {
                    sort_row(window[0].as_usize(), window[1].as_usize())?;
                }
                let sorted_values = datafusion::arrow::compute::take(
                    &values,
                    &UInt64Array::from(sorted_indices),
                    None,
                )?;
                let output_field = match args.return_type() {
                    DataType::LargeList(field) => Arc::clone(field),
                    other => {
                        return Err(DataFusionError::Execution(format!(
                            "array_sort expected large list output, received {other}"
                        )));
                    }
                };
                Ok(ColumnarValue::Array(Arc::new(
                    datafusion::arrow::array::LargeListArray::new(
                        output_field,
                        offsets,
                        sorted_values,
                        original.nulls().cloned(),
                    ),
                )))
            }
            other => Err(DataFusionError::Execution(format!(
                "array_sort expects list input, received {other}"
            ))),
        }
    }
}

impl SparkArrayExistsFunction {
    fn new() -> Self {
        Self {
            signature: HigherOrderSignature::exact(
                vec![ValueOrLambda::Value(()), ValueOrLambda::Lambda(())],
                Volatility::Immutable,
            ),
            aliases: vec!["exists".into(), "any_match".into(), "list_any_match".into()],
        }
    }
}

impl SparkArrayFilterFunction {
    fn new() -> Self {
        Self {
            signature: HigherOrderSignature::exact(
                vec![ValueOrLambda::Value(()), ValueOrLambda::Lambda(())],
                Volatility::Immutable,
            ),
            aliases: vec!["filter".into(), "list_filter".into()],
        }
    }
}

impl SparkArrayTransformFunction {
    fn new() -> Self {
        Self {
            signature: HigherOrderSignature::exact(
                vec![ValueOrLambda::Value(()), ValueOrLambda::Lambda(())],
                Volatility::Immutable,
            ),
            aliases: vec!["transform".into(), "list_transform".into()],
        }
    }
}

impl HigherOrderUDFImpl for SparkArrayTransformFunction {
    fn name(&self) -> &str {
        "array_transform"
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<Vec<datafusion::arrow::datatypes::DataType>> {
        use datafusion::arrow::datatypes::DataType;
        if arg_types.len() != 1 {
            return Err(DataFusionError::Plan(
                "transform expects one array argument".into(),
            ));
        }
        let list_type = match &arg_types[0] {
            DataType::List(_) | DataType::LargeList(_) => arg_types[0].clone(),
            DataType::ListView(field) | DataType::FixedSizeList(field, _) => {
                DataType::List(Arc::clone(field))
            }
            DataType::LargeListView(field) => DataType::LargeList(Arc::clone(field)),
            DataType::Null => DataType::new_list(DataType::Null, true),
            other => {
                return Err(DataFusionError::Plan(format!(
                    "transform expects an array, received {other}"
                )));
            }
        };
        Ok(vec![list_type])
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<
            datafusion::arrow::datatypes::FieldRef,
            Option<datafusion::arrow::datatypes::FieldRef>,
        >],
    ) -> datafusion::common::Result<LambdaParametersProgress> {
        use datafusion::arrow::datatypes::{DataType, Field};
        let [ValueOrLambda::Value(array), ValueOrLambda::Lambda(_)] = fields else {
            return Err(DataFusionError::Plan(
                "transform expects an array followed by a lambda".into(),
            ));
        };
        let element = match array.data_type() {
            DataType::List(field) | DataType::LargeList(field) => Arc::clone(field),
            other => {
                return Err(DataFusionError::Plan(format!(
                    "transform expects an array, received {other}"
                )));
            }
        };
        Ok(LambdaParametersProgress::Complete(vec![vec![
            element,
            Arc::new(Field::new("index", DataType::Int32, false)),
        ]]))
    }

    fn return_field_from_args(
        &self,
        args: HigherOrderReturnFieldArgs,
    ) -> datafusion::common::Result<Arc<datafusion::arrow::datatypes::Field>> {
        use datafusion::arrow::datatypes::{DataType, Field};
        let [ValueOrLambda::Value(array), ValueOrLambda::Lambda(value)] = args.arg_fields else {
            return Err(DataFusionError::Plan(
                "transform expects an array followed by a lambda".into(),
            ));
        };
        let field = Arc::new(Field::new_list_field(
            value.data_type().clone(),
            value.is_nullable(),
        ));
        let output_type = match array.data_type() {
            DataType::List(_) => DataType::List(field),
            DataType::LargeList(_) => DataType::LargeList(field),
            other => {
                return Err(DataFusionError::Plan(format!(
                    "transform expects an array, received {other}"
                )));
            }
        };
        Ok(Arc::new(Field::new("", output_type, array.is_nullable())))
    }

    fn invoke_with_args(
        &self,
        args: HigherOrderFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, AsArray, Int32Array, LargeListArray, ListArray};
        use datafusion::arrow::datatypes::ArrowNativeType;
        use datafusion::common::utils::{
            adjust_offsets_for_slice, list_values, list_values_row_number, remove_list_null_values,
        };
        use datafusion::logical_expr::ValueOrLambda;

        let [ValueOrLambda::Value(input), ValueOrLambda::Lambda(lambda)] = &args.args[..] else {
            return Err(DataFusionError::Execution(
                "transform expects an array followed by a lambda".into(),
            ));
        };
        let original = input.to_array(args.number_rows)?;
        if original.null_count() == original.len() {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(args.return_type(), original.len()),
            ));
        }
        let executable = remove_list_null_values(&original)?;
        let values = list_values(executable.as_ref())?;
        let indexes = match executable.data_type() {
            datafusion::arrow::datatypes::DataType::List(_) => {
                let offsets = adjust_offsets_for_slice(executable.as_list::<i32>());
                let mut indexes = Vec::with_capacity(values.len());
                for window in offsets.windows(2) {
                    for index in 0..(window[1] - window[0]).as_usize() {
                        indexes.push(i32::try_from(index).map_err(|_| {
                            DataFusionError::Execution(
                                "transform array index exceeds INT range".into(),
                            )
                        })?);
                    }
                }
                indexes
            }
            datafusion::arrow::datatypes::DataType::LargeList(_) => {
                let offsets = adjust_offsets_for_slice(executable.as_list::<i64>());
                let mut indexes = Vec::with_capacity(values.len());
                for window in offsets.windows(2) {
                    for index in 0..(window[1] - window[0]).as_usize() {
                        indexes.push(i32::try_from(index).map_err(|_| {
                            DataFusionError::Execution(
                                "transform array index exceeds INT range".into(),
                            )
                        })?);
                    }
                }
                indexes
            }
            other => {
                return Err(DataFusionError::Execution(format!(
                    "transform expected list input, received {other}"
                )));
            }
        };
        let values_argument = || Ok(Arc::clone(&values));
        let indexes = Arc::new(Int32Array::from(indexes));
        let indexes_argument = || Ok(Arc::clone(&indexes) as datafusion::arrow::array::ArrayRef);
        let transformed = lambda.evaluate(&[&values_argument, &indexes_argument], |captures| {
            let row_numbers = list_values_row_number(executable.as_ref())?;
            Ok(datafusion::arrow::compute::take_arrays(
                captures,
                &row_numbers,
                None,
            )?)
        })?;
        let transformed = transformed.into_array(values.len())?;
        let output_field = match args.return_type() {
            datafusion::arrow::datatypes::DataType::List(field)
            | datafusion::arrow::datatypes::DataType::LargeList(field) => Arc::clone(field),
            other => {
                return Err(DataFusionError::Execution(format!(
                    "transform expected list output, received {other}"
                )));
            }
        };
        match executable.data_type() {
            datafusion::arrow::datatypes::DataType::List(_) => {
                Ok(ColumnarValue::Array(Arc::new(ListArray::new(
                    output_field,
                    adjust_offsets_for_slice(executable.as_list::<i32>()),
                    transformed,
                    original.nulls().cloned(),
                ))))
            }
            datafusion::arrow::datatypes::DataType::LargeList(_) => {
                Ok(ColumnarValue::Array(Arc::new(LargeListArray::new(
                    output_field,
                    adjust_offsets_for_slice(executable.as_list::<i64>()),
                    transformed,
                    original.nulls().cloned(),
                ))))
            }
            _ => unreachable!(),
        }
    }
}

impl HigherOrderUDFImpl for SparkArrayFilterFunction {
    fn name(&self) -> &str {
        "array_filter"
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<Vec<datafusion::arrow::datatypes::DataType>> {
        SparkArrayTransformFunction::new().coerce_value_types(arg_types)
    }

    fn lambda_parameters(
        &self,
        step: usize,
        fields: &[ValueOrLambda<
            datafusion::arrow::datatypes::FieldRef,
            Option<datafusion::arrow::datatypes::FieldRef>,
        >],
    ) -> datafusion::common::Result<LambdaParametersProgress> {
        SparkArrayTransformFunction::new().lambda_parameters(step, fields)
    }

    fn return_field_from_args(
        &self,
        args: HigherOrderReturnFieldArgs,
    ) -> datafusion::common::Result<Arc<datafusion::arrow::datatypes::Field>> {
        let [ValueOrLambda::Value(array), ValueOrLambda::Lambda(_)] = args.arg_fields else {
            return Err(DataFusionError::Plan(
                "filter expects an array followed by a lambda".into(),
            ));
        };
        Ok(Arc::clone(&array))
    }

    fn invoke_with_args(
        &self,
        args: HigherOrderFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::array::{
            Array, BooleanArray, BooleanBuilder, LargeListArray, ListArray,
        };
        use datafusion::arrow::buffer::OffsetBuffer;
        use datafusion::arrow::compute::filter;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::logical_expr::ValueOrLambda;

        let [ValueOrLambda::Value(input), ValueOrLambda::Lambda(lambda)] = &args.args[..] else {
            return Err(DataFusionError::Execution(
                "filter expects an array followed by a lambda".into(),
            ));
        };
        let original = input.to_array(args.number_rows)?;
        if original.null_count() == original.len() {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(args.return_type(), original.len()),
            ));
        }
        let (executable, values, _indexes, evaluated, boundaries) =
            evaluate_indexed_array_lambda(Arc::clone(&original), lambda)?;
        let predicate = evaluated
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "filter predicate must return BOOLEAN, got {}",
                    evaluated.data_type()
                ))
            })?;
        let mut keep = BooleanBuilder::with_capacity(values.len());
        let mut lengths = Vec::with_capacity(original.len());
        for window in boundaries.windows(2) {
            let mut kept = 0usize;
            for index in window[0]..window[1] {
                let include = predicate.is_valid(index) && predicate.value(index);
                keep.append_value(include);
                kept += usize::from(include);
            }
            lengths.push(kept);
        }
        let keep = keep.finish();
        let filtered = filter(&values, &keep)?;
        let field = match args.return_type() {
            DataType::List(field) | DataType::LargeList(field) => Arc::clone(field),
            other => {
                return Err(DataFusionError::Execution(format!(
                    "filter expected list output, got {other}"
                )));
            }
        };
        match executable.data_type() {
            DataType::List(_) => Ok(ColumnarValue::Array(Arc::new(ListArray::new(
                field,
                OffsetBuffer::from_lengths(lengths),
                filtered,
                original.nulls().cloned(),
            )))),
            DataType::LargeList(_) => Ok(ColumnarValue::Array(Arc::new(LargeListArray::new(
                field,
                OffsetBuffer::from_lengths(lengths),
                filtered,
                original.nulls().cloned(),
            )))),
            other => Err(DataFusionError::Execution(format!(
                "filter expected list input, got {other}"
            ))),
        }
    }
}

impl HigherOrderUDFImpl for SparkArrayExistsFunction {
    fn name(&self) -> &str {
        "array_any_match"
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<Vec<datafusion::arrow::datatypes::DataType>> {
        SparkArrayTransformFunction::new().coerce_value_types(arg_types)
    }

    fn lambda_parameters(
        &self,
        step: usize,
        fields: &[ValueOrLambda<
            datafusion::arrow::datatypes::FieldRef,
            Option<datafusion::arrow::datatypes::FieldRef>,
        >],
    ) -> datafusion::common::Result<LambdaParametersProgress> {
        SparkArrayTransformFunction::new().lambda_parameters(step, fields)
    }

    fn return_field_from_args(
        &self,
        args: HigherOrderReturnFieldArgs,
    ) -> datafusion::common::Result<Arc<datafusion::arrow::datatypes::Field>> {
        let [ValueOrLambda::Value(array), ValueOrLambda::Lambda(lambda)] = args.arg_fields else {
            return Err(DataFusionError::Plan(
                "exists expects an array followed by a lambda".into(),
            ));
        };
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            "",
            datafusion::arrow::datatypes::DataType::Boolean,
            array.is_nullable() || lambda.is_nullable(),
        )))
    }

    fn invoke_with_args(
        &self,
        args: HigherOrderFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, BooleanArray};
        use datafusion::arrow::buffer::NullBuffer;
        use datafusion::logical_expr::ValueOrLambda;

        let [ValueOrLambda::Value(input), ValueOrLambda::Lambda(lambda)] = &args.args[..] else {
            return Err(DataFusionError::Execution(
                "exists expects an array followed by a lambda".into(),
            ));
        };
        let original = input.to_array(args.number_rows)?;
        if original.null_count() == original.len() {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(args.return_type(), original.len()),
            ));
        }
        let (_executable, _values, _indexes, evaluated, boundaries) =
            evaluate_indexed_array_lambda(Arc::clone(&original), lambda)?;
        let predicate = evaluated
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "exists predicate must return BOOLEAN, got {}",
                    evaluated.data_type()
                ))
            })?;
        let mut result = Vec::with_capacity(original.len());
        for range in boundaries.windows(2) {
            let (start, end) = (range[0], range[1]);
            let any_true =
                (start..end).any(|index| predicate.is_valid(index) && predicate.value(index));
            let any_null = (start..end).any(|index| predicate.is_null(index));
            result.push(if any_true {
                Some(true)
            } else if any_null {
                None
            } else {
                Some(false)
            });
        }
        let (values, predicate_nulls) = BooleanArray::from(result).into_parts();
        let nulls = NullBuffer::union(original.nulls(), predicate_nulls.as_ref());
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(
            values, nulls,
        ))))
    }
}

impl SparkMapZipWithFunction {
    fn new() -> Self {
        Self {
            signature: HigherOrderSignature::exact(
                vec![
                    ValueOrLambda::Value(()),
                    ValueOrLambda::Value(()),
                    ValueOrLambda::Lambda(()),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl SparkZipWithFunction {
    fn new() -> Self {
        Self {
            signature: HigherOrderSignature::exact(
                vec![
                    ValueOrLambda::Value(()),
                    ValueOrLambda::Value(()),
                    ValueOrLambda::Lambda(()),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl SparkArrayAggregateFunction {
    fn new() -> Self {
        Self {
            signature: HigherOrderSignature::user_defined(Volatility::Immutable),
            aliases: vec!["reduce".to_string()],
        }
    }
}

impl HigherOrderUDFImpl for SparkArrayAggregateFunction {
    fn name(&self) -> &str {
        "aggregate"
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<Vec<datafusion::arrow::datatypes::DataType>> {
        use datafusion::arrow::datatypes::DataType;
        if arg_types.len() != 2 {
            return Err(DataFusionError::Plan(
                "aggregate expects an array and an initial state".into(),
            ));
        }
        if !matches!(
            arg_types[0],
            DataType::List(_) | DataType::LargeList(_) | DataType::Null
        ) {
            return Err(DataFusionError::Plan(format!(
                "aggregate expects an array as its first argument, received {}",
                arg_types[0]
            )));
        }
        Ok(arg_types.to_vec())
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<
            datafusion::arrow::datatypes::FieldRef,
            Option<datafusion::arrow::datatypes::FieldRef>,
        >],
    ) -> datafusion::common::Result<LambdaParametersProgress> {
        use datafusion::arrow::datatypes::{DataType, Field};
        let (array, initial, lambda_count) = match fields {
            [
                ValueOrLambda::Value(array),
                ValueOrLambda::Value(initial),
                ValueOrLambda::Lambda(_),
            ] => (array, initial, 1),
            [
                ValueOrLambda::Value(array),
                ValueOrLambda::Value(initial),
                ValueOrLambda::Lambda(_),
                ValueOrLambda::Lambda(_),
            ] => (array, initial, 2),
            _ => {
                return Err(DataFusionError::Plan(
                    "aggregate expects (array, start, merge[, finish])".into(),
                ));
            }
        };
        let element = match array.data_type() {
            DataType::List(field) | DataType::LargeList(field) => field.as_ref().clone(),
            DataType::Null => Field::new("item", DataType::Null, true),
            other => {
                return Err(DataFusionError::Plan(format!(
                    "aggregate expects an array, received {other}"
                )));
            }
        };
        // Spark conservatively treats the accumulator as nullable while folding,
        // even when the initial expression itself is non-nullable.
        let accumulator = Arc::new(initial.as_ref().clone().with_nullable(true));
        let merge_fields = vec![Arc::clone(&accumulator), Arc::new(element)];
        let mut parameters = vec![merge_fields];
        if lambda_count == 2 {
            parameters.push(vec![accumulator]);
        }
        Ok(LambdaParametersProgress::Complete(parameters))
    }

    fn return_field_from_args(
        &self,
        args: HigherOrderReturnFieldArgs,
    ) -> datafusion::common::Result<Arc<datafusion::arrow::datatypes::Field>> {
        use datafusion::arrow::datatypes::Field;
        let (array, initial, merge, finish) = match args.arg_fields {
            [
                ValueOrLambda::Value(array),
                ValueOrLambda::Value(initial),
                ValueOrLambda::Lambda(merge),
            ] => (array, initial, merge, None),
            [
                ValueOrLambda::Value(array),
                ValueOrLambda::Value(initial),
                ValueOrLambda::Lambda(merge),
                ValueOrLambda::Lambda(finish),
            ] => (array, initial, merge, Some(finish)),
            _ => {
                return Err(DataFusionError::Plan(
                    "aggregate expects (array, start, merge[, finish])".into(),
                ));
            }
        };
        // Spark: DataType.equalsStructurally(merge, zero, ignoreNullability = true).
        if !equals_structurally(initial.data_type(), merge.data_type()) {
            return Err(DataFusionError::Plan(format!(
                "aggregate merge lambda must return the initial state type {}, received {}",
                initial.data_type(),
                merge.data_type()
            )));
        }
        let result_type = finish
            .map(|field| field.data_type().clone())
            .unwrap_or_else(|| initial.data_type().clone());
        let nullable = array.is_nullable()
            || finish
                .map(|field| field.is_nullable())
                // The implicit finish lambda is the nullable accumulator identity.
                .unwrap_or(true);
        Ok(Arc::new(Field::new("", result_type, nullable)))
    }

    fn invoke_with_args(
        &self,
        args: HigherOrderFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, AsArray, Int32Array, UInt64Array};
        use datafusion::arrow::datatypes::{ArrowNativeType, DataType};
        use datafusion::common::utils::{
            adjust_offsets_for_slice, list_values, remove_list_null_values,
        };

        let (input, initial, merge, finish) = match args.args.as_slice() {
            [
                ValueOrLambda::Value(input),
                ValueOrLambda::Value(initial),
                ValueOrLambda::Lambda(merge),
            ] => (input, initial, merge, None),
            [
                ValueOrLambda::Value(input),
                ValueOrLambda::Value(initial),
                ValueOrLambda::Lambda(merge),
                ValueOrLambda::Lambda(finish),
            ] => (input, initial, merge, Some(finish)),
            _ => {
                return Err(DataFusionError::Execution(
                    "aggregate expects (array, start, merge[, finish])".into(),
                ));
            }
        };
        let original = input.to_array(args.number_rows)?;
        let initial_values = initial.to_array(args.number_rows)?;
        let rows = args.number_rows;
        if matches!(original.data_type(), DataType::Null) || original.null_count() == rows {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(args.return_type(), rows),
            ));
        }
        let executable = remove_list_null_values(&original)?;
        let values = list_values(executable.as_ref())?;
        let offsets: Vec<usize> = match executable.data_type() {
            DataType::List(_) => adjust_offsets_for_slice(executable.as_list::<i32>())
                .iter()
                .map(|offset| offset.as_usize())
                .collect(),
            DataType::LargeList(_) => adjust_offsets_for_slice(executable.as_list::<i64>())
                .iter()
                .map(|offset| offset.as_usize())
                .collect(),
            other => {
                return Err(DataFusionError::Execution(format!(
                    "aggregate expects a list array, received {other}"
                )));
            }
        };

        let mut states = (0..rows)
            .map(|row| ScalarValue::try_from_array(initial_values.as_ref(), row))
            .collect::<datafusion::common::Result<Vec<_>>>()?;
        let valid_rows: Vec<bool> = (0..rows).map(|row| !original.is_null(row)).collect();
        let max_len = (0..rows)
            .filter(|&row| valid_rows[row])
            .map(|row| offsets[row + 1] - offsets[row])
            .max()
            .unwrap_or(0);

        for position in 0..max_len {
            let mut active_rows = Vec::new();
            let mut value_indices = Vec::new();
            for row in 0..rows {
                if valid_rows[row] && position < offsets[row + 1] - offsets[row] {
                    active_rows.push(i32::try_from(row).map_err(|_| {
                        DataFusionError::Execution("aggregate row index exceeds INT range".into())
                    })?);
                    value_indices.push(u64::try_from(offsets[row] + position).map_err(|_| {
                        DataFusionError::Execution(
                            "aggregate element index exceeds UINT64 range".into(),
                        )
                    })?);
                }
            }
            let row_indexes = Int32Array::from(active_rows.clone());
            let state_subset = active_rows
                .iter()
                .map(|&row| states[row as usize].clone())
                .collect::<Vec<_>>();
            let state_array = ScalarValue::iter_to_array(state_subset.into_iter())?;
            let element_array = datafusion::arrow::compute::take(
                values.as_ref(),
                &UInt64Array::from(value_indices),
                None,
            )?;
            let state_arg = || Ok(Arc::clone(&state_array));
            let element_arg = || Ok(Arc::clone(&element_array));
            let merged = merge
                .evaluate(&[&state_arg, &element_arg], |captures| {
                    Ok(datafusion::arrow::compute::take_arrays(
                        captures,
                        &row_indexes,
                        None,
                    )?)
                })?
                .into_array(active_rows.len())?;
            let merged = relabel_like(merged, state_array.data_type())?;
            for (index, row) in active_rows.into_iter().enumerate() {
                states[row as usize] = ScalarValue::try_from_array(merged.as_ref(), index)?;
            }
        }

        if let Some(finish) = finish {
            let active_rows: Vec<i32> = (0..rows)
                .filter(|&row| valid_rows[row])
                .map(|row| {
                    i32::try_from(row).map_err(|_| {
                        DataFusionError::Execution("aggregate row index exceeds INT range".into())
                    })
                })
                .collect::<datafusion::common::Result<Vec<_>>>()?;
            let row_indexes = Int32Array::from(active_rows.clone());
            let state_subset = active_rows
                .iter()
                .map(|&row| states[row as usize].clone())
                .collect::<Vec<_>>();
            let state_array = ScalarValue::iter_to_array(state_subset.into_iter())?;
            let state_arg = || Ok(Arc::clone(&state_array));
            let finished = if active_rows.is_empty() {
                datafusion::arrow::array::new_empty_array(args.return_type())
            } else {
                finish
                    .evaluate(&[&state_arg], |captures| {
                        Ok(datafusion::arrow::compute::take_arrays(
                            captures,
                            &row_indexes,
                            None,
                        )?)
                    })?
                    .into_array(active_rows.len())?
            };
            let mut output = (0..rows)
                .map(|_| ScalarValue::try_from(args.return_type()))
                .collect::<datafusion::common::Result<Vec<_>>>()?;
            for (index, row) in active_rows.into_iter().enumerate() {
                output[row as usize] = ScalarValue::try_from_array(finished.as_ref(), index)?;
            }
            Ok(ColumnarValue::Array(ScalarValue::iter_to_array(
                output.into_iter(),
            )?))
        } else {
            let state_type = args.return_type();
            let mut output = (0..rows)
                .map(|row| {
                    if valid_rows[row] {
                        Ok(states[row].clone())
                    } else {
                        ScalarValue::try_from(state_type)
                    }
                })
                .collect::<datafusion::common::Result<Vec<_>>>()?;
            // Keep `output` mutable so its type is inferred by iter_to_array even
            // when every valid row contains a NULL accumulator.
            Ok(ColumnarValue::Array(ScalarValue::iter_to_array(
                output.drain(..),
            )?))
        }
    }
}

impl HigherOrderUDFImpl for SparkZipWithFunction {
    fn name(&self) -> &str {
        "zip_with"
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<Vec<datafusion::arrow::datatypes::DataType>> {
        use datafusion::arrow::datatypes::DataType;
        if arg_types.len() != 2 {
            return Err(DataFusionError::Plan(
                "zip_with expects two array arguments".into(),
            ));
        }
        for (index, data_type) in arg_types.iter().enumerate() {
            if !matches!(
                data_type,
                DataType::List(_) | DataType::LargeList(_) | DataType::Null
            ) {
                return Err(DataFusionError::Plan(format!(
                    "zip_with expects array arguments, received {data_type} as argument {index}"
                )));
            }
        }
        Ok(arg_types.to_vec())
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<
            datafusion::arrow::datatypes::FieldRef,
            Option<datafusion::arrow::datatypes::FieldRef>,
        >],
    ) -> datafusion::common::Result<LambdaParametersProgress> {
        use datafusion::arrow::datatypes::{DataType, Field};
        let [
            ValueOrLambda::Value(left),
            ValueOrLambda::Value(right),
            ValueOrLambda::Lambda(_),
        ] = fields
        else {
            return Err(DataFusionError::Plan(
                "zip_with expects two arrays followed by a lambda".into(),
            ));
        };
        let element_field = |array: &datafusion::arrow::datatypes::FieldRef| match array.data_type()
        {
            DataType::List(field) | DataType::LargeList(field) => {
                Ok(Arc::new(field.as_ref().clone().with_nullable(true)))
            }
            DataType::Null => Ok(Arc::new(Field::new("item", DataType::Null, true))),
            other => Err(DataFusionError::Plan(format!(
                "zip_with expects array arguments, received {other}"
            ))),
        };
        Ok(LambdaParametersProgress::Complete(vec![vec![
            element_field(left)?,
            element_field(right)?,
        ]]))
    }

    fn return_field_from_args(
        &self,
        args: HigherOrderReturnFieldArgs,
    ) -> datafusion::common::Result<Arc<datafusion::arrow::datatypes::Field>> {
        use datafusion::arrow::datatypes::{DataType, Field};
        let [
            ValueOrLambda::Value(left),
            ValueOrLambda::Value(right),
            ValueOrLambda::Lambda(value),
        ] = args.arg_fields
        else {
            return Err(DataFusionError::Plan(
                "zip_with expects two arrays followed by a lambda".into(),
            ));
        };
        let list_field = Arc::new(Field::new_list_field(
            value.data_type().clone(),
            value.is_nullable(),
        ));
        let output_type = match (left.data_type(), right.data_type()) {
            (DataType::LargeList(_), _) | (_, DataType::LargeList(_)) => {
                DataType::LargeList(list_field)
            }
            (DataType::List(_), DataType::List(_)) => DataType::List(list_field),
            (DataType::Null, DataType::List(_)) | (DataType::List(_), DataType::Null) => {
                DataType::List(list_field)
            }
            (left_type, right_type) => {
                return Err(DataFusionError::Plan(format!(
                    "zip_with expects array arguments, received {left_type} and {right_type}"
                )));
            }
        };
        Ok(Arc::new(Field::new(
            "",
            output_type,
            left.is_nullable() || right.is_nullable(),
        )))
    }

    fn invoke_with_args(
        &self,
        args: HigherOrderFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::array::{
            Array, AsArray, Int32Array, LargeListArray, ListArray, UInt64Array,
        };
        use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
        use datafusion::arrow::datatypes::{ArrowNativeType, DataType};
        use datafusion::common::utils::{list_values, remove_list_null_values};
        use datafusion::logical_expr::ValueOrLambda;

        let [
            ValueOrLambda::Value(left_input),
            ValueOrLambda::Value(right_input),
            ValueOrLambda::Lambda(lambda),
        ] = &args.args[..]
        else {
            return Err(DataFusionError::Execution(
                "zip_with expects two arrays followed by a lambda".into(),
            ));
        };
        let left_original = left_input.to_array(args.number_rows)?;
        let right_original = right_input.to_array(args.number_rows)?;
        if matches!(left_original.data_type(), DataType::Null)
            || matches!(right_original.data_type(), DataType::Null)
            || left_original.null_count() == left_original.len()
            || right_original.null_count() == right_original.len()
        {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(args.return_type(), args.number_rows),
            ));
        }
        let left = remove_list_null_values(&left_original)?;
        let right = remove_list_null_values(&right_original)?;
        let left_values = list_values(left.as_ref())?;
        let right_values = list_values(right.as_ref())?;

        let offsets = |array: &dyn Array| -> datafusion::common::Result<Vec<usize>> {
            match array.data_type() {
                DataType::List(_) => {
                    let offsets = array.as_list::<i32>().offsets();
                    let base = offsets[0].as_usize();
                    Ok(offsets
                        .iter()
                        .map(|offset| offset.as_usize() - base)
                        .collect())
                }
                DataType::LargeList(_) => {
                    let offsets = array.as_list::<i64>().offsets();
                    let base = offsets[0].as_usize();
                    Ok(offsets
                        .iter()
                        .map(|offset| offset.as_usize() - base)
                        .collect())
                }
                other => Err(DataFusionError::Execution(format!(
                    "zip_with expected list inputs, received {other}"
                ))),
            }
        };
        let left_offsets = offsets(left.as_ref())?;
        let right_offsets = offsets(right.as_ref())?;
        let mut left_indices = Vec::new();
        let mut right_indices = Vec::new();
        let mut capture_rows = Vec::new();
        let mut lengths = Vec::with_capacity(args.number_rows);
        let mut valid_rows = Vec::with_capacity(args.number_rows);
        for row in 0..args.number_rows {
            if left_original.is_null(row) || right_original.is_null(row) {
                lengths.push(0);
                valid_rows.push(false);
                continue;
            }
            valid_rows.push(true);
            let left_start = left_offsets[row];
            let left_end = left_offsets[row + 1];
            let right_start = right_offsets[row];
            let right_end = right_offsets[row + 1];
            let length = (left_end - left_start).max(right_end - right_start);
            lengths.push(length);
            for index in 0..length {
                left_indices
                    .push((index < left_end - left_start).then_some((left_start + index) as u64));
                right_indices.push(
                    (index < right_end - right_start).then_some((right_start + index) as u64),
                );
                capture_rows.push(i32::try_from(row).map_err(|_| {
                    DataFusionError::Execution("zip_with row index exceeds INT range".into())
                })?);
            }
        }
        let left_indices = UInt64Array::from(left_indices);
        let right_indices = UInt64Array::from(right_indices);
        let left_values =
            datafusion::arrow::compute::take(left_values.as_ref(), &left_indices, None)?;
        let right_values =
            datafusion::arrow::compute::take(right_values.as_ref(), &right_indices, None)?;
        let capture_rows = Int32Array::from(capture_rows);
        let left_arg = || Ok(Arc::clone(&left_values));
        let right_arg = || Ok(Arc::clone(&right_values));
        let transformed = if capture_rows.is_empty() {
            let element_type = match args.return_type() {
                DataType::List(field) | DataType::LargeList(field) => field.data_type(),
                other => {
                    return Err(DataFusionError::Execution(format!(
                        "zip_with expected list output, received {other}"
                    )));
                }
            };
            datafusion::arrow::array::new_empty_array(element_type)
        } else {
            lambda
                .evaluate(&[&left_arg, &right_arg], |captures| {
                    Ok(datafusion::arrow::compute::take_arrays(
                        captures,
                        &capture_rows,
                        None,
                    )?)
                })?
                .into_array(capture_rows.len())?
        };
        let nulls = NullBuffer::from(valid_rows);
        match args.return_type() {
            DataType::List(field) => {
                let total = lengths.iter().try_fold(0_usize, |total, length| {
                    total
                        .checked_add(*length)
                        .filter(|value| *value <= i32::MAX as usize)
                });
                if total.is_none() {
                    return Err(DataFusionError::Execution(
                        "zip_with result exceeds LIST offset capacity".into(),
                    ));
                }
                Ok(ColumnarValue::Array(Arc::new(ListArray::new(
                    Arc::clone(field),
                    OffsetBuffer::from_lengths(lengths),
                    transformed,
                    Some(nulls),
                ))))
            }
            DataType::LargeList(field) => Ok(ColumnarValue::Array(Arc::new(LargeListArray::new(
                Arc::clone(field),
                OffsetBuffer::from_lengths(lengths),
                transformed,
                Some(nulls),
            )))),
            other => Err(DataFusionError::Execution(format!(
                "zip_with expected list output, received {other}"
            ))),
        }
    }
}

impl SparkTransformKeysFunction {
    fn new() -> Self {
        Self {
            signature: HigherOrderSignature::exact(
                vec![ValueOrLambda::Value(()), ValueOrLambda::Lambda(())],
                Volatility::Immutable,
            ),
        }
    }
}

impl HigherOrderUDFImpl for SparkMapZipWithFunction {
    fn name(&self) -> &str {
        "map_zip_with"
    }

    fn aliases(&self) -> &[String] {
        &[]
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<Vec<datafusion::arrow::datatypes::DataType>> {
        use datafusion::arrow::datatypes::{DataType, Field, Fields};
        if arg_types.len() != 2 {
            return Err(DataFusionError::Plan(
                "map_zip_with expects two maps".into(),
            ));
        }
        let mut keys = Vec::with_capacity(2);
        let mut entry_fields = Vec::with_capacity(2);
        for data_type in arg_types {
            let DataType::Map(entries, _) = data_type else {
                return Err(DataFusionError::Plan(format!(
                    "map_zip_with expects MAP arguments, received {data_type}"
                )));
            };
            let DataType::Struct(fields) = entries.data_type() else {
                return Err(DataFusionError::Plan(
                    "map_zip_with entries must be a struct".into(),
                ));
            };
            if fields.len() != 2 {
                return Err(DataFusionError::Plan(
                    "map_zip_with entries must contain key and value".into(),
                ));
            }
            keys.push(fields[0].data_type().clone());
            entry_fields.push((entries, fields));
        }
        let key_type =
            datafusion::logical_expr::type_coercion::binary::type_union_resolution(&keys)
                .ok_or_else(|| {
                    DataFusionError::Plan("map_zip_with keys have no common type".into())
                })?;
        entry_fields
            .into_iter()
            .map(|(entries, fields)| {
                let key_field = Arc::new(
                    fields[0]
                        .as_ref()
                        .clone()
                        .with_data_type(key_type.clone())
                        .with_nullable(false),
                );
                Ok(DataType::Map(
                    Arc::new(Field::new(
                        entries.name(),
                        DataType::Struct(Fields::from(vec![key_field, Arc::clone(&fields[1])])),
                        false,
                    )),
                    false,
                ))
            })
            .collect()
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<
            datafusion::arrow::datatypes::FieldRef,
            Option<datafusion::arrow::datatypes::FieldRef>,
        >],
    ) -> datafusion::common::Result<LambdaParametersProgress> {
        use datafusion::arrow::datatypes::DataType;
        let [
            ValueOrLambda::Value(left),
            ValueOrLambda::Value(right),
            ValueOrLambda::Lambda(_),
        ] = fields
        else {
            return Err(DataFusionError::Plan(
                "map_zip_with expects two maps followed by a lambda".into(),
            ));
        };
        let fields_for = |map: &datafusion::arrow::datatypes::FieldRef| {
            let DataType::Map(entries, _) = map.data_type() else {
                return Err(DataFusionError::Plan("map_zip_with expects maps".into()));
            };
            let DataType::Struct(fields) = entries.data_type() else {
                return Err(DataFusionError::Plan(
                    "map_zip_with entries must be a struct".into(),
                ));
            };
            Ok(fields.clone())
        };
        let left_fields = fields_for(left)?;
        let right_fields = fields_for(right)?;
        Ok(LambdaParametersProgress::Complete(vec![vec![
            Arc::clone(&left_fields[0]),
            // A key missing from one map gives NULL for its value.
            Arc::new(left_fields[1].as_ref().clone().with_nullable(true)),
            Arc::new(right_fields[1].as_ref().clone().with_nullable(true)),
        ]]))
    }

    fn return_field_from_args(
        &self,
        args: HigherOrderReturnFieldArgs,
    ) -> datafusion::common::Result<Arc<datafusion::arrow::datatypes::Field>> {
        use datafusion::arrow::datatypes::{DataType, Field, Fields};
        let [
            ValueOrLambda::Value(left),
            ValueOrLambda::Value(right),
            ValueOrLambda::Lambda(value),
        ] = args.arg_fields
        else {
            return Err(DataFusionError::Plan(
                "map_zip_with expects two maps followed by a lambda".into(),
            ));
        };
        let DataType::Map(entries, _) = left.data_type() else {
            return Err(DataFusionError::Plan("map_zip_with expects a map".into()));
        };
        let DataType::Struct(fields) = entries.data_type() else {
            return Err(DataFusionError::Plan(
                "map_zip_with entries must be a struct".into(),
            ));
        };
        let output_entries = Arc::new(Field::new(
            entries.name(),
            DataType::Struct(Fields::from(vec![
                Arc::clone(&fields[0]),
                // The lambda's display name differs between logical and
                // physical plans; Spark names map values `value`.
                Arc::new(value.as_ref().clone().with_name("value")),
            ])),
            false,
        ));
        Ok(Arc::new(Field::new(
            "",
            DataType::Map(output_entries, false),
            left.is_nullable() || right.is_nullable(),
        )))
    }

    fn invoke_with_args(
        &self,
        args: HigherOrderFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, AsArray, Int32Array, MapArray, StructArray};
        use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
        use datafusion::arrow::compute::take_arrays;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ValueOrLambda;

        let [
            ValueOrLambda::Value(left_input),
            ValueOrLambda::Value(right_input),
            ValueOrLambda::Lambda(lambda),
        ] = &args.args[..]
        else {
            return Err(DataFusionError::Execution(
                "map_zip_with expects two maps followed by a lambda".into(),
            ));
        };
        let left_array = left_input.to_array(args.number_rows)?;
        let right_array = right_input.to_array(args.number_rows)?;
        if left_array.null_count() == args.number_rows
            || right_array.null_count() == args.number_rows
        {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(args.return_type(), args.number_rows),
            ));
        }
        let left = left_array.as_map();
        let right = right_array.as_map();
        let value_type = |map: &MapArray| match map.data_type() {
            DataType::Map(entries, _) => match entries.data_type() {
                DataType::Struct(fields) => fields[1].data_type().clone(),
                _ => unreachable!(),
            },
            _ => unreachable!(),
        };
        let left_missing = ScalarValue::try_new_null(&value_type(left))?;
        let right_missing = ScalarValue::try_new_null(&value_type(right))?;
        let mut keys = Vec::new();
        let mut left_values = Vec::new();
        let mut right_values = Vec::new();
        let mut row_numbers = Vec::new();
        let mut lengths = Vec::with_capacity(args.number_rows);
        let mut validity = Vec::with_capacity(args.number_rows);

        for row in 0..args.number_rows {
            if left.is_null(row) || right.is_null(row) {
                validity.push(false);
                lengths.push(0usize);
                continue;
            }
            validity.push(true);
            let left_start = left.value_offsets()[row] as usize;
            let left_end = left.value_offsets()[row + 1] as usize;
            let right_start = right.value_offsets()[row] as usize;
            let right_end = right.value_offsets()[row + 1] as usize;
            let row_start = keys.len();
            for left_index in left_start..left_end {
                let key = ScalarValue::try_from_array(left.keys(), left_index)?;
                let match_right = (right_start..right_end).find(|right_index| {
                    ScalarValue::try_from_array(right.keys(), *right_index)
                        .is_ok_and(|candidate| map_key_values_equal(&candidate, &key))
                });
                keys.push(key);
                left_values.push(ScalarValue::try_from_array(left.values(), left_index)?);
                right_values.push(match_right.map_or_else(
                    || Ok(right_missing.clone()),
                    |index| ScalarValue::try_from_array(right.values(), index),
                )?);
                row_numbers.push(i32::try_from(row).map_err(|_| {
                    DataFusionError::Execution(
                        "map_zip_with outer row index exceeds INT range".into(),
                    )
                })?);
            }
            for right_index in right_start..right_end {
                let key = ScalarValue::try_from_array(right.keys(), right_index)?;
                let exists_left = (left_start..left_end).any(|left_index| {
                    ScalarValue::try_from_array(left.keys(), left_index)
                        .is_ok_and(|candidate| map_key_values_equal(&candidate, &key))
                });
                if exists_left {
                    continue;
                }
                keys.push(key);
                left_values.push(left_missing.clone());
                right_values.push(ScalarValue::try_from_array(right.values(), right_index)?);
                row_numbers.push(i32::try_from(row).map_err(|_| {
                    DataFusionError::Execution(
                        "map_zip_with outer row index exceeds INT range".into(),
                    )
                })?);
            }
            lengths.push(keys.len() - row_start);
        }

        let DataType::Map(entries_field, _) = args.return_type() else {
            return Err(DataFusionError::Execution(
                "map_zip_with expected a map output".into(),
            ));
        };
        let DataType::Struct(entry_fields) = entries_field.data_type() else {
            return Err(DataFusionError::Execution(
                "map_zip_with output entries must be a struct".into(),
            ));
        };
        let keys = scalar_values_to_array(keys, entry_fields[0].data_type())?;
        let left_values = scalar_values_to_array(left_values, &value_type(left))?;
        let right_values = scalar_values_to_array(right_values, &value_type(right))?;
        let row_numbers = Int32Array::from(row_numbers);
        let key_argument = || Ok(Arc::clone(&keys));
        let left_argument = || Ok(Arc::clone(&left_values));
        let right_argument = || Ok(Arc::clone(&right_values));
        let result = lambda.evaluate(
            &[&key_argument, &left_argument, &right_argument],
            |captures| Ok(take_arrays(captures, &row_numbers, None)?),
        )?;
        let result = result.into_array(keys.len())?;
        let entries = StructArray::try_new(entry_fields.clone(), vec![keys, result], None)?;
        let mut offsets = Vec::with_capacity(lengths.len() + 1);
        offsets.push(0_i32);
        for length in lengths {
            let next = usize::try_from(*offsets.last().unwrap()).unwrap() + length;
            offsets.push(i32::try_from(next).map_err(|_| {
                DataFusionError::Execution("map_zip_with output offset overflow".into())
            })?);
        }
        let output = MapArray::try_new(
            Arc::clone(entries_field),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            entries,
            Some(NullBuffer::from(validity)),
            false,
        )?;
        Ok(ColumnarValue::Array(Arc::new(output)))
    }
}

impl HigherOrderUDFImpl for SparkTransformKeysFunction {
    fn name(&self) -> &str {
        "transform_keys"
    }

    fn aliases(&self) -> &[String] {
        &[]
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<Vec<datafusion::arrow::datatypes::DataType>> {
        if arg_types.len() != 1
            || !matches!(
                arg_types.first(),
                Some(datafusion::arrow::datatypes::DataType::Map(_, _))
            )
        {
            return Err(DataFusionError::Plan(format!(
                "transform_keys expects one map argument, received {}",
                arg_types.first().map_or_else(String::new, ToString::to_string)
            )));
        }
        Ok(vec![arg_types[0].clone()])
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<
            datafusion::arrow::datatypes::FieldRef,
            Option<datafusion::arrow::datatypes::FieldRef>,
        >],
    ) -> datafusion::common::Result<LambdaParametersProgress> {
        use datafusion::arrow::datatypes::DataType;
        let [ValueOrLambda::Value(map), ValueOrLambda::Lambda(_)] = fields else {
            return Err(DataFusionError::Plan(
                "transform_keys expects a map followed by a lambda".into(),
            ));
        };
        let DataType::Map(entries, _) = map.data_type() else {
            return Err(DataFusionError::Plan(format!(
                "transform_keys expects a map, received {}",
                map.data_type()
            )));
        };
        let DataType::Struct(entry_fields) = entries.data_type() else {
            return Err(DataFusionError::Plan(
                "transform_keys map entries must be a struct".into(),
            ));
        };
        Ok(LambdaParametersProgress::Complete(vec![vec![
            Arc::clone(&entry_fields[0]),
            Arc::clone(&entry_fields[1]),
        ]]))
    }

    fn return_field_from_args(
        &self,
        args: HigherOrderReturnFieldArgs,
    ) -> datafusion::common::Result<Arc<datafusion::arrow::datatypes::Field>> {
        use datafusion::arrow::datatypes::{DataType, Field, Fields};
        let [ValueOrLambda::Value(map), ValueOrLambda::Lambda(key)] = args.arg_fields else {
            return Err(DataFusionError::Plan(
                "transform_keys expects a map followed by a lambda".into(),
            ));
        };
        let DataType::Map(entries, _) = map.data_type() else {
            return Err(DataFusionError::Plan("transform_keys expects a map".into()));
        };
        let DataType::Struct(entry_fields) = entries.data_type() else {
            return Err(DataFusionError::Plan(
                "transform_keys map entries must be a struct".into(),
            ));
        };
        let transformed_entries = Arc::new(Field::new(
            entries.name(),
            DataType::Struct(Fields::from(vec![
                Arc::new(Field::new(
                    entry_fields[0].name(),
                    key.data_type().clone(),
                    false,
                )),
                Arc::clone(&entry_fields[1]),
            ])),
            false,
        ));
        Ok(Arc::new(Field::new(
            "",
            DataType::Map(transformed_entries, false),
            map.is_nullable(),
        )))
    }

    fn invoke_with_args(
        &self,
        args: HigherOrderFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, AsArray, MapArray, StructArray};
        use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
        use datafusion::arrow::compute::{filter, take_arrays};
        use datafusion::arrow::datatypes::{ArrowNativeType, DataType};
        use datafusion::common::ScalarValue;
        use datafusion::common::config::MapKeyDedupPolicy;
        use datafusion::common::utils::list_values_row_number;
        use datafusion::logical_expr::ValueOrLambda;

        let [ValueOrLambda::Value(input), ValueOrLambda::Lambda(lambda)] = &args.args[..] else {
            return Err(DataFusionError::Execution(
                "transform_keys expects a map followed by a lambda".into(),
            ));
        };
        let original = input.to_array(args.number_rows)?;
        if original.null_count() == original.len() {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(args.return_type(), original.len()),
            ));
        }
        let DataType::Map(input_entries, _) = original.data_type() else {
            return Err(DataFusionError::Execution(
                "transform_keys expected a map".into(),
            ));
        };
        let DataType::Struct(input_fields) = input_entries.data_type() else {
            return Err(DataFusionError::Execution(
                "transform_keys map entries must be a struct".into(),
            ));
        };
        let original_map = original.as_map();
        let offsets = original_map.offsets();
        let first_offset = offsets[0].as_usize();
        let entries_len = offsets[offsets.len() - 1].as_usize() - first_offset;
        let keys = original_map.keys().slice(first_offset, entries_len);
        let values = original_map.values().slice(first_offset, entries_len);
        let mut active_lengths = Vec::with_capacity(original_map.len());
        let mut active_entries =
            datafusion::arrow::array::BooleanBuilder::with_capacity(entries_len);
        for row in 0..original_map.len() {
            let start = offsets[row].as_usize() - first_offset;
            let end = offsets[row + 1].as_usize() - first_offset;
            let is_valid = original_map.is_valid(row);
            for _ in start..end {
                active_entries.append_value(is_valid);
            }
            active_lengths.push(if is_valid { end - start } else { 0 });
        }
        let active_mask = active_entries.finish();
        let active_keys = filter(&keys, &active_mask)?;
        let active_values = filter(&values, &active_mask)?;
        let active_struct =
            StructArray::try_new(input_fields.clone(), vec![active_keys, active_values], None)?;
        let active_map = MapArray::try_new(
            Arc::clone(input_entries),
            OffsetBuffer::from_lengths(active_lengths),
            active_struct,
            original_map.nulls().cloned(),
            original_map.ordered(),
        )?;
        let active_map = Arc::new(active_map);
        let map = active_map.as_ref();
        let keys = Arc::clone(map.keys());
        let values = Arc::clone(map.values());
        let key_argument = || Ok(Arc::clone(&keys));
        let value_argument = || Ok(Arc::clone(&values));
        let transformed = lambda.evaluate(&[&key_argument, &value_argument], |captures| {
            let row_numbers = list_values_row_number(map)?;
            Ok(take_arrays(captures, &row_numbers, None)?)
        })?;
        let transformed = transformed.into_array(keys.len())?;
        let DataType::Map(output_entries, _) = args.return_type() else {
            return Err(DataFusionError::Execution(format!(
                "transform_keys expected map output, got {}",
                args.return_type()
            )));
        };
        let DataType::Struct(output_fields) = output_entries.data_type() else {
            return Err(DataFusionError::Execution(
                "transform_keys output entries must be a struct".into(),
            ));
        };
        let last_value_wins =
            args.config_options.spark.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
        let mut output_keys = Vec::new();
        let mut output_values = Vec::new();
        let mut output_offsets = Vec::with_capacity(map.len() + 1);
        let mut validity = Vec::with_capacity(map.len());
        output_offsets.push(0_i32);
        for (row, window) in map.offsets().windows(2).enumerate() {
            if map.is_null(row) {
                validity.push(false);
                output_offsets.push(*output_offsets.last().unwrap());
                continue;
            }
            validity.push(true);
            let row_start = output_keys.len();
            for index in window[0].as_usize()..window[1].as_usize() {
                let key = ScalarValue::try_from_array(&transformed, index)?;
                if key.is_null() {
                    return Err(DataFusionError::Execution(
                        "[NULL_MAP_KEY] Cannot use null as map key. SQLSTATE: 2200E".into(),
                    ));
                }
                let value = ScalarValue::try_from_array(&values, index)?;
                if let Some(existing) = output_keys[row_start..]
                    .iter()
                    .position(|candidate| map_key_values_equal(candidate, &key))
                {
                    if !last_value_wins {
                        return Err(crate::map_from_arrays::duplicate_map_key(&key));
                    }
                    output_values[row_start + existing] = value;
                } else {
                    output_keys.push(key);
                    output_values.push(value);
                }
            }
            output_offsets.push(i32::try_from(output_keys.len()).map_err(|_| {
                DataFusionError::Execution(
                    "transform_keys result exceeds Arrow offset limit".into(),
                )
            })?);
        }
        let keys = scalar_values_to_array(output_keys, output_fields[0].data_type())?;
        let values = scalar_values_to_array(output_values, output_fields[1].data_type())?;
        let entries = StructArray::try_new(output_fields.clone(), vec![keys, values], None)?;
        let output = MapArray::try_new(
            Arc::clone(output_entries),
            OffsetBuffer::new(ScalarBuffer::from(output_offsets)),
            entries,
            Some(datafusion::arrow::buffer::NullBuffer::from(validity)),
            false,
        )?;
        Ok(ColumnarValue::Array(Arc::new(output)))
    }
}

impl SparkTransformValuesFunction {
    fn new() -> Self {
        Self {
            signature: HigherOrderSignature::exact(
                vec![ValueOrLambda::Value(()), ValueOrLambda::Lambda(())],
                Volatility::Immutable,
            ),
        }
    }
}

impl HigherOrderUDFImpl for SparkTransformValuesFunction {
    fn name(&self) -> &str {
        "transform_values"
    }

    fn aliases(&self) -> &[String] {
        &[]
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<Vec<datafusion::arrow::datatypes::DataType>> {
        if arg_types.len() != 1
            || !matches!(
                arg_types.first(),
                Some(datafusion::arrow::datatypes::DataType::Map(_, _))
            )
        {
            return Err(DataFusionError::Plan(format!(
                "transform_values expects one map argument, received {}",
                arg_types.first().map_or_else(String::new, ToString::to_string)
            )));
        }
        Ok(vec![arg_types[0].clone()])
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<
            datafusion::arrow::datatypes::FieldRef,
            Option<datafusion::arrow::datatypes::FieldRef>,
        >],
    ) -> datafusion::common::Result<LambdaParametersProgress> {
        use datafusion::arrow::datatypes::DataType;
        let [ValueOrLambda::Value(map), ValueOrLambda::Lambda(_)] = fields else {
            return Err(DataFusionError::Plan(
                "transform_values expects a map followed by a lambda".into(),
            ));
        };
        let DataType::Map(entries, _) = map.data_type() else {
            return Err(DataFusionError::Plan(format!(
                "transform_values expects a map, received {}",
                map.data_type()
            )));
        };
        let DataType::Struct(entry_fields) = entries.data_type() else {
            return Err(DataFusionError::Plan(
                "transform_values map entries must be a struct".into(),
            ));
        };
        Ok(LambdaParametersProgress::Complete(vec![vec![
            Arc::clone(&entry_fields[0]),
            Arc::clone(&entry_fields[1]),
        ]]))
    }

    fn return_field_from_args(
        &self,
        args: HigherOrderReturnFieldArgs,
    ) -> datafusion::common::Result<Arc<datafusion::arrow::datatypes::Field>> {
        use datafusion::arrow::datatypes::{DataType, Field, Fields};
        let [ValueOrLambda::Value(map), ValueOrLambda::Lambda(value)] = args.arg_fields else {
            return Err(DataFusionError::Plan(
                "transform_values expects a map followed by a lambda".into(),
            ));
        };
        let DataType::Map(entries, ordered) = map.data_type() else {
            return Err(DataFusionError::Plan(
                "transform_values expects a map".into(),
            ));
        };
        let DataType::Struct(entry_fields) = entries.data_type() else {
            return Err(DataFusionError::Plan(
                "transform_values map entries must be a struct".into(),
            ));
        };
        let transformed_entries = Arc::new(Field::new(
            entries.name(),
            // The lambda's field name differs between logical and physical
            // planning; keep the map's own value field name.
            DataType::Struct(Fields::from(vec![
                Arc::clone(&entry_fields[0]),
                Arc::new(value.as_ref().clone().with_name(entry_fields[1].name())),
            ])),
            false,
        ));
        Ok(Arc::new(Field::new(
            "",
            DataType::Map(transformed_entries, *ordered),
            map.is_nullable(),
        )))
    }

    fn invoke_with_args(
        &self,
        args: HigherOrderFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, AsArray, MapArray, StructArray};
        use datafusion::arrow::buffer::OffsetBuffer;
        use datafusion::arrow::compute::{filter, take_arrays};
        use datafusion::arrow::datatypes::{ArrowNativeType, DataType};
        use datafusion::common::utils::list_values_row_number;
        use datafusion::logical_expr::ValueOrLambda;

        let [ValueOrLambda::Value(input), ValueOrLambda::Lambda(lambda)] = &args.args[..] else {
            return Err(DataFusionError::Execution(
                "transform_values expects a map followed by a lambda".into(),
            ));
        };
        let original = input.to_array(args.number_rows)?;
        if original.null_count() == original.len() {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(args.return_type(), original.len()),
            ));
        }
        let DataType::Map(input_entries, ordered) = original.data_type() else {
            return Err(DataFusionError::Execution(
                "transform_values expected a map".into(),
            ));
        };
        let DataType::Struct(input_fields) = input_entries.data_type() else {
            return Err(DataFusionError::Execution(
                "transform_values map entries must be a struct".into(),
            ));
        };
        let original_map = original.as_map();
        let offsets = original_map.offsets();
        let first_offset = offsets[0].as_usize();
        let entries_len = offsets[offsets.len() - 1].as_usize() - first_offset;
        let keys = original_map.keys().slice(first_offset, entries_len);
        let values = original_map.values().slice(first_offset, entries_len);
        let mut active_lengths = Vec::with_capacity(original_map.len());
        let mut active_entries =
            datafusion::arrow::array::BooleanBuilder::with_capacity(entries_len);
        for row in 0..original_map.len() {
            let start = offsets[row].as_usize() - first_offset;
            let end = offsets[row + 1].as_usize() - first_offset;
            let is_valid = original_map.is_valid(row);
            for _ in start..end {
                active_entries.append_value(is_valid);
            }
            active_lengths.push(if is_valid { end - start } else { 0 });
        }
        let active_mask = active_entries.finish();
        let active_keys = filter(&keys, &active_mask)?;
        let active_values = filter(&values, &active_mask)?;
        let active_struct =
            StructArray::try_new(input_fields.clone(), vec![active_keys, active_values], None)?;
        let active_map = MapArray::try_new(
            Arc::clone(input_entries),
            OffsetBuffer::from_lengths(active_lengths),
            active_struct,
            original_map.nulls().cloned(),
            *ordered,
        )?;
        let active_map = Arc::new(active_map);
        let map = active_map.as_ref();
        let keys = Arc::clone(map.keys());
        let values = Arc::clone(map.values());
        let key_argument = || Ok(Arc::clone(&keys));
        let value_argument = || Ok(Arc::clone(&values));
        let transformed = lambda.evaluate(&[&key_argument, &value_argument], |captures| {
            let row_numbers = list_values_row_number(map)?;
            Ok(take_arrays(captures, &row_numbers, None)?)
        })?;
        let transformed = transformed.into_array(keys.len())?;
        let DataType::Map(output_entries, output_ordered) = args.return_type() else {
            return Err(DataFusionError::Execution(format!(
                "transform_values expected map output, got {}",
                args.return_type()
            )));
        };
        let DataType::Struct(output_fields) = output_entries.data_type() else {
            return Err(DataFusionError::Execution(
                "transform_values output entries must be a struct".into(),
            ));
        };
        let entries = StructArray::try_new(output_fields.clone(), vec![keys, transformed], None)?;
        let output = MapArray::try_new(
            Arc::clone(output_entries),
            map.offsets().clone(),
            entries,
            map.nulls().cloned(),
            *output_ordered,
        )?;
        Ok(ColumnarValue::Array(Arc::new(output)))
    }
}

impl SparkMapFilterFunction {
    fn new() -> Self {
        Self {
            signature: HigherOrderSignature::exact(
                vec![ValueOrLambda::Value(()), ValueOrLambda::Lambda(())],
                Volatility::Immutable,
            ),
        }
    }
}

impl HigherOrderUDFImpl for SparkMapFilterFunction {
    fn name(&self) -> &str {
        "map_filter"
    }

    fn aliases(&self) -> &[String] {
        &[]
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<Vec<datafusion::arrow::datatypes::DataType>> {
        if arg_types.len() != 1
            || !matches!(
                arg_types.first(),
                Some(datafusion::arrow::datatypes::DataType::Map(_, _))
            )
        {
            return Err(DataFusionError::Plan(format!(
                "map_filter expects one map argument, received {}",
                arg_types.first().map_or_else(String::new, ToString::to_string)
            )));
        }
        Ok(vec![arg_types[0].clone()])
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<
            datafusion::arrow::datatypes::FieldRef,
            Option<datafusion::arrow::datatypes::FieldRef>,
        >],
    ) -> datafusion::common::Result<LambdaParametersProgress> {
        use datafusion::arrow::datatypes::DataType;
        let [ValueOrLambda::Value(map), ValueOrLambda::Lambda(_)] = fields else {
            return Err(DataFusionError::Plan(
                "map_filter expects a map followed by a lambda".into(),
            ));
        };
        let DataType::Map(entries, _) = map.data_type() else {
            return Err(DataFusionError::Plan(format!(
                "map_filter expects a map, received {}",
                map.data_type()
            )));
        };
        let DataType::Struct(entry_fields) = entries.data_type() else {
            return Err(DataFusionError::Plan(
                "map_filter map entries must be a struct".into(),
            ));
        };
        if entry_fields.len() != 2 {
            return Err(DataFusionError::Plan(
                "map_filter map entries must contain key and value fields".into(),
            ));
        }
        Ok(LambdaParametersProgress::Complete(vec![vec![
            Arc::clone(&entry_fields[0]),
            Arc::clone(&entry_fields[1]),
        ]]))
    }

    fn return_field_from_args(
        &self,
        args: HigherOrderReturnFieldArgs,
    ) -> datafusion::common::Result<Arc<datafusion::arrow::datatypes::Field>> {
        let [ValueOrLambda::Value(map), ValueOrLambda::Lambda(_)] = args.arg_fields else {
            return Err(DataFusionError::Plan(
                "map_filter expects a map followed by a lambda".into(),
            ));
        };
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            "",
            map.data_type().clone(),
            map.is_nullable(),
        )))
    }

    fn invoke_with_args(
        &self,
        args: HigherOrderFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::array::{
            Array, AsArray, BooleanArray, BooleanBuilder, MapArray, StructArray,
        };
        use datafusion::arrow::buffer::OffsetBuffer;
        use datafusion::arrow::compute::{filter, take_arrays};
        use datafusion::arrow::datatypes::{ArrowNativeType, DataType};
        use datafusion::common::utils::list_values_row_number;
        use datafusion::logical_expr::ValueOrLambda;

        let [ValueOrLambda::Value(input), ValueOrLambda::Lambda(lambda)] = &args.args[..] else {
            return Err(DataFusionError::Execution(
                "map_filter expects a map followed by a lambda".into(),
            ));
        };
        let original = input.to_array(args.number_rows)?;
        if original.null_count() == original.len() {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(args.return_type(), original.len()),
            ));
        }
        let DataType::Map(entries_field, ordered) = original.data_type() else {
            return Err(DataFusionError::Execution(format!(
                "map_filter expected a map, received {}",
                original.data_type()
            )));
        };
        let DataType::Struct(entry_fields) = entries_field.data_type() else {
            return Err(DataFusionError::Execution(
                "map_filter map entries must be a struct".into(),
            ));
        };
        let original_map = original.as_map();
        let offsets = original_map.offsets();
        let first_offset = offsets[0].as_usize();
        let entries_len = offsets[offsets.len() - 1].as_usize() - first_offset;
        let keys = original_map.keys().slice(first_offset, entries_len);
        let values = original_map.values().slice(first_offset, entries_len);
        let mut active_lengths = Vec::with_capacity(original_map.len());
        let mut active_entries = BooleanBuilder::with_capacity(entries_len);
        for row in 0..original_map.len() {
            let start = offsets[row].as_usize() - first_offset;
            let end = offsets[row + 1].as_usize() - first_offset;
            let is_valid = original_map.is_valid(row);
            for _ in start..end {
                active_entries.append_value(is_valid);
            }
            active_lengths.push(if is_valid { end - start } else { 0 });
        }
        let active_mask = active_entries.finish();
        let active_keys = filter(&keys, &active_mask)?;
        let active_values = filter(&values, &active_mask)?;
        let active_struct =
            StructArray::try_new(entry_fields.clone(), vec![active_keys, active_values], None)?;
        let active_map = MapArray::try_new(
            Arc::clone(entries_field),
            OffsetBuffer::from_lengths(active_lengths),
            active_struct,
            original_map.nulls().cloned(),
            *ordered,
        )?;
        let active_map = Arc::new(active_map);
        let map = active_map.as_ref();
        let keys = Arc::clone(map.keys());
        let values = Arc::clone(map.values());
        let key_argument = || Ok(Arc::clone(&keys));
        let value_argument = || Ok(Arc::clone(&values));
        let evaluated = lambda.evaluate(&[&key_argument, &value_argument], |captures| {
            let row_numbers = list_values_row_number(map)?;
            Ok(take_arrays(captures, &row_numbers, None)?)
        })?;
        let evaluated = evaluated.into_array(keys.len())?;
        let predicate = evaluated
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "map_filter predicate must return BOOLEAN, got {}",
                    evaluated.data_type()
                ))
            })?;
        let mut lengths = Vec::with_capacity(map.len());
        let mut keep = BooleanBuilder::with_capacity(keys.len());
        for window in map.offsets().windows(2) {
            let start = window[0].as_usize();
            let end = window[1].as_usize();
            let mut kept_in_row = 0usize;
            for index in start..end {
                let selected = predicate.is_valid(index) && predicate.value(index);
                keep.append_value(selected);
                kept_in_row += usize::from(selected);
            }
            lengths.push(kept_in_row);
        }
        let keep = keep.finish();
        let filtered_keys = filter(&keys, &keep)?;
        let filtered_values = filter(&values, &keep)?;
        let entries = StructArray::try_new(
            entry_fields.clone(),
            vec![filtered_keys, filtered_values],
            None,
        )?;
        let filtered = MapArray::try_new(
            Arc::clone(entries_field),
            OffsetBuffer::from_lengths(lengths),
            entries,
            map.nulls().cloned(),
            *ordered,
        )?;
        Ok(ColumnarValue::Array(Arc::new(filtered)))
    }
}

impl SparkForAllFunction {
    fn new() -> Self {
        Self {
            signature: HigherOrderSignature::exact(
                vec![ValueOrLambda::Value(()), ValueOrLambda::Lambda(())],
                Volatility::Immutable,
            ),
        }
    }
}

impl HigherOrderUDFImpl for SparkForAllFunction {
    fn name(&self) -> &str {
        "forall"
    }

    fn aliases(&self) -> &[String] {
        &[]
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<Vec<datafusion::arrow::datatypes::DataType>> {
        use datafusion::arrow::datatypes::DataType;
        if arg_types.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "forall expects one array argument, received {}",
                arg_types.len()
            )));
        }
        let coerced = match &arg_types[0] {
            DataType::List(_) | DataType::LargeList(_) => arg_types[0].clone(),
            DataType::ListView(field) | DataType::FixedSizeList(field, _) => {
                DataType::List(Arc::clone(field))
            }
            DataType::LargeListView(field) => DataType::LargeList(Arc::clone(field)),
            DataType::Null => DataType::new_list(DataType::Null, true),
            other => {
                return Err(DataFusionError::Plan(format!(
                    "forall expects an array, received {other}"
                )));
            }
        };
        Ok(vec![coerced])
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<
            datafusion::arrow::datatypes::FieldRef,
            Option<datafusion::arrow::datatypes::FieldRef>,
        >],
    ) -> datafusion::common::Result<LambdaParametersProgress> {
        use datafusion::arrow::datatypes::{DataType, Field};
        let [ValueOrLambda::Value(array), ValueOrLambda::Lambda(_)] = fields else {
            return Err(DataFusionError::Plan(
                "forall expects an array followed by a lambda".into(),
            ));
        };
        let element = match array.data_type() {
            DataType::List(field) | DataType::LargeList(field) => Arc::clone(field),
            other => {
                return Err(DataFusionError::Plan(format!(
                    "forall expects an array, received {other}"
                )));
            }
        };
        Ok(LambdaParametersProgress::Complete(vec![vec![
            element,
            Arc::new(Field::new("index", DataType::Int32, false)),
        ]]))
    }

    fn return_field_from_args(
        &self,
        args: HigherOrderReturnFieldArgs,
    ) -> datafusion::common::Result<Arc<datafusion::arrow::datatypes::Field>> {
        let [ValueOrLambda::Value(array), ValueOrLambda::Lambda(lambda)] = args.arg_fields else {
            return Err(DataFusionError::Plan(
                "forall expects an array followed by a lambda".into(),
            ));
        };
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            "",
            datafusion::arrow::datatypes::DataType::Boolean,
            array.is_nullable() || lambda.is_nullable(),
        )))
    }

    fn invoke_with_args(
        &self,
        args: HigherOrderFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, BooleanArray};
        use datafusion::arrow::buffer::NullBuffer;
        use datafusion::logical_expr::ValueOrLambda;

        let [ValueOrLambda::Value(array), ValueOrLambda::Lambda(lambda)] = &args.args[..] else {
            return Err(DataFusionError::Execution(
                "forall expects an array followed by a lambda".into(),
            ));
        };
        let original = array.to_array(args.number_rows)?;
        if original.null_count() == original.len() {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(args.return_type(), original.len()),
            ));
        }
        let (_executable, _values, _indexes, evaluated, boundaries) =
            evaluate_indexed_array_lambda(Arc::clone(&original), lambda)?;
        let predicate = evaluated
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "forall predicate must return BOOLEAN, got {}",
                    evaluated.data_type()
                ))
            })?;
        let mut result = Vec::with_capacity(original.len());
        for range in boundaries.windows(2) {
            let (start, end) = (range[0], range[1]);
            let any_false =
                (start..end).any(|index| predicate.is_valid(index) && !predicate.value(index));
            let any_null = (start..end).any(|index| predicate.is_null(index));
            result.push(if any_false {
                Some(false)
            } else if any_null {
                None
            } else {
                Some(true)
            });
        }
        let (values, predicate_nulls) = BooleanArray::from(result).into_parts();
        let nulls = NullBuffer::union(original.nulls(), predicate_nulls.as_ref());
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(
            values, nulls,
        ))))
    }
}

#[derive(Debug)]
struct TryToTimestampFunction {
    signature: Signature,
    inner: datafusion::functions::datetime::to_timestamp::ToTimestampFunc,
    inner_ntz: datafusion::functions::datetime::to_timestamp::ToTimestampFunc,
    timestamp_type_ntz: Arc<AtomicBool>,
}

impl PartialEq for TryToTimestampFunction {
    fn eq(&self, other: &Self) -> bool {
        self.signature == other.signature
            && self.inner == other.inner
            && self.inner_ntz == other.inner_ntz
            && Arc::ptr_eq(&self.timestamp_type_ntz, &other.timestamp_type_ntz)
    }
}

impl Eq for TryToTimestampFunction {}

impl Hash for TryToTimestampFunction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.signature.hash(state);
        self.inner.hash(state);
        self.inner_ntz.hash(state);
        (Arc::as_ptr(&self.timestamp_type_ntz) as usize).hash(state);
    }
}

impl TryToTimestampFunction {
    fn new() -> Self {
        Self::new_with_config(&datafusion::config::ConfigOptions::default())
    }

    fn new_with_config(config: &datafusion::config::ConfigOptions) -> Self {
        Self::new_with_config_and_timestamp_type(config, Arc::new(AtomicBool::new(false)))
    }

    fn new_with_config_and_timestamp_type(
        config: &datafusion::config::ConfigOptions,
        timestamp_type_ntz: Arc<AtomicBool>,
    ) -> Self {
        let mut ntz_config = config.clone();
        ntz_config.execution.time_zone = None;
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(1),
                    datafusion::logical_expr::TypeSignature::Any(2),
                ],
                Volatility::Immutable,
            ),
            inner: datafusion::functions::datetime::to_timestamp::ToTimestampFunc::new_with_config(
                config,
            ),
            inner_ntz:
                datafusion::functions::datetime::to_timestamp::ToTimestampFunc::new_with_config(
                    &ntz_config,
                ),
            timestamp_type_ntz,
        }
    }

    fn current_inner(&self) -> &datafusion::functions::datetime::to_timestamp::ToTimestampFunc {
        if self.timestamp_type_ntz.load(Ordering::Relaxed) {
            &self.inner_ntz
        } else {
            &self.inner
        }
    }
}

fn spark_timestamp_precision_type(
    data_type: datafusion::arrow::datatypes::DataType,
) -> datafusion::arrow::datatypes::DataType {
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    match data_type {
        DataType::Timestamp(_, timezone) => DataType::Timestamp(TimeUnit::Microsecond, timezone),
        other => other,
    }
}

/// `to_timestamp(number)`: seconds since the epoch, as CAST(x AS TIMESTAMP)
/// (no zone shift).
fn epoch_seconds_timestamp(args: &ScalarFunctionArgs) -> Option<datafusion::common::Result<ColumnarValue>> {
    use datafusion::arrow::array::{Float64Array, Int64Array};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::DataType;
    let input_type = args.args.first()?.data_type();
    if args.args.len() != 1 || !input_type.is_numeric() {
        return None;
    }
    Some((|| {
        let array = args.args[0].to_array(args.number_rows)?;
        let micros: Int64Array = if input_type.is_integer() {
            let seconds = cast(&array, &DataType::Int64)?;
            let seconds = seconds.as_any().downcast_ref::<Int64Array>().expect("Int64");
            seconds.unary(|s| s.saturating_mul(1_000_000))
        } else {
            let seconds = cast(&array, &DataType::Float64)?;
            let seconds = seconds.as_any().downcast_ref::<Float64Array>().expect("Float64");
            seconds.unary(|s| (s * 1_000_000.0) as i64)
        };
        let result = cast(&micros, args.return_type())?;
        Ok(match &args.args[0] {
            ColumnarValue::Scalar(_) => {
                ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&result, 0)?)
            }
            ColumnarValue::Array(_) => ColumnarValue::Array(result),
        })
    })())
}

impl ScalarUDFImpl for TryToTimestampFunction {
    fn name(&self) -> &str {
        "try_to_timestamp"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        self.current_inner()
            .return_type(arg_types)
            .map(spark_timestamp_precision_type)
    }

    fn with_updated_config(&self, config: &datafusion::config::ConfigOptions) -> Option<ScalarUDF> {
        Some(ScalarUDF::new_from_impl(
            Self::new_with_config_and_timestamp_type(config, Arc::clone(&self.timestamp_type_ntz)),
        ))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if args.args.is_empty() || args.args.len() > 2 {
            return Err(DataFusionError::Execution(format!(
                "try_to_timestamp expects one or two arguments, got {}",
                args.args.len()
            )));
        }
        use datafusion::arrow::datatypes::DataType;
        let input_type = args.args[0].data_type();
        if !matches!(
            input_type,
            DataType::Null
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float16
                | DataType::Float32
                | DataType::Float64
                | DataType::Date32
                | DataType::Date64
                | DataType::Timestamp(_, _)
                | DataType::Decimal32(_, _)
                | DataType::Decimal64(_, _)
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
        ) {
            return Err(DataFusionError::Execution(format!(
                "Unsupported data type {input_type} for function try_to_timestamp"
            )));
        }
        if args.args.len() == 2 {
            let format_type = args.args[1].data_type();
            if !matches!(
                format_type,
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) {
                return Err(DataFusionError::Execution(format!(
                    "try_to_timestamp format must be a string, got {format_type}"
                )));
            }
        }
        if let Some(result) = epoch_seconds_timestamp(&args) {
            return result;
        }
        if let Some(result) = spark_datetime_parse::invoke(
            &args,
            spark_datetime_parse::Target::Timestamp,
            true,
            "try_to_timestamp",
        ) {
            return result;
        }
        let inner = self.current_inner();
        let output_type = args.return_type().clone();
        invoke_rowwise(
            args,
            true,
            |scalar_args, outer| {
                if matches!(input_type, DataType::Date32 | DataType::Date64) {
                    scalar_args[0] = match ColumnarValue::Scalar(scalar_args[0].clone())
                        .cast_to(outer.return_type(), None)?
                    {
                        ColumnarValue::Scalar(value) => value,
                        ColumnarValue::Array(array) => {
                            datafusion::common::ScalarValue::try_from_array(&array, 0)?
                        }
                    };
                }
                translate_spark_datetime_format(scalar_args);
                Ok(())
            },
            |row_args| {
                inner
                    .invoke_with_args(row_args)?
                    .cast_to(&output_type, None)
            },
        )
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TryToDateFunction {
    signature: Signature,
    inner: datafusion::functions::datetime::to_date::ToDateFunc,
}

impl TryToDateFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(1),
                    datafusion::logical_expr::TypeSignature::Any(2),
                ],
                Volatility::Immutable,
            ),
            inner: datafusion::functions::datetime::to_date::ToDateFunc::new(),
        }
    }
}

impl ScalarUDFImpl for TryToDateFunction {
    fn name(&self) -> &str {
        "try_to_date"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        self.inner.return_type(arg_types)
    }

    fn with_updated_config(
        &self,
        _config: &datafusion::config::ConfigOptions,
    ) -> Option<ScalarUDF> {
        Some(ScalarUDF::new_from_impl(Self::new()))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if args.args.is_empty() || args.args.len() > 2 {
            return Err(DataFusionError::Execution(format!(
                "try_to_date expects one or two arguments, got {}",
                args.args.len()
            )));
        }
        use datafusion::arrow::datatypes::DataType;
        let input_type = args.args[0].data_type();
        if !matches!(
            input_type,
            DataType::Null
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float16
                | DataType::Float32
                | DataType::Float64
                | DataType::Date32
                | DataType::Date64
                | DataType::Timestamp(_, _)
                | DataType::Decimal32(_, _)
                | DataType::Decimal64(_, _)
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
        ) {
            return Err(DataFusionError::Execution(format!(
                "Unsupported data type {input_type} for function try_to_date"
            )));
        }
        if args.args.len() == 2 {
            let format_type = args.args[1].data_type();
            if !matches!(
                format_type,
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) {
                return Err(DataFusionError::Execution(format!(
                    "try_to_date format must be a string, got {format_type}"
                )));
            }
        }
        if let Some(result) = spark_datetime_parse::invoke(
            &args,
            spark_datetime_parse::Target::Date,
            true,
            "try_to_date",
        ) {
            return result;
        }
        let formats_for_year_fix = args.args.get(1).cloned();
        let result = invoke_rowwise(
            args,
            true,
            |scalar_args, _| {
                translate_spark_datetime_format(scalar_args);
                Ok(())
            },
            |row_args| self.inner.invoke_with_args(row_args),
        )?;

        // Chrono's `%y` uses a 1969–2068 pivot, while Spark datetime pattern
        // `yy` uses a fixed 2000 base (2000–2099). Correct only the portion
        // that Chrono places in the 1900s; the parsed fields are otherwise the
        // same. This adjustment is local to try_to_date and keeps its NULL-on-
        // invalid-input behavior.
        adjust_try_to_date_two_digit_years(result, formats_for_year_fix.as_ref())
    }
}

fn spark_pattern_has_two_digit_year(pattern: &str) -> bool {
    let chars: Vec<char> = pattern.chars().collect();
    let mut index = 0;
    let mut quoted = false;
    while index < chars.len() {
        let current = chars[index];
        if current == '\'' {
            if chars.get(index + 1) == Some(&'\'') {
                index += 2;
            } else {
                quoted = !quoted;
                index += 1;
            }
            continue;
        }
        if quoted || current != 'y' {
            index += 1;
            continue;
        }
        let start = index;
        while chars.get(index) == Some(&'y') {
            index += 1;
        }
        if index - start == 2 {
            return true;
        }
    }
    false
}

fn adjust_try_to_date_two_digit_years(
    value: ColumnarValue,
    formats: Option<&ColumnarValue>,
) -> datafusion::common::Result<ColumnarValue> {
    use datafusion::arrow::array::{Array, Date32Array};
    use datafusion::common::ScalarValue;

    let has_two_digit_year = |row: usize| -> datafusion::common::Result<bool> {
        let Some(format) = formats else {
            return Ok(false);
        };
        let format = match format {
            ColumnarValue::Scalar(value) => value.clone(),
            ColumnarValue::Array(array) => ScalarValue::try_from_array(array, row)?,
        };
        Ok(match format {
            ScalarValue::Utf8(Some(value))
            | ScalarValue::LargeUtf8(Some(value))
            | ScalarValue::Utf8View(Some(value)) => spark_pattern_has_two_digit_year(&value),
            _ => false,
        })
    };

    let shift_days = |days: i32| -> i32 {
        use chrono::Datelike;
        let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid epoch date");
        let Some(date) = epoch.checked_add_signed(chrono::Duration::days(i64::from(days))) else {
            return days;
        };
        if !(1969..=1999).contains(&date.year()) {
            return days;
        }
        let Some(shifted) = date.with_year(date.year() + 100) else {
            return days;
        };
        i32::try_from(shifted.signed_duration_since(epoch).num_days()).unwrap_or(days)
    };

    match value {
        ColumnarValue::Scalar(ScalarValue::Date32(Some(days))) if has_two_digit_year(0)? => Ok(
            ColumnarValue::Scalar(ScalarValue::Date32(Some(shift_days(days)))),
        ),
        ColumnarValue::Array(array) => {
            let dates = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| {
                    DataFusionError::Internal("try_to_date returned a non-DATE array".into())
                })?;
            let mut corrected = Vec::with_capacity(dates.len());
            for row in 0..dates.len() {
                let current = if dates.is_null(row) {
                    None
                } else {
                    let days = dates.value(row);
                    Some(if has_two_digit_year(row)? {
                        shift_days(days)
                    } else {
                        days
                    })
                };
                corrected.push(current);
            }
            Ok(ColumnarValue::Array(Arc::new(Date32Array::from(corrected))))
        }
        scalar => Ok(scalar),
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkNullIfFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkNanvlFunction {
    signature: Signature,
}

impl SparkNanvlFunction {
    fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }

    fn spark_result_type(arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        if arg_types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "nanvl requires exactly two arguments, got {}",
                arg_types.len()
            )));
        }
        use DataType::{Float16, Float32, Float64, Null};
        Ok(match (&arg_types[0], &arg_types[1]) {
            (Float32, _) | (Null, Float32) => Float32,
            (Float64, _) | (Null, Float64) => Float64,
            (Float16, _) | (_, Float16) => Float64,
            _ => Float64,
        })
    }
}

impl ScalarUDFImpl for SparkNanvlFunction {
    fn name(&self) -> &str {
        "nanvl"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        let result_type = Self::spark_result_type(arg_types)?;
        Ok(vec![result_type.clone(), result_type])
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        Self::spark_result_type(arg_types)
    }

    fn return_field_from_args(
        &self,
        args: ReturnFieldArgs,
    ) -> datafusion::common::Result<Arc<datafusion::arrow::datatypes::Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let data_type = Self::spark_result_type(&types)?;
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.name(),
            data_type,
            nullable,
        )))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        // Select between the already-coerced arguments here because the
        // DataFusion scalar fast path can return the second literal's type,
        // violating Spark's first-argument result type for mixed precisions.
        use datafusion::arrow::array::{Array, Float32Array, Float64Array};
        use datafusion::arrow::datatypes::DataType::{Float32, Float64};

        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let left = datafusion::arrow::compute::cast(&arrays[0], args.return_type())?;
        let right = datafusion::arrow::compute::cast(&arrays[1], args.return_type())?;
        let result = match args.return_type() {
            Float32 => {
                let left = left
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .ok_or_else(|| DataFusionError::Internal("nanvl expected FLOAT".into()))?;
                let right = right
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .ok_or_else(|| DataFusionError::Internal("nanvl expected FLOAT".into()))?;
                let values = left
                    .iter()
                    .zip(right.iter())
                    .map(|(left, right)| match left {
                        Some(value) if value.is_nan() => right,
                        _ => left,
                    });
                Arc::new(Float32Array::from_iter(values))
                    as datafusion::common::arrow::array::ArrayRef
            }
            Float64 => {
                let left = left
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| DataFusionError::Internal("nanvl expected DOUBLE".into()))?;
                let right = right
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| DataFusionError::Internal("nanvl expected DOUBLE".into()))?;
                let values = left
                    .iter()
                    .zip(right.iter())
                    .map(|(left, right)| match left {
                        Some(value) if value.is_nan() => right,
                        _ => left,
                    });
                Arc::new(Float64Array::from_iter(values))
                    as datafusion::common::arrow::array::ArrayRef
            }
            other => {
                return Err(DataFusionError::Internal(format!(
                    "nanvl expected FLOAT or DOUBLE, got {other:?}"
                )));
            }
        };
        Ok(ColumnarValue::Array(result))
    }
}

impl SparkNullIfFunction {
    fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkNullIfFunction {
    fn name(&self) -> &str {
        "nullif"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        if arg_types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "nullif requires exactly two arguments, got {}",
                arg_types.len()
            )));
        }
        // Spark's `=` of the two: DATE and an integer, or types without a
        // common one, fail analysis.
        let date_integer = |a: &DataType, b: &DataType| {
            matches!(a, DataType::Date32 | DataType::Date64) && b.is_integer()
        };
        let [left, right] = arg_types else { unreachable!() };
        if date_integer(left, right)
            || date_integer(right, left)
            || !left.is_null()
                && !right.is_null()
                && datafusion::logical_expr::type_coercion::binary::comparison_coercion(left, right)
                    .is_none()
        {
            return Err(DataFusionError::Plan(format!(
                "nullif arguments {left} and {right} are not comparable"
            )));
        }
        // Keep the original left type here. The equality expression created
        // during simplification performs Spark's normal comparison coercion.
        Ok(arg_types.to_vec())
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        if arg_types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "nullif requires exactly two arguments, got {}",
                arg_types.len()
            )));
        }
        Ok(arg_types[0].clone())
    }

    fn return_field_from_args(
        &self,
        args: ReturnFieldArgs,
    ) -> datafusion::common::Result<Arc<datafusion::arrow::datatypes::Field>> {
        if args.arg_fields.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "nullif requires exactly two arguments, got {}",
                args.arg_fields.len()
            )));
        }
        Ok(Arc::new(
            args.arg_fields[0].as_ref().clone().with_nullable(true),
        ))
    }

    fn simplify(
        &self,
        args: Vec<Expr>,
        _info: &datafusion::logical_expr::simplify::SimplifyContext,
    ) -> datafusion::common::Result<datafusion::logical_expr::simplify::ExprSimplifyResult> {
        use datafusion::logical_expr::simplify::ExprSimplifyResult;
        if args.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "nullif requires exactly two arguments, got {}",
                args.len()
            )));
        }
        // Keep the UDF intact so constant folding cannot narrow either the
        // first argument's type or its nullable metadata. The runtime path
        // below applies comparison coercion only to temporary operands.
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, BooleanArray};
        use datafusion::arrow::compute::kernels::nullif::nullif;
        use datafusion::common::utils::take_function_args;
        use datafusion::logical_expr::type_coercion::binary::comparison_coercion;

        let [left, right] = take_function_args(self.name(), &args.args)?;
        let left_type = left.data_type();
        let right_type = right.data_type();
        // Spark's ANSI `=` of an integer and a STRING compares as BIGINT; a
        // STRING that is no number fails.
        let text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
        let ansi_bigint = args.config_options.execution.enable_ansi_mode
            && (left_type.is_integer() && text(&right_type) || text(&left_type) && right_type.is_integer());
        let compare_type = if ansi_bigint {
            DataType::Int64
        } else {
            comparison_coercion(&left_type, &right_type).ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "nullif arguments {left_type} and {right_type} are not comparable"
                ))
            })?
        };
        let options = datafusion::arrow::compute::CastOptions {
            safe: !ansi_bigint,
            ..Default::default()
        };
        let cast = |array: &dyn Array, to: &DataType| {
            datafusion::arrow::compute::cast_with_options(array, to, &options)
        };
        let scalar =
            matches!(left, ColumnarValue::Scalar(_)) && matches!(right, ColumnarValue::Scalar(_));
        let rows = if scalar { 1 } else { args.number_rows };
        let left_original = left.clone().into_array(rows)?;
        let left_compare = cast(left_original.as_ref(), &compare_type)?;
        let right_original = right.clone().into_array(rows)?;
        let right_compare = cast(right_original.as_ref(), &compare_type)?;
        let equality = datafusion::physical_expr_common::datum::apply_cmp(
            Operator::Eq,
            &ColumnarValue::Array(left_compare),
            &ColumnarValue::Array(right_compare),
        )?;
        let ColumnarValue::Array(equality) = equality else {
            return Err(DataFusionError::Internal(
                "nullif comparison did not return an array".into(),
            ));
        };
        let equal = equality
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("nullif comparison did not return BOOLEAN".into())
            })?;
        let result = nullif(left_original.as_ref(), equal)?;
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }

    fn short_circuits(&self) -> bool {
        true
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TryToTimeFunction {
    signature: Signature,
    inner: datafusion::functions::datetime::to_time::ToTimeFunc,
}

impl TryToTimeFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(1),
                    datafusion::logical_expr::TypeSignature::Any(2),
                ],
                Volatility::Immutable,
            ),
            inner: datafusion::functions::datetime::to_time::ToTimeFunc::new(),
        }
    }
}

impl ScalarUDFImpl for TryToTimeFunction {
    fn name(&self) -> &str {
        "try_to_time"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        self.inner.return_type(arg_types)
    }

    fn with_updated_config(
        &self,
        _config: &datafusion::config::ConfigOptions,
    ) -> Option<ScalarUDF> {
        Some(ScalarUDF::new_from_impl(Self::new()))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if args.args.is_empty() || args.args.len() > 2 {
            return Err(DataFusionError::Execution(format!(
                "try_to_time expects one or two arguments, got {}",
                args.args.len()
            )));
        }
        use datafusion::arrow::datatypes::DataType;
        let input_type = args.args[0].data_type();
        if !matches!(
            input_type,
            DataType::Null
                | DataType::Timestamp(_, _)
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
        ) {
            return Err(DataFusionError::Execution(format!(
                "Unsupported data type {input_type} for function try_to_time"
            )));
        }
        if args.args.len() == 2 {
            let format_type = args.args[1].data_type();
            if !matches!(
                format_type,
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) {
                return Err(DataFusionError::Execution(format!(
                    "try_to_time format must be a string, got {format_type}"
                )));
            }
        }
        invoke_rowwise(
            args,
            true,
            |scalar_args, _| {
                translate_spark_datetime_format(scalar_args);
                Ok(())
            },
            |row_args| self.inner.invoke_with_args(row_args),
        )
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkToDateFunction {
    signature: Signature,
    inner: datafusion::functions::datetime::to_date::ToDateFunc,
}

impl SparkToDateFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(1),
                    datafusion::logical_expr::TypeSignature::Any(2),
                ],
                Volatility::Immutable,
            ),
            inner: datafusion::functions::datetime::to_date::ToDateFunc::new(),
        }
    }
}

impl ScalarUDFImpl for SparkToDateFunction {
    fn name(&self) -> &str {
        "to_date"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        self.inner.return_type(arg_types)
    }

    fn with_updated_config(
        &self,
        _config: &datafusion::config::ConfigOptions,
    ) -> Option<ScalarUDF> {
        Some(ScalarUDF::new_from_impl(Self::new()))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if args.args.is_empty() || args.args.len() > 2 {
            return Err(DataFusionError::Execution(format!(
                "to_date expects one or two arguments, got {}",
                args.args.len()
            )));
        }
        use datafusion::arrow::datatypes::DataType;
        let input_type = args.args[0].data_type();
        if !matches!(
            input_type,
            DataType::Null
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float16
                | DataType::Float32
                | DataType::Float64
                | DataType::Date32
                | DataType::Date64
                | DataType::Timestamp(_, _)
                | DataType::Decimal32(_, _)
                | DataType::Decimal64(_, _)
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
        ) {
            return Err(DataFusionError::Execution(format!(
                "Unsupported data type {input_type} for function to_date"
            )));
        }
        if args.args.len() == 2 {
            let format_type = args.args[1].data_type();
            if !matches!(
                format_type,
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) {
                return Err(DataFusionError::Execution(format!(
                    "to_date format must be a string, got {format_type}"
                )));
            }
        }
        let ansi_enabled = args.config_options.execution.enable_ansi_mode;
        if let Some(result) = spark_datetime_parse::invoke(
            &args,
            spark_datetime_parse::Target::Date,
            !ansi_enabled,
            "try_to_date",
        ) {
            return result;
        }
        invoke_rowwise(
            args,
            !ansi_enabled,
            |scalar_args, _| {
                let valid_pattern = translate_spark_datetime_format(scalar_args);
                if ansi_enabled && !valid_pattern {
                    return Err(DataFusionError::Execution(
                        "to_date received an invalid Spark datetime pattern".into(),
                    ));
                }
                Ok(())
            },
            |row_args| self.inner.invoke_with_args(row_args),
        )
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkToTimeFunction {
    signature: Signature,
    inner: datafusion::functions::datetime::to_time::ToTimeFunc,
}

impl SparkToTimeFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(1),
                    datafusion::logical_expr::TypeSignature::Any(2),
                ],
                Volatility::Immutable,
            ),
            inner: datafusion::functions::datetime::to_time::ToTimeFunc::new(),
        }
    }
}

impl ScalarUDFImpl for SparkToTimeFunction {
    fn name(&self) -> &str {
        "to_time"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        self.inner.return_type(arg_types)
    }

    fn with_updated_config(
        &self,
        _config: &datafusion::config::ConfigOptions,
    ) -> Option<ScalarUDF> {
        Some(ScalarUDF::new_from_impl(Self::new()))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if args.args.is_empty() || args.args.len() > 2 {
            return Err(DataFusionError::Execution(format!(
                "to_time expects one or two arguments, got {}",
                args.args.len()
            )));
        }
        use datafusion::arrow::datatypes::DataType;
        let input_type = args.args[0].data_type();
        if !matches!(
            input_type,
            DataType::Null
                | DataType::Timestamp(_, _)
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
        ) {
            return Err(DataFusionError::Execution(format!(
                "Unsupported data type {input_type} for function to_time"
            )));
        }
        if args.args.len() == 2 {
            let format_type = args.args[1].data_type();
            if !matches!(
                format_type,
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) {
                return Err(DataFusionError::Execution(format!(
                    "to_time format must be a string, got {format_type}"
                )));
            }
        }
        invoke_rowwise(
            args,
            false,
            |scalar_args, _| {
                if !translate_spark_datetime_format(scalar_args) {
                    return Err(DataFusionError::Execution(
                        "to_time received an invalid Spark datetime pattern".into(),
                    ));
                }
                Ok(())
            },
            |row_args| self.inner.invoke_with_args(row_args),
        )
    }
}

#[derive(Debug)]
struct SparkToTimestampFunction {
    signature: Signature,
    inner: datafusion::functions::datetime::to_timestamp::ToTimestampFunc,
    inner_ntz: datafusion::functions::datetime::to_timestamp::ToTimestampFunc,
    timestamp_type_ntz: Arc<AtomicBool>,
}

impl PartialEq for SparkToTimestampFunction {
    fn eq(&self, other: &Self) -> bool {
        self.signature == other.signature
            && self.inner == other.inner
            && self.inner_ntz == other.inner_ntz
            && Arc::ptr_eq(&self.timestamp_type_ntz, &other.timestamp_type_ntz)
    }
}

impl Eq for SparkToTimestampFunction {}

impl Hash for SparkToTimestampFunction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.signature.hash(state);
        self.inner.hash(state);
        self.inner_ntz.hash(state);
        (Arc::as_ptr(&self.timestamp_type_ntz) as usize).hash(state);
    }
}

impl SparkToTimestampFunction {
    fn new() -> Self {
        Self::new_with_config(&datafusion::config::ConfigOptions::default())
    }

    fn new_with_config(config: &datafusion::config::ConfigOptions) -> Self {
        Self::new_with_config_and_timestamp_type(config, Arc::new(AtomicBool::new(false)))
    }

    fn new_with_config_and_timestamp_type(
        config: &datafusion::config::ConfigOptions,
        timestamp_type_ntz: Arc<AtomicBool>,
    ) -> Self {
        let mut ntz_config = config.clone();
        ntz_config.execution.time_zone = None;
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(1),
                    datafusion::logical_expr::TypeSignature::Any(2),
                ],
                Volatility::Immutable,
            ),
            inner: datafusion::functions::datetime::to_timestamp::ToTimestampFunc::new_with_config(
                config,
            ),
            inner_ntz:
                datafusion::functions::datetime::to_timestamp::ToTimestampFunc::new_with_config(
                    &ntz_config,
                ),
            timestamp_type_ntz,
        }
    }

    fn current_inner(&self) -> &datafusion::functions::datetime::to_timestamp::ToTimestampFunc {
        if self.timestamp_type_ntz.load(Ordering::Relaxed) {
            &self.inner_ntz
        } else {
            &self.inner
        }
    }
}

impl ScalarUDFImpl for SparkToTimestampFunction {
    fn name(&self) -> &str {
        "to_timestamp"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        self.current_inner()
            .return_type(arg_types)
            .map(spark_timestamp_precision_type)
    }

    fn with_updated_config(&self, config: &datafusion::config::ConfigOptions) -> Option<ScalarUDF> {
        Some(ScalarUDF::new_from_impl(
            Self::new_with_config_and_timestamp_type(config, Arc::clone(&self.timestamp_type_ntz)),
        ))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if args.args.is_empty() || args.args.len() > 2 {
            return Err(DataFusionError::Execution(format!(
                "to_timestamp expects one or two arguments, got {}",
                args.args.len()
            )));
        }
        use datafusion::arrow::datatypes::DataType;
        let input_type = args.args[0].data_type();
        if !matches!(
            input_type,
            DataType::Null
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float16
                | DataType::Float32
                | DataType::Float64
                | DataType::Date32
                | DataType::Date64
                | DataType::Timestamp(_, _)
                | DataType::Decimal32(_, _)
                | DataType::Decimal64(_, _)
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
        ) {
            return Err(DataFusionError::Execution(format!(
                "Unsupported data type {input_type} for function to_timestamp"
            )));
        }
        if args.args.len() == 2 {
            let format_type = args.args[1].data_type();
            if !matches!(
                format_type,
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) {
                return Err(DataFusionError::Execution(format!(
                    "to_timestamp format must be a string, got {format_type}"
                )));
            }
        }
        if let Some(result) = epoch_seconds_timestamp(&args) {
            return result;
        }
        let ansi_enabled = args.config_options.execution.enable_ansi_mode;
        if let Some(result) = spark_datetime_parse::invoke(
            &args,
            spark_datetime_parse::Target::Timestamp,
            !ansi_enabled,
            "try_to_timestamp",
        ) {
            return result;
        }
        let inner = self.current_inner();
        let output_type = args.return_type().clone();
        invoke_rowwise(
            args,
            !ansi_enabled,
            |scalar_args, outer| {
                if matches!(input_type, DataType::Date32 | DataType::Date64) {
                    scalar_args[0] = match ColumnarValue::Scalar(scalar_args[0].clone())
                        .cast_to(outer.return_type(), None)?
                    {
                        ColumnarValue::Scalar(value) => value,
                        ColumnarValue::Array(array) => {
                            datafusion::common::ScalarValue::try_from_array(&array, 0)?
                        }
                    };
                }
                let valid_pattern = translate_spark_datetime_format(scalar_args);
                if ansi_enabled && !valid_pattern {
                    return Err(DataFusionError::Execution(
                        "to_timestamp received an invalid Spark datetime pattern".into(),
                    ));
                }
                Ok(())
            },
            |row_args| {
                inner
                    .invoke_with_args(row_args)?
                    .cast_to(&output_type, None)
            },
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum TimestampFlavor {
    Ltz,
    Ntz,
}

impl TimestampFlavor {
    fn name(self) -> &'static str {
        match self {
            Self::Ltz => "to_timestamp_ltz",
            Self::Ntz => "to_timestamp_ntz",
        }
    }

    fn is_ntz(self) -> bool {
        matches!(self, Self::Ntz)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TimestampVariantFunction {
    signature: Signature,
    flavor: TimestampFlavor,
    inner: datafusion::functions::datetime::to_timestamp::ToTimestampFunc,
}

impl TimestampVariantFunction {
    fn new(flavor: TimestampFlavor) -> Self {
        Self::new_with_config(flavor, &datafusion::config::ConfigOptions::default())
    }

    fn new_with_config(
        flavor: TimestampFlavor,
        config: &datafusion::config::ConfigOptions,
    ) -> Self {
        let mut parser_config = config.clone();
        if flavor.is_ntz() {
            // NTZ parses wall-clock fields without applying the session offset.
            parser_config.execution.time_zone = None;
        }
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(1),
                    datafusion::logical_expr::TypeSignature::Any(2),
                ],
                Volatility::Immutable,
            ),
            flavor,
            inner: datafusion::functions::datetime::to_timestamp::ToTimestampFunc::new_with_config(
                &parser_config,
            ),
        }
    }
}

impl ScalarUDFImpl for TimestampVariantFunction {
    fn name(&self) -> &str {
        self.flavor.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        let data_type = self.inner.return_type(arg_types)?;
        use datafusion::arrow::datatypes::{DataType, TimeUnit};
        Ok(match data_type {
            DataType::Timestamp(_, _) if self.flavor.is_ntz() => {
                DataType::Timestamp(TimeUnit::Microsecond, None)
            }
            DataType::Timestamp(_, timezone) => {
                DataType::Timestamp(TimeUnit::Microsecond, timezone)
            }
            other => other,
        })
    }

    fn with_updated_config(&self, config: &datafusion::config::ConfigOptions) -> Option<ScalarUDF> {
        Some(ScalarUDF::new_from_impl(Self::new_with_config(
            self.flavor,
            config,
        )))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if args.args.is_empty() || args.args.len() > 2 {
            return Err(DataFusionError::Execution(format!(
                "{} expects one or two arguments, got {}",
                self.flavor.name(),
                args.args.len()
            )));
        }
        use datafusion::arrow::datatypes::DataType;
        let input_type = args.args[0].data_type();
        if !matches!(
            input_type,
            DataType::Null
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float16
                | DataType::Float32
                | DataType::Float64
                | DataType::Date32
                | DataType::Date64
                | DataType::Timestamp(_, _)
                | DataType::Decimal32(_, _)
                | DataType::Decimal64(_, _)
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
        ) {
            return Err(DataFusionError::Execution(format!(
                "Unsupported data type {input_type} for function {}",
                self.flavor.name()
            )));
        }
        if args.args.len() == 2 {
            let format_type = args.args[1].data_type();
            if !matches!(
                format_type,
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) {
                return Err(DataFusionError::Execution(format!(
                    "{} format must be a string, got {format_type}",
                    self.flavor.name()
                )));
            }
        }
        // Like to_timestamp: invalid input fails under ANSI, NULL otherwise.
        let args_ansi = args.config_options.execution.enable_ansi_mode;
        // Spark parses an integral to_timestamp_ntz input as its text, which
        // is never a valid timestamp.
        if self.flavor.is_ntz() && input_type.is_integer() {
            if args_ansi {
                return Err(DataFusionError::Execution(
                    "[CAST_INVALID_INPUT] The value of the type \"STRING\" cannot be cast to \
                     \"TIMESTAMP_NTZ\" because it is malformed."
                        .into(),
                ));
            }
            return Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from(args.return_type())?,
            ));
        }
        if let Some(result) = spark_datetime_parse::invoke(
            &args,
            spark_datetime_parse::Target::Timestamp,
            !args_ansi,
            "try_to_timestamp",
        ) {
            return result;
        }
        let output_type = args.return_type().clone();
        invoke_rowwise(
            args,
            !args_ansi,
            |scalar_args, outer| {
                if matches!(input_type, DataType::Date32 | DataType::Date64) {
                    scalar_args[0] = match ColumnarValue::Scalar(scalar_args[0].clone())
                        .cast_to(outer.return_type(), None)?
                    {
                        ColumnarValue::Scalar(value) => value,
                        ColumnarValue::Array(array) => {
                            datafusion::common::ScalarValue::try_from_array(&array, 0)?
                        }
                    };
                }
                translate_spark_datetime_format(scalar_args);
                Ok(())
            },
            |row_args| {
                self.inner
                    .invoke_with_args(row_args)?
                    .cast_to(&output_type, None)
            },
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum SparkDateTimeConstructorKind {
    Date,
    Time,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkDateTimeConstructor {
    signature: Signature,
    kind: SparkDateTimeConstructorKind,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct DateFromUnixDateFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct MakeYearMonthIntervalFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TryMakeIntervalFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TimeBucketFunction {
    signature: Signature,
    timezone: Option<Arc<str>>,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct DayNameFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct MaskFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct PrefixSuffixFunction {
    signature: Signature,
    suffix: bool,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ContainsFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct InstrFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SearchPositionFunction {
    signature: Signature,
    function_name: &'static str,
}

impl SearchPositionFunction {
    fn new(function_name: &'static str) -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(2),
                    datafusion::logical_expr::TypeSignature::Any(3),
                ],
                Volatility::Immutable,
            ),
            function_name,
        }
    }
}

impl ScalarUDFImpl for SearchPositionFunction {
    fn name(&self) -> &str {
        self.function_name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        if !(2..=3).contains(&arg_types.len())
            || !matches!(
                arg_types[0],
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
            || !matches!(
                arg_types[1],
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
            || arg_types.get(2).is_some_and(|data_type| {
                !matches!(
                    data_type,
                    DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::Null
                )
            })
        {
            return Err(DataFusionError::Plan(format!(
                "{} expects two strings and an optional integer start",
                self.function_name
            )));
        }
        Ok(DataType::Int32)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        let arg_types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        self.return_type(&arg_types)?;
        invoke_rowwise(
            args,
            false,
            |values, _| {
                if values.len() == 2 {
                    values.push(ScalarValue::Int32(Some(1)));
                }
                Ok(())
            },
            |row_args| {
                let (ColumnarValue::Scalar(needle), ColumnarValue::Scalar(input)) =
                    (&row_args.args[0], &row_args.args[1])
                else {
                    unreachable!("invoke_rowwise converts values to scalars")
                };
                let ColumnarValue::Scalar(start_value) = &row_args.args[2] else {
                    unreachable!("invoke_rowwise converts values to scalars")
                };
                if start_value.is_null() {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Int32(Some(0))));
                }
                if needle.is_null() || input.is_null() {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Int32(None)));
                }
                let start = scalar_to_i64(start_value)?;
                let position = if start < 1 {
                    0
                } else {
                    spark_instr(
                        &scalar_to_string(input)?,
                        &scalar_to_string(needle)?,
                        start,
                        1,
                    )
                };
                Ok(ColumnarValue::Scalar(ScalarValue::Int32(Some(position))))
            },
        )
    }
}

impl InstrFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                (2..=4)
                    .map(datafusion::logical_expr::TypeSignature::Any)
                    .collect(),
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for InstrFunction {
    fn name(&self) -> &str {
        "instr"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        if !(2..=4).contains(&arg_types.len())
            || !matches!(
                arg_types[0],
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
            || !matches!(
                arg_types[1],
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
            || arg_types[2..].iter().any(|data_type| {
                !matches!(
                    data_type,
                    DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                )
            })
        {
            return Err(DataFusionError::Plan(
                "instr expects two strings and up to two integer arguments".into(),
            ));
        }
        Ok(DataType::Int32)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        let arg_types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        self.return_type(&arg_types)?;
        invoke_rowwise(
            args,
            false,
            |values, _| {
                for default in [1_i32, 1_i32].iter().skip(values.len() - 2) {
                    values.push(ScalarValue::Int32(Some(*default)));
                }
                Ok(())
            },
            |row_args| {
                let (ColumnarValue::Scalar(input), ColumnarValue::Scalar(needle)) =
                    (&row_args.args[0], &row_args.args[1])
                else {
                    unreachable!("invoke_rowwise converts values to scalars")
                };
                if input.is_null() || needle.is_null() {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Int32(None)));
                }
                if row_args.args[2..].iter().any(|argument| match argument {
                    ColumnarValue::Scalar(value) => value.is_null(),
                    _ => false,
                }) {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Int32(None)));
                }
                let (ColumnarValue::Scalar(start_value), ColumnarValue::Scalar(occurrence_value)) =
                    (&row_args.args[2], &row_args.args[3])
                else {
                    unreachable!("invoke_rowwise converts values to scalars")
                };
                let start = scalar_to_i64(start_value)?;
                let occurrence = scalar_to_i64(occurrence_value)?;
                if occurrence <= 0 {
                    return Err(DataFusionError::Execution(format!(
                        "instr occurrence must be a positive integer, got {occurrence}"
                    )));
                }
                let input = scalar_to_string(input)?;
                let needle = scalar_to_string(needle)?;
                let position = spark_instr(&input, &needle, start, occurrence);
                Ok(ColumnarValue::Scalar(ScalarValue::Int32(Some(position))))
            },
        )
    }
}

fn spark_instr(input: &str, needle: &str, start: i64, occurrence: i64) -> i32 {
    if start == 0 {
        return 0;
    }
    if needle.is_empty() {
        return 1;
    }
    let input_chars = input.chars().collect::<Vec<_>>();
    let needle_chars = needle.chars().collect::<Vec<_>>();
    if needle_chars.len() > input_chars.len() {
        return 0;
    }
    let max_candidate = input_chars.len() - needle_chars.len();
    if start > 0 {
        let first_candidate = usize::try_from(start - 1).unwrap_or(usize::MAX);
        if first_candidate > max_candidate {
            return 0;
        }
        let mut found = 0_i64;
        for index in first_candidate..=max_candidate {
            if input_chars[index..index + needle_chars.len()] == needle_chars {
                found += 1;
                if found == occurrence {
                    return i32::try_from(index + 1).unwrap_or(i32::MAX);
                }
            }
        }
    } else {
        let rightward = (input_chars.len() as i64).saturating_add(start);
        if rightward < 0 {
            return 0;
        }
        let last_candidate = usize::try_from(rightward)
            .unwrap_or(usize::MAX)
            .min(max_candidate);
        let mut found = 0_i64;
        for index in (0..=last_candidate).rev() {
            if input_chars[index..index + needle_chars.len()] == needle_chars {
                found += 1;
                if found == occurrence {
                    return i32::try_from(index + 1).unwrap_or(i32::MAX);
                }
            }
        }
    }
    0
}

impl ContainsFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for ContainsFunction {
    fn name(&self) -> &str {
        "contains"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        if arg_types.len() != 2
            || arg_types.iter().any(|data_type| {
                !matches!(
                    data_type,
                    DataType::Null
                        | DataType::Utf8
                        | DataType::LargeUtf8
                        | DataType::Utf8View
                        | DataType::Binary
                        | DataType::LargeBinary
                        | DataType::BinaryView
                        | DataType::FixedSizeBinary(_)
                )
            })
        {
            return Err(DataFusionError::Plan(
                "contains expects two string or binary arguments".into(),
            ));
        }
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        let arg_types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        self.return_type(&arg_types)?;
        invoke_rowwise(
            args,
            false,
            |_, _| Ok(()),
            |row_args| {
                let (ColumnarValue::Scalar(value), ColumnarValue::Scalar(needle)) =
                    (&row_args.args[0], &row_args.args[1])
                else {
                    unreachable!("invoke_rowwise converts values to scalars")
                };
                if value.is_null() || needle.is_null() {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(None)));
                }
                let value = scalar_to_bytes(value)?;
                let needle = scalar_to_bytes(needle)?;
                let contains = needle.is_empty()
                    || value
                        .windows(needle.len())
                        .any(|window| window == needle.as_slice());
                Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(contains))))
            },
        )
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SubstringIndexFunction {
    signature: Signature,
}

impl SubstringIndexFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for SubstringIndexFunction {
    fn name(&self) -> &str {
        "substring_index"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        if arg_types.len() != 3
            || !matches!(
                arg_types[0],
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
            || !matches!(
                arg_types[1],
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
            || !matches!(
                arg_types[2],
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            )
        {
            return Err(DataFusionError::Plan(
                "substring_index expects two strings and an integer count".into(),
            ));
        }
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        let arg_types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        self.return_type(&arg_types)?;
        invoke_rowwise(
            args,
            false,
            |_, _| Ok(()),
            |row_args| {
                let (
                    ColumnarValue::Scalar(input),
                    ColumnarValue::Scalar(delimiter),
                    ColumnarValue::Scalar(count),
                ) = (&row_args.args[0], &row_args.args[1], &row_args.args[2])
                else {
                    unreachable!("invoke_rowwise converts values to scalars")
                };
                if input.is_null() || delimiter.is_null() || count.is_null() {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)));
                }
                let input = scalar_to_string(input)?;
                let delimiter = scalar_to_string(delimiter)?;
                let count = match count {
                    ScalarValue::Int8(Some(value)) => i64::from(*value),
                    ScalarValue::Int16(Some(value)) => i64::from(*value),
                    ScalarValue::Int32(Some(value)) => i64::from(*value),
                    ScalarValue::Int64(Some(value)) => *value,
                    _ => {
                        return Err(DataFusionError::Execution(
                            "substring_index count must be a non-null integer".into(),
                        ));
                    }
                };
                let result = substring_index(&input, &delimiter, count);
                Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(result))))
            },
        )
    }
}

fn substring_index(input: &str, delimiter: &str, count: i64) -> String {
    if delimiter.is_empty() || count == 0 {
        return String::new();
    }
    let input_bytes = input.as_bytes();
    let delimiter_bytes = delimiter.as_bytes();
    if count > 0 {
        let mut start = 0;
        let mut remaining = count as u64;
        let mut found = None;
        while remaining > 0 {
            let position = (start..=input_bytes.len().saturating_sub(delimiter_bytes.len()))
                .find(|&index| input_bytes[index..].starts_with(delimiter_bytes));
            let Some(position) = position else {
                return input.to_owned();
            };
            found = Some(position);
            start = position + 1;
            remaining -= 1;
        }
        let end = found.unwrap_or(0);
        return input[..end].to_owned();
    } else {
        let mut before = input_bytes.len().saturating_sub(delimiter_bytes.len());
        let mut remaining = count.unsigned_abs();
        let mut found = None;
        while remaining > 0 {
            let position = (0..=before)
                .rev()
                .find(|&index| input_bytes[index..].starts_with(delimiter_bytes));
            let Some(position) = position else {
                return input.to_owned();
            };
            found = Some(position);
            remaining -= 1;
            if remaining == 0 {
                break;
            }
            if position == 0 {
                return input.to_owned();
            }
            before = position - 1;
        }
        let Some(position) = found else {
            return input.to_owned();
        };
        return input[position + delimiter_bytes.len()..].to_owned();
    }
}

impl PrefixSuffixFunction {
    fn new(suffix: bool) -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
            suffix,
        }
    }
}

impl ScalarUDFImpl for PrefixSuffixFunction {
    fn name(&self) -> &str {
        if self.suffix {
            "endswith"
        } else {
            "startswith"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        if arg_types.len() != 2
            || arg_types.iter().any(|data_type| {
                !matches!(
                    data_type,
                    DataType::Null
                        | DataType::Utf8
                        | DataType::LargeUtf8
                        | DataType::Utf8View
                        | DataType::Binary
                        | DataType::LargeBinary
                        | DataType::BinaryView
                        | DataType::FixedSizeBinary(_)
                )
            })
        {
            return Err(DataFusionError::Plan(format!(
                "{} expects two string arguments",
                self.name()
            )));
        }
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        let arg_types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        self.return_type(&arg_types)?;
        let suffix = self.suffix;
        invoke_rowwise(
            args,
            false,
            |_, _| Ok(()),
            move |row_args| {
                let (ColumnarValue::Scalar(value), ColumnarValue::Scalar(pattern)) =
                    (&row_args.args[0], &row_args.args[1])
                else {
                    unreachable!("invoke_rowwise converts values to scalars")
                };
                if value.is_null() || pattern.is_null() {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(None)));
                }
                let value = scalar_to_bytes(value)?;
                let pattern = scalar_to_bytes(pattern)?;
                let result = if suffix {
                    value.ends_with(&pattern)
                } else {
                    value.starts_with(&pattern)
                };
                Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(result))))
            },
        )
    }
}

fn scalar_to_bytes(value: &ScalarValue) -> datafusion::common::Result<Vec<u8>> {
    match value {
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => Ok(value.as_bytes().to_vec()),
        ScalarValue::Binary(Some(value))
        | ScalarValue::LargeBinary(Some(value))
        | ScalarValue::BinaryView(Some(value))
        | ScalarValue::FixedSizeBinary(_, Some(value)) => Ok(value.clone()),
        _ => Err(DataFusionError::Execution(
            "string prefix/suffix function received an unsupported value".into(),
        )),
    }
}

impl MaskFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                (1..=5)
                    .map(datafusion::logical_expr::TypeSignature::Any)
                    .collect(),
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for MaskFunction {
    fn name(&self) -> &str {
        "mask"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        if !(1..=5).contains(&arg_types.len())
            || arg_types.iter().any(|data_type| {
                !matches!(
                    data_type,
                    DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                )
            })
        {
            return Err(DataFusionError::Plan(
                "mask expects one to five string arguments".into(),
            ));
        }
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        let input_types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        self.return_type(&input_types)?;
        if args.args[1..]
            .iter()
            .any(|argument| matches!(argument, ColumnarValue::Array(_)))
        {
            return Err(DataFusionError::Plan(
                "mask replacement characters must be constant".into(),
            ));
        }
        for argument in &args.args[1..] {
            let ColumnarValue::Scalar(value) = argument else {
                unreachable!("array replacements rejected above")
            };
            mask_replacement(value)?;
        }

        invoke_rowwise(
            args,
            false,
            |values, original_args| {
                const DEFAULTS: [Option<char>; 4] = [Some('X'), Some('x'), Some('n'), None];
                let missing_defaults = 5 - values.len();
                for default in DEFAULTS
                    .iter()
                    .skip(values.len() - 1)
                    .take(missing_defaults)
                {
                    values.push(match default {
                        Some(character) => ScalarValue::Utf8(Some(character.to_string())),
                        None => ScalarValue::Null,
                    });
                }
                debug_assert_eq!(values.len(), 5);
                debug_assert!(original_args.args.len() <= 5);
                Ok(())
            },
            |row_args| {
                let input = match &row_args.args[0] {
                    ColumnarValue::Scalar(value) if value.is_null() => {
                        return Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)));
                    }
                    ColumnarValue::Scalar(value) => scalar_to_string(value)?,
                    _ => unreachable!("invoke_rowwise converts values to scalars"),
                };
                let replacements = row_args.args[1..]
                    .iter()
                    .map(|argument| match argument {
                        ColumnarValue::Scalar(value) => mask_replacement(value),
                        _ => unreachable!("invoke_rowwise converts values to scalars"),
                    })
                    .collect::<datafusion::common::Result<Vec<_>>>()?;
                let masked = input
                    .chars()
                    .map(|character| {
                        use unicode_general_category::{GeneralCategory, get_general_category};
                        let replacement = match get_general_category(character) {
                            GeneralCategory::UppercaseLetter => replacements[0],
                            GeneralCategory::LowercaseLetter => replacements[1],
                            GeneralCategory::DecimalNumber => replacements[2],
                            _ => replacements[3],
                        };
                        replacement.unwrap_or(character)
                    })
                    .collect::<String>();
                Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(masked))))
            },
        )
    }
}

fn mask_replacement(value: &ScalarValue) -> datafusion::common::Result<Option<char>> {
    if value.is_null() {
        return Ok(None);
    }
    let replacement = scalar_to_string(value)?;
    let mut characters = replacement.chars();
    match (characters.next(), characters.next()) {
        (Some(character), None) => Ok(Some(character)),
        _ => Err(DataFusionError::Plan(
            "mask replacement character must contain exactly one Unicode code point".into(),
        )),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum SparkCalendarField {
    Year,
    Month,
    Day,
    DayOfMonth,
    DayOfWeek,
    DayOfYear,
    Weekday,
    WeekOfYear,
    Quarter,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkCalendarExtractFunction {
    signature: Signature,
    field: SparkCalendarField,
}

impl SparkCalendarExtractFunction {
    fn new(field: SparkCalendarField) -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(1)],
                Volatility::Immutable,
            ),
            field,
        }
    }

    fn function_name(&self) -> &'static str {
        match self.field {
            SparkCalendarField::Year => "year",
            SparkCalendarField::Month => "month",
            SparkCalendarField::Day => "day",
            SparkCalendarField::DayOfMonth => "dayofmonth",
            SparkCalendarField::DayOfWeek => "dayofweek",
            SparkCalendarField::DayOfYear => "dayofyear",
            SparkCalendarField::Weekday => "weekday",
            SparkCalendarField::WeekOfYear => "weekofyear",
            SparkCalendarField::Quarter => "quarter",
        }
    }
}

impl ScalarUDFImpl for SparkCalendarExtractFunction {
    fn name(&self) -> &str {
        self.function_name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::DataType;
        if arg_types.len() != 1
            || !matches!(
                arg_types[0],
                DataType::Null
                    | DataType::Date32
                    | DataType::Date64
                    | DataType::Timestamp(_, _)
                    | DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Utf8View
            )
        {
            return Err(DataFusionError::Plan(format!(
                "{} expects a date, timestamp or string, got {}",
                self.function_name(),
                arg_types.first().map(ToString::to_string).unwrap_or_default()
            )));
        }
        Ok(DataType::Int32)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::datatypes::DataType;
        if args.args.len() != 1 {
            return Err(DataFusionError::Execution(format!(
                "{} expects one argument, got {}",
                self.function_name(),
                args.args.len()
            )));
        }
        let input_type = args.args[0].data_type();
        if !matches!(
            input_type,
            DataType::Null
                | DataType::Date32
                | DataType::Date64
                | DataType::Timestamp(_, _)
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
        ) {
            return Err(DataFusionError::Plan(format!(
                "{} does not accept {input_type}",
                self.function_name()
            )));
        }
        let timezone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| timezone.as_str().to_owned())
            .unwrap_or_else(|| "UTC".to_owned());
        let field = self.field;
        let function_name = self.function_name();
        invoke_rowwise(
            args,
            false,
            |_, _| Ok(()),
            move |row_args| {
                let value = match &row_args.args[0] {
                    ColumnarValue::Scalar(value) => value,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(format!(
                            "row-wise {function_name} received an array"
                        )));
                    }
                };
                if value.is_null() {
                    return Ok(ColumnarValue::Scalar(
                        datafusion::common::ScalarValue::Int32(None),
                    ));
                }
                let date = scalar_to_local_date(value, &timezone)?;
                use chrono::Datelike;
                let extracted = match field {
                    SparkCalendarField::Year => date.year(),
                    SparkCalendarField::Month => date.month() as i32,
                    SparkCalendarField::Day | SparkCalendarField::DayOfMonth => date.day() as i32,
                    SparkCalendarField::DayOfWeek => {
                        date.weekday().num_days_from_sunday() as i32 + 1
                    }
                    SparkCalendarField::DayOfYear => date.ordinal() as i32,
                    SparkCalendarField::Weekday => date.weekday().num_days_from_monday() as i32,
                    SparkCalendarField::WeekOfYear => date.iso_week().week() as i32,
                    SparkCalendarField::Quarter => ((date.month0() / 3) + 1) as i32,
                };
                Ok(ColumnarValue::Scalar(
                    datafusion::common::ScalarValue::Int32(Some(extracted)),
                ))
            },
        )
    }
}

impl DayNameFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(1)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for DayNameFunction {
    fn name(&self) -> &str {
        "dayname"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::DataType;
        if arg_types.len() != 1
            || !matches!(
                arg_types[0],
                DataType::Null
                    | DataType::Date32
                    | DataType::Date64
                    | DataType::Time32(_)
                    | DataType::Time64(_)
                    | DataType::Timestamp(_, _)
                    | DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Utf8View
            )
        {
            return Err(DataFusionError::Plan(
                "dayname expects a date, timestamp or string".into(),
            ));
        }
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::datatypes::DataType;
        if args.args.len() != 1 {
            return Err(DataFusionError::Execution(format!(
                "dayname expects one argument, got {}",
                args.args.len()
            )));
        }
        let input_type = args.args[0].data_type();
        if !matches!(
            input_type,
            DataType::Null
                | DataType::Date32
                | DataType::Date64
                | DataType::Timestamp(_, _)
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
        ) {
            return Err(DataFusionError::Plan(format!(
                "dayname does not accept {input_type}"
            )));
        }
        let timezone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| timezone.as_str().to_owned())
            .unwrap_or_else(|| "UTC".to_owned());
        invoke_rowwise(
            args,
            false,
            |_, _| Ok(()),
            move |row_args| {
                let value = match &row_args.args[0] {
                    ColumnarValue::Scalar(value) => value,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise dayname received an array".into(),
                        ));
                    }
                };
                if value.is_null() {
                    return Ok(ColumnarValue::Scalar(
                        datafusion::common::ScalarValue::Utf8(None),
                    ));
                }
                let date = scalar_to_local_date(value, &timezone)?;
                use chrono::Datelike;
                let name = match date.weekday() {
                    chrono::Weekday::Mon => "Mon",
                    chrono::Weekday::Tue => "Tue",
                    chrono::Weekday::Wed => "Wed",
                    chrono::Weekday::Thu => "Thu",
                    chrono::Weekday::Fri => "Fri",
                    chrono::Weekday::Sat => "Sat",
                    chrono::Weekday::Sun => "Sun",
                };
                Ok(ColumnarValue::Scalar(
                    datafusion::common::ScalarValue::Utf8(Some(name.to_owned())),
                ))
            },
        )
    }
}

fn scalar_to_local_date(
    value: &datafusion::common::ScalarValue,
    session_timezone: &str,
) -> datafusion::common::Result<chrono::NaiveDate> {
    use datafusion::common::ScalarValue;
    let date_from_days = |days: i64| {
        chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
            .and_then(|epoch| epoch.checked_add_signed(chrono::TimeDelta::days(days)))
            .ok_or_else(|| DataFusionError::Execution("date is outside supported range".into()))
    };
    let date_from_timestamp = |seconds: i64, nanos: u32, with_timezone: bool| {
        let instant = chrono::DateTime::from_timestamp(seconds, nanos).ok_or_else(|| {
            DataFusionError::Execution("timestamp is outside supported range".into())
        })?;
        if !with_timezone {
            return Ok(instant.naive_utc().date());
        }
        if let Some(offset) = parse_fixed_offset(session_timezone) {
            return Ok(instant.with_timezone(&offset).date_naive());
        }
        let timezone = session_timezone.parse::<chrono_tz::Tz>().map_err(|_| {
            DataFusionError::Execution(format!("invalid timezone identifier: {session_timezone}"))
        })?;
        Ok(instant.with_timezone(&timezone).date_naive())
    };

    match value {
        ScalarValue::Date32(Some(days)) => date_from_days(*days as i64),
        ScalarValue::Date64(Some(millis)) => date_from_days(millis.div_euclid(86_400_000)),
        ScalarValue::TimestampSecond(Some(value), timezone) => {
            date_from_timestamp(*value, 0, timezone.is_some())
        }
        ScalarValue::TimestampMillisecond(Some(value), timezone) => date_from_timestamp(
            value.div_euclid(1_000),
            (value.rem_euclid(1_000) * 1_000_000) as u32,
            timezone.is_some(),
        ),
        ScalarValue::TimestampMicrosecond(Some(value), timezone) => date_from_timestamp(
            value.div_euclid(1_000_000),
            (value.rem_euclid(1_000_000) * 1_000) as u32,
            timezone.is_some(),
        ),
        ScalarValue::TimestampNanosecond(Some(value), timezone) => date_from_timestamp(
            value.div_euclid(1_000_000_000),
            value.rem_euclid(1_000_000_000) as u32,
            timezone.is_some(),
        ),
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => {
            // Spark's implicit STRING -> DATE cast (`'2024'`, `'2024-1-1 10:00'`).
            let days = spark_datetime_parse::spark_string_to_date(value).ok_or_else(|| {
                spark_string_datetime_cast::cast_invalid(
                    value,
                    &datafusion::arrow::datatypes::DataType::Date32,
                )
            })?;
            date_from_days(i64::from(days))
        }
        other => Err(DataFusionError::Execution(format!(
            "date extraction does not accept value of type {}",
            other.data_type()
        ))),
    }
}

fn scalar_to_local_datetime(
    value: &datafusion::common::ScalarValue,
    session_timezone: &str,
) -> datafusion::common::Result<chrono::NaiveDateTime> {
    use datafusion::common::ScalarValue;
    let date_at_midnight = |days: i64| {
        chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
            .and_then(|epoch| epoch.checked_add_signed(chrono::TimeDelta::days(days)))
            .and_then(|date| date.and_hms_opt(0, 0, 0))
            .ok_or_else(|| DataFusionError::Execution("date is outside supported range".into()))
    };
    let timestamp_to_local = |seconds: i64, nanos: u32, has_timezone: bool| {
        let instant = chrono::DateTime::from_timestamp(seconds, nanos).ok_or_else(|| {
            DataFusionError::Execution("timestamp is outside supported range".into())
        })?;
        if !has_timezone {
            return Ok(instant.naive_utc());
        }
        if let Some(offset) = parse_fixed_offset(session_timezone) {
            return Ok(instant.with_timezone(&offset).naive_local());
        }
        let timezone = session_timezone.parse::<chrono_tz::Tz>().map_err(|_| {
            DataFusionError::Execution(format!("invalid timezone identifier: {session_timezone}"))
        })?;
        Ok(instant.with_timezone(&timezone).naive_local())
    };
    match value {
        ScalarValue::Date32(Some(days)) => date_at_midnight(*days as i64),
        ScalarValue::Date64(Some(millis)) => date_at_midnight(millis.div_euclid(86_400_000)),
        ScalarValue::TimestampSecond(Some(value), timezone) => {
            timestamp_to_local(*value, 0, timezone.is_some())
        }
        ScalarValue::TimestampMillisecond(Some(value), timezone) => timestamp_to_local(
            value.div_euclid(1_000),
            (value.rem_euclid(1_000) * 1_000_000) as u32,
            timezone.is_some(),
        ),
        ScalarValue::TimestampMicrosecond(Some(value), timezone) => timestamp_to_local(
            value.div_euclid(1_000_000),
            (value.rem_euclid(1_000_000) * 1_000) as u32,
            timezone.is_some(),
        ),
        ScalarValue::TimestampNanosecond(Some(value), timezone) => timestamp_to_local(
            value.div_euclid(1_000_000_000),
            value.rem_euclid(1_000_000_000) as u32,
            timezone.is_some(),
        ),
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => {
            // Spark's implicit STRING -> TIMESTAMP cast in the session time zone
            // (`'2024'`, `'10:11:12'`, `'2024-01-01 10:00 UTC'`).
            let session = spark_datetime_format::zone_of(session_timezone)
                .unwrap_or_else(|| spark_datetime_format::fixed_zone("", 0));
            let micros = spark_string_datetime_cast::spark_string_to_timestamp(value, &session)
                .ok_or_else(|| {
                    spark_string_datetime_cast::cast_invalid(
                        value,
                        &datafusion::arrow::datatypes::DataType::Timestamp(
                            datafusion::arrow::datatypes::TimeUnit::Microsecond,
                            Some("UTC".into()),
                        ),
                    )
                })?;
            timestamp_to_local(
                micros.div_euclid(1_000_000),
                (micros.rem_euclid(1_000_000) * 1_000) as u32,
                true,
            )
        }
        other => Err(DataFusionError::Execution(format!(
            "months_between does not accept value of type {}",
            other.data_type()
        ))),
    }
}

fn scalar_to_epoch_seconds(
    value: &datafusion::common::ScalarValue,
    pattern: Option<&str>,
    session_timezone: &str,
) -> datafusion::common::Result<i64> {
    use datafusion::common::ScalarValue;
    let local_to_seconds = |local: &chrono::NaiveDateTime| {
        local_timestamp_micros(local, session_timezone).map(|micros| micros.div_euclid(1_000_000))
    };
    let from_naive = |local: chrono::NaiveDateTime| local_to_seconds(&local);
    match value {
        ScalarValue::TimestampSecond(Some(seconds), Some(_)) => Ok(*seconds),
        ScalarValue::TimestampMillisecond(Some(millis), Some(_)) => Ok(millis.div_euclid(1_000)),
        ScalarValue::TimestampMicrosecond(Some(micros), Some(_)) => {
            Ok(micros.div_euclid(1_000_000))
        }
        ScalarValue::TimestampNanosecond(Some(nanos), Some(_)) => {
            Ok(nanos.div_euclid(1_000_000_000))
        }
        ScalarValue::TimestampSecond(Some(_), None)
        | ScalarValue::TimestampMillisecond(Some(_), None)
        | ScalarValue::TimestampMicrosecond(Some(_), None)
        | ScalarValue::TimestampNanosecond(Some(_), None)
        | ScalarValue::Date32(Some(_))
        | ScalarValue::Date64(Some(_)) => {
            from_naive(scalar_to_local_datetime(value, session_timezone)?)
        }
        ScalarValue::Utf8(Some(input))
        | ScalarValue::LargeUtf8(Some(input))
        | ScalarValue::Utf8View(Some(input)) => {
            if let Ok(timestamp) = chrono::DateTime::parse_from_rfc3339(input) {
                return Ok(timestamp.timestamp());
            }
            if pattern.is_none() {
                for pattern in [
                    "%Y-%m-%d %H:%M:%S%.f%:z",
                    "%Y-%m-%dT%H:%M:%S%.f%:z",
                    "%Y-%m-%d %H:%M:%S%.f %:z",
                    "%Y-%m-%d %H:%M:%S%.f",
                    "%Y-%m-%dT%H:%M:%S%.f",
                    "%Y-%m-%d %H:%M",
                    "%Y-%m-%dT%H:%M",
                    "%Y-%m-%d",
                ] {
                    if let Ok(timestamp) = chrono::DateTime::parse_from_str(input, pattern) {
                        return Ok(timestamp.timestamp());
                    }
                    if let Ok(timestamp) = chrono::NaiveDateTime::parse_from_str(input, pattern) {
                        return from_naive(timestamp);
                    }
                    if let Ok(date) = chrono::NaiveDate::parse_from_str(input, pattern) {
                        return date
                            .and_hms_opt(0, 0, 0)
                            .ok_or_else(|| {
                                DataFusionError::Execution("date is outside supported range".into())
                            })
                            .and_then(from_naive);
                    }
                }
            } else if let Some(pattern) = pattern {
                let pattern = spark_datetime_pattern_to_chrono(pattern).map_err(|_| {
                    DataFusionError::Execution("invalid Spark datetime pattern".into())
                })?;
                if let Ok(timestamp) = chrono::DateTime::parse_from_str(input, &pattern) {
                    return Ok(timestamp.timestamp());
                }
                if let Ok(timestamp) = chrono::NaiveDateTime::parse_from_str(input, &pattern) {
                    return from_naive(timestamp);
                }
                if let Ok(date) = chrono::NaiveDate::parse_from_str(input, &pattern) {
                    return date
                        .and_hms_opt(0, 0, 0)
                        .ok_or_else(|| {
                            DataFusionError::Execution("date is outside supported range".into())
                        })
                        .and_then(from_naive);
                }
            }
            Err(DataFusionError::Execution(format!(
                "could not parse timestamp value {input:?}"
            )))
        }
        other => Err(DataFusionError::Execution(format!(
            "unix timestamp does not accept value of type {}",
            other.data_type()
        ))),
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct MonthsBetweenFunction {
    signature: Signature,
}

impl MonthsBetweenFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(2),
                    datafusion::logical_expr::TypeSignature::Any(3),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for MonthsBetweenFunction {
    fn name(&self) -> &str {
        "months_between"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::DataType;
        if !(arg_types.len() == 2 || arg_types.len() == 3)
            || arg_types[..2].iter().any(|arg_type| {
                !matches!(
                    arg_type,
                    DataType::Null
                        | DataType::Date32
                        | DataType::Date64
                        | DataType::Timestamp(_, _)
                        | DataType::Utf8
                        | DataType::LargeUtf8
                        | DataType::Utf8View
                )
            })
            || (arg_types.len() == 3 && !matches!(arg_types[2], DataType::Boolean | DataType::Null))
        {
            return Err(DataFusionError::Plan(
                "months_between expects two date/timestamp/string values and an optional boolean"
                    .into(),
            ));
        }
        Ok(DataType::Float64)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::datatypes::DataType;
        if !(args.args.len() == 2 || args.args.len() == 3) {
            return Err(DataFusionError::Execution(format!(
                "months_between expects two or three arguments, got {}",
                args.args.len()
            )));
        }
        let timezone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| timezone.as_str().to_owned())
            .unwrap_or_else(|| "UTC".to_owned());
        let types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        self.return_type(&types)?;
        invoke_rowwise(
            args,
            false,
            |_, _| Ok(()),
            move |row_args| {
                let first = match &row_args.args[0] {
                    ColumnarValue::Scalar(value) => value,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise months_between received an array".into(),
                        ));
                    }
                };
                let second = match &row_args.args[1] {
                    ColumnarValue::Scalar(value) => value,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise months_between received an array".into(),
                        ));
                    }
                };
                if first.is_null() || second.is_null() {
                    return Ok(ColumnarValue::Scalar(
                        datafusion::common::ScalarValue::Float64(None),
                    ));
                }
                let round_off = if row_args.args.len() == 3 {
                    match &row_args.args[2] {
                        ColumnarValue::Scalar(datafusion::common::ScalarValue::Boolean(value)) => {
                            match value {
                                Some(value) => *value,
                                None => {
                                    return Ok(ColumnarValue::Scalar(
                                        datafusion::common::ScalarValue::Float64(None),
                                    ));
                                }
                            }
                        }
                        ColumnarValue::Scalar(value)
                            if value.is_null() && value.data_type() == DataType::Null =>
                        {
                            return Ok(ColumnarValue::Scalar(
                                datafusion::common::ScalarValue::Float64(None),
                            ));
                        }
                        ColumnarValue::Scalar(value) => {
                            return Err(DataFusionError::Plan(format!(
                                "months_between roundOff must be boolean, got {}",
                                value.data_type()
                            )));
                        }
                        ColumnarValue::Array(_) => {
                            return Err(DataFusionError::Internal(
                                "row-wise months_between received an array for roundOff".into(),
                            ));
                        }
                    }
                } else {
                    true
                };
                let first = scalar_to_local_datetime(first, &timezone)?;
                let second = scalar_to_local_datetime(second, &timezone)?;
                use chrono::{Datelike, Timelike};
                let month_delta = (first.year() - second.year()) * 12 + first.month() as i32
                    - second.month() as i32;
                let first_last_day = first
                    .date()
                    .succ_opt()
                    .map(|next_day| next_day.month() != first.month())
                    .unwrap_or(false);
                let second_last_day = second
                    .date()
                    .succ_opt()
                    .map(|next_day| next_day.month() != second.month())
                    .unwrap_or(false);
                let mut result = month_delta as f64;
                if first.day() != second.day() && !(first_last_day && second_last_day) {
                    let first_seconds = first.day() as f64 * 86_400.0
                        + first.time().num_seconds_from_midnight() as f64;
                    let second_seconds = second.day() as f64 * 86_400.0
                        + second.time().num_seconds_from_midnight() as f64;
                    result += (first_seconds - second_seconds) / (31.0 * 86_400.0);
                }
                if round_off {
                    result = (result * 100_000_000.0).round() / 100_000_000.0;
                }
                Ok(ColumnarValue::Scalar(
                    datafusion::common::ScalarValue::Float64(Some(result)),
                ))
            },
        )
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct DateFormatFunction {
    signature: Signature,
}

impl DateFormatFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for DateFormatFunction {
    fn name(&self) -> &str {
        "date_format"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::DataType;
        if arg_types.len() != 2
            || !matches!(
                arg_types[0],
                DataType::Null
                    | DataType::Date32
                    | DataType::Date64
                    | DataType::Time32(_)
                    | DataType::Time64(_)
                    | DataType::Timestamp(_, _)
                    | DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Utf8View
            )
            || !matches!(
                arg_types[1],
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
        {
            return Err(DataFusionError::Plan(
                "date_format expects a date/timestamp/string and a string pattern".into(),
            ));
        }
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(DataFusionError::Execution(format!(
                "date_format expects two arguments, got {}",
                args.args.len()
            )));
        }
        let types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        self.return_type(&types)?;
        let timezone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| timezone.as_str().to_owned())
            .unwrap_or_else(|| "UTC".to_owned());
        invoke_rowwise(
            args,
            false,
            |_, _| Ok(()),
            move |row_args| {
                let value = match &row_args.args[0] {
                    ColumnarValue::Scalar(value) => value,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise date_format received an array".into(),
                        ));
                    }
                };
                let pattern = match &row_args.args[1] {
                    ColumnarValue::Scalar(value) => value,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise date_format received an array".into(),
                        ));
                    }
                };
                if value.is_null() || pattern.is_null() {
                    return Ok(ColumnarValue::Scalar(
                        datafusion::common::ScalarValue::Utf8(None),
                    ));
                }
                let pattern = scalar_to_string(pattern)?;
                let timestamp = match value {
                    datafusion::common::ScalarValue::Time32Second(Some(seconds)) => {
                        time_to_datetime(i64::from(*seconds) * 1_000_000_000)?
                    }
                    datafusion::common::ScalarValue::Time32Millisecond(Some(milliseconds)) => {
                        time_to_datetime(i64::from(*milliseconds) * 1_000_000)?
                    }
                    datafusion::common::ScalarValue::Time64Microsecond(Some(microseconds)) => {
                        time_to_datetime(*microseconds * 1_000)?
                    }
                    datafusion::common::ScalarValue::Time64Nanosecond(Some(nanoseconds)) => {
                        time_to_datetime(*nanoseconds)?
                    }
                    _ => scalar_to_local_datetime(value, &timezone)?,
                };
                let formatted =
                    format_spark_datetime_with_timezone(&timestamp, &pattern, Some(&timezone))?;
                Ok(ColumnarValue::Scalar(
                    datafusion::common::ScalarValue::Utf8(Some(formatted)),
                ))
            },
        )
    }
}

fn time_to_datetime(
    nanoseconds_since_midnight: i64,
) -> datafusion::common::Result<chrono::NaiveDateTime> {
    const NANOS_PER_DAY: i64 = 86_400_000_000_000;
    if !(0..NANOS_PER_DAY).contains(&nanoseconds_since_midnight) {
        return Err(DataFusionError::Execution(
            "date_format TIME value is outside one day".into(),
        ));
    }
    let seconds = (nanoseconds_since_midnight / 1_000_000_000) as u32;
    let nanos = (nanoseconds_since_midnight % 1_000_000_000) as u32;
    chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
        .and_then(|date| {
            date.and_hms_nano_opt(seconds / 3600, (seconds / 60) % 60, seconds % 60, nanos)
        })
        .ok_or_else(|| DataFusionError::Execution("date_format TIME value is invalid".into()))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ToVarcharFunction {
    name: &'static str,
    signature: Signature,
}

impl ToVarcharFunction {
    fn new(name: &'static str) -> Self {
        Self {
            name,
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ToVarcharFunction {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::DataType;
        if types.len() != 2
            || !(types[0].is_numeric()
                || matches!(
                    &types[0],
                    DataType::Null
                        | DataType::Date32
                        | DataType::Date64
                        | DataType::Timestamp(_, _)
                        | DataType::Time32(_)
                        | DataType::Time64(_)
                        | DataType::Binary
                        | DataType::LargeBinary
                        | DataType::BinaryView
                        | DataType::FixedSizeBinary(_)
                ))
            || !matches!(
                &types[1],
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
        {
            return Err(DataFusionError::Plan(
                "to_varchar expects (numeric/date/timestamp/time/binary, STRING format)".into(),
            ));
        }
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(
        &self,
        args: ReturnFieldArgs,
    ) -> Result<Arc<datafusion::arrow::datatypes::Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        self.return_type(&types)?;
        let input_type = &types[0];
        let format_constant = args.scalar_arguments.get(1).copied().flatten();
        if input_type.is_numeric() {
            let Some(format_constant) = format_constant else {
                return Err(DataFusionError::Plan(
                    "to_varchar format must be a constant string for numeric or binary input"
                        .into(),
                ));
            };
            let format = match format_constant {
                datafusion::common::ScalarValue::Utf8(Some(v))
                | datafusion::common::ScalarValue::LargeUtf8(Some(v))
                | datafusion::common::ScalarValue::Utf8View(Some(v)) => v.as_str(),
                datafusion::common::ScalarValue::Utf8(None)
                | datafusion::common::ScalarValue::LargeUtf8(None)
                | datafusion::common::ScalarValue::Utf8View(None) => {
                    return Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
                        self.name(),
                        datafusion::arrow::datatypes::DataType::Utf8,
                        true,
                    )));
                }
                _ => {
                    return Err(DataFusionError::Plan(
                        "to_varchar format must be a constant string".into(),
                    ));
                }
            };
            to_number::format_numeric_scalar(
                &datafusion::common::ScalarValue::Int32(Some(0)),
                format,
            )?;
        } else if matches!(
            input_type,
            datafusion::arrow::datatypes::DataType::Binary
                | datafusion::arrow::datatypes::DataType::LargeBinary
                | datafusion::arrow::datatypes::DataType::BinaryView
                | datafusion::arrow::datatypes::DataType::FixedSizeBinary(_)
        ) {
            let Some(format_constant) = format_constant else {
                return Err(DataFusionError::Plan(
                    "to_varchar format must be a constant string for numeric or binary input"
                        .into(),
                ));
            };
            let format = match format_constant {
                datafusion::common::ScalarValue::Utf8(Some(v))
                | datafusion::common::ScalarValue::LargeUtf8(Some(v))
                | datafusion::common::ScalarValue::Utf8View(Some(v)) => v.as_str(),
                datafusion::common::ScalarValue::Utf8(None)
                | datafusion::common::ScalarValue::LargeUtf8(None)
                | datafusion::common::ScalarValue::Utf8View(None) => {
                    return Err(DataFusionError::Plan(
                        "to_varchar binary format cannot be NULL".into(),
                    ));
                }
                _ => {
                    return Err(DataFusionError::Plan(
                        "to_varchar format must be a constant string".into(),
                    ));
                }
            };
            if !matches!(
                format.trim().to_ascii_lowercase().as_str(),
                "base64" | "hex" | "utf-8"
            ) {
                return Err(DataFusionError::Plan(format!(
                    "unsupported to_varchar binary format {:?}",
                    format.trim()
                )));
            }
        }
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.name(),
            datafusion::arrow::datatypes::DataType::Utf8,
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        self.return_type(&types)?;
        let input_type = types[0].clone();
        if (input_type.is_numeric()
            || matches!(
                &input_type,
                datafusion::arrow::datatypes::DataType::Binary
                    | datafusion::arrow::datatypes::DataType::LargeBinary
                    | datafusion::arrow::datatypes::DataType::BinaryView
                    | datafusion::arrow::datatypes::DataType::FixedSizeBinary(_)
            ))
            && !matches!(&args.args[1], ColumnarValue::Scalar(_))
        {
            return Err(DataFusionError::Plan(
                "to_varchar format must be a constant string for numeric or binary input".into(),
            ));
        }
        let timezone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|zone| zone.as_str().to_owned())
            .unwrap_or_else(|| "UTC".to_owned());
        invoke_rowwise(
            args,
            false,
            |_, _| Ok(()),
            move |row_args| {
                let (ColumnarValue::Scalar(value), ColumnarValue::Scalar(format)) =
                    (&row_args.args[0], &row_args.args[1])
                else {
                    return Err(DataFusionError::Internal(
                        "row-wise to_varchar received an array".into(),
                    ));
                };
                if value.is_null() || format.is_null() {
                    return Ok(ColumnarValue::Scalar(
                        datafusion::common::ScalarValue::Utf8(None),
                    ));
                }
                let format = scalar_to_string(format)?;
                if format.len() > 512 {
                    return Err(DataFusionError::Execution(
                        "to_varchar format exceeds local 512-character limit".into(),
                    ));
                }
                let rendered = if input_type.is_numeric() {
                    to_number::format_numeric_scalar(value, &format)?
                } else if matches!(
                    &input_type,
                    datafusion::arrow::datatypes::DataType::Binary
                        | datafusion::arrow::datatypes::DataType::LargeBinary
                        | datafusion::arrow::datatypes::DataType::BinaryView
                        | datafusion::arrow::datatypes::DataType::FixedSizeBinary(_)
                ) {
                    format_binary_for_varchar(value, &format)?
                } else if matches!(
                    &input_type,
                    datafusion::arrow::datatypes::DataType::Time32(_)
                        | datafusion::arrow::datatypes::DataType::Time64(_)
                ) {
                    let timestamp = scalar_time_as_datetime(value)?;
                    format_spark_datetime(&timestamp, &format)?
                } else {
                    let timestamp = scalar_to_local_datetime(value, &timezone)?;
                    format_spark_datetime_with_timezone(&timestamp, &format, Some(&timezone))?
                };
                Ok(ColumnarValue::Scalar(
                    datafusion::common::ScalarValue::Utf8(Some(rendered)),
                ))
            },
        )
    }
}

fn format_binary_for_varchar(
    value: &datafusion::common::ScalarValue,
    format: &str,
) -> Result<String> {
    let bytes = match value {
        datafusion::common::ScalarValue::Binary(Some(bytes))
        | datafusion::common::ScalarValue::LargeBinary(Some(bytes))
        | datafusion::common::ScalarValue::BinaryView(Some(bytes))
        | datafusion::common::ScalarValue::FixedSizeBinary(_, Some(bytes)) => bytes,
        _ => {
            return Err(DataFusionError::Execution(
                "to_varchar binary value is null or unsupported".into(),
            ));
        }
    };
    if bytes.len() > 16 * 1024 * 1024 {
        return Err(DataFusionError::Execution(
            "to_varchar binary input exceeds 16 MiB local limit".into(),
        ));
    }
    match format.trim().to_ascii_lowercase().as_str() {
        "hex" => Ok(bytes.iter().map(|byte| format!("{byte:02X}")).collect()),
        "utf-8" => Ok(String::from_utf8_lossy(bytes).into_owned()),
        "base64" => Ok(base64_encode(bytes)),
        other => Err(DataFusionError::Plan(format!(
            "unsupported to_varchar binary format {other:?}"
        ))),
    }
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut output = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let a = chunk[0];
        let b = *chunk.get(1).unwrap_or(&0);
        let c = *chunk.get(2).unwrap_or(&0);
        output.push(TABLE[(a >> 2) as usize] as char);
        output.push(TABLE[(((a & 0x03) << 4) | (b >> 4)) as usize] as char);
        output.push(if chunk.len() > 1 {
            TABLE[(((b & 0x0f) << 2) | (c >> 6)) as usize] as char
        } else {
            '='
        });
        output.push(if chunk.len() > 2 {
            TABLE[(c & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    output
}

fn scalar_time_as_datetime(
    value: &datafusion::common::ScalarValue,
) -> Result<chrono::NaiveDateTime> {
    use datafusion::common::ScalarValue;
    let micros = match value {
        ScalarValue::Time32Second(Some(v)) => i64::from(*v) * 1_000_000,
        ScalarValue::Time32Millisecond(Some(v)) => i64::from(*v) * 1_000,
        ScalarValue::Time64Microsecond(Some(v)) => *v,
        ScalarValue::Time64Nanosecond(Some(v)) if v % 1_000 == 0 => *v / 1_000,
        _ => {
            return Err(DataFusionError::Execution(
                "to_varchar time is null or has sub-microsecond precision".into(),
            ));
        }
    };
    if !(0..86_400_000_000).contains(&micros) {
        return Err(DataFusionError::Execution(
            "to_varchar time is outside one day".into(),
        ));
    }
    let date = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid epoch date");
    let time = chrono::NaiveTime::from_num_seconds_from_midnight_opt(
        (micros / 1_000_000) as u32,
        (micros % 1_000_000 * 1_000) as u32,
    )
    .ok_or_else(|| DataFusionError::Execution("invalid time value".into()))?;
    Ok(date.and_time(time))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct FromUnixTimeFunction {
    signature: Signature,
}

impl FromUnixTimeFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(1),
                    datafusion::logical_expr::TypeSignature::Any(2),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for FromUnixTimeFunction {
    fn name(&self) -> &str {
        "from_unixtime"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::DataType;
        if !(arg_types.len() == 1 || arg_types.len() == 2)
            || !matches!(
                arg_types[0],
                DataType::Null
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Float32
                    | DataType::Float64
                    | DataType::Decimal128(_, _)
                    | DataType::Decimal256(_, _)
            )
            || (arg_types.len() == 2
                && !matches!(
                    arg_types[1],
                    DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                ))
        {
            return Err(DataFusionError::Plan(
                "from_unixtime expects a numeric epoch value and an optional string format".into(),
            ));
        }
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if !(args.args.len() == 1 || args.args.len() == 2) {
            return Err(DataFusionError::Execution(format!(
                "from_unixtime expects one or two arguments, got {}",
                args.args.len()
            )));
        }
        let types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        self.return_type(&types)?;
        let timezone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| timezone.as_str().to_owned())
            .unwrap_or_else(|| "UTC".to_owned());
        invoke_rowwise(
            args,
            false,
            |_, _| Ok(()),
            move |row_args| {
                let seconds = match &row_args.args[0] {
                    ColumnarValue::Scalar(value) => value,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise from_unixtime received an array".into(),
                        ));
                    }
                };
                let format = row_args
                    .args
                    .get(1)
                    .map(|value| match value {
                        ColumnarValue::Scalar(value) => Ok(value),
                        ColumnarValue::Array(_) => Err(DataFusionError::Internal(
                            "row-wise from_unixtime received an array".into(),
                        )),
                    })
                    .transpose()?;
                if seconds.is_null() || format.is_some_and(|format| format.is_null()) {
                    return Ok(ColumnarValue::Scalar(
                        datafusion::common::ScalarValue::Utf8(None),
                    ));
                }
                let seconds = scalar_to_i64(seconds)?;
                let micros = seconds.checked_mul(1_000_000).ok_or_else(|| {
                    DataFusionError::Execution(
                        "from_unixtime epoch value is outside supported range".into(),
                    )
                })?;
                let timestamp = datafusion::common::ScalarValue::TimestampMicrosecond(
                    Some(micros),
                    Some(Arc::<str>::from("UTC")),
                );
                let timestamp = scalar_to_local_datetime(&timestamp, &timezone)?;
                let pattern = format
                    .map(scalar_to_string)
                    .transpose()?
                    .unwrap_or_else(|| "yyyy-MM-dd HH:mm:ss".to_owned());
                let formatted =
                    format_spark_datetime_with_timezone(&timestamp, &pattern, Some(&timezone))?;
                Ok(ColumnarValue::Scalar(
                    datafusion::common::ScalarValue::Utf8(Some(formatted)),
                ))
            },
        )
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct UnixTimestampFunction {
    signature: Signature,
    name: &'static str,
}

impl UnixTimestampFunction {
    fn new(name: &'static str) -> Self {
        let mut signatures = vec![
            datafusion::logical_expr::TypeSignature::Any(1),
            datafusion::logical_expr::TypeSignature::Any(2),
        ];
        if name == "unix_timestamp" {
            signatures.push(datafusion::logical_expr::TypeSignature::Any(0));
        }
        Self {
            signature: Signature::one_of(signatures, Volatility::Immutable),
            name,
        }
    }
}

impl ScalarUDFImpl for UnixTimestampFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::DataType;
        if arg_types.is_empty() && self.name == "unix_timestamp" {
            return Ok(DataType::Int64);
        }
        if !(arg_types.len() == 1 || arg_types.len() == 2)
            || !matches!(
                arg_types[0],
                DataType::Null
                    | DataType::Date32
                    | DataType::Date64
                    | DataType::Timestamp(_, _)
                    | DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Utf8View
            )
            || (arg_types.len() == 2
                && !matches!(
                    arg_types[1],
                    DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                ))
        {
            return Err(DataFusionError::Plan(format!(
                "{} expects a date/timestamp/string and an optional string pattern",
                self.name
            )));
        }
        Ok(DataType::Int64)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if args.args.is_empty() && self.name == "unix_timestamp" {
            return Err(DataFusionError::Execution(
                "unix_timestamp() must be lowered to the query start timestamp".into(),
            ));
        }
        if !(args.args.len() == 1 || args.args.len() == 2) {
            return Err(DataFusionError::Execution(format!(
                "{} expects one or two arguments, got {}",
                self.name,
                args.args.len()
            )));
        }
        let types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        self.return_type(&types)?;
        // Spark: bad text fails under ANSI (CANNOT_PARSE_TIMESTAMP), else NULL.
        let ansi_enabled = args.config_options.execution.enable_ansi_mode;
        if let Some(result) = spark_datetime_parse::invoke(
            &args,
            spark_datetime_parse::Target::UnixSeconds,
            !ansi_enabled,
            "try_to_timestamp",
        ) {
            return result;
        }
        let timezone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| timezone.as_str().to_owned())
            .unwrap_or_else(|| "UTC".to_owned());
        invoke_rowwise(
            args,
            !ansi_enabled,
            |_, _| Ok(()),
            move |row_args| {
                let value = match &row_args.args[0] {
                    ColumnarValue::Scalar(value) => value,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise unix timestamp received an array".into(),
                        ));
                    }
                };
                let pattern = row_args
                    .args
                    .get(1)
                    .map(|argument| match argument {
                        ColumnarValue::Scalar(value) => Ok(value),
                        ColumnarValue::Array(_) => Err(DataFusionError::Internal(
                            "row-wise unix timestamp received an array".into(),
                        )),
                    })
                    .transpose()?;
                if value.is_null() || pattern.is_some_and(|pattern| pattern.is_null()) {
                    return Ok(ColumnarValue::Scalar(
                        datafusion::common::ScalarValue::Int64(None),
                    ));
                }
                let pattern = pattern.map(scalar_to_string).transpose()?;
                let seconds = scalar_to_epoch_seconds(value, pattern.as_deref(), &timezone)?;
                Ok(ColumnarValue::Scalar(
                    datafusion::common::ScalarValue::Int64(Some(seconds)),
                ))
            },
        )
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ConvertTimezoneFunction {
    signature: Signature,
}

impl ConvertTimezoneFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(2),
                    datafusion::logical_expr::TypeSignature::Any(3),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for ConvertTimezoneFunction {
    fn name(&self) -> &str {
        "convert_timezone"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::DataType;
        let (source_zone, target_zone, source_timestamp) = match arg_types {
            [target, timestamp] => (None, target, timestamp),
            [source, target, timestamp] => (Some(source), target, timestamp),
            _ => return Err(DataFusionError::Plan("convert_timezone expects target timezone and timestamp, with an optional source timezone".into())),
        };
        let is_string = |value: &DataType| {
            matches!(
                value,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
            )
        };
        let is_source_timestamp = |value: &DataType| match value {
            DataType::Null
            | DataType::Date32
            | DataType::Date64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View => true,
            // Spark's input is TIMESTAMP_NTZ: an LTZ value is implicitly cast
            // to its wall clock in the session time zone (as
            // `scalar_to_local_datetime` does).
            DataType::Timestamp(_, _) => true,
            _ => false,
        };
        if !is_string(target_zone)
            || source_zone.is_some_and(|source| !is_string(source))
            || !is_source_timestamp(source_timestamp)
        {
            return Err(DataFusionError::Plan("convert_timezone expects string timezone arguments and a timestamp without timezone".into()));
        }
        Ok(DataType::Timestamp(
            datafusion::arrow::datatypes::TimeUnit::Microsecond,
            None,
        ))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if !(args.args.len() == 2 || args.args.len() == 3) {
            return Err(DataFusionError::Execution(format!(
                "convert_timezone expects two or three arguments, got {}",
                args.args.len()
            )));
        }
        let types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        self.return_type(&types)?;
        let session_timezone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| timezone.as_str().to_owned())
            .unwrap_or_else(|| "UTC".to_owned());
        let null_on_error = !args.config_options.execution.enable_ansi_mode;
        invoke_rowwise(
            args,
            null_on_error,
            |_, _| Ok(()),
            move |row_args| {
                let offset = if row_args.args.len() == 3 { 1 } else { 0 };
                let source_zone = if offset == 1 {
                    match &row_args.args[0] {
                        ColumnarValue::Scalar(value) if value.is_null() => {
                            return Ok(ColumnarValue::Scalar(
                                datafusion::common::ScalarValue::TimestampMicrosecond(None, None),
                            ));
                        }
                        ColumnarValue::Scalar(value) => scalar_to_string(value)?,
                        ColumnarValue::Array(_) => {
                            return Err(DataFusionError::Internal(
                                "row-wise convert_timezone received an array".into(),
                            ));
                        }
                    }
                } else {
                    session_timezone.clone()
                };
                let target_zone = match &row_args.args[offset] {
                    ColumnarValue::Scalar(value) => value,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise convert_timezone received an array".into(),
                        ));
                    }
                };
                let source_value = match &row_args.args[offset + 1] {
                    ColumnarValue::Scalar(value) => value,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise convert_timezone received an array".into(),
                        ));
                    }
                };
                if target_zone.is_null() || source_value.is_null() {
                    return Ok(ColumnarValue::Scalar(
                        datafusion::common::ScalarValue::TimestampMicrosecond(None, None),
                    ));
                }
                let target_zone = scalar_to_string(target_zone)?;
                if source_zone.trim().is_empty() || target_zone.trim().is_empty() {
                    return Err(DataFusionError::Execution(
                        "timezone identifier cannot be empty".into(),
                    ));
                }
                let local_source = scalar_to_local_datetime(source_value, &session_timezone)?;
                let epoch_micros =
                    convert_timezone_local_to_utc_micros(&local_source, &source_zone)?;
                let instant =
                    chrono::DateTime::from_timestamp_micros(epoch_micros).ok_or_else(|| {
                        DataFusionError::Execution(
                            "converted timestamp is outside supported range".into(),
                        )
                    })?;
                let local_target = if let Some(offset) = parse_fixed_offset(&target_zone) {
                    instant.with_timezone(&offset).naive_local()
                } else {
                    let timezone = target_zone.parse::<chrono_tz::Tz>().map_err(|_| {
                        DataFusionError::Execution(format!(
                            "invalid timezone identifier: {target_zone}"
                        ))
                    })?;
                    instant.with_timezone(&timezone).naive_local()
                };
                Ok(ColumnarValue::Scalar(
                    datafusion::common::ScalarValue::TimestampMicrosecond(
                        Some(local_target.and_utc().timestamp_micros()),
                        None,
                    ),
                ))
            },
        )
    }
}

/// Resolve a wall-clock timestamp in a source zone with Java/Spark `atZone`
/// behavior: overlaps choose the earlier offset and gaps shift forward by the
/// transition's offset change.
fn convert_timezone_local_to_utc_micros(
    local: &chrono::NaiveDateTime,
    timezone_name: &str,
) -> datafusion::common::Result<i64> {
    use chrono::{Offset, TimeZone};
    use chrono_tz::Tz;

    let timezone_name = timezone_name.trim();
    if let Some(offset) = parse_fixed_offset(timezone_name) {
        return offset
            .from_local_datetime(local)
            .single()
            .map(|timestamp| timestamp.timestamp_micros())
            .ok_or_else(|| DataFusionError::Execution("invalid timezone offset".into()));
    }
    let timezone = timezone_name.parse::<Tz>().map_err(|_| {
        DataFusionError::Execution(format!("invalid timezone identifier: {timezone_name}"))
    })?;
    match timezone.from_local_datetime(local) {
        chrono::LocalResult::Single(timestamp) => Ok(timestamp.timestamp_micros()),
        chrono::LocalResult::Ambiguous(earlier, _) => Ok(earlier.timestamp_micros()),
        chrono::LocalResult::None => {
            let before_local = local
                .checked_sub_signed(chrono::TimeDelta::days(1))
                .ok_or_else(|| {
                    DataFusionError::Execution("local timestamp is out of range".into())
                })?;
            let after_local = local
                .checked_add_signed(chrono::TimeDelta::days(1))
                .ok_or_else(|| {
                    DataFusionError::Execution("local timestamp is out of range".into())
                })?;
            let before_offset = timezone
                .from_local_datetime(&before_local)
                .earliest()
                .map(|timestamp| timestamp.offset().fix().local_minus_utc())
                .ok_or_else(|| {
                    DataFusionError::Execution("could not resolve timezone before DST gap".into())
                })?;
            let after_offset = timezone
                .from_local_datetime(&after_local)
                .earliest()
                .map(|timestamp| timestamp.offset().fix().local_minus_utc())
                .ok_or_else(|| {
                    DataFusionError::Execution("could not resolve timezone after DST gap".into())
                })?;
            let gap_seconds = after_offset - before_offset;
            if gap_seconds <= 0 {
                return Err(DataFusionError::Execution(
                    "local timestamp falls in an unresolved timezone gap".into(),
                ));
            }
            let shifted_local = local
                .checked_add_signed(chrono::TimeDelta::seconds(i64::from(gap_seconds)))
                .ok_or_else(|| {
                    DataFusionError::Execution("shifted timestamp is out of range".into())
                })?;
            match timezone.from_local_datetime(&shifted_local) {
                chrono::LocalResult::Single(timestamp) => Ok(timestamp.timestamp_micros()),
                chrono::LocalResult::Ambiguous(earlier, _) => Ok(earlier.timestamp_micros()),
                chrono::LocalResult::None => Err(DataFusionError::Execution(
                    "could not resolve shifted timestamp after DST gap".into(),
                )),
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct CurrentTimezoneFunction {
    signature: Signature,
}

impl CurrentTimezoneFunction {
    fn new() -> Self {
        Self {
            signature: Signature::nullary(Volatility::Stable),
        }
    }
}

impl ScalarUDFImpl for CurrentTimezoneFunction {
    fn name(&self) -> &str {
        "current_timezone"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        Ok(datafusion::arrow::datatypes::DataType::Utf8)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if !args.args.is_empty() {
            return Err(DataFusionError::Execution(
                "current_timezone expects no arguments".into(),
            ));
        }
        let timezone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| timezone.as_str().to_owned())
            .unwrap_or_else(|| "UTC".to_owned());
        Ok(ColumnarValue::Scalar(
            datafusion::common::ScalarValue::Utf8(Some(timezone)),
        ))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkClockAliasFunction {
    name: &'static str,
    return_type: datafusion::arrow::datatypes::DataType,
    signature: Signature,
}

impl SparkClockAliasFunction {
    fn new(name: &'static str, return_type: datafusion::arrow::datatypes::DataType) -> Self {
        Self {
            name,
            return_type,
            signature: Signature::nullary(Volatility::Stable),
        }
    }
}

impl ScalarUDFImpl for SparkClockAliasFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        Ok(self.return_type.clone())
    }

    fn invoke_with_args(
        &self,
        _args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        Err(DataFusionError::Internal(format!(
            "{} must be lowered by the Spark analyzer",
            self.name
        )))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum SparkCurrentClockKind {
    Time,
    Timestamp,
    LocalTimestamp,
}

const SPARK_TIME_PRECISION_METADATA: &str = "spark.time.precision";

#[derive(Debug)]
struct SparkCurrentClockFunction {
    kind: SparkCurrentClockKind,
    name: &'static str,
    aliases: Vec<String>,
    signature: Signature,
    timezone: Option<Arc<str>>,
    timestamp_nanos_enabled: Arc<AtomicBool>,
    timestamp_type_ntz: Arc<AtomicBool>,
}

impl SparkCurrentClockFunction {
    fn new(
        kind: SparkCurrentClockKind,
        timestamp_nanos_enabled: Arc<AtomicBool>,
        timestamp_type_ntz: Arc<AtomicBool>,
    ) -> Self {
        let (name, aliases) = match kind {
            SparkCurrentClockKind::Time => ("current_time", vec!["localtime".to_owned()]),
            SparkCurrentClockKind::Timestamp => ("now", vec!["current_timestamp".to_owned()]),
            SparkCurrentClockKind::LocalTimestamp => ("localtimestamp", vec![]),
        };
        Self {
            kind,
            name,
            aliases,
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Nullary,
                    datafusion::logical_expr::TypeSignature::Any(1),
                ],
                Volatility::Stable,
            ),
            timezone: None,
            timestamp_nanos_enabled,
            timestamp_type_ntz,
        }
    }

    fn precision(&self, scalar: Option<&datafusion::common::ScalarValue>) -> Result<u8> {
        let default = 6;
        let precision = match scalar {
            None => default,
            Some(value) if value.is_null() => {
                return Err(DataFusionError::Plan(format!(
                    "{} precision cannot be NULL",
                    self.name
                )));
            }
            Some(value) => u8::try_from(scalar_to_i32(value)?).map_err(|_| {
                DataFusionError::Plan(format!("{} precision must be in range", self.name))
            })?,
        };
        match self.kind {
            SparkCurrentClockKind::Time if precision <= 9 => Ok(precision),
            SparkCurrentClockKind::Time => Err(DataFusionError::Plan(
                "current_time precision must be between 0 and 9".into(),
            )),
            SparkCurrentClockKind::Timestamp | SparkCurrentClockKind::LocalTimestamp
                if precision == 6 || (7..=9).contains(&precision) =>
            {
                if precision >= 7 && !self.timestamp_nanos_enabled.load(Ordering::Relaxed) {
                    return Err(DataFusionError::Plan(
                        "[FEATURE_NOT_ENABLED] The feature Nanosecond-precision timestamp types is not enabled. Consider setting the config spark.sql.timestampNanosTypes.enabled to true to enable this capability. SQLSTATE: 56038".into(),
                    ));
                }
                Ok(precision)
            }
            _ => Err(DataFusionError::Plan(format!(
                "{} precision must be 6 or between 7 and 9",
                self.name
            ))),
        }
    }

    fn data_type(&self, precision: u8) -> datafusion::arrow::datatypes::DataType {
        use datafusion::arrow::datatypes::{DataType, TimeUnit};
        match self.kind {
            SparkCurrentClockKind::Time if precision == 0 => DataType::Time32(TimeUnit::Second),
            SparkCurrentClockKind::Time if precision <= 3 => {
                DataType::Time32(TimeUnit::Millisecond)
            }
            SparkCurrentClockKind::Time if precision <= 6 => {
                DataType::Time64(TimeUnit::Microsecond)
            }
            SparkCurrentClockKind::Time => DataType::Time64(TimeUnit::Nanosecond),
            SparkCurrentClockKind::Timestamp if precision == 6 => {
                DataType::Timestamp(TimeUnit::Microsecond, self.timestamp_timezone(false))
            }
            SparkCurrentClockKind::Timestamp => {
                DataType::Timestamp(TimeUnit::Nanosecond, self.timestamp_timezone(true))
            }
            SparkCurrentClockKind::LocalTimestamp if precision == 6 => {
                DataType::Timestamp(TimeUnit::Microsecond, None)
            }
            SparkCurrentClockKind::LocalTimestamp => {
                DataType::Timestamp(TimeUnit::Nanosecond, None)
            }
        }
    }

    fn timestamp_timezone(&self, nanosecond_precision: bool) -> Option<Arc<str>> {
        if !nanosecond_precision && self.timestamp_type_ntz.load(Ordering::Relaxed) {
            None
        } else {
            self.timezone.clone()
        }
    }

    fn query_local_datetime(
        &self,
        now: chrono::DateTime<chrono::Utc>,
        config: &datafusion::common::config::ConfigOptions,
    ) -> datafusion::common::Result<chrono::NaiveDateTime> {
        let Some(timezone) = config.execution.time_zone.as_ref() else {
            return Ok(now.naive_utc());
        };
        if let Some(offset) = parse_fixed_offset(timezone.as_str()) {
            return Ok(now.with_timezone(&offset).naive_local());
        }
        let timezone = timezone.as_str().parse::<chrono_tz::Tz>().map_err(|_| {
            DataFusionError::Plan(format!("invalid timezone identifier: {timezone}"))
        })?;
        Ok(now.with_timezone(&timezone).naive_local())
    }
}

impl PartialEq for SparkCurrentClockFunction {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.name == other.name
            && self.aliases == other.aliases
            && self.signature == other.signature
            && self.timezone == other.timezone
            && Arc::ptr_eq(
                &self.timestamp_nanos_enabled,
                &other.timestamp_nanos_enabled,
            )
            && Arc::ptr_eq(&self.timestamp_type_ntz, &other.timestamp_type_ntz)
    }
}

impl Eq for SparkCurrentClockFunction {}

impl Hash for SparkCurrentClockFunction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.kind.hash(state);
        self.name.hash(state);
        self.aliases.hash(state);
        self.signature.hash(state);
        self.timezone.hash(state);
        (Arc::as_ptr(&self.timestamp_nanos_enabled) as usize).hash(state);
        (Arc::as_ptr(&self.timestamp_type_ntz) as usize).hash(state);
    }
}

impl ScalarUDFImpl for SparkCurrentClockFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        if arg_types.len() > 1 || arg_types.iter().any(|data_type| !data_type.is_integer()) {
            return Err(DataFusionError::Plan(format!(
                "{} expects an optional integer precision",
                self.name
            )));
        }
        Ok(self.data_type(6))
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::FieldRef> {
        if args.arg_fields.len() > 1 {
            return Err(DataFusionError::Plan(format!(
                "{} expects at most one precision argument",
                self.name
            )));
        }
        let precision = self.precision(
            args.scalar_arguments
                .first()
                .and_then(|value| value.as_ref().copied()),
        )?;
        let field =
            datafusion::arrow::datatypes::Field::new(self.name, self.data_type(precision), false);
        let field = if self.kind == SparkCurrentClockKind::Time {
            field.with_metadata(
                [(
                    SPARK_TIME_PRECISION_METADATA.to_owned(),
                    precision.to_string(),
                )]
                .into_iter()
                .collect::<std::collections::HashMap<_, _>>(),
            )
        } else {
            field
        };
        Ok(Arc::new(field))
    }

    fn with_updated_config(
        &self,
        config: &datafusion::common::config::ConfigOptions,
    ) -> Option<ScalarUDF> {
        let mut updated = Self::new(
            self.kind,
            Arc::clone(&self.timestamp_nanos_enabled),
            Arc::clone(&self.timestamp_type_ntz),
        );
        updated.timezone = config
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| Arc::from(timezone.as_str()));
        Some(ScalarUDF::new_from_impl(updated))
    }

    fn invoke_with_args(
        &self,
        _args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        Err(DataFusionError::Internal(format!(
            "{} should be simplified using the query start time",
            self.name
        )))
    }

    fn simplify(
        &self,
        args: Vec<Expr>,
        info: &datafusion::logical_expr::simplify::SimplifyContext,
    ) -> datafusion::common::Result<datafusion::logical_expr::simplify::ExprSimplifyResult> {
        let precision_scalar = match args.as_slice() {
            [] => None,
            [Expr::Literal(value, _)] => Some(value),
            [_] => {
                return Err(DataFusionError::Plan(format!(
                    "{} precision must be a constant integer literal",
                    self.name
                )));
            }
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "{} expects at most one precision",
                    self.name
                )));
            }
        };
        let precision = self.precision(precision_scalar)?;
        let Some(now) = info.query_execution_start_time() else {
            return Ok(datafusion::logical_expr::simplify::ExprSimplifyResult::Original(args));
        };
        let local = self.query_local_datetime(now, info.config_options())?;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::simplify::ExprSimplifyResult;
        let value = match self.kind {
            SparkCurrentClockKind::Time => {
                use chrono::Timelike;
                let nanos = (local.time().num_seconds_from_midnight() as i64) * 1_000_000_000
                    + local.nanosecond() as i64;
                let scale = 10_i64.pow((9 - precision) as u32);
                let nanos = nanos / scale * scale;
                match self.data_type(precision) {
                    datafusion::arrow::datatypes::DataType::Time32(
                        datafusion::arrow::datatypes::TimeUnit::Second,
                    ) => ScalarValue::Time32Second(Some((nanos / 1_000_000_000) as i32)),
                    datafusion::arrow::datatypes::DataType::Time32(
                        datafusion::arrow::datatypes::TimeUnit::Millisecond,
                    ) => ScalarValue::Time32Millisecond(Some((nanos / 1_000_000) as i32)),
                    datafusion::arrow::datatypes::DataType::Time64(
                        datafusion::arrow::datatypes::TimeUnit::Microsecond,
                    ) => ScalarValue::Time64Microsecond(Some(nanos / 1_000)),
                    _ => ScalarValue::Time64Nanosecond(Some(nanos)),
                }
            }
            SparkCurrentClockKind::Timestamp => {
                if self.timestamp_type_ntz.load(Ordering::Relaxed) && precision == 6 {
                    ScalarValue::TimestampMicrosecond(
                        Some(local.and_utc().timestamp_micros()),
                        None,
                    )
                } else if precision == 6 {
                    ScalarValue::TimestampMicrosecond(
                        Some(now.timestamp_micros()),
                        self.timestamp_timezone(false),
                    )
                } else {
                    let nanos = now.timestamp_nanos_opt().ok_or_else(|| {
                        DataFusionError::Plan("query timestamp is outside nanosecond range".into())
                    })?;
                    let scale = 10_i64.pow((9 - precision) as u32);
                    ScalarValue::TimestampNanosecond(
                        Some(nanos / scale * scale),
                        self.timestamp_timezone(true),
                    )
                }
            }
            SparkCurrentClockKind::LocalTimestamp => {
                if precision == 6 {
                    ScalarValue::TimestampMicrosecond(
                        Some(local.and_utc().timestamp_micros()),
                        None,
                    )
                } else {
                    let nanos = local.and_utc().timestamp_nanos_opt().ok_or_else(|| {
                        DataFusionError::Plan("local timestamp is outside nanosecond range".into())
                    })?;
                    let scale = 10_i64.pow((9 - precision) as u32);
                    ScalarValue::TimestampNanosecond(Some(nanos / scale * scale), None)
                }
            }
        };
        Ok(ExprSimplifyResult::Simplified(Expr::Literal(value, None)))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum SparkTimeEpochOperation {
    FromMicros,
    FromMillis,
    FromSeconds,
    ToMicros,
    ToMillis,
    ToSeconds,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TimeTruncFunction {
    signature: Signature,
}

impl TimeTruncFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for TimeTruncFunction {
    fn name(&self) -> &str {
        "time_trunc"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        if arg_types.len() != 2
            || !matches!(
                arg_types[0],
                datafusion::arrow::datatypes::DataType::Null
                    | datafusion::arrow::datatypes::DataType::Utf8
                    | datafusion::arrow::datatypes::DataType::LargeUtf8
                    | datafusion::arrow::datatypes::DataType::Utf8View
            )
            || !matches!(
                arg_types[1],
                datafusion::arrow::datatypes::DataType::Null
                    | datafusion::arrow::datatypes::DataType::Time32(_)
                    | datafusion::arrow::datatypes::DataType::Time64(_)
            )
        {
            return Err(DataFusionError::Plan(
                "time_trunc expects a string unit and a TIME value".into(),
            ));
        }
        Ok(match arg_types[1] {
            datafusion::arrow::datatypes::DataType::Null => {
                datafusion::arrow::datatypes::DataType::Time64(
                    datafusion::arrow::datatypes::TimeUnit::Microsecond,
                )
            }
            _ => arg_types[1].clone(),
        })
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(DataFusionError::Execution(format!(
                "time_trunc expects two arguments, got {}",
                args.args.len()
            )));
        }
        let time_type = args.args[1].data_type();
        if !matches!(
            time_type,
            datafusion::arrow::datatypes::DataType::Null
                | datafusion::arrow::datatypes::DataType::Time32(_)
                | datafusion::arrow::datatypes::DataType::Time64(_)
        ) {
            return Err(DataFusionError::Plan(format!(
                "time_trunc requires TIME, got {time_type}"
            )));
        }
        invoke_rowwise(
            args,
            false,
            |_, _| Ok(()),
            |row_args| {
                let unit = match &row_args.args[0] {
                    ColumnarValue::Scalar(value) if !value.is_null() => {
                        scalar_to_string(value)?.trim().to_ascii_uppercase()
                    }
                    ColumnarValue::Scalar(_) => {
                        return datafusion::common::ScalarValue::try_from(row_args.return_type())
                            .map(ColumnarValue::Scalar);
                    }
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise time_trunc received an array".into(),
                        ));
                    }
                };
                let value = match &row_args.args[1] {
                    ColumnarValue::Scalar(value) => value,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise time_trunc received an array".into(),
                        ));
                    }
                };
                if value.is_null() {
                    return datafusion::common::ScalarValue::try_from(row_args.return_type())
                        .map(ColumnarValue::Scalar);
                }
                let quantum = time_unit_nanos(&unit)?;
                let nanos = scalar_time_to_nanos(value)?;
                let truncated = nanos / quantum * quantum;
                Ok(ColumnarValue::Scalar(scalar_time_from_nanos(
                    truncated,
                    &value.data_type(),
                )?))
            },
        )
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TimeDiffFunction {
    signature: Signature,
}

impl TimeDiffFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for TimeDiffFunction {
    fn name(&self) -> &str {
        "time_diff"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::DataType;
        if arg_types.len() != 3
            || !matches!(
                arg_types[0],
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
            || !arg_types[1..].iter().all(|data_type| {
                matches!(
                    data_type,
                    DataType::Null | DataType::Time32(_) | DataType::Time64(_)
                )
            })
        {
            return Err(DataFusionError::Plan(
                "time_diff expects a string unit and two TIME values".into(),
            ));
        }
        Ok(DataType::Int64)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::datatypes::DataType;
        if args.args.len() != 3 {
            return Err(DataFusionError::Execution(format!(
                "time_diff expects three arguments, got {}",
                args.args.len()
            )));
        }
        if !matches!(
            args.args[0].data_type(),
            DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) || !args.args[1..].iter().all(|value| {
            matches!(
                value.data_type(),
                DataType::Null | DataType::Time32(_) | DataType::Time64(_)
            )
        }) {
            return Err(DataFusionError::Plan(
                "time_diff expects a string unit and two TIME values".into(),
            ));
        }
        invoke_rowwise(
            args,
            false,
            |_, _| Ok(()),
            |row_args| {
                if row_args.args.iter().any(|value| match value {
                    ColumnarValue::Scalar(value) => value.is_null(),
                    ColumnarValue::Array(_) => false,
                }) {
                    return datafusion::common::ScalarValue::try_from(row_args.return_type())
                        .map(ColumnarValue::Scalar);
                }
                let unit = match &row_args.args[0] {
                    ColumnarValue::Scalar(value) => {
                        scalar_to_string(value)?.trim().to_ascii_uppercase()
                    }
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise time_diff received an array".into(),
                        ));
                    }
                };
                let start = match &row_args.args[1] {
                    ColumnarValue::Scalar(value) => scalar_time_to_nanos(value)?,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise time_diff received an array".into(),
                        ));
                    }
                };
                let end = match &row_args.args[2] {
                    ColumnarValue::Scalar(value) => scalar_time_to_nanos(value)?,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise time_diff received an array".into(),
                        ));
                    }
                };
                let nanos = end - start;
                let difference = nanos / time_unit_nanos(&unit)?;
                Ok(ColumnarValue::Scalar(
                    datafusion::common::ScalarValue::Int64(Some(difference)),
                ))
            },
        )
    }
}

fn time_unit_nanos(unit: &str) -> datafusion::common::Result<i64> {
    match unit {
        "HOUR" => Ok(3_600_000_000_000),
        "MINUTE" => Ok(60_000_000_000),
        "SECOND" => Ok(1_000_000_000),
        "MILLISECOND" => Ok(1_000_000),
        "MICROSECOND" => Ok(1_000),
        _ => Err(DataFusionError::Execution(format!(
            "unsupported TIME unit: {unit}"
        ))),
    }
}

fn scalar_time_to_nanos(
    value: &datafusion::common::ScalarValue,
) -> datafusion::common::Result<i64> {
    use datafusion::common::ScalarValue;
    let nanos = match value {
        ScalarValue::Time32Second(Some(value)) => *value as i64 * 1_000_000_000,
        ScalarValue::Time32Millisecond(Some(value)) => *value as i64 * 1_000_000,
        ScalarValue::Time64Microsecond(Some(value)) => *value * 1_000,
        ScalarValue::Time64Nanosecond(Some(value)) => *value,
        _ => {
            return Err(DataFusionError::Execution(format!(
                "expected a non-null TIME value, got {}",
                value.data_type()
            )));
        }
    };
    if !(0..86_400_000_000_000).contains(&nanos) {
        return Err(DataFusionError::Execution(
            "TIME value must be within one day".into(),
        ));
    }
    Ok(nanos)
}

fn scalar_time_from_nanos(
    nanos: i64,
    data_type: &datafusion::arrow::datatypes::DataType,
) -> datafusion::common::Result<datafusion::common::ScalarValue> {
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    use datafusion::common::ScalarValue;
    Ok(match data_type {
        DataType::Time32(TimeUnit::Second) => {
            ScalarValue::Time32Second(Some((nanos / 1_000_000_000) as i32))
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            ScalarValue::Time32Millisecond(Some((nanos / 1_000_000) as i32))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            ScalarValue::Time64Microsecond(Some(nanos / 1_000))
        }
        DataType::Time64(TimeUnit::Nanosecond) => ScalarValue::Time64Nanosecond(Some(nanos)),
        _ => {
            return Err(DataFusionError::Plan(format!(
                "unsupported TIME type {data_type}"
            )));
        }
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkTimeEpochFunction {
    signature: Signature,
    operation: SparkTimeEpochOperation,
}

impl SparkTimeEpochFunction {
    fn new(operation: SparkTimeEpochOperation) -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(1)],
                Volatility::Immutable,
            ),
            operation,
        }
    }

    fn name_for(&self) -> &'static str {
        match self.operation {
            SparkTimeEpochOperation::FromMicros => "time_from_micros",
            SparkTimeEpochOperation::FromMillis => "time_from_millis",
            SparkTimeEpochOperation::FromSeconds => "time_from_seconds",
            SparkTimeEpochOperation::ToMicros => "time_to_micros",
            SparkTimeEpochOperation::ToMillis => "time_to_millis",
            SparkTimeEpochOperation::ToSeconds => "time_to_seconds",
        }
    }
}

impl ScalarUDFImpl for SparkTimeEpochFunction {
    fn name(&self) -> &str {
        self.name_for()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::{DataType, TimeUnit};
        Ok(match self.operation {
            SparkTimeEpochOperation::FromMicros
            | SparkTimeEpochOperation::FromMillis
            | SparkTimeEpochOperation::FromSeconds => DataType::Time64(TimeUnit::Microsecond),
            SparkTimeEpochOperation::ToMicros | SparkTimeEpochOperation::ToMillis => {
                DataType::Int64
            }
            SparkTimeEpochOperation::ToSeconds => DataType::Decimal128(14, 6),
        })
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::datatypes::DataType;
        if args.args.len() != 1 {
            return Err(DataFusionError::Execution(format!(
                "{} expects one argument, got {}",
                self.name(),
                args.args.len()
            )));
        }
        let argument_type = args.args[0].data_type();
        let input_is_time = matches!(
            argument_type,
            DataType::Null | DataType::Time32(_) | DataType::Time64(_)
        );
        let input_is_integer = matches!(
            argument_type,
            DataType::Null
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
        );
        let input_is_numeric = input_is_integer
            || matches!(
                argument_type,
                DataType::Float16
                    | DataType::Float32
                    | DataType::Float64
                    | DataType::Decimal32(_, _)
                    | DataType::Decimal64(_, _)
                    | DataType::Decimal128(_, _)
                    | DataType::Decimal256(_, _)
            );
        let valid_type = match self.operation {
            SparkTimeEpochOperation::FromMicros | SparkTimeEpochOperation::FromMillis => {
                input_is_integer
            }
            SparkTimeEpochOperation::FromSeconds => input_is_numeric,
            SparkTimeEpochOperation::ToMicros
            | SparkTimeEpochOperation::ToMillis
            | SparkTimeEpochOperation::ToSeconds => input_is_time,
        };
        if !valid_type {
            return Err(DataFusionError::Plan(format!(
                "{} received incompatible input type {argument_type}",
                self.name()
            )));
        }

        let operation = self.operation;
        invoke_rowwise(
            args,
            false,
            |_, _| Ok(()),
            move |row_args| {
                let value = match &row_args.args[0] {
                    ColumnarValue::Scalar(value) => value,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise TIME epoch conversion received an array".into(),
                        ));
                    }
                };
                if value.is_null() {
                    return datafusion::common::ScalarValue::try_from(row_args.return_type())
                        .map(ColumnarValue::Scalar);
                }
                use datafusion::common::ScalarValue;
                let result = match operation {
                    SparkTimeEpochOperation::FromMicros => {
                        let micros = scalar_to_i64(value)?;
                        if !(0..86_400_000_000).contains(&micros) {
                            return Err(DataFusionError::Execution(
                                "time_from_micros value must be within one day".into(),
                            ));
                        }
                        ScalarValue::Time64Microsecond(Some(micros))
                    }
                    SparkTimeEpochOperation::FromMillis => {
                        let millis = scalar_to_i64(value)?;
                        if !(0..86_400_000).contains(&millis) {
                            return Err(DataFusionError::Execution(
                                "time_from_millis value must be within one day".into(),
                            ));
                        }
                        ScalarValue::Time64Microsecond(Some(millis * 1_000))
                    }
                    SparkTimeEpochOperation::FromSeconds => {
                        let micros = match value {
                            ScalarValue::Decimal32(Some(value), _, scale) => {
                                let nanos = decimal_seconds_to_nanos(&value.to_string(), *scale)?;
                                validate_time_nanos(nanos)? / 1_000
                            }
                            ScalarValue::Decimal64(Some(value), _, scale) => {
                                let nanos = decimal_seconds_to_nanos(&value.to_string(), *scale)?;
                                validate_time_nanos(nanos)? / 1_000
                            }
                            ScalarValue::Decimal128(Some(value), _, scale) => {
                                let nanos = decimal_seconds_to_nanos(&value.to_string(), *scale)?;
                                validate_time_nanos(nanos)? / 1_000
                            }
                            ScalarValue::Decimal256(Some(value), _, scale) => {
                                let nanos = decimal_seconds_to_nanos(&value.to_string(), *scale)?;
                                validate_time_nanos(nanos)? / 1_000
                            }
                            _ => {
                                let seconds = scalar_to_f64(value)?;
                                if !seconds.is_finite() || !(0.0..86_400.0).contains(&seconds) {
                                    return Err(DataFusionError::Execution(
                                        "time_from_seconds value must be within one day".into(),
                                    ));
                                }
                                (seconds * 1_000_000.0).trunc() as i64
                            }
                        };
                        ScalarValue::Time64Microsecond(Some(micros))
                    }
                    SparkTimeEpochOperation::ToMicros
                    | SparkTimeEpochOperation::ToMillis
                    | SparkTimeEpochOperation::ToSeconds => {
                        let micros = scalar_time_to_micros(value)?;
                        match operation {
                            SparkTimeEpochOperation::ToMicros => ScalarValue::Int64(Some(micros)),
                            SparkTimeEpochOperation::ToMillis => {
                                ScalarValue::Int64(Some(micros / 1_000))
                            }
                            SparkTimeEpochOperation::ToSeconds => {
                                ScalarValue::Decimal128(Some(micros as i128), 14, 6)
                            }
                            _ => unreachable!(),
                        }
                    }
                };
                Ok(ColumnarValue::Scalar(result))
            },
        )
    }
}

fn validate_time_nanos(nanos: i64) -> datafusion::common::Result<i64> {
    if !(0..86_400_000_000_000).contains(&nanos) {
        return Err(DataFusionError::Execution(
            "time_from_seconds value must be within one day".into(),
        ));
    }
    Ok(nanos)
}

/// Preserve the exact Spark decimal path for `time_from_seconds`: Spark scales a
/// DECIMAL by nanoseconds per second and requires an integral nanosecond result.
/// The TIME(6) result then drops any remaining sub-microsecond fraction.
fn decimal_seconds_to_nanos(raw: &str, scale: i8) -> datafusion::common::Result<i64> {
    let overflow = || DataFusionError::Execution("time_from_seconds overflow".into());
    let negative = raw.starts_with('-');
    let digits = raw.trim_start_matches(['-', '+']);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(DataFusionError::Execution(
            "time_from_seconds received an invalid decimal value".into(),
        ));
    }
    if digits.bytes().all(|byte| byte == b'0') {
        return Ok(0);
    }

    let shift = 9_i16 - i16::from(scale);
    let scaled_digits = if shift >= 0 {
        let mut scaled = String::with_capacity(digits.len() + shift as usize);
        scaled.push_str(digits);
        scaled.extend(std::iter::repeat_n('0', shift as usize));
        scaled
    } else {
        let drop_digits = (-shift) as usize;
        if drop_digits >= digits.len()
            || digits[digits.len() - drop_digits..]
                .bytes()
                .any(|byte| byte != b'0')
        {
            return Err(DataFusionError::Execution(
                "time_from_seconds decimal has sub-nanosecond precision".into(),
            ));
        }
        digits[..digits.len() - drop_digits].to_string()
    };
    let signed = if negative {
        format!("-{scaled_digits}")
    } else {
        scaled_digits
    };
    signed.parse::<i64>().map_err(|_| overflow())
}

fn scalar_time_to_micros(
    value: &datafusion::common::ScalarValue,
) -> datafusion::common::Result<i64> {
    use datafusion::common::ScalarValue;
    let micros = match value {
        ScalarValue::Time32Second(Some(value)) => *value as i64 * 1_000_000,
        ScalarValue::Time32Millisecond(Some(value)) => *value as i64 * 1_000,
        ScalarValue::Time64Microsecond(Some(value)) => *value,
        ScalarValue::Time64Nanosecond(Some(value)) => value.div_euclid(1_000),
        _ => {
            return Err(DataFusionError::Execution(format!(
                "expected a non-null TIME value, got {}",
                value.data_type()
            )));
        }
    };
    if !(0..86_400_000_000).contains(&micros) {
        return Err(DataFusionError::Execution(
            "TIME value must be within one day".into(),
        ));
    }
    Ok(micros)
}

impl DateFromUnixDateFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(1)],
                Volatility::Immutable,
            ),
        }
    }
}

impl MakeYearMonthIntervalFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Nullary,
                    datafusion::logical_expr::TypeSignature::Any(1),
                    datafusion::logical_expr::TypeSignature::Any(2),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl TryMakeIntervalFunction {
    fn new() -> Self {
        Self {
            signature: datafusion_spark::function::datetime::make_interval::SparkMakeInterval::new(
            )
            .signature()
            .clone(),
        }
    }
}

impl ScalarUDFImpl for TryMakeIntervalFunction {
    fn name(&self) -> &str {
        "try_make_interval"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        datafusion_spark::function::datetime::make_interval::SparkMakeInterval::new()
            .return_type(argument_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        datafusion_spark::function::datetime::make_interval::SparkMakeInterval::new()
            .invoke_with_args(args)
    }
}

impl ScalarUDFImpl for MakeYearMonthIntervalFunction {
    fn name(&self) -> &str {
        "make_ym_interval"
    }

    // Null-intolerant: NULL only from a NULL argument (overflow errors).
    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        let types: Vec<_> = args.arg_fields.iter().map(|f| f.data_type().clone()).collect();
        let nullable = args.arg_fields.iter().any(|f| f.is_nullable());
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.name(),
            self.return_type(&types)?,
            nullable,
        )))
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        if argument_types.len() > 2 || argument_types.iter().any(|t| !t.is_integer()) {
            return Err(DataFusionError::Plan(
                "make_ym_interval expects optional integer years and months".into(),
            ));
        }
        Ok(datafusion::arrow::datatypes::DataType::Interval(
            datafusion::arrow::datatypes::IntervalUnit::YearMonth,
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, Int64Array};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;

        if args.args.len() > 2 {
            return Err(DataFusionError::Plan(
                "make_ym_interval expects at most two arguments".into(),
            ));
        }
        if args.args.is_empty() {
            return Ok(ColumnarValue::Scalar(ScalarValue::IntervalYearMonth(Some(
                0,
            ))));
        }
        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let years = cast(&args.args[0].to_array(args.number_rows)?, &DataType::Int64)?;
        let years = years
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| DataFusionError::Internal("years cast returned wrong type".into()))?;
        let months = if let Some(months) = args.args.get(1) {
            let array = cast(&months.to_array(args.number_rows)?, &DataType::Int64)?;
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| DataFusionError::Internal("months cast returned wrong type".into()))?
                .clone()
        } else {
            Int64Array::from(vec![Some(0); args.number_rows])
        };
        let ansi_enabled = args.config_options.execution.enable_ansi_mode;
        let mut output = Vec::with_capacity(args.number_rows);
        for row in 0..args.number_rows {
            if years.is_null(row) || months.is_null(row) {
                output.push(ScalarValue::IntervalYearMonth(None));
                continue;
            }
            let total_months = years
                .value(row)
                .checked_mul(12)
                .and_then(|years| years.checked_add(months.value(row)));
            let Some(total_months) = total_months.and_then(|months| i32::try_from(months).ok())
            else {
                if ansi_enabled {
                    return Err(DataFusionError::Execution(
                        "[INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION] Integer overflow while operating with intervals. Try devising appropriate values for the interval parameters. SQLSTATE: 22015"
                            .into(),
                    ));
                }
                output.push(ScalarValue::IntervalYearMonth(None));
                continue;
            };
            output.push(ScalarValue::IntervalYearMonth(Some(total_months)));
        }
        let output = ScalarValue::iter_to_array(output)?;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

impl TimeBucketFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(2),
                    datafusion::logical_expr::TypeSignature::Any(3),
                ],
                Volatility::Immutable,
            ),
            timezone: None,
        }
    }
}

fn time_bucket_timestamp_parts(
    value: &datafusion::common::ScalarValue,
) -> Result<
    Option<(
        i128,
        datafusion::arrow::datatypes::TimeUnit,
        Option<Arc<str>>,
    )>,
> {
    use datafusion::arrow::datatypes::TimeUnit;
    use datafusion::common::ScalarValue;
    let parts = match value {
        ScalarValue::TimestampSecond(Some(value), timezone) => (
            *value as i128 * 1_000_000_000,
            TimeUnit::Second,
            timezone.clone(),
        ),
        ScalarValue::TimestampMillisecond(Some(value), timezone) => (
            *value as i128 * 1_000_000,
            TimeUnit::Millisecond,
            timezone.clone(),
        ),
        ScalarValue::TimestampMicrosecond(Some(value), timezone) => (
            *value as i128 * 1_000,
            TimeUnit::Microsecond,
            timezone.clone(),
        ),
        ScalarValue::TimestampNanosecond(Some(value), timezone) => {
            (*value as i128, TimeUnit::Nanosecond, timezone.clone())
        }
        ScalarValue::TimestampSecond(None, _)
        | ScalarValue::TimestampMillisecond(None, _)
        | ScalarValue::TimestampMicrosecond(None, _)
        | ScalarValue::TimestampNanosecond(None, _) => return Ok(None),
        _ => {
            return Err(DataFusionError::Execution(
                "time_bucket expects a TIMESTAMP or TIMESTAMP_NTZ value".into(),
            ));
        }
    };
    Ok(Some(parts))
}

fn time_bucket_timestamp_from_nanos(
    nanos: i128,
    unit: datafusion::arrow::datatypes::TimeUnit,
    timezone: Option<Arc<str>>,
) -> Result<datafusion::common::ScalarValue> {
    use datafusion::common::ScalarValue;
    let (divisor, build): (i128, fn(i64, Option<Arc<str>>) -> ScalarValue) = match unit {
        datafusion::arrow::datatypes::TimeUnit::Second => (1_000_000_000, |value, timezone| {
            ScalarValue::TimestampSecond(Some(value), timezone)
        }),
        datafusion::arrow::datatypes::TimeUnit::Millisecond => (1_000_000, |value, timezone| {
            ScalarValue::TimestampMillisecond(Some(value), timezone)
        }),
        datafusion::arrow::datatypes::TimeUnit::Microsecond => (1_000, |value, timezone| {
            ScalarValue::TimestampMicrosecond(Some(value), timezone)
        }),
        datafusion::arrow::datatypes::TimeUnit::Nanosecond => (1, |value, timezone| {
            ScalarValue::TimestampNanosecond(Some(value), timezone)
        }),
    };
    let value = nanos.div_euclid(divisor);
    let value = i64::try_from(value).map_err(|_| {
        DataFusionError::Execution("time_bucket result is outside timestamp range".into())
    })?;
    Ok(build(value, timezone))
}

fn time_bucket_local_nanos(
    value: &datafusion::common::ScalarValue,
    timezone: &str,
) -> Result<i128> {
    use chrono::Timelike;
    let local = scalar_to_local_datetime(value, timezone)?;
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
        .ok_or_else(|| DataFusionError::Internal("could not create timestamp epoch".into()))?;
    let days = local.date().signed_duration_since(epoch).num_days();
    let time_nanos = i128::from(local.num_seconds_from_midnight()) * 1_000_000_000
        + i128::from(local.nanosecond());
    Ok(i128::from(days) * 86_400_000_000_000 + time_nanos)
}

fn time_bucket_local_from_nanos(nanos: i128, timezone: Option<&str>) -> Result<i128> {
    let local = time_bucket_local_datetime_from_nanos(nanos)?;
    time_bucket_local_datetime_to_epoch_nanos(local, timezone)
}

fn time_bucket_local_datetime_from_nanos(nanos: i128) -> Result<chrono::NaiveDateTime> {
    let nanos_per_day = 86_400_000_000_000_i128;
    let days = i64::try_from(nanos.div_euclid(nanos_per_day)).map_err(|_| {
        DataFusionError::Execution("time_bucket local date is outside supported range".into())
    })?;
    let remainder = nanos.rem_euclid(nanos_per_day);
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
        .ok_or_else(|| DataFusionError::Internal("could not create timestamp epoch".into()))?;
    let day_delta = chrono::TimeDelta::try_days(days).ok_or_else(|| {
        DataFusionError::Execution("time_bucket day offset is outside range".into())
    })?;
    let date = epoch
        .checked_add_signed(day_delta)
        .ok_or_else(|| DataFusionError::Execution("time_bucket result is outside range".into()))?;
    let seconds = remainder / 1_000_000_000;
    let nanos = (remainder % 1_000_000_000) as u32;
    date.and_hms_nano_opt(
        (seconds / 3_600) as u32,
        ((seconds % 3_600) / 60) as u32,
        (seconds % 60) as u32,
        nanos,
    )
    .ok_or_else(|| DataFusionError::Execution("invalid local time_bucket boundary".into()))
}

fn time_bucket_local_datetime_to_epoch_nanos(
    local: chrono::NaiveDateTime,
    timezone: Option<&str>,
) -> Result<i128> {
    use chrono::TimeZone;
    let Some(timezone) = timezone else {
        let timestamp = local.and_utc();
        return Ok(i128::from(timestamp.timestamp()) * 1_000_000_000
            + i128::from(timestamp.timestamp_subsec_nanos()));
    };
    if let Some(offset) = parse_fixed_offset(timezone) {
        let timestamp = offset
            .from_local_datetime(&local)
            .single()
            .ok_or_else(|| DataFusionError::Execution("invalid timezone offset".into()))?;
        return Ok(i128::from(timestamp.timestamp()) * 1_000_000_000
            + i128::from(timestamp.timestamp_subsec_nanos()));
    }
    let timezone_id = timezone
        .parse::<chrono_tz::Tz>()
        .map_err(|_| DataFusionError::Plan(format!("invalid timezone identifier: {timezone}")))?;
    let timestamp = match timezone_id.from_local_datetime(&local) {
        chrono::LocalResult::Single(timestamp) => timestamp,
        chrono::LocalResult::Ambiguous(first, _) => first,
        chrono::LocalResult::None => {
            return Err(DataFusionError::Execution(
                "time_bucket boundary falls in a daylight-saving gap".into(),
            ));
        }
    };
    Ok(i128::from(timestamp.timestamp()) * 1_000_000_000
        + i128::from(timestamp.timestamp_subsec_nanos()))
}

fn time_bucket_add_months(
    origin: chrono::NaiveDateTime,
    months: i64,
) -> Result<chrono::NaiveDateTime> {
    use chrono::{Datelike, Timelike};
    let source_month = i64::from(origin.year()) * 12 + i64::from(origin.month0());
    let target_month = source_month
        .checked_add(months)
        .ok_or_else(|| DataFusionError::Execution("time_bucket month offset overflow".into()))?;
    let year = i32::try_from(target_month.div_euclid(12)).map_err(|_| {
        DataFusionError::Execution("time_bucket year is outside timestamp range".into())
    })?;
    let month = u32::try_from(target_month.rem_euclid(12) + 1).unwrap_or(1);
    let day = origin.day().min(
        chrono::NaiveDate::from_ymd_opt(year, month, 1)
            .and_then(|date| {
                date.with_month(month + 1)
                    .or_else(|| chrono::NaiveDate::from_ymd_opt(year + 1, 1, 1))
            })
            .and_then(|next_month| next_month.pred_opt())
            .map(|date| date.day())
            .ok_or_else(|| DataFusionError::Execution("invalid time_bucket month".into()))?,
    );
    chrono::NaiveDate::from_ymd_opt(year, month, day)
        .and_then(|date| {
            date.and_hms_nano_opt(
                origin.hour(),
                origin.minute(),
                origin.second(),
                origin.nanosecond(),
            )
        })
        .ok_or_else(|| DataFusionError::Execution("invalid time_bucket month boundary".into()))
}

impl ScalarUDFImpl for TimeBucketFunction {
    fn name(&self) -> &str {
        "time_bucket"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::DataType;
        if argument_types.len() != 2 && argument_types.len() != 3 {
            return Err(DataFusionError::Plan(
                "time_bucket expects bucket size, timestamp, and optional origin".into(),
            ));
        }
        // Untyped NULL bucket or ts: Spark returns a NULL TIMESTAMP.
        if argument_types[..2].contains(&DataType::Null) {
            return Ok(match &argument_types[1] {
                DataType::Timestamp(..) => argument_types[1].clone(),
                _ => DataType::Timestamp(
                    datafusion::arrow::datatypes::TimeUnit::Microsecond,
                    Some(self.timezone.clone().unwrap_or_else(|| Arc::from("UTC"))),
                ),
            });
        }
        if !matches!(argument_types[0], DataType::Interval(_)) {
            return Err(DataFusionError::Plan(
                "time_bucket bucketSize must be an interval".into(),
            ));
        }
        let DataType::Timestamp(_, _) = argument_types[1] else {
            return Err(DataFusionError::Plan(
                "time_bucket ts must be a TIMESTAMP or TIMESTAMP_NTZ".into(),
            ));
        };
        if argument_types.len() == 3 && argument_types[2] != argument_types[1] {
            return Err(DataFusionError::Plan(
                "time_bucket origin must have the same timestamp type as ts".into(),
            ));
        }
        Ok(argument_types[1].clone())
    }

    fn with_updated_config(
        &self,
        config: &datafusion::common::config::ConfigOptions,
    ) -> Option<ScalarUDF> {
        let mut updated = Self::new();
        updated.timezone = config
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| Arc::from(timezone.as_str()));
        Some(ScalarUDF::new_from_impl(updated))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;

        if args.args.len() != 2 && args.args.len() != 3 {
            return Err(DataFusionError::Plan(
                "time_bucket expects bucket size, timestamp, and optional origin".into(),
            ));
        }
        if args.args[..2]
            .iter()
            .any(|arg| arg.data_type() == DataType::Null)
        {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from(
                args.return_field.data_type(),
            )?));
        }
        let ColumnarValue::Scalar(bucket) = &args.args[0] else {
            return Err(DataFusionError::Plan(
                "time_bucket bucketSize must be foldable".into(),
            ));
        };
        let timestamp_type = args.args[1].data_type();
        let DataType::Timestamp(unit, timezone) = &timestamp_type else {
            return Err(DataFusionError::Plan(
                "time_bucket ts must be a TIMESTAMP or TIMESTAMP_NTZ".into(),
            ));
        };
        let unit = *unit;
        let timezone = timezone.clone();
        let origin = if let Some(origin) = args.args.get(2) {
            let ColumnarValue::Scalar(origin) = origin else {
                return Err(DataFusionError::Plan(
                    "time_bucket origin must be foldable".into(),
                ));
            };
            Some(origin.clone())
        } else {
            None
        };
        let mut months = 0_i64;
        let mut days = 0_i64;
        let mut nanos = 0_i128;
        match bucket {
            ScalarValue::IntervalYearMonth(Some(value)) => months = i64::from(*value),
            ScalarValue::IntervalDayTime(Some(value)) => {
                days = i64::from(value.days);
                nanos = i128::from(value.milliseconds) * 1_000_000;
            }
            ScalarValue::IntervalMonthDayNano(Some(value)) => {
                months = i64::from(value.months);
                days = i64::from(value.days);
                nanos = i128::from(value.nanoseconds);
            }
            ScalarValue::IntervalYearMonth(None)
            | ScalarValue::IntervalDayTime(None)
            | ScalarValue::IntervalMonthDayNano(None) => {
                let null = ScalarValue::try_from(&timestamp_type)?;
                let output = vec![null; args.number_rows];
                let output = ScalarValue::iter_to_array(output)?;
                return if args
                    .args
                    .iter()
                    .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
                {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        &output, 0,
                    )?))
                } else {
                    Ok(ColumnarValue::Array(output))
                };
            }
            _ => {
                return Err(DataFusionError::Plan(
                    "time_bucket bucketSize must be a year-month or day-time interval".into(),
                ));
            }
        }
        if (months > 0 && (days != 0 || nanos != 0))
            || (months < 0)
            || (months == 0 && days as i128 * 86_400_000_000_000 + nanos <= 0)
        {
            return Err(DataFusionError::Plan(
                "time_bucket bucketSize must be a positive interval".into(),
            ));
        }
        let default_origin = if let Some(origin) = origin {
            origin
        } else if timezone.is_some() {
            let epoch_nanos =
                time_bucket_local_from_nanos(0, self.timezone.as_deref().or(Some("UTC")))?;
            time_bucket_timestamp_from_nanos(epoch_nanos, unit, timezone.clone())?
        } else {
            time_bucket_timestamp_from_nanos(0, unit, timezone.clone())?
        };
        let default_origin_parts = time_bucket_timestamp_parts(&default_origin)?;
        let Some((origin_epoch, _, _)) = default_origin_parts else {
            let null = ScalarValue::try_from(&timestamp_type)?;
            let output = ScalarValue::iter_to_array(vec![null; args.number_rows])?;
            return if args
                .args
                .iter()
                .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
            {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &output, 0,
                )?))
            } else {
                Ok(ColumnarValue::Array(output))
            };
        };
        let origin_epoch = Some(origin_epoch);
        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let timestamps = args.args[1].to_array(args.number_rows)?;
        let interval_nanos = days as i128 * 86_400_000_000_000 + nanos;
        let timezone_name = self.timezone.as_deref().unwrap_or("UTC");
        let mut output = Vec::with_capacity(args.number_rows);
        for row in 0..args.number_rows {
            let value = ScalarValue::try_from_array(&timestamps, row)?;
            let Some((timestamp_epoch, timestamp_unit, timestamp_timezone)) =
                time_bucket_timestamp_parts(&value)?
            else {
                output.push(ScalarValue::try_from(&timestamp_type)?);
                continue;
            };
            let Some(origin_epoch) = origin_epoch else {
                output.push(ScalarValue::try_from(&timestamp_type)?);
                continue;
            };
            let bucket_epoch = if months > 0 {
                let local_ts = scalar_to_local_datetime(&value, timezone_name)?;
                let origin = match if args.args.len() == 3 {
                    match &args.args[2] {
                        ColumnarValue::Scalar(value) => value,
                        ColumnarValue::Array(_) => unreachable!(),
                    }
                } else {
                    &default_origin
                } {
                    value => scalar_to_local_datetime(value, timezone_name)?,
                };
                use chrono::Datelike;
                let month_delta = (i64::from(local_ts.year()) - i64::from(origin.year())) * 12
                    + i64::from(local_ts.month0())
                    - i64::from(origin.month0());
                let mut bucket_index = month_delta.div_euclid(months);
                let mut boundary = time_bucket_add_months(origin, bucket_index * months)?;
                if boundary > local_ts {
                    bucket_index -= 1;
                    boundary = time_bucket_add_months(origin, bucket_index * months)?;
                }
                time_bucket_local_datetime_to_epoch_nanos(
                    boundary,
                    timestamp_timezone.as_deref().map(|_| timezone_name),
                )?
            } else if days != 0 {
                let timestamp_local = time_bucket_local_nanos(&value, timezone_name)?;
                let origin_value = if args.args.len() == 3 {
                    match &args.args[2] {
                        ColumnarValue::Scalar(value) => value,
                        ColumnarValue::Array(_) => unreachable!(),
                    }
                } else {
                    &default_origin
                };
                let origin_local = time_bucket_local_nanos(origin_value, timezone_name)?;
                let bucket_index = (timestamp_local - origin_local).div_euclid(interval_nanos);
                let result_local = origin_local + bucket_index * interval_nanos;
                time_bucket_local_from_nanos(
                    result_local,
                    timestamp_timezone.as_deref().map(|_| timezone_name),
                )?
            } else {
                let index = (timestamp_epoch - origin_epoch).div_euclid(interval_nanos);
                origin_epoch + index * interval_nanos
            };
            output.push(time_bucket_timestamp_from_nanos(
                bucket_epoch,
                timestamp_unit,
                timestamp_timezone,
            )?);
        }
        let output = ScalarValue::iter_to_array(output)?;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

impl ScalarUDFImpl for DateFromUnixDateFunction {
    fn name(&self) -> &str {
        "date_from_unix_date"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        Ok(datafusion::arrow::datatypes::DataType::Date32)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::datatypes::DataType;
        if args.args.len() != 1 {
            return Err(DataFusionError::Execution(format!(
                "date_from_unix_date expects one argument, got {}",
                args.args.len()
            )));
        }
        if !matches!(
            args.args[0].data_type(),
            DataType::Null
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
        ) {
            return Err(DataFusionError::Plan(format!(
                "date_from_unix_date expects an integer, got {}",
                args.args[0].data_type()
            )));
        }
        invoke_rowwise(
            args,
            false,
            |_, _| Ok(()),
            |row_args| {
                let value = match &row_args.args[0] {
                    ColumnarValue::Scalar(value) => value,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise date_from_unix_date received an array".into(),
                        ));
                    }
                };
                if value.is_null() {
                    return datafusion::common::ScalarValue::try_from(row_args.return_type())
                        .map(ColumnarValue::Scalar);
                }
                let days = scalar_to_i32(value)?;
                Ok(ColumnarValue::Scalar(
                    datafusion::common::ScalarValue::Date32(Some(days)),
                ))
            },
        )
    }
}

impl SparkDateTimeConstructor {
    fn new(kind: SparkDateTimeConstructorKind) -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
            kind,
        }
    }
}

impl ScalarUDFImpl for SparkDateTimeConstructor {
    fn name(&self) -> &str {
        match self.kind {
            SparkDateTimeConstructorKind::Date => "make_date",
            SparkDateTimeConstructorKind::Time => "make_time",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::{DataType, TimeUnit};
        Ok(match self.kind {
            SparkDateTimeConstructorKind::Date => DataType::Date32,
            SparkDateTimeConstructorKind::Time => DataType::Time64(TimeUnit::Microsecond),
        })
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        use datafusion::arrow::datatypes::DataType;
        if args.args.len() != 3 {
            return Err(DataFusionError::Execution(format!(
                "{} expects three arguments, got {}",
                self.name(),
                args.args.len()
            )));
        }
        let integer_type = |data_type: &DataType| {
            matches!(
                data_type,
                DataType::Null
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
            )
        };
        let valid_types = match self.kind {
            SparkDateTimeConstructorKind::Date => args
                .args
                .iter()
                .all(|argument| integer_type(&argument.data_type())),
            SparkDateTimeConstructorKind::Time => {
                integer_type(&args.args[0].data_type())
                    && integer_type(&args.args[1].data_type())
                    && matches!(
                        args.args[2].data_type(),
                        DataType::Null
                            | DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Float16
                            | DataType::Float32
                            | DataType::Float64
                            | DataType::Decimal32(_, _)
                            | DataType::Decimal64(_, _)
                            | DataType::Decimal128(_, _)
                            | DataType::Decimal256(_, _)
                    )
            }
        };
        if !valid_types {
            return Err(DataFusionError::Plan(format!(
                "{} received incompatible field types",
                self.name()
            )));
        }

        let kind = self.kind;
        let ansi_enabled = args.config_options.execution.enable_ansi_mode;
        let null_on_error = kind == SparkDateTimeConstructorKind::Date && !ansi_enabled;
        invoke_rowwise(
            args,
            null_on_error,
            |_, _| Ok(()),
            move |row_args| {
                let values = row_args
                    .args
                    .iter()
                    .map(|value| match value {
                        ColumnarValue::Scalar(value) => Ok(value.clone()),
                        ColumnarValue::Array(_) => Err(DataFusionError::Internal(
                            "row-wise date/time constructor received an array".into(),
                        )),
                    })
                    .collect::<datafusion::common::Result<Vec<_>>>()?;
                use datafusion::common::ScalarValue;
                if values.iter().any(ScalarValue::is_null) {
                    return ScalarValue::try_from(row_args.return_type())
                        .map(ColumnarValue::Scalar);
                }
                let result = match kind {
                    SparkDateTimeConstructorKind::Date => {
                        let year = scalar_to_i32(&values[0])?;
                        let month = scalar_to_i32(&values[1])?;
                        let day = scalar_to_i32(&values[2])?;
                        if !(1..=9999).contains(&year) {
                            return Err(DataFusionError::Execution(
                                "make_date year must be between 1 and 9999".into(),
                            ));
                        }
                        if let Some(message) = spark_datetime_format::field_out_of_bounds(
                            i64::from(year),
                            i64::from(month),
                            i64::from(day),
                            None,
                        ) {
                            return Err(DataFusionError::Execution(message));
                        }
                        let date = chrono::NaiveDate::from_ymd_opt(year, month as u32, day as u32)
                            .ok_or_else(|| {
                                DataFusionError::Execution("invalid date fields".into())
                            })?;
                        let epoch =
                            chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid epoch date");
                        let days = date.signed_duration_since(epoch).num_days();
                        let days = i32::try_from(days).map_err(|_| {
                            DataFusionError::Execution("date is outside Arrow Date32 range".into())
                        })?;
                        ScalarValue::Date32(Some(days))
                    }
                    SparkDateTimeConstructorKind::Time => {
                        let hour = scalar_to_i32(&values[0])?;
                        let minute = scalar_to_i32(&values[1])?;
                        let second = scalar_to_f64(&values[2])?;
                        if !(0..=23).contains(&hour)
                            || !(0..=59).contains(&minute)
                            || !second.is_finite()
                            || !(0.0..60.0).contains(&second)
                        {
                            return Err(DataFusionError::Execution("invalid time fields".into()));
                        }
                        let micros = (second * 1_000_000.0).trunc() as i64;
                        let total_micros =
                            (hour as i64 * 3600 + minute as i64 * 60) * 1_000_000 + micros;
                        ScalarValue::Time64Microsecond(Some(total_micros))
                    }
                };
                Ok(ColumnarValue::Scalar(result))
            },
        )
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct MakeTimestampNtzFunction {
    signature: Signature,
    tolerant: bool,
}

impl MakeTimestampNtzFunction {
    fn new(tolerant: bool) -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(2),
                    datafusion::logical_expr::TypeSignature::Any(6),
                ],
                Volatility::Immutable,
            ),
            tolerant,
        }
    }
}

impl ScalarUDFImpl for MakeTimestampNtzFunction {
    fn name(&self) -> &str {
        if self.tolerant {
            "try_make_timestamp_ntz"
        } else {
            "make_timestamp_ntz"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        Ok(datafusion::arrow::datatypes::DataType::Timestamp(
            datafusion::arrow::datatypes::TimeUnit::Microsecond,
            None,
        ))
    }

    fn with_updated_config(
        &self,
        _config: &datafusion::config::ConfigOptions,
    ) -> Option<ScalarUDF> {
        Some(ScalarUDF::new_from_impl(Self::new(self.tolerant)))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if !matches!(args.args.len(), 2 | 6) {
            return Err(DataFusionError::Execution(format!(
                "{} expects either two or six arguments, got {}",
                self.name(),
                args.args.len()
            )));
        }
        use datafusion::arrow::datatypes::DataType;
        let valid_input_types = if args.args.len() == 2 {
            matches!(
                args.args[0].data_type(),
                DataType::Null | DataType::Date32 | DataType::Date64
            ) && matches!(
                args.args[1].data_type(),
                DataType::Null | DataType::Time32(_) | DataType::Time64(_)
            )
        } else {
            args.args[..5].iter().all(|argument| {
                matches!(
                    argument.data_type(),
                    DataType::Null
                        | DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                )
            }) && matches!(
                args.args[5].data_type(),
                DataType::Null
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Float16
                    | DataType::Float32
                    | DataType::Float64
                    | DataType::Decimal32(_, _)
                    | DataType::Decimal64(_, _)
                    | DataType::Decimal128(_, _)
                    | DataType::Decimal256(_, _)
            )
        };
        if !valid_input_types {
            return Err(DataFusionError::Plan(format!(
                "{} received incompatible field types",
                self.name()
            )));
        }
        let ansi_enabled = args.config_options.execution.enable_ansi_mode;
        invoke_rowwise(
            args,
            self.tolerant || !ansi_enabled,
            |_, _| Ok(()),
            |row_args| {
                let values = row_args
                    .args
                    .iter()
                    .map(|value| match value {
                        ColumnarValue::Scalar(value) => Ok(value.clone()),
                        ColumnarValue::Array(_) => Err(DataFusionError::Internal(
                            "row-wise timestamp constructor received an array".into(),
                        )),
                    })
                    .collect::<datafusion::common::Result<Vec<_>>>()?;
                make_timestamp_ntz_scalar(&values).map(ColumnarValue::Scalar)
            },
        )
    }
}

fn make_timestamp_ntz_scalar(
    values: &[datafusion::common::ScalarValue],
) -> datafusion::common::Result<datafusion::common::ScalarValue> {
    use chrono::{NaiveDate, NaiveTime};
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    use datafusion::common::ScalarValue;

    let result_type = DataType::Timestamp(TimeUnit::Microsecond, None);
    if values.iter().any(ScalarValue::is_null) {
        return ScalarValue::try_from(&result_type);
    }
    let datetime = if values.len() == 1 {
        let date = match &values[0] {
            ScalarValue::Date32(Some(days)) => chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
                .and_then(|epoch| epoch.checked_add_signed(chrono::TimeDelta::days(*days as i64))),
            ScalarValue::Date64(Some(millis)) => {
                let days = millis.div_euclid(86_400_000);
                chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
                    .and_then(|epoch| epoch.checked_add_signed(chrono::TimeDelta::days(days)))
            }
            value => {
                return Err(DataFusionError::Execution(format!(
                    "make_timestamp(date) requires a DATE argument, got {}",
                    value.data_type()
                )));
            }
        }
        .ok_or_else(|| DataFusionError::Execution("date is outside supported range".into()))?;
        date.and_hms_opt(0, 0, 0).expect("midnight is a valid time")
    } else if values.len() == 2 {
        let date = match &values[0] {
            ScalarValue::Date32(Some(days)) => chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
                .and_then(|epoch| epoch.checked_add_signed(chrono::TimeDelta::days(*days as i64))),
            ScalarValue::Date64(Some(millis)) => {
                let days = millis.div_euclid(86_400_000);
                chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
                    .and_then(|epoch| epoch.checked_add_signed(chrono::TimeDelta::days(days)))
            }
            value => {
                return Err(DataFusionError::Execution(format!(
                    "make_timestamp_ntz(date, time) requires a DATE first argument, got {}",
                    value.data_type()
                )));
            }
        }
        .ok_or_else(|| DataFusionError::Execution("date is outside supported range".into()))?;
        let time_nanos = match &values[1] {
            ScalarValue::Time64Nanosecond(Some(value)) => *value,
            ScalarValue::Time64Microsecond(Some(value)) => value.saturating_mul(1_000),
            ScalarValue::Time32Millisecond(Some(value)) => *value as i64 * 1_000_000,
            ScalarValue::Time32Second(Some(value)) => *value as i64 * 1_000_000_000,
            value => {
                return Err(DataFusionError::Execution(format!(
                    "make_timestamp_ntz(date, time) requires a TIME second argument, got {}",
                    value.data_type()
                )));
            }
        };
        if !(0..86_400_000_000_000).contains(&time_nanos) {
            return Err(DataFusionError::Execution("time is outside a day".into()));
        }
        let seconds = (time_nanos / 1_000_000_000) as u32;
        let nanos = (time_nanos % 1_000_000_000) as u32;
        let time = NaiveTime::from_num_seconds_from_midnight_opt(seconds, nanos)
            .ok_or_else(|| DataFusionError::Execution("invalid time value".into()))?;
        date.and_time(time)
    } else {
        let year = scalar_to_i32(&values[0])?;
        let month = scalar_to_i32(&values[1])?;
        let day = scalar_to_i32(&values[2])?;
        let hour = scalar_to_i32(&values[3])?;
        let minute = scalar_to_i32(&values[4])?;
        let seconds = scalar_to_f64(&values[5])?;
        if !(1..=9999).contains(&year) || !seconds.is_finite() || seconds.abs() > 1e9 {
            return Err(DataFusionError::Execution(
                "make_timestamp_ntz received an out-of-range field".into(),
            ));
        }
        // Spark's seconds are a DECIMAL(16, 6): rounded half up to micros.
        let total_micros = (seconds * 1_000_000.0).round() as i64;
        let (whole_seconds, micros) = (
            total_micros.div_euclid(1_000_000),
            total_micros.rem_euclid(1_000_000) as u32,
        );
        let checked_second = if whole_seconds == 60 && micros == 0 { 0 } else { whole_seconds };
        if let Some(message) = spark_datetime_format::field_out_of_bounds(
            i64::from(year),
            i64::from(month),
            i64::from(day),
            Some((i64::from(hour), i64::from(minute), checked_second)),
        ) {
            return Err(DataFusionError::Execution(message));
        }
        let date = NaiveDate::from_ymd_opt(year, month as u32, day as u32)
            .ok_or_else(|| DataFusionError::Execution("invalid calendar date".into()))?;
        let whole_seconds = whole_seconds as u32;
        if whole_seconds == 60 && micros > 0 {
            return Err(DataFusionError::Execution(
                "fractional leap second is not supported".into(),
            ));
        }
        let base_second = whole_seconds.min(59);
        let time = NaiveTime::from_hms_micro_opt(hour as u32, minute as u32, base_second, micros)
            .ok_or_else(|| DataFusionError::Execution("invalid time fields".into()))?;
        let mut datetime = date.and_time(time);
        if whole_seconds == 60 {
            datetime = datetime
                .checked_add_signed(chrono::TimeDelta::seconds(1))
                .ok_or_else(|| DataFusionError::Execution("timestamp out of range".into()))?;
        }
        datetime
    };
    Ok(ScalarValue::TimestampMicrosecond(
        Some(datetime.and_utc().timestamp_micros()),
        None,
    ))
}

fn scalar_to_i32(value: &datafusion::common::ScalarValue) -> datafusion::common::Result<i32> {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;
    match value.cast_to(&DataType::Int32)? {
        ScalarValue::Int32(Some(value)) => Ok(value),
        _ => Err(DataFusionError::Execution(
            "timestamp field must be a non-null integer".into(),
        )),
    }
}

fn scalar_to_f64(value: &datafusion::common::ScalarValue) -> datafusion::common::Result<f64> {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;
    match value.cast_to(&DataType::Float64)? {
        ScalarValue::Float64(Some(value)) => Ok(value),
        _ => Err(DataFusionError::Execution(
            "timestamp seconds must be a non-null number".into(),
        )),
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct MakeTimestampLtzFunction {
    signature: Signature,
    tolerant: bool,
    session_timezone: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum EpochTimestampUnit {
    Micros,
    Millis,
    Seconds,
    Nanos,
}

#[derive(Debug)]
struct EpochTimestampFunction {
    signature: Signature,
    unit: EpochTimestampUnit,
    session_timezone: Option<String>,
    nanos_enabled: Arc<AtomicBool>,
}

impl PartialEq for EpochTimestampFunction {
    fn eq(&self, other: &Self) -> bool {
        self.unit == other.unit
            && self.session_timezone == other.session_timezone
            && Arc::ptr_eq(&self.nanos_enabled, &other.nanos_enabled)
    }
}

impl Eq for EpochTimestampFunction {}

impl Hash for EpochTimestampFunction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.unit.hash(state);
        self.session_timezone.hash(state);
        (Arc::as_ptr(&self.nanos_enabled) as usize).hash(state);
    }
}

impl EpochTimestampFunction {
    fn new(
        unit: EpochTimestampUnit,
        session_timezone: Option<String>,
        nanos_enabled: Arc<AtomicBool>,
    ) -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(1)],
                Volatility::Immutable,
            ),
            unit,
            session_timezone,
            nanos_enabled,
        }
    }

    fn name_for(&self) -> &'static str {
        match self.unit {
            EpochTimestampUnit::Micros => "timestamp_micros",
            EpochTimestampUnit::Millis => "timestamp_millis",
            EpochTimestampUnit::Seconds => "timestamp_seconds",
            EpochTimestampUnit::Nanos => "timestamp_nanos",
        }
    }
}

impl ScalarUDFImpl for EpochTimestampFunction {
    fn name(&self) -> &str {
        self.name_for()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::{DataType, TimeUnit};
        if arg_types.len() != 1 || !epoch_timestamp_accepts_input(self.unit, &arg_types[0]) {
            let input = arg_types
                .first()
                .map(ToString::to_string)
                .unwrap_or_else(|| "no argument".into());
            return Err(DataFusionError::Plan(format!(
                "{} does not accept {input}",
                self.name()
            )));
        }
        Ok(DataType::Timestamp(
            if self.unit == EpochTimestampUnit::Nanos {
                TimeUnit::Nanosecond
            } else {
                TimeUnit::Microsecond
            },
            self.session_timezone.as_deref().map(Arc::from),
        ))
    }

    fn with_updated_config(&self, config: &datafusion::config::ConfigOptions) -> Option<ScalarUDF> {
        Some(ScalarUDF::new_from_impl(Self::new(
            self.unit,
            config
                .execution
                .time_zone
                .as_ref()
                .map(|timezone| timezone.as_str().to_owned()),
            Arc::clone(&self.nanos_enabled),
        )))
    }

    // Spark: NULL from a NULL integer only; fractional inputs may overflow
    // to NULL.
    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::FieldRef> {
        let types: Vec<_> = args.arg_fields.iter().map(|f| f.data_type().clone()).collect();
        let nullable = args
            .arg_fields
            .iter()
            .any(|f| f.is_nullable() || !f.data_type().is_integer());
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.name(),
            self.return_type(&types)?,
            nullable,
        )))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if args.args.len() != 1 {
            return Err(DataFusionError::Execution(format!(
                "{} expects one argument, got {}",
                self.name(),
                args.args.len()
            )));
        }
        let input_type = args.args[0].data_type();
        if !epoch_timestamp_accepts_input(self.unit, &input_type) {
            return Err(DataFusionError::Plan(format!(
                "{} does not accept {input_type}",
                self.name()
            )));
        }
        let unit = self.unit;
        let timezone = self.session_timezone.clone();
        invoke_rowwise(
            args,
            false,
            |_, _| Ok(()),
            move |row_args| {
                let value = match &row_args.args[0] {
                    ColumnarValue::Scalar(value) => value,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise epoch timestamp constructor received an array".into(),
                        ));
                    }
                };
                if value.is_null() {
                    return datafusion::common::ScalarValue::try_from(row_args.return_type())
                        .map(ColumnarValue::Scalar);
                }
                let result = match unit {
                    EpochTimestampUnit::Micros => {
                        let micros = scalar_to_i64(value)?;
                        datafusion::common::ScalarValue::TimestampMicrosecond(
                            Some(micros),
                            timezone.as_deref().map(Arc::from),
                        )
                    }
                    EpochTimestampUnit::Millis => {
                        let millis = scalar_to_i64(value)?;
                        let micros = millis.checked_mul(1_000).ok_or_else(|| {
                            DataFusionError::Execution("timestamp_millis overflow".into())
                        })?;
                        datafusion::common::ScalarValue::TimestampMicrosecond(
                            Some(micros),
                            timezone.as_deref().map(Arc::from),
                        )
                    }
                    EpochTimestampUnit::Seconds => {
                        let Some(micros) = timestamp_seconds_to_micros(value)? else {
                            return datafusion::common::ScalarValue::try_from(
                                row_args.return_type(),
                            )
                            .map(ColumnarValue::Scalar);
                        };
                        datafusion::common::ScalarValue::TimestampMicrosecond(
                            Some(micros),
                            timezone.as_deref().map(Arc::from),
                        )
                    }
                    EpochTimestampUnit::Nanos => {
                        let nanos = scalar_to_i64(value)?;
                        datafusion::common::ScalarValue::TimestampNanosecond(
                            Some(nanos),
                            timezone.as_deref().map(Arc::from),
                        )
                    }
                };
                Ok(ColumnarValue::Scalar(result))
            },
        )
    }
}

fn epoch_timestamp_accepts_input(
    unit: EpochTimestampUnit,
    input_type: &datafusion::arrow::datatypes::DataType,
) -> bool {
    use datafusion::arrow::datatypes::DataType;
    let integral = matches!(
        input_type,
        DataType::Null
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    );
    let decimal = matches!(
        input_type,
        DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
    );
    match unit {
        EpochTimestampUnit::Micros | EpochTimestampUnit::Millis => integral,
        EpochTimestampUnit::Nanos => integral || decimal,
        EpochTimestampUnit::Seconds => {
            integral
                || decimal
                || matches!(
                    input_type,
                    DataType::Float16 | DataType::Float32 | DataType::Float64
                )
        }
    }
}

fn scalar_to_i64(value: &datafusion::common::ScalarValue) -> datafusion::common::Result<i64> {
    use datafusion::common::ScalarValue;
    match value.cast_to(&datafusion::arrow::datatypes::DataType::Int64)? {
        ScalarValue::Int64(Some(value)) => Ok(value),
        _ => Err(DataFusionError::Execution(
            "timestamp epoch value must be a non-null integer".into(),
        )),
    }
}

/// Mirrors Spark's `SecondsToTimestamp`: integral values multiply exactly,
/// decimals retain their scale until microseconds are computed, and non-finite
/// floating point values become NULL.
fn timestamp_seconds_to_micros(
    value: &datafusion::common::ScalarValue,
) -> datafusion::common::Result<Option<i64>> {
    use datafusion::common::ScalarValue;
    let overflow = || DataFusionError::Execution("timestamp_seconds overflow".into());
    let micros = match value {
        ScalarValue::Int8(Some(value)) => i64::from(*value).checked_mul(1_000_000),
        ScalarValue::Int16(Some(value)) => i64::from(*value).checked_mul(1_000_000),
        ScalarValue::Int32(Some(value)) => i64::from(*value).checked_mul(1_000_000),
        ScalarValue::Int64(Some(value)) => value.checked_mul(1_000_000),
        ScalarValue::UInt8(Some(value)) => i64::from(*value).checked_mul(1_000_000),
        ScalarValue::UInt16(Some(value)) => i64::from(*value).checked_mul(1_000_000),
        ScalarValue::UInt32(Some(value)) => i64::from(*value).checked_mul(1_000_000),
        ScalarValue::UInt64(Some(value)) => i64::try_from(*value)
            .ok()
            .and_then(|value| value.checked_mul(1_000_000)),
        ScalarValue::Decimal32(Some(value), _, scale) => {
            return decimal_seconds_to_micros(&value.to_string(), *scale).map(Some);
        }
        ScalarValue::Decimal64(Some(value), _, scale) => {
            return decimal_seconds_to_micros(&value.to_string(), *scale).map(Some);
        }
        ScalarValue::Decimal128(Some(value), _, scale) => {
            return decimal_seconds_to_micros(&value.to_string(), *scale).map(Some);
        }
        ScalarValue::Decimal256(Some(value), _, scale) => {
            return decimal_seconds_to_micros(&value.to_string(), *scale).map(Some);
        }
        ScalarValue::Float16(Some(value)) => {
            let seconds = f64::from(*value);
            if !seconds.is_finite() {
                return Ok(None);
            }
            return Ok(Some((seconds * 1_000_000.0).trunc() as i64));
        }
        ScalarValue::Float32(Some(value)) => {
            let seconds = f64::from(*value);
            if !seconds.is_finite() {
                return Ok(None);
            }
            return Ok(Some((seconds * 1_000_000.0).trunc() as i64));
        }
        ScalarValue::Float64(Some(value)) => {
            if !value.is_finite() {
                return Ok(None);
            }
            return Ok(Some((*value * 1_000_000.0).trunc() as i64));
        }
        _ => {
            return Err(DataFusionError::Execution(
                "timestamp_seconds requires a non-null numeric value".into(),
            ));
        }
    }
    .ok_or_else(overflow)?;
    Ok(Some(micros))
}

fn decimal_seconds_to_micros(raw: &str, scale: i8) -> datafusion::common::Result<i64> {
    let overflow = || DataFusionError::Execution("timestamp_seconds overflow".into());
    let negative = raw.starts_with('-');
    let digits = raw.trim_start_matches(['-', '+']);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(DataFusionError::Execution(
            "timestamp_seconds received an invalid decimal value".into(),
        ));
    }
    if digits.bytes().all(|byte| byte == b'0') {
        return Ok(0);
    }

    let shift = 6_i16 - i16::from(scale);
    let scaled_digits = if shift >= 0 {
        let mut scaled = String::with_capacity(digits.len() + shift as usize);
        scaled.push_str(digits);
        scaled.extend(std::iter::repeat_n('0', shift as usize));
        scaled
    } else {
        let drop_digits = (-shift) as usize;
        if drop_digits >= digits.len() {
            return Err(DataFusionError::Execution(
                "timestamp_seconds decimal has sub-microsecond precision".into(),
            ));
        }
        let split = digits.len() - drop_digits;
        if digits[split..].bytes().any(|byte| byte != b'0') {
            return Err(DataFusionError::Execution(
                "timestamp_seconds decimal has sub-microsecond precision".into(),
            ));
        }
        digits[..split].to_string()
    };
    let signed = if negative {
        format!("-{scaled_digits}")
    } else {
        scaled_digits
    };
    signed.parse::<i64>().map_err(|_| overflow())
}

#[derive(Debug)]
struct UnixNanosFunction {
    signature: Signature,
    nanos_enabled: Arc<AtomicBool>,
}

impl PartialEq for UnixNanosFunction {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.nanos_enabled, &other.nanos_enabled)
    }
}

impl Eq for UnixNanosFunction {}

impl Hash for UnixNanosFunction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (Arc::as_ptr(&self.nanos_enabled) as usize).hash(state);
    }
}

impl UnixNanosFunction {
    fn new(nanos_enabled: Arc<AtomicBool>) -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(1)],
                Volatility::Immutable,
            ),
            nanos_enabled,
        }
    }
}

impl ScalarUDFImpl for UnixNanosFunction {
    fn name(&self) -> &str {
        "unix_nanos"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        if arg_types == [datafusion::arrow::datatypes::DataType::Null] {
            return Ok(datafusion::arrow::datatypes::DataType::Decimal128(21, 0));
        }
        if !matches!(
            arg_types,
            [datafusion::arrow::datatypes::DataType::Timestamp(
                datafusion::arrow::datatypes::TimeUnit::Nanosecond,
                _
            )]
        ) {
            return Err(DataFusionError::Plan(
                "unix_nanos requires a nanosecond-precision timestamp".into(),
            ));
        }
        Ok(datafusion::arrow::datatypes::DataType::Decimal128(21, 0))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if args.args.len() != 1 {
            return Err(DataFusionError::Execution(format!(
                "unix_nanos expects one argument, got {}",
                args.args.len()
            )));
        }
        if args.args[0].data_type() == datafusion::arrow::datatypes::DataType::Null {
            return Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::Decimal128(None, 21, 0),
            ));
        }
        if !matches!(
            args.args[0].data_type(),
            datafusion::arrow::datatypes::DataType::Timestamp(
                datafusion::arrow::datatypes::TimeUnit::Nanosecond,
                _
            )
        ) {
            return Err(DataFusionError::Plan(format!(
                "unix_nanos requires a nanosecond-precision timestamp, got {}",
                args.args[0].data_type()
            )));
        }
        invoke_rowwise(
            args,
            false,
            |_, _| Ok(()),
            |row_args| {
                let value = match &row_args.args[0] {
                    ColumnarValue::Scalar(value) => value,
                    ColumnarValue::Array(_) => {
                        return Err(DataFusionError::Internal(
                            "row-wise unix_nanos received an array".into(),
                        ));
                    }
                };
                let result = match value {
                    datafusion::common::ScalarValue::TimestampNanosecond(Some(value), _) => {
                        datafusion::common::ScalarValue::Decimal128(Some(*value as i128), 21, 0)
                    }
                    datafusion::common::ScalarValue::TimestampNanosecond(None, _) => {
                        datafusion::common::ScalarValue::Decimal128(None, 21, 0)
                    }
                    value => {
                        return Err(DataFusionError::Internal(format!(
                            "unix_nanos received unexpected value type {}",
                            value.data_type()
                        )));
                    }
                };
                Ok(ColumnarValue::Scalar(result))
            },
        )
    }
}

#[derive(Debug)]
struct MakeTimestampFunction {
    signature: Signature,
    tolerant: bool,
    timestamp_type_ntz: Arc<AtomicBool>,
    session_timezone: Option<String>,
}

impl PartialEq for MakeTimestampFunction {
    fn eq(&self, other: &Self) -> bool {
        self.tolerant == other.tolerant
            && self.session_timezone == other.session_timezone
            && Arc::ptr_eq(&self.timestamp_type_ntz, &other.timestamp_type_ntz)
    }
}

impl Eq for MakeTimestampFunction {}

impl Hash for MakeTimestampFunction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.tolerant.hash(state);
        self.session_timezone.hash(state);
        (Arc::as_ptr(&self.timestamp_type_ntz) as usize).hash(state);
    }
}

impl MakeTimestampFunction {
    fn new(
        tolerant: bool,
        timestamp_type_ntz: Arc<AtomicBool>,
        session_timezone: Option<String>,
    ) -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(1),
                    datafusion::logical_expr::TypeSignature::Any(2),
                    datafusion::logical_expr::TypeSignature::Any(3),
                    datafusion::logical_expr::TypeSignature::Any(6),
                    datafusion::logical_expr::TypeSignature::Any(7),
                ],
                Volatility::Immutable,
            ),
            tolerant,
            timestamp_type_ntz,
            session_timezone,
        }
    }
}

impl ScalarUDFImpl for MakeTimestampFunction {
    fn name(&self) -> &str {
        if self.tolerant {
            "try_make_timestamp"
        } else {
            "make_timestamp"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        // Spark's date/time overload is `MakeTimestampFromDateTime`, whose result is
        // always TIMESTAMP_LTZ. Only the numeric year/month/day overload follows
        // spark.sql.timestampType.
        let timestamp_type_ntz =
            arg_types.len() > 3 && self.timestamp_type_ntz.load(Ordering::Relaxed);
        Ok(datafusion::arrow::datatypes::DataType::Timestamp(
            datafusion::arrow::datatypes::TimeUnit::Microsecond,
            if timestamp_type_ntz {
                None
            } else {
                self.session_timezone.as_deref().map(Arc::from)
            },
        ))
    }

    fn with_updated_config(&self, config: &datafusion::config::ConfigOptions) -> Option<ScalarUDF> {
        Some(ScalarUDF::new_from_impl(Self::new(
            self.tolerant,
            Arc::clone(&self.timestamp_type_ntz),
            config
                .execution
                .time_zone
                .as_ref()
                .map(|timezone| timezone.as_str().to_owned()),
        )))
    }

    fn invoke_with_args(
        &self,
        mut args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if !matches!(args.args.len(), 1 | 2 | 3 | 6 | 7) {
            return Err(DataFusionError::Execution(format!(
                "{} expects one, two, three, six or seven arguments, got {}",
                self.name(),
                args.args.len()
            )));
        }
        let has_timezone = matches!(args.args.len(), 3 | 7);
        if has_timezone {
            let timezone_type = args.args.last().expect("timezone exists").data_type();
            if !matches!(
                timezone_type,
                datafusion::arrow::datatypes::DataType::Null
                    | datafusion::arrow::datatypes::DataType::Utf8
                    | datafusion::arrow::datatypes::DataType::LargeUtf8
                    | datafusion::arrow::datatypes::DataType::Utf8View
            ) {
                return Err(DataFusionError::Plan(format!(
                    "{} timezone must be a string, got {timezone_type}",
                    self.name()
                )));
            }
        }
        let original_len = args.args.len();
        if original_len == 1 {
            args.args.push(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::Time64Microsecond(Some(0)),
            ));
        }
        // `make_timestamp(date[, time[, timezone]])` is always LTZ in Spark 4.3,
        // even when the session's default timestampType is NTZ. Numeric field
        // overloads alone follow timestampType.
        if original_len <= 3 && original_len > 0 {
            MakeTimestampLtzFunction::new_with_config(self.tolerant, &args.config_options)
                .invoke_with_args(args)
        } else if self.timestamp_type_ntz.load(Ordering::Relaxed) {
            if has_timezone {
                args.args.pop();
            }
            MakeTimestampNtzFunction::new(self.tolerant).invoke_with_args(args)
        } else {
            MakeTimestampLtzFunction::new_with_config(self.tolerant, &args.config_options)
                .invoke_with_args(args)
        }
    }
}

impl MakeTimestampLtzFunction {
    fn new(tolerant: bool) -> Self {
        Self::new_with_config(tolerant, &datafusion::config::ConfigOptions::default())
    }

    fn new_with_config(tolerant: bool, config: &datafusion::config::ConfigOptions) -> Self {
        Self::new_with_timezone(
            tolerant,
            config
                .execution
                .time_zone
                .as_ref()
                .map(|timezone| timezone.as_str().to_owned()),
        )
    }

    fn new_with_timezone(tolerant: bool, session_timezone: Option<String>) -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(2),
                    datafusion::logical_expr::TypeSignature::Any(3),
                    datafusion::logical_expr::TypeSignature::Any(6),
                    datafusion::logical_expr::TypeSignature::Any(7),
                ],
                Volatility::Immutable,
            ),
            tolerant,
            session_timezone,
        }
    }
}

impl ScalarUDFImpl for MakeTimestampLtzFunction {
    fn name(&self) -> &str {
        if self.tolerant {
            "try_make_timestamp_ltz"
        } else {
            "make_timestamp_ltz"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        Ok(datafusion::arrow::datatypes::DataType::Timestamp(
            datafusion::arrow::datatypes::TimeUnit::Microsecond,
            self.session_timezone.as_deref().map(Arc::from),
        ))
    }

    fn with_updated_config(&self, config: &datafusion::config::ConfigOptions) -> Option<ScalarUDF> {
        Some(ScalarUDF::new_from_impl(Self::new_with_config(
            self.tolerant,
            config,
        )))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        if !matches!(args.args.len(), 2 | 3 | 6 | 7) {
            return Err(DataFusionError::Execution(format!(
                "{} expects two/three or six/seven arguments, got {}",
                self.name(),
                args.args.len()
            )));
        }
        let has_timezone = matches!(args.args.len(), 3 | 7);
        if has_timezone {
            let timezone_type = args
                .args
                .last()
                .expect("timezone argument exists")
                .data_type();
            if !matches!(
                timezone_type,
                datafusion::arrow::datatypes::DataType::Null
                    | datafusion::arrow::datatypes::DataType::Utf8
                    | datafusion::arrow::datatypes::DataType::LargeUtf8
                    | datafusion::arrow::datatypes::DataType::Utf8View
            ) {
                return Err(DataFusionError::Plan(format!(
                    "{} timezone must be a string, got {timezone_type}",
                    self.name()
                )));
            }
        }
        let ansi_enabled = args.config_options.execution.enable_ansi_mode;
        let return_type = args.return_type().clone();
        invoke_rowwise(
            args,
            self.tolerant || !ansi_enabled,
            |_, _| Ok(()),
            |row_args| {
                let values = row_args
                    .args
                    .iter()
                    .map(|value| match value {
                        ColumnarValue::Scalar(value) => Ok(value.clone()),
                        ColumnarValue::Array(_) => Err(DataFusionError::Internal(
                            "row-wise timestamp constructor received an array".into(),
                        )),
                    })
                    .collect::<datafusion::common::Result<Vec<_>>>()?;
                if values.iter().any(datafusion::common::ScalarValue::is_null) {
                    return datafusion::common::ScalarValue::try_from(&return_type)
                        .map(ColumnarValue::Scalar);
                }
                let timezone = if has_timezone {
                    scalar_to_string(values.last().expect("timezone arg exists"))?
                } else {
                    self.session_timezone
                        .clone()
                        .unwrap_or_else(|| "UTC".to_owned())
                };
                let field_count = if has_timezone {
                    values.len() - 1
                } else {
                    values.len()
                };
                let ntz = make_timestamp_ntz_scalar(&values[..field_count])?;
                let datafusion::common::ScalarValue::TimestampMicrosecond(Some(micros), _) = ntz
                else {
                    return Ok(ColumnarValue::Scalar(
                        datafusion::common::ScalarValue::try_from(&return_type)?,
                    ));
                };
                let naive = chrono::DateTime::from_timestamp_micros(micros)
                    .ok_or_else(|| DataFusionError::Execution("timestamp out of range".into()))?
                    .naive_utc();
                let result = local_timestamp_micros(&naive, &timezone)?;
                Ok(ColumnarValue::Scalar(
                    datafusion::common::ScalarValue::TimestampMicrosecond(
                        Some(result),
                        self.session_timezone.as_deref().map(Arc::from),
                    ),
                ))
            },
        )
    }
}

fn scalar_to_string(value: &datafusion::common::ScalarValue) -> datafusion::common::Result<String> {
    use datafusion::common::ScalarValue;
    match value {
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => Ok(value.clone()),
        _ => Err(DataFusionError::Execution(
            "timezone must be a non-null string".into(),
        )),
    }
}

/// The instant of `local` in Spark's zone id `timezone` (java.time: a DST
/// gap moves forward, an overlap takes the earlier offset).
fn local_timestamp_micros(
    local: &chrono::NaiveDateTime,
    timezone: &str,
) -> datafusion::common::Result<i64> {
    let zone = spark_string_datetime_cast::spark_zone(timezone.trim())
        .ok_or_else(|| spark_string_datetime_cast::invalid_timezone(timezone))?;
    spark_string_datetime_cast::zoned_micros(local, &zone)
        .ok_or_else(|| DataFusionError::Execution("timestamp out of range".into()))
}

fn parse_fixed_offset(value: &str) -> Option<chrono::FixedOffset> {
    let value = value
        .strip_prefix("UTC")
        .or_else(|| value.strip_prefix("GMT"))
        .unwrap_or(value);
    if value.eq_ignore_ascii_case("Z") || value.is_empty() {
        return chrono::FixedOffset::east_opt(0);
    }
    let (sign, digits) = match value.as_bytes().first().copied()? {
        b'+' => (1, &value[1..]),
        b'-' => (-1, &value[1..]),
        _ => return None,
    };
    let digits = digits.replace(':', "");
    if digits.len() != 2 && digits.len() != 4 {
        return None;
    }
    let hours = digits.get(..2)?.parse::<i32>().ok()?;
    let minutes = if digits.len() == 4 {
        digits.get(2..)?.parse::<i32>().ok()?
    } else {
        0
    };
    if hours > 23 || minutes > 59 {
        return None;
    }
    chrono::FixedOffset::east_opt(sign * (hours * 3600 + minutes * 60))
}

fn translate_spark_datetime_format(scalar_args: &mut [datafusion::common::ScalarValue]) -> bool {
    if let Some(format) = scalar_args.get_mut(1) {
        let (translated, valid) = match format {
            datafusion::common::ScalarValue::Utf8(Some(value))
            | datafusion::common::ScalarValue::LargeUtf8(Some(value))
            | datafusion::common::ScalarValue::Utf8View(Some(value)) => {
                let translated = spark_datetime_pattern_to_chrono(value).ok();
                let valid = translated.is_some();
                (translated, valid)
            }
            _ => (None, true),
        };
        match format {
            datafusion::common::ScalarValue::Utf8(value) => *value = translated,
            datafusion::common::ScalarValue::LargeUtf8(value) => *value = translated,
            datafusion::common::ScalarValue::Utf8View(value) => *value = translated,
            _ => {}
        }
        valid
    } else {
        true
    }
}

fn invoke_rowwise<P, F>(
    args: ScalarFunctionArgs,
    null_on_error: bool,
    mut prepare: P,
    invoke: F,
) -> datafusion::common::Result<ColumnarValue>
where
    P: FnMut(
        &mut Vec<datafusion::common::ScalarValue>,
        &ScalarFunctionArgs,
    ) -> datafusion::common::Result<()>,
    F: Fn(ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue>,
{
    let is_scalar = args
        .args
        .iter()
        .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
    let rows_to_evaluate = if is_scalar { 1 } else { args.number_rows };
    let mut output = Vec::with_capacity(rows_to_evaluate);
    for row in 0..rows_to_evaluate {
        let mut scalar_args = args
            .args
            .iter()
            .map(|argument| match argument {
                ColumnarValue::Scalar(value) => Ok(value.clone()),
                ColumnarValue::Array(array) => {
                    datafusion::common::ScalarValue::try_from_array(array, row)
                }
            })
            .collect::<datafusion::common::Result<Vec<_>>>()?;
        prepare(&mut scalar_args, &args)?;
        let result = invoke(ScalarFunctionArgs {
            args: scalar_args.into_iter().map(ColumnarValue::Scalar).collect(),
            arg_fields: args.arg_fields.clone(),
            number_rows: 1,
            return_field: args.return_field.clone(),
            config_options: Arc::clone(&args.config_options),
        });
        let scalar = match result {
            Ok(ColumnarValue::Scalar(value)) => value,
            Ok(ColumnarValue::Array(array)) => {
                datafusion::common::ScalarValue::try_from_array(&array, 0)?
            }
            Err(_) if null_on_error => {
                datafusion::common::ScalarValue::try_from(args.return_type())?
            }
            Err(error) => return Err(error),
        };
        output.push(scalar);
    }
    if is_scalar {
        return output
            .into_iter()
            .next()
            .map(ColumnarValue::Scalar)
            .ok_or_else(|| {
                DataFusionError::Internal("row-wise scalar function received an empty batch".into())
            });
    }
    if output.is_empty() {
        return Ok(ColumnarValue::Array(
            datafusion::arrow::array::new_empty_array(args.return_type()),
        ));
    }
    Ok(ColumnarValue::Array(
        datafusion::common::ScalarValue::iter_to_array(output.into_iter())?,
    ))
}

/// Translates the common Spark datetime-pattern alphabet to Chrono directives
/// used by DataFusion. Unsupported pattern letters fail per row and therefore
/// become NULL through `try_to_timestamp`.
fn spark_datetime_pattern_to_chrono(pattern: &str) -> std::result::Result<String, ()> {
    let chars: Vec<char> = pattern.chars().collect();
    let mut output = String::with_capacity(pattern.len());
    let mut index = 0;
    let mut quoted = false;
    while index < chars.len() {
        let current = chars[index];
        if current == '\'' {
            if chars.get(index + 1) == Some(&'\'') {
                output.push('\'');
                index += 2;
            } else {
                quoted = !quoted;
                index += 1;
            }
            continue;
        }
        if quoted {
            output.push(current);
            index += 1;
            continue;
        }
        if !current.is_ascii_alphabetic() {
            output.push(current);
            index += 1;
            continue;
        }
        let start = index;
        while chars.get(index) == Some(&current) {
            index += 1;
        }
        let count = index - start;
        let directive = match current {
            'y' if count == 2 => "%y",
            'y' => "%Y",
            'M' | 'L' if count <= 2 => "%m",
            'M' | 'L' if count == 3 => "%b",
            'M' | 'L' => "%B",
            'd' => "%d",
            'D' => "%j",
            'E' if count <= 3 => "%a",
            'E' => "%A",
            'a' => "%p",
            'H' => "%H",
            'h' | 'K' => "%I",
            'm' => "%M",
            's' => "%S",
            'S' | 'n' => "%f",
            'e' | 'c' => "%u",
            'X' | 'x' if count == 2 => "%z",
            'X' | 'x' => "%:z",
            'Z' => "%z",
            'z' => "%Z",
            _ => return Err(()),
        };
        output.push_str(directive);
    }
    if quoted {
        return Err(());
    }
    Ok(output)
}

fn format_spark_datetime(
    timestamp: &chrono::NaiveDateTime,
    pattern: &str,
) -> datafusion::common::Result<String> {
    format_spark_datetime_with_timezone(timestamp, pattern, None)
}

fn format_spark_datetime_with_timezone(
    timestamp: &chrono::NaiveDateTime,
    pattern: &str,
    timezone: Option<&str>,
) -> datafusion::common::Result<String> {
    if let Some(message) = spark_datetime_parse::pattern_error(pattern, false) {
        return Err(DataFusionError::Execution(message));
    }
    spark_datetime_format::format(timestamp, pattern, timezone)
}

/// Spark's SQL text of a TIMESTAMP literal in `time_zone` (TIMESTAMP_NTZ
/// when `None`): `TIMESTAMP '2024-01-02 03:04:05.6'`.
pub fn spark_timestamp_literal_sql(micros: i64, time_zone: Option<&str>) -> Option<String> {
    spark_string_datetime_cast::literal_sql(&datafusion::common::ScalarValue::TimestampMicrosecond(
        Some(micros),
        time_zone.map(Into::into),
    ))
}

pub use datafusion::arrow::array::Int64Array;
pub use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
pub use datafusion::error::DataFusionError;
pub use datafusion::functions::expr_fn as scalar_functions;
pub use datafusion::functions_aggregate::expr_fn as aggregate_functions;
pub use datafusion::functions_window::expr_fn as window_functions;
pub use datafusion::prelude::{col, lit};
pub use spark_variant::{is_variant_type, variant_type};
pub use spark_geo::{geo_type, geo_type_info, geo_type_name, parse_geo_type_name};
pub use spark_collation::COLLATION_METADATA_KEY;

#[derive(Debug, PartialEq, Eq, Hash)]
struct CountIfFunction {
    signature: Signature,
}

impl CountIfFunction {
    fn new() -> Self {
        Self {
            signature: Signature::exact(
                vec![datafusion::arrow::datatypes::DataType::Boolean],
                Volatility::Immutable,
            ),
        }
    }
}

impl AggregateUDFImpl for CountIfFunction {
    fn name(&self) -> &str {
        "count_if"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        if argument_types != [datafusion::arrow::datatypes::DataType::Boolean] {
            return Err(DataFusionError::Plan(
                "count_if requires a BOOLEAN expression".into(),
            ));
        }
        Ok(datafusion::arrow::datatypes::DataType::Int64)
    }

    fn return_field(
        &self,
        _arg_fields: &[datafusion::arrow::datatypes::FieldRef],
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        Ok(std::sync::Arc::new(
            datafusion::arrow::datatypes::Field::new(
                self.name(),
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
        ))
    }

    fn accumulator(
        &self,
        _acc_args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(CountIfAccumulator { count: 0 }))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct RegexpSubstrFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct RegexpExtractAllFunction {
    signature: Signature,
}

impl RegexpExtractAllFunction {
    fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RegexpExtractAllFunction {
    fn name(&self) -> &str {
        "regexp_extract_all"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::{DataType, Field};

        if !(argument_types.len() == 2 || argument_types.len() == 3) {
            return Err(DataFusionError::Plan(
                "regexp_extract_all requires a string, pattern, and optional group index".into(),
            ));
        }
        Ok(DataType::List(std::sync::Arc::new(Field::new_list_field(
            DataType::Utf8,
            true,
        ))))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{
            Array, Int64Array, ListBuilder, StringArray, StringBuilder,
        };
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;
        use std::collections::HashMap;

        if !(args.args.len() == 2 || args.args.len() == 3) {
            return Err(DataFusionError::Plan(
                "regexp_extract_all requires a string, pattern, and optional group index".into(),
            ));
        }
        let input_scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let pattern_scalar = matches!(args.args[1], ColumnarValue::Scalar(_));
        let idx_scalar = args
            .args
            .get(2)
            .is_none_or(|value| matches!(value, ColumnarValue::Scalar(_)));
        let input = cast(&args.args[0].to_array(args.number_rows)?, &DataType::Utf8)?;
        let pattern = cast(&args.args[1].to_array(args.number_rows)?, &DataType::Utf8)?;
        let input = input
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("string cast returned wrong type".into()))?;
        let pattern = pattern
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("pattern cast returned wrong type".into()))?;
        let indices = if let Some(index) = args.args.get(2) {
            let array = cast(&index.to_array(args.number_rows)?, &DataType::Int64)?;
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| {
                    DataFusionError::Internal("group index cast returned wrong type".into())
                })?
                .clone()
        } else {
            Int64Array::from(vec![Some(1); args.number_rows])
        };
        let mut regex_cache = HashMap::<String, fancy_regex::Regex>::new();
        let mut output = ListBuilder::new(StringBuilder::new());
        for row in 0..args.number_rows {
            if input.is_null(row) || pattern.is_null(row) || indices.is_null(row) {
                output.append(false);
                continue;
            }
            let group_index = indices.value(row);
            let pattern_text = pattern.value(row);
            if !regex_cache.contains_key(pattern_text) {
                let regex = crate::spark_regex::compile("regexp_extract_all", pattern_text)?;
                regex_cache.insert(pattern_text.to_owned(), regex);
            }
            let regex = regex_cache.get(pattern_text).ok_or_else(|| {
                DataFusionError::Internal("compiled regular expression was not cached".into())
            })?;
            for captures in crate::spark_regex::captures_iter(regex, input.value(row)) {
                let captures = captures?;
                let group =
                    crate::spark_regex::group_index("regexp_extract_all", regex, group_index)?;
                let value = captures
                    .get(group)
                    .map(|matched| matched.as_str())
                    .unwrap_or("");
                output.values().append_value(value);
            }
            output.append(true);
        }
        let output = std::sync::Arc::new(output.finish()) as datafusion::arrow::array::ArrayRef;
        if input_scalar && pattern_scalar && idx_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct RegexpExtractFunction {
    signature: Signature,
}

impl RegexpExtractFunction {
    fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RegexpExtractFunction {
    fn name(&self) -> &str {
        "regexp_extract"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        if argument_types.len() != 2 && argument_types.len() != 3 {
            return Err(DataFusionError::Plan(
                "regexp_extract requires a string, pattern, and optional group index".into(),
            ));
        }
        Ok(datafusion::arrow::datatypes::DataType::Utf8)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{Array, Int64Array, StringArray, StringBuilder};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;
        use std::collections::HashMap;

        if args.args.len() != 2 && args.args.len() != 3 {
            return Err(DataFusionError::Plan(
                "regexp_extract requires a string, pattern, and optional group index".into(),
            ));
        }
        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let input = cast(&args.args[0].to_array(args.number_rows)?, &DataType::Utf8)?;
        let pattern = cast(&args.args[1].to_array(args.number_rows)?, &DataType::Utf8)?;
        let input = input
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("string cast returned wrong type".into()))?;
        let pattern = pattern
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("pattern cast returned wrong type".into()))?;
        let indices = if let Some(index) = args.args.get(2) {
            let array = cast(&index.to_array(args.number_rows)?, &DataType::Int64)?;
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| {
                    DataFusionError::Internal("group index cast returned wrong type".into())
                })?
                .clone()
        } else {
            Int64Array::from(vec![Some(1); args.number_rows])
        };
        let mut regex_cache = HashMap::<String, fancy_regex::Regex>::new();
        let mut output = StringBuilder::new();
        for row in 0..args.number_rows {
            if input.is_null(row) || pattern.is_null(row) || indices.is_null(row) {
                output.append_null();
                continue;
            }
            let group_index = indices.value(row);
            let pattern_text = pattern.value(row);
            if !regex_cache.contains_key(pattern_text) {
                let regex = crate::spark_regex::compile("regexp_extract", pattern_text)?;
                regex_cache.insert(pattern_text.to_owned(), regex);
            }
            let regex = regex_cache.get(pattern_text).ok_or_else(|| {
                DataFusionError::Internal("compiled regular expression was not cached".into())
            })?;
            let matched = regex.captures(input.value(row)).map_err(|error| {
                DataFusionError::Execution(format!(
                    "[INVALID_REGEXP] Regular expression execution failed: {error}"
                ))
            })?;
            let extracted = match matched {
                Some(captures) => {
                    let group =
                        crate::spark_regex::group_index("regexp_extract", regex, group_index)?;
                    captures.get(group).map(|capture| capture.as_str()).unwrap_or("")
                }
                None => "",
            };
            output.append_value(extracted);
        }
        let output = std::sync::Arc::new(output.finish()) as datafusion::arrow::array::ArrayRef;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct RegexpCountFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct RegexpInstrFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct RegexpReplaceFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct RegexpLikeFunction {
    aliases: Vec<String>,
    signature: Signature,
}

impl RegexpInstrFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(2),
                    datafusion::logical_expr::TypeSignature::Any(3),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl RegexpReplaceFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(3),
                    datafusion::logical_expr::TypeSignature::Any(4),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

fn codepoint_position_to_byte(value: &str, position: usize) -> Option<usize> {
    let target = position.checked_sub(1)?;
    value
        .char_indices()
        .nth(target)
        .map(|(byte, _)| byte)
        .or_else(|| (target == value.chars().count()).then_some(value.len()))
}

fn expand_java_replacement(
    replacement: &str,
    regex: &fancy_regex::Regex,
    captures: &fancy_regex::Captures<'_>,
) -> Result<String> {
    let characters: Vec<char> = replacement.chars().collect();
    let mut expanded = String::with_capacity(replacement.len());
    let mut cursor = 0;
    while cursor < characters.len() {
        match characters[cursor] {
            '\\' => {
                cursor += 1;
                let Some(character) = characters.get(cursor) else {
                    return Err(DataFusionError::Execution(
                        "Illegal trailing backslash in regexp replacement".into(),
                    ));
                };
                expanded.push(*character);
                cursor += 1;
            }
            '$' => {
                cursor += 1;
                let Some(next) = characters.get(cursor) else {
                    return Err(DataFusionError::Execution(
                        "Illegal trailing dollar sign in regexp replacement".into(),
                    ));
                };
                let group_index = if *next == '{' {
                    cursor += 1;
                    let start = cursor;
                    while cursor < characters.len() && characters[cursor] != '}' {
                        cursor += 1;
                    }
                    if cursor == characters.len() || start == cursor {
                        return Err(DataFusionError::Execution(
                            "Invalid named group in regexp replacement".into(),
                        ));
                    }
                    let name: String = characters[start..cursor].iter().collect();
                    cursor += 1;
                    if !regex.capture_names().any(|group| group == Some(name.as_str())) {
                        return Err(DataFusionError::Execution(format!(
                            "No group with name {{{name}}}"
                        )));
                    }
                    // A group that did not take part in the match adds nothing.
                    if let Some(capture) = captures.name(&name) {
                        expanded.push_str(capture.as_str());
                    }
                    continue;
                } else if next.is_ascii_digit() {
                    let mut index = next.to_digit(10).unwrap_or(0) as usize;
                    cursor += 1;
                    if index >= captures.len() {
                        return Err(DataFusionError::Execution(format!("No group {index}")));
                    }
                    while let Some(next) = characters.get(cursor) {
                        if !next.is_ascii_digit() {
                            break;
                        }
                        let candidate = index
                            .saturating_mul(10)
                            .saturating_add(next.to_digit(10).unwrap_or(0) as usize);
                        if candidate >= captures.len() {
                            break;
                        }
                        index = candidate;
                        cursor += 1;
                    }
                    index
                } else {
                    return Err(DataFusionError::Execution(
                        "Illegal group reference in regexp replacement".into(),
                    ));
                };
                if let Some(capture) = captures.get(group_index) {
                    expanded.push_str(capture.as_str());
                }
            }
            character => {
                expanded.push(character);
                cursor += 1;
            }
        }
    }
    Ok(expanded)
}

impl ScalarUDFImpl for RegexpReplaceFunction {
    fn name(&self) -> &str {
        "regexp_replace"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        if argument_types.len() != 3 && argument_types.len() != 4 {
            return Err(DataFusionError::Plan(
                "regexp_replace requires input, pattern, replacement, and optional position".into(),
            ));
        }
        Ok(datafusion::arrow::datatypes::DataType::Utf8)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{Array, Int64Array, StringArray, StringBuilder};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;
        use std::collections::HashMap;

        if args.args.len() != 3 && args.args.len() != 4 {
            return Err(DataFusionError::Plan(
                "regexp_replace requires input, pattern, replacement, and optional position".into(),
            ));
        }
        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        // Scalar expressions still have one value when evaluated against an
        // empty input batch. Returning the scalar lets DataFusion broadcast it
        // to zero output rows without indexing an empty Arrow array.
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let input = cast(&args.args[0].to_array(rows)?, &DataType::Utf8)?;
        let pattern = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
        let replacement = cast(&args.args[2].to_array(rows)?, &DataType::Utf8)?;
        let input = input
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("string cast returned wrong type".into()))?;
        let pattern = pattern
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("pattern cast returned wrong type".into()))?;
        let replacement = replacement
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("replacement cast returned wrong type".into())
            })?;
        let positions = if let Some(position) = args.args.get(3) {
            let array = cast(&position.to_array(rows)?, &DataType::Int64)?;
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| {
                    DataFusionError::Internal("position cast returned wrong type".into())
                })?
                .clone()
        } else {
            Int64Array::from(vec![Some(1); rows])
        };
        let mut regex_cache = HashMap::<String, fancy_regex::Regex>::new();
        let mut output = StringBuilder::new();
        for row in 0..rows {
            if input.is_null(row)
                || pattern.is_null(row)
                || replacement.is_null(row)
                || positions.is_null(row)
            {
                output.append_null();
                continue;
            }
            let position = usize::try_from(positions.value(row)).map_err(|_| {
                DataFusionError::Execution(
                    "regexp_replace position must be a positive integer".into(),
                )
            })?;
            if position == 0 {
                return Err(DataFusionError::Execution(
                    "regexp_replace position must be a positive integer".into(),
                ));
            }
            let pattern_text = pattern.value(row);
            if !regex_cache.contains_key(pattern_text) {
                let regex = crate::spark_regex::compile("regexp_replace", pattern_text)?;
                regex_cache.insert(pattern_text.to_owned(), regex);
            }
            let regex = regex_cache.get(pattern_text).ok_or_else(|| {
                DataFusionError::Internal("compiled regular expression was not cached".into())
            })?;
            let value = input.value(row);
            let Some(byte_position) = codepoint_position_to_byte(value, position) else {
                output.append_value(value);
                continue;
            };
            let suffix = &value[byte_position..];
            let mut last_match = 0;
            let mut replaced = String::with_capacity(value.len());
            replaced.push_str(&value[..byte_position]);
            for captures in crate::spark_regex::captures_iter(regex, suffix) {
                let captures = captures?;
                let matched = captures.get(0).ok_or_else(|| {
                    DataFusionError::Internal("regex captures omitted full match".into())
                })?;
                replaced.push_str(&suffix[last_match..matched.start()]);
                // Spark reports any bad replacement (Java's `appendReplacement`
                // errors) as INVALID_REGEXP_REPLACE.
                let expanded = expand_java_replacement(replacement.value(row), regex, &captures)
                    .map_err(|_| {
                        DataFusionError::Execution(format!(
                            "[INVALID_REGEXP_REPLACE] Could not perform regexp_replace for source = \"{value}\", pattern = \"{pattern_text}\", replacement = \"{}\" and position = {position}. SQLSTATE: 22023",
                            replacement.value(row)
                        ))
                    })?;
                replaced.push_str(&expanded);
                last_match = matched.end();
            }
            replaced.push_str(&suffix[last_match..]);
            output.append_value(&replaced);
        }
        let output = std::sync::Arc::new(output.finish()) as datafusion::arrow::array::ArrayRef;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

impl ScalarUDFImpl for RegexpInstrFunction {
    fn name(&self) -> &str {
        "regexp_instr"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        if argument_types.len() != 2 && argument_types.len() != 3 {
            return Err(DataFusionError::Plan(
                "regexp_instr requires a string, pattern, and optional group index".into(),
            ));
        }
        Ok(datafusion::arrow::datatypes::DataType::Int32)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{Array, Int32Builder, Int64Array, StringArray};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;
        use std::collections::HashMap;

        if args.args.len() != 2 && args.args.len() != 3 {
            return Err(DataFusionError::Plan(
                "regexp_instr requires a string, pattern, and optional group index".into(),
            ));
        }
        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let input = cast(&args.args[0].to_array(args.number_rows)?, &DataType::Utf8)?;
        let pattern = cast(&args.args[1].to_array(args.number_rows)?, &DataType::Utf8)?;
        let input = input
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("string cast returned wrong type".into()))?;
        let pattern = pattern
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("pattern cast returned wrong type".into()))?;
        let indices = if let Some(index) = args.args.get(2) {
            let array = cast(&index.to_array(args.number_rows)?, &DataType::Int64)?;
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| {
                    DataFusionError::Internal("group index cast returned wrong type".into())
                })?
                .clone()
        } else {
            Int64Array::from(vec![Some(0); args.number_rows])
        };
        let mut regex_cache = HashMap::<String, fancy_regex::Regex>::new();
        let mut output = Int32Builder::with_capacity(args.number_rows);
        for row in 0..args.number_rows {
            if input.is_null(row) || pattern.is_null(row) || indices.is_null(row) {
                output.append_null();
                continue;
            }
            let pattern_text = pattern.value(row);
            if !regex_cache.contains_key(pattern_text) {
                let regex = crate::spark_regex::compile("regexp_instr", pattern_text)?;
                regex_cache.insert(pattern_text.to_owned(), regex);
            }
            let regex = regex_cache.get(pattern_text).ok_or_else(|| {
                DataFusionError::Internal("compiled regular expression was not cached".into())
            })?;
            let matched = regex
                .captures(input.value(row))
                .map_err(|error| {
                    DataFusionError::Execution(format!(
                        "[INVALID_REGEXP] Regular expression execution failed: {error}"
                    ))
                })?
                // Spark 4.3 reports the whole match whatever the group index.
                .and_then(|captures| captures.get(0));
            let position = matched
                .map(|capture| {
                    let prefix = &input.value(row)[..capture.start()];
                    // Spark 4.3 uses 1-based Unicode code-point positions;
                    // UTF-16 code-unit counting misplaces supplementary chars.
                    i32::try_from(prefix.chars().count() + 1).map_err(|_| {
                        DataFusionError::Execution("regexp_instr result exceeds INT range".into())
                    })
                })
                .transpose()?
                .unwrap_or(0);
            output.append_value(position);
        }
        let output = std::sync::Arc::new(output.finish()) as datafusion::arrow::array::ArrayRef;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

impl RegexpLikeFunction {
    fn new() -> Self {
        Self {
            aliases: vec!["regexp".into(), "rlike".into()],
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RegexpLikeFunction {
    fn name(&self) -> &str {
        "regexp_like"
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        if argument_types.len() != 2 {
            return Err(DataFusionError::Plan(
                "regexp_like requires a string and a pattern".into(),
            ));
        }
        if let Some((index, data_type)) = argument_types.iter().enumerate().find(|(_, t)| t.is_nested()) {
            return Err(DataFusionError::Plan(spark_implicit_casts::unexpected_input_type(
                "rlike",
                &spark_error_sql::ordinal(index),
                index,
                "\"STRING\"",
                data_type,
            )));
        }
        Ok(datafusion::arrow::datatypes::DataType::Boolean)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{Array, BooleanBuilder, StringArray};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;
        use std::collections::HashMap;

        let [input, pattern] = args.args.as_slice() else {
            return Err(DataFusionError::Plan(
                "regexp_like requires a string and a pattern".into(),
            ));
        };
        let scalar_result = matches!(input, ColumnarValue::Scalar(_))
            && matches!(pattern, ColumnarValue::Scalar(_));
        let input = cast(&input.to_array(args.number_rows)?, &DataType::Utf8)?;
        let pattern = cast(&pattern.to_array(args.number_rows)?, &DataType::Utf8)?;
        let input = input
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("string cast returned wrong type".into()))?;
        let pattern = pattern
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("pattern cast returned wrong type".into()))?;
        let mut regex_cache = HashMap::<String, fancy_regex::Regex>::new();
        let mut output = BooleanBuilder::with_capacity(args.number_rows);
        for row in 0..args.number_rows {
            if input.is_null(row) || pattern.is_null(row) {
                output.append_null();
                continue;
            }
            let pattern_text = pattern.value(row);
            if !regex_cache.contains_key(pattern_text) {
                let regex = crate::spark_regex::compile("rlike", pattern_text)?;
                regex_cache.insert(pattern_text.to_owned(), regex);
            }
            let regex = regex_cache.get(pattern_text).ok_or_else(|| {
                DataFusionError::Internal("compiled regular expression was not cached".into())
            })?;
            let matched = regex.is_match(input.value(row)).map_err(|error| {
                DataFusionError::Execution(format!(
                    "[INVALID_REGEXP] Regular expression execution failed: {error}"
                ))
            })?;
            output.append_value(matched);
        }
        let output = std::sync::Arc::new(output.finish()) as datafusion::arrow::array::ArrayRef;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

impl RegexpCountFunction {
    fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RegexpCountFunction {
    fn name(&self) -> &str {
        "regexp_count"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        if argument_types.len() != 2 {
            return Err(DataFusionError::Plan(
                "regexp_count requires a string and a pattern".into(),
            ));
        }
        Ok(datafusion::arrow::datatypes::DataType::Int32)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{Array, Int32Builder, StringArray};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;
        use std::collections::HashMap;

        let [input, pattern] = args.args.as_slice() else {
            return Err(DataFusionError::Plan(
                "regexp_count requires a string and a pattern".into(),
            ));
        };
        let scalar_result = matches!(input, ColumnarValue::Scalar(_))
            && matches!(pattern, ColumnarValue::Scalar(_));
        let input = cast(&input.to_array(args.number_rows)?, &DataType::Utf8)?;
        let pattern = cast(&pattern.to_array(args.number_rows)?, &DataType::Utf8)?;
        let input = input
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("string cast returned wrong type".into()))?;
        let pattern = pattern
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("pattern cast returned wrong type".into()))?;
        let mut regex_cache = HashMap::<String, fancy_regex::Regex>::new();
        let mut output = Int32Builder::with_capacity(args.number_rows);
        for row in 0..args.number_rows {
            if input.is_null(row) || pattern.is_null(row) {
                output.append_null();
                continue;
            }
            let pattern_text = pattern.value(row);
            if !regex_cache.contains_key(pattern_text) {
                let regex = crate::spark_regex::compile("regexp_extract_all", pattern_text)?;
                regex_cache.insert(pattern_text.to_owned(), regex);
            }
            let regex = regex_cache.get(pattern_text).ok_or_else(|| {
                DataFusionError::Internal("compiled regular expression was not cached".into())
            })?;
            let mut count = 0_i32;
            for matched in crate::spark_regex::captures_iter(regex, input.value(row)) {
                matched?;
                count = count.checked_add(1).ok_or_else(|| {
                    DataFusionError::Execution("regexp_count result exceeds INT range".into())
                })?;
            }
            output.append_value(count);
        }
        let output = std::sync::Arc::new(output.finish()) as datafusion::arrow::array::ArrayRef;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

impl RegexpSubstrFunction {
    fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RegexpSubstrFunction {
    fn name(&self) -> &str {
        "regexp_substr"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        if argument_types.len() != 2 {
            return Err(DataFusionError::Plan(
                "regexp_substr requires a string and a pattern".into(),
            ));
        }
        Ok(datafusion::arrow::datatypes::DataType::Utf8)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{Array, StringArray, StringBuilder};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;

        let [input, pattern] = args.args.as_slice() else {
            return Err(DataFusionError::Plan(
                "regexp_substr requires a string and a pattern".into(),
            ));
        };
        let scalar_result = matches!(input, ColumnarValue::Scalar(_))
            && matches!(pattern, ColumnarValue::Scalar(_));
        let input = cast(&input.to_array(args.number_rows)?, &DataType::Utf8)?;
        let pattern = cast(&pattern.to_array(args.number_rows)?, &DataType::Utf8)?;
        let input = input
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("string cast returned wrong type".into()))?;
        let pattern = pattern
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("pattern cast returned wrong type".into()))?;
        let mut output = StringBuilder::new();
        for row in 0..args.number_rows {
            if input.is_null(row) || pattern.is_null(row) {
                output.append_null();
                continue;
            }
            let regex = crate::spark_regex::compile("regexp_extract", pattern.value(row))?;
            match regex.find(input.value(row)).map_err(|error| {
                DataFusionError::Execution(format!(
                    "[INVALID_REGEXP] Regular expression execution failed: {error}"
                ))
            })? {
                // Spark's `nullif(regexp_extract(str, regexp, 0), '')`.
                Some(found) if !found.as_str().is_empty() => output.append_value(found.as_str()),
                _ => output.append_null(),
            }
        }
        let output = std::sync::Arc::new(output.finish()) as datafusion::arrow::array::ArrayRef;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

#[derive(Debug, Default)]
struct CountIfAccumulator {
    count: i64,
}

impl CountIfAccumulator {
    fn add(&mut self, delta: i64) -> Result<()> {
        self.count = self.count.checked_add(delta).ok_or_else(|| {
            DataFusionError::Execution("count_if result exceeds BIGINT range".into())
        })?;
        Ok(())
    }
}

impl Accumulator for CountIfAccumulator {
    fn update_batch(&mut self, values: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        use datafusion::arrow::array::{Array, BooleanArray};

        let [values] = values else {
            return Err(DataFusionError::Internal(
                "count_if accumulator expects one input array".into(),
            ));
        };
        let values = values
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| DataFusionError::Internal("count_if input was not BOOLEAN".into()))?;
        let count = values
            .iter()
            .filter(|value| matches!(value, Some(true)))
            .count();
        self.add(i64::try_from(count).map_err(|_| {
            DataFusionError::Execution("count_if batch exceeds BIGINT range".into())
        })?)
    }

    fn evaluate(&mut self) -> Result<datafusion::common::ScalarValue> {
        Ok(datafusion::common::ScalarValue::Int64(Some(self.count)))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<datafusion::common::ScalarValue>> {
        Ok(vec![datafusion::common::ScalarValue::Int64(Some(
            self.count,
        ))])
    }

    fn merge_batch(&mut self, states: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        use datafusion::arrow::array::{Array, Int64Array};

        let [states] = states else {
            return Err(DataFusionError::Internal(
                "count_if merge expects one state array".into(),
            ));
        };
        let states = states
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| DataFusionError::Internal("count_if state was not BIGINT".into()))?;
        for state in states.iter().flatten() {
            self.add(state)?;
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        use datafusion::arrow::array::{Array, BooleanArray};

        let [values] = values else {
            return Err(DataFusionError::Internal(
                "count_if retract expects one input array".into(),
            ));
        };
        let values = values
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| DataFusionError::Internal("count_if input was not BOOLEAN".into()))?;
        let count = values
            .iter()
            .filter(|value| matches!(value, Some(true)))
            .count();
        self.add(-i64::try_from(count).map_err(|_| {
            DataFusionError::Execution("count_if batch exceeds BIGINT range".into())
        })?)
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct NormalizeMapsForDistinct {
    signature: Signature,
}

impl NormalizeMapsForDistinct {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for NormalizeMapsForDistinct {
    fn name(&self) -> &str {
        "spark_normalize_maps_for_distinct"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        let data_type = argument_types.first().ok_or_else(|| {
            DataFusionError::Plan("map normalization requires one argument".into())
        })?;
        if data_type_contains_map(data_type) {
            Ok(data_type.clone())
        } else {
            Err(DataFusionError::Plan(
                "map normalization requires a value containing a map".into(),
            ))
        }
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;

        let value = args.args.into_iter().next().ok_or_else(|| {
            DataFusionError::Plan("map normalization requires one argument".into())
        })?;
        match value {
            ColumnarValue::Scalar(value) => {
                let array = value.to_array_of_size(1)?;
                let normalized = normalize_maps_in_array(&array)?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &normalized,
                    0,
                )?))
            }
            ColumnarValue::Array(array) => {
                Ok(ColumnarValue::Array(normalize_maps_in_array(&array)?))
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct MapContainsKeyFunction {
    signature: Signature,
}

impl MapContainsKeyFunction {
    fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

/// Constrói a expressão nativa `map_contains_key(map, key)` para SQL e Connect.
pub fn map_contains_key(map: Expr, key: Expr) -> Expr {
    ScalarUDF::new_from_impl(MapContainsKeyFunction::new()).call(vec![map, key])
}

/// Constrói a expressão nativa `map_concat(map, ...)` para SQL e Connect.
pub fn map_concat(maps: Vec<Expr>) -> Expr {
    ScalarUDF::new_from_impl(MapConcatFunction::new()).call(maps)
}

/// Constrói a expressão Spark `map(key, value, ...)` em pares alternados.
pub fn spark_map(entries: Vec<Expr>) -> Expr {
    ScalarUDF::new_from_impl(SparkMapFunction::new()).call(entries)
}

/// Constrói a função Spark `to_date`, aceitando padrão opcional.
pub fn to_date(expression: Expr, format: Option<Expr>) -> Expr {
    let mut arguments = vec![expression];
    if let Some(format) = format {
        arguments.push(format);
    }
    ScalarUDF::new_from_impl(SparkToDateFunction::new()).call(arguments)
}

/// Constrói a função Spark `to_varchar(expr, format)` para SQL e Connect.
pub fn to_varchar(expression: Expr, format: Expr) -> Expr {
    ScalarUDF::new_from_impl(ToVarcharFunction::new("to_varchar")).call(vec![expression, format])
}

/// Constrói a função Spark `try_to_timestamp`, aceitando padrão opcional.
pub fn try_to_timestamp(expression: Expr, format: Option<Expr>) -> Expr {
    let mut arguments = vec![expression];
    if let Some(format) = format {
        arguments.push(format);
    }
    ScalarUDF::new_from_impl(TryToTimestampFunction::new()).call(arguments)
}

/// Constrói a função Spark `try_to_date`, aceitando padrão opcional.
pub fn try_to_date(expression: Expr, format: Option<Expr>) -> Expr {
    let mut arguments = vec![expression];
    if let Some(format) = format {
        arguments.push(format);
    }
    ScalarUDF::new_from_impl(TryToDateFunction::new()).call(arguments)
}

/// Constrói a função Spark `try_to_time`, aceitando padrão opcional.
pub fn try_to_time(expression: Expr, format: Option<Expr>) -> Expr {
    let mut arguments = vec![expression];
    if let Some(format) = format {
        arguments.push(format);
    }
    ScalarUDF::new_from_impl(TryToTimeFunction::new()).call(arguments)
}

/// Constrói a função Spark `to_time`, aceitando padrão opcional.
pub fn to_time(expression: Expr, format: Option<Expr>) -> Expr {
    let mut arguments = vec![expression];
    if let Some(format) = format {
        arguments.push(format);
    }
    ScalarUDF::new_from_impl(SparkToTimeFunction::new()).call(arguments)
}

/// Constrói a função Spark `to_timestamp`, aceitando padrão opcional.
pub fn to_timestamp(expression: Expr, format: Option<Expr>) -> Expr {
    let mut arguments = vec![expression];
    if let Some(format) = format {
        arguments.push(format);
    }
    ScalarUDF::new_from_impl(SparkToTimestampFunction::new()).call(arguments)
}

/// Constrói a função Spark `to_timestamp_ltz`, retornando timestamp com fuso.
pub fn to_timestamp_ltz(expression: Expr, format: Option<Expr>) -> Expr {
    let mut arguments = vec![expression];
    if let Some(format) = format {
        arguments.push(format);
    }
    ScalarUDF::new_from_impl(TimestampVariantFunction::new(TimestampFlavor::Ltz)).call(arguments)
}

/// Constrói a função Spark `to_timestamp_ntz`, retornando timestamp sem fuso.
pub fn to_timestamp_ntz(expression: Expr, format: Option<Expr>) -> Expr {
    let mut arguments = vec![expression];
    if let Some(format) = format {
        arguments.push(format);
    }
    ScalarUDF::new_from_impl(TimestampVariantFunction::new(TimestampFlavor::Ntz)).call(arguments)
}

/// Message shown to users for an engine error: DataFusion wraps errors raised
/// inside optimizer rules as "Optimizer rule '...' failed / caused by ...";
/// the cause (which carries the Spark error class) is what Spark reports.
/// Scalar UDFs that rewrites put into plans but that are not in the
/// function registry; cluster nodes resolve them by name when decoding.
/// A builtin replaced by a Spark function can keep the replaced name as an
/// alias (`strpos` → `position`, `map_extract` → `element_at`, ...). Every
/// rebuild of the registry re-inserts each function under its name and
/// aliases in HashMap order, so such an alias takes the name back at random.
/// Re-registers those functions with only the aliases they still own.
fn drop_shadowed_aliases(context: &SessionContext) {
    // A replaced builtin reachable only through an alias (`datetrunc` for the
    // DataFusion `date_trunc`) would also return under its name.
    let orphans: Vec<String> = context
        .state()
        .scalar_functions()
        .iter()
        .filter(|(key, function)| function.name() != key.as_str())
        .filter(|(_, function)| {
            context
                .state()
                .scalar_functions()
                .get(function.name())
                .is_some_and(|current| !Arc::ptr_eq(current, function))
        })
        .map(|(key, _)| key.clone())
        .collect();
    for key in orphans {
        let _ = context.deregister_udf(&key);
    }
    let state = context.state();
    let functions = state.scalar_functions();
    let mut fixed = Vec::new();
    for (key, function) in functions {
        if function.name() != key.as_str() {
            continue;
        }
        let owned: Vec<String> = function
            .aliases()
            .iter()
            .filter(|alias| {
                functions
                    .get(alias.as_str())
                    .is_some_and(|current| Arc::ptr_eq(current, function))
            })
            .cloned()
            .collect();
        if owned.len() != function.aliases().len() {
            fixed.push(ScalarUDF::new_from_impl(OwnedAliases {
                inner: Arc::clone(function),
                aliases: owned,
            }));
        }
    }
    drop(state);
    for function in fixed {
        context.register_udf(function);
    }
}

/// `inner` with a reduced alias list; see [`drop_shadowed_aliases`].
#[derive(Debug)]
struct OwnedAliases {
    inner: Arc<ScalarUDF>,
    aliases: Vec<String>,
}

impl PartialEq for OwnedAliases {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner) && self.aliases == other.aliases
    }
}

impl Eq for OwnedAliases {}

impl std::hash::Hash for OwnedAliases {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.inner.name().hash(state);
        self.aliases.hash(state);
    }
}

impl ScalarUDFImpl for OwnedAliases {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        self.inner.return_field_from_args(args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }

    fn simplify(
        &self,
        args: Vec<Expr>,
        info: &datafusion::logical_expr::simplify::SimplifyContext,
    ) -> Result<datafusion::logical_expr::simplify::ExprSimplifyResult> {
        self.inner.simplify(args, info)
    }

    fn short_circuits(&self) -> bool {
        self.inner.short_circuits()
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.inner.invoke_with_args(args)
    }

    fn documentation(&self) -> Option<&datafusion::logical_expr::Documentation> {
        self.inner.documentation()
    }
}

/// Renames `col=<stand_in>` directories below `root` to Spark's
/// `col=__HIVE_DEFAULT_PARTITION__`, merging into an existing one (append).
/// Data files below a write root (recursing into partition directories),
/// skipping `_SUCCESS`, checksums and other hidden names.
/// Moves every file under `staged` to the same relative path under `root`.
fn promote_staged_output(staged: &std::path::Path, root: &std::path::Path) -> std::io::Result<()> {
    let mut pending = vec![staged.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            // A job with no rows may not create its directory.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        for entry in entries {
            let path = entry?.path();
            if path.is_dir() {
                pending.push(path);
                continue;
            }
            let relative = path.strip_prefix(staged).map_err(std::io::Error::other)?;
            let target = root.join(relative);
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::rename(&path, &target)?;
        }
    }
    Ok(())
}

/// Whether a text data file is compressed, by suffix (as Hadoop picks the
/// codec): `.gz`, `.bz2`, `.xz`, `.zst`.
pub fn compressed_text_file(path: &str) -> bool {
    text_compression_of(path).is_some()
}

fn text_compression_of(
    path: &str,
) -> Option<datafusion::datasource::file_format::file_compression_type::FileCompressionType> {
    use datafusion::datasource::file_format::file_compression_type::FileCompressionType as C;
    let lower = path.to_ascii_lowercase();
    [(".gz", C::GZIP), (".bz2", C::BZIP2), (".xz", C::XZ), (".zst", C::ZSTD)]
        .into_iter()
        .find_map(|(suffix, codec)| lower.ends_with(suffix).then_some(codec))
}

/// The files a streaming file sink's `_spark_metadata` log lists under
/// `root` (latest compaction plus later batches), which are all Spark
/// reads there: files of an interrupted batch stay out. `None` without a
/// log.
pub fn spark_sink_log_files(root: &std::path::Path) -> Option<std::collections::HashSet<std::path::PathBuf>> {
    let log = root.join("_spark_metadata");
    let mut batches: Vec<(u64, bool)> = std::fs::read_dir(&log)
        .ok()?
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            match name.strip_suffix(".compact") {
                Some(id) => id.parse().ok().map(|id| (id, true)),
                None => name.parse().ok().map(|id| (id, false)),
            }
        })
        .collect();
    batches.sort();
    let latest = batches.last()?.0;
    let start = batches.iter().rev().find(|(_, compact)| *compact).map_or(0, |(id, _)| *id);
    let mut files = std::collections::HashSet::new();
    for (id, compact) in batches.into_iter().filter(|(id, _)| (start..=latest).contains(id)) {
        let name = if compact { format!("{id}.compact") } else { id.to_string() };
        let text = std::fs::read_to_string(log.join(name)).ok()?;
        for line in text.lines().skip(1) {
            let Ok(entry) = serde_json::from_str::<serde_json::Value>(line) else {
                continue;
            };
            let Some(path) = entry.get("path").and_then(|path| path.as_str()) else {
                continue;
            };
            let path = path.strip_prefix("file://").or_else(|| path.strip_prefix("file:")).unwrap_or(path);
            let path = std::path::PathBuf::from(spark_percent_decode(path));
            match entry.get("action").and_then(|action| action.as_str()) {
                Some("delete") => {
                    files.remove(&path);
                }
                _ => {
                    files.insert(path);
                }
            }
        }
    }
    Some(files)
}

/// The data files a read of directory `root` takes: those
/// [`spark_output_files`] finds, limited to the ones a streaming file
/// sink's `_spark_metadata` log lists when there is one.
fn spark_input_files(root: &std::path::Path) -> std::collections::HashSet<std::path::PathBuf> {
    let mut files = spark_output_files(root);
    if let Some(logged) = spark_sink_log_files(root) {
        files.retain(|file| logged.contains(file));
    }
    files
}

/// Guard of the per-outer-value LATERAL fallback (SQL and DataFrame):
/// `SPARK_RUST_LATERAL_MAX_{BINDINGS,ROWS,BYTES}` raises it.
pub fn spark_lateral_limit(name: &str, default: usize) -> usize {
    std::env::var(format!("SPARK_RUST_LATERAL_MAX_{name}"))
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

pub fn spark_percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            if let Ok(byte) = u8::from_str_radix(&value[index + 1..index + 3], 16) {
                out.push(byte);
                index += 3;
                continue;
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn spark_output_files(root: &std::path::Path) -> std::collections::HashSet<std::path::PathBuf> {
    let mut files = std::collections::HashSet::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with('_') || name.starts_with('.') {
                continue;
            }
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else {
                files.insert(path);
            }
        }
    }
    files
}

/// Hadoop's local checksum sidecar `.<name>.crc`: `crc\0`, 512 bytes per
/// checksum, then the big-endian CRC32 of each 512-byte chunk.
pub fn write_hadoop_crc(file: &std::path::Path) -> Result<()> {
    let data = std::fs::read(file)?;
    let mut crc = b"crc\0".to_vec();
    crc.extend_from_slice(&512_i32.to_be_bytes());
    for chunk in data.chunks(512) {
        crc.extend_from_slice(&crc32fast::hash(chunk).to_be_bytes());
    }
    let name = file
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    std::fs::write(file.with_file_name(format!(".{name}.crc")), crc)?;
    Ok(())
}

fn uuid_v4_string() -> String {
    let mut bytes = [0u8; 16];
    let _ = getrandom::fill(&mut bytes);
    let hex = bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
    format!(
        "{}-{}-4{}-{:x}{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[13..16],
        8 | (bytes[8] & 0x3),
        &hex[17..20],
        &hex[20..32]
    )
}

fn rename_null_partitions(root: &std::path::Path, stand_in: &str) -> std::io::Result<()> {
    let Ok(entries) = std::fs::read_dir(root) else {
        return Ok(());
    };
    for entry in entries {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let mut dir = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(column) = name.strip_suffix(&format!("={stand_in}")) {
            let target = root.join(format!("{column}=__HIVE_DEFAULT_PARTITION__"));
            if target.exists() {
                for child in std::fs::read_dir(&dir)? {
                    let child = child?;
                    std::fs::rename(child.path(), target.join(child.file_name()))?;
                }
                std::fs::remove_dir(&dir)?;
            } else {
                std::fs::rename(&dir, &target)?;
            }
            dir = target;
        }
        rename_null_partitions(&dir, stand_in)?;
    }
    Ok(())
}

pub fn internal_scalar_udf(name: &str) -> Option<Arc<ScalarUDF>> {
    let udf = match name {
        "spark_double_divide" => ScalarUDF::new_from_impl(spark_division::DoubleDivide::new()),
        "spark_extract_value" => {
            ScalarUDF::new_from_impl(spark_extract_value::SparkExtractValue::new())
        }
        name if spark_decimal_arith::SparkDecimalArithmetic::from_name(name).is_ok() => {
            ScalarUDF::new_from_impl(spark_decimal_arith::SparkDecimalArithmetic::from_name(
                name,
            ).ok()?)
        }
        name if spark_overflow::CheckedArithmetic::from_name(name).is_some() => {
            ScalarUDF::new_from_impl(spark_overflow::CheckedArithmetic::from_name(name)?)
        }
        "spark_update_fields" => {
            ScalarUDF::new_from_impl(spark_extract_value::SparkUpdateFields::new())
        }
        "spark_normalize_maps_for_distinct" => {
            ScalarUDF::new_from_impl(NormalizeMapsForDistinct::new())
        }
        "spark_struct_relabel" => ScalarUDF::new_from_impl(spark_struct_cast::StructRelabel::new()),
        _ => return None,
    };
    Some(Arc::new(udf))
}

/// `java.util.Date#toString` text (`Tue Dec 22 00:50:30 BRT 2026`) in the
/// system time zone, as Spark prints a table's Created Time.
pub fn jvm_date_string(epoch_seconds: i64) -> String {
    use chrono::{TimeZone, Utc};
    let zone = std::env::var("TZ")
        .ok()
        .map(|tz| tz.trim_start_matches(':').to_owned())
        .or_else(|| {
            std::fs::read_link("/etc/localtime").ok().and_then(|path| {
                let path = path.to_string_lossy().into_owned();
                path.split_once("zoneinfo/").map(|(_, zone)| zone.to_owned())
            })
        })
        .or_else(|| std::fs::read_to_string("/etc/timezone").ok().map(|zone| zone.trim().to_owned()));
    let zone = zone
        .and_then(|zone| zone.parse::<chrono_tz::Tz>().ok())
        .unwrap_or(chrono_tz::UTC);
    let Some(utc) = Utc.timestamp_opt(epoch_seconds, 0).single() else {
        return String::new();
    };
    let local = utc.with_timezone(&zone);
    let abbreviation = local.format("%Z").to_string();
    // tzdb spells some zones as offsets; Java keeps its own short names.
    let abbreviation = match (zone.name(), abbreviation.as_str()) {
        (
            "America/Sao_Paulo" | "America/Fortaleza" | "America/Recife" | "America/Bahia"
            | "America/Belem" | "America/Maceio" | "America/Araguaina" | "America/Santarem",
            "-03",
        ) => "BRT".to_owned(),
        ("America/Sao_Paulo", "-02") => "BRST".to_owned(),
        (name, "-03") if name.starts_with("America/Argentina/") || name == "America/Buenos_Aires" => {
            "ART".to_owned()
        }
        _ => abbreviation,
    };
    format!("{} {abbreviation} {}", local.format("%a %b %d %H:%M:%S"), local.format("%Y"))
}

pub fn user_error_message(error: &DataFusionError) -> String {
    let mut error = error;
    let mut diagnostic = None;
    loop {
        error = match error {
            DataFusionError::Context(_, inner) => inner,
            DataFusionError::Diagnostic(found, inner) => {
                diagnostic = diagnostic.or(Some(found.as_ref()));
                inner
            }
            _ => break,
        };
    }
    // DataFusion's "table 'catalog.schema.name' not found".
    let missing_table = match error {
        DataFusionError::Plan(message) => message
            .strip_prefix("table '")
            .and_then(|rest| rest.strip_suffix("' not found")),
        _ => None,
    };
    if let Some(name) = missing_table {
        let name = name
            .strip_prefix("datafusion.public.")
            .or_else(|| name.strip_prefix("datafusion."))
            .unwrap_or(name);
        let quoted: Vec<String> = name.split('.').map(|part| format!("`{part}`")).collect();
        return format!(
            "[TABLE_OR_VIEW_NOT_FOUND] The table or view {} cannot be found. Verify the spelling and correctness of the schema and catalog.",
            quoted.join(".")
        );
    }
    let text = match error {
        DataFusionError::Execution(message) | DataFusionError::Plan(message) => message.clone(),
        DataFusionError::External(inner) => inner.to_string(),
        other => other.to_string(),
    };
    if text.starts_with('[') {
        return text;
    }
    if let Some(spark) = spark_planning_errors::spark_planning_error(&text, diagnostic) {
        return spark;
    }
    // DataFusion's `map` constructor.
    if text.ends_with("map key cannot be null") {
        return "[NULL_MAP_KEY] Cannot use null as map key. SQLSTATE: 2200E".to_owned();
    }
    if let Some(key) = text.strip_prefix("map key must be unique, duplicate key found: ") {
        return user_error_message(&crate::map_from_arrays::duplicate_map_key(key));
    }
    // datafusion-spark's `slice`.
    if text == "Start index must not be zero" {
        return "[INVALID_PARAMETER_VALUE.START] The value of parameter(s) `start` in `slice` is invalid: Expects a positive or a negative value for `start`, but got 0. SQLSTATE: 22023".to_owned();
    }
    // Arrow's negation of the minimum integer, Spark's `UnaryMinus` overflow.
    if text.contains("Overflow happened on: - ") {
        return "[ARITHMETIC_OVERFLOW] overflow. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error. SQLSTATE: 22003".to_owned();
    }
    // A Spark error raised under another wrapper (e.g. inside an aggregate).
    for wrapper in ["Execution error: [", "Error during planning: ["] {
        if let Some(start) = text.find(wrapper) {
            return text[start + wrapper.len() - 1..].to_owned();
        }
    }
    // Cluster job failures embed the task error as `...Execution("[CLASS] ...")...`.
    if let Some(start) = text.find("(\"[") {
        let inner = &text[start + 2..];
        if let Some(end) = inner.find("\")") {
            return inner[..end].replace("\\\"", "\"").replace("\\\\", "\\");
        }
    }
    let between = |text: &str, start: &str, end: &str| -> Option<String> {
        let rest = &text[text.find(start)? + start.len()..];
        Some(rest[..rest.find(end)?].to_owned())
    };
    if let DataFusionError::SQL(..) = error {
        if text.contains("found: EOF") {
            // The Connect layer adds the position (the end of the text).
            return "[PARSE_SYNTAX_ERROR] Syntax error at or near end of input. SQLSTATE: 42601"
                .to_owned();
        }
        if let Some(token) = between(&text, "found: ", " at Line") {
            // sqlparser's `at Line: L, Column: C` (1-based), Spark's `pos` 0-based.
            // The last `at Line:` is sqlparser's (a token may contain one).
            let at = text
                .rsplit_once(" at Line: ")
                .map(|(_, place)| place.to_owned())
                .and_then(|place| {
                    let (line, column) = place.split_once(", Column: ")?;
                    let column: usize = column
                        .trim_end_matches(|c: char| !c.is_ascii_digit())
                        .trim()
                        .parse()
                        .ok()?;
                    let line: usize = line.trim().parse().ok()?;
                    Some(format!(" (line {line}, pos {})", column.saturating_sub(1)))
                })
                .unwrap_or_default();
            // ANTLR's hint for a token after a whole statement (the Connect
            // layer keeps it for a last token only).
            let hint = if text.contains("Expected: end of statement, found: ") {
                format!(": extra input '{token}'")
            } else {
                String::new()
            };
            return format!(
                "[PARSE_SYNTAX_ERROR] Syntax error at or near '{token}'{hint}. SQLSTATE: 42601{at}"
            );
        }
        return format!("[PARSE_SYNTAX_ERROR] Syntax error: {text}. SQLSTATE: 42601");
    }
    if let Some(name) = text.strip_prefix("This feature is not implemented: Unsupported SQL type ") {
        return format!(
            "[UNSUPPORTED_DATATYPE] Unsupported data type \"{}\". SQLSTATE: 0A000",
            name.trim().to_ascii_uppercase()
        );
    }
    if let Some(name) = between(&text, "Invalid function '", "'") {
        if ["range", "collations", "sql_keywords", "python_worker_logs"].contains(&name.to_ascii_lowercase().as_str()) {
            return format!(
                "[NOT_A_SCALAR_FUNCTION] `{name}` appears as a scalar expression here, but the function was defined as a table function. Please update the query to move the function call into the FROM clause, or redefine `{name}` as a scalar function instead. SQLSTATE: 42887"
            );
        }
        return format!(
            "[UNRESOLVED_ROUTINE] Cannot resolve routine `{name}` on search path [`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]. SQLSTATE: 42883"
        );
    }
    let not_found = match error.find_root() {
        DataFusionError::SchemaError(schema_error, _) => match schema_error.as_ref() {
            datafusion::common::SchemaError::FieldNotFound {
                field,
                valid_fields,
            } => Some((field, valid_fields)),
            _ => None,
        },
        _ => None,
    };
    if let Some((field, valid_fields)) = not_found {
        let quote = |relation: Option<&datafusion::common::TableReference>, name: &str| {
            let mut parts: Vec<String> = relation
                .map(|r| r.to_vec().into_iter().map(|p| format!("`{p}`")).collect())
                .unwrap_or_default();
            parts.push(format!("`{name}`"));
            parts.join(".")
        };
        let qualified = field.relation.is_some();
        let shown = quote(field.relation.as_ref(), &field.name);
        // Spark suggests up to five visible columns, closest names first.
        let mut candidates: Vec<String> = Vec::new();
        for column in valid_fields {
            let candidate = if qualified {
                quote(column.relation.as_ref(), &column.name)
            } else {
                quote(None, &column.name)
            };
            if !column.name.starts_with("__") && !candidates.contains(&candidate) {
                candidates.push(candidate);
            }
        }
        if candidates.is_empty() {
            return format!(
                "[UNRESOLVED_COLUMN.WITHOUT_SUGGESTION] A column, variable, or function parameter with name {shown} cannot be resolved.  SQLSTATE: 42703"
            );
        }
        let plain = |s: &str| s.replace('`', "");
        // Spark: closest first, ties in name order.
        candidates.sort_by_cached_key(|candidate| {
            (
                datafusion::common::utils::datafusion_strsim::levenshtein(&plain(candidate), &plain(&shown)),
                candidate.clone(),
            )
        });
        candidates.truncate(5);
        return format!(
            "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name {shown} cannot be resolved. Did you mean one of the following? [{}]. SQLSTATE: 42703",
            candidates.join(", ")
        );
    }
    if let Some(name) = between(&text, "No field named ", ".") {
        let name = name.trim_matches('"');
        return format!(
            "[UNRESOLVED_COLUMN.WITHOUT_SUGGESTION] A column, variable, or function parameter with name `{name}` cannot be resolved.  SQLSTATE: 42703"
        );
    }
    // `/` and `div` raise DIVIDE_BY_ZERO themselves; Arrow's error is `%`/pmod.
    if text.contains("Divide by zero error") {
        return "[REMAINDER_BY_ZERO] Remainder by zero. Use `try_mod` to tolerate divisor being 0 and return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error. SQLSTATE: 22012".to_owned();
    }
    if let Some(value) = between(&text, "Error parsing timestamp from '", "'") {
        return format!(
            "[CAST_INVALID_INPUT] The value '{value}' of the type \"STRING\" cannot be cast to \"TIMESTAMP\" because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead. SQLSTATE: 22018"
        );
    }
    if text.contains("Unable to cast to Date32") {
        return "[CAST_INVALID_INPUT] The value of the type \"STRING\" cannot be cast to \"DATE\" because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead. SQLSTATE: 22018".to_owned();
    }
    if text.contains("invalid date fields") {
        return "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for date fields: the year, month or day is out of range. SQLSTATE: 22023".to_owned();
    }
    // DataFusion lists what the SELECT may use: only aggregate calls means
    // there is no GROUP BY.
    if let Some(column) = between(&text, "column \"", "\" must appear in the GROUP BY clause") {
        let allowed = between(&text, "currently only \"", "\" appears").unwrap_or_default();
        let aggregate = |item: &str| {
            let Some((name, _)) = item.split_once('(') else {
                return false;
            };
            let name = name.to_ascii_lowercase();
            const SPARK_AGGREGATES: &[&str] = &[
                "collect_list", "collect_set", "first", "last", "any_value", "count_if",
                "bool_and", "bool_or", "every", "some", "any", "max_by", "min_by", "percentile",
                "percentile_approx", "approx_percentile", "mode", "try_sum", "try_avg",
                "kurtosis", "skewness", "listagg", "approx_count_distinct", "histogram_numeric",
                "variance", "stddev",
            ];
            SPARK_AGGREGATES.contains(&name.as_str())
                || datafusion::functions_aggregate::all_default_aggregate_functions()
                    .iter()
                    .any(|udaf| {
                        udaf.name() == name || udaf.aliases().iter().any(|alias| *alias == name)
                    })
        };
        if allowed.split(", ").all(aggregate) {
            return "[MISSING_GROUP_BY] The query does not include a GROUP BY clause. Add GROUP BY or turn it into the window functions using OVER clauses. SQLSTATE: 42803".to_owned();
        }
        let column = column.rsplit('.').next().unwrap_or(&column);
        return format!(
            "[MISSING_AGGREGATION] The non-aggregating expression \"{column}\" is based on columns which are not participating in the GROUP BY clause.\nAdd the columns or the expression to the GROUP BY, aggregate the expression, or use \"any_value({column})\" if you do not care which of the values within a group is returned. SQLSTATE: 42803"
        );
    }
    // A value out of a DECIMAL's range. Arrow shows it rounded to the target
    // scale; Spark shows the input. Trailing zeros are dropped, which gives
    // Spark's text for whole numbers (the common case).
    let out_of_decimal_range = |value: &str, precision: &str, scale: &str| {
        let value = match value.split_once('.') {
            Some((whole, fraction)) if fraction.bytes().all(|b| b == b'0') => whole,
            _ => value,
        };
        format!(
            "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION]  {value} cannot be represented as Decimal({precision}, {scale}). If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error, and return NULL instead. SQLSTATE: 22003"
        )
    };
    for (word, bound) in [("large", "Max"), ("small", "Min")] {
        let marker = format!(" is too {word} to store in a Decimal128 of precision ");
        if let Some((head, rest)) = text.split_once(&marker) {
            let value = head.rsplit(' ').next().unwrap_or(head);
            if let Some((precision, limit)) = rest.split_once(&format!(". {bound} is ")) {
                let limit = limit.split_whitespace().next().unwrap_or(limit);
                let scale = limit.split_once('.').map_or(0, |(_, f)| f.len());
                return out_of_decimal_range(value, precision, &scale.to_string());
            }
        }
    }
    if let Some(value) = between(&text, "Cannot cast string '", "' to value of Decimal128(") {
        if value.trim().parse::<f64>().is_ok() {
            if let Some(args) = between(
                &text,
                &format!("Cannot cast string '{value}' to value of Decimal128("),
                ")",
            ) {
                if let Some((precision, scale)) = args.split_once(',') {
                    return out_of_decimal_range(value.trim(), precision.trim(), scale.trim());
                }
            }
        }
    }
    for prefix in ["Cannot cast value '", "Cannot cast string '"] {
        if let Some(value) = between(&text, prefix, "' to value of ") {
            // Arrow names the target type after the value: show Spark's name.
            let target = between(&text, &format!("{prefix}{value}' to value of "), " type")
                .and_then(|arrow| {
                    if let Some(args) = arrow.strip_prefix("Decimal128(") {
                        let args = args.strip_suffix(')')?.replace(' ', "");
                        return Some(format!("DECIMAL({args})"));
                    }
                    Some(match arrow.as_str() {
                        "Int8" => "TINYINT",
                        "Int16" => "SMALLINT",
                        "Int32" => "INT",
                        "Int64" => "BIGINT",
                        "Float32" => "FLOAT",
                        "Float64" => "DOUBLE",
                        "Boolean" => "BOOLEAN",
                        "Date32" => "DATE",
                        time if time.starts_with("Time64(") => "TIME(6)",
                        _ => return None,
                    }
                    .to_owned())
                })
                .map(|name| format!(" to \"{name}\""))
                .unwrap_or_default();
            return format!(
                "[CAST_INVALID_INPUT] The value '{value}' of the type \"STRING\" cannot be cast{target} because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead. SQLSTATE: 22018"
            );
        }
    }
    if let Some(value) = between(&text, "Can't cast value ", " to type ") {
        let target = text
            .split(" to type ")
            .nth(1)
            .map(|rest| rest.split_whitespace().next().unwrap_or(rest))
            .unwrap_or("");
        let spark_target = match target {
            "Int8" => "TINYINT",
            "Int16" => "SMALLINT",
            "Int32" => "INT",
            "Int64" => "BIGINT",
            "Float32" => "FLOAT",
            other if other.starts_with("Decimal") => "DECIMAL",
            other => other,
        };
        let (literal, source) = if value.contains(['.', 'e', 'E']) {
            let text = value
                .parse::<f64>()
                .map_or(value.clone(), spark_complex_string::java_double_string);
            (format!("{text}D"), "DOUBLE")
        } else {
            (format!("{value}L"), "BIGINT")
        };
        return format!(
            "[CAST_OVERFLOW] The value {literal} of the type \"{source}\" cannot be cast to \"{spark_target}\" due to an overflow. Use `try_cast` to tolerate overflow and return NULL instead. SQLSTATE: 22003"
        );
    }
    if let Some(rest) = text
        .find("The index ")
        .map(|at| &text[at..])
        .filter(|rest| rest.contains(" is out of bounds. The array has "))
    {
        let sentence = rest.split_once(" elements.").map_or(rest, |(head, _)| head);
        return format!(
            "[INVALID_ARRAY_INDEX] {sentence} elements. Use the SQL function `get()` to tolerate accessing element at invalid index and return NULL instead. SQLSTATE: 22003"
        );
    }
    error.to_string()
}

/// Constrói `make_timestamp_ntz` com campos numéricos ou DATE e TIME.
pub fn make_timestamp_ntz(arguments: Vec<Expr>) -> Expr {
    ScalarUDF::new_from_impl(MakeTimestampNtzFunction::new(false)).call(arguments)
}

/// Constrói a variante tolerante `try_make_timestamp_ntz`.
pub fn try_make_timestamp_ntz(arguments: Vec<Expr>) -> Expr {
    ScalarUDF::new_from_impl(MakeTimestampNtzFunction::new(true)).call(arguments)
}

/// Constrói `make_timestamp`, usando `spark.sql.timestampType` para LTZ/NTZ.
pub fn make_timestamp(arguments: Vec<Expr>) -> Expr {
    ScalarUDF::new_from_impl(MakeTimestampFunction::new(
        false,
        Arc::new(AtomicBool::new(false)),
        None,
    ))
    .call(arguments)
}

/// Constrói a variante tolerante `try_make_timestamp`.
pub fn try_make_timestamp(arguments: Vec<Expr>) -> Expr {
    ScalarUDF::new_from_impl(MakeTimestampFunction::new(
        true,
        Arc::new(AtomicBool::new(false)),
        None,
    ))
    .call(arguments)
}

/// Constrói `make_timestamp_ltz` com campos numéricos ou DATE e TIME.
pub fn make_timestamp_ltz(arguments: Vec<Expr>) -> Expr {
    ScalarUDF::new_from_impl(MakeTimestampLtzFunction::new(false)).call(arguments)
}

/// Constrói a variante tolerante `try_make_timestamp_ltz`.
pub fn try_make_timestamp_ltz(arguments: Vec<Expr>) -> Expr {
    ScalarUDF::new_from_impl(MakeTimestampLtzFunction::new(true)).call(arguments)
}

/// Constrói uma data Spark a partir dos campos ano, mês e dia.
pub fn make_date(year: Expr, month: Expr, day: Expr) -> Expr {
    ScalarUDF::new_from_impl(SparkDateTimeConstructor::new(
        SparkDateTimeConstructorKind::Date,
    ))
    .call(vec![year, month, day])
}

/// Constrói um horário Spark a partir de hora, minuto e segundo decimal.
pub fn make_time(hour: Expr, minute: Expr, second: Expr) -> Expr {
    ScalarUDF::new_from_impl(SparkDateTimeConstructor::new(
        SparkDateTimeConstructorKind::Time,
    ))
    .call(vec![hour, minute, second])
}

/// Constrói uma data a partir dos dias decorridos desde 1970-01-01.
pub fn date_from_unix_date(days: Expr) -> Expr {
    ScalarUDF::new_from_impl(DateFromUnixDateFunction::new()).call(vec![days])
}

/// Retorna o nome abreviado em inglês do dia de uma data ou timestamp.
pub fn dayname(expression: Expr) -> Expr {
    ScalarUDF::new_from_impl(DayNameFunction::new()).call(vec![expression])
}

pub fn months_between(date1: Expr, date2: Expr, round_off: Option<Expr>) -> Expr {
    let mut arguments = vec![date1, date2];
    if let Some(round_off) = round_off {
        arguments.push(round_off);
    }
    ScalarUDF::new_from_impl(MonthsBetweenFunction::new()).call(arguments)
}

pub fn date_format(expression: Expr, pattern: Expr) -> Expr {
    ScalarUDF::new_from_impl(DateFormatFunction::new()).call(vec![expression, pattern])
}

pub fn from_unixtime(seconds: Expr, format: Option<Expr>) -> Expr {
    let mut arguments = vec![seconds];
    if let Some(format) = format {
        arguments.push(format);
    }
    ScalarUDF::new_from_impl(FromUnixTimeFunction::new()).call(arguments)
}

pub fn unix_timestamp(expression: Expr, format: Option<Expr>) -> Expr {
    let mut arguments = vec![expression];
    if let Some(format) = format {
        arguments.push(format);
    }
    ScalarUDF::new_from_impl(UnixTimestampFunction::new("unix_timestamp")).call(arguments)
}

pub fn to_unix_timestamp(expression: Expr, format: Option<Expr>) -> Expr {
    let mut arguments = vec![expression];
    if let Some(format) = format {
        arguments.push(format);
    }
    ScalarUDF::new_from_impl(UnixTimestampFunction::new("to_unix_timestamp")).call(arguments)
}

pub fn convert_timezone(
    source_timezone: Option<Expr>,
    target_timezone: Expr,
    source_timestamp: Expr,
) -> Expr {
    let arguments = match source_timezone {
        Some(source_timezone) => vec![source_timezone, target_timezone, source_timestamp],
        None => vec![target_timezone, source_timestamp],
    };
    ScalarUDF::new_from_impl(ConvertTimezoneFunction::new()).call(arguments)
}

pub fn curdate() -> Expr {
    ScalarUDF::new_from_impl(SparkClockAliasFunction::new(
        "curdate",
        datafusion::arrow::datatypes::DataType::Date32,
    ))
    .call(vec![])
}

pub fn localtimestamp() -> Expr {
    ScalarUDF::new_from_impl(SparkCurrentClockFunction::new(
        SparkCurrentClockKind::LocalTimestamp,
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    ))
    .call(vec![])
}

pub fn current_time(precision: Option<Expr>) -> Expr {
    let function = ScalarUDF::new_from_impl(SparkCurrentClockFunction::new(
        SparkCurrentClockKind::Time,
        Arc::new(AtomicBool::new(true)),
        Arc::new(AtomicBool::new(false)),
    ));
    function.call(precision.into_iter().collect())
}

pub fn current_timestamp(precision: Option<Expr>) -> Expr {
    let function = ScalarUDF::new_from_impl(SparkCurrentClockFunction::new(
        SparkCurrentClockKind::Timestamp,
        Arc::new(AtomicBool::new(true)),
        Arc::new(AtomicBool::new(false)),
    ));
    function.call(precision.into_iter().collect())
}

pub fn current_timezone() -> Expr {
    ScalarUDF::new_from_impl(CurrentTimezoneFunction::new()).call(vec![])
}

fn calendar_extract_expr(field: SparkCalendarField, expression: Expr) -> Expr {
    ScalarUDF::new_from_impl(SparkCalendarExtractFunction::new(field)).call(vec![expression])
}

pub fn year(expression: Expr) -> Expr {
    calendar_extract_expr(SparkCalendarField::Year, expression)
}

pub fn month(expression: Expr) -> Expr {
    calendar_extract_expr(SparkCalendarField::Month, expression)
}

pub fn day(expression: Expr) -> Expr {
    calendar_extract_expr(SparkCalendarField::Day, expression)
}

pub fn dayofmonth(expression: Expr) -> Expr {
    calendar_extract_expr(SparkCalendarField::DayOfMonth, expression)
}

pub fn dayofweek(expression: Expr) -> Expr {
    calendar_extract_expr(SparkCalendarField::DayOfWeek, expression)
}

pub fn dayofyear(expression: Expr) -> Expr {
    calendar_extract_expr(SparkCalendarField::DayOfYear, expression)
}

pub fn weekday(expression: Expr) -> Expr {
    calendar_extract_expr(SparkCalendarField::Weekday, expression)
}

pub fn weekofyear(expression: Expr) -> Expr {
    calendar_extract_expr(SparkCalendarField::WeekOfYear, expression)
}

pub fn quarter(expression: Expr) -> Expr {
    calendar_extract_expr(SparkCalendarField::Quarter, expression)
}

pub fn time_from_micros(micros: Expr) -> Expr {
    time_epoch_expr(SparkTimeEpochOperation::FromMicros, micros)
}

pub fn time_from_millis(millis: Expr) -> Expr {
    time_epoch_expr(SparkTimeEpochOperation::FromMillis, millis)
}

pub fn time_from_seconds(seconds: Expr) -> Expr {
    time_epoch_expr(SparkTimeEpochOperation::FromSeconds, seconds)
}

pub fn time_to_micros(time: Expr) -> Expr {
    time_epoch_expr(SparkTimeEpochOperation::ToMicros, time)
}

pub fn time_to_millis(time: Expr) -> Expr {
    time_epoch_expr(SparkTimeEpochOperation::ToMillis, time)
}

pub fn time_to_seconds(time: Expr) -> Expr {
    time_epoch_expr(SparkTimeEpochOperation::ToSeconds, time)
}

pub fn time_trunc(unit: Expr, time: Expr) -> Expr {
    ScalarUDF::new_from_impl(TimeTruncFunction::new()).call(vec![unit, time])
}

pub fn time_diff(unit: Expr, start: Expr, end: Expr) -> Expr {
    ScalarUDF::new_from_impl(TimeDiffFunction::new()).call(vec![unit, start, end])
}

fn time_epoch_expr(operation: SparkTimeEpochOperation, expression: Expr) -> Expr {
    ScalarUDF::new_from_impl(SparkTimeEpochFunction::new(operation)).call(vec![expression])
}

/// Constrói timestamp a partir de microssegundos desde a época Unix.
pub fn timestamp_micros(expression: Expr) -> Expr {
    timestamp_epoch_expr(EpochTimestampUnit::Micros, expression)
}

/// Constrói timestamp a partir de milissegundos desde a época Unix.
pub fn timestamp_millis(expression: Expr) -> Expr {
    timestamp_epoch_expr(EpochTimestampUnit::Millis, expression)
}

/// Constrói timestamp a partir de segundos fracionários desde a época Unix.
pub fn timestamp_seconds(expression: Expr) -> Expr {
    timestamp_epoch_expr(EpochTimestampUnit::Seconds, expression)
}

fn timestamp_epoch_expr(unit: EpochTimestampUnit, expression: Expr) -> Expr {
    ScalarUDF::new_from_impl(EpochTimestampFunction::new(
        unit,
        None,
        Arc::new(AtomicBool::new(false)),
    ))
    .call(vec![expression])
}

/// Constrói a expressão nativa Spark `to_base32(bin)`.
pub fn to_base32(expression: Expr) -> Expr {
    ScalarUDF::new_from_impl(Base32Function::new(true)).call(vec![expression])
}

/// Constrói a expressão Spark `reverse` para texto, bytes ou arrays.
pub fn spark_reverse(expression: Expr) -> Expr {
    ScalarUDF::new_from_impl(reverse::ReverseFunction::new()).call(vec![expression])
}

/// Constrói a expressão nativa Spark `from_base32(str)`.
pub fn from_base32(expression: Expr) -> Expr {
    ScalarUDF::new_from_impl(Base32Function::new(false)).call(vec![expression])
}

/// Constrói `jaro_winkler_similarity(left, right)` com semântica Spark nativa.
pub fn jaro_winkler_similarity(left: Expr, right: Expr) -> Expr {
    ScalarUDF::new_from_impl(JaroWinklerFunction::new()).call(vec![left, right])
}

/// Constrói a validação estrita `validate_utf8(str)`.
pub fn validate_utf8(expression: Expr) -> Expr {
    ScalarUDF::new_from_impl(ValidateUtf8Function::new(true)).call(vec![expression])
}

/// Constrói a validação tolerante `try_validate_utf8(str)`.
pub fn try_validate_utf8(expression: Expr) -> Expr {
    ScalarUDF::new_from_impl(ValidateUtf8Function::new(false)).call(vec![expression])
}

/// Constrói a função Spark `vector_cosine_similarity(left, right)`.
pub fn vector_cosine_similarity(left: Expr, right: Expr) -> Expr {
    ScalarUDF::new_from_impl(SparkVectorScalarFunction::new(
        SparkVectorScalarKind::CosineSimilarity,
    ))
    .call(vec![left, right])
}

/// Constrói a função Spark `vector_inner_product(left, right)`.
pub fn vector_inner_product(left: Expr, right: Expr) -> Expr {
    ScalarUDF::new_from_impl(SparkVectorScalarFunction::new(
        SparkVectorScalarKind::InnerProduct,
    ))
    .call(vec![left, right])
}

/// Constrói a função Spark `vector_l2_distance(left, right)`.
pub fn vector_l2_distance(left: Expr, right: Expr) -> Expr {
    ScalarUDF::new_from_impl(SparkVectorScalarFunction::new(
        SparkVectorScalarKind::L2Distance,
    ))
    .call(vec![left, right])
}

/// Constrói `vector_norm(vector[, degree])`; o grau padrão Spark é 2.0.
pub fn vector_norm(vector: Expr, degree: Option<Expr>) -> Expr {
    let mut arguments = vec![vector];
    if let Some(degree) = degree {
        arguments.push(degree);
    }
    ScalarUDF::new_from_impl(SparkVectorScalarFunction::new(SparkVectorScalarKind::Norm))
        .call(arguments)
}

/// Constrói `vector_normalize(vector[, degree])`; o grau padrão Spark é 2.0.
pub fn vector_normalize(vector: Expr, degree: Option<Expr>) -> Expr {
    let mut arguments = vec![vector];
    if let Some(degree) = degree {
        arguments.push(degree);
    }
    ScalarUDF::new_from_impl(SparkVectorScalarFunction::new(
        SparkVectorScalarKind::Normalize,
    ))
    .call(arguments)
}

/// Constrói a agregação Spark `vector_avg(vector)`.
pub fn vector_avg(vector: Expr) -> Expr {
    AggregateUDF::new_from_impl(SparkVectorAggregateFunction::new(
        SparkVectorAggregateKind::Average,
    ))
    .call(vec![vector])
}

/// Constrói a agregação Spark `vector_sum(vector)`.
pub fn vector_sum(vector: Expr) -> Expr {
    AggregateUDF::new_from_impl(SparkVectorAggregateFunction::new(
        SparkVectorAggregateKind::Sum,
    ))
    .call(vec![vector])
}

/// Constrói a agregação Spark `count_if(predicate)` para SQL e Connect.
pub fn count_if(predicate: Expr) -> Expr {
    AggregateUDF::new_from_impl(CountIfFunction::new()).call(vec![predicate])
}

/// Constrói a expressão `regexp_substr(input, pattern)` em Rust.
pub fn regexp_substr(input: Expr, pattern: Expr) -> Expr {
    ScalarUDF::new_from_impl(RegexpSubstrFunction::new()).call(vec![input, pattern])
}

/// Constrói `regexp_extract_all(input, pattern[, group_index])` em Rust.
pub fn regexp_extract_all(input: Expr, pattern: Expr, group_index: Option<Expr>) -> Expr {
    let mut arguments = vec![input, pattern];
    if let Some(group_index) = group_index {
        arguments.push(group_index);
    }
    ScalarUDF::new_from_impl(RegexpExtractAllFunction::new()).call(arguments)
}

/// Constrói `regexp_extract(input, pattern[, group_index])` em Rust.
pub fn regexp_extract(input: Expr, pattern: Expr, group_index: Option<Expr>) -> Expr {
    let mut arguments = vec![input, pattern];
    if let Some(group_index) = group_index {
        arguments.push(group_index);
    }
    ScalarUDF::new_from_impl(RegexpExtractFunction::new()).call(arguments)
}

/// Constrói `regexp_count(input, pattern)` em Rust.
pub fn regexp_count(input: Expr, pattern: Expr) -> Expr {
    ScalarUDF::new_from_impl(RegexpCountFunction::new()).call(vec![input, pattern])
}

/// Constrói `regexp_instr(input, pattern[, group_index])` como expressão Rust.
pub fn regexp_instr(input: Expr, pattern: Expr, group_index: Option<Expr>) -> Expr {
    let mut arguments = vec![input, pattern];
    if let Some(group_index) = group_index {
        arguments.push(group_index);
    }
    ScalarUDF::new_from_impl(RegexpInstrFunction::new()).call(arguments)
}

/// Constrói `regexp_replace(input, pattern, replacement[, position])` em Rust.
pub fn regexp_replace(
    input: Expr,
    pattern: Expr,
    replacement: Expr,
    position: Option<Expr>,
) -> Expr {
    let mut arguments = vec![input, pattern, replacement];
    if let Some(position) = position {
        arguments.push(position);
    }
    ScalarUDF::new_from_impl(RegexpReplaceFunction::new()).call(arguments)
}

/// Constrói `regexp_like(input, pattern)` em Rust; `regexp` e `rlike` são aliases.
pub fn regexp_like(input: Expr, pattern: Expr) -> Expr {
    ScalarUDF::new_from_impl(RegexpLikeFunction::new()).call(vec![input, pattern])
}

/// Constrói a igualdade null-safe do Spark (`equal_null`) como operador nativo.
///
/// Ao contrário de `=`, o resultado é sempre não nulo: dois nulos são iguais e
/// um único nulo torna o resultado falso. O operador também preserva a
/// comparação tipada do DataFusion para valores não nulos.
pub fn equal_null(left: Expr, right: Expr) -> Expr {
    Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr::new(
        Box::new(left),
        datafusion::logical_expr::Operator::IsNotDistinctFrom,
        Box::new(right),
    ))
}

/// Substitui valores nulos por zero mantendo o tipo numérico da expressão.
pub fn zeroifnull(expression: Expr) -> Expr {
    ScalarUDF::new_from_impl(ZeroNullFunction::new("zeroifnull", false)).call(vec![expression])
}

/// Converte zero em nulo mantendo o tipo numérico da expressão.
pub fn nullifzero(expression: Expr) -> Expr {
    ScalarUDF::new_from_impl(ZeroNullFunction::new("nullifzero", true)).call(vec![expression])
}

impl ScalarUDFImpl for MapContainsKeyFunction {
    fn name(&self) -> &str {
        "map_contains_key"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::DataType;

        match argument_types {
            [DataType::Map(_, _), _] => Ok(DataType::Boolean),
            [data_type, _] => Err(DataFusionError::Plan(format!(
                "map_contains_key requires MAP as its first argument, received {data_type}"
            ))),
            _ => Err(DataFusionError::Plan(
                "map_contains_key requires a map and a key".into(),
            )),
        }
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{Array, BooleanArray, MapArray};
        use datafusion::arrow::compute::cast;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;

        let [map_value, key_value] = args.args.as_slice() else {
            return Err(DataFusionError::Plan(
                "map_contains_key requires a map and a key".into(),
            ));
        };
        let maps = map_value.to_array(args.number_rows)?;
        let keys = key_value.to_array(args.number_rows)?;
        let maps = maps.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
            DataFusionError::Internal("MAP type did not contain a MapArray".into())
        })?;
        let keys = if keys.data_type() == maps.key_type() {
            keys
        } else {
            cast(&keys, maps.key_type())?
        };
        let mut results = Vec::with_capacity(args.number_rows);
        for row in 0..args.number_rows {
            let key = ScalarValue::try_from_array(&keys, row)?;
            if maps.is_null(row) || key.is_null() {
                results.push(None);
                continue;
            }
            let start = maps.value_offsets()[row] as usize;
            let end = maps.value_offsets()[row + 1] as usize;
            let mut found = false;
            for entry in start..end {
                if map_key_values_equal(&ScalarValue::try_from_array(maps.keys(), entry)?, &key) {
                    found = true;
                    break;
                }
            }
            results.push(Some(found));
        }
        Ok(ColumnarValue::Array(std::sync::Arc::new(
            BooleanArray::from(results),
        )))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct MapConcatFunction {
    signature: Signature,
}

impl MapConcatFunction {
    fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for MapConcatFunction {
    fn name(&self) -> &str {
        "map_concat"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// NULL only when an input map is (Spark's `MapConcat.nullable`).
    fn return_field_from_args(
        &self,
        args: ReturnFieldArgs,
    ) -> Result<std::sync::Arc<datafusion::arrow::datatypes::Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Ok(std::sync::Arc::new(
            datafusion::arrow::datatypes::Field::new(
                self.name(),
                self.return_type(&types)?,
                args.arg_fields.iter().any(|field| field.is_nullable()),
            ),
        ))
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::{DataType, Field, Fields};

        if argument_types.is_empty() {
            return Err(DataFusionError::Plan(
                "map_concat requires one or more MAP arguments".into(),
            ));
        }
        let mut key_types = Vec::with_capacity(argument_types.len());
        let mut value_types = Vec::with_capacity(argument_types.len());
        // Spark: `valueContainsNull` of any input.
        let mut values_nullable = false;
        for data_type in argument_types {
            let DataType::Map(entries, _) = data_type else {
                return Err(DataFusionError::Plan(format!(
                    "map_concat requires MAP arguments, received {data_type}"
                )));
            };
            let DataType::Struct(fields) = entries.data_type() else {
                return Err(DataFusionError::Plan(
                    "map_concat requires two-field MAP entries".into(),
                ));
            };
            if fields.len() != 2 {
                return Err(DataFusionError::Plan(
                    "map_concat requires two-field MAP entries".into(),
                ));
            }
            key_types.push(fields[0].data_type().clone());
            value_types.push(fields[1].data_type().clone());
            values_nullable |= fields[1].is_nullable();
        }
        let key_type =
            datafusion::logical_expr::type_coercion::binary::type_union_resolution(&key_types)
                .ok_or_else(|| {
                    DataFusionError::Plan("map_concat key types do not have a common type".into())
                })?;
        let value_type =
            datafusion::logical_expr::type_coercion::binary::type_union_resolution(&value_types)
                .ok_or_else(|| {
                    DataFusionError::Plan("map_concat value types do not have a common type".into())
                })?;
        let fields = Fields::from(vec![
            Field::new("key", key_type, false),
            Field::new("value", value_type, values_nullable),
        ]);
        Ok(DataType::Map(
            std::sync::Arc::new(Field::new("entries", DataType::Struct(fields), false)),
            false,
        ))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{Array, MapArray, StructArray};
        use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::common::config::MapKeyDedupPolicy;
        use datafusion::logical_expr::ColumnarValue;

        if args.args.is_empty() {
            return Err(DataFusionError::Plan(
                "map_concat requires one or more MAP arguments".into(),
            ));
        }
        let raw_arrays = args
            .args
            .iter()
            .map(|argument| argument.to_array(args.number_rows))
            .collect::<Result<Vec<_>>>()?;
        let output_type = self.return_type(
            &raw_arrays
                .iter()
                .map(|array| array.data_type().clone())
                .collect::<Vec<_>>(),
        )?;
        let arrays = raw_arrays
            .iter()
            .map(|array| cast(array, &output_type).map_err(DataFusionError::from))
            .collect::<Result<Vec<_>>>()?;
        let maps = arrays
            .iter()
            .map(|array| {
                array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                    DataFusionError::Internal("MAP type did not contain a MapArray".into())
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let (entries_field, ordered) = match maps[0].data_type() {
            DataType::Map(field, ordered) => (field.clone(), *ordered),
            _ => unreachable!("MapArray always has MAP data type"),
        };
        let key_fields = match entries_field.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => fields,
            data_type => {
                return Err(DataFusionError::Internal(format!(
                    "MAP entries must be a two-field struct, received {data_type}"
                )));
            }
        };
        let last_value_wins =
            args.config_options.spark.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
        let mut output_keys = Vec::new();
        let mut output_values = Vec::new();
        let mut offsets = Vec::with_capacity(args.number_rows + 1);
        let mut validity = Vec::with_capacity(args.number_rows);
        offsets.push(0_i32);

        for row in 0..args.number_rows {
            if maps.iter().any(|map| map.is_null(row)) {
                validity.push(false);
                offsets.push(i32::try_from(output_keys.len()).map_err(|_| {
                    DataFusionError::Execution(
                        "map_concat result exceeds Arrow offset limit".into(),
                    )
                })?);
                continue;
            }
            validity.push(true);
            let row_start = output_keys.len();
            for map in &maps {
                let start = map.value_offsets()[row] as usize;
                let end = map.value_offsets()[row + 1] as usize;
                for entry in start..end {
                    let key = ScalarValue::try_from_array(map.keys(), entry)?;
                    let value = ScalarValue::try_from_array(map.values(), entry)?;
                    let existing = output_keys[row_start..]
                        .iter()
                        .position(|candidate| map_key_values_equal(candidate, &key));
                    if let Some(existing) = existing {
                        if !last_value_wins {
                            return Err(crate::map_from_arrays::duplicate_map_key(&key));
                        }
                        output_values[row_start + existing] = value;
                    } else {
                        output_keys.push(key);
                        output_values.push(value);
                    }
                }
            }
            offsets.push(i32::try_from(output_keys.len()).map_err(|_| {
                DataFusionError::Execution("map_concat result exceeds Arrow offset limit".into())
            })?);
        }

        let keys = scalar_values_to_array(output_keys, key_fields[0].data_type())?;
        let values = scalar_values_to_array(output_values, key_fields[1].data_type())?;
        let entries = StructArray::try_new(key_fields.clone(), vec![keys, values], None)?;
        let result = MapArray::try_new(
            entries_field,
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            entries,
            Some(NullBuffer::from(validity)),
            ordered,
        )?;
        Ok(ColumnarValue::Array(std::sync::Arc::new(result)))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkMapFunction {
    signature: Signature,
}

/// Plans SQL `map(k1, v1, ...)` with Spark's `map` (DataFusion's planner,
/// consulted first, would build its own map: other NULL-key and duplicate
/// texts, and a panic on structs differing in field nullability).
#[derive(Debug)]
struct SparkMapPlanner;

/// Planner result that fails while the plan is built: DataFusion skips a
/// planner's `Err`, so struct field errors travel inside the expression.
fn field_error(message: String) -> datafusion::logical_expr::planner::PlannerResult<Vec<Expr>> {
    datafusion::logical_expr::planner::PlannerResult::Planned(
        ScalarUDF::new_from_impl(PlanningError {
            message,
            signature: Signature::nullary(Volatility::Immutable),
        })
        .call(vec![]),
    )
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct PlanningError {
    message: String,
    signature: Signature,
}

impl ScalarUDFImpl for PlanningError {
    fn name(&self) -> &str {
        "spark_planning_error"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[datafusion::arrow::datatypes::DataType]) -> Result<datafusion::arrow::datatypes::DataType> {
        Err(DataFusionError::Plan(self.message.clone()))
    }
    fn invoke_with_args(&self, _: datafusion::logical_expr::ScalarFunctionArgs) -> Result<datafusion::logical_expr::ColumnarValue> {
        Err(DataFusionError::Plan(self.message.clone()))
    }
}

impl datafusion::logical_expr::planner::ExprPlanner for SparkMapPlanner {
    /// `s.b` on a struct field named `B`: Spark resolves struct fields
    /// without case (spark.sql.caseSensitive=false) when the match is unique.
    fn plan_compound_identifier(
        &self,
        field: &datafusion::arrow::datatypes::Field,
        qualifier: Option<&datafusion::common::TableReference>,
        nested_names: &[String],
    ) -> Result<datafusion::logical_expr::planner::PlannerResult<Vec<Expr>>> {
        use datafusion::arrow::datatypes::DataType;
        let mut expr = Expr::Column(datafusion::common::Column::from((qualifier, field)));
        let mut current = Some(field.data_type().clone());
        for name in nested_names {
            let mut resolved = name.clone();
            current = match current.take() {
                Some(DataType::Struct(fields)) => {
                    let matches: Vec<_> =
                        fields.iter().filter(|f| f.name().eq_ignore_ascii_case(name)).collect();
                    match matches.as_slice() {
                        [only] => {
                            resolved = only.name().clone();
                            Some(only.data_type().clone())
                        }
                        [] => {
                            let names: Vec<String> =
                                fields.iter().map(|f| format!("`{}`", f.name())).collect();
                            return Ok(field_error(format!(
                                "[FIELD_NOT_FOUND] No such struct field `{name}` in {}. SQLSTATE: 42704",
                                names.join(", ")
                            )));
                        }
                        many => {
                            return Ok(field_error(format!(
                                "[AMBIGUOUS_REFERENCE_TO_FIELDS] Ambiguous reference to the field `{name}`. It appears {} times in the schema. SQLSTATE: 42000",
                                many.len()
                            )));
                        }
                    }
                }
                _ => None,
            };
            expr = datafusion::functions::core::get_field().call(vec![expr, lit(resolved)]);
        }
        Ok(datafusion::logical_expr::planner::PlannerResult::Planned(expr))
    }

    fn plan_make_map(
        &self,
        args: Vec<Expr>,
    ) -> Result<datafusion::logical_expr::planner::PlannerResult<Vec<Expr>>> {
        Ok(datafusion::logical_expr::planner::PlannerResult::Planned(
            ScalarUDF::new_from_impl(SparkMapFunction::new()).call(args),
        ))
    }

    /// `DATE - '2024-01-01'` (and the reverse): Spark casts the string to
    /// DATE; DataFusion rejects `Date32 - Utf8` while building the plan.
    fn plan_binary_op(
        &self,
        mut expr: datafusion::logical_expr::planner::RawBinaryExpr,
        schema: &datafusion::common::DFSchema,
    ) -> Result<
        datafusion::logical_expr::planner::PlannerResult<
            datafusion::logical_expr::planner::RawBinaryExpr,
        >,
    > {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::logical_expr::ExprSchemable;
        if expr.op == sqlparser::ast::BinaryOperator::Minus {
            let date = |e: &Expr| matches!(e.get_type(schema), Ok(DataType::Date32));
            let text = |e: &Expr| {
                matches!(
                    e.get_type(schema),
                    Ok(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
                )
            };
            let side = if date(&expr.left) && text(&expr.right) {
                Some(&mut expr.right)
            } else if text(&expr.left) && date(&expr.right) {
                Some(&mut expr.left)
            } else {
                None
            };
            if let Some(side) = side {
                if let Some(call) =
                    spark_string_datetime_cast::string_to_date(side.clone())
                {
                    *side = call;
                }
            }
        }
        Ok(datafusion::logical_expr::planner::PlannerResult::Original(expr))
    }
}

trait WithSparkMapPlanner {
    fn with_spark_map_planner(self) -> Self;
}

impl WithSparkMapPlanner for SessionStateBuilder {
    fn with_spark_map_planner(mut self) -> Self {
        self.expr_planners()
            .get_or_insert_with(Vec::new)
            .insert(0, Arc::new(SparkMapPlanner));
        self
    }
}

impl SparkMapFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Nullary,
                    datafusion::logical_expr::TypeSignature::UserDefined,
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for SparkMapFunction {
    fn name(&self) -> &str {
        "map"
    }

    /// Keys and values each widen to one type as `array(...)` elements do,
    /// so mismatched values are cast (ANSI-checked) rather than nulled.
    fn coerce_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<Vec<datafusion::arrow::datatypes::DataType>> {
        if arg_types.len() % 2 != 0 {
            return Err(DataFusionError::Plan(
                "map requires an even number of key/value arguments".into(),
            ));
        }
        let array = spark_array::SparkArrayFunction::new();
        let side = |offset: usize| {
            let types = arg_types
                .iter()
                .skip(offset)
                .step_by(2)
                .cloned()
                .collect::<Vec<_>>();
            array.coerce_types(&types)
        };
        let (keys, values) = (side(0)?, side(1)?);
        Ok(keys
            .into_iter()
            .zip(values)
            .flat_map(|(key, value)| [key, value])
            .collect())
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// The constructed map itself is never NULL; its values may be NULL
    /// when a value argument may (Spark's `valueContainsNull`).
    fn return_field_from_args(
        &self,
        args: ReturnFieldArgs,
    ) -> Result<std::sync::Arc<datafusion::arrow::datatypes::Field>> {
        use datafusion::arrow::datatypes::{DataType, Field, Fields};

        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let data_type = self.return_type(&types)?;
        let value_contains_null = args.arg_fields.is_empty()
            || args
                .arg_fields
                .iter()
                .skip(1)
                .step_by(2)
                .any(|field| field.is_nullable());
        let data_type = match data_type {
            DataType::Map(entries, ordered) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    unreachable!("SparkMapFunction returns struct entries")
                };
                let fields = Fields::from(vec![
                    fields[0].clone(),
                    Arc::new(
                        fields[1]
                            .as_ref()
                            .clone()
                            .with_nullable(value_contains_null),
                    ),
                ]);
                DataType::Map(
                    Arc::new(Field::new("entries", DataType::Struct(fields), false)),
                    ordered,
                )
            }
            other => other,
        };
        Ok(std::sync::Arc::new(
            datafusion::arrow::datatypes::Field::new(self.name(), data_type, false),
        ))
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::{DataType, Field, Fields};

        if !argument_types.is_empty() && argument_types.len() % 2 != 0 {
            return Err(DataFusionError::Plan(
                "map requires an even number of key/value arguments".into(),
            ));
        }
        if argument_types.is_empty() {
            let fields = Fields::from(vec![
                Field::new("key", DataType::Null, false),
                Field::new("value", DataType::Null, true),
            ]);
            return Ok(DataType::Map(
                std::sync::Arc::new(Field::new("entries", DataType::Struct(fields), false)),
                false,
            ));
        }
        let mut key_types = argument_types
            .iter()
            .step_by(2)
            .cloned()
            .collect::<Vec<_>>();
        let mut value_types = argument_types
            .iter()
            .skip(1)
            .step_by(2)
            .cloned()
            .collect::<Vec<_>>();
        // Structs differing only in field nullability share Spark's type.
        crate::spark_nullability::unify_struct_nullability(&mut key_types);
        crate::spark_nullability::unify_struct_nullability(&mut value_types);
        let key_type =
            datafusion::logical_expr::type_coercion::binary::type_union_resolution(&key_types)
                .ok_or_else(|| {
                    DataFusionError::Plan("map key expressions have no common type".into())
                })?;
        let value_type =
            datafusion::logical_expr::type_coercion::binary::type_union_resolution(&value_types)
                .ok_or_else(|| {
                    DataFusionError::Plan("map value expressions have no common type".into())
                })?;
        let fields = Fields::from(vec![
            Field::new("key", key_type, false),
            Field::new("value", value_type, true),
        ]);
        Ok(DataType::Map(
            std::sync::Arc::new(Field::new("entries", DataType::Struct(fields), false)),
            false,
        ))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{MapArray, StructArray};
        use datafusion::arrow::buffer::OffsetBuffer;
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::common::config::MapKeyDedupPolicy;
        use datafusion::logical_expr::ColumnarValue;

        if args.args.len() % 2 != 0 {
            return Err(DataFusionError::Plan(
                "map requires an even number of key/value arguments".into(),
            ));
        }
        let raw_arrays = args
            .args
            .iter()
            .map(|argument| argument.to_array(args.number_rows))
            .collect::<Result<Vec<_>>>()?;
        let output_type = args.return_field.data_type().clone();
        let DataType::Map(entries_field, ordered) = &output_type else {
            unreachable!("SparkMapFunction always returns a map")
        };
        let fields = match entries_field.data_type() {
            DataType::Struct(fields) => fields.clone(),
            _ => unreachable!("SparkMapFunction returns a struct entry field"),
        };
        let arrays = raw_arrays
            .iter()
            .enumerate()
            .map(|(index, array)| {
                let target_type = if index % 2 == 0 {
                    fields[0].data_type()
                } else {
                    fields[1].data_type()
                };
                cast(array, target_type).map_err(DataFusionError::from)
            })
            .collect::<Result<Vec<_>>>()?;
        let last_value_wins =
            args.config_options.spark.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
        let mut output_keys = Vec::new();
        let mut output_values = Vec::new();
        let mut offsets = Vec::with_capacity(args.number_rows + 1);
        offsets.push(0_i32);

        for row in 0..args.number_rows {
            let row_start = output_keys.len();
            for pair in arrays.chunks_exact(2) {
                let key = ScalarValue::try_from_array(&pair[0], row)?;
                if key.is_null() {
                    return Err(DataFusionError::Execution(
                        "[NULL_MAP_KEY] Cannot use null as map key. SQLSTATE: 2200E".into(),
                    ));
                }
                let value = ScalarValue::try_from_array(&pair[1], row)?;
                let existing = output_keys[row_start..]
                    .iter()
                    .position(|candidate| map_key_values_equal(candidate, &key));
                if let Some(existing) = existing {
                    if !last_value_wins {
                        return Err(crate::map_from_arrays::duplicate_map_key(&key));
                    }
                    output_values[row_start + existing] = value;
                } else {
                    output_keys.push(key);
                    output_values.push(value);
                }
            }
            offsets.push(i32::try_from(output_keys.len()).map_err(|_| {
                DataFusionError::Execution("map result exceeds Arrow offset limit".into())
            })?);
        }

        let keys = scalar_values_to_array(output_keys, fields[0].data_type())?;
        let values = scalar_values_to_array(output_values, fields[1].data_type())?;
        let entries = StructArray::try_new(fields, vec![keys, values], None)?;
        let result = MapArray::try_new(
            entries_field.clone(),
            OffsetBuffer::new(datafusion::arrow::buffer::ScalarBuffer::from(offsets)),
            entries,
            None,
            *ordered,
        )?;
        spark_nullability::conform(
            ColumnarValue::Array(std::sync::Arc::new(result)),
            args.return_field.data_type(),
        )
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Base32Function {
    encode: bool,
    signature: Signature,
}

impl Base32Function {
    fn new(encode: bool) -> Self {
        Self {
            encode,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for Base32Function {
    fn name(&self) -> &str {
        if self.encode {
            "to_base32"
        } else {
            "from_base32"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        if argument_types.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "{} requires one argument",
                self.name()
            )));
        }
        Ok(if self.encode {
            datafusion::arrow::datatypes::DataType::Utf8
        } else {
            datafusion::arrow::datatypes::DataType::Binary
        })
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{Array, BinaryBuilder, StringBuilder};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;

        let input = args.args.first().ok_or_else(|| {
            DataFusionError::Plan(format!("{} requires one argument", self.name()))
        })?;
        let array = input.to_array(args.number_rows)?;
        if self.encode {
            let binary = cast(&array, &DataType::Binary)?;
            let binary = binary
                .as_any()
                .downcast_ref::<datafusion::arrow::array::BinaryArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("binary cast returned wrong type".into())
                })?;
            let mut output = StringBuilder::new();
            for index in 0..binary.len() {
                if binary.is_null(index) {
                    output.append_null();
                } else {
                    output.append_value(encode_base32(binary.value(index)));
                }
            }
            let output = std::sync::Arc::new(output.finish()) as datafusion::arrow::array::ArrayRef;
            if matches!(input, ColumnarValue::Scalar(_)) {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &output, 0,
                )?))
            } else {
                Ok(ColumnarValue::Array(output))
            }
        } else {
            let strings = cast(&array, &DataType::Utf8)?;
            let strings = strings
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("string cast returned wrong type".into())
                })?;
            let mut output = BinaryBuilder::new();
            for index in 0..strings.len() {
                if strings.is_null(index) {
                    output.append_null();
                } else {
                    output.append_value(decode_base32(strings.value(index))?);
                }
            }
            let output = std::sync::Arc::new(output.finish()) as datafusion::arrow::array::ArrayRef;
            if matches!(input, ColumnarValue::Scalar(_)) {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &output, 0,
                )?))
            } else {
                Ok(ColumnarValue::Array(output))
            }
        }
    }
}

const BASE32_ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

fn encode_base32(input: &[u8]) -> String {
    let mut encoded = String::with_capacity(input.len().div_ceil(5) * 8);
    let mut buffer = 0_u32;
    let mut bits = 0_u32;
    for byte in input {
        buffer = (buffer << 8) | u32::from(*byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            encoded.push(BASE32_ALPHABET[((buffer >> bits) & 0x1f) as usize] as char);
            buffer &= (1 << bits) - 1;
        }
    }
    if bits > 0 {
        encoded.push(BASE32_ALPHABET[((buffer << (5 - bits)) & 0x1f) as usize] as char);
    }
    while encoded.len() % 8 != 0 {
        encoded.push('=');
    }
    encoded
}

fn decode_base32(input: &str) -> Result<Vec<u8>> {
    let mut decoded = Vec::with_capacity(input.len() * 5 / 8);
    let mut buffer = 0_u32;
    let mut bits = 0_u32;
    let mut padding_started = false;
    for byte in input.bytes() {
        if byte == b'=' {
            padding_started = true;
            continue;
        }
        let Some(value) = base32_value(byte) else {
            // Commons Codec's Base32 decoder ignores characters outside its
            // alphabet, matching Spark's lenient decoder behavior.
            continue;
        };
        if padding_started {
            continue;
        }
        buffer = (buffer << 5) | u32::from(value);
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            decoded.push(((buffer >> bits) & 0xff) as u8);
            buffer &= (1 << bits) - 1;
        }
    }
    Ok(decoded)
}

fn base32_value(byte: u8) -> Option<u8> {
    match byte.to_ascii_uppercase() {
        b'A'..=b'Z' => Some(byte.to_ascii_uppercase() - b'A'),
        b'2'..=b'7' => Some(byte - b'2' + 26),
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct JaroWinklerFunction {
    signature: Signature,
}

impl JaroWinklerFunction {
    fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for JaroWinklerFunction {
    fn name(&self) -> &str {
        "jaro_winkler_similarity"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        if argument_types.len() != 2 {
            return Err(DataFusionError::Plan(
                "jaro_winkler_similarity requires two arguments".into(),
            ));
        }
        Ok(datafusion::arrow::datatypes::DataType::Float64)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{Array, Float64Builder, StringArray};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::logical_expr::ColumnarValue;

        let [left, right] = args.args.as_slice() else {
            return Err(DataFusionError::Plan(
                "jaro_winkler_similarity requires two arguments".into(),
            ));
        };
        let left_scalar = matches!(left, ColumnarValue::Scalar(_));
        let right_scalar = matches!(right, ColumnarValue::Scalar(_));
        let left = cast(&left.to_array(args.number_rows)?, &DataType::Utf8)?;
        let right = cast(&right.to_array(args.number_rows)?, &DataType::Utf8)?;
        let left = left
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("string cast returned wrong type".into()))?;
        let right = right
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("string cast returned wrong type".into()))?;
        let mut output = Float64Builder::with_capacity(args.number_rows);
        for row in 0..args.number_rows {
            if left.is_null(row) || right.is_null(row) {
                output.append_null();
                continue;
            }
            let left_utf16 = left.value(row).encode_utf16().collect::<Vec<_>>();
            let right_utf16 = right.value(row).encode_utf16().collect::<Vec<_>>();
            output.append_value(strsim::generic_jaro_winkler(&left_utf16, &right_utf16));
        }
        let output = std::sync::Arc::new(output.finish()) as datafusion::arrow::array::ArrayRef;
        if left_scalar && right_scalar {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&output, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ValidateUtf8Function {
    fail_on_invalid: bool,
    signature: Signature,
}

impl ValidateUtf8Function {
    fn new(fail_on_invalid: bool) -> Self {
        Self {
            fail_on_invalid,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ValidateUtf8Function {
    fn name(&self) -> &str {
        if self.fail_on_invalid {
            "validate_utf8"
        } else {
            "try_validate_utf8"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        if argument_types.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "{} requires one argument",
                self.name()
            )));
        }
        Ok(datafusion::arrow::datatypes::DataType::Utf8)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::{Array, BinaryArray, StringBuilder};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::ColumnarValue;

        let input = args.args.first().ok_or_else(|| {
            DataFusionError::Plan(format!("{} requires one argument", self.name()))
        })?;
        let array = input.to_array(args.number_rows)?;
        let bytes = cast(&array, &DataType::Binary)?;
        let bytes = bytes
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| DataFusionError::Internal("binary cast returned wrong type".into()))?;
        let mut output = StringBuilder::new();
        for row in 0..bytes.len() {
            if bytes.is_null(row) {
                output.append_null();
                continue;
            }
            match std::str::from_utf8(bytes.value(row)) {
                Ok(value) => output.append_value(value),
                Err(_) if self.fail_on_invalid => {
                    return Err(DataFusionError::Execution(
                        "[INVALID_UTF8_STRING] Invalid UTF8 byte sequence found in input.".into(),
                    ));
                }
                Err(_) => output.append_null(),
            }
        }
        let output = std::sync::Arc::new(output.finish()) as datafusion::arrow::array::ArrayRef;
        if matches!(input, ColumnarValue::Scalar(_)) {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

fn scalar_values_to_array(
    values: Vec<datafusion::common::ScalarValue>,
    data_type: &datafusion::arrow::datatypes::DataType,
) -> Result<datafusion::arrow::array::ArrayRef> {
    if values.is_empty() {
        Ok(datafusion::arrow::array::new_empty_array(data_type))
    } else {
        datafusion::common::ScalarValue::iter_to_array(values)
    }
}

fn map_key_values_equal(
    left: &datafusion::common::ScalarValue,
    right: &datafusion::common::ScalarValue,
) -> bool {
    use datafusion::common::ScalarValue;

    match (left, right) {
        (ScalarValue::Float32(Some(left)), ScalarValue::Float32(Some(right))) => {
            left == right || (left.is_nan() && right.is_nan())
        }
        (ScalarValue::Float64(Some(left)), ScalarValue::Float64(Some(right))) => {
            left == right || (left.is_nan() && right.is_nan())
        }
        _ => left == right,
    }
}

/// Insere a normalização Spark das entradas de mapa em uma expressão agregada
/// `DISTINCT`, preservando seu tipo Arrow de saída.
pub fn normalize_maps_for_distinct(expression: Expr) -> Expr {
    ScalarUDF::new_from_impl(NormalizeMapsForDistinct::new()).call(vec![expression])
}

#[derive(Debug, Default)]
struct NormalizeDistinctMapsRule;

#[derive(Debug, Default)]
struct SparkRegexOperatorRule;

#[derive(Debug, Default)]
struct SparkClockAliasesRule;

#[derive(Debug, Default)]
struct SparkArraysZipNamesRule;

impl AnalyzerRule for SparkClockAliasesRule {
    fn analyze(
        &self,
        plan: LogicalPlan,
        config: &datafusion::common::config::ConfigOptions,
    ) -> Result<LogicalPlan> {
        let unix_timestamp = ScalarUDF::new_from_impl(UnixTimestampFunction::new("unix_timestamp"));
        let now = ScalarUDF::new_from_impl(
            datafusion::functions::datetime::now::NowFunc::new_with_config(config),
        );
        let current_date = ScalarUDF::new_from_impl(
            datafusion::functions::datetime::current_date::CurrentDateFunc::new(),
        );
        Ok(plan
            .transform_up_with_subqueries(|plan| {
                plan.map_expressions(|expression| {
                    expression.transform_up(|expression| {
                        let Expr::ScalarFunction(function) = expression else {
                            return Ok(Transformed::no(expression));
                        };
                        if function.name() == "unix_timestamp" && function.args.is_empty() {
                            return Ok(Transformed::yes(
                                unix_timestamp.clone().call(vec![now.clone().call(vec![])]),
                            ));
                        }
                        if function.name() == "curdate" && function.args.is_empty() {
                            return Ok(Transformed::yes(current_date.clone().call(vec![])));
                        }
                        Ok(Transformed::no(Expr::ScalarFunction(function)))
                    })
                })
            })?
            .data)
    }

    fn name(&self) -> &str {
        "spark_clock_aliases"
    }
}

impl AnalyzerRule for SparkArraysZipNamesRule {
    fn analyze(
        &self,
        plan: LogicalPlan,
        _config: &datafusion::common::config::ConfigOptions,
    ) -> Result<LogicalPlan> {
        let plan = plan.transform_up_with_subqueries(|plan| {
            plan.map_expressions(|expression| {
                expression.transform_up(|expression| {
                    let Expr::ScalarFunction(function) = expression else {
                        return Ok(Transformed::no(expression));
                    };
                    if function.name() != "arrays_zip" {
                        return Ok(Transformed::no(Expr::ScalarFunction(function)));
                    }
                    let names = function
                        .args
                        .iter()
                        .enumerate()
                        .map(|(index, argument)| match argument {
                            Expr::Column(column) => column.name.clone(),
                            Expr::Alias(alias) => alias.name.to_string(),
                            Expr::ScalarFunction(access)
                                if access.name() == "get_field" && access.args.len() == 2 =>
                            {
                                match &access.args[1] {
                                    Expr::Literal(
                                        datafusion::common::ScalarValue::Utf8(Some(name)),
                                        _,
                                    )
                                    | Expr::Literal(
                                        datafusion::common::ScalarValue::LargeUtf8(Some(name)),
                                        _,
                                    )
                                    | Expr::Literal(
                                        datafusion::common::ScalarValue::Utf8View(Some(name)),
                                        _,
                                    ) => name.clone(),
                                    _ => index.to_string(),
                                }
                            }
                            _ => index.to_string(),
                        })
                        .collect::<Vec<_>>();
                    let arrays_zip = ScalarUDF::new_from_impl(
                        SparkArraysZipFunction::new().with_spark_field_names(names),
                    );
                    Ok(Transformed::yes(arrays_zip.call(function.args)))
                })
            })
        })?;
        Ok(plan.data)
    }

    fn name(&self) -> &str {
        "spark_arrays_zip_names"
    }
}

/// Placeholder aggregate so SQL resolution accepts Spark's `grouping_id`.
/// `SparkGroupingIdRule` removes it before execution and computes the value
/// from DataFusion's internal grouping-set bitmap.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkGroupingIdFunction {
    signature: Signature,
}

impl SparkGroupingIdFunction {
    fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for SparkGroupingIdFunction {
    fn name(&self) -> &str {
        "grouping_id"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _argument_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    // Spark's grouping_id is never NULL.
    fn return_field(
        &self,
        _arg_fields: &[datafusion::arrow::datatypes::FieldRef],
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.name(),
            DataType::Int64,
            false,
        )))
    }

    fn coerce_types(&self, argument_types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(argument_types.to_vec())
    }

    fn accumulator(
        &self,
        _acc_args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(GroupingIdPlaceholderAccumulator))
    }
}

#[derive(Debug)]
struct GroupingIdPlaceholderAccumulator;

impl Accumulator for GroupingIdPlaceholderAccumulator {
    fn update_batch(&mut self, _values: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Int64(Some(0)))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Int64(Some(0))])
    }

    fn merge_batch(&mut self, _states: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug, Default)]
struct SparkGroupingIdRule;

impl AnalyzerRule for SparkGroupingIdRule {
    fn analyze(
        &self,
        plan: LogicalPlan,
        _config: &datafusion::common::config::ConfigOptions,
    ) -> Result<LogicalPlan> {
        Ok(plan
            .transform_up_with_subqueries(|plan| {
                let LogicalPlan::Aggregate(aggregate) = plan else {
                    return Ok(Transformed::no(plan));
                };
                if !aggregate.aggr_expr.iter().any(contains_grouping_id) {
                    return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
                }
                rewrite_grouping_id_aggregate(aggregate).map(Transformed::yes)
            })?
            .data)
    }

    fn name(&self) -> &str {
        "spark_grouping_id"
    }
}

fn contains_grouping_id(expression: &Expr) -> bool {
    match expression {
        Expr::AggregateFunction(function) => function.func.name() == "grouping_id",
        Expr::Alias(alias) => contains_grouping_id(&alias.expr),
        _ => false,
    }
}

fn unwrap_grouping_id(
    expression: &Expr,
) -> Option<&datafusion::logical_expr::expr::AggregateFunction> {
    match expression {
        Expr::AggregateFunction(function) if function.func.name() == "grouping_id" => {
            Some(function)
        }
        Expr::Alias(alias) => unwrap_grouping_id(&alias.expr),
        _ => None,
    }
}

fn rewrite_grouping_id_aggregate(aggregate: Aggregate) -> Result<LogicalPlan> {
    use datafusion::logical_expr::cast;
    use datafusion::logical_expr::utils::grouping_set_to_exprlist;

    let group_exprs = grouping_set_to_exprlist(&aggregate.group_expr)?;
    let group_count = aggregate.group_expr_len()?;
    let grouping_set = matches!(aggregate.group_expr.as_slice(), [Expr::GroupingSet(_)]);
    if group_exprs.len() > u64::BITS as usize {
        return Err(DataFusionError::Plan(
            "grouping_id supports at most 64 grouping expressions".into(),
        ));
    }
    let original_columns = aggregate.schema.columns();
    let mut rewritten_aggr_expr = Vec::new();
    let group_outputs = original_columns
        .iter()
        .take(group_count)
        .cloned()
        .map(Expr::Column)
        .collect::<Vec<_>>();
    let mut projection_outputs = Vec::with_capacity(aggregate.aggr_expr.len());

    for (index, expression) in aggregate.aggr_expr.iter().enumerate() {
        let Some(function) = unwrap_grouping_id(expression) else {
            let aggregate_index = rewritten_aggr_expr.len();
            rewritten_aggr_expr.push(expression.clone());
            projection_outputs.push(GroupingIdProjectionOutput::Aggregate(aggregate_index));
            continue;
        };

        let selected = if function.params.args.is_empty() {
            group_exprs.clone()
        } else {
            function.params.args.iter().collect::<Vec<_>>()
        };
        if !grouping_set {
            return Err(DataFusionError::Plan(
                "grouping_id must be used with GROUPING SETS, CUBE, or ROLLUP".into(),
            ));
        }
        if selected.len() != group_exprs.len()
            || selected
                .iter()
                .zip(&group_exprs)
                .any(|(argument, group_expr)| *argument != *group_expr)
        {
            return Err(DataFusionError::Plan(
                "grouping_id arguments must match grouping columns exactly and in order".into(),
            ));
        }

        let value = cast(
            Expr::Column(datafusion::common::Column::from(
                Aggregate::INTERNAL_GROUPING_ID,
            )),
            DataType::Int64,
        );
        let output_column = &original_columns[group_count + index];
        projection_outputs.push(GroupingIdProjectionOutput::Expression(Expr::Alias(
            datafusion::logical_expr::expr::Alias::new(
                value,
                output_column.relation.clone(),
                output_column.name.clone(),
            ),
        )));
    }

    let rewritten = LogicalPlan::Aggregate(Aggregate::try_new(
        aggregate.input,
        aggregate.group_expr,
        rewritten_aggr_expr,
    )?);
    let rewritten_columns = rewritten.schema().columns();
    let mut projection_exprs = group_outputs;
    for output in projection_outputs {
        projection_exprs.push(match output {
            GroupingIdProjectionOutput::Aggregate(index) => {
                Expr::Column(rewritten_columns[group_count + index].clone())
            }
            GroupingIdProjectionOutput::Expression(expression) => expression,
        });
    }
    Ok(LogicalPlan::Projection(
        datafusion::logical_expr::Projection::try_new(projection_exprs, Arc::new(rewritten))?,
    ))
}

enum GroupingIdProjectionOutput {
    Aggregate(usize),
    Expression(Expr),
}

impl AnalyzerRule for SparkRegexOperatorRule {
    fn analyze(
        &self,
        plan: LogicalPlan,
        _config: &datafusion::common::config::ConfigOptions,
    ) -> Result<LogicalPlan> {
        let plan = plan.transform_up_with_subqueries(|plan| {
            // Keep output names: parent plans refer to `a LIKE b` by name.
            let names = datafusion::logical_expr::expr_rewriter::NamePreserver::new(&plan);
            plan.map_expressions(|expression| {
                let name = names.save(&expression);
                let rewritten = expression.transform_up(|expression| {
                    if let Expr::Like(like) = &expression {
                        let escape = like.escape_char.unwrap_or('\\');
                        let expression =
                            ScalarUDF::new_from_impl(like::LikeFunction::new()).call(vec![
                                like.expr.as_ref().clone(),
                                like.pattern.as_ref().clone(),
                                lit(escape.to_string()),
                                lit(like.case_insensitive),
                            ]);
                        return Ok(Transformed::yes(if like.negated {
                            !expression
                        } else {
                            expression
                        }));
                    }
                    let Expr::BinaryExpr(binary) = expression else {
                        return Ok(Transformed::no(expression));
                    };
                    match binary.op {
                        Operator::RegexMatch => {
                            Ok(Transformed::yes(regexp_like(*binary.left, *binary.right)))
                        }
                        Operator::RegexNotMatch => {
                            Ok(Transformed::yes(!regexp_like(*binary.left, *binary.right)))
                        }
                        _ => Ok(Transformed::no(Expr::BinaryExpr(binary))),
                    }
                })?;
                Ok(rewritten.update_data(|expression| name.restore(expression)))
            })
        })?;
        Ok(plan.data)
    }

    fn name(&self) -> &str {
        "spark_java_regex_operators"
    }
}

impl AnalyzerRule for NormalizeDistinctMapsRule {
    fn analyze(
        &self,
        plan: LogicalPlan,
        _config: &datafusion::common::config::ConfigOptions,
    ) -> Result<LogicalPlan> {
        Ok(plan
            .transform_up_with_subqueries(|plan| {
                let LogicalPlan::Aggregate(aggregate) = plan else {
                    return Ok(Transformed::no(plan));
                };
                let input_schema = aggregate.input.schema();
                let mut changed = false;
                let aggregate_expressions = aggregate
                    .aggr_expr
                    .iter()
                    .cloned()
                    .map(|expression| {
                        normalize_distinct_maps_in_expression(
                            expression,
                            input_schema.as_ref(),
                            &mut changed,
                        )
                    })
                    .collect::<Result<Vec<_>>>()?;
                if !changed {
                    return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
                }
                let aggregate = Aggregate::try_new_with_schema(
                    aggregate.input,
                    aggregate.group_expr,
                    aggregate_expressions,
                    aggregate.schema,
                )?;
                Ok(Transformed::yes(LogicalPlan::Aggregate(aggregate)))
            })?
            .data)
    }

    fn name(&self) -> &str {
        "normalize_distinct_map_arguments"
    }
}

fn normalize_distinct_maps_in_expression(
    expression: Expr,
    input_schema: &datafusion::common::DFSchema,
    changed: &mut bool,
) -> Result<Expr> {
    Ok(expression
        .transform_up(|expression| {
            let Expr::AggregateFunction(mut aggregate) = expression else {
                return Ok(Transformed::no(expression));
            };
            if !aggregate.params.distinct {
                return Ok(Transformed::no(Expr::AggregateFunction(aggregate)));
            }
            let mut aggregate_changed = false;
            for argument in &mut aggregate.params.args {
                let data_type = argument.get_type(input_schema)?;
                if data_type_contains_map(&data_type) && !is_normalized_maps_expression(argument) {
                    *argument = normalize_maps_for_distinct(argument.clone());
                    aggregate_changed = true;
                }
            }
            if aggregate_changed {
                *changed = true;
                Ok(Transformed::yes(Expr::AggregateFunction(aggregate)))
            } else {
                Ok(Transformed::no(Expr::AggregateFunction(aggregate)))
            }
        })?
        .data)
}

fn is_normalized_maps_expression(expression: &Expr) -> bool {
    match expression {
        Expr::ScalarFunction(function) => {
            function.func.name() == "spark_normalize_maps_for_distinct"
        }
        _ => false,
    }
}

fn data_type_contains_map(data_type: &datafusion::arrow::datatypes::DataType) -> bool {
    use datafusion::arrow::datatypes::DataType;

    match data_type {
        DataType::Map(_, _) => true,
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| data_type_contains_map(field.data_type())),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _) => data_type_contains_map(field.data_type()),
        _ => false,
    }
}

fn normalize_maps_in_array(
    array: &datafusion::arrow::array::ArrayRef,
) -> Result<datafusion::arrow::array::ArrayRef> {
    use datafusion::arrow::array::{
        Array, FixedSizeListArray, LargeListArray, LargeListViewArray, ListArray, ListViewArray,
        MapArray, StructArray, UInt32Array,
    };
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::compute::{SortOptions, sort_to_indices, take};
    use datafusion::arrow::datatypes::DataType;

    match array.data_type() {
        DataType::Map(_, _) => {
            let map = array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                DataFusionError::Internal("Map type did not contain a MapArray".into())
            })?;
            let normalized_values = normalize_maps_in_array(map.values())?;
            let keys = map.keys();
            let mut absolute_indices = Vec::new();
            let mut offsets = Vec::with_capacity(map.len() + 1);
            offsets.push(0_i32);
            for row in 0..map.len() {
                let start = map.value_offsets()[row] as usize;
                let end = map.value_offsets()[row + 1] as usize;
                let key_slice = keys.slice(start, end - start);
                let local_indices = sort_to_indices(
                    key_slice.as_ref(),
                    Some(SortOptions {
                        descending: false,
                        nulls_first: false,
                    }),
                    None,
                )?;
                absolute_indices.extend(
                    local_indices
                        .values()
                        .iter()
                        .map(|index| u32::try_from(start + *index as usize))
                        .collect::<std::result::Result<Vec<_>, _>>()
                        .map_err(|_| {
                            DataFusionError::Execution(
                                "map entry index exceeds Arrow UInt32 limits".into(),
                            )
                        })?,
                );
                offsets.push(i32::try_from(absolute_indices.len()).map_err(|_| {
                    DataFusionError::Execution("map has too many entries to normalize".into())
                })?);
            }

            let indices = UInt32Array::from(absolute_indices);
            let sorted_keys = take(keys.as_ref(), &indices, None)?;
            let sorted_values = take(normalized_values.as_ref(), &indices, None)?;
            let entries = StructArray::try_new(
                map.entries().fields().clone(),
                vec![sorted_keys, sorted_values],
                None,
            )?;
            let normalized = MapArray::try_new(
                std::sync::Arc::clone(map.entries_field()),
                OffsetBuffer::new(offsets.into()),
                entries,
                map.nulls().cloned(),
                map.ordered(),
            )?;
            Ok(std::sync::Arc::new(normalized))
        }
        DataType::Struct(fields) => {
            let structure = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Struct type did not contain a StructArray".into())
                })?;
            let columns = structure
                .columns()
                .iter()
                .map(normalize_maps_in_array)
                .collect::<Result<Vec<_>>>()?;
            Ok(std::sync::Arc::new(StructArray::try_new(
                fields.clone(),
                columns,
                structure.nulls().cloned(),
            )?))
        }
        DataType::List(field) => {
            let list = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                DataFusionError::Internal("List type did not contain a ListArray".into())
            })?;
            Ok(std::sync::Arc::new(ListArray::try_new(
                std::sync::Arc::clone(field),
                list.offsets().clone(),
                normalize_maps_in_array(list.values())?,
                list.nulls().cloned(),
            )?))
        }
        DataType::LargeList(field) => {
            let list = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "LargeList type did not contain a LargeListArray".into(),
                    )
                })?;
            Ok(std::sync::Arc::new(LargeListArray::try_new(
                std::sync::Arc::clone(field),
                list.offsets().clone(),
                normalize_maps_in_array(list.values())?,
                list.nulls().cloned(),
            )?))
        }
        DataType::ListView(field) => {
            let list = array
                .as_any()
                .downcast_ref::<ListViewArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "ListView type did not contain a ListViewArray".into(),
                    )
                })?;
            Ok(std::sync::Arc::new(ListViewArray::try_new(
                std::sync::Arc::clone(field),
                list.offsets().clone(),
                list.sizes().clone(),
                normalize_maps_in_array(list.values())?,
                list.nulls().cloned(),
            )?))
        }
        DataType::LargeListView(field) => {
            let list = array
                .as_any()
                .downcast_ref::<LargeListViewArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "LargeListView type did not contain a LargeListViewArray".into(),
                    )
                })?;
            Ok(std::sync::Arc::new(LargeListViewArray::try_new(
                std::sync::Arc::clone(field),
                list.offsets().clone(),
                list.sizes().clone(),
                normalize_maps_in_array(list.values())?,
                list.nulls().cloned(),
            )?))
        }
        DataType::FixedSizeList(field, size) => {
            let list = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "FixedSizeList type did not contain a FixedSizeListArray".into(),
                    )
                })?;
            Ok(std::sync::Arc::new(FixedSizeListArray::try_new(
                std::sync::Arc::clone(field),
                *size,
                normalize_maps_in_array(list.values())?,
                list.nulls().cloned(),
            )?))
        }
        _ => Ok(std::sync::Arc::clone(array)),
    }
}

pub type Result<T> = std::result::Result<T, DataFusionError>;

#[derive(Debug, PartialEq, Eq, Hash)]
struct ZeroNullFunction {
    name: &'static str,
    null_on_zero: bool,
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct PositiveFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ArraySizeFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkArrayAppendFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkArrayInsertFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkArraysOverlapFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkGetFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkElementAtFunction {
    signature: Signature,
    try_mode: bool,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkSortArrayFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkArrayPositionFunction {
    signature: Signature,
    function_name: &'static str,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkFlattenFunction {
    signature: Signature,
}

#[derive(Debug)]
struct SparkSequenceFunction {
    signature: Signature,
    timestamp_nanos_enabled: Arc<AtomicBool>,
}

impl SparkSequenceFunction {
    fn new(timestamp_nanos_enabled: Arc<AtomicBool>) -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(2),
                    datafusion::logical_expr::TypeSignature::Any(3),
                ],
                Volatility::Immutable,
            ),
            timestamp_nanos_enabled,
        }
    }
}

impl PartialEq for SparkSequenceFunction {
    fn eq(&self, other: &Self) -> bool {
        self.signature == other.signature
            && Arc::ptr_eq(
                &self.timestamp_nanos_enabled,
                &other.timestamp_nanos_enabled,
            )
    }
}

impl Eq for SparkSequenceFunction {}

impl Hash for SparkSequenceFunction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.signature.hash(state);
        (Arc::as_ptr(&self.timestamp_nanos_enabled) as usize).hash(state);
    }
}

impl ScalarUDFImpl for SparkSequenceFunction {
    fn name(&self) -> &str {
        "sequence"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn with_updated_config(
        &self,
        _config: &datafusion::config::ConfigOptions,
    ) -> Option<ScalarUDF> {
        Some(ScalarUDF::new_from_impl(Self::new(Arc::clone(
            &self.timestamp_nanos_enabled,
        ))))
    }

    fn coerce_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<Vec<datafusion::arrow::datatypes::DataType>> {
        use datafusion::arrow::datatypes::DataType;

        let (start, stop, step) = match arg_types {
            [start, stop] => (start, stop, None),
            [start, stop, step] => (start, stop, Some(step)),
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "sequence expects two or three arguments, got {}",
                    arg_types.len()
                )));
            }
        };
        let signed_integer = |data_type: &DataType| {
            matches!(
                data_type,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            )
        };
        let temporal = |data_type: &DataType| {
            matches!(data_type, DataType::Date32 | DataType::Timestamp(_, _))
        };
        let endpoint_type = if start == stop && (signed_integer(start) || temporal(start)) {
            start.clone()
        } else if *start == DataType::Null && (signed_integer(stop) || temporal(stop)) {
            stop.clone()
        } else if *stop == DataType::Null && (signed_integer(start) || temporal(start)) {
            start.clone()
        } else if *start == DataType::Null && *stop == DataType::Null {
            DataType::Int64
        } else if signed_integer(start) && signed_integer(stop) {
            sequence_wider_signed_type(start, stop).ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "sequence start and stop types cannot be unified: {start} and {stop}"
                ))
            })?
        } else {
            return Err(DataFusionError::Plan(format!(
                "sequence requires matching integral, DATE, or TIMESTAMP endpoints, got {start} and {stop}"
            )));
        };

        let mut coerced = vec![endpoint_type.clone(), endpoint_type.clone()];
        if let Some(step) = step {
            if temporal(&endpoint_type) {
                if *step == DataType::Null
                    || matches!(
                        step,
                        DataType::Interval(
                            datafusion::arrow::datatypes::IntervalUnit::YearMonth
                                | datafusion::arrow::datatypes::IntervalUnit::DayTime
                                | datafusion::arrow::datatypes::IntervalUnit::MonthDayNano
                        )
                    )
                {
                    coerced.push(step.clone());
                } else {
                    return Err(DataFusionError::Plan(format!(
                        "sequence temporal step must be an interval, got {step}"
                    )));
                }
            } else if *step == DataType::Null || *step == endpoint_type {
                coerced.push(endpoint_type);
            } else if signed_integer(step) {
                let common = sequence_wider_signed_type(&endpoint_type, step).ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "sequence step type {step} cannot be unified with endpoint type {endpoint_type}"
                    ))
                })?;
                coerced[0] = common.clone();
                coerced[1] = common.clone();
                coerced.push(common);
            } else {
                return Err(DataFusionError::Plan(format!(
                    "sequence step must have an integral type matching the endpoints, got {step}"
                )));
            }
        }
        Ok(coerced)
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::{DataType, Field};

        let item_type = match arg_types.first() {
            Some(
                DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Date32
                | DataType::Timestamp(_, _),
            ) => {
                let endpoints = arg_types
                    .get(1)
                    .and_then(|stop| sequence_wider_signed_type(&arg_types[0], stop));
                arg_types
                    .get(2)
                    .and_then(|step| {
                        endpoints
                            .as_ref()
                            .and_then(|endpoints| sequence_wider_signed_type(endpoints, step))
                    })
                    .or(endpoints)
                    .unwrap_or_else(|| arg_types[0].clone())
            }
            Some(DataType::Null) => DataType::Int64,
            Some(other) => {
                return Err(DataFusionError::Plan(format!(
                    "sequence does not support endpoint type {other}"
                )));
            }
            None => {
                return Err(DataFusionError::Plan(
                    "sequence requires start and stop arguments".into(),
                ));
            }
        };
        if matches!(
            item_type,
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Nanosecond, _)
        ) && !self.timestamp_nanos_enabled.load(Ordering::Relaxed)
        {
            return Err(DataFusionError::Plan(
                "sequence with nanosecond timestamps requires spark.sql.timestampNanosTypes.enabled=true".into(),
            ));
        }
        Ok(DataType::List(Arc::new(Field::new_list_field(
            item_type, false,
        ))))
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<Arc<datafusion::arrow::datatypes::Field>> {
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.name(),
            self.return_type(
                &args
                    .arg_fields
                    .iter()
                    .map(|field| field.data_type().clone())
                    .collect::<Vec<_>>(),
            )?,
            args.arg_fields.iter().any(|field| field.is_nullable()),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, ArrayRef, ListArray};
        use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::common::utils::take_function_args;

        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let row_count = if scalar_result { 1 } else { args.number_rows };
        let (start, stop, step) = match args.args.len() {
            2 => {
                let [start, stop] = take_function_args(self.name(), args.args)?;
                (start, stop, None)
            }
            3 => {
                let [start, stop, step] = take_function_args(self.name(), args.args)?;
                (start, stop, Some(step))
            }
            count => {
                return Err(DataFusionError::Execution(format!(
                    "sequence expects two or three arguments, got {count}"
                )));
            }
        };
        let mut start = start.to_array(row_count)?;
        let mut stop = stop.to_array(row_count)?;
        let mut step = step.map(|value| value.to_array(row_count)).transpose()?;
        let item_type = match (start.data_type(), stop.data_type()) {
            (
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
            ) => {
                let endpoints = sequence_wider_signed_type(start.data_type(), stop.data_type())
                    .unwrap_or_else(|| start.data_type().clone());
                step.as_ref()
                    .and_then(|step| sequence_wider_signed_type(&endpoints, step.data_type()))
                    .unwrap_or(endpoints)
            }
            (DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64, _) => {
                start.data_type().clone()
            }
            (DataType::Date32 | DataType::Timestamp(_, _), _) => start.data_type().clone(),
            (DataType::Null, _) => DataType::Int64,
            (other, _) => {
                return Err(DataFusionError::Execution(format!(
                    "sequence does not support endpoint type {other}"
                )));
            }
        };
        if start.data_type() != &item_type {
            start = datafusion::arrow::compute::cast(&start, &item_type)?;
        }
        if stop.data_type() != &item_type {
            stop = datafusion::arrow::compute::cast(&stop, &item_type)?;
        }
        if let Some(step) = step.as_mut() {
            if matches!(
                item_type,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            ) && step.data_type() != &item_type
            {
                *step = datafusion::arrow::compute::cast(step, &item_type)?;
            }
        }
        if matches!(
            item_type,
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Nanosecond, _)
        ) && !self.timestamp_nanos_enabled.load(Ordering::Relaxed)
        {
            return Err(DataFusionError::Execution(
                "sequence with nanosecond timestamps requires spark.sql.timestampNanosTypes.enabled=true".into(),
            ));
        }

        let mut values = Vec::new();
        let mut offsets = Vec::with_capacity(row_count + 1);
        let mut validity = Vec::with_capacity(row_count);
        offsets.push(0_i32);
        let timezone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| timezone.as_str().to_owned())
            .unwrap_or_else(|| "UTC".to_owned());
        for row in 0..row_count {
            let start_value = datafusion::common::ScalarValue::try_from_array(&start, row)?;
            let stop_value = datafusion::common::ScalarValue::try_from_array(&stop, row)?;
            let explicit_step = step
                .as_ref()
                .map(|array| datafusion::common::ScalarValue::try_from_array(array, row))
                .transpose()?;
            if matches!(item_type, DataType::Date32 | DataType::Timestamp(_, _)) {
                if start_value.is_null()
                    || stop_value.is_null()
                    || explicit_step.as_ref().is_some_and(|step| step.is_null())
                {
                    validity.push(false);
                    offsets.push(i32::try_from(values.len()).map_err(|_| {
                        DataFusionError::Execution(
                            "sequence result exceeds Arrow list limit".into(),
                        )
                    })?);
                    continue;
                }
                let temporal_values = sequence_temporal_values(
                    &start_value,
                    &stop_value,
                    explicit_step.as_ref(),
                    &item_type,
                    &timezone,
                )?;
                let end = values
                    .len()
                    .checked_add(temporal_values.len())
                    .ok_or_else(|| {
                        DataFusionError::Execution("sequence result is too large".into())
                    })?;
                if end > i32::MAX as usize {
                    return Err(DataFusionError::Execution(
                        "sequence result exceeds Arrow list limit".into(),
                    ));
                }
                values.extend(temporal_values);
                validity.push(true);
                offsets.push(end as i32);
                continue;
            }
            let (Some(start_value), Some(stop_value)) = (
                sequence_signed_value(&start_value),
                sequence_signed_value(&stop_value),
            ) else {
                validity.push(false);
                offsets.push(i32::try_from(values.len()).map_err(|_| {
                    DataFusionError::Execution("sequence result exceeds Arrow list limit".into())
                })?);
                continue;
            };
            let step_value = match explicit_step.as_ref() {
                Some(value) => match sequence_signed_value(value) {
                    Some(value) => value,
                    None => {
                        validity.push(false);
                        offsets.push(i32::try_from(values.len()).map_err(|_| {
                            DataFusionError::Execution(
                                "sequence result exceeds Arrow list limit".into(),
                            )
                        })?);
                        continue;
                    }
                },
                None if start_value <= stop_value => 1,
                None => -1,
            };
            if step_value == 0 {
                if start_value != stop_value {
                    return Err(DataFusionError::Execution(format!(
                        "[_JVM_EXCEPTION:java.lang.IllegalArgumentException] requirement failed: Illegal sequence boundaries: {start_value} to {stop_value} by {step_value}"
                    )));
                }
                values.push(sequence_scalar(start_value, &item_type)?);
                validity.push(true);
                offsets.push(i32::try_from(values.len()).map_err(|_| {
                    DataFusionError::Execution("sequence result exceeds Arrow list limit".into())
                })?);
                continue;
            }
            if (start_value < stop_value && step_value < 0)
                || (start_value > stop_value && step_value > 0)
            {
                return Err(DataFusionError::Execution(format!(
                    "[_JVM_EXCEPTION:java.lang.IllegalArgumentException] requirement failed: Illegal sequence boundaries: {start_value} to {stop_value} by {step_value}"
                )));
            }

            let distance = if step_value > 0 {
                i128::from(stop_value) - i128::from(start_value)
            } else {
                i128::from(start_value) - i128::from(stop_value)
            };
            let stride = i128::from(step_value).abs();
            let count = usize::try_from(distance / stride + 1)
                .map_err(|_| DataFusionError::Execution("sequence result is too large".into()))?;
            let end = values
                .len()
                .checked_add(count)
                .ok_or_else(|| DataFusionError::Execution("sequence result is too large".into()))?;
            if end > i32::MAX as usize {
                return Err(DataFusionError::Execution(
                    "sequence result exceeds Arrow list limit".into(),
                ));
            }
            values.reserve(count);
            for index in 0..count {
                let value = i128::from(start_value) + i128::from(step_value) * index as i128;
                let value = i64::try_from(value)
                    .map_err(|_| DataFusionError::Execution("sequence value overflow".into()))?;
                values.push(sequence_scalar(value, &item_type)?);
            }
            validity.push(true);
            offsets.push(i32::try_from(values.len()).map_err(|_| {
                DataFusionError::Execution("sequence result exceeds Arrow list limit".into())
            })?);
        }

        let child: ArrayRef = if values.is_empty() {
            datafusion::arrow::array::new_empty_array(&item_type)
        } else {
            datafusion::common::ScalarValue::iter_to_array(values)?
        };
        let output = ListArray::new(
            Arc::new(Field::new_list_field(item_type, false)),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            child,
            Some(NullBuffer::from(validity)),
        );
        if scalar_result {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&output, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(Arc::new(output)))
        }
    }
}

fn sequence_wider_signed_type(
    left: &datafusion::arrow::datatypes::DataType,
    right: &datafusion::arrow::datatypes::DataType,
) -> Option<datafusion::arrow::datatypes::DataType> {
    use datafusion::arrow::datatypes::DataType;

    let rank = |data_type: &DataType| match data_type {
        DataType::Int8 => Some(0),
        DataType::Int16 => Some(1),
        DataType::Int32 => Some(2),
        DataType::Int64 => Some(3),
        _ => None,
    };
    match (rank(left)?, rank(right)?) {
        (0, 0) => Some(DataType::Int8),
        (0..=1, 0..=1) => Some(DataType::Int16),
        (0..=2, 0..=2) => Some(DataType::Int32),
        _ => Some(DataType::Int64),
    }
}

fn sequence_signed_value(value: &datafusion::common::ScalarValue) -> Option<i64> {
    use datafusion::common::ScalarValue;
    match value {
        ScalarValue::Int8(value) => value.map(i64::from),
        ScalarValue::Int16(value) => value.map(i64::from),
        ScalarValue::Int32(value) => value.map(i64::from),
        ScalarValue::Int64(value) => *value,
        ScalarValue::Null => None,
        _ => None,
    }
}

fn sequence_temporal_values(
    start: &datafusion::common::ScalarValue,
    stop: &datafusion::common::ScalarValue,
    step: Option<&datafusion::common::ScalarValue>,
    item_type: &datafusion::arrow::datatypes::DataType,
    timezone: &str,
) -> Result<Vec<datafusion::common::ScalarValue>> {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;

    let start_order = sequence_temporal_order(start)?;
    let stop_order = sequence_temporal_order(stop)?;
    let (months, days, micros) = match step {
        None => (0_i64, if start_order <= stop_order { 1 } else { -1 }, 0_i64),
        Some(ScalarValue::IntervalYearMonth(Some(months))) => (i64::from(*months), 0, 0),
        Some(ScalarValue::IntervalDayTime(Some(interval))) => (
            0,
            i64::from(interval.days),
            i64::from(interval.milliseconds) * 1_000,
        ),
        Some(ScalarValue::IntervalMonthDayNano(Some(interval))) => (
            i64::from(interval.months),
            i64::from(interval.days),
            interval.nanoseconds / 1_000,
        ),
        Some(ScalarValue::Null)
        | Some(ScalarValue::IntervalYearMonth(None))
        | Some(ScalarValue::IntervalDayTime(None))
        | Some(ScalarValue::IntervalMonthDayNano(None)) => return Ok(Vec::new()),
        Some(other) => {
            return Err(DataFusionError::Execution(format!(
                "sequence temporal step must be an interval, got {}",
                other.data_type()
            )));
        }
    };

    let is_date = matches!(item_type, DataType::Date32);
    if is_date && months == 0 && days == 0 {
        return Err(DataFusionError::Execution(
            "DATE sequence interval must include at least one day or month".into(),
        ));
    }
    let estimated_step = i128::from(months) * 28 * 86_400_000_000
        + i128::from(days) * 86_400_000_000
        + i128::from(micros);
    if estimated_step == 0 {
        return if start_order == stop_order {
            Ok(vec![start.clone()])
        } else {
            Err(DataFusionError::Execution(format!(
                "Illegal sequence boundaries: {start} to {stop} by {}",
                step.map(ToString::to_string)
                    .unwrap_or_else(|| "default step".into())
            )))
        };
    }
    let direction = if estimated_step > 0 { 1 } else { -1 };
    if (direction > 0 && start_order > stop_order) || (direction < 0 && start_order < stop_order) {
        return Err(DataFusionError::Execution(format!(
            "Illegal sequence boundaries: {start} to {stop} by {}",
            step.map(ToString::to_string)
                .unwrap_or_else(|| "default step".into())
        )));
    }

    let base = scalar_to_local_datetime(start, timezone)?;
    let mut output = Vec::new();
    let mut previous_order = None;
    for index in 0..=i32::MAX {
        let value =
            sequence_temporal_value(&base, months, days, micros, index, item_type, timezone)?;
        let order = sequence_temporal_order(&value)?;
        if (direction > 0 && order > stop_order) || (direction < 0 && order < stop_order) {
            break;
        }
        if previous_order.is_some_and(|previous| {
            (direction > 0 && order <= previous) || (direction < 0 && order >= previous)
        }) {
            return Err(DataFusionError::Execution(
                "sequence interval does not advance toward its stop value".into(),
            ));
        }
        if output.len() == i32::MAX as usize {
            return Err(DataFusionError::Execution(
                "sequence result exceeds Arrow list limit".into(),
            ));
        }
        output.push(value);
        previous_order = Some(order);
    }
    Ok(output)
}

fn sequence_temporal_value(
    base: &chrono::NaiveDateTime,
    months: i64,
    days: i64,
    micros: i64,
    index: i32,
    item_type: &datafusion::arrow::datatypes::DataType,
    timezone: &str,
) -> Result<datafusion::common::ScalarValue> {
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    use datafusion::common::ScalarValue;

    let index = i64::from(index);
    let month_offset = months
        .checked_mul(index)
        .ok_or_else(|| DataFusionError::Execution("sequence month interval overflow".into()))?;
    let day_offset = days
        .checked_mul(index)
        .ok_or_else(|| DataFusionError::Execution("sequence day interval overflow".into()))?;
    let micros_offset = micros.checked_mul(index).ok_or_else(|| {
        DataFusionError::Execution("sequence microsecond interval overflow".into())
    })?;
    let local = time_bucket_add_months(*base, month_offset)?
        .checked_add_signed(chrono::TimeDelta::try_days(day_offset).ok_or_else(|| {
            DataFusionError::Execution("sequence day interval is outside range".into())
        })?)
        .ok_or_else(|| DataFusionError::Execution("sequence value is outside range".into()))?;
    let is_local_timestamp = matches!(item_type, DataType::Timestamp(_, None));
    let instant_micros = if is_local_timestamp {
        local
            .checked_add_signed(chrono::TimeDelta::microseconds(micros_offset))
            .ok_or_else(|| DataFusionError::Execution("sequence value is outside range".into()))?
            .and_utc()
            .timestamp_micros()
    } else {
        local_timestamp_micros(&local, timezone)?
            .checked_add(micros_offset)
            .ok_or_else(|| DataFusionError::Execution("sequence value is outside range".into()))?
    };

    if matches!(item_type, DataType::Date32) {
        let instant = ScalarValue::TimestampMicrosecond(
            Some(instant_micros),
            Some(Arc::<str>::from(timezone)),
        );
        let local = scalar_to_local_datetime(&instant, timezone)?;
        let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
            .ok_or_else(|| DataFusionError::Internal("invalid date epoch".into()))?;
        let days = local.date().signed_duration_since(epoch).num_days();
        return Ok(ScalarValue::Date32(Some(i32::try_from(days).map_err(
            |_| DataFusionError::Execution("sequence DATE value is outside range".into()),
        )?)));
    }

    let DataType::Timestamp(unit, timezone) = item_type else {
        return Err(DataFusionError::Internal(format!(
            "unsupported temporal sequence type {item_type}"
        )));
    };
    let value = match unit {
        TimeUnit::Second => instant_micros.div_euclid(1_000_000),
        TimeUnit::Millisecond => instant_micros.div_euclid(1_000),
        TimeUnit::Microsecond => instant_micros,
        TimeUnit::Nanosecond => instant_micros.checked_mul(1_000).ok_or_else(|| {
            DataFusionError::Execution("sequence TIMESTAMP value is outside range".into())
        })?,
    };
    Ok(match unit {
        TimeUnit::Second => ScalarValue::TimestampSecond(Some(value), timezone.clone()),
        TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(value), timezone.clone()),
        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(value), timezone.clone()),
        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(value), timezone.clone()),
    })
}

fn sequence_temporal_order(value: &datafusion::common::ScalarValue) -> Result<i128> {
    use datafusion::common::ScalarValue;
    match value {
        ScalarValue::Date32(Some(value)) => Ok(i128::from(*value)),
        ScalarValue::TimestampSecond(Some(value), _) => Ok(i128::from(*value)),
        ScalarValue::TimestampMillisecond(Some(value), _) => Ok(i128::from(*value)),
        ScalarValue::TimestampMicrosecond(Some(value), _) => Ok(i128::from(*value)),
        ScalarValue::TimestampNanosecond(Some(value), _) => Ok(i128::from(*value)),
        other => Err(DataFusionError::Execution(format!(
            "sequence expected a non-null DATE or TIMESTAMP, got {}",
            other.data_type()
        ))),
    }
}

fn sequence_scalar(
    value: i64,
    data_type: &datafusion::arrow::datatypes::DataType,
) -> Result<datafusion::common::ScalarValue> {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;

    Ok(match data_type {
        DataType::Int8 => ScalarValue::Int8(Some(i8::try_from(value).map_err(|_| {
            DataFusionError::Execution("sequence value exceeds TINYINT range".into())
        })?)),
        DataType::Int16 => ScalarValue::Int16(Some(i16::try_from(value).map_err(|_| {
            DataFusionError::Execution("sequence value exceeds SMALLINT range".into())
        })?)),
        DataType::Int32 => {
            ScalarValue::Int32(Some(i32::try_from(value).map_err(|_| {
                DataFusionError::Execution("sequence value exceeds INT range".into())
            })?))
        }
        DataType::Int64 => ScalarValue::Int64(Some(value)),
        other => {
            return Err(DataFusionError::Internal(format!(
                "unsupported sequence item type {other}"
            )));
        }
    })
}

impl SparkFlattenFunction {
    fn new() -> Self {
        Self {
            signature: Signature::array(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkFlattenFunction {
    fn name(&self) -> &str {
        "flatten"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        datafusion::functions_nested::flatten::Flatten::new().return_type(arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, LargeListArray, ListArray};
        use datafusion::arrow::buffer::NullBuffer;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::utils::take_function_args;

        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let row_count = if scalar_result { 1 } else { args.number_rows };
        let [input] = take_function_args(self.name(), args.args)?;
        let input = input.to_array(row_count)?;
        let kernel_args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::clone(&input))],
            arg_fields: args.arg_fields,
            number_rows: row_count,
            return_field: args.return_field,
            config_options: args.config_options,
        };
        let flattened = datafusion::functions_nested::flatten::Flatten::new()
            .invoke_with_args(kernel_args)?
            .to_array(row_count)?;

        let invalid_inner = match input.data_type() {
            DataType::List(_) => {
                let outer = datafusion::common::cast::as_list_array(&input)?;
                let inner_values = outer.values();
                (0..row_count)
                    .map(|row| {
                        !outer.is_null(row)
                            && (outer.value_offsets()[row]..outer.value_offsets()[row + 1])
                                .any(|index| inner_values.is_null(index as usize))
                    })
                    .collect::<Vec<_>>()
            }
            DataType::LargeList(_) => {
                let outer = datafusion::common::cast::as_large_list_array(&input)?;
                let inner_values = outer.values();
                (0..row_count)
                    .map(|row| {
                        !outer.is_null(row)
                            && (outer.value_offsets()[row]..outer.value_offsets()[row + 1])
                                .any(|index| inner_values.is_null(index as usize))
                    })
                    .collect::<Vec<_>>()
            }
            _ => vec![false; row_count],
        };

        let validity = (0..row_count)
            .map(|row| !flattened.is_null(row) && !invalid_inner[row])
            .collect::<Vec<_>>();
        let nulls = Some(NullBuffer::from(validity));
        let output = match flattened.data_type() {
            DataType::List(_) => {
                let array = flattened
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("flatten returned a non-ListArray".into())
                    })?;
                let (field, offsets, values, _) = array.clone().into_parts();
                Arc::new(ListArray::new(field, offsets, values, nulls))
                    as datafusion::arrow::array::ArrayRef
            }
            DataType::LargeList(_) => {
                let array = flattened
                    .as_any()
                    .downcast_ref::<LargeListArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("flatten returned a non-LargeListArray".into())
                    })?;
                let (field, offsets, values, _) = array.clone().into_parts();
                Arc::new(LargeListArray::new(field, offsets, values, nulls))
                    as datafusion::arrow::array::ArrayRef
            }
            _ => flattened,
        };

        if scalar_result {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&output, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

impl SparkArrayPositionFunction {
    fn new(function_name: &'static str) -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
            function_name,
        }
    }
}

impl ScalarUDFImpl for SparkArrayPositionFunction {
    fn name(&self) -> &str {
        self.function_name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<Vec<datafusion::arrow::datatypes::DataType>> {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::utils::take_function_args;

        let [array, element] = take_function_args("array_position", arg_types)?;
        let (element_type, large) = match array {
            DataType::List(field) => (field.data_type().clone(), false),
            DataType::LargeList(field) => (field.data_type().clone(), true),
            DataType::FixedSizeList(field, _) => (field.data_type().clone(), false),
            DataType::Null => {
                return Err(DataFusionError::Plan(
                    "array_position expects an array as its first argument, got NULL".into(),
                ));
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "array_position expects an array, got {other}"
                )));
            }
        };
        let common = datafusion::logical_expr::type_coercion::binary::type_union_resolution(&[
            element_type,
            element.clone(),
        ])
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "array_position cannot compare array elements with type {element}"
            ))
        })?;
        let field = std::sync::Arc::new(datafusion::arrow::datatypes::Field::new(
            "item",
            common.clone(),
            true,
        ));
        let array_type = if large {
            DataType::LargeList(field)
        } else {
            DataType::List(field)
        };
        Ok(vec![array_type, common])
    }

    fn return_type(
        &self,
        _arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        Ok(datafusion::arrow::datatypes::DataType::Int64)
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<std::sync::Arc<datafusion::arrow::datatypes::Field>> {
        use datafusion::arrow::datatypes::DataType;

        let [array, element] = args.arg_fields else {
            return Err(DataFusionError::Plan(
                "array_position requires exactly two arguments".into(),
            ));
        };
        if array.data_type() == &DataType::Null {
            return Err(DataFusionError::Plan(
                "array_position expects an array as its first argument, got NULL".into(),
            ));
        }
        // Spark's tightest common type: no string promotion.
        if let DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) = array.data_type() {
            let text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
            let (element_type, value) = (field.data_type(), element.data_type());
            if text(element_type) != text(value) && value != &DataType::Null && element_type != &DataType::Null {
                return Err(DataFusionError::Plan(format!(
                    "array_position arguments have incompatible element types {element_type} and {value}"
                )));
            }
        }
        let nullable =
            array.is_nullable() || element.is_nullable() || element.data_type() == &DataType::Null;
        Ok(std::sync::Arc::new(
            datafusion::arrow::datatypes::Field::new(
                "array_position",
                datafusion::arrow::datatypes::DataType::Int64,
                nullable,
            ),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, Int64Array, UInt64Array};
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::utils::take_function_args;
        use datafusion::logical_expr::ColumnarValue;

        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let row_count = if scalar_result { 1 } else { args.number_rows };
        let [array, element] = take_function_args("array_position", args.args)?;
        let array = array.to_array(row_count)?;
        let element = element.to_array(row_count)?;
        let mut result = Vec::with_capacity(row_count);

        if matches!(array.data_type(), DataType::Null) {
            result.resize(row_count, None);
        } else {
            // `coerce_types` resolves a common element type during planning,
            // but the runtime ColumnarValue can still carry the needle's
            // original physical type (for example INT against ARRAY<BIGINT>).
            // Catalyst casts both expressions to the common type before the
            // ArrayPosition expression evaluates them. Mirror that cast here
            // before delegating to DataFusion's nested-array search kernel.
            let array_element_type = match array.data_type() {
                DataType::List(field)
                | DataType::LargeList(field)
                | DataType::FixedSizeList(field, _) => field.data_type(),
                other => {
                    return Err(DataFusionError::Plan(format!(
                        "array_position expects an array, got {other}"
                    )));
                }
            };
            let element = if element.data_type() == array_element_type {
                element
            } else {
                datafusion::arrow::compute::cast(&element, array_element_type)?
            };
            if array_element_type.is_nested() {
                use datafusion::arrow::array::{LargeListArray, ListArray, make_comparator};
                use datafusion::arrow::compute::SortOptions;
                use std::cmp::Ordering;

                for row in 0..row_count {
                    if array.is_null(row) || element.is_null(row) {
                        result.push(None);
                        continue;
                    }
                    let items = match array.data_type() {
                        DataType::List(_) => array
                            .as_any()
                            .downcast_ref::<ListArray>()
                            .ok_or_else(|| {
                                DataFusionError::Internal(
                                    "array_position expected a ListArray".into(),
                                )
                            })?
                            .value(row),
                        DataType::LargeList(_) => array
                            .as_any()
                            .downcast_ref::<LargeListArray>()
                            .ok_or_else(|| {
                                DataFusionError::Internal(
                                    "array_position expected a LargeListArray".into(),
                                )
                            })?
                            .value(row),
                        other => {
                            return Err(DataFusionError::Plan(format!(
                                "array_position expects an array, got {other}"
                            )));
                        }
                    };
                    let needle = element.slice(row, 1);
                    let compare = make_comparator(
                        items.as_ref(),
                        needle.as_ref(),
                        SortOptions {
                            descending: false,
                            nulls_first: true,
                        },
                    )?;
                    let position = (0..items.len())
                        .find(|index| compare(*index, 0) == Ordering::Equal)
                        .map(|index| index + 1);
                    result.push(position.map(|position| position as i64));
                }
            } else {
                let inner_args = ScalarFunctionArgs {
                    args: vec![
                        ColumnarValue::Array(std::sync::Arc::clone(&array)),
                        ColumnarValue::Array(std::sync::Arc::clone(&element)),
                    ],
                    arg_fields: args.arg_fields,
                    number_rows: row_count,
                    return_field: args.return_field,
                    config_options: args.config_options,
                };
                let positions = datafusion::functions_nested::position::ArrayPosition::new()
                    .invoke_with_args(inner_args)?
                    .to_array(row_count)?;
                let positions = positions
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "DataFusion array_position did not return UINT64".into(),
                        )
                    })?;
                for row in 0..row_count {
                    if array.is_null(row) || element.is_null(row) {
                        result.push(None);
                    } else if positions.is_null(row) {
                        result.push(Some(0));
                    } else {
                        let position = i64::try_from(positions.value(row)).map_err(|_| {
                            DataFusionError::Execution(
                                "array_position result exceeds Spark LONG range".into(),
                            )
                        })?;
                        result.push(Some(position));
                    }
                }
            }
        }

        let result = Int64Array::from(result);
        if scalar_result {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&result, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(std::sync::Arc::new(result)))
        }
    }
}

impl SparkSortArrayFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(1),
                    datafusion::logical_expr::TypeSignature::Any(2),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for SparkSortArrayFunction {
    fn name(&self) -> &str {
        "sort_array"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<Vec<datafusion::arrow::datatypes::DataType>> {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::utils::take_function_args;

        let [array, ascending] = if arg_types.len() == 1 {
            [
                arg_types.first().ok_or_else(|| {
                    DataFusionError::Plan("sort_array requires an array argument".into())
                })?,
                &DataType::Boolean,
            ]
        } else {
            take_function_args(self.name(), arg_types)?
        };
        let array_type = match array {
            DataType::Null => DataType::Null,
            DataType::List(field) => DataType::List(std::sync::Arc::clone(field)),
            DataType::LargeList(field) => DataType::LargeList(std::sync::Arc::clone(field)),
            DataType::FixedSizeList(field, _) => DataType::List(std::sync::Arc::clone(field)),
            other => {
                return Err(DataFusionError::Plan(format!(
                    "sort_array expects an array, got {other}"
                )));
            }
        };
        if !matches!(ascending, DataType::Boolean | DataType::Null) {
            return Err(DataFusionError::Plan(format!(
                "sort_array ascendingOrder must be BOOLEAN, got {ascending}"
            )));
        }
        if arg_types.len() == 1 {
            Ok(vec![array_type])
        } else {
            Ok(vec![array_type, DataType::Boolean])
        }
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        arg_types
            .first()
            .cloned()
            .ok_or_else(|| DataFusionError::Plan("sort_array requires an array argument".into()))
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<std::sync::Arc<datafusion::arrow::datatypes::Field>> {
        use datafusion::arrow::datatypes::Field;
        use datafusion::common::utils::take_function_args;

        let [array, ascending] = if args.arg_fields.len() == 1 {
            let array = args.arg_fields.first().ok_or_else(|| {
                DataFusionError::Plan("sort_array requires an array argument".into())
            })?;
            return Ok(std::sync::Arc::new(Field::new(
                self.name(),
                array.data_type().clone(),
                array.is_nullable(),
            )));
        } else {
            take_function_args(self.name(), args.arg_fields)?
        };
        Ok(std::sync::Arc::new(Field::new(
            self.name(),
            array.data_type().clone(),
            array.is_nullable() || ascending.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::common::utils::take_function_args;
        use datafusion::logical_expr::ColumnarValue;

        let output_type = args.return_type().clone();
        let number_rows = args.number_rows;

        let [array, ascending] = if args.args.len() == 1 {
            let array = args.args.pop().ok_or_else(|| {
                DataFusionError::Plan("sort_array requires an array argument".into())
            })?;
            [
                array,
                ColumnarValue::Scalar(datafusion::common::ScalarValue::Boolean(Some(true))),
            ]
        } else {
            take_function_args(self.name(), args.args)?
        };
        let ascending = match ascending {
            ColumnarValue::Scalar(datafusion::common::ScalarValue::Boolean(value)) => value,
            ColumnarValue::Array(_) => {
                return Err(DataFusionError::Plan(
                    "sort_array ascendingOrder must be a constant BOOLEAN".into(),
                ));
            }
            ColumnarValue::Scalar(value) => {
                return Err(DataFusionError::Plan(format!(
                    "sort_array ascendingOrder must be BOOLEAN, got {}",
                    value.data_type()
                )));
            }
        };
        // Spark's SortArray is null-intolerant: a NULL ascendingOrder makes
        // the whole result NULL, regardless of whether the input array is NULL.
        if ascending.is_none() {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(&output_type, number_rows),
            ));
        }
        let order = match ascending {
            Some(true) => datafusion::common::ScalarValue::Utf8(Some("ASC".to_owned())),
            Some(false) => datafusion::common::ScalarValue::Utf8(Some("DESC".to_owned())),
            None => datafusion::common::ScalarValue::Utf8(None),
        };
        let nulls_order = match ascending {
            Some(false) => datafusion::common::ScalarValue::Utf8(Some("NULLS LAST".to_owned())),
            _ => datafusion::common::ScalarValue::Utf8(Some("NULLS FIRST".to_owned())),
        };
        args.args = vec![
            array,
            ColumnarValue::Scalar(order),
            ColumnarValue::Scalar(nulls_order),
        ];
        datafusion::functions_nested::sort::ArraySort::new().invoke_with_args(args)
    }
}

impl SparkGetFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
        }
    }
}

impl SparkElementAtFunction {
    fn new(try_mode: bool) -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
            try_mode,
        }
    }

    fn value_type(data_type: &DataType) -> Result<DataType> {
        match data_type {
            DataType::List(field) | DataType::LargeList(field) => Ok(field.data_type().clone()),
            DataType::FixedSizeList(field, _) => Ok(field.data_type().clone()),
            DataType::Map(entries, _) => match entries.data_type() {
                DataType::Struct(fields) if fields.len() == 2 => Ok(fields[1].data_type().clone()),
                other => Err(DataFusionError::Plan(format!(
                    "element_at expected MAP entries as a key/value struct, got {other}"
                ))),
            },
            DataType::Null => Ok(DataType::Null),
            other => Err(DataFusionError::Plan(format!(
                "element_at expects an ARRAY or MAP as its first argument, got {other}"
            ))),
        }
    }
}

impl ScalarUDFImpl for SparkElementAtFunction {
    fn name(&self) -> &str {
        if self.try_mode {
            "try_element_at"
        } else {
            "element_at"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        use datafusion::common::utils::take_function_args;

        let [container, extraction] = take_function_args(self.name(), arg_types)?;
        match container {
            DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _) => {
                if !extraction.is_integer() && !matches!(extraction, DataType::Null) {
                    return Err(DataFusionError::Plan(format!(
                        "{} array index must be an integer, got {extraction}",
                        self.name()
                    )));
                }
                Ok(vec![container.clone(), DataType::Int64])
            }
            DataType::Map(entries, sorted) => {
                let fields = match entries.data_type() {
                    DataType::Struct(fields) if fields.len() == 2 => fields,
                    other => {
                        return Err(DataFusionError::Plan(format!(
                            "{} expected MAP entries as a key/value struct, got {other}",
                            self.name()
                        )));
                    }
                };
                let key_type =
                    datafusion::logical_expr::type_coercion::binary::type_union_resolution(&[
                        fields[0].data_type().clone(),
                        extraction.clone(),
                    ])
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "{} map key type {} has no common type with lookup key {}",
                            self.name(),
                            fields[0].data_type(),
                            extraction
                        ))
                    })?;
                let key_field = std::sync::Arc::new(
                    fields[0].as_ref().clone().with_data_type(key_type.clone()),
                );
                let entries = std::sync::Arc::new(entries.as_ref().clone().with_data_type(
                    DataType::Struct(datafusion::arrow::datatypes::Fields::from(vec![
                        key_field,
                        std::sync::Arc::clone(&fields[1]),
                    ])),
                ));
                Ok(vec![DataType::Map(entries, *sorted), key_type])
            }
            DataType::Null => Ok(vec![DataType::Null, extraction.clone()]),
            other => Err(DataFusionError::Plan(format!(
                "{} expects an ARRAY or MAP as its first argument, got {other}",
                self.name()
            ))),
        }
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let [container, index] = arg_types else {
            return Err(DataFusionError::Plan(format!(
                "{} expects two arguments, got {}",
                self.name(),
                arg_types.len()
            )));
        };
        // Spark's array index is an INT, with no implicit cast to it from
        // STRING or BIGINT.
        if matches!(container, DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _))
            && !matches!(index, DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Null)
        {
            return Err(DataFusionError::Plan(format!(
                "{} array index must be an integer, got {index}",
                self.name()
            )));
        }
        Self::value_type(container)
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<std::sync::Arc<datafusion::arrow::datatypes::Field>> {
        use datafusion::common::utils::take_function_args;
        let [container, index] = take_function_args(self.name(), args.arg_fields)?;
        self.return_type(&[container.data_type().clone(), index.data_type().clone()])?;
        Ok(std::sync::Arc::new(
            datafusion::arrow::datatypes::Field::new(
                self.name(),
                Self::value_type(container.data_type())?,
                true,
            ),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::{
            Array, FixedSizeListArray, LargeListArray, ListArray, MapArray,
        };
        use datafusion::arrow::compute::cast;
        use datafusion::common::ScalarValue;

        let [container, extraction] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "{} expects two arguments, got {}",
                self.name(),
                args.args.len()
            )));
        };
        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let row_count = if scalar_result { 1 } else { args.number_rows };
        let container = container.to_array(row_count)?;
        let extraction = extraction.to_array(row_count)?;
        let output_type = Self::value_type(container.data_type())?;
        let mut output = Vec::with_capacity(row_count);

        match container.data_type() {
            DataType::List(_) => {
                let lists = container
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("ARRAY type did not contain a ListArray".into())
                    })?;
                let indexes = cast(&extraction, &DataType::Int64)?;
                let indexes = indexes
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("element_at index was not cast to BIGINT".into())
                    })?;
                for row in 0..row_count {
                    if lists.is_null(row) || indexes.is_null(row) {
                        output.push(ScalarValue::try_new_null(&output_type)?);
                        continue;
                    }
                    let start = lists.value_offsets()[row] as usize;
                    let end = lists.value_offsets()[row + 1] as usize;
                    let index = array_index(
                        indexes.value(row),
                        end - start,
                        self.try_mode,
                        args.config_options.execution.enable_ansi_mode,
                    )?;
                    output.push(match index {
                        Some(index) => ScalarValue::try_from_array(lists.values(), start + index)?,
                        None => ScalarValue::try_new_null(&output_type)?,
                    });
                }
            }
            DataType::LargeList(_) => {
                let lists = container
                    .as_any()
                    .downcast_ref::<LargeListArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "ARRAY type did not contain a LargeListArray".into(),
                        )
                    })?;
                let indexes = cast(&extraction, &DataType::Int64)?;
                let indexes = indexes
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("element_at index was not cast to BIGINT".into())
                    })?;
                for row in 0..row_count {
                    if lists.is_null(row) || indexes.is_null(row) {
                        output.push(ScalarValue::try_new_null(&output_type)?);
                        continue;
                    }
                    let start = usize::try_from(lists.value_offsets()[row]).map_err(|_| {
                        DataFusionError::Internal("negative LargeList offset".into())
                    })?;
                    let end = usize::try_from(lists.value_offsets()[row + 1]).map_err(|_| {
                        DataFusionError::Internal("negative LargeList offset".into())
                    })?;
                    let index = array_index(
                        indexes.value(row),
                        end - start,
                        self.try_mode,
                        args.config_options.execution.enable_ansi_mode,
                    )?;
                    output.push(match index {
                        Some(index) => ScalarValue::try_from_array(lists.values(), start + index)?,
                        None => ScalarValue::try_new_null(&output_type)?,
                    });
                }
            }
            DataType::FixedSizeList(_, size) => {
                let lists = container
                    .as_any()
                    .downcast_ref::<FixedSizeListArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "ARRAY type did not contain a FixedSizeListArray".into(),
                        )
                    })?;
                let indexes = cast(&extraction, &DataType::Int64)?;
                let indexes = indexes
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("element_at index was not cast to BIGINT".into())
                    })?;
                for row in 0..row_count {
                    if lists.is_null(row) || indexes.is_null(row) {
                        output.push(ScalarValue::try_new_null(&output_type)?);
                        continue;
                    }
                    let index = array_index(
                        indexes.value(row),
                        *size as usize,
                        self.try_mode,
                        args.config_options.execution.enable_ansi_mode,
                    )?;
                    output.push(match index {
                        Some(index) => ScalarValue::try_from_array(
                            lists.values(),
                            row * *size as usize + index,
                        )?,
                        None => ScalarValue::try_new_null(&output_type)?,
                    });
                }
            }
            DataType::Map(_, _) => {
                let maps = container
                    .as_any()
                    .downcast_ref::<MapArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("MAP type did not contain a MapArray".into())
                    })?;
                let keys = if extraction.data_type() == maps.key_type() {
                    std::sync::Arc::clone(&extraction)
                } else {
                    // `coerce_types` requests the map's key type; casting here also handles
                    // scalar expressions whose Arrow representation arrived unnormalized.
                    cast(&extraction, maps.key_type())?
                };
                for row in 0..row_count {
                    if maps.is_null(row) || keys.is_null(row) {
                        output.push(ScalarValue::try_new_null(&output_type)?);
                        continue;
                    }
                    let key = ScalarValue::try_from_array(&keys, row)?;
                    let start = maps.value_offsets()[row] as usize;
                    let end = maps.value_offsets()[row + 1] as usize;
                    let mut found = None;
                    for entry in start..end {
                        if map_key_values_equal(
                            &ScalarValue::try_from_array(maps.keys(), entry)?,
                            &key,
                        ) {
                            found = Some(entry);
                            break;
                        }
                    }
                    output.push(match found {
                        Some(entry) => ScalarValue::try_from_array(maps.values(), entry)?,
                        None => ScalarValue::try_new_null(&output_type)?,
                    });
                }
            }
            DataType::Null => output.resize(row_count, ScalarValue::Null),
            other => {
                return Err(DataFusionError::Plan(format!(
                    "{} expects an ARRAY or MAP as its first argument, got {other}",
                    self.name()
                )));
            }
        }

        let array = if output.is_empty() {
            datafusion::arrow::array::new_empty_array(&output_type)
        } else {
            ScalarValue::iter_to_array(output)?
        };
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

fn array_index(index: i64, length: usize, try_mode: bool, ansi: bool) -> Result<Option<usize>> {
    if index == 0 {
        return Err(DataFusionError::Execution(
            "[INVALID_INDEX_OF_ZERO] The index 0 is invalid. An index shall be either < 0 or > 0 \
             (the first element has index 1). SQLSTATE: 22003"
                .into(),
        ));
    }
    let length = length as i128;
    let index_wide = i128::from(index);
    let adjusted = if index_wide > 0 {
        index_wide - 1
    } else {
        length + index_wide
    };
    if adjusted < 0 || adjusted >= length {
        if ansi && !try_mode {
            return Err(DataFusionError::Execution(format!(
                "[INVALID_ARRAY_INDEX_IN_ELEMENT_AT] The index {index} is out of bounds. The array \
                 has {length} elements. Use `try_element_at` to tolerate accessing element at \
                 invalid index and return NULL instead. SQLSTATE: 22003"
            )));
        }
        Ok(None)
    } else {
        Ok(Some(adjusted as usize))
    }
}

impl ScalarUDFImpl for SparkGetFunction {
    fn name(&self) -> &str {
        "get"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<Vec<datafusion::arrow::datatypes::DataType>> {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::utils::take_function_args;

        let [array, index] = take_function_args(self.name(), arg_types)?;
        let array_type = match array {
            DataType::Null => DataType::Null,
            DataType::List(field) => DataType::List(std::sync::Arc::clone(field)),
            DataType::LargeList(field) => DataType::LargeList(std::sync::Arc::clone(field)),
            DataType::FixedSizeList(field, _) => DataType::List(std::sync::Arc::clone(field)),
            other => {
                return Err(DataFusionError::Plan(format!(
                    "get expects an array as its first argument, got {other}"
                )));
            }
        };
        if !index.is_integer() && !matches!(index, DataType::Null) {
            return Err(DataFusionError::Plan(format!(
                "get index must be an integer, got {index}"
            )));
        }
        Ok(vec![array_type, DataType::Int32])
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        datafusion::functions_nested::extract::ArrayElement::new().return_type(arg_types)
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<std::sync::Arc<datafusion::arrow::datatypes::Field>> {
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::common::utils::take_function_args;

        let [array, _index] = take_function_args(self.name(), args.arg_fields)?;
        let data_type = match array.data_type() {
            DataType::Null => DataType::Null,
            DataType::List(field) | DataType::LargeList(field) => field.data_type().clone(),
            other => {
                return Err(DataFusionError::Plan(format!(
                    "get expects an array as its first argument, got {other}"
                )));
            }
        };
        Ok(std::sync::Arc::new(Field::new(
            self.name(),
            data_type,
            true,
        )))
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, Int32Array, Int64Array};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::utils::take_function_args;

        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let row_count = if scalar_result { 1 } else { args.number_rows };
        let [array, index] = take_function_args(self.name(), args.args)?;
        let array = array.to_array(row_count)?;
        let index = index.to_array(row_count)?;
        let index = cast(&index, &DataType::Int32)?;
        let index = index
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| DataFusionError::Internal("get index was not cast to INT".into()))?;
        let adjusted = Int64Array::from(
            index
                .iter()
                .map(|value| value.map(|value| if value < 0 { 0 } else { i64::from(value) + 1 }))
                .collect::<Vec<_>>(),
        );
        args.args = vec![
            ColumnarValue::Array(array),
            ColumnarValue::Array(std::sync::Arc::new(adjusted)),
        ];
        let output =
            datafusion::functions_nested::extract::ArrayElement::new().invoke_with_args(args)?;
        if scalar_result {
            match output {
                ColumnarValue::Scalar(value) => Ok(ColumnarValue::Scalar(value)),
                ColumnarValue::Array(array) => Ok(ColumnarValue::Scalar(
                    datafusion::common::ScalarValue::try_from_array(&array, 0)?,
                )),
            }
        } else {
            Ok(output)
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkArraysZipFunction {
    signature: Signature,
    spark_field_names: Option<Vec<String>>,
}

impl SparkArraysZipFunction {
    fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
            spark_field_names: None,
        }
    }

    fn with_spark_field_names(mut self, names: Vec<String>) -> Self {
        self.spark_field_names = Some(names);
        self
    }

    fn field_names(&self, arity: usize) -> Vec<String> {
        self.spark_field_names
            .as_ref()
            .filter(|names| names.len() == arity)
            .cloned()
            .unwrap_or_else(|| (0..arity).map(|index| index.to_string()).collect())
    }

    fn output_type(
        arg_types: &[datafusion::arrow::datatypes::DataType],
        field_names: &[String],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::{DataType, Field, Fields};

        if arg_types.is_empty() {
            return Err(DataFusionError::Plan(
                "arrays_zip requires at least one array argument".into(),
            ));
        }
        let mut struct_fields = Vec::with_capacity(arg_types.len());
        for (index, (arg_type, name)) in arg_types.iter().zip(field_names).enumerate() {
            let element_type = match arg_type {
                DataType::List(field)
                | DataType::LargeList(field)
                | DataType::FixedSizeList(field, _) => field.data_type().clone(),
                DataType::Null => DataType::Null,
                other => {
                    return Err(DataFusionError::Plan(format!(
                        "arrays_zip argument {index} must be an array, got {other}"
                    )));
                }
            };
            struct_fields.push(Field::new(name, element_type, true));
        }
        Ok(DataType::List(std::sync::Arc::new(Field::new_list_field(
            DataType::Struct(Fields::from(struct_fields)),
            false,
        ))))
    }
}

impl ScalarUDFImpl for SparkArraysZipFunction {
    fn name(&self) -> &str {
        "arrays_zip"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        let field_names = self.field_names(arg_types.len());
        Self::output_type(arg_types, &field_names)
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<std::sync::Arc<datafusion::arrow::datatypes::Field>> {
        use datafusion::arrow::datatypes::Field;
        let names = self.field_names(args.arg_fields.len());
        let data_type = Self::output_type(
            &args
                .arg_fields
                .iter()
                .map(|field| field.data_type().clone())
                .collect::<Vec<_>>(),
            &names,
        )?;
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(std::sync::Arc::new(Field::new(
            self.name(),
            data_type,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, ArrayRef, LargeListArray, ListArray, StructArray};
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;

        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let row_count = args.number_rows;
        // Spark's ArraysZip is null-intolerant across its array arguments. The
        // DataFusion nested kernel only marks a row null when every input
        // array is null, so retain Spark's row-level validity before invoking
        // that kernel and apply it to the result below.
        let output_rows = if scalar_result { 1 } else { row_count };
        let spark_null_rows = (0..output_rows)
            .map(|row| {
                args.args.iter().any(|argument| match argument {
                    ColumnarValue::Scalar(value) => value.is_null(),
                    ColumnarValue::Array(array) => array.is_null(row),
                })
            })
            .collect::<Vec<_>>();
        let output_field = std::sync::Arc::clone(&args.return_field);
        let zipped =
            datafusion::functions_nested::arrays_zip::ArraysZip::new().invoke_with_args(args)?;
        let zipped = zipped.to_array(output_rows)?;
        let DataType::List(output_element_field) = output_field.data_type() else {
            return Err(DataFusionError::Internal(format!(
                "arrays_zip expected LIST output, got {}",
                output_field.data_type()
            )));
        };
        let output_fields = match output_element_field.data_type() {
            DataType::Struct(fields) => fields.clone(),
            other => {
                return Err(DataFusionError::Internal(format!(
                    "arrays_zip expected STRUCT elements, got {other}"
                )));
            }
        };
        let result: ArrayRef = match zipped.data_type() {
            DataType::List(_) => {
                let list = zipped.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                    DataFusionError::Internal("LIST type did not contain ListArray".into())
                })?;
                let values = list
                    .values()
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("arrays_zip elements were not structs".into())
                    })?;
                let renamed = std::sync::Arc::new(StructArray::try_new(
                    output_fields,
                    values.columns().to_vec(),
                    values.nulls().cloned(),
                )?);
                let nulls = datafusion::arrow::buffer::NullBuffer::from(
                    (0..list.len())
                        .map(|row| !spark_null_rows[row] && !list.is_null(row))
                        .collect::<Vec<_>>(),
                );
                std::sync::Arc::new(ListArray::try_new(
                    std::sync::Arc::clone(output_element_field),
                    list.offsets().clone(),
                    renamed,
                    Some(nulls),
                )?)
            }
            DataType::LargeList(_) => {
                let list = zipped
                    .as_any()
                    .downcast_ref::<LargeListArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "LARGE_LIST type did not contain LargeListArray".into(),
                        )
                    })?;
                let values = list
                    .values()
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("arrays_zip elements were not structs".into())
                    })?;
                let renamed = std::sync::Arc::new(StructArray::try_new(
                    output_fields,
                    values.columns().to_vec(),
                    values.nulls().cloned(),
                )?);
                let nulls = datafusion::arrow::buffer::NullBuffer::from(
                    (0..list.len())
                        .map(|row| !spark_null_rows[row] && !list.is_null(row))
                        .collect::<Vec<_>>(),
                );
                std::sync::Arc::new(LargeListArray::try_new(
                    std::sync::Arc::clone(output_element_field),
                    list.offsets().clone(),
                    renamed,
                    Some(nulls),
                )?)
            }
            other => {
                return Err(DataFusionError::Internal(format!(
                    "arrays_zip provider returned unexpected type {other}"
                )));
            }
        };
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

impl SparkArraysOverlapFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for SparkArraysOverlapFunction {
    fn name(&self) -> &str {
        "arrays_overlap"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        Ok(datafusion::arrow::datatypes::DataType::Boolean)
    }

    fn coerce_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<Vec<datafusion::arrow::datatypes::DataType>> {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::utils::take_function_args;

        let [left, right] = take_function_args(self.name(), arg_types)?;
        let element_type = |data_type: &DataType| match data_type {
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _) => Some(field.data_type().clone()),
            DataType::Null => None,
            _ => None,
        };
        let left_element = element_type(left);
        let right_element = element_type(right);
        if left_element.is_none() && !matches!(left, DataType::Null) {
            return Err(DataFusionError::Plan(format!(
                "arrays_overlap expects array arguments, got {left}"
            )));
        }
        if right_element.is_none() && !matches!(right, DataType::Null) {
            return Err(DataFusionError::Plan(format!(
                "arrays_overlap expects array arguments, got {right}"
            )));
        }
        let element_types = [left_element, right_element]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        let common = if element_types.is_empty() {
            DataType::Null
        } else {
            datafusion::logical_expr::type_coercion::binary::type_union_resolution(&element_types)
                .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "arrays_overlap requires element types with a common type: {element_types:?}"
                ))
            })?
        };
        let field = std::sync::Arc::new(datafusion::arrow::datatypes::Field::new(
            "item", common, true,
        ));
        let coerce_array = |data_type: &DataType| match data_type {
            DataType::LargeList(_) => DataType::LargeList(std::sync::Arc::clone(&field)),
            _ => DataType::List(std::sync::Arc::clone(&field)),
        };
        Ok(vec![coerce_array(left), coerce_array(right)])
    }

    fn return_field_from_args(
        &self,
        _args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<std::sync::Arc<datafusion::arrow::datatypes::Field>> {
        Ok(std::sync::Arc::new(
            datafusion::arrow::datatypes::Field::new(
                self.name(),
                datafusion::arrow::datatypes::DataType::Boolean,
                true,
            ),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::{Array, BooleanArray, LargeListArray, ListArray};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::common::utils::take_function_args;

        fn scalar_equal(left: &ScalarValue, right: &ScalarValue) -> bool {
            match (left, right) {
                (ScalarValue::Float32(Some(a)), ScalarValue::Float32(Some(b))) => {
                    a == b || (a.is_nan() && b.is_nan())
                }
                (ScalarValue::Float64(Some(a)), ScalarValue::Float64(Some(b))) => {
                    a == b || (a.is_nan() && b.is_nan())
                }
                _ => left == right,
            }
        }

        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let row_count = if scalar_result { 1 } else { args.number_rows };
        let [left, right] = take_function_args(self.name(), args.args)?;
        let left = left.to_array(row_count)?;
        let right = right.to_array(row_count)?;
        let coerced_types =
            self.coerce_types(&[left.data_type().clone(), right.data_type().clone()])?;
        let [left_type, right_type] = coerced_types.as_slice() else {
            return Err(DataFusionError::Internal(
                "arrays_overlap coercion returned an unexpected number of types".into(),
            ));
        };
        let left = cast(&left, left_type)?;
        let right = cast(&right, right_type)?;
        let mut results = Vec::with_capacity(row_count);
        for row in 0..row_count {
            let (left_values, left_null) = match left.data_type() {
                DataType::List(_) => {
                    let list = left.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                        DataFusionError::Internal("LIST type did not contain ListArray".into())
                    })?;
                    (list.value(row), list.is_null(row))
                }
                DataType::LargeList(_) => {
                    let list = left
                        .as_any()
                        .downcast_ref::<LargeListArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal(
                                "LARGE_LIST type did not contain LargeListArray".into(),
                            )
                        })?;
                    (list.value(row), list.is_null(row))
                }
                _ => {
                    return Err(DataFusionError::Internal(
                        "arrays_overlap input was not a list".into(),
                    ));
                }
            };
            let (right_values, right_null) = match right.data_type() {
                DataType::List(_) => {
                    let list = right.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                        DataFusionError::Internal("LIST type did not contain ListArray".into())
                    })?;
                    (list.value(row), list.is_null(row))
                }
                DataType::LargeList(_) => {
                    let list =
                        right
                            .as_any()
                            .downcast_ref::<LargeListArray>()
                            .ok_or_else(|| {
                                DataFusionError::Internal(
                                    "LARGE_LIST type did not contain LargeListArray".into(),
                                )
                            })?;
                    (list.value(row), list.is_null(row))
                }
                _ => {
                    return Err(DataFusionError::Internal(
                        "arrays_overlap input was not a list".into(),
                    ));
                }
            };
            if left_null || right_null {
                results.push(None);
                continue;
            }
            let left_has_null = (0..left_values.len()).any(|i| left_values.is_null(i));
            let right_has_null = (0..right_values.len()).any(|i| right_values.is_null(i));
            let mut overlap = false;
            'outer: for i in 0..left_values.len() {
                if left_values.is_null(i) {
                    continue;
                }
                let left_value = ScalarValue::try_from_array(&left_values, i)?;
                for j in 0..right_values.len() {
                    if right_values.is_null(j) {
                        continue;
                    }
                    let right_value = ScalarValue::try_from_array(&right_values, j)?;
                    if scalar_equal(&left_value, &right_value) {
                        overlap = true;
                        break 'outer;
                    }
                }
            }
            let result = if overlap {
                Some(true)
            } else if left_values.is_empty() || right_values.is_empty() {
                Some(false)
            } else if left_has_null || right_has_null {
                None
            } else {
                Some(false)
            };
            results.push(result);
        }
        let result = BooleanArray::from(results);
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(std::sync::Arc::new(result)))
        }
    }
}

impl SparkArrayInsertFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![datafusion::logical_expr::TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for SparkArrayInsertFunction {
    fn name(&self) -> &str {
        "array_insert"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        datafusion::common::internal_err!(
            "return_field_from_args should be used for Spark array_insert"
        )
    }

    fn coerce_types(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<Vec<datafusion::arrow::datatypes::DataType>> {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::utils::take_function_args;

        let [array, pos, item] = take_function_args(self.name(), arg_types)?;
        let (element, is_large) = match array {
            DataType::List(field) | DataType::FixedSizeList(field, _) => (field, false),
            DataType::LargeList(field) => (field, true),
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "array_insert requires an array, got {array}"
                )));
            }
        };
        if !pos.is_integer() {
            return Err(DataFusionError::Plan(format!(
                "array_insert position must be an integer, got {pos}"
            )));
        }
        let common = datafusion::logical_expr::type_coercion::binary::type_union_resolution(&[
            element.data_type().clone(),
            item.clone(),
        ])
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "array_insert element type {} cannot be combined with {item}",
                element.data_type()
            ))
        })?;
        let output_element = std::sync::Arc::new(datafusion::arrow::datatypes::Field::new(
            element.name(),
            common.clone(),
            true,
        ));
        let output_array = if is_large {
            DataType::LargeList(output_element)
        } else {
            DataType::List(output_element)
        };
        Ok(vec![output_array, DataType::Int32, common])
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<std::sync::Arc<datafusion::arrow::datatypes::Field>> {
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::common::utils::take_function_args;

        let [array, pos, _item] = take_function_args(self.name(), args.arg_fields)?;
        let field = match array.data_type() {
            DataType::List(field) | DataType::LargeList(field) => field,
            other => {
                return Err(DataFusionError::Plan(format!(
                    "array_insert requires an array, got {other}"
                )));
            }
        };
        let element =
            std::sync::Arc::new(Field::new(field.name(), field.data_type().clone(), true));
        let data_type = match array.data_type() {
            DataType::LargeList(_) => DataType::LargeList(element),
            _ => DataType::List(element),
        };
        Ok(std::sync::Arc::new(Field::new(
            self.name(),
            data_type,
            array.is_nullable() || pos.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::{
            Array, ArrayRef, GenericListArray, Int32Array, MutableArrayData, OffsetSizeTrait,
            make_array,
        };
        use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::{DataType, FieldRef};
        use datafusion::common::utils::take_function_args;

        fn insert<O: OffsetSizeTrait>(
            list: &GenericListArray<O>,
            item: &ArrayRef,
            pos: &Int32Array,
            element_field: FieldRef,
        ) -> Result<GenericListArray<O>> {
            const MAX_ARRAY_LENGTH: i64 = 2_147_483_632;
            let mut placements = Vec::with_capacity(list.len());
            let mut offsets = Vec::with_capacity(list.len() + 1);
            let mut total = 0usize;
            offsets.push(O::usize_as(0));

            for row in 0..list.len() {
                let placement = if list.is_null(row) || pos.is_null(row) {
                    None
                } else {
                    let index = i64::from(pos.value(row));
                    if index == 0 {
                        return Err(DataFusionError::Execution(
                            "[INVALID_INDEX_OF_ZERO] The index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1). SQLSTATE: 22003".into(),
                        ));
                    }
                    let len = list.value_length(row).as_usize() as i64;
                    let (before, leading_nulls, trailing_nulls, new_len) = if index > 0 {
                        let insertion = index - 1;
                        if insertion <= len {
                            (insertion, 0, 0, len + 1)
                        } else {
                            (len, 0, insertion - len, index)
                        }
                    } else if -index > len {
                        let new_len = -index;
                        (0, new_len - len - 1, 0, new_len)
                    } else {
                        (len + index + 1, 0, 0, len + 1)
                    };
                    if new_len > MAX_ARRAY_LENGTH {
                        return Err(DataFusionError::Execution(format!(
                            "[COLLECTION_SIZE_LIMIT_EXCEEDED.FUNCTION] Can't create array with {new_len} elements which exceeding the array size limit {MAX_ARRAY_LENGTH}, unsuccessful try to create arrays in the function `array_insert`. SQLSTATE: 54000"
                        )));
                    }
                    total = total.saturating_add(new_len as usize);
                    Some((
                        before as usize,
                        leading_nulls as usize,
                        trailing_nulls as usize,
                    ))
                };
                placements.push(placement);
                let Some(offset) = O::from_usize(total) else {
                    return Err(DataFusionError::Execution(
                        "array_insert result is too large for the list offset type".into(),
                    ));
                };
                offsets.push(offset);
            }

            let values = list.values().to_data();
            let item_data = item.to_data();
            if values.data_type() != item_data.data_type() {
                return Err(DataFusionError::Internal(format!(
                    "array_insert item type {} does not match element type {}",
                    item_data.data_type(),
                    values.data_type()
                )));
            }
            let mut output = MutableArrayData::with_capacities(
                vec![&values, &item_data],
                true,
                datafusion::arrow::array::Capacities::Array(total),
            );
            for (row, placement) in placements.iter().enumerate() {
                let Some((before, leading_nulls, trailing_nulls)) = placement else {
                    continue;
                };
                let start = list.value_offsets()[row].as_usize();
                let end = list.value_offsets()[row + 1].as_usize();
                output.try_extend(0, start, start + before)?;
                if *trailing_nulls > 0 {
                    output.try_extend(0, start + before, end)?;
                    output.try_extend_nulls(*trailing_nulls)?;
                    output.try_extend(1, row, row + 1)?;
                } else {
                    // Before the start, Spark puts the item first: [item, nulls…, array].
                    output.try_extend(1, row, row + 1)?;
                    output.try_extend_nulls(*leading_nulls)?;
                    output.try_extend(0, start + before, end)?;
                }
            }
            GenericListArray::try_new(
                element_field,
                OffsetBuffer::new(offsets.into()),
                make_array(output.freeze()),
                NullBuffer::union(list.nulls(), pos.nulls()),
            )
            .map_err(Into::into)
        }

        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let [array, pos, item] = take_function_args(self.name(), args.args)?;
        let row_count = if scalar_result { 1 } else { args.number_rows };
        let array = array.to_array(row_count)?;
        let pos = pos.to_array(row_count)?;
        let item = item.to_array(row_count)?;
        let output_type = args.return_field.data_type();
        let array = cast(&array, output_type)?;
        let element_field = match output_type {
            DataType::List(field) | DataType::LargeList(field) => std::sync::Arc::clone(field),
            other => {
                return Err(DataFusionError::Internal(format!(
                    "unexpected array_insert output type {other}"
                )));
            }
        };
        let item = cast(&item, element_field.data_type())?;
        let pos = cast(&pos, &DataType::Int32)?;
        let pos = pos.as_any().downcast_ref::<Int32Array>().ok_or_else(|| {
            DataFusionError::Internal("array_insert position was not cast to INT".into())
        })?;
        let result = match output_type {
            DataType::List(_) => {
                let list = array
                    .as_any()
                    .downcast_ref::<GenericListArray<i32>>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("LIST type did not contain ListArray".into())
                    })?;
                std::sync::Arc::new(insert(list, &item, pos, element_field)?) as ArrayRef
            }
            DataType::LargeList(_) => {
                let list = array
                    .as_any()
                    .downcast_ref::<GenericListArray<i64>>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "LARGE_LIST type did not contain LargeListArray".into(),
                        )
                    })?;
                std::sync::Arc::new(insert(list, &item, pos, element_field)?) as ArrayRef
            }
            other => {
                return Err(DataFusionError::Internal(format!(
                    "unexpected array_insert output type {other}"
                )));
            }
        };
        if scalar_result {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&result, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkArrayRemoveFunction {
    signature: Signature,
}

impl SparkArrayRemoveFunction {
    fn new() -> Self {
        Self {
            signature: Signature::array_and_element(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkArrayRemoveFunction {
    fn name(&self) -> &str {
        "array_remove"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        datafusion::common::internal_err!(
            "return_field_from_args should be used for Spark array_remove"
        )
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<std::sync::Arc<datafusion::arrow::datatypes::Field>> {
        datafusion::functions_nested::remove::ArrayRemoveAll::new().return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if let Some(result) = spark_array_remove::remove_struct(&args) {
            return result;
        }
        datafusion::functions_nested::remove::ArrayRemoveAll::new().invoke_with_args(args)
    }
}

impl SparkArrayAppendFunction {
    fn new() -> Self {
        Self {
            signature: Signature::array_and_element(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkArrayAppendFunction {
    fn name(&self) -> &str {
        "array_append"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        datafusion::common::internal_err!(
            "return_field_from_args should be used for Spark array_append"
        )
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<std::sync::Arc<datafusion::arrow::datatypes::Field>> {
        spark_array_pend_return_field(args, false)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke_spark_array_mutator(args, false)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkArrayPrependFunction {
    signature: Signature,
}

impl SparkArrayPrependFunction {
    fn new() -> Self {
        Self {
            signature: Signature::array_and_element(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkArrayPrependFunction {
    fn name(&self) -> &str {
        "array_prepend"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        datafusion::common::internal_err!(
            "return_field_from_args should be used for Spark array_prepend"
        )
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<std::sync::Arc<datafusion::arrow::datatypes::Field>> {
        spark_array_pend_return_field(args, true)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke_spark_array_mutator(args, true)
    }
}

fn spark_array_pend_return_field(
    args: datafusion::logical_expr::ReturnFieldArgs,
    prepend: bool,
) -> Result<std::sync::Arc<datafusion::arrow::datatypes::Field>> {
    use datafusion::arrow::datatypes::DataType;

    let [array_field, element_field] = args.arg_fields else {
        return Err(DataFusionError::Plan(format!(
            "array_{} expects two arguments, got {}",
            if prepend { "prepend" } else { "append" },
            args.arg_fields.len()
        )));
    };
    let array_nullable = array_field.is_nullable() || array_field.data_type() == &DataType::Null;
    let array_element_field = match array_field.data_type() {
        DataType::List(field) | DataType::LargeList(field) => Some(field),
        DataType::Null => None,
        other => {
            return Err(DataFusionError::Plan(format!(
                "array_{} expects an array as its first argument, got {other}",
                if prepend { "prepend" } else { "append" }
            )));
        }
    };

    let field = if prepend {
        let reversed_fields = vec![element_field.clone(), array_field.clone()];
        let reversed_scalars = vec![args.scalar_arguments[1], args.scalar_arguments[0]];
        datafusion::functions_nested::concat::ArrayPrepend::new().return_field_from_args(
            datafusion::logical_expr::ReturnFieldArgs {
                arg_fields: &reversed_fields,
                scalar_arguments: &reversed_scalars,
            },
        )?
    } else {
        datafusion::functions_nested::concat::ArrayAppend::new().return_field_from_args(args)?
    };
    let output_type = match (field.data_type(), array_element_field) {
        (DataType::List(output_element), Some(input_element)) => {
            let output_element = input_element
                .as_ref()
                .clone()
                .with_data_type(output_element.data_type().clone())
                // Spark's `ArrayInsert` result may always hold NULLs.
                .with_nullable(true);
            DataType::List(std::sync::Arc::new(output_element))
        }
        (DataType::LargeList(output_element), Some(input_element)) => {
            let output_element = input_element
                .as_ref()
                .clone()
                .with_data_type(output_element.data_type().clone())
                // Spark's `ArrayInsert` result may always hold NULLs.
                .with_nullable(true);
            DataType::LargeList(std::sync::Arc::new(output_element))
        }
        (output_type, _) => output_type.clone(),
    };
    Ok(std::sync::Arc::new(
        field
            .as_ref()
            .clone()
            .with_data_type(output_type)
            .with_nullable(array_nullable),
    ))
}

fn invoke_spark_array_mutator(
    mut args: ScalarFunctionArgs,
    prepend: bool,
) -> Result<ColumnarValue> {
    use datafusion::arrow::array::{Array, LargeListArray, ListArray, new_null_array};
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;

    if args.args.len() != 2 {
        return Err(DataFusionError::Execution(format!(
            "array_{} expects two arguments, got {}",
            if prepend { "prepend" } else { "append" },
            args.args.len()
        )));
    }
    let return_type = args.return_field.data_type().clone();
    let row_count = args.number_rows;
    let array_argument = &args.args[0];
    if matches!(array_argument, ColumnarValue::Scalar(value) if value.is_null()) {
        return Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(
            &return_type,
        )?));
    }
    let (input_nulls, input_is_untyped_null) = match array_argument {
        ColumnarValue::Array(array) => {
            (array.nulls().cloned(), array.data_type() == &DataType::Null)
        }
        ColumnarValue::Scalar(_) => (None, false),
    };
    if input_is_untyped_null {
        return Ok(ColumnarValue::Array(new_null_array(
            &return_type,
            row_count,
        )));
    }

    if prepend {
        args.args.swap(0, 1);
        args.arg_fields.swap(0, 1);
    }
    let result = if prepend {
        datafusion::functions_nested::concat::ArrayPrepend::new().invoke_with_args(args)?
    } else {
        datafusion::functions_nested::concat::ArrayAppend::new().invoke_with_args(args)?
    };
    let Some(nulls) = input_nulls.filter(|nulls| nulls.null_count() > 0) else {
        return Ok(result);
    };
    let ColumnarValue::Array(output) = result else {
        return Err(DataFusionError::Internal(
            "array append/prepend returned a scalar for array input".into(),
        ));
    };
    let output = match output.data_type() {
        DataType::List(field) => {
            let list = output.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                DataFusionError::Internal("List output did not contain a ListArray".into())
            })?;
            std::sync::Arc::new(ListArray::try_new(
                std::sync::Arc::clone(field),
                list.offsets().clone(),
                std::sync::Arc::clone(list.values()),
                Some(nulls),
            )?) as datafusion::arrow::array::ArrayRef
        }
        DataType::LargeList(field) => {
            let list = output
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "LargeList output did not contain a LargeListArray".into(),
                    )
                })?;
            std::sync::Arc::new(LargeListArray::try_new(
                std::sync::Arc::clone(field),
                list.offsets().clone(),
                std::sync::Arc::clone(list.values()),
                Some(nulls),
            )?) as datafusion::arrow::array::ArrayRef
        }
        other => {
            return Err(DataFusionError::Execution(format!(
                "array append/prepend does not support output type {other}"
            )));
        }
    };
    Ok(ColumnarValue::Array(output))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct AssertTrueFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct RaiseErrorFunction {
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkTypeOfFunction {
    signature: Signature,
}

impl SparkTypeOfFunction {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkTypeOfFunction {
    fn name(&self) -> &str {
        "typeof"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        _argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        Ok(datafusion::arrow::datatypes::DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::StringArray;
        use datafusion::common::ScalarValue;

        let [value] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "typeof expects one argument, got {}",
                args.args.len()
            )));
        };
        let marked_interval_type = args
            .arg_fields
            .first()
            .and_then(|field| {
                field
                    .metadata()
                    .get(spark_interval_literal_rewrite::SPARK_INTERVAL_TYPE_METADATA)
            })
            .cloned();
        let marked_time_precision = args
            .arg_fields
            .first()
            .and_then(|field| field.metadata().get(SPARK_TIME_PRECISION_METADATA))
            .cloned();
        let type_name = if let Some(interval_type) = marked_interval_type {
            if matches!(
                value.data_type(),
                datafusion::arrow::datatypes::DataType::List(_)
                    | datafusion::arrow::datatypes::DataType::LargeList(_)
                    | datafusion::arrow::datatypes::DataType::FixedSizeList(_, _)
            ) {
                format!("array<interval {interval_type}>")
            } else {
                format!("interval {interval_type}")
            }
        } else if let Some(precision) = marked_time_precision {
            format!("time({precision})")
        } else {
            spark_ddl_type_name(&value.data_type())?
        };
        match value {
            ColumnarValue::Scalar(_) => {
                Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(type_name))))
            }
            ColumnarValue::Array(array) => Ok(ColumnarValue::Array(std::sync::Arc::new(
                StringArray::from(vec![type_name; array.len()]),
            ))),
        }
    }
}

/// Spark DDL text (`BIGINT`, `ARRAY<STRING>`, ...) for an Arrow type.
pub fn spark_type_text(data_type: &datafusion::arrow::datatypes::DataType) -> Result<String> {
    spark_ddl_type_name(data_type)
}

pub(crate) fn spark_ddl_type_name(data_type: &datafusion::arrow::datatypes::DataType) -> Result<String> {
    use datafusion::arrow::datatypes::{DataType, IntervalUnit, TimeUnit};

    // A nested STRING keeps its collation (`string collate UTF8_LCASE`).
    let nested = |field: &datafusion::arrow::datatypes::Field| -> Result<String> {
        let name = spark_ddl_type_name(field.data_type())?;
        Ok(match field.metadata().get(spark_collation::COLLATION_METADATA_KEY) {
            Some(collation) => format!("{name} collate {collation}"),
            None => name,
        })
    };
    // Spark's `typeof` prints `catalogString`, which never quotes field names.
    let quote_field = |name: &str| name.to_string();

    Ok(match data_type {
        DataType::Null => "void".to_string(),
        DataType::Boolean => "boolean".to_string(),
        DataType::Int8 => "tinyint".to_string(),
        DataType::Int16 => "smallint".to_string(),
        DataType::Int32 => "int".to_string(),
        DataType::Int64 => "bigint".to_string(),
        DataType::UInt8 => "tinyint".to_string(),
        DataType::UInt16 => "smallint".to_string(),
        DataType::UInt32 => "int".to_string(),
        DataType::UInt64 => "bigint".to_string(),
        DataType::Float16 | DataType::Float32 => "float".to_string(),
        DataType::Float64 => "double".to_string(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string".to_string(),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => "binary".to_string(),
        DataType::Date32 | DataType::Date64 => "date".to_string(),
        DataType::Time32(unit) | DataType::Time64(unit) => {
            format!("time({})", time_unit_precision(unit))
        }
        DataType::Timestamp(unit, timezone) => {
            let precision = time_unit_precision(unit);
            match (timezone.is_some(), unit) {
                (true, TimeUnit::Nanosecond) => format!("timestamp_ltz({precision})"),
                (false, TimeUnit::Nanosecond) => format!("timestamp_ntz({precision})"),
                (true, _) => "timestamp".to_string(),
                (false, _) => "timestamp_ntz".to_string(),
            }
        }
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => {
            format!("decimal({precision},{scale})")
        }
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _) => format!("array<{}>", nested(field)?),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => {
                format!("map<{},{}>", nested(&fields[0])?, nested(&fields[1])?)
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "typeof cannot map Arrow map entries with type {other}"
                )));
            }
        },
        data_type if spark_variant::is_variant_type(data_type) => "variant".to_string(),
        data_type if spark_geo::geo_type_info(data_type).is_some() => {
            spark_geo::geo_type_name(data_type).unwrap_or_default()
        }
        DataType::Struct(fields) => {
            let fields = fields
                .iter()
                .map(|field| Ok(format!("{}:{}", quote_field(field.name()), nested(field)?)))
                .collect::<Result<Vec<_>>>()?;
            format!("struct<{}>", fields.join(","))
        }
        DataType::Interval(IntervalUnit::YearMonth) => "interval year to month".to_string(),
        DataType::Interval(IntervalUnit::DayTime | IntervalUnit::MonthDayNano) => {
            "interval day to second".to_string()
        }
        DataType::Duration(TimeUnit::Microsecond) => "interval day to second".to_string(),
        DataType::Dictionary(_, value) => spark_ddl_type_name(value)?,
        other => {
            return Err(DataFusionError::Plan(format!(
                "typeof has no Spark SQL type mapping for Arrow type {other}"
            )));
        }
    })
}

fn time_unit_precision(unit: &datafusion::arrow::datatypes::TimeUnit) -> u8 {
    use datafusion::arrow::datatypes::TimeUnit;

    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    }
}

impl RaiseErrorFunction {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RaiseErrorFunction {
    fn name(&self) -> &str {
        "raise_error"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::DataType;

        match argument_types {
            [DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null] => {
                Ok(DataType::Null)
            }
            [other] => Err(DataFusionError::Plan(format!(
                "raise_error expects a string message, got {other}"
            ))),
            _ => Err(DataFusionError::Plan(format!(
                "raise_error expects one argument, got {}",
                argument_types.len()
            ))),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [message] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "raise_error expects one argument, got {}",
                args.args.len()
            )));
        };
        if args.number_rows == 0 {
            return Ok(ColumnarValue::Array(std::sync::Arc::new(
                datafusion::arrow::array::NullArray::new(0),
            )));
        }
        let message = message.to_array(args.number_rows)?;
        let message = string_array_value(&message, 0)?;
        Err(DataFusionError::Execution(format!(
            "[USER_RAISED_EXCEPTION] {message} SQLSTATE: P0001"
        )))
    }
}

fn string_array_value(array: &dyn datafusion::arrow::array::Array, row: usize) -> Result<String> {
    use datafusion::arrow::array::{LargeStringArray, StringArray, StringViewArray};
    use datafusion::arrow::datatypes::DataType;

    if !array.is_valid(row) {
        return Ok("null".to_string());
    }
    match array.data_type() {
        DataType::Utf8 => Ok(array
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("invalid UTF8 message array".into()))?
            .value(row)
            .to_string()),
        DataType::LargeUtf8 => Ok(array
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .ok_or_else(|| DataFusionError::Internal("invalid LargeUtf8 message array".into()))?
            .value(row)
            .to_string()),
        DataType::Utf8View => Ok(array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .ok_or_else(|| DataFusionError::Internal("invalid Utf8View message array".into()))?
            .value(row)
            .to_string()),
        DataType::Null => Ok("null".to_string()),
        other => Err(DataFusionError::Execution(format!(
            "error message must be a string, got {other}"
        ))),
    }
}

impl AssertTrueFunction {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(1),
                    datafusion::logical_expr::TypeSignature::Any(2),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for AssertTrueFunction {
    fn name(&self) -> &str {
        "assert_true"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::DataType;

        match argument_types {
            [DataType::Boolean | DataType::Null] => Ok(DataType::Null),
            [
                DataType::Boolean | DataType::Null,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null,
            ] => Ok(DataType::Null),
            [condition, message] => Err(DataFusionError::Plan(format!(
                "assert_true expects a boolean condition and optional string message, got {condition} and {message}"
            ))),
            [condition] => Err(DataFusionError::Plan(format!(
                "assert_true expects a boolean condition, got {condition}"
            ))),
            _ => Err(DataFusionError::Plan(format!(
                "assert_true expects one or two arguments, got {}",
                argument_types.len()
            ))),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::{
            Array, LargeStringArray, NullArray, StringArray, StringViewArray,
        };
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::cast::as_boolean_array;
        use std::sync::Arc;

        let row_count = args.number_rows;
        let (condition, message) = match args.args.as_slice() {
            [condition] => (condition, None),
            [condition, message] => (condition, Some(message)),
            _ => {
                return Err(DataFusionError::Execution(format!(
                    "assert_true expects one or two arguments, got {}",
                    args.args.len()
                )));
            }
        };
        let conditions = condition.to_array(row_count)?;
        let messages = message
            .map(|message| message.to_array(row_count))
            .transpose()?;

        let message_at = |row: usize| -> Result<String> {
            let Some(messages) = messages.as_ref() else {
                return Ok("assert_true condition is not true".to_string());
            };
            if !messages.is_valid(row) {
                return Ok("assert_true condition is not true".to_string());
            }
            match messages.data_type() {
                DataType::Utf8 => Ok(messages
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| DataFusionError::Internal("invalid UTF8 message array".into()))?
                    .value(row)
                    .to_string()),
                DataType::LargeUtf8 => Ok(messages
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("invalid LargeUtf8 message array".into())
                    })?
                    .value(row)
                    .to_string()),
                DataType::Utf8View => Ok(messages
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("invalid Utf8View message array".into())
                    })?
                    .value(row)
                    .to_string()),
                DataType::Null => Ok("assert_true condition is not true".to_string()),
                other => Err(DataFusionError::Execution(format!(
                    "assert_true message must be a string, got {other}"
                ))),
            }
        };

        if conditions.data_type() == &DataType::Null {
            if row_count > 0 {
                return Err(DataFusionError::Execution(format!(
                    "[USER_RAISED_EXCEPTION] {} SQLSTATE: P0001",
                    message_at(0)?
                )));
            }
            return Ok(ColumnarValue::Array(Arc::new(NullArray::new(row_count))));
        }
        let conditions = as_boolean_array(&conditions)?;
        for row in 0..row_count {
            if !conditions.is_valid(row) || !conditions.value(row) {
                return Err(DataFusionError::Execution(format!(
                    "[USER_RAISED_EXCEPTION] {} SQLSTATE: P0001",
                    message_at(row)?
                )));
            }
        }

        Ok(ColumnarValue::Array(Arc::new(NullArray::new(row_count))))
    }
}

impl ArraySizeFunction {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ArraySizeFunction {
    fn name(&self) -> &str {
        "array_size"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::DataType;

        match argument_types {
            [
                DataType::Null
                | DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(_, _),
            ] => Ok(DataType::Int32),
            [other] => Err(DataFusionError::Plan(format!(
                "array_size expects an array, got {other}"
            ))),
            _ => Err(DataFusionError::Plan(format!(
                "array_size expects one argument, got {}",
                argument_types.len()
            ))),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;

        let [argument] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "array_size expects one argument, got {}",
                args.args.len()
            )));
        };
        if argument.data_type() == DataType::Null {
            return Ok(ColumnarValue::Scalar(ScalarValue::Int32(None)));
        }

        let length =
            datafusion::functions_nested::length::ArrayLength::new().invoke_with_args(args)?;
        length.cast_to(&DataType::Int32, None)
    }
}

impl ZeroNullFunction {
    fn new(name: &'static str, null_on_zero: bool) -> Self {
        Self {
            name,
            null_on_zero,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl PositiveFunction {
    fn new() -> Self {
        Self {
            signature: Signature::numeric(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for PositiveFunction {
    fn name(&self) -> &str {
        "positive"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        argument_types
            .first()
            .cloned()
            .ok_or_else(|| DataFusionError::Plan("positive requires one numeric argument".into()))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [value] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "positive expects one argument, got {}",
                args.args.len()
            )));
        };
        Ok(value.clone())
    }
}

impl ScalarUDFImpl for ZeroNullFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        argument_types
            .first()
            .cloned()
            .ok_or_else(|| DataFusionError::Plan(format!("{} requires one argument", self.name)))
    }

    /// Spark types `zeroifnull(NULL)` as INT.
    fn coerce_types(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<Vec<datafusion::arrow::datatypes::DataType>> {
        use datafusion::arrow::datatypes::DataType;
        match argument_types {
            // `nullifzero(NULL)` stays VOID in Spark.
            [DataType::Null] if self.null_on_zero => Ok(vec![DataType::Null]),
            [DataType::Null] => Ok(vec![DataType::Int32]),
            [value] if value.is_numeric() => Ok(vec![value.clone()]),
            _ => Err(DataFusionError::Plan(format!(
                "{} expects one numeric argument, got {argument_types:?}",
                self.name
            ))),
        }
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        let input =
            args.args.into_iter().next().ok_or_else(|| {
                DataFusionError::Plan(format!("{} requires one argument", self.name))
            })?;
        if input.data_type() == datafusion::arrow::datatypes::DataType::Null {
            return Ok(input);
        }
        zero_null_value(input, self.null_on_zero)
    }
}

fn zero_null_value(
    input: datafusion::logical_expr::ColumnarValue,
    null_on_zero: bool,
) -> Result<datafusion::logical_expr::ColumnarValue> {
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::ColumnarValue;

    fn is_numeric_zero(value: &ScalarValue, zero: &ScalarValue) -> bool {
        match value {
            // IEEE 754 compares negative and positive zero as equal. ScalarValue's
            // derived equality may preserve the sign bit, while Spark's numeric
            // equality in nullifzero treats both representations as zero.
            ScalarValue::Float16(Some(value)) => value.to_f32() == 0.0,
            ScalarValue::Float32(Some(value)) => *value == 0.0,
            ScalarValue::Float64(Some(value)) => *value == 0.0,
            _ => value == zero,
        }
    }

    match input {
        ColumnarValue::Scalar(value) => {
            let zero = ScalarValue::new_zero(&value.data_type())?;
            if null_on_zero && is_numeric_zero(&value, &zero) {
                Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(
                    &value.data_type(),
                )?))
            } else if !null_on_zero && value.is_null() {
                Ok(ColumnarValue::Scalar(zero))
            } else {
                Ok(ColumnarValue::Scalar(value))
            }
        }
        ColumnarValue::Array(array) => {
            if array.is_empty() {
                return Ok(ColumnarValue::Array(array));
            }
            let zero = ScalarValue::new_zero(array.data_type())?;
            let null = ScalarValue::try_new_null(array.data_type())?;
            let values = (0..array.len())
                .map(|index| {
                    let value = ScalarValue::try_from_array(&array, index)?;
                    if null_on_zero && is_numeric_zero(&value, &zero) {
                        Ok(null.clone())
                    } else if !null_on_zero && value.is_null() {
                        Ok(zero.clone())
                    } else {
                        Ok(value)
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(ColumnarValue::Array(ScalarValue::iter_to_array(values)?))
        }
    }
}

fn parse_summary_percentile(statistic: &str) -> Option<f64> {
    let percentage = statistic.strip_suffix('%')?.parse::<f64>().ok()?;
    Some(percentage / 100.0)
}

/// Avro calendar-rebase policy used by `from_avro` when the call has no override.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum AvroDatetimeRebaseMode {
    Exception,
    #[default]
    Corrected,
    Legacy,
}

impl AvroDatetimeRebaseMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Exception => "EXCEPTION",
            Self::Corrected => "CORRECTED",
            Self::Legacy => "LEGACY",
        }
    }

    pub(crate) fn parse(
        value: &str,
    ) -> std::result::Result<Self, datafusion::common::DataFusionError> {
        match value.to_ascii_uppercase().as_str() {
            "EXCEPTION" => Ok(Self::Exception),
            "CORRECTED" => Ok(Self::Corrected),
            "LEGACY" => Ok(Self::Legacy),
            _ => Err(datafusion::common::DataFusionError::Configuration(format!(
                "[INVALID_CONF_VALUE.OUT_OF_RANGE_OF_OPTIONS] The value '{value}' in the config \"spark.sql.avro.datetimeRebaseModeInRead\" is invalid. It should be one of 'EXCEPTION, LEGACY, CORRECTED'. SQLSTATE: 22022"
            ))),
        }
    }
}

/// Opções com impacto visível na semântica de uma sessão Spark.
#[derive(Clone, Debug)]
pub struct SparkSessionOptions {
    /// Spark 4.x usa ANSI ligado por padrão.
    pub ansi_enabled: bool,
    /// Spark's Hive-compatible null cardinality when ANSI mode is disabled.
    pub legacy_size_of_null: bool,
    /// Forces `lpad`/`rpad` to return STRING for Spark legacy compatibility.
    pub legacy_lpad_rpad_always_return_string: bool,
    /// Accept JDK charset aliases in Spark SQL encode/decode.
    pub legacy_java_charsets: bool,
    /// Replace malformed/unmappable charset data instead of raising an error.
    pub legacy_coding_error_action: bool,
    /// Default read calendar policy for Avro `from_avro`, matching
    /// `spark.sql.avro.datetimeRebaseModeInRead`.
    pub avro_datetime_rebase_mode_in_read: AvroDatetimeRebaseMode,
    /// Fuso horário IANA/offset, equivalente a `spark.sql.session.timeZone`.
    /// Por padrão, detectado de `TZ` ou `/etc/localtime`, como o timezone local
    /// do Spark. `None` deixa o timezone sem definir no backend.
    pub time_zone: Option<String>,
    /// Habilita timestamps com precisão de nanossegundos (Spark 4.3).
    pub timestamp_nanos_types_enabled: bool,
    /// Usa `TIMESTAMP_NTZ` como tipo genérico `TIMESTAMP`.
    pub timestamp_type_ntz: bool,
}

impl Default for SparkSessionOptions {
    fn default() -> Self {
        Self {
            ansi_enabled: true,
            legacy_size_of_null: true,
            legacy_lpad_rpad_always_return_string: false,
            legacy_java_charsets: false,
            legacy_coding_error_action: false,
            avro_datetime_rebase_mode_in_read: AvroDatetimeRebaseMode::Corrected,
            time_zone: local_time_zone(),
            timestamp_nanos_types_enabled: false,
            timestamp_type_ntz: false,
        }
    }
}

fn local_time_zone() -> Option<String> {
    if let Ok(value) = std::env::var("TZ") {
        let value = value.trim().trim_start_matches(':');
        if is_timezone_id(value) {
            return Some(value.to_owned());
        }
    }

    let link = std::fs::read_link("/etc/localtime").ok()?;
    let path = link.to_str()?;
    // `/usr/share/zoneinfo//UTC` (Debian/Ubuntu images) → `UTC`.
    let zone = path.rsplit_once("/zoneinfo/")?.1.trim_start_matches('/');
    is_timezone_id(zone).then(|| zone.to_owned())
}

fn is_timezone_id(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_+-/:".contains(&byte))
}

/// Rust value type that can be encoded as one Arrow field for inferred RDDs.
pub trait NativeArrowValue: Clone + Send + Sync + 'static {
    fn arrow_data_type() -> datafusion::arrow::datatypes::DataType;
    fn to_arrow_scalar(&self) -> Result<datafusion::common::ScalarValue>;

    fn is_nullable() -> bool {
        false
    }
}

/// Statically described row shape used by [`NativeSession::read_rdd_inferred`].
pub trait NativeArrowRow: Clone + Send + Sync + 'static {
    fn field_types() -> Vec<(datafusion::arrow::datatypes::DataType, bool)>;
    fn default_field_names() -> Vec<String>;
    fn to_arrow_values(&self) -> Result<Vec<datafusion::common::ScalarValue>>;
}

macro_rules! impl_arrow_scalar_row {
    ($type:ty, $variant:ident, $data_type:ident, $name:literal) => {
        impl NativeArrowValue for $type {
            fn arrow_data_type() -> datafusion::arrow::datatypes::DataType {
                datafusion::arrow::datatypes::DataType::$data_type
            }

            fn to_arrow_scalar(&self) -> Result<datafusion::common::ScalarValue> {
                Ok(datafusion::common::ScalarValue::$variant(Some(*self)))
            }
        }

        impl NativeArrowRow for $type {
            fn field_types() -> Vec<(datafusion::arrow::datatypes::DataType, bool)> {
                vec![(<$type as NativeArrowValue>::arrow_data_type(), false)]
            }

            fn default_field_names() -> Vec<String> {
                vec![$name.to_owned()]
            }

            fn to_arrow_values(&self) -> Result<Vec<datafusion::common::ScalarValue>> {
                Ok(vec![self.to_arrow_scalar()?])
            }
        }
    };
}

impl_arrow_scalar_row!(bool, Boolean, Boolean, "value");
impl_arrow_scalar_row!(i8, Int8, Int8, "value");
impl_arrow_scalar_row!(i16, Int16, Int16, "value");
impl_arrow_scalar_row!(i32, Int32, Int32, "value");
impl_arrow_scalar_row!(i64, Int64, Int64, "value");
impl_arrow_scalar_row!(u8, UInt8, UInt8, "value");
impl_arrow_scalar_row!(u16, UInt16, UInt16, "value");
impl_arrow_scalar_row!(u32, UInt32, UInt32, "value");
impl_arrow_scalar_row!(u64, UInt64, UInt64, "value");
impl_arrow_scalar_row!(f32, Float32, Float32, "value");
impl_arrow_scalar_row!(f64, Float64, Float64, "value");

impl NativeArrowValue for String {
    fn arrow_data_type() -> datafusion::arrow::datatypes::DataType {
        datafusion::arrow::datatypes::DataType::Utf8
    }

    fn to_arrow_scalar(&self) -> Result<datafusion::common::ScalarValue> {
        Ok(datafusion::common::ScalarValue::Utf8(Some(self.clone())))
    }
}

impl NativeArrowRow for String {
    fn field_types() -> Vec<(datafusion::arrow::datatypes::DataType, bool)> {
        vec![(Self::arrow_data_type(), false)]
    }

    fn default_field_names() -> Vec<String> {
        vec!["value".to_owned()]
    }

    fn to_arrow_values(&self) -> Result<Vec<datafusion::common::ScalarValue>> {
        Ok(vec![self.to_arrow_scalar()?])
    }
}

impl<T> NativeArrowValue for Option<T>
where
    T: NativeArrowValue,
{
    fn arrow_data_type() -> datafusion::arrow::datatypes::DataType {
        T::arrow_data_type()
    }

    fn to_arrow_scalar(&self) -> Result<datafusion::common::ScalarValue> {
        match self {
            Some(value) => value.to_arrow_scalar(),
            None => Ok(datafusion::common::ScalarValue::try_new_null(
                &T::arrow_data_type(),
            )?),
        }
    }

    fn is_nullable() -> bool {
        true
    }
}

impl<T> NativeArrowRow for Option<T>
where
    T: NativeArrowValue,
{
    fn field_types() -> Vec<(datafusion::arrow::datatypes::DataType, bool)> {
        vec![(T::arrow_data_type(), true)]
    }

    fn default_field_names() -> Vec<String> {
        vec!["value".to_owned()]
    }

    fn to_arrow_values(&self) -> Result<Vec<datafusion::common::ScalarValue>> {
        Ok(vec![self.to_arrow_scalar()?])
    }
}

macro_rules! impl_arrow_tuple_row {
    ($(($($type:ident:$index:tt:$name:literal),+)),+ $(,)?) => {
        $(impl<$($type: NativeArrowValue),+> NativeArrowRow for ($($type,)+) {
            fn field_types() -> Vec<(datafusion::arrow::datatypes::DataType, bool)> {
                vec![$(($type::arrow_data_type(), $type::is_nullable())),+]
            }

            fn default_field_names() -> Vec<String> {
                vec![$($name.to_owned()),+]
            }

            fn to_arrow_values(&self) -> Result<Vec<datafusion::common::ScalarValue>> {
                Ok(vec![$(self.$index.to_arrow_scalar()?),+])
            }
        })+
    };
}

impl_arrow_tuple_row!(
    (A:0:"_1", B:1:"_2"),
    (A:0:"_1", B:1:"_2", C:2:"_3"),
    (A:0:"_1", B:1:"_2", C:2:"_3", D:3:"_4"),
);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum SparkVectorScalarKind {
    CosineSimilarity,
    InnerProduct,
    L2Distance,
    Norm,
    Normalize,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkVectorScalarFunction {
    kind: SparkVectorScalarKind,
    signature: Signature,
}

impl SparkVectorScalarFunction {
    fn new(kind: SparkVectorScalarKind) -> Self {
        Self {
            kind,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    fn function_name(&self) -> &'static str {
        match self.kind {
            SparkVectorScalarKind::CosineSimilarity => "vector_cosine_similarity",
            SparkVectorScalarKind::InnerProduct => "vector_inner_product",
            SparkVectorScalarKind::L2Distance => "vector_l2_distance",
            SparkVectorScalarKind::Norm => "vector_norm",
            SparkVectorScalarKind::Normalize => "vector_normalize",
        }
    }
}

impl ScalarUDFImpl for SparkVectorScalarFunction {
    fn name(&self) -> &str {
        self.function_name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        use datafusion::arrow::datatypes::{DataType, Field};
        let binary = matches!(
            self.kind,
            SparkVectorScalarKind::CosineSimilarity
                | SparkVectorScalarKind::InnerProduct
                | SparkVectorScalarKind::L2Distance
        );
        let valid_arity = if binary {
            arg_types.len() == 2
        } else {
            arg_types.len() == 1 || arg_types.len() == 2
        };
        if !valid_arity
            || !is_float_array_type(&arg_types[0])
            || (binary && !is_float_array_type(&arg_types[1]))
            || (!binary && arg_types.len() == 2 && arg_types[1] != DataType::Float32)
        {
            return Err(DataFusionError::Plan(format!(
                "{} requires ARRAY<FLOAT>{}",
                self.function_name(),
                if binary {
                    ", ARRAY<FLOAT>"
                } else {
                    "[, FLOAT]"
                }
            )));
        }
        match self.kind {
            SparkVectorScalarKind::CosineSimilarity
            | SparkVectorScalarKind::InnerProduct
            | SparkVectorScalarKind::L2Distance
            | SparkVectorScalarKind::Norm => Ok(DataType::Float32),
            SparkVectorScalarKind::Normalize => Ok(DataType::List(Arc::new(Field::new(
                "item",
                DataType::Float32,
                false,
            )))),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::{
            Array, Float32Array, Float32Builder, ListArray, ListBuilder,
        };
        use datafusion::arrow::datatypes::Field;
        use datafusion::common::ScalarValue;

        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let rows = if scalar_result { 1 } else { args.number_rows };
        let binary = matches!(
            self.kind,
            SparkVectorScalarKind::CosineSimilarity
                | SparkVectorScalarKind::InnerProduct
                | SparkVectorScalarKind::L2Distance
        );
        if args.args.len()
            != if binary {
                2
            } else if args.args.len() == 1 {
                1
            } else {
                2
            }
        {
            return Err(DataFusionError::Execution(format!(
                "{} received an invalid number of arguments",
                self.function_name()
            )));
        }
        let arrays = args
            .args
            .iter()
            .map(|argument| argument.to_array(rows))
            .collect::<Result<Vec<_>>>()?;
        let left = arrays[0]
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "{} requires ARRAY<FLOAT>",
                    self.function_name()
                ))
            })?;
        let left_values = left
            .values()
            .as_any()
            .downcast_ref::<Float32Array>()
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "{} requires ARRAY<FLOAT>",
                    self.function_name()
                ))
            })?;
        let right = if binary {
            Some(
                arrays[1]
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| {
                        DataFusionError::Execution(format!(
                            "{} requires ARRAY<FLOAT>",
                            self.function_name()
                        ))
                    })?,
            )
        } else {
            None
        };
        let right_values = if let Some(right) = right {
            Some(
                right
                    .values()
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .ok_or_else(|| {
                        DataFusionError::Execution(format!(
                            "{} requires ARRAY<FLOAT>",
                            self.function_name()
                        ))
                    })?,
            )
        } else {
            None
        };
        let degrees = if matches!(
            self.kind,
            SparkVectorScalarKind::Norm | SparkVectorScalarKind::Normalize
        ) && arrays.len() == 2
        {
            Some(
                arrays[1]
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .ok_or_else(|| {
                        DataFusionError::Execution(format!(
                            "{} degree must be FLOAT",
                            self.function_name()
                        ))
                    })?,
            )
        } else {
            None
        };

        let mut list_output = ListBuilder::new(Float32Builder::new())
            .with_field(Arc::new(Field::new("item", DataType::Float32, false)));
        let mut number_output = Vec::with_capacity(rows);
        for row in 0..rows {
            if left.is_null(row)
                || right.is_some_and(|array| array.is_null(row))
                || degrees.is_some_and(|array| array.is_null(row))
            {
                match self.kind {
                    SparkVectorScalarKind::Normalize => list_output.append(false),
                    _ => number_output.push(None),
                }
                continue;
            }
            let left_offsets = left.value_offsets();
            let left_start = left_offsets[row] as usize;
            let left_end = left_offsets[row + 1] as usize;
            let left_len = left_end - left_start;
            let right_bounds = right.map(|array| {
                let offsets = array.value_offsets();
                let start = offsets[row] as usize;
                let end = offsets[row + 1] as usize;
                (start, end)
            });
            if let Some((_, right_end)) = right_bounds {
                let right_start = right.unwrap().value_offsets()[row] as usize;
                if left_len != right_end - right_start {
                    return Err(DataFusionError::Execution(format!(
                        "[VECTOR_DIMENSION_MISMATCH] {} requires vectors with the same dimension, received {} and {}",
                        self.function_name(),
                        left_len,
                        right_end - right_start
                    )));
                }
            }
            let vector_has_null = (left_start..left_end).any(|index| left_values.is_null(index))
                || right_bounds.is_some_and(|(start, end)| {
                    let values = right_values.expect("right list has values");
                    (start..end).any(|index| values.is_null(index))
                });
            if vector_has_null {
                match self.kind {
                    SparkVectorScalarKind::Normalize => list_output.append(false),
                    _ => number_output.push(None),
                }
                continue;
            }
            let left_vector = (left_start..left_end)
                .map(|index| left_values.value(index))
                .collect::<Vec<_>>();
            match self.kind {
                SparkVectorScalarKind::CosineSimilarity
                | SparkVectorScalarKind::InnerProduct
                | SparkVectorScalarKind::L2Distance => {
                    let (right_start, right_end) = right_bounds.expect("binary vector bounds");
                    let right_vector = (right_start..right_end)
                        .map(|index| right_values.unwrap().value(index))
                        .collect::<Vec<_>>();
                    if self.kind == SparkVectorScalarKind::CosineSimilarity && left_len == 0 {
                        number_output.push(None);
                        continue;
                    }
                    let left_ml = engine_ml::MlVector::Dense(
                        left_vector.iter().map(|value| f64::from(*value)).collect(),
                    );
                    let right_ml = engine_ml::MlVector::Dense(
                        right_vector.iter().map(|value| f64::from(*value)).collect(),
                    );
                    let value = match self.kind {
                        SparkVectorScalarKind::CosineSimilarity => {
                            let left_norm = left_ml.norm(2.0).map_err(vector_error)?;
                            let right_norm = right_ml.norm(2.0).map_err(vector_error)?;
                            if left_norm == 0.0 || right_norm == 0.0 {
                                None
                            } else {
                                Some(
                                    (left_ml.dot(&right_ml).map_err(vector_error)?
                                        / (left_norm * right_norm))
                                        as f32,
                                )
                            }
                        }
                        SparkVectorScalarKind::InnerProduct => {
                            Some(left_ml.dot(&right_ml).map_err(vector_error)? as f32)
                        }
                        SparkVectorScalarKind::L2Distance => Some(
                            left_ml
                                .squared_distance(&right_ml)
                                .map_err(vector_error)?
                                .sqrt() as f32,
                        ),
                        _ => unreachable!(),
                    };
                    number_output.push(value);
                }
                SparkVectorScalarKind::Norm | SparkVectorScalarKind::Normalize => {
                    let degree = degrees.map_or(2.0, |array| array.value(row));
                    if degree != 1.0 && degree != 2.0 && degree != f32::INFINITY {
                        return Err(DataFusionError::Execution(format!(
                            "[INVALID_VECTOR_NORM_DEGREE] {} degree must be 1.0, 2.0, or positive infinity; received {degree}",
                            self.function_name()
                        )));
                    }
                    let norm = if degree == f32::INFINITY {
                        left_vector.iter().fold(0.0_f64, |maximum, value| {
                            if maximum.is_nan() || value.is_nan() {
                                f64::NAN
                            } else {
                                maximum.max(f64::from(value.abs()))
                            }
                        })
                    } else {
                        left_vector
                            .iter()
                            .map(|value| f64::from(value.abs()).powf(f64::from(degree)))
                            .sum::<f64>()
                            .powf(1.0 / f64::from(degree))
                    };
                    if self.kind == SparkVectorScalarKind::Norm {
                        number_output.push(Some(norm as f32));
                    } else if left_len == 0 {
                        list_output.append(true);
                    } else if norm == 0.0 {
                        list_output.append(false);
                    } else {
                        for value in left_vector {
                            list_output
                                .values()
                                .append_value((f64::from(value) / norm) as f32);
                        }
                        list_output.append(true);
                    }
                }
            }
        }

        match self.kind {
            SparkVectorScalarKind::Normalize => {
                let output = Arc::new(list_output.finish()) as datafusion::arrow::array::ArrayRef;
                if scalar_result {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        &output, 0,
                    )?))
                } else {
                    Ok(ColumnarValue::Array(output))
                }
            }
            _ => {
                let output = Arc::new(Float32Array::from(number_output))
                    as datafusion::arrow::array::ArrayRef;
                if scalar_result {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        &output, 0,
                    )?))
                } else {
                    Ok(ColumnarValue::Array(output))
                }
            }
        }
    }
}

fn vector_error(error: engine_ml::VectorError) -> DataFusionError {
    DataFusionError::Execution(error.to_string())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum SparkVectorAggregateKind {
    Average,
    Sum,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkVectorAggregateFunction {
    kind: SparkVectorAggregateKind,
    signature: Signature,
}

impl SparkVectorAggregateFunction {
    fn new(kind: SparkVectorAggregateKind) -> Self {
        Self {
            kind,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    fn function_name(&self) -> &'static str {
        match self.kind {
            SparkVectorAggregateKind::Average => "vector_avg",
            SparkVectorAggregateKind::Sum => "vector_sum",
        }
    }
}

impl AggregateUDFImpl for SparkVectorAggregateFunction {
    fn name(&self) -> &str {
        self.function_name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(
        &self,
        argument_types: &[datafusion::arrow::datatypes::DataType],
    ) -> Result<datafusion::arrow::datatypes::DataType> {
        if argument_types.len() != 1 || !is_float_array_type(&argument_types[0]) {
            return Err(DataFusionError::Plan(format!(
                "{} requires one ARRAY<FLOAT> argument",
                self.function_name()
            )));
        }
        Ok(DataType::List(Arc::new(
            datafusion::arrow::datatypes::Field::new("item", DataType::Float32, false),
        )))
    }

    fn return_field(
        &self,
        _arg_fields: &[datafusion::arrow::datatypes::FieldRef],
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.function_name(),
            DataType::List(Arc::new(datafusion::arrow::datatypes::Field::new(
                "item",
                DataType::Float32,
                false,
            ))),
            true,
        )))
    }

    fn state_fields(
        &self,
        args: datafusion::logical_expr::function::StateFieldsArgs,
    ) -> Result<Vec<datafusion::arrow::datatypes::FieldRef>> {
        use datafusion::arrow::datatypes::Field;
        Ok(vec![
            Arc::new(Field::new(
                format!("{}[vector]", args.name),
                DataType::List(Arc::new(Field::new_list_field(DataType::Float32, false))),
                true,
            )),
            Arc::new(Field::new(format!("{}[count]", args.name), DataType::Int64, true)),
        ])
    }

    fn accumulator(
        &self,
        _acc_args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(SparkVectorAccumulator {
            kind: self.kind,
            values: Vec::new(),
            count: 0,
        }))
    }
}

fn is_float_array_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::List(field) if field.data_type() == &DataType::Float32)
}

#[derive(Debug)]
struct SparkVectorAccumulator {
    kind: SparkVectorAggregateKind,
    values: Vec<f32>,
    count: i64,
}

impl SparkVectorAccumulator {
    fn apply_vector(&mut self, vector: &[f32], count: i64, merging: bool) -> Result<()> {
        if self.count == 0 {
            self.values = vector.to_vec();
            self.count = count;
            return Ok(());
        }
        if self.values.len() != vector.len() {
            return Err(DataFusionError::Execution(format!(
                "[VECTOR_DIMENSION_MISMATCH] {} requires vectors with the same dimension, received {} and {}",
                match self.kind {
                    SparkVectorAggregateKind::Average => "vector_avg",
                    SparkVectorAggregateKind::Sum => "vector_sum",
                },
                self.values.len(),
                vector.len()
            )));
        }
        let new_count = self.count.checked_add(count).ok_or_else(|| {
            DataFusionError::Execution("vector aggregate count exceeds BIGINT range".into())
        })?;
        match self.kind {
            SparkVectorAggregateKind::Average => {
                if merging {
                    let left_weight = self.count as f32 / new_count as f32;
                    let right_weight = count as f32 / new_count as f32;
                    for (current, incoming) in self.values.iter_mut().zip(vector) {
                        *current = *current * left_weight + *incoming * right_weight;
                    }
                } else {
                    let inv_count = 1.0_f32 / new_count as f32;
                    for (current, incoming) in self.values.iter_mut().zip(vector) {
                        *current += (*incoming - *current) * inv_count;
                    }
                }
            }
            SparkVectorAggregateKind::Sum => {
                for (current, incoming) in self.values.iter_mut().zip(vector) {
                    *current += *incoming;
                }
            }
        }
        self.count = new_count;
        Ok(())
    }

    fn list_array_from_values(values: &[f32]) -> Arc<datafusion::arrow::array::ListArray> {
        let scalars = values
            .iter()
            .copied()
            .map(|value| ScalarValue::Float32(Some(value)))
            .collect::<Vec<_>>();
        ScalarValue::new_list(&scalars, &DataType::Float32, false)
    }
}

impl Accumulator for SparkVectorAccumulator {
    fn update_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        use datafusion::arrow::array::{Array, Float32Array, ListArray};
        let [array] = arrays else {
            return Err(DataFusionError::Internal(
                "vector aggregate expects one input array".into(),
            ));
        };
        let vectors = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
            DataFusionError::Internal("vector aggregate input was not ARRAY<FLOAT>".into())
        })?;
        let values = vectors
            .values()
            .as_any()
            .downcast_ref::<Float32Array>()
            .ok_or_else(|| {
                DataFusionError::Internal("vector aggregate elements were not FLOAT".into())
            })?;
        for row in 0..vectors.len() {
            if vectors.is_null(row) {
                continue;
            }
            let offsets = vectors.value_offsets();
            let (start, end) = (offsets[row] as usize, offsets[row + 1] as usize);
            if (start..end).any(|index| values.is_null(index)) {
                continue;
            }
            let vector = (start..end)
                .map(|index| values.value(index))
                .collect::<Vec<_>>();
            self.apply_vector(&vector, 1, false)?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.count == 0 {
            return Ok(ScalarValue::new_null_list(DataType::Float32, false, 1));
        }
        Ok(ScalarValue::List(Self::list_array_from_values(
            &self.values,
        )))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.values.capacity() * std::mem::size_of::<f32>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::List(Self::list_array_from_values(&self.values)),
            ScalarValue::Int64(Some(self.count)),
        ])
    }

    fn merge_batch(&mut self, states: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        use datafusion::arrow::array::{Array, Float32Array, Int64Array, ListArray};
        let [vectors, counts] = states else {
            return Err(DataFusionError::Internal(
                "vector aggregate merge expects vector and count states".into(),
            ));
        };
        let vectors = vectors
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("vector aggregate state was not ARRAY<FLOAT>".into())
            })?;
        let values = vectors
            .values()
            .as_any()
            .downcast_ref::<Float32Array>()
            .ok_or_else(|| {
                DataFusionError::Internal("vector aggregate state elements were not FLOAT".into())
            })?;
        let counts = counts
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                DataFusionError::Internal("vector aggregate count state was not BIGINT".into())
            })?;
        for row in 0..vectors.len() {
            let count = counts.value(row);
            if count == 0 {
                continue;
            }
            let offsets = vectors.value_offsets();
            let (start, end) = (offsets[row] as usize, offsets[row + 1] as usize);
            let vector = (start..end)
                .map(|index| values.value(index))
                .collect::<Vec<_>>();
            self.apply_vector(&vector, count, true)?;
        }
        Ok(())
    }
}

/// Sessão isolada de execução local. Fontes são registradas explicitamente;
/// o parser SQL não recebe acesso arbitrário ao sistema de arquivos.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeBatchWriteMode {
    Create,
    Overwrite,
    CreateOrReplace,
    Append,
}

tokio::task_local! {
    /// Schema of the query a DataFrame subquery is being planned for.
    static OUTER_SCHEMA: datafusion::common::DFSchemaRef;
}

/// Plans `future` (a DataFrame subquery) with `outer` visible as the outer
/// query: names missing inside resolve to outer references.
pub async fn with_outer_schema<F: std::future::Future>(
    outer: datafusion::common::DFSchemaRef,
    future: F,
) -> F::Output {
    OUTER_SCHEMA.scope(outer, future).await
}

#[derive(Clone)]
pub struct NativeSession {
    context: SessionContext,
    case_sensitive: Arc<AtomicBool>,
    timestamp_nanos_types_enabled: Arc<AtomicBool>,
    timestamp_type_ntz: Arc<AtomicBool>,
    time_type_enabled: Arc<AtomicBool>,
    escaped_string_literals: Arc<AtomicBool>,
    /// A restricted (ordinary user's) session: SQL may name no file table.
    file_tables_denied: Arc<AtomicBool>,
    /// The session's SQL functions (`CREATE FUNCTION ... RETURN`).
    sql_functions: Arc<std::sync::RwLock<Vec<SqlFunction>>>,
    /// Collated string columns per catalog table (lowercase bare name).
    table_collations: Arc<std::sync::RwLock<std::collections::HashMap<String, Vec<(String, &'static str)>>>>,
    /// Values set for configs in `RETAINED_SPARK_CONFIGS`.
    retained_configs: Arc<std::sync::RwLock<std::collections::HashMap<String, String>>>,
    pivot_max_values: Arc<AtomicUsize>,
    /// `spark.sql.parquet.compression.codec` (Spark default snappy).
    parquet_compression_codec: Arc<std::sync::RwLock<String>>,
    transpose_max_values: Arc<AtomicUsize>,
    python_worker_logging: Arc<AtomicBool>,
    legacy_size_of_null_config: Arc<AtomicBool>,
    legacy_size_of_null: Arc<AtomicBool>,
    /// `spark.sql.ansi.enabled`, for SQL planning (operator coercion).
    ansi_enabled: Arc<AtomicBool>,
    legacy_lpad_rpad_always_return_string: Arc<AtomicBool>,
    legacy_java_charsets: Arc<AtomicBool>,
    legacy_coding_error_action: Arc<AtomicBool>,
    avro_datetime_rebase_mode_in_read: Arc<RwLock<AvroDatetimeRebaseMode>>,
    /// Connect plan id -> private alias of a join side (freed with the session).
    join_side_aliases: Arc<std::sync::Mutex<std::collections::HashMap<i64, String>>>,
    /// USING-join keys of a side that are not in the join output, by
    /// (side alias, lowercase name): the qualifier of the output key that
    /// holds the same values (`None`: unqualified).
    join_key_redirects:
        Arc<std::sync::Mutex<std::collections::HashMap<(String, String), Option<String>>>>,
    /// Connect plan id -> planned `WithRelations` reference (DataFrame subqueries).
    subquery_plans: Arc<
        std::sync::Mutex<std::collections::HashMap<i64, Arc<datafusion::logical_expr::LogicalPlan>>>,
    >,
}

fn split_spark_text_lines(contents: &str) -> Vec<&str> {
    let bytes = contents.as_bytes();
    let mut lines = Vec::new();
    let mut start = 0;
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\n' || bytes[index] == b'\r' {
            lines.push(&contents[start..index]);
            if bytes[index] == b'\r' && bytes.get(index + 1) == Some(&b'\n') {
                index += 1;
            }
            index += 1;
            start = index;
        } else {
            index += 1;
        }
    }
    if start < contents.len() {
        lines.push(&contents[start..]);
    }
    lines
}

fn register_pad_functions(context: &SessionContext, legacy_always_string: bool) {
    for (name, function) in [
        ("lpad", pad::PadFunction::lpad(legacy_always_string)),
        ("rpad", pad::PadFunction::rpad(legacy_always_string)),
    ] {
        context.deregister_udf(name);
        context.register_udf(ScalarUDF::new_from_impl(function));
    }
}

fn register_charset_functions(
    context: &SessionContext,
    legacy_java_charsets: bool,
    legacy_coding_error_action: bool,
) {
    context.deregister_udf("encode");
    context.register_udf(ScalarUDF::new_from_impl(spark_names::CastTag::new()));
    context.register_udf(ScalarUDF::new_from_impl(spark_arg_types::FloatRound::new()));
    context.register_udf(ScalarUDF::new_from_impl(spark_arg_types::Finite::new()));
    context.register_udf(ScalarUDF::new_from_impl(encode::SparkEncodeFunction::new(
        legacy_java_charsets,
        legacy_coding_error_action,
    )));
    context.deregister_udf("decode");
    context.register_udf(ScalarUDF::new_from_impl(decode::SparkDecodeFunction::new(
        legacy_java_charsets,
        legacy_coding_error_action,
    )));
}

/// Physically cluster batches by sorting rows on the clustering
/// columns (Spark `clusterBy` write semantics for file tables).
fn sort_batches_by_clustering(
    batches: &[RecordBatch],
    clustering_columns: &[String],
) -> Result<Vec<RecordBatch>> {
    use datafusion::arrow::compute::{SortColumn, concat_batches, lexsort_to_indices, take};
    if clustering_columns.is_empty() || batches.is_empty() {
        return Ok(batches.to_vec());
    }
    let schema = batches[0].schema();
    let batch =
        concat_batches(&schema, batches).map_err(|e| DataFusionError::Execution(e.to_string()))?;
    let keys: Vec<SortColumn> = clustering_columns
        .iter()
        .map(|column| {
            Ok(SortColumn {
                values: std::sync::Arc::clone(batch.column(schema.index_of(column)?)),
                options: None,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let order =
        lexsort_to_indices(&keys, None).map_err(|e| DataFusionError::Execution(e.to_string()))?;
    let columns: Vec<datafusion::arrow::array::ArrayRef> = batch
        .columns()
        .iter()
        .map(|column| take(column.as_ref(), &order, None))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| DataFusionError::Execution(e.to_string()))?;
    Ok(vec![RecordBatch::try_new(schema, columns)?])
}

impl NativeSession {
    /// The session time zone (`spark.sql.session.timeZone`).
    pub fn session_time_zone(&self) -> Option<String> {
        self.context
            .state()
            .config()
            .options()
            .execution
            .time_zone
            .as_ref()
            .map(|zone| zone.as_str().to_owned())
    }

    /// Alias given to the join side built from Connect plan `plan_id`.
    pub fn join_side_alias(&self, plan_id: i64) -> Option<String> {
        self.join_side_aliases.lock().ok()?.get(&plan_id).cloned()
    }

    pub fn subquery_plan(&self, plan_id: i64) -> Option<Arc<datafusion::logical_expr::LogicalPlan>> {
        self.subquery_plans.lock().ok()?.get(&plan_id).cloned()
    }

    pub fn register_subquery_plan(&self, plan_id: i64, plan: datafusion::logical_expr::LogicalPlan) {
        if let Ok(mut plans) = self.subquery_plans.lock() {
            if plans.len() >= 1_000 {
                plans.clear();
            }
            plans.insert(plan_id, Arc::new(plan));
        }
    }

    /// Where `side.name` of a USING join resolves when that key is not in the
    /// output (see `join_key_redirects`).
    pub fn join_key_redirect(&self, side: &str, name: &str) -> Option<Option<String>> {
        self.join_key_redirects
            .lock()
            .ok()?
            .get(&(side.to_owned(), name.to_ascii_lowercase()))
            .cloned()
    }

    /// The redirected keys of `side` (lowercase names) and their targets.
    pub fn join_key_redirects_of(&self, side: &str) -> Vec<(String, Option<String>)> {
        self.join_key_redirects
            .lock()
            .map(|redirects| {
                redirects
                    .iter()
                    .filter(|((alias, _), _)| alias == side)
                    .map(|((_, name), target)| (name.clone(), target.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Forget the redirects of `side` (a new join of that side replans them).
    pub fn clear_join_key_redirects(&self, side: &str) {
        if let Ok(mut redirects) = self.join_key_redirects.lock() {
            redirects.retain(|(alias, _), _| alias != side);
        }
    }

    pub fn register_join_key_redirect(&self, side: &str, name: &str, target: Option<String>) {
        if let Ok(mut redirects) = self.join_key_redirects.lock() {
            if redirects.len() >= 10_000 {
                redirects.clear();
            }
            redirects.insert((side.to_owned(), name.to_ascii_lowercase()), target);
        }
    }

    pub fn register_join_side_alias(&self, plan_id: i64, alias: String) {
        if let Ok(mut aliases) = self.join_side_aliases.lock() {
            // Bounded: a session reuses few plan ids; reset if a client floods it.
            if aliases.len() >= 10_000 {
                aliases.clear();
            }
            aliases.insert(plan_id, alias);
        }
    }

    /// A snapshot of the session state (functions, catalogs, config).
    pub fn state_snapshot(&self) -> datafusion::execution::SessionState {
        self.context.state()
    }

    /// Run `rule` on every plan this session analyzes, after the others.
    pub fn add_analyzer_rule(
        &self,
        rule: Arc<dyn datafusion::optimizer::AnalyzerRule + Send + Sync>,
    ) {
        self.context.add_analyzer_rule(rule);
    }

    /// A SQL expression (`F.expr("id * 2")`) planned without an input
    /// relation: its column names stay unresolved until the expression is used
    /// in a plan.
    pub fn parse_sql_expr_unbound(&self, expression: &str) -> Result<Expr> {
        let wrapped = format!("SELECT {expression}");
        let wrapped = spark_string_literals::normalize_string_literals(&wrapped).unwrap_or(wrapped);
        // As the SQL path: `-x`, `substring(...)` and `NOT 'text'` the Spark way.
        let wrapped = spark_dialect::rewrite_unary_minus(&wrapped).unwrap_or(wrapped);
        let wrapped = spark_ast_rewrite::rewrite_spark_ast(&wrapped).unwrap_or(wrapped);
        let wrapped = spark_dialect::to_standard_sql(&wrapped).unwrap_or(wrapped);
        let wrapped = spark_call_args::rewrite_expression_access(&wrapped).unwrap_or(wrapped);
        let expression = spark_typeof::rewrite_integer_literals(&wrapped)
            .unwrap_or(wrapped)
            .strip_prefix("SELECT ")
            .map(str::to_owned)
            .unwrap_or_else(|| expression.to_owned());
        // Placeholder fields for the names it mentions; their real types come
        // from the plan the expression ends up in.
        let mut fields: Vec<(
            Option<datafusion::common::TableReference>,
            Arc<datafusion::arrow::datatypes::Field>,
        )> = Vec::new();
        if let Ok(parsed) = sqlparser::parser::Parser::new(&sqlparser::dialect::GenericDialect {})
            .try_with_sql(&expression)
            .and_then(|mut parser| parser.parse_expr())
        {
            let _ = sqlparser::ast::visit_expressions(&parsed, |e| {
                let (qualifier, name) = match e {
                    sqlparser::ast::Expr::Identifier(ident) => (None, ident.value.clone()),
                    sqlparser::ast::Expr::CompoundIdentifier(parts) if parts.len() == 2 => (
                        Some(datafusion::common::TableReference::bare(
                            parts[0].value.clone(),
                        )),
                        parts[1].value.clone(),
                    ),
                    _ => return std::ops::ControlFlow::<()>::Continue(()),
                };
                if !fields
                    .iter()
                    .any(|(q, f)| q == &qualifier && f.name() == &name)
                {
                    fields.push((
                        qualifier,
                        Arc::new(datafusion::arrow::datatypes::Field::new(
                            name,
                            datafusion::arrow::datatypes::DataType::Null,
                            true,
                        )),
                    ));
                }
                std::ops::ControlFlow::Continue(())
            });
        }
        let schema = datafusion::common::DFSchema::new_with_metadata(
            fields,
            std::collections::HashMap::<String, String>::new(),
        )?;
        self.context
            .state()
            .create_logical_expr(&expression, &schema)
    }

    pub fn new() -> Self {
        Self::with_options(SparkSessionOptions::default())
    }

    /// DataFusion state carrying every Spark function, rule and setting of
    /// this session (used to build cluster schedulers and executors).
    pub fn session_state(&self) -> datafusion::execution::SessionState {
        self.context.state()
    }

    /// A query over `plan` in this session.
    pub fn query_from_plan(&self, plan: datafusion::logical_expr::LogicalPlan) -> NativeQuery {
        NativeQuery(datafusion::dataframe::DataFrame::new(self.context.state(), plan))
    }

    /// Swap the planning/execution state, e.g. for one that submits plans
    /// to a cluster scheduler. Registered tables and functions must already
    /// be part of `state`.
    pub fn set_session_state(&mut self, state: datafusion::execution::SessionState) {
        self.context = SessionContext::new_with_state(state);
    }

    pub fn with_options(options: SparkSessionOptions) -> Self {
        let case_sensitive = Arc::new(AtomicBool::new(false));
        let timestamp_nanos_types_enabled =
            Arc::new(AtomicBool::new(options.timestamp_nanos_types_enabled));
        let timestamp_type_ntz = Arc::new(AtomicBool::new(options.timestamp_type_ntz));
        let time_type_enabled = Arc::new(AtomicBool::new(false));
        let legacy_size_of_null_config = Arc::new(AtomicBool::new(options.legacy_size_of_null));
        let ansi_enabled = Arc::new(AtomicBool::new(options.ansi_enabled));
        // The effective Spark behavior is enabled only when legacy mode is on
        // and ANSI mode is off. Keep this shared state available during schema
        // derivation as well as execution.
        let legacy_size_of_null = Arc::new(AtomicBool::new(
            options.legacy_size_of_null && !options.ansi_enabled,
        ));
        let legacy_lpad_rpad_always_return_string = Arc::new(AtomicBool::new(
            options.legacy_lpad_rpad_always_return_string,
        ));
        let legacy_java_charsets = Arc::new(AtomicBool::new(options.legacy_java_charsets));
        let legacy_coding_error_action =
            Arc::new(AtomicBool::new(options.legacy_coding_error_action));
        let avro_datetime_rebase_mode_in_read =
            Arc::new(RwLock::new(options.avro_datetime_rebase_mode_in_read));
        let pivot_max_values = Arc::new(AtomicUsize::new(10_000));
        let transpose_max_values = Arc::new(AtomicUsize::new(500));
        let python_worker_logging = Arc::new(AtomicBool::new(false));
        let session_timezone = options.time_zone.clone();
        let mut config = SessionConfig::new()
            .set_str("datafusion.sql_parser.dialect", "Spark")
            .set_bool("datafusion.sql_parser.parse_float_as_decimal", true)
            .set_str("datafusion.sql_parser.default_null_ordering", "nulls_min")
            // Spark keeps ORDER BY inside derived tables (output order).
            .set_bool(
                "datafusion.sql_parser.enable_subquery_sort_elimination",
                false,
            )
            .set_bool(
                "datafusion.execution.enable_ansi_mode",
                options.ansi_enabled,
            )
            // Spark tasks read their own files: with stealing, rows of
            // unordered scans come back in a different order on every run.
            .set_bool("datafusion.execution.enable_file_stream_work_stealing", false)
            // Spark's default Parquet timestamps are INT96 instants with
            // microsecond values (years past the nanosecond range).
            .set_str("datafusion.execution.parquet.coerce_int96", "us")
            .set_str("datafusion.execution.parquet.coerce_int96_tz", "UTC");
        if let Some(time_zone) = options.time_zone {
            config = config.set_str("datafusion.execution.time_zone", &time_zone);
        }
        let state = sort_within_partitions::configure_query_planner(
            SessionStateBuilder::new()
                .with_config(config)
                // s3://, gs://, abfss:// paths without Hadoop.
                .with_runtime_env(spark_object_store::spark_runtime_env(None).unwrap_or_default())
                .with_default_features()
                .with_spark_features()
                .with_spark_map_planner()
                .with_type_planner(Arc::new(spark_geo::SparkGeoTypePlanner))
                // Regras base do DataFusion, com a promoção DECIMAL/DOUBLE do
                // Spark antes do `TypeCoercion`.
                .with_analyzer_rules(vec![
                    Arc::new(
                        datafusion::optimizer::analyzer::resolve_grouping_function::ResolveGroupingFunction::new(),
                    ),
                    Arc::new(spark_string_datetime_cast::SparkStringDateTimeCastRule {
                        implicit: false,
                    }),
                    Arc::new(spark_decimal_double::SparkDecimalDoubleRule),
                    Arc::new(spark_complex_string::SparkComplexStringRule),
                    Arc::new(spark_temporal_string::SparkTemporalStringRule::new(
                        session_timezone.as_deref().unwrap_or("UTC"),
                    )),
                    Arc::new(spark_overflow::SparkStringArithmeticRule),
                    Arc::new(spark_division::SparkDivisionRule),
                    Arc::new(spark_overflow::SparkOverflowRule),
                    Arc::new(spark_decimal_arith::SparkDecimalArithmeticRule),
                    Arc::new(spark_arg_types::SparkArgTypesRule),
                    Arc::new(spark_cast_rules::SparkCastRule),
                    Arc::new(datafusion::optimizer::analyzer::type_coercion::TypeCoercion::new()),
                    Arc::new(spark_string_datetime_cast::SparkStringDateTimeCastRule {
                        implicit: true,
                    }),
                    Arc::new(spark_cast_rules::SparkLegacyCoercionCastRule),
                    Arc::new(spark_struct_cast::SparkStructCastRule),
                ])
                .with_analyzer_rule(Arc::new(any_value::AnyValueConstantOptionRule))
                .with_analyzer_rule(Arc::new(NormalizeDistinctMapsRule))
                .with_analyzer_rule(Arc::new(count_distinct::SparkCountDistinctRule))
                .with_analyzer_rule(Arc::new(spark_collation_plan::SparkCollationRule))
                .with_analyzer_rule(Arc::new(SparkRegexOperatorRule))
                .with_analyzer_rule(Arc::new(SparkClockAliasesRule))
                .with_analyzer_rule(Arc::new(SparkArraysZipNamesRule))
                .with_analyzer_rule(Arc::new(SparkGroupingIdRule))
                .with_analyzer_rule(Arc::new(
                    spark_unnest_nullability::SparkUnnestNullability,
                ))
                .with_analyzer_rule(Arc::new(spark_partition_id::SparkPartitionIdRule))
                .with_analyzer_rule(Arc::new(spark_local_scan::SparkLocalScanRule))
                .with_analyzer_rule(Arc::new(trunc_null::TruncNullFormatRule))
                .with_analyzer_rule(Arc::new(first_last_window::SparkFirstLastWindowNullsRule))
                .with_analyzer_rule(Arc::new(window_rank_types::SparkWindowRankTypesRule))
                .with_analyzer_rule(Arc::new(sliding_fallback::SlidingFallbackRule))
                .with_analyzer_rule(Arc::new(
                    scalar_subquery_fallback::ScalarSubqueryFallbackRule,
                ))
                .with_analyzer_rule(Arc::new(session_window::SessionWindowRule))
                .with_analyzer_rule(Arc::new(sliding_window::SlidingWindowRule))
                .with_analyzer_rule(Arc::new(time_type_gate::TimeTypeGateRule(Arc::clone(
                    &time_type_enabled,
                ))))
                .with_physical_optimizer_rule(Arc::new(lambda_reindex::LambdaReindexRule))
                .with_physical_optimizer_rule(Arc::new(spark_file_order::SparkFileOrderRule))
                .with_physical_optimizer_rule(Arc::new(ordered_limit::OrderedLimitRule))
                .with_physical_optimizer_rule(Arc::new(spark_broadcast_join::SparkBroadcastJoinRule))
                .with_physical_optimizer_rule(Arc::new(spark_ordered_merge::SparkOrderedMergeRule))
                .with_physical_optimizer_rule(Arc::new(spark_stable_sort::SparkStableSortRule))
                .with_optimizer_rule(Arc::new(ordered_limit::ListingScanFullListingRule))
                .with_optimizer_rule(Arc::new(spark_stable_sort::KeepSortUnderAggregateRule))
                .with_optimizer_rule(Arc::new(spark_unnest_nullability::SparkUnnestNullability)),
        )
        .build();
        let mut context = SessionContext::new_with_state(state);
        let timestamp_state = context.state();
        let timestamp_config = timestamp_state.config_options();
        // DataFusion-Spark's default AVG provider coerces DECIMAL to DOUBLE,
        // unlike Spark SQL's DECIMAL(min(38, p + 4), min(38, s + 4)) result.
        // Restore DataFusion's decimal-aware accumulator for AVG/MEAN.
        context.deregister_udaf("avg");
        context.deregister_udaf("mean");
        context.register_udaf(
            AggregateUDF::new_from_impl(spark_avg::SparkAvgFunction::new()).with_aliases(["mean"]),
        );
        context.deregister_udaf("try_avg");
        context.register_udaf(AggregateUDF::new_from_impl(try_avg::TryAvgFunction::new()));
        context.deregister_udaf("try_sum");
        context.register_udaf(AggregateUDF::new_from_impl(try_avg::TrySumFunction::new()));
        context.register_udaf(central_moment::skewness());
        context.register_udaf(central_moment::kurtosis());
        context.register_udaf(max_min_by::max_by());
        context.register_udaf(max_min_by::min_by());
        context.register_udaf(collect_union::collect_union());
        context.register_udaf(spark_sum::sum());
        context.register_udaf(spark_corr::corr());
        context.register_udaf(spark_corr::regr_r2());
        for function in spark_corr::regr_sums() {
            context.register_udaf(function);
        }
        context.register_udaf(spark_histogram_numeric::histogram_numeric());
        // Spark's CentralMomentAgg arithmetic (last digit equal to Spark).
        for name in ["var", "var_samp", "var_pop", "stddev", "stddev_samp", "stddev_pop"] {
            context.deregister_udaf(name);
        }
        for function in spark_variance::functions() {
            context.register_udaf(function);
        }
        context.register_udf(ScalarUDF::new_from_impl(like::LikeFunction::new()));
        // Spark concat supports string/numeric, binary and array inputs; the
        // backend's generic concat coercion rewrites ARRAY values to STRING.
        context.deregister_udf("concat");
        context.register_udf(ScalarUDF::new_from_impl(concat::ConcatFunction::new()));
        // Spark's add_months accepts numeric month literals via INT coercion;
        // DataFusion's provider requires an exact Int32 second argument.
        context.deregister_udf("add_months");
        context.register_udf(ScalarUDF::new_from_impl(
            add_months::AddMonthsFunction::new(),
        ));
        // Spark substring/substr counts UTF-8 code points, accepts BINARY,
        // treats position zero as the first character, and returns empty for
        // negative lengths. Replace DataFusion's provider with that behavior.
        context.deregister_udf("substring");
        context.deregister_udf("substr");
        context.register_udf(ScalarUDF::new_from_impl(substring::SubstringFunction::new()));
        // Spark 4.0+ uses strict charset defaults for encode/decode.
        register_charset_functions(
            &context,
            options.legacy_java_charsets,
            options.legacy_coding_error_action,
        );
        // Spark's sign and log1p are DOUBLE-valued and accept numeric inputs.
        // Replace backend providers so SQL and Connect use identical semantics.
        for name in ["sign", "signum", "log1p"] {
            context.deregister_udf(name);
            context.register_udf(ScalarUDF::new_from_impl(
                math_unary::UnaryMathFunction::new(name),
            ));
        }
        // Spark returns -1 for null collection sizes only in legacy, non-ANSI mode.
        for name in ["cardinality", "size"] {
            context.deregister_udf(name);
            context.register_udf(ScalarUDF::new_from_impl(
                cardinality::CardinalityFunction::new(name, Arc::clone(&legacy_size_of_null)),
            ));
        }
        // Spark keeps nanvl's result at the first operand's FLOAT/DOUBLE
        // precision; the DataFusion provider widens mixed float arguments.
        context.deregister_udf("nanvl");
        context.register_udf(ScalarUDF::new_from_impl(SparkNanvlFunction::new()));
        // Spark returns NULLIF's first operand type even when the comparison
        // widens operands (for example INT versus DOUBLE). Keep comparison
        // coercion inside the equality expression and preserve the left type.
        context.deregister_udf("nullif");
        context.register_udf(ScalarUDF::new_from_impl(SparkNullIfFunction::new()));
        // Spark skips NULL array elements and uses Spark's total ordering for
        // floating point NaN. Replace DataFusion's built-in providers here so
        // local SQL and Connect share the same native implementation.
        context.deregister_udf("array_min");
        context.deregister_udf("array_max");
        context.register_udf(ScalarUDF::new_from_impl(
            array_extrema::ArrayExtremaFunction::new("array_min", false),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            array_extrema::ArrayExtremaFunction::new("array_max", true),
        ));
        // Spark array_compact removes null elements while preserving null arrays.
        context.deregister_udf("array_compact");
        context.register_udf(ScalarUDF::new_from_impl(
            array_compact::ArrayCompactFunction::new(),
        ));
        // Spark array_contains propagates NULL when no value matches but an
        // array element is NULL; DataFusion array_has intentionally does not.
        context.deregister_udf("array_contains");
        context.register_udf(ScalarUDF::new_from_impl(
            array_contains::ArrayContainsFunction::new(),
        ));
        // Connect function lookup can resolve DataFusion's `array_has` alias
        // before the canonical Spark name. Expose the same native provider
        // under an unambiguous internal name for that path.
        context.register_udf(ScalarUDF::new_from_impl(
            array_contains::ArrayContainsFunction::named("spark_array_contains"),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            array_indices::ArrayIndicesFunction::new(),
        ));
        // Spark reverse accepts string, binary, and array inputs.
        context.deregister_udf("reverse");
        context.register_udf(ScalarUDF::new_from_impl(reverse::ReverseFunction::new()));
        // Enforce Spark's map key checks and row-level array length rule in
        // the local engine. Connect resolves this same registered UDF.
        context.deregister_udf("map_from_arrays");
        context.register_udf(ScalarUDF::new_from_impl(
            map_from_arrays::MapFromArraysFunction::new(),
        ));
        // Match Catalyst's null-entry propagation and configured duplicate-key policy.
        context.deregister_udf("map_from_entries");
        context.register_udf(ScalarUDF::new_from_impl(
            map_from_entries::MapFromEntriesFunction::new(),
        ));
        // Preserve map pair order while projecting keys, values, or entry structs.
        for name in ["map_keys", "map_values", "map_entries"] {
            context.deregister_udf(name);
            context.register_udf(ScalarUDF::new_from_impl(
                map_extractors::MapExtractorFunction::new(name),
            ));
        }
        // Catalyst treats both delimiters as regexes and honors the map key policy.
        context.deregister_udf("str_to_map");
        context.register_udf(ScalarUDF::new_from_impl(str_to_map::StrToMapFunction::new()));
        if let Ok(lowercase) = context.udf("lower") {
            context.register_udf(lowercase.as_ref().clone().with_aliases(["lcase"]));
        }
        if let Ok(uppercase) = context.udf("upper") {
            context.register_udf(uppercase.as_ref().clone().with_aliases(["ucase"]));
        }
        // Spark accepts STRING dates in date_add/date_sub by casting them to DATE.
        for name in ["date_add", "date_sub"] {
            context.deregister_udf(name);
            context.register_udf(ScalarUDF::new_from_impl(
                spark_date_arithmetic::DateArithmeticFunction::new(name)
                    .expect("registered date arithmetic name is valid"),
            ));
        }
        context.deregister_udf("last_day");
        context.register_udf(ScalarUDF::new_from_impl(
            spark_date_arithmetic::LastDayFunction::new(),
        ));
        context.deregister_udf("date_part");
        context.deregister_udf("datepart");
        context.register_udf(
            ScalarUDF::new_from_impl(spark_date_part::DatePartFunction::new())
                .with_aliases(["datepart"]),
        );
        for name in ["hour", "minute", "second"] {
            context.deregister_udf(name);
            context.register_udf(ScalarUDF::new_from_impl(
                spark_time_part::TimePartFunction::new(name)
                    .expect("registered Spark time-part name is valid"),
            ));
        }
        // Spark 4.3 exposes `dateadd` as an alias of `date_add`.
        if let Ok(date_add) = context.udf("date_add") {
            context.deregister_udf("dateadd");
            context.register_udf(date_add.as_ref().clone().with_aliases(["dateadd"]));
        }
        // Spark 4.3 defines `datediff` and `date_diff` with identical argument
        // order, coercion, and day-boundary semantics. Keep the legacy spelling
        // on the same native provider so both SQL and Connect resolve it alike.
        if let Ok(date_diff) = context.udf("date_diff") {
            context.deregister_udf("datediff");
            context.register_udf(date_diff.as_ref().clone().with_aliases(["datediff"]));
        }
        // Spark's `len` shares the character/byte counting semantics of `length`.
        if let Ok(length) = context.udf("length") {
            context.deregister_udf("len");
            context.deregister_udf("character_length");
            context.register_udf(
                length
                    .as_ref()
                    .clone()
                    .with_aliases(["len", "character_length"]),
            );
        }
        // Spark exposes `printf` with the same printf-style formatter as
        // `format_string`; keep both names on the native Rust SQL/Connect path.
        if let Ok(format_string) = context.udf("format_string") {
            context.deregister_udf("printf");
            context.register_udf(format_string.as_ref().clone().with_aliases(["printf"]));
        }
        // Spark exposes `sha` as an alias of the SHA-1 hash expression.
        if let Ok(sha1) = context.udf("sha1") {
            context.deregister_udf("sha");
            context.register_udf(sha1.as_ref().clone().with_aliases(["sha"]));
        }
        // Spark's soundex uses UTF8String's US-English byte mapping; replace
        // backend behavior with the local implementation shared by Connect.
        context.deregister_udf("soundex");
        context.register_udf(ScalarUDF::new_from_impl(soundex::SoundexFunction::new()));
        context.deregister_udf("quote");
        context.register_udf(ScalarUDF::new_from_impl(quote::QuoteFunction::new()));
        register_pad_functions(&context, options.legacy_lpad_rpad_always_return_string);
        context.deregister_udf("overlay");
        context.register_udf(ScalarUDF::new_from_impl(overlay::OverlayFunction::new()));
        context.deregister_udf("to_json");
        context.register_udf(ScalarUDF::new_from_impl(to_json::ToJsonFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_avro::FromAvroFunction::with_default_mode(
                options.avro_datetime_rebase_mode_in_read,
            ),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            session_window::SessionWindowFunction::new(),
        ));
        context
            .register_expr_planner(Arc::new(spark_overflow::StringArithmeticPlanner {
                ansi: Arc::clone(&ansi_enabled),
            }))
            .expect("register string arithmetic planner");
        context
            .register_expr_planner(Arc::new(spark_avro::AvroOptionsPlanner))
            .expect("register Avro options planner");
        context.register_udf(ScalarUDF::new_from_impl(
            spark_protobuf::FromProtobufFunction::new(),
        ));
        context
            .register_expr_planner(Arc::new(spark_protobuf::ProtobufOptionsPlanner))
            .expect("register Protobuf options planner");
        context.register_udf(ScalarUDF::new_from_impl(
            spark_protobuf::ToProtobufFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(spark_avro::ToAvroFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_avro::SchemaOfAvroFunction::new(),
        ));
        context.deregister_udf("from_json");
        context.register_udf(ScalarUDF::new_from_impl(
            from_json_schema::FromJsonFunction::new(),
        ));
        for outer in [false, true] {
            context.register_udtf(
                if outer {
                    "variant_explode_outer"
                } else {
                    "variant_explode"
                },
                Arc::new(spark_variant::VariantExplodeFunction { outer }),
            );
        }
        context.register_udtf("sql_keywords", Arc::new(spark_misc::SqlKeywordsFunction));
        context.register_udtf("collations", Arc::new(spark_misc::CollationsFunction));
        context.register_udtf("spark_range", Arc::new(spark_range::SparkRangeFunction));
        context.register_udtf(
            "python_worker_logs",
            Arc::new(spark_misc::PythonWorkerLogsFunction(Arc::clone(
                &python_worker_logging,
            ))),
        );
        context.register_udaf(AggregateUDF::new_from_impl(
            spark_variant::SchemaOfVariantAggFunction::new(),
        ));
        context.register_udaf(AggregateUDF::new_from_impl(
            spark_count_min_sketch::CountMinSketchFunction::new(),
        ));
        for kind in [
            spark_top_k::TopKAgg::TopK,
            spark_top_k::TopKAgg::Accumulate,
            spark_top_k::TopKAgg::Combine,
        ] {
            context.register_udaf(AggregateUDF::new_from_impl(
                spark_top_k::TopKAggFunction::new(kind),
            ));
        }
        context.register_udf(ScalarUDF::new_from_impl(
            spark_top_k::TopKEstimateFunction::new(),
        ));
        for function in spark_sketch_kll::aggregate_functions() {
            context.register_udaf(AggregateUDF::new_from_impl(function));
        }
        for function in spark_sketch_kll::scalar_functions() {
            context.register_udf(ScalarUDF::new_from_impl(function));
        }
        for function in spark_sketch_hll::aggregate_functions() {
            context.register_udaf(AggregateUDF::new_from_impl(function));
        }
        for function in spark_sketch_hll::scalar_functions() {
            context.register_udf(ScalarUDF::new_from_impl(function));
        }
        for function in spark_sketch_kmv::aggregate_functions() {
            context.register_udaf(AggregateUDF::new_from_impl(function));
        }
        for function in spark_sketch_kmv::scalar_functions() {
            context.register_udf(ScalarUDF::new_from_impl(function));
        }
        for kind in [
            spark_bitmap_agg::BitmapAgg::Construct,
            spark_bitmap_agg::BitmapAgg::Or,
            spark_bitmap_agg::BitmapAgg::And,
        ] {
            context.register_udaf(AggregateUDF::new_from_impl(
                spark_bitmap_agg::BitmapAggFunction::new(kind),
            ));
        }
        for op in spark_variant::VariantOp::ALL {
            context.register_udf(ScalarUDF::new_from_impl(
                spark_variant::VariantFunction::new(op),
            ));
        }
        context.deregister_udf("schema_of_json");
        context.register_udf(ScalarUDF::new_from_impl(
            schema_of_json::SchemaOfJsonFunction::new(),
        ));
        // Spark's distance threshold returns -1 only when the distance exceeds it.
        context.deregister_udf("levenshtein");
        context.register_udf(ScalarUDF::new_from_impl(
            levenshtein::LevenshteinFunction::new(),
        ));
        // Spark validates the Luhn checksum over UTF-16 Java digit characters.
        context.deregister_udf("luhn_check");
        context.register_udf(ScalarUDF::new_from_impl(
            luhn_check::LuhnCheckFunction::new(),
        ));
        for (name, function) in [
            ("url_encode", url_codec::UrlCodecFunction::encode()),
            ("url_decode", url_codec::UrlCodecFunction::decode(false)),
            ("try_url_decode", url_codec::UrlCodecFunction::decode(true)),
        ] {
            context.deregister_udf(name);
            context.register_udf(ScalarUDF::new_from_impl(function));
        }
        context.deregister_udf("parse_url");
        context.register_udf(ScalarUDF::new_from_impl(
            parse_url::ParseUrlFunction::parse(),
        ));
        context.deregister_udf("try_parse_url");
        context.register_udf(ScalarUDF::new_from_impl(
            parse_url::ParseUrlFunction::try_parse(),
        ));
        context.deregister_udf("getbit");
        context.register_udf(ScalarUDF::new_from_impl(getbit::GetBitFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_dialect::BitwiseNotFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(spark_dialect::NegateFunction::new(true)));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_cast_rules::DecimalCastFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(spark_not_operand::NotOperandFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(spark_overflow::IntervalFunction::micros()));
        context.register_udf(ScalarUDF::new_from_impl(spark_overflow::IntervalFunction::scale(
            false,
        )));
        context.register_udf(ScalarUDF::new_from_impl(spark_overflow::IntervalFunction::scale(
            true,
        )));
        context.register_udf(ScalarUDF::new_from_impl(spark_dialect::NegateFunction::new(false)));
        context.deregister_udf("not");
        context.register_udf(ScalarUDF::new_from_impl(
            spark_dialect::SparkNotFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_array::SparkArrayFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_division::IntegralDivide::new(),
        ));
        for (name, ceil) in [("ceil", true), ("floor", false)] {
            if let Ok(inner) = context.udf(name) {
                context.deregister_udf(name);
                context.register_udf(ScalarUDF::new_from_impl(
                    spark_round_scale::ScaledRounding::new(inner.as_ref().clone(), ceil),
                ));
            }
        }
        // Deregister all first: dropping `random` also drops its `rand` alias.
        for name in ["rand", "random", "randn"] {
            context.deregister_udf(name);
        }
        for name in ["rand", "random", "randn"] {
            context.register_udf(ScalarUDF::new_from_impl(spark_rand::SparkRand::new(name)));
        }
        context.register_udf(ScalarUDF::new_from_impl(spark_hmac::SparkHmac::new()));
        context.register_udf(spark_cast_rules::spark_nullable_udf());
        for function in spark_xml::xpath_functions() {
            context.register_udf(ScalarUDF::new_from_impl(function));
        }
        context.register_udf(ScalarUDF::new_from_impl(spark_xml::FromXml::new()));
        context.register_udf(ScalarUDF::new_from_impl(spark_xml::SchemaOfXml::new()));
        context.register_udf(ScalarUDF::new_from_impl(spark_xml::ToXml::new()));
        for function in [
            spark_aes::SparkAes::encrypt(),
            spark_aes::SparkAes::decrypt(),
            spark_aes::SparkAes::try_decrypt(),
        ] {
            context.register_udf(ScalarUDF::new_from_impl(function));
        }
        context.register_udf(ScalarUDF::new_from_impl(spark_csv::FromCsv::new()));
        context.register_udf(ScalarUDF::new_from_impl(spark_csv::SchemaOfCsv::new()));
        context.register_udf(ScalarUDF::new_from_impl(spark_csv::ToCsv::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_sentences::SparkSentences::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(spark_next_day::NextDay::default()));
        for (name, to_utc) in [("from_utc_timestamp", false), ("to_utc_timestamp", true)] {
            if let Ok(inner) = context.udf(name) {
                context.register_udf(ScalarUDF::new_from_impl(
                    spark_string_datetime_cast::UtcTimestamp::new(inner.as_ref().clone(), to_utc),
                ));
            }
        }
        for name in [spark_collation::COLLATE_INPUT, "collate"] {
            context.register_udf(ScalarUDF::new_from_impl(spark_collation::CollateInput::new(name)));
        }
        context.register_udf(ScalarUDF::new_from_impl(spark_collation::CollateNested::new()));
        for function in [
            spark_geo::SparkGeoFunction::geom_from_wkb(),
            spark_geo::SparkGeoFunction::geog_from_wkb(),
            spark_geo::SparkGeoFunction::as_binary(),
            spark_geo::SparkGeoFunction::set_srid(),
            spark_geo::SparkGeoFunction::srid(),
        ] {
            context.register_udf(ScalarUDF::new_from_impl(function));
        }
        context.deregister_udf("unbase64");
        context.register_udf(ScalarUDF::new_from_impl(spark_unbase64::Unbase64::new()));
        context.deregister_udf("json_tuple");
        context.register_udf(ScalarUDF::new_from_impl(spark_json_tuple::JsonTuple::new()));
        context.deregister_udf("version");
        context.register_udf(ScalarUDF::new_from_impl(
            spark_misc::ConstantScalar::version(),
        ));
        context.deregister_udf("input_file_name");
        context.register_udf(ScalarUDF::new_from_impl(
            spark_misc::ConstantScalar::input_file_name(),
        ));
        context.deregister_udf("input_file_block_length");
        context.register_udf(ScalarUDF::new_from_impl(
            spark_misc::ConstantScalar::input_file_block_length(),
        ));
        context.deregister_udf("input_file_block_start");
        context.register_udf(ScalarUDF::new_from_impl(
            spark_misc::ConstantScalar::input_file_block_start(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(spark_misc::MonotonicId::new()));
        context.deregister_udf("collation");
        context.register_udf(ScalarUDF::new_from_impl(
            spark_misc::CollationFunction::new(),
        ));
        for name in [spark_collation::KEY, spark_collation::FOLD] {
            context.register_udf(ScalarUDF::new_from_impl(spark_collation::CollationFunction::new(name)));
        }
        context.register_udf(ScalarUDF::new_from_impl(spark_collation::CollationSubstringIndex::new()));
        context.register_udf(ScalarUDF::new_from_impl(spark_collation::CollationReplace::new()));
        for name in ["chr", "char"] {
            context.register_udf(ScalarUDF::new_from_impl(spark_misc::SparkChr::new(name)));
        }
        context.register_udf(ScalarUDF::new_from_impl(
            spark_reflect::SparkReflectFunction::reflect(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_reflect::SparkJavaMethodFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_reflect::SparkReflectFunction::try_reflect(),
        ));
        for function in spark_constants::functions() {
            context.register_udf(function);
        }
        context.register_udf(ScalarUDF::new_from_impl(
            spark_hash::SparkHashFunction::new(),
        ));
        context.deregister_udf("json_array_length");
        context.register_udf(ScalarUDF::new_from_impl(
            json_structural::JsonContainerFunction::array_length(),
        ));
        context.deregister_udf("json_object_keys");
        context.register_udf(ScalarUDF::new_from_impl(
            json_structural::JsonContainerFunction::object_keys(),
        ));
        context.deregister_udf("get_json_object");
        context.register_udf(ScalarUDF::new_from_impl(
            get_json_object::GetJsonObjectFunction::new(),
        ));
        context.deregister_udf("bit_length");
        context.register_udf(ScalarUDF::new_from_impl(
            byte_lengths::ByteLengthFunction::bit_length(),
        ));
        context.deregister_udf("octet_length");
        context.register_udf(ScalarUDF::new_from_impl(
            byte_lengths::ByteLengthFunction::octet_length(),
        ));
        // Spark accepts the optional replacement argument and treats it as
        // the empty string when omitted; DataFusion's built-in requires 3.
        context.deregister_udf("replace");
        context.register_udf(ScalarUDF::new_from_impl(replace::ReplaceFunction::new()));
        // The scalar DataFusion function cannot accept a comparator lambda.
        // Route Spark's one- and two-argument overloads through the native HOF.
        context.deregister_udf("array_sort");
        context.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(
            SparkArraySortFunction::new(),
        )));
        context.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(
            SparkArrayTransformFunction::new(),
        )));
        context.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(
            SparkArrayFilterFunction::new(),
        )));
        // DataFusion exposes `array_any_match` and `any_match` as scalar UDFs
        // in its default catalog. Remove those scalar entries so SQL planning
        // reaches the registered higher-order function and accepts lambdas.
        for name in ["array_any_match", "any_match", "list_any_match"] {
            context.deregister_udf(name);
        }
        context.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(
            SparkArrayExistsFunction::new(),
        )));
        context.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(
            SparkForAllFunction::new(),
        )));
        context.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(
            SparkMapFilterFunction::new(),
        )));
        context.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(
            SparkTransformValuesFunction::new(),
        )));
        context.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(
            SparkTransformKeysFunction::new(),
        )));
        context.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(
            SparkMapZipWithFunction::new(),
        )));
        context.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(
            SparkZipWithFunction::new(),
        )));
        context.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(
            SparkArrayAggregateFunction::new(),
        )));
        context.register_udf(ScalarUDF::new_from_impl(SparkDateTimeConstructor::new(
            SparkDateTimeConstructorKind::Date,
        )));
        context.register_udf(ScalarUDF::new_from_impl(SparkDateTimeConstructor::new(
            SparkDateTimeConstructorKind::Time,
        )));
        context.register_udf(ScalarUDF::new_from_impl(DateFromUnixDateFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            MakeYearMonthIntervalFunction::new(),
        ));
        for interval_type in [
            "year",
            "month",
            "year to month",
            "day",
            "day to hour",
            "day to minute",
            "day to second",
            "hour",
            "hour to minute",
            "hour to second",
            "minute",
            "minute to second",
            "second",
        ] {
            context.register_udf(ScalarUDF::new_from_impl(
                spark_interval_literal_rewrite::SparkIntervalTypeMarker::new(interval_type),
            ));
        }
        context.register_udf(ScalarUDF::new_from_impl(
            spark_interval_cast::SparkCastInterval::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_interval_arithmetic::SparkIntervalAbsFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(TryMakeIntervalFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_interval_arithmetic::SparkMakeIntervalFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(TimeBucketFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_time_window::SparkWindowArrayFunction::new(session_timezone.clone()),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            sliding_window::SlidingWindowFunction::new(session_timezone.clone()),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_time_window::WindowTimeFunction::new(),
        ));
        context.register_udaf(AggregateUDF::new_from_impl(
            spark_time_window::SparkSessionWindowArrayFunction::new(session_timezone.clone()),
        ));
        context.register_udf(ScalarUDF::new_from_impl(DayNameFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(MaskFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(PrefixSuffixFunction::new(false)));
        context.register_udf(ScalarUDF::new_from_impl(PrefixSuffixFunction::new(true)));
        for name in ["left", "right"] {
            context.deregister_udf(name);
        }
        context.register_udf(ScalarUDF::new_from_impl(
            left_right::LeftRightFunction::left(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            left_right::LeftRightFunction::right(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(ContainsFunction::new()));
        context.deregister_udf("substring_index");
        context.register_udf(ScalarUDF::new_from_impl(SubstringIndexFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_misc::UnwrapUdtFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(InstrFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(SearchPositionFunction::new(
            "position",
        )));
        context.register_udf(ScalarUDF::new_from_impl(SearchPositionFunction::new(
            "locate",
        )));
        context.deregister_udf("date_trunc");
        context.register_udf(date_trunc::udf(
            Arc::clone(&timestamp_type_ntz),
            session_timezone.clone(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(MonthsBetweenFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(DateFormatFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(FromUnixTimeFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(UnixTimestampFunction::new(
            "unix_timestamp",
        )));
        if let Ok(unix_timestamp) = context.udf("unix_timestamp") {
            context.deregister_udf("unix_timestamp");
            context.register_udf(ScalarUDF::new_from_impl(
                spark_unix_timestamp::SparkUnixTimestampFunction::new(
                    unix_timestamp.as_ref().clone(),
                ),
            ));
        }
        context.register_udf(ScalarUDF::new_from_impl(UnixTimestampFunction::new(
            "to_unix_timestamp",
        )));
        context.register_udf(ScalarUDF::new_from_impl(ConvertTimezoneFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(CurrentTimezoneFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(SparkClockAliasFunction::new(
            "curdate",
            datafusion::arrow::datatypes::DataType::Date32,
        )));
        for kind in [
            SparkCurrentClockKind::Time,
            SparkCurrentClockKind::Timestamp,
            SparkCurrentClockKind::LocalTimestamp,
        ] {
            let mut function = SparkCurrentClockFunction::new(
                kind,
                Arc::clone(&timestamp_nanos_types_enabled),
                Arc::clone(&timestamp_type_ntz),
            );
            function.timezone = session_timezone.as_deref().map(Arc::from);
            context.register_udf(ScalarUDF::new_from_impl(function));
        }
        for field in [
            SparkCalendarField::Year,
            SparkCalendarField::Month,
            SparkCalendarField::Day,
            SparkCalendarField::DayOfMonth,
            SparkCalendarField::DayOfWeek,
            SparkCalendarField::DayOfYear,
            SparkCalendarField::Weekday,
            SparkCalendarField::WeekOfYear,
            SparkCalendarField::Quarter,
        ] {
            context.register_udf(ScalarUDF::new_from_impl(SparkCalendarExtractFunction::new(
                field,
            )));
        }
        for operation in [
            SparkTimeEpochOperation::FromMicros,
            SparkTimeEpochOperation::FromMillis,
            SparkTimeEpochOperation::FromSeconds,
            SparkTimeEpochOperation::ToMicros,
            SparkTimeEpochOperation::ToMillis,
            SparkTimeEpochOperation::ToSeconds,
        ] {
            context.register_udf(ScalarUDF::new_from_impl(SparkTimeEpochFunction::new(
                operation,
            )));
        }
        context.register_udf(ScalarUDF::new_from_impl(TimeTruncFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_time_cast::SparkTimeMicrosecondFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_time_cast::SparkExplicitTimeCastFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(TimeDiffFunction::new()));
        for unit in [
            EpochTimestampUnit::Micros,
            EpochTimestampUnit::Millis,
            EpochTimestampUnit::Seconds,
            EpochTimestampUnit::Nanos,
        ] {
            context.register_udf(ScalarUDF::new_from_impl(EpochTimestampFunction::new(
                unit,
                session_timezone.clone(),
                Arc::clone(&timestamp_nanos_types_enabled),
            )));
        }
        context.register_udf(ScalarUDF::new_from_impl(UnixNanosFunction::new(
            Arc::clone(&timestamp_nanos_types_enabled),
        )));
        context.register_udf(ScalarUDF::new_from_impl(ZeroNullFunction::new(
            "zeroifnull",
            false,
        )));
        context.register_udf(ScalarUDF::new_from_impl(ZeroNullFunction::new(
            "nullifzero",
            true,
        )));
        context.deregister_udf("ifnull");
        context.register_udf(ScalarUDF::new_from_impl(ifnull::IfNullFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(PositiveFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            TryToTimestampFunction::new_with_config_and_timestamp_type(
                timestamp_config,
                Arc::clone(&timestamp_type_ntz),
            ),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_timestamp_add_diff::TimestampAddFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_timestamp_add_diff::TimestampDiffFunction::new(),
        ));
        context.register_udaf(AggregateUDF::new_from_impl(
            spark_timestamp_add_diff::SparkProductFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(TryToDateFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(TryToTimeFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(SparkToDateFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(SparkToTimeFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            SparkToTimestampFunction::new_with_config_and_timestamp_type(
                timestamp_config,
                Arc::clone(&timestamp_type_ntz),
            ),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            TimestampVariantFunction::new_with_config(TimestampFlavor::Ltz, timestamp_config),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            TimestampVariantFunction::new_with_config(TimestampFlavor::Ntz, timestamp_config),
        ));
        context.register_udf(ScalarUDF::new_from_impl(MakeTimestampNtzFunction::new(
            false,
        )));
        context.register_udf(ScalarUDF::new_from_impl(MakeTimestampNtzFunction::new(
            true,
        )));
        context.register_udf(ScalarUDF::new_from_impl(
            MakeTimestampLtzFunction::new_with_timezone(false, session_timezone.clone()),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            MakeTimestampLtzFunction::new_with_timezone(true, session_timezone.clone()),
        ));
        context.register_udf(ScalarUDF::new_from_impl(MakeTimestampFunction::new(
            false,
            Arc::clone(&timestamp_type_ntz),
            session_timezone.clone(),
        )));
        context.register_udf(ScalarUDF::new_from_impl(MakeTimestampFunction::new(
            true,
            Arc::clone(&timestamp_type_ntz),
            session_timezone.clone(),
        )));
        context.register_udf(ScalarUDF::new_from_impl(MapContainsKeyFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(MapConcatFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(SparkMapFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(ArraySizeFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            array_distinct::ArrayDistinctFunction::new(),
        ));
        context.deregister_udf("array_except");
        context.register_udf(ScalarUDF::new_from_impl(
            array_except::ArrayExceptFunction::new(),
        ));
        context.deregister_udf("array_intersect");
        context.register_udf(ScalarUDF::new_from_impl(
            array_intersect::ArrayIntersectFunction::new(),
        ));
        context.deregister_udf("array_union");
        context.register_udf(ScalarUDF::new_from_impl(
            array_union::ArrayUnionFunction::new(),
        ));
        context.deregister_udf("array_remove");
        context.register_udf(ScalarUDF::new_from_impl(SparkArrayRemoveFunction::new()));
        context.deregister_udf("array_repeat");
        context.register_udf(ScalarUDF::new_from_impl(
            array_repeat::ArrayRepeatFunction::new(),
        ));
        context.deregister_udf("array_join");
        context.register_udf(ScalarUDF::new_from_impl(
            array_join::ArrayJoinFunction::new(),
        ));
        context.deregister_udf("array_append");
        context.register_udf(ScalarUDF::new_from_impl(SparkArrayAppendFunction::new()));
        context.deregister_udf("array_prepend");
        context.register_udf(ScalarUDF::new_from_impl(SparkArrayPrependFunction::new()));
        context.deregister_udf("array_insert");
        context.register_udf(ScalarUDF::new_from_impl(SparkArrayInsertFunction::new()));
        context.deregister_udf("array_position");
        context.register_udf(ScalarUDF::new_from_impl(SparkArrayPositionFunction::new(
            "array_position",
        )));
        context.deregister_udf("spark_array_position");
        context.register_udf(ScalarUDF::new_from_impl(SparkArrayPositionFunction::new(
            "spark_array_position",
        )));
        context.register_udf(ScalarUDF::new_from_impl(SparkFlattenFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(SparkSequenceFunction::new(
            Arc::clone(&timestamp_nanos_types_enabled),
        )));
        context.register_udf(ScalarUDF::new_from_impl(SparkGetFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_extract_value::SparkExtractValue::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_extract_value::SparkUpdateFields::new(),
        ));
        context.deregister_udf("map_extract");
        context.register_udf(ScalarUDF::new_from_impl(
            spark_extract_value::MapExtractNoAlias::new(),
        ));
        context.deregister_udf("element_at");
        context.deregister_udf("try_element_at");
        context.register_udf(ScalarUDF::new_from_impl(SparkElementAtFunction::new(false)));
        context.register_udf(ScalarUDF::new_from_impl(SparkElementAtFunction::new(true)));
        context.register_udf(ScalarUDF::new_from_impl(SparkSortArrayFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(SparkArraysOverlapFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(SparkArraysZipFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(AssertTrueFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(RaiseErrorFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(SparkTypeOfFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(Base32Function::new(true)));
        context.register_udf(ScalarUDF::new_from_impl(Base32Function::new(false)));
        context.register_udf(ScalarUDF::new_from_impl(JaroWinklerFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(ValidateUtf8Function::new(true)));
        context.register_udf(ScalarUDF::new_from_impl(ValidateUtf8Function::new(false)));
        for kind in [
            SparkVectorScalarKind::CosineSimilarity,
            SparkVectorScalarKind::InnerProduct,
            SparkVectorScalarKind::L2Distance,
            SparkVectorScalarKind::Norm,
            SparkVectorScalarKind::Normalize,
        ] {
            context.register_udf(ScalarUDF::new_from_impl(SparkVectorScalarFunction::new(
                kind,
            )));
        }
        context.register_udaf(AggregateUDF::new_from_impl(CountIfFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            null_predicates::NullPredicateFunction::is_null(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            null_predicates::NullPredicateFunction::is_not_null(),
        ));
        context.deregister_udaf("any_value");
        context.register_udaf(AggregateUDF::new_from_impl(
            any_value::AnyValueFunction::new(),
        ));
        context.register_udaf(AggregateUDF::new_from_impl(
            spark_listagg::SparkListaggFunction::new(),
        ));
        context.deregister_udaf("collect_list");
        // Spark's array_agg is collect_list (NULLs skipped, [] when empty).
        context.deregister_udaf("array_agg");
        context.register_udaf(
            AggregateUDF::new_from_impl(collect_aggregates::CollectAggregateFunction::list())
                .with_aliases(["array_agg"]),
        );
        context.deregister_udaf("collect_set");
        context.register_udaf(AggregateUDF::new_from_impl(
            collect_aggregates::CollectAggregateFunction::set(),
        ));
        context.deregister_udaf("first");
        context.register_udaf(AggregateUDF::new_from_impl(
            first_last::FirstLastFunction::first(),
        ));
        context.deregister_udaf("last");
        context.register_udaf(AggregateUDF::new_from_impl(
            first_last::FirstLastFunction::last(),
        ));
        context.deregister_udaf("mode");
        context.register_udaf(AggregateUDF::new_from_impl(mode::ModeFunction::new()));
        context.deregister_udaf("median");
        context.register_udaf(AggregateUDF::new_from_impl(
            median_temporal::SparkMedianFunction::new(),
        ));
        context.deregister_udaf("percentile");
        context.register_udaf(AggregateUDF::new_from_impl(
            percentile::SparkPercentileFunction::new(),
        ));
        context.deregister_udaf("percentile_cont");
        context.register_udaf(AggregateUDF::new_from_impl(
            percentile_within_group::SparkPercentileWithinGroup::continuous(),
        ));
        context.deregister_udaf("percentile_disc");
        context.register_udaf(AggregateUDF::new_from_impl(
            percentile_within_group::SparkPercentileWithinGroup::discrete(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            percentile_interval_rewrite::SparkIntervalLiteralTypeFunction::year_month(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            percentile_interval_rewrite::SparkIntervalLiteralTypeFunction::day_time(),
        ));
        for name in ["approx_percentile", "percentile_approx"] {
            context.deregister_udaf(name);
            context.register_udaf(AggregateUDF::new_from_impl(
                approx_percentile::SparkApproxPercentileFunction::new(name),
            ));
        }
        context.deregister_udaf("approx_count_distinct");
        context.register_udaf(AggregateUDF::new_from_impl(
            approx_count_distinct::ApproxCountDistinctFunction::new(),
        ));
        context.register_udaf(AggregateUDF::new_from_impl(SparkGroupingIdFunction::new()));
        context.register_udaf(AggregateUDF::new_from_impl(
            SparkVectorAggregateFunction::new(SparkVectorAggregateKind::Average),
        ));
        context.register_udaf(AggregateUDF::new_from_impl(
            SparkVectorAggregateFunction::new(SparkVectorAggregateKind::Sum),
        ));
        context.register_udf(ScalarUDF::new_from_impl(RegexpSubstrFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(RegexpExtractAllFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(RegexpExtractFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(RegexpCountFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(RegexpInstrFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(RegexpReplaceFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(RegexpLikeFunction::new()));
        context.deregister_udf("repeat");
        context.register_udf(ScalarUDF::new_from_impl(repeat::RepeatFunction::new()));
        context.deregister_udf("split");
        context.register_udf(ScalarUDF::new_from_impl(split::SplitFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_ml_regex_tokenizer::RegexTokenizerFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_ml_ngram::NGramFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_ml_string_indexer::StringIndexerFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_ml_index_to_string::IndexToStringFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_ml_max_abs_scaler::MaxAbsScalerFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_ml_min_max_scaler::MinMaxScalerFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_ml_standard_scaler::StandardScalerFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(spark_ml_idf::IdfFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(spark_ml_count_vectorizer::CountVectorizerFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(spark_ml_hashing_tf::HashingTFFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(spark_ml_normalizer::NormalizerFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(spark_ml_elementwise_product::ElementwiseProductFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(spark_ml_dct::DCTFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(spark_ml_polynomial_expansion::PolynomialExpansionFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(spark_ml_vector_slicer::VectorSlicerFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(spark_ml_binarizer_vector::BinarizerVectorFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_ml_one_hot_encoder::OneHotEncoderFunction::new(),
        ));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_ml_stop_words_remover::StopWordsRemoverFunction::new(),
        ));
        context.deregister_udf("format_number");
        context.register_udf(ScalarUDF::new_from_impl(
            format_number::FormatNumberFunction::new(),
        ));
        for (name, try_mode) in [("to_number", false), ("try_to_number", true)] {
            context.deregister_udf(name);
            context.register_udf(ScalarUDF::new_from_impl(to_number::ToNumberFunction::new(
                name, try_mode,
            )));
        }
        context.register_udf(ScalarUDF::new_from_impl(ToVarcharFunction::new(
            "to_varchar",
        )));
        context.register_udf(ScalarUDF::new_from_impl(ToVarcharFunction::new("to_char")));
        context.deregister_udf("conv");
        context.register_udf(ScalarUDF::new_from_impl(conv::ConvFunction::new()));
        context.deregister_udf("bround");
        context.register_udf(ScalarUDF::new_from_impl(bround::BRoundFunction::new()));
        context.deregister_udf("uniform");
        context.register_udf(ScalarUDF::new_from_impl(uniform::UniformFunction::new()));
        context.deregister_udf("randstr");
        context.register_udf(ScalarUDF::new_from_impl(randstr::RandStrFunction::new()));
        for (name, direction) in [
            ("trim", trim::TrimDirection::Both),
            ("btrim", trim::TrimDirection::Both),
            ("ltrim", trim::TrimDirection::Leading),
            ("rtrim", trim::TrimDirection::Trailing),
        ] {
            context.register_udf(ScalarUDF::new_from_impl(trim::TrimFunction::new(
                name, direction,
            )));
        }
        context.deregister_udf("space");
        context.register_udf(ScalarUDF::new_from_impl(space::SpaceFunction::new()));
        context.register_udf(ScalarUDF::new_from_impl(
            spark_initcap::InitcapFunction::new(),
        ));
        context.deregister_udf("find_in_set");
        context.register_udf(ScalarUDF::new_from_impl(
            find_in_set::FindInSetFunction::new(),
        ));
        context.deregister_udf("translate");
        context.register_udf(ScalarUDF::new_from_impl(translate::TranslateFunction::new()));
        for name in [
            "try_add",
            "try_subtract",
            "try_multiply",
            "try_divide",
            "try_mod",
        ] {
            context.deregister_udf(name);
            let function = try_arithmetic::TryArithmeticFunction::new(name)
                .expect("registered TRY arithmetic function name is valid");
            context.register_udf(ScalarUDF::new_from_impl(function));
        }
        context.register_udaf(
            (*datafusion::functions_aggregate::bool_and_or::bool_or_udaf())
                .clone()
                .with_aliases(["any", "some"]),
        );
        context.register_udaf(
            (*datafusion::functions_aggregate::bool_and_or::bool_and_udaf())
                .clone()
                .with_aliases(["every"]),
        );
        // Last: wraps the final definition of each function it covers.
        spark_implicit_casts::wrap_registered(&context);
        spark_nullability::wrap_registered(&context, &ansi_enabled);
        // DataFusion-Spark's `bitwise_not`: Spark has only `~`, which
        // PySpark's `bitwise_not` sends.
        context.deregister_udf("bitwise_not");
        drop_shadowed_aliases(&context);
        Self {
            join_side_aliases: Default::default(),
            join_key_redirects: Default::default(),
            subquery_plans: Default::default(),
            context,
            case_sensitive,
            timestamp_nanos_types_enabled,
            timestamp_type_ntz,
            time_type_enabled,
            escaped_string_literals: Default::default(),
            file_tables_denied: Default::default(),
            sql_functions: Default::default(),
            table_collations: Default::default(),
            retained_configs: Default::default(),
            pivot_max_values,
            parquet_compression_codec: Arc::new(std::sync::RwLock::new("snappy".into())),
            transpose_max_values,
            python_worker_logging,
            legacy_size_of_null_config,
            ansi_enabled,
            legacy_size_of_null,
            legacy_lpad_rpad_always_return_string,
            legacy_java_charsets,
            legacy_coding_error_action,
            avro_datetime_rebase_mode_in_read,
        }
    }

    /// Constrói uma chamada para uma função registrada no catálogo da sessão,
    /// incluindo UDFs, UDAFs e funções Spark fornecidas pelo backend Rust.
    /// Whether the session's `name` applies Spark's implicit input casts
    /// and input type checks (the SQL path), so DataFrame calls should too.
    pub fn is_spark_coerced(&self, name: &str) -> bool {
        use datafusion::execution::FunctionRegistry;
        // `date_trunc` is rebuilt per session time zone, not wrapped.
        name != "date_trunc"
            && (spark_implicit_casts::listed(name)
                || self.context.udf(name).is_ok_and(|f| spark_implicit_casts::listed(f.name()))
                || self.context.udaf(name).is_ok_and(|f| spark_implicit_casts::listed(f.name())))
    }

    /// A call of the session's [`Self::is_spark_coerced`] function `name`.
    pub fn call_spark_coerced(&self, name: &str, arguments: Vec<Expr>) -> Result<Expr> {
        use datafusion::execution::FunctionRegistry;
        match self.context.udf(name) {
            // As SQL resolves it (`instr` may be registered under another name).
            Ok(function) if spark_implicit_casts::listed(name) || spark_implicit_casts::listed(function.name()) => {
                Ok(function.call(arguments))
            }
            _ => self.call_native_function(name, arguments),
        }
    }

    pub fn call_native_function(&self, name: &str, arguments: Vec<Expr>) -> Result<Expr> {
        if name == "from_avro" {
            use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawScalarExpr};
            let raw = RawScalarExpr {
                func: self.context.udf(name)?,
                args: arguments,
            };
            return match spark_avro::AvroOptionsPlanner
                .plan_scalar(raw, &datafusion::common::DFSchema::empty())?
            {
                PlannerResult::Planned(expr) => Ok(expr),
                PlannerResult::Original(raw) => Ok(raw.func.call(raw.args)),
            };
        }
        if name == "from_protobuf" {
            use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawScalarExpr};
            let raw = RawScalarExpr {
                func: self.context.udf(name)?,
                args: arguments,
            };
            return match spark_protobuf::ProtobufOptionsPlanner
                .plan_scalar(raw, &datafusion::common::DFSchema::empty())?
            {
                PlannerResult::Planned(expr) => Ok(expr),
                PlannerResult::Original(raw) => Ok(raw.func.call(raw.args)),
            };
        }
        // The registry entry for date_trunc is nondeterministically the DF
        // builtin (state rebuilds re-extend DF defaults over registrations),
        // so build the Spark provider directly here.
        if name == "date_trunc" {
            let session_timezone = self
                .context
                .state()
                .config_options()
                .execution
                .time_zone
                .as_ref()
                .map(|timezone| timezone.as_str().to_owned());
            let function = date_trunc::udf(Arc::clone(&self.timestamp_type_ntz), session_timezone);
            return Ok(function.call(arguments));
        }
        // Same registry-rebuild nondeterminism as date_trunc: DF defaults
        // (element-first array_prepend) can overwrite our Spark-order
        // registrations, so build the Spark providers directly.
        if name == "array_prepend" {
            let function = ScalarUDF::new_from_impl(SparkArrayPrependFunction::new());
            return Ok(function.call(arguments));
        }
        if name == "array_append" {
            let function = ScalarUDF::new_from_impl(SparkArrayAppendFunction::new());
            return Ok(function.call(arguments));
        }
        // DataFusion's defaults alias these names to other functions
        // (instr -> strpos, unbase64 -> decode), so build Spark's directly.
        match name {
            "instr" => return Ok(ScalarUDF::new_from_impl(InstrFunction::new()).call(arguments)),
            "position" => {
                return Ok(
                    ScalarUDF::new_from_impl(SearchPositionFunction::new("position"))
                        .call(arguments),
                );
            }
            "locate" => {
                return Ok(
                    ScalarUDF::new_from_impl(SearchPositionFunction::new("locate")).call(arguments),
                );
            }
            "unbase64" => {
                return Ok(
                    ScalarUDF::new_from_impl(spark_unbase64::Unbase64::new()).call(arguments)
                );
            }
            "json_tuple" => {
                return Ok(
                    ScalarUDF::new_from_impl(spark_json_tuple::JsonTuple::new()).call(arguments)
                );
            }
            _ => {}
        }
        if name == "substring_index" {
            let function = ScalarUDF::new_from_impl(SubstringIndexFunction::new());
            return Ok(function.call(arguments));
        }
        if name == "<=>" {
            if let [left, right] = arguments.as_slice() {
                return Ok(Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr::new(
                    Box::new(left.clone()),
                    datafusion::logical_expr::Operator::IsNotDistinctFrom,
                    Box::new(right.clone()),
                )));
            }
        }
        if name.eq_ignore_ascii_case("window") {
            // DataFrame `F.window(ts, duration[, slide[, start]])`: a tumbling
            // window is the single element of `spark_window_array`.
            let tumbling = match arguments.as_slice() {
                [_, _] => true,
                [_, duration, slide, ..] => duration == slide,
                _ => false,
            };
            if !tumbling {
                return Ok(self.context.udf("spark_sliding_window")?.call(arguments));
            }
            let windows = self.context.udf("spark_window_array")?.call(arguments);
            return Ok(self
                .context
                .udf("array_element")?
                .call(vec![windows, lit(1_i64)]));
        }
        if let Ok(function) = self.context.udf(name) {
            return Ok(function.call(arguments.clone()));
        }
        if let Ok(function) = self.context.udaf(name) {
            return Ok(function.call(arguments));
        }
        let higher_order_name = match name.to_ascii_lowercase().as_str() {
            "array_sort" => Some("array_sort"),
            "transform" | "array_transform" | "list_transform" => Some("array_transform"),
            "filter" | "array_filter" | "list_filter" => Some("array_filter"),
            "exists" | "array_any_match" | "any_match" | "list_any_match" => {
                Some("array_any_match")
            }
            "forall" => Some("forall"),
            "array_first" | "list_first" => Some("array_first"),
            "map_filter" => Some("map_filter"),
            "transform_values" => Some("transform_values"),
            "transform_keys" => Some("transform_keys"),
            "map_zip_with" => Some("map_zip_with"),
            "zip_with" => Some("zip_with"),
            "aggregate" | "reduce" => Some("aggregate"),
            _ => None,
        };
        if let Some(higher_order_name) = higher_order_name {
            let function = self.context.higher_order_function(higher_order_name)?;
            return Ok(Expr::HigherOrderFunction(
                datafusion::logical_expr::expr::HigherOrderFunction::new(function, arguments),
            ));
        }
        Err(DataFusionError::Plan(format!(
            "native function {name} is not registered"
        )))
    }

    /// Lê valores das configurações Spark com efeito implementado no executor.
    pub fn get_spark_config(&self, key: &str) -> Option<String> {
        if let Some(value) = self.retained_configs.read().ok().and_then(|r| r.get(key).cloned()) {
            return Some(value);
        }
        let state_ref = self.context.state_ref();
        let state = state_ref.read();
        match key {
            "spark.sql.caseSensitive" => {
                Some(self.case_sensitive.load(Ordering::Relaxed).to_string())
            }
            "spark.sql.execution.pythonUDF.arrow.enabled" => Some("true".to_string()),
            "spark.sql.execution.arrow.maxRecordsPerBatch" => Some("10000".to_string()),
            // State lives in this engine's own store; the name decides only
            // what transformWithState accepts, as in Spark.
            "spark.sql.streaming.stateStore.providerClass" => Some(
                "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider".to_string(),
            ),
            // Spark's default is true; this engine implements the
            // row-based UDTF transport (eval_type 300), so it negotiates
            // arrow UDTFs off (results are identical).
            "spark.sql.execution.pythonUDTF.arrow.enabled" => Some("false".to_string()),
            // Spark 4.3.0 registered defaults (probed from a real
            // SparkSession); the Connect client queries these in batch
            // when building local relations and registering UDFs.
            "spark.sql.session.localRelationCacheThreshold" => Some("1048576".to_string()),
            "spark.sql.shuffle.partitions" => Some("200".to_string()),
            "spark.sql.avro.compression.codec" => Some("snappy".to_string()),
            "spark.sql.avro.deflate.level" => Some("-1".to_string()),
            "spark.sql.avro.xz.level" => Some("6".to_string()),
            "spark.sql.avro.zstandard.level" => Some("3".to_string()),
            "spark.sql.avro.zstandard.bufferPool.enabled" => Some("false".to_string()),
            "spark.sql.avro.datetimeRebaseModeInWrite" => Some("CORRECTED".to_string()),
            "spark.sql.parquet.outputTimestampType" => Some("INT96".to_string()),
            "spark.sql.parquet.datetimeRebaseModeInWrite"
            | "spark.sql.parquet.datetimeRebaseModeInRead"
            | "spark.sql.parquet.int96RebaseModeInWrite"
            | "spark.sql.parquet.int96RebaseModeInRead" => Some("CORRECTED".to_string()),
            "spark.sql.avro.filterPushdown.enabled" => Some("true".to_string()),
            "spark.sql.orc.compression.codec" => Some("zstd".to_string()),
            "spark.sql.adaptive.enabled" | "spark.sql.adaptive.coalescePartitions.enabled" => {
                Some("true".to_string())
            }
            "spark.sql.autoBroadcastJoinThreshold" => Some("10485760b".to_string()),
            "spark.sql.files.maxPartitionBytes" => Some("134217728b".to_string()),
            "spark.sql.session.localRelationSizeLimit" => Some("3221225472".to_string()),
            "spark.sql.session.localRelationChunkSizeRows" => Some("10000".to_string()),
            "spark.sql.session.localRelationChunkSizeBytes" => Some("16777216".to_string()),
            "spark.sql.session.localRelationBatchOfChunksSizeBytes" => {
                Some("1073741824".to_string())
            }
            "spark.sql.execution.pandas.convertToArrowArraySafely" => Some("true".to_string()),
            "spark.sql.execution.pandas.structHandlingMode" => Some("legacy".to_string()),
            "spark.sql.execution.arrow.pyspark.selfDestruct.enabled" => Some("false".to_string()),
            "spark.sql.execution.arrow.pyspark.enabled" => Some("true".to_string()),
            "spark.sql.execution.pandas.inferPandasDictAsMap" => Some("false".to_string()),
            "spark.sql.pyspark.inferNestedDictAsStruct.enabled" => Some("false".to_string()),
            "spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled" => {
                Some("false".to_string())
            }
            "spark.sql.pyspark.legacy.inferMapTypeFromFirstPair.enabled" => {
                Some("false".to_string())
            }
            "spark.sql.execution.arrow.useLargeVarTypes" => Some("false".to_string()),
            "spark.sql.ansi.enabled" => Some(
                state
                    .config()
                    .options()
                    .execution
                    .enable_ansi_mode
                    .to_string(),
            ),
            "spark.sql.legacy.sizeOfNull" => Some(
                self.legacy_size_of_null_config
                    .load(Ordering::Relaxed)
                    .to_string(),
            ),
            "spark.sql.legacy.lpadRpadAlwaysReturnString" => Some(
                self.legacy_lpad_rpad_always_return_string
                    .load(Ordering::Relaxed)
                    .to_string(),
            ),
            "spark.sql.legacy.javaCharsets" => Some(
                self.legacy_java_charsets
                    .load(Ordering::Relaxed)
                    .to_string(),
            ),
            "spark.sql.legacy.codingErrorAction" => Some(
                self.legacy_coding_error_action
                    .load(Ordering::Relaxed)
                    .to_string(),
            ),
            "spark.sql.mapKeyDedupPolicy" => Some(
                match state.config().options().spark.map_key_dedup_policy {
                    datafusion::common::config::MapKeyDedupPolicy::Exception => "EXCEPTION",
                    datafusion::common::config::MapKeyDedupPolicy::LastWin => "LAST_WIN",
                }
                .to_owned(),
            ),
            "spark.sql.session.timeZone" => state
                .config()
                .options()
                .execution
                .time_zone
                .as_ref()
                .map(|timezone| timezone.as_str().to_owned()),
            "spark.sql.avro.datetimeRebaseModeInRead" => self
                .avro_datetime_rebase_mode_in_read
                .read()
                .ok()
                .map(|mode| mode.as_str().to_owned()),
            "spark.sql.timestampNanosTypes.enabled" => Some(
                self.timestamp_nanos_types_enabled
                    .load(Ordering::Relaxed)
                    .to_string(),
            ),
            "spark.sql.timestampType" => Some(if self.timestamp_type_ntz.load(Ordering::Relaxed) {
                "TIMESTAMP_NTZ".to_owned()
            } else {
                "TIMESTAMP_LTZ".to_owned()
            }),
            "spark.sql.parser.escapedStringLiterals" => Some(
                self.escaped_string_literals
                    .load(Ordering::Relaxed)
                    .to_string(),
            ),
            "spark.sql.timeType.enabled" => {
                Some(self.time_type_enabled.load(Ordering::Relaxed).to_string())
            }
            "spark.sql.pivotMaxValues" => {
                Some(self.pivot_max_values.load(Ordering::Relaxed).to_string())
            }
            "spark.sql.parquet.compression.codec" => {
                self.parquet_compression_codec.read().ok().map(|codec| codec.clone())
            }
            "spark.sql.transposeMaxValues" => Some(
                self.transpose_max_values
                    .load(Ordering::Relaxed)
                    .to_string(),
            ),
            "spark.sql.pyspark.worker.logging.enabled" => Some(
                self.python_worker_logging
                    .load(Ordering::Relaxed)
                    .to_string(),
            ),
            _ => None,
        }
    }

    /// Atualiza configurações Spark que o executor nativo implementa.
    pub fn set_spark_config(&self, key: &str, value: &str) -> Result<()> {
        self.set_spark_config_value(key, value)?;
        // Knobs with no engine effect read back as set (`SET k=v`; `SET k`).
        if RETAINED_SPARK_CONFIGS.contains(&key) {
            if let Ok(mut retained) = self.retained_configs.write() {
                retained.insert(key.to_owned(), value.trim().to_owned());
            }
        }
        Ok(())
    }

    fn set_spark_config_value(&self, key: &str, value: &str) -> Result<()> {
        if key.eq_ignore_ascii_case("spark.sql.avro.datetimeRebaseModeInRead") {
            let mode = AvroDatetimeRebaseMode::parse(value)?;
            self.context.deregister_udf("from_avro");
            self.context.register_udf(ScalarUDF::new_from_impl(
                spark_avro::FromAvroFunction::with_default_mode(mode),
            ));
            let mut configured_mode =
                self.avro_datetime_rebase_mode_in_read
                    .write()
                    .map_err(|_| {
                        DataFusionError::Execution("Avro session config lock is poisoned".into())
                    })?;
            *configured_mode = mode;
            return Ok(());
        }
        if key == "spark.sql.streaming.stateStore.providerClass" {
            return Ok(());
        }
        if key == "spark.sql.execution.arrow.maxRecordsPerBatch" {
            // Rows per Arrow batch sent to Python workers; 0 or less: no limit.
            return value.trim().parse::<i32>().map(|_| ()).map_err(|_| {
                DataFusionError::Configuration(format!(
                    "[INVALID_CONF_VALUE.TYPE_MISMATCH] The value '{value}' in the config \"{key}\" is invalid. The config \"{key}\" expects a integer value."
                ))
            });
        }
        if key == "spark.sql.execution.pythonUDF.arrow.enabled"
            || key == "spark.sql.execution.pythonUDTF.arrow.enabled"
        {
            // The Connect server retains the value in its session config
            // map; the engine always supports Arrow-batched Python UDFs.
            return match value.to_ascii_lowercase().as_str() {
                "true" | "false" => Ok(()),
                _ => Err(DataFusionError::Configuration(format!(
                    "Invalid boolean value for {key}: {value}"
                ))),
            };
        }
        // Spark tuning knobs: DataFusion plans its own parallelism and joins,
        // so these are validated and retained but change no result.
        match key {
            "spark.sql.shuffle.partitions" | "spark.default.parallelism" => {
                return match value.trim().parse::<u64>() {
                    Ok(n) if n > 0 => Ok(()),
                    _ => Err(DataFusionError::Configuration(format!(
                        "{key} must be a positive integer, got {value}"
                    ))),
                };
            }
            "spark.sql.adaptive.enabled"
            | "spark.sql.adaptive.coalescePartitions.enabled"
            | "spark.sql.adaptive.skewJoin.enabled" => {
                return match value.to_ascii_lowercase().as_str() {
                    "true" | "false" => Ok(()),
                    _ => Err(DataFusionError::Configuration(format!(
                        "Invalid boolean value for {key}: {value}"
                    ))),
                };
            }
            "spark.sql.autoBroadcastJoinThreshold"
            | "spark.sql.files.maxPartitionBytes"
            | "spark.sql.adaptive.advisoryPartitionSizeInBytes" => return Ok(()),
            _ => {}
        }
        // Known Spark configs with no native engine effect: accept and
        // let the Connect server retain them in its session config map
        // (probed Spark 4.3.0 defaults are served by get_spark_config).
        if matches!(
            key,
            "spark.sql.session.localRelationCacheThreshold"
                | "spark.sql.session.localRelationSizeLimit"
                | "spark.sql.session.localRelationChunkSizeRows"
                | "spark.sql.session.localRelationChunkSizeBytes"
                | "spark.sql.session.localRelationBatchOfChunksSizeBytes"
                | "spark.sql.execution.pandas.convertToArrowArraySafely"
                | "spark.sql.execution.pandas.inferPandasDictAsMap"
                | "spark.sql.pyspark.inferNestedDictAsStruct.enabled"
                | "spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled"
                | "spark.sql.pyspark.legacy.inferMapTypeFromFirstPair.enabled"
                | "spark.sql.execution.arrow.useLargeVarTypes"
        ) {
            return Ok(());
        }
        // File writer knobs the Avro/ORC writers read back (SQLConf checks).
        let invalid = |kind: &str, detail: &str| {
            DataFusionError::Configuration(format!(
                "[INVALID_CONF_VALUE.{kind}] The value '{value}' in the config \"{key}\" is invalid. {detail} SQLSTATE: 22022"
            ))
        };
        let int = || {
            value
                .trim()
                .parse::<i64>()
                .map_err(|_| invalid("TYPE_MISMATCH", "It should be a/an 'int' value."))
        };
        match key {
            "spark.sql.avro.compression.codec" => {
                return match value {
                    "bzip2" | "deflate" | "uncompressed" | "xz" | "snappy" | "zstandard" => Ok(()),
                    _ => Err(invalid(
                        "OUT_OF_RANGE_OF_OPTIONS",
                        "It should be one of 'bzip2, deflate, uncompressed, xz, snappy, zstandard'.",
                    )),
                };
            }
            "spark.sql.avro.deflate.level" => {
                return match int()? {
                    -1 | 1..=9 => Ok(()),
                    _ => Err(invalid(
                        "OUT_OF_RANGE_OF_OPTIONS",
                        "It should be one of '8, 4, 9, 5, 2, 7, -1, 3, 6, 1'.",
                    )),
                };
            }
            "spark.sql.avro.xz.level" => {
                return match int()? {
                    1..=9 => Ok(()),
                    _ => Err(invalid(
                        "REQUIREMENT",
                        "The value must be in the range of from 1 to 9 inclusive.",
                    )),
                };
            }
            "spark.sql.avro.zstandard.level" => return int().map(|_| ()),
            "spark.sql.avro.zstandard.bufferPool.enabled" | "spark.sql.avro.filterPushdown.enabled" => {
                return match value.trim().to_ascii_lowercase().as_str() {
                    "true" | "false" => Ok(()),
                    _ => Err(invalid("TYPE_MISMATCH", "Valid values are 'true' or 'false'.")),
                };
            }
            "spark.sql.parquet.outputTimestampType" => {
                return match value.to_ascii_uppercase().as_str() {
                    "INT96" | "TIMESTAMP_MICROS" | "TIMESTAMP_MILLIS" => Ok(()),
                    _ => Err(invalid(
                        "OUT_OF_RANGE_OF_OPTIONS",
                        "It should be one of 'INT96, TIMESTAMP_MICROS, TIMESTAMP_MILLIS'.",
                    )),
                };
            }
            "spark.sql.avro.datetimeRebaseModeInWrite"
            | "spark.sql.parquet.datetimeRebaseModeInWrite"
            | "spark.sql.parquet.datetimeRebaseModeInRead"
            | "spark.sql.parquet.int96RebaseModeInWrite"
            | "spark.sql.parquet.int96RebaseModeInRead" => {
                return match value.to_ascii_uppercase().as_str() {
                    "EXCEPTION" | "LEGACY" | "CORRECTED" => Ok(()),
                    _ => Err(invalid(
                        "OUT_OF_RANGE_OF_OPTIONS",
                        "It should be one of 'EXCEPTION, LEGACY, CORRECTED'.",
                    )),
                };
            }
            "spark.sql.orc.compression.codec" => {
                return match value.to_ascii_lowercase().as_str() {
                    "brotli" | "uncompressed" | "lz4" | "lzo" | "snappy" | "zlib" | "none" | "zstd" => Ok(()),
                    _ => Err(invalid(
                        "OUT_OF_RANGE_OF_OPTIONS",
                        "It should be one of 'brotli, uncompressed, lz4, lzo, snappy, zlib, none, zstd'.",
                    )),
                };
            }
            _ => {}
        }
        if key == "spark.sql.caseSensitive" {
            let enabled = match value.to_ascii_lowercase().as_str() {
                "true" => true,
                "false" => false,
                _ => {
                    return Err(DataFusionError::Configuration(format!(
                        "Invalid boolean value for {key}: {value}"
                    )));
                }
            };
            self.case_sensitive.store(enabled, Ordering::Relaxed);
            return Ok(());
        }
        if key == "spark.sql.legacy.javaCharsets" || key == "spark.sql.legacy.codingErrorAction" {
            let enabled = match value.to_ascii_lowercase().as_str() {
                "true" => true,
                "false" => false,
                _ => {
                    return Err(DataFusionError::Configuration(format!(
                        "Invalid boolean value for {key}: {value}"
                    )));
                }
            };
            if key == "spark.sql.legacy.javaCharsets" {
                self.legacy_java_charsets.store(enabled, Ordering::Relaxed);
            } else {
                self.legacy_coding_error_action
                    .store(enabled, Ordering::Relaxed);
            }
            register_charset_functions(
                &self.context,
                self.legacy_java_charsets.load(Ordering::Relaxed),
                self.legacy_coding_error_action.load(Ordering::Relaxed),
            );
            return Ok(());
        }
        if key == "spark.sql.legacy.sizeOfNull" {
            let enabled = match value.to_ascii_lowercase().as_str() {
                "true" => true,
                "false" => false,
                _ => {
                    return Err(DataFusionError::Configuration(format!(
                        "Invalid boolean value for {key}: {value}"
                    )));
                }
            };
            self.legacy_size_of_null_config
                .store(enabled, Ordering::Relaxed);
            let state_ref = self.context.state_ref();
            let state = state_ref.read();
            self.legacy_size_of_null.store(
                enabled && !state.config().options().execution.enable_ansi_mode,
                Ordering::Relaxed,
            );
            return Ok(());
        }
        if key == "spark.sql.parser.escapedStringLiterals" {
            let enabled = value.parse::<bool>().map_err(|_| {
                DataFusionError::Configuration(format!("Invalid boolean value for {key}: {value}"))
            })?;
            self.escaped_string_literals.store(enabled, Ordering::Relaxed);
            return Ok(());
        }
        if key == "spark.sql.timeType.enabled" {
            let enabled = value.parse::<bool>().map_err(|_| {
                DataFusionError::Configuration(format!("Invalid boolean value for {key}: {value}"))
            })?;
            self.time_type_enabled.store(enabled, Ordering::Relaxed);
            return Ok(());
        }
        if key == "spark.sql.legacy.lpadRpadAlwaysReturnString" {
            let enabled = match value.to_ascii_lowercase().as_str() {
                "true" => true,
                "false" => false,
                _ => {
                    return Err(DataFusionError::Configuration(format!(
                        "Invalid boolean value for {key}: {value}"
                    )));
                }
            };
            self.legacy_lpad_rpad_always_return_string
                .store(enabled, Ordering::Relaxed);
            register_pad_functions(&self.context, enabled);
            return Ok(());
        }
        if key == "spark.sql.timestampType" {
            let use_ntz = match value.to_ascii_uppercase().as_str() {
                "TIMESTAMP_NTZ" => true,
                "TIMESTAMP_LTZ" => false,
                _ => {
                    return Err(DataFusionError::Configuration(format!(
                        "Invalid value for {key}: {value}; expected TIMESTAMP_LTZ or TIMESTAMP_NTZ"
                    )));
                }
            };
            self.timestamp_type_ntz.store(use_ntz, Ordering::Relaxed);
            let session_timezone = {
                let state_ref = self.context.state_ref();
                let state = state_ref.read();
                state
                    .config()
                    .options()
                    .execution
                    .time_zone
                    .as_ref()
                    .map(|timezone| timezone.as_str().to_owned())
            };
            self.context.deregister_udf("date_trunc");
            self.context.register_udf(date_trunc::udf(
                Arc::clone(&self.timestamp_type_ntz),
                session_timezone,
            ));
            return Ok(());
        }
        if key == "spark.sql.timestampNanosTypes.enabled" {
            let enabled = match value.to_ascii_lowercase().as_str() {
                "true" => true,
                "false" => false,
                _ => {
                    return Err(DataFusionError::Configuration(format!(
                        "Invalid boolean value for {key}: {value}"
                    )));
                }
            };
            self.timestamp_nanos_types_enabled
                .store(enabled, Ordering::Relaxed);
            return Ok(());
        }
        if key == "spark.sql.parquet.compression.codec" {
            const CODECS: &[&str] = &[
                "none", "uncompressed", "snappy", "gzip", "lzo", "brotli", "lz4", "lz4_raw", "zstd",
            ];
            let codec = value.to_ascii_lowercase();
            if !CODECS.contains(&codec.as_str()) {
                return Err(DataFusionError::Configuration(format!(
                    "[INVALID_CONF_VALUE.OUT_OF_RANGE_OF_OPTIONS] The value '{value}' in the config \"{key}\" is invalid. It should be one of brotli, uncompressed, lzo, snappy, lz4_raw, none, zstd, lz4, gzip. SQLSTATE: 22022"
                )));
            }
            if let Ok(mut current) = self.parquet_compression_codec.write() {
                *current = codec;
            }
            return Ok(());
        }
        if key == "spark.sql.pivotMaxValues" {
            let max_values = value
                .parse::<usize>()
                .ok()
                .filter(|value| *value > 0)
                .ok_or_else(|| {
                    DataFusionError::Configuration(format!(
                        "Invalid value for {key}: {value}; expected a positive integer"
                    ))
                })?;
            self.pivot_max_values.store(max_values, Ordering::Relaxed);
            return Ok(());
        }
        if key == "spark.sql.transposeMaxValues" {
            let max_values = value
                .parse::<usize>()
                .ok()
                .filter(|value| *value > 0)
                .ok_or_else(|| {
                    DataFusionError::Configuration(format!(
                        "Invalid value for {key}: {value}; expected a positive integer"
                    ))
                })?;
            self.transpose_max_values
                .store(max_values, Ordering::Relaxed);
            return Ok(());
        }
        if key == "spark.sql.pyspark.worker.logging.enabled" {
            let enabled = value.trim().parse::<bool>().map_err(|_| {
                DataFusionError::Configuration(format!(
                    "[INVALID_CONF_VALUE.TYPE_MISMATCH] The value '{value}' in the config \"{key}\" is invalid. Valid values are 'true' or 'false'. SQLSTATE: 22022"
                ))
            })?;
            self.python_worker_logging.store(enabled, Ordering::Relaxed);
            return Ok(());
        }
        if key == "spark.sql.mapKeyDedupPolicy" {
            let _: datafusion::common::config::MapKeyDedupPolicy = value.parse()?;
            let state_ref = self.context.state_ref();
            let mut state = state_ref.write();
            state
                .config_mut()
                .options_mut()
                .set("datafusion.spark.map_key_dedup_policy", value)?;
            return Ok(());
        }
        let backend_key = match key {
            "spark.sql.ansi.enabled" => "datafusion.execution.enable_ansi_mode",
            "spark.sql.session.timeZone" => "datafusion.execution.time_zone",
            // Name of the cluster jobs this session submits (web UI).
            "ballista.job.name" => "ballista.job.name",
            _ => {
                return Err(DataFusionError::Configuration(format!(
                    "Spark configuration {key} has no native implementation"
                )));
            }
        };
        let state_ref = self.context.state_ref();
        let mut state = state_ref.write();
        state.config_mut().options_mut().set(backend_key, value)?;
        if key == "spark.sql.session.timeZone" {
            // As DataFusion's own `SET`: functions whose return type
            // depends on the time zone are rebuilt for the new one.
            let options = state.config().options().clone();
            let updated: Vec<_> = state
                .scalar_functions()
                .values()
                .filter_map(|udf| udf.inner().with_updated_config(&options))
                .collect();
            for udf in updated {
                state.register_udf(Arc::new(udf))?;
            }
            state.register_udaf(Arc::new(AggregateUDF::new_from_impl(
                spark_time_window::SparkSessionWindowArrayFunction::new(
                    options.execution.time_zone.as_ref().map(|zone| zone.as_str().to_owned()),
                ),
            )))?;
        }
        if key == "spark.sql.ansi.enabled" {
            let ansi_enabled = state.config().options().execution.enable_ansi_mode;
            self.ansi_enabled.store(ansi_enabled, Ordering::Relaxed);
            self.legacy_size_of_null.store(
                self.legacy_size_of_null_config.load(Ordering::Relaxed) && !ansi_enabled,
                Ordering::Relaxed,
            );
        }
        Ok(())
    }

    pub async fn register_parquet(&self, table: &str, path: &str) -> Result<()> {
        self.context
            .register_parquet(table, path, ParquetReadOptions::default())
            .await
    }

    pub async fn read_parquet(&self, path: &str) -> Result<NativeQuery> {
        self.read_parquet_with_schema(path, None).await
    }

    pub async fn read_parquet_with_schema(
        &self,
        path: &str,
        schema: Option<SchemaRef>,
    ) -> Result<NativeQuery> {
        let path = self.listing_path(path).await?;
        let (schema, partitions) = self.hive_partitions(&path, schema).await?;
        let schema = match schema {
            Some(schema) => schema,
            None => {
                let options = ParquetReadOptions::default().table_partition_cols(partitions.clone());
                let frame = self.context.read_parquet(&path, options).await?;
                let schema = frame.schema().as_arrow();
                if schema.fields().iter().all(|f| as_nullable_field(f) == **f) {
                    return Ok(NativeQuery(frame));
                }
                datafusion::arrow::datatypes::Schema::new(
                    schema
                        .fields()
                        .iter()
                        .filter(|f| !partitions.iter().any(|(name, _)| name == f.name()))
                        .cloned()
                        .collect::<Vec<_>>(),
                )
            }
        };
        // Spark reads files as `dataSchema.asNullable`.
        let schema = datafusion::arrow::datatypes::Schema::new(
            schema
                .fields()
                .iter()
                .map(|f| as_nullable_field(f))
                .collect::<Vec<_>>(),
        );
        let options = ParquetReadOptions::default()
            .table_partition_cols(partitions)
            .schema(&schema);
        self.context
            .read_parquet(&path, options)
            .await
            .map(NativeQuery)
    }

    /// Read a Delta Lake table directory (log replay + active parquet files).
    /// Read Delta Change Data Feed rows for a version/timestamp range.
    pub async fn read_delta_cdf(
        &self,
        path: &str,
        options: &spark_delta::DeltaCdfOptions,
    ) -> Result<(SchemaRef, Vec<RecordBatch>, u64)> {
        let root = spark_delta::DeltaRoot::new(&self.context, path)?;
        spark_delta::read_delta_cdf(&self.context, &root, options).await
    }

    /// Spark reads `s3://b/dir` as a directory; DataFusion needs the trailing
    /// slash to list it, so add one when the path names a prefix, not an
    /// object. Local paths are returned unchanged.
    async fn listing_path(&self, path: &str) -> Result<String> {
        if !spark_object_store::is_object_store_path(path) || path.ends_with('/') {
            return Ok(path.to_string());
        }
        let runtime = self.context.runtime_env();
        if spark_object_store::is_object(&runtime, path).await? {
            Ok(path.to_string())
        } else {
            Ok(format!("{path}/"))
        }
    }

    /// Names of the visible subdirectories of a local directory or an object
    /// storage prefix.
    async fn child_dirs(&self, dir: &str) -> Result<Vec<String>> {
        let mut names = if spark_object_store::is_object_store_path(dir) {
            spark_object_store::child_prefixes(&self.context.runtime_env(), dir).await?
        } else {
            match std::fs::read_dir(dir.strip_prefix("file://").unwrap_or(dir)) {
                Ok(entries) => entries
                    .filter_map(|entry| entry.ok())
                    .filter(|entry| entry.path().is_dir())
                    .map(|entry| entry.file_name().to_string_lossy().into_owned())
                    .collect(),
                Err(_) => Vec::new(),
            }
        };
        names.retain(|name| !name.starts_with('_') && !name.starts_with('.'));
        names.sort();
        Ok(names)
    }

    /// Spark partition discovery: `dir/k=v/j=w/file` adds columns `k` and
    /// `j`, typed from their values as Spark infers them (int, bigint,
    /// double, else string) unless the user schema names them. Returns the
    /// file schema without the partition columns, and the partition columns.
    async fn hive_partitions(
        &self,
        path: &str,
        schema: Option<SchemaRef>,
    ) -> Result<(
        Option<datafusion::arrow::datatypes::Schema>,
        Vec<(String, DataType)>,
    )> {
        let mut partitions = Vec::new();
        let mut current = path.trim_end_matches('/').to_string();
        loop {
            let dirs = self.child_dirs(&current).await?;
            let Some(column) = dirs
                .first()
                .and_then(|d| d.split_once('='))
                .map(|(k, _)| k.to_string())
            else {
                break;
            };
            let prefix = format!("{column}=");
            if dirs.iter().any(|d| !d.starts_with(&prefix)) {
                break;
            }
            let values: Vec<&str> = dirs
                .iter()
                .map(|d| &d[prefix.len()..])
                .filter(|v| *v != "__HIVE_DEFAULT_PARTITION__")
                .collect();
            let inferred = if values.iter().all(|v| v.parse::<i32>().is_ok()) {
                DataType::Int32
            } else if values.iter().all(|v| v.parse::<i64>().is_ok()) {
                DataType::Int64
            } else if values.iter().all(|v| v.parse::<f64>().is_ok()) {
                DataType::Float64
            } else {
                DataType::Utf8
            };
            let data_type = schema
                .as_ref()
                .and_then(|s| {
                    s.field_with_name(&column)
                        .ok()
                        .map(|f| f.data_type().clone())
                })
                .unwrap_or(inferred);
            current = format!("{current}/{}", dirs[0]);
            partitions.push((column, data_type));
        }
        let schema = schema.map(|schema| {
            datafusion::arrow::datatypes::Schema::new(
                schema
                    .fields()
                    .iter()
                    .filter(|f| !partitions.iter().any(|(name, _)| name == f.name()))
                    .cloned()
                    .collect::<Vec<_>>(),
            )
        });
        Ok((schema, partitions))
    }

    /// ORC from object storage: one object, or every visible `.orc` object
    /// below a prefix, decoded in memory.
    pub async fn read_orc_remote(
        &self,
        path: &str,
        columns: Option<&[String]>,
    ) -> Result<NativeQuery> {
        let runtime = self.context.runtime_env();
        let mut schema = None;
        let mut all = Vec::new();
        for file in spark_object_store::list_files(&runtime, path).await? {
            if file != path && !file.ends_with(".orc") {
                continue;
            }
            let (store, key) = spark_object_store::resolve(&runtime, &file)?;
            let (file_schema, batches) =
                orc_reader::read_orc_object(store, key, &file, columns).await?;
            schema.get_or_insert(file_schema);
            all.extend(batches);
        }
        let schema =
            schema.ok_or_else(|| DataFusionError::Plan(format!("no ORC files at {path:?}")))?;
        self.read_batches(schema, vec![all])
    }

    /// Text from object storage with the same line splitting and
    /// `wholetext` limits as local text; line mode streams each object.
    pub async fn read_text_remote(&self, path: &str, wholetext: bool) -> Result<NativeQuery> {
        use datafusion::arrow::array::StringArray;
        const MAX_WHOLETEXT_FILE_BYTES: usize = 64 * 1024 * 1024;
        const MAX_WHOLETEXT_TOTAL_BYTES: usize = 256 * 1024 * 1024;
        const MAX_WHOLETEXT_FILES: usize = 10_000;
        let runtime = self.context.runtime_env();
        let files = spark_object_store::list_files(&runtime, path).await?;
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new("value", DataType::Utf8, false),
        ]));
        if !wholetext {
            // One streamed partition per object: lines arrive in batches and
            // no object is held whole in memory.
            let partitions = files
                .iter()
                .map(|file| {
                    spark_object_store::TextLines::new(&runtime, file, schema.clone()).map(
                        |lines| {
                            Arc::new(lines)
                                as Arc<dyn datafusion::physical_plan::streaming::PartitionStream>
                        },
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            let table =
                datafusion::catalog::streaming::StreamingTable::try_new(schema, partitions)?;
            return self.context.read_table(Arc::new(table)).map(NativeQuery);
        }
        if files.len() > MAX_WHOLETEXT_FILES {
            return Err(DataFusionError::Execution(format!(
                "text wholetext mode supports at most {MAX_WHOLETEXT_FILES} files"
            )));
        }
        let mut lines = Vec::<String>::new();
        let mut total = 0_usize;
        for file in files {
            // Size checked before download against what is left of the
            // per-file/total budget.
            let max = MAX_WHOLETEXT_FILE_BYTES.min(MAX_WHOLETEXT_TOTAL_BYTES.saturating_sub(total))
                as u64;
            let bytes = spark_object_store::get_bytes(&runtime, &file, max).await?;
            total += bytes.len();
            lines.push(String::from_utf8(bytes.to_vec()).map_err(|error| {
                DataFusionError::Execution(format!(
                    "text path {file:?} is not valid UTF-8: {error}"
                ))
            })?);
        }
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(lines))])?;
        self.read_batches(schema, vec![vec![batch]])
    }

    /// Visible objects at or below an object-storage `path`, with size and
    /// last-modified time (µs since the epoch).
    pub async fn object_store_files(&self, path: &str) -> Result<Vec<(String, u64, i64)>> {
        spark_object_store::list_file_metas(&self.context.runtime_env(), path).await
    }

    /// Visible data files at or below `path` (local directory or object
    /// storage prefix), recursively; `path` itself when it is a file.
    pub async fn list_files(&self, path: &str) -> Result<Vec<String>> {
        if spark_object_store::is_object_store_path(path) {
            return spark_object_store::list_files(&self.context.runtime_env(), path).await;
        }
        fn walk(dir: &std::path::Path, out: &mut Vec<String>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if name.starts_with('.') || name.starts_with('_') {
                    continue;
                }
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, out);
                } else {
                    out.push(path.to_string_lossy().into_owned());
                }
            }
        }
        let local = std::path::Path::new(path.strip_prefix("file://").unwrap_or(path));
        let mut files = Vec::new();
        if local.is_file() {
            files.push(local.to_string_lossy().into_owned());
        } else {
            walk(local, &mut files);
        }
        files.sort();
        Ok(files)
    }

    /// Whether any object exists at or below an object storage path.
    pub async fn object_store_exists(&self, path: &str) -> Result<bool> {
        spark_object_store::exists(&self.context.runtime_env(), path).await
    }

    /// Delete everything at or below an object storage path (overwrite).
    pub async fn object_store_delete(&self, path: &str) -> Result<()> {
        spark_object_store::delete_all(&self.context.runtime_env(), path).await
    }

    /// Write one object (object stores replace an object atomically).
    pub async fn object_store_put(&self, path: &str, bytes: Vec<u8>) -> Result<()> {
        spark_object_store::put(&self.context.runtime_env(), path, bytes).await
    }

    /// Register an object store for this session (primarily useful for
    /// embedded stores and deterministic tests).
    pub fn register_object_store(
        &self,
        url: &str,
        store: Arc<dyn object_store::ObjectStore>,
    ) -> Result<()> {
        let url = url::Url::parse(url)
            .map_err(|error| DataFusionError::Plan(format!("invalid object-store URL: {error}")))?;
        self.context.register_object_store(&url, store);
        Ok(())
    }

    /// One object's bytes, `None` when it does not exist.
    pub async fn object_store_get(&self, path: &str, max_bytes: u64) -> Result<Option<Vec<u8>>> {
        let runtime = self.context.runtime_env();
        if !spark_object_store::is_object(&runtime, path).await? {
            return Ok(None);
        }
        Ok(Some(spark_object_store::get_bytes(&runtime, path, max_bytes).await?.to_vec()))
    }

    /// Whether `path` (local or object storage) holds a Delta `_delta_log`.
    pub async fn is_delta_table(&self, path: &str) -> Result<bool> {
        spark_delta::DeltaRoot::new(&self.context, path)?
            .is_delta_table()
            .await
    }

    pub async fn read_delta(&self, path: &str) -> Result<NativeQuery> {
        let root = spark_delta::DeltaRoot::new(&self.context, path)?;
        let (schema, batches) = spark_delta::read_delta_table(&self.context, &root).await?;
        self.read_batches(schema, vec![batches])
    }

    /// Append to or overwrite a Delta Lake table directory.
    pub async fn write_delta_batches(
        &self,
        path: &str,
        batches: &[RecordBatch],
        partition_columns: &[String],
        clustering_columns: &[String],
        overwrite: bool,
    ) -> Result<()> {
        let sorted = sort_batches_by_clustering(batches, clustering_columns)?;
        spark_delta::write_delta_table(
            &self.context,
            &spark_delta::DeltaRoot::new(&self.context, path)?,
            &sorted,
            partition_columns,
            clustering_columns,
            overwrite,
        )
        .await
    }

    /// Append to or overwrite an Iceberg table directory.
    pub async fn write_iceberg_batches(
        &self,
        path: &str,
        batches: &[RecordBatch],
        partition_columns: &[String],
        clustering_columns: &[String],
        overwrite: bool,
    ) -> Result<()> {
        let sorted = sort_batches_by_clustering(batches, clustering_columns)?;
        spark_iceberg::write_iceberg_table(
            &self.context,
            &spark_delta::DeltaRoot::new(&self.context, path)?,
            &sorted,
            partition_columns,
            clustering_columns,
            overwrite,
        )
        .await
    }

    /// Read an AI-Lake file (Parquet data + embedded HNSW index section).
    pub async fn read_ailake(&self, path: &str) -> Result<NativeQuery> {
        let (schema, batches) =
            spark_ailake::read_ailake_batches(std::path::Path::new(path)).await?;
        self.read_batches(schema, vec![batches])
    }

    /// Read an Iceberg table directory (Hadoop-style layout).
    pub async fn read_iceberg(&self, path: &str) -> Result<NativeQuery> {
        let (schema, batches) = spark_iceberg::read_iceberg_table(
            &self.context,
            &spark_delta::DeltaRoot::new(&self.context, path)?,
        )
        .await?;
        self.read_batches(schema, vec![batches])
    }

    /// Registra um lote Arrow produzido por código Rust como tabela temporária.
    /// Nenhum arquivo intermediário ou runtime JVM é necessário.
    pub fn register_batch(&self, table: &str, batch: RecordBatch) -> Result<()> {
        self.context.register_batch(table, batch).map(|_| ())
    }

    /// Register (or replace) any table provider under `table`.
    pub fn register_table(
        &self,
        table: &str,
        provider: Arc<dyn datafusion::catalog::TableProvider>,
    ) -> Result<()> {
        let _ = self.context.deregister_table(table)?;
        self.context.register_table(table, provider).map(|_| ())
    }

    /// Attach a catalog (e.g. Unity Catalog) addressable as `name.schema.table`.
    pub fn catalog(&self, name: &str) -> Option<Arc<dyn datafusion::catalog::CatalogProvider>> {
        self.context.catalog(name)
    }

    pub fn register_catalog(
        &self,
        name: &str,
        catalog: Arc<dyn datafusion::catalog::CatalogProvider>,
    ) {
        self.context.register_catalog(name, catalog);
    }

    /// Register (or replace) a scalar UDF by name in this session, used
    /// for named Python UDFs registered through Spark Connect.
    pub fn register_scalar_udf(&self, udf: datafusion::logical_expr::ScalarUDF) -> Result<()> {
        self.context.deregister_udf(udf.name());
        self.context.register_udf(udf);
        Ok(())
    }

    /// Register (or replace) an aggregate UDF by name in this session,
    /// used for Java aggregate UDFs registered through Spark Connect.
    pub fn register_aggregate_udf(
        &self,
        udf: datafusion::logical_expr::AggregateUDF,
    ) -> Result<()> {
        self.context.deregister_udf(udf.name());
        self.context.register_udaf(udf);
        Ok(())
    }

    /// Removes an aggregate function (and its aliases) registered by name.
    pub fn deregister_aggregate_udf(&self, name: &str) {
        self.context.deregister_udaf(name);
    }

    /// The aggregate function registered under `name` (or an alias).
    pub fn aggregate_udf(&self, name: &str) -> Option<Arc<datafusion::logical_expr::AggregateUDF>> {
        self.context.state().aggregate_functions().get(name).cloned()
    }

    /// Spark's `range`, generated lazily per partition while scanning.
    pub fn range(&self, start: i64, end: i64, step: i64, partitions: usize) -> Result<NativeQuery> {
        let range = spark_range::SparkRange::new(start, end, step, partitions)?;
        self.read_table_provider(Arc::new(spark_range::SparkRangeTable(range)))
    }

    /// Cria um DataFrame lazy diretamente de um lote Arrow.
    pub fn read_batch(&self, batch: RecordBatch) -> Result<NativeQuery> {
        self.context.read_batch(batch).map(NativeQuery)
    }

    /// Cria um DataFrame de múltiplas partições Arrow sem arquivos temporários.
    pub fn read_batches(
        &self,
        schema: SchemaRef,
        partitions: Vec<Vec<RecordBatch>>,
    ) -> Result<NativeQuery> {
        let table = Arc::new(MemTable::try_new(schema, partitions)?);
        self.context.read_table(table).map(NativeQuery)
    }

    /// Client-sent rows (a Connect `LocalRelation`), scanned in Spark's
    /// `LocalTableScan` partitions (see [`spark_local_scan`]).
    pub fn read_local_relation(&self, schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<NativeQuery> {
        let table = Arc::new(spark_local_scan::SparkLocalTable(MemTable::try_new(schema, vec![batches])?));
        self.context.read_table(table).map(NativeQuery)
    }

    /// Read an application table provider without registering a catalog name.
    pub fn read_table_provider(
        &self,
        provider: Arc<dyn datafusion::catalog::TableProvider>,
    ) -> Result<NativeQuery> {
        self.context.read_table(provider).map(NativeQuery)
    }

    /// Converte cada partição de um RDD em lotes Arrow e cria um DataFrame
    /// nativo, preservando as fronteiras entre partições. A conversão é eager
    /// no executor local e recebe schema/encoder explícitos, sem inferência
    /// dinâmica de tipos nem runtime JVM.
    pub fn read_rdd<T, F>(
        &self,
        rdd: &Rdd<T>,
        schema: SchemaRef,
        encode_partition: F,
    ) -> Result<NativeQuery>
    where
        T: Clone + Send + Sync + 'static,
        F: Fn(Vec<T>) -> Result<Vec<RecordBatch>>,
    {
        let rows = rdd
            .collect_partitions()
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;
        let partitions = rows
            .into_iter()
            .map(encode_partition)
            .collect::<Result<Vec<_>>>()?;
        self.read_batches(schema, partitions)
    }

    /// Infere um schema Arrow para valores escalares e tuplas Rust primitivas,
    /// mantendo uma partição Arrow por partição RDD. Campos podem ser nomeados
    /// explicitamente; sem nomes, escalares usam `value` e tuplas usam `_1`…`_4`.
    pub fn read_rdd_inferred<T>(
        &self,
        rdd: &Rdd<T>,
        field_names: Option<&[&str]>,
    ) -> Result<NativeQuery>
    where
        T: NativeArrowRow,
    {
        let field_types = T::field_types();
        let names = match field_names {
            Some(names) if names.len() == field_types.len() => {
                names.iter().map(|name| (*name).to_owned()).collect()
            }
            Some(names) => {
                return Err(DataFusionError::Plan(format!(
                    "RDD schema has {} fields but {} names were provided",
                    field_types.len(),
                    names.len()
                )));
            }
            None => T::default_field_names(),
        };
        let fields = field_types
            .iter()
            .zip(names)
            .map(|((data_type, nullable), name)| {
                datafusion::arrow::datatypes::Field::new(name, data_type.clone(), *nullable)
            })
            .collect::<Vec<_>>();
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(fields));
        let rows = rdd
            .collect_partitions()
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;
        let partitions = rows
            .into_iter()
            .map(|partition| {
                let values = partition
                    .iter()
                    .map(NativeArrowRow::to_arrow_values)
                    .collect::<Result<Vec<_>>>()?;
                let columns = field_types
                    .iter()
                    .enumerate()
                    .map(|(index, (data_type, _))| {
                        if values.is_empty() {
                            Ok(datafusion::arrow::array::new_empty_array(data_type))
                        } else {
                            datafusion::common::ScalarValue::iter_to_array(
                                values.iter().map(|row| row[index].clone()),
                            )
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(vec![RecordBatch::try_new(Arc::clone(&schema), columns)?])
            })
            .collect::<Result<Vec<_>>>()?;
        self.read_batches(schema, partitions)
    }

    /// Cria ou substitui uma tabela temporária em memória a partir de lotes
    /// Arrow, ou acrescenta lotes se o schema existente for exatamente igual.
    /// O limite mantém as gravações de Connect locais dentro de um orçamento
    /// explícito de memória.
    pub async fn write_table_batches(
        &self,
        table: &str,
        schema: SchemaRef,
        partitions: Vec<Vec<RecordBatch>>,
        mode: NativeBatchWriteMode,
    ) -> Result<()> {
        const MAX_TABLE_ROWS: usize = 1_000_000;
        const MAX_TABLE_ARROW_BYTES: usize = 128 * 1024 * 1024;
        const MAX_TABLE_BATCHES: usize = 1_000_000;

        fn check_batches(
            partitions: &[Vec<RecordBatch>],
            expected_schema: &datafusion::arrow::datatypes::Schema,
            rows: &mut usize,
            bytes: &mut usize,
            batch_count: &mut usize,
        ) -> Result<()> {
            for partition in partitions {
                for batch in partition {
                    if batch.schema().as_ref() != expected_schema {
                        return Err(DataFusionError::Plan(
                            "in-memory table write batches do not match the declared schema".into(),
                        ));
                    }
                    *rows = (*rows).checked_add(batch.num_rows()).ok_or_else(|| {
                        DataFusionError::Execution("in-memory table row count overflow".into())
                    })?;
                    *bytes = (*bytes)
                        .checked_add(batch.get_array_memory_size())
                        .ok_or_else(|| {
                            DataFusionError::Execution("in-memory table byte count overflow".into())
                        })?;
                    *batch_count = (*batch_count).checked_add(1).ok_or_else(|| {
                        DataFusionError::Execution("in-memory table batch count overflow".into())
                    })?;
                    if *rows > MAX_TABLE_ROWS
                        || *bytes > MAX_TABLE_ARROW_BYTES
                        || *batch_count > MAX_TABLE_BATCHES
                    {
                        return Err(DataFusionError::Execution(format!(
                            "in-memory table writes support at most {MAX_TABLE_ROWS} rows, {MAX_TABLE_ARROW_BYTES} Arrow bytes, or {MAX_TABLE_BATCHES} batches"
                        )));
                    }
                }
            }
            Ok(())
        }

        let exists = self.context.table_exist(table)?;
        match (mode, exists) {
            (NativeBatchWriteMode::Create, true) => {
                return Err(DataFusionError::Plan(format!(
                    "in-memory table {table:?} already exists"
                )));
            }
            (NativeBatchWriteMode::Overwrite | NativeBatchWriteMode::Append, false) => {
                return Err(DataFusionError::Plan(format!(
                    "in-memory table {table:?} does not exist"
                )));
            }
            _ => {}
        }

        let mut rows = 0;
        let mut bytes = 0;
        let mut batch_count = 0;
        check_batches(
            &partitions,
            schema.as_ref(),
            &mut rows,
            &mut bytes,
            &mut batch_count,
        )?;

        let mut output_partitions = if mode == NativeBatchWriteMode::Append {
            let provider = self.context.table_provider(table).await?;
            if provider.schema().as_ref() != schema.as_ref() {
                return Err(DataFusionError::Plan(format!(
                    "cannot append to in-memory table {table:?}: input schema differs from the existing table schema"
                )));
            }
            let mut existing = self
                .context
                .table(table)
                .await?
                .collect_partitioned()
                .await?;
            check_batches(
                &existing,
                schema.as_ref(),
                &mut rows,
                &mut bytes,
                &mut batch_count,
            )?;
            existing.extend(partitions);
            existing
        } else {
            partitions
        };
        if output_partitions.is_empty() {
            output_partitions.push(Vec::new());
        }
        let provider = Arc::new(MemTable::try_new(schema, output_partitions)?);
        if exists {
            self.context.deregister_table(table)?;
        }
        self.context.register_table(table, provider)?;
        Ok(())
    }

    /// Registra lotes Arrow particionados no catálogo temporário da sessão.
    pub fn deregister_table(&self, table: &str) -> Result<()> {
        self.context.deregister_table(table)?;
        Ok(())
    }

    pub fn register_batches(
        &self,
        table: &str,
        schema: SchemaRef,
        partitions: Vec<Vec<RecordBatch>>,
    ) -> Result<()> {
        let provider = Arc::new(MemTable::try_new(schema, partitions)?);
        self.context.register_table(table, provider).map(|_| ())
    }

    /// Registra uma view temporária cujo provider conserva o plano lógico e o
    /// executa sob demanda, sem materializar o resultado na criação.
    /// A temporary view over a plan registered for a Connect subquery.
    pub fn register_plan_view(
        &self,
        table: &str,
        plan: datafusion::logical_expr::LogicalPlan,
    ) -> Result<()> {
        let provider = Arc::new(datafusion::datasource::ViewTable::new(plan, None));
        self.context.deregister_table(table)?;
        self.context.register_table(table, provider).map(|_| ())
    }

    pub fn register_view(&self, table: &str, query: &NativeQuery, replace: bool) -> Result<()> {
        let provider = Arc::new(datafusion::datasource::ViewTable::new(
            query.0.logical_plan().clone(),
            None,
        ));
        if replace {
            self.context.deregister_table(table)?;
        }
        self.context.register_table(table, provider).map(|_| ())
    }

    pub async fn register_csv(&self, table: &str, path: &str) -> Result<()> {
        self.context
            .register_csv(table, path, CsvReadOptions::new())
            .await
    }

    pub async fn read_csv(&self, path: &str) -> Result<NativeQuery> {
        self.context
            .read_csv(&self.listing_path(path).await?, CsvReadOptions::new())
            .await
            .map(NativeQuery)
    }

    /// Lê um arquivo ORC local sem JVM usando `orc-rust` e registra os lotes
    /// sob demanda no DataFrame. A conversão Arrow 59→60 ocorre por lote.
    pub fn read_orc(&self, path: &str) -> Result<NativeQuery> {
        self.read_orc_with_columns(path, None)
    }

    /// Lê ORC e aplica projeção de colunas no decoder do ORC antes da conversão.
    pub fn read_orc_with_columns(
        &self,
        path: &str,
        columns: Option<&[String]>,
    ) -> Result<NativeQuery> {
        let dir = std::path::Path::new(path);
        if !dir.is_dir() {
            let (schema, batches) = orc_reader::read_orc_batches(path, columns)?;
            return self.read_batches(schema, vec![batches]);
        }
        // A directory, as Spark writes it: read every visible ORC file.
        let mut files: Vec<std::path::PathBuf> = std::fs::read_dir(dir)
            .map_err(|e| {
                DataFusionError::Execution(format!("cannot list ORC directory {path:?}: {e}"))
            })?
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|file| {
                file.is_file()
                    && file
                        .file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|name| {
                            !name.starts_with('_')
                                && !name.starts_with('.')
                                && name.ends_with(".orc")
                        })
            })
            .collect();
        files.sort();
        let mut schema = None;
        let mut all = Vec::new();
        for file in &files {
            let (file_schema, batches) =
                orc_reader::read_orc_batches(&file.to_string_lossy(), columns)?;
            schema.get_or_insert(file_schema);
            all.extend(batches);
        }
        let schema = schema
            .ok_or_else(|| DataFusionError::Plan(format!("no ORC files in directory {path:?}")))?;
        // Files differ in nullability (a file without nulls has no PRESENT
        // stream): read them all as nullable, as Spark does.
        let schema: SchemaRef = Arc::new(datafusion::arrow::datatypes::Schema::new(
            schema
                .fields()
                .iter()
                .map(|field| field.as_ref().clone().with_nullable(true))
                .collect::<Vec<_>>(),
        ));
        let all = all
            .into_iter()
            .map(|batch| RecordBatch::try_new(Arc::clone(&schema), batch.columns().to_vec()))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        self.read_batches(schema, vec![all])
    }

    /// Lê CSV com opções que o Spark Connect envia na relação `DataSource`.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_csv_with_settings(
        &self,
        path: &str,
        schema: Option<SchemaRef>,
        has_header: bool,
        delimiter: u8,
        quote: u8,
        escape: Option<u8>,
        comment: Option<u8>,
        terminator: Option<u8>,
        multiline: bool,
        infer_schema: bool,
        null_regex: Option<String>,
    ) -> Result<NativeQuery> {
        self.read_csv_files_with_settings(
            path,
            None,
            schema,
            has_header,
            delimiter,
            quote,
            escape,
            comment,
            terminator,
            multiline,
            infer_schema,
            null_regex,
        )
        .await
    }

    /// When a text read holds files in a Hadoop codec DataFusion cannot read
    /// (`.deflate`, `.lz4`, `.snappy`), a temporary copy of its files with
    /// those decompressed (same layout, codec suffix dropped). The caller
    /// reads the copy; dropping the guard removes it.
    /// ponytail: whole copy on local disk, at most 4 GiB in all.
    /// `standard` adds gzip and bzip2 (for the `text` reader).
    pub async fn decompress_hadoop_input(
        &self,
        path: &str,
        standard: bool,
    ) -> Result<Option<tempfile::TempDir>> {
        const MAX_TOTAL_BYTES: usize = 4 * 1024 * 1024 * 1024;
        let remote = spark_object_store::is_object_store_path(path);
        let runtime = self.context.runtime_env();
        let root = path.strip_prefix("file://").unwrap_or(path).trim_end_matches('/').to_owned();
        let files: Vec<String> = if remote {
            spark_object_store::list_files(&runtime, path).await?
        } else {
            let local = std::path::Path::new(&root);
            if local.is_file() {
                vec![root.clone()]
            } else {
                spark_input_files(local).into_iter().map(|p| p.display().to_string()).collect()
            }
        };
        if !files.iter().any(|file| hadoop_codec::Codec::of_path(file, standard).is_some()) {
            return Ok(None);
        }
        let io = |error: std::io::Error| DataFusionError::Execution(format!("{path}: {error}"));
        // Private (0700) and removed on drop, also on error or cancellation.
        let guard = tempfile::Builder::new().prefix("spark-rust-codec-").tempdir().map_err(io)?;
        let copy = guard.path().to_path_buf();
        let mut budget = MAX_TOTAL_BYTES;
        let too_big = || {
            DataFusionError::Execution(format!(
                "{path}: decompressed input over {MAX_TOTAL_BYTES} bytes"
            ))
        };
        let result = async {
            for file in &files {
                let relative = file
                    .strip_prefix(&root)
                    .map(|rest| rest.trim_start_matches('/'))
                    .filter(|rest| !rest.is_empty())
                    .unwrap_or_else(|| file.rsplit('/').next().unwrap_or(file));
                if relative.split('/').any(|part| part == "..") {
                    continue;
                }
                let data = if remote {
                    spark_object_store::get_bytes(&runtime, file, budget as u64).await?.to_vec()
                } else {
                    if std::fs::metadata(file).map_err(io)?.len() > budget as u64 {
                        return Err(too_big());
                    }
                    std::fs::read(file).map_err(io)?
                };
                let (relative, data) = match hadoop_codec::Codec::of_path(file, standard) {
                    Some(codec) => (
                        &relative[..relative.len() - codec.suffix().len()],
                        codec.decompress(&data, budget).map_err(io)?,
                    ),
                    None => (relative, data),
                };
                budget = budget.checked_sub(data.len()).ok_or_else(too_big)?;
                let target = copy.join(relative);
                if let Some(parent) = target.parent() {
                    std::fs::create_dir_all(parent).map_err(io)?;
                }
                std::fs::write(target, data).map_err(io)?;
            }
            Ok(())
        }
        .await;
        result.map(|()| Some(guard))
    }

    /// Codec of the text files of a read (by the first data file's suffix)
    /// and the file extension to list them with.
    /// ponytail: one codec per read; Spark picks it per file.
    async fn text_read_codec(
        &self,
        path: &str,
        files: Option<&[String]>,
        extension: &str,
    ) -> Result<
        Option<(datafusion::datasource::file_format::file_compression_type::FileCompressionType, String)>,
    > {
        let first = match files {
            Some(files) => files.first().cloned(),
            None if spark_object_store::is_object_store_path(path) => {
                let runtime = self.context.runtime_env();
                spark_object_store::list_files(&runtime, path).await?.into_iter().min()
            }
            None => {
                let local = std::path::Path::new(path.strip_prefix("file://").unwrap_or(path));
                if local.is_file() {
                    Some(local.display().to_string())
                } else {
                    spark_input_files(local).into_iter().min().map(|p| p.display().to_string())
                }
            }
        };
        Ok(first.as_deref().and_then(text_compression_of).map(|codec| {
            let suffix = first.as_deref().and_then(|f| f.rsplit_once('.')).map_or("", |(_, s)| s);
            let extension = if files.is_some() { String::new() } else { format!("{extension}.{suffix}") };
            (codec, extension)
        }))
    }

    /// `read_csv_with_settings` over the given `files` (any extension, no
    /// partition discovery) when set, else over `path`.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_csv_files_with_settings(
        &self,
        path: &str,
        files: Option<Vec<String>>,
        schema: Option<SchemaRef>,
        has_header: bool,
        delimiter: u8,
        quote: u8,
        escape: Option<u8>,
        comment: Option<u8>,
        terminator: Option<u8>,
        multiline: bool,
        infer_schema: bool,
        null_regex: Option<String>,
    ) -> Result<NativeQuery> {
        let path = self.listing_path(path).await?;
        let user_schema = schema.is_some();
        let (schema, partitions) = if files.is_some() {
            (schema.map(|s| s.as_ref().clone()), Vec::new())
        } else {
            self.hive_partitions(&path, schema).await?
        };
        let partition_names: Vec<String> = partitions.iter().map(|(n, _)| n.clone()).collect();
        let mut options = CsvReadOptions::new()
            .table_partition_cols(partitions)
            .has_header(has_header)
            .delimiter(delimiter)
            .quote(quote)
            .terminator(terminator)
            .newlines_in_values(multiline)
            .schema_infer_max_records(if infer_schema { usize::MAX } else { 0 })
            .null_regex(null_regex);
        if let Some(escape) = escape {
            options = options.escape(escape);
        }
        if let Some(comment) = comment {
            options = options.comment(comment);
        }
        let narrow_integers = infer_schema && schema.is_none();
        if let Some(schema) = schema.as_ref() {
            options = options.schema(schema);
        }
        let codec = self.text_read_codec(&path, files.as_deref(), ".csv").await?;
        if let Some((codec, extension)) = &codec {
            options = options.file_compression_type(*codec);
            if files.is_none() {
                options = options.file_extension(extension);
            }
        }
        let mut frame = match files {
            Some(files) => self.context.read_csv(files, options.file_extension("")).await?,
            None => self.context.read_csv(&path, options).await?,
        };
        if !has_header && !user_schema {
            // Spark names headerless columns `_c0`, `_c1`, ...
            let renames: Vec<(String, String)> = frame
                .schema()
                .fields()
                .iter()
                .filter(|f| !partition_names.contains(f.name()))
                .filter_map(|f| {
                    let index = f.name().strip_prefix("column_")?.parse::<usize>().ok()?;
                    Some((f.name().clone(), format!("_c{}", index - 1)))
                })
                .collect();
            for (from, to) in renames {
                frame = frame.with_column_renamed(&from, &to)?;
            }
        }
        if !narrow_integers {
            return Ok(NativeQuery(frame));
        }
        // Spark infers INT for integral columns whose values fit, BIGINT
        // otherwise; DataFusion always infers Int64. One extra pass over
        // the integral columns decides.
        let integral: Vec<String> = frame
            .schema()
            .fields()
            .iter()
            .filter(|f| f.data_type() == &DataType::Int64)
            .map(|f| f.name().clone())
            .collect();
        if integral.is_empty() {
            return Ok(NativeQuery(frame));
        }
        let column = |name: &str| Expr::Column(datafusion::common::Column::from_name(name));
        let bounds = frame
            .clone()
            .aggregate(
                vec![],
                integral
                    .iter()
                    .flat_map(|name| {
                        [
                            datafusion::functions_aggregate::expr_fn::min(column(name)),
                            datafusion::functions_aggregate::expr_fn::max(column(name)),
                        ]
                    })
                    .collect(),
            )?
            .collect()
            .await?;
        let Some(row) = bounds.first().filter(|b| b.num_rows() == 1) else {
            return Ok(NativeQuery(frame));
        };
        let mut narrow = std::collections::HashSet::new();
        for (index, name) in integral.iter().enumerate() {
            let value = |i: usize| {
                row.column(i)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                    .filter(|a| !datafusion::arrow::array::Array::is_null(*a, 0))
                    .map(|a| a.value(0))
            };
            if let (Some(low), Some(high)) = (value(2 * index), value(2 * index + 1)) {
                if low >= i64::from(i32::MIN) && high <= i64::from(i32::MAX) {
                    narrow.insert(name.clone());
                }
            }
        }
        let exprs: Vec<Expr> = frame
            .schema()
            .fields()
            .iter()
            .map(|f| {
                let expr = column(f.name());
                if narrow.contains(f.name()) {
                    expr.cast_to(&DataType::Int32, frame.schema())
                        .map(|e| e.alias(f.name()))
                } else {
                    Ok(expr)
                }
            })
            .collect::<Result<_>>()?;
        frame.select(exprs).map(NativeQuery)
    }

    pub async fn register_json(&self, table: &str, path: &str) -> Result<()> {
        self.context
            .register_json(table, path, JsonReadOptions::default())
            .await
    }

    pub async fn read_json(&self, path: &str) -> Result<NativeQuery> {
        self.context
            .read_json(&self.listing_path(path).await?, JsonReadOptions::default())
            .await
            .map(NativeQuery)
    }

    /// Lê JSON com schema declarado e modo JSON multilinha do Spark.
    pub async fn read_json_with_settings(
        &self,
        path: &str,
        schema: Option<SchemaRef>,
        multiline: bool,
        infer_schema: bool,
    ) -> Result<NativeQuery> {
        let path = self.listing_path(path).await?;
        let (schema, partitions) = self.hive_partitions(&path, schema).await?;
        let partition_names: Vec<String> = partitions.iter().map(|(n, _)| n.clone()).collect();
        let inferred = schema.is_none();
        let mut options = JsonReadOptions::default()
            .table_partition_cols(partitions)
            .newline_delimited(!multiline)
            .schema_infer_max_records(if infer_schema { usize::MAX } else { 0 });
        if let Some(schema) = schema.as_ref() {
            options = options.schema(schema);
        }
        let codec = self.text_read_codec(&path, None, ".json").await?;
        if let Some((codec, extension)) = &codec {
            options = options.file_compression_type(*codec).file_extension(extension);
        }
        let frame = self.context.read_json(&path, options).await?;
        if !inferred {
            return Ok(NativeQuery(frame));
        }
        // Spark's JSON inference orders fields by name (partition columns
        // stay last). ponytail: top level only; nested structs keep file order.
        let mut names: Vec<String> = frame
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .filter(|n| !partition_names.contains(n))
            .collect();
        names.sort();
        names.extend(partition_names);
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        frame.select_columns(&names).map(NativeQuery)
    }

    /// Lê arquivos UTF-8 locais como uma linha por registro, no formato
    /// padrão do Spark `text` (`value: STRING`, `wholetext=false`). Um diretório
    /// inclui recursivamente os arquivos regulares visíveis abaixo dele.
    pub fn read_text(&self, path: &str) -> Result<NativeQuery> {
        self.read_text_with_wholetext(path, false)
    }

    /// Lê arquivos UTF-8 locais no formato Spark `text`, opcionalmente emitindo
    /// uma linha por arquivo (`wholetext=true`). O modo wholetext tem limites
    /// explícitos para caber em sessões locais de notebook.
    pub fn read_text_with_wholetext(&self, path: &str, wholetext: bool) -> Result<NativeQuery> {
        use datafusion::arrow::array::StringArray;
        use std::path::PathBuf;

        const MAX_WHOLETEXT_FILE_BYTES: u64 = 64 * 1024 * 1024;
        const MAX_WHOLETEXT_TOTAL_BYTES: u64 = 256 * 1024 * 1024;
        const MAX_WHOLETEXT_FILES: usize = 10_000;

        let local_path = path.strip_prefix("file://").unwrap_or(path);
        if local_path.is_empty() || local_path.contains("://") {
            return Err(DataFusionError::Plan(format!(
                "native text reader supports local filesystem paths, got {path:?}"
            )));
        }
        let metadata = std::fs::metadata(local_path).map_err(|error| {
            DataFusionError::Execution(format!("could not inspect text path {path:?}: {error}"))
        })?;
        let paths = if metadata.is_file() {
            vec![PathBuf::from(local_path)]
        } else if metadata.is_dir() {
            let mut pending = vec![PathBuf::from(local_path)];
            let mut paths = Vec::new();
            while let Some(directory) = pending.pop() {
                let entries = std::fs::read_dir(&directory).map_err(|error| {
                    DataFusionError::Execution(format!(
                        "could not list text directory {:?}: {error}",
                        directory
                    ))
                })?;
                for entry in entries {
                    let entry = entry.map_err(|error| {
                        DataFusionError::Execution(format!(
                            "could not inspect text directory entry: {error}"
                        ))
                    })?;
                    let entry_path = entry.path();
                    let visible = entry
                        .file_name()
                        .to_str()
                        .is_some_and(|name| !name.starts_with('.') && !name.starts_with('_'));
                    if !visible {
                        continue;
                    }
                    let file_type = entry.file_type().map_err(|error| {
                        DataFusionError::Execution(format!(
                            "could not inspect text path {:?}: {error}",
                            entry_path
                        ))
                    })?;
                    if file_type.is_dir() {
                        pending.push(entry_path);
                        if wholetext && pending.len() + paths.len() > MAX_WHOLETEXT_FILES {
                            return Err(DataFusionError::Execution(format!(
                                "text wholetext mode supports at most {MAX_WHOLETEXT_FILES} files"
                            )));
                        }
                    } else if file_type.is_file() {
                        paths.push(entry_path);
                        if wholetext && paths.len() > MAX_WHOLETEXT_FILES {
                            return Err(DataFusionError::Execution(format!(
                                "text wholetext mode supports at most {MAX_WHOLETEXT_FILES} files"
                            )));
                        }
                    }
                }
            }
            paths.sort();
            paths
        } else {
            return Err(DataFusionError::Plan(format!(
                "native text reader expects a local file or directory, got {path:?}"
            )));
        };
        if wholetext && paths.len() > MAX_WHOLETEXT_FILES {
            return Err(DataFusionError::Execution(format!(
                "text wholetext mode supports at most {MAX_WHOLETEXT_FILES} files"
            )));
        }
        let mut lines = Vec::<String>::new();
        let mut total_bytes = 0_u64;
        for input_path in paths {
            let mut expected_file_bytes = None;
            if wholetext {
                let file_bytes = std::fs::metadata(&input_path)
                    .map_err(|error| {
                        DataFusionError::Execution(format!(
                            "could not inspect text path {:?}: {error}",
                            input_path
                        ))
                    })?
                    .len();
                if file_bytes > MAX_WHOLETEXT_FILE_BYTES {
                    return Err(DataFusionError::Execution(format!(
                        "text wholetext file {:?} is {file_bytes} bytes; per-file limit is {MAX_WHOLETEXT_FILE_BYTES}",
                        input_path
                    )));
                }
                total_bytes = total_bytes.checked_add(file_bytes).ok_or_else(|| {
                    DataFusionError::Execution("text wholetext byte count overflow".into())
                })?;
                if total_bytes > MAX_WHOLETEXT_TOTAL_BYTES {
                    return Err(DataFusionError::Execution(format!(
                        "text wholetext input exceeds local limit of {MAX_WHOLETEXT_TOTAL_BYTES} bytes"
                    )));
                }
                expected_file_bytes = Some(file_bytes);
            }
            let contents = std::fs::read(&input_path).map_err(|error| {
                DataFusionError::Execution(format!(
                    "could not read text path {:?}: {error}",
                    input_path
                ))
            })?;
            if let Some(expected_bytes) = expected_file_bytes {
                let actual_bytes = u64::try_from(contents.len()).map_err(|_| {
                    DataFusionError::Execution("text wholetext file size overflow".into())
                })?;
                if actual_bytes > MAX_WHOLETEXT_FILE_BYTES {
                    return Err(DataFusionError::Execution(format!(
                        "text wholetext file {:?} exceeds per-file limit of {MAX_WHOLETEXT_FILE_BYTES} bytes",
                        input_path
                    )));
                }
                total_bytes = total_bytes
                    .checked_sub(expected_bytes)
                    .and_then(|total| total.checked_add(actual_bytes))
                    .ok_or_else(|| {
                        DataFusionError::Execution("text wholetext byte count overflow".into())
                    })?;
                if total_bytes > MAX_WHOLETEXT_TOTAL_BYTES {
                    return Err(DataFusionError::Execution(format!(
                        "text wholetext input exceeds local limit of {MAX_WHOLETEXT_TOTAL_BYTES} bytes"
                    )));
                }
            }
            let contents = String::from_utf8(contents).map_err(|error| {
                DataFusionError::Execution(format!(
                    "text path {:?} is not valid UTF-8: {error}",
                    input_path
                ))
            })?;
            if wholetext {
                lines.push(contents);
            } else {
                lines.extend(
                    split_spark_text_lines(&contents)
                        .into_iter()
                        .map(str::to_owned),
                );
            }
        }
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new("value", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(lines))])?;
        self.read_batches(schema, vec![vec![batch]])
    }

    pub async fn register_arrow(&self, table: &str, path: &str) -> Result<()> {
        self.context
            .register_arrow(table, path, ArrowReadOptions::default())
            .await
    }

    pub async fn read_arrow(&self, path: &str) -> Result<NativeQuery> {
        self.context
            .read_arrow(&self.listing_path(path).await?, ArrowReadOptions::default())
            .await
            .map(NativeQuery)
    }

    /// Read local IPC files without regrouping checkpoint partitions.
    pub fn read_arrow_partitions(
        &self,
        schema: SchemaRef,
        paths: &[std::path::PathBuf],
    ) -> Result<NativeQuery> {
        self.read_arrow_partitions_with_owner(schema, paths, None)
    }

    /// Keep temporary backing files alive while queries or scan streams use them.
    pub fn read_arrow_partitions_with_owner(
        &self,
        schema: SchemaRef,
        paths: &[std::path::PathBuf],
        owner: Option<Arc<dyn std::fmt::Debug + Send + Sync>>,
    ) -> Result<NativeQuery> {
        if paths.is_empty() {
            return self.read_batches(schema, Vec::new());
        }
        self.context
            .read_table(arrow_checkpoint::table(schema, paths, owner)?)
            .map(NativeQuery)
    }

    pub async fn register_avro(&self, table: &str, path: &str) -> Result<()> {
        self.context
            .register_avro(table, path, AvroReadOptions::default())
            .await
    }

    pub async fn read_avro(&self, path: &str) -> Result<NativeQuery> {
        self.context
            .read_avro(&self.listing_path(path).await?, AvroReadOptions::default())
            .await
            .map(NativeQuery)
    }

    pub async fn read_avro_with_schema(
        &self,
        path: &str,
        schema: Option<SchemaRef>,
    ) -> Result<NativeQuery> {
        let listing = self.listing_path(path).await?;
        let given = schema.is_some();
        let (schema, partitions) = self.hive_partitions(&listing, schema).await?;
        let mut options = AvroReadOptions::default().table_partition_cols(partitions);
        if let Some(schema) = schema.as_ref() {
            options = options.schema(schema);
        }
        let frame = self.context.read_avro(&listing, options).await?;
        // ANSI intervals Spark stored as int/long with a catalyst type prop.
        let intervals = if given || spark_object_store::is_object_store_path(path) {
            Vec::new()
        } else {
            avro_writer::catalyst_intervals(path)
        };
        if intervals.is_empty() {
            return Ok(NativeQuery(frame));
        }
        let columns = frame
            .schema()
            .fields()
            .iter()
            .map(|field| {
                let column = datafusion::prelude::ident(field.name());
                match intervals.iter().find(|(name, _)| name == field.name()) {
                    Some((name, qualifier)) => avro_writer::interval_udf(qualifier).call(vec![column]).alias(name),
                    None => column,
                }
            })
            .collect::<Vec<_>>();
        frame.select(columns).map(NativeQuery)
    }

    /// Lê uma tabela do catálogo da sessão como plano colunar preguiçoso.
    pub async fn table(&self, table: &str) -> Result<NativeQuery> {
        self.context.table(table).await.map(NativeQuery)
    }

    /// Sets the collated columns of the catalog tables (`table` to
    /// `(column, collation)`); unknown collation names are skipped.
    pub fn set_table_collations(&self, tables: std::collections::HashMap<String, Vec<(String, String)>>) {
        let tables = tables
            .into_iter()
            .map(|(table, columns)| {
                let columns = columns
                    .into_iter()
                    .filter_map(|(column, name)| Some((column.to_ascii_lowercase(), spark_collation::canonical(&name)?)))
                    .collect();
                (table.to_ascii_lowercase(), columns)
            })
            .collect();
        if let Ok(mut current) = self.table_collations.write() {
            *current = tables;
        }
    }

    /// Refuses, from now on, SQL that names a file table
    /// (`` format.`path` `` or a bare path): restricted sessions read only
    /// catalog tables.
    pub fn deny_file_tables(&self) {
        self.file_tables_denied.store(true, Ordering::Relaxed);
    }

    pub(crate) fn file_tables_denied(&self) -> bool {
        self.file_tables_denied.load(Ordering::Relaxed)
    }

    /// Sets the SQL functions calls expand to.
    pub fn set_sql_functions(&self, functions: Vec<SqlFunction>) {
        if let Ok(mut current) = self.sql_functions.write() {
            *current = functions;
        }
    }

    pub async fn sql(&self, query: &str) -> Result<NativeQuery> {
        let verbatim = self
            .escaped_string_literals
            .load(Ordering::Relaxed)
            .then(|| escaped_literals::verbatim_string_literals(query));
        let query = verbatim.as_deref().unwrap_or(query);
        // Literals take their final values once, here: every later parse
        // (and the SQL the LATERAL fallback generates) reads this text.
        let normalized = spark_string_literals::normalize_string_literals(query);
        let query = normalized.as_deref().unwrap_or(query);
        spark_nondeterministic::check_sql(query)?;
        sql_generator::check_generators(query)?;
        window_rank_types::check_sql(query)?;
        self.sql_normalized_with_lateral(query).await
    }

    /// [`Self::sql`] for text whose literals are already normalized.
    async fn sql_normalized_with_lateral(&self, query: &str) -> Result<NativeQuery> {
        if !query.to_ascii_lowercase().contains("lateral") {
            return self.sql_normalized(query).await;
        }
        // Spark's decorrelation first where DataFusion's own refuses the
        // shape or loses a count's empty groups (aggregates, LIMIT).
        if spark_lateral::split(query).is_some_and(|lateral| lateral.aggregates_or_limits()) {
            if let Some(query) = Box::pin(self.lateral_decorrelated(query)).await? {
                return Ok(query);
            }
        }
        let result = self.sql_normalized(query).await;
        // Correlated LATERAL subqueries DataFusion cannot decorrelate fail
        // at physical planning: run them per outer binding instead.
        let undecorrelated = |error: &DataFusionError| {
            let text = error.to_string();
            text.contains("OuterReferenceColumn")
                || text.contains("join condition should not be empty")
                || text.contains("No field named")
                || text.contains("UNRESOLVED_COLUMN")
        };
        let fallback = match &result {
            Ok(planned) => match planned.0.clone().create_physical_plan().await {
                Err(error) => undecorrelated(&error),
                Ok(_) => false,
            },
            Err(error) => undecorrelated(error),
        };
        if fallback {
            if let Some(query) = Box::pin(self.lateral_decorrelated(query)).await? {
                return Ok(query);
            }
            if let Some(query) = Box::pin(self.lateral_by_binding(query)).await? {
                return Ok(query);
            }
        }
        result
    }

    /// See [`spark_lateral::Lateral::decorrelate`]: the subquery runs once,
    /// over the distinct outer values, and joins the left side on them.
    /// `None` when the shape is not covered or the plan fails (the
    /// per-binding path then runs).
    async fn lateral_decorrelated(&self, query: &str) -> Result<Option<NativeQuery>> {
        let Some(lateral) = spark_lateral::split(query) else {
            return Ok(None);
        };
        let Ok(left) = Box::pin(self.sql_normalized_with_lateral(&lateral.left_sql)).await else {
            return Ok(None);
        };
        let mut left_columns: Vec<spark_lateral::LeftColumn> = Vec::new();
        for (qualifier, field) in left.schema().iter() {
            if field.name() == spark_lateral::ROW_ID {
                continue;
            }
            let Some(alias) = qualifier.and_then(|qualifier| {
                lateral.left_aliases.iter().find(|alias| alias.eq_ignore_ascii_case(qualifier.table())).cloned()
            }) else {
                return Ok(None);
            };
            left_columns.push((alias, field.name().clone()));
        }
        let Some(right) = lateral.decorrelate(&left_columns).map_err(DataFusionError::Plan)? else {
            return Ok(None);
        };
        let Ok(planned) = Box::pin(self.sql_normalized_with_lateral(&right.sql)).await else {
            return Ok(None);
        };
        let fields = planned.arrow_schema().fields().iter().map(|field| field.name().clone()).collect::<Vec<_>>();
        let Some(visible) = fields.len().checked_sub(right.hidden) else {
            return Ok(None);
        };
        let Some(rewritten) = lateral.rewrite_decorrelated(&right, &left_columns, &fields[..visible]) else {
            return Ok(None);
        };
        let Ok(planned) = Box::pin(self.sql_normalized_with_lateral(&rewritten)).await else {
            return Ok(None);
        };
        if planned.0.clone().create_physical_plan().await.is_err() {
            return Ok(None);
        }
        Ok(Some(planned))
    }

    /// See [`spark_lateral`]: the subquery runs once per distinct outer
    /// binding and the query joins the materialized sides on a row id.
    async fn lateral_by_binding(&self, query: &str) -> Result<Option<NativeQuery>> {
        use datafusion::arrow::array::UInt32Array;
        use datafusion::arrow::datatypes::{Field, Schema};
        use std::collections::HashMap;
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let max_bindings = spark_lateral_limit("BINDINGS", 10_000);
        let max_rows = spark_lateral_limit("ROWS", 10_000_000);
        let max_bytes = spark_lateral_limit("BYTES", 1024 * 1024 * 1024);
        let Some(lateral) = spark_lateral::split(query) else {
            return Ok(None);
        };
        let left = Box::pin(self.sql_normalized_with_lateral(&lateral.left_sql)).await?;
        // Each left column with its relation's alias (an earlier lateral's
        // row ids left out), stored under generated names.
        let mut left_columns: Vec<spark_lateral::LeftColumn> = Vec::new();
        let mut kept = Vec::new();
        for (index, (qualifier, field)) in left.schema().iter().enumerate() {
            if field.name() == spark_lateral::ROW_ID {
                continue;
            }
            let Some(alias) = qualifier.and_then(|qualifier| {
                lateral
                    .left_aliases
                    .iter()
                    .find(|alias| alias.eq_ignore_ascii_case(qualifier.table()))
                    .cloned()
            }) else {
                return Ok(None);
            };
            left_columns.push((alias, field.name().clone()));
            kept.push(index);
        }
        let too_big = || {
            DataFusionError::Plan(format!(
                "correlated LATERAL subquery supports at most {max_rows} rows and {max_bytes} bytes per side"
            ))
        };
        // The caps hold while the left side is read, not after.
        let left_full_schema = left.arrow_schema();
        let mut left_stream = left.0.execute_stream().await?;
        let mut left_batches = Vec::new();
        let (mut left_rows, mut left_bytes) = (0_usize, 0_usize);
        while let Some(batch) = futures::StreamExt::next(&mut left_stream).await {
            let batch = batch?;
            left_rows = left_rows.saturating_add(batch.num_rows());
            left_bytes = left_bytes.saturating_add(batch.get_array_memory_size());
            if left_rows > max_rows || left_bytes > max_bytes {
                return Err(too_big());
            }
            left_batches.push(batch);
        }
        let left_batch =
            datafusion::arrow::compute::concat_batches(&left_full_schema, &left_batches)?;
        let left_batch = RecordBatch::try_new(
            Arc::new(Schema::new(
                kept.iter()
                    .enumerate()
                    .map(|(stored, &index)| {
                        left_full_schema.field(index).as_ref().clone().with_name(spark_lateral::left_storage(stored))
                    })
                    .collect::<Vec<_>>(),
            )),
            kept.iter().map(|&index| Arc::clone(left_batch.column(index))).collect(),
        )?;
        let with_row_id = |batch: &RecordBatch, ids: UInt32Array| -> Result<RecordBatch> {
            let mut fields: Vec<_> = batch.schema().fields().iter().cloned().collect();
            fields.push(Arc::new(Field::new(spark_lateral::ROW_ID, DataType::UInt32, false)));
            let mut columns = batch.columns().to_vec();
            columns.push(Arc::new(ids));
            Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
        };
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let (left_name, right_name) = (format!("__spark_lateral_l{id}"), format!("__spark_lateral_r{id}"));
        let left_ids = UInt32Array::from_iter_values(0..left_batch.num_rows() as u32);
        // The bound subqueries read the outer values from this table.
        self.context.register_batch(&left_name, with_row_id(&left_batch, left_ids)?)?;
        let result = async {
            let mut cache: HashMap<Vec<ScalarValue>, Vec<RecordBatch>> = HashMap::new();
            let mut right_schema = None;
            let mut right_batches = Vec::new();
            let mut row_ids = Vec::new();
            let mut bytes = 0_usize;
            // An empty left side still runs the subquery once (on NULLs, the
            // missing row id) for the output schema.
            for row in 0..left_batch.num_rows().max(1) {
                let Some((bound, used)) = lateral.bind(&left_columns, &left_name, row) else {
                    return Ok(None);
                };
                let key = if left_batch.num_rows() == 0 {
                    Vec::new()
                } else {
                    used.iter()
                        .map(|&index| ScalarValue::try_from_array(left_batch.column(index), row))
                        .collect::<Result<Vec<_>>>()?
                };
                if !cache.contains_key(&key) {
                    if cache.len() >= max_bindings {
                        return Err(DataFusionError::Plan(format!(
                            "correlated LATERAL subquery supports at most {max_bindings} distinct outer values per query"
                        )));
                    }
                    let planned = Box::pin(self.sql_normalized_with_lateral(&bound)).await?;
                    right_schema.get_or_insert_with(|| planned.arrow_schema());
                    let batches = planned.collect().await?;
                    cache.insert(key.clone(), batches);
                }
                if left_batch.num_rows() == 0 {
                    continue;
                }
                for batch in &cache[&key] {
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    bytes = bytes
                        .saturating_add(batch.get_array_memory_size())
                        .saturating_add(batch.num_rows() * std::mem::size_of::<u32>());
                    if row_ids.len() + batch.num_rows() > max_rows || bytes > max_bytes {
                        return Err(too_big());
                    }
                    row_ids.extend(std::iter::repeat_n(row as u32, batch.num_rows()));
                    right_batches.push(batch.clone());
                }
            }
            let right_schema = right_schema.expect("at least one binding ran");
            let right_batch =
                datafusion::arrow::compute::concat_batches(&right_schema, &right_batches)?;
            self.context
                .register_batch(&right_name, with_row_id(&right_batch, UInt32Array::from(row_ids))?)?;
        let names = |schema: &SchemaRef| schema.fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
            match lateral.rewrite(&left_name, &right_name, &left_columns, &names(&right_schema)) {
                Some(rewritten) => Box::pin(self.sql_normalized_with_lateral(&rewritten)).await.map(Some),
                None => Ok(None),
            }
        }
        .await;
        // The planned query keeps its scans; the names can go.
        let _ = self.context.deregister_table(&left_name);
        let _ = self.context.deregister_table(&right_name);
        result
    }

    async fn sql_text(&self, query: &str) -> Result<NativeQuery> {
        let normalized = spark_string_literals::normalize_string_literals(query);
        self.sql_normalized(normalized.as_deref().unwrap_or(query)).await
    }

    /// Plans text whose string literals hold their final values (see
    /// [`spark_string_literals`]); never normalizes again.
    async fn sql_normalized(&self, query: &str) -> Result<NativeQuery> {
        // `explode(struct)` plans as DataFusion's struct UNNEST; Spark
        // refuses it (`inline`, `stack`, `json_tuple` use that UNNEST).
        let explodes_struct_only = {
            let lower = query.to_ascii_lowercase();
            lower.contains("explode")
                && !["inline", "stack", "json_tuple"].iter().any(|name| lower.contains(name))
        };
        // Before any rewrite reprints the query: sqlparser prints `- -x` as
        // the comment `--x`.
        let unary = spark_dialect::rewrite_unary_minus(query);
        let query = unary.as_deref().unwrap_or(query);
        // Spark's `range` is only a table function; the scalar stays for
        // the engine's own plans (ML vectors).
        if query.to_ascii_lowercase().contains("range") {
            if let Some(statements) = parse_spark_sql(query) {
                use sqlparser::ast::{Visit, Visitor};
                struct ScalarRange(bool);
                impl Visitor for ScalarRange {
                    type Break = ();
                    fn pre_visit_expr(&mut self, expr: &sqlparser::ast::Expr) -> std::ops::ControlFlow<()> {
                        if let sqlparser::ast::Expr::Function(function) = expr {
                            if function.name.to_string().eq_ignore_ascii_case("range") {
                                self.0 = true;
                                return std::ops::ControlFlow::Break(());
                            }
                        }
                        std::ops::ControlFlow::Continue(())
                    }
                }
                let mut found = ScalarRange(false);
                let _ = statements.visit(&mut found);
                if found.0 {
                    return Err(DataFusionError::Plan(
                        "[NOT_A_SCALAR_FUNCTION] `range` appears as a scalar expression here, but the function was defined as a table function. Please update the query to move the function call into the FROM clause, or redefine `range` as a scalar function instead. SQLSTATE: 42887".into(),
                    ));
                }
            }
        }
        // `CAST(x AS STRING COLLATE c)`, which sqlparser does not read.
        let collated_casts = spark_collation::mark_collated_casts(query);
        let query = collated_casts.as_deref().unwrap_or(query);
        // SQL function calls expand on text whose literals are final.
        let functions = self.sql_functions.read().map(|f| f.clone()).unwrap_or_default();
        if !functions.is_empty() {
            let expanded = spark_sql_functions::expand_sql_functions(
                query,
                &functions,
                self.session_time_zone().as_deref(),
            )
            .map_err(DataFusionError::Plan)?;
            if let Some(expanded) = expanded {
                return Box::pin(self.sql_normalized(&expanded)).await;
            }
        }
        // Mantém DDL, DML e comandos de sessão habilitados como no uso normal
        // do Spark SQL. O parser/executor DataFusion ainda limita quais
        // comandos Spark específicos estão implementados nativamente.
        if let Some(sources) = spark_pivot::pivot_sources(query) {
            let mut columns = Vec::with_capacity(sources.len());
            for source in sources {
                let planned = Box::pin(self.sql_normalized(&format!("SELECT * FROM {source}"))).await?;
                columns.push(
                    planned
                        .schema()
                        .fields()
                        .iter()
                        .map(|f| f.name().clone())
                        .collect::<Vec<_>>(),
                );
            }
            if let Some(rewritten) = spark_pivot::rewrite_pivots(query, &columns) {
                return Box::pin(self.sql_normalized(&rewritten)).await;
            }
        }
        if let Some(rewritten) = spark_generator_aliases::rewrite_generator_aliases(query) {
            return Box::pin(self.sql_normalized(&rewritten)).await;
        }
        if let Some(rewritten) = spark_sort_by::rewrite_sort_by(query) {
            return Box::pin(self.sql_normalized(&rewritten)).await;
        }
        if let Some(rewritten) =
            spark_variant_colon::rewrite_variant_colon(query, self.session_time_zone().as_deref())
        {
            return Box::pin(self.sql_normalized(&rewritten)).await;
        }
        if let Some(sources) = spark_unpivot::unpivot_sources(query) {
            let mut columns = Vec::with_capacity(sources.len());
            let mut typed = Vec::with_capacity(sources.len());
            for source in sources {
                let planned = Box::pin(self.sql_normalized(&format!("SELECT * FROM {source}"))).await?;
                columns.push(planned.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>());
                typed.push(planned.schema().fields().iter().map(|f| f.as_ref().clone()).collect::<Vec<_>>());
            }
            if let Some(error) = spark_unpivot::unpivot_type_error(query, &typed) {
                return Err(DataFusionError::Plan(error));
            }
            if let Some(rewritten) = spark_unpivot::rewrite_unpivots(query, &columns) {
                return Box::pin(self.sql_normalized(&rewritten)).await;
            }
        }
        if let Some(source) = spark_order_by_all::source_query(query) {
            let planned = Box::pin(self.sql_normalized(&source)).await?;
            let columns = planned.schema().fields().len();
            if let Some(rewritten) = spark_order_by_all::rewrite(query, columns) {
                return Box::pin(self.sql_normalized(&rewritten)).await;
            }
        }
        // `exists(array, lambda)` first: the parser reads `EXISTS (` as a
        // subquery, which would leave the whole query unnamed.
        let exists = exists_lambda_rewrite::rewrite_exists_lambda(query);
        let query = exists.as_deref().unwrap_or(query);
        // Spark's output names, from the query as written.
        // Collated columns of the tables the query names.
        // ponytail: by column name; a same-named column of another table in
        // the query takes the collation too (resolve per relation if needed).
        let columns: std::collections::HashMap<String, &'static str> = match self.table_collations.read() {
            Ok(tables) if !tables.is_empty() => {
                let lower = query.to_ascii_lowercase();
                let words: std::collections::HashSet<&str> =
                    lower.split(|c: char| !(c.is_alphanumeric() || c == '_')).collect();
                tables
                    .iter()
                    .filter(|(table, _)| words.contains(table.as_str()))
                    .flat_map(|(_, columns)| columns.iter().cloned())
                    .collect()
            }
            _ => std::collections::HashMap::new(),
        };
        let zone = self.session_time_zone();
        let rewritten = spark_collation::with_columns(columns, || {
            let named = spark_names::name_select_items_in_zone(query, zone.as_deref());
            let query = named.as_deref().unwrap_or(query).to_string();
            spark_collation::rewrite_collations(&query).map(|rewritten| rewritten.unwrap_or(query))
        });
        let query = rewritten.map_err(DataFusionError::Plan)?;
        let query = like::rewrite_like_quantifiers(&query).unwrap_or(query);
        let query = empty_map_rewrite::rewrite_empty_map_calls(&query).unwrap_or(query);
        let query = spark_ast_rewrite::rewrite_spark_ast(&query).unwrap_or(query);
        let query = array_position_rewrite::rewrite_array_position_calls(&query).unwrap_or(query);
        let query = spark_clock_rewrite::rewrite_clock_aliases(&query).unwrap_or(query);
        let query = spark_timestamp_precision::preserve_nanos_literals(
            &query,
            self.timestamp_nanos_types_enabled.load(Ordering::Relaxed),
        )
        .unwrap_or(query);
        let query = spark_timestamp_types::rewrite_timestamp_type_names(&query).unwrap_or(query);
        let query = spark_extract_rewrite::rewrite_extract_calls(&query).unwrap_or(query);
        let query =
            spark_interval_literal_rewrite::rewrite_qualified_intervals(&query).unwrap_or(query);
        let query = spark_temporal_calls_rewrite::rewrite_temporal_calls(&query).unwrap_or(query);
        let query = spark_time_window_rewrite::rewrite_time_windows(&query).unwrap_or(query);
        let query = spark_timestamp_cast::normalize_timestamp_casts(
            &query,
            self.timestamp_type_ntz.load(Ordering::Relaxed),
        )
        .unwrap_or(query);
        let mut registered_map_columns = std::collections::HashMap::new();
        for table_name in sql_generator::referenced_table_names(&query) {
            let Ok(provider) = self.context.table_provider(table_name.as_str()).await else {
                continue;
            };
            let map_columns = provider
                .schema()
                .fields()
                .iter()
                .filter_map(|field| {
                    matches!(field.data_type(), DataType::Map(_, _))
                        .then(|| field.name().to_ascii_lowercase())
                })
                .collect::<std::collections::HashSet<_>>();
            if map_columns.is_empty() {
                continue;
            }
            let normalized_name = table_name.to_ascii_lowercase();
            registered_map_columns
                .entry(normalized_name.clone())
                .or_insert_with(std::collections::HashSet::new)
                .extend(map_columns.iter().cloned());
            if let Some(simple_name) = normalized_name.rsplit('.').next() {
                registered_map_columns
                    .entry(simple_name.to_string())
                    .or_insert_with(std::collections::HashSet::new)
                    .extend(map_columns);
            }
        }
        let query = percentile_interval_rewrite::rewrite_percentile_interval_literals(&query)
            .unwrap_or(query);
        let query = listagg::rewrite_listagg(&query).unwrap_or(query);
        let query = spark_collation_rewrite::rewrite_collation_calls(&query).unwrap_or(query);
        let query = spark_counter_diff_rewrite::rewrite_counter_diff(&query).unwrap_or(query);
        let query = spark_values_rewrite::rewrite_bare_values(&query).unwrap_or(query);
        let query = spark_values_rewrite::name_inline_columns(&query).unwrap_or(query);
        let query = spark_variant_rewrite::rewrite_variant_explode_args(&query).unwrap_or(query);
        let query = spark_variant_rewrite::rewrite_variant_casts(&query).unwrap_or(query);
        let query = spark_call_args::rewrite_call_args(&query).unwrap_or(query);
        let query = spark_names::rewrite_assert_true(&query).unwrap_or(query);
        let query = {
            let mut names = Vec::new();
            for table_name in sql_generator::referenced_table_names(&query) {
                if let Ok(provider) = self.context.table_provider(table_name.as_str()).await {
                    names.extend(provider.schema().fields().iter().map(|f| f.name().clone()));
                }
            }
            // `collations()` names its columns in upper case.
            if query.to_ascii_lowercase().contains("collations") {
                names.extend(
                    ["CATALOG", "SCHEMA", "NAME", "LANGUAGE", "COUNTRY", "ACCENT_SENSITIVITY", "CASE_SENSITIVITY", "PAD_ATTRIBUTE", "ICU_VERSION"]
                        .map(str::to_owned),
                );
            }
            // Names the query defines (`SELECT 1 AS \`Name\``) resolve the same way.
            let parsed = query.contains(['`', '"']).then(|| parse_spark_sql(&query)).flatten();
            if let Some(statements) = &parsed {
                names.extend(case_idents::defined_names(statements));
            }
            let mixed = names.iter().any(|name| *name != name.to_lowercase());
            match parsed.or_else(|| mixed.then(|| parse_spark_sql(&query)).flatten()).filter(|_| mixed) {
                Some(mut statements) => {
                    if case_idents::fix_identifier_case(&mut statements, &names) {
                        statements
                            .iter()
                            .map(ToString::to_string)
                            .collect::<Vec<_>>()
                            .join("; ")
                    } else {
                        query
                    }
                }
                None => query,
            }
        };
        let query = spark_typeof::rewrite_integer_literals(&query).unwrap_or(query);
        let query = spark_file_tables::register_file_tables(self, &query)
            .await?
            .unwrap_or(query);
        let rewritten = sql_generator::rewrite_select_generators(&query, registered_map_columns);
        // `SessionState::create_logical_plan` com o dialeto Spark estendido
        // para `<<`, `>>`, `>>>` e `~`.
        let state = self.context.state();
        let statement =
            datafusion::sql::parser::DFParserBuilder::new(rewritten.as_deref().unwrap_or(&query))
                .with_dialect(&spark_dialect::SparkDialect)
                .with_recursion_limit(state.config().options().sql_parser.recursion_limit.get())
                .build()?
                .parse_statements()?;
        let [statement] = Vec::from(statement).try_into().map_err(|_| {
            DataFusionError::NotImplemented(
                "The context currently only supports a single SQL statement".into(),
            )
        })?;
        let plan = match state.statement_to_plan(statement).await {
            Ok(plan) => plan,
            Err(error) if error.to_string().contains("unnest() can only be applied to") => {
                let query = rewritten.as_deref().unwrap_or(&query);
                return Err(self.generator_input_error(query).await.unwrap_or(error));
            }
            Err(error) => return Err(error),
        };
        if explodes_struct_only
            && plan
                .exists(|node| {
                    Ok(matches!(node, LogicalPlan::Unnest(unnest)
                        if !unnest.struct_type_columns.is_empty()))
                })
                .unwrap_or(false)
        {
            let query = rewritten.as_deref().unwrap_or(&query);
            if let Some(error) = self.generator_input_error(query).await {
                return Err(error);
            }
        }
        SQLOptions::new().verify_plan(&plan)?;
        let dataframe = self.context.execute_logical_plan(plan).await?;
        // SQL window extraction can run after the normal analyzer rules. Apply
        // the Spark rank output-type rewrite once more to the final SQL plan.
        let state = self.context.state();
        let plan = first_last_window::SparkFirstLastWindowNullsRule
            .analyze(dataframe.logical_plan().clone(), state.config_options())?;
        let plan =
            months_between_rule::SparkMonthsBetweenRule.analyze(plan, state.config_options())?;
        let plan =
            window_rank_types::SparkWindowRankTypesRule.analyze(plan, state.config_options())?;
        let plan = spark_overflow::name_date_arithmetic(plan)?;
        self.context
            .execute_logical_plan(plan)
            .await
            .map(NativeQuery)
    }
}

impl NativeSession {
    /// Spark's input error of `explode(x)` over a non-collection: the
    /// query is planned with `x` in place of the generator to learn its type.
    async fn generator_input_error(&self, query: &str) -> Option<DataFusionError> {
        use sqlparser::ast::{Expr as SqlExpr, SelectItem, SetExpr, Statement};
        let mut statements = parse_spark_sql(query)?;
        let Some(Statement::Query(root)) = statements.first_mut() else {
            return None;
        };
        let SetExpr::Select(select) = root.body.as_mut() else {
            return None;
        };
        let (index, name, argument) = select.projection.iter_mut().enumerate().find_map(
            |(index, item)| {
                let expr = match item {
                    SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
                    _ => return None,
                };
                let SqlExpr::Function(function) = expr else {
                    return None;
                };
                let name = match function.name.to_string().to_ascii_lowercase().as_str() {
                    "unnest" => "explode",
                    "unnest_outer" => "explode_outer",
                    _ => return None,
                };
                let sqlparser::ast::FunctionArguments::List(list) = &function.args else {
                    return None;
                };
                let [sqlparser::ast::FunctionArg::Unnamed(
                    sqlparser::ast::FunctionArgExpr::Expr(argument),
                )] = list.args.as_slice()
                else {
                    return None;
                };
                let argument = argument.clone();
                *expr = argument.clone();
                Some((index, name, argument))
            },
        )?;
        let plan = self
            .context
            .state()
            .statement_to_plan(datafusion::sql::parser::Statement::Statement(Box::new(
                statements.remove(0),
            )))
            .await
            .ok()?;
        let data_type = plan.schema().field(index).data_type().clone();
        Some(DataFusionError::Plan(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{name}({argument})\" due to data type mismatch: The first parameter requires the (\"ARRAY\" or \"MAP\") type, however \"{argument}\" has the type \"{}\". SQLSTATE: 42K09",
            spark_error_sql::type_sql(&data_type)
        )))
    }
}

#[derive(Clone)]
pub struct NativeQuery(datafusion::dataframe::DataFrame);

impl NativeQuery {
    /// Spark names `dt + 1` after the `date_add(dt, 1)` it resolves to.
    pub fn with_date_arithmetic_names(self) -> Result<Self> {
        let (state, plan) = self.0.into_parts();
        Ok(Self(datafusion::dataframe::DataFrame::new(
            state,
            spark_overflow::name_date_arithmetic(plan)?,
        )))
    }

    /// This query as a table provider (a view evaluated on each scan).
    pub fn into_view(self) -> Arc<dyn datafusion::catalog::TableProvider> {
        self.0.into_view()
    }

    /// Filtra linhas usando uma expressão nativa; resultados `false` e `NULL`
    /// são descartados, como em Spark SQL.
    pub fn filter(&self, predicate: Expr) -> Result<Self> {
        let predicate = self.resolve_nested_columns(predicate)?;
        self.0.clone().filter(predicate).map(Self)
    }

    /// Projeta colunas ou expressões sem executar o plano.
    pub fn select(&self, expressions: impl IntoIterator<Item = Expr>) -> Result<Self> {
        let expressions = expressions
            .into_iter()
            .map(|expression| match &expression {
                // Spark names `col("s.f")` after the field: `f`.
                Expr::Column(column) if !self.has_column(column) => {
                    let name = column.name.clone();
                    let resolved = self.resolve_nested_columns(expression.clone())?;
                    // A case-only match keeps Spark's output name: the field's.
                    match &resolved {
                        Expr::Column(found) if found.name == name => Ok(resolved),
                        _ => Ok(resolved.alias(name)),
                    }
                }
                Expr::Alias(alias) => {
                    let name = self.struct_field_name(&alias.expr, &alias.name);
                    let mut alias = alias.clone();
                    alias.expr = Box::new(self.resolve_nested_columns(*alias.expr)?);
                    alias.name = name;
                    Ok(Expr::Alias(alias))
                }
                _ => self.resolve_named(expression),
            })
            .collect::<Result<Vec<_>>>()?;
        let expressions = spark_names::tag_cast_only_window_clashes(expressions)?;
        self.0.clone().select(expressions).map(Self)
    }

    /// Spark `target.*`: the columns of relation `target`, or the fields of
    /// struct column `target`.
    pub fn expand_star(&self, target: &str) -> Result<Vec<Expr>> {
        let target = target.strip_suffix(".*").unwrap_or(target).replace('`', "");
        let schema = self.0.schema();
        let qualified: Vec<Expr> = schema
            .iter()
            .filter(|(qualifier, _)| {
                qualifier.is_some_and(|q| {
                    q.table().eq_ignore_ascii_case(&target)
                        || q.to_string().eq_ignore_ascii_case(&target)
                })
            })
            .map(|(qualifier, field)| Expr::Column(datafusion::common::Column::from((qualifier, field))))
            .collect();
        if !qualified.is_empty() {
            return Ok(qualified);
        }
        let column = self.resolve_nested_columns(col(datafusion::common::Column::from_qualified_name(
            &target,
        )))?;
        let (data_type, _) = column.data_type_and_nullable(schema)?;
        let DataType::Struct(fields) = data_type else {
            return Err(DataFusionError::Plan(format!(
                "[CANNOT_RESOLVE_STAR_EXPAND] Cannot resolve `{target}`.* given input columns. \
                 SQLSTATE: 42704"
            )));
        };
        Ok(fields
            .iter()
            .map(|field| {
                ScalarUDF::new_from_impl(spark_extract_value::SparkExtractValue::new())
                    .call(vec![column.clone(), lit(field.name().clone())])
                    .alias(field.name())
            })
            .collect())
    }

    /// Spark names a struct field access `s.f`, an array/map one `a[k]`;
    /// Connect naming cannot tell them apart without the input schema.
    /// Spark writes struct field access as `s.f` (map/array access as
    /// `m[k]`); the Connect name text spells every access `x[k]`. Fixes the
    /// accesses whose base is a struct column (or a field chain of one),
    /// anywhere in the name: `st[a] LIKE x%` → `st.a LIKE x%`.
    fn struct_field_name(&self, expression: &Expr, name: &str) -> String {
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        // A later duplicate carries an internal suffix after the name.
        let (name, suffix) = name.split_at(spark_output_name(name).len());
        if !name.contains('[') {
            return format!("{name}{suffix}");
        }
        let schema = self.0.schema();
        fn path(expression: &Expr, schema: &datafusion::common::DFSchema) -> Option<String> {
            match expression {
                // The hidden `_metadata` column, as the user wrote it.
                Expr::Column(column) if column.name == spark_input_file::METADATA => {
                    Some("_metadata".into())
                }
                Expr::Column(column) => Some(column.name.clone()),
                Expr::ScalarFunction(function) if function.func.name() == "spark_extract_value" => {
                    let [base, Expr::Literal(ScalarValue::Utf8(Some(key)), _)] = function.args.as_slice() else {
                        return None;
                    };
                    matches!(base.get_type(schema), Ok(DataType::Struct(_)))
                        .then(|| path(base, schema).map(|base| format!("{base}.{key}")))
                        .flatten()
                }
                _ => None,
            }
        }
        let mut accesses = Vec::new();
        let _ = expression.apply(|e| {
            if let Expr::ScalarFunction(function) = e {
                if function.func.name() == "spark_extract_value" {
                    if let [base, Expr::Literal(ScalarValue::Utf8(Some(key)), _)] = function.args.as_slice() {
                        if matches!(base.get_type(schema), Ok(DataType::Struct(_))) {
                            if let Some(base) = path(base, schema) {
                                accesses.push((base, key.clone()));
                            }
                        }
                    }
                }
            }
            Ok(TreeNodeRecursion::Continue)
        });
        // Inner accesses first, so chains read `s.a.b`.
        let mut name = name.to_owned();
        for (base, key) in accesses.into_iter().rev() {
            name = name.replace(&format!("{base}[{key}]"), &format!("{base}.{key}"));
        }
        format!("{name}{suffix}")
    }

    fn has_column(&self, column: &datafusion::common::Column) -> bool {
        self.0.schema().has_column(column)
    }

    /// Spark resolves `a.b.c` as column `a` (or `a.b` qualified) followed by
    /// struct fields; DataFusion only knows qualifiers. Rewrites column
    /// references this schema lacks into field extraction when a prefix of
    /// the name is a struct column.
    /// Columns resolved the Spark way, and operands coerced as Spark does.
    fn resolve_nested_columns(&self, expression: Expr) -> Result<Expr> {
        Ok(self.resolve_coerced(expression)?.0)
    }

    /// Like `resolve_nested_columns`; a top-level expression whose operands
    /// were cast keeps its name.
    fn resolve_named(&self, expression: Expr) -> Result<Expr> {
        let (expression, name) = self.resolve_coerced(expression)?;
        Ok(match name {
            Some(name) if !matches!(expression, Expr::Alias(_)) => expression.alias(name),
            _ => expression,
        })
    }

    fn resolve_coerced(&self, expression: Expr) -> Result<(Expr, Option<String>)> {
        let resolved = self.resolve_columns(expression)?;
        let name = resolved.schema_name().to_string();
        let ansi = self.0.task_ctx().session_config().options().execution.enable_ansi_mode;
        let coerced = spark_overflow::coerce_operands(resolved, self.0.schema(), ansi)?;
        Ok((coerced.data, coerced.transformed.then_some(name)))
    }

    fn resolve_columns(&self, expression: Expr) -> Result<Expr> {
        use datafusion::common::tree_node::{Transformed, TreeNode};
        use datafusion::common::{Column, TableReference};
        let schema = self.0.schema();
        expression
            .transform_up(|expression| {
                let Expr::Column(column) = &expression else {
                    return Ok(Transformed::no(expression));
                };
                if schema.has_column(column) {
                    return Ok(Transformed::no(expression));
                }
                // Spark resolves names case-insensitively: `col("a")` finds `A`.
                let matches: Vec<_> = schema
                    .columns()
                    .into_iter()
                    .filter(|candidate| {
                        candidate.name.eq_ignore_ascii_case(&column.name)
                            && match (&column.relation, &candidate.relation) {
                                (None, _) => true,
                                (Some(wanted), Some(found)) => wanted
                                    .to_string()
                                    .eq_ignore_ascii_case(&found.to_string()),
                                (Some(_), None) => false,
                            }
                    })
                    .collect();
                if let [found] = matches.as_slice() {
                    return Ok(Transformed::yes(Expr::Column(found.clone())));
                }
                // Correlated DataFrame subquery: a name only the outer query has.
                if let Ok(Some(outer)) = OUTER_SCHEMA.try_with(|outer| {
                    outer
                        .qualified_field_with_unqualified_name(&column.name)
                        .ok()
                        .filter(|_| column.relation.is_none())
                        .map(|(qualifier, field)| {
                            Expr::OuterReferenceColumn(
                                Arc::clone(field),
                                datafusion::common::Column::new(qualifier.cloned(), field.name()),
                            )
                        })
                }) {
                    return Ok(Transformed::yes(outer));
                }
                // A Connect join-side qualifier outside that join's output:
                // the plain column.
                if column
                    .relation
                    .as_ref()
                    .is_some_and(|relation| relation.table().starts_with("__spark_join_"))
                {
                    let plain = datafusion::common::Column::new_unqualified(column.name.clone());
                    return Ok(Transformed::yes(self.resolve_nested_columns(Expr::Column(plain))?));
                }
                if column.relation.is_none() {
                    return Ok(Transformed::no(expression));
                }
                let mut parts: Vec<String> = column
                    .relation
                    .as_ref()
                    .map(|relation| relation.to_vec())
                    .unwrap_or_default();
                parts.push(column.name.clone());
                for split in (1..parts.len()).rev() {
                    let head = &parts[..split];
                    let candidate = match head {
                        [name] => Column::new_unqualified(name),
                        [qualifier @ .., name] => Column::new(
                            Some(TableReference::from(qualifier.join(".").as_str())),
                            name,
                        ),
                        [] => continue,
                    };
                    let found = schema
                        .columns()
                        .into_iter()
                        .find(|existing| {
                            existing.name.eq_ignore_ascii_case(&candidate.name)
                                && match &candidate.relation {
                                    None => true,
                                    Some(relation) => existing.relation.as_ref().is_some_and(
                                        |existing| existing.resolved_eq(relation),
                                    ),
                                }
                        });
                    let Some(found) = found else { continue };
                    let mut value = Expr::Column(found);
                    for field in &parts[split..] {
                        value = ScalarUDF::new_from_impl(
                            spark_extract_value::SparkExtractValue::new(),
                        )
                        .call(vec![value, lit(field.clone())]);
                    }
                    return Ok(Transformed::yes(value));
                }
                Ok(Transformed::no(expression))
            })?
            .data
            // Lambda variables built through the expression API (Connect)
            // carry no type until bound to their higher-order function.
            .resolve_lambda_variables(schema)
            .map(|transformed| transformed.data)
    }

    /// Analisa uma expressão SQL no schema desta relação, para APIs Connect
    /// como `DataFrame.selectExpr` que transportam texto SQL no plano.
    pub fn parse_sql_expr(&self, expression: &str) -> Result<Expr> {
        let wrapped = format!("SELECT {expression}");
        let wrapped = spark_string_literals::normalize_string_literals(&wrapped).unwrap_or(wrapped);
        // As the SQL path: `-x`, `substring(...)` and `NOT 'text'` the Spark way.
        let wrapped = spark_dialect::rewrite_unary_minus(&wrapped).unwrap_or(wrapped);
        let wrapped = spark_ast_rewrite::rewrite_spark_ast(&wrapped).unwrap_or(wrapped);
        let wrapped = spark_dialect::to_standard_sql(&wrapped).unwrap_or(wrapped);
        let wrapped = spark_call_args::rewrite_expression_access(&wrapped).unwrap_or(wrapped);
        let wrapped = spark_names::rewrite_assert_true(&wrapped).unwrap_or(wrapped);
        let spark_typed_expression = spark_typeof::rewrite_integer_literals(&wrapped)
            .unwrap_or(wrapped)
            .strip_prefix("SELECT ")
            .map(str::to_owned)
            .unwrap_or_else(|| expression.to_owned());
        let names = self.column_names();
        let spark_typed_expression = parse_spark_sql(&format!("SELECT {spark_typed_expression}"))
            .and_then(|mut statements| {
                case_idents::fix_expression_case(&mut statements, &names).then(|| {
                    statements[0]
                        .to_string()
                        .strip_prefix("SELECT ")
                        .map(str::to_owned)
                })?
            })
            .unwrap_or(spark_typed_expression);
        self.0.parse_sql_expr(&spark_typed_expression)
    }

    pub fn select_columns(&self, columns: &[&str]) -> Result<Self> {
        self.0.clone().select_columns(columns).map(Self)
    }

    /// Expands one list column into rows for native Spark Connect generators.
    pub fn unnest_column_with_options(
        &self,
        column: &str,
        options: datafusion::common::UnnestOptions,
    ) -> Result<Self> {
        self.0
            .clone()
            .unnest_columns_with_options(&[column], options)
            .map(Self)
    }

    /// Expands aligned list columns into rows for native Spark Connect generators.
    pub fn unnest_columns_with_options(
        &self,
        columns: &[&str],
        options: datafusion::common::UnnestOptions,
    ) -> Result<Self> {
        self.0
            .clone()
            .unnest_columns_with_options(columns, options)
            .map(Self)
    }

    pub fn with_column(&self, name: &str, expression: Expr) -> Result<Self> {
        let expression = self.resolve_nested_columns(expression)?;
        self.0.clone().with_column(name, expression).map(Self)
    }

    /// Adiciona ou substitui várias colunas avaliando todas sobre a entrada original.
    pub fn with_columns(&self, columns: Vec<(String, Expr)>) -> Result<Self> {
        self.with_columns_with_metadata(
            columns
                .into_iter()
                .map(|(name, expression)| (name, expression, None))
                .collect(),
        )
    }

    /// Adiciona ou substitui várias colunas preservando metadata da expressão e do alias.
    pub fn with_columns_with_metadata(
        &self,
        columns: Vec<(
            String,
            Expr,
            Option<datafusion::common::metadata::FieldMetadata>,
        )>,
    ) -> Result<Self> {
        let names = self.column_names();
        let mut replacements = std::collections::HashMap::with_capacity(columns.len());
        let output_order = columns
            .iter()
            .map(|(name, _, _)| name.clone())
            .collect::<Vec<_>>();
        for (name, expression, metadata) in columns {
            if replacements
                .insert(name.clone(), (expression, metadata))
                .is_some()
            {
                return Err(DataFusionError::Plan(format!(
                    "withColumns received duplicate output column {name}"
                )));
            }
        }
        let mut projected = Vec::with_capacity(names.len() + replacements.len());
        let columns = self.0.schema().columns();
        for (name, column) in names.iter().zip(columns) {
            // Spark matches the replaced column case-insensitively.
            let key = replacements
                .keys()
                .find(|key| key.eq_ignore_ascii_case(name))
                .cloned();
            if let Some((expression, metadata)) = key.and_then(|key| replacements.remove(&key)) {
                let expression = self.resolve_nested_columns(expression)?;
                projected.push(Expr::Alias(
                    datafusion::logical_expr::expr::Alias::new(expression, None::<String>, name)
                        .with_metadata(metadata),
                ));
            } else {
                projected.push(Expr::Column(column));
            }
        }
        for name in output_order {
            if let Some((expression, metadata)) = replacements.remove(&name) {
                let expression = self.resolve_nested_columns(expression)?;
                projected.push(Expr::Alias(
                    datafusion::logical_expr::expr::Alias::new(expression, None::<String>, name)
                        .with_metadata(metadata),
                ));
            }
        }
        self.0.clone().select(projected).map(Self)
    }

    pub fn with_column_renamed(&self, old_name: impl Into<String>, new_name: &str) -> Result<Self> {
        let old_name = old_name.into();
        // Spark finds the renamed column case-insensitively.
        let old_name = self
            .column_names()
            .into_iter()
            .find(|name| *name == old_name)
            .or_else(|| {
                self.column_names()
                    .into_iter()
                    .find(|name| name.eq_ignore_ascii_case(&old_name))
            })
            .map(|name| format!("\"{}\"", name.replace('"', "\"\"")))
            .unwrap_or(old_name);
        self.0
            .clone()
            .with_column_renamed(old_name, new_name)
            .map(Self)
    }

    pub fn rename_columns(&self, new_names: &[String]) -> Result<Self> {
        let old_names: Vec<String> = self
            .arrow_schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        if old_names.len() != new_names.len() {
            return Err(DataFusionError::Plan(format!(
                "rename requires {} names, received {}",
                old_names.len(),
                new_names.len()
            )));
        }
        let mut dataframe = self.0.clone();
        for (old_name, new_name) in old_names.iter().zip(new_names) {
            dataframe = dataframe.with_column_renamed(old_name, new_name)?;
        }
        Ok(Self(dataframe))
    }

    pub fn drop_columns(&self, columns: &[String]) -> Result<Self> {
        let columns = columns
            .iter()
            .map(String::as_str)
            .collect::<std::collections::HashSet<_>>();
        // Qualified: kept columns with the same name (join sides) stay distinct.
        let expressions = self
            .0
            .schema()
            .columns()
            .into_iter()
            .filter(|column| !columns.contains(column.name.as_str()))
            .map(Expr::Column)
            .collect::<Vec<_>>();
        self.0.clone().select(expressions).map(Self)
    }

    pub fn alias(&self, alias: &str) -> Result<Self> {
        self.0.clone().alias(alias).map(Self)
    }

    pub fn column_names(&self) -> Vec<String> {
        self.arrow_schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect()
    }

    /// Agrega grupos a partir de expressões nativas do DataFusion.
    pub fn aggregate(&self, groups: Vec<Expr>, aggregates: Vec<Expr>) -> Result<Self> {
        let resolve = |list: Vec<Expr>| {
            list.into_iter()
                .map(|expression| self.resolve_nested_columns(expression))
                .collect::<Result<Vec<_>>>()
        };
        // A grouping column found by case keeps its typed name (`groupBy("DEPTID")`).
        let groups = groups
            .into_iter()
            .map(|expression| match &expression {
                Expr::Column(column) if !self.has_column(column) => {
                    let typed = column.name.clone();
                    let resolved = self.resolve_nested_columns(expression.clone())?;
                    Ok(match &resolved {
                        Expr::Column(found) if found.name != typed => resolved.alias(typed),
                        _ => resolved,
                    })
                }
                _ => self.resolve_named(expression),
            })
            .collect::<Result<Vec<_>>>()?;
        let aggregates = resolve(aggregates)?;
        self.0.clone().aggregate(groups, aggregates).map(Self)
    }

    pub fn group_by(&self, groups: Vec<Expr>) -> NativeGroupedData {
        NativeGroupedData {
            dataframe: self.0.clone(),
            groups,
        }
    }

    /// Acrescenta expressões de janela à projeção do DataFrame.
    pub fn with_window_columns(&self, expressions: Vec<Expr>) -> Result<Self> {
        let expressions = expressions
            .into_iter()
            .map(|expression| self.resolve_nested_columns(expression))
            .collect::<Result<Vec<_>>>()?;
        self.0.clone().window(expressions).map(Self)
    }

    pub fn sort(&self, expressions: Vec<SortExpr>) -> Result<Self> {
        let expressions = expressions
            .into_iter()
            .map(|mut sort| {
                sort.expr = self.resolve_nested_columns(sort.expr)?;
                Ok(sort)
            })
            .collect::<Result<Vec<_>>>()?;
        self.0.clone().sort(expressions).map(Self)
    }

    /// Sorts rows independently inside each existing physical partition.
    ///
    /// Unlike `sort`, this does not merge the partitions into a global order.
    pub fn sort_within_partitions(&self, expressions: Vec<SortExpr>) -> Result<Self> {
        if expressions.is_empty() {
            return Err(DataFusionError::Plan(
                "SortWithinPartitions requires at least one sort expression".into(),
            ));
        }
        let (state, input) = self.0.clone().into_parts();
        let plan = sort_within_partitions::Node::into_plan(input, expressions);
        Ok(Self(datafusion::dataframe::DataFrame::new(state, plan)))
    }

    pub fn limit(&self, skip: usize, fetch: Option<usize>) -> Result<Self> {
        self.0.clone().limit(skip, fetch).map(Self)
    }

    pub fn distinct(&self) -> Result<Self> {
        self.0.clone().distinct().map(Self)
    }

    /// Remove duplicatas por subset preservando uma linha de cada grupo.
    pub fn drop_duplicates(&self, subset: &[String]) -> Result<Self> {
        let names = self.column_names();
        let keys = if subset.is_empty() {
            names.clone()
        } else {
            subset.to_vec()
        };
        let key_set = keys
            .iter()
            .cloned()
            .collect::<std::collections::HashSet<_>>();
        if key_set.len() != keys.len() {
            return Err(DataFusionError::Plan(
                "dropDuplicates subset contains duplicate column names".into(),
            ));
        }
        let exact_column =
            |name: &str| Expr::Column(datafusion::common::Column::new_unqualified(name));
        let groups = keys
            .iter()
            .map(|name| exact_column(name))
            .collect::<Vec<_>>();
        let aggregates = names
            .iter()
            .filter(|name| !key_set.contains(*name))
            .map(|name| aggregate_functions::first_value(exact_column(name), vec![]).alias(name))
            .collect::<Vec<_>>();
        let grouped = self.0.clone().aggregate(groups, aggregates)?;
        if names.is_empty() {
            Ok(Self(grouped))
        } else {
            grouped
                .select(names.iter().map(|name| exact_column(name)))
                .map(Self)
        }
    }

    pub fn intersect(&self, other: &Self) -> Result<Self> {
        self.0.clone().intersect(other.0.clone()).map(Self)
    }

    pub fn intersect_distinct(&self, other: &Self) -> Result<Self> {
        self.0.clone().intersect_distinct(other.0.clone()).map(Self)
    }

    pub fn except(&self, other: &Self) -> Result<Self> {
        self.0.clone().except(other.0.clone()).map(Self)
    }

    pub fn except_distinct(&self, other: &Self) -> Result<Self> {
        self.0.clone().except_distinct(other.0.clone()).map(Self)
    }

    pub fn join_on(
        &self,
        right: &Self,
        join_type: JoinType,
        on: impl IntoIterator<Item = Expr>,
    ) -> Result<Self> {
        self.0
            .clone()
            .join_on(right.0.clone(), join_type, on)
            .map(Self)
    }

    /// Junta por colunas nomeadas e permite uma condição adicional.
    pub fn join_using(
        &self,
        right: &Self,
        join_type: JoinType,
        left_columns: &[&str],
        right_columns: &[&str],
        filter: Option<Expr>,
    ) -> Result<Self> {
        let mut right_frame = right.0.clone();
        // Spark joins two plans of the same relation without a condition
        // (df.crossJoin(df.select(...))); DataFusion rejects the repeated
        // qualified names, so the right side gets a fresh qualifier.
        let unconditional = matches!(filter, None | Some(Expr::Literal(_, _)));
        if unconditional && left_columns.is_empty() {
            let left_schema = self.0.schema();
            if right_frame
                .schema()
                .columns()
                .iter()
                .any(|column| column.relation.is_some() && left_schema.has_column(column))
            {
                static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
                let alias = format!(
                    "__spark_join_right_{}",
                    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                );
                right_frame = right_frame.alias(&alias)?;
            }
        }
        self.0
            .clone()
            .join(
                right_frame,
                join_type,
                left_columns,
                right_columns,
                filter,
            )
            .map(Self)
    }

    pub fn union(&self, other: &Self) -> Result<Self> {
        self.0.clone().union(other.0.clone()).map(Self)
    }

    pub fn union_by_name(&self, other: &Self) -> Result<Self> {
        self.0.clone().union_by_name(other.0.clone()).map(Self)
    }

    pub fn union_distinct(&self, other: &Self) -> Result<Self> {
        self.0.clone().union_distinct(other.0.clone()).map(Self)
    }

    pub fn union_by_name_distinct(&self, other: &Self) -> Result<Self> {
        self.0
            .clone()
            .union_by_name_distinct(other.0.clone())
            .map(Self)
    }

    pub async fn describe(&self) -> Result<Self> {
        self.0.clone().describe().await.map(Self)
    }

    /// Estatísticas `DataFrame.describe()` do Spark para colunas numéricas e texto.
    pub fn stat_describe(&self, requested_columns: &[String]) -> Result<Self> {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;

        let schema = self.arrow_schema();
        let requested = if requested_columns.is_empty() {
            schema
                .fields()
                .iter()
                .filter(|field| {
                    field.data_type().is_numeric()
                        || matches!(
                            field.data_type(),
                            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                        )
                })
                .map(|field| field.name().clone())
                .collect::<Vec<_>>()
        } else {
            requested_columns.to_vec()
        };

        for name in &requested {
            if !schema.fields().iter().any(|field| field.name() == name) {
                return Err(DataFusionError::Plan(format!(
                    "describe column {name} does not exist"
                )));
            }
        }

        let statistics = ["count", "mean", "stddev", "min", "max"];
        let mut result: Option<datafusion::dataframe::DataFrame> = None;
        for statistic in statistics {
            let mut expressions = vec![lit(statistic).alias("summary")];
            for name in &requested {
                let field = schema
                    .fields()
                    .iter()
                    .find(|field| field.name() == name)
                    .expect("requested columns were resolved above");
                let numeric = field.data_type().is_numeric();
                let expression = match statistic {
                    "count" => aggregate_functions::count(col(name)),
                    "mean" if numeric => aggregate_functions::avg(col(name)),
                    "stddev" if numeric => aggregate_functions::stddev(col(name)),
                    "min"
                        if numeric
                            || matches!(
                                field.data_type(),
                                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                            ) =>
                    {
                        aggregate_functions::min(col(name))
                    }
                    "max"
                        if numeric
                            || matches!(
                                field.data_type(),
                                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                            ) =>
                    {
                        aggregate_functions::max(col(name))
                    }
                    _ => lit(ScalarValue::Null),
                };
                expressions.push(
                    datafusion::logical_expr::expr_fn::cast(expression, DataType::Utf8).alias(name),
                );
            }
            let row = self.0.clone().aggregate(vec![], expressions)?;
            result = Some(match result {
                Some(previous) => previous.union(row)?,
                None => row,
            });
        }
        result
            .map(Self)
            .ok_or_else(|| DataFusionError::Internal("describe produced no rows".into()))
    }

    /// Estatísticas de `DataFrame.summary()`; cada linha permanece uma agregação lazy.
    pub fn stat_summary(&self, requested_statistics: &[String]) -> Result<Self> {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::common::ScalarValue;
        use datafusion::logical_expr::expr::Sort;

        let statistics = if requested_statistics.is_empty() {
            vec![
                "count".to_owned(),
                "mean".to_owned(),
                "stddev".to_owned(),
                "min".to_owned(),
                "25%".to_owned(),
                "50%".to_owned(),
                "75%".to_owned(),
                "max".to_owned(),
            ]
        } else {
            requested_statistics.to_vec()
        };
        for statistic in &statistics {
            let normalized = statistic.to_ascii_lowercase();
            if !matches!(
                normalized.as_str(),
                "count"
                    | "mean"
                    | "stddev"
                    | "min"
                    | "max"
                    | "count_distinct"
                    | "approx_count_distinct"
            ) && !parse_summary_percentile(&normalized).is_some()
            {
                return Err(DataFusionError::Plan(format!(
                    "unsupported summary statistic {statistic}"
                )));
            }
            if let Some(percentile) = parse_summary_percentile(&normalized) {
                if !(0.0..=1.0).contains(&percentile) {
                    return Err(DataFusionError::Plan(format!(
                        "summary percentile must be between 0% and 100%, received {statistic}"
                    )));
                }
            }
        }

        let schema = self.arrow_schema();
        let fields = schema.fields();
        let mut result: Option<datafusion::dataframe::DataFrame> = None;
        for statistic in statistics {
            let normalized = statistic.to_ascii_lowercase();
            let percentile = parse_summary_percentile(&normalized);
            let mut expressions = vec![lit(statistic.as_str()).alias("summary")];
            for field in fields {
                let name = field.name();
                let data_type = field.data_type();
                let numeric = data_type.is_numeric();
                let textual = matches!(
                    data_type,
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                );
                let supported = numeric || textual;
                let numeric_value = if numeric {
                    col(name)
                } else if textual {
                    datafusion::logical_expr::expr_fn::try_cast(col(name), DataType::Float64)
                } else {
                    lit(ScalarValue::Null)
                };
                let expression = match normalized.as_str() {
                    "count" if supported => aggregate_functions::count(col(name)),
                    "mean" if supported => aggregate_functions::avg(numeric_value.clone()),
                    "stddev" if supported => aggregate_functions::stddev(numeric_value.clone()),
                    "min" if numeric || textual => aggregate_functions::min(col(name)),
                    "max" if numeric || textual => aggregate_functions::max(col(name)),
                    "count_distinct" if supported => aggregate_functions::count_distinct(col(name)),
                    "approx_count_distinct" if supported => AggregateUDF::new_from_impl(
                        approx_count_distinct::ApproxCountDistinctFunction::new(),
                    )
                    .call(vec![col(name)]),
                    _ if percentile.is_some() && supported => {
                        let sort = Sort::new(numeric_value, true, true);
                        aggregate_functions::approx_percentile_cont(
                            sort,
                            lit(percentile.expect("parsed percentile")),
                            None,
                        )
                    }
                    _ => lit(ScalarValue::Null),
                };
                expressions.push(
                    datafusion::logical_expr::expr_fn::cast(expression, DataType::Utf8).alias(name),
                );
            }
            let row = self.0.clone().aggregate(vec![], expressions)?;
            result = Some(match result {
                Some(previous) => previous.union(row)?,
                None => row,
            });
        }
        result
            .map(Self)
            .ok_or_else(|| DataFusionError::Internal("summary produced no rows".into()))
    }

    /// Covariância amostral de duas colunas numéricas.
    pub fn stat_cov(&self, column1: &str, column2: &str) -> Result<Self> {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::logical_expr::expr_fn::cast;

        let x = scalar_functions::coalesce(vec![cast(col(column1), DataType::Float64), lit(0.0)]);
        let y = scalar_functions::coalesce(vec![cast(col(column2), DataType::Float64), lit(0.0)]);
        self.0
            .clone()
            .aggregate(
                vec![],
                vec![
                    scalar_functions::coalesce(vec![
                        aggregate_functions::covar_samp(x, y),
                        lit(0.0),
                    ])
                    .alias("cov"),
                ],
            )
            .map(Self)
    }

    /// Correlação de Pearson entre duas colunas numéricas.
    pub fn stat_corr(&self, column1: &str, column2: &str) -> Result<Self> {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::logical_expr::expr_fn::cast;

        let x = scalar_functions::coalesce(vec![cast(col(column1), DataType::Float64), lit(0.0)]);
        let y = scalar_functions::coalesce(vec![cast(col(column2), DataType::Float64), lit(0.0)]);
        self.0
            .clone()
            .aggregate(
                vec![],
                vec![
                    scalar_functions::coalesce(vec![
                        aggregate_functions::corr(x, y),
                        lit(f64::NAN),
                    ])
                    .alias("corr"),
                ],
            )
            .map(Self)
    }

    /// Use a query-specific planner while preserving Spark function registrations.
    pub fn with_query_planner(
        &self,
        planner: Arc<dyn datafusion::execution::context::QueryPlanner + Send + Sync>,
    ) -> Self {
        use datafusion::execution::FunctionRegistry;
        let (state, plan) = self.0.clone().into_parts();
        let mut next = datafusion::execution::SessionStateBuilder::new_from_existing(state.clone())
            .with_query_planner(planner)
            .build();
        for primary in [false, true] {
            for (key, function) in state.scalar_functions() {
                if (key == function.name()) == primary {
                    let _ = next.register_udf(function.clone());
                }
            }
            for (key, function) in state.aggregate_functions() {
                if (key == function.name()) == primary {
                    let _ = next.register_udaf(function.clone());
                }
            }
            for (key, function) in state.window_functions() {
                if (key == function.name()) == primary {
                    let _ = next.register_udwf(function.clone());
                }
            }
        }
        Self(datafusion::dataframe::DataFrame::new(next, plan))
    }

    /// Attach request-owned state to every physical task of this query only.
    pub fn with_execution_extension<T: Send + Sync + 'static>(&self, extension: Arc<T>) -> Self {
        let (mut state, plan) = self.0.clone().into_parts();
        state.config_mut().set_extension(extension);
        Self(datafusion::dataframe::DataFrame::new(state, plan))
    }

    /// Executa o plano e coleta os resultados como lotes colunares Arrow.
    ///
    /// Partitions still run in parallel, but their batches come back in
    /// partition order (not arrival order), so unordered results are stable
    /// and follow the plan's input order, as Spark's `collect` does.
    pub async fn collect(&self) -> Result<Vec<RecordBatch>> {
        Ok(self
            .0
            .clone()
            .collect_partitioned()
            .await?
            .into_iter()
            .flatten()
            .collect())
    }

    /// Executa a consulta preservando as fronteiras de partição do plano físico.
    pub async fn collect_partitioned(&self) -> Result<Vec<Vec<RecordBatch>>> {
        self.0.clone().collect_partitioned().await
    }

    /// Cria streams por partição para consumidores que precisam aplicar limites
    /// de memória enquanto materializam resultados.
    pub async fn execute_stream_partitioned(
        &self,
    ) -> Result<Vec<datafusion::physical_plan::SendableRecordBatchStream>> {
        self.0.clone().execute_stream_partitioned().await
    }

    pub async fn write_parquet(&self, path: &str) -> Result<Vec<RecordBatch>> {
        self.0
            .clone()
            .write_parquet(path, DataFrameWriteOptions::new(), None)
            .await
    }

    /// Write an AI-Lake file: standard Parquet tabular data plus an embedded
    /// HNSW index over `embedding_column` (List<Float32> or FixedSizeBinary).
    pub async fn write_ailake(
        &self,
        path: &str,
        embedding_column: &str,
        metric: &str,
    ) -> Result<Vec<RecordBatch>> {
        let batches = self.collect().await?;
        spark_ailake::write_ailake_batches(
            std::path::Path::new(path),
            &batches,
            embedding_column,
            metric,
        )?;
        Ok(batches)
    }

    /// Grava um arquivo ORC local usando `orc-rust`, sem JVM. O caminho aponta
    /// para um arquivo `.orc` (não para diretório Spark); suporte a tipos e
    /// codecs é limitado pela implementação atual do writer ORC.
    /// Write one ORC file at `path`: a local file or an object storage key.
    pub async fn write_orc(&self, path: &str) -> Result<Vec<RecordBatch>> {
        let batches = self.collect().await?;
        if spark_object_store::is_object_store_path(path) {
            // The ORC encoder writes to a file; stage it locally, then upload.
            let staging =
                std::env::temp_dir().join(format!("spark-rust-{}.orc", spark_delta::new_uuid()));
            let staged = staging.to_string_lossy().into_owned();
            let result = orc_writer::write_orc_file(&staged, self.arrow_schema(), &batches)
                .and_then(|()| {
                    std::fs::read(&staging).map_err(|e| {
                        DataFusionError::Execution(format!("cannot read staged ORC: {e}"))
                    })
                });
            let _ = std::fs::remove_file(&staging);
            let runtime = self.0.task_ctx().runtime_env();
            spark_object_store::put(&runtime, path, result?).await?;
            return Ok(batches);
        }
        let local_path = path.strip_prefix("file://").unwrap_or(path);
        if local_path.is_empty() || local_path.contains("://") {
            return Err(DataFusionError::Plan(format!(
                "native ORC writer supports local and object storage paths, got {path:?}"
            )));
        }
        orc_writer::write_orc_file(local_path, self.arrow_schema(), &batches)?;
        Ok(batches)
    }

    /// Local ORC write as Spark lays it out: one
    /// `part-NNNNN-<job>-c000<codec>.orc` per non-empty partition (one file
    /// when every partition is empty).
    pub async fn write_orc_dir(&self, root: &std::path::Path, codec: &str) -> Result<()> {
        let (_, extension) = orc_writer::orc_codec(codec)?;
        let schema = self.arrow_schema();
        let partitions = self.0.clone().collect_partitioned().await?;
        let job = uuid_v4_string();
        let mut written = false;
        for (index, batches) in partitions.iter().enumerate() {
            let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            if rows == 0 && (written || index + 1 < partitions.len()) {
                continue;
            }
            let file = root.join(format!("part-{index:05}-{job}-c000{extension}.orc"));
            orc_writer::write_orc_file_with(&file.to_string_lossy(), schema.clone(), batches, codec)?;
            written = true;
        }
        if !written {
            let file = root.join(format!("part-00000-{job}-c000{extension}.orc"));
            orc_writer::write_orc_file_with(&file.to_string_lossy(), schema, &[], codec)?;
        }
        Ok(())
    }

    /// Local `partitionBy` ORC write: rows grouped by the partition values
    /// into `col=value/` directories (NULL as `__HIVE_DEFAULT_PARTITION__`),
    /// each holding one file without the partition columns.
    pub async fn write_orc_partitioned(
        &self,
        root: &std::path::Path,
        partition_by: &[String],
        codec: &str,
    ) -> Result<()> {
        let (_, extension) = orc_writer::orc_codec(codec)?;
        let batches = self.collect().await?;
        let (data_schema, groups) = partition_groups(&self.arrow_schema(), &batches, partition_by)?;
        let job = uuid_v4_string();
        for (dir, batches) in groups {
            let dir = root.join(dir);
            std::fs::create_dir_all(&dir).map_err(|e| {
                DataFusionError::Execution(format!("cannot create {}: {e}", dir.display()))
            })?;
            let file = dir.join(format!("part-00000-{job}.c000{extension}.orc"));
            orc_writer::write_orc_file_with(&file.to_string_lossy(), data_schema.clone(), &batches, codec)?;
        }
        Ok(())
    }

    /// Spark's Avro write: one `part-NNNNN-<job>-c000<codec>.avro` per
    /// non-empty partition (`part-00000` when all are empty), or with
    /// `partitionBy` one `col=value/part-00000-<job>.c000<codec>.avro` per
    /// group; local output gets Hadoop's `.crc` files and `_SUCCESS`.
    pub async fn write_avro(
        &self,
        path: &str,
        partition_by: &[String],
        options: avro_writer::AvroWriteOptions,
    ) -> Result<()> {
        let remote = spark_object_store::is_object_store_path(path);
        let root = if remote { path } else { path.strip_prefix("file://").unwrap_or(path) };
        let root = root.trim_end_matches('/');
        let job = uuid_v4_string();
        let output = spark_names::spark_output_schema(&self.arrow_schema());
        let (schema, files) = {
            let mut attempts = 0_u8;
            loop {
                attempts += 1;
                let collected: Result<(SchemaRef, Vec<(String, Vec<RecordBatch>)>)> =
                    if partition_by.is_empty() {
                        match self.0.clone().collect_partitioned().await {
                            Ok(partitions) => {
                                let mut files = Vec::new();
                                for (index, batches) in partitions.into_iter().enumerate() {
                                    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
                                    if rows == 0 {
                                        continue;
                                    }
                                    files.push((format!("part-{index:05}-{job}-c000"), batches));
                                }
                                if files.is_empty() {
                                    files.push((format!("part-00000-{job}-c000"), Vec::new()));
                                }
                                Ok((output.clone(), files))
                            }
                            Err(e) => Err(e),
                        }
                    } else {
                        match self.collect().await {
                            Ok(batches) => {
                                let (schema, groups) =
                                    partition_groups(&output, &batches, partition_by)?;
                                let files = groups
                                    .into_iter()
                                    .map(|(dir, batches)| {
                                        (format!("{dir}/part-00000-{job}.c000"), batches)
                                    })
                                    .collect::<Vec<_>>();
                                Ok((schema, files))
                            }
                            Err(e) => Err(e),
                        }
                    };
                match collected {
                    Ok(res) => break res,
                    Err(e)
                        if attempts < 3
                            && e.to_string().contains("[SPARK_RUST_WRITE_FAILOVER]") =>
                    {
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
        };
        let writer = avro_writer::AvroWriter::new(&schema, options)?;
        let runtime = self.0.task_ctx().runtime_env();
        if !remote {
            std::fs::create_dir_all(root)
                .map_err(|e| DataFusionError::Execution(format!("cannot create {root}: {e}")))?;
        }
        for (name, batches) in files {
            let target = format!("{root}/{name}{}.avro", writer.extension());
            let bytes = writer.encode_file(&schema, &batches).map_err(|cause| {
                let shown = if remote { target.clone() } else { format!("file:{target}") };
                DataFusionError::Execution(format!(
                    "[_JVM_EXCEPTION:org.apache.spark.SparkException] [TASK_WRITE_FAILED] Task failed while writing rows to {shown}. SQLSTATE: 58030\nCaused by: {}",
                    if cause.starts_with("org.apache.") { cause } else { format!("org.apache.spark.sql.avro.IncompatibleSchemaException: {cause}") }
                ))
            })?;
            if remote {
                spark_object_store::put(&runtime, &target, bytes).await?;
                continue;
            }
            let file = std::path::Path::new(&target);
            if let Some(parent) = file.parent() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    DataFusionError::Execution(format!("cannot create {}: {e}", parent.display()))
                })?;
            }
            std::fs::write(file, bytes)
                .map_err(|e| DataFusionError::Execution(format!("cannot write {target}: {e}")))?;
            write_hadoop_crc(file)?;
        }
        let success = format!("{root}/_SUCCESS");
        if remote {
            spark_object_store::put(&runtime, &success, Vec::new()).await?;
        } else {
            std::fs::write(&success, [])
                .map_err(|e| DataFusionError::Execution(format!("cannot write {success}: {e}")))?;
            write_hadoop_crc(std::path::Path::new(&success))?;
        }
        Ok(())
    }

    pub async fn write_csv(&self, path: &str) -> Result<Vec<RecordBatch>> {
        self.0
            .clone()
            .write_csv(path, DataFrameWriteOptions::new(), None)
            .await
    }

    pub async fn write_json(&self, path: &str) -> Result<Vec<RecordBatch>> {
        self.0
            .clone()
            .write_json(path, DataFrameWriteOptions::new(), None)
            .await
    }

    /// Grava uma única coluna string UTF-8 como linhas de texto locais.
    /// O arquivo de dados e `_SUCCESS` ficam em um diretório novo, como no
    /// writer de arquivos Spark. Valores nulos emitem apenas o separador de
    /// linha, reproduzindo o `TextOutputWriter` do Spark.
    pub async fn write_text(&self, path: &str, line_sep: &str) -> Result<Vec<RecordBatch>> {
        self.write_text_with_options(path, line_sep, None).await
    }

    /// Grava texto local com o separador de linha e codec selecionados
    /// (`gzip`, `bzip2`, `deflate`, `lz4`, `snappy`), em
    /// `part-00000-<uuid>-c000.txt[.codec]`.
    pub async fn write_text_with_options(
        &self,
        path: &str,
        line_sep: &str,
        compression: Option<&str>,
    ) -> Result<Vec<RecordBatch>> {

        if line_sep.is_empty() {
            return Err(DataFusionError::Plan(
                "text data source lineSep cannot be empty".into(),
            ));
        }
        let compression = compression
            .map(str::to_ascii_lowercase)
            .filter(|codec| !matches!(codec.as_str(), "none" | "uncompressed"));
        if let Some(codec) = compression.as_deref() {
            if !matches!(codec, "gzip" | "gzipcodec" | "bzip2" | "deflate" | "lz4" | "snappy") {
                return Err(DataFusionError::Plan(format!(
                    "[CODEC_NOT_AVAILABLE.WITH_AVAILABLE_CODECS_SUGGESTION] The codec {codec} is not available. Available codecs are bzip2, deflate, uncompressed, snappy, none, lz4, gzip. SQLSTATE: 56038"
                )));
            }
        }
        let remote = spark_object_store::is_object_store_path(path);
        let local_path = path.strip_prefix("file://").unwrap_or(path);
        if local_path.is_empty() || (local_path.contains("://") && !remote) {
            return Err(DataFusionError::Plan(format!(
                "native text writer supports local and object storage paths, got {path:?}"
            )));
        }
        let schema = self.arrow_schema();
        if schema.fields().len() != 1
            || !matches!(
                schema.field(0).data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
        {
            return Err(DataFusionError::Plan(
                "text data source requires exactly one string column".into(),
            ));
        }

        let batches = self.collect().await?;
        if remote {
            let (extension, content) =
                text_file_content(&batches, line_sep, compression.as_deref())
                    .map_err(|error| DataFusionError::Execution(error.to_string()))?;
            // Unique name, so appends add a file next to the existing ones.
            let base = path.trim_end_matches('/');
            let runtime = self.0.task_ctx().runtime_env();
            let file = format!("{base}/part-00000-{}-c000.{extension}", spark_delta::new_uuid());
            spark_object_store::put(&runtime, &file, content).await?;
            spark_object_store::put(&runtime, &format!("{base}/_SUCCESS"), Vec::new()).await?;
            return Ok(batches);
        }
        let output_dir = std::path::Path::new(local_path);
        std::fs::create_dir_all(output_dir).map_err(|error| {
            DataFusionError::Execution(format!(
                "could not create text output directory {local_path:?}: {error}"
            ))
        })?;
        let result = (|| -> std::io::Result<()> {
            let (extension, content) =
                text_file_content(&batches, line_sep, compression.as_deref())?;
            let name = format!("part-00000-{}-c000.{extension}", uuid_v4_string());
            std::fs::write(output_dir.join(name), content)?;
            std::fs::File::create(output_dir.join("_SUCCESS"))?;
            Ok(())
        })();
        if let Err(error) = result {
            let _ = std::fs::remove_dir_all(output_dir);
            return Err(DataFusionError::Execution(format!(
                "could not write text output at {local_path:?}: {error}"
            )));
        }
        Ok(batches)
    }

    /// Grava em um formato de arquivo nativo do DataFusion, mantendo a execução
    /// no motor Rust e aceitando colunas de particionamento/ordenação Connect.
    pub async fn write_to_path(
        &self,
        format: &str,
        path: &str,
        partition_by: Vec<String>,
        sort_by: Vec<String>,
    ) -> Result<Vec<RecordBatch>> {
        self.write_to_path_with_options(format, path, partition_by, sort_by, None)
            .await
    }

    /// Grava em formato nativo com opções de writer suportadas pelo DataFusion.
    /// Para CSV, `None` mantém o default do Spark, `header=false`.
    pub async fn write_to_path_with_options(
        &self,
        format: &str,
        path: &str,
        partition_by: Vec<String>,
        sort_by: Vec<String>,
        csv_options: Option<CsvOptions>,
    ) -> Result<Vec<RecordBatch>> {
        self.write_to_path_with_codec(format, path, partition_by, sort_by, csv_options, None)
            .await
    }

    /// Like `write_to_path_with_options`, with Spark's Parquet `compression`
    /// option (snappy when unset, as Spark). Local output files are named as
    /// Spark names them: `part-00000-<uuid>-c000.snappy.parquet`.
    pub async fn write_to_path_with_codec(
        &self,
        format: &str,
        path: &str,
        partition_by: Vec<String>,
        sort_by: Vec<String>,
        csv_options: Option<CsvOptions>,
        compression: Option<&str>,
    ) -> Result<Vec<RecordBatch>> {
        self.write_to_path_with_parquet(format, path, partition_by, sort_by, csv_options, compression, None)
            .await
    }

    /// [`Self::write_to_path_with_codec`] with Spark's Parquet write confs.
    #[allow(clippy::too_many_arguments)]
    pub async fn write_to_path_with_parquet(
        &self,
        format: &str,
        path: &str,
        partition_by: Vec<String>,
        sort_by: Vec<String>,
        csv_options: Option<CsvOptions>,
        compression: Option<&str>,
        parquet_options: Option<&spark_parquet_write::ParquetWriteOptions>,
    ) -> Result<Vec<RecordBatch>> {
        let parquet_options = parquet_options.cloned().unwrap_or_default();
        let lower_format = format.to_ascii_lowercase();
        let local_root = (!path.contains("://") || path.starts_with("file://"))
            .then(|| std::path::PathBuf::from(path.strip_prefix("file://").unwrap_or(path)));
        let existing = local_root
            .as_deref()
            .map(spark_output_files)
            .unwrap_or_default();
        // CSV and JSON: Spark's text codecs, as file suffixes.
        let text_codec = if lower_format == "csv" || lower_format == "json" {
            use datafusion::common::parsers::CompressionTypeVariant as C;
            match compression.unwrap_or("none").to_ascii_lowercase().as_str() {
                "none" | "uncompressed" => Some((C::UNCOMPRESSED, "")),
                "gzip" => Some((C::GZIP, ".gz")),
                "bzip2" => Some((C::BZIP2, ".bz2")),
                // Compressed after the write (see `hadoop_codec`).
                "deflate" => Some((C::UNCOMPRESSED, ".deflate")),
                "lz4" => Some((C::UNCOMPRESSED, ".lz4")),
                "snappy" => Some((C::UNCOMPRESSED, ".snappy")),
                other => {
                    return Err(DataFusionError::Plan(format!(
                        "[CODEC_NOT_AVAILABLE.WITH_AVAILABLE_CODECS_SUGGESTION] The codec {other} is not available. Available codecs are bzip2, deflate, uncompressed, snappy, none, lz4, gzip. SQLSTATE: 56038"
                    )));
                }
            }
        } else {
            None
        };
        let hadoop = text_codec
            .is_some()
            .then(|| compression.and_then(hadoop_codec::Codec::from_name))
            .flatten();
        let compression = if text_codec.is_some() { None } else { compression };
        let (parquet_codec, codec_suffix) = match compression
            .unwrap_or("snappy")
            .to_ascii_lowercase()
            .as_str()
        {
            "none" | "uncompressed" => ("uncompressed", ""),
            "snappy" => ("snappy", ".snappy"),
            "gzip" => ("gzip(6)", ".gz"),
            "zstd" => ("zstd(3)", ".zstd"),
            "lz4" => ("lz4", ".lz4hadoop"),
            "lz4_raw" | "lz4raw" => ("lz4_raw", ".lz4raw"),
            "brotli" => ("brotli(1)", ".br"),
            other => {
                return Err(DataFusionError::Plan(format!(
                    "[CODEC_NOT_AVAILABLE.WITH_AVAILABLE_CODECS_SUGGESTION] The codec {other} is not available. Available codecs are brotli, uncompressed, lzo, snappy, lz4_raw, none, zstd, lz4, gzip. SQLSTATE: 56038"
                )));
            }
        };
        let text_compression = text_codec.map(|(codec, _)| codec);
        let codec_suffix = text_codec.map_or(codec_suffix, |(_, suffix)| suffix);
        let extension = match lower_format.as_str() {
            "parquet" => Some(format!("{codec_suffix}.parquet")),
            "csv" => Some(format!(".csv{codec_suffix}")),
            "json" => Some(format!(".json{codec_suffix}")),
            _ => None,
        };
        let written = self
            .write_to_path_inner(
                format,
                path,
                partition_by,
                sort_by,
                csv_options,
                parquet_codec,
                text_compression,
                extension.as_deref(),
                hadoop,
                &parquet_options,
            )
            .await?;
        if let Some(root) = local_root.filter(|root| root.is_dir()) {
            let Some(extension) = extension else {
                return Ok(written);
            };
            let job = uuid_v4_string();
            let mut fresh = spark_output_files(&root)
                .into_iter()
                .filter(|file| !existing.contains(file))
                .collect::<Vec<_>>();
            fresh.sort();
            for (index, file) in fresh.iter().enumerate() {
                let index = spark_parquet_write::partition_of(file).unwrap_or(index);
                // Spark writes `<uuid>.c000` inside partition directories.
                let separator = if file.parent() == Some(root.as_path()) { '-' } else { '.' };
                let target = file.with_file_name(format!(
                    "part-{index:05}-{job}{separator}c000{extension}"
                ));
                let moved = match hadoop {
                    Some(codec) => std::fs::read(file)
                        .and_then(|data| codec.compress(&data))
                        .and_then(|packed| std::fs::write(&target, packed))
                        .and_then(|()| std::fs::remove_file(file)),
                    None => std::fs::rename(file, &target),
                };
                moved.map_err(|error| {
                    DataFusionError::Execution(format!(
                        "could not name output file {}: {error}",
                        file.display()
                    ))
                })?;
                write_hadoop_crc(&target)?;
            }
            let success = root.join("_SUCCESS");
            if success.exists() {
                write_hadoop_crc(&success)?;
            }
        }
        Ok(written)
    }

    async fn write_to_path_inner(
        &self,
        format: &str,
        path: &str,
        partition_by: Vec<String>,
        sort_by: Vec<String>,
        csv_options: Option<CsvOptions>,
        parquet_codec: &str,
        text_compression: Option<datafusion::common::parsers::CompressionTypeVariant>,
        remote_extension: Option<&str>,
        remote_codec: Option<hadoop_codec::Codec>,
        parquet_options: &spark_parquet_write::ParquetWriteOptions,
    ) -> Result<Vec<RecordBatch>> {
        let lower_format = format.to_ascii_lowercase();
        let text_layout_supported = partition_by.is_empty() && sort_by.is_empty();
        let all_partitioned = !partition_by.is_empty()
            && self.0.schema().fields().iter().all(|field| {
                partition_by
                    .iter()
                    .any(|name| name.eq_ignore_ascii_case(field.name()))
            });
        if all_partitioned {
            return Err(DataFusionError::Plan(
                "[ALL_PARTITION_COLUMNS_NOT_ALLOWED] Cannot use all columns for partition columns. SQLSTATE: KD005".into(),
            ));
        }
        // Spark writes NULL partition values to `col=__HIVE_DEFAULT_PARTITION__`;
        // DataFusion's writer rejects NULLs and that name, so local writes
        // use a stand-in directory renamed afterwards.
        const NULL_STAND_IN: &str = "__spark_rust_null_partition__";
        let local = !path.contains("://") || path.starts_with("file://");
        let rename_nulls = local && !partition_by.is_empty();
        let mut frame = self.0.clone();
        for name in partition_by.iter().filter(|_| local) {
            let nullable = frame
                .schema()
                .qualified_field_with_unqualified_name(name)
                .is_ok_and(|(_, field)| field.is_nullable());
            if nullable {
                let column = Expr::Column(datafusion::common::Column::from_name(name))
                    .cast_to(&DataType::Utf8, frame.schema())?;
                frame = frame.with_column(
                    name,
                    datafusion::functions::expr_fn::coalesce(vec![column, lit(NULL_STAND_IN)]),
                )?;
            }
        }
        // View types land in the Parquet Arrow-schema hint; files written
        // with them fail to merge with plain Utf8 files of the same table.
        let viewed = frame.schema().fields().iter().any(|field| {
            spark_parquet_write::without_views(field.data_type()) != *field.data_type()
        });
        if viewed {
            let columns = frame
                .schema()
                .iter()
                .map(|(qualifier, field)| {
                    let column = Expr::Column(datafusion::common::Column::from((qualifier, field)));
                    let plain = spark_parquet_write::without_views(field.data_type());
                    let column = if plain == *field.data_type() {
                        column
                    } else {
                        column.cast_to(&plain, frame.schema())?
                    };
                    Ok(column.alias(field.name()))
                })
                .collect::<Result<Vec<_>>>()?;
            frame = frame.select(columns)?;
        }
        // Spark's Parquet encoding: INT96 / millisecond TIMESTAMPs, rebased
        // datetimes, and its footer metadata.
        let spark_parquet_layout = local && partition_by.is_empty() && sort_by.is_empty();
        let mut parquet_metadata = std::collections::HashMap::new();
        if lower_format == "parquet" {
            frame = parquet_options.prepare(frame, spark_parquet_layout, &partition_by)?;
            let file_schema = datafusion::arrow::datatypes::Schema::new(
                frame
                    .schema()
                    .fields()
                    .iter()
                    .filter(|field| !partition_by.contains(field.name()))
                    .cloned()
                    .collect::<Vec<_>>(),
            );
            parquet_metadata = parquet_options
                .key_value_metadata(&file_schema)
                .into_iter()
                .map(|(key, value)| (key, Some(value)))
                .collect();
        }
        let sort_by: Vec<_> = sort_by
            .iter()
            .map(|name| col(name).sort(true, true))
            .collect();
        // Output is staged under `_temporary/<uuid>` (hidden from readers)
        // and moved into place only once the whole job succeeded, as Spark's
        // file commit protocol does: a failed job leaves no partial files. A
        // write cut by a cluster master failover runs again in a fresh
        // staging directory.
        let local_root = std::path::PathBuf::from(path.strip_prefix("file://").unwrap_or(path));
        let remote = spark_object_store::is_object_store_path(path);
        let staging_parent = if local {
            Some(format!("{}/_temporary", local_root.display()))
        } else if remote {
            Some(format!("{}/_temporary", path.trim_end_matches('/')))
        } else {
            None
        };
        let runtime = self.0.task_ctx().runtime_env();
        let mut attempts = 0;
        let written = loop {
            attempts += 1;
            let staged = staging_parent
                .as_ref()
                .map(|parent| format!("{parent}/{}/", uuid_v4_string()));
            let target = staged.clone().unwrap_or_else(|| path.to_string());
            let options = DataFrameWriteOptions::new()
                .with_single_file_output(false)
                .with_partition_by(partition_by.clone())
                .with_sort_by(sort_by.clone());
            let frame = frame.clone();
            let result = match format.to_ascii_lowercase().as_str() {
                // Spark's layout: a file per partition, named by its id.
                "parquet" if spark_parquet_layout => {
                    spark_parquet_write::write_partitions(frame, &target, parquet_codec, parquet_options).await
                }
                "parquet" => {
                    let mut parquet = datafusion::config::TableParquetOptions::default();
                    parquet.global.compression = Some(parquet_codec.parse()?);
                    parquet.global.skip_arrow_metadata = true;
                    parquet.key_value_metadata = parquet_metadata.clone();
                    frame.write_parquet(&target, options, Some(parquet)).await
                }
                "csv" => {
                    let mut csv_options = csv_options
                        .clone()
                        .unwrap_or_else(|| CsvOptions::default().with_has_header(false));
                    if let Some(codec) = text_compression {
                        csv_options.compression = codec;
                    }
                    frame.write_csv(&target, options, Some(csv_options)).await
                }
                "json" => {
                    let mut json = datafusion::config::JsonOptions::default();
                    if let Some(codec) = text_compression {
                        json.compression = codec;
                    }
                    frame.write_json(&target, options, Some(json)).await
                }
                "text" if text_layout_supported => self.write_text(&target, "\n").await,
                "text" => Err(DataFusionError::Plan(
                    "native text writer does not support partitioning or sorting".into(),
                )),
                other => Err(DataFusionError::Plan(format!(
                    "native file writer does not support format {other}"
                ))),
            };
            let result = match (result, &staged) {
                (Ok(written), Some(dir)) if remote => {
                    match spark_object_store::promote(&runtime, dir, path, remote_extension, remote_codec).await {
                        // Spark marks a completed job output with an empty `_SUCCESS`.
                        Ok(()) if remote_extension.is_some() => spark_object_store::put(
                            &runtime,
                            &format!("{}/_SUCCESS", path.trim_end_matches('/')),
                            Vec::new(),
                        )
                        .await
                        .map(|()| written),
                        other => other.map(|()| written),
                    }
                }
                (Ok(written), Some(dir)) => {
                    promote_staged_output(std::path::Path::new(dir), &local_root)
                        .map(|()| written)
                        .map_err(|error| {
                            DataFusionError::Execution(format!(
                                "could not commit the output under {path:?}: {error}"
                            ))
                        })
                }
                (result, _) => result,
            };
            if let Some(dir) = &staged {
                if remote {
                    let _ = spark_object_store::delete_all(&runtime, dir.trim_end_matches('/')).await;
                } else {
                    let _ = std::fs::remove_dir_all(dir);
                }
            }
            match result {
                Ok(written) => break written,
                // Marker of a write cut by a master failover (see Ballista's
                // `WRITE_FAILOVER`); the staged attempt was discarded.
                Err(error)
                    if staged.is_some()
                        && attempts < 3
                        && error.to_string().contains("[SPARK_RUST_WRITE_FAILOVER]") =>
                {
                    continue;
                }
                Err(error) => {
                    if let (Some(parent), false) = (&staging_parent, remote) {
                        let _ = std::fs::remove_dir(parent);
                    }
                    return Err(error);
                }
            }
        };
        if let (Some(parent), false) = (&staging_parent, remote) {
            // Left in place while another job still stages files here.
            let _ = std::fs::remove_dir(parent);
        }
        if local && matches!(format.to_ascii_lowercase().as_str(), "parquet" | "csv" | "json") {
            // Spark marks a completed job output with an empty `_SUCCESS`.
            let root = std::path::Path::new(path.strip_prefix("file://").unwrap_or(path));
            if root.is_dir() {
                std::fs::File::create(root.join("_SUCCESS")).map_err(|error| {
                    DataFusionError::Execution(format!(
                        "could not create _SUCCESS under {path:?}: {error}"
                    ))
                })?;
            }
        }
        if rename_nulls {
            let root = std::path::Path::new(path.strip_prefix("file://").unwrap_or(path));
            rename_null_partitions(root, NULL_STAND_IN).map_err(|error| {
                DataFusionError::Execution(format!(
                    "could not name NULL partitions under {path:?}: {error}"
                ))
            })?;
        }
        Ok(written)
    }

    /// Durable commit ledger for idempotent writes across scheduler leader
    /// failovers: if `commit_id` is already recorded under
    /// `<target>/_spark_rust_commits/<commit_id>.json`, returns immediately
    /// without duplicating output files; otherwise performs a staged write and
    /// atomically records `commit_id` upon promotion.
    pub async fn write_to_path_idempotent(
        &self,
        format: &str,
        path: &str,
        commit_id: &str,
        partition_by: Vec<String>,
        sort_by: Vec<String>,
        csv_options: Option<CsvOptions>,
    ) -> Result<Vec<RecordBatch>> {
        let ledger = WriteCommitLedger::for_path(path);
        let runtime = self.0.task_ctx().runtime_env();
        if ledger.is_committed(&runtime, commit_id).await {
            return Ok(Vec::new());
        }
        let written = self
            .write_to_path_with_options(format, path, partition_by, sort_by, csv_options)
            .await?;
        ledger.record_commit(&runtime, commit_id, format).await?;
        Ok(written)
    }

    /// Write one native file at the exact destination. Streaming append uses
    /// this to stage a complete batch and atomically publish one file per batch.
    pub async fn write_single_file_to_path_with_options(
        &self,
        format: &str,
        path: &str,
        csv_options: Option<CsvOptions>,
    ) -> Result<Vec<RecordBatch>> {
        let options = DataFrameWriteOptions::new().with_single_file_output(true);
        match format.to_ascii_lowercase().as_str() {
            "parquet" => {
                // Spark's default codec (DataFusion's is zstd).
                let mut parquet = datafusion::config::TableParquetOptions::default();
                parquet.global.compression = Some("snappy".parse()?);
                self.0.clone().write_parquet(path, options, Some(parquet)).await
            }
            "csv" => {
                let csv_options =
                    csv_options.unwrap_or_else(|| CsvOptions::default().with_has_header(false));
                self.0
                    .clone()
                    .write_csv(path, options, Some(csv_options))
                    .await
            }
            "json" => self.0.clone().write_json(path, options, None).await,
            other => Err(DataFusionError::Plan(format!(
                "native single-file writer does not support format {other}"
            ))),
        }
    }

    /// Devolve a representação do plano lógico ainda não executado.
    pub fn logical_plan(&self) -> &datafusion::logical_expr::LogicalPlan {
        self.0.logical_plan()
    }

    /// Explica o plano com os estágios lógico e físico planejados pelo DataFusion.
    pub async fn explain_string(&self, verbose: bool) -> Result<String> {
        let batches = self.0.clone().explain(verbose, false)?.collect().await?;
        datafusion::arrow::util::pretty::pretty_format_batches(&batches)
            .map(|formatted| formatted.to_string())
            .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))
    }

    /// `Dataset.explain(mode)` text with Spark's section headers. Mode is
    /// Spark Connect's ExplainMode: 1 simple, 2 extended, 3 codegen, 4 cost,
    /// 5 formatted. The plan bodies are DataFusion's.
    pub async fn spark_explain_string(&self, mode: i32) -> Result<String> {
        let physical = self.physical_plan_string().await?;
        let physical = physical.trim_end();
        let logical = self.0.logical_plan().display_indent().to_string();
        let optimized = self
            .0
            .clone()
            .into_optimized_plan()?
            .display_indent()
            .to_string();
        let analyzed_schema = self
            .0
            .schema()
            .fields()
            .iter()
            .map(|field| format!("{}: {}", field.name(), field.data_type()))
            .collect::<Vec<_>>()
            .join(", ");
        Ok(match mode {
            2 => format!(
                "== Parsed Logical Plan ==\n{logical}\n\n== Analyzed Logical Plan ==\n{analyzed_schema}\n{logical}\n\n== Optimized Logical Plan ==\n{optimized}\n\n== Physical Plan ==\n{physical}\n"
            ),
            3 => format!("Found 0 WholeStageCodegen subtrees.\n\n== Physical Plan ==\n{physical}\n\n"),
            4 => format!(
                "== Optimized Logical Plan ==\n{optimized}\n\n== Physical Plan ==\n{physical}\n\n"
            ),
            5 => {
                let nodes = physical
                    .lines()
                    .enumerate()
                    .map(|(index, line)| format!("({}) {}", index + 1, line.trim()))
                    .collect::<Vec<_>>()
                    .join("\n\n");
                format!("== Physical Plan ==\n{physical}\n\n\n{nodes}\n\n")
            }
            _ => format!("== Physical Plan ==\n{physical}\n\n"),
        })
    }

    /// The physical plan as indented text.
    pub async fn physical_plan_string(&self) -> Result<String> {
        let plan = self.0.clone().create_physical_plan().await?;
        let text = datafusion::physical_plan::displayable(plan.as_ref())
            .indent(false)
            .to_string();
        Ok(text)
    }

    /// Returns the planned output partition count without executing input rows.
    pub async fn output_partition_count(&self) -> Result<usize> {
        let physical_plan = self.0.clone().create_physical_plan().await?;
        Ok(physical_plan.output_partitioning().partition_count())
    }

    pub fn schema(&self) -> &datafusion::common::DFSchema {
        self.0.schema()
    }

    /// Schema Arrow sem qualifiers internos do plano DataFusion.
    /// Output schema after the analyzer: the Spark rules change result types
    /// (`3 / 2` is DOUBLE), so the unanalyzed plan's schema can be wrong.
    pub fn arrow_schema(&self) -> SchemaRef {
        self.checked_arrow_schema()
            .unwrap_or_else(|_| Arc::new(self.0.schema().as_arrow().clone()))
    }

    /// [`Self::arrow_schema`], failing where Spark's analysis fails for a
    /// schema request too: a TIME function while the TIME type is off.
    pub fn checked_arrow_schema(&self) -> Result<SchemaRef> {
        let (state, plan) = self.0.clone().into_parts();
        match state
            .analyzer()
            .execute_and_check(plan, state.config_options(), |_, _| {})
        {
            Ok(plan) => Ok(Arc::new(plan.schema().as_arrow().clone())),
            Err(error) if error.to_string().contains("[UNSUPPORTED_TIME_TYPE]") => Err(error),
            Err(_) => Ok(Arc::new(self.0.schema().as_arrow().clone())),
        }
    }
}

/// Lines of a one-string-column result, as Spark's text writer emits them
/// (nulls write only the separator), optionally gzip-compressed.
fn text_file_content(
    batches: &[RecordBatch],
    line_sep: &str,
    codec: Option<&str>,
) -> std::io::Result<(&'static str, Vec<u8>)> {
    use std::io::Write;
    let mut content = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            match ScalarValue::try_from_array(batch.column(0), row)
                .map_err(|error| std::io::Error::other(error.to_string()))?
            {
                ScalarValue::Utf8(Some(value))
                | ScalarValue::LargeUtf8(Some(value))
                | ScalarValue::Utf8View(Some(value)) => content.write_all(value.as_bytes())?,
                value if value.is_null() => {}
                value => {
                    return Err(std::io::Error::other(format!(
                        "text data source requires string values, received {value:?}"
                    )));
                }
            }
            content.write_all(line_sep.as_bytes())?;
        }
    }
    match codec {
        Some("gzip" | "gzipcodec") => {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(&content)?;
            Ok(("txt.gz", encoder.finish()?))
        }
        Some("bzip2") => {
            let mut encoder =
                bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::default());
            encoder.write_all(&content)?;
            Ok(("txt.bz2", encoder.finish()?))
        }
        Some(name) => match hadoop_codec::Codec::from_name(name) {
            Some(codec) => {
                let extension = match codec {
                    hadoop_codec::Codec::Lz4 => "txt.lz4",
                    hadoop_codec::Codec::Snappy => "txt.snappy",
                    _ => "txt.deflate",
                };
                Ok((extension, codec.compress(&content)?))
            }
            None => Err(std::io::Error::other(format!("unknown text codec {name}"))),
        },
        None => Ok(("txt", content)),
    }
}

/// The data file a single-file text write left in `dir`.
pub fn text_part_file(dir: &std::path::Path) -> Option<std::path::PathBuf> {
    std::fs::read_dir(dir)
        .ok()?
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.file_name().is_some_and(|name| name.to_string_lossy().starts_with("part-")))
}

/// Plano de agregação por grupos, equivalente à etapa `groupBy(...).agg(...)`.
pub struct NativeGroupedData {
    dataframe: datafusion::dataframe::DataFrame,
    groups: Vec<Expr>,
}

impl NativeGroupedData {
    pub fn agg(self, expressions: Vec<Expr>) -> Result<NativeQuery> {
        self.dataframe
            .aggregate(self.groups, expressions)
            .map(NativeQuery)
    }
}

/// Spark's `ExternalCatalogUtils.escapePathName` for partition values.
/// `expr` typed as nullable (Spark's partition columns, for one).
pub fn spark_nullable_expr(expr: Expr) -> Expr {
    spark_cast_rules::spark_nullable(expr)
}

/// Rows grouped by their `partitionBy` values into `col=value/...`
/// directory names (NULL as `__HIVE_DEFAULT_PARTITION__`), each group
/// without the partition columns.
fn partition_groups(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    partition_by: &[String],
) -> Result<(SchemaRef, std::collections::BTreeMap<String, Vec<RecordBatch>>)> {
    use datafusion::arrow::array::{Array, AsArray, UInt32Array};
    let key_indices = partition_by
        .iter()
        .map(|name| {
            schema
                .fields()
                .iter()
                .position(|f| f.name().eq_ignore_ascii_case(name))
                .ok_or_else(|| {
                    DataFusionError::Plan(format!("partition column {name:?} not found"))
                })
        })
        .collect::<Result<Vec<_>>>()?;
    // Escaping turns '/' into %2F; '.'/'..' alone would still climb.
    if let Some(name) = partition_by
        .iter()
        .find(|name| name.is_empty() || *name == "." || *name == "..")
    {
        return Err(DataFusionError::Plan(format!(
            "invalid partition column name {name:?}"
        )));
    }
    let data_indices = (0..schema.fields().len())
        .filter(|i| !key_indices.contains(i))
        .collect::<Vec<_>>();
    let data_schema = Arc::new(schema.project(&data_indices)?);
    let mut groups: std::collections::BTreeMap<String, Vec<RecordBatch>> =
        Default::default();
    for batch in batches {
        let keys = key_indices
            .iter()
            .map(|&i| datafusion::arrow::compute::cast(batch.column(i), &DataType::Utf8))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let mut rows: std::collections::BTreeMap<String, Vec<u32>> = Default::default();
        for row in 0..batch.num_rows() {
            let dir = key_indices
                .iter()
                .zip(&keys)
                .map(|(&i, key)| {
                    let value = if key.is_null(row) {
                        "__HIVE_DEFAULT_PARTITION__".to_string()
                    } else {
                        spark_escape_path_name(key.as_string::<i32>().value(row))
                    };
                    format!("{}={value}", spark_escape_path_name(schema.field(i).name()))
                })
                .collect::<Vec<_>>()
                .join("/");
            rows.entry(dir).or_default().push(row as u32);
        }
        let data = batch.project(&data_indices)?;
        for (dir, rows) in rows {
            let indices = UInt32Array::from(rows);
            let columns = data
                .columns()
                .iter()
                .map(|c| datafusion::arrow::compute::take(c, &indices, None))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            groups
                .entry(dir)
                .or_default()
                .push(RecordBatch::try_new(data_schema.clone(), columns)?);
        }
    }
    Ok((data_schema, groups))
}

pub fn spark_escape_path_name(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        let special = matches!(
            ch,
            '\u{01}'..='\u{1F}'
                | '"'
                | '#'
                | '%'
                | '\''
                | '*'
                | '/'
                | ':'
                | '='
                | '?'
                | '\\'
                | '\u{7F}'
                | '{'
                | '['
                | ']'
                | '^'
        );
        if special {
            out.push_str(&format!("%{:02X}", ch as u32));
        } else {
            out.push(ch);
        }
    }
    out
}

/// `map_type` with its value field's nullability set.
fn map_with_value_nullability(map_type: DataType, nullable: bool) -> DataType {
    let DataType::Map(entries, sorted) = &map_type else {
        return map_type;
    };
    let DataType::Struct(kv) = entries.data_type() else {
        return map_type;
    };
    if kv.len() != 2 || kv[1].is_nullable() == nullable {
        return map_type;
    }
    let kv = vec![
        Arc::clone(&kv[0]),
        Arc::new(kv[1].as_ref().clone().with_nullable(nullable)),
    ];
    let entries = entries.as_ref().clone().with_data_type(DataType::Struct(kv.into()));
    DataType::Map(Arc::new(entries), *sorted)
}

/// Spark's `DataType.asNullable` applied to a field.
pub fn as_nullable_field(
    field: &datafusion::arrow::datatypes::Field,
) -> datafusion::arrow::datatypes::Field {
    let data_type = match field.data_type() {
        DataType::Struct(fields) => DataType::Struct(
            fields.iter().map(|f| Arc::new(as_nullable_field(f))).collect(),
        ),
        DataType::List(item) => DataType::List(Arc::new(as_nullable_field(item))),
        DataType::LargeList(item) => DataType::LargeList(Arc::new(as_nullable_field(item))),
        DataType::Map(entries, sorted) => {
            let entries = match entries.data_type() {
                DataType::Struct(kv) if kv.len() == 2 => entries.as_ref().clone().with_data_type(
                    DataType::Struct(
                        vec![
                            Arc::clone(&kv[0]),
                            Arc::new(as_nullable_field(&kv[1])),
                        ]
                        .into(),
                    ),
                ),
                _ => entries.as_ref().clone(),
            };
            DataType::Map(Arc::new(entries), *sorted)
        }
        other => other.clone(),
    };
    field.clone().with_data_type(data_type).with_nullable(true)
}

/// Spark's `DataType.equalsStructurally` with `ignoreNullability = true`:
/// same shape and leaf types, field names ignored.
fn equals_structurally(
    left: &datafusion::arrow::datatypes::DataType,
    right: &datafusion::arrow::datatypes::DataType,
) -> bool {
    use datafusion::arrow::datatypes::DataType;
    match (left, right) {
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.len() == b.len()
                && a.iter().zip(b.iter()).all(|(x, y)| equals_structurally(x.data_type(), y.data_type()))
        }
        (DataType::List(a), DataType::List(b))
        | (DataType::LargeList(a), DataType::LargeList(b)) => {
            equals_structurally(a.data_type(), b.data_type())
        }
        (DataType::Map(a, _), DataType::Map(b, _)) => equals_structurally(a.data_type(), b.data_type()),
        _ => left == right,
    }
}

/// Gives a structurally equal array the target type's field names and
/// nullability (the aggregate state keeps the start value's type).
fn relabel_like(
    array: datafusion::arrow::array::ArrayRef,
    target: &datafusion::arrow::datatypes::DataType,
) -> datafusion::common::Result<datafusion::arrow::array::ArrayRef> {
    use datafusion::arrow::array::{Array, AsArray, StructArray};
    use datafusion::arrow::datatypes::DataType;
    if array.data_type() == target {
        return Ok(array);
    }
    match target {
        DataType::Struct(fields) if matches!(array.data_type(), DataType::Struct(_)) => {
            let source = array.as_struct();
            let columns = source
                .columns()
                .iter()
                .zip(fields.iter())
                .map(|(column, field)| relabel_like(Arc::clone(column), field.data_type()))
                .collect::<datafusion::common::Result<Vec<_>>>()?;
            // ponytail: keeps the start type's nullability; a NULL in a NOT NULL
            // start field is an error (all states must share one type).
            Ok(Arc::new(StructArray::try_new(fields.clone(), columns, source.nulls().cloned())?))
        }
        _ => Ok(datafusion::arrow::compute::cast(&array, target)?),
    }
}

/// Durable commit ledger stored under `<target>/_spark_rust_commits/<commit_id>.json`.
///
/// Guarantees exactly-once semantics for idempotent writes re-submitted after a
/// scheduler leader failover (both on local filesystems and remote object stores).
pub struct WriteCommitLedger {
    root: String,
    remote: bool,
}

impl WriteCommitLedger {
    pub fn for_path(path: &str) -> Self {
        let remote = spark_object_store::is_object_store_path(path);
        let root = if remote {
            path.trim_end_matches('/').to_owned()
        } else {
            path.strip_prefix("file://")
                .or_else(|| path.strip_prefix("file:"))
                .unwrap_or(path)
                .trim_end_matches('/')
                .to_owned()
        };
        Self { root, remote }
    }

    fn sanitize_id(commit_id: &str) -> String {
        commit_id
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') {
                    c
                } else {
                    '_'
                }
            })
            .collect()
    }

    fn marker_path(&self, commit_id: &str) -> String {
        format!(
            "{}/_spark_rust_commits/{}.json",
            self.root,
            Self::sanitize_id(commit_id)
        )
    }

    pub async fn is_committed(
        &self,
        runtime: &Arc<datafusion::execution::runtime_env::RuntimeEnv>,
        commit_id: &str,
    ) -> bool {
        if commit_id.trim().is_empty() {
            return false;
        }
        let marker = self.marker_path(commit_id);
        if self.remote {
            spark_object_store::exists(runtime, &marker)
                .await
                .unwrap_or(false)
        } else {
            std::path::Path::new(&marker).is_file()
        }
    }

    pub async fn record_commit(
        &self,
        runtime: &Arc<datafusion::execution::runtime_env::RuntimeEnv>,
        commit_id: &str,
        format: &str,
    ) -> Result<()> {
        if commit_id.trim().is_empty() {
            return Ok(());
        }
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        let payload = format!(
            "{{\"commit_id\":\"{}\",\"format\":\"{}\",\"committed_at_ms\":{now_ms}}}\n",
            Self::sanitize_id(commit_id),
            format
        );
        let marker = self.marker_path(commit_id);
        if self.remote {
            spark_object_store::put(runtime, &marker, payload.into_bytes()).await
        } else {
            let path = std::path::Path::new(&marker);
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    DataFusionError::Execution(format!(
                        "could not create commit ledger directory {}: {e}",
                        parent.display()
                    ))
                })?;
            }
            let tmp = path.with_extension(format!("json.{}.tmp", uuid_v4_string()));
            std::fs::write(&tmp, payload.as_bytes()).map_err(|e| {
                DataFusionError::Execution(format!(
                    "could not write commit ledger marker {}: {e}",
                    tmp.display()
                ))
            })?;
            std::fs::rename(&tmp, path).map_err(|e| {
                let _ = std::fs::remove_file(&tmp);
                DataFusionError::Execution(format!(
                    "could not commit ledger marker {}: {e}",
                    path.display()
                ))
            })?;
            Ok(())
        }
    }
}

#[cfg(test)]
mod write_commit_ledger_tests {
    use super::*;

    #[tokio::test]
    async fn idempotent_write_skips_duplicate_commit_id() {
        let session = NativeSession::new();
        let dir = std::env::temp_dir().join(format!("spark_rust_ledger_{}", uuid_v4_string()));
        let dir_str = dir.to_string_lossy().into_owned();
        let query = session.sql("SELECT 1 AS a, 'x' AS b").await.unwrap();
        query
            .write_to_path_idempotent(
                "parquet",
                &dir_str,
                "op-failover-123",
                Vec::new(),
                Vec::new(),
                None,
            )
            .await
            .expect("first idempotent write ok");

        let count_parquet = || -> usize {
            std::fs::read_dir(&dir)
                .unwrap()
                .flatten()
                .filter(|e| e.path().extension().is_some_and(|ext| ext == "parquet"))
                .count()
        };
        let first_count = count_parquet();
        assert!(first_count >= 1);

        // Re-submitting with the same commit_id must be a no-op (no duplicate files)
        query
            .write_to_path_idempotent(
                "parquet",
                &dir_str,
                "op-failover-123",
                Vec::new(),
                Vec::new(),
                None,
            )
            .await
            .expect("duplicate commit_id is idempotent no-op");
        assert_eq!(count_parquet(), first_count);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
