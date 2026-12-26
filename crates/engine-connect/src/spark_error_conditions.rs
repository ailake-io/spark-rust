//! Spark 4.3.0's error conditions (`error-conditions.json`) for the classes
//! this engine raises: Spark's SQLSTATE, its exact message layout and the
//! message parameters PySpark exposes through `getMessageParameters()`.
//! Regenerate the table from the Spark jar's `error/error-conditions.json`
//! when new classes are raised (subclasses join their main message with " ").

enum Piece<'a> {
    Text(&'a str),
    Param(&'a str),
}

/// A template's literal texts and `<parameter>` names, without empty texts.
fn pieces(template: &str) -> Vec<Piece<'_>> {
    let mut pieces = Vec::new();
    let (mut text_from, mut search_from) = (0, 0);
    while let Some(open) = template[search_from..].find('<').map(|at| at + search_from) {
        let name = template[open + 1..]
            .find('>')
            .map(|close| &template[open + 1..open + 1 + close])
            .filter(|name| {
                !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            });
        let Some(name) = name else {
            search_from = open + 1;
            continue;
        };
        if open > text_from {
            pieces.push(Piece::Text(&template[text_from..open]));
        }
        pieces.push(Piece::Param(name));
        text_from = open + name.len() + 2;
        search_from = text_from;
    }
    if text_from < template.len() {
        pieces.push(Piece::Text(&template[text_from..]));
    }
    pieces
}

/// End of `text` matched at `from` in `message`; a whitespace run of `text`
/// matches any whitespace run (the engine writes one line, Spark several).
fn text_end(message: &str, from: usize, text: &str) -> Option<usize> {
    let mut at = from;
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        let rest = &message[at..];
        if c.is_whitespace() {
            while chars.peek().is_some_and(|c| c.is_whitespace()) {
                chars.next();
            }
            let trimmed = rest.trim_start();
            if trimmed.len() == rest.len() {
                return None;
            }
            at += rest.len() - trimmed.len();
        } else {
            if !rest.starts_with(c) {
                return None;
            }
            at += c.len_utf8();
        }
    }
    Some(at)
}

/// Adjacent parameters (`<error><hint>`): the first one takes the text.
fn assign<'t>(values: &mut Vec<(&'t str, String)>, pending: &mut Vec<&'t str>, value: &str) {
    for (index, name) in pending.drain(..).enumerate() {
        values.push((
            name,
            if index == 0 {
                value.to_owned()
            } else {
                String::new()
            },
        ));
    }
}

/// The template's parameter values in `body`, None when it does not follow it.
fn parameters<'t>(template: &'t str, body: &str) -> Option<Vec<(&'t str, String)>> {
    // ponytail: O(len^2) scan per parameter; long bodies keep the engine text.
    if body.len() > 16 * 1024 {
        return None;
    }
    let body = body.trim_end();
    let pieces = pieces(template.trim_end());
    let count = pieces.len();
    let mut values = Vec::new();
    let mut pending: Vec<&'t str> = Vec::new();
    let mut at = 0;
    for (index, piece) in pieces.into_iter().enumerate() {
        let text = match piece {
            Piece::Param(name) => {
                pending.push(name);
                continue;
            }
            Piece::Text(text) => text,
        };
        if pending.is_empty() {
            at = text_end(body, at, text)?;
            continue;
        }
        let starts = body
            .char_indices()
            .map(|(start, _)| start)
            .filter(|&start| start >= at);
        let (start, end) = if index + 1 == count {
            // The last text ends the message: values may contain it.
            let start = starts
                .rev()
                .find(|&start| text_end(body, start, text) == Some(body.len()))?;
            (start, body.len())
        } else {
            starts
                .chain([body.len()])
                .find_map(|start| text_end(body, start, text).map(|end| (start, end)))?
        };
        assign(&mut values, &mut pending, &body[at..start]);
        at = end;
    }
    if !pending.is_empty() {
        assign(&mut values, &mut pending, &body[at..]);
        at = body.len();
    }
    (at == body.len()).then_some(values)
}

fn render(template: &str, values: &[(&str, String)]) -> String {
    pieces(template)
        .into_iter()
        .map(|piece| match piece {
            Piece::Text(text) => text,
            Piece::Param(name) => values
                .iter()
                .find(|(known, _)| *known == name)
                .map_or("", |(_, value)| value.as_str()),
        })
        .collect()
}

/// Spark's SQLSTATE and message template of an error class.
pub(crate) fn condition(class: &str) -> Option<(Option<&'static str>, &'static str)> {
    CONDITIONS
        .binary_search_by(|(name, _, _)| (*name).cmp(class))
        .ok()
        .map(|at| (CONDITIONS[at].1, CONDITIONS[at].2))
}

/// Spark's text of a `[CLASS] message SQLSTATE: state…` error, re-rendered
/// from Spark's template (its line breaks and SQLSTATE), with the template
/// parameters. None when the message does not follow the class's template.
pub(crate) fn spark_condition(message: &str) -> Option<(String, Vec<(&'static str, String)>)> {
    let trimmed = message.trim_start();
    let lead = &message[..message.len() - trimmed.len()];
    let (class, rest) = trimmed.strip_prefix('[')?.split_once("] ")?;
    if class.starts_with("_LEGACY_ERROR_") {
        return None;
    }
    let (state, template) = condition(class)?;
    // The condition's own SQLSTATE is the last: a wrapped message
    // (STREAM_FAILED's <message>) keeps its own.
    let (body, written_state, suffix) = match rest.rfind(" SQLSTATE: ") {
        Some(at) => {
            let tail = &rest[at + " SQLSTATE: ".len()..];
            (&rest[..at], tail.get(..5), tail.get(5..)?)
        }
        None => (rest, None, ""),
    };
    let mut values = parameters(template, body)?;
    if class == "PARSE_SYNTAX_ERROR" {
        let error = values
            .iter()
            .find(|(name, _)| *name == "error")
            .map(|(_, value)| value.clone())
            .unwrap_or_default();
        if let Some((token, hint)) = error.split_once(": ") {
            values = vec![("error", token.to_owned()), ("hint", format!(": {hint}"))];
        }
    }
    let state = state
        .map(str::to_owned)
        .or_else(|| written_state.map(str::to_owned))
        .map(|state| format!(" SQLSTATE: {state}"))
        .unwrap_or_default();
    let text = format!(
        "{lead}[{class}] {}{state}{suffix}",
        render(template, &values)
    );
    // Parameters Spark sets without printing them.
    if matches!(class, "CAST_INVALID_INPUT" | "CAST_OVERFLOW") {
        values.push(("ansiConfig", "\"spark.sql.ansi.enabled\"".to_owned()));
    }
    Some((text, values))
}

/// `(class, SQLSTATE, message template)`, sorted by class.
#[rustfmt::skip]
const CONDITIONS: &[(&str, Option<&str>, &str)] = &[
    ("AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION", Some("42845"), "Non-deterministic expression <sqlExpr> should not appear in the arguments of an aggregate function."),
    ("ALL_PARTITION_COLUMNS_NOT_ALLOWED", Some("KD005"), "Cannot use all columns for partition columns."),
    ("AMBIGUOUS_REFERENCE", Some("42704"), "Reference <name> is ambiguous, could be: <referenceNames>."),
    ("APPROX_TOP_K_MAX_ITEMS_TRACKED_LESS_THAN_K", Some("22023"), "The max items tracked `maxItemsTracked`(<maxItemsTracked>) of `approx_top_k` should be greater than or equal to `k`(<k>)."),
    ("APPROX_TOP_K_NON_POSITIVE_ARG", Some("22023"), "The value of <argName> in `approx_top_k` must be a positive integer, but got <argValue>."),
    ("ARITHMETIC_OVERFLOW", Some("22003"), "<message>.<alternative> If necessary set <config> to \"false\" to bypass this error."),
    ("BINARY_ARITHMETIC_OVERFLOW", Some("22003"), "<value1> <symbol> <value2> caused overflow. Use <functionName> to ignore overflow problem and return NULL."),
    ("CANNOT_CONVERT_SQL_VALUE_TO_PROTOBUF_ENUM_TYPE", Some("42846"), "Cannot convert SQL <sqlColumn> to Protobuf <protobufColumn> because <data> is not in defined values for enum: <enumString>."),
    ("CANNOT_LOAD_FUNCTION_CLASS", Some("46103"), "Cannot load class <className> when registering the function <functionName>, please make sure it is on the classpath."),
    ("CANNOT_PARSE_PROTOBUF_DESCRIPTOR", Some("22018"), "Error parsing descriptor bytes into Protobuf FileDescriptorSet."),
    ("CANNOT_RESOLVE_DATAFRAME_COLUMN", Some("42704"), "Cannot resolve dataframe column <name>. It's probably because of illegal references like `df1.select(df2.col(\"a\"))`."),
    ("CANNOT_RESOLVE_STAR_EXPAND", Some("42704"), "Cannot resolve <targetString>.* given input columns <columns>. Please check that the specified table or struct exists and is accessible in the input columns."),
    ("CANNOT_TRUNCATE_EXTERNAL_TABLE", Some("0A000"), "Operation not allowed: TRUNCATE TABLE on external tables: <tableName>."),
    ("CAST_INVALID_INPUT", Some("22018"), "The value <expression> of the type <sourceType> cannot be cast to <targetType> because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead."),
    ("CAST_OVERFLOW", Some("22003"), "The value <value> of the type <sourceType> cannot be cast to <targetType> due to an overflow. Use `try_cast` to tolerate overflow and return NULL instead."),
    ("CAST_OVERFLOW_IN_TABLE_INSERT", Some("22003"), "Fail to assign a value of <sourceType> type to the <targetType> type column or variable <columnName> due to an overflow. Use `try_cast` on the input value to tolerate overflow and return NULL instead."),
    ("CATALOG_NOT_FOUND", Some("42P08"), "The catalog <catalogName> not found. Consider to set the SQL config <config> to a catalog plugin."),
    ("CODEC_NOT_AVAILABLE", Some("56038"), "The codec <codecName> is not available."),
    ("CODEC_NOT_AVAILABLE.WITH_AVAILABLE_CODECS_SUGGESTION", Some("56038"), "The codec <codecName> is not available. Available codecs are <availableCodecs>."),
    ("CODEC_NOT_AVAILABLE.WITH_CONF_SUGGESTION", Some("56038"), "The codec <codecName> is not available. Consider to set the config <configKey> to <configVal>."),
    ("COLLECTION_SIZE_LIMIT_EXCEEDED", Some("54000"), "Can't create array with <numberOfElements> elements which exceeding the array size limit <maxRoundedArrayLength>,"),
    ("COLLECTION_SIZE_LIMIT_EXCEEDED.FUNCTION", Some("54000"), "Can't create array with <numberOfElements> elements which exceeding the array size limit <maxRoundedArrayLength>, unsuccessful try to create arrays in the function <functionName>."),
    ("COLLECTION_SIZE_LIMIT_EXCEEDED.INITIALIZE", Some("54000"), "Can't create array with <numberOfElements> elements which exceeding the array size limit <maxRoundedArrayLength>, cannot initialize an array with specified parameters."),
    ("COLLECTION_SIZE_LIMIT_EXCEEDED.PARAMETER", Some("54000"), "Can't create array with <numberOfElements> elements which exceeding the array size limit <maxRoundedArrayLength>, the value of parameter(s) <parameter> in the function <functionName> is invalid."),
    ("COLUMN_ALREADY_EXISTS", Some("42711"), "The column <columnName> already exists. Choose another name or rename the existing column."),
    ("COLUMN_NOT_DEFINED_IN_TABLE", Some("42703"), "<colType> column <colName> is not defined in table <tableName>, defined table columns are: <tableCols>."),
    ("COLUMN_NOT_FOUND", Some("42703"), "The column <colName> cannot be found. Verify the spelling and correctness of the column name according to the SQL config <caseSensitiveConfig>."),
    ("CONFLICTING_DIRECTORY_STRUCTURES", Some("KD009"), "Conflicting directory structures detected.\nSuspicious paths:\n<discoveredBasePaths>\nIf provided paths are partition directories, please set \"basePath\" in the options of the data source to specify the root directory of the table.\nIf there are multiple root directories, please load them separately and then union them."),
    ("CONNECT_INVALID_PLAN", Some("56K00"), "The Spark Connect plan is invalid."),
    ("CONNECT_INVALID_PLAN.AGGREGATE_NEEDS_PLAN_INPUT", Some("56K00"), "The Spark Connect plan is invalid. Aggregate needs a plan input"),
    ("CONNECT_INVALID_PLAN.AGGREGATE_WITH_PIVOT_REQUIRES_PIVOT", Some("56K00"), "The Spark Connect plan is invalid. Aggregate with GROUP_TYPE_PIVOT requires a Pivot"),
    ("CONNECT_INVALID_PLAN.ALIAS_WITH_MULTIPLE_IDENTIFIERS_AND_METADATA", Some("56K00"), "The Spark Connect plan is invalid. Alias expressions with more than 1 identifier must not use optional metadata."),
    ("CONNECT_INVALID_PLAN.ARRAY_LITERAL_MISSING_DATA_TYPE", Some("56K00"), "The Spark Connect plan is invalid. Data type information is missing in the array literal."),
    ("CONNECT_INVALID_PLAN.ARRAY_LITERAL_NOT_SET", Some("56K00"), "The Spark Connect plan is invalid. Array literal is not set."),
    ("CONNECT_INVALID_PLAN.ASSERTION_FAILURE", Some("56K00"), "The Spark Connect plan is invalid. <message>"),
    ("CONNECT_INVALID_PLAN.CANNOT_FIND_CACHED_LOCAL_RELATION", Some("56K00"), "The Spark Connect plan is invalid. Cannot find a cached local relation for hash: <hash>"),
    ("CONNECT_INVALID_PLAN.CANNOT_PARSE", Some("56K00"), "The Spark Connect plan is invalid. Cannot decompress or parse the input plan (<errorMsg>)\nThis may be caused by a corrupted compressed plan.\nTo disable plan compression, set 'spark.connect.session.planCompression.threshold' to -1."),
    ("CONNECT_INVALID_PLAN.CHUNKED_CACHED_LOCAL_RELATION_WITHOUT_DATA", Some("56K00"), "The Spark Connect plan is invalid. ChunkedCachedLocalRelation should contain data."),
    ("CONNECT_INVALID_PLAN.DATAFRAME_NOT_FOUND", Some("56K00"), "The Spark Connect plan is invalid. No DataFrame with id <dfId> is found in the session <sessionId>"),
    ("CONNECT_INVALID_PLAN.DATA_TYPE_UNSUPPORTED_CATALYST_TO_PROTO", Some("56K00"), "The Spark Connect plan is invalid. Does not support convert <typeName> to connect proto types."),
    ("CONNECT_INVALID_PLAN.DATA_TYPE_UNSUPPORTED_PROTO_TO_CATALYST", Some("56K00"), "The Spark Connect plan is invalid. Does not support convert <kindCase> to catalyst types."),
    ("CONNECT_INVALID_PLAN.DEDUPLICATE_ALL_COLUMNS_AND_SUBSET", Some("56K00"), "The Spark Connect plan is invalid. Cannot deduplicate on both all columns and a subset of columns"),
    ("CONNECT_INVALID_PLAN.DEDUPLICATE_NEEDS_INPUT", Some("56K00"), "The Spark Connect plan is invalid. Deduplicate needs a plan input"),
    ("CONNECT_INVALID_PLAN.DEDUPLICATE_REQUIRES_COLUMNS_OR_ALL", Some("56K00"), "The Spark Connect plan is invalid. Deduplicate requires to either deduplicate on all columns or a subset of columns"),
    ("CONNECT_INVALID_PLAN.EXCEPT_DOES_NOT_SUPPORT_UNION_BY_NAME", Some("56K00"), "The Spark Connect plan is invalid. Except does not support union_by_name"),
    ("CONNECT_INVALID_PLAN.EXPECTED_NULL_VALUE", Some("56K00"), "The Spark Connect plan is invalid. Expected null value, but got <literalTypeCase>"),
    ("CONNECT_INVALID_PLAN.EXPECTING_SCALA_UDF", Some("56K00"), "The Spark Connect plan is invalid. Expecting a Scala UDF, but get <exprType>"),
    ("CONNECT_INVALID_PLAN.FIELD_CANNOT_BE_EMPTY", Some("56K00"), "The Spark Connect plan is invalid. <fieldName> in <fullName> cannot be empty"),
    ("CONNECT_INVALID_PLAN.FUNCTION_EVAL_TYPE_NOT_SUPPORTED", Some("56K00"), "The Spark Connect plan is invalid. Function with EvalType: <evalType> is not supported"),
    ("CONNECT_INVALID_PLAN.GROUPING_EXPRESSION_ABSENT", Some("56K00"), "The Spark Connect plan is invalid. The grouping expression cannot be absent for KeyValueGroupedDataset"),
    ("CONNECT_INVALID_PLAN.INCOMPATIBLE_LITERAL_DATA_TYPE", Some("56K00"), "The Spark Connect plan is invalid. Incompatible data type <dataTypeKindCase> for literal <literalTypeCase>"),
    ("CONNECT_INVALID_PLAN.INPUT_DATA_NO_SCHEMA", Some("56K00"), "The Spark Connect plan is invalid. Input data for LocalRelation does not produce a schema."),
    ("CONNECT_INVALID_PLAN.INTERSECT_DOES_NOT_SUPPORT_UNION_BY_NAME", Some("56K00"), "The Spark Connect plan is invalid. Intersect does not support union_by_name"),
    ("CONNECT_INVALID_PLAN.INVALID_ENUM", Some("56K00"), "The Spark Connect plan is invalid. This enum value of <fullName> is invalid: <name>(<number>)"),
    ("CONNECT_INVALID_PLAN.INVALID_JDBC_PARAMS", Some("56K00"), "The Spark Connect plan is invalid. Invalid jdbc params, please specify jdbc url and table."),
    ("CONNECT_INVALID_PLAN.INVALID_ONE_OF_FIELD_NOT_SET", Some("56K00"), "The Spark Connect plan is invalid. This oneOf field in <fullName> is not set: <name>"),
    ("CONNECT_INVALID_PLAN.INVALID_ONE_OF_FIELD_NOT_SUPPORTED", Some("56K00"), "The Spark Connect plan is invalid. This oneOf field message in <fullName> is not supported: <name>(<number>)"),
    ("CONNECT_INVALID_PLAN.INVALID_SCHEMA_NON_STRUCT_TYPE", Some("56K00"), "The Spark Connect plan is invalid. The input schema <inputSchema> is not a struct type, but got <dataType>."),
    ("CONNECT_INVALID_PLAN.INVALID_SQL_WITH_REFERENCES", Some("56K00"), "The Spark Connect plan is invalid. <query> is not a valid relation for SQL with references"),
    ("CONNECT_INVALID_PLAN.INVALID_WITH_RELATION_REFERENCE", Some("56K00"), "The Spark Connect plan is invalid. Invalid WithRelation reference"),
    ("CONNECT_INVALID_PLAN.LAMBDA_FUNCTION_ARGUMENT_COUNT_INVALID", Some("56K00"), "The Spark Connect plan is invalid. LambdaFunction requires 1 ~ 3 arguments, but got <got> ones!"),
    ("CONNECT_INVALID_PLAN.LOCAL_RELATION_CHUNK_SIZE_LIMIT_EXCEEDED", Some("56K00"), "The Spark Connect plan is invalid. One of cached local relation chunks exceeded the limit of <limit> bytes."),
    ("CONNECT_INVALID_PLAN.LOCAL_RELATION_SIZE_LIMIT_EXCEEDED", Some("56K00"), "The Spark Connect plan is invalid. Cached local relation size (<actualSize> bytes) exceeds the limit (<limit> bytes)."),
    ("CONNECT_INVALID_PLAN.LOWER_BOUND_REQUIRED_IN_WINDOW_FRAME", Some("56K00"), "The Spark Connect plan is invalid. LowerBound is required in WindowFrame"),
    ("CONNECT_INVALID_PLAN.MAP_LITERAL_MISSING_DATA_TYPE", Some("56K00"), "The Spark Connect plan is invalid. Data type information is missing in the map literal."),
    ("CONNECT_INVALID_PLAN.MAP_LITERAL_NOT_SET", Some("56K00"), "The Spark Connect plan is invalid. Map literal is not set."),
    ("CONNECT_INVALID_PLAN.MULTIPLE_PATHS_NOT_SUPPORTED_FOR_STREAMING_SOURCE", Some("56K00"), "The Spark Connect plan is invalid. Multiple paths are not supported for streaming source"),
    ("CONNECT_INVALID_PLAN.NA_FILL_VALUES_EMPTY", Some("56K00"), "The Spark Connect plan is invalid. values must contains at least 1 item!"),
    ("CONNECT_INVALID_PLAN.NA_FILL_VALUES_LENGTH_MISMATCH", Some("56K00"), "The Spark Connect plan is invalid. When values contains more than 1 items, values and cols should have the same length!"),
    ("CONNECT_INVALID_PLAN.NOT_FOUND_CACHED_LOCAL_RELATION", Some("56K00"), "The Spark Connect plan is invalid. Not found any cached local relation with the hash: <hash> in the session with sessionUUID <sessionUUID>."),
    ("CONNECT_INVALID_PLAN.NOT_FOUND_CHUNKED_CACHED_LOCAL_RELATION", Some("56K00"), "The Spark Connect plan is invalid. Not found chunked cached local relation block with the hash: <hash> in the session with sessionUUID <sessionUUID>."),
    ("CONNECT_INVALID_PLAN.NO_HANDLER_FOR_EXTENSION", Some("56K00"), "The Spark Connect plan is invalid. No handler found for extension type: <extensionTypeUrl>"),
    ("CONNECT_INVALID_PLAN.PLAN_SIZE_LARGER_THAN_MAX", Some("56K00"), "The Spark Connect plan is invalid. The plan size is larger than max (<planSize> vs. <maxPlanSize>)\nThis typically occurs when building very complex queries with many operations, large literals, or deeply nested expressions.\nConsider splitting the query into smaller parts using temporary views for intermediate results or reducing the number of operations."),
    ("CONNECT_INVALID_PLAN.PREDICATES_NOT_SUPPORTED_FOR_DATA_SOURCE", Some("56K00"), "The Spark Connect plan is invalid. Predicates are not supported for <format> data sources."),
    ("CONNECT_INVALID_PLAN.PYTHON_UDT_MISSING_FIELDS", Some("56K00"), "The Spark Connect plan is invalid. PythonUserDefinedType requires all the three fields: python_class, serialized_python_class and sql_type."),
    ("CONNECT_INVALID_PLAN.REDUCE_SHOULD_CARRY_SCALAR_SCALA_UDF", Some("56K00"), "The Spark Connect plan is invalid. reduce should carry a scalar scala udf, but got <got>"),
    ("CONNECT_INVALID_PLAN.ROW_NOT_SUPPORTED_FOR_UDF", Some("56K00"), "The Spark Connect plan is invalid. Row is not a supported <errorType> type for this UDF."),
    ("CONNECT_INVALID_PLAN.SCHEMA_REQUIRED_FOR_LOCAL_RELATION", Some("56K00"), "The Spark Connect plan is invalid. Schema for LocalRelation is required when the input data is not provided."),
    ("CONNECT_INVALID_PLAN.SET_OPERATION_MUST_HAVE_TWO_INPUTS", Some("56K00"), "The Spark Connect plan is invalid. Set operation must have 2 inputs"),
    ("CONNECT_INVALID_PLAN.SQL_COMMAND_EXPECTS_SQL_OR_WITH_RELATIONS", Some("56K00"), "The Spark Connect plan is invalid. SQL command expects either a SQL or a WithRelations, but got <other>"),
    ("CONNECT_INVALID_PLAN.STREAMING_QUERY_NOT_FOUND", Some("56K00"), "The Spark Connect plan is invalid. Streaming query <id> is not found"),
    ("CONNECT_INVALID_PLAN.STREAMING_QUERY_RUN_ID_MISMATCH", Some("56K00"), "The Spark Connect plan is invalid. Run id mismatch for query id <id>. Run id in the request <runId> does not match one on the server <serverRunId>. The query might have restarted."),
    ("CONNECT_INVALID_PLAN.STRUCT_LITERAL_MISSING_DATA_TYPE", Some("56K00"), "The Spark Connect plan is invalid. Data type information is missing in the struct literal."),
    ("CONNECT_INVALID_PLAN.STRUCT_LITERAL_NOT_SET", Some("56K00"), "The Spark Connect plan is invalid. Struct literal is not set."),
    ("CONNECT_INVALID_PLAN.UDT_JVM_CLASS_NOT_UDT", Some("56K00"), "The Spark Connect plan is invalid. The 'jvm_class' <jvmClass> in the UDT is not a subclass of UserDefinedType."),
    ("CONNECT_INVALID_PLAN.UDT_TYPE_FIELD_INVALID", Some("56K00"), "The Spark Connect plan is invalid. UserDefinedType requires the 'type' field to be 'udt', but got '<udtType>'."),
    ("CONNECT_INVALID_PLAN.UNION_BY_NAME_ALLOW_MISSING_COL_REQUIRES_BY_NAME", Some("56K00"), "The Spark Connect plan is invalid. UnionByName `allowMissingCol` can be true only if `byName` is true."),
    ("CONNECT_INVALID_PLAN.UNKNOWN_ANALYZE_METHOD", Some("56K00"), "The Spark Connect plan is invalid. Unknown Analyze Method <other>!"),
    ("CONNECT_INVALID_PLAN.UNRESOLVED_NAMED_LAMBDA_VARIABLE_REQUIRES_NAME_PART", Some("56K00"), "The Spark Connect plan is invalid. UnresolvedNamedLambdaVariable requires at least one name part!"),
    ("CONNECT_INVALID_PLAN.UNRESOLVED_STAR_TARGET_INVALID", Some("56K00"), "The Spark Connect plan is invalid. UnresolvedStar requires a unparsed target ending with '.*', but got <target>."),
    ("CONNECT_INVALID_PLAN.UNRESOLVED_STAR_WITH_BOTH_TARGET_AND_PLAN_ID", Some("56K00"), "The Spark Connect plan is invalid. UnresolvedStar with both target and plan id is not supported."),
    ("CONNECT_INVALID_PLAN.UNSUPPORTED_LITERAL_TYPE", Some("56K00"), "The Spark Connect plan is invalid. Unsupported Literal Type: <typeInfo>"),
    ("CONNECT_INVALID_PLAN.UNSUPPORTED_USER_DEFINED_FUNCTION_IMPLEMENTATION", Some("56K00"), "The Spark Connect plan is invalid. Unsupported UserDefinedFunction implementation: <clazz>"),
    ("CONNECT_INVALID_PLAN.UPPER_BOUND_REQUIRED_IN_WINDOW_FRAME", Some("56K00"), "The Spark Connect plan is invalid. UpperBound is required in WindowFrame"),
    ("CONNECT_INVALID_PLAN.USING_COLUMNS_OR_JOIN_CONDITION_SET_IN_JOIN", Some("56K00"), "The Spark Connect plan is invalid. Using columns or join conditions cannot be set at the same time in Join"),
    ("CONNECT_INVALID_PLAN.WINDOW_FUNCTION_REQUIRED", Some("56K00"), "The Spark Connect plan is invalid. WindowFunction is required in WindowExpression"),
    ("CONNECT_INVALID_PLAN.WITH_COLUMNS_REQUIRE_SINGLE_NAME_PART", Some("56K00"), "The Spark Connect plan is invalid. WithColumns require column name only contains one name part, but got <got>"),
    ("DATATYPE_MISMATCH", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch:"),
    ("DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Input to <functionName> should have been <dataType> followed by a value with same element type, but it's [<leftType>, <rightType>]."),
    ("DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Input to function <functionName> should have been two <arrayType> with same element type, but it's [<leftType>, <rightType>]."),
    ("DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: the left and right operands of the binary operator have incompatible types (<left> and <right>)."),
    ("DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: the binary operator requires the input type <inputType>, not <actualDataType>."),
    ("DATATYPE_MISMATCH.BLOOM_FILTER_BINARY_OP_WRONG_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The Bloom filter binary input to <functionName> should be either a constant value or a scalar subquery expression, but it's <actual>."),
    ("DATATYPE_MISMATCH.BLOOM_FILTER_WRONG_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Input to function <functionName> should have been <expectedLeft> followed by value with <expectedRight>, but it's [<actual>]."),
    ("DATATYPE_MISMATCH.CANNOT_CONVERT_TO_JSON", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Unable to convert column <name> of type <type> to JSON."),
    ("DATATYPE_MISMATCH.CANNOT_DROP_ALL_FIELDS", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Cannot drop all fields in struct."),
    ("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: cannot cast <srcType> to <targetType>."),
    ("DATATYPE_MISMATCH.CAST_WITH_CONF_SUGGESTION", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: cannot cast <srcType> to <targetType> with ANSI mode on.\nIf you have to cast <srcType> to <targetType>, you can set <config> as <configVal>."),
    ("DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: cannot cast <srcType> to <targetType>.\nTo convert values from <srcType> to <targetType>, you can use the functions <functionNames> instead."),
    ("DATATYPE_MISMATCH.CREATE_MAP_KEY_DIFF_TYPES", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The given keys of function <functionName> should all be the same type, but they are <dataType>."),
    ("DATATYPE_MISMATCH.CREATE_MAP_VALUE_DIFF_TYPES", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The given values of function <functionName> should all be the same type, but they are <dataType>."),
    ("DATATYPE_MISMATCH.CREATE_NAMED_STRUCT_WITHOUT_FOLDABLE_STRING", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Only foldable `STRING` expressions are allowed to appear at odd position, but they are <inputExprs>."),
    ("DATATYPE_MISMATCH.DATA_DIFF_TYPES", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Input to <functionName> should all be the same type, but it's <dataType>."),
    ("DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Filter expression <filter> of type <type> is not a boolean."),
    ("DATATYPE_MISMATCH.HASH_MAP_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Input to the function <functionName> cannot contain elements of the \"MAP\" type. In Spark, same maps may have different hashcode, thus hash expressions are prohibited on \"MAP\" elements. To restore previous behavior set \"spark.sql.legacy.allowHashOnMapType\" to \"true\"."),
    ("DATATYPE_MISMATCH.HASH_VARIANT_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Input to the function <functionName> cannot contain elements of the \"VARIANT\" type yet."),
    ("DATATYPE_MISMATCH.INPUT_SIZE_NOT_ONE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Length of <exprName> should be 1."),
    ("DATATYPE_MISMATCH.INVALID_ARG_VALUE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The <inputName> value must to be a <requireType> literal of <validValues>, but got <inputValue>."),
    ("DATATYPE_MISMATCH.INVALID_JSON_MAP_KEY_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Input schema <schema> can only contain STRING as a key type for a MAP."),
    ("DATATYPE_MISMATCH.INVALID_JSON_SCHEMA", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Input schema <schema> must be a struct, an array, a map or a variant."),
    ("DATATYPE_MISMATCH.INVALID_JSON_TABLE_PATH", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The <location> of JSON_TABLE has an invalid or unsupported JSON path <path>. Only simple, wildcard-free paths are supported (a trailing '[*]' is allowed on the row path)."),
    ("DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The key of map cannot be/contain <keyType>."),
    ("DATATYPE_MISMATCH.INVALID_ORDERING_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The <functionName> does not support ordering on type <dataType>."),
    ("DATATYPE_MISMATCH.INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: <errors>"),
    ("DATATYPE_MISMATCH.INVALID_XML_MAP_KEY_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Input schema <schema> can only contain STRING as a key type for a MAP."),
    ("DATATYPE_MISMATCH.INVALID_XML_SCHEMA", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Input schema <schema> must be a struct or a variant."),
    ("DATATYPE_MISMATCH.IN_SUBQUERY_DATA_TYPE_MISMATCH", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The data type of one or more elements in the left hand side of an IN subquery is not compatible with the data type of the output of the subquery. Mismatched columns: [<mismatchedColumns>], left side: [<leftType>], right side: [<rightType>]."),
    ("DATATYPE_MISMATCH.IN_SUBQUERY_LENGTH_MISMATCH", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The number of columns in the left hand side of an IN subquery does not match the number of columns in the output of subquery. Left hand side columns(length: <leftLength>): [<leftColumns>], right hand side columns(length: <rightLength>): [<rightColumns>]."),
    ("DATATYPE_MISMATCH.MAP_CONCAT_DIFF_TYPES", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The <functionName> should all be of type map, but it's <dataType>."),
    ("DATATYPE_MISMATCH.MAP_FUNCTION_DIFF_TYPES", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Input to <functionName> should have been <dataType> followed by a value with same key type, but it's [<leftType>, <rightType>]."),
    ("DATATYPE_MISMATCH.MAP_ZIP_WITH_DIFF_TYPES", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Input to the <functionName> should have been two maps with compatible key types, but it's [<leftType>, <rightType>]."),
    ("DATATYPE_MISMATCH.METHOD_NOT_ALLOWED", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: the method <methodName> of the class <className> does not match the allow list <config>."),
    ("DATATYPE_MISMATCH.NON_FOLDABLE_INPUT", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: the input <inputName> should be a foldable <inputType> expression; however, got <inputExpr>."),
    ("DATATYPE_MISMATCH.NON_STRING_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: all arguments of the function <funcName> must be strings."),
    ("DATATYPE_MISMATCH.NON_STRUCT_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: the input <inputName> should be a struct expression; however, got <inputType>."),
    ("DATATYPE_MISMATCH.NULL_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Null typed values cannot be used as arguments of <functionName>."),
    ("DATATYPE_MISMATCH.PARAMETER_CONSTRAINT_VIOLATION", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The <leftExprName>(<leftExprValue>) must be <constraint> the <rightExprName>(<rightExprValue>)."),
    ("DATATYPE_MISMATCH.RANGE_FRAME_INVALID_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The data type <orderSpecType> used in the order specification does not support the data type <valueBoundaryType> which is used in the range frame."),
    ("DATATYPE_MISMATCH.RANGE_FRAME_MULTI_ORDER", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: A range window frame with value boundaries cannot be used in a window specification with multiple order by expressions: <orderSpec>."),
    ("DATATYPE_MISMATCH.RANGE_FRAME_WITHOUT_ORDER", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: A range window frame cannot be used in an unordered window specification."),
    ("DATATYPE_MISMATCH.SEQUENCE_WRONG_INPUT_TYPES", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: <functionName> uses the wrong parameter type. The parameter type must conform to:\n1. The start and stop expressions must resolve to the same type.\n2. If start and stop expressions resolve to the <startType> type, then the step expression must resolve to the <stepType> type.\n3. Otherwise, if start and stop expressions resolve to the <otherStartType> type, then the step expression must resolve to the same type."),
    ("DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_DIFF_TYPES", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Window frame bounds <lower> and <upper> do not have the same type: <lowerType> <> <upperType>."),
    ("DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_INVALID_BOUND", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Window frame upper bound <upper> does not follow the lower bound <lower>."),
    ("DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_UNACCEPTED_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The data type of the <location> bound <exprType> does not match the expected data type <expectedType>."),
    ("DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_WITHOUT_FOLDABLE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: Window frame <location> bound <expression> is not a literal."),
    ("DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The lower bound of a window frame must be <comparison> to the upper bound."),
    ("DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The data type of the column (<columnIndex>) do not have the same type: <leftType> (<leftParamIndex>) <> <rightType> (<rightParamIndex>)."),
    ("DATATYPE_MISMATCH.TYPE_CHECK_FAILURE_WITH_HINT", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: <msg><hint>."),
    ("DATATYPE_MISMATCH.UNEXPECTED_CLASS_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: class <className> not found."),
    ("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The <paramIndex> parameter requires the <requiredType> type, however <inputSql> has the type <inputType>."),
    ("DATATYPE_MISMATCH.UNEXPECTED_NULL", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The <exprName> must not be null."),
    ("DATATYPE_MISMATCH.UNEXPECTED_RETURN_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The <functionName> requires return <expectedType> type, but the actual is <actualType> type."),
    ("DATATYPE_MISMATCH.UNEXPECTED_STATIC_METHOD", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: cannot find a static method <methodName> that matches the argument types in <className>."),
    ("DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The input of <functionName> can't be <dataType> type data."),
    ("DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The <exprName> must be between <valueRange> (current value = <currentValue>)."),
    ("DATATYPE_MISMATCH.WRONG_NUM_ARG_TYPES", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The expression requires <expectedNum> argument types but the actual number is <actualNum>."),
    ("DATATYPE_MISMATCH.WRONG_NUM_ENDPOINTS", Some("42K09"), "Cannot resolve <sqlExpr> due to data type mismatch: The number of endpoints must be >= 2 to construct intervals but the actual number is <actualNumber>."),
    ("DATETIME_FIELD_OUT_OF_BOUNDS", Some("22023"), "<rangeMessage>."),
    ("DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION", Some("22023"), "<rangeMessage>. "),
    ("DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION", Some("22003"), "Decimal precision <precision> exceeds max precision <maxPrecision>."),
    ("DIVIDE_BY_ZERO", Some("22012"), "Division by zero. Use `try_divide` to tolerate divisor being 0 and return NULL instead. If necessary set <config> to \"false\" to bypass this error."),
    ("DUPLICATED_MAP_KEY", Some("23505"), "Duplicate map key <key> was found, please check the input data.\nIf you want to remove the duplicated keys, you can set <mapKeyDedupPolicy> to \"LAST_WIN\" so that the key inserted at last takes precedence."),
    ("EXPECT_TABLE_NOT_VIEW", Some("42809"), "'<operation>' expects a table but <viewName> is a view."),
    ("EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE", Some("42809"), "'<operation>' expects a table but <viewName> is a view. "),
    ("EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW", Some("42809"), "'<operation>' expects a table but <viewName> is a view. Please use ALTER VIEW instead."),
    ("FAILED_FUNCTION_CALL", Some("38000"), "Failed preparing of the function <funcName> for call. Please, double check function's arguments."),
    ("FAILED_READ_FILE", Some("KD001"), "Encountered error while reading file <path>."),
    ("FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER", Some("KD001"), "Encountered error while reading file <path>. Could not read footer. Please ensure that the file is in either ORC or Parquet format.\nIf not, please convert it to a valid format. If the file is in the valid format, please check if it is corrupt.\nIf it is, you can choose to either ignore it or fix the corruption."),
    ("FAILED_READ_FILE.FILE_NOT_EXIST", Some("KD001"), "Encountered error while reading file <path>. File does not exist. It is possible the underlying files have been updated.\nYou can explicitly invalidate the cache in Spark by running 'REFRESH TABLE tableName' command in SQL or by recreating the Dataset/DataFrame involved."),
    ("FAILED_READ_FILE.NO_HINT", Some("KD001"), "Encountered error while reading file <path>. "),
    ("FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH", Some("KD001"), "Encountered error while reading file <path>. Data type mismatches when reading Parquet column <column>. Expected Spark type <expectedType>, actual Parquet type <actualType>."),
    ("FAILED_READ_FILE.UNSUPPORTED_FILE_SYSTEM", Some("KD001"), "Encountered error while reading file <path>. The file system <fileSystemClass> hasn't implemented <method>."),
    ("FEATURE_NOT_ENABLED", Some("56038"), "The feature <featureName> is not enabled. Consider setting the config <configKey> to <configValue> to enable this capability."),
    ("FIELD_NOT_FOUND", Some("42704"), "No such struct field <fieldName> in <fields>."),
    ("FORBIDDEN_OPERATION", Some("42809"), "The operation <statement> is not allowed on the <objectType>: <objectName>."),
    ("GROUP_BY_POS_AGGREGATE", Some("42903"), "GROUP BY <index> refers to an expression <aggExpr> that contains an aggregate function. Aggregate functions are not allowed in GROUP BY."),
    ("GROUP_BY_POS_OUT_OF_RANGE", Some("42805"), "GROUP BY position <index> is not in select list (valid range is [1, <size>])."),
    ("HLL_INVALID_INPUT_SKETCH_BUFFER", Some("22546"), "Invalid call to <function>; only valid HLL sketch buffers are supported as inputs (such as those produced by the `hll_sketch_agg` function)."),
    ("HLL_INVALID_LG_K", Some("22546"), "Invalid call to <function>; the `lgConfigK` value must be between <min> and <max>, inclusive: <value>."),
    ("HLL_K_MUST_BE_CONSTANT", Some("42K0E"), "Invalid call to <function>; the `K` value must be a constant value, but got a non-constant expression."),
    ("HLL_UNION_DIFFERENT_LG_K", Some("22000"), "Sketches have different `lgConfigK` values: <left> and <right>. Set the `allowDifferentLgConfigK` parameter to true to call <function> with different `lgConfigK` values."),
    ("INCOMPATIBLE_COLUMN_TYPE", Some("42825"), "<operator> can only be performed on tables with compatible column types. The <columnOrdinalNumber> column of the <tableOrdinalNumber> table is <dataType1> type which is not compatible with <dataType2> at the same column of the first table.<hint>."),
    ("INCOMPATIBLE_DATA_FOR_TABLE", Some("KD000"), "Cannot write incompatible data for the table <tableName>:"),
    ("INCOMPATIBLE_DATA_FOR_TABLE.AMBIGUOUS_COLUMN_NAME", Some("KD000"), "Cannot write incompatible data for the table <tableName>: Ambiguous column name in the input data <colName>."),
    ("INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA", Some("KD000"), "Cannot write incompatible data for the table <tableName>: Cannot find data for the output column <colName>."),
    ("INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST", Some("KD000"), "Cannot write incompatible data for the table <tableName>: Cannot safely cast <colName> <srcType> to <targetType>."),
    ("INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS", Some("KD000"), "Cannot write incompatible data for the table <tableName>: Cannot write extra columns <extraColumns>."),
    ("INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_STRUCT_FIELDS", Some("KD000"), "Cannot write incompatible data for the table <tableName>: Cannot write extra fields <extraFields> to the struct <colName>."),
    ("INCOMPATIBLE_DATA_FOR_TABLE.NULLABLE_ARRAY_ELEMENTS", Some("KD000"), "Cannot write incompatible data for the table <tableName>: Cannot write nullable elements to array of non-nulls: <colName>."),
    ("INCOMPATIBLE_DATA_FOR_TABLE.NULLABLE_COLUMN", Some("KD000"), "Cannot write incompatible data for the table <tableName>: Cannot write nullable values to non-null column <colName>."),
    ("INCOMPATIBLE_DATA_FOR_TABLE.NULLABLE_MAP_VALUES", Some("KD000"), "Cannot write incompatible data for the table <tableName>: Cannot write nullable values to map of non-nulls: <colName>."),
    ("INCOMPATIBLE_DATA_FOR_TABLE.STRUCT_MISSING_FIELDS", Some("KD000"), "Cannot write incompatible data for the table <tableName>: Struct <colName> missing fields: <missingFields>."),
    ("INCOMPATIBLE_DATA_FOR_TABLE.UNEXPECTED_COLUMN_NAME", Some("KD000"), "Cannot write incompatible data for the table <tableName>: Struct <colName> <order>-th field name does not match (may be out of order): expected <expected>, found <found>."),
    ("INCONSISTENT_BEHAVIOR_CROSS_VERSION", Some("42K0B"), "You may get a different result due to the upgrading to"),
    ("INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_PATTERN_RECOGNITION", Some("42K0B"), "You may get a different result due to the upgrading to Spark >= 3.0:\nFail to recognize <pattern> pattern in the DateTimeFormatter.\n1) You can set <config> to \"LEGACY\" to restore the behavior before Spark 3.0.\n2) You can form a valid datetime pattern with the guide from '<docroot>/sql-ref-datetime-pattern.html'."),
    ("INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_WEEK_BASED_PATTERN", Some("42K0B"), "You may get a different result due to the upgrading to Spark >= 3.0:\nAll week-based patterns are unsupported since Spark 3.0, detected week-based character: <c>.\nPlease use the SQL function EXTRACT instead."),
    ("INCONSISTENT_BEHAVIOR_CROSS_VERSION.PARSE_DATETIME_BY_NEW_PARSER", Some("42K0B"), "You may get a different result due to the upgrading to Spark >= 3.0:\nFail to parse <datetime> in the new parser.\nYou can set <config> to \"LEGACY\" to restore the behavior before Spark 3.0, or set to \"CORRECTED\" and treat it as an invalid datetime string."),
    ("INCONSISTENT_BEHAVIOR_CROSS_VERSION.READ_ANCIENT_DATETIME", Some("42K0B"), "You may get a different result due to the upgrading to Spark >= 3.0: reading dates before 1582-10-15 or timestamps before 1900-01-01T00:00:00Z from <format> files can be ambiguous, as the files may be written by\nSpark 2.x or legacy versions of Hive, which uses a legacy hybrid calendar that is different from Spark 3.0+'s Proleptic Gregorian calendar.\nSee more details in SPARK-31404.\nYou can set the SQL config <config> or the datasource option <option> to \"LEGACY\" to rebase the datetime values w.r.t. the calendar difference during reading.\nTo read the datetime values as it is, set the SQL config or the datasource option to \"CORRECTED\"."),
    ("INCONSISTENT_BEHAVIOR_CROSS_VERSION.WRITE_ANCIENT_DATETIME", Some("42K0B"), "You may get a different result due to the upgrading to Spark >= 3.0:\nwriting dates before 1582-10-15 or timestamps before 1900-01-01T00:00:00Z into <format> files can be dangerous, as the files may be read by Spark 2.x or legacy versions of Hive later, which uses a legacy hybrid calendar that is different from Spark 3.0+'s Proleptic Gregorian calendar.\nSee more details in SPARK-31404.\nYou can set <config> to \"LEGACY\" to rebase the datetime values w.r.t. the calendar difference during writing, to get maximum interoperability.\nOr set the config to \"CORRECTED\" to write the datetime values as it is, if you are sure that the written files will only be read by Spark 3.0+ or other systems that use Proleptic Gregorian calendar."),
    ("INSERT_COLUMN_ARITY_MISMATCH", Some("21S01"), "Cannot write to <tableName>, the reason is"),
    ("INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS", Some("21S01"), "Cannot write to <tableName>, the reason is not enough data columns:\nTable columns: <tableColumns>.\nData columns: <dataColumns>."),
    ("INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS", Some("21S01"), "Cannot write to <tableName>, the reason is too many data columns:\nTable columns: <tableColumns>.\nData columns: <dataColumns>."),
    ("INTERNAL_ERROR", Some("XX000"), "<message>"),
    ("INTERVAL_ARITHMETIC_OVERFLOW", Some("22015"), "Integer overflow while operating with intervals."),
    ("INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION", Some("22015"), "Integer overflow while operating with intervals. Try devising appropriate values for the interval parameters."),
    ("INTERVAL_ARITHMETIC_OVERFLOW.WITH_SUGGESTION", Some("22015"), "Integer overflow while operating with intervals. Use <functionName> to tolerate overflow and return NULL instead."),
    ("INTERVAL_DIVIDED_BY_ZERO", Some("22012"), "Division by zero. Use `try_divide` to tolerate divisor being 0 and return NULL instead."),
    ("INVALID_AGGREGATE_FILTER", Some("42903"), "The FILTER expression <filterExpr> in an aggregate function is invalid."),
    ("INVALID_AGGREGATE_FILTER.CONTAINS_AGGREGATE", Some("42903"), "The FILTER expression <filterExpr> in an aggregate function is invalid. Expected a FILTER expression without an aggregation, but found <aggExpr>."),
    ("INVALID_AGGREGATE_FILTER.CONTAINS_WINDOW_FUNCTION", Some("42903"), "The FILTER expression <filterExpr> in an aggregate function is invalid. Expected a FILTER expression without a window function, but found <windowExpr>."),
    ("INVALID_AGGREGATE_FILTER.NON_DETERMINISTIC", Some("42903"), "The FILTER expression <filterExpr> in an aggregate function is invalid. Expected a deterministic FILTER expression."),
    ("INVALID_AGGREGATE_FILTER.NOT_BOOLEAN", Some("42903"), "The FILTER expression <filterExpr> in an aggregate function is invalid. Expected a FILTER expression of the BOOLEAN type."),
    ("INVALID_ARRAY_INDEX", Some("22003"), "The index <indexValue> is out of bounds. The array has <arraySize> elements. Use the SQL function `get()` to tolerate accessing element at invalid index and return NULL instead."),
    ("INVALID_ARRAY_INDEX_IN_ELEMENT_AT", Some("22003"), "The index <indexValue> is out of bounds. The array has <arraySize> elements. Use `try_element_at` to tolerate accessing element at invalid index and return NULL instead."),
    ("INVALID_BITMAP_POSITION", Some("22003"), "The 0-indexed bitmap position <bitPosition> is out of bounds. The bitmap has <bitmapNumBits> bits (<bitmapNumBytes> bytes)."),
    ("INVALID_BUCKET_COUNT", Some("22003"), "Number of buckets should be greater than 0 but less than or equal to bucketing.maxBuckets (`<bucketingMaxBuckets>`). Got `<numBuckets>`."),
    ("INVALID_CONF_VALUE", Some("22022"), "The value '<confValue>' in the config \"<confName>\" is invalid."),
    ("INVALID_CONF_VALUE.OUT_OF_RANGE_OF_OPTIONS", Some("22022"), "The value '<confValue>' in the config \"<confName>\" is invalid. It should be one of '<confOptions>'."),
    ("INVALID_CONF_VALUE.REQUIREMENT", Some("22022"), "The value '<confValue>' in the config \"<confName>\" is invalid. <confRequirement>"),
    ("INVALID_CONF_VALUE.TIME_ZONE", Some("22022"), "The value '<confValue>' in the config \"<confName>\" is invalid. Cannot resolve the given timezone."),
    ("INVALID_CONF_VALUE.TYPE_MISMATCH", Some("22022"), "The value '<confValue>' in the config \"<confName>\" is invalid. It should be a/an '<confType>' value."),
    ("INVALID_EXTRACT_BASE_FIELD_TYPE", Some("42000"), "Can't extract a value from <base>. Need a complex type [STRUCT, ARRAY, MAP] but got <other>."),
    ("INVALID_EXTRACT_FIELD", Some("42601"), "Cannot extract <field> from <expr>."),
    ("INVALID_FORMAT", Some("42601"), "The format is invalid: <format>."),
    ("INVALID_FORMAT.CONT_THOUSANDS_SEPS", Some("42601"), "The format is invalid: <format>. Thousands separators (, or G) must have digits in between them in the number format."),
    ("INVALID_FORMAT.CUR_MUST_BEFORE_DEC", Some("42601"), "The format is invalid: <format>. Currency characters must appear before any decimal point in the number format."),
    ("INVALID_FORMAT.CUR_MUST_BEFORE_DIGIT", Some("42601"), "The format is invalid: <format>. Currency characters must appear before digits in the number format."),
    ("INVALID_FORMAT.EMPTY", Some("42601"), "The format is invalid: <format>. The number format string cannot be empty."),
    ("INVALID_FORMAT.ESC_AT_THE_END", Some("42601"), "The format is invalid: <format>. The escape character is not allowed to end with."),
    ("INVALID_FORMAT.ESC_IN_THE_MIDDLE", Some("42601"), "The format is invalid: <format>. The escape character is not allowed to precede <char>."),
    ("INVALID_FORMAT.MISMATCH_INPUT", Some("42601"), "The format is invalid: <format>. The input <inputType> <input> does not match the format."),
    ("INVALID_FORMAT.THOUSANDS_SEPS_MUST_BEFORE_DEC", Some("42601"), "The format is invalid: <format>. Thousands separators (, or G) may not appear after the decimal point in the number format."),
    ("INVALID_FORMAT.UNEXPECTED_TOKEN", Some("42601"), "The format is invalid: <format>. Found the unexpected <token> in the format string; the structure of the format string must match: `[MI|S]` `[$]` `[0|9|G|,]*` `[.|D]` `[0|9]*` `[$]` `[PR|MI|S]`."),
    ("INVALID_FORMAT.WRONG_NUM_DIGIT", Some("42601"), "The format is invalid: <format>. The format string requires at least one number digit."),
    ("INVALID_FORMAT.WRONG_NUM_TOKEN", Some("42601"), "The format is invalid: <format>. At most one <token> is allowed in the number format."),
    ("INVALID_HANDLE", Some("HY000"), "The handle <handle> is invalid."),
    ("INVALID_HANDLE.FORMAT", Some("HY000"), "The handle <handle> is invalid. Handle must be an UUID string of the format '00112233-4455-6677-8899-aabbccddeeff'"),
    ("INVALID_HANDLE.OPERATION_ABANDONED", Some("HY000"), "The handle <handle> is invalid. Operation was considered abandoned because of inactivity and removed."),
    ("INVALID_HANDLE.OPERATION_ALREADY_EXISTS", Some("HY000"), "The handle <handle> is invalid. Operation already exists."),
    ("INVALID_HANDLE.OPERATION_NOT_FOUND", Some("HY000"), "The handle <handle> is invalid. Operation not found."),
    ("INVALID_HANDLE.SESSION_CHANGED", Some("08003"), "The handle <handle> is invalid. The existing Spark server driver instance has restarted. Please reconnect."),
    ("INVALID_HANDLE.SESSION_CLOSED", Some("08003"), "The handle <handle> is invalid. Session was closed."),
    ("INVALID_HANDLE.SESSION_NOT_FOUND", Some("08003"), "The handle <handle> is invalid. Session not found."),
    ("INVALID_INDEX_OF_ZERO", Some("22003"), "The index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1)."),
    ("INVALID_INLINE_TABLE", Some("42000"), "Invalid inline table."),
    ("INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE", Some("42000"), "Invalid inline table. Cannot evaluate the expression <expr> in inline table definition."),
    ("INVALID_INLINE_TABLE.FAILED_SQL_EXPRESSION_EVALUATION", Some("42000"), "Invalid inline table. Failed to evaluate the SQL expression <sqlExpr>. Please check your syntax and ensure all required tables and columns are available."),
    ("INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE", Some("42000"), "Invalid inline table. Found incompatible types in the column <colName> for inline table."),
    ("INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH", Some("42000"), "Invalid inline table. Inline table expected <expectedNumCols> columns but found <actualNumCols> columns in row <rowIndex>."),
    ("INVALID_INTERVAL_FORMAT", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format."),
    ("INVALID_INTERVAL_FORMAT.ARITHMETIC_EXCEPTION", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Uncaught arithmetic exception while parsing '<input>'."),
    ("INVALID_INTERVAL_FORMAT.DAY_TIME_PARSING", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Error parsing interval day-time string: <msg>."),
    ("INVALID_INTERVAL_FORMAT.INPUT_IS_EMPTY", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Interval string cannot be empty."),
    ("INVALID_INTERVAL_FORMAT.INPUT_IS_NULL", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Interval string cannot be null."),
    ("INVALID_INTERVAL_FORMAT.INTERVAL_PARSING", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Error parsing interval <interval> string."),
    ("INVALID_INTERVAL_FORMAT.INVALID_FRACTION", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. <unit> cannot have fractional part."),
    ("INVALID_INTERVAL_FORMAT.INVALID_PRECISION", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Interval can only support nanosecond precision, <value> is out of range."),
    ("INVALID_INTERVAL_FORMAT.INVALID_PREFIX", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Invalid interval prefix <prefix>."),
    ("INVALID_INTERVAL_FORMAT.INVALID_UNIT", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Invalid unit <unit>."),
    ("INVALID_INTERVAL_FORMAT.INVALID_VALUE", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Invalid value <value>."),
    ("INVALID_INTERVAL_FORMAT.MISSING_NUMBER", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Expect a number after <word> but hit EOL."),
    ("INVALID_INTERVAL_FORMAT.MISSING_UNIT", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Expect a unit name after <word> but hit EOL."),
    ("INVALID_INTERVAL_FORMAT.SECOND_NANO_FORMAT", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Interval string does not match second-nano format of ss.nnnnnnnnn."),
    ("INVALID_INTERVAL_FORMAT.TIMEZONE_INTERVAL_OUT_OF_RANGE", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. The interval value must be in the range of [-18, +18] hours with second precision."),
    ("INVALID_INTERVAL_FORMAT.UNKNOWN_PARSING_ERROR", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Unknown error when parsing <word>."),
    ("INVALID_INTERVAL_FORMAT.UNMATCHED_FORMAT_STRING", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Interval string does not match <intervalStr> format of <supportedFormat> when cast to <typeName>: <input>."),
    ("INVALID_INTERVAL_FORMAT.UNMATCHED_FORMAT_STRING_WITH_NOTICE", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Interval string does not match <intervalStr> format of <supportedFormat> when cast to <typeName>: <input>. Set \"spark.sql.legacy.fromDayTimeString.enabled\" to \"true\" to restore the behavior before Spark 3.0."),
    ("INVALID_INTERVAL_FORMAT.UNRECOGNIZED_NUMBER", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Unrecognized number <number>."),
    ("INVALID_INTERVAL_FORMAT.UNSUPPORTED_FROM_TO_EXPRESSION", Some("22006"), "Error parsing '<input>' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Cannot support (interval '<input>' <from> to <to>) expression."),
    ("INVALID_PARAMETER_VALUE", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid:"),
    ("INVALID_PARAMETER_VALUE.AES_CRYPTO_ERROR", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: detail message: <detailMessage>"),
    ("INVALID_PARAMETER_VALUE.AES_IV_LENGTH", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: supports 16-byte CBC IVs and 12-byte GCM IVs, but got <actualLength> bytes for <mode>."),
    ("INVALID_PARAMETER_VALUE.AES_KEY_LENGTH", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: expects a binary value with 16, 24 or 32 bytes, but got <actualLength> bytes."),
    ("INVALID_PARAMETER_VALUE.BINARY_FORMAT", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: expects one of binary formats 'base64', 'hex', 'utf-8', but got <invalidFormat>."),
    ("INVALID_PARAMETER_VALUE.BIT_POSITION_RANGE", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: expects an integer value in [0, <upper>), but got <invalidValue>."),
    ("INVALID_PARAMETER_VALUE.BOOLEAN", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: expects a boolean literal, but got <invalidValue>."),
    ("INVALID_PARAMETER_VALUE.CHARSET", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: expects one of the <charsets>, but got <charset>."),
    ("INVALID_PARAMETER_VALUE.DATETIME_UNIT", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: expects one of the units without quotes YEAR, QUARTER, MONTH, WEEK, DAY, DAYOFYEAR, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND, but got the string literal <invalidValue>."),
    ("INVALID_PARAMETER_VALUE.DOUBLE", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: expects an double literal, but got <invalidValue>."),
    ("INVALID_PARAMETER_VALUE.DTYPE", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: Unsupported dtype: <invalidValue>. Valid values: float64, float32."),
    ("INVALID_PARAMETER_VALUE.EXTENSION", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: Invalid extension: <invalidValue>. Extension is limited to exactly 3 letters (e.g. csv, tsv, etc...)"),
    ("INVALID_PARAMETER_VALUE.HMAC_ALGORITHM", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: expects one of the algorithms 'SHA-224', 'SHA-256', 'SHA-384', 'SHA-512', 'SHA-1', 'MD5', but got <algorithm>."),
    ("INVALID_PARAMETER_VALUE.HMAC_CRYPTO_ERROR", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: detail message: <detailMessage>"),
    ("INVALID_PARAMETER_VALUE.INTEGER", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: expects an integer literal, but got <invalidValue>."),
    ("INVALID_PARAMETER_VALUE.INTERRUPT_TYPE_OPERATION_ID_REQUIRES_ID", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: INTERRUPT_TYPE_OPERATION_ID requested, but no operation_id provided."),
    ("INVALID_PARAMETER_VALUE.INTERRUPT_TYPE_TAG_REQUIRES_TAG", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: INTERRUPT_TYPE_TAG requested, but no operation_tag provided."),
    ("INVALID_PARAMETER_VALUE.LENGTH", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: Expects `length` greater than or equal to 0, but got <length>."),
    ("INVALID_PARAMETER_VALUE.LONG", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: expects a long literal, but got <invalidValue>."),
    ("INVALID_PARAMETER_VALUE.NULL", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: expects a non-NULL value."),
    ("INVALID_PARAMETER_VALUE.OCCURRENCE", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: expects a positive integer, but got <actual>."),
    ("INVALID_PARAMETER_VALUE.PATTERN", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: <value>."),
    ("INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: Expects group index between 0 and <groupCount>, but got <groupIndex>."),
    ("INVALID_PARAMETER_VALUE.START", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: Expects a positive or a negative value for `start`, but got 0."),
    ("INVALID_PARAMETER_VALUE.STREAMING_LISTENER_COMMAND_MISSING", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: Missing command in StreamingQueryListenerBusCommand."),
    ("INVALID_PARAMETER_VALUE.STRING", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: expects a string literal, but got <invalidValue>."),
    ("INVALID_PARAMETER_VALUE.TIME_UNIT", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: expects one of the units 'HOUR', 'MINUTE', 'SECOND', 'MILLISECOND', 'MICROSECOND', but got '<invalidValue>'."),
    ("INVALID_PARAMETER_VALUE.ZERO_INDEX", Some("22023"), "The value of parameter(s) <parameter> in <functionName> is invalid: expects %1$, %2$ and so on, but got %0$."),
    ("INVALID_PARTITION_OPERATION", Some("42601"), "The partition command is invalid."),
    ("INVALID_PARTITION_OPERATION.PARTITION_MANAGEMENT_IS_UNSUPPORTED", Some("42601"), "The partition command is invalid. Table <name> does not support partition management."),
    ("INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY", Some("42601"), "The partition command is invalid. Table <name> is not partitioned."),
    ("INVALID_QUERY_MIXED_QUERY_PARAMETERS", Some("42613"), "Parameterized query must either use positional, or named parameters, but not both."),
    ("INVALID_SQL_ARG", Some("42K08"), "The argument <name> of `sql()` is invalid. Consider to replace it either by a SQL literal or by collection constructor functions such as `map()`, `array()`, `struct()`."),
    ("INVALID_SQL_SYNTAX", Some("42000"), "Invalid SQL syntax:"),
    ("INVALID_SQL_SYNTAX.ANALYZE_TABLE_UNEXPECTED_NOSCAN", Some("42000"), "Invalid SQL syntax: ANALYZE TABLE(S) ... COMPUTE STATISTICS ... <ctx> must be either NOSCAN or empty."),
    ("INVALID_SQL_SYNTAX.COMMENT_ON_COLUMN_INCORRECT_IDENTIFIER", Some("42000"), "Invalid SQL syntax: COMMENT ON COLUMN requires an identifier with at least two parts. Please qualify the column with the table name (e.g. `table.column`, `database.table.column`, or `catalog.database.table.column`)."),
    ("INVALID_SQL_SYNTAX.CREATE_FUNC_WITH_COLUMN_CONSTRAINTS", Some("42000"), "Invalid SQL syntax: CREATE FUNCTION with constraints on parameters is not allowed."),
    ("INVALID_SQL_SYNTAX.CREATE_FUNC_WITH_GENERATED_COLUMNS_AS_PARAMETERS", Some("42000"), "Invalid SQL syntax: CREATE FUNCTION with generated columns as parameters is not allowed."),
    ("INVALID_SQL_SYNTAX.CREATE_ROUTINE_WITH_IF_NOT_EXISTS_AND_REPLACE", Some("42000"), "Invalid SQL syntax: Cannot create a routine with both IF NOT EXISTS and REPLACE specified."),
    ("INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_DATABASE", Some("42000"), "Invalid SQL syntax: CREATE TEMPORARY FUNCTION with specifying a database(<database>) is not allowed."),
    ("INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_IF_NOT_EXISTS", Some("42000"), "Invalid SQL syntax: CREATE TEMPORARY FUNCTION with IF NOT EXISTS is not allowed."),
    ("INVALID_SQL_SYNTAX.CREATE_TEMP_TABLE_USING_PROVIDER", Some("42000"), "Invalid SQL syntax: CREATE TEMPORARY TABLE ... USING ... is a deprecated syntax. To overcome the issue, please use CREATE TEMPORARY VIEW instead."),
    ("INVALID_SQL_SYNTAX.DUPLICATE_JSON_TABLE_COLUMN", Some("42000"), "Invalid SQL syntax: JSON_TABLE has duplicate column name <columnName>. Column names in the COLUMNS clause must be unique."),
    ("INVALID_SQL_SYNTAX.EMPTY_IN_PREDICATE", Some("42000"), "Invalid SQL syntax: IN predicate requires at least one value. Empty IN clauses like 'IN ()' are not allowed. Consider using 'WHERE FALSE' if you need an always-false condition, or provide at least one value in the IN list."),
    ("INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE", Some("42000"), "Invalid SQL syntax: Partition key <partKey> must set value."),
    ("INVALID_SQL_SYNTAX.EMPTY_QUANTIFIED_PATTERN", Some("42000"), "Invalid SQL syntax: Expected something between '(' and ')'."),
    ("INVALID_SQL_SYNTAX.EMPTY_REFRESH_RESOURCE_PATH", Some("42000"), "Invalid SQL syntax: Resource paths cannot be empty in REFRESH statements. Use / to match everything."),
    ("INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX", Some("42000"), "Invalid SQL syntax: The function <prettyName> does not support <syntax>."),
    ("INVALID_SQL_SYNTAX.INVALID_COLUMN_REFERENCE", Some("42000"), "Invalid SQL syntax: Expected a column reference for transform <transform>: <expr>."),
    ("INVALID_SQL_SYNTAX.INVALID_REFRESH_RESOURCE_PATH", Some("42000"), "Invalid SQL syntax: REFRESH statements cannot contain ' ', '\\n', '\\r', '\\t' inside unquoted resource paths."),
    ("INVALID_SQL_SYNTAX.INVALID_TABLE_FUNCTION_IDENTIFIER_ARGUMENT_MISSING_PARENTHESES", Some("42000"), "Invalid SQL syntax: Syntax error: call to table-valued function is invalid because parentheses are missing around the provided TABLE argument <argumentName>; please surround this with parentheses and try again."),
    ("INVALID_SQL_SYNTAX.INVALID_TABLE_FUNCTION_TABLE_ARGUMENT_PARTITIONING", Some("42000"), "Invalid SQL syntax: The table function call includes a table argument with an invalid partitioning/ordering specification: the <clause> clause included multiple expressions without parentheses surrounding them; please add parentheses around these expressions and then retry the query again."),
    ("INVALID_SQL_SYNTAX.INVALID_TABLE_VALUED_FUNC_NAME", Some("42000"), "Invalid SQL syntax: Table valued function cannot specify database name: <funcName>."),
    ("INVALID_SQL_SYNTAX.INVALID_WINDOW_FRAME_BOUND", Some("42000"), "Invalid SQL syntax: Frame bound value must be a literal."),
    ("INVALID_SQL_SYNTAX.INVALID_WINDOW_REFERENCE", Some("42000"), "Invalid SQL syntax: Window reference <windowName> is not a window specification."),
    ("INVALID_SQL_SYNTAX.LATERAL_WITHOUT_SUBQUERY_OR_TABLE_VALUED_FUNC", Some("42000"), "Invalid SQL syntax: LATERAL can only be used with subquery and table-valued functions."),
    ("INVALID_SQL_SYNTAX.MULTI_PART_NAME", Some("42000"), "Invalid SQL syntax: <statement> with multiple part name(<name>) is not allowed."),
    ("INVALID_SQL_SYNTAX.OPTION_IS_INVALID", Some("42000"), "Invalid SQL syntax: option or property key <key> is invalid; only <supported> are supported"),
    ("INVALID_SQL_SYNTAX.REPETITIVE_WINDOW_DEFINITION", Some("42000"), "Invalid SQL syntax: The definition of window <windowName> is repetitive."),
    ("INVALID_SQL_SYNTAX.SHOW_FUNCTIONS_INVALID_PATTERN", Some("42000"), "Invalid SQL syntax: Invalid pattern in SHOW FUNCTIONS: <pattern>. It must be a \"STRING\" literal."),
    ("INVALID_SQL_SYNTAX.SHOW_FUNCTIONS_INVALID_SCOPE", Some("42000"), "Invalid SQL syntax: SHOW <scope> FUNCTIONS not supported."),
    ("INVALID_SQL_SYNTAX.TRANSFORM_WRONG_NUM_ARGS", Some("42000"), "Invalid SQL syntax: The transform<transform> requires <expectedNum> parameters but the actual number is <actualNum>."),
    ("INVALID_SQL_SYNTAX.UNRESOLVED_WINDOW_REFERENCE", Some("42000"), "Invalid SQL syntax: Cannot resolve window reference <windowName>."),
    ("INVALID_SQL_SYNTAX.UNSUPPORTED_FUNC_NAME", Some("42000"), "Invalid SQL syntax: Unsupported function name <funcName>."),
    ("INVALID_SQL_SYNTAX.UNSUPPORTED_ROW_FORMAT_LINES_TERMINATED_BY", Some("42000"), "Invalid SQL syntax: LINES TERMINATED BY only supports newline '\\n' right now: <value>."),
    ("INVALID_SQL_SYNTAX.UNSUPPORTED_SQL_STATEMENT", Some("42000"), "Invalid SQL syntax: Unsupported SQL statement: <sqlText>."),
    ("INVALID_SQL_SYNTAX.VARIABLE_TYPE_OR_DEFAULT_REQUIRED", Some("42000"), "Invalid SQL syntax: The definition of a SQL variable requires either a datatype or a DEFAULT clause.\nFor example, use `DECLARE name STRING` or `DECLARE name = 'SQL'` instead of `DECLARE name`."),
    ("INVALID_TEMP_OBJ_QUALIFIER", Some("42602"), "Temporary <objectType> <objectName> cannot be qualified with <qualifier>. Temporary objects can only be qualified with SESSION or SYSTEM.SESSION."),
    ("INVALID_TYPED_LITERAL", Some("42604"), "The value of the typed literal <valueType> is invalid: <value>."),
    ("INVALID_URL", Some("22P02"), "The url is invalid: <url>. Use `try_parse_url` to tolerate invalid URL and return NULL instead."),
    ("INVALID_UTF8_STRING", Some("22029"), "Invalid UTF8 byte sequence found in string: <str>."),
    ("INVALID_VARIANT_CAST", Some("22023"), "The variant value `<value>` cannot be cast into `<dataType>`. Please use `try_variant_get` instead."),
    ("INVALID_VARIANT_GET_PATH", Some("22023"), "The path `<path>` is not a valid variant extraction path in `<functionName>`.\nA valid path should start with `$` and is followed by zero or more segments like `[123]`, `.name`, `['name']`, or `[\"name\"]`."),
    ("INVALID_VARIANT_PATH", Some("22023"), "The path '<path>' is not a valid <functionName> target.\nA valid path should start with `$` and is followed by segments like `[123]`, `.name`, `['name']`, or `[\"name\"]`."),
    ("INVALID_VECTOR_NORM_DEGREE", Some("22023"), "For the <functionName> function, degree must be 1.0, 2.0, or float('inf'), but got <degree>."),
    ("INVALID_WHERE_CONDITION", Some("42903"), "The WHERE condition <condition> contains invalid expressions: <expressionList>.\nRewrite the query to avoid window functions, aggregate functions, and generator functions in the WHERE clause."),
    ("LOCATION_ALREADY_EXISTS", Some("42710"), "Cannot name the managed table as <identifier>, as its associated location <location> already exists. Please pick a different table name, or remove the existing location first."),
    ("MALFORMED_CHARACTER_CODING", Some("22000"), "Invalid value found when performing <function> with <charset>"),
    ("MALFORMED_PROTOBUF_MESSAGE", Some("XX000"), "Malformed Protobuf messages are detected in message deserialization. Parse Mode: <failFastMode>. To process malformed protobuf message as null result, try setting the option 'mode' as 'PERMISSIVE'."),
    ("MALFORMED_RECORD_IN_PARSING", Some("22023"), "Malformed records are detected in record parsing: <badRecord>.\nParse Mode: <failFastMode>. To process malformed records as null result, try setting the option 'mode' as 'PERMISSIVE'."),
    ("MALFORMED_RECORD_IN_PARSING.CANNOT_PARSE_JSON_ARRAYS_AS_STRUCTS", Some("22023"), "Malformed records are detected in record parsing: <badRecord>.\nParse Mode: <failFastMode>. To process malformed records as null result, try setting the option 'mode' as 'PERMISSIVE'. Parsing JSON arrays as structs is forbidden."),
    ("MALFORMED_RECORD_IN_PARSING.CANNOT_PARSE_STRING_AS_DATATYPE", Some("22023"), "Malformed records are detected in record parsing: <badRecord>.\nParse Mode: <failFastMode>. To process malformed records as null result, try setting the option 'mode' as 'PERMISSIVE'. Cannot parse the value <fieldValue> of the field <fieldName> as target spark data type <targetType> from the input type <inputType>."),
    ("MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION", Some("22023"), "Malformed records are detected in record parsing: <badRecord>.\nParse Mode: <failFastMode>. To process malformed records as null result, try setting the option 'mode' as 'PERMISSIVE'. "),
    ("MISSING_AGGREGATION", Some("42803"), "The non-aggregating expression <expression> is based on columns which are not participating in the GROUP BY clause.\nAdd the columns or the expression to the GROUP BY, aggregate the expression, or use <expressionAnyValue> if you do not care which of the values within a group is returned."),
    ("MISSING_GROUP_BY", Some("42803"), "The query does not include a GROUP BY clause. Add GROUP BY or turn it into the window functions using OVER clauses."),
    ("MULTI_SOURCES_UNSUPPORTED_FOR_EXPRESSION", Some("42K0E"), "The expression <expr> does not support more than one source."),
    ("NESTED_AGGREGATE_FUNCTION", Some("42607"), "It is not allowed to use an aggregate function in the argument of another aggregate function. Please use the inner aggregate function in a sub-query."),
    ("NOT_NULL_ASSERT_VIOLATION", Some("42000"), "NULL value appeared in non-nullable field: <walkedTypePath>If the schema is inferred from a Scala tuple/case class, or a Java bean, please try to use scala.Option[_] or other nullable types (such as java.lang.Integer instead of int/scala.Int)."),
    ("NOT_SUPPORTED_CHANGE_COLUMN", Some("0A000"), "ALTER TABLE ALTER/CHANGE COLUMN is not supported for changing <table>'s column <originName> with type <originType> to <newName> with type <newType>."),
    ("NULL_MAP_KEY", Some("2200E"), "Cannot use null as map key."),
    ("NUMERIC_VALUE_OUT_OF_RANGE", Some("22003"), ""),
    ("NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION", Some("22003"), " The <roundedValue> rounded half up from <originalValue> cannot be represented as Decimal(<precision>, <scale>)."),
    ("NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION", Some("22003"), " <value> cannot be represented as Decimal(<precision>, <scale>). If necessary set <config> to \"false\" to bypass this error, and return NULL instead."),
    ("NUM_COLUMNS_MISMATCH", Some("42826"), "<operator> can only be performed on inputs with the same number of columns, but the first input has <firstNumColumns> columns and the <invalidOrdinalNum> input has <invalidNumColumns> columns."),
    ("OPERATION_CANCELED", Some("HY008"), "Operation has been canceled."),
    ("ORDER_BY_POS_OUT_OF_RANGE", Some("42805"), "ORDER BY position <index> is not in select list (valid range is [1, <size>])."),
    ("PARSE_MODE_UNSUPPORTED", Some("42601"), "The function <funcName> doesn't support the <mode> mode. Acceptable modes are PERMISSIVE and FAILFAST."),
    ("PARSE_SYNTAX_ERROR", Some("42601"), "Syntax error at or near <error><hint>."),
    ("PARTITIONS_NOT_FOUND", Some("428FT"), "The partition(s) <partitionList> cannot be found in table <tableName>.\nVerify the partition specification and table name.\nTo tolerate the error on drop use ALTER TABLE … DROP IF EXISTS PARTITION."),
    ("PARTITION_BY_NOT_ALLOWED_WITH_INSERT_INTO", Some("42601"), "partitionBy() cannot be used with insertInto(). Partition columns for table <tableName> are determined by the table definition."),
    ("PATH_ALREADY_EXISTS", Some("42K04"), "Path <outputPath> already exists. Set mode as \"overwrite\" to overwrite the existing path."),
    ("PATH_NOT_FOUND", Some("42K03"), "Path does not exist: <path>."),
    ("PROTOBUF_DEPENDENCY_NOT_FOUND", Some("42K0G"), "Could not find dependency: <dependencyName>."),
    ("PROTOBUF_DESCRIPTOR_FILE_NOT_FOUND", Some("42K0G"), "Error reading Protobuf descriptor file at path: <filePath>."),
    ("RECURSIVE_PROTOBUF_SCHEMA", Some("42K0G"), "Found recursive reference in Protobuf schema, which can not be processed by Spark by default: <fieldDescriptor>. try setting the option `recursive.fields.max.depth` 1 to 10. Going beyond 10 levels of recursion is not allowed."),
    ("REMAINDER_BY_ZERO", Some("22012"), "Remainder by zero. Use `try_mod` to tolerate divisor being 0 and return NULL instead. If necessary set <config> to \"false\" to bypass this error."),
    ("ROUTINE_ALREADY_EXISTS", Some("42723"), "Cannot create the <newRoutineType> <routineName> because a <existingRoutineType> of that name already exists.\nChoose a different name, drop or replace the existing <existingRoutineType>, or add the IF NOT EXISTS clause to tolerate a pre-existing <newRoutineType>."),
    ("ROUTINE_NOT_FOUND", Some("42883"), "The routine <routineName> cannot be found. Verify the spelling and correctness of the schema and catalog.\nIf you did not qualify the name with a schema and catalog, verify the current_schema() output, or qualify the name with the correct schema and catalog.\nTo tolerate the error on drop use DROP ... IF EXISTS."),
    ("SCHEMA_ALREADY_EXISTS", Some("42P06"), "Cannot create schema <schemaName> because it already exists.\nChoose a different name, drop the existing schema, or add the IF NOT EXISTS clause to tolerate pre-existing schema."),
    ("SCHEMA_NOT_EMPTY", Some("2BP01"), "Cannot drop a schema <schemaName> because it contains objects.\nUse DROP SCHEMA ... CASCADE to drop the schema and all its objects."),
    ("SCHEMA_NOT_FOUND", Some("42704"), "The schema <schemaName> cannot be found. Verify the spelling and correctness of the schema and catalog.\nIf you did not qualify the name with a catalog, verify the current_schema() output, or qualify the name with the correct catalog.\nTo tolerate the error on drop use DROP SCHEMA IF EXISTS."),
    ("SECOND_FUNCTION_ARGUMENT_NOT_INTEGER", Some("22023"), "The second argument of <functionName> function needs to be an integer."),
    ("SORT_BY_WITHOUT_BUCKETING", Some("42601"), "sortBy must be used together with bucketBy."),
    ("SQL_CONF_NOT_FOUND", Some("42K0I"), "The SQL config <sqlConf> cannot be found. Please verify that the config exists."),
    ("STREAMING_OUTPUT_MODE", Some("42KDE"), "Invalid streaming output mode: <outputMode>."),
    ("STREAMING_OUTPUT_MODE.INVALID", Some("42KDE"), "Invalid streaming output mode: <outputMode>. Accepted output modes are 'Append', 'Complete', 'Update'."),
    ("STREAMING_OUTPUT_MODE.UNSUPPORTED_DATASOURCE", Some("42KDE"), "Invalid streaming output mode: <outputMode>. This output mode is not supported in Data Source <className>."),
    ("STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION", Some("42KDE"), "Invalid streaming output mode: <outputMode>. This output mode is not supported for <operation> on streaming DataFrames/DataSets."),
    ("STREAM_FAILED", Some("XXKST"), "Query [id = <id>, runId = <runId>] terminated with exception: <message>"),
    ("TABLE_OR_VIEW_ALREADY_EXISTS", Some("42P07"), "Cannot create table or view <relationName> because it already exists.\nChoose a different name, drop or replace the existing object, or add the IF NOT EXISTS clause to tolerate pre-existing objects."),
    ("TABLE_OR_VIEW_NOT_FOUND", Some("42P01"), "The table or view <relationName> cannot be found. Verify the spelling and correctness of the schema and catalog.\nSearch path: <searchPath>.\nIf you did not qualify the name with a schema, verify the current_schema() output, or qualify the name with the correct schema and catalog.\nTo tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS."),
    ("TEMP_TABLE_OR_VIEW_ALREADY_EXISTS", Some("42P07"), "Cannot create the temporary view <relationName> because it already exists.\nChoose a different name, drop or replace the existing view."),
    ("TRANSPOSE_EXCEED_ROW_LIMIT", Some("54006"), "Number of rows exceeds the allowed limit of <maxValues> for TRANSPOSE. If this was intended, set <config> to at least the current row count."),
    ("TRANSPOSE_NO_LEAST_COMMON_TYPE", Some("42K09"), "Transpose requires non-index columns to share a least common type, but <dt1> and <dt2> do not."),
    ("UDTF_ALIAS_NUMBER_MISMATCH", Some("42802"), "The number of aliases supplied in the AS clause does not match the number of columns output by the UDTF.\nExpected <aliasesSize> aliases, but got <aliasesNames>.\nPlease ensure that the number of aliases provided matches the number of columns output by the UDTF."),
    ("UNABLE_TO_INFER_SCHEMA", Some("42KD9"), "Unable to infer schema for <format>. It must be specified manually."),
    ("UNBOUND_SQL_PARAMETER", Some("42P02"), "Found the unbound parameter: <name>. Please, fix `args` and provide a mapping of the parameter to either a SQL literal or collection constructor functions such as `map()`, `array()`, `struct()`."),
    ("UNPIVOT_VALUE_DATA_TYPE_MISMATCH", Some("42K09"), "Unpivot value columns must share a least common type, some types do not: [<types>]."),
    ("UNRECOGNIZED_STATISTIC", Some("42704"), "The statistic <stats> is not recognized. Valid statistics include `count`, `count_distinct`, `approx_count_distinct`, `mean`, `stddev`, `min`, `max`, and percentile values. Percentile must be a numeric value followed by '%', within the range 0% to 100%."),
    ("UNRESOLVED_COLUMN", Some("42703"), "A column, variable, or function parameter with name <objectName> cannot be resolved."),
    ("UNRESOLVED_COLUMN.WITHOUT_SUGGESTION", Some("42703"), "A column, variable, or function parameter with name <objectName> cannot be resolved. "),
    ("UNRESOLVED_COLUMN.WITH_SUGGESTION", Some("42703"), "A column, variable, or function parameter with name <objectName> cannot be resolved. Did you mean one of the following? [<proposal>]."),
    ("UNRESOLVED_ROUTINE", Some("42883"), "Cannot resolve routine <routineName> on search path <searchPath>."),
    ("UNRESOLVED_USING_COLUMN_FOR_JOIN", Some("42703"), "USING column <colName> cannot be resolved on the <side> side of the join. The <side>-side columns: [<suggestion>]."),
    ("UNSUPPORTED_DATATYPE", Some("0A000"), "Unsupported data type <typeName>."),
    ("UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE", Some("0A000"), "The <format> datasource doesn't support the column <columnName> of the type <columnType>."),
    ("UNSUPPORTED_FEATURE", Some("0A000"), "The feature is not supported:"),
    ("UNSUPPORTED_FEATURE.AES_MODE", Some("0A000"), "The feature is not supported: AES-<mode> with the padding <padding> by the <functionName> function."),
    ("UNSUPPORTED_FEATURE.AES_MODE_AAD", Some("0A000"), "The feature is not supported: <functionName> with AES-<mode> does not support additional authenticate data (AAD)."),
    ("UNSUPPORTED_FEATURE.AES_MODE_IV", Some("0A000"), "The feature is not supported: <functionName> with AES-<mode> does not support initialization vectors (IVs)."),
    ("UNSUPPORTED_FEATURE.ALTER_TABLE_SERDE_FOR_DATASOURCE_TABLE", Some("0A000"), "The feature is not supported: ALTER TABLE SET SERDE is not supported for table <tableName> created with the datasource API. Consider using an external Hive table or updating the table properties with compatible options for your table format."),
    ("UNSUPPORTED_FEATURE.ANALYZE_UNCACHED_TEMP_VIEW", Some("0A000"), "The feature is not supported: The ANALYZE TABLE FOR COLUMNS command can operate on temporary views that have been cached already. Consider to cache the view <viewName>."),
    ("UNSUPPORTED_FEATURE.ANALYZE_UNSUPPORTED_COLUMN_TYPE", Some("0A000"), "The feature is not supported: The ANALYZE TABLE FOR COLUMNS command does not support the type <columnType> of the column <columnName> in the table <tableName>."),
    ("UNSUPPORTED_FEATURE.ANALYZE_VIEW", Some("0A000"), "The feature is not supported: The ANALYZE TABLE command does not support views."),
    ("UNSUPPORTED_FEATURE.ASOF_JOIN", Some("0A000"), "The feature is not supported: SQL ASOF JOIN syntax. Set <config> to true to enable it."),
    ("UNSUPPORTED_FEATURE.BIN_BY", Some("0A000"), "The feature is not supported: The BIN BY relation operator is not yet supported."),
    ("UNSUPPORTED_FEATURE.CATALOG_INTERFACE_METHOD", Some("0A000"), "The feature is not supported: Catalog API <methodName> is not supported by <catalogClass>."),
    ("UNSUPPORTED_FEATURE.CATALOG_OPERATION", Some("0A000"), "The feature is not supported: Catalog <catalogName> does not support <operation>."),
    ("UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE", Some("0A000"), "The feature is not supported: Catalog <catalogName> does not support Change Data Capture (CDC)."),
    ("UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE_ON_RELATION", Some("0A000"), "The feature is not supported: Relation <relationId> does not support Change Data Capture (CDC)."),
    ("UNSUPPORTED_FEATURE.CLAUSE_WITH_PIPE_OPERATORS", Some("0A000"), "The feature is not supported: The SQL pipe operator syntax using |> does not support <clauses>."),
    ("UNSUPPORTED_FEATURE.COLLATIONS_IN_MAP_KEYS", Some("0A000"), "The feature is not supported: Collated strings for keys of maps"),
    ("UNSUPPORTED_FEATURE.COMBINATION_QUERY_RESULT_CLAUSES", Some("0A000"), "The feature is not supported: Combination of ORDER BY/SORT BY/DISTRIBUTE BY/CLUSTER BY."),
    ("UNSUPPORTED_FEATURE.COMMENT_NAMESPACE", Some("0A000"), "The feature is not supported: Attach a comment to the namespace <namespace>."),
    ("UNSUPPORTED_FEATURE.CONTINUE_EXCEPTION_HANDLER", Some("0A000"), "The feature is not supported: CONTINUE exception handler is not supported. Use EXIT handler."),
    ("UNSUPPORTED_FEATURE.CREATE_FLOW_QUERY_EXECUTION", Some("0A000"), "The feature is not supported: Direct execution of a CREATE FLOW statement is not supported. To create a flow, create and execute a pipeline with a SQL file containing your statement attached in the pipeline spec."),
    ("UNSUPPORTED_FEATURE.CREATE_PIPELINE_DATASET_QUERY_EXECUTION", Some("0A000"), "The feature is not supported: Direct execution of a CREATE ... <pipelineDatasetType> query. To create a pipeline dataset, create and execute a pipeline with a SQL file containing your query attached in the pipeline definition."),
    ("UNSUPPORTED_FEATURE.DESC_TABLE_COLUMN_JSON", Some("0A000"), "The feature is not supported: DESC TABLE COLUMN AS JSON not supported for individual columns."),
    ("UNSUPPORTED_FEATURE.DESC_TABLE_COLUMN_PARTITION", Some("0A000"), "The feature is not supported: DESC TABLE COLUMN for a specific partition."),
    ("UNSUPPORTED_FEATURE.DISTRIBUTE_BY", Some("0A000"), "The feature is not supported: DISTRIBUTE BY clause."),
    ("UNSUPPORTED_FEATURE.DROP_DATABASE", Some("0A000"), "The feature is not supported: Drop the default database <database>."),
    ("UNSUPPORTED_FEATURE.DROP_NAMESPACE", Some("0A000"), "The feature is not supported: Drop the namespace <namespace>."),
    ("UNSUPPORTED_FEATURE.GEOSPATIAL_DISABLED", Some("0A000"), "The feature is not supported: Geospatial feature is disabled."),
    ("UNSUPPORTED_FEATURE.HIVE_TABLE_TYPE", Some("0A000"), "The feature is not supported: The <tableName> is hive <tableType>."),
    ("UNSUPPORTED_FEATURE.HIVE_WITH_ANSI_INTERVALS", Some("0A000"), "The feature is not supported: Hive table <tableName> with ANSI intervals."),
    ("UNSUPPORTED_FEATURE.INSERT_PARTITION_SPEC_IF_NOT_EXISTS", Some("0A000"), "The feature is not supported: INSERT INTO <tableName> with IF NOT EXISTS in the PARTITION spec."),
    ("UNSUPPORTED_FEATURE.INTERRUPT_TYPE", Some("0A000"), "The feature is not supported: Unsupported interrupt type: <interruptType>."),
    ("UNSUPPORTED_FEATURE.LAMBDA_FUNCTION_WITH_PYTHON_UDF", Some("0A000"), "The feature is not supported: Lambda function with Python UDF <funcName> in a higher order function."),
    ("UNSUPPORTED_FEATURE.LAMBDA_FUNCTION_WITH_SQL_UDF", Some("0A000"), "The feature is not supported: Lambda function with SQL UDF <funcName> in a higher order function."),
    ("UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_FUNC", Some("0A000"), "The feature is not supported: Referencing a lateral column alias <lca> in the aggregate function <aggFunc>."),
    ("UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_WITH_WINDOW_AND_HAVING", Some("0A000"), "The feature is not supported: Referencing lateral column alias <lca> in the aggregate query both with window expressions and with having clause. Please rewrite the aggregate query by removing the having clause or removing lateral alias reference in the SELECT list."),
    ("UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_GENERATOR", Some("0A000"), "The feature is not supported: Referencing a lateral column alias <lca> in generator expression <generatorExpr>."),
    ("UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_GROUP_BY", Some("0A000"), "The feature is not supported: Referencing a lateral column alias via GROUP BY alias/ALL is not supported yet."),
    ("UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_WINDOW", Some("0A000"), "The feature is not supported: Referencing a lateral column alias <lca> in window expression <windowExpr>."),
    ("UNSUPPORTED_FEATURE.LATERAL_JOIN_NEAREST_BY", Some("0A000"), "The feature is not supported: LATERAL correlation with NEAREST BY clause."),
    ("UNSUPPORTED_FEATURE.LATERAL_JOIN_USING", Some("0A000"), "The feature is not supported: JOIN USING with LATERAL correlation."),
    ("UNSUPPORTED_FEATURE.LITERAL_TYPE", Some("0A000"), "The feature is not supported: Literal for '<value>' of <type>."),
    ("UNSUPPORTED_FEATURE.MULTIPLE_BUCKET_TRANSFORMS", Some("0A000"), "The feature is not supported: Multiple bucket TRANSFORMs."),
    ("UNSUPPORTED_FEATURE.MULTI_ACTION_ALTER", Some("0A000"), "The feature is not supported: The target JDBC server hosting table <tableName> does not support ALTER TABLE with multiple actions. Split the ALTER TABLE up into individual actions to avoid this error."),
    ("UNSUPPORTED_FEATURE.OBJECT_LEVEL_COLLATIONS", Some("0A000"), "The feature is not supported: Default collation for the specified object."),
    ("UNSUPPORTED_FEATURE.ORC_TYPE_CAST", Some("0A000"), "The feature is not supported: Unable to convert <orcType> of Orc to data type <toType>."),
    ("UNSUPPORTED_FEATURE.OVERWRITE_BY_SUBQUERY", Some("0A000"), "The feature is not supported: INSERT OVERWRITE with a subquery condition."),
    ("UNSUPPORTED_FEATURE.PANDAS_UDAF_IN_PIVOT", Some("0A000"), "The feature is not supported: Pandas user defined aggregate function in the PIVOT clause."),
    ("UNSUPPORTED_FEATURE.PARAMETER_MARKER_IN_UNEXPECTED_STATEMENT", Some("0A000"), "The feature is not supported: Parameter markers are not allowed in <statement>."),
    ("UNSUPPORTED_FEATURE.PARTITION_BY_VARIANT", Some("0A000"), "The feature is not supported: Cannot use VARIANT producing expressions to partition a DataFrame, but the type of expression <expr> is <dataType>."),
    ("UNSUPPORTED_FEATURE.PARTITION_WITH_NESTED_COLUMN_IS_UNSUPPORTED", Some("0A000"), "The feature is not supported: Invalid partitioning: <cols> is missing or is in a map or array."),
    ("UNSUPPORTED_FEATURE.PIPE_OPERATOR_AGGREGATE_UNSUPPORTED_CASE", Some("0A000"), "The feature is not supported: The SQL pipe operator syntax with aggregation (using |> AGGREGATE) does not support <case>."),
    ("UNSUPPORTED_FEATURE.PIVOT_AFTER_GROUP_BY", Some("0A000"), "The feature is not supported: PIVOT clause following a GROUP BY clause. Consider pushing the GROUP BY into a subquery."),
    ("UNSUPPORTED_FEATURE.PIVOT_TYPE", Some("0A000"), "The feature is not supported: Pivoting by the value '<value>' of the column data type <type>."),
    ("UNSUPPORTED_FEATURE.PURGE_PARTITION", Some("0A000"), "The feature is not supported: Partition purge."),
    ("UNSUPPORTED_FEATURE.PURGE_TABLE", Some("0A000"), "The feature is not supported: Purge table."),
    ("UNSUPPORTED_FEATURE.PYTHON_UDF_IN_ON_CLAUSE", Some("0A000"), "The feature is not supported: Python UDF in the ON clause of a <joinType> JOIN. In case of an INNER JOIN consider rewriting to a CROSS JOIN with a WHERE clause."),
    ("UNSUPPORTED_FEATURE.QUERY_ONLY_CORRUPT_RECORD_COLUMN", Some("0A000"), "The feature is not supported: Queries from raw JSON/CSV/XML files are disallowed when the\nreferenced columns only include the internal corrupt record column\n(named `_corrupt_record` by default). For example:\n`spark.read.schema(schema).json(file).filter($\"_corrupt_record\".isNotNull).count()`\nand `spark.read.schema(schema).json(file).select(\"_corrupt_record\").show()`.\nInstead, you can cache or save the parsed results and then send the same query.\nFor example, `val df = spark.read.schema(schema).json(file).cache()` and then\n`df.filter($\"_corrupt_record\".isNotNull).count()`."),
    ("UNSUPPORTED_FEATURE.REMOVE_NAMESPACE_COMMENT", Some("0A000"), "The feature is not supported: Remove a comment from the namespace <namespace>."),
    ("UNSUPPORTED_FEATURE.REPLACE_NESTED_COLUMN", Some("0A000"), "The feature is not supported: The replace function does not support nested column <colName>."),
    ("UNSUPPORTED_FEATURE.SCHEMA_LEVEL_COLLATIONS", Some("0A000"), "The feature is not supported: Default collation for the specified schema."),
    ("UNSUPPORTED_FEATURE.SET_NAMESPACE_PROPERTY", Some("0A000"), "The feature is not supported: <property> is a reserved namespace property, <msg>."),
    ("UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE", Some("0A000"), "The feature is not supported: Cannot have MAP type columns in a set operation (INTERSECT, EXCEPT, etc.), but the type of column <colName> is <dataType>."),
    ("UNSUPPORTED_FEATURE.SET_OPERATION_ON_VARIANT_TYPE", Some("0A000"), "The feature is not supported: Cannot have VARIANT type columns in a set operation (INTERSECT, EXCEPT, etc.), but the type of column <colName> is <dataType>."),
    ("UNSUPPORTED_FEATURE.SET_PATH_WHEN_DISABLED", Some("0A000"), "The feature is not supported: SET PATH is disabled. Set <config> to true to enable it."),
    ("UNSUPPORTED_FEATURE.SET_PROPERTIES_AND_DBPROPERTIES", Some("0A000"), "The feature is not supported: set PROPERTIES and DBPROPERTIES at the same time."),
    ("UNSUPPORTED_FEATURE.SET_TABLE_PROPERTY", Some("0A000"), "The feature is not supported: <property> is a reserved table property, <msg>."),
    ("UNSUPPORTED_FEATURE.SET_VARIABLE_USING_SET", Some("0A000"), "The feature is not supported: <variableName> is a VARIABLE and cannot be updated using the SET statement. Use SET VARIABLE <variableName> = ... instead."),
    ("UNSUPPORTED_FEATURE.SHOW_TABLE_EXTENDED_JSON_WITH_PARTITION", Some("0A000"), "The feature is not supported: SHOW TABLE EXTENDED with PARTITION does not support AS JSON output."),
    ("UNSUPPORTED_FEATURE.SQL_CURSOR", Some("0A000"), "The feature is not supported: SQL cursor operations (DECLARE CURSOR, OPEN, FETCH, CLOSE) are not supported."),
    ("UNSUPPORTED_FEATURE.SQL_RESTRICTED_MODE", Some("0A000"), "The feature is not supported: <feature> is not allowed because <config> is enabled."),
    ("UNSUPPORTED_FEATURE.SQL_SCRIPTING", Some("0A000"), "The feature is not supported: SQL Scripting is under development and not all features are supported. SQL Scripting enables users to write procedural SQL including control flow and error handling. To enable existing features set <sqlScriptingEnabled> to `true`."),
    ("UNSUPPORTED_FEATURE.SQL_SCRIPTING_DROP_TEMPORARY_VARIABLE", Some("0A000"), "The feature is not supported: DROP TEMPORARY VARIABLE is not supported within SQL scripts. To bypass this, use `EXECUTE IMMEDIATE 'DROP TEMPORARY VARIABLE ...'` ."),
    ("UNSUPPORTED_FEATURE.SQL_SCRIPTING_WITH_POSITIONAL_PARAMETERS", Some("0A000"), "The feature is not supported: Positional parameters are not supported with SQL Scripting."),
    ("UNSUPPORTED_FEATURE.STATE_STORE_MULTIPLE_COLUMN_FAMILIES", Some("0A000"), "The feature is not supported: Creating multiple column families with <stateStoreProvider> is not supported."),
    ("UNSUPPORTED_FEATURE.STATE_STORE_REMOVING_COLUMN_FAMILIES", Some("0A000"), "The feature is not supported: Removing column families with <stateStoreProvider> is not supported."),
    ("UNSUPPORTED_FEATURE.STATE_STORE_TTL", Some("0A000"), "The feature is not supported: State TTL with <stateStoreProvider> is not supported. Please use RocksDBStateStoreProvider."),
    ("UNSUPPORTED_FEATURE.STORE_BACKEND_NOT_SUPPORTED_FOR_TWS", Some("0A000"), "The feature is not supported: Store backend <stateStoreProvider> is not supported by TransformWithState operator. Please use RocksDBStateStoreProvider."),
    ("UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM", Some("0A000"), "The feature is not supported: TABLESAMPLE SYSTEM is only supported by data sources that implement block-level sampling."),
    ("UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_NO_SCAN", Some("0A000"), "The feature is not supported: TABLESAMPLE SYSTEM requires a direct reference to a data source table that supports block-level sampling. It cannot be applied to subqueries, views, or tables with intervening operations."),
    ("UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_REPEATABLE", Some("0A000"), "The feature is not supported: TABLESAMPLE SYSTEM does not support the REPEATABLE clause. Use TABLESAMPLE BERNOULLI for repeatable sampling with a seed."),
    ("UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_SAMPLE_METHOD", Some("0A000"), "The feature is not supported: TABLESAMPLE SYSTEM does not support <sampleMethod> sampling. Only PERCENT sampling is supported."),
    ("UNSUPPORTED_FEATURE.TABLE_OPERATION", Some("0A000"), "The feature is not supported: Table <tableName> does not support <operation>. Please check the current catalog and namespace to make sure the qualified table name is expected, and also check the catalog implementation which is configured by \"spark.sql.catalog\"."),
    ("UNSUPPORTED_FEATURE.TEMPORARY_VIEW_WITH_SCHEMA_BINDING_MODE", Some("0A000"), "The feature is not supported: Temporary views cannot be created with the WITH SCHEMA clause. Recreate the temporary view when the underlying schema changes, or use a persisted view."),
    ("UNSUPPORTED_FEATURE.TIMESTAMP_NANOS_WITH_LEGACY_TIME_PARSER", Some("0A000"), "The feature is not supported: Parsing or formatting nanosecond-precision timestamps (TIMESTAMP_LTZ/TIMESTAMP_NTZ with precision in [7, 9]) under the LEGACY time parser policy. Set <config> to CORRECTED."),
    ("UNSUPPORTED_FEATURE.TIME_TRAVEL", Some("0A000"), "The feature is not supported: Time travel on the relation: <relationId>."),
    ("UNSUPPORTED_FEATURE.TIME_TRAVEL_AT_SYNTAX", Some("0A000"), "The feature is not supported: Time travel using the '@' suffix in table names. Set <config> to true to enable it."),
    ("UNSUPPORTED_FEATURE.TOO_MANY_TYPE_ARGUMENTS_FOR_UDF_CLASS", Some("0A000"), "The feature is not supported: UDF class with <num> type arguments."),
    ("UNSUPPORTED_FEATURE.TRANSFORM_DISTINCT_ALL", Some("0A000"), "The feature is not supported: TRANSFORM with the DISTINCT/ALL clause."),
    ("UNSUPPORTED_FEATURE.TRANSFORM_NON_HIVE", Some("0A000"), "The feature is not supported: TRANSFORM with SERDE is only supported in hive mode."),
    ("UNSUPPORTED_FEATURE.TRIM_COLLATION", Some("0A000"), "The feature is not supported: TRIM specifier in the collation."),
    ("UNSUPPORTED_FEATURE.UPDATE_COLUMN_NULLABILITY", Some("0A000"), "The feature is not supported: Update column nullability for MySQL and MS SQL Server."),
    ("UNSUPPORTED_FEATURE.WRITE_FOR_BINARY_SOURCE", Some("0A000"), "The feature is not supported: Write for the binary file data source."),
    ("UNSUPPORTED_GENERATOR", Some("42K0E"), "The generator is not supported:"),
    ("UNSUPPORTED_GENERATOR.MULTI_GENERATOR", Some("42K0E"), "The generator is not supported: only one generator allowed per SELECT clause but found <num>: <generators>."),
    ("UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS", Some("42K0E"), "The generator is not supported: nested in expressions <expression>."),
    ("UNSUPPORTED_GENERATOR.NOT_GENERATOR", Some("42K0E"), "The generator is not supported: <functionName> is expected to be a generator. However, its class is <classCanonicalName>, which is not a generator."),
    ("UNSUPPORTED_GENERATOR.OUTSIDE_SELECT", Some("42K0E"), "The generator is not supported: outside the SELECT clause, found: <plan>."),
    ("UNSUPPORTED_OVERWRITE", Some("42902"), "Can't overwrite the target that is also being read from."),
    ("UNSUPPORTED_OVERWRITE.PATH", Some("42902"), "Can't overwrite the target that is also being read from. The target path is <path>."),
    ("UNSUPPORTED_OVERWRITE.TABLE", Some("42902"), "Can't overwrite the target that is also being read from. The target table is <table>."),
    ("UNSUPPORTED_SHOW_CREATE_TABLE", Some("0A000"), "Unsupported a SHOW CREATE TABLE command."),
    ("UNSUPPORTED_SHOW_CREATE_TABLE.ON_DATA_SOURCE_TABLE_WITH_AS_SERDE", Some("0A000"), "Unsupported a SHOW CREATE TABLE command. The table <tableName> is a Spark data source table. Please use SHOW CREATE TABLE without AS SERDE instead."),
    ("UNSUPPORTED_SHOW_CREATE_TABLE.ON_METRIC_VIEW", Some("0A000"), "Unsupported a SHOW CREATE TABLE command. The command is not supported on a metric view <tableName>."),
    ("UNSUPPORTED_SHOW_CREATE_TABLE.ON_TEMPORARY_VIEW", Some("0A000"), "Unsupported a SHOW CREATE TABLE command. The command is not supported on a temporary view <tableName>."),
    ("UNSUPPORTED_SHOW_CREATE_TABLE.ON_TRANSACTIONAL_HIVE_TABLE", Some("0A000"), "Unsupported a SHOW CREATE TABLE command. Failed to execute the command against transactional Hive table <tableName>.\nPlease use SHOW CREATE TABLE <tableName> AS SERDE to show Hive DDL instead."),
    ("UNSUPPORTED_SHOW_CREATE_TABLE.WITH_UNSUPPORTED_FEATURE", Some("0A000"), "Unsupported a SHOW CREATE TABLE command. Failed to execute the command against table/view <tableName> which is created by Hive and uses the following unsupported features\n<unsupportedFeatures>"),
    ("UNSUPPORTED_SHOW_CREATE_TABLE.WITH_UNSUPPORTED_SERDE_CONFIGURATION", Some("0A000"), "Unsupported a SHOW CREATE TABLE command. Failed to execute the command against the table <tableName> which is created by Hive and uses the following unsupported serde configuration\n<configs>\nPlease use SHOW CREATE TABLE <tableName> AS SERDE to show Hive DDL instead."),
    ("UNSUPPORTED_STREAMING_OPERATOR_WITHOUT_WATERMARK", Some("0A000"), "<outputMode> output mode not supported for <statefulOperator> on streaming DataFrames/DataSets without watermark."),
    ("UNSUPPORTED_TIME_TYPE", Some("0A000"), "The data type TIME is not supported."),
    ("USER_RAISED_EXCEPTION", Some("P0001"), "<errorMessage>"),
    ("VARIANT_SIZE_LIMIT", Some("22023"), "Cannot build variant bigger than <sizeLimit> in <functionName>.\nPlease avoid large input strings to this expression (for example, add function calls(s) to check the expression size and convert it to NULL first if it is too big)."),
    ("VECTOR_DIMENSION_MISMATCH", Some("22000"), "Vectors passed to <functionName> must have the same dimension, but got <leftDim> and <rightDim>."),
    ("WRONG_NUM_ARGS", Some("42605"), "The <functionName> requires <expectedNum> parameters but the actual number is <actualNum>."),
    ("WRONG_NUM_ARGS.WITHOUT_SUGGESTION", Some("42605"), "The <functionName> requires <expectedNum> parameters but the actual number is <actualNum>. Please, refer to '<docroot>/sql-ref-functions.html' for a fix."),
    ("WRONG_NUM_ARGS.WITH_SUGGESTION", Some("42605"), "The <functionName> requires <expectedNum> parameters but the actual number is <actualNum>. If you have to call this function with <legacyNum> parameters, set the legacy configuration <legacyConfKey> to <legacyConfValue>."),
    ("XML_ROW_TAG_MISSING", Some("42KDF"), "<rowTag> option is required for reading/writing files in XML format."),
];

#[cfg(test)]
mod tests {
    use super::spark_condition;

    #[test]
    fn spark_layout_and_parameters() {
        let (text, values) = spark_condition(
            "[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or view `t` because it already exists. Choose a different name, drop or replace the existing object, or add the IF NOT EXISTS clause to tolerate pre-existing objects.",
        )
        .unwrap();
        assert_eq!(
            text,
            "[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or view `t` because it already exists.\nChoose a different name, drop or replace the existing object, or add the IF NOT EXISTS clause to tolerate pre-existing objects. SQLSTATE: 42P07"
        );
        assert_eq!(values, [("relationName", "`t`".to_owned())]);

        let (text, values) = spark_condition(
            "\n[PARSE_SYNTAX_ERROR] Syntax error at or near 'a': extra input 'a'. SQLSTATE: 42601 (line 1, pos 9)",
        )
        .unwrap();
        assert!(text.starts_with("\n[PARSE_SYNTAX_ERROR] Syntax error at or near 'a': extra"));
        assert!(text.ends_with("SQLSTATE: 42601 (line 1, pos 9)"));
        assert_eq!(
            values,
            [
                ("error", "'a'".to_owned()),
                ("hint", ": extra input 'a'".to_owned())
            ]
        );

        let (_, values) = spark_condition(
            "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `x` cannot be resolved. Did you mean one of the following? [`a`, `b`]. SQLSTATE: 42703; line 1 pos 7;",
        )
        .unwrap();
        assert_eq!(
            values,
            [
                ("objectName", "`x`".to_owned()),
                ("proposal", "`a`, `b`".to_owned())
            ]
        );
        assert!(spark_condition("[DIVIDE_BY_ZERO] something else. SQLSTATE: 22012").is_none());
    }
}
