use datafusion::arrow::array::{Array, Int32Array, ListArray, MapArray, StringArray, StructArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

#[tokio::test]
async fn from_json_parses_constant_struct_schema_with_nested_values_permissively() {
    let batches = NativeSession::new()
        .sql(
            "SELECT from_json(doc, 'struct<id:int,name:string,tags:array<string>,attrs:map<string,int>>') AS parsed \
             FROM VALUES \
                ('{\"id\":7,\"name\":\"Ada\",\"tags\":[\"rust\",2],\"attrs\":{\"ok\":3,\"bad\":\"x\"}}'), \
                ('{\"id\":\"bad\",\"name\":\"missing tags\"}'), \
                ('{'), \
                (CAST(NULL AS STRING)) \
             AS input(doc)",
        )
        .await
        .expect("from_json with constant DDL should plan")
        .collect()
        .await
        .expect("from_json should materialize nested Arrow values");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];

    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 4);
    let parsed = batch
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json struct schema should return STRUCT");
    assert!(matches!(parsed.data_type(), DataType::Struct(fields) if fields.len() == 4));

    let ids = parsed
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(ids.value(0), 7);
    assert!(ids.is_null(1));
    assert!(ids.is_null(2));
    assert!(ids.is_null(3));

    let names = parsed
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(names.value(0), "Ada");
    assert_eq!(names.value(1), "missing tags");
    assert!(names.is_null(2));
    assert!(names.is_null(3));

    let tags = parsed
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(tags.value_length(0), 2);
    let tag_values = tags
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(tag_values.value(0), "rust");
    assert!(tag_values.is_null(1));
    assert!(tags.is_null(1));
    assert!(tags.is_null(2));
    assert!(tags.is_null(3));

    let attrs = parsed
        .column(3)
        .as_any()
        .downcast_ref::<MapArray>()
        .unwrap();
    assert_eq!(attrs.value_length(0), 2);
    let map_values = attrs
        .entries()
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(map_values.value(0), 3);
    assert!(map_values.is_null(1));
    assert!(attrs.is_null(1));
    assert!(attrs.is_null(2));
    assert!(attrs.is_null(3));
}

#[tokio::test]
async fn from_json_parses_iso_dates_into_date32_fields() {
    let batches = NativeSession::new()
        .sql("SELECT from_json('{\"created\":\"2024-02-29\"}', 'struct<created:date>') AS parsed")
        .await
        .expect("DATE DDL schema should plan")
        .collect()
        .await
        .expect("ISO date text should parse into a Spark DATE");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];
    let parsed = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should return the declared STRUCT");
    let dates = parsed
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Date32Array>()
        .expect("DATE fields should use Arrow Date32");
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    let expected = chrono::NaiveDate::from_ymd_opt(2024, 2, 29)
        .unwrap()
        .signed_duration_since(epoch)
        .num_days() as i32;
    assert_eq!(dates.value(0), expected);
}

#[tokio::test]
async fn from_json_applies_spark_date_format_option() {
    let batches = NativeSession::new()
        .sql("SELECT from_json('{\"created\":\"29/02/2024\"}', 'struct<created:date>', map('dateFormat', 'dd/MM/yyyy')) AS parsed")
        .await
        .expect("dateFormat option should plan")
        .collect()
        .await
        .expect("dateFormat should parse matching date strings");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];
    let parsed = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the declared STRUCT");
    let dates = parsed
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Date32Array>()
        .expect("DATE fields should use Arrow Date32");
    assert_eq!(dates.value(0), 19_782);
}

#[tokio::test]
async fn from_json_parses_decimal_fields_without_binary_float_loss() {
    let batches = NativeSession::new()
        .sql("SELECT from_json('{\"amount\":123.4567}', 'struct<amount:decimal(8,2)>') AS parsed")
        .await
        .expect("DECIMAL DDL schema should plan")
        .collect()
        .await
        .expect("JSON decimal tokens should materialize natively");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];
    let parsed = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the declared STRUCT");
    let amounts = parsed
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Decimal128Array>()
        .expect("DECIMAL fields should use Arrow Decimal128");
    assert_eq!(amounts.value(0), 12_346);
    assert_eq!(amounts.precision(), 8);
    assert_eq!(amounts.scale(), 2);
}

#[tokio::test]
async fn from_json_parses_timestamp_ntz_fields_to_microsecond_precision() {
    let batches = NativeSession::new()
        .sql("SELECT from_json('{\"created\":\"2024-02-29T12:34:56.123456789\"}', 'struct<created:timestamp_ntz>') AS parsed")
        .await
        .expect("TIMESTAMP_NTZ DDL schema should plan")
        .collect()
        .await
        .expect("local timestamp text should materialize natively");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];
    let parsed = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the declared STRUCT");
    let timestamps = parsed
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::TimestampMicrosecondArray>()
        .expect("TIMESTAMP_NTZ should use Arrow microsecond timestamps");
    assert_eq!(timestamps.value(0), 1_709_210_096_123_456);
    assert!(matches!(
        timestamps.data_type(),
        datafusion::arrow::datatypes::DataType::Timestamp(
            datafusion::arrow::datatypes::TimeUnit::Microsecond,
            None
        )
    ));
}

#[tokio::test]
async fn from_json_applies_spark_timestamp_ntz_format_option() {
    let batches = NativeSession::new()
        .sql("SELECT from_json('{\"created\":\"29/02/2024 12.34.56\"}', 'struct<created:timestamp_ntz>', map('timestampNTZFormat', 'dd/MM/yyyy HH.mm.ss')) AS parsed")
        .await
        .expect("timestampNTZFormat option should plan")
        .collect()
        .await
        .expect("timestampNTZFormat should parse matching local timestamp strings");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];
    let parsed = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the declared STRUCT");
    let timestamps = parsed
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::TimestampMicrosecondArray>()
        .expect("TIMESTAMP_NTZ should use Arrow microsecond timestamps");
    assert_eq!(timestamps.value(0), 1_709_210_096_000_000);
}

#[tokio::test]
async fn from_json_timestamp_schema_matches_spark_ltz_type_and_text() {
    let batches = NativeSession::new()
        .sql(
            "SELECT typeof(v), CAST(v AS STRING) FROM (SELECT from_json(\
             '{\"time\":\"26/08/2015\"}', 'time Timestamp', \
             map('timestampFormat', 'dd/MM/yyyy')) AS v)",
        )
        .await
        .expect("TIMESTAMP schema should plan")
        .collect()
        .await
        .expect("Spark timestampFormat should parse the local timestamp");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];
    assert_eq!(
        array_value_to_string(batches[0].column(0), 0).unwrap(),
        "struct<time:timestamp>"
    );
    assert_eq!(
        array_value_to_string(batches[0].column(1), 0).unwrap(),
        "{2015-08-26 00:00:00}"
    );
}

#[tokio::test]
async fn from_json_decodes_binary_fields_from_base64() {
    let batches = NativeSession::new()
        .sql("SELECT from_json(doc, 'struct<payload:binary>') AS parsed FROM VALUES ('{\"payload\":\"AQID\"}'), ('{\"payload\":\"@@@\"}') AS input(doc)")
        .await
        .expect("BINARY DDL schema should plan")
        .collect()
        .await
        .expect("Base64 JSON fields should materialize natively");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];
    let parsed = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the declared STRUCT");
    let payloads = parsed
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::BinaryArray>()
        .expect("BINARY fields should use Arrow Binary");
    assert_eq!(payloads.value(0), &[1, 2, 3]);
    assert!(payloads.is_null(1));
}

#[tokio::test]
async fn from_json_parses_time_fields_at_declared_precision() {
    let batches = {
        let session = NativeSession::new();
        session.set_spark_config("spark.sql.timeType.enabled", "true").unwrap();
        session
    }
        .sql("SELECT from_json('{\"default_precision\":\"12:34:56.123456789\",\"nanosecond_precision\":\"12:34:56.123456789\"}', 'struct<default_precision:time,nanosecond_precision:time(9)>') AS parsed")
        .await
        .expect("TIME DDL schemas should plan")
        .collect()
        .await
        .expect("JSON time values should materialize natively");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];
    let parsed = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the declared STRUCT");
    let micros = parsed
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Time64MicrosecondArray>()
        .expect("default TIME precision should use microseconds");
    let nanos = parsed
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Time64NanosecondArray>()
        .expect("TIME(9) should use nanoseconds");
    assert_eq!(micros.value(0), 45_296_123_456);
    assert_eq!(nanos.value(0), 45_296_123_456_789);
}

#[tokio::test]
async fn from_json_applies_spark_time_format_option() {
    let batches = {
        let session = NativeSession::new();
        session.set_spark_config("spark.sql.timeType.enabled", "true").unwrap();
        session
    }
        .sql("SELECT from_json('{\"clock\":\"12.34.56\"}', 'struct<clock:time>', map('timeFormat', 'HH.mm.ss')) AS parsed")
        .await
        .expect("timeFormat option should plan")
        .collect()
        .await
        .expect("timeFormat should parse matching local time strings");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];
    let parsed = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the declared STRUCT");
    let clock = parsed
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Time64MicrosecondArray>()
        .expect("default TIME precision should use microseconds");
    assert_eq!(clock.value(0), 45_296_000_000);
}

#[tokio::test]
async fn from_json_supports_permissive_and_failfast_modes() {
    let batches = NativeSession::new()
        .sql("SELECT from_json('null', 'array<int>') AS value")
        .await
        .expect("top-level NULL JSON should plan")
        .collect()
        .await
        .expect("top-level NULL JSON should execute");
    // VALUES arrive in Spark's slices: one batch each.
    let batches =
        vec![datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()];
    assert!(batches[0].column(0).is_null(0));

    let permissive = NativeSession::new()
        .sql("SELECT from_json('{', 'struct<id:int>', map('MoDe', 'permissive')) AS parsed")
        .await
        .expect("PERMISSIVE mode should plan")
        .collect()
        .await
        .expect("PERMISSIVE mode should retain malformed rows as NULL fields");
    let parsed = permissive[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("PERMISSIVE mode returns the requested STRUCT");
    assert!(parsed.column(0).is_null(0));

    let per_row_modes = NativeSession::new()
        .sql("SELECT from_json(doc, 'struct<id:int>', map('mode', mode)) AS parsed FROM VALUES ('{\"id\":7}', 'FAILFAST'), ('{', 'PERMISSIVE') AS input(doc, mode)")
        .await
        .expect("row-wise parser options should plan")
        .collect()
        .await
        .expect("each row should use its own Spark parse mode");
    let per_row_modes = datafusion::arrow::compute::concat_batches(
        &per_row_modes[0].schema(),
        &per_row_modes,
    )
    .unwrap();
    let parsed = per_row_modes
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let ids = parsed
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT schema field");
    assert_eq!(ids.value(0), 7);
    assert!(ids.is_null(1));

    let leading_zeros = NativeSession::new()
        .sql("SELECT from_json('{\"id\":0007}', 'struct<id:int>', map('allowNumericLeadingZeros', 'true')) AS parsed")
        .await
        .expect("allowNumericLeadingZeros should plan")
        .collect()
        .await
        .expect("allowNumericLeadingZeros should normalize integer tokens");
    let parsed = leading_zeros[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let ids = parsed
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT schema field");
    assert_eq!(ids.value(0), 7);

    let strict_leading_zeros = NativeSession::new()
        .sql("SELECT from_json('{\"id\":0007}', 'struct<id:int>') AS parsed")
        .await
        .expect("default strict number parsing should plan")
        .collect()
        .await
        .expect("default strict number parsing should use permissive malformed-row handling");
    let parsed = strict_leading_zeros[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    assert!(parsed.column(0).is_null(0));

    let comments = NativeSession::new()
        .sql("SELECT from_json('{/* header */ \"id\":7, \"url\":\"https://example.test/a//b\" /* tail */}', 'struct<id:int,url:string>', map('allowComments', 'true')) AS parsed")
        .await
        .expect("allowComments should plan")
        .collect()
        .await
        .expect("allowComments should ignore comments outside JSON strings only");
    let parsed = comments[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let ids = parsed
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT schema field");
    let urls = parsed
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("STRING schema field");
    assert_eq!(ids.value(0), 7);
    assert_eq!(urls.value(0), "https://example.test/a//b");

    let unquoted_fields = NativeSession::new()
        .sql("SELECT from_json('{id:7, nested:{name:\"Ada\", café:\"oui\"}}', 'struct<id:int,nested:struct<name:string,`café`:string>>', map('allowUnquotedFieldNames', 'true')) AS parsed")
        .await
        .expect("allowUnquotedFieldNames should plan")
        .collect()
        .await
        .expect("allowUnquotedFieldNames should quote nested object keys");
    let parsed = unquoted_fields[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let ids = parsed
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT schema field");
    let nested = parsed
        .column(1)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("nested STRUCT schema field");
    let names = nested
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("nested STRING schema field");
    assert_eq!(ids.value(0), 7);
    let nested = parsed
        .column(1)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("nested schema should be preserved");
    let cafe = nested
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("quoted DDL field name should be preserved");
    assert_eq!(cafe.value(0), "oui");
    assert_eq!(names.value(0), "Ada");

    let backslash_escape = NativeSession::new()
        .sql("SELECT from_json('{\"text\":\"a\\q\"}', 'struct<text:string>', map('allowBackslashEscapingAnyCharacter', 'true')) AS parsed")
        .await
        .expect("allowBackslashEscapingAnyCharacter should plan")
        .collect()
        .await
        .expect("allowBackslashEscapingAnyCharacter should accept unknown escapes");
    let parsed = backslash_escape[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let text = parsed
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("STRING schema field");
    assert_eq!(text.value(0), "aq");

    let non_numeric_numbers = NativeSession::new()
        .sql("SELECT from_json('{\"nan\":NaN,\"positive\":+Infinity,\"negative\":-INF}', 'struct<nan:double,positive:double,negative:double>') AS parsed")
        .await
        .expect("Spark's default allowNonNumericNumbers should plan")
        .collect()
        .await
        .expect("Spark's default allowNonNumericNumbers should parse NaN and infinity");
    let parsed = non_numeric_numbers[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let nan_values = parsed
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .expect("DOUBLE schema field");
    let positive_values = parsed
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .expect("DOUBLE schema field");
    let negative_values = parsed
        .column(2)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .expect("DOUBLE schema field");
    assert!(nan_values.value(0).is_nan());
    assert_eq!(positive_values.value(0), f64::INFINITY);
    assert_eq!(negative_values.value(0), f64::NEG_INFINITY);

    let unquoted_control = NativeSession::new()
        .sql("SELECT from_json('{\"text\":\"a\tb\"}', 'struct<text:string>', map('allowUnquotedControlChars', 'true')) AS parsed")
        .await
        .expect("allowUnquotedControlChars should plan")
        .collect()
        .await
        .expect("allowUnquotedControlChars should escape raw tabs before parsing");
    let parsed = unquoted_control[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let text = parsed
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("STRING schema field");
    assert_eq!(text.value(0), "a\tb");

    let strict_non_numeric_numbers = NativeSession::new()
        .sql("SELECT from_json('{\"value\":NaN}', 'struct<value:double>', map('allowNonNumericNumbers', 'false')) AS parsed")
        .await
        .expect("disabling nonnumeric tokens should plan")
        .collect()
        .await
        .expect("disabled nonnumeric tokens should use permissive malformed handling");
    let parsed = strict_non_numeric_numbers[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    assert!(parsed.column(0).is_null(0));

    let single_quoted = NativeSession::new()
        .sql("SELECT from_json('{''id'': ''Ada''}', 'struct<id:string>') AS parsed")
        .await
        .expect("Spark's default allowSingleQuotes option should plan")
        .collect()
        .await
        .expect("Spark's default allowSingleQuotes option should parse");
    let parsed = single_quoted[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let names = parsed
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("STRING schema field");
    assert_eq!(names.value(0), "Ada");

    let default_corrupt_column = NativeSession::new()
        .sql("SELECT from_json('{', 'struct<id:int,_corrupt_record:string>') AS parsed")
        .await
        .expect("default corrupt-record column should plan")
        .collect()
        .await
        .expect("default corrupt-record column should retain malformed JSON");
    let parsed = default_corrupt_column[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let corrupt_records = parsed
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("corrupt record field should be STRING");
    assert_eq!(corrupt_records.value(0), "{");

    let custom_corrupt_column = NativeSession::new()
        .sql("SELECT from_json('{bad', 'struct<id:int,raw_json:string>', map('columnNameOfCorruptRecord', 'raw_json')) AS parsed")
        .await
        .expect("custom corrupt-record column should plan")
        .collect()
        .await
        .expect("custom corrupt-record column should retain malformed JSON");
    let parsed = custom_corrupt_column[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let corrupt_records = parsed
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("custom corrupt record field should be STRING");
    assert_eq!(corrupt_records.value(0), "{bad");

    let type_corrupt = NativeSession::new()
        .sql("SELECT from_json('{\"id\":\"bad\",\"name\":\"kept\"}', 'struct<id:int,name:string,raw_json:string>', map('columnNameOfCorruptRecord', 'raw_json')) AS parsed")
        .await
        .expect("corrupt type conversion should plan")
        .collect()
        .await
        .expect("PERMISSIVE mode should retain valid fields and original malformed row");
    let parsed = type_corrupt[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let names = parsed
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("STRING schema field");
    let corrupt_records = parsed
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("corrupt record field should be STRING");
    assert!(parsed.column(0).is_null(0));
    assert_eq!(names.value(0), "kept");
    assert_eq!(
        corrupt_records.value(0),
        "{\"id\":\"bad\",\"name\":\"kept\"}"
    );

    let strict_quotes = NativeSession::new()
        .sql("SELECT from_json('{''id'': ''Ada''}', 'struct<id:string>', map('allowSingleQuotes', 'false')) AS parsed")
        .await
        .expect("disabling allowSingleQuotes should plan")
        .collect()
        .await
        .expect("PERMISSIVE mode should null a disallowed single-quoted record");
    let parsed = strict_quotes[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    assert!(parsed.column(0).is_null(0));

    let ignored_line_options = NativeSession::new()
        .sql("SELECT from_json('{\"id\":7}', 'struct<id:int>', map('multiLine', 'true', 'encoding', 'UTF-16', 'lineSep', 'CUSTOM')) AS parsed")
        .await
        .expect("JSON built-in functions should plan ignored file-reader options")
        .collect()
        .await
        .expect("Spark JSON built-in functions ignore multiLine and encoding");
    let parsed = ignored_line_options[0]
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("from_json should preserve the requested STRUCT");
    let ids = parsed
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("INT schema field");
    assert_eq!(ids.value(0), 7);

    for input in ["'{'", "'{\"id\":\"bad\"}'"] {
        let result = NativeSession::new()
            .sql(&format!(
                "SELECT from_json({input}, 'struct<id:int>', map('mode', 'FAILFAST'))"
            ))
            .await
            .expect("FAILFAST mode should plan")
            .collect()
            .await;
        assert!(
            result.is_err(),
            "FAILFAST mode must reject malformed records"
        );
    }

    let drop_malformed = NativeSession::new()
        .sql("SELECT from_json('[1]', 'array<int>', map('mode', 'DROPMALFORMED'))")
        .await
        .expect("DROPMALFORMED query should plan")
        .collect()
        .await;
    assert!(
        drop_malformed.is_err(),
        "Spark JSON built-in functions reject DROPMALFORMED mode"
    );

    let unsupported_option = NativeSession::new()
        .sql("SELECT from_json('[1]', 'array<int>', map('prefersDecimal', 'true'))")
        .await
        .expect("unsupported-option query should plan")
        .collect()
        .await;
    assert!(
        unsupported_option.is_err(),
        "unsupported options must not be ignored"
    );
}
