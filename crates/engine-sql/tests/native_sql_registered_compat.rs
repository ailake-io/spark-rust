use datafusion::arrow::array::{
    Array, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray,
};
use engine_sql::NativeSession;

#[tokio::test]
async fn boolean_aggregate_aliases_follow_spark_null_semantics() {
    let session = NativeSession::new();
    let batches = session
        .sql("WITH input(flag, grp) AS (VALUES (TRUE, 1), (CAST(NULL AS BOOLEAN), 1), (FALSE, 1), (CAST(NULL AS BOOLEAN), 2)) SELECT grp, any(flag) AS any_value, some(flag) AS some_value, every(flag) AS every_value FROM input GROUP BY grp ORDER BY grp")
        .await
        .expect("boolean aggregate aliases should plan")
        .collect()
        .await
        .expect("boolean aggregate aliases should execute");
    let batch = &batches[0];
    let any = batch
        .column(1)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("any output");
    let some = batch
        .column(2)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("some output");
    let every = batch
        .column(3)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("every output");
    assert!(any.value(0));
    assert!(some.value(0));
    assert!(!every.value(0));
    assert!(any.is_null(1));
    assert!(some.is_null(1));
    assert!(every.is_null(1));

    let empty = session
        .sql("WITH input(flag, grp) AS (VALUES (TRUE, 1), (CAST(NULL AS BOOLEAN), 1), (FALSE, 1), (CAST(NULL AS BOOLEAN), 2)) SELECT any(flag) AS any_value, some(flag) AS some_value, every(flag) AS every_value FROM input WHERE grp = 99")
        .await
        .expect("empty boolean aggregate should plan")
        .collect()
        .await
        .expect("empty boolean aggregate should execute");
    for column in empty[0].columns() {
        assert!(column.is_null(0));
    }
}

#[tokio::test]
async fn positive_sign_and_log1p_keep_spark_types_and_ieee_values() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT positive(CAST(7 AS BIGINT)) AS positive_value, positive(CAST(NULL AS BIGINT)) AS null_positive, sign(-3) AS negative_sign, sign(CAST('-0.0' AS DOUBLE)) AS negative_zero_sign, log1p(CAST(0.5 AS DOUBLE)) AS log_value, log1p(CAST(-2.0 AS DOUBLE)) AS invalid_log")
        .await
        .expect("math functions should plan")
        .collect()
        .await
        .expect("math functions should execute");
    let batch = &batches[0];
    assert_eq!(
        batch.column(0).data_type(),
        &datafusion::arrow::datatypes::DataType::Int64
    );
    let positive = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("positive output");
    assert_eq!(positive.value(0), 7);
    assert!(batch.column(1).is_null(0));
    let negative_sign = batch
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("sign output");
    assert_eq!(negative_sign.value(0), -1.0);
    let negative_zero = batch
        .column(3)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("signed zero output");
    assert_eq!(negative_zero.value(0).to_bits(), (-0.0_f64).to_bits());
    let log = batch
        .column(4)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("log1p output");
    assert!((log.value(0) - 0.4054651081081644).abs() < 1e-15);
    let invalid_log = batch
        .column(5)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("invalid log1p output");
    assert!(invalid_log.value(0).is_nan());
}

#[tokio::test]
async fn string_aliases_and_printf_match_common_spark_cases() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT character_length('aé🙂') AS chars, len('aé🙂') AS alias_len, length(CAST('aé🙂' AS BINARY)) AS bytes, lcase('ÄBC') AS lower_value, ucase('äbc') AS upper_value, space(CAST(3 AS INT)) AS spaces, space(3) AS plain_spaces, space(CAST(-1 AS INT)) AS negative_spaces, printf('%04d:%s', 7, 'x') AS formatted, printf('%s', CAST(NULL AS STRING)) AS null_formatted")
        .await
        .expect("string alias query should plan")
        .collect()
        .await
        .expect("string alias query should execute");
    let batch = &batches[0];
    let chars = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap_or_else(|| {
            panic!(
                "character_length output type: {:?}",
                batch.column(0).data_type()
            )
        });
    let alias_len = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap_or_else(|| panic!("len output type: {:?}", batch.column(1).data_type()));
    let bytes = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap_or_else(|| panic!("length output type: {:?}", batch.column(2).data_type()));
    assert_eq!(chars.value(0), 3);
    assert_eq!(alias_len.value(0), 3);
    assert_eq!(bytes.value(0), 7);
    let lower = batch
        .column(3)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("lcase output");
    let upper = batch
        .column(4)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("ucase output");
    assert_eq!(lower.value(0), "äbc");
    assert_eq!(upper.value(0), "ÄBC");
    let spaces = batch
        .column(5)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("space output");
    let plain_spaces = batch
        .column(6)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("plain integer literal space output");
    let negative_spaces = batch
        .column(7)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("negative space output");
    let formatted = batch
        .column(8)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("printf output");
    let null_formatted = batch
        .column(9)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("printf null format output");
    assert_eq!(spaces.value(0), "   ");
    assert_eq!(plain_spaces.value(0), "   ");
    assert_eq!(negative_spaces.value(0), "");
    assert_eq!(formatted.value(0), "0007:x");
    assert_eq!(null_formatted.value(0), "null");
}

#[tokio::test]
async fn ifnull_coalesces_with_common_type_and_preserves_null() {
    let session = NativeSession::new();
    let batches = session
        .sql("SELECT ifnull(CAST(NULL AS BIGINT), 4) AS value, ifnull('left', 'right') AS text_value, ifnull(CAST(NULL AS INT), CAST(NULL AS INT)) AS null_value")
        .await
        .expect("ifnull query should plan")
        .collect()
        .await
        .expect("ifnull query should execute");
    let batch = &batches[0];
    let value = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("ifnull common numeric type");
    assert_eq!(value.value(0), 4);
    let text = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("ifnull string value");
    assert_eq!(text.value(0), "left");
    assert!(batch.column(2).is_null(0));
}
