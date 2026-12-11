use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

async fn first_row(sql: &str) -> Vec<String> {
    let batches = NativeSession::new()
        .sql(sql)
        .await
        .expect("query should plan")
        .collect()
        .await
        .expect("query should execute");
    (0..batches[0].num_columns())
        .map(|index| {
            if batches[0].column(index).is_null(0) {
                "NULL".to_owned()
            } else {
                array_value_to_string(batches[0].column(index), 0).unwrap()
            }
        })
        .collect()
}

/// Values and types from Spark 4.3.0's examples.
#[tokio::test]
async fn xpath_functions_match_spark() {
    assert_eq!(
        first_row(
            "SELECT xpath('<a><b>b1</b><b>b2</b><b>b3</b><c>c1</c><c>c2</c></a>','a/b/text()'), \
             CAST(xpath('<a><b>b1</b><b>b2</b><b>b3</b><c>c1</c><c>c2</c></a>','a/b') AS STRING), \
             xpath_boolean('<a><b>1</b></a>','a/b'), \
             xpath_double('<a><b>1</b><b>2</b></a>', 'sum(a/b)'), \
             xpath_int('<a><b>1</b><b>2</b></a>', 'sum(a/b)'), \
             typeof(xpath_short('<a><b>1</b><b>2</b></a>', 'sum(a/b)')), \
             typeof(xpath_float('<a><b>1</b><b>2</b></a>', 'sum(a/b)')), \
             xpath_string('<a><b>b</b><c>cc</c></a>','a/c')"
        )
        .await,
        [
            "[b1, b2, b3]",
            "[null, null, null]",
            "true",
            "3.0",
            "3",
            "smallint",
            "float",
            "cc"
        ]
    );
}

#[tokio::test]
async fn xml_conversion_functions_match_spark() {
    assert_eq!(
        first_row(
            "SELECT typeof(v), CAST(v AS STRING) FROM (SELECT from_xml(\
             '<p><teacher>Alice</teacher><student><name>Bob</name><rank>1</rank></student>\
             <student><name>Charlie</name><rank>2</rank></student></p>', \
             'STRUCT<teacher: STRING, student: ARRAY<STRUCT<name: STRING, rank: INT>>>') AS v)"
        )
        .await,
        [
            "struct<teacher:string,student:array<struct<name:string,rank:int>>>",
            "{Alice, [{Bob, 1}, {Charlie, 2}]}"
        ]
    );
    assert_eq!(
        first_row(
            "SELECT CAST(from_xml('<p><a>1</a><b>0.8</b></p>', 'a INT, b DOUBLE') AS STRING), \
             schema_of_xml('<p><a>1</a></p>'), \
             schema_of_xml('<p><a attr=\"2\">1</a><a>3</a></p>', map('excludeAttribute', 'true')), \
             to_xml(named_struct('a', 1, 'b', 2)), \
             to_xml(named_struct('time', to_timestamp('2015-08-26', 'yyyy-MM-dd')), \
             map('timestampFormat', 'dd/MM/yyyy'))"
        )
        .await,
        [
            "{1, 0.8}",
            "STRUCT<a: BIGINT>",
            "STRUCT<a: ARRAY<BIGINT>>",
            "<ROW>\n    <a>1</a>\n    <b>2</b>\n</ROW>",
            "<ROW>\n    <time>26/08/2015</time>\n</ROW>"
        ]
    );
}

/// DTD entities are not expanded, so entity-expansion attacks cannot blow up.
#[tokio::test]
async fn xml_entity_definitions_are_not_expanded() {
    let result = NativeSession::new()
        .sql(
            "SELECT xpath_string('<!DOCTYPE a [<!ENTITY x \"aaaaaaaaaa\"><!ENTITY y \"&x;&x;&x;&x;&x;&x;&x;&x;&x;&x;\">]><a>&y;</a>', 'a')",
        )
        .await
        .expect("query should plan")
        .collect()
        .await;
    if let Ok(batches) = result {
        let value = array_value_to_string(batches[0].column(0), 0).unwrap();
        assert!(
            value.len() < 100,
            "entity expanded to {} bytes",
            value.len()
        );
    }
}

#[tokio::test]
async fn from_xml_timestamp_schema_matches_spark_ltz_type_and_text() {
    assert_eq!(
        first_row(
            "SELECT typeof(v), CAST(v AS STRING) FROM (SELECT from_xml(\
             '<p><time>26/08/2015</time></p>', 'time Timestamp', \
             map('timestampFormat', 'dd/MM/yyyy')) AS v)"
        )
        .await,
        ["struct<time:timestamp>", "{2015-08-26 00:00:00}"]
    );
}

#[tokio::test]
async fn deeply_nested_xml_is_rejected_without_overflowing_the_stack() {
    let xml = format!("{}{}", "<a>".repeat(100_000), "</a>".repeat(100_000));
    for function in ["schema_of_xml('{xml}')", "xpath_string('{xml}', 'a')"] {
        let sql = format!("SELECT {}", function.replace("{xml}", &xml));
        let result = NativeSession::new()
            .sql(&sql)
            .await
            .expect("query should plan")
            .collect()
            .await;
        assert!(result.is_err());
    }
}
