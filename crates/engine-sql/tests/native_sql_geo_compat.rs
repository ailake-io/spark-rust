//! Spark 4.3 geometry WKB functions; expected values come from Spark 4.3.0.

use datafusion::arrow::util::display::array_value_to_string;
use engine_sql::NativeSession;

async fn value(sql: &str) -> String {
    let batches = NativeSession::new()
        .sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql} should plan: {error}"))
        .collect()
        .await
        .unwrap_or_else(|error| panic!("{sql} should execute: {error}"));
    array_value_to_string(batches[0].column(0), 0).unwrap()
}

const POINT: &str = "X'0101000000000000000000F03F0000000000000040'";
const LINE: &str =
    "X'01020000000200000000000000000000000000000000000000000000000000F03F0000000000000040'";

#[tokio::test]
async fn geomfromwkb_and_asbinary_round_trip() {
    let cases = [
        (
            format!("SELECT hex(st_asbinary(st_geomfromwkb({POINT})))"),
            "0101000000000000000000F03F0000000000000040",
        ),
        (
            format!("SELECT hex(st_asbinary(st_geogfromwkb({POINT})))"),
            "0101000000000000000000F03F0000000000000040",
        ),
        (
            format!("SELECT hex(st_asbinary(st_geomfromwkb({POINT}), 'XDR'))"),
            "00000000013FF00000000000004000000000000000",
        ),
        (
            format!("SELECT hex(st_asbinary(st_geomfromwkb({POINT}, 4326)))"),
            "0101000000000000000000F03F0000000000000040",
        ),
        (
            format!("SELECT hex(st_asbinary(st_geomfromwkb({LINE}), 'XDR'))"),
            "000000000200000002000000000000000000000000000000003FF00000000000004000000000000000",
        ),
        (
            format!("SELECT hex(st_asbinary(st_geomfromwkb({LINE})))"),
            "01020000000200000000000000000000000000000000000000000000000000F03F0000000000000040",
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(value(&sql).await, expected, "{sql}");
    }
}

#[tokio::test]
async fn srid_defaults_and_setsrid_match_spark() {
    let cases = [
        (format!("SELECT st_srid(st_geomfromwkb({POINT}))"), "0"),
        (format!("SELECT st_srid(st_geogfromwkb({POINT}))"), "4326"),
        (
            format!("SELECT st_srid(st_geomfromwkb({POINT}, 4326))"),
            "4326",
        ),
        (
            format!("SELECT st_srid(st_geogfromwkb({POINT}, 3857))"),
            "3857",
        ),
        (
            format!("SELECT st_srid(st_setsrid(st_geomfromwkb({POINT}), 3857))"),
            "3857",
        ),
        (
            format!("SELECT st_srid(st_setsrid(ST_GeogFromWKB({POINT}), 4326))"),
            "4326",
        ),
        ("SELECT st_srid(st_geomfromwkb(NULL))".to_string(), ""),
        ("SELECT hex(st_asbinary(st_geomfromwkb(NULL)))".to_string(), ""),
        (format!("SELECT typeof(st_geomfromwkb({POINT}))"), "geometry(0)"),
        (format!("SELECT typeof(st_geogfromwkb({POINT}))"), "geography(4326)"),
        (format!("SELECT typeof(st_setsrid(st_geomfromwkb({POINT}), 4326))"), "geometry(4326)"),
        (format!("SELECT typeof(st_geomfromwkb({POINT}, 3857))"), "geometry(3857)"),
        (
            format!("SELECT typeof(array(st_geomfromwkb({POINT}), st_geomfromwkb({POINT}, 4326)))"),
            "array<geometry(any)>",
        ),
        (
            format!("SELECT st_srid(array(st_geomfromwkb({POINT}), st_geomfromwkb({POINT}, 4326))[1])"),
            "4326",
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(value(&sql).await, expected, "{sql}");
    }
}
