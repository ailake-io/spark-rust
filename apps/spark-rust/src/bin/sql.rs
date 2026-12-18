use engine_sql::{NativeSession, SparkSessionOptions, col, lit};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Deeply nested Spark plans recurse past tokio's default 2 MiB stacks.
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(16 * 1024 * 1024)
        .build()?
        .block_on(run())
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let session = NativeSession::with_options(SparkSessionOptions {
        ansi_enabled: true,
        legacy_size_of_null: true,
        legacy_lpad_rpad_always_return_string: false,
        legacy_java_charsets: false,
        legacy_coding_error_action: false,
        avro_datetime_rebase_mode_in_read: engine_sql::AvroDatetimeRebaseMode::Exception,
        time_zone: Some("UTC".into()),
        timestamp_nanos_types_enabled: false,
        timestamp_type_ntz: false,
    });
    let spark_semantics = session
        .sql("SELECT CAST(1 AS LONG) AS spark_long, 1 / 2 AS spark_division")
        .await?;
    println!("Spark dialect/functions:");
    for batch in spark_semantics.collect().await? {
        println!("{batch:?}");
    }

    let query = session
        .sql(
            "SELECT team, COUNT(*) AS games, SUM(points) AS total_points \
             FROM (VALUES ('Rust', 12), ('Rust', 9), ('Arrow', 15)) \
             AS scores(team, points) \
             GROUP BY team ORDER BY team",
        )
        .await?
        .filter(col("total_points").gt(lit(10_i64)))?
        .with_column("average_points", col("total_points") / col("games"))?;

    println!("Logical plan:\n{}", query.logical_plan());
    for batch in query.collect().await? {
        println!("{batch:?}");
    }
    Ok(())
}
