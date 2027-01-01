fn main() -> Result<(), Box<dyn std::error::Error>> {
    spark_rust::main_worker(std::env::args().skip(1).collect())
}
