fn main() -> Result<(), Box<dyn std::error::Error>> {
    spark_rust::main_master(std::env::args().skip(1).collect())
}
