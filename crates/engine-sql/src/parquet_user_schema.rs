//! Spark's vectorized Parquet reader refuses a user schema whose type its
//! column updaters cannot produce from the file's physical type
//! (`ParquetVectorUpdaterFactory`), failing the read with
//! `FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH`.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::TableType;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;
use parquet::basic::{ConvertedType, LogicalType, Type as PhysicalType};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::schema::types::ColumnDescriptor;

/// Spark's SQL name for a user-schema type this check knows.
fn spark_type(data_type: &DataType) -> Option<String> {
    Some(match data_type {
        DataType::Int8 => "tinyint".into(),
        DataType::Int16 => "smallint".into(),
        DataType::Int32 => "int".into(),
        DataType::Int64 => "bigint".into(),
        DataType::Float32 => "float".into(),
        DataType::Float64 => "double".into(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string".into(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "binary".into(),
        DataType::Boolean => "boolean".into(),
        DataType::Date32 => "date".into(),
        DataType::Timestamp(_, Some(_)) => "timestamp".into(),
        DataType::Timestamp(_, None) => "timestamp_ntz".into(),
        DataType::Decimal128(p, s) => format!("decimal({p},{s})"),
        _ => return None,
    })
}

/// Whether Spark reads `column` as `target`.
fn readable(column: &ColumnDescriptor, target: &DataType) -> bool {
    use DataType as D;
    let widens = |precision: i32, scale: i32| match target {
        D::Decimal128(p, s) => {
            i32::from(*s) >= scale && i32::from(*p) - i32::from(*s) >= precision - scale
        }
        _ => false,
    };
    let decimal = match column.logical_type_ref() {
        Some(LogicalType::Decimal(decimal)) => Some((decimal.precision, decimal.scale)),
        _ if column.converted_type() == ConvertedType::DECIMAL => {
            Some((column.type_precision(), column.type_scale()))
        }
        _ => None,
    };
    let integral = matches!(target, D::Int8 | D::Int16 | D::Int32 | D::Int64 | D::Float64 | D::Date32);
    match column.physical_type() {
        PhysicalType::BOOLEAN => matches!(target, D::Boolean),
        PhysicalType::INT32 => {
            let date = matches!(column.logical_type_ref(), Some(LogicalType::Date))
                || column.converted_type() == ConvertedType::DATE;
            if date {
                integral || matches!(target, D::Timestamp(_, None))
            } else {
                let (precision, scale) = decimal.unwrap_or((10, 0));
                integral || widens(precision, scale)
            }
        }
        PhysicalType::INT64 => match column.logical_type_ref() {
            Some(LogicalType::Timestamp(timestamp)) => {
                matches!(target, D::Timestamp(..))
                    || !timestamp.is_adjusted_to_u_t_c && matches!(target, D::Int64)
            }
            _ if matches!(
                column.converted_type(),
                ConvertedType::TIMESTAMP_MICROS | ConvertedType::TIMESTAMP_MILLIS
            ) =>
            {
                matches!(target, D::Timestamp(..))
            }
            _ => {
                let (precision, scale) = decimal.unwrap_or((20, 0));
                matches!(target, D::Int64) || widens(precision, scale)
            }
        },
        PhysicalType::FLOAT => matches!(target, D::Float32 | D::Float64),
        PhysicalType::DOUBLE => matches!(target, D::Float64),
        PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY => match decimal {
            Some((precision, scale)) => {
                matches!(target, D::Binary | D::LargeBinary | D::BinaryView) || widens(precision, scale)
            }
            None if column.physical_type() == PhysicalType::BYTE_ARRAY => matches!(
                target,
                D::Utf8 | D::LargeUtf8 | D::Utf8View | D::Binary | D::LargeBinary | D::BinaryView
            ),
            None => true,
        },
        PhysicalType::INT96 => true,
    }
}

/// Spark's error for the first user-schema column `file` cannot be read as,
/// matching names case-insensitively among top-level primitive columns.
pub fn mismatch(file: &std::path::Path, schema: &Schema) -> Option<String> {
    let reader = SerializedFileReader::new(std::fs::File::open(file).ok()?).ok()?;
    let descriptor = reader.metadata().file_metadata().schema_descr_ptr();
    for field in schema.fields() {
        let Some(expected) = spark_type(field.data_type()) else {
            continue;
        };
        let column = descriptor.columns().iter().find(|column| {
            column.path().parts().len() == 1 && column.name().eq_ignore_ascii_case(field.name())
        });
        if let Some(column) = column.filter(|column| !readable(column, field.data_type())) {
            return Some(format!(
                "[FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH] Encountered error while reading file file://{}. Data type mismatches when reading Parquet column [{}]. Expected Spark type {expected}, actual Parquet type {}. SQLSTATE: KD001",
                file.display(),
                column.name(),
                column.physical_type()
            ));
        }
    }
    None
}

/// A relation of `schema` whose scan fails with `message`: Spark reports a
/// file's read error when a job runs, not when the DataFrame is analyzed.
#[derive(Debug)]
pub struct FailingScan {
    pub schema: SchemaRef,
    pub message: String,
}

#[async_trait]
impl TableProvider for FailingScan {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Err(DataFusionError::Execution(self.message.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Field;

    #[test]
    fn follows_spark_updaters() {
        let dir = std::env::temp_dir().join(format!("spark-rust-pq-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("t.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("i", DataType::Int32, true),
            Field::new("d", DataType::Float64, true),
            Field::new("s", DataType::Utf8, true),
        ]));
        let batch = datafusion::arrow::record_batch::RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(datafusion::arrow::array::Int32Array::from(vec![1])),
                Arc::new(datafusion::arrow::array::Float64Array::from(vec![1.5])),
                Arc::new(datafusion::arrow::array::StringArray::from(vec!["a"])),
            ],
        )
        .unwrap();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&file).unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let check = |name: &str, data_type: DataType| {
            mismatch(&file, &Schema::new(vec![Field::new(name, data_type, true)]))
        };
        for ok in [DataType::Int64, DataType::Int16, DataType::Float64, DataType::Date32, DataType::Decimal128(22, 2)] {
            assert_eq!(check("I", ok), None);
        }
        assert!(check("i", DataType::Utf8).unwrap().contains("Expected Spark type string, actual Parquet type INT32"));
        assert!(check("i", DataType::Decimal128(10, 2)).is_some());
        assert!(check("d", DataType::Float32).is_some());
        assert_eq!(check("s", DataType::Binary), None);
        assert!(check("s", DataType::Int32).is_some());
        let _ = std::fs::remove_dir_all(dir);
    }
}
