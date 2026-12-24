//! Spark's `next_day`: under ANSI mode an unknown day of week raises
//! `ILLEGAL_DAY_OF_WEEK` (datafusion-spark returns NULL).

use datafusion::arrow::array::Array;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_spark::function::datetime::next_day::SparkNextDay;

#[derive(Debug, PartialEq, Eq, Hash, Default)]
pub(crate) struct NextDay(SparkNextDay);

fn is_day_of_week(text: &str) -> bool {
    matches!(
        text.to_uppercase().as_str(),
        "MO" | "MON"
            | "MONDAY"
            | "TU"
            | "TUE"
            | "TUESDAY"
            | "WE"
            | "WED"
            | "WEDNESDAY"
            | "TH"
            | "THU"
            | "THURSDAY"
            | "FR"
            | "FRI"
            | "FRIDAY"
            | "SA"
            | "SAT"
            | "SATURDAY"
            | "SU"
            | "SUN"
            | "SUNDAY"
    )
}

impl ScalarUDFImpl for NextDay {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn signature(&self) -> &Signature {
        self.0.signature()
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Date32)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        self.0.return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.config_options.execution.enable_ansi_mode && args.args.len() == 2 {
            let dates = args.args[0].to_array(args.number_rows)?;
            let days = cast(&args.args[1].to_array(args.number_rows)?, &DataType::Utf8)?;
            let days = days
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>();
            for (row, day) in days.into_iter().flatten().enumerate() {
                if let Some(day) = day.filter(|day| !dates.is_null(row) && !is_day_of_week(day)) {
                    return Err(DataFusionError::Execution(format!(
                        "[ILLEGAL_DAY_OF_WEEK] Illegal input for day of week: {day}. SQLSTATE: 22009"
                    )));
                }
            }
        }
        self.0.invoke_with_args(args)
    }
}
