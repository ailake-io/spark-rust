//! Spark-compatible `try_avg` aggregate.
//!
//! This delegates numeric accumulation and result typing to DataFusion's
//! decimal-aware AVG implementation, while tracking Spark's bounded decimal
//! sum precision so decimal overflow yields NULL as `try_avg` requires.

use std::str::FromStr;
use std::sync::Arc;

use bigdecimal::BigDecimal;
use datafusion::arrow::array::{Array, BooleanArray, Decimal128Array, StringArray, UInt64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, IntervalDayTimeType, IntervalMonthDayNano, IntervalUnit,
};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility,
};

const SPARK_MAX_DECIMAL_PRECISION: u8 = 38;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct TryAvgFunction {
    inner: AggregateUDF,
    signature: Signature,
    /// `avg` semantics for intervals: overflow raises instead of NULL.
    strict: bool,
}

impl TryAvgFunction {
    pub(crate) fn new() -> Self {
        let inner =
            AggregateUDF::new_from_impl(datafusion::functions_aggregate::average::Avg::new());
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            inner,
            strict: false,
        }
    }

    /// Interval averaging for `avg`, which fails on overflow.
    pub(crate) fn strict() -> Self {
        Self {
            strict: true,
            ..Self::new()
        }
    }
}

/// Spark's `try_sum`: DataFusion-Spark's, plus ANSI interval input (NULL on
/// overflow) which it rejects.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct TrySumFunction {
    inner: AggregateUDF,
    intervals: TryAvgFunction,
}

impl TrySumFunction {
    pub(crate) fn new() -> Self {
        Self {
            inner: datafusion_spark::function::aggregate::try_sum()
                .as_ref()
                .clone(),
            intervals: TryAvgFunction::new(),
        }
    }
}

impl AggregateUDFImpl for TrySumFunction {
    fn name(&self) -> &str {
        "try_sum"
    }

    fn signature(&self) -> &Signature {
        &self.intervals.signature
    }

    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        if matches!(args, [ty] if is_interval_avg_input(ty)) {
            return Ok(args.to_vec());
        }
        let fields = args
            .iter()
            .map(|data_type| Arc::new(Field::new("value", data_type.clone(), true)))
            .collect::<Vec<_>>();
        Ok(fields_with_udf(&fields, &self.inner)?
            .iter()
            .map(|field| field.data_type().clone())
            .collect())
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [ty] if is_interval_avg_input(ty) => Ok(ty.clone()),
            _ => self.inner.return_type(args),
        }
    }

    fn return_field(&self, fields: &[FieldRef]) -> Result<FieldRef> {
        match fields {
            // The sum keeps the input's interval qualifier.
            [field] if is_interval_avg_input(field.data_type()) => Ok(Arc::new(
                Field::new(self.name(), field.data_type().clone(), true)
                    .with_metadata(field.metadata().clone()),
            )),
            _ => Ok(Arc::new(
                self.inner
                    .return_field(fields)?
                    .as_ref()
                    .clone()
                    .with_name(self.name()),
            )),
        }
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if args
            .input_fields
            .first()
            .is_some_and(|f| is_interval_avg_input(f.data_type()))
        {
            return self.intervals.state_fields(args);
        }
        self.inner.state_fields(args)
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let input_type = args
            .expr_fields
            .first()
            .map(|field| field.data_type().clone())
            .unwrap_or(DataType::Null);
        let Some(kind) = interval_avg_kind(&input_type) else {
            return self.inner.accumulator(args);
        };
        let mut accumulator = IntervalAvgAccumulator::new(kind, input_type, false);
        accumulator.sum = true;
        Ok(Box::new(accumulator))
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !args
            .expr_fields
            .first()
            .is_some_and(|f| is_interval_avg_input(f.data_type()))
            && self.inner.groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn datafusion::logical_expr::GroupsAccumulator>> {
        self.inner.create_groups_accumulator(args)
    }

    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        self.inner.default_value(data_type)
    }
}

pub(crate) fn is_interval_avg_input(data_type: &DataType) -> bool {
    interval_avg_kind(data_type).is_some()
}

impl AggregateUDFImpl for TryAvgFunction {
    fn name(&self) -> &str {
        "try_avg"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        if let [data_type] = args {
            if interval_avg_kind(data_type).is_some() {
                return Ok(args.to_vec());
            }
            // TIMESTAMP: DOUBLE seconds (SparkCastRule casts it so first).
            if matches!(data_type, DataType::Timestamp(..)) {
                return Ok(vec![DataType::Float64]);
            }
        }
        let fields = args
            .iter()
            .map(|data_type| Arc::new(Field::new("value", data_type.clone(), true)))
            .collect::<Vec<_>>();
        Ok(fields_with_udf(&fields, &self.inner)?
            .iter()
            .map(|field| field.data_type().clone())
            .collect())
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        if let [ty] = args {
            if interval_avg_kind(ty).is_some() {
                return Ok(ty.clone());
            }
            if let Some((precision, scale)) = crate::spark_avg::decimal_parts(ty) {
                return Ok(crate::spark_avg::decimal_avg_type(precision, scale));
            }
        }
        self.inner.return_type(args)
    }

    fn return_field(&self, fields: &[FieldRef]) -> Result<FieldRef> {
        let types = fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let return_type = self.return_type(&types)?;
        let field = Field::new(self.name(), return_type, true);
        let Some(interval_type) = fields
            .first()
            .and_then(|field| interval_avg_result_type(field))
        else {
            return Ok(Arc::new(field));
        };
        Ok(Arc::new(
            field.with_metadata(
                [(
                    crate::spark_interval_literal_rewrite::SPARK_INTERVAL_TYPE_METADATA.to_owned(),
                    interval_type,
                )]
                .into_iter()
                .collect::<std::collections::HashMap<_, _>>(),
            ),
        ))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if args
            .input_fields
            .first()
            .is_some_and(|field| interval_avg_kind(field.data_type()).is_some())
        {
            return Ok(vec![
                Arc::new(Field::new(
                    format!("{}_interval_sum", args.name),
                    DataType::Utf8,
                    false,
                )),
                Arc::new(Field::new(
                    format!("{}_interval_count", args.name),
                    DataType::UInt64,
                    false,
                )),
                Arc::new(Field::new(
                    format!("{}_interval_overflow", args.name),
                    DataType::Boolean,
                    false,
                )),
            ]);
        }
        if let Some((precision, scale)) = args
            .input_fields
            .first()
            .and_then(|f| crate::spark_avg::decimal_parts(f.data_type()))
        {
            return Ok(crate::spark_avg::decimal_state_fields(
                args.name, precision, scale,
            ));
        }
        let mut fields = vec![Arc::new(Field::new(
            format!("{}_decimal_overflow", args.name),
            DataType::Boolean,
            false,
        ))];
        fields.extend(self.inner.state_fields(args)?);
        Ok(fields)
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let input_type = args
            .expr_fields
            .first()
            .ok_or_else(|| DataFusionError::Plan("try_avg requires an input".into()))?
            .data_type()
            .clone();
        let decimal = crate::spark_avg::decimal_parts(&input_type);
        let return_type = self.return_type(std::slice::from_ref(&input_type))?;
        if let Some(kind) = interval_avg_kind(&input_type) {
            return Ok(Box::new(IntervalAvgAccumulator::new(
                kind,
                return_type,
                self.strict,
            )));
        }
        if let Some((precision, scale)) = decimal {
            return Ok(Box::new(crate::spark_avg::DecimalAvgAccumulator::new(
                precision,
                scale,
                return_type,
                true,
            )));
        }
        let inner = self.inner.accumulator(args)?;
        Ok(Box::new(TryAvgAccumulator {
            inner,
            return_type,
            decimal_sum: BigDecimal::from(0),
            decimal_overflow: false,
            decimal,
        }))
    }
}

#[derive(Debug)]
struct TryAvgAccumulator {
    inner: Box<dyn Accumulator>,
    return_type: DataType,
    decimal_sum: BigDecimal,
    decimal_overflow: bool,
    decimal: Option<(u8, i8)>,
}

impl Accumulator for TryAvgAccumulator {
    fn update_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        if let Some(decimal) = self.decimal {
            self.update_decimal_sum(arrays, decimal)?;
        }
        match self.inner.update_batch(arrays) {
            Ok(()) => Ok(()),
            Err(error) if self.decimal.is_some() && is_overflow_error(&error) => {
                self.decimal_overflow = true;
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.decimal_overflow {
            return self.null_result();
        }
        match self.inner.evaluate() {
            Ok(value) => Ok(value),
            Err(error) if self.decimal.is_some() && is_overflow_error(&error) => self.null_result(),
            Err(error) => Err(error),
        }
    }

    fn size(&self) -> usize {
        self.inner.size() + std::mem::size_of::<Self>() + self.decimal_sum.to_string().capacity()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let mut state = vec![ScalarValue::Boolean(Some(self.decimal_overflow))];
        if let Some((_, scale)) = self.decimal {
            state.push(ScalarValue::Utf8(Some(decimal_sum_state(
                &self.decimal_sum,
                scale,
            ))));
        }
        state.extend(self.inner.state()?);
        Ok(state)
    }

    fn merge_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let offset = if self.decimal.is_some() { 2 } else { 1 };
        if arrays.len() < offset {
            return Err(DataFusionError::Internal(format!(
                "try_avg merge expected at least {offset} state arrays, got {}",
                arrays.len()
            )));
        }
        let overflow = arrays[0]
            .as_any()
            .downcast_ref::<datafusion::arrow::array::BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("try_avg overflow state was not BOOLEAN".into())
            })?;
        if let Some((precision, scale)) = self.decimal {
            let sums = arrays[1]
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("try_avg sum state was not STRING".into())
                })?;
            for row in 0..arrays[0].len() {
                if !overflow.is_null(row) && overflow.value(row) {
                    self.decimal_overflow = true;
                }
                if !sums.is_null(row) {
                    self.decimal_sum += BigDecimal::from_str(sums.value(row)).map_err(|error| {
                        DataFusionError::Internal(format!(
                            "invalid try_avg decimal sum state: {error}"
                        ))
                    })?;
                    self.check_decimal_overflow(precision, scale);
                }
            }
            self.inner.merge_batch(&arrays[offset..])
        } else {
            for row in 0..arrays[0].len() {
                if !overflow.is_null(row) && overflow.value(row) {
                    self.decimal_overflow = true;
                }
            }
            self.inner.merge_batch(&arrays[offset..])
        }
    }

    fn retract_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        if let Some((precision, scale)) = self.decimal {
            self.update_decimal_sum_with_sign(arrays, precision, scale, -1)?;
            self.inner.retract_batch(arrays)?;
        } else {
            self.inner.retract_batch(arrays)?;
        }
        Ok(())
    }
}

impl TryAvgAccumulator {
    fn null_result(&self) -> Result<ScalarValue> {
        ScalarValue::Null.cast_to(&self.return_type)
    }

    fn update_decimal_sum(
        &mut self,
        arrays: &[datafusion::arrow::array::ArrayRef],
        (precision, scale): (u8, i8),
    ) -> Result<()> {
        self.update_decimal_sum_with_sign(arrays, precision, scale, 1)
    }

    fn update_decimal_sum_with_sign(
        &mut self,
        arrays: &[datafusion::arrow::array::ArrayRef],
        precision: u8,
        scale: i8,
        sign: i8,
    ) -> Result<()> {
        let [values] = arrays else {
            return Err(DataFusionError::Internal(format!(
                "try_avg expects one input array, got {}",
                arrays.len()
            )));
        };
        let cast_type = DataType::Decimal128(precision, scale);
        let values = cast(values, &cast_type)?;
        let values = values
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .ok_or_else(|| DataFusionError::Internal("try_avg decimal cast failed".into()))?;
        for row in 0..values.len() {
            if values.is_null(row) {
                continue;
            }
            let exponent = -i64::from(scale);
            let value = BigDecimal::from_str(&format!("{}e{exponent}", values.value(row)))
                .map_err(|error| {
                    DataFusionError::Internal(format!("invalid try_avg decimal input: {error}"))
                })?;
            if sign > 0 {
                self.decimal_sum += value;
            } else {
                self.decimal_sum -= value;
            }
        }
        self.check_decimal_overflow(precision, scale);
        Ok(())
    }

    fn check_decimal_overflow(&mut self, input_precision: u8, scale: i8) {
        let sum_precision = SPARK_MAX_DECIMAL_PRECISION.min(input_precision.saturating_add(10));
        let scaled_sum = self.decimal_sum.with_scale(i64::from(scale));
        let (coefficient, _) = scaled_sum.as_bigint_and_exponent();
        let digits = coefficient.to_str_radix(10).trim_start_matches('-').len();
        self.decimal_overflow |= digits > usize::from(sum_precision);
    }
}

fn decimal_sum_state(sum: &BigDecimal, scale: i8) -> String {
    let scaled_sum = sum.with_scale(i64::from(scale));
    let (coefficient, _) = scaled_sum.as_bigint_and_exponent();
    format!("{}e{}", coefficient, -i64::from(scale))
}

fn is_overflow_error(error: &DataFusionError) -> bool {
    error.to_string().to_ascii_lowercase().contains("overflow")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IntervalAvgKind {
    YearMonth,
    DayTime,
    MonthDayNano,
}

fn interval_avg_kind(data_type: &DataType) -> Option<IntervalAvgKind> {
    match data_type {
        DataType::Interval(IntervalUnit::YearMonth) => Some(IntervalAvgKind::YearMonth),
        DataType::Interval(IntervalUnit::DayTime) => Some(IntervalAvgKind::DayTime),
        DataType::Interval(IntervalUnit::MonthDayNano) => Some(IntervalAvgKind::MonthDayNano),
        _ => None,
    }
}

/// `field`, an interval median/percentile of `input`, with Spark's widened
/// qualifier (DAY TO SECOND or YEAR TO MONTH), as for the average.
pub(crate) fn interval_result_field(field: Field, input: Option<&FieldRef>) -> Field {
    match input.and_then(interval_avg_result_type) {
        Some(interval_type) if is_interval_avg_input(field.data_type()) => field.with_metadata(
            std::collections::HashMap::from([(
                crate::spark_interval_literal_rewrite::SPARK_INTERVAL_TYPE_METADATA.to_owned(),
                interval_type,
            )]),
        ),
        _ => field,
    }
}

fn interval_avg_result_type(field: &FieldRef) -> Option<String> {
    match interval_avg_kind(field.data_type())? {
        IntervalAvgKind::YearMonth => Some("year to month".to_owned()),
        IntervalAvgKind::DayTime => Some("day to second".to_owned()),
        IntervalAvgKind::MonthDayNano => {
            let input_type = field
                .metadata()
                .get(crate::spark_interval_literal_rewrite::SPARK_INTERVAL_TYPE_METADATA)
                .map(String::as_str);
            Some(
                if input_type.is_some_and(|name| {
                    ["day", "hour", "minute", "second"]
                        .iter()
                        .any(|field| name.starts_with(field))
                }) {
                    "day to second".to_owned()
                } else {
                    // Spark widens a YEAR/MONTH interval average to the combined
                    // qualifier, and VALUES may discard the literal's field marker.
                    "year to month".to_owned()
                },
            )
        }
    }
}

#[derive(Debug)]
struct IntervalAvgAccumulator {
    kind: IntervalAvgKind,
    return_type: DataType,
    sum_months: i128,
    sum_days: i128,
    sum_nanos: i128,
    count: u64,
    overflow: bool,
    strict: bool,
    /// `try_sum`: the total instead of the average.
    sum: bool,
}

impl IntervalAvgAccumulator {
    fn new(kind: IntervalAvgKind, return_type: DataType, strict: bool) -> Self {
        Self {
            kind,
            return_type,
            sum_months: 0,
            sum_days: 0,
            sum_nanos: 0,
            count: 0,
            overflow: false,
            strict,
            sum: false,
        }
    }

    fn add_components(&mut self, months: i128, days: i128, nanos: i128, sign: i128) {
        let Some(sum_months) = self.sum_months.checked_add(months * sign) else {
            self.overflow = true;
            return;
        };
        let Some(sum_days) = self.sum_days.checked_add(days * sign) else {
            self.overflow = true;
            return;
        };
        let Some(sum_nanos) = self.sum_nanos.checked_add(nanos * sign) else {
            self.overflow = true;
            return;
        };
        self.sum_months = sum_months;
        self.sum_days = sum_days;
        self.sum_nanos = sum_nanos;
    }

    fn sum_fits(&self) -> bool {
        match self.kind {
            IntervalAvgKind::YearMonth => i32::try_from(self.sum_months).is_ok(),
            IntervalAvgKind::DayTime => i64::try_from(self.sum_nanos / 1_000).is_ok(),
            IntervalAvgKind::MonthDayNano if self.sum_months == 0 => {
                // Spark sums day-time intervals as i64 microseconds.
                i64::try_from(self.day_time_micros()).is_ok()
            }
            IntervalAvgKind::MonthDayNano => {
                i32::try_from(self.sum_months).is_ok()
                    && i32::try_from(self.sum_days).is_ok()
                    && i64::try_from(self.sum_nanos).is_ok()
            }
        }
    }

    fn null_result(&self) -> Result<ScalarValue> {
        ScalarValue::try_new_null(&self.return_type)
    }

    fn day_time_micros(&self) -> i128 {
        (self.sum_days * NANOS_PER_DAY + self.sum_nanos) / 1_000
    }

    fn interval_value(&self) -> Result<ScalarValue> {
        if self.strict && self.count > 0 && (self.overflow || !self.sum_fits()) {
            return Err(DataFusionError::Execution(
                "[INTERVAL_ARITHMETIC_OVERFLOW.WITH_SUGGESTION] Integer overflow while operating with intervals. Use `try_add` to tolerate overflow and return NULL instead. SQLSTATE: 22015".into(),
            ));
        }
        if self.count == 0 || self.overflow || !self.sum_fits() {
            return self.null_result();
        }
        let count = if self.sum { 1 } else { i128::from(self.count) };
        match self.kind {
            IntervalAvgKind::YearMonth => Ok(ScalarValue::IntervalYearMonth(Some(
                div_half_up(self.sum_months, count) as i32,
            ))),
            IntervalAvgKind::DayTime => {
                let millis = (self.sum_nanos / count) / 1_000_000;
                let days = millis / MILLIS_PER_DAY;
                let within_day = millis % MILLIS_PER_DAY;
                let days = i32::try_from(days).map_err(|_| {
                    DataFusionError::Execution("try_avg interval result overflow".into())
                })?;
                let millis = i32::try_from(within_day).map_err(|_| {
                    DataFusionError::Execution("try_avg interval result overflow".into())
                })?;
                Ok(ScalarValue::IntervalDayTime(Some(
                    IntervalDayTimeType::make_value(days, millis),
                )))
            }
            // Spark divides with HALF_UP: whole months, or microseconds.
            IntervalAvgKind::MonthDayNano if self.sum_days == 0 && self.sum_nanos == 0 => {
                Ok(ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano {
                    months: div_half_up(self.sum_months, count) as i32,
                    days: 0,
                    nanoseconds: 0,
                })))
            }
            IntervalAvgKind::MonthDayNano if self.sum_months == 0 => {
                let micros = div_half_up(self.day_time_micros(), count);
                let micros_per_day = NANOS_PER_DAY / 1_000;
                Ok(ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano {
                    months: 0,
                    days: (micros / micros_per_day) as i32,
                    nanoseconds: ((micros % micros_per_day) * 1_000) as i64,
                })))
            }
            IntervalAvgKind::MonthDayNano => Ok(ScalarValue::IntervalMonthDayNano(Some(
                IntervalMonthDayNano {
                    months: (self.sum_months / count) as i32,
                    days: (self.sum_days / count) as i32,
                    nanoseconds: (self.sum_nanos / count) as i64,
                },
            ))),
        }
    }

    fn merge_sums(&mut self, state: &str) -> Result<()> {
        let mut parts = state.split(',');
        let parse = |part: Option<&str>| {
            part.ok_or_else(|| DataFusionError::Internal("invalid try_avg interval state".into()))?
                .parse::<i128>()
                .map_err(|error| {
                    DataFusionError::Internal(format!("invalid try_avg interval state: {error}"))
                })
        };
        self.add_components(
            parse(parts.next())?,
            parse(parts.next())?,
            parse(parts.next())?,
            1,
        );
        if parts.next().is_some() {
            return Err(DataFusionError::Internal(
                "invalid try_avg interval state width".into(),
            ));
        }
        Ok(())
    }
}

impl Accumulator for IntervalAvgAccumulator {
    fn update_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [values] = arrays else {
            return Err(DataFusionError::Internal(format!(
                "try_avg interval expects one input array, got {}",
                arrays.len()
            )));
        };
        for row in 0..values.len() {
            if values.is_null(row) {
                continue;
            }
            let value = ScalarValue::try_from_array(values, row)?;
            let (months, days, nanos) = interval_components(value, self.kind)?;
            self.add_components(months, days, nanos, 1);
            self.count = self.count.checked_add(1).ok_or_else(|| {
                DataFusionError::Execution("try_avg interval count overflow".into())
            })?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.interval_value()
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Utf8(Some(format!(
                "{},{},{}",
                self.sum_months, self.sum_days, self.sum_nanos
            ))),
            ScalarValue::UInt64(Some(self.count)),
            ScalarValue::Boolean(Some(self.overflow || !self.sum_fits())),
        ])
    }

    fn merge_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [sums, counts, overflows] = arrays else {
            return Err(DataFusionError::Internal(format!(
                "try_avg interval merge expects 3 state arrays, got {}",
                arrays.len()
            )));
        };
        let sums = sums.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
            DataFusionError::Internal("try_avg interval sum state was not STRING".into())
        })?;
        let counts = counts
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| {
                DataFusionError::Internal("try_avg interval count state was not UINT64".into())
            })?;
        let overflows = overflows
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("try_avg interval overflow state was not BOOLEAN".into())
            })?;
        for row in 0..sums.len() {
            if !overflows.is_null(row) {
                self.overflow |= overflows.value(row);
            }
            if !sums.is_null(row) {
                self.merge_sums(sums.value(row))?;
            }
            if !counts.is_null(row) {
                self.count = self.count.checked_add(counts.value(row)).ok_or_else(|| {
                    DataFusionError::Execution("try_avg interval count overflow".into())
                })?;
            }
        }
        Ok(())
    }

    fn retract_batch(&mut self, arrays: &[datafusion::arrow::array::ArrayRef]) -> Result<()> {
        let [values] = arrays else {
            return Err(DataFusionError::Internal(format!(
                "try_avg interval retract expects one input array, got {}",
                arrays.len()
            )));
        };
        for row in 0..values.len() {
            if values.is_null(row) {
                continue;
            }
            let value = ScalarValue::try_from_array(values, row)?;
            let (months, days, nanos) = interval_components(value, self.kind)?;
            self.add_components(months, days, nanos, -1);
            self.count = self.count.checked_sub(1).ok_or_else(|| {
                DataFusionError::Internal("try_avg interval retract count underflow".into())
            })?;
        }
        Ok(())
    }
}

fn interval_components(value: ScalarValue, kind: IntervalAvgKind) -> Result<(i128, i128, i128)> {
    match (kind, value) {
        (IntervalAvgKind::YearMonth, ScalarValue::IntervalYearMonth(Some(months))) => {
            Ok((i128::from(months), 0, 0))
        }
        (IntervalAvgKind::DayTime, ScalarValue::IntervalDayTime(Some(value))) => {
            let (days, millis) = IntervalDayTimeType::to_parts(value);
            let total_nanos = (i128::from(days) * MILLIS_PER_DAY + i128::from(millis)) * 1_000_000;
            Ok((0, 0, total_nanos))
        }
        (IntervalAvgKind::MonthDayNano, ScalarValue::IntervalMonthDayNano(Some(value))) => Ok((
            i128::from(value.months),
            i128::from(value.days),
            i128::from(value.nanoseconds),
        )),
        (kind, other) => Err(DataFusionError::Internal(format!(
            "try_avg interval received {other:?} for {kind:?}"
        ))),
    }
}

const MILLIS_PER_DAY: i128 = 86_400_000;

const NANOS_PER_DAY: i128 = 86_400_000_000_000;

/// Integer division rounding half away from zero (`count` is positive).
pub(crate) fn div_half_up(value: i128, count: i128) -> i128 {
    let quotient = value / count;
    let remainder = value % count;
    if remainder.abs() * 2 >= count {
        quotient + value.signum()
    } else {
        quotient
    }
}

#[cfg(test)]
mod div_half_up_tests {
    #[test]
    fn rounds_half_away_from_zero() {
        assert_eq!(super::div_half_up(3, 2), 2);
        assert_eq!(super::div_half_up(-3, 2), -2);
        assert_eq!(super::div_half_up(4, 3), 1);
        assert_eq!(super::div_half_up(5, 3), 2);
    }
}
