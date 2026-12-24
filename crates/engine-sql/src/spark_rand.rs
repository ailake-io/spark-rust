//! Spark's `rand`/`random`/`randn([seed])`: `XORShiftRandom(seed)` values via
//! `nextDouble`/`nextGaussian`, so seeded calls reproduce Spark's numbers. A
//! NULL seed is 0; without a seed a random one is drawn.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use datafusion::arrow::array::{Array, Float64Array, Int32Array, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::randstr::SparkXorShiftRandom;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkRand {
    name: &'static str,
    gaussian: bool,
    /// The `spark_partition_id` rewrite's own form (seed, partition id, row
    /// in partition); never registered, so SQL cannot call it.
    partitioned: bool,
    signature: Signature,
}

/// The per-partition form of `rand`/`random`/`randn` for the
/// `spark_partition_id` rewrite.
pub(crate) fn partitioned_udf(name: &str) -> Arc<datafusion::logical_expr::ScalarUDF> {
    let name = match name {
        "randn" => "randn",
        "random" => "random",
        _ => "rand",
    };
    let mut udf = SparkRand::new(name);
    udf.partitioned = true;
    Arc::new(datafusion::logical_expr::ScalarUDF::new_from_impl(udf))
}

impl SparkRand {
    pub(crate) fn new(name: &'static str) -> Self {
        Self {
            name,
            gaussian: name == "randn",
            partitioned: false,
            signature: Signature::user_defined(Volatility::Volatile),
        }
    }
}

impl ScalarUDFImpl for SparkRand {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [] if !self.partitioned => Ok(vec![]),
            [seed] if !self.partitioned && (seed.is_integer() || seed == &DataType::Null) => {
                Ok(vec![DataType::Int64])
            }
            [seed, _, _] if self.partitioned && (seed.is_integer() || seed == &DataType::Null) => {
                Ok(vec![DataType::Int64, DataType::Int32, DataType::Int64])
            }
            [_, _, ..] if !self.partitioned => plan_err!(
                "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{}` requires [0, 1] parameters but the actual number is {}. Please, refer to 'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix. SQLSTATE: 42605",
                self.name,
                arg_types.len()
            ),
            _ => plan_err!("{} expects an optional INT or BIGINT seed", self.name),
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    /// Never NULL, like Spark's `Rand`/`Randn` (a NULL seed is 0); also
    /// covers the unregistered per-partition form.
    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name, DataType::Float64, false)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if self.partitioned {
            let [ColumnarValue::Scalar(ScalarValue::Int64(seed)), partition, row] = args.args.as_slice()
            else {
                return exec_err!("{} seed must be a constant", self.name);
            };
            return self.per_partition(seed.unwrap_or(0), partition, row, args.number_rows);
        }
        let seed = match args.args.as_slice() {
            [] => SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|elapsed| elapsed.as_nanos() as i64)
                .unwrap_or_default(),
            [ColumnarValue::Scalar(ScalarValue::Int64(seed))] => seed.unwrap_or(0),
            _ => return exec_err!("{} seed must be a constant", self.name),
        };
        // ponytail: one generator per batch (Spark: per partition); multi-batch inputs repeat the stream.
        let mut rng = SparkXorShiftRandom::new(seed);
        let values = (0..args.number_rows)
            .map(|_| {
                if self.gaussian {
                    rng.next_gaussian()
                } else {
                    rng.next_double()
                }
            })
            .collect::<Float64Array>();
        Ok(ColumnarValue::Array(Arc::new(values)))
    }
}

/// Generators left where a batch ended, keyed by (seed, partition, next
/// row, gaussian): the next batch of the partition continues the stream
/// instead of replaying it. Same key, same state, so entries are shared
/// safely between queries.
type Streams = std::collections::HashMap<(i64, i32, i64, bool), SparkXorShiftRandom>;
static STREAMS: std::sync::LazyLock<std::sync::Mutex<Streams>> =
    std::sync::LazyLock::new(Default::default);

impl SparkRand {
    /// Spark's `XORShiftRandom(seed + partitionIndex)`, row `row` of the
    /// partition taking the stream's `row`-th value.
    fn per_partition(
        &self,
        seed: i64,
        partition: &ColumnarValue,
        row: &ColumnarValue,
        rows: usize,
    ) -> Result<ColumnarValue> {
        let partition = partition.to_array(rows)?;
        let row = row.to_array(rows)?;
        let (Some(partition), Some(row)) = (
            partition.as_any().downcast_ref::<Int32Array>(),
            row.as_any().downcast_ref::<Int64Array>(),
        ) else {
            return exec_err!("{} partition columns have unexpected types", self.name);
        };
        let mut values = Vec::with_capacity(rows);
        let mut current: Option<(i32, i64, SparkXorShiftRandom)> = None;
        for index in 0..rows {
            let (pid, position) = (partition.value(index), row.value(index));
            let rng = match &mut current {
                Some((p, next, rng)) if *p == pid && *next == position => rng,
                _ => {
                    if let Some((p, next, rng)) = current.take() {
                        self.park(seed, p, next, rng);
                    }
                    let rng = self.resume(seed, pid, position);
                    &mut current.insert((pid, position, rng)).2
                }
            };
            values.push(if self.gaussian { rng.next_gaussian() } else { rng.next_double() });
            if let Some((_, next, _)) = &mut current {
                *next += 1;
            }
        }
        if let Some((p, next, rng)) = current {
            self.park(seed, p, next, rng);
        }
        Ok(ColumnarValue::Array(Arc::new(Float64Array::from(values))))
    }

    fn resume(&self, seed: i64, partition: i32, position: i64) -> SparkXorShiftRandom {
        let key = (seed, partition, position, self.gaussian);
        if let Some(rng) = STREAMS.lock().ok().and_then(|mut streams| streams.remove(&key)) {
            return rng;
        }
        let mut rng = SparkXorShiftRandom::new(seed.wrapping_add(i64::from(partition)));
        for _ in 0..position {
            if self.gaussian {
                rng.next_gaussian();
            } else {
                rng.next_double();
            }
        }
        rng
    }

    fn park(&self, seed: i64, partition: i32, next: i64, rng: SparkXorShiftRandom) {
        if let Ok(mut streams) = STREAMS.lock() {
            // ponytail: bounded by clearing; a cleared stream replays from its start.
            if streams.len() >= 4096 {
                streams.clear();
            }
            streams.insert((seed, partition, next, self.gaussian), rng);
        }
    }
}
