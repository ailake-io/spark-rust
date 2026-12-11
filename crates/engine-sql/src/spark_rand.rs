//! Spark's `rand`/`random`/`randn([seed])`: `XORShiftRandom(seed)` values via
//! `nextDouble`/`nextGaussian`, so seeded calls reproduce Spark's numbers. A
//! NULL seed is 0; without a seed a random one is drawn.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use datafusion::arrow::array::Float64Array;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::randstr::SparkXorShiftRandom;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkRand {
    name: &'static str,
    gaussian: bool,
    signature: Signature,
}

impl SparkRand {
    pub(crate) fn new(name: &'static str) -> Self {
        Self {
            name,
            gaussian: name == "randn",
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
            [] => Ok(vec![]),
            [seed] if seed.is_integer() || seed == &DataType::Null => Ok(vec![DataType::Int64]),
            _ => plan_err!("{} expects an optional INT or BIGINT seed", self.name),
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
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
