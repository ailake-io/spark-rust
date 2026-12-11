//! Spark miscellaneous scalar functions with no file-source state in the
//! local engine: `input_file_name`, `input_file_block_length`,
//! `input_file_block_start`, `monotonically_increasing_id` and `collation`.
//!
//! ponytail: without a scan source Spark reports an empty file name and
//! -1 block boundaries; the local SQL layer does not track which file a
//! row came from, so these constants are returned unconditionally.
//! `monotonically_increasing_id` numbers rows within each batch (Spark
//! numbers per partition); multi-batch inputs restart at 0.
//! `collation(x)` without an explicit COLLATE returns the default binary
//! collation; an explicit `x COLLATE name` needs an AST rewrite (pending).

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Int64Builder, StringBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ConstantScalar {
    name: &'static str,
    value: ScalarValue,
    signature: Signature,
}

impl ConstantScalar {
    fn new(name: &'static str, value: ScalarValue) -> Self {
        Self {
            name,
            value,
            signature: Signature::nullary(Volatility::Immutable),
        }
    }

    pub(crate) fn input_file_name() -> Self {
        Self::new("input_file_name", ScalarValue::Utf8(Some(String::new())))
    }

    pub(crate) fn input_file_block_length() -> Self {
        Self::new("input_file_block_length", ScalarValue::Int64(Some(-1)))
    }

    pub(crate) fn input_file_block_start() -> Self {
        Self::new("input_file_block_start", ScalarValue::Int64(Some(-1)))
    }
}

impl ScalarUDFImpl for ConstantScalar {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(self.value.data_type())
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(ColumnarValue::Scalar(self.value.clone()))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct MonotonicId {
    signature: Signature,
}

impl MonotonicId {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::nullary(Volatility::Volatile),
        }
    }
}

impl ScalarUDFImpl for MonotonicId {
    fn name(&self) -> &str {
        "monotonically_increasing_id"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let mut builder = Int64Builder::new();
        for row in 0..args.number_rows {
            builder.append_value(row as i64);
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct CollationFunction {
    signature: Signature,
}

impl CollationFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for CollationFunction {
    fn name(&self) -> &str {
        "collation"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(arg_types.to_vec())
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let values = ColumnarValue::values_to_arrays(&args.args)?;
        let input = &values[0];
        let mut builder = StringBuilder::new();
        for row in 0..input.len() {
            if input.is_null(row) {
                builder.append_null();
            } else {
                builder.append_value("SYSTEM.BUILTIN.UTF8_BINARY");
            }
        }
        let array: ArrayRef = Arc::new(builder.finish());
        if matches!(args.args[0], ColumnarValue::Scalar(_)) {
            ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

// ---------------------------------------------------------------------------
// sql_keywords() table function
// ---------------------------------------------------------------------------

/// Spark 4.3.0 catalog: (keyword, is_reserved), dumped from the official
/// Spark 4.3.0 distribution: 326 non-reserved keywords in lexical order.
const SQL_KEYWORDS: [(&str, bool); 326] = [
    ("ADD", false),
    ("AFTER", false),
    ("ALL", false),
    ("ALTER", false),
    ("ALWAYS", false),
    ("ANALYZE", false),
    ("AND", false),
    ("ANTI", false),
    ("ANY", false),
    ("ANY_VALUE", false),
    ("ARCHIVE", false),
    ("ARRAY", false),
    ("AS", false),
    ("ASC", false),
    ("AT", false),
    ("AUTHORIZATION", false),
    ("BETWEEN", false),
    ("BIGINT", false),
    ("BINARY", false),
    ("BOOLEAN", false),
    ("BOTH", false),
    ("BUCKET", false),
    ("BUCKETS", false),
    ("BY", false),
    ("BYTE", false),
    ("CACHE", false),
    ("CASCADE", false),
    ("CASE", false),
    ("CAST", false),
    ("CATALOG", false),
    ("CATALOGS", false),
    ("CHANGE", false),
    ("CHAR", false),
    ("CHARACTER", false),
    ("CHECK", false),
    ("CLEAR", false),
    ("CLUSTER", false),
    ("CLUSTERED", false),
    ("CODEGEN", false),
    ("COLLATE", false),
    ("COLLECTION", false),
    ("COLUMN", false),
    ("COLUMNS", false),
    ("COMMENT", false),
    ("COMMIT", false),
    ("COMPACT", false),
    ("COMPACTIONS", false),
    ("COMPUTE", false),
    ("CONCATENATE", false),
    ("CONSTRAINT", false),
    ("COST", false),
    ("CREATE", false),
    ("CROSS", false),
    ("CUBE", false),
    ("CURRENT", false),
    ("CURRENT_DATE", false),
    ("CURRENT_TIME", false),
    ("CURRENT_TIMESTAMP", false),
    ("CURRENT_USER", false),
    ("DATA", false),
    ("DATABASE", false),
    ("DATABASES", false),
    ("DATE", false),
    ("DATEADD", false),
    ("DATEDIFF", false),
    ("DATE_ADD", false),
    ("DATE_DIFF", false),
    ("DAY", false),
    ("DAYOFYEAR", false),
    ("DAYS", false),
    ("DBPROPERTIES", false),
    ("DEC", false),
    ("DECIMAL", false),
    ("DEFAULT", false),
    ("DEFINED", false),
    ("DELETE", false),
    ("DELIMITED", false),
    ("DESC", false),
    ("DESCRIBE", false),
    ("DFS", false),
    ("DIRECTORIES", false),
    ("DIRECTORY", false),
    ("DISTINCT", false),
    ("DISTRIBUTE", false),
    ("DIV", false),
    ("DOUBLE", false),
    ("DROP", false),
    ("ELSE", false),
    ("END", false),
    ("ESCAPE", false),
    ("ESCAPED", false),
    ("EXCEPT", false),
    ("EXCHANGE", false),
    ("EXCLUDE", false),
    ("EXISTS", false),
    ("EXPLAIN", false),
    ("EXPORT", false),
    ("EXTENDED", false),
    ("EXTERNAL", false),
    ("EXTRACT", false),
    ("FALSE", false),
    ("FETCH", false),
    ("FIELDS", false),
    ("FILEFORMAT", false),
    ("FILTER", false),
    ("FIRST", false),
    ("FLOAT", false),
    ("FOLLOWING", false),
    ("FOR", false),
    ("FOREIGN", false),
    ("FORMAT", false),
    ("FORMATTED", false),
    ("FROM", false),
    ("FULL", false),
    ("FUNCTION", false),
    ("FUNCTIONS", false),
    ("GENERATED", false),
    ("GLOBAL", false),
    ("GRANT", false),
    ("GROUP", false),
    ("GROUPING", false),
    ("HAVING", false),
    ("HOUR", false),
    ("HOURS", false),
    ("IDENTIFIER", false),
    ("IF", false),
    ("IGNORE", false),
    ("ILIKE", false),
    ("IMPORT", false),
    ("IN", false),
    ("INCLUDE", false),
    ("INDEX", false),
    ("INDEXES", false),
    ("INNER", false),
    ("INPATH", false),
    ("INPUTFORMAT", false),
    ("INSERT", false),
    ("INT", false),
    ("INTEGER", false),
    ("INTERSECT", false),
    ("INTERVAL", false),
    ("INTO", false),
    ("IS", false),
    ("ITEMS", false),
    ("JOIN", false),
    ("KEYS", false),
    ("LAST", false),
    ("LATERAL", false),
    ("LAZY", false),
    ("LEADING", false),
    ("LEFT", false),
    ("LIKE", false),
    ("LIMIT", false),
    ("LINES", false),
    ("LIST", false),
    ("LOAD", false),
    ("LOCAL", false),
    ("LOCATION", false),
    ("LOCK", false),
    ("LOCKS", false),
    ("LOGICAL", false),
    ("LONG", false),
    ("MACRO", false),
    ("MAP", false),
    ("MATCHED", false),
    ("MERGE", false),
    ("MICROSECOND", false),
    ("MICROSECONDS", false),
    ("MILLISECOND", false),
    ("MILLISECONDS", false),
    ("MINUS", false),
    ("MINUTE", false),
    ("MINUTES", false),
    ("MONTH", false),
    ("MONTHS", false),
    ("MSCK", false),
    ("NAME", false),
    ("NAMESPACE", false),
    ("NAMESPACES", false),
    ("NANOSECOND", false),
    ("NANOSECONDS", false),
    ("NATURAL", false),
    ("NO", false),
    ("NULL", false),
    ("NULLS", false),
    ("NUMERIC", false),
    ("OF", false),
    ("OFFSET", false),
    ("ON", false),
    ("ONLY", false),
    ("OPTION", false),
    ("OPTIONS", false),
    ("OR", false),
    ("ORDER", false),
    ("OUT", false),
    ("OUTER", false),
    ("OUTPUTFORMAT", false),
    ("OVER", false),
    ("OVERLAPS", false),
    ("OVERLAY", false),
    ("OVERWRITE", false),
    ("PARTITION", false),
    ("PARTITIONED", false),
    ("PARTITIONS", false),
    ("PERCENT", false),
    ("PERCENTILE_CONT", false),
    ("PERCENTILE_DISC", false),
    ("PIVOT", false),
    ("PLACING", false),
    ("POSITION", false),
    ("PRECEDING", false),
    ("PRIMARY", false),
    ("PRINCIPALS", false),
    ("PROPERTIES", false),
    ("PURGE", false),
    ("QUARTER", false),
    ("QUERY", false),
    ("RANGE", false),
    ("REAL", false),
    ("RECORDREADER", false),
    ("RECORDWRITER", false),
    ("RECOVER", false),
    ("REDUCE", false),
    ("REFERENCES", false),
    ("REFRESH", false),
    ("RENAME", false),
    ("REPAIR", false),
    ("REPEATABLE", false),
    ("REPLACE", false),
    ("RESET", false),
    ("RESPECT", false),
    ("RESTRICT", false),
    ("REVOKE", false),
    ("RIGHT", false),
    ("ROLE", false),
    ("ROLES", false),
    ("ROLLBACK", false),
    ("ROLLUP", false),
    ("ROW", false),
    ("ROWS", false),
    ("SCHEMA", false),
    ("SCHEMAS", false),
    ("SECOND", false),
    ("SECONDS", false),
    ("SELECT", false),
    ("SEMI", false),
    ("SEPARATED", false),
    ("SERDE", false),
    ("SERDEPROPERTIES", false),
    ("SESSION_USER", false),
    ("SET", false),
    ("SETS", false),
    ("SHORT", false),
    ("SHOW", false),
    ("SKEWED", false),
    ("SMALLINT", false),
    ("SOME", false),
    ("SORT", false),
    ("SORTED", false),
    ("SOURCE", false),
    ("START", false),
    ("STATISTICS", false),
    ("STORED", false),
    ("STRATIFY", false),
    ("STRING", false),
    ("STRUCT", false),
    ("SUBSTR", false),
    ("SUBSTRING", false),
    ("SYNC", false),
    ("SYSTEM_TIME", false),
    ("SYSTEM_VERSION", false),
    ("TABLE", false),
    ("TABLES", false),
    ("TABLESAMPLE", false),
    ("TARGET", false),
    ("TBLPROPERTIES", false),
    ("TERMINATED", false),
    ("THEN", false),
    ("TIME", false),
    ("TIMESTAMP", false),
    ("TIMESTAMPADD", false),
    ("TIMESTAMPDIFF", false),
    ("TIMESTAMP_LTZ", false),
    ("TIMESTAMP_NTZ", false),
    ("TINYINT", false),
    ("TO", false),
    ("TOUCH", false),
    ("TRAILING", false),
    ("TRANSACTION", false),
    ("TRANSACTIONS", false),
    ("TRANSFORM", false),
    ("TRIM", false),
    ("TRUE", false),
    ("TRUNCATE", false),
    ("TRY_CAST", false),
    ("TYPE", false),
    ("UNARCHIVE", false),
    ("UNBOUNDED", false),
    ("UNCACHE", false),
    ("UNION", false),
    ("UNIQUE", false),
    ("UNKNOWN", false),
    ("UNLOCK", false),
    ("UNPIVOT", false),
    ("UNSET", false),
    ("UPDATE", false),
    ("USE", false),
    ("USER", false),
    ("USING", false),
    ("VALUES", false),
    ("VARCHAR", false),
    ("VERSION", false),
    ("VIEW", false),
    ("VIEWS", false),
    ("VOID", false),
    ("WEEK", false),
    ("WEEKS", false),
    ("WHEN", false),
    ("WHERE", false),
    ("WINDOW", false),
    ("WITH", false),
    ("WITHIN", false),
    ("X", false),
    ("YEAR", false),
    ("YEARS", false),
    ("ZONE", false),
];

#[derive(Debug)]
pub(crate) struct SqlKeywordsFunction;

/// ponytail: only the builtin UTF8 collations are listed. Spark also returns
/// ICU collations (one per ICU locale), which the local engine does not
/// enumerate; the UTF8_BINARY row matches Spark 4.3.0 exactly.
#[derive(Debug)]
pub(crate) struct CollationsFunction;

impl datafusion::catalog::TableFunctionImpl for CollationsFunction {
    fn call_with_args(
        &self,
        args: datafusion::catalog::TableFunctionArgs,
    ) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
        use datafusion::arrow::array::{RecordBatch, StringArray};
        use datafusion::arrow::datatypes::{Field, Schema as ArrowSchema};
        use datafusion::common::plan_err;

        if !args.exprs().is_empty() {
            return plan_err!("collations expects no arguments");
        }
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("catalog", DataType::Utf8, true),
            Field::new("schema", DataType::Utf8, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("language", DataType::Utf8, true),
            Field::new("country", DataType::Utf8, true),
            Field::new("accent_sensitivity", DataType::Utf8, true),
            Field::new("case_sensitivity", DataType::Utf8, true),
            Field::new("pad_attribute", DataType::Utf8, true),
            Field::new("icu_version", DataType::Utf8, true),
        ]));
        let columns: Vec<Vec<Option<&str>>> = vec![
            ["SYSTEM", "SYSTEM"].into_iter().map(Some).collect(),
            ["BUILTIN", "BUILTIN"].into_iter().map(Some).collect(),
            ["UTF8_BINARY", "UTF8_LCASE"]
                .into_iter()
                .map(Some)
                .collect(),
            vec![None, None],
            vec![None, None],
            ["ACCENT_SENSITIVE", "ACCENT_SENSITIVE"]
                .into_iter()
                .map(Some)
                .collect(),
            ["CASE_SENSITIVE", "CASE_INSENSITIVE"]
                .into_iter()
                .map(Some)
                .collect(),
            ["NO_PAD", "NO_PAD"].into_iter().map(Some).collect(),
            vec![None, None],
        ];
        let batch = RecordBatch::try_new(
            schema.clone(),
            columns
                .into_iter()
                .map(|values| -> ArrayRef { Arc::new(StringArray::from(values)) })
                .collect(),
        )?;
        Ok(Arc::new(datafusion::datasource::MemTable::try_new(
            schema,
            vec![vec![batch]],
        )?))
    }
}

impl datafusion::catalog::TableFunctionImpl for SqlKeywordsFunction {
    fn call_with_args(
        &self,
        args: datafusion::catalog::TableFunctionArgs,
    ) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
        use datafusion::arrow::array::{BooleanArray, RecordBatch, StringArray};
        use datafusion::arrow::datatypes::{Field, Schema as ArrowSchema};
        use datafusion::common::plan_err;

        if !args.exprs().is_empty() {
            return plan_err!("sql_keywords expects no arguments");
        }
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("keyword", DataType::Utf8, true),
            Field::new("is_reserved", DataType::Boolean, true),
        ]));
        let keywords = StringArray::from(
            SQL_KEYWORDS
                .iter()
                .map(|(keyword, _)| *keyword)
                .collect::<Vec<_>>(),
        );
        let reserved = BooleanArray::from(
            SQL_KEYWORDS
                .iter()
                .map(|(_, reserved)| *reserved)
                .collect::<Vec<_>>(),
        );
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(keywords), Arc::new(reserved)])?;
        Ok(Arc::new(datafusion::datasource::MemTable::try_new(
            schema,
            vec![vec![batch]],
        )?))
    }
}
