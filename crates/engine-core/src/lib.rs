//! Núcleo local e sem JVM do projeto.

use std::cmp::Ordering;
use std::fmt;

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
}

impl Value {
    fn truthy(&self) -> Result<bool, EngineError> {
        match self {
            Self::Bool(value) => Ok(*value),
            Self::Null => Ok(false),
            other => Err(EngineError::TypeMismatch {
                expected: "boolean",
                actual: other.kind(),
            }),
        }
    }

    fn kind(&self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Bool(_) => "boolean",
            Self::Int(_) => "integer",
            Self::Float(_) => "float",
            Self::String(_) => "string",
        }
    }

    fn compare(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Int(a), Self::Int(b)) => Some(a.cmp(b)),
            (Self::Bool(a), Self::Bool(b)) => Some(a.cmp(b)),
            (Self::Float(a), Self::Float(b)) if a.is_nan() && b.is_nan() => Some(Ordering::Equal),
            (Self::Float(a), Self::Float(b)) if a.is_nan() => Some(Ordering::Greater),
            (Self::Float(a), Self::Float(b)) if b.is_nan() => Some(Ordering::Less),
            (Self::Float(a), Self::Float(b)) => a.partial_cmp(b),
            (Self::Int(_), Self::Float(b)) if b.is_nan() => Some(Ordering::Less),
            (Self::Float(a), Self::Int(_)) if a.is_nan() => Some(Ordering::Greater),
            (Self::Int(a), Self::Float(b)) => (*a as f64).partial_cmp(b),
            (Self::Float(a), Self::Int(b)) => a.partial_cmp(&(*b as f64)),
            (Self::String(a), Self::String(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Row(pub Vec<Value>);

#[derive(Clone, Debug, PartialEq)]
pub struct DataSet {
    columns: Vec<String>,
    rows: Vec<Row>,
}

impl DataSet {
    pub fn new(columns: Vec<String>, rows: Vec<Row>) -> Result<Self, EngineError> {
        for (row_index, row) in rows.iter().enumerate() {
            if row.0.len() != columns.len() {
                return Err(EngineError::ColumnCountMismatch {
                    row: row_index,
                    expected: columns.len(),
                    actual: row.0.len(),
                });
            }
        }
        Ok(Self { columns, rows })
    }

    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    pub fn rows(&self) -> &[Row] {
        &self.rows
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Expr {
    Column(String),
    Literal(Value),
    Eq(Box<Expr>, Box<Expr>),
    Gt(Box<Expr>, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
}

impl Expr {
    fn validate(&self, columns: &[String]) -> Result<(), EngineError> {
        match self {
            Self::Column(name) => column_index(columns, name).map(|_| ()),
            Self::Literal(_) => Ok(()),
            Self::Eq(left, right) | Self::Gt(left, right) | Self::And(left, right) => {
                left.validate(columns)?;
                right.validate(columns)
            }
            Self::Not(expr) => expr.validate(columns),
        }
    }

    fn evaluate(&self, columns: &[String], row: &Row) -> Result<Value, EngineError> {
        match self {
            Self::Column(name) => {
                let index = column_index(columns, name)?;
                row.0
                    .get(index)
                    .cloned()
                    .ok_or_else(|| EngineError::UnknownColumn(name.clone()))
            }
            Self::Literal(value) => Ok(value.clone()),
            Self::Eq(left, right) => {
                let left = left.evaluate(columns, row)?;
                let right = right.evaluate(columns, row)?;
                if matches!(left, Value::Null) || matches!(right, Value::Null) {
                    Ok(Value::Null)
                } else if let Some(ordering) = left.compare(&right) {
                    Ok(Value::Bool(ordering == Ordering::Equal))
                } else {
                    Ok(Value::Bool(left == right))
                }
            }
            Self::Gt(left, right) => {
                let left = left.evaluate(columns, row)?;
                let right = right.evaluate(columns, row)?;
                if matches!(left, Value::Null) || matches!(right, Value::Null) {
                    return Ok(Value::Null);
                }
                left.compare(&right)
                    .map(|ordering| Value::Bool(ordering == Ordering::Greater))
                    .ok_or(EngineError::Incomparable {
                        left: left.kind(),
                        right: right.kind(),
                    })
            }
            Self::And(left, right) => {
                let left = left.evaluate(columns, row)?;
                let right = right.evaluate(columns, row)?;
                match (left, right) {
                    (Value::Bool(false), _) | (_, Value::Bool(false)) => Ok(Value::Bool(false)),
                    (Value::Bool(true), Value::Bool(true)) => Ok(Value::Bool(true)),
                    (Value::Null, Value::Null) => Ok(Value::Null),
                    (Value::Bool(_), Value::Null) | (Value::Null, Value::Bool(_)) => {
                        Ok(Value::Null)
                    }
                    (a, _) if !matches!(a, Value::Bool(_) | Value::Null) => {
                        Err(EngineError::TypeMismatch {
                            expected: "boolean",
                            actual: a.kind(),
                        })
                    }
                    (_, b) => Err(EngineError::TypeMismatch {
                        expected: "boolean",
                        actual: b.kind(),
                    }),
                }
            }
            Self::Not(expr) => match expr.evaluate(columns, row)? {
                Value::Bool(value) => Ok(Value::Bool(!value)),
                Value::Null => Ok(Value::Null),
                value => Err(EngineError::TypeMismatch {
                    expected: "boolean",
                    actual: value.kind(),
                }),
            },
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregateFunction {
    CountAll,
    Count,
    Sum,
    Min,
    Max,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AggregateExpr {
    pub function: AggregateFunction,
    pub expression: Option<Expr>,
}

impl AggregateExpr {
    pub fn count_all() -> Self {
        Self {
            function: AggregateFunction::CountAll,
            expression: None,
        }
    }

    pub fn count(expression: Expr) -> Self {
        Self {
            function: AggregateFunction::Count,
            expression: Some(expression),
        }
    }

    pub fn sum(expression: Expr) -> Self {
        Self {
            function: AggregateFunction::Sum,
            expression: Some(expression),
        }
    }

    pub fn min(expression: Expr) -> Self {
        Self {
            function: AggregateFunction::Min,
            expression: Some(expression),
        }
    }

    pub fn max(expression: Expr) -> Self {
        Self {
            function: AggregateFunction::Max,
            expression: Some(expression),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum LogicalPlan {
    Values(DataSet),
    Filter {
        input: Box<LogicalPlan>,
        predicate: Expr,
    },
    Project {
        input: Box<LogicalPlan>,
        expressions: Vec<(String, Expr)>,
    },
    Limit {
        input: Box<LogicalPlan>,
        count: usize,
    },
    Distinct {
        input: Box<LogicalPlan>,
    },
    Sort {
        input: Box<LogicalPlan>,
        orders: Vec<SortOrder>,
    },
    Join {
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
        on: Vec<(String, String)>,
        join_type: JoinType,
    },
    Aggregate {
        input: Box<LogicalPlan>,
        groups: Vec<(String, Expr)>,
        aggregates: Vec<(String, AggregateExpr)>,
    },
}

impl LogicalPlan {
    pub fn values(data: DataSet) -> Self {
        Self::Values(data)
    }

    pub fn filter(self, predicate: Expr) -> Self {
        Self::Filter {
            input: Box::new(self),
            predicate,
        }
    }

    pub fn project(self, expressions: Vec<(String, Expr)>) -> Self {
        Self::Project {
            input: Box::new(self),
            expressions,
        }
    }

    pub fn limit(self, count: usize) -> Self {
        Self::Limit {
            input: Box::new(self),
            count,
        }
    }

    /// Remove linhas repetidas, preservando a primeira ocorrência.
    pub fn distinct(self) -> Self {
        Self::Distinct {
            input: Box::new(self),
        }
    }

    /// Ordena com as regras padrão do Spark: ASC NULLS FIRST e DESC NULLS LAST.
    pub fn sort_by(self, orders: Vec<SortOrder>) -> Self {
        Self::Sort {
            input: Box::new(self),
            orders,
        }
    }

    /// Junção equi-join por pares de colunas; preserva todas as colunas dos
    /// dois lados, como `DataFrame.join(other, condition)` no Spark.
    pub fn join(self, right: LogicalPlan, on: Vec<(String, String)>, join_type: JoinType) -> Self {
        Self::Join {
            left: Box::new(self),
            right: Box::new(right),
            on,
            join_type,
        }
    }

    pub fn aggregate(
        self,
        groups: Vec<(String, Expr)>,
        aggregates: Vec<(String, AggregateExpr)>,
    ) -> Self {
        Self::Aggregate {
            input: Box::new(self),
            groups,
            aggregates,
        }
    }

    /// Verifica todas as referências a colunas antes de ler as linhas. Assim,
    /// planos inválidos também falham quando a entrada está vazia.
    pub fn validate(&self) -> Result<(), EngineError> {
        match self {
            Self::Values(_) => Ok(()),
            Self::Filter { input, predicate } => {
                input.validate()?;
                predicate.validate(&input.output_columns()?)
            }
            Self::Project { input, expressions } => {
                input.validate()?;
                let columns = input.output_columns()?;
                for (_, expression) in expressions {
                    expression.validate(&columns)?;
                }
                Ok(())
            }
            Self::Limit { input, .. } | Self::Distinct { input } => input.validate(),
            Self::Sort { input, orders } => {
                input.validate()?;
                let columns = input.output_columns()?;
                for order in orders {
                    order.expression.validate(&columns)?;
                }
                Ok(())
            }
            Self::Join {
                left, right, on, ..
            } => {
                left.validate()?;
                right.validate()?;
                let left_columns = left.output_columns()?;
                let right_columns = right.output_columns()?;
                for (left_key, right_key) in on {
                    column_index(&left_columns, left_key)?;
                    column_index(&right_columns, right_key)?;
                }
                Ok(())
            }
            Self::Aggregate {
                input,
                groups,
                aggregates,
            } => {
                input.validate()?;
                let columns = input.output_columns()?;
                for (_, expression) in groups {
                    expression.validate(&columns)?;
                }
                for (_, aggregate) in aggregates {
                    match (aggregate.function, &aggregate.expression) {
                        (AggregateFunction::CountAll, None) => {}
                        (AggregateFunction::CountAll, Some(_)) => {
                            return Err(EngineError::InvalidAggregateExpression);
                        }
                        (_, Some(expression)) => expression.validate(&columns)?,
                        (_, None) => return Err(EngineError::InvalidAggregateExpression),
                    }
                }
                Ok(())
            }
        }
    }

    fn output_columns(&self) -> Result<Vec<String>, EngineError> {
        match self {
            Self::Values(data) => Ok(data.columns.clone()),
            Self::Filter { input, .. }
            | Self::Limit { input, .. }
            | Self::Distinct { input }
            | Self::Sort { input, .. } => input.output_columns(),
            Self::Join { left, right, .. } => Ok(left
                .output_columns()?
                .into_iter()
                .chain(right.output_columns()?)
                .collect()),
            Self::Project { expressions, .. } => {
                Ok(expressions.iter().map(|(name, _)| name.clone()).collect())
            }
            Self::Aggregate {
                groups, aggregates, ..
            } => Ok(groups
                .iter()
                .map(|(name, _)| name.clone())
                .chain(aggregates.iter().map(|(name, _)| name.clone()))
                .collect()),
        }
    }

    pub fn execute(&self) -> Result<DataSet, EngineError> {
        self.validate()?;
        self.execute_validated()
    }

    fn execute_validated(&self) -> Result<DataSet, EngineError> {
        match self {
            Self::Values(data) => Ok(data.clone()),
            Self::Filter { input, predicate } => {
                let data = input.execute_validated()?;
                let mut rows = Vec::new();
                for row in data.rows {
                    if predicate.evaluate(&data.columns, &row)?.truthy()? {
                        rows.push(row);
                    }
                }
                DataSet::new(data.columns, rows)
            }
            Self::Project { input, expressions } => {
                let data = input.execute_validated()?;
                let columns = expressions.iter().map(|(name, _)| name.clone()).collect();
                let rows = data
                    .rows
                    .iter()
                    .map(|row| {
                        expressions
                            .iter()
                            .map(|(_, expr)| expr.evaluate(&data.columns, row))
                            .collect::<Result<Vec<_>, _>>()
                            .map(Row)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                DataSet::new(columns, rows)
            }
            Self::Limit { input, count } => {
                let mut data = input.execute_validated()?;
                data.rows.truncate(*count);
                Ok(data)
            }
            Self::Distinct { input } => {
                let mut data = input.execute_validated()?;
                let mut unique = Vec::<Row>::new();
                for row in data.rows {
                    if !unique.iter().any(|seen| rows_equal(seen, &row)) {
                        unique.push(row);
                    }
                }
                data.rows = unique;
                Ok(data)
            }
            Self::Sort { input, orders } => {
                let mut data = input.execute_validated()?;
                sort_rows(&mut data, orders)?;
                Ok(data)
            }
            Self::Join {
                left,
                right,
                on,
                join_type,
            } => {
                let left = left.execute_validated()?;
                let right = right.execute_validated()?;
                execute_join(left, right, on, *join_type)
            }
            Self::Aggregate {
                input,
                groups,
                aggregates,
            } => {
                let data = input.execute_validated()?;
                execute_aggregate(data, groups, aggregates)
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    Full,
    LeftSemi,
    LeftAnti,
}

fn execute_join(
    left: DataSet,
    right: DataSet,
    on: &[(String, String)],
    join_type: JoinType,
) -> Result<DataSet, EngineError> {
    let left_keys = on
        .iter()
        .map(|(name, _)| column_index(&left.columns, name))
        .collect::<Result<Vec<_>, _>>()?;
    let right_keys = on
        .iter()
        .map(|(_, name)| column_index(&right.columns, name))
        .collect::<Result<Vec<_>, _>>()?;
    let mut columns = left.columns.clone();
    if !matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
        columns.extend(right.columns.iter().cloned());
    }

    let mut output = Vec::new();
    let mut right_matched = vec![false; right.rows.len()];
    for left_row in &left.rows {
        let mut matched = false;
        for (right_index, right_row) in right.rows.iter().enumerate() {
            if join_keys_match(left_row, right_row, &left_keys, &right_keys)? {
                matched = true;
                right_matched[right_index] = true;
                match join_type {
                    JoinType::LeftSemi => break,
                    JoinType::LeftAnti => {}
                    _ => output.push(Row(left_row
                        .0
                        .iter()
                        .chain(&right_row.0)
                        .cloned()
                        .collect())),
                }
            }
        }
        match join_type {
            JoinType::LeftSemi if matched => output.push(left_row.clone()),
            JoinType::LeftAnti if !matched => output.push(left_row.clone()),
            JoinType::Left | JoinType::Full if !matched => output.push(Row(left_row
                .0
                .iter()
                .cloned()
                .chain(std::iter::repeat_n(Value::Null, right.columns.len()))
                .collect())),
            _ => {}
        }
    }

    if matches!(join_type, JoinType::Right | JoinType::Full) {
        for (index, right_row) in right.rows.iter().enumerate() {
            if !right_matched[index] {
                output.push(Row(std::iter::repeat_n(Value::Null, left.columns.len())
                    .chain(right_row.0.iter().cloned())
                    .collect()));
            }
        }
    }
    DataSet::new(columns, output)
}

fn column_index(columns: &[String], name: &str) -> Result<usize, EngineError> {
    let mut found = columns
        .iter()
        .enumerate()
        .filter_map(|(index, column)| (column == name).then_some(index));
    let index = found
        .next()
        .ok_or_else(|| EngineError::UnknownColumn(name.to_owned()))?;
    if found.next().is_some() {
        return Err(EngineError::AmbiguousColumn(name.to_owned()));
    }
    Ok(index)
}

fn join_keys_match(
    left: &Row,
    right: &Row,
    left_keys: &[usize],
    right_keys: &[usize],
) -> Result<bool, EngineError> {
    for (left_index, right_index) in left_keys.iter().zip(right_keys) {
        let left_value = &left.0[*left_index];
        let right_value = &right.0[*right_index];
        if matches!(left_value, Value::Null) || matches!(right_value, Value::Null) {
            return Ok(false);
        }
        if left_value
            .compare(right_value)
            .ok_or(EngineError::Incomparable {
                left: left_value.kind(),
                right: right_value.kind(),
            })?
            != Ordering::Equal
        {
            return Ok(false);
        }
    }
    Ok(true)
}

#[derive(Clone, Debug, PartialEq)]
pub struct SortOrder {
    pub expression: Expr,
    pub ascending: bool,
    pub nulls_first: bool,
}

impl SortOrder {
    pub fn asc(expression: Expr) -> Self {
        Self {
            expression,
            ascending: true,
            nulls_first: true,
        }
    }

    pub fn desc(expression: Expr) -> Self {
        Self {
            expression,
            ascending: false,
            nulls_first: false,
        }
    }

    pub fn nulls_first(mut self) -> Self {
        self.nulls_first = true;
        self
    }

    pub fn nulls_last(mut self) -> Self {
        self.nulls_first = false;
        self
    }
}

fn rows_equal(left: &Row, right: &Row) -> bool {
    left.0.len() == right.0.len()
        && left.0.iter().zip(&right.0).all(|(left, right)| {
            if matches!(left, Value::Null) || matches!(right, Value::Null) {
                matches!((left, right), (Value::Null, Value::Null))
            } else {
                left.compare(right)
                    .map(|ordering| ordering == Ordering::Equal)
                    .unwrap_or_else(|| left == right)
            }
        })
}

fn sort_rows(data: &mut DataSet, orders: &[SortOrder]) -> Result<(), EngineError> {
    let columns = &data.columns;
    let rows = std::mem::take(&mut data.rows);
    let mut decorated = rows
        .into_iter()
        .map(|row| {
            let keys = orders
                .iter()
                .map(|order| order.expression.evaluate(columns, &row))
                .collect::<Result<Vec<_>, _>>()?;
            Ok((row, keys))
        })
        .collect::<Result<Vec<_>, EngineError>>()?;

    // std::slice::sort_by não aceita comparadores que falham. Verificamos
    // antes os tipos observados para que a ordenação não esconda erros.
    for key_index in 0..orders.len() {
        let mut first: Option<&Value> = None;
        for (_, keys) in &decorated {
            let value = &keys[key_index];
            if matches!(value, Value::Null) {
                continue;
            }
            if let Some(previous) = first {
                if previous.compare(value).is_none() {
                    return Err(EngineError::Incomparable {
                        left: previous.kind(),
                        right: value.kind(),
                    });
                }
            } else {
                first = Some(value);
            }
        }
    }

    decorated.sort_by(|(_, left), (_, right)| {
        for (index, order) in orders.iter().enumerate() {
            let a = &left[index];
            let b = &right[index];
            let is_null_comparison = matches!((a, b), (Value::Null, _) | (_, Value::Null));
            let comparison = match (a, b) {
                (Value::Null, Value::Null) => Ordering::Equal,
                (Value::Null, _) => {
                    if order.nulls_first {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                }
                (_, Value::Null) => {
                    if order.nulls_first {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    }
                }
                _ => a.compare(b).unwrap_or(Ordering::Equal),
            };
            let comparison = if order.ascending || is_null_comparison {
                comparison
            } else {
                comparison.reverse()
            };
            if comparison != Ordering::Equal {
                return comparison;
            }
        }
        Ordering::Equal
    });
    data.rows = decorated.into_iter().map(|(row, _)| row).collect();
    Ok(())
}

fn execute_aggregate(
    data: DataSet,
    groups: &[(String, Expr)],
    aggregates: &[(String, AggregateExpr)],
) -> Result<DataSet, EngineError> {
    let mut buckets: Vec<(Vec<Value>, Vec<Vec<Value>>)> = Vec::new();
    for row in &data.rows {
        let key = groups
            .iter()
            .map(|(_, expression)| expression.evaluate(&data.columns, row))
            .collect::<Result<Vec<_>, _>>()?;
        let bucket = buckets.iter().position(|(existing, _)| *existing == key);
        let index = match bucket {
            Some(index) => index,
            None => {
                buckets.push((key, Vec::new()));
                buckets.len() - 1
            }
        };
        buckets[index].1.push(row.0.clone());
    }

    if groups.is_empty() && buckets.is_empty() {
        buckets.push((Vec::new(), Vec::new()));
    }

    let mut output = Vec::with_capacity(buckets.len());
    for (key, rows) in buckets {
        let mut values = key;
        for (_, aggregate) in aggregates {
            let evaluated = rows
                .iter()
                .map(|values| {
                    let row = Row(values.clone());
                    match &aggregate.expression {
                        Some(expression) => expression.evaluate(&data.columns, &row),
                        None => Ok(Value::Null),
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            values.push(finish_aggregate(aggregate.function, evaluated)?);
        }
        output.push(Row(values));
    }

    let columns = groups
        .iter()
        .map(|(name, _)| name.clone())
        .chain(aggregates.iter().map(|(name, _)| name.clone()))
        .collect();
    DataSet::new(columns, output)
}

fn finish_aggregate(function: AggregateFunction, values: Vec<Value>) -> Result<Value, EngineError> {
    match function {
        AggregateFunction::CountAll => Ok(Value::Int(values.len() as i64)),
        AggregateFunction::Count => Ok(Value::Int(
            values
                .iter()
                .filter(|value| !matches!(value, Value::Null))
                .count() as i64,
        )),
        AggregateFunction::Sum => {
            let mut total = Value::Null;
            for value in values
                .into_iter()
                .filter(|value| !matches!(value, Value::Null))
            {
                total = match (total, value) {
                    (Value::Null, value @ (Value::Int(_) | Value::Float(_))) => value,
                    (Value::Int(a), Value::Int(b)) => {
                        Value::Int(a.checked_add(b).ok_or(EngineError::NumericOverflow)?)
                    }
                    (Value::Int(a), Value::Float(b)) => Value::Float(a as f64 + b),
                    (Value::Float(a), Value::Int(b)) => Value::Float(a + b as f64),
                    (Value::Float(a), Value::Float(b)) => Value::Float(a + b),
                    (_, other) => {
                        return Err(EngineError::TypeMismatch {
                            expected: "numeric",
                            actual: other.kind(),
                        });
                    }
                };
            }
            Ok(total)
        }
        AggregateFunction::Min | AggregateFunction::Max => {
            let mut best: Option<Value> = None;
            for value in values
                .into_iter()
                .filter(|value| !matches!(value, Value::Null))
            {
                best = match best {
                    None => Some(value),
                    Some(current) => {
                        let ordering =
                            current.compare(&value).ok_or(EngineError::Incomparable {
                                left: current.kind(),
                                right: value.kind(),
                            })?;
                        let replace = if function == AggregateFunction::Min {
                            ordering == Ordering::Greater
                        } else {
                            ordering == Ordering::Less
                        };
                        Some(if replace { value } else { current })
                    }
                };
            }
            Ok(best.unwrap_or(Value::Null))
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum EngineError {
    ColumnCountMismatch {
        row: usize,
        expected: usize,
        actual: usize,
    },
    UnknownColumn(String),
    AmbiguousColumn(String),
    TypeMismatch {
        expected: &'static str,
        actual: &'static str,
    },
    Incomparable {
        left: &'static str,
        right: &'static str,
    },
    InvalidAggregateExpression,
    NumericOverflow,
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ColumnCountMismatch {
                row,
                expected,
                actual,
            } => write!(
                f,
                "row {row} has {actual} values but schema has {expected} columns"
            ),
            Self::UnknownColumn(name) => write!(f, "unknown column: {name}"),
            Self::AmbiguousColumn(name) => write!(f, "ambiguous column: {name}"),
            Self::TypeMismatch { expected, actual } => {
                write!(f, "expected {expected}, got {actual}")
            }
            Self::Incomparable { left, right } => {
                write!(f, "cannot compare {left} with {right}")
            }
            Self::InvalidAggregateExpression => {
                write!(f, "aggregate function has an invalid expression")
            }
            Self::NumericOverflow => write!(f, "integer overflow during aggregation"),
        }
    }
}

impl std::error::Error for EngineError {}
