//! Spark's wider common type (`findWiderTypeForTwo` of `AnsiTypeCoercion`,
//! or of `TypeCoercion` without ANSI), for expressions that must share one
//! type: CASE/IF/COALESCE branches, `array`/`map` arguments, IN lists, UNION
//! columns, `greatest`/`least`, and comparison operands.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::logical_expr::{Cast, Expr};

use crate::spark_cast_rules::force_nullable;

fn is_string(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_binary(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView
    )
}

fn is_decimal(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Decimal128(..) | DataType::Decimal256(..)
    )
}

/// Spark's numeric precedence (DECIMAL apart).
fn rank(data_type: &DataType) -> Option<u8> {
    Some(match data_type {
        DataType::Int8 => 0,
        DataType::Int16 => 1,
        DataType::Int32 => 2,
        DataType::Int64 => 3,
        DataType::Float32 => 4,
        DataType::Float64 => 5,
        _ => return None,
    })
}

/// The wider of two types; `strings`: a STRING promotes to the other type
/// (ANSI only: BIGINT with integrals, DOUBLE with fractionals, else that
/// type). Without ANSI the callers handle STRING themselves.
pub(crate) fn wider_type(
    a: &DataType,
    b: &DataType,
    ansi: bool,
    strings: bool,
) -> Option<DataType> {
    tightest(a, b, ansi)
        .or_else(|| wider_decimal(a, b))
        .or_else(|| (ansi && strings).then(|| wider_string(a, b)).flatten())
        .or_else(|| complex(a, b, &|x, y| wider_type(x, y, ansi, strings)))
}

/// Spark folds the types left to right (the result can depend on order).
pub(crate) fn wider_common(types: &[DataType], ansi: bool, strings: bool) -> Option<DataType> {
    types.iter().try_fold(DataType::Null, |wider, next| {
        wider_type(&wider, next, ansi, strings)
    })
}

fn tightest(a: &DataType, b: &DataType, ansi: bool) -> Option<DataType> {
    if a == b {
        return Some(a.clone());
    }
    // GEOMETRY(0) with GEOMETRY(4326) is GEOMETRY(ANY).
    if let (Some((x, _)), Some((y, _))) = (
        crate::spark_geo::geo_type_info(a),
        crate::spark_geo::geo_type_info(b),
    ) {
        return (x == y).then(|| crate::spark_geo::geo_type(x, -1));
    }
    match (a, b) {
        (DataType::Null, other) | (other, DataType::Null) => Some(other.clone()),
        // One Spark type: keep the view (scans read views) or large form.
        _ if is_string(a) && is_string(b) => [DataType::Utf8View, DataType::LargeUtf8]
            .into_iter()
            .find(|t| t == a || t == b),
        _ if is_binary(a) && is_binary(b) => [DataType::BinaryView, DataType::LargeBinary]
            .into_iter()
            .find(|t| t == a || t == b),
        (DataType::Date32, DataType::Timestamp(_, zone))
        | (DataType::Timestamp(_, zone), DataType::Date32) => {
            Some(DataType::Timestamp(TimeUnit::Microsecond, zone.clone()))
        }
        // TIMESTAMP (with a zone) wins over TIMESTAMP_NTZ.
        (DataType::Timestamp(_, x), DataType::Timestamp(_, y)) => Some(DataType::Timestamp(
            TimeUnit::Microsecond,
            x.clone().or_else(|| y.clone()),
        )),
        _ => {
            let (x, y) = (rank(a)?, rank(b)?);
            let wider = if x >= y { a } else { b };
            // ANSI: an integral with FLOAT is DOUBLE.
            Some(if ansi && wider == &DataType::Float32 {
                DataType::Float64
            } else {
                wider.clone()
            })
        }
    }
}

/// `DecimalPrecision.widerDecimalType`: past 38 digits the integral digits
/// are kept and the scale shrinks. A DECIMAL with FLOAT/DOUBLE is DOUBLE.
fn wider_decimal(a: &DataType, b: &DataType) -> Option<DataType> {
    if !is_decimal(a) && !is_decimal(b) {
        return None;
    }
    if a.is_floating() || b.is_floating() {
        return Some(DataType::Float64);
    }
    let digits = |t: &DataType| -> Option<(i16, i16)> {
        Some(match t {
            DataType::Int8 => (3, 0),
            DataType::Int16 => (5, 0),
            DataType::Int32 => (10, 0),
            DataType::Int64 => (20, 0),
            DataType::Decimal128(p, s) => (i16::from(*p), i16::from(*s)),
            _ => return None,
        })
    };
    let ((p1, s1), (p2, s2)) = (digits(a)?, digits(b)?);
    let scale = s1.max(s2);
    let precision = (p1 - s1).max(p2 - s2) + scale;
    let (precision, scale) = if precision <= 38 {
        (precision, scale)
    } else {
        (38, (scale - (precision - 38)).max(0))
    };
    Some(DataType::Decimal128(precision as u8, scale as i8))
}

/// ANSI `findWiderTypeForString`.
fn wider_string(a: &DataType, b: &DataType) -> Option<DataType> {
    let other = match (is_string(a), is_string(b)) {
        (true, false) => b,
        (false, true) => a,
        _ => return None,
    };
    match other {
        t if t.is_integer() => Some(DataType::Int64),
        t if t.is_floating() || is_decimal(t) => Some(DataType::Float64),
        DataType::Boolean | DataType::Date32 | DataType::Timestamp(..) => Some(other.clone()),
        t if is_binary(t) => Some(other.clone()),
        // NULL is the STRING (tightest); intervals have no single type.
        _ => None,
    }
}

/// `findTypeForComplex`: element-wise; a cast that may produce NULL makes
/// the element nullable, and map keys must stay non-nullable.
fn complex(
    a: &DataType,
    b: &DataType,
    wider: &dyn Fn(&DataType, &DataType) -> Option<DataType>,
) -> Option<DataType> {
    let field = |x: &Field, y: &Field, name: String| -> Option<Field> {
        let data_type = wider(x.data_type(), y.data_type())?;
        let nullable = x.is_nullable()
            || y.is_nullable()
            || force_nullable(x.data_type(), &data_type)
            || force_nullable(y.data_type(), &data_type);
        Some(
            x.clone()
                .with_name(name)
                .with_data_type(data_type)
                .with_nullable(nullable),
        )
    };
    match (a, b) {
        (DataType::List(x), DataType::List(y)) => Some(DataType::List(Arc::new(field(
            x.as_ref(),
            y.as_ref(),
            x.name().clone(),
        )?))),
        (DataType::Map(x, sorted), DataType::Map(y, _)) => {
            let (DataType::Struct(xs), DataType::Struct(ys)) = (x.data_type(), y.data_type())
            else {
                return None;
            };
            let ([xk, xv], [yk, yv]) = (&xs[..], &ys[..]) else {
                return None;
            };
            let key = field(xk.as_ref(), yk.as_ref(), xk.name().clone())?;
            if key.is_nullable() {
                return None;
            }
            let value = field(xv.as_ref(), yv.as_ref(), xv.name().clone())?;
            let entries = DataType::Struct(vec![key, value].into());
            Some(DataType::Map(
                Arc::new(x.as_ref().clone().with_data_type(entries)),
                *sorted,
            ))
        }
        (DataType::Struct(xs), DataType::Struct(ys)) if xs.len() == ys.len() => xs
            .iter()
            .zip(ys.iter())
            .map(|(x, y)| {
                if !x.name().eq_ignore_ascii_case(y.name()) {
                    return None;
                }
                let name = if x.name() == y.name() {
                    x.name().clone()
                } else {
                    x.name().to_lowercase()
                };
                field(x.as_ref(), y.as_ref(), name)
            })
            .collect::<Option<Vec<_>>>()
            .map(|fields| DataType::Struct(fields.into())),
        _ => None,
    }
}

/// `findTightestCommonType` with integrals inside a wider DECIMAL and
/// complex types element-wise.
fn tightest_nested(a: &DataType, b: &DataType, ansi: bool) -> Option<DataType> {
    let digits = |t: &DataType| match t {
        DataType::Int8 => Some(3),
        DataType::Int16 => Some(5),
        DataType::Int32 => Some(10),
        DataType::Int64 => Some(20),
        _ => None,
    };
    let integral_decimal = |x: &DataType, y: &DataType| match y {
        DataType::Decimal128(p, s) if i16::from(*p) - i16::from(*s) >= digits(x)? => {
            Some(y.clone())
        }
        _ => None,
    };
    if let (DataType::Struct(xs), DataType::Struct(ys)) = (a, b) {
        // Compared by position: the names need not match.
        if xs.len() != ys.len() {
            return None;
        }
        return xs
            .iter()
            .zip(ys.iter())
            .map(|(x, y)| {
                let data_type = tightest_nested(x.data_type(), y.data_type(), ansi)?;
                Some(x.as_ref().clone().with_data_type(data_type))
            })
            .collect::<Option<Vec<_>>>()
            .map(|fields| DataType::Struct(fields.into()));
    }
    tightest(a, b, ansi)
        .or_else(|| integral_decimal(a, b))
        .or_else(|| integral_decimal(b, a))
        .or_else(|| complex(a, b, &|x, y| tightest_nested(x, y, ansi)))
}

/// Equal types but for field names and nullability (DataFusion compares
/// those as they are).
fn equal_structurally(a: &DataType, b: &DataType) -> bool {
    match (a, b) {
        (DataType::List(x), DataType::List(y)) => equal_structurally(x.data_type(), y.data_type()),
        (DataType::Struct(xs), DataType::Struct(ys)) => {
            xs.len() == ys.len()
                && xs
                    .iter()
                    .zip(ys.iter())
                    .all(|(x, y)| equal_structurally(x.data_type(), y.data_type()))
        }
        _ => a == b,
    }
}

fn all_nullable(data_type: &DataType) -> DataType {
    match data_type {
        DataType::List(field) => DataType::List(Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(all_nullable(field.data_type()))
                .with_nullable(true),
        )),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| {
                    f.as_ref()
                        .clone()
                        .with_data_type(all_nullable(f.data_type()))
                        .with_nullable(true)
                })
                .collect(),
        ),
        other => other.clone(),
    }
}

/// A MAP, or a GEOMETRY/GEOGRAPHY: types Spark cannot order or compare.
pub(crate) fn contains_map(data_type: &DataType) -> bool {
    match data_type {
        DataType::Map(..) => true,
        _ if crate::spark_geo::geo_type_info(data_type).is_some() => true,
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            contains_map(field.data_type())
        }
        DataType::Struct(fields) => fields.iter().any(|f| contains_map(f.data_type())),
        _ => false,
    }
}

fn is_nested(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(..)
            | DataType::Struct(_)
            | DataType::Map(..)
    )
}

/// Spark's comparison of ARRAY/STRUCT/MAP operands: their tightest common
/// type (casts for the operands that differ), else DataFusion's error text
/// (mapped to BINARY_OP_DIFF_TYPES); a MAP anywhere is not orderable.
pub(crate) fn nested_comparison(
    left: &Expr,
    lt: &DataType,
    op: datafusion::logical_expr::Operator,
    right: &Expr,
    rt: &DataType,
    ansi: bool,
) -> datafusion::common::Result<Option<(Expr, Expr)>> {
    use datafusion::logical_expr::Operator;
    if !is_nested(lt) && !is_nested(rt) {
        return Ok(None);
    }
    let Some(target) = tightest_nested(lt, rt, ansi) else {
        return datafusion::common::plan_err!(
            "Cannot infer common argument type for comparison operation {lt} {op} {rt}"
        );
    };
    if contains_map(&target) {
        // Spark's `a != b` is `NOT (a = b)`.
        let symbol = match op {
            Operator::Eq | Operator::NotEq => "=",
            Operator::IsNotDistinctFrom => "<=>",
            other => &other.to_string(),
        };
        return datafusion::common::plan_err!(
            "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve \"({} {symbol} {})\" due to data type mismatch: The `{symbol}` does not support ordering on type \"{}\". SQLSTATE: 42K09",
            crate::spark_overflow::spark_text(left),
            crate::spark_overflow::spark_text(right),
            crate::spark_error_sql::type_sql(&target)
        );
    }
    if equal_structurally(lt, rt) {
        return Ok(None);
    }
    // Elements of either side may be NULL: DataFusion compares nested
    // values only with equal nullability.
    let target = all_nullable(&target);
    let cast = |expr: &Expr, data_type: &DataType| {
        // Equal types too: a folded literal can be non-null where its
        // planned type is nullable.
        if data_type == &DataType::Null {
            expr.clone()
        } else {
            Expr::Cast(Cast::new(Box::new(expr.clone()), target.clone()))
        }
    };
    Ok(Some((cast(left, lt), cast(right, rt))))
}

/// Spark's operand types for a comparison where DataFusion's differ: a
/// DATE with a TIMESTAMP compares as that TIMESTAMP (the date at local
/// midnight), TIMESTAMP_NTZ with TIMESTAMP as TIMESTAMP, a STRING with a
/// BOOLEAN as BOOLEAN; with ANSI a STRING takes the other type (BIGINT /
/// DOUBLE for numbers) and an integral with FLOAT is DOUBLE.
pub(crate) fn comparison_operands(
    left: &Expr,
    lt: &DataType,
    right: &Expr,
    rt: &DataType,
    ansi: bool,
) -> Option<(Expr, Expr)> {
    let datetime = |t: &DataType| matches!(t, DataType::Date32 | DataType::Timestamp(..));
    let integral_float = |x: &DataType, y: &DataType| x.is_integer() && y == &DataType::Float32;
    let target = if lt == rt {
        return None;
    } else if datetime(lt) && datetime(rt) {
        tightest(lt, rt, ansi)?
    } else if (is_string(lt) && rt == &DataType::Boolean)
        || (is_string(rt) && lt == &DataType::Boolean)
    {
        DataType::Boolean
    } else if !ansi {
        return None;
    } else if is_string(lt) || is_string(rt) {
        wider_string(lt, rt)?
    } else if integral_float(lt, rt) || integral_float(rt, lt) {
        DataType::Float64
    } else {
        return None;
    };
    let cast = |expr: &Expr, data_type: &DataType| {
        if data_type == &target {
            return expr.clone();
        }
        let cast = Expr::Cast(Cast::new(Box::new(expr.clone()), target.clone()));
        // A literal cast to DATE/TIMESTAMP reads as a typed literal to the
        // projection's nullability marking; Spark's cast is nullable.
        if matches!(expr, Expr::Literal(..)) && force_nullable(data_type, &target) {
            crate::spark_cast_rules::spark_nullable(cast)
        } else {
            cast
        }
    };
    Some((cast(left, lt), cast(right, rt)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tz() -> DataType {
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    }

    #[test]
    fn ansi_widening_matches_spark() {
        let wider = |a: DataType, b: DataType| wider_type(&a, &b, true, true);
        assert_eq!(
            wider(DataType::Utf8, DataType::Int32),
            Some(DataType::Int64)
        );
        assert_eq!(
            wider(DataType::Utf8, DataType::Decimal128(2, 1)),
            Some(DataType::Float64)
        );
        assert_eq!(
            wider(DataType::Int32, DataType::Float32),
            Some(DataType::Float64)
        );
        assert_eq!(
            wider(DataType::Utf8, DataType::Boolean),
            Some(DataType::Boolean)
        );
        assert_eq!(wider(DataType::Date32, tz()), Some(tz()));
        assert_eq!(
            wider(DataType::Decimal128(38, 0), DataType::Decimal128(2, 1)),
            Some(DataType::Decimal128(38, 0))
        );
        assert_eq!(
            wider(DataType::Decimal128(30, 5), DataType::Decimal128(30, 15)),
            Some(DataType::Decimal128(38, 13))
        );
        assert_eq!(
            wider(DataType::Int64, DataType::Decimal128(2, 1)),
            Some(DataType::Decimal128(21, 1))
        );
        assert_eq!(wider(DataType::Int32, DataType::Boolean), None);
        // Rounding into more integral digits cannot overflow.
        assert!(!force_nullable(
            &DataType::Decimal128(2, 1),
            &DataType::Decimal128(38, 0)
        ));
        assert!(force_nullable(
            &DataType::Decimal128(2, 1),
            &DataType::Decimal128(1, 0)
        ));
        assert_eq!(
            wider_type(&DataType::Int32, &DataType::Float32, false, true),
            Some(DataType::Float32)
        );
        // Left fold: `array(1L, 1.5, '1')` is DOUBLE.
        assert_eq!(
            wider_common(
                &[DataType::Int64, DataType::Decimal128(2, 1), DataType::Utf8],
                true,
                true
            ),
            Some(DataType::Float64)
        );
        assert_eq!(
            wider_common(&[DataType::Utf8, DataType::Int32], true, false),
            None
        );
    }

    #[test]
    fn complex_types_widen_element_wise() {
        let list =
            |t: DataType, nullable: bool| DataType::List(Arc::new(Field::new("item", t, nullable)));
        assert_eq!(
            wider_type(
                &list(DataType::Int32, false),
                &list(DataType::Utf8, false),
                true,
                true
            ),
            Some(list(DataType::Int64, true))
        );
        let map = |k: DataType, v: DataType| {
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![Field::new("key", k, false), Field::new("value", v, true)].into(),
                    ),
                    false,
                )),
                false,
            )
        };
        // A key cast that may yield NULL is refused.
        assert_eq!(
            wider_type(
                &map(DataType::Int32, DataType::Utf8),
                &map(DataType::Utf8, DataType::Int32),
                true,
                true
            ),
            None
        );
        let row =
            |name: &str, t: DataType| DataType::Struct(vec![Field::new(name, t, false)].into());
        assert_eq!(
            wider_type(
                &row("a", DataType::Int32),
                &row("A", DataType::Decimal128(2, 1)),
                true,
                true
            ),
            Some(row("a", DataType::Decimal128(11, 1)))
        );
        assert_eq!(
            wider_type(
                &row("a", DataType::Int32),
                &row("b", DataType::Int32),
                true,
                true
            ),
            None
        );
    }
}

#[cfg(test)]
mod nested_comparison_tests {
    use super::*;
    use datafusion::logical_expr::{Operator, col};

    #[test]
    fn nested_operands_take_the_tightest_type() {
        let list = |t: DataType| DataType::new_list(t, true);
        let (l, r) = nested_comparison(
            &col("a"),
            &list(DataType::Float32),
            Operator::Eq,
            &col("b"),
            &list(DataType::Float64),
            true,
        )
        .unwrap()
        .expect("cast");
        assert!(matches!(l, Expr::Cast(_)), "{l}");
        assert!(matches!(r, Expr::Cast(_)), "{r}");
        assert!(
            nested_comparison(
                &col("a"),
                &list(DataType::Int32),
                Operator::Eq,
                &col("b"),
                &list(DataType::Decimal128(2, 1)),
                true,
            )
            .is_err()
        );
    }
}
