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
