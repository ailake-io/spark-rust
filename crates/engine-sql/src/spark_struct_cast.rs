//! Spark casts a STRUCT to a STRUCT by field position (`Cast.canCast`), also
//! inside arrays and maps; DataFusion matches the fields by name. Each such
//! CAST first relabels its input with the target's field names, so the name
//! match lines up position by position.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, make_array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::{Cast, ScalarFunction, TryCast};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ExprSchemable, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::optimizer::AnalyzerRule;

const NAME: &str = "spark_struct_relabel";

/// `source` with the field names of `target`, struct by struct by position,
/// or `None` when no name differs. A struct whose field count differs keeps
/// its names (and DataFusion's by-name cast).
fn positional(source: &DataType, target: &DataType) -> Option<DataType> {
    let item = |s: &FieldRef, t: &FieldRef| {
        positional(s.data_type(), t.data_type())
            .map(|data_type| Arc::new(s.as_ref().clone().with_data_type(data_type)))
    };
    match (source, target) {
        (DataType::Struct(s), DataType::Struct(t)) if s.len() == t.len() => {
            let mut changed = false;
            let fields: Fields = s
                .iter()
                .zip(t.iter())
                .map(|(s, t)| {
                    let data_type = positional(s.data_type(), t.data_type());
                    changed |= data_type.is_some() || s.name() != t.name();
                    let data_type = data_type.unwrap_or_else(|| s.data_type().clone());
                    Field::new(t.name(), data_type, s.is_nullable())
                        .with_metadata(s.metadata().clone())
                })
                .collect();
            changed.then_some(DataType::Struct(fields))
        }
        (DataType::List(s), DataType::List(t)) => item(s, t).map(DataType::List),
        (DataType::LargeList(s), DataType::LargeList(t)) => item(s, t).map(DataType::LargeList),
        (DataType::Map(s, sorted), DataType::Map(t, _)) => {
            item(s, t).map(|entries| DataType::Map(entries, *sorted))
        }
        _ => None,
    }
}

fn relabel(expr: Expr, data_type: &DataType) -> Result<Expr> {
    let target = Expr::Literal(ScalarValue::try_new_null(data_type)?, None);
    Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_impl(StructRelabel::new())),
        vec![expr, target],
    )))
}

fn is_relabel(expr: &Expr) -> bool {
    matches!(expr, Expr::ScalarFunction(f) if f.name() == NAME)
}

/// `CAST(expr AS target)` matching STRUCT fields by name, as `DataFrame.to`
/// does: the analyzer leaves a CAST over a relabelled input alone.
pub fn cast_by_name(expr: Expr, source: &DataType, target: DataType) -> Result<Expr> {
    let expr = match positional(source, &target) {
        Some(renamed) => relabel(expr, &renamed)?,
        None => expr,
    };
    Ok(datafusion::logical_expr::expr_fn::cast(expr, target))
}

/// Runs after `TypeCoercion`, so the casts it adds (UNION, `=`, `IN`, ...)
/// are positional too, as Spark's.
#[derive(Debug, Default)]
pub(crate) struct SparkStructCastRule;

impl AnalyzerRule for SparkStructCastRule {
    fn name(&self) -> &str {
        "spark_struct_cast"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            let schema = merge_schema(&plan.inputs());
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let rewritten = expr.transform_up(|expr| rewrite(expr, &schema))?;
                Ok(rewritten.update_data(|expr| name.restore(expr)))
            })
        })
        .map(|transformed| transformed.data)
    }
}

fn rewrite(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let names = match &expr {
        Expr::Cast(Cast { expr: inner, field }) | Expr::TryCast(TryCast { expr: inner, field })
            if !is_relabel(inner) =>
        {
            let source = inner.get_type(schema).ok();
            source.and_then(|source| positional(&source, field.data_type()))
        }
        _ => None,
    };
    let Some(names) = names else {
        return Ok(Transformed::no(expr));
    };
    Ok(Transformed::yes(match expr {
        Expr::Cast(mut cast) => {
            *cast.expr = relabel(*cast.expr, &names)?;
            Expr::Cast(cast)
        }
        Expr::TryCast(mut cast) => {
            *cast.expr = relabel(*cast.expr, &names)?;
            Expr::TryCast(cast)
        }
        other => other,
    }))
}

/// `spark_struct_relabel(x, NULL::T)`: `x` typed as `T`, which differs only
/// in field names (the buffers are shared).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct StructRelabel {
    signature: Signature,
}

impl StructRelabel {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

/// `array` with the STRUCT field names of `target`, by position (Spark's
/// store assignment).
pub fn with_names_of(array: &ArrayRef, target: &DataType) -> Result<ArrayRef> {
    Ok(match positional(array.data_type(), target) {
        Some(renamed) => make_array(crate::spark_avro::retype(array.to_data(), &renamed)?),
        None => Arc::clone(array),
    })
}

fn relabel_array(array: &ArrayRef, target: &DataType) -> Result<ArrayRef> {
    // Names from the planned type over the runtime one (view/plain strings
    // can differ); a remaining difference is left to a real cast.
    let array = with_names_of(array, target)?;
    if array.data_type() == target {
        return Ok(array);
    }
    Ok(datafusion::arrow::compute::cast(&array, target)?)
}

impl ScalarUDFImpl for StructRelabel {
    fn name(&self) -> &str {
        NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types.get(1).cloned().unwrap_or(DataType::Null))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let data_type = args
            .arg_fields
            .get(1)
            .map(|field| field.data_type().clone())
            .unwrap_or(DataType::Null);
        let nullable = args
            .arg_fields
            .first()
            .is_none_or(|field| field.is_nullable());
        Ok(Arc::new(Field::new(NAME, data_type, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let target = args.return_field.data_type();
        Ok(match &args.args[0] {
            ColumnarValue::Array(array) => ColumnarValue::Array(relabel_array(array, target)?),
            ColumnarValue::Scalar(scalar) => ColumnarValue::Scalar(ScalarValue::try_from_array(
                &relabel_array(&scalar.to_array()?, target)?,
                0,
            )?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relabels_by_position_through_lists() {
        let s = |names: [&str; 2]| {
            DataType::Struct(Fields::from(vec![
                Field::new(names[0], DataType::Int32, true),
                Field::new(names[1], DataType::Utf8, true),
            ]))
        };
        let list = |t| DataType::List(Arc::new(Field::new("element", t, true)));
        assert_eq!(
            positional(&s(["a", "b"]), &s(["c", "d"])),
            Some(s(["c", "d"]))
        );
        assert_eq!(positional(&s(["a", "b"]), &s(["a", "b"])), None);
        assert_eq!(
            positional(&list(s(["a", "b"])), &list(s(["b", "a"]))),
            Some(list(s(["b", "a"])))
        );
        let one = DataType::Struct(Fields::from(vec![Field::new("c", DataType::Int32, true)]));
        assert_eq!(positional(&s(["a", "b"]), &one), None);
        let array: ArrayRef = Arc::new(datafusion::arrow::array::StructArray::new_null(
            match s(["a", "b"]) {
                DataType::Struct(fields) => fields,
                _ => unreachable!(),
            },
            2,
        ));
        let relabelled = relabel_array(&list_of(array), &list(s(["c", "d"]))).unwrap();
        assert_eq!(relabelled.data_type(), &list(s(["c", "d"])));
    }

    fn list_of(values: ArrayRef) -> ArrayRef {
        use datafusion::arrow::buffer::OffsetBuffer;
        let field = Arc::new(Field::new("element", values.data_type().clone(), true));
        Arc::new(datafusion::arrow::array::ListArray::new(
            field,
            OffsetBuffer::from_lengths([2]),
            values,
            None,
        ))
    }
}
