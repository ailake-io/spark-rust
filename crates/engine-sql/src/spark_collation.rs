//! Spark collations (`x COLLATE UTF8_LCASE`, `collate(x, 'UNICODE_CI')`,
//! collated table columns). Values stay plain strings; collation-aware
//! operations are rewritten over a collation key (comparisons, IN, ORDER BY,
//! GROUP BY, DISTINCT, min/max, count DISTINCT, joins) or a folded form
//! (contains, startswith, LIKE...). Runs after output naming, so names stay
//! Spark's (`collate(a, UTF8_LCASE)`, `'A' collate UTF8_LCASE`).

use std::cell::RefCell;
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use icu_casemap::CaseMapper;
use icu_collator::options::{CaseLevel, CollatorOptions, Strength};
use icu_collator::{Collator, CollatorBorrowed, CollatorPreferences};
use icu_locale_core::Locale;
use icu_normalizer::DecomposingNormalizerBorrowed;
use sqlparser::ast::{
    Distinct, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Ident,
    ObjectName, OrderByKind, Query, Select, SelectItem, SetExpr, Value, VisitMut, VisitorMut,
};

pub(crate) const KEY: &str = "spark_collation_key";
pub(crate) const FOLD: &str = "spark_collation_fold";
pub(crate) const SUBSTRING_INDEX: &str = "spark_collation_substring_index";
pub(crate) const REPLACE: &str = "spark_collation_replace";
/// Naming marker of a literal implicitly cast to a collation.
pub(crate) const IMPLICIT: &str = "spark_implicit_collate";

thread_local! {
    /// Collated columns of the tables the current query reads (lowercase
    /// name to canonical collation).
    static COLUMNS: RefCell<HashMap<String, &'static str>> = RefCell::new(HashMap::new());
    static COLLATOR_CACHE: RefCell<HashMap<String, CollatorBorrowed<'static>>> = RefCell::new(HashMap::new());
}

/// Runs `f` with `columns` as the collated columns in scope.
pub(crate) fn with_columns<T>(columns: HashMap<String, &'static str>, f: impl FnOnce() -> T) -> T {
    COLUMNS.with(|c| *c.borrow_mut() = columns);
    let out = f();
    COLUMNS.with(|c| c.borrow_mut().clear());
    out
}

fn column_collation(name: &str) -> Option<&'static str> {
    COLUMNS.with(|c| c.borrow().get(&name.to_ascii_lowercase()).copied())
}

/// Whether a registered column path is `prefix` or starts with it (or ends
/// with it, a qualifier leading the prefix).
fn registered_under(prefix: &str) -> bool {
    let prefix = prefix.to_ascii_lowercase();
    let bare = prefix.split_once('.').map(|(_, rest)| rest.to_owned());
    COLUMNS.with(|c| {
        c.borrow()
            .keys()
            .any(|k| k.starts_with(&prefix) || bare.as_deref().is_some_and(|b| k.starts_with(b)))
    })
}

/// The canonical spelling of a collation name (`utf8_lcase` → `UTF8_LCASE`,
/// `en_ci_ai` → `en_CI_AI`); `system.builtin.` may qualify it.
pub fn canonical(name: &str) -> Option<&'static str> {
    let lower = name.to_ascii_lowercase();
    let bare = lower.strip_prefix("system.builtin.").unwrap_or(&lower);
    let find = |wanted: &str| {
        crate::spark_misc::COLLATIONS
            .iter()
            .map(|row| row.2)
            .find(|candidate| candidate.eq_ignore_ascii_case(wanted))
    };
    if let Some(found) = find(bare) {
        return Some(found);
    }
    // Specifiers in any order, defaults (`_CS`, `_AS`) spelled out.
    let mut parts: Vec<&str> = bare.split('_').collect();
    let mut flags = (false, false, false); // ci, ai, rtrim
    let mut seen = std::collections::HashSet::new();
    while let Some(last) = parts.last().copied() {
        let group = match last {
            "ci" | "cs" => 0,
            "ai" | "as" => 1,
            "rtrim" => 2,
            _ => break,
        };
        if !seen.insert(group) {
            return None;
        }
        match last {
            "ci" => flags.0 = true,
            "ai" => flags.1 = true,
            "rtrim" => flags.2 = true,
            _ => {}
        }
        parts.pop();
    }
    if parts.is_empty() || seen.is_empty() {
        return None;
    }
    let root = parts.join("_");
    if root.starts_with("utf8_") && flags.1 {
        return None;
    }
    let mut wanted = root;
    if flags.0 {
        wanted.push_str("_ci");
    }
    if flags.1 {
        wanted.push_str("_ai");
    }
    if flags.2 {
        wanted.push_str("_rtrim");
    }
    find(&wanted)
}

fn levenshtein(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.chars().enumerate() {
        let mut previous = row[0];
        row[0] = i + 1;
        for (j, cb) in b.iter().enumerate() {
            let current = row[j + 1];
            row[j + 1] = (previous + usize::from(ca != *cb))
                .min(row[j] + 1)
                .min(current + 1);
            previous = current;
        }
    }
    row[b.len()]
}

/// Spark's `COLLATION_INVALID_NAME`, with its suggestions: the valid root of
/// a name with a bad suffix, else the closest roots.
pub fn invalid_name(name: &str) -> String {
    // Roots: names without their `_CI`/`_AI`/`_CS`/`_AS`/`_RTRIM` specifiers.
    let mut roots: Vec<&str> = Vec::new();
    for row in crate::spark_misc::COLLATIONS.iter() {
        let mut root = row.2;
        for suffix in ["_RTRIM", "_AI", "_AS", "_CI", "_CS"] {
            root = root.strip_suffix(suffix).unwrap_or(root);
        }
        if !roots.contains(&root) {
            roots.push(root);
        }
    }
    let lower = name.to_ascii_lowercase();
    let prefix = roots
        .iter()
        .filter(|root| lower.starts_with(&format!("{}_", root.to_ascii_lowercase())))
        .max_by_key(|root| root.len());
    let suggestions: Vec<&str> = if lower == "en_us" {
        // Spark's built-in US English root is named `en_USA`, not the usual
        // BCP 47 spelling `en_US`; the latter must suggest the full root.
        vec!["en_USA"]
    } else {
        match prefix {
            Some(root) => vec![root],
            None => {
                let mut scored: Vec<(usize, &str)> = roots
                    .iter()
                    .map(|root| (levenshtein(&lower, &root.to_ascii_lowercase()), *root))
                    .collect();
                scored.sort();
                let close: Vec<&str> = scored
                    .iter()
                    .filter(|(d, _)| *d <= 2)
                    .take(3)
                    .map(|(_, r)| *r)
                    .collect();
                if close.is_empty() {
                    scored.first().map(|(_, r)| vec![*r]).unwrap_or_default()
                } else {
                    close
                }
            }
        }
    };
    format!(
        "[_JVM_EXCEPTION:org.apache.spark.SparkException] [COLLATION_INVALID_NAME] The value {name} does not represent a correct collation name. Suggested valid collation names: [{}]. SQLSTATE: 42704",
        suggestions.join(", ")
    )
}

fn object_name(name: &ObjectName) -> String {
    name.0
        .iter()
        .map(|p| p.to_string().trim_matches('`').to_owned())
        .collect::<Vec<_>>()
        .join(".")
}

/// An expression's collation: explicit (`COLLATE`) or implicit (a column,
/// or a string function of a collated argument).
#[derive(Clone, Copy, PartialEq, Debug)]
struct Collation {
    name: &'static str,
    explicit: bool,
}

fn is_binary(name: &str) -> bool {
    name == "UTF8_BINARY"
}

/// Spark's indeterminate collation (`string collate null`): two different
/// implicit collations meet, e.g. `a || b` of a UTF8_LCASE and a plain column.
pub(crate) const INDETERMINATE: &str = "null";

fn function_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Function(f) => Some(f.name.to_string().to_ascii_lowercase()),
        _ => None,
    }
}

fn args_of(expr: &Expr) -> Vec<&Expr> {
    match expr {
        Expr::Function(f) => match &f.args {
            FunctionArguments::List(list) => list
                .args
                .iter()
                .filter_map(|a| match a {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        },
        _ => Vec::new(),
    }
}

/// String functions whose result keeps their arguments' collation.
const PROPAGATING: [&str; 16] = [
    "upper",
    "lower",
    "trim",
    "ltrim",
    "rtrim",
    "concat",
    "substring",
    "substr",
    "lpad",
    "rpad",
    "replace",
    "translate",
    "regexp_replace",
    "initcap",
    "reverse",
    "repeat",
];

fn combine(a: Option<Collation>, b: Option<Collation>) -> Result<Option<Collation>, String> {
    Ok(match (a, b) {
        (Some(a), Some(b)) if a.name != b.name => match (a.explicit, b.explicit) {
            (true, true) => {
                return Err(format!(
                    "[COLLATION_MISMATCH.EXPLICIT] Could not determine which collation to use for string functions and operators. Error occurred due to the mismatch between explicit collations: [\"STRING COLLATE {}\", \"STRING COLLATE {}\"]. Decide on a single explicit collation and remove others. SQLSTATE: 42P21",
                    a.name, b.name
                ));
            }
            (true, false) => Some(a),
            (false, true) => Some(b),
            (false, false) => Some(Collation {
                name: INDETERMINATE,
                explicit: false,
            }),
        },
        (Some(a), Some(b)) => Some(if a.explicit { a } else { b }),
        (a, b) => a.or(b),
    })
}

/// The path a nested collation is registered under (`s.x`, `a[]`): a
/// column with its fields and subscripts; a qualifier may lead.
fn nested_path(expr: &Expr) -> Option<String> {
    let path = access_path(expr)?;
    // `t.s.x`: also without the qualifier.
    if column_collation(&path).is_some() {
        return Some(path);
    }
    path.split_once('.')
        .map(|(_, rest)| rest.to_owned())
        .filter(|rest| column_collation(rest).is_some())
}

fn access_path(expr: &Expr) -> Option<String> {
    use sqlparser::ast::AccessExpr;
    Some(match expr {
        Expr::Identifier(ident) => ident.value.clone(),
        Expr::CompoundIdentifier(parts) => parts
            .iter()
            .map(|p| p.value.as_str())
            .collect::<Vec<_>>()
            .join("."),
        Expr::CompoundFieldAccess { root, access_chain } => {
            let mut path = access_path(root)?;
            for access in access_chain {
                match access {
                    AccessExpr::Dot(Expr::Identifier(field)) => {
                        path.push_str(&format!(".{}", field.value))
                    }
                    AccessExpr::Subscript(sqlparser::ast::Subscript::Index {
                        index: Expr::Value(v),
                    }) => match &v.value {
                        // `s['x']` is a struct field unless a map's values are registered.
                        Value::SingleQuotedString(name)
                            if !registered_under(&format!("{path}[]")) =>
                        {
                            path.push_str(&format!(".{name}"))
                        }
                        _ => path.push_str("[]"),
                    },
                    AccessExpr::Subscript(_) => path.push_str("[]"),
                    _ => return None,
                }
            }
            path
        }
        _ => return None,
    })
}

fn collation_of(expr: &Expr) -> Result<Option<Collation>, String> {
    Ok(match expr {
        Expr::Collate { collation, .. } => {
            let name = object_name(collation);
            Some(Collation {
                name: canonical(&name).ok_or_else(|| invalid_name(&name))?,
                explicit: true,
            })
        }
        Expr::Nested(inner) => collation_of(inner)?,
        Expr::Cast { data_type, .. } if collated_cast(data_type).is_some() => {
            let name = collated_cast(data_type).unwrap_or_default();
            Some(Collation {
                name: canonical(&name).ok_or_else(|| invalid_name(&name))?,
                explicit: true,
            })
        }
        Expr::Identifier(ident) => column_collation(&ident.value).map(|name| Collation {
            name,
            explicit: false,
        }),
        Expr::CompoundIdentifier(parts) => nested_path(expr)
            .and_then(|path| column_collation(&path))
            .or_else(|| parts.last().and_then(|p| column_collation(&p.value)))
            .map(|name| Collation {
                name,
                explicit: false,
            }),
        // `a[0]`, `m['k']`, `s['x']`: a collated element, value or field.
        Expr::CompoundFieldAccess { .. } => nested_path(expr)
            .and_then(|path| column_collation(&path))
            .map(|name| Collation {
                name,
                explicit: false,
            }),
        Expr::BinaryOp {
            left,
            op: sqlparser::ast::BinaryOperator::StringConcat,
            right,
        } => combine(collation_of(left)?, collation_of(right)?)?,
        Expr::Function(_) => {
            let name = function_name(expr).unwrap_or_default();
            let args = args_of(expr);
            if name == "collate" {
                match args.get(1) {
                    Some(Expr::Value(v)) => match &v.value {
                        Value::SingleQuotedString(text) => Some(Collation {
                            name: canonical(text).ok_or_else(|| invalid_name(text))?,
                            explicit: true,
                        }),
                        _ => None,
                    },
                    _ => None,
                }
            } else if matches!(
                name.as_str(),
                "min"
                    | "max"
                    | "first"
                    | "last"
                    | "first_value"
                    | "last_value"
                    | "any_value"
                    | "mode"
            ) {
                // Aggregates keep their input's type, collation included.
                match args.first() {
                    Some(arg) => collation_of(arg)?,
                    None => None,
                }
            } else if PROPAGATING.contains(&name.as_str()) {
                let mut out = None;
                for arg in args {
                    out = combine(out, collation_of(arg)?)?;
                }
                out
            } else {
                None
            }
        }
        _ => None,
    })
}

/// `spark_collate_nested(value, spec)`: the nested STRING fields named by
/// `spec` take collations (field metadata; the data is unchanged).
pub(crate) const COLLATE_NESTED: &str = "spark_collate_nested";
/// Between `spec` entries, between a path's segments, and before the collation.
pub(crate) const NESTED_ENTRY: &str = "\u{2}";
pub(crate) const NESTED_SEGMENT: &str = "\u{1}";
pub(crate) const NESTED_COLLATION: &str = "\u{3}";
/// Path segments of an array's element and a map's key and value.
pub(crate) const ELEMENT: &str = "\u{0}element";
pub(crate) const MAP_KEY: &str = "\u{0}key";
pub(crate) const MAP_VALUE: &str = "\u{0}value";

/// Replaces the collated STRING types nested in `data_type` with plain
/// STRING, collecting `path<collation>` entries (non-binary only).
fn strip_nested_collations(
    data_type: &mut sqlparser::ast::DataType,
    path: &mut Vec<String>,
    specs: &mut Vec<String>,
) -> Result<(), String> {
    use sqlparser::ast::{ArrayElemTypeDef, DataType as T};
    if let Some(name) = collated_cast(data_type) {
        if path.is_empty() {
            return Ok(());
        }
        let name = canonical(&name).ok_or_else(|| invalid_name(&name))?;
        *data_type = T::String(None);
        if !is_binary(name) {
            specs.push(format!(
                "{}{NESTED_COLLATION}{name}",
                path.join(NESTED_SEGMENT)
            ));
        }
        return Ok(());
    }
    let mut nested = |segment: String, inner: &mut T, specs: &mut Vec<String>| {
        path.push(segment);
        let out = strip_nested_collations(inner, path, specs);
        path.pop();
        out
    };
    match data_type {
        T::Struct(fields, _) => {
            for (index, field) in fields.iter_mut().enumerate() {
                let name = field
                    .field_name
                    .as_ref()
                    .map_or_else(|| format!("col{}", index + 1), |n| n.value.clone());
                nested(name, &mut field.field_type, specs)?;
            }
        }
        T::Array(
            ArrayElemTypeDef::AngleBracket(inner)
            | ArrayElemTypeDef::SquareBracket(inner, _)
            | ArrayElemTypeDef::Parenthesis(inner),
        ) => {
            nested(ELEMENT.to_owned(), inner, specs)?;
        }
        T::Map(key, value, _) => {
            nested(MAP_KEY.to_owned(), key, specs)?;
            nested(MAP_VALUE.to_owned(), value, specs)?;
        }
        _ => {}
    }
    Ok(())
}

/// `data_type` with the collations of `spec` on its nested STRING fields.
pub(crate) fn collate_nested_type(data_type: &DataType, spec: &str) -> Result<DataType> {
    let mut out = data_type.clone();
    for entry in spec.split(NESTED_ENTRY).filter(|e| !e.is_empty()) {
        let Some((path, name)) = entry.rsplit_once(NESTED_COLLATION) else {
            continue;
        };
        let segments: Vec<&str> = path.split(NESTED_SEGMENT).collect();
        out = tag(&out, &segments, name)?;
    }
    Ok(out)
}

fn tag(data_type: &DataType, path: &[&str], name: &str) -> Result<DataType> {
    use datafusion::arrow::datatypes::{Field, Fields};
    let Some((segment, rest)) = path.split_first() else {
        return Ok(data_type.clone());
    };
    let field = |field: &Field| -> Result<Field> {
        if rest.is_empty() {
            let mut metadata = field.metadata().clone();
            metadata.insert(COLLATION_METADATA_KEY.to_owned(), name.to_owned());
            Ok(field.clone().with_metadata(metadata))
        } else {
            Ok(field
                .clone()
                .with_data_type(tag(field.data_type(), rest, name)?))
        }
    };
    Ok(match data_type {
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| {
                    if f.name().eq_ignore_ascii_case(segment) {
                        field(f).map(Arc::new)
                    } else {
                        Ok(f.clone())
                    }
                })
                .collect::<Result<Fields>>()?,
        ),
        DataType::List(item) if *segment == ELEMENT => DataType::List(Arc::new(field(item)?)),
        DataType::LargeList(item) if *segment == ELEMENT => {
            DataType::LargeList(Arc::new(field(item)?))
        }
        DataType::Map(entries, sorted) => {
            let DataType::Struct(pair) = entries.data_type() else {
                return Ok(data_type.clone());
            };
            let index = match *segment {
                MAP_KEY => 0,
                MAP_VALUE => 1,
                _ => return Ok(data_type.clone()),
            };
            let pair = pair
                .iter()
                .enumerate()
                .map(|(i, f)| {
                    if i == index {
                        field(f).map(Arc::new)
                    } else {
                        Ok(f.clone())
                    }
                })
                .collect::<Result<Fields>>()?;
            DataType::Map(
                Arc::new(
                    entries
                        .as_ref()
                        .clone()
                        .with_data_type(DataType::Struct(pair)),
                ),
                *sorted,
            )
        }
        other => other.clone(),
    })
}

/// [`COLLATE_NESTED`].
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct CollateNested {
    signature: datafusion::logical_expr::Signature,
}

impl CollateNested {
    pub(crate) fn new() -> Self {
        Self {
            signature: datafusion::logical_expr::Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for CollateNested {
    fn name(&self) -> &str {
        COLLATE_NESTED
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(args[0].clone())
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        let field = &args.arg_fields[0];
        let Some(Some(ScalarValue::Utf8(Some(spec)))) = args.scalar_arguments.get(1) else {
            return Ok(field.clone());
        };
        Ok(Arc::new(field.as_ref().clone().with_data_type(
            collate_nested_type(field.data_type(), spec)?,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let target = args.return_field.data_type();
        Ok(match &args.args[0] {
            ColumnarValue::Array(array) => {
                ColumnarValue::Array(datafusion::arrow::compute::cast(array, target)?)
            }
            ColumnarValue::Scalar(value) => ColumnarValue::Scalar(ScalarValue::try_from_array(
                &datafusion::arrow::compute::cast(&value.to_array()?, target)?,
                0,
            )?),
        })
    }
}

/// Type name a collated cast type is carried as while sqlparser reads it.
pub(crate) const CAST_TYPE: &str = "STRING_COLLATE_";

/// The collation of a `STRING COLLATE name` cast type.
pub(crate) fn collated_cast(data_type: &sqlparser::ast::DataType) -> Option<String> {
    match data_type {
        sqlparser::ast::DataType::Custom(name, _) => {
            let text = name.to_string();
            let text = text.trim_matches('`');
            text.get(..CAST_TYPE.len())
                .filter(|head| head.eq_ignore_ascii_case(CAST_TYPE))
                .map(|_| text[CAST_TYPE.len()..].to_owned())
        }
        _ => None,
    }
}

/// DDL text with nested `STRING COLLATE name` types sqlparser can read, and
/// back (`STRUCT<x STRING COLLATE c>` in a CREATE TABLE).
pub fn mark_nested_collations(sql: &str) -> Option<String> {
    mark_collated_casts(sql)
}

/// The Spark spelling of the types [`mark_nested_collations`] marked.
pub fn unmark_nested_collations(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    let marker = format!("`{CAST_TYPE}");
    while let Some(at) = rest.find(&marker) {
        out.push_str(&rest[..at]);
        let after = &rest[at + marker.len()..];
        match after.find('`') {
            Some(end) => {
                out.push_str(&format!("STRING COLLATE {}", &after[..end]));
                rest = &after[end + 1..];
            }
            None => {
                out.push_str(&rest[at..]);
                rest = "";
            }
        }
    }
    out.push_str(rest);
    out
}

/// `... AS STRING COLLATE name` written as one type name sqlparser reads.
pub(crate) fn mark_collated_casts(sql: &str) -> Option<String> {
    use sqlparser::tokenizer::{Token, Tokenizer};
    if !sql.to_ascii_lowercase().contains("collate") {
        return None;
    }
    let tokens = Tokenizer::new(&crate::spark_dialect::SparkDialect, sql)
        .tokenize_with_location()
        .ok()?;
    let words: Vec<(usize, &sqlparser::tokenizer::TokenWithSpan)> = tokens
        .iter()
        .enumerate()
        .filter(|(_, t)| !matches!(t.token, Token::Whitespace(_)))
        .collect();
    let word = |i: usize| match words.get(i).map(|(_, t)| &t.token) {
        Some(Token::Word(w)) if w.quote_style.is_none() => w.value.to_ascii_lowercase(),
        _ => String::new(),
    };
    let offset = |location: sqlparser::tokenizer::Location| -> usize {
        let line_start: usize = sql
            .split_inclusive('\n')
            .take(location.line.saturating_sub(1) as usize)
            .map(str::len)
            .sum();
        line_start
            + sql[line_start..]
                .char_indices()
                .nth(location.column.saturating_sub(1) as usize)
                .map_or(sql.len() - line_start, |(c, _)| c)
    };
    let mut out = String::new();
    let mut copied = 0;
    let mut i = 0;
    // Depth inside `STRUCT<`/`ARRAY<`/`MAP<` type brackets.
    let mut depth = 0usize;
    while i + 3 < words.len() {
        match &words[i].1.token {
            Token::Lt
                if depth > 0
                    || matches!(word(i.wrapping_sub(1)).as_str(), "struct" | "array" | "map") =>
            {
                depth += 1;
            }
            Token::Gt if depth > 0 => depth -= 1,
            Token::ShiftRight if depth > 0 => depth = depth.saturating_sub(2),
            _ => {}
        }
        let typed = word(i) == "as"
            || depth > 0
                && matches!(
                    &words[i].1.token,
                    Token::Lt | Token::Comma | Token::Colon | Token::Word(_)
                );
        if typed && word(i + 1) == "string" && word(i + 2) == "collate" {
            let mut end = i + 3;
            while matches!(
                words.get(end + 1).map(|(_, t)| &t.token),
                Some(Token::Period)
            ) {
                end += 2;
            }
            let name = match &words[end].1.token {
                Token::Word(w) => w.value.clone(),
                _ => {
                    i += 1;
                    continue;
                }
            };
            let start = offset(words[i + 1].1.span.start);
            let stop = offset(words[end].1.span.end);
            out.push_str(&sql[copied..start]);
            out.push_str(&format!("`{CAST_TYPE}{}`", name.replace('`', "")));
            copied = stop;
            i = end + 1;
            continue;
        }
        i += 1;
    }
    (copied > 0).then(|| {
        out.push_str(&sql[copied..]);
        out
    })
}

fn call(name: &str, args: Vec<Expr>) -> Expr {
    crate::spark_dialect::call(name, args)
}

fn text(value: &str) -> Expr {
    Expr::value(Value::SingleQuotedString(value.to_owned()))
}

fn key(expr: Expr, name: &str) -> Expr {
    call(KEY, vec![expr, text(name)])
}

fn fold(expr: Expr, name: &str) -> Expr {
    call(FOLD, vec![expr, text(name)])
}

fn case_insensitive(name: &str) -> bool {
    name == "UTF8_LCASE" || name.starts_with("UTF8_LCASE_") || name.contains("_CI")
}

fn accent_insensitive(name: &str) -> bool {
    name.contains("_AI")
}

/// `true` when substring search under `name` differs from binary search.
fn folds(name: &str) -> bool {
    case_insensitive(name) || accent_insensitive(name)
}

fn string_literal(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) => Some(s),
            _ => None,
        },
        Expr::Nested(inner) => string_literal(inner),
        _ => None,
    }
}

#[allow(dead_code)]
fn regex_escape(text: &str) -> String {
    let mut out = String::new();
    for c in text.chars() {
        if "\\.+*?()|[]{}^$#&-~".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

fn function_args_mut(expr: &mut Expr) -> Option<&mut Vec<FunctionArg>> {
    match expr {
        Expr::Function(f) => match &mut f.args {
            FunctionArguments::List(list) => Some(&mut list.args),
            _ => None,
        },
        _ => None,
    }
}

fn arg_mut(args: &mut [FunctionArg], index: usize) -> Option<&mut Expr> {
    match args.get_mut(index)? {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e),
        _ => None,
    }
}

fn wrap_arg(args: &mut [FunctionArg], index: usize, wrap: impl FnOnce(Expr) -> Expr) {
    if let Some(arg) = arg_mut(args, index) {
        *arg = wrap(arg.clone());
    }
}

struct Rewriter {
    error: Option<String>,
    /// Set when an operation's inputs have an indeterminate collation; the
    /// operation's visit turns it into Spark's error naming it.
    indeterminate: bool,
    changed: bool,
    /// Per open SELECT, each item's collation (before its expressions are
    /// rewritten), to tag the output column with it.
    outputs: Vec<Vec<Option<&'static str>>>,
}

impl Rewriter {
    fn check<T>(&mut self, result: Result<T, String>) -> Option<T> {
        match result {
            Ok(value) => Some(value),
            Err(error) => {
                self.error.get_or_insert(error);
                None
            }
        }
    }

    /// The collation shared by `exprs`, when it is not binary.
    fn shared(&mut self, exprs: &[&Expr]) -> Option<&'static str> {
        let mut out = None;
        for expr in exprs {
            let collation = self.check(collation_of(expr))?;
            out = self.check(combine(out, collation))?;
        }
        if out.is_some_and(|c| c.name == INDETERMINATE) {
            self.indeterminate = true;
            return None;
        }
        out.map(|c| c.name).filter(|name| !is_binary(name))
    }

    /// The select item an ORDER BY / GROUP BY reference points to.
    fn referenced<'a>(projection: &'a [SelectItem], expr: &'a Expr) -> &'a Expr {
        if let Expr::Value(v) = expr {
            if let Value::Number(n, _) = &v.value {
                if let Some(item) = n
                    .parse::<usize>()
                    .ok()
                    .and_then(|n| projection.get(n.wrapping_sub(1)))
                {
                    return match item {
                        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => e,
                        _ => expr,
                    };
                }
            }
        }
        if let Expr::Identifier(ident) = expr {
            for item in projection {
                if let SelectItem::ExprWithAlias { expr: e, alias } = item {
                    if alias.value.eq_ignore_ascii_case(&ident.value)
                        && column_collation(&ident.value).is_none()
                    {
                        return e;
                    }
                }
            }
        }
        expr
    }
}

fn select_expr_mut(item: &mut SelectItem) -> Option<&mut Expr> {
    match item {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(e),
        _ => None,
    }
}

impl VisitorMut for Rewriter {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        let SetExpr::Select(select) = query.body.as_ref() else {
            return ControlFlow::Continue(());
        };
        let projection = select.projection.clone();
        if let Some(order_by) = &mut query.order_by {
            if let OrderByKind::Expressions(items) = &mut order_by.kind {
                for item in items {
                    let target = Self::referenced(&projection, &item.expr).clone();
                    if let Some(name) = self.shared(&[&target]) {
                        item.expr = key(target, name);
                        self.changed = true;
                    }
                }
            }
        }
        if self.error.is_some() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        let collations = self.outputs.pop().unwrap_or_default();
        for (item, collation) in select.projection.iter_mut().zip(collations) {
            if let (SelectItem::ExprWithAlias { expr, .. }, Some(name)) = (item, collation) {
                *expr = call(COLLATE_INPUT, vec![expr.clone(), text(name)]);
                self.changed = true;
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        self.outputs.push(
            select
                .projection
                .iter()
                .map(|item| match item {
                    SelectItem::ExprWithAlias { expr, .. } => collation_of(expr)
                        .ok()
                        .flatten()
                        .map(|c| c.name)
                        .filter(|name| !is_binary(name)),
                    _ => None,
                })
                .collect(),
        );
        // DISTINCT over collated items groups by their keys.
        if matches!(select.distinct, Some(Distinct::Distinct))
            && matches!(&select.group_by, GroupByExpr::Expressions(g, _) if g.is_empty())
        {
            let collated = select.projection.iter().any(|item| {
                matches!(item, SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. }
                    if collation_of(e).ok().flatten().is_some_and(|c| !is_binary(c.name)))
            });
            if collated {
                let mut groups = Vec::new();
                for (index, _) in select.projection.iter().enumerate() {
                    groups.push(Expr::value(Value::Number((index + 1).to_string(), false)));
                }
                select.distinct = None;
                select.group_by = GroupByExpr::Expressions(groups, Vec::new());
            }
        }
        let GroupByExpr::Expressions(groups, _) = &mut select.group_by else {
            return ControlFlow::Continue(());
        };
        let projection = select.projection.clone();
        let mut grouped: Vec<Expr> = Vec::new();
        for group in groups.iter_mut() {
            let target = Self::referenced(&projection, group).clone();
            if let Some(name) = self.shared(&[&target]) {
                *group = key(target.clone(), name);
                grouped.push(target);
                self.changed = true;
            }
        }
        // A grouped value comes out as one of its group's values.
        for item in &mut select.projection {
            // A bare column keeps its name (others were named before).
            if let SelectItem::UnnamedExpr(expr) = item {
                if grouped.contains(expr) {
                    let alias = match &*expr {
                        Expr::Identifier(ident) => Some(ident.clone()),
                        Expr::CompoundIdentifier(parts) => parts.last().cloned(),
                        _ => None,
                    };
                    if let Some(alias) = alias {
                        let first = call("first_value", vec![expr.clone()]);
                        *item = SelectItem::ExprWithAlias {
                            expr: first,
                            alias: Ident::with_quote('`', alias.value),
                        };
                        continue;
                    }
                }
            }
            if let Some(expr) = select_expr_mut(item) {
                if grouped.contains(expr) {
                    *expr = call("first_value", vec![expr.clone()]);
                }
            }
        }
        if self.error.is_some() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        use sqlparser::ast::BinaryOperator as B;
        // Only this operation's inputs count (ORDER BY keys may be indeterminate).
        self.indeterminate = false;
        match expr {
            Expr::BinaryOp {
                left,
                op: B::Eq | B::NotEq | B::Lt | B::LtEq | B::Gt | B::GtEq | B::Spaceship,
                right,
            } => {
                if let Some(name) = self.shared(&[left, right]) {
                    **left = key((**left).clone(), name);
                    **right = key((**right).clone(), name);
                    self.changed = true;
                }
            }
            Expr::InList {
                expr: item, list, ..
            } => {
                let mut all: Vec<&Expr> = vec![item];
                all.extend(list.iter());
                if let Some(name) = self.shared(&all) {
                    **item = key((**item).clone(), name);
                    for value in list.iter_mut() {
                        *value = key(value.clone(), name);
                    }
                    self.changed = true;
                }
            }
            Expr::Between {
                expr: item,
                low,
                high,
                ..
            } => {
                if let Some(name) = self.shared(&[item, low, high]) {
                    for side in [item, low, high] {
                        **side = key((**side).clone(), name);
                    }
                    self.changed = true;
                }
            }
            Expr::Like {
                expr: item,
                pattern,
                ..
            }
            | Expr::ILike {
                expr: item,
                pattern,
                ..
            } => {
                if let Some(name) = self.shared(&[item, pattern]).filter(|n| folds(n)) {
                    **item = fold((**item).clone(), name);
                    **pattern = fold((**pattern).clone(), name);
                    self.changed = true;
                }
            }
            Expr::Position { expr: needle, r#in } => {
                let locate_collation = [needle.as_ref(), r#in.as_ref()]
                    .iter()
                    .find_map(|arg| {
                        self.check(collation_of(arg))
                            .flatten()
                            .filter(|c| !is_binary(c.name))
                            .map(|c| c.name)
                    });
                if let Some(collation) = locate_collation {
                    let format_arg = |arg: &Expr| {
                        if matches!(arg, Expr::Collate { .. }) {
                            crate::spark_names::spark_name(arg).unwrap_or_else(|| arg.to_string())
                        } else {
                            format!("{arg} collate {collation}")
                        }
                    };
                    let shown_needle = format_arg(needle);
                    let shown_in = format_arg(r#in);
                    let call = format!("locate({shown_needle}, {shown_in}, 1)");
                    self.error = Some(format!(
                        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{call}\" due to data type mismatch: The first parameter requires the \"STRING\" type, however \"{shown_needle}\" has the type \"STRING COLLATE {collation}\". SQLSTATE: 42K09"
                    ));
                } else if let Some(name) = self.shared(&[needle, r#in]).filter(|n| folds(n)) {
                    **needle = fold((**needle).clone(), name);
                    **r#in = fold((**r#in).clone(), name);
                    self.changed = true;
                }
            }
            Expr::Function(_) => {
                let name = function_name(expr).unwrap_or_default();
                // String functions (concat aside) need a determinate collation.
                if name != "concat" && PROPAGATING.contains(&name.as_str()) {
                    if let Ok(Some(c)) = collation_of(expr) {
                        self.indeterminate |= c.name == INDETERMINATE;
                    }
                }
                if !self.indeterminate {
                    self.function(expr);
                    self.indeterminate = false;
                }
            }
            _ => {}
        }
        if std::mem::take(&mut self.indeterminate) && self.error.is_none() {
            let name = crate::spark_names::spark_name(expr).unwrap_or_else(|| expr.to_string());
            self.error = Some(format!(
                "[INDETERMINATE_COLLATION_IN_EXPRESSION] Data type of \"{name}\" has indeterminate collation. Use COLLATE clause to set the collation explicitly. SQLSTATE: 42P22"
            ));
        }
        if self.error.is_some() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        // Every collation named must exist, used or not.
        if self.check(collation_of(expr)).is_none() {
            return ControlFlow::Break(());
        }
        // The collation has been applied: the value is the plain string.
        match expr {
            // The explicit collation stays on the value (`spark_collate_input`),
            // so the plan pass (`spark_collation_plan`) knows its strength.
            Expr::Collate {
                expr: inner,
                collation,
            } => {
                let name = canonical(&object_name(collation)).unwrap_or("UTF8_BINARY");
                *expr = call(COLLATE_INPUT, vec![Expr::Nested(inner.clone()), text(name)]);
                self.changed = true;
            }
            Expr::Cast { data_type, .. } if collated_cast(data_type).is_some() => {
                let name = collated_cast(data_type)
                    .and_then(|n| canonical(&n))
                    .unwrap_or("UTF8_BINARY");
                *data_type = sqlparser::ast::DataType::String(None);
                *expr = call(COLLATE_INPUT, vec![expr.clone(), text(name)]);
                self.changed = true;
            }
            // `CAST(x AS STRUCT<a: STRING COLLATE c>)`: a plain cast, then the
            // nested fields take their collations.
            Expr::Cast { data_type, .. } => {
                let mut specs = Vec::new();
                if let Err(error) = strip_nested_collations(data_type, &mut Vec::new(), &mut specs)
                {
                    self.error.get_or_insert(error);
                } else if !specs.is_empty() {
                    *expr = call(
                        COLLATE_NESTED,
                        vec![expr.clone(), text(&specs.join(NESTED_ENTRY))],
                    );
                    self.changed = true;
                }
            }
            Expr::Function(_) if function_name(expr).as_deref() == Some("collate") => {
                // `collate(1, ...)` fails: the input must be a STRING.
                let Expr::Function(function) = expr else {
                    unreachable!()
                };
                if let FunctionArguments::List(_list) = &mut function.args {
                    function.name = sqlparser::ast::ObjectName(vec![
                        sqlparser::ast::ObjectNamePart::Identifier(sqlparser::ast::Ident::new(
                            COLLATE_INPUT,
                        )),
                    ]);
                    self.changed = true;
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

impl Rewriter {
    fn function(&mut self, expr: &mut Expr) {
        let name = function_name(expr).unwrap_or_default();
        let args: Vec<Expr> = args_of(expr).into_iter().cloned().collect();
        let refs: Vec<&Expr> = args.iter().collect();
        match name.as_str() {
            "typeof" | "collation" => {
                if let Some(arg) = args.first() {
                    if let Some(c) = self.check(collation_of(arg)).flatten() {
                        *expr = text(&if name == "typeof" {
                            if is_binary(c.name) {
                                "string".to_owned()
                            } else {
                                format!("string collate {}", c.name)
                            }
                        } else {
                            format!("SYSTEM.BUILTIN.{}", c.name)
                        });
                        self.changed = true;
                    }
                }
            }
            "min" | "max" if args.len() == 1 => {
                if let Some(collation) = self.shared(&refs) {
                    // The first value in collation order (Spark keeps the first of equal ones).
                    let arg = args[0].to_string();
                    let order = if name == "min" { "ASC" } else { "DESC" };
                    let text = format!(
                        "first_value({arg} ORDER BY `{KEY}`({arg}, '{collation}') {order})"
                    );
                    if let Some(first) = crate::spark_names::parse_spark_sql(&format!(
                        "SELECT {text}"
                    ))
                    .and_then(|s| match s.into_iter().next() {
                        Some(sqlparser::ast::Statement::Query(q)) => match *q.body {
                            SetExpr::Select(s) => match s.projection.into_iter().next() {
                                Some(SelectItem::UnnamedExpr(e)) => Some(e),
                                _ => None,
                            },
                            _ => None,
                        },
                        _ => None,
                    }) {
                        *expr = first;
                        self.changed = true;
                    }
                }
            }
            "substring_index" if args.len() == 3 => {
                if let Some(collation) = self.shared(&refs[..2]).filter(|n| folds(n)) {
                    let mut all = args.clone();
                    all.push(text(collation));
                    *expr = call(SUBSTRING_INDEX, all);
                    self.changed = true;
                }
            }
            "count" => {
                let distinct = matches!(expr, Expr::Function(f) if matches!(&f.args, FunctionArguments::List(l) if l.duplicate_treatment.is_some()));
                if distinct && args.len() == 1 {
                    if let Some(collation) = self.shared(&refs) {
                        if let Some(list) = function_args_mut(expr) {
                            wrap_arg(list, 0, |e| key(e, collation));
                            self.changed = true;
                        }
                    }
                }
            }
            "contains" | "startswith" | "endswith" | "instr" | "find_in_set" | "locate"
            | "position" | "strpos" => {
                let locate_collation = if matches!(name.as_str(), "locate" | "position") {
                    args.iter().take(2).find_map(|arg| {
                        self.check(collation_of(arg))
                            .flatten()
                            .filter(|c| !is_binary(c.name))
                            .map(|c| c.name)
                    })
                } else {
                    None
                };
                if let Some(collation) = locate_collation {
                    let format_arg = |arg: &Expr| {
                        if matches!(arg, Expr::Collate { .. }) {
                            crate::spark_names::spark_name(arg).unwrap_or_else(|| arg.to_string())
                        } else {
                            format!("{arg} collate {collation}")
                        }
                    };
                    let shown0 = args.first().map(format_arg).unwrap_or_default();
                    let shown1 = args.get(1).map(format_arg).unwrap_or_default();
                    let shown2 = args
                        .get(2)
                        .map(|a| crate::spark_names::spark_name(a).unwrap_or_else(|| a.to_string()))
                        .unwrap_or_else(|| "1".to_owned());
                    let call = format!("locate({shown0}, {shown1}, {shown2})");
                    self.error = Some(format!(
                        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{call}\" due to data type mismatch: The first parameter requires the \"STRING\" type, however \"{shown0}\" has the type \"STRING COLLATE {collation}\". SQLSTATE: 42K09"
                    ));
                    return;
                }
                let searched = if matches!(name.as_str(), "locate" | "position") {
                    2.min(args.len())
                } else {
                    args.len().min(2)
                };
                if let Some(collation) = self.shared(&refs[..searched]).filter(|n| folds(n)) {
                    if let Some(list) = function_args_mut(expr) {
                        for index in 0..searched {
                            wrap_arg(list, index, |e| fold(e, collation));
                        }
                        self.changed = true;
                    }
                }
            }
            "array_contains" if args.len() == 2 => {
                let element = match &args[0] {
                    Expr::Function(f) if f.name.to_string().eq_ignore_ascii_case("array") => {
                        args_of(&args[0]).first().map(|e| (*e).clone())
                    }
                    _ => None,
                };
                let mut both = vec![&args[1]];
                if let Some(element) = &element {
                    both.push(element);
                }
                if let Some(collation) = self.shared(&both).filter(|n| folds(n)) {
                    let array = args[0].clone();
                    let lambda = format!("x -> {FOLD}(x, '{collation}')");
                    if let Some(transform) = crate::spark_names::parse_spark_sql(&format!(
                        "SELECT transform(a, {lambda})"
                    ))
                    .and_then(|s| match s.into_iter().next() {
                        Some(sqlparser::ast::Statement::Query(q)) => match *q.body {
                            SetExpr::Select(s) => match s.projection.into_iter().next() {
                                Some(SelectItem::UnnamedExpr(e)) => Some(e),
                                _ => None,
                            },
                            _ => None,
                        },
                        _ => None,
                    }) {
                        let mut transform = transform;
                        if let Some(list) = function_args_mut(&mut transform) {
                            if let Some(arg) = arg_mut(list, 0) {
                                *arg = array;
                            }
                        }
                        if let Some(list) = function_args_mut(expr) {
                            if let Some(arg) = arg_mut(list, 0) {
                                *arg = transform;
                            }
                            wrap_arg(list, 1, |e| fold(e, collation));
                        }
                        self.changed = true;
                    }
                }
            }
            "replace" | "regexp_replace" | "split" | "translate" if args.len() >= 2 => {
                if self
                    .shared(&refs[..2])
                    .filter(|n| case_insensitive(n))
                    .is_none()
                {
                    return;
                }
                match name.as_str() {
                    "replace" => {
                        let Some(collation) = self.shared(&refs[..2]) else {
                            return;
                        };
                        let mut rewritten = args.clone();
                        if rewritten.len() == 2 {
                            rewritten.push(text(""));
                        }
                        rewritten.push(text(collation));
                        *expr = call(REPLACE, rewritten);
                    }
                    "translate" => {
                        let (Some(from), Some(to)) = (
                            string_literal(&args[1]),
                            args.get(2).and_then(string_literal),
                        ) else {
                            return;
                        };
                        let (mut wide_from, mut wide_to) = (String::new(), String::new());
                        let to: Vec<char> = to.chars().collect();
                        for (index, c) in from.chars().enumerate() {
                            let target = to.get(index).copied();
                            for variant in [c, c.to_ascii_lowercase(), c.to_ascii_uppercase()] {
                                if !wide_from.contains(variant) {
                                    wide_from.push(variant);
                                    if let Some(t) = target {
                                        wide_to.push(t);
                                    }
                                }
                            }
                        }
                        if let Some(list) = function_args_mut(expr) {
                            if let Some(arg) = arg_mut(list, 1) {
                                *arg = text(&wide_from);
                            }
                            if let Some(arg) = arg_mut(list, 2) {
                                *arg = text(&wide_to);
                            }
                        }
                    }
                    _ => {
                        // regexp_replace / split: the pattern matches case-insensitively.
                        let Some(list) = function_args_mut(expr) else {
                            return;
                        };
                        wrap_arg(list, 1, |pattern| match string_literal(&pattern) {
                            Some(p) => text(&format!("(?i){p}")),
                            None => call("concat", vec![text("(?i)"), pattern]),
                        });
                    }
                }
                self.changed = true;
            }
            _ => {}
        }
    }
}

/// `sql` with its collations applied; `Err` for an invalid name or a
/// collation mismatch, `Ok(None)` when it has none.
pub(crate) fn rewrite_collations(sql: &str) -> Result<Option<String>, String> {
    let lower = sql.to_ascii_lowercase();
    let has_columns = COLUMNS.with(|c| !c.borrow().is_empty());
    if !lower.contains("collat") && !has_columns {
        return Ok(None);
    }
    let Some(mut statements) = crate::spark_names::parse_spark_sql(sql) else {
        return Ok(None);
    };
    let mut rewriter = Rewriter {
        error: None,
        indeterminate: false,
        changed: false,
        outputs: Vec::new(),
    };
    let _ = VisitMut::visit(&mut statements, &mut rewriter);
    if let Some(error) = rewriter.error {
        return Err(error);
    }
    Ok(rewriter.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    }))
}

/// A copy of `expr` for naming: literals that Spark implicitly casts to a
/// non-binary collation carry the marker shown as `'A' collate UTF8_LCASE`.
pub(crate) fn mark_implicit_casts(expr: &Expr) -> Option<Expr> {
    struct Marker(bool);
    impl Marker {
        fn mark(&mut self, exprs: Vec<&mut Expr>, name: &str) {
            for e in exprs {
                if let Some(value) = string_literal(e) {
                    *e = call(IMPLICIT, vec![text(value), text(name)]);
                    self.0 = true;
                }
            }
        }
    }
    impl VisitorMut for Marker {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            use sqlparser::ast::BinaryOperator as B;
            let shared = |exprs: &[&Expr]| -> Option<&'static str> {
                let mut out = None;
                for e in exprs {
                    out = combine(out, collation_of(e).ok()?).ok()?;
                }
                out.map(|c| c.name).filter(|n| !is_binary(n))
            };
            match expr {
                Expr::BinaryOp {
                    left,
                    op:
                        B::Eq
                        | B::NotEq
                        | B::Lt
                        | B::LtEq
                        | B::Gt
                        | B::GtEq
                        | B::Spaceship
                        | B::StringConcat,
                    right,
                } => {
                    if let Some(name) = shared(&[left, right]) {
                        self.mark(vec![left.as_mut(), right.as_mut()], name);
                    }
                }
                Expr::InList {
                    expr: item, list, ..
                } => {
                    let mut all: Vec<&Expr> = vec![item];
                    all.extend(list.iter());
                    if let Some(name) = shared(&all) {
                        let mut targets: Vec<&mut Expr> = vec![item.as_mut()];
                        targets.extend(list.iter_mut());
                        self.mark(targets, name);
                    }
                }
                Expr::Function(_) => {
                    let name = function_name(expr).unwrap_or_default();
                    const MARKED: [&str; 14] = [
                        "contains",
                        "startswith",
                        "endswith",
                        "instr",
                        "locate",
                        "replace",
                        "regexp_replace",
                        "translate",
                        "substring_index",
                        "find_in_set",
                        "array",
                        "concat",
                        "array_contains",
                        "position",
                    ];
                    if MARKED.contains(&name.as_str()) {
                        let args: Vec<Expr> = args_of(expr).into_iter().cloned().collect();
                        // array_contains compares with the array's elements.
                        let mut scope: Vec<&Expr> = args.iter().collect();
                        let elements: Vec<Expr> = match (name.as_str(), args.first()) {
                            ("array_contains", Some(array)) => {
                                let mut elements: Vec<Expr> =
                                    args_of(array).into_iter().cloned().collect();
                                // A collated array column: its element `a[0]`.
                                elements.push(Expr::CompoundFieldAccess {
                                    root: Box::new(array.clone()),
                                    access_chain: vec![sqlparser::ast::AccessExpr::Subscript(
                                        sqlparser::ast::Subscript::Index {
                                            index: Expr::value(Value::Number("0".into(), false)),
                                        },
                                    )],
                                });
                                elements
                            }
                            _ => Vec::new(),
                        };
                        scope.extend(elements.iter());
                        if let Some(collation) = shared(&scope) {
                            if let Some(list) = function_args_mut(expr) {
                                let targets = list
                                    .iter_mut()
                                    .filter_map(|a| match a {
                                        FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e),
                                        _ => None,
                                    })
                                    .collect();
                                self.mark(targets, collation);
                            }
                        }
                    }
                }
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }
    let has_columns = COLUMNS.with(|c| !c.borrow().is_empty());
    if !has_columns && !expr.to_string().to_ascii_lowercase().contains("collate") {
        return None;
    }
    let mut copy = expr.clone();
    let mut marker = Marker(false);
    let _ = VisitMut::visit(&mut copy, &mut marker);
    marker.0.then_some(copy)
}

/// Removes trailing spaces (`_RTRIM` collations).
fn rtrim(text: &str, name: &str) -> String {
    if name.ends_with("_RTRIM") {
        text.trim_end_matches(' ').to_owned()
    } else {
        text.to_owned()
    }
}

fn lower(text: &str) -> String {
    text.to_lowercase()
}

fn locale_root(name: &str) -> Option<String> {
    if name.starts_with("UTF8_BINARY") || name.starts_with("UTF8_LCASE") {
        return None;
    }
    let mut root = name;
    if let Some(base) = root.strip_suffix("_RTRIM") {
        root = base;
    }
    if let Some(base) = root.strip_suffix("_CI_AI") {
        root = base;
    } else if let Some(base) = root.strip_suffix("_CI") {
        root = base;
    } else if let Some(base) = root.strip_suffix("_AI") {
        root = base;
    }
    Some(match root {
        "UNICODE" => "und".to_owned(),
        // Spark's locale catalog spells this root `en_USA`; ICU4X expects
        // the BCP 47 region identifier `US`.
        "en_USA" => "en-US".to_owned(),
        _ => root.replace('_', "-"),
    })
}

fn make_collator(name: &str, primary_only: bool) -> Option<CollatorBorrowed<'static>> {
    let locale = Locale::try_from_str(&locale_root(name)?).ok()?;
    let preferences = CollatorPreferences::from(locale);
    let ci = case_insensitive(name);
    let ai = accent_insensitive(name);
    let mut options = CollatorOptions::default();
    options.strength = Some(if primary_only || ai {
        Strength::Primary
    } else if ci {
        Strength::Secondary
    } else {
        Strength::Tertiary
    });
    options.case_level = Some(if ai && !ci {
        CaseLevel::On
    } else {
        CaseLevel::Off
    });
    Collator::try_new(preferences, options).ok()
}

fn icu_sort_key(text: &str, name: &str, primary_only: bool) -> Option<Vec<u8>> {
    let cache_key = if primary_only {
        format!("{name}#primary")
    } else {
        name.to_owned()
    };
    COLLATOR_CACHE.with(|cache| {
        if !cache.borrow().contains_key(&cache_key) {
            let collator = make_collator(name, primary_only)?;
            cache.borrow_mut().insert(cache_key.clone(), collator);
        }
        let collators = cache.borrow();
        let collator = collators.get(&cache_key)?;
        let mut key = Vec::new();
        collator.write_sort_key_to(text, &mut key).ok()?;
        Some(key)
    })
}

fn key_string(bytes: impl IntoIterator<Item = u8>) -> String {
    bytes.into_iter().map(char::from).collect()
}

/// The text compared under `name`'s substring semantics.
pub(crate) fn folded(text: &str, name: &str) -> String {
    // At primary strength the sort key applies the locale's UCA expansions
    // (for example sharp-s and the `fi` ligature) as well as case/accent
    // equivalence. Drop the end marker so substring operators can match a
    // collated needle inside a longer haystack.
    if case_insensitive(name) && accent_insensitive(name) {
        if let Some(mut key) = icu_sort_key(text, name, true) {
            if key.last() == Some(&0) {
                key.pop();
            }
            return key_string(key);
        }
    }
    let locale = locale_root(name);
    let turkic = locale.as_deref().is_some_and(|locale| {
        locale == "tr" || locale.starts_with("tr-") || locale == "az" || locale.starts_with("az-")
    });
    let mut out = if case_insensitive(name) {
        let mapper = CaseMapper::new();
        if turkic {
            mapper.fold_turkic_string(text).into_owned()
        } else if locale
            .as_deref()
            .is_some_and(|locale| locale == "de" || locale.starts_with("de-"))
            && text.chars().any(|c| matches!(c, 'ß' | 'ẞ'))
        {
            // Spark's German secondary-strength collation keeps sharp-s
            // distinct from the two-letter sequence "ss", while still
            // folding upper/lower sharp-s together. Unicode full casefold
            // expands both to "ss", which is broader than UCA here.
            let mut out = String::new();
            let mut segment = String::new();
            for ch in text.chars() {
                if matches!(ch, 'ß' | 'ẞ') {
                    out.push_str(&mapper.fold_string(&segment));
                    segment.clear();
                    out.push('ß');
                } else {
                    segment.push(ch);
                }
            }
            out.push_str(&mapper.fold_string(&segment));
            out
        } else {
            mapper.fold_string(text).into_owned()
        }
    } else {
        text.to_owned()
    };
    if accent_insensitive(name) {
        let decomposed = DecomposingNormalizerBorrowed::new_nfd().normalize(&out);
        out = decomposed
            .chars()
            .filter(|c| {
                !matches!(
                    unicode_general_category::get_general_category(*c),
                    unicode_general_category::GeneralCategory::NonspacingMark
                        | unicode_general_category::GeneralCategory::SpacingMark
                        | unicode_general_category::GeneralCategory::EnclosingMark
                )
            })
            .collect();
    }
    out
}

/// A key whose binary order is `name`'s order and whose equality is its
/// equality. ICU4X supplies Unicode collation and locale tailoring. Spark uses
/// ICU4J; the two data versions and implementation surfaces are not certified
/// identical across all 1,164 Spark collation names.
pub(crate) fn collation_key(text: &str, name: &str) -> String {
    let text = rtrim(text, name);
    if name.starts_with("UTF8_BINARY") {
        return text;
    }
    if name.starts_with("UTF8_LCASE") {
        return lower(&text);
    }
    if let Some(mut key) = icu_sort_key(&text, name, false) {
        // Spark 4.3.0 (ICU4J) with accent-insensitive, case-sensitive
        // collations (e.g. `UNICODE_AI`) distinguishes sharp-s (`ß`/`ẞ`) from
        // `ss`/`SS` in equality and `COUNT(DISTINCT)` while keeping `fi` == `ﬁ`.
        // Append a post-terminator tiebreaker so primary/case sort order stays
        // intact while `ß`/`ẞ` do not collide with `ss`/`SS`.
        if accent_insensitive(name) && !case_insensitive(name) && text.contains(['ß', 'ẞ']) {
            key.push(1);
        }
        return key_string(key);
    }
    text
}

/// Spark's `substring_index` with the delimiter matched under `name`.
pub(crate) fn substring_index(text: &str, delimiter: &str, count: i64, name: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let haystack: Vec<char> = folded(text, name).chars().collect();
    let needle: Vec<char> = folded(delimiter, name).chars().collect();
    // ponytail: folding that changes the length (rare case mappings) falls back to binary.
    let (haystack, needle) = if haystack.len() == chars.len() {
        (haystack, needle)
    } else {
        (chars.clone(), delimiter.chars().collect())
    };
    if count == 0 || needle.is_empty() {
        return String::new();
    }
    let mut found = Vec::new();
    let mut i = 0;
    while i + needle.len() <= haystack.len() {
        if haystack[i..i + needle.len()] == needle[..] {
            found.push(i);
            i += needle.len();
        } else {
            i += 1;
        }
    }
    let n = count.unsigned_abs() as usize;
    if found.len() < n {
        return text.to_owned();
    }
    if count > 0 {
        chars[..found[n - 1]].iter().collect()
    } else {
        chars[found[found.len() - n] + needle.len()..]
            .iter()
            .collect()
    }
}

/// Replaces non-overlapping occurrences using the collation's equality while
/// preserving the original spelling of all unmatched text.
fn replace_collated(text: &str, needle: &str, replacement: &str, name: &str) -> String {
    if needle.is_empty() {
        return text.to_owned();
    }
    let needle_key = collation_key(needle, name);
    if needle_key.is_empty() {
        return text.to_owned();
    }
    let mut boundaries: Vec<usize> = text.char_indices().map(|(index, _)| index).collect();
    boundaries.push(text.len());
    let needle_chars = needle.chars().count();
    let max_candidate_chars = needle_chars.saturating_add(16);
    let mut output = String::with_capacity(text.len());
    let mut cursor = 0;
    while cursor + 1 < boundaries.len() {
        let start = boundaries[cursor];
        let limit = (cursor + max_candidate_chars).min(boundaries.len() - 1);
        let found = ((cursor + 1)..=limit).find_map(|end| {
            (collation_key(&text[start..boundaries[end]], name) == needle_key).then_some(end)
        });
        if let Some(end) = found {
            output.push_str(replacement);
            cursor = end;
        } else {
            output.push_str(&text[start..boundaries[cursor + 1]]);
            cursor += 1;
        }
    }
    output
}

/// `spark_collation_replace(text, search, replacement, collation)`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct CollationReplace {
    signature: Signature,
}

impl CollationReplace {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for CollationReplace {
    fn name(&self) -> &str {
        REPLACE
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(arg_types.iter().map(|_| DataType::Utf8).collect())
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 4 {
            return datafusion::common::plan_err!("{REPLACE} expects four arguments");
        }
        let collation = match args.args.get(3) {
            Some(ColumnarValue::Scalar(ScalarValue::Utf8(Some(name)))) => name.as_str(),
            _ => {
                return datafusion::common::plan_err!("{REPLACE} expects a constant collation name");
            }
        };
        let rows = args.number_rows;
        let arrays = args
            .args
            .iter()
            .take(3)
            .map(|value| value.to_array(rows))
            .collect::<Result<Vec<_>>>()?;
        let arrays = arrays
            .iter()
            .map(|array| {
                datafusion::arrow::compute::cast(array, &DataType::Utf8)
                    .map_err(datafusion::common::DataFusionError::from)
                    .map(|array| {
                        array
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .expect("Utf8 cast returns StringArray")
                            .clone()
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        let (text, needle, replacement) = (&arrays[0], &arrays[1], &arrays[2]);
        let out: StringArray = (0..rows)
            .map(|row| {
                (!text.is_null(row) && !needle.is_null(row) && !replacement.is_null(row)).then(
                    || {
                        replace_collated(
                            text.value(row),
                            needle.value(row),
                            replacement.value(row),
                            collation,
                        )
                    },
                )
            })
            .collect();
        if args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)))
        {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?));
        }
        Ok(ColumnarValue::Array(Arc::new(out) as ArrayRef))
    }
}

/// `spark_collation_substring_index(s, delimiter, count, name)`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct CollationSubstringIndex {
    signature: Signature,
}

impl CollationSubstringIndex {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for CollationSubstringIndex {
    fn name(&self) -> &str {
        SUBSTRING_INDEX
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, _arg_types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(vec![
            DataType::Utf8,
            DataType::Utf8,
            DataType::Int64,
            DataType::Utf8,
        ])
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::Int64Array;
        let rows = args.number_rows;
        let arrays = args
            .args
            .iter()
            .map(|a| a.to_array(rows))
            .collect::<Result<Vec<_>>>()?;
        let text = |i: usize| -> Result<StringArray> {
            let cast = datafusion::arrow::compute::cast(&arrays[i], &DataType::Utf8)?;
            Ok(cast
                .as_any()
                .downcast_ref::<StringArray>()
                .cloned()
                .unwrap_or_else(|| StringArray::from(vec![None::<&str>; rows])))
        };
        let (strings, delimiters, names) = (text(0)?, text(1)?, text(3)?);
        let counts = datafusion::arrow::compute::cast(&arrays[2], &DataType::Int64)?;
        let counts = counts
            .as_any()
            .downcast_ref::<Int64Array>()
            .cloned()
            .unwrap_or_else(|| Int64Array::from(vec![None; rows]));
        let out: StringArray = (0..rows)
            .map(|i| {
                (!strings.is_null(i) && !delimiters.is_null(i) && !counts.is_null(i)).then(|| {
                    substring_index(
                        strings.value(i),
                        delimiters.value(i),
                        counts.value(i),
                        names.value(i),
                    )
                })
            })
            .collect();
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        if scalar {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?));
        }
        Ok(ColumnarValue::Array(Arc::new(out) as ArrayRef))
    }
}

/// `spark_collation_key(s, name)` / `spark_collation_fold(s, name)`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct CollationFunction {
    name: &'static str,
    signature: Signature,
}

impl CollationFunction {
    pub(crate) fn new(name: &'static str) -> Self {
        Self {
            name,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for CollationFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(arg_types.iter().map(|_| DataType::Utf8).collect())
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let collation = match args.args.get(1) {
            Some(ColumnarValue::Scalar(ScalarValue::Utf8(Some(name)))) => name.clone(),
            _ => {
                return datafusion::common::plan_err!(
                    "{} expects a constant collation name",
                    self.name
                );
            }
        };
        let apply = |text: &str| {
            if self.name == KEY {
                collation_key(text, &collation)
            } else {
                folded(text, &collation)
            }
        };
        match &args.args[0] {
            ColumnarValue::Scalar(value) => {
                let text = match value {
                    ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => {
                        v.clone()
                    }
                    _ => None,
                };
                Ok(ColumnarValue::Scalar(ScalarValue::Utf8(
                    text.map(|t| apply(&t)),
                )))
            }
            ColumnarValue::Array(array) => {
                let array = datafusion::arrow::compute::cast(array, &DataType::Utf8)?;
                let strings = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        datafusion::common::DataFusionError::Internal(
                            "collation key expects strings".into(),
                        )
                    })?;
                let out: StringArray = (0..strings.len())
                    .map(|i| (!strings.is_null(i)).then(|| apply(strings.value(i))))
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(out) as ArrayRef))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_and_rewrites() {
        assert_eq!(canonical("utf8_lcase"), Some("UTF8_LCASE"));
        assert_eq!(canonical("system.builtin.en_ci_ai"), Some("en_CI_AI"));
        assert_eq!(canonical("unicode_ai_ci"), Some("UNICODE_CI_AI"));
        assert_eq!(canonical("unicode_cs"), Some("UNICODE"));
        assert_eq!(canonical("unicode_ci_cs"), None);
        assert!(invalid_name("UNICOD").contains("[UNICODE]"));
        assert!(invalid_name("en_XX").contains("[en]"));
        assert!(invalid_name("en_US").contains("[en_USA]"));
        assert!(invalid_name("UNICODE_CX").contains("[UNICODE]"));
        assert_eq!(collation_key("Ab ", "UTF8_LCASE_RTRIM"), "ab");
        assert_eq!(substring_index("aXbxc", "x", 2, "UTF8_LCASE"), "aXb");
        assert_eq!(substring_index("aXbxc", "x", -1, "UTF8_LCASE"), "c");
        assert!(
            mark_collated_casts("SELECT CAST('a' AS STRING COLLATE UTF8_LCASE) = 'A'")
                .unwrap()
                .contains("`STRING_COLLATE_UTF8_LCASE`")
        );
        assert!(
            rewrite_collations("SELECT 'a' COLLATE BOGUS")
                .unwrap_err()
                .contains("[bg]")
        );
        let mut values = ["b", "A", "a", "B"];
        values.sort_by_key(|v| collation_key(v, "UNICODE"));
        assert_eq!(values, ["a", "A", "b", "B"]);
        assert_eq!(
            collation_key("ä", "UNICODE_CI_AI"),
            collation_key("A", "UNICODE_CI_AI")
        );
        assert_eq!(
            collation_key("ﬁ", "UNICODE_CI"),
            collation_key("fi", "UNICODE_CI")
        );
        assert_ne!(collation_key("ß", "de_CI"), collation_key("ss", "de_CI"));
        assert_eq!(collation_key("İ", "tr_CI"), collation_key("i", "tr_CI"));
        assert_eq!(collation_key("ı", "tr_CI"), collation_key("I", "tr_CI"));
        assert_ne!(collation_key("I", "tr_CI"), collation_key("i", "tr_CI"));
        assert!(collation_key("z", "sv") < collation_key("å", "sv"));
        assert!(collation_key("z", "da") < collation_key("æ", "da"));
        assert_ne!(folded("Straße", "de_CI"), folded("STRASSE", "de_CI"));
        assert_eq!(replace_collated("Ääa", "ä", "x", "UNICODE_CI"), "xxa");
        assert_eq!(replace_collated("Ääa", "ä", "x", "UNICODE"), "Äxa");
        let out = rewrite_collations("SELECT 'a' COLLATE UTF8_LCASE = 'A' AS r")
            .unwrap()
            .unwrap();
        assert!(out.contains("spark_collation_key"), "{out}");
        assert!(!out.contains("COLLATE"), "{out}");
        let error =
            rewrite_collations("SELECT 'a' COLLATE UTF8_LCASE = 'A' COLLATE UNICODE").unwrap_err();
        assert!(error.contains("COLLATION_MISMATCH.EXPLICIT"), "{error}");
        let error =
            rewrite_collations("SELECT locate('ä' COLLATE UNICODE_AI, 'xxax')").unwrap_err();
        assert!(
            error.contains("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
                && error.contains("'xxax' collate UNICODE_AI"),
            "{error}"
        );
        let error = rewrite_collations("SELECT locate('a', 'ä' COLLATE UNICODE_AI)").unwrap_err();
        assert!(error.contains("first parameter"), "{error}");
        assert!(error.contains("'a' collate UNICODE_AI"), "{error}");
        assert!(error.contains("STRING COLLATE UNICODE_AI"), "{error}");
        let error =
            rewrite_collations("SELECT POSITION('ä' COLLATE UNICODE_AI IN 'xxax')").unwrap_err();
        assert!(
            error.contains("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE"),
            "{error}"
        );
        let out =
            rewrite_collations("SELECT v COLLATE UTF8_LCASE AS k, count(*) FROM t GROUP BY 1")
                .unwrap()
                .unwrap();
        assert!(
            out.contains("first_value") && out.contains("GROUP BY `spark_collation_key`"),
            "{out}"
        );
    }
}

/// Field metadata key of a STRING column's collation (as the Connect
/// layer's catalog columns carry it).
pub const COLLATION_METADATA_KEY: &str = "__spark_rust.collation";

/// The input check `collate(x, c)` becomes once the collation is applied.
pub(crate) const COLLATE_INPUT: &str = "spark_collate_input";

/// Identity on STRING; any other input is Spark's UNEXPECTED_INPUT_TYPE
/// (the SQL error rewriter puts the call's text in for the `_`s).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct CollateInput {
    name: &'static str,
    signature: datafusion::logical_expr::Signature,
}

impl CollateInput {
    /// `name`: [`COLLATE_INPUT`], or `collate` for the DataFrame API's
    /// `F.collate(col, name)` (SQL rewrites its `collate` first).
    pub(crate) fn new(name: &'static str) -> Self {
        Self {
            name,
            signature: datafusion::logical_expr::Signature::variadic_any(
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for CollateInput {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(args.first().cloned().unwrap_or(DataType::Utf8))
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> Result<datafusion::arrow::datatypes::FieldRef> {
        let field = &args.arg_fields[0];
        if !matches!(
            field.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
        ) {
            // The DataFrame API's text; SQL's error rewriter replaces it.
            let input = match args.scalar_arguments.first() {
                Some(Some(value)) => value.to_string(),
                _ => field.name().clone(),
            };
            let collation = match args.scalar_arguments.get(1) {
                Some(Some(ScalarValue::Utf8(Some(name)))) => name.clone(),
                _ => "_".to_owned(),
            };
            return datafusion::common::plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"collate({input}, {collation})\" due to data type mismatch: The first parameter requires the \"STRING\" type, however \"{input}\" has the type \"{}\". SQLSTATE: 42K09",
                crate::spark_error_sql::type_sql(field.data_type())
            );
        }
        // `(x, 'UTF8_LCASE')`: the output column's collation.
        let collation = match args.scalar_arguments.get(1) {
            Some(Some(ScalarValue::Utf8(Some(name)))) => name.clone(),
            _ => return Ok(field.clone()),
        };
        // Only a known collation, in its canonical spelling, reaches the
        // metadata (catalog DDL is written from it).
        let Some(collation) = (if collation == INDETERMINATE {
            Some(INDETERMINATE)
        } else {
            canonical(&collation)
        }) else {
            return datafusion::common::plan_err!("{}", invalid_name(&collation));
        };
        if is_binary(collation) {
            return Ok(field.clone());
        }
        let mut metadata = field.metadata().clone();
        metadata.insert(COLLATION_METADATA_KEY.to_owned(), collation.to_owned());
        Ok(Arc::new(field.as_ref().clone().with_metadata(metadata)))
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> Result<datafusion::logical_expr::ColumnarValue> {
        Ok(args.args[0].clone())
    }
}
