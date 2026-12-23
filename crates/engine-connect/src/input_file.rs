//! `input_file_name()`, `input_file_block_start()`/`_length()` and the hidden
//! `_metadata` column over local file reads.
//!
//! A relation using them over a row-preserving chain to a file `Read` is
//! rewritten to read each file on its own, tagged with hidden columns that
//! replace those expressions:
//! `rel(chain(Read(paths)))` → `rel'(UNION ALL chain(Read(file)) + tags)`.
//! ponytail: one scan per file; fine for the usual few files, slow for
//! thousands (a file-path column from the scan itself would fix it).

use crate::proto;
use crate::{ConnectError, ConnectSession};
use proto::expression::literal::LiteralType;
use proto::expression::ExprType;
use proto::relation::RelType;

const FILE: &str = "__spark_rust_input_file";
const START: &str = "__spark_rust_input_block_start";
const LENGTH: &str = "__spark_rust_input_block_length";
const METADATA: &str = "__spark_rust_file_metadata";
const FILE_FORMATS: &[&str] = &["json", "csv", "parquet", "orc", "text", "avro", "xml"];

/// The hidden column replacing `expression`, if it is one of ours.
fn replacement(expression: &proto::Expression) -> Option<String> {
    match expression.expr_type.as_ref()? {
        ExprType::UnresolvedFunction(function) if function.arguments.is_empty() => {
            match function.function_name.to_ascii_lowercase().as_str() {
                "input_file_name" => Some(FILE.into()),
                "input_file_block_start" => Some(START.into()),
                "input_file_block_length" => Some(LENGTH.into()),
                _ => None,
            }
        }
        ExprType::UnresolvedAttribute(attribute) => {
            let name = attribute.unparsed_identifier.as_str();
            if name.eq_ignore_ascii_case("_metadata") {
                Some(METADATA.into())
            } else {
                let (head, rest) = name.split_once('.')?;
                head.eq_ignore_ascii_case("_metadata")
                    .then(|| format!("{METADATA}.{rest}"))
            }
        }
        _ => None,
    }
}

/// Replaces our expressions below `expression`; returns how many.
fn replace(expression: &mut proto::Expression) -> usize {
    if let Some(column) = replacement(expression) {
        expression.expr_type = Some(attribute(&column));
        return 1;
    }
    let mut count = 0;
    let mut each = |child: &mut proto::Expression| count += replace(child);
    match expression.expr_type.as_mut() {
        Some(ExprType::UnresolvedFunction(function)) => function.arguments.iter_mut().for_each(&mut each),
        Some(ExprType::CallFunction(function)) => function.arguments.iter_mut().for_each(&mut each),
        Some(ExprType::CommonInlineUserDefinedFunction(function)) => {
            function.arguments.iter_mut().for_each(&mut each)
        }
        Some(ExprType::Alias(alias)) => alias.expr.as_deref_mut().into_iter().for_each(&mut each),
        Some(ExprType::Cast(cast)) => cast.expr.as_deref_mut().into_iter().for_each(&mut each),
        Some(ExprType::SortOrder(order)) => order.child.as_deref_mut().into_iter().for_each(&mut each),
        Some(ExprType::UnresolvedExtractValue(extract)) => {
            extract.child.as_deref_mut().into_iter().for_each(&mut each);
            extract.extraction.as_deref_mut().into_iter().for_each(&mut each);
        }
        Some(ExprType::Window(window)) => {
            window.window_function.as_deref_mut().into_iter().for_each(&mut each);
            window.partition_spec.iter_mut().for_each(&mut each);
            for order in &mut window.order_spec {
                order.child.as_deref_mut().into_iter().for_each(&mut each);
            }
        }
        _ => {}
    }
    count
}

fn attribute(name: &str) -> ExprType {
    ExprType::UnresolvedAttribute(proto::expression::UnresolvedAttribute {
        unparsed_identifier: name.into(),
        plan_id: None,
        is_metadata_column: None,
    })
}

fn literal(value: LiteralType) -> proto::Expression {
    proto::Expression {
        common: None,
        expr_type: Some(ExprType::Literal(proto::expression::Literal {
            literal_type: Some(value),
            ..Default::default()
        })),
    }
}

/// The output name Spark gives a top-level expression we rewrite.
fn output_name(expression: &proto::Expression) -> Option<String> {
    match expression.expr_type.as_ref()? {
        ExprType::Alias(_) => None,
        ExprType::UnresolvedAttribute(attribute) => Some(
            attribute
                .unparsed_identifier
                .rsplit('.')
                .next()
                .unwrap_or_default()
                .to_owned(),
        ),
        _ => crate::spark_auto_name(expression),
    }
}

/// The relation's own expressions, and whether they are named outputs.
fn own_expressions(relation: &mut proto::Relation) -> Option<(Vec<&mut proto::Expression>, bool)> {
    match relation.rel_type.as_mut()? {
        RelType::Project(project) => Some((project.expressions.iter_mut().collect(), true)),
        RelType::Aggregate(aggregate) => Some((
            aggregate
                .grouping_expressions
                .iter_mut()
                .chain(aggregate.aggregate_expressions.iter_mut())
                .collect(),
            true,
        )),
        RelType::Filter(filter) => Some((filter.condition.iter_mut().collect(), false)),
        RelType::WithColumns(with) => Some((
            with.aliases
                .iter_mut()
                .filter_map(|alias| alias.expr.as_deref_mut())
                .collect(),
            false,
        )),
        RelType::Sort(sort) => Some((
            sort.order
                .iter_mut()
                .filter_map(|order| order.child.as_deref_mut())
                .collect(),
            false,
        )),
        _ => None,
    }
}

fn input_mut(relation: &mut proto::Relation) -> Option<&mut Option<Box<proto::Relation>>> {
    match relation.rel_type.as_mut()? {
        RelType::Project(r) => Some(&mut r.input),
        RelType::Aggregate(r) => Some(&mut r.input),
        RelType::Filter(r) => Some(&mut r.input),
        RelType::WithColumns(r) => Some(&mut r.input),
        RelType::Sort(r) => Some(&mut r.input),
        _ => None,
    }
}

/// Row-preserving relations between ours and the file read.
fn chain_input(relation: &mut proto::Relation) -> Option<&mut proto::Relation> {
    let input = match relation.rel_type.as_mut()? {
        RelType::Project(r) => &mut r.input,
        RelType::Filter(r) => &mut r.input,
        RelType::WithColumns(r) => &mut r.input,
        RelType::WithColumnsRenamed(r) => &mut r.input,
        RelType::Drop(r) => &mut r.input,
        RelType::ToDf(r) => &mut r.input,
        RelType::SubqueryAlias(r) => &mut r.input,
        RelType::Hint(r) => &mut r.input,
        _ => return None,
    };
    input.as_deref_mut()
}

fn file_read(relation: &mut proto::Relation) -> Option<&mut proto::read::DataSource> {
    if matches!(relation.rel_type, Some(RelType::Read(_))) {
        return match relation.rel_type.as_mut()? {
            RelType::Read(proto::Read {
                is_streaming: false,
                read_type: Some(proto::read::ReadType::DataSource(source)),
                ..
            }) if source.format.as_deref().is_some_and(|format| {
                FILE_FORMATS.contains(&format.to_ascii_lowercase().as_str())
            }) && source.paths.iter().all(|path| !engine_sql::is_object_store_path(path)) =>
            {
                Some(source)
            }
            _ => None,
        };
    }
    file_read(chain_input(relation)?)
}

fn file_reads(relation: &proto::Relation) -> usize {
    let own = matches!(
        &relation.rel_type,
        Some(RelType::Read(proto::Read {
            is_streaming: false,
            read_type: Some(proto::read::ReadType::DataSource(_)),
            ..
        }))
    );
    usize::from(own)
        + crate::streaming::relation_children(relation)
            .into_iter()
            .map(file_reads)
            .sum::<usize>()
}

/// UNION ALL of `branches` as a balanced tree, so planning recursion stays
/// logarithmic in the file count.
fn balanced_union(mut branches: Vec<proto::Relation>) -> Option<proto::Relation> {
    if branches.len() <= 1 {
        return branches.pop();
    }
    let right = branches.split_off(branches.len() / 2);
    Some(proto::Relation {
        common: None,
        rel_type: Some(RelType::SetOp(Box::new(proto::SetOperation {
            left_input: Some(Box::new(balanced_union(branches)?)),
            right_input: Some(Box::new(balanced_union(right)?)),
            set_op_type: proto::set_operation::SetOpType::Union as i32,
            is_all: Some(true),
            by_name: Some(false),
            allow_missing_columns: Some(false),
        }))),
    })
}

/// Spark's percent-encoded file URI path.
fn uri_path(path: &str) -> String {
    let mut encoded = String::with_capacity(path.len());
    for character in path.chars() {
        match character {
            ' ' => encoded.push_str("%20"),
            '%' => encoded.push_str("%25"),
            '#' => encoded.push_str("%23"),
            '?' => encoded.push_str("%3F"),
            other => encoded.push(other),
        }
    }
    encoded
}

/// The relation rewritten to read file by file, when it uses our
/// expressions over a local file read.
pub(crate) async fn rewrite(
    session: &ConnectSession,
    relation: &proto::Relation,
) -> Result<Option<proto::Relation>, ConnectError> {
    let mut probe = relation.clone();
    let Some((expressions, _)) = own_expressions(&mut probe) else {
        return Ok(None);
    };
    if expressions.into_iter().map(replace).sum::<usize>() == 0 {
        return Ok(None);
    }
    let mut rewritten = relation.clone();
    let Some(input) = input_mut(&mut rewritten).and_then(|input| input.as_deref_mut()) else {
        return Ok(None);
    };
    let Some(source) = file_read(input).map(|source| source.clone()) else {
        // `_metadata` aside, Spark refuses these over more than one file source.
        let file_function = [FILE, START, LENGTH]
            .iter()
            .any(|column| format!("{probe:?}").contains(&format!("\"{column}\"")));
        if file_function && file_reads(input) > 1 {
            return Err(ConnectError::UnsupportedPlan(
                "[MULTI_SOURCES_UNSUPPORTED_FOR_EXPRESSION] The expression \"input_file_name()\" does not support more than one source. SQLSTATE: 42K0E;".into(),
            ));
        }
        return Ok(None);
    };
    let read = proto::Relation {
        common: None,
        rel_type: Some(RelType::Read(proto::Read {
            is_streaming: false,
            read_type: Some(proto::read::ReadType::DataSource(source.clone())),
        })),
    };
    // Every file is read with the schema of the whole read.
    let schema = session.plan_relation(&read).await?.arrow_schema();
    let ddl = crate::schema_fields_to_ddl(schema.fields())?;
    let options = source
        .options
        .iter()
        .map(|(key, value)| (key.to_ascii_lowercase(), value.as_str()))
        .collect();
    let mut branches = Vec::new();
    let mut total_bytes = 0u64;
    for path in &source.paths {
        let files = crate::file_selection::list_files(path, &options)
            .map_err(ConnectError::UnsupportedPlan)?;
        let local = path.strip_prefix("file://").or_else(|| path.strip_prefix("file:")).unwrap_or(path);
        let base = std::path::Path::new(local).is_dir().then(|| local.to_owned());
        for file in files {
            let meta = std::fs::metadata(&file.path)
                .map_err(|error| ConnectError::UnsupportedPlan(format!("{}: {error}", file.path)))?;
            let absolute = std::path::absolute(&file.path)
                .map(|path| path.to_string_lossy().into_owned())
                .unwrap_or_else(|_| file.path.clone());
            let size = meta.len() as i64;
            total_bytes += meta.len();
            let modified = meta
                .modified()
                .ok()
                .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
                .map_or(0, |duration| duration.as_micros() as i64);
            let mut branch = input.clone();
            branch.common = None;
            let Some(read) = file_read(&mut branch) else {
                return Ok(None);
            };
            read.paths = vec![file.path.clone()];
            read.schema = Some(ddl.clone());
            if let Some(base) = &base {
                read.options.entry("basePath".into()).or_insert_with(|| base.clone());
            }
            let uri = uri_path(&absolute);
            let file_name = absolute.rsplit('/').next().unwrap_or_default().to_owned();
            let mut fields = Vec::new();
            for (name, value) in [
                ("file_path", literal(LiteralType::String(format!("file:{uri}")))),
                ("file_name", literal(LiteralType::String(file_name))),
                ("file_size", literal(LiteralType::Long(size))),
                ("file_block_start", literal(LiteralType::Long(0))),
                ("file_block_length", literal(LiteralType::Long(size))),
                ("file_modification_time", literal(LiteralType::Timestamp(modified))),
            ] {
                fields.push(literal(LiteralType::String(name.into())));
                fields.push(value);
            }
            let tag = |name: &str, expression: proto::Expression| proto::expression::Alias {
                expr: Some(Box::new(expression)),
                name: vec![name.into()],
                metadata: None,
            };
            let metadata = proto::Expression {
                common: None,
                expr_type: Some(ExprType::UnresolvedFunction(proto::expression::UnresolvedFunction {
                    function_name: "named_struct".into(),
                    arguments: fields,
                    ..Default::default()
                })),
            };
            branches.push(proto::Relation {
                common: None,
                rel_type: Some(RelType::WithColumns(Box::new(proto::WithColumns {
                    input: Some(Box::new(branch)),
                    aliases: vec![
                        tag(FILE, literal(LiteralType::String(format!("file://{uri}")))),
                        tag(START, literal(LiteralType::Long(0))),
                        tag(LENGTH, literal(LiteralType::Long(size))),
                        tag(METADATA, metadata),
                    ],
                }))),
            });
        }
    }
    // Per-file readers each keep their result in memory: hold the whole
    // read to the native reader's limit.
    let max_bytes: u64 = std::env::var("SPARK_RUST_NATIVE_CSV_MAX_BYTES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(2 * 1024 * 1024 * 1024);
    if total_bytes > max_bytes {
        return Err(ConnectError::UnsupportedPlan(format!(
            "input_file_name()/_metadata read more than {max_bytes} bytes of files; \
             raise SPARK_RUST_NATIVE_CSV_MAX_BYTES to allow it"
        )));
    }
    let Some(mut union) = balanced_union(branches) else {
        return Ok(None);
    };
    union.common = input.common.clone();
    *input = union;
    let (expressions, named) = own_expressions(&mut rewritten).expect("checked above");
    for expression in expressions {
        let name = named.then(|| output_name(expression)).flatten();
        if replace(expression) > 0 {
            if let Some(name) = name {
                let inner = std::mem::take(expression);
                expression.expr_type = Some(ExprType::Alias(Box::new(proto::expression::Alias {
                    expr: Some(Box::new(inner)),
                    name: vec![name],
                    metadata: None,
                })));
            }
        }
    }
    // `*`, Filter, Sort and withColumn keep the input columns: drop the tags.
    rewritten.common = None;
    Ok(Some(proto::Relation {
        common: relation.common.clone(),
        rel_type: Some(RelType::Drop(Box::new(proto::Drop {
            input: Some(Box::new(rewritten)),
            columns: Vec::new(),
            column_names: [FILE, START, LENGTH, METADATA].map(String::from).to_vec(),
        }))),
    }))
}

/// A streaming plan with our expressions replaced by the tag columns the
/// file source adds to each file's rows (`tag_file`), the tags dropped at
/// the root.
pub(crate) fn rewrite_streaming(relation: &proto::Relation) -> Option<proto::Relation> {
    fn walk(relation: &mut proto::Relation) -> usize {
        let mut count = 0;
        if let Some((expressions, named)) = own_expressions(relation) {
            for expression in expressions {
                let name = named.then(|| output_name(expression)).flatten();
                let replaced = replace(expression);
                if replaced > 0 {
                    count += replaced;
                    if let Some(name) = name {
                        let inner = std::mem::take(expression);
                        expression.expr_type = Some(ExprType::Alias(Box::new(proto::expression::Alias {
                            expr: Some(Box::new(inner)),
                            name: vec![name],
                            metadata: None,
                        })));
                    }
                }
            }
        }
        for child in children_mut(relation) {
            count += walk(child);
        }
        count
    }
    let mut rewritten = relation.clone();
    if walk(&mut rewritten) == 0 {
        return None;
    }
    Some(proto::Relation {
        common: None,
        rel_type: Some(RelType::Drop(Box::new(proto::Drop {
            input: Some(Box::new(rewritten)),
            columns: Vec::new(),
            column_names: [FILE, START, LENGTH, METADATA].map(String::from).to_vec(),
        }))),
    })
}

fn children_mut(relation: &mut proto::Relation) -> Vec<&mut proto::Relation> {
    let inputs: Vec<&mut Option<Box<proto::Relation>>> = match relation.rel_type.as_mut() {
        Some(RelType::Project(r)) => vec![&mut r.input],
        Some(RelType::Filter(r)) => vec![&mut r.input],
        Some(RelType::WithColumns(r)) => vec![&mut r.input],
        Some(RelType::WithColumnsRenamed(r)) => vec![&mut r.input],
        Some(RelType::Drop(r)) => vec![&mut r.input],
        Some(RelType::ToDf(r)) => vec![&mut r.input],
        Some(RelType::SubqueryAlias(r)) => vec![&mut r.input],
        Some(RelType::Hint(r)) => vec![&mut r.input],
        Some(RelType::Aggregate(r)) => vec![&mut r.input],
        Some(RelType::Sort(r)) => vec![&mut r.input],
        Some(RelType::Limit(r)) => vec![&mut r.input],
        Some(RelType::Deduplicate(r)) => vec![&mut r.input],
        Some(RelType::WithWatermark(r)) => vec![&mut r.input],
        _ => Vec::new(),
    };
    inputs.into_iter().filter_map(|input| input.as_deref_mut()).collect()
}

/// `query` (one file's rows) with the tag columns for `path`.
pub(crate) fn tag_file(
    query: engine_sql::NativeQuery,
    path: &std::path::Path,
) -> Result<engine_sql::NativeQuery, ConnectError> {
    use datafusion::prelude::lit;
    use datafusion::scalar::ScalarValue;
    let meta = std::fs::metadata(path)
        .map_err(|error| ConnectError::UnsupportedPlan(format!("{}: {error}", path.display())))?;
    let absolute = std::path::absolute(path)
        .map(|path| path.to_string_lossy().into_owned())
        .unwrap_or_else(|_| path.to_string_lossy().into_owned());
    let uri = uri_path(&absolute);
    let size = meta.len() as i64;
    let modified = meta
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |duration| duration.as_micros() as i64);
    let metadata = datafusion::functions::core::expr_fn::named_struct(vec![
        lit("file_path"),
        lit(format!("file:{uri}")),
        lit("file_name"),
        lit(absolute.rsplit('/').next().unwrap_or_default().to_owned()),
        lit("file_size"),
        lit(size),
        lit("file_block_start"),
        lit(0i64),
        lit("file_block_length"),
        lit(size),
        lit("file_modification_time"),
        lit(ScalarValue::TimestampMicrosecond(Some(modified), Some("UTC".into()))),
    ]);
    query
        .with_columns(vec![
            (FILE.into(), lit(format!("file://{uri}"))),
            (START.into(), lit(0i64)),
            (LENGTH.into(), lit(size)),
            (METADATA.into(), metadata),
        ])
        .map_err(ConnectError::Sql)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn function(name: &str) -> proto::Expression {
        proto::Expression {
            common: None,
            expr_type: Some(ExprType::UnresolvedFunction(proto::expression::UnresolvedFunction {
                function_name: name.into(),
                ..Default::default()
            })),
        }
    }

    #[test]
    fn replaces_file_functions_and_metadata_fields() {
        let mut upper = function("upper");
        if let Some(ExprType::UnresolvedFunction(f)) = upper.expr_type.as_mut() {
            f.arguments = vec![
                function("input_file_name"),
                proto::Expression { common: None, expr_type: Some(attribute("_metadata.file_name")) },
                function("current_date"),
            ];
        }
        assert_eq!(replace(&mut upper), 2);
        let text = format!("{upper:?}");
        assert!(text.contains(FILE) && text.contains(&format!("{METADATA}.file_name")));
        assert_eq!(uri_path("/a b/c#d"), "/a%20b/c%23d");
        let leaves = (0..5).map(|_| proto::Relation::default()).collect();
        let union = balanced_union(leaves).unwrap();
        assert!(matches!(union.rel_type, Some(RelType::SetOp(_))));
    }
}
