//! Spark's error classes for DataFusion planning errors that carry none:
//! GROUP BY/ORDER BY positions, set-operation widths, argument counts and
//! nested aggregates.

use datafusion::common::Diagnostic;

fn between<'a>(text: &'a str, start: &str, end: &str) -> Option<&'a str> {
    let rest = &text[text.find(start)? + start.len()..];
    Some(&rest[..rest.find(end)?])
}

/// Spark's message for the DataFusion error `text`, when it is one of these;
/// `diagnostic` is the error's (spans and notes of SQL planning errors).
pub(crate) fn spark_planning_error(text: &str, diagnostic: Option<&Diagnostic>) -> Option<String> {
    // Arrow kernels wrap the Spark errors raised inside them.
    if let Some(at) = text.find("Compute error: [") {
        return Some(text[at + "Compute error: ".len()..].to_owned());
    }
    let digits = |text: &str| -> String {
        text.chars()
            .take_while(|c| c.is_ascii_digit() || *c == '-')
            .collect()
    };
    if let Some(index) = between(
        text,
        "Cannot find column with position ",
        " in SELECT clause",
    ) {
        let size = digits(text.split_once("Valid columns: 1 to ")?.1);
        return Some(format!(
            "[GROUP_BY_POS_OUT_OF_RANGE] GROUP BY position {index} is not in select list (valid range is [1, {size}]). SQLSTATE: 42805"
        ));
    }
    if let Some(index) = between(
        text,
        "Order by column out of bounds, specified: ",
        ", max: ",
    ) {
        let size = digits(text.split_once(", max: ")?.1);
        return Some(format!(
            "[ORDER_BY_POS_OUT_OF_RANGE] ORDER BY position {index} is not in select list (valid range is [1, {size}]). SQLSTATE: 42805"
        ));
    }
    // SQL plans note `this side has N fields` per input; DataFrame plans say
    // `left has N columns whereas right has M columns`.
    if let Some(head) = between(text, "", " queries have different number of columns") {
        let operator = head.rsplit(' ').next().unwrap_or(head);
        let widths: Vec<String> = match diagnostic {
            Some(diagnostic) => diagnostic
                .notes
                .iter()
                .filter_map(|note| {
                    let width = note.message.strip_prefix("this side has ")?;
                    width.strip_suffix(" fields").map(str::to_owned)
                })
                .collect(),
            None => vec![
                between(text, "left has ", " columns")?.to_owned(),
                between(text, "right has ", " columns")?.to_owned(),
            ],
        };
        let [first, second] = widths.as_slice() else {
            return None;
        };
        // Spark points at the set operation in SQL; DataFrame errors end with `;`.
        let place = match diagnostic.and_then(|diagnostic| diagnostic.span) {
            Some(span) if span.start.line > 0 => format!(
                "; line {} pos {};",
                span.start.line,
                span.start.column.saturating_sub(1)
            ),
            _ => ";".to_owned(),
        };
        return Some(format!(
            "[NUM_COLUMNS_MISMATCH] {operator} can only be performed on inputs with the same number of columns, but the first input has {first} columns and the second input has {second} columns. SQLSTATE: 42826{place}"
        ));
    }
    // `Function 'abs' expects 1 arguments but received 2`, often inside a
    // coercion error naming the function first.
    if let Some((head, tail)) = text.split_once(" arguments but received ") {
        let (head, expected) = head.rsplit_once("' expects ")?;
        let (_, name) = head.rsplit_once("Function '")?;
        let actual = digits(tail);
        if expected.parse::<usize>().is_ok() && !actual.is_empty() {
            return Some(format!(
                "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{name}` requires {expected} parameters but the actual number is {actual}. Please, refer to 'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix. SQLSTATE: 42605"
            ));
        }
    }
    // `sqrt('a', 1)`: a fixed-width signature given another argument count.
    if let Some(name) = between(text, "Failed to coerce arguments to satisfy a call to '", "' function") {
        let types = between(text, "' function: coercion from ", " to the signature ")?;
        let expected = between(text, " to the signature Uniform(", ",")?;
        let mut depth = 0_i32;
        let mut actual = usize::from(!types.is_empty());
        for c in types.chars() {
            match c {
                '(' | '<' | '[' => depth += 1,
                ')' | '>' | ']' => depth -= 1,
                ',' if depth == 0 => actual += 1,
                _ => {}
            }
        }
        if expected.parse::<usize>().ok()? != actual {
            return Some(format!(
                "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{name}` requires {expected} parameters but the actual number is {actual}. Please, refer to 'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix. SQLSTATE: 42605"
            ));
        }
    }
    if text.contains("Aggregate function calls cannot be nested") {
        return Some("[NESTED_AGGREGATE_FUNCTION] It is not allowed to use an aggregate function in the argument of another aggregate function. Please use the inner aggregate function in a sub-query. SQLSTATE: 42607".to_owned());
    }
    None
}

#[cfg(test)]
mod tests {
    use super::spark_planning_error;

    #[test]
    fn planning_errors_become_spark_classes() {
        let spark = |text: &str| spark_planning_error(text, None).unwrap();
        assert_eq!(
            spark("Cannot find column with position 3 in SELECT clause. Valid columns: 1 to 2"),
            "[GROUP_BY_POS_OUT_OF_RANGE] GROUP BY position 3 is not in select list (valid range is [1, 2]). SQLSTATE: 42805"
        );
        assert_eq!(
            spark("Order by column out of bounds, specified: 2, max: 1"),
            "[ORDER_BY_POS_OUT_OF_RANGE] ORDER BY position 2 is not in select list (valid range is [1, 1]). SQLSTATE: 42805"
        );
        assert_eq!(
            spark(
                "UNION queries have different number of columns: left has 1 columns whereas right has 2 columns"
            ),
            "[NUM_COLUMNS_MISMATCH] UNION can only be performed on inputs with the same number of columns, but the first input has 1 columns and the second input has 2 columns. SQLSTATE: 42826;"
        );
        assert!(spark("Execution error: Function 'abs' user-defined coercion failed with: Error during planning: Function 'abs' expects 1 arguments but received 2. No function matches")
            .starts_with("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `abs` requires 1 parameters but the actual number is 2."));
        assert!(spark("Error during planning: Failed to coerce arguments to satisfy a call to 'sqrt' function: coercion from Float64, Float64 to the signature Uniform(1, [Float64, Float32]) failed.")
            .starts_with("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `sqrt` requires 1 parameters but the actual number is 2."));
        assert_eq!(
            spark("Arrow error: Compute error: [ARITHMETIC_OVERFLOW] overflow. SQLSTATE: 22003"),
            "[ARITHMETIC_OVERFLOW] overflow. SQLSTATE: 22003"
        );
    }
}
