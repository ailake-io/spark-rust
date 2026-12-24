//! Spark's (`java.util.regex`) patterns on `fancy_regex`, with Spark's error
//! text for invalid patterns.

use datafusion::common::{DataFusionError, Result};
use fancy_regex::Regex;

/// Compiles `pattern` the way Spark's `function` does, failing with
/// Spark's INVALID_PARAMETER_VALUE.PATTERN error.
pub(crate) fn compile(function: &str, pattern: &str) -> Result<Regex> {
    Regex::new(&java_pattern(pattern)).map_err(|_| {
        // Spark quotes the pattern as a SQL string literal.
        let quoted = pattern.replace('\\', "\\\\").replace('\'', "\\'");
        DataFusionError::Execution(format!(
            "[INVALID_PARAMETER_VALUE.PATTERN] The value of parameter(s) `regexp` in `{function}` is invalid: '{quoted}'. SQLSTATE: 22023"
        ))
    })
}

/// Spark's `checkGroupIndex`, run once the pattern matched: `index` must be
/// within `0..=groups`.
pub(crate) fn group_index(function: &str, regex: &Regex, index: i64) -> Result<usize> {
    let groups = regex.captures_len() - 1;
    usize::try_from(index)
        .ok()
        .filter(|index| *index <= groups)
        .ok_or_else(|| {
            DataFusionError::Execution(format!(
                "[INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX] The value of parameter(s) `idx` in `{function}` is invalid: Expects group index between 0 and {groups}, but got {index}. SQLSTATE: 22023"
            ))
        })
}

/// Java's horizontal whitespace, `\h`.
const HORIZONTAL_SPACE: &str = "\\t \\x{A0}\\x{1680}\\x{180E}\\x{2000}-\\x{200A}\\x{202F}\\x{205F}\\x{3000}";

/// Rewrites the Java-only syntax `fancy_regex` lacks: `\Q...\E` quoting,
/// `\h`/`\H` and `\Z`. Everything else passes through unchanged.
pub(crate) fn java_pattern(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len());
    let mut chars = pattern.chars().peekable();
    let mut class_depth = 0_usize;
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => match chars.next() {
                Some('Q') => {
                    // Literal text up to `\E` (or the end).
                    while let Some(literal) = chars.next() {
                        if literal == '\\' && chars.peek() == Some(&'E') {
                            chars.next();
                            break;
                        }
                        if "\\.+*?()|[]{}^$#&-~".contains(literal) {
                            out.push('\\');
                        }
                        out.push(literal);
                    }
                }
                Some('h') if class_depth > 0 => out.push_str(HORIZONTAL_SPACE),
                Some('h') => out.push_str(&format!("[{HORIZONTAL_SPACE}]")),
                Some('H') if class_depth == 0 => out.push_str(&format!("[^{HORIZONTAL_SPACE}]")),
                Some('Z') if class_depth == 0 => out.push_str("(?=\\n?\\z)"),
                Some(escaped) => {
                    out.push('\\');
                    out.push(escaped);
                }
                None => out.push('\\'),
            },
            '[' => {
                class_depth += 1;
                out.push(ch);
            }
            ']' if class_depth > 0 => {
                class_depth -= 1;
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{compile, java_pattern};

    #[test]
    fn java_only_syntax() {
        let replace = |pattern: &str, input: &str| {
            compile("regexp_replace", pattern)
                .unwrap()
                .replace_all(input, "_")
                .into_owned()
        };
        assert_eq!(replace("\\Q.(\\E", "a.(b"), "a_b");
        assert_eq!(replace("\\Q(", "a(b"), "a_b");
        assert_eq!(replace("[\\h]", "a b\tc"), "a_b_c");
        assert_eq!(replace("\\H", "a b"), "_ _");
        assert_eq!(replace("b\\Z", "ab\n"), "a_\n");
        assert_eq!(java_pattern("a\\.b[\\]x]"), "a\\.b[\\]x]");
    }

    #[test]
    fn spark_pattern_error() {
        let error = compile("regexp_extract", "it's(").unwrap_err().to_string();
        assert!(
            error.contains(
                "`regexp` in `regexp_extract` is invalid: 'it\\'s('. SQLSTATE: 22023"
            ),
            "{error}"
        );
    }
}
