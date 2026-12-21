//! `spark.sql.parser.escapedStringLiterals=true`: string literals keep their
//! text verbatim. Re-quotes them in the default (backslash-escaped) form.

/// The query with each unprefixed `'…'`/`"…"` literal re-escaped so the
/// default parser reads back its verbatim text.
pub(crate) fn verbatim_string_literals(sql: &str) -> String {
    let chars: Vec<char> = sql.chars().collect();
    let mut out = String::with_capacity(sql.len() + 8);
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        let prefixed = i > 0 && (chars[i - 1].is_alphanumeric() || chars[i - 1] == '_');
        match c {
            '-' if chars.get(i + 1) == Some(&'-') => {
                while i < chars.len() && chars[i] != '\n' {
                    out.push(chars[i]);
                    i += 1;
                }
                continue;
            }
            '`' => {
                out.push(c);
                i += 1;
                while i < chars.len() {
                    out.push(chars[i]);
                    i += 1;
                    if chars[i - 1] == '`' {
                        break;
                    }
                }
                continue;
            }
            '\'' | '"' if !prefixed => {
                // Spark's lexer: `\x` and a doubled quote stay inside.
                let mut text = String::new();
                let mut j = i + 1;
                let mut closed = false;
                while j < chars.len() {
                    match chars[j] {
                        '\\' if j + 1 < chars.len() => {
                            text.push('\\');
                            text.push(chars[j + 1]);
                            j += 2;
                        }
                        q if q == c && chars.get(j + 1) == Some(&c) => {
                            text.push(c);
                            text.push(c);
                            j += 2;
                        }
                        q if q == c => {
                            closed = true;
                            break;
                        }
                        other => {
                            text.push(other);
                            j += 1;
                        }
                    }
                }
                if !closed {
                    out.extend(&chars[i..]);
                    break;
                }
                out.push('\'');
                for ch in text.chars() {
                    match ch {
                        '\\' => out.push_str("\\\\"),
                        '\'' => out.push_str("\\'"),
                        other => out.push(other),
                    }
                }
                out.push('\'');
                i = j + 1;
                continue;
            }
            _ => out.push(c),
        }
        i += 1;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::verbatim_string_literals;

    #[test]
    fn keeps_backslashes_and_quotes_verbatim() {
        assert_eq!(
            verbatim_string_literals(r"select '\%a\\b', 'it''s', '\'', X'0A', `a'b`"),
            r"select '\\%a\\\\b', 'it\'\'s', '\\\'', X'0A', `a'b`"
        );
    }
}
