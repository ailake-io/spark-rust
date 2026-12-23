//! Spark string literal escapes, applied once to the SQL text before any
//! parsing. Spark (`spark.sql.parser.escapedStringLiterals=false`) unescapes
//! `\n`, `\t`, `\uXXXX`, `\UXXXXXXXX`, three-digit octal and `\<char>` in
//! quoted strings, and keeps `r'...'`/`R"..."` raw. The engine's parser does
//! no backslash processing and re-parses rewritten SQL several times, so each
//! literal is rewritten here to its final value with only doubled quotes,
//! which every later round trip preserves.

/// Mirrors `SparkParserUtils.unescapeSQLString` for a literal's body.
fn unescape(body: &str, quote: char) -> String {
    let chars = body.chars().collect::<Vec<_>>();
    let mut out: Vec<u16> = Vec::with_capacity(body.len());
    let push = |out: &mut Vec<u16>, c: char| {
        let mut buffer = [0u16; 2];
        out.extend_from_slice(c.encode_utf16(&mut buffer));
    };
    let hex = |start: usize, len: usize| -> Option<u32> {
        let digits = chars.get(start..start + len)?;
        digits
            .iter()
            .all(char::is_ascii_hexdigit)
            .then(|| u32::from_str_radix(&digits.iter().collect::<String>(), 16).ok())
            .flatten()
    };
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == quote && chars.get(i + 1) == Some(&quote) {
            push(&mut out, quote);
            i += 2;
        } else if c != '\\' || i + 1 == chars.len() {
            push(&mut out, c);
            i += 1;
        } else {
            i += 1;
            let next = chars[i];
            if next == 'u' {
                if let Some(code) = hex(i + 1, 4) {
                    out.push(code as u16);
                    i += 5;
                    continue;
                }
            }
            if next == 'U' {
                if let Some(code) = hex(i + 1, 8) {
                    if code < 0x10000 {
                        out.push(code as u16);
                    } else {
                        out.push(((code - 0x10000) / 0x400 + 0xd800) as u16);
                        out.push(((code - 0x10000) % 0x400 + 0xdc00) as u16);
                    }
                    i += 9;
                    continue;
                }
            }
            if let Some(&[a, b, c]) = chars.get(i..i + 3) {
                if matches!(a, '0' | '1') && ('0'..='7').contains(&b) && ('0'..='7').contains(&c) {
                    let digit = |d: char| d as u16 - u16::from(b'0');
                    out.push(digit(a) * 64 + digit(b) * 8 + digit(c));
                    i += 3;
                    continue;
                }
            }
            match next {
                '0' => push(&mut out, '\u{0}'),
                'b' => push(&mut out, '\u{8}'),
                'n' => push(&mut out, '\n'),
                'r' => push(&mut out, '\r'),
                't' => push(&mut out, '\t'),
                'Z' => push(&mut out, '\u{1a}'),
                '%' | '_' => {
                    push(&mut out, '\\');
                    push(&mut out, next);
                }
                other => push(&mut out, other),
            }
            i += 1;
        }
    }
    String::from_utf16_lossy(&out)
}

fn quoted(value: &str, quote: char) -> String {
    let doubled = format!("{quote}{quote}");
    format!("{quote}{}{quote}", value.replace(quote, &doubled))
}

/// Returns the SQL with every Spark string literal normalized, or `None` when
/// nothing needs to change.
pub(crate) fn normalize_string_literals(sql: &str) -> Option<String> {
    if !sql.contains('\\') && !sql.contains(['r', 'R']) {
        return None;
    }
    let chars = sql.chars().collect::<Vec<_>>();
    let mut out = String::with_capacity(sql.len());
    let mut changed = false;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        // Comments and backquoted identifiers are copied verbatim.
        if c == '-' && chars.get(i + 1) == Some(&'-') {
            let end = chars[i..]
                .iter()
                .position(|&c| c == '\n')
                .map_or(chars.len(), |p| i + p);
            out.extend(&chars[i..end]);
            i = end;
            continue;
        }
        if c == '/' && chars.get(i + 1) == Some(&'*') {
            let mut depth = 0;
            let start = i;
            while i < chars.len() {
                if chars[i] == '/' && chars.get(i + 1) == Some(&'*') {
                    depth += 1;
                    i += 2;
                } else if chars[i] == '*' && chars.get(i + 1) == Some(&'/') {
                    depth -= 1;
                    i += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            out.extend(&chars[start..i]);
            continue;
        }
        if c == '`' {
            let end = chars[i + 1..]
                .iter()
                .position(|&c| c == '`')
                .map_or(chars.len(), |p| i + 2 + p);
            out.extend(&chars[i..end]);
            i = end;
            continue;
        }
        // Raw string: R'...' / r"..." with no escapes, not part of a word.
        let word_before = i > 0 && (chars[i - 1].is_alphanumeric() || chars[i - 1] == '_');
        if matches!(c, 'r' | 'R') && !word_before && matches!(chars.get(i + 1), Some('\'' | '"')) {
            let quote = chars[i + 1];
            if let Some(offset) = chars[i + 2..].iter().position(|&c| c == quote) {
                let body = chars[i + 2..i + 2 + offset].iter().collect::<String>();
                out.push_str(&quoted(&body, quote));
                i += 3 + offset;
                changed = true;
                continue;
            }
        }
        if c == '\'' || c == '"' {
            let quote = c;
            let mut j = i + 1;
            while j < chars.len() {
                if chars[j] == '\\' {
                    j += 2;
                } else if chars[j] == quote {
                    if chars.get(j + 1) == Some(&quote) {
                        j += 2;
                    } else {
                        break;
                    }
                } else {
                    j += 1;
                }
            }
            if j >= chars.len() {
                // Unterminated: leave it for the parser to report.
                out.extend(&chars[i..]);
                break;
            }
            let body = chars[i + 1..j].iter().collect::<String>();
            if body.contains('\\') {
                out.push_str(&quoted(&unescape(&body, quote), quote));
                changed = true;
            } else {
                out.extend(&chars[i..=j]);
            }
            i = j + 1;
            continue;
        }
        out.push(c);
        i += 1;
    }
    changed.then_some(out)
}

#[cfg(test)]
mod tests {
    use super::normalize_string_literals as n;

    #[test]
    fn values_survive_printing_the_ast_again() {
        // Values with a backslash before a quote, or two quotes in a row,
        // printed from the AST and parsed again (vendored sqlparser patch).
        for sql in [r"SELECT '\\'''", r"SELECT 'a''''b'", r"SELECT 'x\\'", r"SELECT `a``b` FROM t"] {
            let normalized = n(sql).unwrap_or_else(|| sql.to_owned());
            let parse = |text: &str| {
                sqlparser::parser::Parser::parse_sql(&crate::spark_dialect::SparkDialect, text).unwrap()
            };
            let first = parse(&normalized);
            let again = parse(&first[0].to_string());
            assert_eq!(first, again, "{sql}");
        }
    }

    #[test]
    fn escapes_follow_spark() {
        assert_eq!(n(r"SELECT '\d'").as_deref(), Some("SELECT 'd'"));
        assert_eq!(n(r"SELECT 'a\nb'").as_deref(), Some("SELECT 'a\nb'"));
        assert_eq!(n(r"SELECT '\\'").as_deref(), Some(r"SELECT '\'"));
        assert_eq!(n(r"SELECT '\''").as_deref(), Some("SELECT ''''"));
        assert_eq!(n(r#"SELECT "x\"y""#).as_deref(), Some(r#"SELECT "x""y""#));
        assert_eq!(n(r"SELECT 'A\101'").as_deref(), Some("SELECT 'AA'"));
        assert_eq!(n(r"SELECT '\U0001F600'").as_deref(), Some("SELECT '😀'"));
        assert_eq!(n(r"SELECT 'a\%b\_'").as_deref(), Some(r"SELECT 'a\%b\_'"));
        assert_eq!(
            n(r"SELECT r'(\d+)', R'\n'").as_deref(),
            Some(r"SELECT '(\d+)', '\n'")
        );
    }

    #[test]
    fn leaves_other_text_alone() {
        assert_eq!(n("SELECT 'plain', \"x\""), None);
        assert_eq!(n("SELECT `a\\b`, x FROM t -- it's\n"), None);
        assert_eq!(n("SELECT /* r'x' */ 1"), None);
        assert_eq!(n("SELECT bar'x'"), None);
        assert_eq!(n("SELECT 'it''s'"), None);
    }
}
