//! Spark's `IDENTIFIER('name')` clause: a constant string standing for a
//! (possibly qualified) identifier in table, column, function and DDL names.
//! The string is parsed as a multipart name and emitted with every part
//! backtick-quoted (backticks doubled), so its text never reaches the SQL as
//! unquoted syntax.

/// Parses `a.b`, `` `a.b`.c `` into parts; `None` when malformed.
fn name_parts(text: &str) -> Option<Vec<String>> {
    let mut parts = Vec::new();
    let mut chars = text.trim().chars().peekable();
    loop {
        let mut part = String::new();
        if chars.peek() == Some(&'`') {
            chars.next();
            loop {
                match chars.next()? {
                    '`' if chars.peek() == Some(&'`') => {
                        chars.next();
                        part.push('`');
                    }
                    '`' => break,
                    c => part.push(c),
                }
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c == '.' {
                    break;
                }
                if c == '`' {
                    return None;
                }
                part.push(c);
                chars.next();
            }
            part = part.trim().to_string();
        }
        if part.is_empty() {
            return None;
        }
        parts.push(part);
        match chars.next() {
            None => return Some(parts),
            Some('.') => continue,
            Some(_) => return None,
        }
    }
}

fn quoted(parts: &[String]) -> String {
    parts
        .iter()
        .map(|part| format!("`{}`", part.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(".")
}

/// Reads a SQL string literal starting at `start` (a quote); returns its
/// value and the index after it.
fn string_literal(chars: &[char], start: usize) -> Option<(String, usize)> {
    let quote = chars[start];
    let mut value = String::new();
    let mut i = start + 1;
    while i < chars.len() {
        let c = chars[i];
        if c == '\\' && i + 1 < chars.len() {
            value.push(chars[i + 1]);
            i += 2;
            continue;
        }
        if c == quote {
            if chars.get(i + 1) == Some(&quote) {
                value.push(quote);
                i += 2;
                continue;
            }
            return Some((value, i + 1));
        }
        value.push(c);
        i += 1;
    }
    None
}

pub fn rewrite_identifier_clauses(sql: &str) -> Option<String> {
    if !sql.to_ascii_lowercase().contains("identifier") {
        return None;
    }
    let chars: Vec<char> = sql.chars().collect();
    let mut out = String::with_capacity(sql.len());
    let mut changed = false;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        // Skip literals, quoted identifiers and comments verbatim.
        if c == '\'' || c == '"' || c == '`' {
            let end = match string_literal(&chars, i) {
                Some((_, end)) => end,
                None => chars.len(),
            };
            out.extend(&chars[i..end]);
            i = end;
            continue;
        }
        if c == '-' && chars.get(i + 1) == Some(&'-') {
            let end = chars[i..].iter().position(|&c| c == '\n').map_or(chars.len(), |p| i + p);
            out.extend(&chars[i..end]);
            i = end;
            continue;
        }
        if c == '/' && chars.get(i + 1) == Some(&'*') {
            let end = (i + 2..chars.len().saturating_sub(1))
                .find(|&j| chars[j] == '*' && chars[j + 1] == '/')
                .map_or(chars.len(), |j| j + 2);
            out.extend(&chars[i..end]);
            i = end;
            continue;
        }
        let word_start = i == 0 || !(chars[i - 1].is_alphanumeric() || chars[i - 1] == '_');
        if word_start
            && chars.len() >= i + 10
            && chars[i..i + 10].iter().collect::<String>().eq_ignore_ascii_case("identifier")
            && chars.get(i + 10).is_none_or(|c| !(c.is_alphanumeric() || *c == '_'))
        {
            let mut j = i + 10;
            while chars.get(j).is_some_and(|c| c.is_whitespace()) {
                j += 1;
            }
            if chars.get(j) == Some(&'(') {
                j += 1;
                while chars.get(j).is_some_and(|c| c.is_whitespace()) {
                    j += 1;
                }
                if matches!(chars.get(j), Some('\'') | Some('"')) {
                    if let Some((value, mut k)) = string_literal(&chars, j) {
                        while chars.get(k).is_some_and(|c| c.is_whitespace()) {
                            k += 1;
                        }
                        if chars.get(k) == Some(&')') {
                            if let Some(parts) = name_parts(&value) {
                                out.push_str(&quoted(&parts));
                                changed = true;
                                i = k + 1;
                                continue;
                            }
                        }
                    }
                }
            }
        }
        out.push(c);
        i += 1;
    }
    changed.then_some(out)
}

#[cfg(test)]
mod tests {
    use super::rewrite_identifier_clauses as r;

    #[test]
    fn rewrites_identifier_clauses() {
        assert_eq!(r("select * from identifier('t')").as_deref(), Some("select * from `t`"));
        assert_eq!(
            r("SELECT IDENTIFIER('k') FROM IDENTIFIER( 'db.t' )").as_deref(),
            Some("SELECT `k` FROM `db`.`t`")
        );
        assert_eq!(
            r("create table identifier('`a.b`.c') (x int)").as_deref(),
            Some("create table `a.b`.`c` (x int)")
        );
        assert_eq!(r("select identifier('`x``y`')").as_deref(), Some("select `x``y`"));
        assert_eq!(r("select identifier('x`y')"), None);
        assert_eq!(r("select 'identifier(''t'')'"), None);
        assert_eq!(r("select myidentifier('t')"), None);
        assert_eq!(r("select identifier(col)"), None);
        assert_eq!(r("select identifier('a..b')"), None);
    }
}
