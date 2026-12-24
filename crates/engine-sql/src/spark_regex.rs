//! Spark's (`java.util.regex`) patterns on `fancy_regex`, with Spark's error
//! text for invalid patterns.

use datafusion::common::{DataFusionError, Result};
use fancy_regex::{Captures, Regex};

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
/// Java's vertical whitespace, `\v`.
const VERTICAL_SPACE: &str = "\\n\\v\\f\\r\\x{85}\\x{2028}\\x{2029}";
/// Java's (ASCII) `\w`, `\d` and `\s`.
const WORD: &str = "0-9A-Za-z_";
const DIGIT: &str = "0-9";
const SPACE: &str = "\\t\\n\\v\\f\\r ";
/// Java's ASCII word boundary (`\w` is ASCII unless UNICODE_CHARACTER_CLASS).
const WORD_BOUNDARY: &str =
    "(?:(?<=[0-9A-Za-z_])(?![0-9A-Za-z_])|(?<![0-9A-Za-z_])(?=[0-9A-Za-z_]))";
const NOT_WORD_BOUNDARY: &str =
    "(?:(?<=[0-9A-Za-z_])(?=[0-9A-Za-z_])|(?<![0-9A-Za-z_])(?![0-9A-Za-z_]))";

/// Java's `\p{..}` names whose meaning differs from `fancy_regex`'s: the
/// POSIX classes (US-ASCII only) and the `java*` ones, as class bodies.
fn property_class(name: &str, unicode_class: bool) -> Option<&'static str> {
    let posix = match name {
        "Lower" => "a-z",
        "Upper" => "A-Z",
        "ASCII" => "\\x00-\\x7F",
        "Alpha" => "a-zA-Z",
        "Digit" => "0-9",
        "Alnum" => "0-9a-zA-Z",
        "Punct" => "!-/:-@\\[-`\\{-~",
        "Graph" => "!-~",
        "Print" => " -~",
        "Blank" => " \\t",
        "Cntrl" => "\\x00-\\x1F\\x7F",
        "XDigit" => "0-9a-fA-F",
        "Space" => SPACE,
        _ => "",
    };
    if !posix.is_empty() {
        // ponytail: under (?U) the POSIX names fall back to fancy_regex's
        // Unicode reading of them.
        return (!unicode_class).then_some(posix);
    }
    Some(match name {
        "javaLowerCase" => "\\p{Lowercase}",
        "javaUpperCase" => "\\p{Uppercase}",
        "javaAlphabetic" => "\\p{Alphabetic}",
        "javaDigit" => "\\p{Nd}",
        "javaLetter" => "\\p{L}",
        "javaLetterOrDigit" => "\\p{L}\\p{Nd}",
        "javaSpaceChar" => "\\p{Z}",
        "javaWhitespace" => {
            "\\t-\\r\\x1C-\\x20\\x{1680}\\x{2000}-\\x{2006}\\x{2008}-\\x{200A}\\x{2028}\\x{2029}\\x{205F}\\x{3000}"
        }
        _ => return None,
    })
}

/// The embedded flags that change how `java_pattern` rewrites.
#[derive(Clone, Copy, Default)]
struct Flags {
    case_insensitive: bool,
    unicode_case: bool,
    multiline: bool,
    dotall: bool,
    unix_lines: bool,
    unicode_class: bool,
    comments: bool,
}

impl Flags {
    /// Applies the letters of `(?on-off)`; `None` for a letter Java lacks.
    fn apply(mut self, letters: &str) -> Option<Self> {
        let mut on = true;
        for letter in letters.chars() {
            match letter {
                '-' if on => on = false,
                'i' => self.case_insensitive = on,
                'u' => self.unicode_case = on,
                'm' => self.multiline = on,
                's' => self.dotall = on,
                'd' => self.unix_lines = on,
                'U' => self.unicode_class = on,
                'x' => self.comments = on,
                _ => return None,
            }
        }
        Some(self)
    }

    /// Java's `$` (and, without MULTILINE, `\Z`): the end of input or a line
    /// terminator before it (never between `\r` and `\n`).
    fn dollar(self, multiline: bool) -> &'static str {
        match (multiline, self.unix_lines) {
            (false, false) => {
                "(?:\\z|(?=[\\r\\x{85}\\x{2028}\\x{2029}]\\z)|(?=\\r\\n\\z)|(?<!\\r)(?=\\n\\z))"
            }
            (false, true) => "(?=\\n?\\z)",
            (true, false) => "(?:\\z|(?=[\\r\\x{85}\\x{2028}\\x{2029}])|(?<!\\r)(?=\\n))",
            (true, true) => "(?=\\n|\\z)",
        }
    }

    /// Java's MULTILINE `^`: the start or after a line terminator, but not
    /// at the end of input.
    fn multiline_caret(self) -> &'static str {
        if self.unix_lines {
            "(?!\\z)(?:\\A|(?<=\\n))"
        } else {
            "(?!\\z)(?:\\A|(?<=[\\n\\x{85}\\x{2028}\\x{2029}])|(?<=\\r)(?!\\n))"
        }
    }
}

/// Rewrites a `java.util.regex` pattern into `fancy_regex` syntax where the
/// two differ: `\Q...\E` quoting; Java's line terminators for `.`, `$`, `^`
/// and `\Z`; ASCII `\d`, `\w`, `\s`, `\b` and POSIX `\p{..}` classes (unless
/// `(?U)`); `\h`, `\v`, `\R`, `\X`, octal `\0nn` and `\cX` escapes; `(?d)`
/// and `(?U)` flags; ASCII-only `(?i)` (unless `(?u)`) for literals; and a
/// literal `[:` in classes.
pub(crate) fn java_pattern(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len());
    let mut chars = pattern.chars().peekable();
    let mut class_depth = 0_usize;
    let mut flags = Flags::default();
    // Flags to restore at each open group's `)`.
    let mut groups: Vec<Flags> = Vec::new();
    while let Some(ch) = chars.next() {
        let in_class = class_depth > 0;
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
                Some(escape @ ('d' | 'w' | 's' | 'D' | 'W' | 'S')) if !flags.unicode_class => {
                    let body = match escape.to_ascii_lowercase() {
                        'd' => DIGIT,
                        'w' => WORD,
                        _ => SPACE,
                    };
                    push_class(&mut out, body, escape.is_ascii_uppercase(), in_class);
                }
                Some('b') if !in_class && !flags.unicode_class => out.push_str(WORD_BOUNDARY),
                Some('B') if !in_class && !flags.unicode_class => {
                    out.push_str(NOT_WORD_BOUNDARY)
                }
                Some('h') => push_class(&mut out, HORIZONTAL_SPACE, false, in_class),
                Some('H') => push_class(&mut out, HORIZONTAL_SPACE, true, in_class),
                Some('v') => push_class(&mut out, VERTICAL_SPACE, false, in_class),
                Some('V') => push_class(&mut out, VERTICAL_SPACE, true, in_class),
                Some('Z') if !in_class => out.push_str(flags.dollar(false)),
                Some('R') if !in_class => {
                    out.push_str("(?:\\r\\n|[\\n\\v\\f\\r\\x{85}\\x{2028}\\x{2029}])")
                }
                // ponytail: a base character and its marks, not Java's full
                // extended grapheme cluster (emoji ZWJ sequences, Hangul).
                Some('X') if !in_class => out.push_str("(?:\\r\\n|\\P{M}\\p{M}*)"),
                Some(property @ ('p' | 'P')) if chars.peek() == Some(&'{') => {
                    let name: String = chars.clone().skip(1).take_while(|c| *c != '}').collect();
                    match property_class(&name, flags.unicode_class) {
                        Some(body) if chars.clone().nth(name.chars().count() + 1) == Some('}') => {
                            chars.nth(name.chars().count() + 1);
                            push_class(&mut out, body, property == 'P', in_class);
                        }
                        _ => {
                            out.push('\\');
                            out.push(property);
                        }
                    }
                }
                // Java's octal `\0n`, `\0nn` and `\0mnn` (m <= 3).
                Some('0') if chars.peek().is_some_and(|c| c.is_digit(8)) => {
                    let mut digits: Vec<u32> = Vec::new();
                    while let Some(digit) = chars.peek().and_then(|c| c.to_digit(8)) {
                        if digits.len() == 3 || (digits.len() == 2 && digits[0] > 3) {
                            break;
                        }
                        digits.push(digit);
                        chars.next();
                    }
                    let code = digits.iter().fold(0, |code, digit| code * 8 + digit);
                    out.push_str(&format!("\\x{{{code:X}}}"));
                }
                // Java's control character `\cX`.
                Some('c') if chars.peek().is_some_and(char::is_ascii) => {
                    let control = chars.next().map_or(0, |c| c as u32 ^ 0x40);
                    out.push_str(&format!("\\x{{{control:X}}}"));
                }
                Some(escaped) => {
                    out.push('\\');
                    out.push(escaped);
                }
                None => out.push('\\'),
            },
            '[' => {
                class_depth += 1;
                out.push(ch);
                if chars.peek() == Some(&'^') {
                    out.push('^');
                    chars.next();
                }
                match chars.peek() {
                    // A leading `]` is literal (only when opening a class).
                    Some(']') if !in_class => {
                        out.push_str("\\]");
                        chars.next();
                    }
                    // Java has no POSIX `[:alpha:]` classes: `:` is literal
                    // (a `:-:` range, as fancy_regex unescapes `\:`).
                    Some(':') => {
                        out.push_str(":-:");
                        chars.next();
                    }
                    _ => {}
                }
            }
            ']' if in_class => {
                class_depth -= 1;
                out.push(ch);
            }
            _ if in_class => out.push(ch),
            '#' if flags.comments => {
                // A comment to the end of the line, copied as is.
                out.push(ch);
                while let Some(comment) = chars.next_if(|c| *c != '\n') {
                    out.push(comment);
                }
            }
            '(' => {
                groups.push(flags);
                out.push(ch);
                if chars.peek() != Some(&'?') {
                    continue;
                }
                let letters: String = chars
                    .clone()
                    .skip(1)
                    .take_while(|c| "idmsuxU-".contains(*c))
                    .collect();
                let after = chars.clone().nth(letters.len() + 1);
                let Some(changed) = flags.apply(&letters).filter(|_| matches!(after, Some(')' | ':')))
                else {
                    continue;
                };
                chars.nth(letters.len() + 1);
                // `d` and `U` have no fancy_regex meaning; `m` and `s` are
                // rewritten above, so only `i`, `u` and `x` are passed on.
                let (on, off) = letters.split_once('-').unwrap_or((letters.as_str(), ""));
                let keep = |part: &str| part.chars().filter(|c| "iux".contains(*c)).collect::<String>();
                let (on, off) = (keep(on), keep(off));
                let kept = if off.is_empty() { on } else { format!("{on}-{off}") };
                if after == Some(')') {
                    // `(?flags)` sets them for the rest of the enclosing group.
                    groups.pop();
                    out.pop();
                    if !kept.is_empty() {
                        out.push_str(&format!("(?{kept})"));
                    }
                } else {
                    out.push_str(&format!("?{kept}:"));
                }
                flags = changed;
            }
            ')' => {
                if let Some(outer) = groups.pop() {
                    flags = outer;
                }
                out.push(ch);
            }
            '.' if flags.dotall => out.push_str("(?s:.)"),
            '.' if flags.unix_lines => out.push('.'),
            '.' => out.push_str("[^\\n\\r\\x{85}\\x{2028}\\x{2029}]"),
            '$' => out.push_str(flags.dollar(flags.multiline)),
            '^' if flags.multiline => out.push_str(flags.multiline_caret()),
            // Java's (?i) folds only ASCII unless (?u): other cased letters
            // match exactly.
            _ if flags.case_insensitive
                && !flags.unicode_case
                && !ch.is_ascii()
                && (ch.is_lowercase() || ch.is_uppercase()) =>
            {
                out.push_str(&format!("(?-i:{ch})"));
            }
            _ => out.push(ch),
        }
    }
    out
}

/// Pushes the class of `body` (negated when `negate`): bare inside a class,
/// bracketed outside.
fn push_class(out: &mut String, body: &str, negate: bool, in_class: bool) {
    match (negate, in_class) {
        (false, true) => out.push_str(body),
        (false, false) => out.push_str(&format!("[{body}]")),
        (true, _) => out.push_str(&format!("[^{body}]")),
    }
}

/// Java's `Matcher.find` loop over `text`: a search resumes at the end of
/// the previous match, where (unlike `fancy_regex`'s iterators) an empty
/// match may follow a non-empty one; after an empty match it resumes one
/// character later.
pub(crate) fn captures_iter<'r, 't>(
    regex: &'r Regex,
    text: &'t str,
) -> impl Iterator<Item = Result<Captures<'t>>> + 'r
where
    't: 'r,
{
    let mut next = Some(0);
    std::iter::from_fn(move || {
        let position = next.take()?;
        let captures = match regex.captures_from_pos(text, position) {
            Ok(captures) => captures?,
            Err(error) => {
                return Some(Err(DataFusionError::Execution(format!(
                    "[INVALID_REGEXP] Regular expression execution failed: {error}"
                ))));
            }
        };
        let matched = captures.get(0)?;
        next = if matched.start() == matched.end() {
            text[matched.end()..]
                .chars()
                .next()
                .map(|ch| matched.end() + ch.len_utf8())
        } else {
            Some(matched.end())
        };
        Some(Ok(captures))
    })
}

#[cfg(test)]
mod tests {
    use super::{captures_iter, compile, java_pattern};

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
    fn java_find_loop_and_classes() {
        // Java's `Matcher.find` + `appendReplacement` loop with "_".
        let java_replace = |pattern: &str, input: &str| {
            let regex = compile("regexp_replace", pattern).unwrap();
            let (mut out, mut last) = (String::new(), 0);
            for captures in captures_iter(&regex, input) {
                let matched = captures.unwrap().get(0).unwrap();
                out.push_str(&input[last..matched.start()]);
                out.push('_');
                last = matched.end();
            }
            out + &input[last..]
        };
        // Spark 4.3 results.
        assert_eq!(java_replace("X|", "aXbXc"), "_a__b__c_");
        assert_eq!(java_replace("x*", "abc"), "_a_b_c_");
        assert_eq!(java_replace("$", "ab\n"), "ab_\n_");
        assert_eq!(java_replace("b$", "ab\r\n"), "a_\r\n");
        assert_eq!(java_replace("$", "ab\n\n"), "ab\n_\n_");
        assert_eq!(java_replace("(?m)$", "a\r\nb"), "a_\r\nb_");
        assert_eq!(java_replace("(?m)^", "a\nb\n"), "_a\n_b\n");
        assert_eq!(java_replace(".", "a\rb\u{85}c\u{2028}"), "_\r_\u{85}_\u{2028}");
        assert_eq!(java_replace("(?s).", "a\nb"), "___");
        assert_eq!(java_replace("(?s:.)(?d).", "\n\r"), "_");
        assert_eq!(java_replace("\\d", "a1\u{663}"), "a_\u{663}");
        assert_eq!(java_replace("\\w", "a\u{e9}_"), "_\u{e9}_");
        assert_eq!(java_replace("[^\\W]", "a\u{e9}"), "_\u{e9}");
        assert_eq!(java_replace("\\s", "a b\u{a0}"), "a_b\u{a0}");
        assert_eq!(java_replace("\\b", "\u{e9} a"), "\u{e9} _a_");
        assert_eq!(java_replace("(?U)\\w", "\u{e9}"), "_");
        assert_eq!(java_replace("\\p{Alpha}", "a\u{e9}"), "_\u{e9}");
        assert_eq!(java_replace("[\\p{Punct}x]", "$x\u{a1}"), "__\u{a1}");
        assert_eq!(java_replace("\\p{javaLowerCase}", "aB"), "_B");
        assert_eq!(java_replace("\\p{L}", "\u{e9}"), "_");
        assert_eq!(java_replace("[[:alpha:]]", "ab:"), "_b_");
        assert_eq!(java_replace("[]a]", "a]b"), "__b");
        assert_eq!(java_replace("(?i)\u{e0}b", "\u{c0}B\u{e0}B"), "\u{c0}B_");
        assert_eq!(java_replace("(?iu)\u{e0}", "\u{c0}"), "_");
        assert_eq!(java_replace("\\0141\\0101", "aA"), "_");
        assert_eq!(java_replace("\\R", "a\r\nb\nc"), "a_b_c");
        assert_eq!(java_replace("\\v", "\t\n"), "\t_");
        assert_eq!(java_replace("(?x) a # comment (\n b", "ab"), "_");
        assert_eq!(java_replace("(a)(?i)b(c)", "aBc"), "_");
        assert_eq!(java_replace("(?i:a)b", "Ab AB"), "_ AB");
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
