//! Small locale-aware lowercase support shared by local text transformers.

/// Lowercase text using Rust's Unicode mapping, with JVM-style Turkic rules
/// for explicitly selected Turkish and Azerbaijani locales.
pub(crate) fn lowercase(text: &str, locale: Option<&str>) -> String {
    let locale = locale.unwrap_or("").to_ascii_lowercase();
    let turkic = locale == "tr"
        || locale.starts_with("tr_")
        || locale.starts_with("tr-")
        || locale == "az"
        || locale.starts_with("az_")
        || locale.starts_with("az-");
    if !turkic {
        return text.to_lowercase();
    }

    let mut chars = text.chars().peekable();
    let mut result = String::with_capacity(text.len());
    while let Some(ch) = chars.next() {
        match ch {
            'I' if chars.peek() == Some(&'\u{0307}') => {
                chars.next();
                result.push('i');
            }
            'I' => result.push('ı'),
            'İ' => result.push('i'),
            other => result.extend(other.to_lowercase()),
        }
    }
    result
}
