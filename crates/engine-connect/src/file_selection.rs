//! Spark's generic file-source options (`pathGlobFilter`,
//! `recursiveFileLookup`, `modifiedBefore`/`modifiedAfter`, `basePath`) for
//! local and object-store paths: which files a read covers and the partition
//! values each one carries.

use std::collections::HashMap;
use std::path::Path;
use std::time::UNIX_EPOCH;

/// Lowercase option keys handled here.
pub(crate) const FILE_SELECTION_OPTIONS: &[&str] = &[
    "pathglobfilter",
    "recursivefilelookup",
    "modifiedbefore",
    "modifiedafter",
    "basepath",
];

/// One selected file and its `k=v` directory values below the base path.
#[derive(Debug, Clone)]
pub(crate) struct SelectedFile {
    pub path: String,
    pub partitions: Vec<(String, Option<String>)>,
}

/// None when no selection option is set (the plain reader applies).
pub(crate) fn select_files(
    path: &str,
    options: &HashMap<String, &str>,
) -> Result<Option<Vec<SelectedFile>>, String> {
    let local = path.strip_prefix("file://").unwrap_or(path);
    if !FILE_SELECTION_OPTIONS
        .iter()
        .any(|key| options.contains_key(*key))
        && !Path::new(local).join("_spark_metadata").is_dir()
    {
        return Ok(None);
    }
    list_files(path, options).map(Some)
}

/// The files to read under a directory a streaming file sink wrote (it
/// has a `_spark_metadata` log); `None` for any other path.
pub(crate) fn sink_files(path: &str) -> Result<Option<Vec<SelectedFile>>, String> {
    let local = path.strip_prefix("file://").unwrap_or(path);
    if !Path::new(local).join("_spark_metadata").is_dir() {
        return Ok(None);
    }
    list_files(path, &HashMap::new()).map(Some)
}

/// Data files under `path` with their partition values, filtered by the
/// file selection options.
pub(crate) fn list_files(
    path: &str,
    options: &HashMap<String, &str>,
) -> Result<Vec<SelectedFile>, String> {
    let local = path.strip_prefix("file://").unwrap_or(path);
    if local.contains("://") {
        return Err(format!(
            "file selection options are only supported for local paths, got {path:?}"
        ));
    }
    let recursive = match options.get("recursivefilelookup") {
        Some(value) => parse_bool("recursiveFileLookup", value)?,
        None => false,
    };
    let glob = options.get("pathglobfilter").copied();
    let after = options
        .get("modifiedafter")
        .map(|value| parse_timestamp("modifiedAfter", value))
        .transpose()?;
    let before = options
        .get("modifiedbefore")
        .map(|value| parse_timestamp("modifiedBefore", value))
        .transpose()?;
    let base = options
        .get("basepath")
        .map(|base| {
            base.strip_prefix("file://")
                .unwrap_or(base)
                .trim_end_matches('/')
        })
        .unwrap_or_else(|| local.trim_end_matches('/'));
    let root = local.trim_end_matches('/');
    if !recursive && root != base && !root.starts_with(&format!("{base}/")) {
        return Err(format!("Wrong basePath {base} for the root path: {root}"));
    }
    let mut files = Vec::new();
    collect(Path::new(root), recursive, &mut files)?;
    files.sort();
    if let Some(logged) = engine_sql::spark_sink_log_files(Path::new(root)) {
        files.retain(|file| {
            std::path::absolute(file).is_ok_and(|file| logged.contains(&file))
        });
    }
    let mut selected = Vec::new();
    for file in files {
        let name = file.rsplit('/').next().unwrap_or(&file);
        if glob.is_some_and(|pattern| !glob_matches(pattern, name)) {
            continue;
        }
        if after.is_some() || before.is_some() {
            let modified = std::fs::metadata(&file)
                .and_then(|meta| meta.modified())
                .map_err(|error| format!("cannot read modification time of {file}: {error}"))?
                .duration_since(UNIX_EPOCH)
                .map(|duration| duration.as_micros() as i64)
                .unwrap_or(0);
            if after.is_some_and(|after| modified <= after)
                || before.is_some_and(|before| modified >= before)
            {
                continue;
            }
        }
        let partitions = if recursive {
            Vec::new()
        } else {
            let parent = file.rsplit_once('/').map(|(dir, _)| dir).unwrap_or("");
            parent
                .strip_prefix(base)
                .unwrap_or("")
                .split('/')
                .filter_map(|segment| segment.split_once('='))
                .map(|(key, value)| {
                    let value =
                        (value != "__HIVE_DEFAULT_PARTITION__").then(|| percent_decode(value));
                    (key.to_string(), value)
                })
                .collect()
        };
        selected.push(SelectedFile {
            path: file,
            partitions,
        });
    }
    Ok(selected)
}

/// Without `recursive`, only `key=value` partition directories are entered,
/// as Spark does.
fn collect(dir: &Path, recursive: bool, out: &mut Vec<String>) -> Result<(), String> {
    if dir.is_file() {
        out.push(dir.to_string_lossy().into_owned());
        return Ok(());
    }
    let entries = std::fs::read_dir(dir).map_err(|error| {
        format!(
            "[PATH_NOT_FOUND] Path does not exist: file:{}. ({error})",
            dir.display()
        )
    })?;
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('_') || name.starts_with('.') {
            continue;
        }
        let path = entry.path();
        if path.is_dir() {
            if recursive || name.contains('=') {
                collect(&path, recursive, out)?;
            }
        } else {
            out.push(path.to_string_lossy().into_owned());
        }
    }
    Ok(())
}

fn parse_bool(key: &str, value: &str) -> Result<bool, String> {
    match value.to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(format!("{key} should be a boolean, got {value:?}")),
    }
}

/// `YYYY-MM-DDTHH:mm:ss` as UTC microseconds since the epoch.
fn parse_timestamp(key: &str, value: &str) -> Result<i64, String> {
    let error = || {
        format!(
            "The timestamp provided for the '{key}' option is invalid. The expected format is 'YYYY-MM-DDTHH:mm:ss', but the provided timestamp was ({value})"
        )
    };
    let (date, time) = value.split_once('T').ok_or_else(error)?;
    let date = date
        .split('-')
        .map(|part| part.parse::<i64>().map_err(|_| error()))
        .collect::<Result<Vec<_>, _>>()?;
    let time = time
        .split(':')
        .map(|part| part.parse::<i64>().map_err(|_| error()))
        .collect::<Result<Vec<_>, _>>()?;
    let ([year, month, day], [hour, minute, second]) = (
        <[i64; 3]>::try_from(date).map_err(|_| error())?,
        <[i64; 3]>::try_from(time).map_err(|_| error())?,
    ) else {
        return Err(error());
    };
    // Days from civil (Howard Hinnant).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Ok(((days * 24 + hour) * 60 + minute) * 60_000_000 + second * 1_000_000)
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            if let Ok(byte) = u8::from_str_radix(&value[index + 1..index + 3], 16) {
                out.push(byte);
                index += 3;
                continue;
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Apply Spark's generic file-selection options to object-store metadata and
/// derive Hive partition values relative to `basePath` (or the read path).
pub(crate) fn select_remote_files(
    root: &str,
    entries: Vec<(String, u64, i64)>,
    options: &HashMap<String, &str>,
) -> Result<Vec<SelectedFile>, String> {
    let recursive = match options.get("recursivefilelookup") {
        Some(value) => parse_bool("recursiveFileLookup", value)?,
        None => false,
    };
    let glob = options.get("pathglobfilter").copied();
    let after = options
        .get("modifiedafter")
        .map(|value| parse_timestamp("modifiedAfter", value))
        .transpose()?;
    let before = options
        .get("modifiedbefore")
        .map(|value| parse_timestamp("modifiedBefore", value))
        .transpose()?;
    let base = options
        .get("basepath")
        .copied()
        .unwrap_or(root)
        .trim_end_matches('/');
    let root = root.trim_end_matches('/');
    if root != base && !root.starts_with(&format!("{base}/")) {
        return Err(format!("Wrong basePath {base} for the root path: {root}"));
    }

    let base_prefix = format!("{base}/");
    let mut selected = Vec::new();
    for (path, _size, modified) in entries {
        let name = path.rsplit('/').next().unwrap_or(&path);
        if glob.is_some_and(|pattern| !glob_matches(pattern, name))
            || after.is_some_and(|after| modified <= after)
            || before.is_some_and(|before| modified >= before)
        {
            continue;
        }
        let partitions = if recursive {
            Vec::new()
        } else {
            path.strip_prefix(&base_prefix)
                .and_then(|relative| relative.rsplit_once('/').map(|(dirs, _)| dirs))
                .unwrap_or("")
                .split('/')
                .filter_map(|segment| segment.split_once('='))
                .map(|(key, value)| {
                    let value =
                        (value != "__HIVE_DEFAULT_PARTITION__").then(|| percent_decode(value));
                    (percent_decode(key), value)
                })
                .collect()
        };
        selected.push(SelectedFile { path, partitions });
    }
    selected.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(selected)
}

/// Hadoop GlobFilter subset: `*`, `?`, `[abc]`/`[a-z]`/`[^a]`, `{a,b}`.
pub(crate) fn glob_matches(pattern: &str, name: &str) -> bool {
    if let Some(open) = pattern.find('{') {
        if let Some(close) = pattern[open..].find('}').map(|at| open + at) {
            let (head, tail) = (&pattern[..open], &pattern[close + 1..]);
            return pattern[open + 1..close]
                .split(',')
                .any(|choice| glob_matches(&format!("{head}{choice}{tail}"), name));
        }
    }
    fn matches(pattern: &[char], name: &[char]) -> bool {
        match pattern.first() {
            None => name.is_empty(),
            Some('*') => (0..=name.len()).any(|skip| matches(&pattern[1..], &name[skip..])),
            Some('?') => !name.is_empty() && matches(&pattern[1..], &name[1..]),
            Some('[') => {
                let Some(end) = pattern.iter().position(|&c| c == ']') else {
                    return name.first() == Some(&'[') && matches(&pattern[1..], &name[1..]);
                };
                let Some(&ch) = name.first() else {
                    return false;
                };
                let mut class = &pattern[1..end];
                let negate = class.first() == Some(&'^');
                if negate {
                    class = &class[1..];
                }
                let mut hit = false;
                let mut index = 0;
                while index < class.len() {
                    if index + 2 < class.len() && class[index + 1] == '-' {
                        hit |= class[index] <= ch && ch <= class[index + 2];
                        index += 3;
                    } else {
                        hit |= class[index] == ch;
                        index += 1;
                    }
                }
                hit != negate && matches(&pattern[end + 1..], &name[1..])
            }
            Some('\\') if pattern.len() > 1 => {
                name.first() == Some(&pattern[1]) && matches(&pattern[2..], &name[1..])
            }
            Some(&literal) => name.first() == Some(&literal) && matches(&pattern[1..], &name[1..]),
        }
    }
    let pattern = pattern.chars().collect::<Vec<_>>();
    let name = name.chars().collect::<Vec<_>>();
    matches(&pattern, &name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partition_directories_conflict_like_spark() {
        let root = std::env::temp_dir().join(format!("spark-rust-dirs-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        for (dir, file) in [("t/k=1", "a"), ("t/_hidden", "h"), ("plain/sub", "b")] {
            std::fs::create_dir_all(root.join(dir)).unwrap();
            std::fs::write(root.join(dir).join(file), "x").unwrap();
        }
        std::fs::write(root.join("t/top"), "x").unwrap();
        let path = |dir: &str| root.join(dir).to_string_lossy().into_owned();
        // Top-level files and `k=v` directories share one base; plain
        // subdirectories without partitions are no conflict.
        assert!(check_directory_structure(&path("t")).is_ok());
        assert!(check_directory_structure(&path("plain")).is_ok());
        std::fs::create_dir_all(root.join("t/sub")).unwrap();
        std::fs::write(root.join("t/sub/c"), "x").unwrap();
        let error = check_directory_structure(&path("t")).unwrap_err();
        assert!(error.contains(&format!("\tfile:{}/sub\n\tfile:{}\n", path("t"), path("t"))), "{error}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn globs_and_timestamps() {
        assert!(glob_matches("*.parquet", "part-0.snappy.parquet"));
        assert!(!glob_matches("*.parquet", "part-0.crc"));
        assert!(glob_matches("part-?.{csv,json}", "part-1.json"));
        assert!(glob_matches("[a-c]x", "bx"));
        assert!(!glob_matches("[^a-c]x", "bx"));
        assert_eq!(
            parse_timestamp("k", "1970-01-02T00:00:01").unwrap(),
            86_401_000_000
        );
        assert!(parse_timestamp("k", "2020-01-01").is_err());
        assert_eq!(percent_decode("a%20b"), "a b");
    }
}

/// Spark's partition value type inference: int, bigint, double, else string.
pub(crate) fn partition_type(
    files: &[SelectedFile],
    column: &str,
) -> datafusion::arrow::datatypes::DataType {
    use datafusion::arrow::datatypes::DataType;
    let values = files
        .iter()
        .flat_map(|file| file.partitions.iter())
        .filter(|(key, _)| key == column)
        .filter_map(|(_, value)| value.as_deref())
        .collect::<Vec<_>>();
    if values.iter().all(|v| v.parse::<i32>().is_ok()) {
        DataType::Int32
    } else if values.iter().all(|v| v.parse::<i64>().is_ok()) {
        DataType::Int64
    } else if values.iter().all(|v| v.parse::<f64>().is_ok()) {
        DataType::Float64
    } else {
        DataType::Utf8
    }
}

/// Spark's partition discovery over a table directory: each directory
/// holding data files has a base path (its trailing `k=v` segments
/// removed); once any has partition values, all must share one base.
pub(crate) fn check_directory_structure(path: &str) -> Result<(), String> {
    let local = path.strip_prefix("file://").or_else(|| path.strip_prefix("file:")).unwrap_or(path);
    let root = Path::new(local.trim_end_matches('/'));
    if !root.is_dir() {
        return Ok(());
    }
    let mut leaves = Vec::new();
    leaf_dirs(root, &mut leaves);
    let mut partitioned = false;
    let mut bases: Vec<std::path::PathBuf> = Vec::new();
    for leaf in &leaves {
        let mut base = leaf.as_path();
        while base != root && base.file_name().is_some_and(|name| name.to_string_lossy().contains('=')) {
            partitioned = true;
            base = base.parent().unwrap_or(root);
        }
        if !bases.iter().any(|known| known == base) {
            bases.push(base.to_path_buf());
        }
    }
    if !partitioned || bases.len() < 2 {
        return Ok(());
    }
    // Spark lists the deeper paths first.
    bases.sort_by(|a, b| b.cmp(a));
    let shown = bases
        .iter()
        .map(|base| format!("\tfile:{}", base.display()))
        .collect::<Vec<_>>()
        .join("\n");
    Err(format!(
        "[CONFLICTING_DIRECTORY_STRUCTURES] Conflicting directory structures detected.\nSuspicious paths:\n\n{shown}\n\nIf provided paths are partition directories, please set \"basePath\" in the options of the data source to specify the root directory of the table.\nIf there are multiple root directories, please load them separately and then union them. SQLSTATE: KD009"
    ))
}

/// Directories under `dir` (itself included) directly holding a visible file.
fn leaf_dirs(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    let mut has_file = false;
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('_') || name.starts_with('.') {
            continue;
        }
        let path = entry.path();
        if path.is_dir() {
            leaf_dirs(&path, out);
        } else {
            has_file = true;
        }
    }
    if has_file {
        out.push(dir.to_path_buf());
    }
}
