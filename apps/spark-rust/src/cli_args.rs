//! Shared CLI argument validation for spark-rust binaries.

/// `--help` prints `usage` and returns false; `--version` prints the binary
/// version and returns false; an unknown flag, a flag without a value or an
/// extra positional argument exits with status 2.
pub(crate) fn check_args(
    args: &[String],
    binary_label: &str,
    usage: &str,
    flags: &[&str],
    positionals: usize,
) -> bool {
    if args.iter().any(|a| a == "-h" || a == "--help") {
        println!("{usage}");
        return false;
    }
    if args.iter().any(|a| a == "-V" || a == "--version") {
        println!("{binary_label} {}", env!("CARGO_PKG_VERSION"));
        return false;
    }
    let mut seen = 0;
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        let error = if flags.contains(&arg.as_str()) {
            i += 1;
            args.get(i)
                .is_none()
                .then(|| format!("{arg} needs a value"))
        } else if arg.starts_with('-') {
            Some(format!("unknown option {arg}"))
        } else {
            seen += 1;
            (seen > positionals).then(|| format!("unexpected argument {arg}"))
        };
        if let Some(error) = error {
            eprintln!("{error}\n\n{usage}");
            std::process::exit(2);
        }
        i += 1;
    }
    true
}
