//! Owner-only atomic file replacement shared by review settings and the
//! ledger.

/// Write `content` to `path` through a private temp file and rename it onto
/// the destination.
///
/// # Errors
///
/// Returns the I/O error from the temp write, sync, or rename.
pub(crate) fn atomic_write_private(path: &std::path::Path, content: &str) -> std::io::Result<()> {
    let temp = path.with_extension(format!("json.tmp-{}", std::process::id()));
    let result = (|| {
        use std::io::Write as _;
        let mut options = std::fs::OpenOptions::new();
        options.create(true).write(true).truncate(true);
        pa_core::platform::perms::set_private_mode(&mut options);
        let mut file = options.open(&temp)?;
        file.write_all(content.as_bytes())?;
        file.sync_all()?;
        pa_core::platform::rename_onto(&temp, path)?;
        pa_core::platform::fs::sync_directory(
            path.parent().unwrap_or_else(|| std::path::Path::new(".")),
        )
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    result
}
