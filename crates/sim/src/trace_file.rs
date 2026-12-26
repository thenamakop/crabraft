//! The one place where the simulator touches files: the readable trace of a run.

use std::io;

/// Writes `text` to `traces/<name>` below the target folder and returns the path, with `/`.
///
/// # Errors
/// If the file can't be written.
#[expect(
    clippy::disallowed_methods,
    reason = "the readable trace of a failure, Sim 9.3 and 13.1"
)]
pub fn write(name: &str, text: &str) -> io::Result<String> {
    let target = std::env::var("CARGO_TARGET_DIR")
        .unwrap_or_else(|_| concat!(env!("CARGO_MANIFEST_DIR"), "/../../target").to_owned());
    let folder = format!("{target}/traces");
    let path = format!("{folder}/{name}").replace('\\', "/");
    if let Some(parent) = std::path::Path::new(&path).parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(&path, text)?;
    Ok(path)
}

/// # Errors
/// If the file can't be read.
#[expect(
    clippy::disallowed_methods,
    reason = "the readable trace of a failure, Sim 9.3 and 13.1"
)]
pub fn read(path: &str) -> io::Result<String> {
    std::fs::read_to_string(path)
}
