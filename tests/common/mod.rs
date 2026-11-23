use std::path::{Path, PathBuf};
use std::process::Command;

/// Compiles tests/fixtures/fake_processor.c into a shared library inside `dir`.
pub fn fake_library(dir: &Path) -> PathBuf {
    let name = if cfg!(target_os = "macos") {
        "libfake.dylib"
    } else {
        "libfake.so"
    };
    let out = dir.join(name);
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake_processor.c");
    let status = Command::new("cc")
        .args(["-shared", "-fPIC", "-o"])
        .arg(&out)
        .arg(src)
        .status()
        .expect("cc is required to build the fake processor");
    assert!(status.success(), "cc failed");
    out
}
