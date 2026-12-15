//! Packs the built shared library into a loadable DuckDB extension by appending
//! the metadata footer that `LOAD` expects.
//!
//! The footer layout matches `append_extension_metadata.py` from
//! duckdb/extension-ci-tools.
//!
//! Usage: `cargo run -p xtask --release -- [debug|release] [--platform P] [--duckdb-version V]`

use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

/// Size of the `DUCKDB_EXTENSION_VERSION` style metadata fields.
const FIELD_SIZE: usize = 32;

/// Space reserved for the (empty) signature at the end of the file.
const SIGNATURE_SPACE: usize = 256;

/// The extension ABI: written against DuckDB's (unstable) v2 C API.
const ABI_TYPE: &str = "C_STRUCT_UNSTABLE";

/// DuckDB release the extension was built against.
const DEFAULT_DUCKDB_VERSION: &str = "v2.0.1";

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("xtask: {message}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), String> {
    let mut profile = "release".to_owned();
    let mut platform = default_platform();
    let mut duckdb_version = DEFAULT_DUCKDB_VERSION.to_owned();
    let mut extension_version = env!("CARGO_PKG_VERSION").to_owned();

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--platform" => {
                platform = args
                    .next()
                    .ok_or_else(|| "--platform needs a value".to_owned())?;
            }
            "--duckdb-version" => {
                duckdb_version = args
                    .next()
                    .ok_or_else(|| "--duckdb-version needs a value".to_owned())?;
            }
            "--extension-version" => {
                extension_version = args
                    .next()
                    .ok_or_else(|| "--extension-version needs a value".to_owned())?;
            }
            "-h" | "--help" => {
                println!(
                    "usage: cargo run -p xtask --release -- [debug|release] \
                     [--platform P] [--duckdb-version V] [--extension-version V]"
                );
                return Ok(());
            }
            other => profile = other.to_owned(),
        }
    }

    let workspace = workspace_root();
    let library = find_library(&workspace, &profile)?;

    let output_dir = workspace.join("build").join(&profile);
    fs::create_dir_all(&output_dir).map_err(|error| {
        format!(
            "could not create '{}': {error}",
            output_dir.display()
        )
    })?;
    let output = output_dir.join("fsimg_plugin.duckdb_extension");
    fs::copy(&library, &output)
        .map_err(|error| format!("could not copy '{}': {error}", library.display()))?;

    let mut bytes = fs::read(&output).map_err(|error| error.to_string())?;
    bytes.extend_from_slice(&metadata(
        &extension_version,
        &duckdb_version,
        &platform,
        ABI_TYPE,
    ));
    fs::write(&output, bytes).map_err(|error| error.to_string())?;

    println!("created {}", output.display());
    Ok(())
}

fn workspace_root() -> PathBuf {
    // xtask lives in <workspace>/xtask.
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask is a workspace member")
        .to_path_buf()
}

/// Locate the built shared library, also considering per-target build
/// directories (`target/<triple>/<profile>`).
fn find_library(workspace: &Path, profile: &str) -> Result<PathBuf, String> {
    let target = workspace.join("target");
    let direct = target.join(profile).join(library_filename());
    if direct.exists() {
        return Ok(direct);
    }
    if let Ok(entries) = fs::read_dir(&target) {
        for entry in entries.flatten() {
            let candidate = entry.path().join(profile).join(library_filename());
            if candidate.exists() {
                return Ok(candidate);
            }
        }
    }
    Err(format!(
        "could not find {} under '{}'; build the extension first (cargo build --{} --lib)",
        library_filename(),
        target.display(),
        if profile == "release" { "release" } else { "debug" }
    ))
}

fn library_filename() -> &'static str {
    if cfg!(target_os = "windows") {
        "fsimg_plugin.dll"
    } else if cfg!(target_os = "macos") {
        "libfsimg_plugin.dylib"
    } else {
        "libfsimg_plugin.so"
    }
}

fn default_platform() -> String {
    let os = if cfg!(target_os = "windows") {
        "windows"
    } else if cfg!(target_os = "macos") {
        "osx"
    } else {
        "linux"
    };
    let arch = if cfg!(target_arch = "aarch64") {
        "arm64"
    } else {
        "amd64"
    };
    format!("{os}_{arch}")
}

fn metadata(
    extension_version: &str,
    duckdb_version: &str,
    platform: &str,
    abi_type: &str,
) -> Vec<u8> {
    let mut footer = Vec::with_capacity(2 + 16 + 4 + 8 * FIELD_SIZE + SIGNATURE_SPACE);
    // Leading bytes make the same footer valid for WASM builds (they form the
    // start of a "duckdb_signature" custom section).
    footer.push(0);
    footer.push(147);
    footer.push(4);
    footer.push(16);
    footer.extend_from_slice(b"duckdb_signature");
    footer.push(128);
    footer.push(4);

    // Fields are written in reverse order (FIELD8 first, FIELD1 last).
    for field in [
        "",
        "",
        "",
        abi_type,
        extension_version,
        duckdb_version,
        platform,
        "4",
    ] {
        let bytes = field.as_bytes();
        assert!(bytes.len() <= FIELD_SIZE, "metadata field too long");
        footer.extend_from_slice(bytes);
        footer.resize(footer.len() + FIELD_SIZE - bytes.len(), 0);
    }
    footer.resize(footer.len() + SIGNATURE_SPACE, 0);
    footer
}
