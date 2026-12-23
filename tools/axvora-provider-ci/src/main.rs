//! Exercise ignored storage provider tests against disposable CI services.
//! Port of `.github/provider-ci/provider_conformance.py`.

mod azure;
mod azure_sign;
mod common;
mod s3;

use clap::Parser;

use common::{Args, redact};

fn main() {
    if let Err(error) = run() {
        eprintln!(
            "{}",
            redact(&format!("provider conformance failed: {error}"))
        );
        std::process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let mut args = Args::parse();
    args.repo = args
        .repo
        .canonicalize()
        .map_err(|e| format!("--repo: {e}"))?;
    if let Some(config) = args.cargo_config.as_mut() {
        *config = config
            .canonicalize()
            .map_err(|e| format!("--cargo-config: {e}"))?;
    }
    azure::run(&args)?;
    s3::run(&args)?;
    Ok(())
}
