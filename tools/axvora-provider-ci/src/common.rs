//! Shared helpers for storage provider conformance.

use std::env;
use std::io::Write;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

use clap::Parser;
use regex::Regex;

pub static SECRETS: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[derive(Parser, Debug)]
#[command(
    name = "axvora-provider-ci",
    about = "Exercise ignored provider tests against disposable GitHub Actions services"
)]
pub struct Args {
    /// Storage repository root.
    #[arg(long, default_value = ".")]
    pub repo: PathBuf,
    /// Optional cargo --config path (ecosystem patch tables).
    #[arg(long)]
    pub cargo_config: Option<PathBuf>,
    /// Rust toolchain channel/version.
    #[arg(long, default_value = "1.94.0")]
    pub toolchain: String,
}

pub fn remember_secret(value: impl Into<String>) {
    let value = value.into();
    if value.is_empty() {
        return;
    }
    if let Ok(mut secrets) = SECRETS.lock() {
        secrets.push(value);
    }
}

pub fn redact(value: &str) -> String {
    let Ok(secrets) = SECRETS.lock() else {
        return value.to_owned();
    };
    let mut items: Vec<&str> = secrets.iter().map(String::as_str).collect();
    items.sort_by_key(|s| std::cmp::Reverse(s.len()));
    let mut out = value.to_owned();
    for secret in items {
        if !secret.is_empty() {
            out = out.replace(secret, "[REDACTED]");
        }
    }
    out
}

pub fn port_from_env(name: &str) -> Result<u16, String> {
    let value: u16 = env::var(name)
        .map_err(|_| format!("missing env {name}"))?
        .parse()
        .map_err(|_| format!("{name} must be an integer port"))?;
    if !(1024..=65535).contains(&value) {
        return Err(format!("{name} must be an unprivileged loopback port"));
    }
    Ok(value)
}

pub fn wait_for<F>(mut check: F, description: &str, seconds: u64) -> Result<(), String>
where
    F: FnMut() -> Result<bool, String>,
{
    let deadline = Instant::now() + Duration::from_secs(seconds);
    while Instant::now() < deadline {
        match check() {
            Ok(true) => return Ok(()),
            Ok(false) | Err(_) => thread::sleep(Duration::from_secs(1)),
        }
    }
    Err(format!("{description} readiness timed out"))
}

pub fn http_client(timeout_secs: u64) -> Result<reqwest::blocking::Client, String> {
    reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(timeout_secs))
        .no_proxy()
        .build()
        .map_err(|e| format!("http client: {e}"))
}

pub fn run_test(
    args: &Args,
    package: &str,
    feature: &str,
    target: &str,
    test: &str,
    variables: &[(&str, String)],
) -> Result<(), String> {
    let mut command = Command::new("cargo");
    command.arg(format!("+{}", args.toolchain));
    if let Some(config) = &args.cargo_config {
        command.arg("--config").arg(config);
    }
    // Use --offline (not --locked): under the coordinator patch tables,
    // `cargo +MSRV --locked` rewrites the lockfile even when registry pins are
    // unchanged. CI still builds this driver with `cargo run --locked`.
    command.args([
        "test",
        "--offline",
        "-p",
        package,
        "--features",
        feature,
        "--test",
        target,
        "--",
        "--ignored",
        "--exact",
        test,
        "--test-threads=1",
    ]);
    command.current_dir(&args.repo);
    for (key, value) in variables {
        command.env(key, value);
    }
    let output = command
        .output()
        .map_err(|e| format!("spawn cargo test: {e}"))?;
    let combined = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let ran = Regex::new(&format!(r"(?m)^test {} \.\.\. ok\s*$", regex::escape(test)))
        .map_err(|e| e.to_string())?
        .is_match(&combined);
    let count = Regex::new(r"(?m)^test result: ok\. 1 passed; 0 failed; 0 ignored;")
        .map_err(|e| e.to_string())?
        .is_match(&combined);
    if !output.status.success() || !ran || !count {
        eprintln!("{}", redact(&combined));
        return Err(format!(
            "{target} failed or did not execute exactly one test"
        ));
    }
    println!("{target} / {test} passed");
    let _ = std::io::stdout().flush();
    Ok(())
}
