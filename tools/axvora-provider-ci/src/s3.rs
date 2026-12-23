//! MinIO disposable-provider conformance.

use std::env;

use crate::common::{Args, http_client, port_from_env, remember_secret, run_test, wait_for};

pub fn run(args: &Args) -> Result<(), String> {
    let port = port_from_env("AXVORA_CI_S3_PORT")?;
    let access = env::var("AXVORA_CI_S3_ACCESS_KEY")
        .map_err(|_| "missing env AXVORA_CI_S3_ACCESS_KEY".to_owned())?;
    let secret = env::var("AXVORA_CI_S3_SECRET_KEY")
        .map_err(|_| "missing env AXVORA_CI_S3_SECRET_KEY".to_owned())?;
    remember_secret(access.clone());
    remember_secret(secret.clone());
    let client = http_client(2)?;

    wait_for(
        || {
            let url = format!("http://127.0.0.1:{port}/minio/health/ready");
            match client.get(&url).send() {
                Ok(response) if response.status().as_u16() == 200 => Ok(true),
                _ => Ok(false),
            }
        },
        "MinIO",
        150,
    )?;

    run_test(
        args,
        "axvora-storage",
        "s3",
        "s3_live",
        "s3_store_round_trips_against_minio",
        &[
            ("AXVORA_TEST_S3_PORT", port.to_string()),
            ("AXVORA_TEST_S3_ACCESS_KEY", access),
            ("AXVORA_TEST_S3_SECRET_KEY", secret),
        ],
    )
}
