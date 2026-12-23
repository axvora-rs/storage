//! Azurite disposable-provider conformance.

use crate::azure_sign::{AZURITE_KEY, create_container};
use crate::common::{Args, http_client, port_from_env, remember_secret, run_test, wait_for};

fn random_hex(bytes: usize) -> Result<String, String> {
    let mut buf = vec![0_u8; bytes];
    getrandom::fill(&mut buf).map_err(|e| format!("getrandom: {e}"))?;
    Ok(buf.iter().map(|b| format!("{b:02x}")).collect())
}

pub fn run(args: &Args) -> Result<(), String> {
    let port = port_from_env("AXVORA_CI_AZURE_PORT")?;
    remember_secret(AZURITE_KEY);
    let name = format!("axvora-live-{}", random_hex(16)?);
    let client = http_client(2)?;

    wait_for(
        || match create_container(&client, port, &name) {
            Ok(()) => Ok(true),
            Err(_) => Ok(false),
        },
        "Azurite",
        150,
    )?;

    run_test(
        args,
        "axvora-storage",
        "azure",
        "azure_live",
        "azure_store_round_trips_against_azurite",
        &[
            ("AXVORA_TEST_AZURE_PORT", port.to_string()),
            ("AXVORA_TEST_AZURE_CONTAINER", name),
        ],
    )
}
