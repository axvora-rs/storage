//! Minimal Azure Blob SharedKey signer for Azurite Put Container.
//! Matches axvora-storage's API version and canonicalization (path-style Azurite).

use std::collections::BTreeMap;

use base64ct::{Base64, Encoding};
use hmac::{Hmac, Mac};
use jiff::Timestamp;
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

pub const API_VERSION: &str = "2021-08-06";
pub const AZURITE_ACCOUNT: &str = "devstoreaccount1";
/// Public Azurite emulator credential.
pub const AZURITE_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

pub fn create_container(
    client: &reqwest::blocking::Client,
    port: u16,
    container: &str,
) -> Result<(), String> {
    let account_key = Base64::decode_vec(AZURITE_KEY)
        .map_err(|_| "Azurite account key is not base64".to_owned())?;
    let endpoint = format!("http://127.0.0.1:{port}/{AZURITE_ACCOUNT}");
    let url = format!("{endpoint}/{container}");
    let query = [("restype".to_owned(), "container".to_owned())];
    let headers = sign(
        &account_key,
        AZURITE_ACCOUNT,
        "PUT",
        &url,
        &query,
        Timestamp::now(),
    )?;

    let full_url = format!("{url}?restype=container");
    let mut request = client.put(&full_url);
    for (name, value) in &headers {
        request = request.header(name.as_str(), value.as_str());
    }
    let response = request.send().map_err(|e| format!("Azurite PUT: {e}"))?;
    let status = response.status().as_u16();
    // 201 created; treat other 2xx as success for readiness.
    if (200..300).contains(&status) {
        Ok(())
    } else {
        Err(format!("Azurite Put Container HTTP {status}"))
    }
}

fn sign(
    account_key: &[u8],
    account: &str,
    method: &str,
    url: &str,
    query: &[(String, String)],
    now: Timestamp,
) -> Result<BTreeMap<String, String>, String> {
    let parsed = reqwest::Url::parse(url).map_err(|e| format!("url: {e}"))?;
    let date = now.strftime("%a, %d %b %Y %H:%M:%S GMT").to_string();
    let mut ms_headers = BTreeMap::new();
    ms_headers.insert("x-ms-date".to_owned(), date);
    ms_headers.insert("x-ms-version".to_owned(), API_VERSION.to_owned());

    let resource = canonical_resource(account, parsed.path(), query);
    let string_to_sign = string_to_sign(method, &ms_headers, &resource);
    let signature = signature(account_key, &string_to_sign)?;

    let mut headers = ms_headers;
    headers.insert(
        "authorization".to_owned(),
        format!("SharedKey {account}:{signature}"),
    );
    Ok(headers)
}

fn canonical_resource(account: &str, path: &str, query: &[(String, String)]) -> String {
    let mut resource = format!("/{account}{path}");
    let mut query = query.to_vec();
    query.sort();
    for (name, value) in query {
        resource.push_str(&format!("\n{}:{}", name.to_ascii_lowercase(), value));
    }
    resource
}

fn string_to_sign(method: &str, ms_headers: &BTreeMap<String, String>, resource: &str) -> String {
    let mut canonical_headers = String::new();
    for (name, value) in ms_headers {
        canonical_headers.push_str(&format!("{name}:{}\n", value.trim()));
    }
    // Empty Content-Length for body-less Put Container (same as product signer).
    format!("{method}\n\n\n\n\n\n\n\n\n\n\n\n{canonical_headers}{resource}")
}

fn signature(account_key: &[u8], string_to_sign: &str) -> Result<String, String> {
    let mut mac = HmacSha256::new_from_slice(account_key)
        .map_err(|_| "account key is invalid for HMAC".to_owned())?;
    mac.update(string_to_sign.as_bytes());
    Ok(Base64::encode_string(&mac.finalize().into_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn string_to_sign_matches_empty_put_layout() {
        let headers = BTreeMap::from([
            (
                "x-ms-date".to_owned(),
                "Mon, 02 Jan 2024 03:04:05 GMT".to_owned(),
            ),
            ("x-ms-version".to_owned(), API_VERSION.to_owned()),
        ]);
        let signed = string_to_sign(
            "PUT",
            &headers,
            "/devstoreaccount1/devstoreaccount1/axvora-live-test\nrestype:container",
        );
        assert_eq!(
            signed,
            "PUT\n\n\n\n\n\n\n\n\n\n\n\n\
             x-ms-date:Mon, 02 Jan 2024 03:04:05 GMT\n\
             x-ms-version:2021-08-06\n\
             /devstoreaccount1/devstoreaccount1/axvora-live-test\nrestype:container"
        );
    }

    #[test]
    fn canonical_resource_repeats_account_for_azurite_path_style() {
        assert_eq!(
            canonical_resource(
                "devstoreaccount1",
                "/devstoreaccount1/documents",
                &[("restype".to_owned(), "container".to_owned())],
            ),
            "/devstoreaccount1/devstoreaccount1/documents\nrestype:container"
        );
    }
}
