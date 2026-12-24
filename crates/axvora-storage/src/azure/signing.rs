//! Shared Key canonicalization and encoding helpers for Azure Blob.

use base64ct::{Base64, Encoding};
use url::Url;

pub(super) fn canonical_resource(account: &str, url: &Url, query: &[(String, String)]) -> String {
    // The encoded URI path is always appended. In path-style Azurite URLs
    // this intentionally repeats the account name, as required by Shared Key.
    let mut resource = format!("/{account}{}", url.path());
    let mut query = query.to_vec();
    query.sort();
    for (name, value) in query {
        resource.push_str(&format!("\n{}:{}", name.to_ascii_lowercase(), value));
    }
    resource
}

pub(super) fn canonical_query(query: &[(String, String)]) -> String {
    let mut query = query.to_vec();
    query.sort();
    query
        .into_iter()
        .map(|(name, value)| format!("{}={}", percent_encode(&name), percent_encode(&value)))
        .collect::<Vec<_>>()
        .join("&")
}

fn percent_encode(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                encoded.push(char::from(byte));
            }
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

/// Standard base64 with padding (RFC 4648 §4).
pub fn base64_encode(bytes: &[u8]) -> String {
    // Keep base64ct's length multiplication in range and padding on the final chunk.
    const MAX_CHUNK: usize = usize::MAX / 4 / 3 * 3;
    bytes.chunks(MAX_CHUNK).map(Base64::encode_string).collect()
}

/// Decodes canonical padded Base64, returning `None` for malformed encodings.
pub fn base64_decode(value: &str) -> Option<Vec<u8>> {
    Base64::decode_vec(value).ok()
}

pub(super) fn block_id(index: u32) -> String {
    base64_encode(format!("block-{index:05}").as_bytes())
}
