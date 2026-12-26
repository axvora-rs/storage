//! Full request/response flow against an in-process mock Azure Blob endpoint.
//!
//! The mock emulates the block-blob protocol (`Put Block`, `Put Block List`),
//! reads, HEAD, DELETE, and container listing. Every request must carry a
//! `SharedKey` authorization header, `x-ms-date`, and `x-ms-version`.
//!
//! Live Azure (or Azurite) verification is not possible in this environment;
//! this test verifies the protocol our client speaks, not Azure's behavior.

#![cfg(feature = "azure")]

use std::collections::BTreeMap;
use std::io::Write as _;
use std::sync::{Arc, Mutex};

use axvora_storage::{
    ObjectStore, StorageError,
    azure::{API_VERSION, AzureBlobConfig, AzureBlobStore, base64_encode},
    bytes_stream,
};
use futures_util::StreamExt as _;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

type Objects = Arc<Mutex<BTreeMap<String, Vec<u8>>>>;
type Blocks = Arc<Mutex<BTreeMap<String, Vec<u8>>>>;
type Requests = Arc<Mutex<Vec<Captured>>>;

#[derive(Clone, Debug)]
struct Captured {
    method: String,
    path: String,
    query: BTreeMap<String, String>,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

async fn read_request(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
) -> Result<Captured, std::io::Error> {
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_owned();
    let target = parts.next().unwrap_or_default().to_owned();
    let (path, raw_query) = target.split_once('?').unwrap_or((&target, ""));
    let query = raw_query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            (name.to_owned(), value.to_owned())
        })
        .collect();
    let mut headers = BTreeMap::new();
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).await?;
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        if let Some((name, value)) = header.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }
    let length: usize = headers
        .get("content-length")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    let mut body = vec![0u8; length];
    if length > 0 {
        reader.read_exact(&mut body).await?;
    }
    Ok(Captured {
        method,
        path: path.to_owned(),
        query,
        headers,
        body,
    })
}

async fn respond(
    stream: &mut tokio::net::tcp::OwnedWriteHalf,
    status: &str,
    headers: &[(&str, String)],
    body: &[u8],
) -> Result<(), std::io::Error> {
    let mut response = format!("HTTP/1.1 {status}\r\n");
    for (name, value) in headers {
        response.push_str(&format!("{name}: {value}\r\n"));
    }
    response.push_str("Connection: close\r\n\r\n");
    stream.write_all(response.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.flush().await
}

/// Decodes percent-encoded query values so the mock sees the raw block id.
fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).unwrap_or("00");
            decoded.push(u8::from_str_radix(hex, 16).unwrap_or(0));
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

fn block_ids(xml: &[u8]) -> Vec<String> {
    let text = String::from_utf8_lossy(xml);
    text.split("<Latest>")
        .skip(1)
        .filter_map(|rest| rest.split("</Latest>").next().map(str::to_owned))
        .collect()
}

async fn serve(listener: TcpListener, objects: Objects, blocks: Blocks, requests: Requests) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let objects = Arc::clone(&objects);
        let blocks = Arc::clone(&blocks);
        let requests = Arc::clone(&requests);
        tokio::spawn(async move {
            let (read_half, mut stream) = stream.into_split();
            let mut reader = BufReader::new(read_half);
            let request = read_request(&mut reader)
                .await
                .unwrap_or_else(|error| panic!("{error}"));
            requests
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(request.clone());

            let authorized = request
                .headers
                .get("authorization")
                .is_some_and(|value| value.starts_with("SharedKey devstoreaccount1:"));
            if !authorized {
                let _ = respond(&mut stream, "403 Forbidden", &[], b"").await;
                return;
            }
            let comp = request.query.get("comp").map(String::as_str);
            match (request.method.as_str(), comp) {
                ("PUT", Some("container")) => {
                    let _ = respond(&mut stream, "201 Created", &[], b"").await;
                }
                ("PUT", _)
                    if request.query.get("restype").map(String::as_str) == Some("container") =>
                {
                    let _ = respond(&mut stream, "201 Created", &[], b"").await;
                }
                ("PUT", Some("block")) => {
                    let id = request
                        .query
                        .get("blockid")
                        .map(|value| percent_decode(value))
                        .unwrap_or_default();
                    blocks
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(id, request.body.clone());
                    let _ = respond(&mut stream, "201 Created", &[], b"").await;
                }
                ("PUT", Some("blocklist")) => {
                    let mut object = Vec::new();
                    for id in block_ids(&request.body) {
                        if let Some(block) =
                            blocks.lock().unwrap_or_else(|e| e.into_inner()).get(&id)
                        {
                            object.extend_from_slice(block);
                        }
                    }
                    objects
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(request.path.clone(), object);
                    let _ = respond(&mut stream, "201 Created", &[], b"").await;
                }
                ("GET", Some("list")) => {
                    let prefix = request
                        .query
                        .get("prefix")
                        .map(|value| percent_decode(value))
                        .unwrap_or_default();
                    let mut xml = String::from(
                        "<?xml version=\"1.0\" encoding=\"utf-8\"?><EnumerationResults><Blobs>",
                    );
                    for (path, body) in objects.lock().unwrap_or_else(|e| e.into_inner()).iter() {
                        let name = path
                            .split_once("/documents/")
                            .map(|(_, name)| name)
                            .unwrap_or(path.as_str());
                        if name.starts_with(&prefix) {
                            xml.push_str(&format!(
                                "<Blob><Name>{name}</Name><Properties><Last-Modified>Tue, 02 Jan 2024 03:04:05 GMT</Last-Modified><Content-Length>{}</Content-Length><Content-Type>text/plain</Content-Type></Properties></Blob>",
                                body.len()
                            ));
                        }
                    }
                    xml.push_str("</Blobs></EnumerationResults>");
                    let _ = respond(
                        &mut stream,
                        "200 OK",
                        &[("Content-Type", "application/xml".to_owned())],
                        xml.as_bytes(),
                    )
                    .await;
                }
                ("GET", _) => {
                    let stored = objects
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get(&request.path)
                        .cloned();
                    match stored {
                        Some(body) => {
                            let _ = respond(
                                &mut stream,
                                "200 OK",
                                &[
                                    ("Content-Type", "text/plain".to_owned()),
                                    ("Content-Length", body.len().to_string()),
                                    ("Last-Modified", "Tue, 02 Jan 2024 03:04:05 GMT".to_owned()),
                                ],
                                &body,
                            )
                            .await;
                        }
                        None => {
                            let _ = respond(&mut stream, "404 Not Found", &[], b"").await;
                        }
                    }
                }
                ("HEAD", _) => {
                    let stored = objects
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get(&request.path)
                        .cloned();
                    match stored {
                        Some(body) => {
                            let _ = respond(
                                &mut stream,
                                "200 OK",
                                &[
                                    ("Content-Type", "text/plain".to_owned()),
                                    ("Content-Length", body.len().to_string()),
                                ],
                                b"",
                            )
                            .await;
                        }
                        None => {
                            let _ = respond(&mut stream, "404 Not Found", &[], b"").await;
                        }
                    }
                }
                ("DELETE", _) => {
                    objects
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&request.path);
                    let _ = respond(&mut stream, "202 Accepted", &[], b"").await;
                }
                _ => {
                    let _ = respond(&mut stream, "400 Bad Request", &[], b"").await;
                }
            }
        });
    }
}

#[tokio::test]
async fn azure_store_streams_blocks_and_round_trips() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let port = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("{error}"))
        .port();
    let objects: Objects = Arc::new(Mutex::new(BTreeMap::new()));
    let blocks: Blocks = Arc::new(Mutex::new(BTreeMap::new()));
    let requests: Requests = Arc::new(Mutex::new(Vec::new()));
    tokio::spawn(serve(
        listener,
        Arc::clone(&objects),
        Arc::clone(&blocks),
        Arc::clone(&requests),
    ));

    let key_base64 = base64_encode(b"super-secret-key");
    let config = AzureBlobConfig::new(
        format!("http://127.0.0.1:{port}/devstoreaccount1"),
        "devstoreaccount1",
        "documents",
        &key_base64,
    )
    .unwrap_or_else(|error| panic!("{error}"))
    .with_insecure_endpoint()
    .with_block_size(1024);
    let store = AzureBlobStore::new(config).unwrap_or_else(|error| panic!("{error}"));
    let key = axvora_storage::ObjectKey::new("tenant/acme/report.txt")
        .unwrap_or_else(|error| panic!("{error}"));

    // 2500 bytes: two full 1024-byte blocks plus a remainder.
    let content: Vec<u8> = (0..2500).map(|index| (index % 251) as u8).collect();
    let meta = store
        .put(&key, Some("text/plain"), bytes_stream(content.clone()))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(meta.size, 2500);

    let (meta, stream) = store
        .get(&key)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(meta.size, 2500);
    assert_eq!(meta.content_type.as_deref(), Some("text/plain"));
    let mut stream = stream;
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        body.extend_from_slice(&chunk.unwrap_or_else(|error| panic!("{error}")));
    }
    assert_eq!(body, content, "block upload must preserve the exact bytes");

    let head = store
        .head(&key)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(head.size, 2500);

    let listed = store
        .list(Some("tenant/acme"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].key, "tenant/acme/report.txt");

    store
        .delete(&key)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(matches!(
        store.head(&key).await,
        Err(StorageError::NotFound(_))
    ));

    let requests = requests.lock().unwrap_or_else(|e| e.into_inner());
    let block_uploads = requests
        .iter()
        .filter(|request| request.query.get("comp").map(String::as_str) == Some("block"))
        .count();
    assert_eq!(block_uploads, 3, "2500 bytes at 1024 per block");
    assert!(requests.iter().any(|request| {
        request.query.get("comp").map(String::as_str) == Some("blocklist")
            && request
                .headers
                .get("x-ms-blob-content-type")
                .map(String::as_str)
                == Some("text/plain")
    }));
    let mut signatures = Vec::new();
    for request in requests.iter() {
        assert_eq!(
            request.headers.get("x-ms-version").map(String::as_str),
            Some(API_VERSION)
        );
        assert!(request.headers.contains_key("x-ms-date"));
        let signature = request
            .headers
            .get("authorization")
            .and_then(|value| value.split_once(':'))
            .map(|(_, signature)| signature.to_owned())
            .unwrap_or_default();
        assert_eq!(signature.len(), 44, "HMAC-SHA256 in base64");
        signatures.push(signature);
    }
    signatures.sort();
    signatures.dedup();
    assert!(
        signatures.len() > 1,
        "each request must be signed over its own method, path, and headers"
    );

    let mut stdout = std::io::stdout();
    let _ = writeln!(
        stdout,
        "captured {} Azure requests with {} distinct signatures",
        requests.len(),
        signatures.len()
    );
}

/// A server that always answers 307 with a cross-host `Location`. With the
/// default `Policy::none()` the client must surface an error and must not
/// issue a second request.
async fn serve_redirect(listener: TcpListener, requests: Requests) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let requests = Arc::clone(&requests);
        tokio::spawn(async move {
            let (read_half, mut stream) = stream.into_split();
            let mut reader = BufReader::new(read_half);
            let Ok(request) = read_request(&mut reader).await else {
                return;
            };
            requests
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(request);
            let _ = respond(
                &mut stream,
                "307 Temporary Redirect",
                &[
                    (
                        "Location",
                        "http://evil.example.test/devstoreaccount1/documents?tenant/acme/secret.txt"
                            .to_string(),
                    ),
                    ("Content-Length", "0".to_string()),
                ],
                b"",
            )
            .await;
        });
    }
}

#[tokio::test]
async fn azure_default_policy_rejects_redirect_without_forwarding_credentials() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let port = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("{error}"))
        .port();
    let requests: Requests = Arc::new(Mutex::new(Vec::new()));
    tokio::spawn(serve_redirect(listener, Arc::clone(&requests)));

    let key_base64 = base64_encode(b"super-secret-key");
    let config = AzureBlobConfig::new(
        format!("http://127.0.0.1:{port}/devstoreaccount1"),
        "devstoreaccount1",
        "documents",
        &key_base64,
    )
    .unwrap_or_else(|error| panic!("{error}"))
    .with_insecure_endpoint();
    let store = AzureBlobStore::new(config).unwrap_or_else(|error| panic!("{error}"));
    let key = axvora_storage::ObjectKey::new("tenant/acme/secret.txt")
        .unwrap_or_else(|error| panic!("{error}"));
    let result = store.head(&key).await;
    assert!(
        result.is_err(),
        "redirect response must surface as an error"
    );
    let seen = requests.lock().unwrap_or_else(|e| e.into_inner());
    assert_eq!(seen.len(), 1, "client must not follow the redirect");
}
