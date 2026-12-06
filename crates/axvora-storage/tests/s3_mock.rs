//! Full request/response flow against an in-process mock S3 endpoint.
//!
//! No real S3 or MinIO server is needed: the mock speaks enough HTTP/1.1 to
//! exercise signing, streaming uploads (chunked), streamed downloads, HEAD,
//! DELETE, and ListObjectsV2 parsing. It also asserts that every request
//! carries a SigV4 authorization header.

#![cfg(feature = "s3")]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use axvora_integration::sigv4::SigningKey;
use axvora_storage::{
    ObjectStore, StorageError, bytes_stream,
    s3::{S3Config, S3Store},
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

type Objects = Arc<Mutex<BTreeMap<String, (Vec<u8>, String)>>>;
type Requests = Arc<Mutex<Vec<(String, String, String)>>>;

async fn read_request(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
) -> Result<(String, String, BTreeMap<String, String>), std::io::Error> {
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_owned();
    let target = parts.next().unwrap_or_default().to_owned();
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
    Ok((method, target, headers))
}

async fn read_chunked(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
) -> Result<Vec<u8>, std::io::Error> {
    let mut body = Vec::new();
    loop {
        let mut size_line = String::new();
        reader.read_line(&mut size_line).await?;
        let size = usize::from_str_radix(size_line.trim(), 16).unwrap_or(0);
        if size == 0 {
            let mut trailer = String::new();
            reader.read_line(&mut trailer).await?;
            return Ok(body);
        }
        let mut chunk = vec![0u8; size];
        reader.read_exact(&mut chunk).await?;
        body.extend_from_slice(&chunk);
        let mut crlf = [0u8; 2];
        reader.read_exact(&mut crlf).await?;
    }
}

async fn respond(
    stream: &mut tokio::net::tcp::OwnedWriteHalf,
    status: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> Result<(), std::io::Error> {
    let mut response = format!("HTTP/1.1 {status}\r\n");
    for (name, value) in headers {
        response.push_str(&format!("{name}: {value}\r\n"));
    }
    response.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    ));
    stream.write_all(response.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.flush().await
}

async fn serve(listener: TcpListener, objects: Objects, requests: Requests) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let objects = Arc::clone(&objects);
        let requests = Arc::clone(&requests);
        tokio::spawn(async move {
            let (read_half, mut stream) = stream.into_split();
            let mut reader = BufReader::new(read_half);
            let Ok((method, target, headers)) = read_request(&mut reader).await else {
                return;
            };
            requests.lock().unwrap_or_else(|e| e.into_inner()).push((
                method.clone(),
                target.clone(),
                headers.get("authorization").cloned().unwrap_or_default(),
            ));
            if !headers
                .get("authorization")
                .is_some_and(|value| value.starts_with("AWS4-HMAC-SHA256 Credential="))
            {
                let _ = respond(&mut stream, "403 Forbidden", &[], b"").await;
                return;
            }
            let path = target.split('?').next().unwrap_or_default().to_owned();
            let query = target
                .split_once('?')
                .map(|(_, query)| query.to_owned())
                .unwrap_or_default();
            match method.as_str() {
                "PUT" => {
                    let body = if headers
                        .get("transfer-encoding")
                        .is_some_and(|value| value.contains("chunked"))
                    {
                        read_chunked(&mut reader).await.unwrap_or_default()
                    } else if let Some(length) = headers.get("content-length") {
                        let mut body = vec![0u8; length.parse().unwrap_or(0)];
                        let _ = reader.read_exact(&mut body).await;
                        body
                    } else {
                        Vec::new()
                    };
                    let content_type = headers
                        .get("content-type")
                        .cloned()
                        .unwrap_or_else(|| "application/octet-stream".to_owned());
                    objects
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(path, (body, content_type));
                    let _ = respond(&mut stream, "200 OK", &[("ETag", "\"mock\"")], b"").await;
                }
                "GET" if query.is_empty() => {
                    let stored = objects
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get(&path)
                        .cloned();
                    match stored {
                        Some((body, content_type)) => {
                            let length = body.len().to_string();
                            let _ = respond(
                                &mut stream,
                                "200 OK",
                                &[
                                    ("Content-Type", content_type.as_str()),
                                    ("Content-Length", length.as_str()),
                                    ("Last-Modified", "Mon, 02 Jan 2024 03:04:05 GMT"),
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
                "GET" => {
                    let prefix = query
                        .split('&')
                        .find_map(|pair| pair.strip_prefix("prefix="))
                        .map(|value| value.replace("%2F", "/"))
                        .unwrap_or_default();
                    let mut xml = String::from(
                        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>",
                    );
                    for (key, (body, _)) in objects.lock().unwrap_or_else(|e| e.into_inner()).iter()
                    {
                        // Real S3 returns keys without the bucket name.
                        let key = key.trim_start_matches('/').trim_start_matches("documents/");
                        if key.contains(&prefix) || prefix.is_empty() {
                            xml.push_str(&format!(
                                "<Contents><Key>{key}</Key><LastModified>2024-01-02T03:04:05.000Z</LastModified><Size>{}</Size></Contents>",
                                body.len()
                            ));
                        }
                    }
                    xml.push_str("</ListBucketResult>");
                    let _ = respond(
                        &mut stream,
                        "200 OK",
                        &[("Content-Type", "application/xml")],
                        xml.as_bytes(),
                    )
                    .await;
                }
                "HEAD" => {
                    let stored = objects
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get(&path)
                        .cloned();
                    match stored {
                        Some((body, content_type)) => {
                            let length = body.len().to_string();
                            let _ = respond(
                                &mut stream,
                                "200 OK",
                                &[
                                    ("Content-Type", content_type.as_str()),
                                    ("Content-Length", length.as_str()),
                                ],
                                &[],
                            )
                            .await;
                        }
                        None => {
                            let _ = respond(&mut stream, "404 Not Found", &[], b"").await;
                        }
                    }
                }
                "DELETE" => {
                    objects
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&path);
                    let _ = respond(&mut stream, "204 No Content", &[], b"").await;
                }
                _ => {
                    let _ = respond(&mut stream, "405 Method Not Allowed", &[], b"").await;
                }
            }
        });
    }
}

#[tokio::test]
async fn s3_store_round_trips_against_a_mock_endpoint() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let port = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("{error}"))
        .port();
    let objects: Objects = Arc::new(Mutex::new(BTreeMap::new()));
    let requests: Requests = Arc::new(Mutex::new(Vec::new()));
    tokio::spawn(serve(listener, Arc::clone(&objects), Arc::clone(&requests)));

    let config = S3Config::new(
        format!("http://127.0.0.1:{port}"),
        "us-east-1",
        "documents",
        SigningKey::new("AKIDEXAMPLE", "SECRET").unwrap_or_else(|error| panic!("{error}")),
    )
    .unwrap_or_else(|error| panic!("{error}"))
    .with_insecure_endpoint();
    let store = S3Store::new(config).unwrap_or_else(|error| panic!("{error}"));
    let key = axvora_storage::ObjectKey::new("tenant/acme/report.txt")
        .unwrap_or_else(|error| panic!("{error}"));

    store
        .put(&key, Some("text/plain"), bytes_stream("hello s3"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let (meta, stream) = store
        .get(&key)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(meta.size, 8);
    assert_eq!(meta.content_type.as_deref(), Some("text/plain"));
    use futures_util::StreamExt as _;
    let mut stream = stream;
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        body.extend_from_slice(&chunk.unwrap_or_else(|error| panic!("{error}")));
    }
    assert_eq!(&body[..], b"hello s3");

    let head = store
        .head(&key)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(head.size, 8);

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
        store.get(&key).await,
        Err(StorageError::NotFound(_))
    ));

    let requests = requests.lock().unwrap_or_else(|e| e.into_inner());
    assert!(requests.len() >= 5);
    for (method, target, authorization) in requests.iter() {
        assert!(
            authorization.contains("/us-east-1/s3/aws4_request"),
            "{method} {target} was not scoped to S3 in us-east-1"
        );
    }
}
