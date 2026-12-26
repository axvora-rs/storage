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

async fn serve_multipart_failure(
    listener: TcpListener,
    requests: Requests,
    abort_status: &'static str,
) {
    for _ in 0..3 {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let (read_half, mut stream) = stream.into_split();
        let mut reader = BufReader::new(read_half);
        let Ok((method, target, headers)) = read_request(&mut reader).await else {
            return;
        };
        requests
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push((method.clone(), target.clone(), String::new()));
        match method.as_str() {
            "POST" => {
                let body = b"<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>";
                let _ = respond(&mut stream, "200 OK", &[], body).await;
            }
            "PUT" => {
                if headers
                    .get("transfer-encoding")
                    .is_some_and(|value| value.contains("chunked"))
                {
                    if read_chunked(&mut reader).await.is_err() {
                        return;
                    }
                } else if let Some(length) = headers.get("content-length") {
                    let Ok(length) = length.parse::<usize>() else {
                        return;
                    };
                    let mut body = vec![0; length];
                    if reader.read_exact(&mut body).await.is_err() {
                        return;
                    }
                }
                let _ = respond(&mut stream, "500 Internal Server Error", &[], b"").await;
            }
            "DELETE" => {
                let _ = respond(&mut stream, abort_status, &[], b"").await;
            }
            _ => {
                let _ = respond(&mut stream, "405 Method Not Allowed", &[], b"").await;
            }
        }
    }
}

async fn serve_multipart_cancellation(
    listener: TcpListener,
    requests: Requests,
    part_received: tokio::sync::oneshot::Sender<()>,
    release_part: tokio::sync::oneshot::Receiver<()>,
) {
    let mut part_received = Some(part_received);
    let mut release_part = Some(release_part);
    for _ in 0..3 {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let (read_half, mut stream) = stream.into_split();
        let mut reader = BufReader::new(read_half);
        let Ok((method, target, headers)) = read_request(&mut reader).await else {
            return;
        };
        requests
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push((method.clone(), target.clone(), String::new()));
        match method.as_str() {
            "POST" => {
                let body = b"<InitiateMultipartUploadResult><UploadId>upload-cancel</UploadId></InitiateMultipartUploadResult>";
                let _ = respond(&mut stream, "200 OK", &[], body).await;
            }
            "PUT" => {
                if headers
                    .get("transfer-encoding")
                    .is_some_and(|value| value.contains("chunked"))
                {
                    if read_chunked(&mut reader).await.is_err() {
                        return;
                    }
                } else if let Some(length) = headers.get("content-length") {
                    let Ok(length) = length.parse::<usize>() else {
                        return;
                    };
                    let mut body = vec![0; length];
                    if reader.read_exact(&mut body).await.is_err() {
                        return;
                    }
                }
                if let Some(part_received) = part_received.take() {
                    let _ = part_received.send(());
                }
                let released = if let Some(release_part) = release_part.take() {
                    release_part.await.is_ok()
                } else {
                    true
                };
                if !released {
                    return;
                }
                let _ = respond(&mut stream, "200 OK", &[("ETag", "\"part\"")], b"").await;
            }
            "DELETE" => {
                let _ = respond(&mut stream, "204 No Content", &[], b"").await;
            }
            _ => {
                let _ = respond(&mut stream, "405 Method Not Allowed", &[], b"").await;
            }
        }
    }
}

fn cancellation_test_store(port: u16) -> S3Store {
    let config = S3Config::new(
        format!("http://127.0.0.1:{port}"),
        "us-east-1",
        "documents",
        SigningKey::new("AKIDEXAMPLE", "SECRET").unwrap_or_else(|error| panic!("{error}")),
    )
    .unwrap_or_else(|error| panic!("{error}"))
    .with_insecure_endpoint();
    S3Store::new(config).unwrap_or_else(|error| panic!("{error}"))
}

#[tokio::test]
async fn cancelling_upload_caller_aborts_multipart_during_store_shutdown() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let port = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("{error}"))
        .port();
    let requests: Requests = Arc::new(Mutex::new(Vec::new()));
    let (part_tx, part_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(serve_multipart_cancellation(
        listener,
        Arc::clone(&requests),
        part_tx,
        release_rx,
    ));

    let store = cancellation_test_store(port);
    let key = axvora_storage::ObjectKey::new("tenant/acme/cancel.bin")
        .unwrap_or_else(|error| panic!("{error}"));
    let upload_store = store.clone();
    let caller = tokio::spawn(async move {
        upload_store
            .put(&key, None, bytes_stream(vec![b'x'; 8 * 1024 * 1024 + 1]))
            .await
    });
    part_rx.await.unwrap_or_else(|error| panic!("{error}"));
    caller.abort();
    let _ = caller.await;
    let _ = release_tx.send(());

    store
        .shutdown()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    {
        let requests = requests.lock().unwrap_or_else(|error| error.into_inner());
        assert_eq!(
            requests
                .iter()
                .map(|request| request.0.as_str())
                .collect::<Vec<_>>(),
            ["POST", "PUT", "DELETE"]
        );
        assert!(requests[2].1.contains("uploadId=upload-cancel"));
    }
    let rejected_key = axvora_storage::ObjectKey::new("tenant/acme/rejected.bin")
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(matches!(
        store
            .put(&rejected_key, None, bytes_stream("not accepted"))
            .await,
        Err(StorageError::ShuttingDown)
    ));
}

#[tokio::test]
async fn shutdown_cancels_and_joins_active_multipart_uploads() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let port = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("{error}"))
        .port();
    let requests: Requests = Arc::new(Mutex::new(Vec::new()));
    let (part_tx, part_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(serve_multipart_cancellation(
        listener,
        Arc::clone(&requests),
        part_tx,
        release_rx,
    ));

    let store = cancellation_test_store(port);
    let key = axvora_storage::ObjectKey::new("tenant/acme/shutdown.bin")
        .unwrap_or_else(|error| panic!("{error}"));
    let upload_store = store.clone();
    let upload = tokio::spawn(async move {
        upload_store
            .put(&key, None, bytes_stream(vec![b'x'; 8 * 1024 * 1024 + 1]))
            .await
    });
    part_rx.await.unwrap_or_else(|error| panic!("{error}"));

    let shutdown_store = store.clone();
    let shutdown = tokio::spawn(async move { shutdown_store.shutdown().await });
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    shutdown.abort();
    let _ = shutdown.await;
    let _ = release_tx.send(());
    store
        .shutdown()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(matches!(
        upload.await.unwrap_or_else(|error| panic!("{error}")),
        Err(StorageError::Cancelled)
    ));

    let requests = requests.lock().unwrap_or_else(|error| error.into_inner());
    assert_eq!(
        requests
            .iter()
            .map(|request| request.0.as_str())
            .collect::<Vec<_>>(),
        ["POST", "PUT", "DELETE"]
    );
    assert!(requests[2].1.contains("uploadId=upload-cancel"));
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

#[tokio::test]
async fn multipart_upload_failure_attempts_abort() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let port = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("{error}"))
        .port();
    let requests: Requests = Arc::new(Mutex::new(Vec::new()));
    tokio::spawn(serve_multipart_failure(
        listener,
        Arc::clone(&requests),
        "204 No Content",
    ));

    let config = S3Config::new(
        format!("http://127.0.0.1:{port}"),
        "us-east-1",
        "documents",
        SigningKey::new("AKIDEXAMPLE", "SECRET").unwrap_or_else(|error| panic!("{error}")),
    )
    .unwrap_or_else(|error| panic!("{error}"))
    .with_insecure_endpoint();
    let store = S3Store::new(config).unwrap_or_else(|error| panic!("{error}"));
    let key = axvora_storage::ObjectKey::new("tenant/acme/large.bin")
        .unwrap_or_else(|error| panic!("{error}"));
    let payload = vec![b'x'; 8 * 1024 * 1024 + 1];

    assert!(store.put(&key, None, bytes_stream(payload)).await.is_err());
    let requests = requests.lock().unwrap_or_else(|error| error.into_inner());
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].0, "POST");
    assert_eq!(requests[1].0, "PUT");
    assert_eq!(requests[2].0, "DELETE");
    assert!(requests[2].1.contains("uploadId=upload-1"));
}

#[tokio::test]
async fn multipart_abort_failure_is_reported_with_upload_failure() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let port = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("{error}"))
        .port();
    let requests: Requests = Arc::new(Mutex::new(Vec::new()));
    tokio::spawn(serve_multipart_failure(
        listener,
        Arc::clone(&requests),
        "500 Internal Server Error",
    ));

    let config = S3Config::new(
        format!("http://127.0.0.1:{port}"),
        "us-east-1",
        "documents",
        SigningKey::new("AKIDEXAMPLE", "SECRET").unwrap_or_else(|error| panic!("{error}")),
    )
    .unwrap_or_else(|error| panic!("{error}"))
    .with_insecure_endpoint();
    let store = S3Store::new(config).unwrap_or_else(|error| panic!("{error}"));
    let key = axvora_storage::ObjectKey::new("tenant/acme/large.bin")
        .unwrap_or_else(|error| panic!("{error}"));
    let payload = vec![b'x'; 8 * 1024 * 1024 + 1];

    assert!(matches!(
        store.put(&key, None, bytes_stream(payload)).await,
        Err(StorageError::CleanupFailed { .. })
    ));
    let requests = requests.lock().unwrap_or_else(|error| error.into_inner());
    assert_eq!(
        requests.last().map(|request| request.0.as_str()),
        Some("DELETE")
    );
}

#[tokio::test]
async fn dropping_a_stalled_download_releases_the_connection()
-> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let store = cancellation_test_store(listener.local_addr()?.port());
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await?;
        let (reader, mut writer) = socket.into_split();
        let mut reader = BufReader::new(reader);
        read_request(&mut reader).await?;
        writer
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 42\r\n\r\n")
            .await?;
        // Never send the payload. A detached producer waiting for it keeps this socket alive.
        reader.read(&mut [0]).await
    });
    let key = axvora_storage::ObjectKey::new("tenant/acme/stall.bin")?;
    let (_, stream) = store.get(&key).await?;
    drop(stream);
    let read = tokio::time::timeout(std::time::Duration::from_secs(2), server).await??;
    assert!(
        matches!(read, Ok(0))
            || read.is_err_and(|e| e.kind() == std::io::ErrorKind::ConnectionReset)
    );
    Ok(())
}

#[tokio::test]
async fn oversized_list_is_rejected_before_waiting_for_payload()
-> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let store = cancellation_test_store(listener.local_addr()?.port());
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await?;
        let (reader, mut writer) = socket.into_split();
        read_request(&mut BufReader::new(reader)).await?;
        writer
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 16777217\r\n\r\n")
            .await
    });
    let result = store.list(None).await;
    server.await??;
    let err = result.err().unwrap_or_else(|| panic!("expected error"));
    let source = std::error::Error::source(&err)
        .map(|s| s.to_string())
        .unwrap_or_default();
    assert!(
        source.contains("byte limit") || err.to_string().contains("byte limit"),
        "{err} / {source}"
    );
    Ok(())
}

#[tokio::test]
async fn provider_5xx_returns_typed_error_not_panic() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let port = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("{error}"))
        .port();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let (read_half, mut write_half) = stream.into_split();
            let mut reader = BufReader::new(read_half);
            let _ = read_request(&mut reader).await;
            let _ = respond(
                &mut write_half,
                "503 Service Unavailable",
                &[],
                b"unavailable",
            )
            .await;
        }
    });

    let config = S3Config::new(
        format!("http://127.0.0.1:{port}"),
        "us-east-1",
        "documents",
        SigningKey::new("AKIDEXAMPLE", "SECRET").unwrap_or_else(|error| panic!("{error}")),
    )
    .unwrap_or_else(|error| panic!("{error}"))
    .with_insecure_endpoint();
    let store = S3Store::new(config).unwrap_or_else(|error| panic!("{error}"));
    let key = axvora_storage::ObjectKey::new("tenant/acme/file.txt")
        .unwrap_or_else(|error| panic!("{error}"));

    let err = store
        .get(&key)
        .await
        .err()
        .unwrap_or_else(|| panic!("expected error"));
    let msg = err.to_string();
    assert!(!msg.is_empty(), "error should have message: {msg}");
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
            let Ok((method, target, headers)) = read_request(&mut reader).await else {
                return;
            };
            requests.lock().unwrap_or_else(|e| e.into_inner()).push((
                method,
                target,
                headers.get("authorization").cloned().unwrap_or_default(),
            ));
            let _ = respond(
                &mut stream,
                "307 Temporary Redirect",
                &[(
                    "Location",
                    "http://evil.example.test/tenant/acme/secret.txt",
                )],
                b"",
            )
            .await;
        });
    }
}

#[tokio::test]
async fn s3_default_policy_rejects_redirect_without_forwarding_credentials() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let port = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("{error}"))
        .port();
    let requests: Requests = Arc::new(Mutex::new(Vec::new()));
    tokio::spawn(serve_redirect(listener, Arc::clone(&requests)));

    let store = cancellation_test_store(port);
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
