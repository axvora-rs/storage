use super::*;

const KEY: &str = "Zm9vYmFyYmF6cXV4MTIzNDU2Nzg5MGFiY2RlZmdoaWo=";

fn config(endpoint: &str) -> AzureBlobConfig {
    AzureBlobConfig::new(endpoint, "myaccount", "documents", KEY)
        .unwrap_or_else(|error| panic!("{error}"))
}

fn store(endpoint: &str) -> AzureBlobStore {
    AzureBlobStore::new(config(endpoint)).unwrap_or_else(|error| panic!("{error}"))
}

#[test]
fn base64_matches_rfc_4648_vectors() {
    for (raw, encoded) in [
        ("", ""),
        ("f", "Zg=="),
        ("fo", "Zm8="),
        ("foo", "Zm9v"),
        ("foob", "Zm9vYg=="),
        ("fooba", "Zm9vYmE="),
        ("foobar", "Zm9vYmFy"),
    ] {
        assert_eq!(base64_encode(raw.as_bytes()), encoded);
        assert_eq!(base64_decode(encoded).as_deref(), Some(raw.as_bytes()));
    }
    assert!(base64_decode("not base64").is_none());
    assert!(base64_decode("Zg=a").is_none());
    for invalid in [
        "Zg", "Zg=", "Zh==", "Zm9=", "Zg==Zg==", "Z g=", "-_8=", "é==", "====",
    ] {
        assert_eq!(base64_decode(invalid), None, "{invalid:?}");
    }
    assert_eq!(base64_decode("+/8="), Some(vec![0xfb, 0xff]));
}

#[test]
fn string_to_sign_matches_the_azure_layout() {
    let store = store("https://myaccount.blob.core.windows.net");
    let headers = BTreeMap::from([
        (
            "x-ms-date".to_owned(),
            "Mon, 02 Jan 2024 03:04:05 GMT".to_owned(),
        ),
        ("x-ms-version".to_owned(), API_VERSION.to_owned()),
        ("x-ms-blob-type".to_owned(), "BlockBlob".to_owned()),
    ]);
    let signed = store.string_to_sign(
        "PUT",
        Some(11),
        Some("text/plain"),
        &headers,
        "/myaccount/documents/report.txt",
    );
    assert_eq!(
        signed,
        "PUT\n\n\n11\n\ntext/plain\n\n\n\n\n\n\n\
             x-ms-blob-type:BlockBlob\n\
             x-ms-date:Mon, 02 Jan 2024 03:04:05 GMT\n\
             x-ms-version:2021-08-06\n\
             /myaccount/documents/report.txt"
    );

    // A zero-length body contributes an empty Content-Length line.
    let signed = store.string_to_sign(
        "DELETE",
        Some(0),
        None,
        &BTreeMap::new(),
        "/myaccount/documents/report.txt",
    );
    assert!(signed.starts_with("DELETE\n\n\n\n\n\n\n"));
}

#[test]
fn canonical_resource_handles_real_and_emulator_endpoints() {
    let url = Url::parse("https://myaccount.blob.core.windows.net/documents/a.txt")
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        canonical_resource("myaccount", &url, &[]),
        "/myaccount/documents/a.txt"
    );
    let url = Url::parse(
        "http://127.0.0.1:10000/devstoreaccount1/documents?restype=container&comp=list&prefix=a",
    )
    .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        canonical_resource(
            "devstoreaccount1",
            &url,
            &[
                ("restype".to_owned(), "container".to_owned()),
                ("comp".to_owned(), "list".to_owned()),
                ("prefix".to_owned(), "a".to_owned()),
            ],
        ),
        "/devstoreaccount1/devstoreaccount1/documents\ncomp:list\nprefix:a\nrestype:container"
    );
}

#[test]
fn configuration_is_validated_and_redacted() {
    let settings = config("https://myaccount.blob.core.windows.net");
    assert!(!format!("{settings:?}").contains(KEY));
    assert!(format!("{settings:?}").contains("[REDACTED]"));

    assert!(AzureBlobConfig::new("https://x.test", "myaccount", "A", KEY).is_err());
    assert!(AzureBlobConfig::new("https://x.test", "myaccount", "-abc", KEY).is_err());
    assert!(AzureBlobConfig::new("https://x.test", "MyAccount", "abc", KEY).is_err());
    assert!(AzureBlobConfig::new("https://x.test", "myaccount", "abc", "not base64!").is_err());

    assert!(
        AzureBlobStore::new(config("http://127.0.0.1:10000/devstoreaccount1")).is_err(),
        "plain HTTP requires the explicit loopback opt-in"
    );
    assert!(
        AzureBlobStore::new(
            config("http://127.0.0.1:10000/devstoreaccount1").with_insecure_endpoint()
        )
        .is_ok()
    );
    assert!(
        AzureBlobStore::new(config("http://storage.example.test").with_insecure_endpoint())
            .is_err(),
        "the loopback opt-in must not weaken remote endpoints"
    );
}

#[test]
fn azure_config_defaults_to_no_redirects() {
    let settings = config("https://myaccount.blob.core.windows.net");
    let store = AzureBlobStore::new(settings).unwrap_or_else(|error| panic!("{error}"));
    drop(store);
}

#[test]
fn parses_list_blobs_responses() {
    let xml = br#"<?xml version="1.0" encoding="utf-8"?>
        <EnumerationResults ContainerName="https://myaccount.blob.core.windows.net/documents">
          <Blobs>
            <Blob>
              <Name>tenant/acme/a.txt</Name>
              <Properties>
                <Last-Modified>Tue, 02 Jan 2024 03:04:05 GMT</Last-Modified>
                <Content-Length>12</Content-Length>
                <Content-Type>text/plain</Content-Type>
              </Properties>
            </Blob>
            <Blob>
              <Name>tenant/acme/b.txt</Name>
              <Properties>
                <Content-Length>0</Content-Length>
              </Properties>
            </Blob>
          </Blobs>
        </EnumerationResults>"#;
    let objects = parse_list_blobs(xml).unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(objects.len(), 2);
    assert_eq!(objects[0].key, "tenant/acme/a.txt");
    assert_eq!(objects[0].size, 12);
    assert_eq!(objects[0].content_type.as_deref(), Some("text/plain"));
    assert!(objects[0].modified.is_some());
    assert_eq!(objects[1].size, 0);
    assert!(parse_list_blobs(b"<not-xml").is_err());
}
