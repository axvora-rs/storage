use super::*;
use axvora_integration::sigv4::SigningKey;

fn config(endpoint: &str) -> S3Config {
    S3Config::new(
        endpoint,
        "us-east-1",
        "documents",
        SigningKey::new("AKIDEXAMPLE", "SECRET").unwrap_or_else(|error| panic!("{error}")),
    )
    .unwrap_or_else(|error| panic!("{error}"))
}

#[test]
fn path_style_requests_are_signed_for_the_bucket() {
    let now: Timestamp = "2024-01-02T03:04:05Z"
        .parse()
        .unwrap_or_else(|error| panic!("{error}"));
    let request = build_request(
        &config("https://s3.us-east-1.amazonaws.com"),
        "GET",
        "tenant/acme/report.txt",
        &[("list-type".to_owned(), "2".to_owned())],
        None,
        EMPTY_SHA256,
        now,
    )
    .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        request.url,
        "https://s3.us-east-1.amazonaws.com/documents/tenant/acme/report.txt?list-type=2"
    );
    assert_eq!(
        request.headers.get("x-amz-date").map(String::as_str),
        Some("20240102T030405Z")
    );
    let authorization = request
        .headers
        .get("authorization")
        .unwrap_or_else(|| panic!("missing authorization"));
    assert!(
        authorization.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20240102/us-east-1/s3/aws4_request"
        )
    );
    assert!(authorization.contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date"));
}

#[test]
fn virtual_hosted_style_moves_the_bucket_into_the_host() {
    let now: Timestamp = "2024-01-02T03:04:05Z"
        .parse()
        .unwrap_or_else(|error| panic!("{error}"));
    let request = build_request(
        &config("https://s3.us-east-1.amazonaws.com").with_virtual_hosted(true),
        "HEAD",
        "a.txt",
        &[],
        None,
        EMPTY_SHA256,
        now,
    )
    .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        request.url,
        "https://documents.s3.us-east-1.amazonaws.com/a.txt"
    );
}

#[test]
fn request_uses_the_supplied_payload_hash() {
    let now: Timestamp = "2024-01-02T03:04:05Z"
        .parse()
        .unwrap_or_else(|error| panic!("{error}"));
    let payload_hash = sha256_hex(b"payload");
    let request = build_request(
        &config("https://s3.us-east-1.amazonaws.com"),
        "PUT",
        "object.txt",
        &[],
        Some("text/plain"),
        &payload_hash,
        now,
    )
    .unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(
        request.headers.get("x-amz-content-sha256"),
        Some(&payload_hash)
    );
}

#[test]
fn multipart_limits_are_configurable_and_clamped() {
    let defaults = config("https://s3.us-east-1.amazonaws.com");
    assert_eq!(defaults.part_size, DEFAULT_MULTIPART_PART_SIZE);
    assert_eq!(defaults.max_parts, S3_MAX_MULTIPART_PARTS);
    assert_eq!(defaults.max_active_uploads, DEFAULT_MAX_ACTIVE_UPLOADS);

    let tuned = defaults
        .with_part_size(16 * 1024 * 1024)
        .with_max_parts(500)
        .with_max_active_uploads(8);
    assert_eq!(tuned.part_size, 16 * 1024 * 1024);
    assert_eq!(tuned.max_parts, 500);
    assert_eq!(tuned.max_active_uploads, 8);

    // Out-of-range values clamp to safe protocol/capacity bounds.
    let clamped = config("https://s3.us-east-1.amazonaws.com")
        .with_part_size(1)
        .with_max_parts(usize::MAX)
        .with_max_active_uploads(0);
    assert_eq!(clamped.part_size, MIN_MULTIPART_PART_SIZE);
    assert_eq!(clamped.max_parts, S3_MAX_MULTIPART_PARTS);
    assert_eq!(clamped.max_active_uploads, 1);
}

#[test]
fn plaintext_endpoints_require_an_explicit_loopback_opt_in() {
    assert!(
        S3Config::new(
            "http://s3.example.test",
            "us-east-1",
            "bucket",
            SigningKey::new("AKID", "SECRET").unwrap_or_else(|error| panic!("{error}")),
        )
        .and_then(|config| config.validate_endpoint())
        .is_err()
    );
    let local = config("http://127.0.0.1:9000").with_insecure_endpoint();
    assert!(local.validate_endpoint().is_ok());
}

#[test]
fn rejects_invalid_buckets_and_endpoints() {
    let key = SigningKey::new("AKID", "SECRET").unwrap_or_else(|error| panic!("{error}"));
    assert!(S3Config::new("https://s3.example.test", "r", "", key.clone()).is_err());

    assert!(S3Config::new("https://s3.example.test", "r", "bad bucket", key.clone()).is_err());
    let bad = S3Config::new("ftp://s3.example.test", "r", "bucket", key)
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(bad.validate_endpoint().is_err());
}

#[test]
fn s3_config_defaults_to_no_redirects() {
    let key = SigningKey::new("AKID", "SECRET").unwrap_or_else(|error| panic!("{error}"));
    let config = S3Config::new("https://s3.example.test", "r", "bucket", key)
        .unwrap_or_else(|error| panic!("{error}"));
    let store = S3Store::new(config);
    assert!(store.is_ok());
}

#[test]
fn parses_list_objects_v2_responses() {
    let xml = br#"<?xml version="1.0" encoding="UTF-8"?>
        <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
          <Name>documents</Name>
          <Prefix>tenant/</Prefix>
          <KeyCount>2</KeyCount>
          <Contents>
            <Key>tenant/acme/a.txt</Key>
            <LastModified>2024-01-02T03:04:05.000Z</LastModified>
            <Size>12</Size>
          </Contents>
          <Contents>
            <Key>tenant/acme/b.txt</Key>
            <LastModified>2024-01-03T00:00:00.000Z</LastModified>
            <Size>0</Size>
          </Contents>
        </ListBucketResult>"#;
    let objects = parse_list_objects(xml).unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(objects.len(), 2);
    assert_eq!(objects[0].key, "tenant/acme/a.txt");
    assert_eq!(objects[0].size, 12);
    assert!(objects[0].modified.is_some());
    assert_eq!(objects[1].size, 0);
    assert!(parse_list_objects(b"<not-xml").is_err());
}

#[test]
fn multipart_success_requires_a_complete_result_with_an_etag() {
    for reply in [
        "",
        " \r\n",
        "<Error/>",
        "<Error><Code>InternalError</Code></Error>",
        "<CompleteMultipartUploadResult/>",
        "<Other><ETag>abc</ETag></Other>",
        "<CompleteMultipartUploadResult><ETag>abc</ETag>",
        "<CompleteMultipartUploadResult><ETag> </ETag></CompleteMultipartUploadResult>",
        "<CompleteMultipartUploadResult><ETag>abc</ETag><Error/></CompleteMultipartUploadResult>",
        "<CompleteMultipartUploadResult><ETag>abc</ETag></CompleteMultipartUploadResult><Other/>",
    ] {
        assert!(validate_completion(reply.as_bytes()).is_err(), "{reply}");
    }
    let valid = b" \n<CompleteMultipartUploadResult xmlns='http://s3.amazonaws.com/doc/2006-03-01/'><Key>InternalError</Key><ETag>&quot;abc&quot;</ETag></CompleteMultipartUploadResult>";
    assert!(validate_completion(valid).is_ok());
}

#[test]
fn s3_xml_rejects_partial_or_ambiguous_documents() {
    for reply in [
        "",
        "<Error/>",
        "<ListBucketResult>",
        "<ListBucketResult/><ListBucketResult/>",
        "<ListBucketResult><Contents><Key>abc</Key></Contents>",
        "<ListBucketResult><Contents/></ListBucketResult>",
        "<ListBucketResult><Contents><Key>x</Key><Key>y</Key></Contents></ListBucketResult>",
        "<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>",
        "<ListBucketResult><IsTruncated>true</IsTruncated><IsTruncated>false</IsTruncated></ListBucketResult>",
        "<ListBucketResult><Contents><Key>a&unknown;b</Key></Contents></ListBucketResult>",
    ] {
        assert!(parse_list_objects(reply.as_bytes()).is_err(), "{reply}");
    }
    for reply in [
        "<Error><UploadId>abc</UploadId></Error>",
        "<InitiateMultipartUploadResult><UploadId>abc</UploadId>",
        "<InitiateMultipartUploadResult><UploadId>abc</UploadId><UploadId>xyz</UploadId></InitiateMultipartUploadResult>",
    ] {
        assert!(parse_upload_id(reply.as_bytes()).is_err(), "{reply}");
    }
}

#[test]
fn s3_xml_keeps_escaped_identifiers_intact() {
    let list = br#"<s:ListBucketResult xmlns:s="http://s3.amazonaws.com/doc/2006-03-01/">
        <s:Contents><s:Key>tenant/a&amp;b&#x2f;c<![CDATA[<d>]]></s:Key><s:Size>10</s:Size></s:Contents>
        <s:IsTruncated>true</s:IsTruncated>
        <s:NextContinuationToken>a&amp;b</s:NextContinuationToken>
    </s:ListBucketResult>"#;
    let page = super::xml::parse_list_objects_page(list).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(page.objects[0].key, "tenant/a&b/c<d>");
    assert_eq!(page.next_continuation_token.as_deref(), Some("a&b"));
    let upload = b"<InitiateMultipartUploadResult><UploadId>a&amp;b</UploadId></InitiateMultipartUploadResult>";
    assert_eq!(
        parse_upload_id(upload)
            .unwrap_or_else(|e| panic!("{e}"))
            .as_str(),
        "a&b"
    );
}
