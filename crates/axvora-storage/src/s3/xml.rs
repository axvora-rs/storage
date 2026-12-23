use super::UploadedPart;
use jiff::Timestamp;
mod document;
use document::{invalid, Document};
use sha2::{Digest, Sha256};

use crate::{ObjectKey, ObjectMeta, StorageError};

pub(crate) fn object_meta(key: &ObjectKey, response: &reqwest::Response) -> ObjectMeta {
    ObjectMeta {
        key: key.as_str().to_owned(),
        size: response
            .headers()
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok())
            .unwrap_or_default(),
        modified: response
            .headers()
            .get(reqwest::header::LAST_MODIFIED)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<Timestamp>().ok()),
        content_type: response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
    }
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(crate) fn parse_upload_id(xml: &[u8]) -> Result<String, StorageError> {
    required_field(xml, "InitiateMultipartUploadResult", "UploadId")
}

fn required_field(xml: &[u8], root: &str, name: &str) -> Result<String, StorageError> {
    let mut doc = Document::open(xml, root)?;
    let mut value = None;
    doc.children(|doc, tag| {
        if tag == name {
            doc.field(&mut value)
        } else {
            doc.skip()
        }
    })?;
    doc.finish()?;
    value
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(invalid)
}

pub(super) fn multipart_completion_xml(parts: &[UploadedPart]) -> String {
    let mut xml = String::from("<CompleteMultipartUpload>");
    for part in parts {
        let etag = quick_xml::escape::escape(&part.etag);
        xml.push_str(&format!(
            "<Part><PartNumber>{}</PartNumber><ETag>{etag}</ETag></Part>",
            part.number
        ));
    }
    xml.push_str("</CompleteMultipartUpload>");
    xml
}

// S3 can report a failed upload inside an HTTP 200 response.
pub(super) fn validate_completion(xml: &[u8]) -> Result<(), StorageError> {
    required_field(xml, "CompleteMultipartUploadResult", "ETag").map(drop)
}

/// Parses a `ListObjectsV2` XML response into object metadata.
pub fn parse_list_objects(xml: &[u8]) -> Result<Vec<ObjectMeta>, StorageError> {
    Ok(parse_list_objects_page(xml)?.objects)
}

pub(super) struct ListObjectsPage {
    pub objects: Vec<ObjectMeta>,
    pub next_continuation_token: Option<String>,
}

pub(super) fn parse_list_objects_page(xml: &[u8]) -> Result<ListObjectsPage, StorageError> {
    let mut doc = Document::open(xml, "ListBucketResult")?;
    let mut objects = Vec::new();
    let mut truncated = None;
    let mut next_continuation_token = None;
    doc.children(|doc, tag| match tag {
        "Contents" => {
            objects.push(read_object(doc)?);
            Ok(())
        }
        "IsTruncated" => doc.field(&mut truncated),
        "NextContinuationToken" => doc.field(&mut next_continuation_token),
        _ => doc.skip(),
    })?;
    doc.finish()?;
    let is_truncated = truncated
        .as_deref()
        .unwrap_or("false")
        .parse::<bool>()
        .map_err(|error| {
            StorageError::protocol(
                "list s3 objects",
                format!("invalid S3 truncation flag: {error}"),
            )
        })?;
    if is_truncated
        && next_continuation_token
            .as_deref()
            .is_none_or(|t| t.trim().is_empty())
    {
        return Err(StorageError::protocol(
            "list s3 objects",
            "S3 object listing was truncated without a usable continuation token",
        ));
    }
    Ok(ListObjectsPage {
        objects,
        next_continuation_token: is_truncated.then_some(next_continuation_token).flatten(),
    })
}

fn read_object(doc: &mut Document<'_>) -> Result<ObjectMeta, StorageError> {
    let (mut key, mut size, mut modified) = (None, None, None);
    doc.children(|doc, tag| match tag {
        "Key" => doc.field(&mut key),
        "Size" => doc.field(&mut size),
        "LastModified" => doc.field(&mut modified),
        _ => doc.skip(),
    })?;
    Ok(ObjectMeta {
        key: key.filter(|value| !value.is_empty()).ok_or_else(invalid)?,
        size: size.as_deref().unwrap_or("0").parse().map_err(|error| {
            StorageError::protocol(
                "parse s3 list response",
                format!("invalid S3 object size: {error}"),
            )
        })?,
        modified: modified.and_then(|value| value.parse::<Timestamp>().ok()),
        content_type: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_objects_rejects_truncated_response_without_continuation_token() {
        let xml = br#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>"#;
        let err = match parse_list_objects_page(xml) {
            Ok(_) => panic!("missing continuation token must fail"),
            Err(err) => err,
        };
        assert!(matches!(
            err,
            StorageError::Io {
                operation: "list s3 objects",
                ..
            }
        ));
        assert!(err.to_string().contains("list s3 objects"));
    }

    #[test]
    fn list_objects_rejects_invalid_truncation_flag() {
        let xml = br#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>maybe</IsTruncated></ListBucketResult>"#;
        let err = match parse_list_objects_page(xml) {
            Ok(_) => panic!("invalid flag must fail"),
            Err(err) => err,
        };
        assert!(matches!(err, StorageError::Io { .. }));
    }

    #[test]
    fn completion_requires_etag() {
        let xml = br#"<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult></CompleteMultipartUploadResult>"#;
        let err = validate_completion(xml)
            .err()
            .unwrap_or_else(|| panic!("missing etag must fail"));
        assert!(matches!(err, StorageError::Io { .. }));
    }

    #[test]
    fn upload_id_requires_value() {
        let xml = br#"<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><UploadId>  </UploadId></InitiateMultipartUploadResult>"#;
        let err = parse_upload_id(xml)
            .err()
            .unwrap_or_else(|| panic!("empty upload id must fail"));
        assert!(matches!(err, StorageError::Io { .. }));
    }

    // SECURITY_AUDIT.md "Isolated parser checks": this mutation (a parser that
    // silently keeps the last duplicate scalar field) was caught in an isolated
    // copy but not retained. Keep it as a regression test on the parser itself.
    #[test]
    fn duplicate_scalar_field_is_rejected() {
        let xml = b"<Root><Field>first</Field><Field>second</Field></Root>";
        let mut doc = Document::open(xml, "Root").unwrap_or_else(|err| panic!("{err}"));
        let mut slot = None;
        let result = doc.children(|doc, tag| {
            if tag == "Field" {
                doc.field(&mut slot)
            } else {
                doc.skip()
            }
        });
        assert!(
            result.is_err(),
            "a duplicate scalar field must be rejected, not overwritten"
        );
        assert_eq!(slot.as_deref(), Some("first"));
    }

    // SECURITY_AUDIT.md "Isolated parser checks": accepting a document that
    // ends mid-element was a surviving mutant. Premature EOF must stay an error.
    #[test]
    fn premature_end_of_input_is_rejected() {
        let xml = b"<Root><Field>partial";
        let mut doc = Document::open(xml, "Root").unwrap_or_else(|err| panic!("{err}"));
        let mut slot = None;
        let result = doc.children(|doc, tag| {
            if tag == "Field" {
                doc.field(&mut slot)
            } else {
                doc.skip()
            }
        });
        assert!(
            result.is_err(),
            "premature end of input must be rejected, not accepted as a value"
        );
        assert_eq!(slot, None);
    }
}
