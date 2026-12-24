//! `List Blobs` XML response parsing.

use jiff::Timestamp;
use quick_xml::events::Event;
use quick_xml::{Reader, XmlVersion};

use crate::{ObjectMeta, StorageError};

/// Parses a `List Blobs` XML response.
pub fn parse_list_blobs(xml: &[u8]) -> Result<Vec<ObjectMeta>, StorageError> {
    parse_list_page(xml).map(|(objects, _)| objects)
}

pub(super) fn parse_list_page(
    xml: &[u8],
) -> Result<(Vec<ObjectMeta>, Option<String>), StorageError> {
    let mut reader = Reader::from_reader(xml);
    let mut in_blob = false;
    let mut in_next_marker = false;
    let mut next_marker = None;
    let mut field: Option<String> = None;
    let mut name = String::new();
    let mut size = 0u64;
    let mut modified: Option<Timestamp> = None;
    let mut content_type: Option<String> = None;
    let mut objects = Vec::new();
    let mut buffer = Vec::new();
    loop {
        match reader.read_event_into(&mut buffer) {
            Ok(Event::Start(element)) => {
                let element = element.name().as_ref().to_owned();
                match element.as_str() {
                    "NextMarker" => in_next_marker = true,
                    "Blob" => {
                        in_blob = true;
                        name.clear();
                        size = 0;
                        modified = None;
                        content_type = None;
                    }
                    "Name" | "Content-Length" | "Last-Modified" | "Content-Type" if in_blob => {
                        field = Some(element);
                    }
                    _ => field = None,
                }
            }
            Ok(Event::Text(text)) if in_blob || in_next_marker => {
                let value = text.xml_content(XmlVersion::Implicit1_0).into_owned();
                if in_next_marker {
                    next_marker = Some(value);
                } else {
                    match field.as_deref() {
                        Some("Name") => name = value,
                        Some("Content-Length") => {
                            size = value.parse().map_err(|error| {
                                StorageError::protocol("storage operation", format!(
                                    "Azure Blob listing returned an invalid content length: {error}"
                                ))
                            })?;
                        }
                        Some("Last-Modified") => {
                            modified = jiff::fmt::rfc2822::parse(&value)
                                .ok()
                                .map(|zoned| zoned.timestamp())
                        }
                        Some("Content-Type") => content_type = Some(value),
                        _ => {}
                    }
                }
            }
            Ok(Event::End(element)) => {
                match element.name().as_ref() {
                    "NextMarker" => in_next_marker = false,
                    "Blob" => {
                        objects.push(ObjectMeta {
                            key: std::mem::take(&mut name),
                            size,
                            modified,
                            content_type: content_type.take(),
                        });
                        in_blob = false;
                    }
                    _ => {}
                }
                field = None;
            }
            Ok(Event::Eof) => break,
            Err(error) => {
                return Err(StorageError::protocol(
                    "parse azure list response",
                    error.to_string(),
                ));
            }
            _ => {}
        }
        buffer.clear();
    }
    Ok((objects, next_marker))
}
