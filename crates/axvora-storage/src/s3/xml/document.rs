//! Consume exactly one S3 result, including its closing tag and trailing XML.
use crate::StorageError;
use quick_xml::{Reader, XmlVersion, events::Event};

pub(super) fn invalid() -> StorageError {
    StorageError::protocol("parse s3 xml response", "invalid S3 XML response")
}

pub(super) struct Document<'a>(Reader<&'a [u8]>);

impl<'a> Document<'a> {
    pub(super) fn open(xml: &'a [u8], root: &str) -> Result<Self, StorageError> {
        let mut reader = Reader::from_reader(xml);
        reader.config_mut().expand_empty_elements = true;
        let mut doc = Self(reader);
        let mut declaration = false;
        loop {
            match doc.next()? {
                Event::Decl(_) if !declaration => declaration = true,
                Event::Start(tag) if tag.local_name().as_ref() == root => return Ok(doc),
                _ => return Err(invalid()),
            }
        }
    }

    fn event(&mut self) -> Result<Event<'a>, StorageError> {
        match self.0.read_event() {
            Ok(Event::Start(tag)) if tag.local_name().as_ref() == "Error" => Err(invalid()),
            Ok(Event::DocType(_)) => Err(invalid()),
            Ok(event) => Ok(event),
            Err(error) => Err(Self::parse_error(error, self.0.error_position())),
        }
    }

    fn parse_error(error: quick_xml::Error, offset: u64) -> StorageError {
        let reason = match error {
            quick_xml::Error::Encoding(_) => "encoding",
            quick_xml::Error::IllFormed(_) => "structure",
            quick_xml::Error::Escape(_) => "reference",
            _ => "syntax",
        };
        StorageError::protocol(
            "parse s3 xml response",
            format!("S3 XML {reason} error at byte {offset}"),
        )
    }

    fn next(&mut self) -> Result<Event<'a>, StorageError> {
        loop {
            match self.event()? {
                Event::Text(text) if text.trim().is_empty() => {}
                Event::Comment(_) | Event::PI(_) => {}
                event => return Ok(event),
            }
        }
    }

    pub(super) fn finish(mut self) -> Result<(), StorageError> {
        match self.next()? {
            Event::Eof => Ok(()),
            _ => Err(invalid()),
        }
    }

    pub(super) fn children(
        &mut self,
        mut consume: impl FnMut(&mut Self, &str) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        loop {
            match self.next()? {
                Event::Start(tag) => consume(self, tag.local_name().as_ref())?,
                Event::End(_) => return Ok(()),
                _ => return Err(invalid()),
            }
        }
    }

    // Unknown metadata can be nested. Avoid recursion on remote input.
    pub(super) fn skip(&mut self) -> Result<(), StorageError> {
        let mut depth = 1usize;
        while depth > 0 {
            match self.event()? {
                Event::Start(_) => depth += 1,
                Event::End(_) => depth -= 1,
                Event::Eof | Event::Decl(_) => return Err(invalid()),
                _ => {}
            }
        }
        Ok(())
    }

    pub(super) fn field(&mut self, slot: &mut Option<String>) -> Result<(), StorageError> {
        if slot.is_some() {
            return Err(invalid());
        }
        let mut value = String::new();
        loop {
            match self.event()? {
                Event::Text(text) => value.push_str(&text.xml_content(XmlVersion::Implicit1_0)),
                Event::CData(text) => value.push_str(&text.xml_content(XmlVersion::Implicit1_0)),
                Event::GeneralRef(entity) => match entity.resolve_char_ref() {
                    Ok(Some(ch)) => value.push(ch),
                    Ok(None) => value.push_str(
                        quick_xml::escape::resolve_xml_entity(&entity).ok_or_else(invalid)?,
                    ),
                    Err(error) => return Err(Self::parse_error(error, self.0.buffer_position())),
                },
                Event::Comment(_) | Event::PI(_) => {}
                Event::End(_) => {
                    *slot = Some(value);
                    return Ok(());
                }
                _ => return Err(invalid()),
            }
        }
    }
}
