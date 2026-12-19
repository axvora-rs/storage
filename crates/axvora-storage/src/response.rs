//! Shared transport handling for S3 and Azure.

use futures_util::StreamExt;

use crate::{ByteStream, StorageError};

/// Let dropping the public stream drop the body, even if the peer stalls.
pub(crate) fn stream(response: reqwest::Response) -> ByteStream {
    Box::pin(response.bytes_stream().map(|chunk| {
        chunk.map_err(|error| {
            StorageError::protocol(
                "read response body",
                format!("read object store response: {}", error.without_url()),
            )
        })
    }))
}

/// Bounds both a single XML parser input and the accumulated work of pagination.
pub(crate) struct XmlBudget {
    max_body: usize,
    bytes_left: usize,
    pages_left: usize,
}

impl Default for XmlBudget {
    fn default() -> Self {
        Self {
            max_body: 16 * 1024 * 1024,
            bytes_left: 128 * 1024 * 1024,
            pages_left: 1024,
        }
    }
}

impl XmlBudget {
    pub(crate) fn check_next_page(&self) -> Result<(), StorageError> {
        if self.pages_left == 0 {
            return Err(StorageError::protocol(
                "list objects",
                "object listing exceeded page limit",
            ));
        }
        if self.bytes_left == 0 {
            return Err(Self::too_large());
        }
        Ok(())
    }

    pub(crate) async fn read(
        &mut self,
        response: reqwest::Response,
    ) -> Result<Vec<u8>, StorageError> {
        let length = response.content_length();
        self.collect(stream(response), length).await
    }

    async fn collect(
        &mut self,
        mut stream: ByteStream,
        length: Option<u64>,
    ) -> Result<Vec<u8>, StorageError> {
        self.check_next_page()?;
        let limit = self.max_body.min(self.bytes_left);
        if length.is_some_and(|size| size > limit as u64) {
            return Err(Self::too_large());
        }
        let mut body = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            if chunk.len() > limit - body.len() {
                return Err(Self::too_large());
            }
            body.extend_from_slice(&chunk);
        }
        self.pages_left -= 1;
        self.bytes_left -= body.len();
        Ok(body)
    }

    fn too_large() -> StorageError {
        StorageError::protocol(
            "read response body",
            "object store XML response exceeded byte limit",
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bytes_stream;
    use bytes::Bytes;

    fn small_budget() -> XmlBudget {
        XmlBudget {
            max_body: 4,
            bytes_left: 5,
            pages_left: 2,
        }
    }

    #[tokio::test]
    async fn chunked_limit_is_enforced_even_without_a_trustworthy_length() {
        for length in [None, Some(1)] {
            let chunks = futures_util::stream::iter([
                Ok(Bytes::from_static(b"1234")),
                Ok(Bytes::from_static(b"5")),
            ]);
            let err = small_budget()
                .collect(Box::pin(chunks), length)
                .await
                .err()
                .unwrap_or_else(|| panic!("oversized chunk must fail"));
            assert!(matches!(
                err,
                StorageError::Io {
                    operation: "read response body",
                    ..
                }
            ));
        }
    }

    #[tokio::test]
    async fn paginated_budget_accepts_exact_limit_and_rejects_excess() -> Result<(), StorageError> {
        let mut budget = small_budget();
        assert_eq!(
            budget.collect(bytes_stream("1234"), Some(4)).await?,
            b"1234"
        );
        let err = budget
            .collect(bytes_stream("56"), None)
            .await
            .err()
            .unwrap_or_else(|| panic!("expected error"));
        let source = std::error::Error::source(&err)
            .map(ToString::to_string)
            .unwrap_or_default();
        assert!(source.contains("exceeded byte limit"), "{source}");
        assert_eq!(budget.collect(bytes_stream("5"), None).await?, b"5");
        assert!(budget.check_next_page().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn empty_pages_also_count_towards_page_limit() -> Result<(), StorageError> {
        let mut budget = small_budget();
        for _ in 0..2 {
            budget.collect(bytes_stream(""), None).await?;
        }
        let err = budget
            .check_next_page()
            .err()
            .unwrap_or_else(|| panic!("expected error"));
        let source = std::error::Error::source(&err)
            .map(ToString::to_string)
            .unwrap_or_default();
        assert!(source.contains("page limit"), "{source}");
        Ok(())
    }
}
