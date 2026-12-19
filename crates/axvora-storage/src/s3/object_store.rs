use super::*;
use std::collections::HashSet;
#[async_trait]
impl ObjectStore for S3Store {
    async fn put(
        &self,
        key: &ObjectKey,
        content_type: Option<&str>,
        stream: ByteStream,
    ) -> Result<ObjectMeta, StorageError> {
        self.put_stream(key, content_type, stream).await
    }

    async fn get(&self, key: &ObjectKey) -> Result<(ObjectMeta, ByteStream), StorageError> {
        let request = build_request(
            &self.transport.config,
            "GET",
            &S3Transport::object_path(key),
            &[],
            None,
            EMPTY_SHA256,
            Timestamp::now(),
        )?;
        let response = self.transport.send(request, None).await?;
        let meta = object_meta(key, &response);
        Ok((meta, crate::response::stream(response)))
    }

    async fn head(&self, key: &ObjectKey) -> Result<ObjectMeta, StorageError> {
        let request = build_request(
            &self.transport.config,
            "HEAD",
            &S3Transport::object_path(key),
            &[],
            None,
            EMPTY_SHA256,
            Timestamp::now(),
        )?;
        let response = self.transport.send(request, None).await?;
        Ok(object_meta(key, &response))
    }

    async fn delete(&self, key: &ObjectKey) -> Result<(), StorageError> {
        let request = build_request(
            &self.transport.config,
            "DELETE",
            &S3Transport::object_path(key),
            &[],
            None,
            EMPTY_SHA256,
            Timestamp::now(),
        )?;
        self.transport.send(request, None).await.map(|_| ())
    }

    async fn list(&self, prefix: Option<&str>) -> Result<Vec<ObjectMeta>, StorageError> {
        let mut objects = Vec::new();
        let mut continuation_token: Option<String> = None;
        let mut seen_tokens = HashSet::new();
        let mut budget = crate::response::XmlBudget::default();
        loop {
            budget.check_next_page()?;
            let mut query = vec![("list-type".to_owned(), "2".to_owned())];
            if let Some(prefix) = prefix {
                query.push(("prefix".to_owned(), prefix.to_owned()));
            }
            if let Some(token) = continuation_token.as_ref() {
                query.push(("continuation-token".to_owned(), token.clone()));
            }
            let request = build_request(
                &self.transport.config,
                "GET",
                "",
                &query,
                None,
                EMPTY_SHA256,
                Timestamp::now(),
            )?;
            let response = self.transport.send(request, None).await?;
            let body = budget.read(response).await?;
            let page = super::xml::parse_list_objects_page(&body)?;
            objects.extend(page.objects);
            let Some(token) = page.next_continuation_token else {
                return Ok(objects);
            };
            if !seen_tokens.insert(token.clone()) {
                return Err(StorageError::protocol(
                    "list s3 objects",
                    "S3 object listing repeated a continuation token",
                ));
            }
            continuation_token = Some(token);
        }
    }
}
