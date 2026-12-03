// Copyright (c) 2019 Jason White
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use aws_config::BehaviorVersion;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::Region;
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::operation::get_object::GetObjectError;
use aws_sdk_s3::operation::head_bucket::HeadBucketError;
use aws_sdk_s3::operation::head_object::HeadObjectError;
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use backoff::ExponentialBackoff;
use backoff::future::retry;
use bytes::{Bytes, BytesMut};
use futures::stream;
use futures::stream::{Stream, StreamExt};

use super::{LFSObject, Storage, StorageKey, StorageStream};

use anyhow::{Context as _, Error};

#[derive(Debug, thiserror::Error)]
pub enum InitError {
    #[error("Invalid S3 bucket name")]
    Bucket,

    #[error("Invalid S3 credentials")]
    Credentials,

    #[error("{0}")]
    Other(String),
}

impl InitError {
    /// Converts the initialization error into a backoff error. Useful for not
    /// retrying certain errors.
    pub fn into_backoff(self) -> backoff::Error<InitError> {
        // Certain types of errors should never be retried.
        match self {
            InitError::Bucket | InitError::Credentials => {
                backoff::Error::Permanent(self)
            }
            _ => backoff::Error::Transient {
                err: self,
                retry_after: None, /* NOTE: None causes us to follow retry
                                    * policy here */
            },
        }
    }
}

impl From<SdkError<HeadBucketError>> for InitError {
    fn from(err: SdkError<HeadBucketError>) -> Self {
        match err {
            SdkError::ServiceError(service_err) => {
                let err = service_err.into_err();
                if err.is_not_found() {
                    InitError::Bucket
                } else {
                    InitError::Other(err.to_string())
                }
            }
            SdkError::ConstructionFailure(_) => InitError::Credentials,
            err => InitError::Other(err.to_string()),
        }
    }
}

/// Wrapper that converts an S3 `ByteStream` into the byte stream type expected
/// by the storage interface.
struct S3ByteStream(ByteStream);

impl Stream for S3ByteStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.0)
            .poll_next(cx)
            .map_err(std::io::Error::other)
    }
}

/// Amazon S3 storage backend.
pub struct Backend {
    /// S3 client.
    client: Client,

    /// Name of the bucket to use.
    bucket: String,

    /// Prefix for objects.
    prefix: String,

    /// URL for the CDN. Example: https://lfscdn.myawesomegit.com
    cdn: Option<String>,
}

impl Backend {
    pub async fn new(
        bucket: String,
        mut prefix: String,
        cdn: Option<String>,
    ) -> Result<Self, Error> {
        // Ensure the prefix doesn't end with a '/'.
        while prefix.ends_with('/') {
            prefix.pop();
        }

        let mut config_loader = aws_config::defaults(BehaviorVersion::latest());

        // Custom endpoints (e.g. MinIO) usually don't support virtual-host
        // style addressing, so path-style must be forced.
        let mut force_path_style = false;

        if let Ok(endpoint) = std::env::var("AWS_S3_ENDPOINT") {
            // If a custom endpoint is set, do not use the AWS default
            // (us-east-1). Instead, check environment variables for a region
            // name.
            let name = std::env::var("AWS_DEFAULT_REGION")
                .or_else(|_| std::env::var("AWS_REGION"))
                .map_err(|_| {
                    InitError::Other(
                        "$AWS_S3_ENDPOINT was set without $AWS_DEFAULT_REGION \
                         or $AWS_REGION being set. Custom endpoints don't \
                         make sense without also setting a region."
                            .into(),
                    )
                })?;

            config_loader = config_loader
                .endpoint_url(endpoint)
                .region(Region::new(name));

            force_path_style = std::env::var("RUDOLFS_S3_FORCE_PATH_STYLE")
                .ok()
                .map(|value| value.parse::<bool>())
                .transpose()
                .map_err(|_| {
                    InitError::Other(
                        "RUDOLFS_S3_FORCE_PATH_STYLE must be true or false"
                            .into(),
                    )
                })?
                .unwrap_or(true);
        }

        // The default credential chain includes:
        // 1. Environment variables
        // 2. The AWS credentials file (~/.aws/credentials)
        // 3. IAM instance profiles
        // 4. Web identity tokens (e.g. Kubernetes IRSA)
        let sdk_config = config_loader.load().await;

        let region =
            sdk_config
                .region()
                .map(|r| r.to_string())
                .unwrap_or_else(|| {
                    tracing::warn!(
                        "No AWS region configured. Falling back to us-east-1."
                    );
                    "us-east-1".to_string()
                });

        tracing::info!(
            "Connecting to S3 bucket '{}' at region '{}'",
            bucket,
            region
        );

        let client = aws_sdk_s3::config::Builder::from(&sdk_config)
            .force_path_style(force_path_style)
            .build();

        let client = Client::from_conf(client);

        Backend::with_client(client, bucket, prefix, cdn).await
    }
}

// Some S3-compatible providers deny HeadBucket while allowing object access.
// A successful, prefix-scoped listing still verifies credentials and existence.
async fn verify_bucket_access(
    client: &Client,
    bucket: &str,
    prefix: &str,
) -> Result<(), InitError> {
    match client.head_bucket().bucket(bucket).send().await {
        Ok(_) => Ok(()),
        Err(err) if err.raw_response().map(|response| response.status().as_u16()) == Some(403) => {
            client.list_objects_v2().bucket(bucket).prefix(format!("{prefix}/"))
                .max_keys(1).send().await
                .map(|_| ())
                .map_err(|err| InitError::Other(format!("HeadBucket denied; prefix-scoped ListObjects also failed: {err}")))
        }
        Err(err) => Err(InitError::from(err)),
    }
}

impl Backend {
    pub async fn with_client(
        client: Client,
        bucket: String,
        prefix: String,
        cdn: Option<String>,
    ) -> Result<Self, Error> {
        // Perform a HEAD operation to check that the bucket exists and that
        // our credentials work. This helps catch very common errors early on
        // in application startup.
        //
        // We need to retry here so that any fake S3 services have a chance to
        // start up alongside Rudolfs.
        retry(ExponentialBackoff::default(), || async {
            // Note that we don't retry certain failures, like credential or
            // missing bucket errors. These are unlikely to be transient
            // errors.
            verify_bucket_access(&client, &bucket, &prefix)
                .await
                .map_err(InitError::into_backoff)
        })
        .await
        .with_context(|| {
            format!("HEAD operation failed on bucket '{bucket}'")
        })?;

        tracing::info!("Successfully authorized with AWS");

        Ok(Backend {
            client,
            bucket,
            prefix,
            cdn,
        })
    }

    fn key_to_path(&self, key: &StorageKey) -> String {
        if self.prefix.is_empty() {
            format!("{}/{}", key.namespace(), key.oid().path())
        } else {
            format!("{}/{}/{}", self.prefix, key.namespace(), key.oid().path())
        }
    }
}

#[async_trait]
impl Storage for Backend {
    type Error = Error;

    async fn get(
        &self,
        key: &StorageKey,
    ) -> Result<Option<LFSObject>, Self::Error> {
        let object = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(self.key_to_path(key))
            .send()
            .await;

        match object {
            Ok(object) => {
                let len = object.content_length().unwrap_or(0) as u64;
                let stream = S3ByteStream(object.body);
                Ok(Some(LFSObject::new(len, Box::pin(stream))))
            }
            Err(err) => {
                if let Some(GetObjectError::NoSuchKey(_)) =
                    err.as_service_error()
                {
                    return Ok(None);
                }

                Err(err.into())
            }
        }
    }

    async fn put(
        &self,
        key: StorageKey,
        value: LFSObject,
    ) -> Result<(), Self::Error> {
        let (_len, stream) = value.into_parts();

        let mu_response = retry(ExponentialBackoff::default(), || async {
            Ok(self
                .client
                .create_multipart_upload()
                .bucket(&self.bucket)
                .key(self.key_to_path(&key))
                .send()
                .await?)
        })
        .await?;

        // Okay to unwrap. This would only be None if there is a bug in
        // either the SDK or S3 itself.
        let upload_id = mu_response.upload_id().unwrap().to_string();

        // 100 MB
        const CHUNK_SIZE: usize = 100 * 1024 * 1024;

        let mut buffer = BytesMut::with_capacity(CHUNK_SIZE);
        let mut part_number = 1;
        let mut completed_parts = Vec::new();
        let mut stream = stream;

        loop {
            // Accumulate bytes into the buffer until we have a full chunk or
            // the stream ends.
            let mut stream_done = false;

            while buffer.len() < CHUNK_SIZE {
                match stream.next().await {
                    Some(Ok(bytes)) => buffer.extend_from_slice(&bytes),
                    Some(Err(e)) => return Err(e.into()),
                    None => {
                        stream_done = true;
                        break;
                    }
                }
            }

            let chunk = buffer.split().freeze();

            let up_response = retry(ExponentialBackoff::default(), || async {
                let chunk = chunk.clone();
                let body = ByteStream::from(chunk);

                Ok(self
                    .client
                    .upload_part()
                    .bucket(&self.bucket)
                    .key(self.key_to_path(&key))
                    .part_number(part_number)
                    .upload_id(&upload_id)
                    .body(body)
                    .send()
                    .await?)
            })
            .await?;

            completed_parts.push(
                CompletedPart::builder()
                    .e_tag(up_response.e_tag().unwrap_or(""))
                    .part_number(part_number)
                    .build(),
            );

            if stream_done {
                // The stream has ended.
                break;
            } else {
                part_number += 1;
            }
        }

        // Complete the upload.
        retry(ExponentialBackoff::default(), || async {
            let multipart_upload = CompletedMultipartUpload::builder()
                .set_parts(Some(completed_parts.clone()))
                .build();

            self.client
                .complete_multipart_upload()
                .bucket(&self.bucket)
                .key(self.key_to_path(&key))
                .multipart_upload(multipart_upload)
                .upload_id(&upload_id)
                .send()
                .await?;

            Ok(())
        })
        .await?;

        Ok(())
    }

    async fn size(&self, key: &StorageKey) -> Result<Option<u64>, Self::Error> {
        let object = self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(self.key_to_path(key))
            .send()
            .await;

        match object {
            Ok(object) => Ok(Some(object.content_length().unwrap_or(0) as u64)),
            Err(err) => {
                if let Some(HeadObjectError::NotFound(_)) =
                    err.as_service_error()
                {
                    return Ok(None);
                }

                Err(err.into())
            }
        }
    }

    /// This never deletes objects from S3 and always returns success. This may
    /// be changed in the future.
    async fn delete(&self, _key: &StorageKey) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Always returns an empty stream. This may be changed in the future.
    fn list(&self) -> StorageStream<(StorageKey, u64), Self::Error> {
        Box::pin(stream::empty())
    }

    fn public_url(&self, key: &StorageKey) -> Option<String> {
        self.cdn
            .as_ref()
            .map(|cdn| format!("{}/{}", cdn, self.key_to_path(key)))
    }

    async fn upload_url(
        &self,
        key: &StorageKey,
        expires_in: Duration,
    ) -> Option<String> {
        // Don't use a presigned URL if we're not using a CDN. Otherwise,
        // uploads will bypass the encryption process and fail to download.
        self.cdn.as_ref()?;

        let presigning_config =
            PresigningConfig::expires_in(expires_in).ok()?;

        let presigned_request = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(self.key_to_path(key))
            .presigned(presigning_config)
            .await
            .ok()?;

        Some(presigned_request.uri().to_string())
    }
}

#[cfg(test)]
mod oss_startup_tests {
    use super::*;
    use hyper::service::{make_service_fn, service_fn};
    use hyper::{Body, Method, Response};
    use std::convert::Infallible;
    use std::sync::{Arc, Mutex};

    async fn probe(
        head_status: u16,
        list_status: u16,
        download: bool,
    ) -> (bool, Vec<String>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let recorded = seen.clone();
        let make = make_service_fn(move |_| {
            let recorded = recorded.clone();
            async move {
                Ok::<_, Infallible>(service_fn(
                    move |req: hyper::Request<Body>| {
                        let recorded = recorded.clone();
                        async move {
                            recorded.lock().unwrap().push(format!(
                                "{} {}",
                                req.method(),
                                req.uri()
                            ));
                            let head = req.method() == Method::HEAD;
                            let status =
                                if head { head_status } else { list_status };
                            let body = if head {
                                ""
                            } else if status == 200 {
                                "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>test-bucket</Name><Prefix>test-prefix/</Prefix><KeyCount>0</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>"
                            } else {
                                "<Error><Code>AccessDenied</Code><Message>Denied</Message></Error>"
                            };
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(status)
                                    .header("Content-Type", "application/xml")
                                    .body(Body::from(body))
                                    .unwrap(),
                            )
                        }
                    },
                ))
            }
        });
        let task = tokio::spawn(
            hyper::Server::from_tcp(listener).unwrap().serve(make),
        );
        let config = aws_sdk_s3::config::Builder::new()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(aws_sdk_s3::config::Credentials::new(
                "disposable",
                "disposable",
                None,
                None,
                "unit-test",
            ))
            .endpoint_url(format!("http://{addr}"))
            .force_path_style(true)
            .retry_config(
                aws_sdk_s3::config::retry::RetryConfig::standard()
                    .with_max_attempts(1),
            )
            .build();
        let client = Client::from_conf(config);
        let ok = verify_bucket_access(&client, "test-bucket", "test-prefix")
            .await
            .is_ok();
        if download {
            let backend = Backend {
                client,
                bucket: "test-bucket".into(),
                prefix: "test-prefix".into(),
                cdn: None,
            };
            let key = StorageKey::new(
                super::super::Namespace::new("org".into(), "project".into()),
                Default::default(),
            );
            assert!(backend.get(&key).await.unwrap().is_some());
        }
        task.abort();
        let requests = seen.lock().unwrap().clone();
        (ok, requests)
    }

    #[tokio::test]
    async fn allowed_head_does_not_list_objects() {
        let (ok, requests) = probe(200, 403, false).await;
        assert!(ok);
        assert_eq!(requests.len(), 1);
        assert!(requests[0].starts_with("HEAD "));
    }

    #[tokio::test]
    async fn denied_head_accepts_scoped_listing() {
        let (ok, requests) = probe(403, 200, false).await;
        assert!(ok);
        assert_eq!(requests.len(), 2);
        assert!(requests[1].starts_with("GET "));
        assert!(requests[1].contains("max-keys=1"));
        assert!(requests[1].contains("prefix=test-prefix"));
    }

    #[tokio::test]
    async fn denied_head_and_listing_reject_credentials() {
        let (ok, requests) = probe(403, 403, false).await;
        assert!(!ok);
        assert_eq!(requests.len(), 2);
    }
    #[tokio::test]
    async fn download_avoids_unsupported_response_header_override() {
        let (ok, requests) = probe(200, 200, true).await;
        assert!(ok);
        assert_eq!(requests.len(), 2);
        assert!(
            requests[1]
                .starts_with("GET /test-bucket/test-prefix/org/project/")
        );
        assert!(!requests[1].contains("response-content-type"));
    }
}
