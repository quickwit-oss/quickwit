// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Retry behavior of `S3CompatibleObjectStorage` reads against a scripted HTTP client.
//!
//! The AWS SDK retries are disabled in production (see `quickwit_aws::get_aws_config`), so all
//! retries must come from `aws_retry`. These tests use the same `RetryParams::for_test()`
//! (3 attempts) and check both the outcome and the number of HTTP requests issued.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::{Credentials, Region};
use aws_sdk_s3::primitives::SdkBody;
use aws_smithy_runtime_api::client::http::{
    HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpConnector,
};
use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
use aws_smithy_runtime_api::client::result::ConnectorError;
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use aws_smithy_runtime_api::shared::IntoShared;
use bytes::Bytes;
use futures::stream;
use http_body_util::StreamBody;
use hyper::body::Frame;
use hyper::http;
use quickwit_aws::aws_behavior_version;
use quickwit_common::retry::RetryParams;
use quickwit_common::uri::Uri;

use crate::{MultiPartPolicy, S3CompatibleObjectStorage, Storage};

const OBJECT_CONTENT: &[u8] = b"helloworld";

/// What the scripted client does for a single HTTP request.
enum MockEvent {
    /// Returns this response (status, headers, and body as given).
    Response(Box<http::Response<SdkBody>>),
    /// Fails before any status line or header is received.
    ConnectionFailure,
}

/// An `HttpClient` that replays a fixed script of events, one per request, and counts requests.
///
/// Running out of events is a test bug, so the connector panics in that case.
#[derive(Clone, Debug, Default)]
struct ScriptedHttpClient {
    events: Arc<Mutex<std::vec::IntoIter<MockEvent>>>,
    num_requests: Arc<Mutex<usize>>,
}

impl std::fmt::Debug for MockEvent {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MockEvent::Response(response) => write!(formatter, "Response({})", response.status()),
            MockEvent::ConnectionFailure => write!(formatter, "ConnectionFailure"),
        }
    }
}

impl ScriptedHttpClient {
    fn new(events: Vec<MockEvent>) -> Self {
        Self {
            events: Arc::new(Mutex::new(events.into_iter())),
            num_requests: Arc::default(),
        }
    }

    fn num_requests(&self) -> usize {
        *self.num_requests.lock().unwrap()
    }
}

impl HttpConnector for ScriptedHttpClient {
    fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
        *self.num_requests.lock().unwrap() += 1;
        let event = self
            .events
            .lock()
            .unwrap()
            .next()
            .expect("scripted HTTP client ran out of events");
        let result: Result<HttpResponse, ConnectorError> = match event {
            MockEvent::Response(response) => {
                Ok(HttpResponse::try_from(*response).expect("invalid mock response"))
            }
            MockEvent::ConnectionFailure => Err(ConnectorError::io(Box::new(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "connection reset before response headers",
            )))),
        };
        HttpConnectorFuture::ready(result)
    }
}

impl HttpClient for ScriptedHttpClient {
    fn http_connector(
        &self,
        _settings: &HttpConnectorSettings,
        _components: &RuntimeComponents,
    ) -> SharedHttpConnector {
        self.clone().into_shared()
    }
}

fn s3_storage_for_test(client: &ScriptedHttpClient) -> S3CompatibleObjectStorage {
    let credentials = Credentials::new("mock_key", "mock_secret", None, None, "mock_provider");
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(aws_behavior_version())
        .region(Some(Region::new("us-east-1")))
        .http_client(client.clone())
        .credentials_provider(credentials)
        // Mirror production: SDK retries are disabled, `aws_retry` is the only retry layer.
        .retry_config(RetryConfig::disabled())
        .build();
    S3CompatibleObjectStorage {
        s3_client: S3Client::from_conf(config),
        uri: Uri::for_test("s3://bucket/indexes"),
        bucket: "bucket".to_string(),
        prefix: PathBuf::from("indexes"),
        multipart_policy: MultiPartPolicy::default(),
        retry_params: RetryParams::for_test(),
        disable_multi_object_delete: false,
        disable_multipart_upload: false,
        checksum_algorithm: quickwit_config::ChecksumAlgorithm::Crc32c,
    }
}

fn ok_response() -> MockEvent {
    MockEvent::Response(Box::new(
        http::Response::builder()
            .status(206)
            .header("content-length", OBJECT_CONTENT.len())
            .header(
                "content-range",
                format!("bytes 0-9/{}", OBJECT_CONTENT.len()),
            )
            .body(SdkBody::from(OBJECT_CONTENT))
            .unwrap(),
    ))
}

fn xml_slow_down_response() -> MockEvent {
    let body = r#"<?xml version="1.0" encoding="UTF-8"?>
<Error>
  <Code>SlowDown</Code>
  <Message>Please reduce your request rate.</Message>
  <RequestId>1686a000d4f7a919</RequestId>
  <HostId>39d0e71df1646d7a</HostId>
</Error>"#;
    MockEvent::Response(Box::new(
        http::Response::builder()
            .status(503)
            .header("content-type", "application/xml")
            .header("content-length", body.len())
            .body(SdkBody::from(body))
            .unwrap(),
    ))
}

fn empty_body_503_response() -> MockEvent {
    MockEvent::Response(Box::new(
        http::Response::builder()
            .status(503)
            .header("content-length", 0)
            .body(SdkBody::empty())
            .unwrap(),
    ))
}

/// A body that yields `prefix`, then fails as if the connection was reset mid-stream.
fn body_reset_after(prefix: &'static [u8]) -> SdkBody {
    let frames: Vec<Result<Frame<Bytes>, io::Error>> = vec![
        Ok(Frame::data(Bytes::from_static(prefix))),
        Err(io::Error::new(
            io::ErrorKind::ConnectionReset,
            "connection reset while streaming body",
        )),
    ];
    SdkBody::from_body_1_x(StreamBody::new(stream::iter(frames)))
}

/// A 503 whose headers announce a full XML error document, but whose body stream breaks before
/// the `<Code>` element is received.
fn truncated_xml_error_response() -> MockEvent {
    let truncated_body: &'static [u8] =
        b"<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error>\n  <Co";
    MockEvent::Response(Box::new(
        http::Response::builder()
            .status(503)
            .header("content-type", "application/xml")
            .header("content-length", 256)
            .body(body_reset_after(truncated_body))
            .unwrap(),
    ))
}

/// A 206 whose headers announce the full object, but whose body stream breaks after a prefix.
fn interrupted_body_response() -> MockEvent {
    let body = body_reset_after(&OBJECT_CONTENT[..5]);
    MockEvent::Response(Box::new(
        http::Response::builder()
            .status(206)
            .header("content-length", OBJECT_CONTENT.len())
            .header(
                "content-range",
                format!("bytes 0-9/{}", OBJECT_CONTENT.len()),
            )
            .body(body)
            .unwrap(),
    ))
}

async fn get_slice_with_script(events: Vec<MockEvent>) -> (crate::StorageResult<Vec<u8>>, usize) {
    let client = ScriptedHttpClient::new(events);
    let storage = s3_storage_for_test(&client);
    let result = storage
        .get_slice(Path::new("split.split"), 0..OBJECT_CONTENT.len())
        .await
        .map(|bytes| bytes.as_slice().to_vec());
    (result, client.num_requests())
}

#[tokio::test]
async fn test_s3_get_slice_no_error() {
    let (result, num_requests) = get_slice_with_script(vec![ok_response()]).await;
    assert_eq!(result.unwrap(), OBJECT_CONTENT);
    assert_eq!(num_requests, 1);
}

#[tokio::test]
async fn test_s3_get_slice_retries_xml_error_document() {
    let (result, num_requests) =
        get_slice_with_script(vec![xml_slow_down_response(), ok_response()]).await;
    assert_eq!(result.unwrap(), OBJECT_CONTENT);
    assert_eq!(num_requests, 2);
}

#[tokio::test]
async fn test_s3_get_slice_retries_truncated_xml_error_document() {
    let (result, num_requests) =
        get_slice_with_script(vec![truncated_xml_error_response(), ok_response()]).await;
    assert_eq!(result.unwrap(), OBJECT_CONTENT);
    assert_eq!(num_requests, 2);
}

#[tokio::test]
async fn test_s3_get_slice_retries_empty_body_503() {
    let (result, num_requests) =
        get_slice_with_script(vec![empty_body_503_response(), ok_response()]).await;
    assert_eq!(result.unwrap(), OBJECT_CONTENT);
    assert_eq!(num_requests, 2);
}

#[tokio::test]
async fn test_s3_get_slice_retries_connection_failure_before_headers() {
    let (result, num_requests) =
        get_slice_with_script(vec![MockEvent::ConnectionFailure, ok_response()]).await;
    assert_eq!(result.unwrap(), OBJECT_CONTENT);
    assert_eq!(num_requests, 2);
}

#[tokio::test]
async fn test_s3_get_slice_retries_interrupted_body() {
    let (result, num_requests) =
        get_slice_with_script(vec![interrupted_body_response(), ok_response()]).await;
    assert_eq!(result.unwrap(), OBJECT_CONTENT);
    assert_eq!(num_requests, 2);
}

#[tokio::test]
async fn test_s3_file_num_bytes_retries_empty_body_503() {
    // HEAD responses never carry a body, so a 503 on HEAD never has an error code.
    let ok_head_response = MockEvent::Response(Box::new(
        http::Response::builder()
            .status(200)
            .header("content-length", OBJECT_CONTENT.len())
            .body(SdkBody::empty())
            .unwrap(),
    ));
    let client = ScriptedHttpClient::new(vec![empty_body_503_response(), ok_head_response]);
    let storage = s3_storage_for_test(&client);
    let result = storage.file_num_bytes(Path::new("split.split")).await;
    assert_eq!(result.unwrap(), OBJECT_CONTENT.len() as u64);
    assert_eq!(client.num_requests(), 2);
}
