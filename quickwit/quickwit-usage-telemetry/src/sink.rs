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

use std::time::Duration;

use anyhow::{Context, ensure};
use async_trait::async_trait;
use reqwest::redirect::Policy;
use reqwest::{Client, Response, Url};
use tokio::sync::mpsc::UnboundedSender;
use tracing::{debug, warn};

use crate::payload::TelemetryPayload;

const DEFAULT_USAGE_TELEMETRY_URL: &str = "https://telemetry.quickwit.io/";

fn usage_telemetry_url() -> anyhow::Result<Url> {
    if let Some(url) = std::env::var_os("QW_USAGE_TELEMETRY_URL") {
        return parse_endpoint(&url.to_string_lossy());
    }
    if let Some(url) = std::env::var_os("TELEMETRY_INGEST_API") {
        warn!(
            "environment variable TELEMETRY_INGEST_API is deprecated, use QW_USAGE_TELEMETRY_URL \
             instead"
        );
        return parse_endpoint(&url.to_string_lossy());
    }
    parse_endpoint(DEFAULT_USAGE_TELEMETRY_URL)
}

fn parse_endpoint(endpoint_str: &str) -> anyhow::Result<Url> {
    let endpoint = Url::parse(endpoint_str).context("invalid usage telemetry URL")?;
    ensure!(
        matches!(endpoint.scheme(), "http" | "https"),
        "usage telemetry URL must use HTTP or HTTPS"
    );
    Ok(endpoint)
}

#[async_trait]
pub trait Sink: Send + Sync + 'static {
    async fn send_payload(&self, payload: TelemetryPayload);
}
pub struct HttpClient {
    client: Client,
    endpoint: Url,
}

impl HttpClient {
    pub fn try_new() -> anyhow::Result<Self> {
        let endpoint = usage_telemetry_url()?;
        let client = Client::builder()
            .redirect(Policy::limited(3))
            .timeout(Duration::from_secs(10))
            .build()?;
        Ok(HttpClient { client, endpoint })
    }

    /// Endpoint origin with credentials, path and query removed for logging.
    pub fn endpoint_origin(&self) -> String {
        self.endpoint.origin().ascii_serialization()
    }
}

#[async_trait]
impl Sink for UnboundedSender<TelemetryPayload> {
    async fn send_payload(&self, payload: TelemetryPayload) {
        let _ = self.send(payload);
    }
}

#[async_trait]
impl Sink for HttpClient {
    async fn send_payload(&self, payload: TelemetryPayload) {
        let send_result = self
            .client
            .post(self.endpoint.clone())
            .json(&payload)
            .send()
            .await
            .and_then(Response::error_for_status);
        if let Err(error) = send_result {
            debug!(error = ?error.without_url(), "failed to send telemetry request");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_endpoint() {
        assert!(parse_endpoint(DEFAULT_USAGE_TELEMETRY_URL).is_ok());
        assert!(parse_endpoint("http://127.0.0.1:8080/").is_ok());
        for invalid_endpoint in ["", "telemetry.quickwit.io", "ftp://telemetry.quickwit.io/"] {
            assert!(
                parse_endpoint(invalid_endpoint).is_err(),
                "{invalid_endpoint}"
            );
        }
    }
}
