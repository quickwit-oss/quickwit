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

//! Best-effort detection of the cloud instance a node runs on (provider, region, zone, instance
//! type, capacity type) from the instance metadata service. Detection fails silently when the
//! metadata service is unreachable, e.g. when pods are blocked from IMDS on EKS.

use std::future::Future;
use std::time::Duration;

use anyhow::Context;
use quickwit_common::get_bool_from_env;
use reqwest::{Client, RequestBuilder};
use serde_json::Value as JsonValue;

const DETECT_CLOUD_METADATA_ENV_KEY: &str = "QW_DETECT_CLOUD_METADATA";

/// Shared by AWS, GCP, and Azure. GCP also serves it as `metadata.google.internal`, which costs
/// DNS lookups through the cluster search domains in pods.
const LINK_LOCAL_METADATA_BASE_URL: &str = "http://169.254.169.254";

const CONNECT_TIMEOUT: Duration = Duration::from_millis(500);
/// Bounds each provider's detection, which may chain several requests.
const DETECTION_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudMetadata {
    provider: &'static str,
    region_opt: Option<String>,
    availability_zone_opt: Option<String>,
    instance_type_opt: Option<String>,
    capacity_type_opt: Option<String>,
}

impl CloudMetadata {
    pub fn resource_attributes(&self) -> Vec<(String, String)> {
        let mut attributes = vec![("cloud.provider".to_string(), self.provider.to_string())];
        let optional_attributes = [
            ("cloud.region", &self.region_opt),
            ("cloud.availability_zone", &self.availability_zone_opt),
            ("host.type", &self.instance_type_opt),
            ("quickwit.capacity_type", &self.capacity_type_opt),
        ];
        for (key, value_opt) in optional_attributes {
            if let Some(value) = value_opt {
                attributes.push((key.to_string(), value.clone()));
            }
        }
        attributes
    }
}

/// Detection is opt-in because it delays startup when the metadata service is unreachable.
pub fn is_cloud_metadata_detection_enabled() -> bool {
    get_bool_from_env(DETECT_CLOUD_METADATA_ENV_KEY, false)
}

/// Returns `Ok(None)` when no metadata service answered.
pub async fn detect_cloud_metadata() -> anyhow::Result<Option<CloudMetadata>> {
    let client = Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .no_proxy()
        .build()
        .context("failed to build metadata service HTTP client")?;
    let (aws_opt, gcp_opt, azure_opt) = tokio::join!(
        with_detection_timeout(detect_aws(&client, LINK_LOCAL_METADATA_BASE_URL)),
        with_detection_timeout(detect_gcp(&client, LINK_LOCAL_METADATA_BASE_URL)),
        with_detection_timeout(detect_azure(&client, LINK_LOCAL_METADATA_BASE_URL)),
    );
    Ok(aws_opt.or(gcp_opt).or(azure_opt))
}

async fn with_detection_timeout(
    detection: impl Future<Output = Option<CloudMetadata>>,
) -> Option<CloudMetadata> {
    tokio::time::timeout(DETECTION_TIMEOUT, detection)
        .await
        .ok()
        .flatten()
}

async fn fetch_text(request: RequestBuilder) -> Option<String> {
    let response = request.send().await.ok()?.error_for_status().ok()?;
    let text = response.text().await.ok()?;
    let trimmed_text = text.trim();
    if trimmed_text.is_empty() {
        return None;
    }
    Some(trimmed_text.to_string())
}

async fn detect_aws(client: &Client, base_url: &str) -> Option<CloudMetadata> {
    let token_request = client
        .put(format!("{base_url}/latest/api/token"))
        .header("X-aws-ec2-metadata-token-ttl-seconds", "60");
    let token = fetch_text(token_request).await?;

    let get_metadata = |path: &str| {
        let request = client
            .get(format!("{base_url}/latest/meta-data/{path}"))
            .header("X-aws-ec2-metadata-token", &token);
        fetch_text(request)
    };
    let (region_opt, availability_zone_opt, instance_type_opt, instance_life_cycle_opt) = tokio::join!(
        get_metadata("placement/region"),
        get_metadata("placement/availability-zone"),
        get_metadata("instance-type"),
        get_metadata("instance-life-cycle"),
    );
    // Other metadata services may answer the token request.
    if region_opt.is_none() && instance_type_opt.is_none() {
        return None;
    }
    let capacity_type_opt = instance_life_cycle_opt.as_deref().map(aws_capacity_type);
    Some(CloudMetadata {
        provider: "aws",
        region_opt,
        availability_zone_opt,
        instance_type_opt,
        capacity_type_opt,
    })
}

/// Other purchasing options (Capacity Blocks, etc.) are not reclaimed like spot instances.
fn aws_capacity_type(instance_life_cycle: &str) -> String {
    if instance_life_cycle == "spot" {
        "spot".to_string()
    } else {
        "on_demand".to_string()
    }
}

async fn detect_gcp(client: &Client, base_url: &str) -> Option<CloudMetadata> {
    let get_metadata = |path: &str| {
        let request = client
            .get(format!("{base_url}/computeMetadata/v1/instance/{path}"))
            .header("Metadata-Flavor", "Google");
        fetch_text(request)
    };
    // The GKE metadata server (Workload Identity) only serves `zone` among these keys.
    let (zone_path_opt, machine_type_path_opt, provisioning_model_opt, preemptible_opt) = tokio::join!(
        get_metadata("zone"),
        get_metadata("machine-type"),
        get_metadata("scheduling/provisioning-model"),
        get_metadata("scheduling/preemptible"),
    );
    // Both are returned as paths, e.g. `projects/123/zones/us-central1-a`.
    let availability_zone_opt = zone_path_opt.as_deref().and_then(last_path_segment);
    let instance_type_opt = machine_type_path_opt.as_deref().and_then(last_path_segment);
    if availability_zone_opt.is_none() && instance_type_opt.is_none() {
        return None;
    }
    let region_opt = availability_zone_opt
        .as_deref()
        .and_then(|zone| zone.rsplit_once('-'))
        .map(|(region, _)| region.to_string());
    let capacity_type_opt = gcp_capacity_type(
        provisioning_model_opt.as_deref(),
        preemptible_opt.as_deref(),
    );
    Some(CloudMetadata {
        provider: "gcp",
        region_opt,
        availability_zone_opt,
        instance_type_opt,
        capacity_type_opt,
    })
}

/// Spot VMs are identified by their `SPOT` provisioning model, legacy preemptible VMs by their
/// `preemptible` flag. The `provisioning-model` metadata key is undocumented, hence the fallback.
fn gcp_capacity_type(
    provisioning_model_opt: Option<&str>,
    preemptible_opt: Option<&str>,
) -> Option<String> {
    if provisioning_model_opt.is_none() && preemptible_opt.is_none() {
        return None;
    }
    let is_spot_provisioning_model = matches!(
        provisioning_model_opt,
        Some(provisioning_model) if provisioning_model.eq_ignore_ascii_case("spot")
    );
    let is_preemptible = matches!(
        preemptible_opt,
        Some(preemptible) if preemptible.eq_ignore_ascii_case("true")
    );
    if is_spot_provisioning_model || is_preemptible {
        Some("spot".to_string())
    } else {
        Some("on_demand".to_string())
    }
}

async fn detect_azure(client: &Client, base_url: &str) -> Option<CloudMetadata> {
    let request = client
        .get(format!(
            "{base_url}/metadata/instance/compute?api-version=2021-02-01"
        ))
        .header("Metadata", "true");
    let compute_json = fetch_text(request).await?;
    parse_azure_compute_metadata(&compute_json)
}

fn parse_azure_compute_metadata(compute_json: &str) -> Option<CloudMetadata> {
    let compute: JsonValue = serde_json::from_str(compute_json).ok()?;
    let get_field = |field: &str| {
        compute
            .get(field)
            .and_then(JsonValue::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    };
    let region_opt = get_field("location");
    let instance_type_opt = get_field("vmSize");
    if region_opt.is_none() && instance_type_opt.is_none() {
        return None;
    }
    // Matches the `topology.kubernetes.io/zone` node label on Azure Kubernetes Service, e.g.
    // `eastus-1`.
    let availability_zone_opt = match (region_opt.as_deref(), get_field("zone")) {
        (Some(region), Some(zone)) => Some(format!("{region}-{zone}")),
        _ => None,
    };
    let capacity_type_opt = get_field("priority").map(|priority| match priority.as_str() {
        "Spot" | "Low" => "spot".to_string(),
        _ => "on_demand".to_string(),
    });
    Some(CloudMetadata {
        provider: "azure",
        region_opt,
        availability_zone_opt,
        instance_type_opt,
        capacity_type_opt,
    })
}

fn last_path_segment(path: &str) -> Option<String> {
    path.rsplit('/')
        .next()
        .filter(|segment| !segment.is_empty())
        .map(str::to_string)
}

/// Fallback for AWS Nitro instances when IMDS is unreachable.
pub fn detect_cloud_metadata_from_dmi() -> Option<CloudMetadata> {
    let sys_vendor = std::fs::read_to_string("/sys/devices/virtual/dmi/id/sys_vendor").ok()?;
    if sys_vendor.trim() != "Amazon EC2" {
        return None;
    }
    let instance_type_opt = std::fs::read_to_string("/sys/devices/virtual/dmi/id/product_name")
        .ok()
        .map(|product_name| product_name.trim().to_string())
        .filter(|product_name| !product_name.is_empty());
    Some(CloudMetadata {
        provider: "aws",
        region_opt: None,
        availability_zone_opt: None,
        instance_type_opt,
        capacity_type_opt: None,
    })
}

#[cfg(test)]
mod tests {
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;

    fn test_client() -> Client {
        Client::builder()
            .no_proxy()
            .build()
            .expect("client should build")
    }

    async fn mount_text(server: &MockServer, http_method: &str, url_path: &str, body: &str) {
        Mock::given(method(http_method))
            .and(path(url_path))
            .respond_with(ResponseTemplate::new(200).set_body_string(body))
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn test_detect_aws() {
        let server = MockServer::start().await;
        mount_text(&server, "PUT", "/latest/api/token", "test-token").await;
        for (url_path, body) in [
            ("/latest/meta-data/placement/region", "us-east-1"),
            (
                "/latest/meta-data/placement/availability-zone",
                "us-east-1a",
            ),
            ("/latest/meta-data/instance-type", "m8g.2xlarge"),
            ("/latest/meta-data/instance-life-cycle", "on-demand"),
        ] {
            Mock::given(method("GET"))
                .and(path(url_path))
                .and(header("X-aws-ec2-metadata-token", "test-token"))
                .respond_with(ResponseTemplate::new(200).set_body_string(body))
                .mount(&server)
                .await;
        }
        let cloud_metadata = detect_aws(&test_client(), &server.uri())
            .await
            .expect("AWS metadata should be detected");
        assert_eq!(
            cloud_metadata,
            CloudMetadata {
                provider: "aws",
                region_opt: Some("us-east-1".to_string()),
                availability_zone_opt: Some("us-east-1a".to_string()),
                instance_type_opt: Some("m8g.2xlarge".to_string()),
                capacity_type_opt: Some("on_demand".to_string()),
            }
        );
        assert_eq!(
            cloud_metadata.resource_attributes(),
            [
                ("cloud.provider", "aws"),
                ("cloud.region", "us-east-1"),
                ("cloud.availability_zone", "us-east-1a"),
                ("host.type", "m8g.2xlarge"),
                ("quickwit.capacity_type", "on_demand"),
            ]
            .map(|(key, value)| (key.to_string(), value.to_string()))
        );
    }

    #[tokio::test]
    async fn test_detect_aws_without_metadata() {
        let server = MockServer::start().await;
        mount_text(&server, "PUT", "/latest/api/token", "test-token").await;
        assert!(detect_aws(&test_client(), &server.uri()).await.is_none());
    }

    #[tokio::test]
    async fn test_detect_aws_without_token() {
        let server = MockServer::start().await;
        assert!(detect_aws(&test_client(), &server.uri()).await.is_none());
    }

    #[test]
    fn test_aws_capacity_type() {
        assert_eq!(aws_capacity_type("spot"), "spot");
        assert_eq!(aws_capacity_type("on-demand"), "on_demand");
        assert_eq!(aws_capacity_type("capacity-block"), "on_demand");
    }

    #[tokio::test]
    async fn test_detect_gcp() {
        let server = MockServer::start().await;
        for (url_path, body) in [
            (
                "/computeMetadata/v1/instance/zone",
                "projects/123/zones/us-central1-a",
            ),
            (
                "/computeMetadata/v1/instance/machine-type",
                "projects/123/machineTypes/n4-standard-8",
            ),
            (
                "/computeMetadata/v1/instance/scheduling/provisioning-model",
                "SPOT",
            ),
            (
                "/computeMetadata/v1/instance/scheduling/preemptible",
                "FALSE",
            ),
        ] {
            Mock::given(method("GET"))
                .and(path(url_path))
                .and(header("Metadata-Flavor", "Google"))
                .respond_with(ResponseTemplate::new(200).set_body_string(body))
                .mount(&server)
                .await;
        }
        let cloud_metadata = detect_gcp(&test_client(), &server.uri())
            .await
            .expect("GCP metadata should be detected");
        assert_eq!(
            cloud_metadata,
            CloudMetadata {
                provider: "gcp",
                region_opt: Some("us-central1".to_string()),
                availability_zone_opt: Some("us-central1-a".to_string()),
                instance_type_opt: Some("n4-standard-8".to_string()),
                capacity_type_opt: Some("spot".to_string()),
            }
        );
    }

    #[tokio::test]
    async fn test_detect_gcp_zone_only() {
        let server = MockServer::start().await;
        mount_text(
            &server,
            "GET",
            "/computeMetadata/v1/instance/zone",
            "projects/123/zones/europe-west4-b",
        )
        .await;
        let cloud_metadata = detect_gcp(&test_client(), &server.uri())
            .await
            .expect("GCP metadata should be detected");
        assert_eq!(
            cloud_metadata,
            CloudMetadata {
                provider: "gcp",
                region_opt: Some("europe-west4".to_string()),
                availability_zone_opt: Some("europe-west4-b".to_string()),
                instance_type_opt: None,
                capacity_type_opt: None,
            }
        );
    }

    #[test]
    fn test_gcp_capacity_type() {
        for (provisioning_model_opt, preemptible_opt, expected_capacity_type) in [
            (None, None, None),
            (Some("SPOT"), None, Some("spot")),
            (Some("SPOT"), Some("FALSE"), Some("spot")),
            (Some("STANDARD"), Some("TRUE"), Some("spot")),
            (None, Some("TRUE"), Some("spot")),
            (Some("STANDARD"), Some("FALSE"), Some("on_demand")),
            (None, Some("FALSE"), Some("on_demand")),
            (Some("FLEX_START"), None, Some("on_demand")),
        ] {
            assert_eq!(
                gcp_capacity_type(provisioning_model_opt, preemptible_opt).as_deref(),
                expected_capacity_type,
                "provisioning model: {provisioning_model_opt:?}, preemptible: {preemptible_opt:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_detect_gcp_not_found() {
        let server = MockServer::start().await;
        assert!(detect_gcp(&test_client(), &server.uri()).await.is_none());
    }

    #[tokio::test]
    async fn test_detect_azure() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/metadata/instance/compute"))
            .and(header("Metadata", "true"))
            .respond_with(ResponseTemplate::new(200).set_body_string(
                r#"{"location": "eastus", "zone": "1", "vmSize": "Standard_D8ps_v6", "priority": "Regular"}"#,
            ))
            .mount(&server)
            .await;
        let cloud_metadata = detect_azure(&test_client(), &server.uri())
            .await
            .expect("Azure metadata should be detected");
        assert_eq!(
            cloud_metadata,
            CloudMetadata {
                provider: "azure",
                region_opt: Some("eastus".to_string()),
                availability_zone_opt: Some("eastus-1".to_string()),
                instance_type_opt: Some("Standard_D8ps_v6".to_string()),
                capacity_type_opt: Some("on_demand".to_string()),
            }
        );
    }

    #[test]
    fn test_parse_azure_compute_metadata() {
        assert!(parse_azure_compute_metadata("not json").is_none());
        assert!(parse_azure_compute_metadata("{}").is_none());

        let cloud_metadata = parse_azure_compute_metadata(
            r#"{"location": "westeurope", "zone": "", "vmSize": "Standard_E8s_v5", "priority": "Spot"}"#,
        )
        .expect("Azure metadata should parse");
        assert_eq!(cloud_metadata.availability_zone_opt, None);
        assert_eq!(cloud_metadata.capacity_type_opt.as_deref(), Some("spot"));
    }
}
