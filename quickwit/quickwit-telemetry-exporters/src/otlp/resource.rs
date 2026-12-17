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

use opentelemetry::KeyValue;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::resource::{
    EnvResourceDetector, ResourceDetector, TelemetryResourceDetector,
};
use quickwit_common::get_from_env_opt;

const CLUSTER_ID_ATTRIBUTE_KEY: &str = "quickwit.cluster_id";
const NODE_ID_ATTRIBUTE_KEY: &str = "service.instance.id";
const AVAILABILITY_ZONE_ATTRIBUTE_KEY: &str = "cloud.availability_zone";

/// Maps the node identity environment variables to resource attribute keys. Used when the node
/// config could not be loaded before telemetry was initialized.
const NODE_IDENTITY_ENV_KEYS: [(&str, &str); 3] = [
    ("QW_CLUSTER_ID", CLUSTER_ID_ATTRIBUTE_KEY),
    ("QW_NODE_ID", NODE_ID_ATTRIBUTE_KEY),
    ("QW_AVAILABILITY_ZONE", AVAILABILITY_ZONE_ATTRIBUTE_KEY),
];

/// Node resource attributes, read from the node config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeResourceAttributes {
    pub cluster_id: String,
    pub node_id: String,
    pub availability_zone: Option<String>,
}

impl NodeResourceAttributes {
    fn key_values(&self) -> Vec<KeyValue> {
        let mut attributes = vec![
            KeyValue::new(CLUSTER_ID_ATTRIBUTE_KEY, self.cluster_id.clone()),
            KeyValue::new(NODE_ID_ATTRIBUTE_KEY, self.node_id.clone()),
        ];
        if let Some(availability_zone) = &self.availability_zone {
            attributes.push(KeyValue::new(
                AVAILABILITY_ZONE_ATTRIBUTE_KEY,
                availability_zone.clone(),
            ));
        }
        attributes
    }
}

/// Builds the resource attached to all OTLP signals. Without `node_resource_attributes_opt`, the
/// node identity is read from the environment variables.
///
/// Precedence, from lowest to highest: `extra_attributes`, the node identity,
/// `OTEL_RESOURCE_ATTRIBUTES`.
pub(crate) fn quickwit_resource(
    service_version: &str,
    node_resource_attributes_opt: Option<&NodeResourceAttributes>,
    extra_attributes: &[KeyValue],
) -> Resource {
    let node_identity_attributes = match node_resource_attributes_opt {
        Some(node_resource_attributes) => node_resource_attributes.key_values(),
        None => node_identity_attributes(|env_key| get_from_env_opt::<String>(env_key, false)),
    };
    build_resource(
        service_version,
        extra_attributes,
        node_identity_attributes,
        EnvResourceDetector::new(),
    )
}

fn build_resource(
    service_version: &str,
    extra_attributes: &[KeyValue],
    node_identity_attributes: Vec<KeyValue>,
    env_detector: impl ResourceDetector + 'static,
) -> Resource {
    Resource::builder_empty()
        .with_detectors(&[Box::new(TelemetryResourceDetector)])
        .with_service_name("quickwit")
        .with_attribute(KeyValue::new(
            "service.version",
            service_version.to_string(),
        ))
        .with_attributes(extra_attributes.iter().cloned())
        .with_attributes(node_identity_attributes)
        .with_detectors(&[Box::new(env_detector)])
        .build()
}

fn node_identity_attributes(get_env_var: impl Fn(&str) -> Option<String>) -> Vec<KeyValue> {
    let mut attributes = Vec::with_capacity(NODE_IDENTITY_ENV_KEYS.len());

    for (env_key, attribute_key) in NODE_IDENTITY_ENV_KEYS {
        let Some(env_value) = get_env_var(env_key) else {
            continue;
        };
        let trimmed_value = env_value.trim();
        if trimmed_value.is_empty() {
            continue;
        }
        attributes.push(KeyValue::new(attribute_key, trimmed_value.to_string()));
    }
    attributes
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use opentelemetry::{Key, Value};

    use super::*;

    struct StaticResourceDetector(Vec<KeyValue>);

    impl ResourceDetector for StaticResourceDetector {
        fn detect(&self) -> Resource {
            Resource::builder_empty()
                .with_attributes(self.0.clone())
                .build()
        }
    }

    fn attribute(resource: &Resource, key: &'static str) -> Option<Value> {
        resource.get(&Key::from_static_str(key))
    }

    #[test]
    fn test_node_identity_attributes() {
        let env_vars: HashMap<&str, &str> = HashMap::from([
            ("QW_CLUSTER_ID", "my-cluster"),
            ("QW_NODE_ID", " my-node\n"),
            ("QW_AVAILABILITY_ZONE", "  "),
        ]);
        let attributes = node_identity_attributes(|env_key| {
            env_vars.get(env_key).map(|value| value.to_string())
        });
        assert_eq!(
            attributes,
            vec![
                KeyValue::new(CLUSTER_ID_ATTRIBUTE_KEY, "my-cluster"),
                KeyValue::new(NODE_ID_ATTRIBUTE_KEY, "my-node"),
            ]
        );
        assert!(node_identity_attributes(|_| None).is_empty());
    }

    #[test]
    fn test_node_resource_attributes_key_values() {
        let node_resource_attributes = NodeResourceAttributes {
            cluster_id: "my-cluster".to_string(),
            node_id: "my-node".to_string(),
            availability_zone: None,
        };
        assert_eq!(
            node_resource_attributes.key_values(),
            vec![
                KeyValue::new(CLUSTER_ID_ATTRIBUTE_KEY, "my-cluster"),
                KeyValue::new(NODE_ID_ATTRIBUTE_KEY, "my-node"),
            ]
        );
    }

    #[test]
    fn test_build_resource_precedence() {
        let extra_attributes = [
            KeyValue::new(AVAILABILITY_ZONE_ATTRIBUTE_KEY, "us-east-1a"),
            KeyValue::new("cloud.region", "us-east-1"),
            KeyValue::new("host.type", "m8g.xlarge"),
        ];
        let node_identity_attributes = vec![
            KeyValue::new(CLUSTER_ID_ATTRIBUTE_KEY, "my-cluster"),
            KeyValue::new(AVAILABILITY_ZONE_ATTRIBUTE_KEY, "us-east-1b"),
        ];
        let env_detector =
            StaticResourceDetector(vec![KeyValue::new("host.type", "custom-instance-type")]);
        let resource = build_resource(
            "1.2.3",
            &extra_attributes,
            node_identity_attributes,
            env_detector,
        );
        assert_eq!(
            attribute(&resource, "service.name"),
            Some(Value::from("quickwit"))
        );
        assert_eq!(
            attribute(&resource, "service.version"),
            Some(Value::from("1.2.3"))
        );
        assert_eq!(
            attribute(&resource, "telemetry.sdk.name"),
            Some(Value::from("opentelemetry"))
        );
        assert_eq!(
            attribute(&resource, CLUSTER_ID_ATTRIBUTE_KEY),
            Some(Value::from("my-cluster"))
        );
        // The node identity environment variables win over the extra attributes.
        assert_eq!(
            attribute(&resource, AVAILABILITY_ZONE_ATTRIBUTE_KEY),
            Some(Value::from("us-east-1b"))
        );
        assert_eq!(
            attribute(&resource, "cloud.region"),
            Some(Value::from("us-east-1"))
        );
        // `OTEL_RESOURCE_ATTRIBUTES` wins over everything else.
        assert_eq!(
            attribute(&resource, "host.type"),
            Some(Value::from("custom-instance-type"))
        );
    }
}
