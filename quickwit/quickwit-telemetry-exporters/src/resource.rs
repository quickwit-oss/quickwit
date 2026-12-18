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

/// Describes the process emitting telemetry. Exporters translate it into their own resource
/// model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TelemetryResource {
    pub service_version: String,
    /// Read from the node identity environment variables when `None`.
    pub node_attributes_opt: Option<NodeResourceAttributes>,
    /// Lowest precedence: the node identity and `OTEL_RESOURCE_ATTRIBUTES` win over them.
    pub extra_attributes: Vec<(String, String)>,
}

/// Node resource attributes, read from the node config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeResourceAttributes {
    pub cluster_id: String,
    pub node_id: String,
    pub availability_zone: Option<String>,
}
