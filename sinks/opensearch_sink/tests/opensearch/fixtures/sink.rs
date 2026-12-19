// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use super::container::{
    DEFAULT_TEST_STREAM, DEFAULT_TEST_TOPIC, DEFAULT_TEST_TOPIC_2, OpenSearchContainer,
    OpenSearchOps, create_http_client, fixture_index_name,
};
use super::poll_until;
use async_trait::async_trait;
use integration::harness::{TestBinaryError, TestFixture};
use reqwest_middleware::ClientWithMiddleware as HttpClient;
use std::collections::HashMap;
use std::ops::Deref;
use tracing::info;

const ENV_SINK_URL: &str = "IGGY_CONNECTORS_SINK_OPENSEARCH_PLUGIN_CONFIG_URL";
const ENV_SINK_INDEX: &str = "IGGY_CONNECTORS_SINK_OPENSEARCH_PLUGIN_CONFIG_INDEX";
const ENV_SINK_DOCUMENT_ID_FIELD: &str =
    "IGGY_CONNECTORS_SINK_OPENSEARCH_PLUGIN_CONFIG_DOCUMENT_ID_FIELD";
const ENV_SINK_CREATE_INDEX_IF_NOT_EXISTS: &str =
    "IGGY_CONNECTORS_SINK_OPENSEARCH_PLUGIN_CONFIG_CREATE_INDEX_IF_NOT_EXISTS";
// Without this, a write is not visible to `_search`/`_count` until the next
// index refresh (default ~1s), which makes read-after-write assertions
// flaky. `wait_for` blocks the bulk response until the write is visible,
// exercising the `refresh` config option end-to-end.
const ENV_SINK_REFRESH: &str = "IGGY_CONNECTORS_SINK_OPENSEARCH_PLUGIN_CONFIG_REFRESH";
const ENV_SINK_STREAMS_0_STREAM: &str = "IGGY_CONNECTORS_SINK_OPENSEARCH_STREAMS_0_STREAM";
const ENV_SINK_STREAMS_0_TOPICS: &str = "IGGY_CONNECTORS_SINK_OPENSEARCH_STREAMS_0_TOPICS";
const ENV_SINK_STREAMS_0_SCHEMA: &str = "IGGY_CONNECTORS_SINK_OPENSEARCH_STREAMS_0_SCHEMA";
const ENV_SINK_STREAMS_0_CONSUMER_GROUP: &str =
    "IGGY_CONNECTORS_SINK_OPENSEARCH_STREAMS_0_CONSUMER_GROUP";
// A second stream entry, subscribed to a distinct topic under the `raw`
// schema, so the same live-server test can prove
// `PayloadDocument::from_raw`'s two branches (valid-JSON-as-raw-bytes, and
// the base64 fallback for non-JSON bytes) alongside the `json`-schema
// coverage on stream 0.
const ENV_SINK_STREAMS_1_STREAM: &str = "IGGY_CONNECTORS_SINK_OPENSEARCH_STREAMS_1_STREAM";
const ENV_SINK_STREAMS_1_TOPICS: &str = "IGGY_CONNECTORS_SINK_OPENSEARCH_STREAMS_1_TOPICS";
const ENV_SINK_STREAMS_1_SCHEMA: &str = "IGGY_CONNECTORS_SINK_OPENSEARCH_STREAMS_1_SCHEMA";
const ENV_SINK_STREAMS_1_CONSUMER_GROUP: &str =
    "IGGY_CONNECTORS_SINK_OPENSEARCH_STREAMS_1_CONSUMER_GROUP";
const ENV_SINK_PATH: &str = "IGGY_CONNECTORS_SINK_OPENSEARCH_PATH";
const ENV_SINK_DELIVERY_GUARANTEE: &str = "IGGY_CONNECTORS_SINK_OPENSEARCH_DELIVERY_GUARANTEE";
const ENV_SINK_DELIVERY_RETRY_INITIAL_BACKOFF: &str =
    "IGGY_CONNECTORS_SINK_OPENSEARCH_DELIVERY_RETRY_INITIAL_BACKOFF";
const ENV_SINK_DELIVERY_RETRY_MAX_BACKOFF: &str =
    "IGGY_CONNECTORS_SINK_OPENSEARCH_DELIVERY_RETRY_MAX_BACKOFF";

const FIRST_BACKING_INDEX_SUFFIX: &str = "-000001";

pub const SINK_CONSUMER_GROUP: &str = "opensearch_sink";

pub struct OpenSearchSinkFixture {
    container: OpenSearchContainer,
    http_client: HttpClient,
    // Unique per fixture so tests sharing the reused container never collide
    // on the same index. The connector writes here via ENV_SINK_INDEX.
    index: String,
}

impl OpenSearchOps for OpenSearchSinkFixture {
    fn container(&self) -> &OpenSearchContainer {
        &self.container
    }

    fn http_client(&self) -> &HttpClient {
        &self.http_client
    }
}

impl OpenSearchSinkFixture {
    pub fn index(&self) -> &str {
        &self.index
    }

    pub async fn wait_for_document_count(
        &self,
        expected_count: u64,
    ) -> Result<u64, TestBinaryError> {
        let count = self
            .poll_document_count(&self.index, expected_count)
            .await
            .map_err(|reason| TestBinaryError::InvalidState {
                message: format!("expected at least {expected_count} documents {reason}"),
            })?;
        info!("Found {count} documents in OpenSearch (expected {expected_count})");
        Ok(count)
    }

    /// Waits until the sink has created its index on `open()`.
    pub async fn wait_for_index(&self) -> Result<(), TestBinaryError> {
        let url = &format!("{}/{}", self.container().base_url, self.index);
        poll_until(|| async move {
            match self.http_client.head(url).send().await {
                Ok(response) if response.status().is_success() => Ok(()),
                Ok(response) => Err(format!("its status is {}", response.status())),
                Err(error) => Err(format!("failed to query the index: {error}")),
            }
        })
        .await
        .map_err(|reason| TestBinaryError::InvalidState {
            message: format!("index {} was not created {reason}", self.index),
        })
    }

    /// The index's field mappings, its `mappings.properties`.
    pub async fn field_mappings(&self) -> Result<serde_json::Value, TestBinaryError> {
        let url = format!("{}/{}/_mapping", self.container().base_url, self.index);
        let response = self.http_client.get(&url).send().await.map_err(|error| {
            TestBinaryError::InvalidState {
                message: format!("Failed to read OpenSearch mapping: {error}"),
            }
        })?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(TestBinaryError::InvalidState {
                message: format!("Failed to read OpenSearch mapping: status={status}, body={body}"),
            });
        }
        let mapping = response
            .json::<serde_json::Value>()
            .await
            .map_err(|error| TestBinaryError::InvalidState {
                message: format!("Failed to parse OpenSearch mapping: {error}"),
            })?;
        Ok(mapping[&self.index]["mappings"]["properties"].clone())
    }

    /// Writes one document straight into the index, bypassing the sink.
    pub async fn index_document(
        &self,
        id: &str,
        document: &serde_json::Value,
    ) -> Result<(), TestBinaryError> {
        let url = format!(
            "{}/{}/_doc/{id}?refresh=true",
            self.container().base_url,
            self.index
        );
        let response = self
            .http_client
            .put(&url)
            .json(document)
            .send()
            .await
            .map_err(|error| TestBinaryError::InvalidState {
                message: format!("Failed to index OpenSearch document: {error}"),
            })?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(TestBinaryError::InvalidState {
                message: format!(
                    "Failed to index OpenSearch document: status={status}, body={body}"
                ),
            });
        }
        Ok(())
    }
}

#[async_trait]
impl TestFixture for OpenSearchSinkFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = OpenSearchContainer::start().await?;
        let http_client = create_http_client();
        let index = fixture_index_name("messages");

        Ok(Self {
            container,
            http_client,
            index,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        HashMap::from([
            (ENV_SINK_URL.to_string(), self.container.base_url.clone()),
            (ENV_SINK_INDEX.to_string(), self.index.clone()),
            (
                ENV_SINK_DOCUMENT_ID_FIELD.to_string(),
                "order_id".to_string(),
            ),
            (ENV_SINK_REFRESH.to_string(), "wait_for".to_string()),
            (
                ENV_SINK_STREAMS_0_STREAM.to_string(),
                DEFAULT_TEST_STREAM.to_string(),
            ),
            (
                ENV_SINK_STREAMS_0_TOPICS.to_string(),
                format!("[{DEFAULT_TEST_TOPIC}]"),
            ),
            (ENV_SINK_STREAMS_0_SCHEMA.to_string(), "json".to_string()),
            (
                ENV_SINK_STREAMS_0_CONSUMER_GROUP.to_string(),
                SINK_CONSUMER_GROUP.to_string(),
            ),
            (
                ENV_SINK_STREAMS_1_STREAM.to_string(),
                DEFAULT_TEST_STREAM.to_string(),
            ),
            (
                ENV_SINK_STREAMS_1_TOPICS.to_string(),
                format!("[{DEFAULT_TEST_TOPIC_2}]"),
            ),
            (ENV_SINK_STREAMS_1_SCHEMA.to_string(), "raw".to_string()),
            (
                ENV_SINK_STREAMS_1_CONSUMER_GROUP.to_string(),
                "opensearch_sink_raw".to_string(),
            ),
            (
                ENV_SINK_PATH.to_string(),
                "libiggy_connector_opensearch_sink".to_string(),
            ),
        ])
    }
}

/// The default sink fixture with `document_id_field = "_id"`, the setup for
/// MongoDB- or CDC-shaped payloads that already carry their own `_id`.
pub struct OpenSearchIdFieldSinkFixture {
    inner: OpenSearchSinkFixture,
}

impl Deref for OpenSearchIdFieldSinkFixture {
    type Target = OpenSearchSinkFixture;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[async_trait]
impl TestFixture for OpenSearchIdFieldSinkFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self {
            inner: OpenSearchSinkFixture::setup().await?,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.inner.connectors_runtime_envs();
        envs.insert(ENV_SINK_DOCUMENT_ID_FIELD.to_string(), "_id".to_string());
        envs
    }
}

/// The default sink fixture, delivering at least once.
pub struct OpenSearchAtLeastOnceSinkFixture {
    inner: OpenSearchSinkFixture,
}

impl Deref for OpenSearchAtLeastOnceSinkFixture {
    type Target = OpenSearchSinkFixture;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[async_trait]
impl TestFixture for OpenSearchAtLeastOnceSinkFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self {
            inner: OpenSearchSinkFixture::setup().await?,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.inner.connectors_runtime_envs();
        envs.extend([
            (
                ENV_SINK_DELIVERY_GUARANTEE.to_string(),
                "at_least_once".to_string(),
            ),
            (
                ENV_SINK_DELIVERY_RETRY_INITIAL_BACKOFF.to_string(),
                "100ms".to_string(),
            ),
            (
                ENV_SINK_DELIVERY_RETRY_MAX_BACKOFF.to_string(),
                "300ms".to_string(),
            ),
        ]);
        envs
    }
}

/// The default sink fixture, writing through an alias. The alias exists over
/// one backing index marked as its write index, and
/// `create_index_if_not_exists = false`, following the README's "Aliases and
/// Rollover" section but without its index template, so backing indices get
/// default mappings. `index()` is the alias name.
pub struct OpenSearchAliasSinkFixture {
    inner: OpenSearchSinkFixture,
    backing_index: String,
}

impl Deref for OpenSearchAliasSinkFixture {
    type Target = OpenSearchSinkFixture;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl OpenSearchAliasSinkFixture {
    pub fn backing_index(&self) -> &str {
        &self.backing_index
    }
}

#[async_trait]
impl TestFixture for OpenSearchAliasSinkFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let inner = OpenSearchSinkFixture::setup().await?;
        let backing_index = format!("{}{FIRST_BACKING_INDEX_SUFFIX}", inner.index());
        let body = serde_json::json!({
            "aliases": { inner.index(): { "is_write_index": true } }
        });

        let response = inner
            .http_client()
            .put(format!("{}/{backing_index}", inner.container().base_url))
            .json(&body)
            .send()
            .await
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "OpenSearchAliasSinkFixture".to_string(),
                message: format!("Failed to create backing index: {error}"),
            })?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(TestBinaryError::FixtureSetup {
                fixture_type: "OpenSearchAliasSinkFixture".to_string(),
                message: format!("Failed to create backing index: status={status}, body={body}"),
            });
        }

        Ok(Self {
            inner,
            backing_index,
        })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.inner.connectors_runtime_envs();
        envs.insert(
            ENV_SINK_CREATE_INDEX_IF_NOT_EXISTS.to_string(),
            "false".to_string(),
        );
        envs
    }
}
