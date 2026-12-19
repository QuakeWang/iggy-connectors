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

use super::{poll_until, probe_reason};
use integration::harness::TestBinaryError;
use reqwest_middleware::ClientWithMiddleware as HttpClient;
use reqwest_retry::RetryTransientMiddleware;
use reqwest_retry::policies::ExponentialBackoff;
use serde::Deserialize;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use testcontainers_modules::testcontainers::core::wait::HttpWaitStrategy;
use testcontainers_modules::testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{
    ContainerAsync, GenericImage, ImageExt, ReuseDirective,
};
use tokio::time::sleep;
use tracing::{info, warn};
use uuid::{Uuid, fmt::Simple};

const OPENSEARCH_IMAGE: &str = "opensearchproject/opensearch";
// Pinned rather than a floating major tag: verified against this exact tag
// that DISABLE_SECURITY_PLUGIN=true still boots green over plain HTTP with no
// OPENSEARCH_INITIAL_ADMIN_PASSWORD (required since 2.12 unless the security
// plugin is disabled).
const OPENSEARCH_TAG: &str = "3.8.0";
const OPENSEARCH_PORT: u16 = 9200;
const OPENSEARCH_HEALTH_ENDPOINT: &str = "/_cluster/health";
// Fixed name + ReuseDirective::Always shares one container across nextest's
// per-test processes, mirroring the Elasticsearch fixture: the first test
// creates it, later test processes attach by name. Per-test isolation comes
// from a unique index per fixture, not a fresh container. Reuse matches by
// name, not image, so the name differs from the OpenSearch source fixture,
// which runs another OpenSearch version. Docker matches names by substring,
// so neither name may contain the other.
const OPENSEARCH_CONTAINER_NAME: &str = "iggy-test-sink-opensearch";
// Indices from earlier runs older than this are leftovers. Under nextest a
// live test's index is at most about 5 minutes old (terminate-after), so
// the sweep cannot race it. Under plain `cargo test`, or with a test paused
// in a debugger past this age, another run can delete a live index.
const STALE_INDEX_MAX_AGE: Duration = Duration::from_mins(30);
// Every index a fixture creates starts with this, and nothing else should.
const FIXTURE_INDEX_NAMESPACE: &str = "iggy_test_";
// Narrows the listing. `is_fixture_index` decides what is deleted.
const STALE_INDEX_PATTERN: &str = "iggy_test_*";
// One pipeline for every test that needs it, so a failed run leaves nothing new.
const DROP_PIPELINE: &str = "iggy_test_drop_skipped";
// OpenSearch pads the rollover number of a backing index to six digits, and a
// number past 999999 grows longer.
const ROLLOVER_SUFFIX_MIN_DIGITS: usize = 6;

pub const DEFAULT_TEST_STREAM: &str = "test_stream";
pub const DEFAULT_TEST_TOPIC: &str = "test_topic";
pub const DEFAULT_TEST_TOPIC_2: &str = "test_topic_2";

/// An alias's backing index adds `-` and a rollover number to this name.
pub fn fixture_index_name(kind: &str) -> String {
    let name = format!(
        "{FIXTURE_INDEX_NAMESPACE}{kind}_{}",
        Uuid::new_v4().simple()
    );
    debug_assert!(
        is_fixture_index(&name),
        "kind '{kind}' gives an index name the stale index sweep would never delete"
    );
    name
}

#[derive(Debug, Deserialize)]
pub struct OpenSearchCountResponse {
    pub count: u64,
}

#[derive(Debug, Deserialize)]
struct RolloverResponse {
    rolled_over: bool,
    new_index: String,
}

pub struct OpenSearchContainer {
    #[expect(
        dead_code,
        reason = "Held so testcontainers' Drop runs on test exit, which ReuseDirective::Always makes leave the container running for the next test"
    )]
    container: ContainerAsync<GenericImage>,
    pub base_url: String,
}

/// See [`start_shared_container`]: same create-or-attach race as the
/// Elasticsearch fixture, same bound.
const CONTAINER_START_ATTEMPTS: u32 = 30;
const CONTAINER_START_RETRY_DELAY: Duration = Duration::from_secs(1);
const CLUSTER_READY_TIMEOUT: Duration = Duration::from_secs(120);
const CLUSTER_READY_INTERVAL: Duration = Duration::from_millis(250);
const CLUSTER_READY_REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

async fn start_shared_container() -> Result<ContainerAsync<GenericImage>, TestBinaryError> {
    let mut conflict = String::new();
    for attempt in 1..=CONTAINER_START_ATTEMPTS {
        // Rebuilt per attempt because `start` consumes the request.
        let result = GenericImage::new(OPENSEARCH_IMAGE, OPENSEARCH_TAG)
            .with_exposed_port(OPENSEARCH_PORT.tcp())
            .with_wait_for(WaitFor::http(
                HttpWaitStrategy::new(OPENSEARCH_HEALTH_ENDPOINT)
                    .with_port(OPENSEARCH_PORT.tcp())
                    .with_expected_status_code(200u16),
            ))
            .with_startup_timeout(CLUSTER_READY_TIMEOUT)
            .with_env_var("discovery.type", "single-node")
            .with_env_var("DISABLE_SECURITY_PLUGIN", "true")
            .with_env_var("DISABLE_INSTALL_DEMO_CONFIG", "true")
            .with_env_var("OPENSEARCH_JAVA_OPTS", "-Xms512m -Xmx512m")
            .with_mapped_port(0, OPENSEARCH_PORT.tcp())
            .with_container_name(OPENSEARCH_CONTAINER_NAME)
            .with_reuse(ReuseDirective::Always)
            .start()
            .await;

        match result {
            Ok(container) => return Ok(container),
            Err(error) => {
                let message = error.to_string();
                if !message.contains("is already in use") {
                    return Err(TestBinaryError::FixtureSetup {
                        fixture_type: "OpenSearchContainer".to_string(),
                        message: format!("Failed to start container: {message}"),
                    });
                }
                info!(
                    "OpenSearch container name taken by another test (attempt {attempt}), retrying to attach"
                );
                conflict = message;
                sleep(CONTAINER_START_RETRY_DELAY).await;
            }
        }
    }

    Err(TestBinaryError::FixtureSetup {
        fixture_type: "OpenSearchContainer".to_string(),
        message: format!(
            "Failed to attach to container '{OPENSEARCH_CONTAINER_NAME}' after \
             {CONTAINER_START_ATTEMPTS} attempts: {conflict}"
        ),
    })
}

impl OpenSearchContainer {
    pub async fn start() -> Result<Self, TestBinaryError> {
        let deadline = Instant::now() + CLUSTER_READY_TIMEOUT;
        let container = start_shared_container().await?;

        info!("Started OpenSearch container");

        let mapped_port = container
            .ports()
            .await
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "OpenSearchContainer".to_string(),
                message: format!("Failed to get ports: {error}"),
            })?
            .map_to_host_port_ipv4(OPENSEARCH_PORT)
            .ok_or_else(|| TestBinaryError::FixtureSetup {
                fixture_type: "OpenSearchContainer".to_string(),
                message: "No mapping for OpenSearch port".to_string(),
            })?;

        // IPv4 loopback, as the Elasticsearch fixture uses: Docker publishes
        // the port on 0.0.0.0, and `localhost` can resolve to ::1 first on macOS.
        let base_url = format!("http://127.0.0.1:{mapped_port}");
        info!("OpenSearch container available at {base_url}");

        let started = Self {
            container,
            base_url,
        };
        // testcontainers skips its wait on a reused container, and its wait
        // passes on a red cluster.
        started.wait_until_ready(deadline).await?;
        started.sweep_stale_indices().await;
        Ok(started)
    }

    async fn wait_until_ready(&self, deadline: Instant) -> Result<(), TestBinaryError> {
        #[derive(Deserialize)]
        struct ClusterHealth {
            timed_out: bool,
        }

        // No retries: a hung request would look like a stuck test.
        let client = reqwest::Client::builder()
            .timeout(CLUSTER_READY_REQUEST_TIMEOUT)
            .build()
            .map_err(|error| TestBinaryError::FixtureSetup {
                fixture_type: "OpenSearchContainer".to_string(),
                message: format!("Failed to build readiness HTTP client: {error}"),
            })?;
        // Without wait_for_status a red cluster answers 200.
        let health_url = format!(
            "{}{OPENSEARCH_HEALTH_ENDPOINT}?wait_for_status=yellow&timeout=1s",
            self.base_url
        );
        let mut attempt: u32 = 0;
        let mut last_error: String;

        loop {
            attempt += 1;
            match client.get(&health_url).send().await {
                Ok(response) if response.status().is_success() => {
                    match response.json::<ClusterHealth>().await {
                        Ok(health) if !health.timed_out => return Ok(()),
                        Ok(_) => {
                            last_error = format!("cluster health timed out on attempt {attempt}");
                        }
                        Err(error) => {
                            last_error = format!(
                                "cluster health body unparsable on attempt {attempt}: {error}"
                            );
                        }
                    }
                }
                Ok(response) => {
                    last_error = format!(
                        "cluster health status {} on attempt {attempt}",
                        response.status()
                    );
                }
                Err(error) => {
                    last_error =
                        format!("cluster health request failed on attempt {attempt}: {error}");
                }
            }
            if Instant::now() >= deadline {
                break;
            }
            sleep(CLUSTER_READY_INTERVAL).await;
        }

        Err(TestBinaryError::FixtureSetup {
            fixture_type: "OpenSearchContainer".to_string(),
            message: format!(
                "OpenSearch at {} not ready after {CLUSTER_READY_TIMEOUT:?} ({attempt} attempts): {last_error}",
                self.base_url
            ),
        })
    }

    /// Deletes test indices left by earlier runs, so their shards do not pile
    /// up in the reused container until index creation hits the cluster's
    /// shard limit. Only indices older than [`STALE_INDEX_MAX_AGE`] go, which
    /// keeps the sweep safe against tests running in other processes.
    /// Best-effort: a failure is logged and never fails the fixture.
    async fn sweep_stale_indices(&self) {
        #[derive(Deserialize)]
        struct CatIndexEntry {
            index: String,
            #[serde(rename = "creation.date")]
            creation_date: Option<String>,
        }

        // Short timeout and no retries, so the sweep cannot stall setup.
        let Ok(client) = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
        else {
            warn!("Skipping stale index sweep, failed to build HTTP client");
            return;
        };
        let cat_url = format!(
            "{}/_cat/indices/{STALE_INDEX_PATTERN}?format=json&h=index,creation.date",
            self.base_url
        );

        let entries = match client.get(&cat_url).send().await {
            Ok(response) if response.status().is_success() => {
                match response.json::<Vec<CatIndexEntry>>().await {
                    Ok(entries) => entries,
                    Err(error) => {
                        warn!("Skipping stale index sweep, unparsable _cat response: {error}");
                        return;
                    }
                }
            }
            Ok(response) => {
                warn!(
                    "Skipping stale index sweep, _cat/indices returned {}",
                    response.status()
                );
                return;
            }
            Err(error) => {
                warn!("Skipping stale index sweep, _cat/indices failed: {error}");
                return;
            }
        };

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_millis());
        let max_age_ms = STALE_INDEX_MAX_AGE.as_millis();
        let stale: Vec<String> = entries
            .into_iter()
            .filter(|entry| is_fixture_index(&entry.index))
            .filter_map(|entry| {
                let created_ms = entry.creation_date.as_deref()?.parse::<u128>().ok()?;
                (now_ms.saturating_sub(created_ms) > max_age_ms).then_some(entry.index)
            })
            .collect();

        // Chunked so the URL stays well under length limits with many leftovers.
        for chunk in stale.chunks(20) {
            // Another run's sweep may delete some of these first, and one missing
            // index would otherwise fail the whole request.
            let delete_url = format!(
                "{}/{}?ignore_unavailable=true",
                self.base_url,
                chunk.join(",")
            );
            match client.delete(&delete_url).send().await {
                Ok(response) if response.status().is_success() => {
                    info!("Deleted {} stale OpenSearch test indices", chunk.len());
                }
                Ok(response) => {
                    let status = response.status();
                    let body = response.text().await.unwrap_or_default();
                    warn!(
                        "Failed to delete stale OpenSearch test indices: status={status}, body={body}"
                    );
                }
                Err(error) => {
                    warn!("Failed to delete stale OpenSearch test indices: {error}");
                }
            }
        }
    }
}

pub fn create_http_client() -> HttpClient {
    let retry_policy = ExponentialBackoff::builder().build_with_max_retries(3);
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .expect("Failed to build HTTP client");
    reqwest_middleware::ClientBuilder::new(client)
        .with(RetryTransientMiddleware::new_with_policy(retry_policy))
        .build()
}

pub trait OpenSearchOps: Sync {
    fn container(&self) -> &OpenSearchContainer;
    fn http_client(&self) -> &HttpClient;

    fn count_documents(
        &self,
        index_name: &str,
    ) -> impl std::future::Future<Output = Result<u64, TestBinaryError>> + Send {
        async move {
            let url = format!("{}/{}/_count", self.container().base_url, index_name);

            let response = self.http_client().get(&url).send().await.map_err(|error| {
                TestBinaryError::InvalidState {
                    message: format!("Failed to count OpenSearch documents: {error}"),
                }
            })?;

            if response.status() == reqwest::StatusCode::NOT_FOUND {
                // Index not created yet: treat as zero documents rather than
                // an error, since polling starts before the sink has opened.
                return Ok(0);
            }
            if !response.status().is_success() {
                let status = response.status();
                let body = response.text().await.unwrap_or_default();
                return Err(TestBinaryError::InvalidState {
                    message: format!(
                        "Failed to count OpenSearch documents: status={status}, body={body}"
                    ),
                });
            }

            response
                .json::<OpenSearchCountResponse>()
                .await
                .map(|response| response.count)
                .map_err(|error| TestBinaryError::InvalidState {
                    message: format!("Failed to parse OpenSearch count response: {error}"),
                })
        }
    }

    /// Polls until `index_name` holds at least `expected_count` documents,
    /// returning `poll_until`'s reason on timeout for the caller's message.
    fn poll_document_count(
        &self,
        index_name: &str,
        expected_count: u64,
    ) -> impl std::future::Future<Output = Result<u64, String>> + Send {
        poll_until(move || async move {
            match self.count_documents(index_name).await {
                Ok(count) if count >= expected_count => Ok(count),
                Ok(count) => Err(format!("the document count is {count}")),
                Err(error) => Err(probe_reason(error)),
            }
        })
    }

    fn search_all(
        &self,
        index_name: &str,
    ) -> impl std::future::Future<Output = Result<serde_json::Value, TestBinaryError>> + Send {
        async move {
            let url = format!("{}/{}/_search", self.container().base_url, index_name);
            let query = serde_json::json!({ "query": { "match_all": {} }, "size": 1000 });

            let response = self
                .http_client()
                .post(&url)
                .header("Content-Type", "application/json")
                .json(&query)
                .send()
                .await
                .map_err(|error| TestBinaryError::InvalidState {
                    message: format!("Failed to search OpenSearch index: {error}"),
                })?;

            if !response.status().is_success() {
                let status = response.status();
                let body = response.text().await.unwrap_or_default();
                return Err(TestBinaryError::InvalidState {
                    message: format!(
                        "Failed to search OpenSearch index: status={status}, body={body}"
                    ),
                });
            }

            response.json::<serde_json::Value>().await.map_err(|error| {
                TestBinaryError::InvalidState {
                    message: format!("Failed to parse OpenSearch search response: {error}"),
                }
            })
        }
    }

    /// One document with its metadata, such as `_version`. Realtime.
    fn get_document(
        &self,
        index_name: &str,
        id: &str,
    ) -> impl std::future::Future<Output = Result<serde_json::Value, TestBinaryError>> + Send {
        async move {
            let url = format!("{}/{}/_doc/{}", self.container().base_url, index_name, id);

            let response = self.http_client().get(&url).send().await.map_err(|error| {
                TestBinaryError::InvalidState {
                    message: format!("Failed to get OpenSearch document: {error}"),
                }
            })?;

            if !response.status().is_success() {
                let status = response.status();
                let body = response.text().await.unwrap_or_default();
                return Err(TestBinaryError::InvalidState {
                    message: format!(
                        "Failed to get OpenSearch document: status={status}, body={body}"
                    ),
                });
            }

            response.json::<serde_json::Value>().await.map_err(|error| {
                TestBinaryError::InvalidState {
                    message: format!("Failed to parse OpenSearch document response: {error}"),
                }
            })
        }
    }

    /// Turns `index.blocks.write` on or off: while on, every write gets a 403.
    fn set_write_block(
        &self,
        index_name: &str,
        blocked: bool,
    ) -> impl std::future::Future<Output = Result<(), TestBinaryError>> + Send {
        async move {
            let url = format!("{}/{}/_settings", self.container().base_url, index_name);
            let settings = serde_json::json!({ "index.blocks.write": blocked });

            let response = self
                .http_client()
                .put(&url)
                .json(&settings)
                .send()
                .await
                .map_err(|error| TestBinaryError::InvalidState {
                    message: format!("Failed to update OpenSearch index settings: {error}"),
                })?;

            if !response.status().is_success() {
                let status = response.status();
                let body = response.text().await.unwrap_or_default();
                return Err(TestBinaryError::InvalidState {
                    message: format!(
                        "Failed to update OpenSearch index settings: status={status}, body={body}"
                    ),
                });
            }
            Ok(())
        }
    }

    /// Gives `index_name` a default ingest pipeline that drops every document
    /// whose `skip` field is `true`. Every index shares the one pipeline, which
    /// is written again on each call and never deleted.
    fn set_drop_pipeline(
        &self,
        index_name: &str,
    ) -> impl std::future::Future<Output = Result<(), TestBinaryError>> + Send {
        async move {
            let base_url = &self.container().base_url;
            let client = self.http_client();
            let requests = [
                (
                    "create the OpenSearch drop pipeline",
                    client
                        .put(format!("{base_url}/_ingest/pipeline/{DROP_PIPELINE}"))
                        .json(&serde_json::json!({
                            "processors": [{ "drop": { "if": "ctx.skip == true" } }]
                        })),
                ),
                (
                    "set the OpenSearch drop pipeline as the index default",
                    client
                        .put(format!("{base_url}/{index_name}/_settings"))
                        .json(&serde_json::json!({ "index.default_pipeline": DROP_PIPELINE })),
                ),
            ];

            for (step, request) in requests {
                let response =
                    request
                        .send()
                        .await
                        .map_err(|error| TestBinaryError::InvalidState {
                            message: format!("Failed to {step}: {error}"),
                        })?;
                if !response.status().is_success() {
                    let status = response.status();
                    let body = response.text().await.unwrap_or_default();
                    return Err(TestBinaryError::InvalidState {
                        message: format!("Failed to {step}: status={status}, body={body}"),
                    });
                }
            }
            Ok(())
        }
    }

    /// Rolls `alias` over to a new write index and returns its name.
    fn rollover(
        &self,
        alias: &str,
    ) -> impl std::future::Future<Output = Result<String, TestBinaryError>> + Send {
        async move {
            let url = format!("{}/{}/_rollover", self.container().base_url, alias);

            let response = self
                .http_client()
                .post(&url)
                .send()
                .await
                .map_err(|error| TestBinaryError::InvalidState {
                    message: format!("Failed to roll over OpenSearch alias: {error}"),
                })?;

            if !response.status().is_success() {
                let status = response.status();
                let body = response.text().await.unwrap_or_default();
                return Err(TestBinaryError::InvalidState {
                    message: format!(
                        "Failed to roll over OpenSearch alias: status={status}, body={body}"
                    ),
                });
            }

            let rollover = response.json::<RolloverResponse>().await.map_err(|error| {
                TestBinaryError::InvalidState {
                    message: format!("Failed to parse OpenSearch rollover response: {error}"),
                }
            })?;
            if !rollover.rolled_over {
                return Err(TestBinaryError::InvalidState {
                    message: format!("OpenSearch did not roll over alias '{alias}'"),
                });
            }
            Ok(rollover.new_index)
        }
    }
}

/// Whether `name` has the shape of [`fixture_index_name`], so that the sweep
/// never deletes an index someone made by hand in the shared container.
fn is_fixture_index(name: &str) -> bool {
    let base = match name.rsplit_once('-') {
        Some((base, number))
            if number.len() >= ROLLOVER_SUFFIX_MIN_DIGITS
                && number.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            base
        }
        _ => name,
    };
    let Some((kind, uuid)) = base
        .strip_prefix(FIXTURE_INDEX_NAMESPACE)
        .and_then(|rest| rest.rsplit_once('_'))
    else {
        return false;
    };
    !kind.is_empty()
        && kind
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte == b'_')
        && uuid.len() == Simple::LENGTH
        && uuid
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

#[cfg(test)]
mod tests {
    use super::{fixture_index_name, is_fixture_index};

    const SAMPLE_UUID: &str = "0123456789abcdef0123456789abcdef";

    #[test]
    fn given_fixture_index_names_should_match() {
        for kind in ["messages", "missing", "conflict", "healthy"] {
            let name = fixture_index_name(kind);
            assert!(is_fixture_index(&name), "{name}");
        }
        for name in [
            format!("iggy_test_messages_{SAMPLE_UUID}"),
            format!("iggy_test_messages_{SAMPLE_UUID}-000000"),
            format!("iggy_test_messages_{SAMPLE_UUID}-000001"),
            format!("iggy_test_messages_{SAMPLE_UUID}-1000000"),
            format!("iggy_test_mapping_conflict_{SAMPLE_UUID}"),
        ] {
            assert!(is_fixture_index(&name), "{name}");
        }
    }

    #[test]
    fn given_other_names_should_not_match() {
        for name in [
            "iggy_messages".to_string(),
            format!("iggy_messages_{SAMPLE_UUID}"),
            "iggy_test_messages".to_string(),
            "iggy_test_messages_backup".to_string(),
            format!("iggy_test_{SAMPLE_UUID}"),
            format!("iggy_test__{SAMPLE_UUID}"),
            format!("iggy_test_messages_{SAMPLE_UUID}x"),
            format!("iggy_test_messages_{}", &SAMPLE_UUID[..31]),
            format!("iggy_test_messages_{}", SAMPLE_UUID.to_uppercase()),
            "iggy_test_messages_01234567-89ab-cdef-0123-456789abcdef".to_string(),
            format!("iggy_test_messages_{SAMPLE_UUID}-1"),
            format!("iggy_test_messages_{SAMPLE_UUID}-restored"),
            format!("iggy_test_messages_{SAMPLE_UUID}-000001-000002"),
            format!("restored-iggy_test_messages_{SAMPLE_UUID}"),
        ] {
            assert!(!is_fixture_index(&name), "{name}");
        }
    }
}
