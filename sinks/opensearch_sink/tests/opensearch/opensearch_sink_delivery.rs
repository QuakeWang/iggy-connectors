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

//! At-least-once delivery against a live server: a rejected document stops
//! the topic, and a restart once writes are accepted indexes it. A failed
//! `consume` call stores no offset of its messages. Every copy of a repeated
//! `_id` is written in order, and a rejected one fails the call.

use crate::fixtures::{
    OpenSearchAtLeastOnceSinkFixture, OpenSearchOps, SINK_CONSUMER_GROUP, fixture_index_name,
    poll_until,
};
use bytes::Bytes;
use iggy::prelude::{IggyClient, IggyMessage, Partitioning};
use iggy_common::{Consumer, ConsumerOffsetClient, Identifier, MessageClient};
use iggy_connector_sdk::api::{ConnectorStatus, SinkInfoResponse};
use integration::harness::{TestHarness, seeds};
use integration::iggy_harness;
use serde_json::{Value, json};
use std::collections::HashMap;

const SINK_KEY: &str = "opensearch";

// The valid earlier copy is written, and the rejected last one still fails
// the call.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_at_least_once_when_the_last_copy_of_a_repeated_id_is_rejected_should_store_no_offset_of_the_batch(
    harness: &TestHarness,
    fixture: OpenSearchAtLeastOnceSinkFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    wait_for_sink(harness, ConnectorStatus::Running).await;

    // Maps `v` as `long`, so the last copy of K below is rejected.
    send_all(&client, &[(1, json!({ "order_id": "D-1", "v": 1 }))]).await;
    fixture
        .wait_for_document_count(1)
        .await
        .expect("the message before the batch should be indexed");
    wait_for_stored_offset(&client, 0).await;

    // One send, so both copies reach the sink in one `consume` call.
    send_all(
        &client,
        &[
            (2, json!({ "order_id": "K", "v": 2 })),
            (3, json!({ "order_id": "K", "v": "not a number" })),
        ],
    )
    .await;
    let stopped = wait_for_sink(harness, ConnectorStatus::Error).await;

    let copy = fixture
        .get_document(fixture.index(), "K")
        .await
        .expect("the valid earlier copy of K should be indexed");
    assert_eq!(copy["_source"]["v"], 2);

    let error = stopped
        .last_error
        .expect("a stopped sink reports its error")
        .message;
    assert!(
        error.contains("at offset: 1"),
        "the batch should fail from its first message. Offset 2 means the copies arrived in separate batches: {error}"
    );
    assert!(
        error.contains("with status: 2"),
        "the mapping conflict should be classified as permanent: {error}"
    );

    assert_eq!(
        stored_offset(&client)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        Some(0),
        "the stored offset must not cover the batch that held the rejected copy"
    );
}

// The rejected earlier copy fails the call, though the later one is written.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_at_least_once_when_an_earlier_copy_of_a_repeated_id_is_rejected_should_store_no_offset_of_the_batch(
    harness: &TestHarness,
    fixture: OpenSearchAtLeastOnceSinkFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    wait_for_sink(harness, ConnectorStatus::Running).await;

    // Maps `v` as `long`, so the first copy of K below is rejected.
    send_all(&client, &[(1, json!({ "order_id": "D-1", "v": 1 }))]).await;
    fixture
        .wait_for_document_count(1)
        .await
        .expect("the message before the batch should be indexed");
    wait_for_stored_offset(&client, 0).await;

    // One send, so both copies reach the sink in one `consume` call.
    send_all(
        &client,
        &[
            (2, json!({ "order_id": "K", "v": "not a number" })),
            (3, json!({ "order_id": "K", "v": 3 })),
        ],
    )
    .await;
    let stopped = wait_for_sink(harness, ConnectorStatus::Error).await;

    let copy = fixture
        .get_document(fixture.index(), "K")
        .await
        .expect("the valid later copy of K should be indexed");
    assert_eq!(copy["_source"]["v"], 3);

    let error = stopped
        .last_error
        .expect("a stopped sink reports its error")
        .message;
    assert!(
        error.contains("at offset: 1"),
        "the call should fail at the rejected copy, the first message of the batch: {error}"
    );
    assert!(
        error.contains("with status: 2"),
        "the mapping conflict should be classified as permanent: {error}"
    );
    assert_eq!(
        stored_offset(&client)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        Some(0),
        "the stored offset must not cover the rejected copy at offset 1"
    );
}

// `_version` counts writes, so 3 means no copy was skipped.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_at_least_once_when_an_id_repeats_in_one_batch_should_write_every_copy_in_order(
    harness: &TestHarness,
    fixture: OpenSearchAtLeastOnceSinkFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    wait_for_sink(harness, ConnectorStatus::Running).await;

    // One send, so every copy reaches the sink in one `consume` call.
    send_all(
        &client,
        &[
            (1, json!({ "order_id": "K", "v": 1 })),
            (2, json!({ "order_id": "U", "v": 10 })),
            (3, json!({ "order_id": "K", "v": 2 })),
            (4, json!({ "order_id": "K", "v": 3 })),
        ],
    )
    .await;
    wait_for_stored_offset(&client, 3).await;

    let copy = fixture
        .get_document(fixture.index(), "K")
        .await
        .expect("K should be indexed");
    assert_eq!(copy["_source"]["v"], 3, "{copy}");
    assert_eq!(
        copy["_version"], 3,
        "each copy of K should be one write. More than 3 means a request was sent again: {copy}"
    );
    assert_eq!(
        fixture
            .count_documents(fixture.index())
            .await
            .expect("count documents"),
        2
    );
}

// The sink sends every copy of an `_id` in one request and relies on
// OpenSearch writing them in the order sent. OpenSearch does not document
// that, so this sends such a request itself, to an index of several shards.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_one_bulk_request_when_it_repeats_ids_should_write_the_copies_in_order(
    harness: &TestHarness,
    fixture: OpenSearchAtLeastOnceSinkFixture,
) {
    const COPIES: u64 = 20;
    const KEYS: [&str; 6] = ["P-1", "P-2", "P-3", "P-4", "P-5", "P-6"];
    // The fixture's container is up once its sink runs.
    wait_for_sink(harness, ConnectorStatus::Running).await;
    let base_url = &fixture.container().base_url;
    let index = fixture_index_name("ordering");
    let created = fixture
        .http_client()
        .put(format!("{base_url}/{index}"))
        .json(&json!({ "settings": { "number_of_shards": 3, "number_of_replicas": 0 } }))
        .send()
        .await
        .expect("create the index");
    assert!(created.status().is_success(), "{}", created.status());

    let mut lines = Vec::new();
    for copy in 1..=COPIES {
        for key in KEYS {
            lines.push(json!({ "index": { "_index": index, "_id": key } }).to_string());
            lines.push(json!({ "v": copy }).to_string());
        }
    }
    let response: Value = fixture
        .http_client()
        .post(format!("{base_url}/_bulk"))
        .header("Content-Type", "application/x-ndjson")
        .body(lines.join("\n") + "\n")
        .send()
        .await
        .expect("send the bulk request")
        .json()
        .await
        .expect("parse the bulk response");
    assert_eq!(response["errors"], false, "{response}");

    // The sink sends a bulk request again when a later copy of an `_id` has a
    // `_seq_no` no higher than the copy before it, so check every copy and not
    // only the final document.
    let items = response["items"]
        .as_array()
        .unwrap_or_else(|| panic!("items should be an array: {response}"));
    assert_eq!(items.len(), lines.len() / 2, "{response}");
    let mut last_seq_no: HashMap<&str, i64> = HashMap::new();
    for (position, item) in items.iter().enumerate() {
        let key = item["index"]["_id"]
            .as_str()
            .unwrap_or_else(|| panic!("each item should carry its _id: {item}"));
        // The sink matches results to documents by position.
        assert_eq!(
            key,
            KEYS[position % KEYS.len()],
            "item {position} is out of place: {item}"
        );
        let seq_no = item["index"]["_seq_no"]
            .as_i64()
            .unwrap_or_else(|| panic!("each item should carry a _seq_no: {item}"));
        if let Some(earlier) = last_seq_no.insert(key, seq_no) {
            assert!(
                seq_no > earlier,
                "a copy of {key} got _seq_no {seq_no} after {earlier}: {item}"
            );
        }
    }

    let mut shards = Vec::new();
    for key in KEYS {
        let copy = fixture
            .get_document(&index, key)
            .await
            .expect("each key should be indexed");
        assert_eq!(copy["_source"]["v"], COPIES, "{copy}");
        assert_eq!(copy["_version"], COPIES, "{copy}");

        let routed: Value = fixture
            .http_client()
            .get(format!("{base_url}/{index}/_search_shards?routing={key}"))
            .send()
            .await
            .expect("ask for the shard of a key")
            .json()
            .await
            .expect("parse the shard of a key");
        let shard = routed["shards"][0][0]["shard"].clone();
        assert!(shard.is_u64(), "{routed}");
        if !shards.contains(&shard) {
            shards.push(shard);
        }
    }
    assert!(
        shards.len() > 1,
        "the keys should spread over several shards: {shards:?}"
    );
}

// A `drop` processor answers the bulk item with a 2xx status, `result: "noop"`
// and no error. Counting that as indexed would store the offset of a document
// OpenSearch never wrote.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_at_least_once_when_an_ingest_pipeline_drops_a_document_should_stop_before_its_offset(
    harness: &TestHarness,
    fixture: OpenSearchAtLeastOnceSinkFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    wait_for_sink(harness, ConnectorStatus::Running).await;
    fixture
        .set_drop_pipeline(fixture.index())
        .await
        .expect("drop pipeline should be set");

    send_all(&client, &[(1, json!({ "order_id": "D-1", "skip": false }))]).await;
    fixture
        .wait_for_document_count(1)
        .await
        .expect("the document the pipeline keeps should be indexed");
    wait_for_stored_offset(&client, 0).await;

    send_all(&client, &[(2, json!({ "order_id": "D-2", "skip": true }))]).await;
    let stopped = wait_for_sink(harness, ConnectorStatus::Error).await;

    let error = stopped
        .last_error
        .expect("a stopped sink reports its error")
        .message;
    assert!(
        error.contains("at offset: 1"),
        "the delivery should stop at the dropped document: {error}"
    );
    assert!(
        error.contains("with status: 2"),
        "the dropped document should be classified as permanent: {error}"
    );
    assert_eq!(
        fixture
            .count_documents(fixture.index())
            .await
            .expect("count documents"),
        1
    );
    assert_eq!(
        stored_offset(&client)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        Some(0),
        "the stored offset must not cover the dropped document at offset 1"
    );
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_at_least_once_when_a_stopped_sink_restarts_should_index_the_rejected_document(
    harness: &TestHarness,
    fixture: OpenSearchAtLeastOnceSinkFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    wait_for_sink(harness, ConnectorStatus::Running).await;
    fixture
        .set_write_block(fixture.index(), true)
        .await
        .expect("write block should be set");

    send(&client, "D-1", 1).await;
    let stopped = wait_for_sink(harness, ConnectorStatus::Error).await;
    let error = stopped
        .last_error
        .expect("a stopped sink reports its error")
        .message;
    assert!(
        error.contains("Delivery of stream:"),
        "the error should name the stopped delivery: {error}"
    );
    // Status 2 is permanent: the 403 stopped it at once, not after retries.
    assert!(
        error.contains("with status: 2"),
        "the write block should be classified as permanent: {error}"
    );
    assert_eq!(
        fixture
            .count_documents(fixture.index())
            .await
            .expect("count documents"),
        0
    );

    fixture
        .set_write_block(fixture.index(), false)
        .await
        .expect("write block should be lifted");
    restart_sink(harness).await;
    send(&client, "D-2", 2).await;

    fixture
        .wait_for_document_count(2)
        .await
        .expect("the rejected document and the next one should be indexed");
    let documents = fixture
        .search_all(fixture.index())
        .await
        .expect("search index");
    let mut ids: Vec<&str> = documents["hits"]["hits"]
        .as_array()
        .expect("hits array")
        .iter()
        .filter_map(|hit| hit["_id"].as_str())
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, ["D-1", "D-2"]);
}

async fn send(client: &IggyClient, order_id: &str, message_id: u128) {
    send_all(client, &[(message_id, json!({ "order_id": order_id }))]).await;
}

/// Sends `messages` as (message ID, payload) pairs in one call.
async fn send_all(client: &IggyClient, messages: &[(u128, Value)]) {
    let stream_id: Identifier = seeds::names::STREAM.try_into().expect("valid stream name");
    let topic_id: Identifier = seeds::names::TOPIC.try_into().expect("valid topic name");
    let mut messages: Vec<IggyMessage> = messages
        .iter()
        .map(|(message_id, payload)| {
            IggyMessage::builder()
                .id(*message_id)
                .payload(Bytes::from(serde_json::to_vec(payload).expect("serialize")))
                .build()
                .expect("build message")
        })
        .collect();
    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await
        .expect("send message");
}

async fn stored_offset(client: &IggyClient) -> Result<Option<u64>, String> {
    let stream_id: Identifier = seeds::names::STREAM.try_into().expect("valid stream name");
    let topic_id: Identifier = seeds::names::TOPIC.try_into().expect("valid topic name");
    let group = Consumer::group(Identifier::named(SINK_CONSUMER_GROUP).expect("valid group name"));
    client
        .get_consumer_offset(&group, &stream_id, &topic_id, Some(0))
        .await
        .map(|info| info.map(|info| info.stored_offset))
        .map_err(|error| format!("failed to read the consumer offset: {error}"))
}

/// Waits until the stored offset is exactly `expected`.
async fn wait_for_stored_offset(client: &IggyClient, expected: u64) {
    poll_until(|| async move {
        match stored_offset(client).await? {
            Some(offset) if offset == expected => Ok(()),
            Some(offset) => Err(format!("it is {offset}")),
            None => Err("no offset is stored".to_string()),
        }
    })
    .await
    .unwrap_or_else(|reason| panic!("the stored offset did not settle at {expected} {reason}"));
}

async fn sink_info(harness: &TestHarness) -> Result<SinkInfoResponse, String> {
    reqwest::Client::new()
        .get(format!("{}/sinks/{SINK_KEY}", runtime_url(harness)))
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|error| format!("failed to query the sink: {error}"))?
        .json()
        .await
        .map_err(|error| format!("failed to parse the sink: {error}"))
}

async fn wait_for_sink(harness: &TestHarness, status: ConnectorStatus) -> SinkInfoResponse {
    poll_until(|| async move {
        let sink = sink_info(harness).await?;
        if sink.status == status {
            Ok(sink)
        } else {
            Err(format!("its status is {:?}", sink.status))
        }
    })
    .await
    .unwrap_or_else(|reason| panic!("the sink did not reach status {status:?} {reason}"))
}

async fn restart_sink(harness: &TestHarness) {
    reqwest::Client::new()
        .post(format!("{}/sinks/{SINK_KEY}/restart", runtime_url(harness)))
        .send()
        .await
        .expect("restart request should complete")
        .error_for_status()
        .expect("restart should succeed");
}

fn runtime_url(harness: &TestHarness) -> String {
    harness
        .connectors_runtime()
        .expect("connector runtime should be available")
        .http_url()
}
