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

//! Verifies Paimon writes, replay and consumer offsets through the Iggy runtime.

#![expect(
    clippy::expect_used,
    unused_results,
    reason = "Test helpers stop on setup errors and verify delivery through table reads and offsets"
)]

mod fixture;

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use fixture::{
    AtLeastOnceFixture, AtMostOnceFixture, CompactionFixture, InvalidCompactionBufferFixture,
    InvalidManifestCompressionFixture, InvalidWriteOnlyFixture, PARTITIONS, PaimonFixture,
    ROWS_PER_PARTITION, Row, RowKindFixture,
};
use futures::future::try_join_all;
use iggy::prelude::{IggyClient, IggyMessage, Partitioning};
use iggy_common::{
    Consumer, ConsumerGroupClient, ConsumerOffsetClient, Identifier, MessageClient, PartitionClient,
};
use iggy_connector_paimon_sink::{PaimonSink, PaimonSinkConfig};
use iggy_connector_sdk::api::{ConnectorRuntimeStats, ConnectorStatus, SinkInfoResponse};
use iggy_connector_sdk::{
    ConsumedMessage, Error, FlushPartition, MessagesMetadata, Payload, Schema, Sink, TopicMetadata,
};
use integration::harness::{TestHarness, seeds, wait_for_consumer_group_assignment};
use integration::iggy_harness;
use paimon::spec::{
    CommitKind, DataType, IntType, Schema as PaimonSchema, SchemaChange, VarCharType,
};
use paimon::table::Table;
use reqwest::{Client, StatusCode};
use serde_json::json;
use tokio::time::{Instant, sleep};
use tracing::field::Field;
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

integration::install_log_capture!();

const PARTITION_ID: u32 = 0;
const CONSUMER_GROUP: &str = "paimon_sink_consumer";
const CHECKPOINT_ROWS: &[(i32, Option<&str>)] =
    &[(1, Some("first")), (2, None), (3, Some("third"))];
const UNFLUSHED_ROWS: &[(i32, Option<&str>)] = &[(4, Some("fourth")), (5, None)];
const POLL_INTERVAL: Duration = Duration::from_millis(200);
const TIMEOUT: Duration = Duration::from_secs(60);
const RESTART_TIMEOUT: Duration = Duration::from_secs(120);

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_json_messages_when_consumed_should_read_back_the_paimon_rows(
    harness: &TestHarness,
    fixture: PaimonFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    send(&client, CHECKPOINT_ROWS).await;
    let rows = wait_for_rows(&fixture, CHECKPOINT_ROWS.len(), TIMEOUT).await;
    assert_eq!(
        rows.iter()
            .map(|(id, label)| (*id, label.as_deref()))
            .collect::<Vec<_>>(),
        CHECKPOINT_ROWS
    );
    wait_for_offset(&client, 2).await;
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = AtMostOnceFixture::seed_topics
)]
async fn given_at_most_once_delivery_when_starting_the_sink_should_refuse_to_open(
    harness: &TestHarness,
    fixture: AtMostOnceFixture,
) {
    let mut sink = PaimonSink::new(1, fixture.0.sink_config());
    assert!(sink.requires_at_least_once());
    sink.open().await.unwrap();
    let error = consume_one(&sink, 1).await.unwrap_err();
    assert!(
        matches!(error, Error::InvalidConfigValue(ref reason) if reason.contains("at_least_once")),
        "{error:?}"
    );
    wait_for_runtime_log(harness, "requires at_least_once delivery from the runtime").await;
    assert_eq!(fixture.0.rows().await.unwrap(), Vec::<Row>::new());
    assert_eq!(
        fixture.0.parquet_files().await.unwrap(),
        Vec::<String>::new()
    );
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = AtLeastOnceFixture::seed_topics
)]
async fn given_multiple_topics_when_delivering_at_least_once_should_commit_all_rows(
    harness: &TestHarness,
    fixture: AtLeastOnceFixture,
) {
    assert_multi_topic_delivery(harness, &fixture.0, AtLeastOnceFixture::TOPICS).await;
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seed_two_partitions
)]
async fn given_bad_rows_at_the_same_offset_when_consuming_should_log_each_partition(
    harness: &TestHarness,
    fixture: PaimonFixture,
) {
    let client = harness.root_client().await.unwrap();
    let stream = stream_id();
    let topic = topic_id();
    let group = CONSUMER_GROUP.try_into().unwrap();
    for partition in 0..2 {
        let mut messages = [
            IggyMessage::from(json!({"event_id": partition + 1}).to_string()),
            IggyMessage::from(r#"{"event_id":"invalid"}"#),
        ];
        client
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(partition),
                &mut messages,
            )
            .await
            .unwrap();
        wait_for_delivery_error(harness, &format!("JSON at partition {partition} offset 1:")).await;
        if partition == 0 {
            client
                .join_consumer_group(&stream, &topic, &group)
                .await
                .unwrap();
            wait_for_consumer_group_assignment(&client, &stream, &topic, &group, 1, TIMEOUT).await;
            client
                .store_consumer_offset(&Consumer::group(group.clone()), &stream, &topic, Some(0), 1)
                .await
                .unwrap();
            client
                .leave_consumer_group(&stream, &topic, &group)
                .await
                .unwrap();
            restart_sink(harness).await;
        }
    }
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1, 2]);
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seed_paimon_group
)]
async fn given_a_dropped_table_when_consuming_should_stop_without_recreating_it(
    harness: &TestHarness,
    fixture: PaimonFixture,
) {
    let client = harness.root_client().await.unwrap();
    send(&client, CHECKPOINT_ROWS).await;
    wait_for_offset(&client, 2).await;
    let table = fixture.table().await.unwrap();
    tokio::fs::remove_dir_all(table.location()).await.unwrap();

    send(&client, &[(4, None)]).await;
    wait_for_delivery_error(harness, "Table poc.events does not exist").await;
    assert_eq!(stored_offset(&client).await, Some(2));
    assert!(!tokio::fs::try_exists(table.location()).await.unwrap());
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seed_paimon_group
)]
async fn given_a_rowkind_change_when_consuming_should_stop_before_writing(
    harness: &TestHarness,
    fixture: PaimonFixture,
) {
    let client = harness.root_client().await.unwrap();
    wait_for_runtime_log(harness, "Opened Paimon sink connector").await;
    fixture
        .alter_table(SchemaChange::set_option(
            "rowkind.field".into(),
            "label".into(),
        ))
        .await
        .unwrap();
    send(&client, CHECKPOINT_ROWS).await;
    wait_for_delivery_error(harness, "schema or options changed; restart the connector").await;
    assert_eq!(stored_offset(&client).await, None);
    assert_eq!(fixture.parquet_files().await.unwrap(), Vec::<String>::new());
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seed_paimon_group
)]
async fn given_a_new_column_when_restarted_should_replay_with_the_new_schema(
    harness: &TestHarness,
    fixture: PaimonFixture,
) {
    let client = harness.root_client().await.unwrap();
    wait_for_runtime_log(harness, "Opened Paimon sink connector").await;
    fixture
        .alter_table(SchemaChange::add_column(
            "source".into(),
            DataType::VarChar(VarCharType::string_type()),
        ))
        .await
        .unwrap();
    send_payloads(
        &client,
        [
            (
                1,
                Bytes::from_static(br#"{"event_id":1,"source":"before-restart"}"#),
            ),
            (2, Bytes::from_static(br#"{"event_id":2}"#)),
            (3, Bytes::from_static(br#"{"event_id":3}"#)),
        ],
    )
    .await;
    wait_for_delivery_error(
        harness,
        "Schema mismatch: Paimon table poc.events schema or options changed; restart the connector",
    )
    .await;
    assert_eq!(stored_offset(&client).await, None);
    assert_eq!(fixture.parquet_files().await.unwrap(), Vec::<String>::new());

    restart_sink(harness).await;
    wait_for_offset(&client, 2).await;
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1, 2, 3]);
    assert_eq!(fixture.strings("source").await.unwrap(), ["before-restart"]);
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seed_paimon_group
)]
async fn given_malformed_json_when_decoding_stops_should_leave_the_whole_batch_unwritten(
    harness: &TestHarness,
    fixture: PaimonFixture,
) {
    let client = harness.root_client().await.unwrap();
    send_payloads(
        &client,
        [
            (1, Bytes::from_static(br#"{"event_id":1}"#)),
            (2, Bytes::from_static(b"not JSON")),
            (3, Bytes::from_static(br#"{"event_id":3}"#)),
        ],
    )
    .await;
    wait_for_delivery_error(harness, "The payload does not decode").await;
    assert_eq!(stored_offset(&client).await, None);
    assert_eq!(fixture.rows().await.unwrap(), Vec::<Row>::new());
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seed_paimon_group
)]
async fn given_a_bad_middle_row_when_skipped_should_recover_every_valid_row(
    harness: &TestHarness,
    fixture: PaimonFixture,
) {
    let client = harness.root_client().await.unwrap();
    send_payloads(
        &client,
        [
            (1, Bytes::from_static(br#"{"event_id":0}"#)),
            (2, Bytes::from_static(br#"{"event_id":1}"#)),
            (3, Bytes::from_static(br#"{"event_id":"secret_bad_value"}"#)),
            (4, Bytes::from_static(br#"{"event_id":3}"#)),
            (5, Bytes::from_static(br#"{"event_id":4}"#)),
        ],
    )
    .await;
    wait_for_delivery_error(
        harness,
        "JSON at partition 0 offset 2: whilst decoding field 'event_id': failed to parse value as Int32",
    )
    .await;
    let (stdout, stderr) = harness
        .connectors_runtime()
        .expect("runtime should be available")
        .collect_logs();
    assert!(!stdout.contains("secret_bad_value"));
    assert!(!stderr.contains("secret_bad_value"));
    assert_eq!(stored_offset(&client).await, None);
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [0, 1]);

    // Restarting before advancing the offset must skip the already-committed prefix.
    restart_sink(harness).await;
    wait_for_runtime_log_count(harness, "JSON at partition 0 offset 2: ", 2).await;
    assert_eq!(stored_offset(&client).await, None);
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [0, 1]);

    let stream = stream_id();
    let topic = topic_id();
    let group = CONSUMER_GROUP.try_into().unwrap();
    client
        .join_consumer_group(&stream, &topic, &group)
        .await
        .unwrap();
    wait_for_consumer_group_assignment(&client, &stream, &topic, &group, 1, TIMEOUT).await;
    client
        .store_consumer_offset(
            &Consumer::group(group.clone()),
            &stream,
            &topic,
            Some(PARTITION_ID),
            2,
        )
        .await
        .unwrap();
    client
        .leave_consumer_group(&stream, &topic, &group)
        .await
        .unwrap();
    assert_eq!(stored_offset(&client).await, Some(2));

    restart_sink(harness).await;
    let rows = wait_for_rows(&fixture, 4, TIMEOUT).await;
    assert_eq!(event_ids(&rows), [0, 1, 3, 4]);
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_invalid_multiset_counts_when_consumed_should_preserve_the_last_checkpoint(
    harness: &TestHarness,
    fixture: PaimonFixture,
) {
    let client = harness.root_client().await.unwrap();
    send_payloads(
        &client,
        [
            (
                1,
                Bytes::from_static(br#"{"event_id":1,"bag":{"a":2,"b":1}}"#),
            ),
            (2, Bytes::from_static(br#"{"event_id":2}"#)),
            (3, Bytes::from_static(br#"{"event_id":3}"#)),
        ],
    )
    .await;
    wait_for_offset(&client, 2).await;
    assert_eq!(
        fixture.counts().await.unwrap(),
        HashMap::from([("a".into(), 2), ("b".into(), 1)])
    );
    let files = fixture.parquet_files().await.unwrap();

    send_payloads(
        &client,
        [
            (
                4,
                Bytes::from_static(br#"{"event_id":4,"bag":{"a":-2,"b":0}}"#),
            ),
            (5, Bytes::from_static(br#"{"event_id":5}"#)),
            (6, Bytes::from_static(br#"{"event_id":6}"#)),
        ],
    )
    .await;
    wait_for_runtime_log(
        harness,
        "JSON at partition 0 offset 3: column bag requires positive integer MULTISET counts",
    )
    .await;
    assert_eq!(stored_offset(&client).await, Some(2));
    assert_eq!(fixture.parquet_files().await.unwrap(), files);
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1, 2, 3]);
}

#[iggy_harness(
    cluster_nodes = 1,
    server(
        heartbeat.interval = "8s",
        consumer_group.heartbeat_interval = "1s",
        connectors_runtime(config_path = "tests/paimon/sink.toml")
    ),
    seed = seeds::connector_stream
)]
async fn given_a_commit_without_a_stored_offset_when_restarted_should_skip_the_replayed_rows(
    harness: &mut TestHarness,
    fixture: PaimonFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    send(&client, CHECKPOINT_ROWS).await;
    wait_for_rows(&fixture, CHECKPOINT_ROWS.len(), TIMEOUT).await;
    wait_for_offset(&client, 2).await;

    send(&client, UNFLUSHED_ROWS).await;
    let committed = wait_for_rows(&fixture, 5, TIMEOUT).await;
    assert_eq!(event_ids(&committed), [1, 2, 3, 4, 5]);
    assert_eq!(stored_offset(&client).await, Some(2));

    harness
        .server_mut()
        .connectors_runtime_mut()
        .expect("connector runtime should be available")
        .kill()
        .expect("the runtime should be killed");
    assert_eq!(stored_offset(&client).await, Some(2));
    harness
        .server_mut()
        .start_dependents()
        .await
        .expect("the runtime should restart");

    wait_for_runtime_log_with_timeout(
        harness,
        "Skipping 2 messages from offset: 3 to offset: 4",
        1,
        RESTART_TIMEOUT,
    )
    .await;
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1, 2, 3, 4, 5]);
    assert_eq!(stored_offset(&client).await, Some(2));

    // One more message reaches flush_max_messages and proves the replay can checkpoint.
    send(&client, &[(6, Some("sentinel"))]).await;
    wait_for_offset(&client, 5).await;
    let final_rows = fixture
        .rows()
        .await
        .expect("the Paimon table should be readable");
    assert_eq!(event_ids(&final_rows), [1, 2, 3, 4, 5, 6]);
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seed_paimon_group
)]
async fn given_a_rowkind_table_when_starting_the_sink_should_reject_it_without_storing_offsets(
    harness: &TestHarness,
    fixture: RowKindFixture,
) {
    let mut sink = PaimonSink::new(1, fixture.0.sink_config());
    assert!(matches!(
        sink.open().await,
        Err(Error::Unsupported(reason)) if reason.contains("rowkind.field")
    ));

    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    send(
        &client,
        &[(1, Some("+I")), (2, Some("-D")), (3, Some("+I"))],
    )
    .await;
    wait_for_runtime_log(
        harness,
        "Failed to initialize sink container with name: Paimon sink (paimon)",
    )
    .await;
    assert_eq!(stored_offset(&client).await, None);
    assert_eq!(fixture.0.rows().await.unwrap(), Vec::<Row>::new());
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seed_paimon_group
)]
async fn given_an_invalid_write_only_option_when_starting_should_fail_without_writing_parquet(
    harness: &TestHarness,
    fixture: InvalidWriteOnlyFixture,
) {
    let mut sink = PaimonSink::new(1, fixture.0.sink_config());
    let result = sink.open().await;
    assert!(
        matches!(&result, Err(Error::InvalidConfigValue(reason)) if reason.contains("write-only")),
        "expected an invalid write-only option, got {result:?}"
    );

    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    send(&client, CHECKPOINT_ROWS).await;
    wait_for_runtime_log(
        harness,
        "Failed to initialize sink container with name: Paimon sink (paimon)",
    )
    .await;
    wait_for_runtime_log(harness, "write-only must be true or false").await;
    assert_eq!(stored_offset(&client).await, None);
    let files = fixture.0.parquet_files().await.unwrap();
    assert!(files.is_empty(), "unexpected Parquet files: {files:?}");
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_nullable_vectors_when_consumed_should_store_null_vectors_and_reject_null_elements(
    harness: &TestHarness,
    fixture: PaimonFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    send_payloads(
        &client,
        [
            (
                1,
                Bytes::from_static(br#"{"event_id":1,"embedding":[1,2]}"#),
            ),
            (2, Bytes::from_static(br#"{"event_id":2,"embedding":null}"#)),
            (
                3,
                Bytes::from_static(br#"{"event_id":3,"embedding":[3,4]}"#),
            ),
        ],
    )
    .await;
    wait_for_offset(&client, 2).await;
    assert_eq!(
        fixture.vector_rows().await.unwrap(),
        [(1, Some(vec![1, 2])), (2, None), (3, Some(vec![3, 4])),]
    );
    assert_ne!(fixture.parquet_files().await.unwrap(), Vec::<String>::new());

    send_payloads(
        &client,
        [
            (
                4,
                Bytes::from_static(br#"{"event_id":4,"embedding":[5,6]}"#),
            ),
            (
                5,
                Bytes::from_static(br#"{"event_id":5,"embedding":[5,null]}"#),
            ),
            (
                6,
                Bytes::from_static(br#"{"event_id":6,"embedding":[7,8]}"#),
            ),
        ],
    )
    .await;
    tokio::select! {
        () = wait_for_runtime_log(
            harness,
            "JSON at partition 0 offset 4: column embedding contains a null vector element",
        ) => {}
        () = wait_for_offset(&client, 5) => panic!("the invalid batch advanced the offset"),
    }
    assert_eq!(stored_offset(&client).await, Some(2));
    assert_eq!(
        fixture.vector_rows().await.unwrap(),
        [
            (1, Some(vec![1, 2])),
            (2, None),
            (3, Some(vec![3, 4])),
            (4, Some(vec![5, 6])),
        ]
    );
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_a_lossy_decimal_when_consumed_should_preserve_the_last_checkpoint(
    harness: &TestHarness,
    fixture: PaimonFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    send_payloads(
        &client,
        [
            (
                1,
                Bytes::from_static(br#"{"event_id":1,"amount":"1234567890123456.78"}"#),
            ),
            (2, Bytes::from_static(br#"{"event_id":2}"#)),
            (3, Bytes::from_static(br#"{"event_id":3}"#)),
        ],
    )
    .await;
    wait_for_rows(&fixture, 3, TIMEOUT).await;
    wait_for_offset(&client, 2).await;
    assert_eq!(
        fixture.decimal_rows("amount").await.unwrap(),
        [(1, Some(123_456_789_012_345_678)), (2, None), (3, None)]
    );

    send_payloads(
        &client,
        [
            (
                4,
                Bytes::from_static(br#"{"event_id":4,"amount":1234567890123456.78}"#),
            ),
            (5, Bytes::from_static(br#"{"event_id":5}"#)),
            (6, Bytes::from_static(br#"{"event_id":6}"#)),
        ],
    )
    .await;
    wait_for_runtime_log(
        harness,
        "JSON at partition 0 offset 3: decimal column amount requires a string",
    )
    .await;
    assert_eq!(stored_offset(&client).await, Some(2));
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1, 2, 3]);
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_exact_scientific_decimals_when_consumed_should_round_trip_and_store_the_offset(
    harness: &TestHarness,
    fixture: PaimonFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    send_payloads(
        &client,
        [
            (
                1,
                Bytes::from_static(br#"{"event_id":1,"small_amount":"0.10"}"#),
            ),
            (
                2,
                Bytes::from_static(br#"{"event_id":2,"small_amount":"0.001e2"}"#),
            ),
            (
                3,
                Bytes::from_static(br#"{"event_id":3,"small_amount":"0e0"}"#),
            ),
        ],
    )
    .await;
    wait_for_offset(&client, 2).await;
    assert_eq!(
        fixture.decimal_rows("small_amount").await.unwrap(),
        [(1, Some(10)), (2, Some(10)), (3, Some(0))]
    );
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_an_out_of_range_time_when_consumed_should_commit_the_prefix_without_advancing_the_checkpoint(
    harness: &TestHarness,
    fixture: PaimonFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    send_payloads(
        &client,
        [
            (
                1,
                Bytes::from_static(
                    br#"{"event_id":1,"day":-719528,"time":0,"timestamp":-62167219200}"#,
                ),
            ),
            (
                2,
                Bytes::from_static(br#"{"event_id":2,"day":0,"time":1,"timestamp":0}"#),
            ),
            (
                3,
                Bytes::from_static(
                    br#"{"event_id":3,"day":2932896,"time":86399999,"timestamp":253402300799}"#,
                ),
            ),
        ],
    )
    .await;
    wait_for_offset(&client, 2).await;
    let expected_rows = [
        (-719_528, 0, -62_167_219_200),
        (0, 1, 0),
        (2_932_896, 86_399_999, 253_402_300_799),
    ];
    assert_eq!(fixture.temporal_rows().await.unwrap(), expected_rows);

    send_payloads(
        &client,
        [
            (
                4,
                Bytes::from_static(br#"{"event_id":4,"day":1,"time":1,"timestamp":1}"#),
            ),
            (
                5,
                Bytes::from_static(br#"{"event_id":5,"day":1,"time":86400000,"timestamp":1}"#),
            ),
            (
                6,
                Bytes::from_static(br#"{"event_id":6,"day":1,"time":1,"timestamp":1}"#),
            ),
        ],
    )
    .await;
    wait_for_runtime_log(
        harness,
        "JSON at partition 0 offset 4: temporal column time is outside the Paimon value range",
    )
    .await;
    assert_eq!(stored_offset(&client).await, Some(2));
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1, 2, 3, 4]);
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_float_overflow_when_consumed_should_commit_the_prefix_without_advancing_the_checkpoint(
    harness: &TestHarness,
    fixture: PaimonFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    send_payloads(
        &client,
        [
            (
                1,
                Bytes::from_static(br#"{"event_id":1,"rating":3.4028235e38}"#),
            ),
            (2, Bytes::from_static(br#"{"event_id":2,"rating":0.1}"#)),
            (3, Bytes::from_static(br#"{"event_id":3}"#)),
        ],
    )
    .await;
    wait_for_offset(&client, 2).await;
    assert_eq!(fixture.ratings().await.unwrap(), [0.1, f32::MAX]);

    send_payloads(
        &client,
        [
            (4, Bytes::from_static(br#"{"event_id":4,"rating":1.5}"#)),
            (5, Bytes::from_static(br#"{"event_id":5,"rating":1e39}"#)),
            (6, Bytes::from_static(br#"{"event_id":6}"#)),
        ],
    )
    .await;
    wait_for_runtime_log(
        harness,
        "JSON at partition 0 offset 4: floating-point column rating must be finite",
    )
    .await;
    assert_eq!(stored_offset(&client).await, Some(2));
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1, 2, 3, 4]);
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_a_declared_width_violation_when_consumed_should_commit_the_prefix_without_advancing_the_checkpoint(
    harness: &TestHarness,
    fixture: PaimonFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    send_payloads(
        &client,
        [
            (1, Bytes::from(r#"{"event_id":1,"code":"é世"}"#)),
            (2, Bytes::from_static(br#"{"event_id":2}"#)),
            (3, Bytes::from_static(br#"{"event_id":3}"#)),
        ],
    )
    .await;
    wait_for_offset(&client, 2).await;
    assert_eq!(fixture.strings("code").await.unwrap(), ["é世"]);

    send_payloads(
        &client,
        [
            (4, Bytes::from_static(br#"{"event_id":4,"code":"ok"}"#)),
            (5, Bytes::from_static(br#"{"event_id":5,"code":"long"}"#)),
            (6, Bytes::from_static(br#"{"event_id":6}"#)),
        ],
    )
    .await;
    wait_for_runtime_log(
        harness,
        "JSON at partition 0 offset 4: column code does not fit",
    )
    .await;
    assert_eq!(stored_offset(&client).await, Some(2));
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1, 2, 3, 4]);
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_a_leap_second_when_consumed_should_commit_the_prefix_without_advancing_the_checkpoint(
    harness: &TestHarness,
    fixture: PaimonFixture,
) {
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    send_payloads(
        &client,
        [
            (1, "2016-12-31T23:59:59Z"),
            (2, "2017-01-01T00:00:00Z"),
            (3, "2017-01-01T00:00:01Z"),
        ]
        .map(|(id, timestamp)| {
            let payload = json!({"event_id": id, "day": 0, "time": 0, "timestamp": timestamp});
            (id, Bytes::from(payload.to_string()))
        }),
    )
    .await;
    wait_for_offset(&client, 2).await;
    let committed = [
        (0, 0, 1_483_228_799),
        (0, 0, 1_483_228_800),
        (0, 0, 1_483_228_801),
    ];
    assert_eq!(fixture.temporal_rows().await.unwrap(), committed);

    send_payloads(
        &client,
        [
            (
                4,
                Bytes::from_static(
                    br#"{"event_id":4,"day":0,"time":0,"timestamp":"2017-01-01T00:00:02Z"}"#,
                ),
            ),
            (
                5,
                Bytes::from_static(br#"{"event_id":5,"timestamp":"2016-12-31T23:59:60Z"}"#),
            ),
            (6, Bytes::from_static(br#"{"event_id":6}"#)),
        ],
    )
    .await;
    wait_for_runtime_log(
        harness,
        "JSON at partition 0 offset 4: column timestamp contains a leap second",
    )
    .await;
    assert_eq!(stored_offset(&client).await, Some(2));
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1, 2, 3, 4]);
    let mut expected = committed.to_vec();
    expected.push((0, 0, 1_483_228_802));
    assert_eq!(fixture.temporal_rows().await.unwrap(), expected);
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seed_paimon_group
)]
async fn given_invalid_manifest_compression_when_starting_should_fail_before_any_commit(
    harness: &TestHarness,
    fixture: InvalidManifestCompressionFixture,
) {
    let client = harness.root_client().await.unwrap();
    send(&client, CHECKPOINT_ROWS).await;
    wait_for_runtime_log(
        harness,
        "Failed to initialize sink container with name: Paimon sink (paimon)",
    )
    .await;
    wait_for_runtime_log(harness, "manifest.compression must be one of").await;
    assert_eq!(stored_offset(&client).await, None);
    assert_eq!(
        fixture.0.parquet_files().await.unwrap(),
        Vec::<String>::new()
    );
    let table = fixture.0.table().await.unwrap();
    assert_eq!(
        table
            .snapshot_manager()
            .get_latest_snapshot_id()
            .await
            .unwrap(),
        None
    );
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seed_paimon_group
)]
async fn given_an_invalid_compaction_buffer_when_starting_should_reject_it_before_any_commit(
    harness: &TestHarness,
    fixture: InvalidCompactionBufferFixture,
) {
    assert_invalid_table_options(&fixture.0, "write-buffer-size").await;
    let client = harness.root_client().await.unwrap();
    send(&client, CHECKPOINT_ROWS).await;
    wait_for_runtime_log(
        harness,
        "Failed to initialize sink container with name: Paimon sink (paimon)",
    )
    .await;
    wait_for_runtime_log(harness, "write-buffer-size").await;
    assert_eq!(stored_offset(&client).await, None);
    assert_eq!(
        fixture.0.parquet_files().await.unwrap(),
        Vec::<String>::new()
    );
}

#[iggy_harness(
    cluster_nodes = 1,
    server(connectors_runtime(config_path = "tests/paimon/sink.toml")),
    seed = seeds::connector_stream
)]
async fn given_published_rows_when_compaction_fails_should_checkpoint_without_reappending(
    harness: &TestHarness,
    fixture: CompactionFixture,
) {
    let fixture = fixture.0;
    let client = harness.root_client().await.unwrap();
    send(&client, CHECKPOINT_ROWS).await;
    wait_for_offset(&client, 2).await;

    // Only compaction needs to read the previous batch's data file.
    let files = fixture.parquet_files().await.unwrap();
    assert_eq!(files.len(), 1);
    let original = Path::new(&files[0]);
    let hidden = original.with_extension("hidden");
    tokio::fs::rename(original, &hidden).await.unwrap();
    send(&client, &[(4, None), (5, None), (6, None)]).await;
    wait_for_offset(&client, 5).await;
    wait_for_runtime_log(harness, "automatic maintenance failed").await;
    tokio::fs::rename(&hidden, original).await.unwrap();
    assert_eq!(
        event_ids(&fixture.rows().await.unwrap()),
        [1, 2, 3, 4, 5, 6]
    );

    send(&client, &[(7, None), (8, None), (9, None)]).await;
    wait_for_offset(&client, 8).await;
    let table = fixture.table().await.unwrap();
    let snapshot = table
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.commit_kind(), &CommitKind::COMPACT);
    assert_eq!(
        event_ids(&fixture.rows().await.unwrap()),
        [1, 2, 3, 4, 5, 6, 7, 8, 9]
    );
}

#[tokio::test]
async fn given_concurrent_batches_when_compacting_should_commit_every_row_once() {
    let fixture = PaimonFixture::new(&[("compaction.min.file-num", "2")])
        .await
        .unwrap();
    let sink = open_sink(&fixture).await;
    try_join_all((1..=12).map(|id| consume_one(&sink, id)))
        .await
        .unwrap();
    assert_committed_rows(&fixture, 12).await;
}

#[tokio::test]
async fn given_unsupported_table_layouts_when_opening_should_reject_them_before_writing() {
    let base = || {
        PaimonSchema::builder()
            .column("event_id", DataType::Int(IntType::new()))
            .column("day", DataType::VarChar(VarCharType::string_type()))
    };
    let cases = [
        (
            "partitioned",
            base()
                .partition_keys(["day"])
                .option("bucket", "-1")
                .option("file.format", "parquet")
                .build()
                .unwrap(),
        ),
        (
            "primary key",
            base()
                .primary_key(["event_id"])
                .option("bucket", "-1")
                .option("file.format", "parquet")
                .build()
                .unwrap(),
        ),
        (
            "fixed bucket",
            base()
                .option("bucket", "2")
                .option("file.format", "parquet")
                .build()
                .unwrap(),
        ),
        (
            "non-Parquet",
            base()
                .option("bucket", "-1")
                .option("file.format", "orc")
                .build()
                .unwrap(),
        ),
    ];
    for (case, schema) in cases {
        let fixture = PaimonFixture::with_schema(schema).await.unwrap();
        let error = open_error(&fixture).await;
        assert!(
            matches!(
                &error,
                Error::Unsupported(reason)
                    if reason.contains("unpartitioned Parquet append table with bucket = -1")
            ),
            "{case}: {error:?}"
        );
    }
}

#[tokio::test]
async fn given_data_evolution_when_opening_should_name_the_unsupported_option() {
    let fixture = PaimonFixture::new(&[
        ("row-tracking.enabled", "true"),
        ("data-evolution.enabled", "true"),
    ])
    .await
    .unwrap();
    let error = open_error(&fixture).await;
    assert!(
        matches!(&error, Error::Unsupported(reason) if reason.contains("data-evolution.enabled")),
        "{error:?}"
    );
}

#[tokio::test]
async fn given_a_valid_compaction_buffer_when_two_batches_arrive_should_compact_both() {
    let fixture = PaimonFixture::new(&[
        ("write-buffer-size", "256mb"),
        ("compaction.min.file-num", "2"),
    ])
    .await
    .unwrap();
    let sink = open_sink(&fixture).await;
    consume_one(&sink, 1).await.unwrap();
    consume_one(&sink, 2).await.unwrap();
    let table = fixture.table().await.unwrap();
    let snapshot = table
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.commit_kind(), &CommitKind::COMPACT);
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1, 2]);
}

#[tokio::test]
async fn given_invalid_parquet_compression_when_opening_should_reject_it_before_writing() {
    let fixture = PaimonFixture::new(&[("file.compression", "invalid")])
        .await
        .unwrap();
    assert_invalid_table_options(&fixture, "file.compression").await;
}

#[tokio::test]
async fn given_invalid_manifest_compression_when_opening_should_reject_it_in_both_modes() {
    for codec in ["gzip", "invalid", " zstd "] {
        for write_only in ["false", "true"] {
            let fixture =
                PaimonFixture::new(&[("manifest.compression", codec), ("write-only", write_only)])
                    .await
                    .unwrap();
            assert_invalid_table_options(&fixture, "manifest.compression").await;
        }
    }
}

#[tokio::test]
async fn given_valid_manifest_compression_when_writing_should_commit_the_row() {
    for codec in ["snappy", "ZSTD"] {
        let fixture = PaimonFixture::new(&[
            ("manifest.compression", codec),
            ("file.compression", "gzip"),
        ])
        .await
        .unwrap();
        let sink = open_sink(&fixture).await;
        consume_one(&sink, 1).await.unwrap();
        assert_committed_rows(&fixture, 1).await;
    }
}

#[tokio::test]
async fn given_invalid_compaction_parallelism_when_opening_should_reject_it_before_writing() {
    let fixture = PaimonFixture::new(&[("write.compaction.parallelism", "0")])
        .await
        .unwrap();
    assert_invalid_table_options(&fixture, "write.compaction.parallelism").await;
}

#[tokio::test]
async fn given_invalid_compaction_reads_when_opening_should_reject_them_before_writing() {
    for (option, value) in [
        ("read.parquet.row-group.parallelism", "0"),
        ("parquet.filter.columnindex.enabled", "invalid"),
    ] {
        let fixture = PaimonFixture::new(&[(option, value)]).await.unwrap();
        assert_invalid_table_options(&fixture, option).await;
    }
}

#[tokio::test]
async fn given_invalid_parquet_options_when_opening_should_reject_them_before_writing() {
    for (option, value) in [
        ("parquet.write-page-index.enabled", "invalid"),
        ("parquet.enable.dictionary", "invalid"),
        ("parquet.enable.dictionary#label", "invalid"),
        ("parquet.enable.dictionary#label..value", "true"),
        ("parquet.block.size", "0"),
        ("file.block-size", "0 mb"),
        ("file.block-size", "128 MiB"),
        ("file.block-size", "9223372036854775807 tb"),
        ("parquet.page.size", "0"),
        ("parquet.dictionary.page.size", "-1"),
        ("parquet.page.row.count.limit", "invalid"),
        ("parquet.page.size.row.check.min", "0"),
        ("metadata.stats-mode", "truncate(0)"),
        ("metadata.stats-keep-first-n-columns", "invalid"),
        ("fields.label.stats-mode", "invalid"),
    ] {
        let fixture = PaimonFixture::new(&[(option, value), ("write-only", "true")])
            .await
            .unwrap();
        assert_invalid_table_options(&fixture, option).await;
        assert_eq!(fixture.rows().await.unwrap(), Vec::<Row>::new());
    }
}

#[tokio::test]
async fn given_valid_parquet_overrides_when_writing_should_use_the_effective_options() {
    let fixture = PaimonFixture::new(&[
        ("file.block-size", " 4 Mebibytes "),
        ("parquet.block.size", "invalid"),
        ("parquet.enable.dictionary#label", " TRUE "),
        ("parquet.page.size", " 4096 "),
        ("metadata.stats-mode", " Truncate(8) "),
        ("metadata.stats-keep-first-n-columns", "-1"),
        ("fields.label.stats-mode", "counts"),
        ("fields.missing.stats-mode", "invalid"),
        ("metadata.stats-dense-store", "ignored"),
    ])
    .await
    .unwrap();
    let sink = open_sink(&fixture).await;
    consume_one(&sink, 1).await.unwrap();
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1]);
}

#[tokio::test]
async fn given_query_auth_when_opening_should_reject_writes_in_both_modes() {
    for write_only in ["false", "true"] {
        let fixture =
            PaimonFixture::new(&[("query-auth.enabled", "true"), ("write-only", write_only)])
                .await
                .unwrap();
        let error = open_error(&fixture).await;
        assert!(
            matches!(&error, Error::Unsupported(reason) if reason.contains("query-auth.enabled")),
            "{error:?}"
        );
    }
}

#[tokio::test]
async fn given_invalid_index_declarations_when_opening_should_reject_them_before_writing() {
    let tracking = ("row-tracking.enabled", "true");
    let btree = ("global-index.btree.index-columns", "event_id");
    for (option, value, expected) in [
        ("global-index.unknown.index-columns", "event_id", "unknown"),
        (btree.0, "event_id,event_id", "duplicate"),
        (btree.0, "event_id,", "empty"),
    ] {
        let fixture = PaimonFixture::new(&[tracking, (option, value)])
            .await
            .unwrap();
        assert_invalid_table_options(&fixture, expected).await;
    }

    for (option, value, expected) in [
        (
            "global-index.bitmap.index-columns",
            "event_id",
            "multiple global indexes",
        ),
        ("global-index.compaction.size-ratio", "-1", "size-ratio"),
        (
            "global-index.num-sorted-run.compaction-trigger",
            "0",
            "compaction-trigger",
        ),
        (
            "global-index.compaction.max-size-amplification-percent",
            "2147483648",
            "max-size-amplification-percent",
        ),
        (
            "fields.event_id.global-index.btree.index-options",
            "invalid",
            "event_id",
        ),
    ] {
        let fixture = PaimonFixture::new(&[tracking, btree, (option, value)])
            .await
            .unwrap();
        assert_invalid_table_options(&fixture, expected).await;
    }
}

#[tokio::test]
async fn given_invalid_vector_options_when_opening_should_reject_them_before_writing() {
    for (kind, options, expected) in [
        ("", "{}", "Missing vector index type"),
        ("btree", "{}", "btree"),
        (
            "ivf-flat",
            r#"{"dimension":2,"nlist":1,"global-index.compaction.size-ratio":-1}"#,
            "size-ratio",
        ),
    ] {
        let fixture = PaimonFixture::new(&[
            ("row-tracking.enabled", "true"),
            ("global-index.vector.index-columns", "features"),
            ("fields.features.global-index.vector.index-type", kind),
            ("fields.features.global-index.vector.index-options", options),
        ])
        .await
        .unwrap();
        assert_invalid_table_options(&fixture, expected).await;
    }
    let uppercase_key = PaimonFixture::new(&[
        ("row-tracking.enabled", "true"),
        ("global-index.IVF-FLAT.index-columns", "features"),
        (
            "fields.features.global-index.vector.index-options",
            r#"{"dimension":2,"nlist":1}"#,
        ),
    ])
    .await
    .unwrap();
    assert_invalid_table_options(&uppercase_key, "IVF-FLAT").await;
}

#[tokio::test]
async fn given_an_ivf_flat_index_when_writing_should_publish_the_column_index() {
    for options in [
        &[
            ("row-tracking.enabled", "true"),
            ("global-index.vector.index-columns", "features"),
            ("fields.features.global-index.vector.index-type", "ivf-flat"),
            (
                "fields.features.global-index.vector.index-options",
                r#"{"dimension":2,"nlist":1}"#,
            ),
        ][..],
        &[
            ("row-tracking.enabled", "true"),
            ("global-index.vector.index-columns", "features"),
            ("fields.features.global-index.vector.index-type", "IVF-FLAT"),
            (
                "fields.features.global-index.vector.index-options",
                r#"{"dimension":2,"nlist":1}"#,
            ),
        ],
        &[
            ("row-tracking.enabled", "true"),
            ("global-index.IVF-FLAT.index-columns", "features"),
            ("IVF-FLAT.metric", "inner_product"),
            ("IVF-FLAT.distance.metric", "inner_product"),
            ("fields.features.dimension", "2"),
            ("fields.features.nlist", "1"),
        ],
    ] {
        let fixture = PaimonFixture::new(options).await.unwrap();
        let sink = open_sink(&fixture).await;
        consume_row(
            &sink,
            1,
            simd_json::json!({"event_id":1,"features":[1.0,0.0]}),
        )
        .await
        .unwrap();
        assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1]);
        assert_index_published(&fixture).await;
    }
}

#[tokio::test]
async fn given_non_local_data_or_index_paths_when_opening_should_reject_them_before_writing() {
    for write_only in ["false", "true"] {
        for (option, value) in [
            ("data-file.path-directory", "s3://bucket/rows"),
            ("data-file.path-directory", "FILE:///tmp/paimon-rows"),
            ("data-file.path-directory", "file://host/tmp/paimon-rows"),
            ("data-file.path-directory", "//host/share"),
        ] {
            let fixture = PaimonFixture::new(&[(option, value), ("write-only", write_only)])
                .await
                .unwrap();
            assert_invalid_table_options(&fixture, "data-file.path-directory").await;
        }
        for (paths, strategy, specific_fs) in [
            ("s3://bucket/rows", "round-robin", None),
            ("FILE:///tmp/paimon-rows", "round-robin", None),
            ("file://host/tmp/paimon-rows", "round-robin", None),
            ("file:///", "round-robin", None),
            (
                "s3://bucket/rows,file:///tmp/paimon-rows",
                "specific-fs",
                Some("s3"),
            ),
        ] {
            let mut options = vec![
                ("data-file.external-paths", paths),
                ("data-file.external-paths.strategy", strategy),
                ("write-only", write_only),
            ];
            if let Some(scheme) = specific_fs {
                options.push(("data-file.external-paths.specific-fs", scheme));
            }
            let fixture = PaimonFixture::new(&options).await.unwrap();
            assert_invalid_table_options(&fixture, "data-file.external-paths").await;
        }
    }

    for path in [
        "s3://bucket/idx",
        "relative/idx",
        "FILE:///tmp/idx",
        "file://host/tmp/idx",
    ] {
        let fixture = PaimonFixture::new(&[
            ("row-tracking.enabled", "true"),
            ("global-index.btree.index-columns", "event_id"),
            ("global-index.external-path", path),
        ])
        .await
        .unwrap();
        assert_invalid_table_options(&fixture, "global-index.external-path").await;

        let column_override = format!(r#"{{"global-index.external-path":"{path}"}}"#);
        let overridden = PaimonFixture::new(&[
            ("row-tracking.enabled", "true"),
            ("global-index.btree.index-columns", "event_id"),
            ("fields.event_id.index-options", &column_override),
        ])
        .await
        .unwrap();
        assert_invalid_table_options(&overridden, "global-index.external-path").await;
    }
}

#[tokio::test]
async fn given_invalid_external_path_options_when_opening_should_reject_them_in_both_modes() {
    for write_only in ["false", "true"] {
        for weight in ["0", "-1", "abc", ""] {
            let fixture = PaimonFixture::new(&[
                ("data-file.external-paths.weights", weight),
                ("write-only", write_only),
            ])
            .await
            .unwrap();
            assert_invalid_table_options(&fixture, "data-file.external-paths.weights").await;
        }
        for (options, expected) in [
            (
                vec![
                    ("data-file.external-paths", "file:///tmp/a"),
                    ("data-file.external-paths.strategy", "unknown"),
                    ("write-only", write_only),
                ],
                "data-file.external-paths.strategy",
            ),
            (
                vec![
                    ("data-file.external-paths", "file:///tmp/a"),
                    ("data-file.external-paths.strategy", "specific-fs"),
                    ("write-only", write_only),
                ],
                "data-file.external-paths.specific-fs",
            ),
            (
                vec![
                    ("data-file.external-paths", "file:///tmp/a,file:///tmp/b"),
                    ("data-file.external-paths.strategy", "weight-robin"),
                    ("data-file.external-paths.weights", "1"),
                    ("write-only", write_only),
                ],
                "data-file.external-paths.weights",
            ),
        ] {
            let fixture = PaimonFixture::new(&options).await.unwrap();
            assert_invalid_table_options(&fixture, expected).await;
        }
    }
}

#[tokio::test]
async fn given_valid_local_external_paths_when_writing_should_commit_and_read_rows() {
    let external_dir = tempfile::tempdir().unwrap();
    let external_uri = format!("file://{}", external_dir.path().display());
    let mixed = format!("s3://unused-bucket/rows,{external_uri}");
    let weighted = format!("{external_uri}/first,{external_uri}/second,");
    for options in [
        vec![
            ("data-file.external-paths", weighted.as_str()),
            ("data-file.external-paths.strategy", "weight-robin"),
            ("data-file.external-paths.weights", "1, 2,"),
        ],
        vec![
            ("data-file.external-paths", external_uri.as_str()),
            ("data-file.external-paths.strategy", "round-robin"),
        ],
        vec![
            ("data-file.external-paths", mixed.as_str()),
            ("data-file.external-paths.strategy", "specific-fs"),
            ("data-file.external-paths.specific-fs", "FILE"),
        ],
        vec![
            ("data-file.external-paths", "s3://unused-bucket/rows"),
            ("data-file.external-paths.strategy", "none"),
        ],
    ] {
        let fixture = PaimonFixture::new(&options).await.unwrap();
        let sink = open_sink(&fixture).await;
        consume_one(&sink, 1).await.unwrap();
        assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1]);
    }
}

#[tokio::test]
async fn given_an_altered_schema_when_decoding_fails_should_report_schema_mismatch() {
    let fixture = PaimonFixture::new(&[]).await.unwrap();
    let sink = open_sink(&fixture).await;
    fixture
        .alter_table(SchemaChange::add_column(
            "extra".into(),
            DataType::VarChar(VarCharType::string_type()),
        ))
        .await
        .unwrap();

    let first_row_new_field = consume_batch(
        &sink,
        vec![consumed_message(
            0,
            Payload::Json(simd_json::json!({"event_id": 1, "extra": "new"})),
        )],
    )
    .await
    .unwrap_err();
    assert!(
        matches!(first_row_new_field, Error::SchemaMismatch(_)),
        "{first_row_new_field:?}"
    );

    let second_row_new_field = consume_batch(
        &sink,
        vec![
            consumed_message(0, Payload::Json(simd_json::json!({"event_id": 1}))),
            consumed_message(
                1,
                Payload::Json(simd_json::json!({"event_id": 2, "extra": "new"})),
            ),
        ],
    )
    .await
    .unwrap_err();
    assert!(
        matches!(second_row_new_field, Error::SchemaMismatch(_)),
        "{second_row_new_field:?}"
    );
    assert_eq!(fixture.rows().await.unwrap(), Vec::<Row>::new());
}

#[tokio::test]
async fn given_incompatible_global_indexes_when_opening_should_reject_them_before_writing() {
    for option in [
        "global-index.btree.index-columns",
        "global-index.btree.index-column",
        "pk-btree.index.columns",
    ] {
        let fixture = PaimonFixture::new(&[(option, "event_id")]).await.unwrap();
        assert_invalid_table_options(&fixture, "row-tracking.enabled").await;
    }
    let missing_column = PaimonFixture::new(&[
        ("row-tracking.enabled", "true"),
        ("global-index.btree.index-columns", "missing"),
    ])
    .await
    .unwrap();
    assert_invalid_table_options(&missing_column, "missing").await;
    for (kind, column) in [
        ("multivalue", "event_id"),
        ("btree", "embedding"),
        ("fm", "event_id"),
    ] {
        let option = format!("global-index.{kind}.index-columns");
        let fixture = PaimonFixture::new(&[("row-tracking.enabled", "true"), (&option, column)])
            .await
            .unwrap();
        assert_invalid_table_options(&fixture, column).await;
    }
}

#[tokio::test]
async fn given_compatible_global_indexes_when_writing_should_commit_the_row() {
    for options in [
        &[
            ("row-tracking.enabled", "true"),
            ("global-index.btree.index-columns", "event_id"),
            ("global-index.compaction.size-ratio", "-1"),
            (
                "fields.event_id.global-index.btree.index-options",
                r#"{"global-index.compaction.size-ratio":2}"#,
            ),
        ][..],
        &[
            ("row-tracking.enabled", "true"),
            ("global-index.btree.index-columns", "event_id"),
        ][..],
        &[
            ("write-only", "true"),
            ("global-index.btree.index-columns", "event_id"),
            ("write-buffer-size", "invalid"),
        ],
    ] {
        let fixture = PaimonFixture::new(options).await.unwrap();
        let sink = open_sink(&fixture).await;
        consume_one(&sink, 1).await.unwrap();
        assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1]);
        if !options.contains(&("write-only", "true")) {
            assert_index_published(&fixture).await;
        }
    }
}

#[tokio::test]
async fn given_automatic_indexes_when_appending_batches_should_load_history_only_once() {
    let fixture = PaimonFixture::new(&[
        ("row-tracking.enabled", "true"),
        ("global-index.btree.index-columns", "event_id"),
    ])
    .await
    .unwrap();
    let sink = open_sink(&fixture).await;
    let logs = Arc::new(ReplayLogs::default());
    let _guard = tracing::subscriber::set_default(Arc::clone(&logs));
    for event_id in 1..=3 {
        consume_one(&sink, event_id).await.unwrap();
    }

    let snapshots = fixture
        .table()
        .await
        .unwrap()
        .snapshot_manager()
        .list_all()
        .await
        .unwrap();
    assert_eq!(snapshots.len(), 6);
    for [data, index] in snapshots.as_chunks::<2>().0 {
        assert_eq!(data.commit_kind(), &CommitKind::APPEND);
        assert_eq!(data.delta_record_count(), Some(1));
        assert_eq!(index.commit_kind(), &CommitKind::APPEND);
        assert_eq!(index.delta_record_count(), Some(0));
        assert!(index.index_manifest().is_some());
    }
    assert_eq!(logs.scans.load(Ordering::Relaxed), 1);
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1, 2, 3]);
}

#[tokio::test]
async fn given_unindexed_rows_when_opening_should_validate_without_creating_files() {
    let fixture = PaimonFixture::new(&[("row-tracking.enabled", "true")])
        .await
        .unwrap();
    let mut sink = open_sink(&fixture).await;
    consume_one(&sink, 1).await.unwrap();
    sink.close().await.unwrap();
    fixture
        .alter_table(SchemaChange::set_option(
            "global-index.btree.index-columns".into(),
            "event_id".into(),
        ))
        .await
        .unwrap();
    let files = fixture.files().await.unwrap();
    sink.open().await.unwrap();
    sink.enable_at_least_once().unwrap();
    assert_eq!(fixture.files().await.unwrap(), files);
    consume_one(&sink, 2).await.unwrap();
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1, 2]);
}

#[tokio::test]
async fn given_a_rejected_row_when_consuming_should_commit_only_the_valid_prefix() {
    for bad in [
        Payload::Text("text".into()),
        Payload::Json(simd_json::json!({"event_id": 2.5})),
        Payload::Json(simd_json::json!({"code": "long"})),
        Payload::Json(simd_json::json!({"event_id": "invalid"})),
        Payload::Json(simd_json::json!({"time": 86_400_000})),
    ] {
        let fixture = PaimonFixture::new(&[]).await.unwrap();
        let sink = open_sink(&fixture).await;
        let messages = vec![
            consumed_message(0, Payload::Json(simd_json::json!({"event_id": 0}))),
            consumed_message(1, Payload::Json(simd_json::json!({"event_id": 1}))),
            consumed_message(2, bad),
            consumed_message(3, Payload::Json(simd_json::json!({"event_id": 3}))),
        ];
        let error = consume_batch(&sink, messages).await.unwrap_err();
        assert!(
            matches!(error, Error::InvalidRecordValue(reason) if reason.starts_with("JSON at partition 0 offset 2: "))
        );
        assert_eq!(event_ids(&fixture.rows().await.unwrap()), [0, 1]);
    }
}

#[tokio::test]
async fn given_a_replaced_table_when_schema_ids_match_should_reject_the_stale_writer() {
    let fixture = PaimonFixture::new(&[]).await.unwrap();
    let sink = open_sink(&fixture).await;
    let original = fixture.table().await.unwrap();
    fixture.replace_table().await.unwrap();
    let replacement = fixture.table().await.unwrap();
    assert_eq!(original.schema().id(), replacement.schema().id());
    let files = fixture.files().await.unwrap();
    let error = consume_one(&sink, 1).await.unwrap_err();
    assert!(error.is_permanent());
    assert!(matches!(error, Error::SchemaMismatch(_)));
    assert_eq!(fixture.files().await.unwrap(), files);
}

#[tokio::test]
async fn given_a_reopened_sink_when_redelivering_committed_offsets_should_skip_them() {
    let fixture = PaimonFixture::new(&[("compaction.min.file-num", "2")])
        .await
        .unwrap();
    let mut first = open_sink(&fixture).await;
    consume_batch(
        &first,
        vec![
            consumed_message(0, Payload::Json(simd_json::json!({"event_id": 0}))),
            consumed_message(1, Payload::Json(simd_json::json!({"event_id": 1}))),
        ],
    )
    .await
    .unwrap();
    first.close().await.unwrap();

    let reopened = open_sink(&fixture).await;
    consume_batch(
        &reopened,
        vec![
            consumed_message(0, Payload::Json(simd_json::json!({"event_id": 0}))),
            consumed_message(1, Payload::Json(simd_json::json!({"event_id": 1}))),
            consumed_message(2, Payload::Json(simd_json::json!({"event_id": 2}))),
        ],
    )
    .await
    .unwrap();
    reopened
        .flush(
            &TopicMetadata {
                stream: "stream".into(),
                topic: "topic".into(),
            },
            &[FlushPartition {
                partition_id: PARTITION_ID,
                offset: 2,
            }],
        )
        .await
        .unwrap();
    consume_batch(
        &reopened,
        vec![consumed_message(
            3,
            Payload::Json(simd_json::json!({"event_id": 3})),
        )],
    )
    .await
    .unwrap();
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [0, 1, 2, 3]);
}

#[tokio::test]
async fn given_a_sparse_batch_when_replayed_with_the_missing_offset_should_deliver_it() {
    let fixture = PaimonFixture::new(&[]).await.unwrap();
    let mut first = open_sink(&fixture).await;
    consume_batch(
        &first,
        vec![
            consumed_message(0, Payload::Json(simd_json::json!({"event_id": 0}))),
            consumed_message(2, Payload::Json(simd_json::json!({"event_id": 2}))),
        ],
    )
    .await
    .unwrap();
    first.close().await.unwrap();

    // Replaying the same sparse offsets skips both without duplicating rows.
    let mut same_config = open_sink(&fixture).await;
    consume_batch(
        &same_config,
        vec![
            consumed_message(0, Payload::Json(simd_json::json!({"event_id": 0}))),
            consumed_message(2, Payload::Json(simd_json::json!({"event_id": 2}))),
        ],
    )
    .await
    .unwrap();
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [0, 2]);
    same_config.close().await.unwrap();

    // When a previously skipped offset becomes valid on replay, it must not be dropped.
    let mut reopened = open_sink(&fixture).await;
    consume_batch(
        &reopened,
        vec![
            consumed_message(0, Payload::Json(simd_json::json!({"event_id": 0}))),
            consumed_message(1, Payload::Json(simd_json::json!({"event_id": 1}))),
            consumed_message(2, Payload::Json(simd_json::json!({"event_id": 2}))),
        ],
    )
    .await
    .unwrap();
    let rows = event_ids(&fixture.rows().await.unwrap());
    assert_eq!(rows, [0, 1, 2, 2]);
    let snapshots_after_gap_fill = fixture
        .table()
        .await
        .unwrap()
        .snapshot_manager()
        .list_all_ids()
        .await
        .unwrap()
        .len();
    reopened.close().await.unwrap();

    // Replaying the full batch again merges both appends for the same last message and skips all three.
    let second_reopen = open_sink(&fixture).await;
    consume_batch(
        &second_reopen,
        vec![
            consumed_message(0, Payload::Json(simd_json::json!({"event_id": 0}))),
            consumed_message(1, Payload::Json(simd_json::json!({"event_id": 1}))),
            consumed_message(2, Payload::Json(simd_json::json!({"event_id": 2}))),
        ],
    )
    .await
    .unwrap();
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [0, 1, 2, 2]);
    assert_eq!(
        fixture
            .table()
            .await
            .unwrap()
            .snapshot_manager()
            .list_all_ids()
            .await
            .unwrap()
            .len(),
        snapshots_after_gap_fill
    );
}

#[tokio::test]
async fn given_two_sinks_when_replaying_the_same_message_should_deduplicate_each_sink_separately() {
    let fixture = PaimonFixture::new(&[]).await.unwrap();
    for _ in 0..2 {
        for (sink_id, label) in [("sink_a", "from_a"), ("sink_b", "from_b")] {
            let mut sink = open_config(fixture.sink_config_with_id(sink_id)).await;
            consume_row(&sink, 1, simd_json::json!({"event_id": 1, "label": label}))
                .await
                .unwrap();
            sink.close().await.unwrap();
        }
        assert_eq!(
            fixture.rows().await.unwrap(),
            [(1, Some("from_a".into())), (1, Some("from_b".into()))]
        );
    }
}

#[tokio::test]
async fn given_a_missing_overwrite_when_replaying_should_stop_at_the_snapshot_gap() {
    let fixture = PaimonFixture::new(&[]).await.unwrap();
    let batch = || {
        vec![
            consumed_message(0, Payload::Json(simd_json::json!({"event_id": 1}))),
            consumed_message(1, Payload::Json(simd_json::json!({"event_id": 2}))),
        ]
    };
    let mut first = open_sink(&fixture).await;
    consume_batch(&first, batch()).await.unwrap();
    first.close().await.unwrap();

    let table = fixture.table().await.unwrap();
    truncate(&table).await;
    let external = open_config(fixture.sink_config_with_id("external")).await;
    consume_one(&external, 3).await.unwrap();
    let snapshots = table.snapshot_manager();
    assert_eq!(
        snapshots.get_snapshot(2).await.unwrap().commit_kind(),
        &CommitKind::OVERWRITE
    );
    tokio::fs::remove_file(snapshots.snapshot_path(2))
        .await
        .unwrap();
    assert_eq!(snapshots.list_all_ids().await.unwrap(), [1, 3]);

    let reopened = open_sink(&fixture).await;
    consume_batch(&reopened, batch()).await.unwrap();
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1, 2, 3]);
}

#[tokio::test]
async fn given_a_stale_latest_hint_across_a_gap_when_consuming_should_fail_before_skipping_or_writing()
 {
    let fixture = PaimonFixture::new(&[]).await.unwrap();
    let mut sink = open_sink(&fixture).await;
    consume_one(&sink, 1).await.unwrap();
    let table = fixture.table().await.unwrap();
    truncate(&table).await;
    let external = open_config(fixture.sink_config_with_id("external")).await;
    consume_one(&external, 3).await.unwrap();
    let snapshots = table.snapshot_manager();
    let hint = Path::new(&snapshots.snapshot_dir()).join("LATEST");
    tokio::fs::remove_file(snapshots.snapshot_path(2))
        .await
        .unwrap();
    tokio::fs::write(&hint, b"1").await.unwrap();
    assert_eq!(snapshots.list_all_ids().await.unwrap(), [1, 3]);
    assert_eq!(snapshots.get_latest_snapshot_id().await.unwrap(), Some(1));

    let logs = Arc::new(ReplayLogs::default());
    let _guard = tracing::subscriber::set_default(Arc::clone(&logs));
    assert!(matches!(
        consume_one(&sink, 1).await,
        Err(Error::WriteFailure(_))
    ));
    sink.close().await.unwrap();
    for event_id in [1, 2] {
        let reopened = open_sink(&fixture).await;
        assert!(matches!(
            consume_one(&reopened, event_id).await,
            Err(Error::WriteFailure(reason)) if reason.contains("LATEST hint (1) lags behind snapshot 3")
        ));
    }
    assert_eq!(logs.skips.load(Ordering::Relaxed), 0);
    assert_eq!(snapshots.list_all_ids().await.unwrap(), [1, 3]);

    tokio::fs::write(hint, b"3").await.unwrap();
    let recovered = open_sink(&fixture).await;
    consume_one(&recovered, 1).await.unwrap();
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1, 3]);
}

#[tokio::test]
async fn given_a_zero_row_append_after_truncate_when_replaying_should_ignore_stale_properties() {
    let fixture = PaimonFixture::new(&[]).await.unwrap();
    let mut first = open_sink(&fixture).await;
    consume_one(&first, 1).await.unwrap();
    first.close().await.unwrap();
    let table = fixture.table().await.unwrap();
    let snapshot = table.snapshot_manager().get_snapshot(1).await.unwrap();
    truncate(&table).await;
    append_without_rows(&table, snapshot.properties().unwrap()).await;
    assert_eq!(
        table.snapshot_manager().list_all_ids().await.unwrap(),
        [1, 2, 3]
    );
    assert_eq!(fixture.rows().await.unwrap(), Vec::<Row>::new());

    let reopened = open_sink(&fixture).await;
    consume_one(&reopened, 1).await.unwrap();
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1]);
}

#[tokio::test]
async fn given_a_zero_row_append_when_replaying_should_reach_the_earlier_data_append() {
    let fixture = PaimonFixture::new(&[]).await.unwrap();
    let mut first = open_sink(&fixture).await;
    consume_one(&first, 1).await.unwrap();
    first.close().await.unwrap();
    let table = fixture.table().await.unwrap();
    append_without_rows(&table, &HashMap::new()).await;

    let reopened = open_sink(&fixture).await;
    consume_one(&reopened, 1).await.unwrap();
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1]);
}

#[tokio::test]
async fn given_concurrent_partitions_when_replaying_should_share_one_scan_per_table_version() {
    let fixture = PaimonFixture::new(&[("write-only", "true")]).await.unwrap();
    let mut first = open_sink(&fixture).await;
    for partition_id in 0..2 {
        consume_partition(&first, partition_id).await.unwrap();
    }
    first.close().await.unwrap();

    let sink = open_sink(&fixture).await;
    let logs = Arc::new(ReplayLogs::default());
    let _guard = tracing::subscriber::set_default(Arc::clone(&logs));
    let replay =
        || try_join_all((0..12).map(|partition_id| consume_partition(&sink, partition_id)));
    replay().await.unwrap();
    assert_eq!(logs.scans.load(Ordering::Relaxed), 1);
    assert_eq!(logs.skips.load(Ordering::Relaxed), 2);
    assert_eq!(
        event_ids(&fixture.rows().await.unwrap()),
        (0..12).collect::<Vec<_>>()
    );

    truncate(&fixture.table().await.unwrap()).await;
    replay().await.unwrap();
    assert_eq!(logs.scans.load(Ordering::Relaxed), 2);
    assert_eq!(logs.skips.load(Ordering::Relaxed), 2);
    assert_eq!(
        event_ids(&fixture.rows().await.unwrap()),
        (0..12).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn given_an_external_append_when_revalidating_a_replay_should_log_the_skip_once() {
    let fixture = PaimonFixture::new(&[]).await.unwrap();
    let sink = open_sink(&fixture).await;
    consume_one(&sink, 1).await.unwrap();
    let external = open_config(fixture.sink_config_with_id("external")).await;
    consume_one(&external, 2).await.unwrap();

    let logs = Arc::new(ReplayLogs::default());
    let _guard = tracing::subscriber::set_default(Arc::clone(&logs));
    consume_one(&sink, 1).await.unwrap();
    assert_eq!(logs.skips.load(Ordering::Relaxed), 1);
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1, 2]);
}

#[tokio::test]
async fn given_an_external_truncate_when_replaying_ambiguous_offsets_should_not_warn_about_old_rows()
 {
    for offset in [0, 1] {
        let fixture = PaimonFixture::new(&[]).await.unwrap();
        let sink = open_sink(&fixture).await;
        consume_batch(
            &sink,
            vec![
                consumed_message(0, Payload::Json(simd_json::json!({"event_id": 1}))),
                consumed_message(1, Payload::Json(simd_json::json!({"event_id": 2}))),
            ],
        )
        .await
        .unwrap();
        truncate(&fixture.table().await.unwrap()).await;
        let mut replay = consumed_message(offset, Payload::Json(simd_json::json!({"event_id": 1})));
        if offset == 1 {
            replay.id = 99;
        }

        let logs = Arc::new(ReplayLogs::default());
        let _guard = tracing::subscriber::set_default(Arc::clone(&logs));
        consume_batch(&sink, vec![replay]).await.unwrap();
        assert_eq!(logs.scans.load(Ordering::Relaxed), 1);
        assert_eq!(logs.history_warnings.load(Ordering::Relaxed), 0);
        assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1]);
    }
}

#[tokio::test]
async fn given_an_external_truncate_when_redelivering_to_the_same_sink_should_reappend_the_rows() {
    let fixture = PaimonFixture::new(&[]).await.unwrap();
    let sink = open_sink(&fixture).await;
    consume_one(&sink, 1).await.unwrap();
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1]);

    truncate(&fixture.table().await.unwrap()).await;
    assert_eq!(fixture.rows().await.unwrap(), Vec::<Row>::new());

    // Redelivering to the same live sink must detect the OVERWRITE snapshot and reappend.
    consume_one(&sink, 1).await.unwrap();
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1]);
}

#[tokio::test]
async fn given_an_external_truncate_followed_by_an_append_when_redelivering_should_reappend_cleared_rows()
 {
    let fixture = PaimonFixture::new(&[]).await.unwrap();
    let sink = open_sink(&fixture).await;
    consume_one(&sink, 1).await.unwrap();
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1]);

    truncate(&fixture.table().await.unwrap()).await;
    consume_one(&sink, 2).await.unwrap();
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [2]);

    // An intervening append must not upgrade the pre-truncate cache entry as still valid.
    consume_batch(
        &sink,
        vec![
            consumed_message(0, Payload::Json(simd_json::json!({"event_id": 1}))),
            consumed_message(1, Payload::Json(simd_json::json!({"event_id": 2}))),
        ],
    )
    .await
    .unwrap();
    let rows = event_ids(&fixture.rows().await.unwrap());
    assert!(rows.contains(&1), "{rows:?}");
    assert!(rows.contains(&2), "{rows:?}");
}

#[tokio::test]
async fn given_a_compact_after_overwrite_with_stale_properties_when_replaying_should_reappend_cleared_rows()
 {
    let fixture = PaimonFixture::new(&[("compaction.min.file-num", "3")])
        .await
        .unwrap();
    let mut first = open_sink(&fixture).await;
    consume_one(&first, 1).await.unwrap();
    first.close().await.unwrap();

    let table = fixture.table().await.unwrap();
    let stale_properties = table
        .snapshot_manager()
        .get_snapshot(1)
        .await
        .unwrap()
        .properties()
        .cloned()
        .unwrap();

    // External truncate clears row 1, then external appends + a COMPACT carrying row 1's stale
    // properties simulate auto-compaction racing with an intervening OVERWRITE.
    truncate(&table).await;
    let other_topic = TopicMetadata {
        stream: "external".into(),
        topic: "external".into(),
    };
    let mut external = open_sink(&fixture).await;
    for event_id in [11_u64, 12_u64] {
        external
            .consume(
                &other_topic,
                MessagesMetadata {
                    partition_id: PARTITION_ID,
                    current_offset: event_id,
                    schema: Schema::Json,
                },
                vec![consumed_message(
                    event_id,
                    Payload::Json(simd_json::json!({"event_id": event_id})),
                )],
            )
            .await
            .unwrap();
    }
    external.close().await.unwrap();

    let compact_table = table.copy_with_options(HashMap::from([(
        "compaction.min.file-num".into(),
        "2".into(),
    )]));
    let compact = compact_table.new_compact_builder();
    let plan = compact.new_planner().unwrap().plan().await.unwrap();
    let executor = compact.new_executor().unwrap();
    let mut results = Vec::new();
    for task in plan.tasks() {
        results.push(executor.execute(task).await.unwrap());
    }
    assert!(!results.is_empty());
    compact
        .new_commit()
        .unwrap()
        .with_snapshot_properties(stale_properties)
        .commit_compact(results)
        .await
        .unwrap();
    let latest = table
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(latest.commit_kind(), &CommitKind::COMPACT);

    let reopened = open_sink(&fixture).await;
    consume_one(&reopened, 1).await.unwrap();
    let rows = event_ids(&fixture.rows().await.unwrap());
    assert!(rows.contains(&1), "{rows:?}");
    assert!(rows.contains(&11), "{rows:?}");
    assert!(rows.contains(&12), "{rows:?}");
}

#[tokio::test]
async fn given_mixed_partition_histories_when_replaying_should_not_drop_new_messages() {
    let fixture = PaimonFixture::new(&[]).await.unwrap();
    let mut old_sink = open_sink(&fixture).await;
    consume_batch(
        &old_sink,
        vec![
            consumed_message(0, Payload::Json(simd_json::json!({"event_id": 0}))),
            consumed_message(1, Payload::Json(simd_json::json!({"event_id": 1}))),
            consumed_message(2, Payload::Json(simd_json::json!({"event_id": 2}))),
        ],
    )
    .await
    .unwrap();
    old_sink.close().await.unwrap();

    let new_message = |offset: u64, event_id: u64| {
        let mut msg = consumed_message(
            offset,
            Payload::Json(simd_json::json!({"event_id": event_id})),
        );
        msg.id = u128::from(event_id);
        msg.timestamp = 1_000 + offset;
        msg
    };

    let mut new_sink = open_sink(&fixture).await;
    consume_batch(&new_sink, vec![new_message(0, 100)])
        .await
        .unwrap();
    consume_batch(&new_sink, vec![new_message(3, 103)])
        .await
        .unwrap();
    new_sink.close().await.unwrap();

    let reopened = open_sink(&fixture).await;
    consume_batch(&reopened, vec![new_message(0, 100), new_message(1, 101)])
        .await
        .unwrap();
    let rows = event_ids(&fixture.rows().await.unwrap());
    assert!(rows.contains(&101), "{rows:?}");
    assert_eq!(rows, [0, 1, 2, 100, 101, 103]);
}

#[tokio::test]
async fn given_a_blocked_manifest_path_when_committing_should_retry_an_unconfirmed_append() {
    let fixture = PaimonFixture::new(&[]).await.unwrap();
    let sink = open_sink(&fixture).await;
    let snapshots = fixture.table().await.unwrap().snapshot_manager();
    let blocked = snapshots.manifest_dir();
    tokio::fs::write(&blocked, b"blocked").await.unwrap();
    let error = consume_one(&sink, 1).await.unwrap_err();
    assert!(matches!(error, Error::CatalogCommitError(_)), "{error:?}");
    assert!(!error.is_permanent());
    assert_eq!(snapshots.get_latest_snapshot_id().await.unwrap(), None);

    tokio::fs::remove_file(blocked).await.unwrap();
    consume_one(&sink, 1).await.unwrap();
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1]);
}

#[tokio::test]
async fn given_a_blocked_data_path_when_consuming_should_allow_retry_after_recovery() {
    let fixture = PaimonFixture::new(&[
        ("file.compression", "GZ"),
        ("data-file.path-directory", "data"),
    ])
    .await
    .unwrap();
    let table = fixture.table().await.unwrap();
    let sink = open_sink(&fixture).await;

    let blocked = Path::new(table.location()).join("data");
    tokio::fs::write(&blocked, b"blocked").await.unwrap();
    let error = consume_one(&sink, 1).await.unwrap_err();
    assert!(matches!(error, Error::WriteFailure(_)), "{error:?}");
    assert!(!error.is_permanent());
    assert_eq!(
        table
            .snapshot_manager()
            .get_latest_snapshot_id()
            .await
            .unwrap(),
        None
    );

    tokio::fs::remove_file(blocked).await.unwrap();
    consume_one(&sink, 1).await.unwrap();
    assert_eq!(event_ids(&fixture.rows().await.unwrap()), [1]);
}

async fn assert_multi_topic_delivery(
    harness: &TestHarness,
    fixture: &PaimonFixture,
    topics: &[&str],
) {
    let runtime = harness
        .connectors_runtime()
        .expect("runtime should be available");
    let expected = topics.len() as u64 * u64::from(PARTITIONS) * u64::from(ROWS_PER_PARTITION);
    // At most once, offsets can reach the end before the last commit finishes.
    let http = Client::new();
    let url = format!("{}/stats", runtime.http_url());
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let stats: ConnectorRuntimeStats = http
            .get(&url)
            .send()
            .await
            .expect("runtime API should respond")
            .error_for_status()
            .expect("runtime API should return success")
            .json()
            .await
            .expect("runtime response should decode");
        let sink = stats
            .connectors
            .iter()
            .find(|sink| sink.key == "paimon")
            .expect("stats should include the Paimon sink");
        assert_eq!(sink.errors, 0, "{sink:?}");
        if sink.messages_processed == Some(expected) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "expected {expected} processed rows, got {sink:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
    let client = harness
        .root_client()
        .await
        .expect("root client should connect");
    for &name in topics {
        let topic = name.try_into().expect("valid topic name");
        for partition in 0..PARTITIONS {
            wait_for_partition_offset(
                &client,
                &topic,
                partition,
                u64::from(ROWS_PER_PARTITION - 1),
            )
            .await;
        }
    }
    let (stdout, stderr) = runtime.collect_logs();
    for error in [
        "Catalog commit error",
        "commit conflicts",
        "automatic maintenance failed",
    ] {
        assert!(
            !stdout.contains(error) && !stderr.contains(error),
            "runtime reported {error}"
        );
    }
    assert_committed_rows(fixture, expected).await;
}

async fn assert_committed_rows(fixture: &PaimonFixture, expected: u64) {
    let rows = fixture
        .rows()
        .await
        .expect("committed rows should be readable");
    let last_id = i32::try_from(expected).expect("event IDs fit in the test table");
    assert_eq!(event_ids(&rows), (1..=last_id).collect::<Vec<_>>());
    assert_eq!(
        i64::try_from(
            fixture
                .parquet_files()
                .await
                .expect("Parquet files should be listed")
                .len()
        )
        .expect("file count fits in i64"),
        fixture
            .referenced_data_files()
            .await
            .expect("snapshot references should be readable"),
        "unreferenced Parquet files after compaction"
    );
}

async fn assert_index_published(fixture: &PaimonFixture) {
    let table = fixture.table().await.expect("test table should exist");
    let snapshot = table
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .expect("snapshot should be readable")
        .expect("commit should publish a snapshot");
    assert!(snapshot.index_manifest().is_some());
}

async fn assert_invalid_table_options(fixture: &PaimonFixture, expected: &str) {
    let error = open_error(fixture).await;
    assert!(
        matches!(&error, Error::InvalidConfigValue(reason) if reason.contains(expected)),
        "{error:?}"
    );
}

async fn open_error(fixture: &PaimonFixture) -> Error {
    let table = fixture.table().await.expect("test table should exist");
    let files = fixture.files().await.expect("table files should be listed");
    let mut sink = PaimonSink::new(1, fixture.sink_config());
    let error = sink
        .open()
        .await
        .expect_err("invalid options must fail on open");
    assert_eq!(
        fixture.files().await.expect("table files should be listed"),
        files
    );
    assert!(error.is_permanent());
    assert!(matches!(
        consume_one(&sink, 1).await,
        Err(Error::InvalidState)
    ));
    assert_eq!(
        fixture
            .parquet_files()
            .await
            .expect("Parquet files should be listed"),
        Vec::<String>::new()
    );
    assert_eq!(
        table
            .snapshot_manager()
            .get_latest_snapshot_id()
            .await
            .expect("snapshot ID should be readable"),
        None
    );
    error
}

#[derive(Default)]
struct ReplayLogs {
    scans: AtomicUsize,
    skips: AtomicUsize,
    history_warnings: AtomicUsize,
}

impl Subscriber for ReplayLogs {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event() && metadata.target().starts_with("iggy_connector_paimon_sink")
    }

    fn event(&self, event: &Event<'_>) {
        event.record(&mut |field: &Field, value: &dyn std::fmt::Debug| {
            if field.name() == "message" {
                let message = format!("{value:?}");
                if message.starts_with("Loading snapshot history") {
                    self.scans.fetch_add(1, Ordering::Relaxed);
                } else if message.starts_with("Skipping ") {
                    self.skips.fetch_add(1, Ordering::Relaxed);
                } else if message.contains("has a new history")
                    || message.contains("carries no message that proves")
                {
                    self.history_warnings.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

async fn truncate(table: &Table) {
    table
        .new_write_builder()
        .try_new_commit()
        .expect("create truncate commit")
        .truncate_table()
        .await
        .expect("truncate table");
}

async fn append_without_rows(table: &Table, properties: &HashMap<String, String>) {
    // An empty commit has the same delivery evidence as an index-only APPEND.
    let commit = table
        .new_write_builder()
        .try_new_commit()
        .expect("create empty commit")
        .with_ignore_empty_commit(false)
        .with_snapshot_properties(properties.clone());
    Box::pin(commit.commit(Vec::new()))
        .await
        .expect("publish empty append");
    let latest = table
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .expect("read latest snapshot")
        .expect("empty append should publish a snapshot");
    assert_eq!(latest.commit_kind(), &CommitKind::APPEND);
    assert_eq!(latest.delta_record_count(), Some(0));
    if !properties.is_empty() {
        assert_eq!(latest.properties(), Some(properties));
    }
}

async fn consume_partition(sink: &PaimonSink, partition_id: u32) -> Result<(), Error> {
    sink.consume(
        &TopicMetadata {
            stream: "stream".into(),
            topic: "topic".into(),
        },
        MessagesMetadata {
            partition_id,
            current_offset: 0,
            schema: Schema::Json,
        },
        vec![consumed_message(
            0,
            Payload::Json(simd_json::json!({"event_id": partition_id})),
        )],
    )
    .await
}

async fn open_sink(fixture: &PaimonFixture) -> PaimonSink {
    open_config(fixture.sink_config()).await
}

async fn open_config(config: PaimonSinkConfig) -> PaimonSink {
    let mut sink = PaimonSink::new(1, config);
    sink.open().await.expect("test sink should open");
    sink.enable_at_least_once()
        .expect("test sink should enable at_least_once");
    sink
}

async fn consume_one(sink: &PaimonSink, event_id: u64) -> Result<(), Error> {
    consume_row(sink, event_id, simd_json::json!({"event_id": event_id})).await
}

async fn consume_row(
    sink: &PaimonSink,
    event_id: u64,
    row: simd_json::OwnedValue,
) -> Result<(), Error> {
    consume_batch(
        sink,
        vec![consumed_message(event_id - 1, Payload::Json(row))],
    )
    .await
}

fn consumed_message(offset: u64, payload: Payload) -> ConsumedMessage {
    ConsumedMessage {
        id: u128::from(offset) + 1,
        offset,
        checksum: 0,
        timestamp: 0,
        origin_timestamp: 0,
        headers: None,
        payload,
    }
}

async fn consume_batch(sink: &PaimonSink, messages: Vec<ConsumedMessage>) -> Result<(), Error> {
    sink.consume(
        &TopicMetadata {
            stream: "stream".into(),
            topic: "topic".into(),
        },
        MessagesMetadata {
            partition_id: PARTITION_ID,
            current_offset: messages.last().expect("nonempty test batch").offset,
            schema: Schema::Json,
        },
        messages,
    )
    .await
}

async fn seed_two_partitions(client: &IggyClient) -> Result<(), seeds::SeedError> {
    seed_paimon_group(client).await?;
    client
        .create_partitions(&stream_id(), &topic_id(), 1)
        .await?;
    Ok(())
}

async fn seed_paimon_group(client: &IggyClient) -> Result<(), seeds::SeedError> {
    seeds::connector_stream(client).await?;
    client
        .create_consumer_group(&stream_id(), &topic_id(), CONSUMER_GROUP)
        .await?;
    Ok(())
}

async fn send(client: &IggyClient, rows: &[(i32, Option<&str>)]) {
    let payloads = rows.iter().map(|(id, label)| {
        (
            u128::try_from(*id).expect("message ID must be nonnegative"),
            Bytes::from(json!({"event_id": id, "label": label}).to_string()),
        )
    });
    send_payloads(client, payloads).await;
}

async fn send_payloads(client: &IggyClient, payloads: impl IntoIterator<Item = (u128, Bytes)>) {
    let mut messages = payloads
        .into_iter()
        .map(|(id, payload)| {
            IggyMessage::builder()
                .id(id)
                .payload(payload)
                .build()
                .expect("message should build")
        })
        .collect::<Vec<_>>();
    client
        .send_messages(
            &stream_id(),
            &topic_id(),
            &Partitioning::partition_id(PARTITION_ID),
            &mut messages,
        )
        .await
        .expect("messages should be sent");
}

async fn wait_for_delivery_error(harness: &TestHarness, reason: &str) {
    wait_for_runtime_log(harness, reason).await;
    let url = harness
        .connectors_runtime()
        .expect("runtime should be available")
        .http_url();
    let http = Client::new();
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let sinks: Vec<SinkInfoResponse> = http
            .get(format!("{url}/sinks"))
            .send()
            .await
            .expect("runtime API should respond")
            .error_for_status()
            .expect("runtime API should return success")
            .json()
            .await
            .expect("runtime response should decode");
        if sinks
            .iter()
            .any(|sink| sink.key == "paimon" && sink.status == ConnectorStatus::Error)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "expected Paimon delivery to stop"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn restart_sink(harness: &TestHarness) {
    let url = harness
        .connectors_runtime()
        .expect("runtime should be available")
        .http_url();
    let response = Client::new()
        .post(format!("{url}/sinks/paimon/restart"))
        .send()
        .await
        .expect("runtime should accept the restart request");
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
}

async fn wait_for_runtime_log(harness: &TestHarness, reason: &str) {
    wait_for_runtime_log_with_timeout(harness, reason, 1, TIMEOUT).await;
}

async fn wait_for_runtime_log_count(harness: &TestHarness, reason: &str, count: usize) {
    wait_for_runtime_log_with_timeout(harness, reason, count, TIMEOUT).await;
}

async fn wait_for_runtime_log_with_timeout(
    harness: &TestHarness,
    reason: &str,
    count: usize,
    timeout: Duration,
) {
    let runtime = harness
        .connectors_runtime()
        .expect("runtime should be available");
    let deadline = Instant::now() + timeout;
    loop {
        let (stdout, stderr) = runtime.collect_logs();
        let found = stdout.matches(reason).count() + stderr.matches(reason).count();
        if found >= count {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "expected at least {count} runtime logs containing {reason:?}, found {found}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn wait_for_rows(fixture: &PaimonFixture, count: usize, timeout: Duration) -> Vec<Row> {
    let deadline = Instant::now() + timeout;
    loop {
        let rows = fixture
            .rows()
            .await
            .expect("the Paimon table should be readable");
        if rows.len() >= count {
            return rows;
        }
        assert!(
            Instant::now() < deadline,
            "expected {count} Paimon rows, read {rows:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn wait_for_offset(client: &IggyClient, expected: u64) {
    wait_for_partition_offset(client, &topic_id(), PARTITION_ID, expected).await;
}

async fn wait_for_partition_offset(
    client: &IggyClient,
    topic: &Identifier,
    partition: u32,
    expected: u64,
) {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let offset = partition_offset(client, topic, partition).await;
        if offset == Some(expected) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "expected stored offset {expected} for {topic}/{partition}, found {offset:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn stored_offset(client: &IggyClient) -> Option<u64> {
    partition_offset(client, &topic_id(), PARTITION_ID).await
}

async fn partition_offset(client: &IggyClient, topic: &Identifier, partition: u32) -> Option<u64> {
    let group = CONSUMER_GROUP
        .try_into()
        .expect("valid consumer group name");
    client
        .get_consumer_offset(
            &Consumer::group(group),
            &stream_id(),
            topic,
            Some(partition),
        )
        .await
        .expect("the consumer offset should be queryable")
        .map(|offset| offset.stored_offset)
}

fn stream_id() -> Identifier {
    seeds::names::STREAM.try_into().expect("valid stream name")
}

fn topic_id() -> Identifier {
    seeds::names::TOPIC.try_into().expect("valid topic name")
}

fn event_ids(rows: &[Row]) -> Vec<i32> {
    rows.iter().map(|(id, _)| *id).collect()
}
