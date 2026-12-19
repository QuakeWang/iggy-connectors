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

use crate::fixtures::{OpenSearchOps, OpenSearchSinkFixture};
use bytes::Bytes;
use iggy::prelude::{IggyMessage, Partitioning};
use iggy_common::{HeaderKey, HeaderValue, Identifier, MessageClient};
use integration::harness::seeds;
use integration::iggy_harness;
use std::collections::BTreeMap;

// With numeric detection, the first numeric-looking value of a field the sink
// writes as a string would map it as a number, and every later value outside
// that type would be rejected: a text header value, an ordinary topic name or
// a 128-bit message ID. The numeric-looking document is written straight into
// the index the sink created, before the sink indexes anything. A sink
// document can pass even without a template, such as a checksum that still
// fits in a `long`, so the mapping itself is checked too.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/numeric_detection.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_numeric_detection_when_numeric_looking_metadata_comes_first_should_index_later_text(
    harness: &TestHarness,
    fixture: OpenSearchSinkFixture,
) {
    fixture
        .wait_for_index()
        .await
        .expect("the sink should create its index");
    fixture
        .index_document(
            "N-1",
            &serde_json::json!({
                "order_id": "N-1",
                "probe_number": "7",
                "iggy_stream": "2026",
                "iggy_topic": "2026",
                "iggy_message_id": "1",
                "iggy_checksum": "1",
                "iggy_headers": {
                    "x-count": { "data": "123", "data_encoding": "utf8" },
                    "x-ratio": { "data": "1.5", "data_encoding": "utf8" }
                }
            }),
        )
        .await
        .expect("numeric-looking metadata should be indexed");

    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let mut messages = vec![
        IggyMessage::builder()
            .id(u128::MAX)
            .payload(Bytes::from(
                serde_json::to_vec(&serde_json::json!({ "order_id": "N-2" })).expect("serialize"),
            ))
            .user_headers(BTreeMap::from([
                (
                    HeaderKey::try_from("x-count").expect("header key"),
                    HeaderValue::try_from("not a number").expect("header value"),
                ),
                (
                    HeaderKey::try_from("x-ratio").expect("header key"),
                    HeaderValue::try_from("not a ratio").expect("header value"),
                ),
            ]))
            .build()
            .expect("build message"),
    ];
    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await
        .expect("send message");
    fixture
        .wait_for_document_count(2)
        .await
        .expect("the sink's document should be indexed after numeric-looking metadata");

    let documents = fixture
        .search_all(fixture.index())
        .await
        .expect("search index");
    let sources: Vec<&serde_json::Value> = documents["hits"]["hits"]
        .as_array()
        .expect("hits array")
        .iter()
        .map(|hit| &hit["_source"])
        .collect();
    let sink_document = sources
        .iter()
        .find(|source| source["order_id"] == "N-2")
        .expect("the sink's document");
    assert_eq!(sink_document["iggy_stream"], seeds::names::STREAM);
    assert_eq!(sink_document["iggy_topic"], seeds::names::TOPIC);
    assert_eq!(sink_document["iggy_message_id"], u128::MAX.to_string());
    assert!(sink_document["iggy_checksum"].is_string());
    let headers = &sink_document["iggy_headers"];
    assert_eq!(headers["x-count"]["data"], "not a number");
    assert_eq!(headers["x-ratio"]["data"], "not a ratio");

    let mappings = fixture
        .field_mappings()
        .await
        .expect("read the index mapping");
    assert_eq!(
        mappings["probe_number"]["type"], "long",
        "numeric detection must be on for this test to mean anything"
    );
    for field in [
        "iggy_stream",
        "iggy_topic",
        "iggy_message_id",
        "iggy_checksum",
    ] {
        assert_eq!(mappings[field]["type"], "text", "{field}");
        assert_eq!(
            mappings[field]["fields"]["keyword"]["type"], "keyword",
            "{field}"
        );
    }
    for header in ["x-count", "x-ratio"] {
        assert_eq!(
            mappings["iggy_headers"]["properties"][header]["properties"]["data"]["type"], "keyword",
            "{header}"
        );
    }
}
