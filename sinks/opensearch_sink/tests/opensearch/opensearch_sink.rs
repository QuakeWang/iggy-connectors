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

use crate::fixtures::{
    OpenSearchAliasSinkFixture, OpenSearchIdFieldSinkFixture, OpenSearchOps, OpenSearchSinkFixture,
    poll_until, probe_reason,
};
use base64::{Engine as _, engine::general_purpose};
use bytes::Bytes;
use iggy::prelude::{IggyMessage, Partitioning};
use iggy_common::{HeaderKey, HeaderValue, Identifier, MessageClient};
use integration::harness::seeds;
use integration::iggy_harness;
use std::collections::BTreeMap;

// Covers the natural-key path: `send_messages` always assigns fresh offsets,
// so generated-ID replay idempotency is unit-tested instead.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_json_messages_when_sink_consumes_should_index_documents_and_upsert_by_natural_key(
    harness: &TestHarness,
    fixture: OpenSearchSinkFixture,
) {
    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let send = |payload: serde_json::Value, message_id: u128| {
        let stream_id = stream_id.clone();
        let topic_id = topic_id.clone();
        let client = &client;
        async move {
            let mut messages = vec![
                IggyMessage::builder()
                    .id(message_id)
                    .payload(Bytes::from(
                        serde_json::to_vec(&payload).expect("serialize"),
                    ))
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
        }
    };

    send(
        serde_json::json!({
            "order_id": "A-1",
            "name": "first",
            "nested": { "deep": { "value": 1 } },
            "tags": ["rust", "iggy"],
        }),
        1,
    )
    .await;
    send(
        serde_json::json!({ "order_id": "A-2", "name": "second" }),
        2,
    )
    .await;

    let count_after_first = fixture
        .wait_for_document_count(2)
        .await
        .expect("wait for documents after first send");
    assert_eq!(count_after_first, 2);

    let documents = fixture
        .search_all(fixture.index())
        .await
        .expect("search index");
    let hits = documents["hits"]["hits"]
        .as_array()
        .expect("hits array")
        .clone();
    let first_hit = hits
        .iter()
        .find(|hit| hit["_source"]["order_id"] == "A-1")
        .expect("order A-1 indexed");
    assert_eq!(first_hit["_source"]["name"], "first");
    assert_eq!(first_hit["_source"]["nested"]["deep"]["value"], 1);
    assert_eq!(
        first_hit["_source"]["tags"],
        serde_json::json!(["rust", "iggy"])
    );
    assert_eq!(first_hit["_id"], "A-1");
    assert!(
        hits.iter()
            .all(|hit| hit["_source"]["iggy_stream"] == seeds::names::STREAM)
    );

    // Resend order A-1 at a new offset: the natural key must upsert even when
    // the offset differs.
    send(
        serde_json::json!({ "order_id": "A-1", "name": "first-updated" }),
        3,
    )
    .await;

    // Poll on the actual updated content rather than a fixed sleep.
    // `refresh=wait_for` blocks the sink's bulk response until the *next*
    // scheduled OpenSearch refresh, not an immediate one, so the connector's
    // own indexing latency for this batch can approach a full refresh
    // interval (~1s default) even though the config is applied correctly.
    // The document count alone cannot detect this: an upsert leaves the
    // count at 2 whether or not the new content has landed yet, so only a
    // content-based poll can distinguish "still stale" from "failed to
    // upsert".
    let updated_first_hit = wait_for_updated_name(&fixture, "first-updated").await;
    assert_eq!(updated_first_hit["_source"]["order_id"], "A-1");

    let count_after_update = fixture
        .count_documents(fixture.index())
        .await
        .expect("count after natural-key update");
    assert_eq!(
        count_after_update, 2,
        "resending the same order_id at a new offset must upsert, not duplicate"
    );

    // A message carrying both a string and a raw binary header, proving
    // iggy_headers is indexed against a live server. The conversion
    // itself is unit-tested in isolation, and only a real send_messages round
    // trip proves the wire-decoded headers survive all the way into the
    // indexed document.
    let string_header_key = HeaderKey::try_from("x-correlation-id").expect("header key");
    let string_header_value = HeaderValue::try_from("abc-123").expect("header value");
    let raw_header_key = HeaderKey::try_from("x-raw").expect("header key");
    let raw_header_value = HeaderValue::try_from([1u8, 2, 3].as_slice()).expect("header value");
    let user_headers = BTreeMap::from([
        (string_header_key, string_header_value),
        (raw_header_key, raw_header_value),
    ]);

    let mut messages_with_headers = vec![
        IggyMessage::builder()
            .id(4)
            .payload(Bytes::from(
                serde_json::to_vec(&serde_json::json!({ "order_id": "A-3", "name": "third" }))
                    .expect("serialize"),
            ))
            .user_headers(user_headers)
            .build()
            .expect("build message"),
    ];
    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut messages_with_headers,
        )
        .await
        .expect("send message with headers");

    let count_after_headers = fixture
        .wait_for_document_count(3)
        .await
        .expect("wait for documents after header send");
    assert_eq!(count_after_headers, 3);

    let documents = fixture
        .search_all(fixture.index())
        .await
        .expect("search index");
    let header_hit = documents["hits"]["hits"]
        .as_array()
        .expect("hits array")
        .iter()
        .find(|hit| hit["_source"]["order_id"] == "A-3")
        .expect("order A-3 indexed")
        .clone();
    // Both header kinds share the {data, data_encoding} shape. Asserted against
    // a live server because a divergent shape per kind is only rejected once
    // OpenSearch has pinned the dynamic mapping for iggy_headers.<key>.
    let headers = &header_hit["_source"]["iggy_headers"];
    assert_eq!(headers["x-correlation-id"]["data"], "abc-123");
    assert_eq!(headers["x-correlation-id"]["data_encoding"], "utf8");
    assert_eq!(
        headers["x-raw"]["data"],
        general_purpose::STANDARD.encode([1u8, 2, 3])
    );
    assert_eq!(headers["x-raw"]["data_encoding"], "base64");

    // Payload::Raw coverage: stream 1 subscribes to TOPIC_2 under the `raw`
    // schema, proving `PayloadDocument::from_raw` against a live server
    // instead of only the hand-built bytes the unit tests use.
    let topic_2_id: Identifier = seeds::names::TOPIC_2.try_into().unwrap();

    // Raw bytes that happen to parse as JSON: the natural-key document ID
    // must still resolve from `order_id` even though the message arrived
    // through the raw decoder.
    let mut raw_json_message = vec![
        IggyMessage::builder()
            .id(5)
            .payload(Bytes::from(
                serde_json::to_vec(&serde_json::json!({
                    "order_id": "R-1",
                    "name": "raw-json-object",
                }))
                .expect("serialize"),
            ))
            .build()
            .expect("build message"),
    ];
    client
        .send_messages(
            &stream_id,
            &topic_2_id,
            &Partitioning::partition_id(0),
            &mut raw_json_message,
        )
        .await
        .expect("send raw JSON message");

    // Raw bytes that are not valid JSON: the JSON parse fails, falling back
    // to base64-encoding the bytes verbatim. This message has no `order_id`
    // field, so it also exercises the generated-document-ID fallback.
    let non_json_bytes: Vec<u8> = vec![0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0xFF];
    let mut raw_binary_message = vec![
        IggyMessage::builder()
            .id(6)
            .payload(Bytes::from(non_json_bytes.clone()))
            .build()
            .expect("build message"),
    ];
    client
        .send_messages(
            &stream_id,
            &topic_2_id,
            &Partitioning::partition_id(0),
            &mut raw_binary_message,
        )
        .await
        .expect("send raw binary message");

    let count_after_raw = fixture
        .wait_for_document_count(5)
        .await
        .expect("wait for documents after raw sends");
    assert_eq!(count_after_raw, 5);

    let documents = fixture
        .search_all(fixture.index())
        .await
        .expect("search index");
    let hits = documents["hits"]["hits"]
        .as_array()
        .expect("hits array")
        .clone();

    let raw_json_hit = hits
        .iter()
        .find(|hit| hit["_source"]["order_id"] == "R-1")
        .expect("raw JSON document indexed");
    assert_eq!(raw_json_hit["_source"]["name"], "raw-json-object");
    assert_eq!(
        raw_json_hit["_id"], "R-1",
        "raw bytes that parse as JSON must still resolve the natural key"
    );

    let raw_binary_hit = hits
        .iter()
        .find(|hit| {
            hit["_source"]["data_type"] == "raw" && hit["_source"]["data_encoding"] == "base64"
        })
        .expect("raw binary document indexed via base64 fallback");
    assert_eq!(
        raw_binary_hit["_source"]["data"],
        general_purpose::STANDARD.encode(&non_json_bytes)
    );
    // OpenSearch generates an `_id` for a document sent without one, so only
    // the `iggy_` prefix shows the ID came from the sink.
    assert!(
        raw_binary_hit["_id"]
            .as_str()
            .is_some_and(|id| id.starts_with("iggy_")),
        "fallback document must get the sink's generated ID: {}",
        raw_binary_hit["_id"]
    );

    // `serde_json` can read an object keyed by its private number token as a
    // number, and would then take 42 or 43 as the `_id`. The key is escaped
    // in the second payload. The third spreads over several lines, which
    // must not split its line of the `_bulk` body, and repeats a nested key,
    // which OpenSearch rejects unless the sink keeps one copy. The fourth
    // holds half of a surrogate pair. OpenSearch would store it and return
    // it in search results, which `search_all` below could then not parse,
    // so the sink indexes that payload as base64.
    let mut token_messages: Vec<IggyMessage> = [
        r#"{"order_id":{"$serde_json::private::Number":"42"},"name":"token-id"}"#,
        r#"{"order_id":{"\u0024serde_json::private::Number":"43"},"name":"escaped-token-id"}"#,
        "{\n  \"order_id\": \"R-2\",\r\n  \"amount\": {\n    \"$serde_json::private::Number\": \"42\"\n  },\n  \"repeated\": {\"x\": 1, \"x\": 2}\n}\n",
        r#"{"order_id":"R-3","note":"\ud800x"}"#,
    ]
    .into_iter()
    .zip(7u128..)
    .map(|(body, message_id)| {
        IggyMessage::builder()
            .id(message_id)
            .payload(Bytes::from_static(body.as_bytes()))
            .build()
            .expect("build message")
    })
    .collect();
    client
        .send_messages(
            &stream_id,
            &topic_2_id,
            &Partitioning::partition_id(0),
            &mut token_messages,
        )
        .await
        .expect("send raw token messages");

    let count_after_tokens = fixture
        .wait_for_document_count(7)
        .await
        .expect("wait for the documents after the token sends");
    assert_eq!(
        count_after_tokens, 7,
        "an object is not a document ID, so only order R-2 and the base64 document are indexed"
    );

    let documents = fixture
        .search_all(fixture.index())
        .await
        .expect("search index");
    let ids: Vec<&str> = documents["hits"]["hits"]
        .as_array()
        .expect("hits array")
        .iter()
        .filter_map(|hit| hit["_id"].as_str())
        .collect();
    assert!(ids.contains(&"R-2") && !ids.contains(&"R-3"), "{ids:?}");
    let base64_documents = documents["hits"]["hits"]
        .as_array()
        .expect("hits array")
        .iter()
        .filter(|hit| hit["_source"]["data_encoding"] == "base64")
        .count();
    assert_eq!(
        base64_documents, 2,
        "the binary payload and the lone surrogate payload are indexed as base64"
    );
    assert!(!ids.contains(&"42") && !ids.contains(&"43"), "{ids:?}");

    // Read as text: parsing the response could itself turn the object into
    // a number.
    let source_url = format!(
        "{}/{}/_source/R-2",
        fixture.container().base_url,
        fixture.index()
    );
    let source = fixture
        .http_client()
        .get(&source_url)
        .send()
        .await
        .expect("get the source of order R-2")
        .text()
        .await
        .expect("read the source of order R-2");
    assert!(
        source.contains("$serde_json::private::Number"),
        "the amount must stay an object: {source}"
    );
    assert!(
        source.contains(r#""x":2"#) && !source.contains(r#""x":1"#),
        "the repeated key must keep its last value: {source}"
    );
}

async fn wait_for_updated_name(
    fixture: &OpenSearchSinkFixture,
    expected_name: &str,
) -> serde_json::Value {
    poll_until(|| async move {
        let documents = fixture
            .search_all(fixture.index())
            .await
            .map_err(probe_reason)?;
        let hit = documents["hits"]["hits"]
            .as_array()
            .and_then(|hits| hits.iter().find(|hit| hit["_source"]["order_id"] == "A-1"))
            .ok_or_else(|| "it is not indexed".to_string())?;
        if hit["_source"]["name"] == expected_name {
            Ok(hit.clone())
        } else {
            Err(format!("its name is {}", hit["_source"]["name"]))
        }
    })
    .await
    .unwrap_or_else(|reason| panic!("order A-1 did not show name={expected_name:?} {reason}"))
}

// Dynamic date detection would map the first date-like header value as `date`
// and reject every later ordinary string under the same key. The sink's index
// template pins `iggy_headers.*.data` to keyword so both are indexed.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_date_like_header_value_when_later_value_is_text_should_index_both(
    harness: &TestHarness,
    fixture: OpenSearchSinkFixture,
) {
    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let header_key = HeaderKey::try_from("x-observed-at").expect("header key");

    for (message_id, order_id, header_value) in
        [(1u128, "H-1", "2024-01-01"), (2, "H-2", "not a date")]
    {
        let mut messages = vec![
            IggyMessage::builder()
                .id(message_id)
                .payload(Bytes::from(
                    serde_json::to_vec(&serde_json::json!({ "order_id": order_id }))
                        .expect("serialize"),
                ))
                .user_headers(BTreeMap::from([(
                    header_key.clone(),
                    HeaderValue::try_from(header_value).expect("header value"),
                )]))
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
            .expect("send message with header");

        // Sent one at a time so the first value has already pinned the mapping
        // by the time the second arrives.
        fixture
            .wait_for_document_count(u64::try_from(message_id).expect("a small message ID"))
            .await
            .expect("both header values should be indexed");
    }

    let documents = fixture
        .search_all(fixture.index())
        .await
        .expect("search index");
    let observed: Vec<&str> = documents["hits"]["hits"]
        .as_array()
        .expect("hits array")
        .iter()
        .filter_map(|hit| hit["_source"]["iggy_headers"]["x-observed-at"]["data"].as_str())
        .collect();
    assert_eq!(observed.len(), 2);
    assert!(observed.contains(&"2024-01-01"));
    assert!(observed.contains(&"not a date"));
}

// OpenSearch reads the payload key `iggy_headers.trace` as a path into
// `iggy_headers`, so it would map the `trace` header's field as a number and
// reject the next document, whose real `trace` header is an object there.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_dotted_iggy_headers_payload_key_when_later_message_has_that_header_should_index_both(
    harness: &TestHarness,
    fixture: OpenSearchSinkFixture,
) {
    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let spoofed = IggyMessage::builder()
        .id(1)
        .payload(Bytes::from(
            serde_json::to_vec(&serde_json::json!({ "order_id": "D-1", "iggy_headers.trace": 1 }))
                .expect("serialize"),
        ))
        .build()
        .expect("build message");
    let with_header = IggyMessage::builder()
        .id(2)
        .payload(Bytes::from(
            serde_json::to_vec(&serde_json::json!({ "order_id": "D-2" })).expect("serialize"),
        ))
        .user_headers(BTreeMap::from([(
            HeaderKey::try_from("trace").expect("header key"),
            HeaderValue::try_from("abc").expect("header value"),
        )]))
        .build()
        .expect("build message");

    for (count, sent) in [(1, spoofed), (2, with_header)] {
        let mut messages = vec![sent];
        client
            .send_messages(
                &stream_id,
                &topic_id,
                &Partitioning::partition_id(0),
                &mut messages,
            )
            .await
            .expect("send message");

        // Sent one at a time so the first document has already set the mapping
        // by the time the second arrives.
        fixture
            .wait_for_document_count(count)
            .await
            .expect("every document sent so far should be indexed");
    }

    let documents = fixture
        .search_all(fixture.index())
        .await
        .expect("search index");
    let hits = documents["hits"]["hits"].as_array().expect("hits array");
    let source_of = |order_id: &str| {
        hits.iter()
            .map(|hit| &hit["_source"])
            .find(|source| source["order_id"] == order_id)
            .unwrap_or_else(|| panic!("no document for {order_id}"))
    };
    assert!(source_of("D-1").get("iggy_headers.trace").is_none());
    assert!(source_of("D-1").get("iggy_headers").is_none());
    assert_eq!(source_of("D-2")["iggy_headers"]["trace"]["data"], "abc");
}

// A stream or topic named like a date would map `iggy_stream` or `iggy_topic`
// as `date` on its first document, and every later document from an ordinary
// name would be rejected. The harness's names are fixed, so the date-like
// document is written straight into the index the sink created, before the
// sink indexes anything.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_date_like_stream_and_topic_names_when_later_names_are_text_should_index_both(
    harness: &TestHarness,
    fixture: OpenSearchSinkFixture,
) {
    let date_like_name = "2026-12-11";
    fixture
        .wait_for_index()
        .await
        .expect("the sink should create its index");
    fixture
        .index_document(
            "D-1",
            &serde_json::json!({
                "order_id": "D-1",
                "iggy_stream": date_like_name,
                "iggy_topic": date_like_name
            }),
        )
        .await
        .expect("a date-like stream and topic name should be indexed");

    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();
    let mut messages = vec![
        IggyMessage::builder()
            .id(1)
            .payload(Bytes::from(
                serde_json::to_vec(&serde_json::json!({ "order_id": "D-2" })).expect("serialize"),
            ))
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
        .expect("the sink's document should be indexed after a date-like name");

    let documents = fixture
        .search_all(fixture.index())
        .await
        .expect("search index");
    let names: Vec<(&str, &str)> = documents["hits"]["hits"]
        .as_array()
        .expect("hits array")
        .iter()
        .filter_map(|hit| {
            Some((
                hit["_source"]["iggy_stream"].as_str()?,
                hit["_source"]["iggy_topic"].as_str()?,
            ))
        })
        .collect();
    assert_eq!(names.len(), 2);
    assert!(names.contains(&(date_like_name, date_like_name)));
    assert!(names.contains(&(seeds::names::STREAM, seeds::names::TOPIC)));
}

// Keys that stringify alike get distinct names, `1` and `~int32:1`, and the
// live server has to accept both for both headers to survive.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_keys_that_stringify_alike_when_sink_consumes_should_index_both(
    harness: &TestHarness,
    fixture: OpenSearchSinkFixture,
) {
    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let mut messages = vec![
        IggyMessage::builder()
            .id(1)
            .payload(Bytes::from(
                serde_json::to_vec(&serde_json::json!({ "order_id": "K-1" })).expect("serialize"),
            ))
            .user_headers(BTreeMap::from([
                (
                    HeaderKey::try_from("1").expect("string key"),
                    HeaderValue::try_from("from-string-key").expect("header value"),
                ),
                (
                    HeaderKey::from(1i32),
                    HeaderValue::try_from("from-integer-key").expect("header value"),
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
        .expect("send message with colliding header keys");

    fixture
        .wait_for_document_count(1)
        .await
        .expect("the document should be indexed");

    let documents = fixture
        .search_all(fixture.index())
        .await
        .expect("search index");
    let headers = &documents["hits"]["hits"][0]["_source"]["iggy_headers"];
    assert_eq!(headers["1"]["data"], "from-string-key");
    assert_eq!(headers["~int32:1"]["data"], "from-integer-key");
}

// OpenSearch rejects metadata fields such as `_id` in a document body. The
// sink leaves such a payload unchanged when `_id` is not the configured
// `document_id_field`, so that document fails on its own and the rest of the
// batch still indexes.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_payload_with_top_level_id_when_id_is_not_the_id_field_should_reject_only_that_document(
    harness: &TestHarness,
    fixture: OpenSearchSinkFixture,
) {
    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    // The rejected document goes first, so its bulk outcome is settled by the
    // time its sibling becomes searchable.
    let mut messages = [
        serde_json::json!({ "order_id": "M-1", "_id": "mongo-1" }),
        serde_json::json!({ "order_id": "M-2" }),
    ]
    .into_iter()
    .zip(1u128..)
    .map(|(payload, message_id)| {
        IggyMessage::builder()
            .id(message_id)
            .payload(Bytes::from(
                serde_json::to_vec(&payload).expect("serialize"),
            ))
            .build()
            .expect("build message")
    })
    .collect::<Vec<_>>();
    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await
        .expect("send messages");

    fixture
        .wait_for_document_count(1)
        .await
        .expect("the sibling document should be indexed");

    let documents = fixture
        .search_all(fixture.index())
        .await
        .expect("search index");
    let order_ids: Vec<&str> = documents["hits"]["hits"]
        .as_array()
        .expect("hits array")
        .iter()
        .filter_map(|hit| hit["_source"]["order_id"].as_str())
        .collect();
    assert_eq!(order_ids, ["M-2"]);
}

// MongoDB- or CDC-shaped payloads carry their own `_id`. With it configured as
// `document_id_field`, the value becomes the document `_id` and leaves the
// body, which OpenSearch would otherwise reject.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_id_as_document_id_field_when_sink_consumes_should_index_under_that_id(
    harness: &TestHarness,
    fixture: OpenSearchIdFieldSinkFixture,
) {
    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let mut messages = vec![
        IggyMessage::builder()
            .id(1)
            .payload(Bytes::from(
                serde_json::to_vec(&serde_json::json!({ "_id": "mongo-1", "name": "Alice" }))
                    .expect("serialize"),
            ))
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
        .wait_for_document_count(1)
        .await
        .expect("the document should be indexed");

    let documents = fixture
        .search_all(fixture.index())
        .await
        .expect("search index");
    let hit = &documents["hits"]["hits"][0];
    assert_eq!(hit["_id"], "mongo-1");
    assert_eq!(hit["_source"]["name"], "Alice");
    assert!(hit["_source"].get("_id").is_none());
}

// A rollover must take effect without a restart: the sink keeps writing to
// the alias name, so documents sent after it land in the new write index
// while earlier ones stay in the first.
#[iggy_harness(
    server(connectors_runtime(config_path = "tests/opensearch/sink.toml")),
    seed = seeds::connector_multi_topic_stream
)]
async fn given_alias_when_it_rolls_over_should_index_later_documents_into_new_write_index(
    harness: &TestHarness,
    fixture: OpenSearchAliasSinkFixture,
) {
    let client = harness.root_client().await.unwrap();
    let stream_id: Identifier = seeds::names::STREAM.try_into().unwrap();
    let topic_id: Identifier = seeds::names::TOPIC.try_into().unwrap();

    let send = |orders: &[(&str, u128)]| {
        let mut messages: Vec<IggyMessage> = orders
            .iter()
            .map(|&(order_id, message_id)| {
                IggyMessage::builder()
                    .id(message_id)
                    .payload(Bytes::from(
                        serde_json::to_vec(&serde_json::json!({ "order_id": order_id }))
                            .expect("serialize"),
                    ))
                    .build()
                    .expect("build message")
            })
            .collect();
        let client = &client;
        let stream_id = &stream_id;
        let topic_id = &topic_id;
        async move {
            client
                .send_messages(
                    stream_id,
                    topic_id,
                    &Partitioning::partition_id(0),
                    &mut messages,
                )
                .await
                .expect("send messages");
        }
    };

    send(&[("A-1", 1), ("A-2", 2)]).await;
    fixture
        .wait_for_document_count(2)
        .await
        .expect("wait for documents before the rollover");

    let new_write_index = fixture
        .rollover(fixture.index())
        .await
        .expect("roll over the alias");

    send(&[("A-3", 3)]).await;
    fixture
        .wait_for_document_count(3)
        .await
        .expect("wait for the document sent after the rollover");

    let documents = fixture
        .search_all(fixture.index())
        .await
        .expect("search through the alias");
    let hits = documents["hits"]["hits"].as_array().expect("hits array");
    assert_eq!(hits.len(), 3, "{hits:?}");
    for hit in hits {
        let expected_index = match hit["_id"].as_str() {
            Some("A-1" | "A-2") => fixture.backing_index(),
            Some("A-3") => new_write_index.as_str(),
            other => panic!("unexpected document {other:?}"),
        };
        assert_eq!(hit["_index"], expected_index, "{hit}");
    }
}
