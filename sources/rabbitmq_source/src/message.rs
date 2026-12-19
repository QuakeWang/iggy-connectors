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

use std::{
    collections::BTreeMap,
    io::{self, Write},
    sync::LazyLock,
};

use base64::{encoded_len, engine::general_purpose::STANDARD, write::EncoderWriter};

use iggy_common::{HeaderKey, HeaderValue, IGGY_MESSAGE_HEADER_SIZE};
use iggy_connector_sdk::{Error, ProducedMessage};
use lapin::{
    message::Delivery,
    types::{AMQPValue, FieldTable},
};
use serde::Serialize;
use serde_json::{Map, Value, json};
use tracing::warn;

static AMQP_EXCHANGE_HEADER_KEY: LazyLock<Option<HeaderKey>> =
    LazyLock::new(|| HeaderKey::try_from("amqp.exchange").ok());
static AMQP_ROUTING_KEY_HEADER_KEY: LazyLock<Option<HeaderKey>> =
    LazyLock::new(|| HeaderKey::try_from("amqp.routing_key").ok());
static AMQP_REDELIVERED_HEADER_KEY: LazyLock<Option<HeaderKey>> =
    LazyLock::new(|| HeaderKey::try_from("amqp.redelivered").ok());
static AMQP_MESSAGE_ID_HEADER_KEY: LazyLock<Option<HeaderKey>> =
    LazyLock::new(|| HeaderKey::try_from("amqp.message_id").ok());

// Each nested AMQP array or table adds two JSON containers to the envelope.
// Keep encoded headers well below simd-json's 1,024-container parser limit.
const MAX_HEADER_NESTING_DEPTH: usize = 400;

#[cfg(test)]
pub fn encode_delivery(delivery: &Delivery) -> Result<Vec<u8>, serde_json::Error> {
    encode_delivery_with_limit(delivery, usize::MAX)?.ok_or_else(|| {
        serde_json::Error::io(std::io::Error::other("metadata envelope size overflow"))
    })
}

fn encode_delivery_with_limit(
    delivery: &Delivery,
    max_payload_bytes: usize,
) -> Result<Option<Vec<u8>>, serde_json::Error> {
    let body_prefix = b"{\"body_base64\":\"";
    let Some(body_len) =
        encoded_len(delivery.data.len(), true).and_then(|len| len.checked_add(body_prefix.len()))
    else {
        return Ok(None);
    };
    let Some(metadata_limit) = max_payload_bytes.checked_sub(body_len) else {
        return Ok(None);
    };
    let mut metadata = MetadataWriter {
        bytes: Vec::new(),
        limit: metadata_limit,
    };
    match write_metadata(delivery, &mut metadata) {
        Ok(()) => {}
        Err(error) if error.io_error_kind() == Some(io::ErrorKind::FileTooLarge) => {
            return Ok(None);
        }
        Err(error) => return Err(error),
    }

    let mut output = Vec::with_capacity(body_len + metadata.bytes.len());
    output.extend_from_slice(body_prefix);
    write_base64(&mut output, &delivery.data).map_err(serde_json::Error::io)?;
    output.extend_from_slice(&metadata.bytes);
    Ok(Some(output))
}

fn write_metadata(delivery: &Delivery, mut writer: impl Write) -> Result<(), serde_json::Error> {
    let mut properties = Map::new();
    for (name, value) in [
        ("message_id", delivery.properties.message_id()),
        ("content_type", delivery.properties.content_type()),
        ("content_encoding", delivery.properties.content_encoding()),
        ("correlation_id", delivery.properties.correlation_id()),
        ("reply_to", delivery.properties.reply_to()),
        ("expiration", delivery.properties.expiration()),
        ("type", delivery.properties.kind()),
        ("user_id", delivery.properties.user_id()),
        ("app_id", delivery.properties.app_id()),
        ("cluster_id", delivery.properties.cluster_id()),
    ] {
        if let Some(value) = value {
            let _: Option<Value> =
                properties.insert(name.to_owned(), Value::String(value.as_str().to_owned()));
        }
    }
    for (name, value) in [
        ("delivery_mode", delivery.properties.delivery_mode()),
        ("priority", delivery.properties.priority()),
    ] {
        if let Some(value) = value {
            let _: Option<Value> = properties.insert(name.to_owned(), json!(value));
        }
    }
    if let Some(timestamp) = delivery.properties.timestamp() {
        let _: Option<Value> =
            properties.insert("timestamp".to_owned(), Value::String(timestamp.to_string()));
    }
    writer
        .write_all(b"\",\"delivery\":")
        .map_err(serde_json::Error::io)?;
    serde_json::to_writer(
        &mut writer,
        &json!({
            "exchange": delivery.exchange.as_str(),
            "routing_key": delivery.routing_key.as_str(),
            "redelivered": delivery.redelivered,
        }),
    )?;
    writer
        .write_all(b",\"headers\":")
        .map_err(serde_json::Error::io)?;
    if let Some(headers) = delivery.properties.headers() {
        write_header_table(&mut writer, headers, 0).map_err(serde_json::Error::io)?;
    } else {
        writer.write_all(b"{}").map_err(serde_json::Error::io)?;
    }
    writer
        .write_all(b",\"properties\":")
        .map_err(serde_json::Error::io)?;
    serde_json::to_writer(&mut writer, &properties)?;
    writer
        .write_all(b",\"version\":1}")
        .map_err(serde_json::Error::io)
}

struct MetadataWriter {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for MetadataWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let len = self.bytes.len();
        if bytes.len() > self.limit - len {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        let new_len = len + bytes.len();
        let capacity = self.bytes.capacity();
        if new_len > capacity {
            // Vec's default growth can request more space than the metadata budget.
            let new_capacity = capacity.saturating_mul(2).max(new_len).min(self.limit);
            self.bytes.reserve_exact(new_capacity - len);
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn header_key(key: &LazyLock<Option<HeaderKey>>) -> Result<&HeaderKey, Error> {
    key.as_ref()
        .ok_or_else(|| Error::Serialization("invalid AMQP header key constant".into()))
}

fn write_header_table(writer: &mut impl Write, table: &FieldTable, depth: usize) -> io::Result<()> {
    writer.write_all(b"{")?;
    for (index, (key, value)) in table.inner().iter().enumerate() {
        if index > 0 {
            writer.write_all(b",")?;
        }
        serde_json::to_writer(&mut *writer, key.as_str())?;
        writer.write_all(b":")?;
        write_header_value(writer, value, depth)?;
    }
    writer.write_all(b"}")
}

fn write_header_value(writer: &mut impl Write, value: &AMQPValue, depth: usize) -> io::Result<()> {
    match value {
        AMQPValue::Boolean(value) => write_typed_value(writer, "boolean", value),
        AMQPValue::ShortShortInt(value) => {
            write_typed_value(writer, "short_short_int", &value.to_string())
        }
        AMQPValue::ShortShortUInt(value) => {
            write_typed_value(writer, "short_short_uint", &value.to_string())
        }
        AMQPValue::ShortInt(value) => write_typed_value(writer, "short_int", &value.to_string()),
        AMQPValue::ShortUInt(value) => write_typed_value(writer, "short_uint", &value.to_string()),
        AMQPValue::LongInt(value) => write_typed_value(writer, "long_int", &value.to_string()),
        AMQPValue::LongUInt(value) => write_typed_value(writer, "long_uint", &value.to_string()),
        AMQPValue::LongLongInt(value) => {
            write_typed_value(writer, "long_long_int", &value.to_string())
        }
        AMQPValue::Float(value) => {
            let text = if value.is_finite() {
                value.to_string()
            } else {
                format_float(f64::from(*value))
            };
            write_typed_value(writer, "float", &text)
        }
        AMQPValue::Double(value) => write_typed_value(writer, "double", &format_float(*value)),
        AMQPValue::DecimalValue(value) => write!(
            writer,
            r#"{{"type":"decimal_value","value":{{"scale":{},"value":"{}"}}}}"#,
            value.scale, value.value
        ),
        AMQPValue::ShortString(value) => write_typed_value(writer, "short_string", value.as_str()),
        AMQPValue::LongString(value) => match std::str::from_utf8(value.as_bytes()) {
            Ok(text) => write_typed_value(writer, "long_string", text),
            Err(_) => write_binary_header(writer, "long_string", value.as_bytes()),
        },
        AMQPValue::FieldArray(values) => {
            let next_depth = next_header_depth(depth)?;
            writer.write_all(br#"{"type":"field_array","value":["#)?;
            for (index, item) in values.as_slice().iter().enumerate() {
                if index > 0 {
                    writer.write_all(b",")?;
                }
                write_header_value(writer, item, next_depth)?;
            }
            writer.write_all(b"]}")
        }
        AMQPValue::Timestamp(value) => write_typed_value(writer, "timestamp", &value.to_string()),
        AMQPValue::FieldTable(value) => {
            let next_depth = next_header_depth(depth)?;
            writer.write_all(br#"{"type":"field_table","value":"#)?;
            write_header_table(writer, value, next_depth)?;
            writer.write_all(b"}")
        }
        AMQPValue::ByteArray(value) => write_binary_header(writer, "byte_array", value.as_slice()),
        AMQPValue::Void => write_typed_value(writer, "void", &()),
    }
}

fn write_typed_value(
    writer: &mut impl Write,
    kind: &str,
    value: &(impl Serialize + ?Sized),
) -> io::Result<()> {
    #[derive(Serialize)]
    struct TypedValue<'a, T: ?Sized> {
        #[serde(rename = "type")]
        kind: &'a str,
        value: &'a T,
    }

    serde_json::to_writer(writer, &TypedValue { kind, value }).map_err(io::Error::from)
}

fn write_binary_header(writer: &mut impl Write, kind: &str, bytes: &[u8]) -> io::Result<()> {
    writer.write_all(br#"{"type":"#)?;
    serde_json::to_writer(&mut *writer, kind)?;
    writer.write_all(br#","value_base64":""#)?;
    write_base64(writer, bytes)?;
    writer.write_all(br#""}"#)
}

fn write_base64(writer: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    let mut encoder = EncoderWriter::new(writer, &STANDARD);
    encoder.write_all(bytes)?;
    let _finished_writer = encoder.finish()?;
    Ok(())
}

fn next_header_depth(depth: usize) -> io::Result<usize> {
    if depth == MAX_HEADER_NESTING_DEPTH {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("AMQP header nesting exceeds {MAX_HEADER_NESTING_DEPTH} levels"),
        ));
    }
    Ok(depth + 1)
}

fn format_float(value: f64) -> String {
    if value.is_nan() {
        "NaN".to_owned()
    } else if value == f64::INFINITY {
        "Infinity".to_owned()
    } else if value == f64::NEG_INFINITY {
        "-Infinity".to_owned()
    } else {
        value.to_string()
    }
}

pub const MAX_PAYLOAD_BYTES: usize = iggy_common::MAX_PAYLOAD_SIZE as usize;
const MAX_METADATA_ENVELOPE_BYTES: usize = MAX_PAYLOAD_BYTES - IGGY_MESSAGE_HEADER_SIZE;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryRejection {
    EmptyRawBody,
    PayloadTooLarge,
    MetadataEnvelopeTooLarge,
}

impl DeliveryRejection {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::EmptyRawBody => "empty body in raw mode",
            Self::PayloadTooLarge => "payload exceeds 64,000,000 bytes",
            Self::MetadataEnvelopeTooLarge => {
                "metadata envelope and Iggy header exceed 64,000,000 bytes"
            }
        }
    }
}

pub enum DeliveryPreparation {
    Prepared(ProducedMessage),
    Rejected(DeliveryRejection),
}

pub fn prepare_delivery(
    delivery: &mut Delivery,
    include_metadata: bool,
    connector_id: u32,
) -> Result<DeliveryPreparation, Error> {
    let (payload, headers) = if include_metadata {
        let Some(payload) = encode_delivery_with_limit(delivery, MAX_METADATA_ENVELOPE_BYTES)
            .map_err(|error| Error::Serialization(error.to_string()))?
        else {
            return Ok(DeliveryPreparation::Rejected(
                DeliveryRejection::MetadataEnvelopeTooLarge,
            ));
        };
        (payload, None)
    } else {
        if let Some(reason) = unsupported_raw_body(delivery.data.len()) {
            return Ok(DeliveryPreparation::Rejected(reason));
        }
        let headers = raw_headers(delivery, connector_id)?;
        (std::mem::take(&mut delivery.data), Some(headers))
    };
    Ok(DeliveryPreparation::Prepared(ProducedMessage {
        id: None,
        checksum: None,
        timestamp: None,
        origin_timestamp: None,
        headers,
        payload,
    }))
}

const fn unsupported_raw_body(size: usize) -> Option<DeliveryRejection> {
    if size == 0 {
        Some(DeliveryRejection::EmptyRawBody)
    } else if size > MAX_PAYLOAD_BYTES {
        Some(DeliveryRejection::PayloadTooLarge)
    } else {
        None
    }
}

fn raw_headers(
    delivery: &Delivery,
    connector_id: u32,
) -> Result<BTreeMap<HeaderKey, HeaderValue>, Error> {
    let mut headers = BTreeMap::new();
    let exchange_key = header_key(&AMQP_EXCHANGE_HEADER_KEY)?;
    let routing_key = header_key(&AMQP_ROUTING_KEY_HEADER_KEY)?;
    for (key, value) in [
        (exchange_key, delivery.exchange.as_str()),
        (routing_key, delivery.routing_key.as_str()),
    ] {
        if !value.is_empty() {
            insert_string(&mut headers, key, value)?;
        }
    }
    let redelivered_key = header_key(&AMQP_REDELIVERED_HEADER_KEY)?;
    let _: Option<HeaderValue> = headers.insert(
        redelivered_key.clone(),
        HeaderValue::from(delivery.redelivered),
    );
    if let Some(value) = delivery.properties.message_id() {
        let name = "amqp.message_id";
        let value = value.as_str();
        if value.is_empty() || value.len() > 255 {
            warn!(
                connector_id,
                header = name,
                "RabbitMQ source omitted property {name} from Iggy headers"
            );
        } else {
            insert_string(
                &mut headers,
                header_key(&AMQP_MESSAGE_ID_HEADER_KEY)?,
                value,
            )?;
        }
    }
    Ok(headers)
}

fn insert_string(
    headers: &mut BTreeMap<HeaderKey, HeaderValue>,
    key: &HeaderKey,
    value: &str,
) -> Result<(), Error> {
    let header_value =
        HeaderValue::try_from(value).map_err(|error| Error::Serialization(error.to_string()))?;
    let _: Option<HeaderValue> = headers.insert(key.clone(), header_value);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        DeliveryPreparation, DeliveryRejection, MAX_PAYLOAD_BYTES, prepare_delivery,
        unsupported_raw_body,
    };
    use iggy_common::HeaderKey;
    use lapin::{BasicProperties, message::Delivery};

    #[test]
    fn given_raw_delivery_should_preserve_body_and_publisher_message_id() {
        let mut delivery =
            Delivery::mock(1, "exchange".into(), "route".into(), false, vec![0, 255]);
        delivery.properties = BasicProperties::default()
            .with_message_id("a4ed331e-91e8-4c25-9fb3-0b8e3e41a8a2".into())
            .with_content_type("application/json".into())
            .with_content_encoding("gzip".into())
            .with_correlation_id("correlation-1".into())
            .with_reply_to("reply-queue".into());
        let body_ptr = delivery.data.as_ptr();
        let DeliveryPreparation::Prepared(message) =
            prepare_delivery(&mut delivery, false, 1).expect("conversion must succeed")
        else {
            panic!("delivery must be supported");
        };
        assert_eq!(message.payload, vec![0, 255]);
        assert_eq!(message.payload.as_ptr(), body_ptr);
        assert_eq!(delivery.data, Vec::<u8>::new());
        assert!(message.id.is_none());
        let headers = message.headers.expect("raw headers must exist");
        let key = HeaderKey::try_from("amqp.exchange").expect("key must be valid");
        assert_eq!(
            headers
                .get(&key)
                .expect("exchange must exist")
                .as_str()
                .expect("value must be a string"),
            "exchange"
        );
        for required in ["amqp.routing_key", "amqp.redelivered"] {
            assert!(
                headers.contains_key(
                    &HeaderKey::try_from(required).expect("header key must be valid")
                ),
                "raw mode must include {required}"
            );
        }
        assert!(headers.contains_key(
            &HeaderKey::try_from("amqp.message_id").expect("header key must be valid")
        ));
        for omitted in [
            "amqp.content_type",
            "amqp.content_encoding",
            "amqp.correlation_id",
            "amqp.reply_to",
        ] {
            assert!(
                !headers
                    .contains_key(&HeaderKey::try_from(omitted).expect("header key must be valid")),
                "raw mode must omit {omitted}"
            );
        }
        assert_eq!(headers.len(), 4);
    }

    #[test]
    fn given_empty_body_should_follow_the_selected_mode() {
        let mut delivery = Delivery::mock(1, "".into(), "".into(), false, Vec::new());
        delivery.properties = BasicProperties::default()
            .with_message_id("00000000-0000-0000-0000-000000000000".into());
        assert!(matches!(
            prepare_delivery(&mut delivery, false, 1).expect("conversion must succeed"),
            DeliveryPreparation::Rejected(DeliveryRejection::EmptyRawBody)
        ));
        let DeliveryPreparation::Prepared(message) =
            prepare_delivery(&mut delivery, true, 1).expect("conversion must succeed")
        else {
            panic!("envelope must be supported");
        };
        assert!(message.id.is_none());
    }

    #[test]
    fn given_raw_body_size_boundaries_should_apply_the_payload_limit() {
        assert_eq!(unsupported_raw_body(MAX_PAYLOAD_BYTES), None);
        assert_eq!(
            unsupported_raw_body(MAX_PAYLOAD_BYTES + 1),
            Some(DeliveryRejection::PayloadTooLarge)
        );
        assert_eq!(
            unsupported_raw_body(0),
            Some(DeliveryRejection::EmptyRawBody)
        );
    }

    #[test]
    fn given_message_ids_should_leave_iggy_id_unset_in_both_modes() {
        let valid = "a4ed331e-91e8-4c25-9fb3-0b8e3e41a8a2";
        for id in [
            Some(valid),
            Some("00000000-0000-0000-0000-000000000000"),
            Some("not-a-uuid"),
            None,
        ] {
            for include_metadata in [false, true] {
                let mut delivery = Delivery::mock(1, "".into(), "route".into(), false, vec![1]);
                if let Some(id) = id {
                    delivery.properties = BasicProperties::default().with_message_id(id.into());
                }
                let DeliveryPreparation::Prepared(message) =
                    prepare_delivery(&mut delivery, include_metadata, 1)
                        .expect("conversion must succeed")
                else {
                    panic!("delivery must be supported");
                };
                assert!(message.id.is_none());
                if include_metadata {
                    let envelope: serde_json::Value = serde_json::from_slice(&message.payload)
                        .expect("metadata payload must be valid JSON");
                    assert_eq!(
                        envelope["properties"]["message_id"].as_str(),
                        id,
                        "metadata mode must preserve the publisher message ID"
                    );
                } else {
                    let headers = message.headers.expect("raw headers must exist");
                    let key = HeaderKey::try_from("amqp.message_id")
                        .expect("message ID header key must be valid");
                    assert_eq!(
                        headers
                            .get(&key)
                            .map(|value| value.as_str().expect("header value must be a string")),
                        id,
                        "raw mode must preserve the publisher message ID"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod envelope_tests {
    use std::io::ErrorKind;

    use super::{
        MAX_HEADER_NESTING_DEPTH, MetadataWriter, encode_delivery, encode_delivery_with_limit,
        write_header_table, write_header_value, write_metadata,
    };
    use lapin::{
        BasicProperties,
        message::Delivery,
        types::{AMQPValue, DecimalValue, FieldTable},
    };
    use serde_json::json;

    fn encode_value(value: &AMQPValue) -> serde_json::Value {
        let mut bytes = Vec::new();
        write_header_value(&mut bytes, value, 0).expect("AMQP value must encode");
        serde_json::from_slice(&bytes).expect("encoded AMQP value must be valid JSON")
    }

    #[test]
    fn given_escaped_headers_when_metadata_exceeds_the_budget_should_stop_writing() {
        let mut headers = FieldTable::default();
        let _: &mut FieldTable =
            headers.insert("text".into(), AMQPValue::LongString(vec![0; 64].into()));
        let mut delivery = Delivery::mock(1, "".into(), "events".into(), false, vec![0, 255]);
        delivery.properties = BasicProperties::default().with_headers(headers);

        let mut metadata = MetadataWriter {
            bytes: Vec::new(),
            limit: 160,
        };
        let error =
            write_metadata(&delivery, &mut metadata).expect_err("metadata must exceed limit");
        assert_eq!(error.io_error_kind(), Some(ErrorKind::FileTooLarge));
        assert!(metadata.bytes.len() <= metadata.limit);
        assert!(metadata.bytes.ends_with(br"\u0000"));

        let envelope = encode_delivery(&delivery).expect("envelope must serialize");
        for (limit, expected) in [
            (b"{\"body_base64\":\"".len(), None),
            (envelope.len() - 1, None),
            (envelope.len(), Some(envelope.as_slice())),
        ] {
            let result =
                encode_delivery_with_limit(&delivery, limit).expect("size check must succeed");
            assert_eq!(result.as_deref(), expected);
        }
    }

    #[test]
    fn given_oversized_binary_header_when_encoding_should_skip_later_headers() {
        let mut headers = FieldTable::default();
        let _: &mut FieldTable = headers.insert(
            "binary".into(),
            AMQPValue::ByteArray(vec![255; 4096].into()),
        );
        let _: &mut FieldTable = headers.insert(
            "nested".into(),
            AMQPValue::FieldTable(FieldTable::default()),
        );
        let mut metadata = MetadataWriter {
            bytes: Vec::new(),
            limit: 128,
        };

        // The later table would fail the nesting check if the encoder reached it.
        let error = write_header_table(&mut metadata, &headers, MAX_HEADER_NESTING_DEPTH)
            .expect_err("binary header must exceed the limit");
        assert_eq!(error.kind(), ErrorKind::FileTooLarge);
    }

    #[test]
    fn given_binary_delivery_should_encode_the_envelope() {
        let mut headers = FieldTable::default();
        let _: &mut FieldTable = headers.insert(
            "amqp.exchange".into(),
            AMQPValue::LongString(vec![255].into()),
        );
        let mut delivery = Delivery::mock(1, "".into(), "events".into(), false, vec![0, 255]);
        delivery.properties = BasicProperties::default()
            .with_message_id("id-1".into())
            .with_headers(headers);
        let encoded = encode_delivery(&delivery).expect("envelope must serialize");
        let actual: serde_json::Value =
            serde_json::from_slice(&encoded).expect("envelope must be JSON");
        assert_eq!(
            actual,
            json!({
                "version": 1,
                "body_base64": "AP8=",
                "properties": {"message_id": "id-1"},
                "headers": {"amqp.exchange": {"type": "long_string", "value_base64": "/w=="}},
                "delivery": {"exchange": "", "routing_key": "events", "redelivered": false},
            })
        );
    }

    #[test]
    fn given_all_basic_properties_should_preserve_them_in_the_envelope() {
        let mut delivery = Delivery::mock(1, "".into(), "events".into(), false, vec![]);
        delivery.properties = BasicProperties::default()
            .with_content_type("application/json".into())
            .with_content_encoding("utf-8".into())
            .with_delivery_mode(2)
            .with_priority(0)
            .with_correlation_id("correlation".into())
            .with_reply_to("replies".into())
            .with_expiration("1000".into())
            .with_message_id("id-1".into())
            .with_timestamp(u64::MAX)
            .with_type("order.created".into())
            .with_user_id("user".into())
            .with_app_id("app".into())
            .with_cluster_id("cluster".into());
        let encoded = encode_delivery(&delivery).expect("envelope must serialize");
        let actual: serde_json::Value =
            serde_json::from_slice(&encoded).expect("envelope must be JSON");
        assert_eq!(
            actual["properties"],
            json!({
                "content_type": "application/json", "content_encoding": "utf-8",
                "delivery_mode": 2, "priority": 0, "correlation_id": "correlation",
                "reply_to": "replies", "expiration": "1000", "message_id": "id-1",
                "timestamp": "18446744073709551615", "type": "order.created",
                "user_id": "user", "app_id": "app", "cluster_id": "cluster"
            })
        );
        delivery.properties = BasicProperties::default();
        let empty_encoded = encode_delivery(&delivery).expect("envelope must serialize");
        let empty_actual: serde_json::Value =
            serde_json::from_slice(&empty_encoded).expect("envelope must be JSON");
        assert_eq!(empty_actual["properties"], json!({}));
    }

    #[test]
    fn given_header_depth_400_and_401_should_apply_the_encoder_cap() {
        let mut table = FieldTable::default();
        let _: &mut FieldTable = table.insert("leaf".into(), AMQPValue::Boolean(true));
        let value = AMQPValue::FieldTable(table);
        assert!(write_header_value(&mut Vec::new(), &value, 399).is_ok());
        let error =
            write_header_value(&mut Vec::new(), &value, 400).expect_err("header is too deep");
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }

    #[test]
    fn given_amqp_values_should_match_version_one_vectors() {
        let mut table = FieldTable::default();
        let _: &mut FieldTable = table.insert("enabled".into(), AMQPValue::Boolean(true));
        let vectors = vec![
            (
                AMQPValue::Boolean(true),
                json!({"type":"boolean","value":true}),
            ),
            (
                AMQPValue::ShortShortInt(-1),
                json!({"type":"short_short_int","value":"-1"}),
            ),
            (
                AMQPValue::ShortShortUInt(1),
                json!({"type":"short_short_uint","value":"1"}),
            ),
            (
                AMQPValue::ShortInt(-2),
                json!({"type":"short_int","value":"-2"}),
            ),
            (
                AMQPValue::ShortUInt(2),
                json!({"type":"short_uint","value":"2"}),
            ),
            (
                AMQPValue::LongInt(-3),
                json!({"type":"long_int","value":"-3"}),
            ),
            (
                AMQPValue::LongUInt(3),
                json!({"type":"long_uint","value":"3"}),
            ),
            (
                AMQPValue::LongLongInt(-4),
                json!({"type":"long_long_int","value":"-4"}),
            ),
            (AMQPValue::Float(1.5), json!({"type":"float","value":"1.5"})),
            (
                AMQPValue::Double(2.5),
                json!({"type":"double","value":"2.5"}),
            ),
            (
                AMQPValue::DecimalValue(DecimalValue {
                    scale: 2,
                    value: 1234,
                }),
                json!({"type":"decimal_value","value":{"scale":2,"value":"1234"}}),
            ),
            (
                AMQPValue::ShortString("short".into()),
                json!({"type":"short_string","value":"short"}),
            ),
            (
                AMQPValue::LongString("long".into()),
                json!({"type":"long_string","value":"long"}),
            ),
            (
                AMQPValue::LongString(vec![255].into()),
                json!({"type":"long_string","value_base64":"/w=="}),
            ),
            (
                AMQPValue::FieldArray(vec![AMQPValue::Boolean(true)].into()),
                json!({"type":"field_array","value":[{"type":"boolean","value":true}]}),
            ),
            (
                AMQPValue::Timestamp(1_234_567_890),
                json!({"type":"timestamp","value":"1234567890"}),
            ),
            (
                AMQPValue::FieldTable(table),
                json!({"type":"field_table","value":{"enabled":{"type":"boolean","value":true}}}),
            ),
            (
                AMQPValue::ByteArray(vec![0, 255].into()),
                json!({"type":"byte_array","value_base64":"AP8="}),
            ),
            (AMQPValue::Void, json!({"type":"void","value":null})),
        ];
        for (input, expected) in vectors {
            assert_eq!(encode_value(&input), expected);
        }
    }

    #[test]
    fn given_non_finite_floats_should_use_documented_strings() {
        assert_eq!(
            encode_value(&AMQPValue::Float(f32::NAN)),
            json!({"type":"float","value":"NaN"})
        );
        assert_eq!(
            encode_value(&AMQPValue::Double(f64::INFINITY)),
            json!({"type":"double","value":"Infinity"})
        );
        assert_eq!(
            encode_value(&AMQPValue::Double(f64::NEG_INFINITY)),
            json!({"type":"double","value":"-Infinity"})
        );
    }
}
