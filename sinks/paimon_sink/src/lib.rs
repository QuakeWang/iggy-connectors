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

//! Appends JSON rows to an existing unpartitioned Parquet table in a local Paimon catalog.

use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use arrow_array_59::RecordBatch;
use arrow_json_59::reader::{Decoder, ReaderBuilder};
use arrow_schema_59::{ArrowError, DataType, Schema, SchemaRef};
use async_trait::async_trait;
use iggy_connector_sdk::{
    ConsumedMessage, Error, MessagesMetadata, Payload, Sink, TopicMetadata, sink_connector,
};
use paimon::arrow::build_target_arrow_schema;
use paimon::catalog::Identifier;
use paimon::spec::{CommitKind, DataField, DataType as PaimonDataType, TableType};
use paimon::table::{CommitCallback, CommitCallbackContext, Table};
use paimon::{Catalog, CatalogOptions, FileSystemCatalog, Options};
use serde::{Deserialize, Serialize};
use simd_json::OwnedValue;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

mod constraints;
mod numeric;
mod options;

sink_connector!(PaimonSink);

/// Identifies the destination table in a local Paimon catalog.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaimonSinkConfig {
    /// Absolute path to the local warehouse directory.
    pub warehouse: PathBuf,
    /// Database containing the destination table.
    pub database: String,
    /// Name of the existing append table with `bucket = -1` and no primary key.
    pub table: String,
}

/// Commits batches from all assigned topics to one Paimon table.
#[derive(Debug)]
pub struct PaimonSink {
    id: u32,
    config: PaimonSinkConfig,
    destination: Option<Destination>,
}

impl PaimonSink {
    /// Creates a sink that loads and validates its table on [`Sink::open`].
    #[must_use]
    pub const fn new(id: u32, config: PaimonSinkConfig) -> Self {
        Self {
            id,
            config,
            destination: None,
        }
    }
}

#[async_trait]
impl Sink for PaimonSink {
    async fn open(&mut self) -> Result<(), Error> {
        let destination = Destination::open(&self.config).await?;
        info!(
            "Opened Paimon sink connector ID: {} for table {}",
            self.id,
            destination.table.identifier()
        );
        self.destination = Some(destination);
        Ok(())
    }

    async fn consume(
        &self,
        topic_metadata: &TopicMetadata,
        messages_metadata: MessagesMetadata,
        messages: Vec<ConsumedMessage>,
    ) -> Result<(), Error> {
        if messages.is_empty() {
            return Ok(());
        }
        let destination = self.destination.as_ref().ok_or(Error::InvalidState)?;
        let (batch, rejection) = match decode_rows(
            &destination.schema,
            destination.table.schema().fields(),
            messages_metadata.partition_id,
            messages,
        ) {
            Ok(decoded) => decoded,
            Err(error) => {
                destination.ensure_current_table().await?;
                return Err(error);
            }
        };
        if let Some(batch) = batch {
            destination.append(self.id, &batch).await?;
            debug!(
                "Paimon sink connector ID: {} committed {} rows from {}/{} partition_id={} current_offset={}",
                self.id,
                batch.num_rows(),
                topic_metadata.stream,
                topic_metadata.topic,
                messages_metadata.partition_id,
                messages_metadata.current_offset
            );
        } else if rejection.is_some() {
            destination.ensure_current_table().await?;
        }
        if let Some(error) = rejection {
            return Err(error);
        }
        Ok(())
    }

    fn enable_at_least_once(&mut self) -> Result<(), Error> {
        Ok(())
    }

    async fn close(&mut self) -> Result<(), Error> {
        self.destination = None;
        info!("Closed Paimon sink connector ID: {}", self.id);
        Ok(())
    }
}

#[derive(Debug)]
struct Destination {
    catalog: FileSystemCatalog,
    table: Table,
    schema: SchemaRef,
    commit_lock: Mutex<()>,
}

impl Destination {
    async fn open(config: &PaimonSinkConfig) -> Result<Self, Error> {
        let warehouse = config
            .warehouse
            .to_str()
            .filter(|_| config.warehouse.is_absolute())
            .ok_or_else(|| {
                Error::InvalidConfigValue(
                    "warehouse must be an absolute local filesystem path (not a URI)".to_owned(),
                )
            })?;
        let mut catalog_options = Options::new();
        catalog_options.set(CatalogOptions::WAREHOUSE, warehouse);
        let identifier = Identifier::new(&config.database, &config.table);
        let catalog = FileSystemCatalog::new(catalog_options)
            .map_err(|error| Error::InitError(error.to_string()))?;
        let table = catalog.get_table(&identifier).await.map_err(|error| {
            Error::InitError(format!("Load Paimon table {identifier}: {error}"))
        })?;
        let table_schema = table.schema();
        let options = table_schema.core_options();
        let table_type = options
            .table_type()
            .map_err(|error| Error::SchemaMismatch(error.to_string()))?;
        if table_type != TableType::Table
            || !table_schema.primary_keys().is_empty()
            || !table_schema.partition_keys().is_empty()
            || options.bucket() != -1
            || !options.file_format().eq_ignore_ascii_case("parquet")
        {
            return Err(Error::Unsupported(format!(
                "Paimon table {identifier} must be an unpartitioned Parquet append table with bucket = -1"
            )));
        }
        if options.data_evolution_enabled() {
            return Err(Error::Unsupported(format!(
                "Paimon table {identifier} uses unsupported data-evolution.enabled = true"
            )));
        }
        if let Some(field) = options.rowkind_field() {
            return Err(Error::Unsupported(format!(
                "Paimon table {identifier} uses unsupported rowkind.field {field:?}"
            )));
        }
        let _writer = table
            .new_write_builder()
            .new_write()
            .map_err(|error| write_error(&error, Error::InitError))?;
        options::validate(&table).await.map_err(|error| {
            Error::InvalidConfigValue(format!("Paimon table {identifier}: {error}"))
        })?;
        let fields = table_schema.fields();
        if let Some(field) = fields
            .iter()
            .find(|field| contains_variant(field.data_type()))
        {
            return Err(Error::Unsupported(format!(
                "Paimon table {identifier} contains unsupported VARIANT in column {}",
                field.name()
            )));
        }
        let schema = build_target_arrow_schema(fields)
            .map_err(|error| Error::SchemaMismatch(error.to_string()))?;
        let _decoder = json_decoder(&schema, 1).map_err(|error| {
            Error::Unsupported(format!(
                "Paimon table {identifier} cannot be decoded from JSON: {error}"
            ))
        })?;
        validate_json_map_keys(&schema)?;
        Ok(Self {
            catalog,
            table,
            schema,
            commit_lock: Mutex::new(()),
        })
    }

    async fn append(&self, id: u32, batch: &RecordBatch) -> Result<(), Error> {
        // Topic tasks share this table. Overlapping optimistic commits can also conflict
        // during Paimon's automatic compaction and indexing.
        let _guard = self.commit_lock.lock().await;
        self.ensure_current_table().await?;
        let builder = self.table.new_write_builder();
        let mut writer = builder
            .new_write()
            .map_err(|error| write_error(&error, Error::SchemaMismatch))?;
        let mut committer = builder
            .try_new_commit()
            .map_err(|error| write_error(&error, Error::TransactionApplyError))?;
        let confirmation = Arc::new(AppendConfirmation::default());
        committer
            .add_commit_callback(confirmation.clone())
            .map_err(|error| write_error(&error, Error::TransactionApplyError))?;
        if let Err(error) = writer.write_arrow_batch(batch).await {
            writer.close().await;
            return Err(write_error(&error, Error::WriteFailure));
        }
        let messages = writer
            .prepare_commit()
            .await
            .map_err(|error| write_error(&error, Error::WriteFailure))?;
        // Paimon publishes the append before running automatic compaction and indexing.
        // Retrying a confirmed append would write the same rows under a new commit user.
        if let Err(error) = Box::pin(committer.commit(messages)).await {
            let Some(snapshot_id) = confirmation.snapshot_id.get() else {
                return Err(write_error(&error, Error::CatalogCommitError));
            };
            warn!(
                "Paimon sink connector ID: {id} committed snapshot {snapshot_id} for table {}, but automatic maintenance failed: {error:?}",
                self.table.identifier()
            );
        }
        Ok(())
    }

    async fn ensure_current_table(&self) -> Result<(), Error> {
        let identifier = self.table.identifier();
        let (location, schema) = self
            .catalog
            .fetch_table_schema(identifier)
            .await
            .map_err(|error| write_error(&error, Error::WriteFailure))?;
        // A replacement table can reuse the original schema ID.
        if location != self.table.location() || schema != *self.table.schema() {
            return Err(Error::SchemaMismatch(format!(
                "Paimon table {identifier} schema or options changed; restart the connector"
            )));
        }
        Ok(())
    }
}

#[derive(Default)]
struct AppendConfirmation {
    snapshot_id: OnceLock<i64>,
}

#[async_trait]
impl CommitCallback for AppendConfirmation {
    async fn call(&self, context: &CommitCallbackContext) -> paimon::Result<()> {
        if context.snapshot.commit_kind() == &CommitKind::APPEND {
            let _snapshot_id = self.snapshot_id.get_or_init(|| context.snapshot.id());
        }
        Ok(())
    }
}

fn write_error(error: &paimon::Error, fallback: fn(String) -> Error) -> Error {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Only configuration and unsupported table errors override the operation's error class"
    )]
    match error {
        paimon::Error::ConfigInvalid { .. }
        | paimon::Error::TableNotExist { .. }
        | paimon::Error::DatabaseNotExist { .. } => Error::InvalidConfigValue(error.to_string()),
        paimon::Error::Unsupported { .. } => Error::Unsupported(error.to_string()),
        _ => fallback(error.to_string()),
    }
}

fn contains_variant(data_type: &PaimonDataType) -> bool {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Only VARIANT and types that can contain it need traversal"
    )]
    match data_type {
        PaimonDataType::Variant(_) => true,
        PaimonDataType::Array(array) => contains_variant(array.element_type()),
        PaimonDataType::Map(map) => {
            contains_variant(map.key_type()) || contains_variant(map.value_type())
        }
        PaimonDataType::Multiset(multiset) => contains_variant(multiset.element_type()),
        PaimonDataType::Row(row) => row
            .fields()
            .iter()
            .any(|field| contains_variant(field.data_type())),
        _ => false,
    }
}

fn validate_json_map_keys(schema: &Schema) -> Result<(), Error> {
    for field in schema.flattened_fields() {
        if let DataType::Map(entries, _) = field.data_type()
            && let DataType::Struct(fields) = entries.data_type()
            && let [key, _] = fields.as_ref()
        {
            let key_type = key.data_type();
            // JSON object keys arrive as strings, which these Arrow decoders do not accept.
            if key_type == &DataType::Boolean || key_type.is_nested() {
                return Err(Error::Unsupported(format!(
                    "MAP key type {key_type} in field {} cannot be decoded from a JSON object key",
                    field.name()
                )));
            }
        }
    }
    Ok(())
}

const MAX_DECODER_BATCH_SIZE: usize = 1024;

fn json_decoder(schema: &SchemaRef, batch_size: usize) -> Result<Decoder, ArrowError> {
    ReaderBuilder::new(Arc::clone(schema))
        .with_strict_mode(true)
        .with_batch_size(batch_size.clamp(1, MAX_DECODER_BATCH_SIZE))
        .build_decoder()
}

#[derive(Serialize)]
#[serde(transparent)]
struct PreparedRow {
    #[serde(skip)]
    offset: u64,
    value: OwnedValue,
}

enum DecodeError {
    Schema(String),
    Row(String),
}

fn decode_rows(
    schema: &SchemaRef,
    table_fields: &[DataField],
    partition_id: u32,
    messages: Vec<ConsumedMessage>,
) -> Result<(Option<RecordBatch>, Option<Error>), Error> {
    let mut prepared = Vec::with_capacity(messages.len());
    let mut rejection = None;
    for message in messages {
        let offset = message.offset;
        let Payload::Json(mut value) = message.payload.into_json_document() else {
            rejection = Some(invalid_row(
                partition_id,
                offset,
                "Paimon expects a JSON object",
            ));
            break;
        };
        if let Err(reason) = numeric::prepare_row(&mut value, schema.fields())
            .and_then(|()| constraints::validate_row(&value, table_fields))
        {
            rejection = Some(invalid_row(partition_id, offset, &reason));
            break;
        }
        prepared.push(PreparedRow { offset, value });
    }
    let Some(first) = prepared.first() else {
        return Ok((None, rejection));
    };
    let batch_reason = match decode_batch(schema, &prepared) {
        Ok(batch) => return Ok((Some(batch), rejection)),
        Err(DecodeError::Schema(reason)) => return Err(Error::SchemaMismatch(reason)),
        Err(DecodeError::Row(reason)) => reason,
    };

    // Arrow and post-decode checks can reject a row before the first preparation error.
    for (index, row) in prepared.iter().enumerate() {
        let row_reason = match decode_batch(schema, std::slice::from_ref(row)) {
            Ok(_) => continue,
            Err(DecodeError::Schema(reason)) => return Err(Error::SchemaMismatch(reason)),
            Err(DecodeError::Row(reason)) => reason,
        };
        let prefix = if index == 0 {
            None
        } else {
            Some(
                decode_batch(schema, &prepared[..index]).map_err(|error| match error {
                    DecodeError::Schema(reason) => Error::SchemaMismatch(reason),
                    DecodeError::Row(reason) => invalid_batch(partition_id, first.offset, &reason),
                })?,
            )
        };
        return Ok((
            prefix,
            Some(invalid_row(partition_id, row.offset, &row_reason)),
        ));
    }
    Err(invalid_batch(partition_id, first.offset, &batch_reason))
}

fn decode_batch(schema: &SchemaRef, rows: &[PreparedRow]) -> Result<RecordBatch, DecodeError> {
    let mut decoder =
        json_decoder(schema, rows.len()).map_err(|error| DecodeError::Schema(error.to_string()))?;
    let batch = decoder
        .serialize(rows)
        .and_then(|()| decoder.flush())
        .map_err(|error| DecodeError::Row(error.to_string()))?
        .ok_or_else(|| DecodeError::Row("expected a nonempty batch".to_owned()))?;
    numeric::validate_batch(&batch).map_err(DecodeError::Row)?;
    Ok(batch)
}

fn invalid_row(partition_id: u32, offset: u64, reason: &str) -> Error {
    Error::InvalidRecordValue(format!(
        "JSON at partition {partition_id} offset {offset}: {reason}"
    ))
}

fn invalid_batch(partition_id: u32, offset: u64, reason: &str) -> Error {
    Error::InvalidRecordValue(format!(
        "JSON batch in partition {partition_id} starting at offset {offset}: {reason}"
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use anyhow::Context;
    use arrow_array_59::cast::AsArray;
    use arrow_array_59::types::{
        Date32Type, Decimal128Type, Float32Type, Int32Type, Time32MillisecondType,
        TimestampNanosecondType, TimestampSecondType,
    };
    use arrow_schema_59::{Field, TimeUnit};
    use iggy_connector_sdk::{StreamDecoder, decoders::json::JsonStreamDecoder};
    use paimon::arrow::paimon_type_to_arrow;
    use paimon::spec::DataType::{
        Array, Binary, Char, LocalZonedTimestamp, Map, Time, Timestamp, VarBinary, VarChar,
    };
    use paimon::spec::{
        ArrayType, BinaryType, BooleanType, CharType, DateType, DecimalType, FloatType, IntType,
        LocalZonedTimestampType, MapType, MultisetType, RowType, Schema as PaimonSchema, TimeType,
        TimestampType, VarBinaryType, VarCharType, VariantType, VectorType,
    };

    use super::*;

    #[test]
    fn given_an_unknown_plugin_option_when_deserializing_should_reject_it() {
        let error = serde_json::from_str::<PaimonSinkConfig>(
            r#"{"warehouse":"/tmp/test","database":"poc","table":"events","unknown_option":"typo"}"#,
        )
        .unwrap_err();
        assert!(error.to_string().contains("unknown field `unknown_option`"));
    }

    #[test]
    fn given_proto_json_when_decoding_should_read_the_document() -> anyhow::Result<()> {
        let messages = vec![message(Payload::Proto(r#"{"event_id":42}"#.to_owned()))];
        let batch = decode_test_rows(&test_schema(), &[], messages)?;
        assert_eq!(batch.column(0).as_primitive::<Int32Type>().value(0), 42);
        Ok(())
    }

    #[test]
    fn given_a_non_json_message_when_decoding_should_reject_it() {
        for payload in [
            Payload::Text("unexpected".to_owned()),
            Payload::Proto("unexpected".to_owned()),
            Payload::Raw(Vec::new()),
            Payload::FlatBuffer(Vec::new()),
            Payload::Avro(Vec::new()),
        ] {
            assert!(matches!(
                decode_test_rows(&test_schema(), &[], vec![message(payload)]),
                Err(Error::InvalidRecordValue(reason)) if reason.contains("partition 2 offset 4")
            ));
        }
    }

    #[test]
    fn given_multisets_when_decoding_should_require_positive_counts_at_every_depth()
    -> anyhow::Result<()> {
        let string = VarChar(VarCharType::string_type());
        let bag = PaimonDataType::Multiset(MultisetType::new(string.clone()));
        let table = PaimonSchema::builder()
            .column("bag", bag.clone())
            .column("bags", Array(ArrayType::new(bag.clone())))
            .column("lookup", Map(MapType::new(string, bag.clone())))
            .column(
                "nested",
                PaimonDataType::Row(RowType::new(vec![DataField::new(4, "items".into(), bag)])),
            )
            .build()?;
        let schema = build_target_arrow_schema(table.fields())?;
        let decode = |json| decode_test_rows(&schema, table.fields(), vec![json_message(json)?]);
        assert_eq!(decode(r#"{"bag":{"a":2,"b":"1"},"bags":[{"a":1}],"lookup":{"x":{"b":"2"}},"nested":{"items":{"a":3}}}"#)?.num_rows(), 1);
        for json in [
            r#"{"bag":{"a":0}}"#,
            r#"{"bag":{"a":-2}}"#,
            r#"{"bag":{"a":"0"}}"#,
            r#"{"bag":{"a":"-2"}}"#,
            r#"{"bag":{"a":null}}"#,
            r#"{"bag":{"a":1.5}}"#,
            r#"{"bags":[{"a":0}]}"#,
            r#"{"lookup":{"x":{"a":"-1"}}}"#,
            r#"{"nested":{"items":{"a":-2}}}"#,
        ] {
            assert!(
                matches!(decode(json), Err(Error::InvalidRecordValue(reason)) if reason.contains("partition 2 offset 4")),
                "{json}"
            );
        }
        Ok(())
    }

    #[test]
    fn given_a_bad_row_when_decoding_should_return_the_prefix_and_exact_offset()
    -> anyhow::Result<()> {
        let table = PaimonSchema::builder()
            .column("event_id", PaimonDataType::Int(IntType::new()))
            .column("time", Time(TimeType::new(3)?))
            .column("code", VarChar(VarCharType::new(2)?))
            .build()?;
        let schema = build_target_arrow_schema(table.fields())?;
        for (mut bad, reason) in [
            (
                message(Payload::Text("text".into())),
                "expects a JSON object",
            ),
            (
                json_message(r#"{"event_id":3.5}"#)?,
                "integer column event_id",
            ),
            (
                json_message(r#"{"code":"long"}"#)?,
                "column code does not fit",
            ),
            (json_message(r#"{"event_id":"invalid"}"#)?, "event_id"),
            (
                json_message(r#"{"time":86400000}"#)?,
                "temporal column time",
            ),
        ] {
            bad.offset = 5;
            let mut trailing = json_message(r#"{"event_id":3}"#)?;
            trailing.offset = 6;
            let messages = vec![json_message(r#"{"event_id":1}"#)?, bad, trailing];
            let (prefix, rejection) = decode_rows(&schema, table.fields(), 2, messages)?;
            assert_eq!(
                prefix
                    .context("expected a valid prefix")?
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .values()
                    .as_ref(),
                &[1]
            );
            assert!(
                matches!(&rejection, Some(Error::InvalidRecordValue(text))
                if text.starts_with("JSON at partition 2 offset 5: ") && text.contains(reason)),
                "{rejection:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn given_an_earlier_arrow_error_when_preparation_fails_should_report_the_first_bad_row()
    -> anyhow::Result<()> {
        let table = PaimonSchema::builder()
            .column("event_id", PaimonDataType::Int(IntType::new()))
            .column("code", VarChar(VarCharType::new(2)?))
            .build()?;
        let schema = build_target_arrow_schema(table.fields())?;
        let mut messages = vec![
            json_message(r#"{"event_id":1}"#)?,
            json_message(r#"{"event_id":"invalid"}"#)?,
            json_message(r#"{"code":"long"}"#)?,
        ];
        messages[1].offset = 5;
        messages[2].offset = 6;
        let (prefix, rejection) = decode_rows(&schema, table.fields(), 2, messages)?;
        assert_eq!(prefix.context("expected a valid prefix")?.num_rows(), 1);
        assert!(matches!(rejection, Some(Error::InvalidRecordValue(reason))
            if reason.starts_with("JSON at partition 2 offset 5: ") && reason.contains("event_id")));
        Ok(())
    }

    #[test]
    fn given_a_batch_error_when_reporting_should_identify_the_partition_and_start_offset() {
        assert!(
            matches!(invalid_batch(3, 42, "decode failed"), Error::InvalidRecordValue(reason)
            if reason == "JSON batch in partition 3 starting at offset 42: decode failed")
        );
    }

    #[test]
    fn given_a_bad_first_row_when_decoding_should_return_no_batch() -> anyhow::Result<()> {
        for bad in [r#"{"event_id":"invalid"}"#, r#"{"event_id":1.5}"#] {
            let messages = vec![json_message(bad)?, json_message(r#"{"event_id":2}"#)?];
            let (prefix, rejection) = decode_rows(&test_schema(), &[], 2, messages)?;
            assert!(prefix.is_none());
            assert!(matches!(rejection, Some(Error::InvalidRecordValue(reason))
                if reason.starts_with("JSON at partition 2 offset 4: ")));
        }
        Ok(())
    }

    #[test]
    fn given_a_floating_point_number_when_decoding_an_integer_should_reject_it()
    -> anyhow::Result<()> {
        for json in [r#"{"event_id":3.9}"#, r#"{"event_id":3.0}"#] {
            assert!(matches!(
                decode_test_rows(&test_schema(), &[], vec![json_message(json)?]),
                Err(Error::InvalidRecordValue(reason))
                    if reason.contains("event_id") && reason.contains("partition 2 offset 4")
            ));
        }
        Ok(())
    }

    #[test]
    fn given_a_floating_point_number_when_decoding_a_decimal_should_require_a_string()
    -> anyhow::Result<()> {
        let message = json_message(r#"{"amount":1234567890123456.78}"#)?;
        assert!(matches!(
            decode_test_rows(&decimal_schema(), &[], vec![message]),
            Err(Error::InvalidRecordValue(reason))
                if reason.contains("amount") && reason.contains("partition 2 offset 4")
        ));
        Ok(())
    }

    #[test]
    fn given_decimal_strings_when_decoding_should_preserve_exact_values_and_reject_truncation()
    -> anyhow::Result<()> {
        let schema = decimal_schema();
        let messages = vec![
            json_message(r#"{"amount":"1234567890123456.78"}"#)?,
            json_message(r#"{"amount":"-1.2300"}"#)?,
            json_message(r#"{"amount":12}"#)?,
            json_message(r#"{"amount":"1e2"}"#)?,
            json_message(r#"{"amount":"125e-2"}"#)?,
            json_message(r#"{"amount":"1.25E1"}"#)?,
        ];
        let batch = decode_test_rows(&schema, &[], messages)?;
        let amounts = batch.column(0).as_primitive::<Decimal128Type>();
        assert_eq!(
            amounts.values().as_ref(),
            &[123_456_789_012_345_678, -123, 1200, 10000, 125, 1250]
        );

        for json in [
            r#"{"amount":"1.231"}"#,
            r#"{"amount":"1231e-3"}"#,
            r#"{"amount":"1e-100"}"#,
            r#"{"amount":"123456789012345678901.23"}"#,
        ] {
            assert!(matches!(
                decode_test_rows(&schema, &[], vec![json_message(json)?]),
                Err(Error::InvalidRecordValue(reason))
                    if reason.contains("amount") && reason.contains("partition 2 offset 4")
            ));
        }
        Ok(())
    }

    #[test]
    fn given_scientific_decimal_strings_when_decoding_should_preserve_exact_scaled_values()
    -> anyhow::Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "amount",
            DataType::Decimal128(3, 2),
            true,
        )]));
        let long_mantissa = format!(r#"{{"amount":"1{}e-40"}}"#, "0".repeat(40));
        let messages = vec![
            json_message(r#"{"amount":"0.001e2"}"#)?,
            json_message(r#"{"amount":"0e0"}"#)?,
            json_message(r#"{"amount":"-000.00100E+2"}"#)?,
            json_message(r#"{"amount":"0e99999999999999999999999999"}"#)?,
            json_message(r#"{"amount":"9.9900e0"}"#)?,
            json_message(&long_mantissa)?,
        ];
        let batch = decode_test_rows(&schema, &[], messages)?;
        assert_eq!(
            batch
                .column(0)
                .as_primitive::<Decimal128Type>()
                .values()
                .as_ref(),
            &[10, 0, -10, 0, 999, 100]
        );

        for json in [
            r#"{"amount":"0.001e0"}"#,
            r#"{"amount":"1e1"}"#,
            r#"{"amount":"0e-"}"#,
            r#"{"amount":"1e99999999999999999999999999"}"#,
        ] {
            assert!(
                matches!(decode_test_rows(&schema, &[], vec![json_message(json)?]), Err(Error::InvalidRecordValue(reason)) if reason.contains("exact decimal string")),
                "{json}"
            );
        }
        Ok(())
    }

    #[test]
    fn given_scientific_decimal_map_keys_when_decoding_should_keep_distinct_keys()
    -> anyhow::Result<()> {
        let schema =
            attributes_schema(&map_type(PaimonDataType::Decimal(DecimalType::new(3, 2)?)))?;
        let message = json_message(r#"{"attributes":{"0.001e2":"a","0e0":"b"}}"#)?;
        let batch = decode_test_rows(&schema, &[], vec![message])?;
        let map = batch.column(0).as_map();
        let mut keys = map
            .keys()
            .as_primitive::<Decimal128Type>()
            .values()
            .to_vec();
        keys.sort_unstable();
        assert_eq!(keys, [0, 10]);

        for json in [
            r#"{"attributes":{"0.001e2":"a","0.10":"b"}}"#,
            r#"{"attributes":{"0.001e2":"a","0.1":"b"}}"#,
        ] {
            assert!(
                matches!(decode_test_rows(&schema, &[], vec![json_message(json)?]), Err(Error::InvalidRecordValue(reason)) if reason.contains("duplicate keys"))
            );
        }
        Ok(())
    }

    #[test]
    fn given_lossy_temporal_numbers_when_decoding_should_reject_them() -> anyhow::Result<()> {
        let schema = temporal_schema();
        for (json, column) in [
            (r#"{"day":3.9}"#, "day"),
            (r#"{"day":2147483648}"#, "day"),
            (r#"{"time":3.9}"#, "time"),
            (r#"{"time":2147483648}"#, "time"),
            (r#"{"timestamp":9223372036854775808}"#, "timestamp"),
        ] {
            assert!(
                matches!(
                    decode_test_rows(&schema, &[], vec![json_message(json)?]),
                    Err(Error::InvalidRecordValue(reason))
                        if reason.contains(column) && reason.contains("partition 2 offset 4")
                ),
                "{json}"
            );
        }
        Ok(())
    }

    #[test]
    fn given_temporal_values_outside_the_paimon_domain_when_decoding_should_reject_them()
    -> anyhow::Result<()> {
        let schema = temporal_schema();
        for (json, column) in [
            (r#"{"day":-719529}"#, "day"),
            (r#"{"day":2932897}"#, "day"),
            (r#"{"time":-1}"#, "time"),
            (r#"{"time":86400000}"#, "time"),
            (
                r#"{"timestamp_seconds":-9223372036854775808}"#,
                "timestamp_seconds",
            ),
            (
                r#"{"timestamp_seconds":9223372036854775807}"#,
                "timestamp_seconds",
            ),
            (r#"{"timestamp_seconds":-62167219201}"#, "timestamp_seconds"),
            (r#"{"timestamp_seconds":253402300800}"#, "timestamp_seconds"),
            (
                r#"{"timestamp_seconds":"9999-12-31T23:59:59-01:00"}"#,
                "timestamp_seconds",
            ),
        ] {
            assert!(
                matches!(
                    decode_test_rows(&schema, &[], vec![json_message(json)?]),
                    Err(Error::InvalidRecordValue(reason))
                        if reason.contains(column) && reason.contains("Paimon value range")
                ),
                "{json}"
            );
        }
        Ok(())
    }

    #[test]
    fn given_temporal_domain_endpoints_when_decoding_should_keep_their_values() -> anyhow::Result<()>
    {
        let messages = vec![
            json_message(r#"{"day":-719528,"time":0,"timestamp_seconds":-62167219200}"#)?,
            json_message(
                r#"{"day":"9999-12-31","time":86399999,"timestamp_seconds":"9999-12-31T23:59:59"}"#,
            )?,
        ];
        let batch = decode_test_rows(&temporal_schema(), &[], messages)?;
        assert_eq!(
            batch
                .column(0)
                .as_primitive::<Date32Type>()
                .values()
                .as_ref(),
            &[-719_528, 2_932_896]
        );
        assert_eq!(
            batch
                .column(1)
                .as_primitive::<Time32MillisecondType>()
                .values()
                .as_ref(),
            &[0, 86_399_999]
        );
        assert_eq!(
            batch
                .column(3)
                .as_primitive::<TimestampSecondType>()
                .values()
                .as_ref(),
            &[-62_167_219_200, 253_402_300_799]
        );
        Ok(())
    }

    #[test]
    fn given_a_nested_time_outside_the_paimon_domain_when_decoding_should_reject_it()
    -> anyhow::Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "times",
            DataType::List(Arc::new(Field::new(
                "element",
                DataType::Time32(TimeUnit::Millisecond),
                false,
            ))),
            false,
        )]));
        assert!(matches!(
            decode_test_rows(&schema, &[], vec![json_message(r#"{"times":[0,86400000]}"#)?]),
            Err(Error::InvalidRecordValue(reason)) if reason.contains("Paimon value range")
        ));
        Ok(())
    }

    #[test]
    fn given_exact_temporal_numbers_and_strings_when_decoding_should_keep_their_values()
    -> anyhow::Result<()> {
        let messages = vec![
            json_message(r#"{"day":-1,"time":1234,"timestamp":9223372036854775807}"#)?,
            json_message(r#"{"day":3,"time":86399999,"timestamp":-9223372036854775808}"#)?,
            json_message(
                r#"{"day":"1970-01-02","time":"00:00:02.003","timestamp":"1970-01-01T00:00:00.000000004"}"#,
            )?,
        ];
        let batch = decode_test_rows(&temporal_schema(), &[], messages)?;
        assert_eq!(
            batch
                .column(0)
                .as_primitive::<Date32Type>()
                .values()
                .as_ref(),
            &[-1, 3, 1]
        );
        assert_eq!(
            batch
                .column(1)
                .as_primitive::<Time32MillisecondType>()
                .values()
                .as_ref(),
            &[1234, 86_399_999, 2003]
        );
        assert_eq!(
            batch
                .column(2)
                .as_primitive::<TimestampNanosecondType>()
                .values()
                .as_ref(),
            &[i64::MAX, i64::MIN, 4]
        );
        Ok(())
    }

    #[test]
    fn given_a_nested_floating_point_number_when_decoding_an_integer_should_reject_it()
    -> anyhow::Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "points",
            DataType::List(Arc::new(Field::new("element", DataType::Int32, false))),
            false,
        )]));
        let message = json_message(r#"{"points":[1,2.5]}"#)?;
        assert!(matches!(
            decode_test_rows(&schema, &[], vec![message]),
            Err(Error::InvalidRecordValue(reason))
                if reason.contains("element") && reason.contains("partition 2 offset 4")
        ));
        Ok(())
    }

    #[test]
    fn given_an_integer_vector_when_decoding_should_preserve_integers_and_reject_fractions()
    -> anyhow::Result<()> {
        let vector = VectorType::new(2, PaimonDataType::Int(IntType::new()))?;
        let data_type = paimon_type_to_arrow(&PaimonDataType::Vector(vector))?;
        let schema = Arc::new(Schema::new(vec![Field::new("points", data_type, false)]));
        assert!(matches!(
            decode_test_rows(&schema, &[], vec![json_message(r#"{"points":[1,3.9]}"#)?]),
            Err(Error::InvalidRecordValue(reason))
                if reason.contains("integer column element") && reason.contains("partition 2 offset 4")
        ));

        let batch = decode_test_rows(&schema, &[], vec![json_message(r#"{"points":[1,-3]}"#)?])?;
        let values = batch.column(0).as_fixed_size_list().values();
        assert_eq!(
            values.as_primitive::<Int32Type>().values().as_ref(),
            &[1, -3]
        );
        Ok(())
    }

    #[test]
    fn given_map_keys_that_decode_to_the_same_value_when_decoding_should_reject_the_batch()
    -> anyhow::Result<()> {
        for (key_type, json) in [
            (
                PaimonDataType::Int(IntType::new()),
                r#"{"attributes":{"1":"a","2":"other","01":"b"}}"#,
            ),
            (
                PaimonDataType::Decimal(DecimalType::new(10, 2)?),
                r#"{"attributes":{"1.0":"a","1.00":"b"}}"#,
            ),
        ] {
            let schema = attributes_schema(&map_type(key_type))?;
            assert!(matches!(
                decode_test_rows(&schema, &[], vec![json_message(json)?]),
                Err(Error::InvalidRecordValue(reason))
                    if reason.contains("MAP column attributes has duplicate keys")
                        && reason.contains("partition 2 offset 4")
            ));
        }
        Ok(())
    }

    #[test]
    fn given_colliding_keys_in_a_nested_map_when_decoding_should_reject_the_batch()
    -> anyhow::Result<()> {
        let map = map_type(PaimonDataType::Int(IntType::new()));
        let schema = attributes_schema(&PaimonDataType::Array(ArrayType::new(map)))?;
        let json = r#"{"attributes":[{"1":"a"},{"1":"b","01":"c"}]}"#;
        assert!(matches!(
            decode_test_rows(&schema, &[], vec![json_message(json)?]),
            Err(Error::InvalidRecordValue(reason)) if reason.contains("duplicate keys")
        ));
        Ok(())
    }

    #[test]
    fn given_distinct_map_keys_when_decoding_should_keep_them_in_each_map() -> anyhow::Result<()> {
        let schema = attributes_schema(&map_type(PaimonDataType::Int(IntType::new())))?;
        let messages = vec![
            json_message(r#"{"attributes":{"01":"a","2":"b"}}"#)?,
            json_message(r#"{"attributes":{"1":"c","3":"d"}}"#)?,
            json_message(r#"{"attributes":{}}"#)?,
            json_message(r#"{"attributes":null}"#)?,
        ];
        let batch = decode_test_rows(&schema, &[], messages)?;
        let map = batch.column(0).as_map();
        assert_eq!(map.value_offsets(), [0, 2, 4, 4, 4]);
        let mut keys = map.keys().as_primitive::<Int32Type>().values().to_vec();
        keys[..2].sort_unstable();
        keys[2..].sort_unstable();
        assert_eq!(keys, [1, 2, 1, 3]);

        Ok(())
    }

    #[test]
    fn given_distinct_string_keys_when_decoding_should_preserve_leading_zeroes()
    -> anyhow::Result<()> {
        let schema = attributes_schema(&map_type(PaimonDataType::VarChar(
            VarCharType::string_type(),
        )))?;
        let message = json_message(r#"{"attributes":{"1":"a","01":"b"}}"#)?;
        let batch = decode_test_rows(&schema, &[], vec![message])?;
        let mut keys = batch
            .column(0)
            .as_map()
            .keys()
            .as_string::<i32>()
            .iter()
            .flatten()
            .collect::<Vec<_>>();
        keys.sort_unstable();
        assert_eq!(keys, ["01", "1"]);
        Ok(())
    }

    #[test]
    fn given_floating_point_overflow_when_decoding_should_reject_the_batch() -> anyhow::Result<()> {
        let float = Arc::new(Schema::new(vec![Field::new(
            "rating",
            DataType::Float32,
            true,
        )]));
        let double = Arc::new(Schema::new(vec![Field::new(
            "rating",
            DataType::Float64,
            true,
        )]));
        let float_key = attributes_schema(&map_type(PaimonDataType::Float(FloatType::new())))?;
        let vector = VectorType::new(2, PaimonDataType::Float(FloatType::new()))?;
        let float_vector = attributes_schema(&PaimonDataType::Vector(vector))?;
        for (schema, json) in [
            (&float, r#"{"rating":1e39}"#),
            (&float, r#"{"rating":"-1e39"}"#),
            (&double, r#"{"rating":"1e309"}"#),
            (&float_key, r#"{"attributes":{"1e39":"value"}}"#),
            (&float_vector, r#"{"attributes":[1,1e39]}"#),
        ] {
            assert!(
                matches!(
                    decode_test_rows(schema, &[], vec![json_message(json)?]),
                    Err(Error::InvalidRecordValue(reason)) if reason.contains("must be finite")
                ),
                "{json}"
            );
        }
        Ok(())
    }

    #[test]
    fn given_finite_float_values_when_decoding_should_keep_normal_rounding_and_nulls()
    -> anyhow::Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "rating",
            DataType::Float32,
            true,
        )]));
        let messages = vec![
            json_message(r#"{"rating":3.4028235e38}"#)?,
            json_message(r#"{"rating":"-3.4028235e38"}"#)?,
            json_message(r#"{"rating":0.1}"#)?,
            json_message(r#"{"rating":null}"#)?,
        ];
        let batch = decode_test_rows(&schema, &[], messages)?;
        let values = batch.column(0).as_primitive::<Float32Type>();
        assert!(
            values
                .iter()
                .eq([Some(f32::MAX), Some(f32::MIN), Some(0.1), None])
        );
        Ok(())
    }

    #[tokio::test]
    async fn given_a_table_schema_when_opening_should_reject_unsupported_types()
    -> anyhow::Result<()> {
        let warehouse = tempfile::tempdir()?;
        let mut options = Options::new();
        options.set(
            CatalogOptions::WAREHOUSE,
            warehouse
                .path()
                .to_str()
                .context("non-UTF-8 warehouse path")?,
        );
        let catalog = FileSystemCatalog::new(options)?;
        catalog
            .create_database("testing", false, HashMap::new())
            .await?;
        for (table, data_type, unsupported) in table_schema_cases()? {
            let schema = PaimonSchema::builder()
                .column("attributes", data_type)
                .option("bucket", "-1")
                .option("file.format", "parquet")
                .build()?;
            catalog
                .create_table(&Identifier::new("testing", table), schema, false)
                .await?;
            let mut sink = PaimonSink::new(
                1,
                PaimonSinkConfig {
                    warehouse: warehouse.path().to_path_buf(),
                    database: "testing".to_owned(),
                    table: table.to_owned(),
                },
            );
            let result = sink.open().await;
            if let Some(expected_error) = unsupported {
                assert!(
                    matches!(
                        result.as_ref(),
                        Err(Error::Unsupported(reason)) if reason.contains(expected_error)
                    ),
                    "{table}: {result:?}"
                );
            } else {
                result?;
            }
        }
        Ok(())
    }

    #[test]
    fn given_paimon_field_constraints_when_decoding_should_reject_inexact_values()
    -> anyhow::Result<()> {
        for (data_type, invalid, valid) in [
            (Char(CharType::new(2)?), r#""a""#, r#""你🙂""#),
            (Char(CharType::new(2)?), r#""你🙂a""#, r#""你🙂""#),
            (VarChar(VarCharType::new(2)?), r#""你🙂a""#, r#""你🙂""#),
            (Binary(BinaryType::new(2)?), r#""ab""#, r#""ABcd""#),
            (VarBinary(VarBinaryType::new(2)?), r#""abcde""#, r#""Abc""#),
            (Time(TimeType::new(1)?), "1234", "1200"),
            (Time(TimeType::new(0)?), r#""1200""#, r#""1000""#),
            (Time(TimeType::new(1)?), r#""1234""#, r#""+001200""#),
            (
                Time(TimeType::new(3)?),
                r#""00:00:01.1234""#,
                r#""00:00:01.12300""#,
            ),
            (
                Time(TimeType::new(9)?),
                r#""00:00:00.000000001""#,
                r#""00:00:01.12300""#,
            ),
            (Timestamp(TimestampType::new(1)?), "-1234", "-1200"),
            (
                Timestamp(TimestampType::new(3)?),
                r#""2000-01-01T00:00:00.1234Z""#,
                r#""2000-01-01T00:00:00.1230Z""#,
            ),
            (Timestamp(TimestampType::new(4)?), "123456", "123400"),
            (Timestamp(TimestampType::new(8)?), "123456789", "123456780"),
            (
                LocalZonedTimestamp(LocalZonedTimestampType::new(1)?),
                r#""2000-01-01T00:00:00.12+01:00""#,
                r#""2000-01-01T00:00:00.100+01:00""#,
            ),
            (
                map_type(VarChar(VarCharType::new(1)?)),
                r#"{"ab":"value"}"#,
                r#"{"你":"value"}"#,
            ),
            (
                map_type(Time(TimeType::new(1)?)),
                r#"{"1234":"value"}"#,
                r#"{"1200":"value"}"#,
            ),
            (
                Array(ArrayType::new(Map(MapType::new(
                    PaimonDataType::Int(IntType::new()),
                    Time(TimeType::new(1)?),
                )))),
                r#"[{"1":1234}]"#,
                r#"[{"1":1200}]"#,
            ),
        ] {
            let table = PaimonSchema::builder()
                .column("attributes", data_type)
                .build()?;
            let schema = build_target_arrow_schema(table.fields())?;
            let invalid = json_message(&format!(r#"{{"attributes":{invalid}}}"#))?;
            assert!(
                matches!(decode_test_rows(&schema, table.fields(), vec![invalid]), Err(Error::InvalidRecordValue(reason))
                if reason.contains("partition 2 offset 4")),
                "{table:?}"
            );
            let valid = json_message(&format!(r#"{{"attributes":{valid}}}"#))?;
            assert_eq!(
                decode_test_rows(&schema, table.fields(), vec![valid])?.num_rows(),
                1
            );
        }
        Ok(())
    }

    #[test]
    fn given_leap_second_strings_when_decoding_should_reject_them() -> anyhow::Result<()> {
        let timestamp = PaimonDataType::Timestamp(TimestampType::new(3)?);
        for (data_type, invalid, valid) in [
            (
                PaimonDataType::Date(DateType::new()),
                r#""2016-12-31T23:59:60Z""#,
                r#""2016-12-31""#,
            ),
            (
                PaimonDataType::Timestamp(TimestampType::new(0)?),
                r#""2016-12-31T23:59:60Z""#,
                r#""2016-12-31T23:59:59Z""#,
            ),
            (
                timestamp.clone(),
                r#""2016-12-31 235960Z""#,
                r#""2016-12-31 235959Z""#,
            ),
            (
                PaimonDataType::LocalZonedTimestamp(LocalZonedTimestampType::new(3)?),
                r#""2017-01-01T00:59:60.123+01:00""#,
                r#""2017-01-01T00:59:59.123+01:00""#,
            ),
            (
                PaimonDataType::Time(TimeType::new(3)?),
                r#""6:59:60.100 PM""#,
                r#""6:59:59.100 PM""#,
            ),
            (
                map_type(timestamp),
                r#"{"2016-12-31T23:59:60.123Z":"value"}"#,
                r#"{"2016-12-31T23:59:59.123Z":"value"}"#,
            ),
        ] {
            let table = PaimonSchema::builder()
                .column("attributes", data_type)
                .build()?;
            let schema = build_target_arrow_schema(table.fields())?;
            let invalid_row = json_message(&format!(r#"{{"attributes":{invalid}}}"#))?;
            assert!(
                matches!(
                    decode_test_rows(&schema, table.fields(), vec![invalid_row]),
                    Err(Error::InvalidRecordValue(reason)) if reason.contains("leap second") && reason.contains("partition 2 offset 4")
                ),
                "{invalid}"
            );
            let valid_row = json_message(&format!(r#"{{"attributes":{valid}}}"#))?;
            assert_eq!(
                decode_test_rows(&schema, table.fields(), vec![valid_row])?.num_rows(),
                1
            );
        }
        Ok(())
    }

    fn table_schema_cases()
    -> paimon::Result<[(&'static str, PaimonDataType, Option<&'static str>); 9]> {
        let boolean = PaimonDataType::Boolean(BooleanType::new());
        let integer = PaimonDataType::Int(IntType::new());
        let variant = PaimonDataType::Variant(VariantType::new());
        Ok([
            (
                "boolean_key",
                map_type(boolean.clone()),
                Some("MAP key type Boolean"),
            ),
            (
                "list_key",
                map_type(PaimonDataType::Array(ArrayType::new(integer.clone()))),
                Some("MAP key type List"),
            ),
            (
                "nested_boolean_key",
                PaimonDataType::Array(ArrayType::new(map_type(boolean))),
                Some("MAP key type Boolean"),
            ),
            ("integer_key", map_type(integer.clone()), None),
            (
                "variant_column",
                variant.clone(),
                Some("unsupported VARIANT"),
            ),
            (
                "nested_variant",
                PaimonDataType::Row(RowType::new(vec![DataField::new(
                    1,
                    "nested".into(),
                    PaimonDataType::Array(ArrayType::new(PaimonDataType::Map(MapType::new(
                        integer,
                        variant.clone(),
                    )))),
                )])),
                Some("unsupported VARIANT"),
            ),
            (
                "variant_map_key",
                map_type(variant.clone()),
                Some("unsupported VARIANT"),
            ),
            (
                "variant_multiset",
                PaimonDataType::Multiset(MultisetType::new(variant)),
                Some("unsupported VARIANT"),
            ),
            (
                "binary_row",
                PaimonDataType::Row(RowType::new(vec![
                    DataField::new(
                        1,
                        "value".into(),
                        PaimonDataType::VarBinary(VarBinaryType::new(8)?),
                    ),
                    DataField::new(
                        2,
                        "metadata".into(),
                        PaimonDataType::VarBinary(VarBinaryType::new(8)?),
                    ),
                ])),
                None,
            ),
        ])
    }

    fn map_type(key: PaimonDataType) -> PaimonDataType {
        PaimonDataType::Map(MapType::new(
            key,
            PaimonDataType::VarChar(VarCharType::string_type()),
        ))
    }

    fn attributes_schema(data_type: &PaimonDataType) -> paimon::Result<SchemaRef> {
        let data_type = paimon_type_to_arrow(data_type)?;
        Ok(Arc::new(Schema::new(vec![Field::new(
            "attributes",
            data_type,
            true,
        )])))
    }

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new(
            "event_id",
            DataType::Int32,
            false,
        )]))
    }

    fn decimal_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new(
            "amount",
            DataType::Decimal128(22, 2),
            false,
        )]))
    }

    fn temporal_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("day", DataType::Date32, true),
            Field::new("time", DataType::Time32(TimeUnit::Millisecond), true),
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                true,
            ),
            Field::new(
                "timestamp_seconds",
                DataType::Timestamp(TimeUnit::Second, None),
                true,
            ),
        ]))
    }

    fn decode_test_rows(
        schema: &SchemaRef,
        fields: &[DataField],
        messages: Vec<ConsumedMessage>,
    ) -> Result<RecordBatch, Error> {
        match decode_rows(schema, fields, 2, messages)? {
            (_, Some(error)) => Err(error),
            (batch, None) => batch.ok_or(Error::InvalidRecord),
        }
    }

    fn json_message(json: &str) -> Result<ConsumedMessage, Error> {
        JsonStreamDecoder
            .decode(json.as_bytes().to_vec())
            .map(message)
    }

    fn message(payload: Payload) -> ConsumedMessage {
        ConsumedMessage {
            id: 1,
            offset: 4,
            checksum: 0,
            timestamp: 0,
            origin_timestamp: 0,
            headers: None,
            payload,
        }
    }
}
