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
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, OnceLock};

use arrow_array_59::RecordBatch;
use arrow_json_59::reader::{Decoder, ReaderBuilder};
use arrow_schema_59::{ArrowError, DataType, Field, Fields, Schema, SchemaRef};
use async_trait::async_trait;
use iggy_connector_sdk::{
    ConsumedMessage, Error, FlushPartition, MessagesMetadata, Payload, Sink, TopicMetadata,
    sink_connector,
};
use paimon::arrow::build_target_arrow_schema;
use paimon::catalog::Identifier;
use paimon::spec::{CommitKind, DataField, DataType as PaimonDataType, TableType};
use paimon::table::{CommitCallback, CommitCallbackContext, Table, TableCommit, TableWrite};
use paimon::{Catalog, CatalogOptions, FileSystemCatalog, Options};
use serde::{Deserialize, Serialize};
use simd_json::OwnedValue;
use tokio::sync::{Mutex, MutexGuard};
use tracing::{debug, info, warn};

use crate::redelivery::{Append, BatchOrigin, HeldMessages, LastMessage, snapshot_properties};

mod constraints;
mod numeric;
mod options;
mod redelivery;

sink_connector!(PaimonSink);

/// Identifies the destination table in a local Paimon catalog.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaimonSinkConfig {
    /// Stable identity of this logical sink, isolating redelivery from other sinks writing to the same table.
    pub sink_id: String,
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
    at_least_once: bool,
}

impl PaimonSink {
    /// Creates a sink that loads and validates its table on [`Sink::open`].
    #[must_use]
    pub const fn new(id: u32, config: PaimonSinkConfig) -> Self {
        Self {
            id,
            config,
            destination: None,
            at_least_once: false,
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
        let destination = self.destination.as_ref().ok_or(Error::InvalidState)?;
        if !self.at_least_once {
            return Err(Error::InvalidConfigValue(
                "Paimon sink requires at_least_once delivery".to_owned(),
            ));
        }
        if messages.is_empty() {
            return Ok(());
        }
        let origin = BatchOrigin {
            stream: &topic_metadata.stream,
            topic: &topic_metadata.topic,
            partition_id: messages_metadata.partition_id,
        };
        let held = destination
            .held
            .held_count(
                &origin,
                &destination.table,
                &messages,
                &destination.commit_lock,
            )
            .await?;
        let messages = if held == 0 {
            messages
        } else {
            if held == messages.len() {
                destination.ensure_current_table().await?;
            }
            info!(
                "Skipping {held} messages from offset: {} to offset: {} ({origin}) that Paimon table {} already holds",
                messages[0].offset,
                messages[held - 1].offset,
                destination.table.identifier()
            );
            if held == messages.len() {
                return Ok(());
            }
            messages.into_iter().skip(held).collect()
        };
        let (committed_rows, rejection) = destination
            .append_messages(self.id, &origin, messages, MAX_DECODER_BATCH_SIZE)
            .await?;
        if committed_rows > 0 {
            debug!(
                "Paimon sink connector ID: {} committed {} rows from {}/{} partition_id={} current_offset={}",
                self.id,
                committed_rows,
                topic_metadata.stream,
                topic_metadata.topic,
                messages_metadata.partition_id,
                messages_metadata.current_offset
            );
        }
        if let Some(error) = rejection {
            return Err(error);
        }
        Ok(())
    }

    fn requires_at_least_once(&self) -> bool {
        true
    }

    fn enable_at_least_once(&mut self) -> Result<(), Error> {
        self.at_least_once = true;
        Ok(())
    }

    async fn flush(
        &self,
        topic_metadata: &TopicMetadata,
        partitions: &[FlushPartition],
    ) -> Result<(), Error> {
        let destination = self.destination.as_ref().ok_or(Error::InvalidState)?;
        destination.held.flushed(topic_metadata, partitions).await;
        Ok(())
    }

    async fn close(&mut self) -> Result<(), Error> {
        self.destination = None;
        self.at_least_once = false;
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
    held: HeldMessages,
}

impl Destination {
    async fn open(config: &PaimonSinkConfig) -> Result<Self, Error> {
        if config.sink_id.trim().is_empty() {
            return Err(Error::InvalidConfigValue(
                "sink_id must not be empty".to_owned(),
            ));
        }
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
            held: HeldMessages::new(config.sink_id.clone()),
        })
    }

    async fn append_messages(
        &self,
        id: u32,
        origin: &BatchOrigin<'_>,
        messages: Vec<ConsumedMessage>,
        chunk_size: usize,
    ) -> Result<(usize, Option<Error>), Error> {
        let chunk_size = chunk_size.max(1);
        let mut remaining = messages.into_iter();
        let mut rejection = None;
        let committed_rows = {
            let mut active: Option<ActiveWrite<'_>> = None;
            loop {
                let chunk: Vec<_> = remaining.by_ref().take(chunk_size).collect();
                if chunk.is_empty() {
                    break;
                }
                let decoded = match decode_rows(
                    &self.schema,
                    self.table.schema().fields(),
                    origin.partition_id,
                    chunk,
                ) {
                    Ok(decoded) => decoded,
                    Err(error) => {
                        if let Some(mut active) = active {
                            active.writer.close().await;
                        } else {
                            self.ensure_current_table().await?;
                        }
                        return Err(error);
                    }
                };
                if let Some(batch) = decoded.batch {
                    self.write_chunk(&mut active, batch).await?;
                }
                if let Some(error) = decoded.rejection {
                    rejection = Some(error);
                    break;
                }
            }
            if let Some(active) = active {
                self.commit_write(id, origin, active).await?
            } else {
                0
            }
        };
        if rejection.is_some() {
            self.ensure_current_table().await?;
        }
        Ok((committed_rows, rejection))
    }

    async fn write_chunk<'a>(
        &'a self,
        active: &mut Option<ActiveWrite<'a>>,
        batch: DecodedBatch,
    ) -> Result<(), Error> {
        if let Some(state) = active.as_mut() {
            if let Err(error) = state.writer.write_arrow_batch(&batch.records).await {
                state.writer.close().await;
                *active = None;
                return Err(write_error(&error, Error::WriteFailure));
            }
            state.append.merge(batch.append);
            state.rows += batch.records.num_rows();
            return Ok(());
        }
        // Topic tasks share this table. Overlapping optimistic commits can also conflict
        // during Paimon's automatic compaction and indexing.
        let guard = self.commit_lock.lock().await;
        self.ensure_current_table().await?;
        let builder = self.table.new_write_builder();
        let mut writer = builder
            .new_write()
            .map_err(|error| write_error(&error, Error::SchemaMismatch))?;
        let committer = builder
            .try_new_commit()
            .map_err(|error| write_error(&error, Error::TransactionApplyError))?;
        if let Err(error) = writer.write_arrow_batch(&batch.records).await {
            writer.close().await;
            return Err(write_error(&error, Error::WriteFailure));
        }
        *active = Some(ActiveWrite {
            _guard: guard,
            writer,
            committer,
            append: batch.append,
            rows: batch.records.num_rows(),
        });
        Ok(())
    }

    async fn commit_write(
        &self,
        id: u32,
        origin: &BatchOrigin<'_>,
        mut active: ActiveWrite<'_>,
    ) -> Result<usize, Error> {
        let mut committer = active
            .committer
            .with_snapshot_properties(snapshot_properties(
                &self.held.sink_id,
                origin,
                &active.append,
            ));
        let confirmation = Arc::new(AppendConfirmation::default());
        committer
            .add_commit_callback(confirmation.clone())
            .map_err(|error| write_error(&error, Error::TransactionApplyError))?;
        let messages = match active.writer.prepare_commit().await {
            Ok(messages) => messages,
            Err(error) => {
                active.writer.close().await;
                return Err(write_error(&error, Error::WriteFailure));
            }
        };
        // Paimon publishes the append before running automatic compaction and indexing.
        // Retrying a confirmed append would write the same rows under a new commit user.
        if let Err(error) = Box::pin(committer.commit(messages)).await {
            let Some(snapshot_id) = confirmation.snapshot_id.get() else {
                // The snapshot may have been published before the error surfaced; reload on retry.
                self.held.forget().await;
                return Err(write_error(&error, Error::CatalogCommitError));
            };
            warn!(
                "Paimon sink connector ID: {id} committed snapshot {snapshot_id} for table {}, but automatic maintenance failed: {error:?}",
                self.table.identifier()
            );
        }
        self.held
            .committed(
                origin,
                active.append,
                confirmation.snapshot_id.get().copied(),
                confirmation.latest_snapshot_id(),
            )
            .await;
        Ok(active.rows)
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

struct ActiveWrite<'a> {
    _guard: MutexGuard<'a, ()>,
    writer: TableWrite,
    committer: TableCommit,
    append: Append,
    rows: usize,
}

#[derive(Default)]
struct AppendConfirmation {
    snapshot_id: OnceLock<i64>,
    latest_snapshot_id: AtomicI64,
}

impl AppendConfirmation {
    fn latest_snapshot_id(&self) -> Option<i64> {
        let id = self.latest_snapshot_id.load(Ordering::Acquire);
        (id > 0).then_some(id)
    }

    fn record_snapshot(&self, kind: &CommitKind, delta_record_count: Option<i64>, id: i64) {
        if kind == &CommitKind::APPEND && delta_record_count.is_some_and(|count| count > 0) {
            let _snapshot_id = self.snapshot_id.get_or_init(|| id);
            let _initialized = self.latest_snapshot_id.compare_exchange(
                0,
                id,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        } else if let Some(prev) = id.checked_sub(1) {
            // Advance only when maintenance snapshots immediately follow the append.
            let _advanced = self.latest_snapshot_id.compare_exchange(
                prev,
                id,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
    }
}

#[async_trait]
impl CommitCallback for AppendConfirmation {
    async fn call(&self, context: &CommitCallbackContext) -> paimon::Result<()> {
        self.record_snapshot(
            context.snapshot.commit_kind(),
            context.snapshot.delta_record_count(),
            context.snapshot.id(),
        );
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
    message: LastMessage,
    value: OwnedValue,
}

enum DecodeError {
    Schema(String),
    Row(String),
}

struct DecodedBatch {
    records: RecordBatch,
    append: Append,
}

struct DecodedRows {
    batch: Option<DecodedBatch>,
    rejection: Option<Error>,
}

fn decode_rows(
    schema: &SchemaRef,
    table_fields: &[DataField],
    partition_id: u32,
    messages: Vec<ConsumedMessage>,
) -> Result<DecodedRows, Error> {
    let mut prepared = Vec::with_capacity(messages.len());
    let mut rejection = None;
    for message in messages {
        let last = LastMessage::from(&message);
        let Payload::Json(mut value) = message.payload.into_json_document() else {
            rejection = Some(invalid_row(
                partition_id,
                last.offset,
                "Paimon expects a JSON object",
            ));
            break;
        };
        if let Err(reason) = numeric::prepare_row(&mut value, schema.fields())
            .and_then(|()| constraints::validate_row(&value, table_fields))
        {
            rejection = Some(invalid_row(partition_id, last.offset, &reason));
            break;
        }
        prepared.push(PreparedRow {
            message: last,
            value,
        });
    }
    let (Some(first), Some(last)) = (prepared.first(), prepared.last()) else {
        return Ok(DecodedRows {
            batch: None,
            rejection,
        });
    };
    let batch_reason = match decode_batch(schema, &prepared) {
        Ok(records) => {
            return Ok(DecodedRows {
                batch: Some(DecodedBatch {
                    records,
                    append: Append::from_messages(
                        prepared.iter().map(|row| row.message.offset),
                        last.message,
                    ),
                }),
                rejection,
            });
        }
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
        let batch = if index == 0 {
            None
        } else {
            let records =
                decode_batch(schema, &prepared[..index]).map_err(|error| match error {
                    DecodeError::Schema(reason) => Error::SchemaMismatch(reason),
                    DecodeError::Row(reason) => {
                        invalid_batch(partition_id, first.message.offset, &reason)
                    }
                })?;
            Some(DecodedBatch {
                records,
                append: Append::from_messages(
                    prepared[..index].iter().map(|entry| entry.message.offset),
                    prepared[index - 1].message,
                ),
            })
        };
        return Ok(DecodedRows {
            batch,
            rejection: Some(invalid_row(partition_id, row.message.offset, &row_reason)),
        });
    }
    Ok(DecodedRows {
        batch: None,
        rejection: Some(invalid_batch(
            partition_id,
            first.message.offset,
            &batch_reason,
        )),
    })
}

fn decode_batch(schema: &SchemaRef, rows: &[PreparedRow]) -> Result<RecordBatch, DecodeError> {
    let mut decoder =
        json_decoder(schema, rows.len()).map_err(|error| DecodeError::Schema(error.to_string()))?;
    let batch = decoder
        .serialize(rows)
        .and_then(|()| decoder.flush())
        .map_err(|error| DecodeError::Row(sanitize_arrow_error(schema, rows, &error)))?
        .ok_or_else(|| DecodeError::Row("expected a nonempty batch".to_owned()))?;
    numeric::validate_batch(&batch).map_err(DecodeError::Row)?;
    Ok(batch)
}

fn sanitize_arrow_error(schema: &Schema, rows: &[PreparedRow], error: &ArrowError) -> String {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Only Arrow errors produced by JSON row decoding are sanitized specifically"
    )]
    match error {
        ArrowError::JsonError(message) => sanitize_json_error(schema, message),
        ArrowError::ParseError(message) => sanitize_parse_error(schema, rows, message),
        ArrowError::InvalidArgumentError(message)
            if message.starts_with("Found unmasked nulls for non-nullable StructArray field ") =>
        {
            message.clone()
        }
        _ => "failed to decode JSON row".to_owned(),
    }
}

fn sanitize_json_error(schema: &Schema, message: &str) -> String {
    let (prefix_len, field, leaf) = split_field_error(schema, message);
    let prefix = &message[..prefix_len];
    if let Some(reason) = sanitize_json_leaf(field, leaf) {
        return format!("{prefix}{reason}");
    }
    field
        .and_then(|field| expected_type_label(field.data_type()))
        .map_or_else(
            || format!("{prefix}invalid JSON value"),
            |expected| format!("{prefix}invalid value for {expected}"),
        )
}

fn split_field_error<'a>(
    schema: &'a Schema,
    message: &'a str,
) -> (usize, Option<&'a Field>, &'a str) {
    let mut rest = message;
    let mut fields = Some(schema.fields());
    let mut current_field = None;
    while let Some(after_prefix) = rest.strip_prefix("whilst decoding field '") {
        let Some((field, tail)) = fields.and_then(|current_fields| {
            current_fields.iter().find_map(|field| {
                after_prefix
                    .strip_prefix(field.name())?
                    .strip_prefix("': ")
                    .map(|tail| (field.as_ref(), tail))
            })
        }) else {
            break;
        };
        current_field = Some(field);
        fields = child_struct_fields(field.data_type());
        rest = tail;
    }
    (message.len() - rest.len(), current_field, rest)
}

fn child_struct_fields(data_type: &DataType) -> Option<&Fields> {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Only nested container types can wrap a child struct"
    )]
    match data_type {
        DataType::Struct(fields) => Some(fields),
        DataType::List(item) | DataType::FixedSizeList(item, _) => {
            child_struct_fields(item.data_type())
        }
        DataType::Map(entries, _) => {
            let DataType::Struct(fields) = entries.data_type() else {
                return None;
            };
            let [_, value] = fields.as_ref() else {
                return None;
            };
            child_struct_fields(value.data_type())
        }
        _ => None,
    }
}

fn sanitize_json_leaf(field: Option<&Field>, leaf: &str) -> Option<String> {
    if leaf.starts_with("failed to parse ") {
        return Some(
            field
                .and_then(|field| expected_type_label(field.data_type()))
                .map_or_else(
                    || "failed to parse value".to_owned(),
                    |expected| format!("failed to parse value as {expected}"),
                ),
        );
    }
    if let Some(rest) = leaf.strip_prefix("expected ")
        && let Some((expected, _)) = rest.split_once(" got ")
    {
        let expected = match expected {
            "primitive" | "decimal" => field
                .and_then(|field| expected_type_label(field.data_type()))
                .unwrap_or_else(|| expected.to_owned()),
            "null"
            | "{"
            | "field name"
            | "["
            | "string"
            | "binary data encoded as string"
            | "boolean" => expected.to_owned(),
            _ => return None,
        };
        return Some(format!("expected {expected}"));
    }
    if leaf.starts_with("invalid hex encoding in binary data") {
        return Some("invalid hex encoding in binary data".to_owned());
    }
    if leaf.starts_with("column '") && leaf.ends_with("' missing from schema") {
        return Some("unknown field in JSON object".to_owned());
    }
    if leaf.starts_with("Encountered unmasked nulls in non-nullable StructArray child: ")
        || leaf.starts_with("Incorrect number of elements for FixedSizeList, expected ")
        || leaf.starts_with("offset overflow decoding ")
        || leaf.starts_with("FieldTapePositions buffer size overflow")
        || leaf.starts_with("found extra columns for ")
        || (leaf.starts_with("found ") && leaf.ends_with(" fields"))
    {
        return Some(leaf.to_owned());
    }
    None
}

fn sanitize_parse_error(schema: &Schema, rows: &[PreparedRow], message: &str) -> String {
    let (prefix, expected) = match rows {
        [row] => locate_parse_error_field(schema.fields(), &row.value).map_or_else(
            || (String::new(), None),
            |(path, field)| {
                let mut prefix = String::new();
                for name in path {
                    prefix.push_str("whilst decoding field '");
                    prefix.push_str(name);
                    prefix.push_str("': ");
                }
                (prefix, expected_type_label(field.data_type()))
            },
        ),
        _ => (String::new(), None),
    };
    let detail = if message.ends_with(" would overflow 64-bit signed nanoseconds") {
        expected.map_or_else(
            || "timestamp overflows 64-bit signed nanoseconds".to_owned(),
            |expected| format!("timestamp overflows {expected}"),
        )
    } else if message.starts_with("parse decimal overflow") {
        expected.map_or_else(
            || "decimal value overflows column precision".to_owned(),
            |expected| format!("decimal value overflows {expected}"),
        )
    } else if message.starts_with("can't parse the string value ")
        && message.ends_with(" to decimal")
    {
        expected.map_or_else(
            || "failed to parse value as decimal".to_owned(),
            |expected| format!("failed to parse value as {expected}"),
        )
    } else {
        expected.map_or_else(
            || "failed to parse value".to_owned(),
            |expected| format!("failed to parse value as {expected}"),
        )
    };
    format!("{prefix}{detail}")
}

fn locate_parse_error_field<'a>(
    fields: &'a Fields,
    value: &OwnedValue,
) -> Option<(Vec<&'a str>, &'a Field)> {
    let OwnedValue::Object(columns) = value else {
        return None;
    };
    for field in fields {
        if !columns.contains_key(field.name().as_str()) {
            continue;
        }
        let single = Arc::new(Schema::new(vec![Arc::clone(field)]));
        let Ok(mut decoder) = ReaderBuilder::new(single)
            .with_strict_mode(false)
            .with_batch_size(1)
            .build_decoder()
        else {
            continue;
        };
        if matches!(
            decoder
                .serialize(std::slice::from_ref(value))
                .and_then(|()| decoder.flush()),
            Err(ArrowError::ParseError(_))
        ) {
            if let DataType::Struct(children) = field.data_type()
                && let Some(nested) = columns.get(field.name().as_str())
                && let Some((mut path, leaf)) = locate_parse_error_field(children, nested)
            {
                path.insert(0, field.name().as_str());
                return Some((path, leaf));
            }
            return Some((vec![field.name().as_str()], field.as_ref()));
        }
    }
    None
}

fn expected_type_label(data_type: &DataType) -> Option<String> {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Scalar and map types format directly; list containers unwrap to their element type"
    )]
    match data_type {
        DataType::List(item) | DataType::FixedSizeList(item, _) => {
            expected_type_label(item.data_type())
        }
        DataType::Struct(_) => None,
        other => Some(format_data_type(other)),
    }
}

fn format_data_type(data_type: &DataType) -> String {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Only nested types need compact formatting; scalars use Arrow Display"
    )]
    match data_type {
        DataType::List(item) => format!("List<{}>", format_data_type(item.data_type())),
        DataType::FixedSizeList(item, len) => {
            format!(
                "FixedSizeList<{}; {len}>",
                format_data_type(item.data_type())
            )
        }
        DataType::Map(entries, _) => {
            if let DataType::Struct(fields) = entries.data_type()
                && let [key, value] = fields.as_ref()
            {
                format!(
                    "Map<{}, {}>",
                    format_data_type(key.data_type()),
                    format_data_type(value.data_type()),
                )
            } else {
                "Map".to_owned()
            }
        }
        DataType::Struct(_) => "Struct".to_owned(),
        other => other.to_string(),
    }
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
    use futures::TryStreamExt;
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
    fn given_commit_callbacks_when_recording_snapshots_should_advance_only_contiguously() {
        for maintenance in [CommitKind::COMPACT, CommitKind::APPEND] {
            for (id, expected) in [(2, 2), (3, 1)] {
                let confirmation = AppendConfirmation::default();
                confirmation.record_snapshot(&CommitKind::APPEND, Some(3), 1);
                confirmation.record_snapshot(&maintenance, Some(0), id);
                assert_eq!(confirmation.snapshot_id.get().copied(), Some(1));
                assert_eq!(confirmation.latest_snapshot_id(), Some(expected));
            }
        }
    }

    #[test]
    fn given_an_append_without_positive_delta_when_recording_should_not_confirm_data() {
        for delta in [None, Some(0), Some(-1)] {
            let confirmation = AppendConfirmation::default();
            confirmation.record_snapshot(&CommitKind::APPEND, delta, 1);
            assert_eq!(confirmation.snapshot_id.get(), None);
        }
    }

    #[tokio::test]
    async fn given_a_blank_sink_id_when_opening_should_reject_it() {
        for sink_id in ["", "  \t"] {
            let config = PaimonSinkConfig {
                sink_id: sink_id.to_owned(),
                warehouse: PathBuf::from("/tmp/test"),
                database: "poc".to_owned(),
                table: "events".to_owned(),
            };
            assert!(matches!(
                Destination::open(&config).await,
                Err(Error::InvalidConfigValue(reason)) if reason == "sink_id must not be empty"
            ));
        }
    }

    #[test]
    fn given_an_unknown_plugin_option_when_deserializing_should_reject_it() {
        let error = serde_json::from_str::<PaimonSinkConfig>(
            r#"{"sink_id":"paimon_sink","warehouse":"/tmp/test","database":"poc","table":"events","unknown_option":"typo"}"#,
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
    fn given_an_unknown_field_when_decoding_should_reject_it() -> anyhow::Result<()> {
        let table = PaimonSchema::builder()
            .column("event_id", PaimonDataType::Int(IntType::new()))
            .column(
                "nested",
                PaimonDataType::Row(RowType::new(vec![DataField::new(
                    2,
                    "inner".into(),
                    PaimonDataType::Int(IntType::new()),
                )])),
            )
            .build()?;
        let schema = build_target_arrow_schema(table.fields())?;
        for (json, expected, forbidden) in [
            (
                r#"{"event_id":1,"unexpected":true}"#,
                "JSON at partition 2 offset 4: unknown field in JSON object",
                &["unexpected"][..],
            ),
            (
                r#"{"nested":{"alice@example.test":{"private":"hidden"}}}"#,
                "JSON at partition 2 offset 4: whilst decoding field 'nested': unknown field in JSON object",
                &["alice@example.test", "private", "hidden"][..],
            ),
            (
                r#"{"nested":{"CANARYSECRET': expected Int32":1}}"#,
                "JSON at partition 2 offset 4: whilst decoding field 'nested': unknown field in JSON object",
                &["CANARYSECRET", "Int32"][..],
            ),
        ] {
            let error =
                decode_test_rows(&schema, table.fields(), vec![json_message(json)?]).unwrap_err();
            let Error::InvalidRecordValue(reason) = error else {
                panic!("expected InvalidRecordValue for {json}, got {error:?}");
            };
            assert_eq!(reason, expected, "{json}");
            for needle in forbidden {
                assert!(!reason.contains(needle), "{json}: leaked {needle:?}");
            }
        }
        Ok(())
    }

    #[test]
    fn given_a_missing_non_nullable_paimon_column_when_decoding_should_reject_it()
    -> anyhow::Result<()> {
        let required_id = PaimonDataType::Int(IntType::new()).copy_with_nullable(false)?;
        let table = PaimonSchema::builder()
            .column("event_id", required_id)
            .column("label", VarChar(VarCharType::string_type()))
            .build()?;
        let schema = build_target_arrow_schema(table.fields())?;
        for json in [
            r#"{"label":"hello"}"#,
            r#"{"event_id":null,"label":"hello"}"#,
        ] {
            let error =
                decode_test_rows(&schema, table.fields(), vec![json_message(json)?]).unwrap_err();
            assert!(
                matches!(error, Error::InvalidRecordValue(reason)
                    if reason.starts_with("JSON at partition 2 offset 4: ") && reason.contains("event_id")),
                "{json}"
            );
        }
        Ok(())
    }

    #[test]
    fn given_rejected_values_when_decoding_should_omit_values_from_the_error() -> anyhow::Result<()>
    {
        let table = PaimonSchema::builder()
            .column("event_id", PaimonDataType::Int(IntType::new()))
            .column("label", VarChar(VarCharType::string_type()))
            .column("amount", PaimonDataType::Decimal(DecimalType::new(5, 2)?))
            .column("ts", Timestamp(TimestampType::new(0)?))
            .column("ts_ns", Timestamp(TimestampType::new(9)?))
            .column("raw", VarBinary(VarBinaryType::new(8)?))
            .column(
                "nested",
                PaimonDataType::Row(RowType::new(vec![DataField::new(
                    10,
                    "inner".into(),
                    PaimonDataType::Int(IntType::new()),
                )])),
            )
            .build()?;
        let schema = build_target_arrow_schema(table.fields())?;
        for (json, required, forbidden) in [
            (
                r#"{"event_id":"secret-val\" as FakeType"}"#,
                &["partition 2 offset 4", "event_id", "Int32"][..],
                &["secret-val", "FakeType"][..],
            ),
            (
                r#"{"event_id":{"ssn":"123-45-6789"}}"#,
                &["partition 2 offset 4", "event_id", "Int32"][..],
                &["ssn", "123-45-6789"][..],
            ),
            (
                r#"{"label":{"secret":"tok"}}"#,
                &["partition 2 offset 4", "label", "expected string"][..],
                &["secret", "tok"][..],
            ),
            (
                r#"{"ts":"secret-ts\" as Int32"}"#,
                &["partition 2 offset 4", "ts", "Timestamp(s)"][..],
                &["secret-ts", "Int32"][..],
            ),
            (
                r#"{"ts_ns":"3000-01-01T00:00:00Z"}"#,
                &[
                    "partition 2 offset 4",
                    "ts_ns",
                    "timestamp overflows Timestamp(ns)",
                ][..],
                &["3000-01-01"][..],
            ),
            (
                r#"{"nested":{"inner":{"secret":"tok"}}}"#,
                &["partition 2 offset 4", "nested", "inner", "Int32"][..],
                &["secret", "tok"][..],
            ),
            (
                r#"{"raw":"0f0z"}"#,
                &[
                    "partition 2 offset 4",
                    "raw",
                    "invalid hex encoding in binary data",
                ][..],
                &["0x7a", "0f0z"][..],
            ),
            (
                r#"{"amount":999999999}"#,
                &[
                    "partition 2 offset 4",
                    "amount",
                    "decimal value overflows Decimal128(5, 2)",
                ][..],
                &["999999999"][..],
            ),
            (
                r#"[{"secret":"tok"}]"#,
                &["partition 2 offset 4", "expected {"][..],
                &["secret", "tok"][..],
            ),
        ] {
            let error =
                decode_test_rows(&schema, table.fields(), vec![json_message(json)?]).unwrap_err();
            let Error::InvalidRecordValue(reason) = error else {
                panic!("expected InvalidRecordValue for {json}, got {error:?}");
            };
            for needle in required {
                assert!(
                    reason.contains(needle),
                    "{json}: expected {needle:?} in {reason:?}"
                );
            }
            for needle in forbidden {
                assert!(
                    !reason.contains(needle),
                    "{json}: unexpected {needle:?} in {reason:?}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn given_parse_errors_across_multiple_or_nested_columns_when_decoding_should_name_the_exact_field_and_type()
    -> anyhow::Result<()> {
        let table = PaimonSchema::builder()
            .column("amount_a", PaimonDataType::Decimal(DecimalType::new(5, 2)?))
            .column("amount_b", PaimonDataType::Decimal(DecimalType::new(6, 2)?))
            .column("ts_ns_a", Timestamp(TimestampType::new(9)?))
            .column("ts_ns_b", Timestamp(TimestampType::new(9)?))
            .column(
                "nested",
                PaimonDataType::Row(RowType::new(vec![DataField::new(
                    10,
                    "sub_amount".into(),
                    PaimonDataType::Decimal(DecimalType::new(4, 1)?),
                )])),
            )
            .build()?;
        let schema = build_target_arrow_schema(table.fields())?;
        for (json, expected, forbidden) in [
            (
                r#"{"amount_a":1,"amount_b":999999999}"#,
                "JSON at partition 2 offset 4: whilst decoding field 'amount_b': decimal value overflows Decimal128(6, 2)",
                "999999999",
            ),
            (
                r#"{"ts_ns_a":"2020-01-01T00:00:00Z","ts_ns_b":"3000-01-01T00:00:00Z"}"#,
                "JSON at partition 2 offset 4: whilst decoding field 'ts_ns_b': timestamp overflows Timestamp(ns)",
                "3000-01-01",
            ),
            (
                r#"{"nested":{"sub_amount":999999}}"#,
                "JSON at partition 2 offset 4: whilst decoding field 'nested': whilst decoding field 'sub_amount': decimal value overflows Decimal128(4, 1)",
                "999999",
            ),
        ] {
            let error =
                decode_test_rows(&schema, table.fields(), vec![json_message(json)?]).unwrap_err();
            let Error::InvalidRecordValue(reason) = error else {
                panic!("expected InvalidRecordValue for {json}, got {error:?}");
            };
            assert_eq!(reason, expected, "{json}");
            assert!(!reason.contains(forbidden), "{json}: leaked {forbidden:?}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn given_a_multi_chunk_batch_when_appending_should_commit_once_and_commit_valid_prefix_across_chunks()
    -> anyhow::Result<()> {
        let warehouse = tempfile::tempdir()?;
        let config = create_event_table(warehouse.path()).await?;
        let destination = Destination::open(&config).await?;
        let origin = BatchOrigin {
            stream: "events",
            topic: "incoming",
            partition_id: 0,
        };

        let first_batch = (0_u32..5)
            .map(|offset| event_message(u64::from(offset), i32::try_from(offset + 1)?))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let (first_rows, first_rejection) = destination
            .append_messages(1, &origin, first_batch, 2)
            .await?;
        assert_eq!(first_rows, 5);
        assert!(first_rejection.is_none());
        assert_eq!(
            snapshot_bounds(&destination.table).await?,
            vec![("0".to_owned(), "4".to_owned(), None)]
        );
        assert_eq!(read_event_ids(&destination.table).await?, [1, 2, 3, 4, 5]);

        let mut second_batch = vec![
            event_message(5, 6)?,
            event_message(6, 7)?,
            event_message(7, 8)?,
            json_message(r#"{"event_id":{"secret":"bad"}}"#)?,
            event_message(9, 10)?,
        ];
        second_batch[3].offset = 8;
        let (second_rows, second_rejection) = destination
            .append_messages(1, &origin, second_batch, 2)
            .await?;
        assert_eq!(second_rows, 3);
        assert!(
            matches!(second_rejection, Some(Error::InvalidRecordValue(reason))
                if reason.starts_with("JSON at partition 0 offset 8: ")
                    && reason.contains("event_id")
                    && !reason.contains("secret"))
        );
        assert_eq!(
            snapshot_bounds(&destination.table).await?,
            vec![
                ("0".to_owned(), "4".to_owned(), None),
                ("5".to_owned(), "7".to_owned(), None),
            ]
        );
        assert_eq!(
            read_event_ids(&destination.table).await?,
            [1, 2, 3, 4, 5, 6, 7, 8]
        );

        let mut third_batch = vec![
            event_message(10, 11)?,
            event_message(11, 12)?,
            json_message(r#"{"event_id":"secret"}"#)?,
        ];
        third_batch[2].offset = 12;
        let (third_rows, third_rejection) = destination
            .append_messages(1, &origin, third_batch, 2)
            .await?;
        assert_eq!(third_rows, 2);
        assert!(
            matches!(third_rejection, Some(Error::InvalidRecordValue(reason))
            if reason.starts_with("JSON at partition 0 offset 12: ") && !reason.contains("secret"))
        );
        assert_eq!(snapshot_bounds(&destination.table).await?.len(), 3);

        let mut fourth_batch = vec![
            json_message(r#"{"event_id":"secret"}"#)?,
            event_message(14, 15)?,
        ];
        fourth_batch[0].offset = 13;
        let (fourth_rows, fourth_rejection) = destination
            .append_messages(1, &origin, fourth_batch, 2)
            .await?;
        assert_eq!(fourth_rows, 0);
        assert!(
            matches!(fourth_rejection, Some(Error::InvalidRecordValue(reason))
            if reason.starts_with("JSON at partition 0 offset 13: "))
        );
        assert_eq!(snapshot_bounds(&destination.table).await?.len(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn given_more_than_one_chunk_when_consuming_should_commit_all_rows_in_one_snapshot()
    -> anyhow::Result<()> {
        let warehouse = tempfile::tempdir()?;
        let config = create_event_table(warehouse.path()).await?;
        let mut sink = PaimonSink::new(1, config);
        sink.open().await?;
        sink.enable_at_least_once()?;

        let total = MAX_DECODER_BATCH_SIZE + 5;
        let messages = (0..total)
            .map(|index| event_message(u64::try_from(index)?, i32::try_from(index + 1)?))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let topic = TopicMetadata {
            stream: "events".to_owned(),
            topic: "incoming".to_owned(),
        };
        let metadata = MessagesMetadata {
            partition_id: 0,
            current_offset: u64::try_from(total - 1)?,
            schema: iggy_connector_sdk::Schema::Json,
        };
        sink.consume(&topic, metadata, messages).await?;

        let table = &sink
            .destination
            .as_ref()
            .context("sink should stay open")?
            .table;
        assert_eq!(
            snapshot_bounds(table).await?,
            vec![("0".to_owned(), (total - 1).to_string(), None)]
        );
        let ids = read_event_ids(table).await?;
        assert_eq!(ids.len(), total);
        assert_eq!(ids.first().copied(), Some(1));
        assert_eq!(ids.last().copied(), Some(i32::try_from(total)?));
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
            let decoded = decode_rows(&schema, table.fields(), 2, messages)?;
            let batch = decoded.batch.context("expected a valid prefix")?.records;
            assert_eq!(
                batch
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .values()
                    .as_ref(),
                &[1]
            );
            assert!(
                matches!(&decoded.rejection, Some(Error::InvalidRecordValue(text))
                if text.starts_with("JSON at partition 2 offset 5: ") && text.contains(reason)),
                "{:?}",
                decoded.rejection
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
        let decoded = decode_rows(&schema, table.fields(), 2, messages)?;
        assert_eq!(
            decoded
                .batch
                .context("expected a valid prefix")?
                .records
                .num_rows(),
            1
        );
        assert!(
            matches!(decoded.rejection, Some(Error::InvalidRecordValue(reason))
            if reason.starts_with("JSON at partition 2 offset 5: ") && reason.contains("event_id"))
        );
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
            let decoded = decode_rows(&test_schema(), &[], 2, messages)?;
            assert!(decoded.batch.is_none());
            assert!(
                matches!(decoded.rejection, Some(Error::InvalidRecordValue(reason))
                if reason.starts_with("JSON at partition 2 offset 4: "))
            );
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
                    sink_id: "paimon_sink".to_owned(),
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
        let decoded = decode_rows(schema, fields, 2, messages)?;
        if let Some(error) = decoded.rejection {
            return Err(error);
        }
        decoded
            .batch
            .map(|batch| batch.records)
            .ok_or(Error::InvalidRecord)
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

    fn event_message(offset: u64, event_id: i32) -> anyhow::Result<ConsumedMessage> {
        let mut msg = json_message(&format!(r#"{{"event_id":{event_id}}}"#))?;
        msg.id = u128::from(offset) + 1;
        msg.offset = offset;
        msg.timestamp = offset + 100;
        Ok(msg)
    }

    async fn snapshot_bounds(
        table: &Table,
    ) -> anyhow::Result<Vec<(String, String, Option<String>)>> {
        let manager = table.snapshot_manager();
        let mut bounds = Vec::new();
        for id in manager.list_all_ids().await? {
            let snapshot = manager.get_snapshot(id).await?;
            let properties = snapshot
                .properties()
                .context("expected snapshot properties")?;
            bounds.push((
                properties
                    .get("iggy.first-offset")
                    .context("missing first-offset")?
                    .clone(),
                properties
                    .get("iggy.last-offset")
                    .context("missing last-offset")?
                    .clone(),
                properties.get("iggy.offset-ranges").cloned(),
            ));
        }
        Ok(bounds)
    }

    async fn create_event_table(warehouse: &std::path::Path) -> anyhow::Result<PaimonSinkConfig> {
        let mut options = Options::new();
        options.set(
            CatalogOptions::WAREHOUSE,
            warehouse.to_str().context("non-UTF-8 warehouse path")?,
        );
        let catalog = FileSystemCatalog::new(options)?;
        catalog
            .create_database("testing", false, HashMap::new())
            .await?;
        let schema = PaimonSchema::builder()
            .column("event_id", PaimonDataType::Int(IntType::new()))
            .option("bucket", "-1")
            .option("file.format", "parquet")
            .build()?;
        catalog
            .create_table(&Identifier::new("testing", "events"), schema, false)
            .await?;
        Ok(PaimonSinkConfig {
            sink_id: "paimon_sink".to_owned(),
            warehouse: warehouse.to_path_buf(),
            database: "testing".to_owned(),
            table: "events".to_owned(),
        })
    }

    async fn read_event_ids(table: &Table) -> anyhow::Result<Vec<i32>> {
        let builder = table.new_read_builder();
        let plan = builder.new_scan().plan().await?;
        let batches: Vec<RecordBatch> = builder
            .new_read()?
            .to_arrow(plan.splits())?
            .try_collect()
            .await?;
        let mut ids = Vec::new();
        for batch in batches {
            ids.extend(batch.column(0).as_primitive::<Int32Type>().iter().flatten());
        }
        ids.sort_unstable();
        Ok(ids)
    }
}
