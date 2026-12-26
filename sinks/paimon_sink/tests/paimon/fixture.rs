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

use std::collections::HashMap;
use std::path::Path;

use anyhow::{Context, Result};
use arrow_array_59::cast::AsArray;
use arrow_array_59::types::Int32Type;
use arrow_array_59::{
    Array, Date32Array, Decimal128Array, FixedSizeListArray, Float32Array, Int32Array, RecordBatch,
    StringArray, Time32MillisecondArray, TimestampSecondArray,
};
use async_trait::async_trait;
use futures::TryStreamExt;
use iggy::prelude::{
    IggyClient, IggyMessage, Partitioning, StreamClient, StreamCreateOptions, TopicClient,
    TopicCreateOptions,
};
use iggy_common::{Durability, MessageClient};
use iggy_connector_paimon_sink::PaimonSinkConfig;
use integration::harness::{TestBinaryError, TestFixture, seeds};
use paimon::catalog::Identifier;
use paimon::spec::{
    ArrayType, DataType, DateType, DecimalType, FloatType, IntType, MultisetType, Schema,
    SchemaChange, TimeType, TimestampType, VarCharType, VectorType,
};
use paimon::table::Table;
use paimon::table::referenced_files::collect_referenced_files_summary;
use paimon::{Catalog, CatalogOptions, FileSystemCatalog, Options};
use tempfile::TempDir;

use super::CONSUMER_GROUP;

const DATABASE: &str = "poc";
const TABLE: &str = "events";
pub const PARTITIONS: u32 = 4;
pub const ROWS_PER_PARTITION: u16 = 20;

pub type Row = (i32, Option<String>);

pub struct PaimonFixture {
    warehouse: TempDir,
}

impl PaimonFixture {
    pub async fn new(table_options: &[(&str, &str)]) -> Result<Self> {
        let schema = Schema::builder()
            .column("event_id", DataType::Int(IntType::new()))
            .column("label", DataType::VarChar(VarCharType::string_type()))
            .column("code", DataType::VarChar(VarCharType::new(2)?))
            .column("amount", DataType::Decimal(DecimalType::new(22, 2)?))
            .column("small_amount", DataType::Decimal(DecimalType::new(3, 2)?))
            .column("rating", DataType::Float(FloatType::new()))
            .column("day", DataType::Date(DateType::new()))
            .column("time", DataType::Time(TimeType::new(3)?))
            .column("timestamp", DataType::Timestamp(TimestampType::new(0)?))
            .column(
                "embedding",
                DataType::Vector(VectorType::new(2, DataType::Int(IntType::new()))?),
            )
            .column(
                "features",
                DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
            )
            .column(
                "bag",
                DataType::Multiset(MultisetType::new(DataType::VarChar(
                    VarCharType::string_type(),
                ))),
            )
            .options(
                table_options
                    .iter()
                    .map(|(key, value)| (key.to_string(), value.to_string())),
            )
            .option("bucket", "-1")
            .option("file.format", "parquet")
            .build()?;
        Self::with_schema(schema).await
    }

    pub async fn with_schema(schema: Schema) -> Result<Self> {
        let warehouse = tempfile::tempdir()?;
        let catalog = catalog(warehouse.path())?;
        catalog
            .create_database(DATABASE, false, HashMap::new())
            .await?;
        catalog
            .create_table(&Identifier::new(DATABASE, TABLE), schema, false)
            .await?;
        Ok(Self { warehouse })
    }

    pub fn sink_config(&self) -> PaimonSinkConfig {
        self.sink_config_with_id("paimon_sink")
    }

    pub fn sink_config_with_id(&self, sink_id: &str) -> PaimonSinkConfig {
        PaimonSinkConfig {
            sink_id: sink_id.to_owned(),
            warehouse: self.warehouse.path().to_path_buf(),
            database: DATABASE.to_owned(),
            table: TABLE.to_owned(),
        }
    }

    pub async fn rows(&self) -> Result<Vec<Row>> {
        let mut rows = Vec::new();
        for batch in self.batches().await? {
            let ids = batch
                .column_by_name("event_id")
                .and_then(|column| column.as_any().downcast_ref::<Int32Array>())
                .context("expected an Int32 event_id column")?;
            let labels = batch
                .column_by_name("label")
                .and_then(|column| column.as_any().downcast_ref::<StringArray>())
                .context("expected a UTF-8 label column")?;
            for (id, label) in ids.iter().zip(labels.iter()) {
                rows.push((
                    id.context("expected a non-null event_id")?,
                    label.map(str::to_owned),
                ));
            }
        }
        rows.sort_unstable();
        Ok(rows)
    }

    pub async fn counts(&self) -> Result<HashMap<String, i32>> {
        let mut counts = HashMap::new();
        for batch in self.batches().await? {
            let bags = batch.column_by_name("bag").context("missing bag")?.as_map();
            let keys = bags.keys().as_string::<i32>();
            let values = bags.values().as_primitive::<Int32Type>();
            for (key, count) in keys.iter().zip(values.iter()) {
                counts.insert(
                    key.context("null key")?.to_owned(),
                    count.context("null count")?,
                );
            }
        }
        Ok(counts)
    }

    pub async fn decimal_rows(&self, name: &str) -> Result<Vec<(i32, Option<i128>)>> {
        let mut rows = Vec::new();
        for batch in self.batches().await? {
            let ids = batch
                .column_by_name("event_id")
                .and_then(|column| column.as_any().downcast_ref::<Int32Array>())
                .context("expected an Int32 event_id column")?;
            let column = batch
                .column_by_name(name)
                .and_then(|column| column.as_any().downcast_ref::<Decimal128Array>())
                .with_context(|| format!("expected a Decimal128 {name} column"))?;
            for (id, amount) in ids.iter().zip(column.iter()) {
                rows.push((id.context("expected a non-null event_id")?, amount));
            }
        }
        rows.sort_unstable_by_key(|(id, _)| *id);
        Ok(rows)
    }

    pub async fn ratings(&self) -> Result<Vec<f32>> {
        let mut ratings = Vec::new();
        for batch in self.batches().await? {
            let column = batch
                .column_by_name("rating")
                .and_then(|column| column.as_any().downcast_ref::<Float32Array>())
                .context("expected a Float32 rating column")?;
            ratings.extend(column.iter().flatten());
        }
        ratings.sort_unstable_by(f32::total_cmp);
        Ok(ratings)
    }

    pub async fn strings(&self, name: &str) -> Result<Vec<String>> {
        let mut values = Vec::new();
        for batch in self.batches().await? {
            let column = batch
                .column_by_name(name)
                .and_then(|column| column.as_any().downcast_ref::<StringArray>())
                .with_context(|| format!("expected a UTF-8 {name} column"))?;
            values.extend(column.iter().flatten().map(str::to_owned));
        }
        Ok(values)
    }

    pub async fn temporal_rows(&self) -> Result<Vec<(i32, i32, i64)>> {
        let mut rows = Vec::new();
        for batch in self.batches().await? {
            let days = batch
                .column_by_name("day")
                .and_then(|column| column.as_any().downcast_ref::<Date32Array>())
                .context("expected a Date32 day column")?;
            let times = batch
                .column_by_name("time")
                .and_then(|column| column.as_any().downcast_ref::<Time32MillisecondArray>())
                .context("expected a Time32Millisecond time column")?;
            let timestamps = batch
                .column_by_name("timestamp")
                .and_then(|column| column.as_any().downcast_ref::<TimestampSecondArray>())
                .context("expected a TimestampSecond timestamp column")?;
            for ((day, time), timestamp) in days.iter().zip(times.iter()).zip(timestamps.iter()) {
                rows.push((
                    day.context("expected a non-null day")?,
                    time.context("expected a non-null time")?,
                    timestamp.context("expected a non-null timestamp")?,
                ));
            }
        }
        rows.sort_unstable();
        Ok(rows)
    }

    pub async fn vector_rows(&self) -> Result<Vec<(i32, Option<Vec<i32>>)>> {
        let mut rows = Vec::new();
        for batch in self.batches().await? {
            let ids = batch
                .column_by_name("event_id")
                .and_then(|column| column.as_any().downcast_ref::<Int32Array>())
                .context("expected an Int32 event_id column")?;
            let vectors = batch
                .column_by_name("embedding")
                .and_then(|column| column.as_any().downcast_ref::<FixedSizeListArray>())
                .context("expected a FixedSizeList embedding column")?;
            for (index, id) in ids.iter().enumerate() {
                let vector = if vectors.is_null(index) {
                    None
                } else {
                    let values = vectors.value(index);
                    let elements = values
                        .as_primitive_opt::<Int32Type>()
                        .context("expected Int32 embedding elements")?;
                    Some(
                        elements
                            .iter()
                            .map(|element| element.context("expected a non-null embedding element"))
                            .collect::<Result<Vec<_>>>()?,
                    )
                };
                rows.push((id.context("expected a non-null event_id")?, vector));
            }
        }
        rows.sort_unstable();
        Ok(rows)
    }

    pub async fn parquet_files(&self) -> Result<Vec<String>> {
        Ok(self
            .files()
            .await?
            .into_iter()
            .filter(|path| path.ends_with(".parquet"))
            .collect())
    }

    pub async fn referenced_data_files(&self) -> Result<i64> {
        let table = self.table().await?;
        // Older snapshots still reference the inputs of successful compactions.
        let summaries = collect_referenced_files_summary(
            table.file_io(),
            table.location(),
            table.schema().partition_keys(),
            table.schema().fields(),
        )
        .await?;
        Ok(summaries[0].data_file_count)
    }

    pub async fn files(&self) -> Result<Vec<String>> {
        let table = self.table().await?;
        let mut files = table
            .file_io()
            .list_status_recursive(table.location())
            .await?
            .into_iter()
            .filter(|entry| !entry.is_dir)
            .map(|entry| entry.path)
            .collect::<Vec<_>>();
        files.sort_unstable();
        Ok(files)
    }

    pub async fn alter_table(&self, change: SchemaChange) -> Result<()> {
        catalog(self.warehouse.path())?
            .alter_table(&Identifier::new(DATABASE, TABLE), vec![change], false)
            .await?;
        Ok(())
    }

    pub async fn replace_table(&self) -> Result<()> {
        let catalog = catalog(self.warehouse.path())?;
        let identifier = Identifier::new(DATABASE, TABLE);
        catalog.drop_table(&identifier, false).await?;
        let schema = Schema::builder()
            .column("event_id", DataType::Int(IntType::new()))
            .option("bucket", "-1")
            .option("file.format", "parquet")
            .build()?;
        catalog.create_table(&identifier, schema, false).await?;
        Ok(())
    }

    pub async fn table(&self) -> Result<Table> {
        Ok(catalog(self.warehouse.path())?
            .get_table(&Identifier::new(DATABASE, TABLE))
            .await?)
    }

    async fn batches(&self) -> Result<Vec<RecordBatch>> {
        let table = self.table().await?;
        let builder = table.new_read_builder();
        let plan = builder.new_scan().plan().await?;
        Ok(builder
            .new_read()?
            .to_arrow(plan.splits())?
            .try_collect()
            .await?)
    }
}

#[async_trait]
impl TestFixture for PaimonFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Self::new(&[])
            .await
            .map_err(|error| fixture_setup_error(&error))
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        HashMap::from([
            (
                "IGGY_CONNECTORS_SINK_PAIMON_PLUGIN_CONFIG_WAREHOUSE".to_owned(),
                self.warehouse.path().display().to_string(),
            ),
            ("RUST_LOG".to_owned(), "info".to_owned()),
        ])
    }
}

pub type AtLeastOnceFixture = MultiTopicFixture<true>;
pub type AtMostOnceFixture = MultiTopicFixture<false>;

pub struct MultiTopicFixture<const AT_LEAST_ONCE: bool>(pub PaimonFixture);

impl<const AT_LEAST_ONCE: bool> MultiTopicFixture<AT_LEAST_ONCE> {
    pub const TOPICS: &'static [&'static str] = if AT_LEAST_ONCE {
        &["events_1", "events_2", "events_3"]
    } else {
        &[
            "events_1", "events_2", "events_3", "events_4", "events_5", "events_6",
        ]
    };

    pub async fn seed_topics(client: &IggyClient) -> Result<(), seeds::SeedError> {
        let stream = seeds::names::STREAM.try_into()?;
        client
            .create_stream(seeds::names::STREAM, &StreamCreateOptions::default())
            .await?;
        let options = TopicCreateOptions {
            partitions_count: Some(PARTITIONS),
            durability: Durability::Persisted,
            messages_required_to_save: Some(1),
            ..TopicCreateOptions::default()
        };
        // Queue every partition before the runtime starts so all topic tasks have work.
        let mut id = 0_u64;
        for &name in Self::TOPICS {
            client.create_topic(&stream, name, &options).await?;
            let topic = name.try_into()?;
            for partition in 0..PARTITIONS {
                let mut messages = Vec::with_capacity(usize::from(ROWS_PER_PARTITION));
                for _ in 0..ROWS_PER_PARTITION {
                    id += 1;
                    messages.push(IggyMessage::from(format!(r#"{{"event_id":{id}}}"#)));
                }
                client
                    .send_messages(
                        &stream,
                        &topic,
                        &Partitioning::partition_id(partition),
                        &mut messages,
                    )
                    .await?;
            }
        }
        Ok(())
    }
}

#[async_trait]
impl<const AT_LEAST_ONCE: bool> TestFixture for MultiTopicFixture<AT_LEAST_ONCE> {
    async fn setup() -> Result<Self, TestBinaryError> {
        PaimonFixture::setup().await.map(Self)
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = self.0.connectors_runtime_envs();
        // Overriding a stream replaces the entire TOML array entry.
        for (field, value) in [
            ("STREAM", seeds::names::STREAM.to_owned()),
            ("TOPICS", format!("[{}]", Self::TOPICS.join(","))),
            ("SCHEMA", "json".into()),
            ("BATCH_LENGTH", "5".into()),
            ("CONSUMER_GROUP", CONSUMER_GROUP.into()),
        ] {
            envs.insert(
                format!("IGGY_CONNECTORS_SINK_PAIMON_STREAMS_0_{field}"),
                value,
            );
        }
        if !AT_LEAST_ONCE {
            envs.insert(
                "IGGY_CONNECTORS_SINK_PAIMON_DELIVERY_GUARANTEE".into(),
                "at_most_once".into(),
            );
        }
        envs
    }
}

pub struct InvalidManifestCompressionFixture(pub PaimonFixture);

#[async_trait]
impl TestFixture for InvalidManifestCompressionFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        PaimonFixture::new(&[("manifest.compression", "gzip"), ("write-only", "true")])
            .await
            .map(Self)
            .map_err(|error| fixture_setup_error(&error))
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.0.connectors_runtime_envs()
    }
}

pub struct RowKindFixture(pub PaimonFixture);

#[async_trait]
impl TestFixture for RowKindFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        PaimonFixture::new(&[("rowkind.field", "label"), ("ignore-delete", "true")])
            .await
            .map(Self)
            .map_err(|error| fixture_setup_error(&error))
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.0.connectors_runtime_envs()
    }
}

pub struct InvalidWriteOnlyFixture(pub PaimonFixture);

#[async_trait]
impl TestFixture for InvalidWriteOnlyFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        PaimonFixture::new(&[("write-only", "invalid")])
            .await
            .map(Self)
            .map_err(|error| fixture_setup_error(&error))
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.0.connectors_runtime_envs()
    }
}

pub struct CompactionFixture(pub PaimonFixture);

#[async_trait]
impl TestFixture for CompactionFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        PaimonFixture::new(&[("compaction.min.file-num", "2")])
            .await
            .map(Self)
            .map_err(|error| fixture_setup_error(&error))
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.0.connectors_runtime_envs()
    }
}

pub struct InvalidCompactionBufferFixture(pub PaimonFixture);

#[async_trait]
impl TestFixture for InvalidCompactionBufferFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        PaimonFixture::new(&[
            ("write-buffer-size", "invalid"),
            ("compaction.min.file-num", "2"),
        ])
        .await
        .map(Self)
        .map_err(|error| fixture_setup_error(&error))
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.0.connectors_runtime_envs()
    }
}

fn fixture_setup_error(error: &anyhow::Error) -> TestBinaryError {
    TestBinaryError::FixtureSetup {
        fixture_type: "PaimonFixture".to_owned(),
        message: format!("{error:#}"),
    }
}

fn catalog(warehouse: &Path) -> Result<FileSystemCatalog> {
    let mut options = Options::new();
    options.set(
        CatalogOptions::WAREHOUSE,
        warehouse
            .to_str()
            .context("warehouse path should be UTF-8")?,
    );
    Ok(FileSystemCatalog::new(options)?)
}
