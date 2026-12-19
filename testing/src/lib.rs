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

//! Fixtures that more than one connector test package shares.

#![expect(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    reason = "Shared test fixtures stop when setup or delivery assertions fail"
)]

/// Shared Elasticsearch cluster and index operations.
pub mod elasticsearch;
/// Local S3 emulator and bucket setup.
pub mod floci;
pub mod headers;
/// Time series fixtures for `InfluxDB` 2.x.
pub mod influxdb;
pub mod influxdb_v3;
/// PostgreSQL containers for polling and logical replication.
pub mod postgres;
/// `RabbitMQ` broker fixtures for source and sink tests.
pub mod rabbitmq;
/// Checks for continued delivery from the random source.
pub mod random_source_liveness;

use iggy_common::IggyTimestamp;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

// A shared prefix lets cleanup find both reusable and ephemeral containers.
const TEST_CONTAINER_PREFIX: &str = "iggy-test-";

/// Generates a distinct Docker name for an ephemeral service.
#[must_use]
pub fn unique_container_name(service: &str) -> String {
    format!(
        "{TEST_CONTAINER_PREFIX}{service}-{}",
        Uuid::new_v4().simple()
    )
}

const ONE_DAY_MICROS: u64 = 24 * 60 * 60 * 1_000_000;

/// Record used to compare messages across database and Iggy round trips.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TestMessage {
    /// One-based row identifier.
    pub id: u64,
    /// User label generated from the zero-based index.
    pub name: String,
    /// Integer field increasing by ten per row.
    pub count: u32,
    /// Floating-point field increasing by one hundred per row.
    pub amount: f64,
    /// Alternates between rows, starting with true.
    pub active: bool,
    /// Unix time in microseconds, spaced one day apart.
    pub timestamp: i64,
}

/// Generates a batch starting at the current time.
///
/// # Panics
/// Panics if a generated count exceeds the range of `u32`.
#[must_use]
pub fn create_test_messages(count: usize) -> Vec<TestMessage> {
    let base_timestamp = IggyTimestamp::now().as_micros();
    (1..=count)
        .map(|i| TestMessage {
            id: i as u64,
            name: format!("user_{}", i - 1),
            count: u32::try_from((i - 1) * 10).expect("fixture count fits u32"),
            amount: f64::from(u32::try_from(i - 1).expect("fixture index fits u32")) * 100.0,
            active: (i - 1) % 2 == 0,
            timestamp: (base_timestamp + (i - 1) as u64 * ONE_DAY_MICROS).cast_signed(),
        })
        .collect()
}
