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

//! `OpenSearch` sink tests against a live cluster and connectors runtime.

#![expect(
    unused_results,
    clippy::expect_used,
    clippy::panic,
    clippy::shadow_unrelated,
    reason = "Test helpers stop on setup errors and check delivery at the backend"
)]

mod fixtures;
mod numeric_detection;
mod opensearch_sink;
mod opensearch_sink_delivery;
mod opensearch_sink_failures;
mod proto_text;

integration::install_log_capture!();
