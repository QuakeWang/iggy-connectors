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

use crate::unique_container_name;
use futures::StreamExt;
use integration::harness::TestBinaryError;
use lapin::{
    Connection, ConnectionProperties, ExchangeKind,
    options::{
        BasicAckOptions, BasicConsumeOptions, ExchangeDeclareOptions, QueueBindOptions,
        QueueDeclareOptions,
    },
    types::{AMQPValue, FieldTable},
};
use std::time::Duration;
use testcontainers_modules::testcontainers::core::{
    CmdWaitFor, ExecCommand, IntoContainerPort, WaitFor,
};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::time::sleep;
use tracing::info;
use uuid::Uuid;

const RABBITMQ_IMAGE: &str = "docker.io/rabbitmq";
const RABBITMQ_TAG: &str = "4.0-management";
const RABBITMQ_PORT: u16 = 5672;
const RABBITMQ_MANAGEMENT_PORT: u16 = 15672;
const RABBITMQ_READY_MSG: &str = "Time to start RabbitMQ:";
const RABBITMQ_BOOT_ATTEMPTS: usize = 60;
const RABBITMQ_BOOT_INTERVAL_MS: u64 = 1000;

/// Default Iggy stream name used by `RabbitMQ` tests.
pub const DEFAULT_TEST_STREAM: &str = "test_stream";
/// Default Iggy topic name used by `RabbitMQ` tests.
pub const DEFAULT_TEST_TOPIC: &str = "test_topic";
/// Default `RabbitMQ` exchange name used by tests.
pub const DEFAULT_EXCHANGE: &str = "iggy_events";
/// Default `RabbitMQ` exchange type used by tests.
pub const DEFAULT_EXCHANGE_TYPE: &str = "topic";
/// Default `RabbitMQ` routing key used by tests.
pub const DEFAULT_ROUTING_KEY: &str = "iggy.messages";
/// Default consumer group used by `RabbitMQ` sink tests.
pub const DEFAULT_CONSUMER_GROUP: &str = "rabbitmq_sink_test_cg";

/// Environment variable for the `RabbitMQ` sink URL.
pub const ENV_SINK_AMQP_URL: &str = "IGGY_CONNECTORS_SINK_RABBITMQ_PLUGIN_CONFIG_AMQP_URL";
/// Environment variable for the `RabbitMQ` sink exchange.
pub const ENV_SINK_EXCHANGE: &str = "IGGY_CONNECTORS_SINK_RABBITMQ_PLUGIN_CONFIG_EXCHANGE";
/// Environment variable for the `RabbitMQ` sink exchange type.
pub const ENV_SINK_EXCHANGE_TYPE: &str =
    "IGGY_CONNECTORS_SINK_RABBITMQ_PLUGIN_CONFIG_EXCHANGE_TYPE";
/// Environment variable for the `RabbitMQ` sink routing key.
pub const ENV_SINK_ROUTING_KEY: &str = "IGGY_CONNECTORS_SINK_RABBITMQ_PLUGIN_CONFIG_ROUTING_KEY";
/// Environment variable for the `RabbitMQ` sink Iggy stream.
pub const ENV_SINK_STREAMS_0_STREAM: &str = "IGGY_CONNECTORS_SINK_RABBITMQ_STREAMS_0_STREAM";
/// Environment variable for the `RabbitMQ` sink Iggy topics.
pub const ENV_SINK_STREAMS_0_TOPICS: &str = "IGGY_CONNECTORS_SINK_RABBITMQ_STREAMS_0_TOPICS";
/// Environment variable for the `RabbitMQ` sink message schema.
pub const ENV_SINK_STREAMS_0_SCHEMA: &str = "IGGY_CONNECTORS_SINK_RABBITMQ_STREAMS_0_SCHEMA";
/// Environment variable for the `RabbitMQ` sink consumer group.
pub const ENV_SINK_STREAMS_0_CONSUMER_GROUP: &str =
    "IGGY_CONNECTORS_SINK_RABBITMQ_STREAMS_0_CONSUMER_GROUP";
/// Environment variable for the `RabbitMQ` sink plugin path.
pub const ENV_SINK_PATH: &str = "IGGY_CONNECTORS_SINK_RABBITMQ_PATH";
/// Environment variable for `RabbitMQ` sink metadata inclusion.
pub const ENV_SINK_INCLUDE_METADATA: &str =
    "IGGY_CONNECTORS_SINK_RABBITMQ_PLUGIN_CONFIG_INCLUDE_METADATA";

/// Environment variable for the `RabbitMQ` source URL.
pub const ENV_SOURCE_AMQP_URL: &str = "IGGY_CONNECTORS_SOURCE_RABBITMQ_PLUGIN_CONFIG_AMQP_URL";
/// Environment variable for the `RabbitMQ` source queue.
pub const ENV_SOURCE_QUEUE: &str = "IGGY_CONNECTORS_SOURCE_RABBITMQ_PLUGIN_CONFIG_QUEUE";
/// Environment variable for `RabbitMQ` source metadata inclusion.
pub const ENV_SOURCE_INCLUDE_METADATA: &str =
    "IGGY_CONNECTORS_SOURCE_RABBITMQ_PLUGIN_CONFIG_INCLUDE_METADATA";
/// Environment variable for the `RabbitMQ` source batch size.
pub const ENV_SOURCE_BATCH_SIZE: &str = "IGGY_CONNECTORS_SOURCE_RABBITMQ_PLUGIN_CONFIG_BATCH_SIZE";
/// Environment variable for the `RabbitMQ` source batch timeout.
pub const ENV_SOURCE_BATCH_TIMEOUT: &str =
    "IGGY_CONNECTORS_SOURCE_RABBITMQ_PLUGIN_CONFIG_BATCH_TIMEOUT";
/// Environment variable for the `RabbitMQ` source Iggy stream.
pub const ENV_SOURCE_STREAMS_0_STREAM: &str = "IGGY_CONNECTORS_SOURCE_RABBITMQ_STREAMS_0_STREAM";
/// Environment variable for the `RabbitMQ` source Iggy topic.
pub const ENV_SOURCE_STREAMS_0_TOPIC: &str = "IGGY_CONNECTORS_SOURCE_RABBITMQ_STREAMS_0_TOPIC";
/// Environment variable for the `RabbitMQ` source message schema.
pub const ENV_SOURCE_STREAMS_0_SCHEMA: &str = "IGGY_CONNECTORS_SOURCE_RABBITMQ_STREAMS_0_SCHEMA";
/// Environment variable for the `RabbitMQ` source plugin path.
pub const ENV_SOURCE_PATH: &str = "IGGY_CONNECTORS_SOURCE_RABBITMQ_PATH";

/// Exchange type and queue count for a `RabbitMQ` test fixture.
#[derive(PartialEq, Eq)]
pub enum RabbitMqExchangeSetup {
    /// Uses a topic exchange and one queue.
    Topic,
    /// Uses a fanout exchange and two queues.
    Fanout,
    /// Uses a direct exchange and one queue.
    Direct,
    /// Uses a headers exchange and one queue.
    Headers,
}

/// `RabbitMQ` container, connection URLs, and test queues.
pub struct RabbitMqContainer {
    container: ContainerAsync<GenericImage>,
    /// AMQP connection URL for the broker.
    pub amqp_url: String,
    amqp_port: u16,
    /// Management API URL for the broker.
    pub management_url: String,
    /// Queue names created for this fixture.
    pub queue_names: Vec<String>,
    /// Exchange configuration used by this fixture.
    pub exchange_setup: RabbitMqExchangeSetup,
}

impl RabbitMqContainer {
    async fn start_container()
    -> Result<(ContainerAsync<GenericImage>, String, String, u16), TestBinaryError> {
        let container = GenericImage::new(RABBITMQ_IMAGE, RABBITMQ_TAG)
            .with_wait_for(WaitFor::message_on_stdout(RABBITMQ_READY_MSG))
            .with_exposed_port(RABBITMQ_PORT.tcp())
            .with_exposed_port(RABBITMQ_MANAGEMENT_PORT.tcp())
            .with_env_var("RABBITMQ_DEFAULT_USER", "iggy_test")
            .with_env_var("RABBITMQ_DEFAULT_PASS", "iggy_test_password")
            .with_mapped_port(0, RABBITMQ_PORT.tcp())
            .with_mapped_port(0, RABBITMQ_MANAGEMENT_PORT.tcp())
            .with_container_name(unique_container_name("rabbitmq"))
            .start()
            .await
            .map_err(|e| TestBinaryError::FixtureSetup {
                fixture_type: "RabbitMqContainer".to_string(),
                message: format!("Failed to start container: {e}"),
            })?;

        let mapped_port = container
            .ports()
            .await
            .map_err(|e| TestBinaryError::FixtureSetup {
                fixture_type: "RabbitMqContainer".to_string(),
                message: format!("Failed to get ports: {e}"),
            })?
            .map_to_host_port_ipv4(RABBITMQ_PORT)
            .ok_or_else(|| TestBinaryError::FixtureSetup {
                fixture_type: "RabbitMqContainer".to_string(),
                message: "No mapping for RabbitMQ port".to_string(),
            })?;
        let amqp_url = format!("amqp://iggy_test:iggy_test_password@127.0.0.1:{mapped_port}");
        let management_port = container
            .ports()
            .await
            .map_err(|e| TestBinaryError::FixtureSetup {
                fixture_type: "RabbitMqContainer".to_string(),
                message: format!("Failed to get management port: {e}"),
            })?
            .map_to_host_port_ipv4(RABBITMQ_MANAGEMENT_PORT)
            .ok_or_else(|| TestBinaryError::FixtureSetup {
                fixture_type: "RabbitMqContainer".to_string(),
                message: "No mapping for RabbitMQ management port".to_string(),
            })?;
        let management_url = format!("http://127.0.0.1:{management_port}");
        Ok((container, amqp_url, management_url, mapped_port))
    }

    async fn start_with(
        exchange_setup: RabbitMqExchangeSetup,
        queue_count: usize,
    ) -> Result<Self, TestBinaryError> {
        let (container, amqp_url, management_url, amqp_port) = Self::start_container().await?;
        let queue_names = (0..queue_count)
            .map(|index| format!("test_queue_{}_{}", Uuid::new_v4().simple(), index))
            .collect();

        let instance = Self {
            container,
            amqp_url,
            amqp_port,
            management_url,
            queue_names,
            exchange_setup,
        };
        instance.wait_until_ready().await?;

        info!(
            "RabbitMQ container available at 127.0.0.1:{}",
            instance.amqp_port
        );
        Ok(instance)
    }

    /// Starts `RabbitMQ` with a topic exchange and one queue.
    ///
    /// # Errors
    ///
    /// Returns an error if the broker container cannot start or its topology cannot be created.
    pub async fn start() -> Result<Self, TestBinaryError> {
        Self::start_with(RabbitMqExchangeSetup::Topic, 1).await
    }

    /// Stops the `RabbitMQ` application inside the container.
    ///
    /// # Errors
    ///
    /// Returns an error if `rabbitmqctl` cannot stop the broker.
    pub async fn stop_broker(&self) -> Result<(), String> {
        self.rabbitmqctl("stop_app").await
    }

    /// Starts the `RabbitMQ` application inside the container.
    ///
    /// # Errors
    ///
    /// Returns an error if `rabbitmqctl` cannot start the broker.
    pub async fn start_broker(&self) -> Result<(), String> {
        self.rabbitmqctl("start_app").await
    }

    async fn rabbitmqctl(&self, command: &str) -> Result<(), String> {
        self.container
            .exec(
                ExecCommand::new(vec!["rabbitmqctl", command])
                    .with_cmd_ready_condition(CmdWaitFor::exit_code(0)),
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    /// Starts `RabbitMQ` with a fanout exchange and two queues.
    ///
    /// # Errors
    ///
    /// Returns an error if the broker container cannot start or its topology cannot be created.
    pub async fn start_fanout() -> Result<Self, TestBinaryError> {
        Self::start_with(RabbitMqExchangeSetup::Fanout, 2).await
    }

    /// Starts `RabbitMQ` with a direct exchange and one queue.
    ///
    /// # Errors
    ///
    /// Returns an error if the broker container cannot start or its topology cannot be created.
    pub async fn start_direct() -> Result<Self, TestBinaryError> {
        Self::start_with(RabbitMqExchangeSetup::Direct, 1).await
    }

    /// Starts `RabbitMQ` with a headers exchange and one queue.
    ///
    /// # Errors
    ///
    /// Returns an error if the broker container cannot start or its topology cannot be created.
    pub async fn start_headers() -> Result<Self, TestBinaryError> {
        Self::start_with(RabbitMqExchangeSetup::Headers, 1).await
    }

    async fn wait_until_ready(&self) -> Result<(), TestBinaryError> {
        let mut last_error = None;

        for _ in 0..RABBITMQ_BOOT_ATTEMPTS {
            match Connection::connect(&self.amqp_url, ConnectionProperties::default()).await {
                Ok(_) => {
                    return self.setup_exchange_and_queue().await;
                }
                Err(error) => last_error = Some(error.to_string()),
            }
            sleep(Duration::from_millis(RABBITMQ_BOOT_INTERVAL_MS)).await;
        }

        let detail = last_error.map_or_else(String::new, |error| format!(" Last error: {error}"));
        Err(TestBinaryError::FixtureSetup {
            fixture_type: "RabbitMqContainer".to_string(),
            message: format!("RabbitMQ did not become ready.{detail}"),
        })
    }

    async fn setup_exchange_and_queue(&self) -> Result<(), TestBinaryError> {
        let conn = Connection::connect(&self.amqp_url, ConnectionProperties::default())
            .await
            .map_err(|e| TestBinaryError::FixtureSetup {
                fixture_type: "RabbitMqContainer".to_string(),
                message: format!("Failed to create connection for consume: {e}"),
            })?;
        let channel = conn
            .create_channel()
            .await
            .map_err(|e| TestBinaryError::FixtureSetup {
                fixture_type: "RabbitMqContainer".to_string(),
                message: format!("Failed to create channel for consume: {e}"),
            })?;

        let exchange_kind = match self.exchange_setup {
            RabbitMqExchangeSetup::Topic => ExchangeKind::Topic,
            RabbitMqExchangeSetup::Fanout => ExchangeKind::Fanout,
            RabbitMqExchangeSetup::Direct => ExchangeKind::Direct,
            RabbitMqExchangeSetup::Headers => ExchangeKind::Headers,
        };
        channel
            .exchange_declare(
                DEFAULT_EXCHANGE.into(),
                exchange_kind,
                ExchangeDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await
            .map_err(|e| TestBinaryError::FixtureSetup {
                fixture_type: "RabbitMqContainer".to_string(),
                message: format!("Failed to declare exchange for consume: {e}"),
            })?;

        for queue_name in &self.queue_names {
            let _queue = channel
                .queue_declare(
                    queue_name.as_str().into(),
                    QueueDeclareOptions {
                        durable: true,
                        auto_delete: false,
                        ..Default::default()
                    },
                    FieldTable::default(),
                )
                .await
                .map_err(|e| TestBinaryError::FixtureSetup {
                    fixture_type: "RabbitMqContainer".to_string(),
                    message: format!("Failed to create queue for consume: {e}"),
                })?;

            let mut bind_arguments = FieldTable::default();
            if self.exchange_setup == RabbitMqExchangeSetup::Headers {
                let _: &mut FieldTable =
                    bind_arguments.insert("x-match".into(), AMQPValue::LongString("all".into()));
                let _: &mut FieldTable =
                    bind_arguments.insert("x-user".into(), AMQPValue::LongString("alice".into()));
            }
            channel
                .queue_bind(
                    queue_name.as_str().into(),
                    DEFAULT_EXCHANGE.into(),
                    DEFAULT_ROUTING_KEY.into(),
                    QueueBindOptions::default(),
                    bind_arguments,
                )
                .await
                .map_err(|e| TestBinaryError::FixtureSetup {
                    fixture_type: "RabbitMqContainer".to_string(),
                    message: format!("Failed to bind queue to exchange for consume: {e}"),
                })?;
        }

        Ok(())
    }
}

/// Delivery data and AMQP headers read by a `RabbitMQ` test consumer.
pub struct ConsumedDelivery {
    /// Message body bytes.
    pub data: Vec<u8>,
    /// Message headers.
    pub headers: lapin::types::FieldTable,
}

/// Operations that `RabbitMQ` source and sink fixtures share.
pub trait RabbitMqOps: Sync {
    /// Returns the `RabbitMQ` container used by this fixture.
    fn container(&self) -> &RabbitMqContainer;

    /// Returns the queue names created for this fixture.
    fn queue_names(&self) -> &[String] {
        &self.container().queue_names
    }

    /// Reads and acknowledges messages from the first fixture queue.
    fn consume_messages(
        &self,
        count: usize,
    ) -> impl std::future::Future<Output = Result<Vec<ConsumedDelivery>, TestBinaryError>> + Send
    {
        async move {
            self.consume_messages_from(&self.container().queue_names[0], count)
                .await
        }
    }

    /// Reads and acknowledges messages from the selected queue.
    fn consume_messages_from(
        &self,
        queue_name: &str,
        count: usize,
    ) -> impl std::future::Future<Output = Result<Vec<ConsumedDelivery>, TestBinaryError>> + Send
    {
        async move {
            self.consume_messages_from_with_timeout(queue_name, count, Duration::from_secs(60))
                .await
        }
    }

    /// Reads and acknowledges messages before the timeout expires.
    fn consume_messages_from_with_timeout(
        &self,
        queue_name: &str,
        count: usize,
        timeout: Duration,
    ) -> impl std::future::Future<Output = Result<Vec<ConsumedDelivery>, TestBinaryError>> + Send
    {
        async move {
            let conn =
                Connection::connect(&self.container().amqp_url, ConnectionProperties::default())
                    .await
                    .map_err(|e| TestBinaryError::InvalidState {
                        message: format!("Failed to connect to RabbitMQ for consume: {e}"),
                    })?;
            let channel =
                conn.create_channel()
                    .await
                    .map_err(|e| TestBinaryError::InvalidState {
                        message: format!("Failed to create channel for consume: {e}"),
                    })?;

            let mut consumer = channel
                .basic_consume(
                    queue_name.into(),
                    "".into(),
                    BasicConsumeOptions::default(),
                    FieldTable::default(),
                )
                .await
                .map_err(|e| TestBinaryError::InvalidState {
                    message: format!("Failed to start consumer: {e}"),
                })?;

            let mut messages = Vec::with_capacity(count);
            let deadline = tokio::time::Instant::now() + timeout;
            while messages.len() < count && tokio::time::Instant::now() < deadline {
                match tokio::time::timeout(Duration::from_secs(1), consumer.next()).await {
                    Ok(Some(delivery)) => {
                        let delivery = delivery.map_err(|e| TestBinaryError::InvalidState {
                            message: format!("Consumer error: {e}"),
                        })?;
                        let data = delivery.data.clone();
                        let headers = delivery.properties.headers().clone().unwrap_or_default();
                        let _acknowledged = delivery
                            .ack(BasicAckOptions::default())
                            .await
                            .map_err(|e| TestBinaryError::InvalidState {
                                message: format!("Failed to ack message: {e}"),
                            })?;
                        messages.push(ConsumedDelivery { data, headers });
                    }
                    Ok(None) => break,
                    Err(_) => {}
                }
            }

            Ok(messages)
        }
    }
}
