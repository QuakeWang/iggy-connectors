# Apache Iggy RabbitMQ Source Connector (`iggy_connector_rabbitmq_source`)

The RabbitMQ source connector reads messages from one existing classic or quorum queue and writes them to one Apache Iggy stream and topic. It uses AMQP 0-9-1 and manual acknowledgements.

Never replace the configured queue with a RabbitMQ stream queue, even if you keep the same name. The source does not support stream queues. If the source connects to a replacement stream queue, it can skip messages published before it subscribes.

## Architecture Overview

```text
RabbitMQ queue → RabbitMQ source plugin → Iggy connectors runtime → Iggy stream and topic
```

Create the queue and its bindings in RabbitMQ. The connector does not create broker topology.

## Features

- Manual acknowledgements after Iggy accepts a batch.
- Batch collection by message count, payload bytes, and timeout.
- Raw mode for unchanged message bodies and selected AMQP properties.
- JSON envelope mode for message properties, AMQP headers, and delivery details.
- TLS with a trusted or custom CA, with optional mutual TLS.
- Reconnect after RabbitMQ loses its connection after source startup.

## Configuration Architecture

The runtime configuration defines the plugin, its path, and the Iggy destination. The `[plugin_config]` table defines the RabbitMQ connection and queue.

The runtime converts `[plugin_config]` to JSON and passes it to the plugin. See the complete [runtime example](../../runtime/example_config/connectors/rabbitmq_source.toml) and the plugin [sample configuration](config.toml).

Keep the top-level runtime setting `exactly_once` set to `false`, its default value. The RabbitMQ source does not support `exactly_once = true`.
The source keeps pending batches in memory and does not persist them. After a restart, RabbitMQ can redeliver unacknowledged messages, but the source cannot reliably restore the same batch.
If you enable `exactly_once`, the runtime can reuse an earlier producer sequence for new messages after a restart.
Iggy can treat those messages as duplicates without writing them, and the source can acknowledge them to RabbitMQ.
This can cause message loss. The runtime currently accepts `exactly_once = true` and does not reject it for this source.

## Configuration Options

| Field | Required | Default | Description |
| :--- | :---: | :--- | :--- |
| `amqp_url` | Yes | None | RabbitMQ URL with the `amqp://` or `amqps://` scheme. |
| `queue` | Yes | None | Name of an existing classic or quorum queue. The name must contain 1 to 255 bytes. |
| `batch_size` | No | `100` | Maximum messages in a batch and the RabbitMQ consumer prefetch window. It must be from 1 to 65,535. |
| `batch_timeout` | No | `"10ms"` | Window for collecting deliveries after the first delivery arrives. It must be greater than zero. |
| `max_consecutive_nacks` | No | None | Consecutive rejected batches before the SDK stops the source. Omit to retry NACKed batches with capped backoff. It must be greater than zero. |
| `include_metadata` | No | `false` | Set to `true` to emit the JSON envelope. Use the `json` destination schema. |
| `timeout_secs` | No | `30` | Timeout in seconds for connection setup, consumer setup, acknowledgements, rejections, and connection closes. It must be greater than zero. |
| `verbose_logging` | No | `false` | Logs prepared batches at info level when enabled. |
| `tls.ca_file` | No | None | Optional PEM file for a custom CA. |
| `tls.client_cert_file` | No | None | Optional PEM client certificate for mutual TLS. Set it with `tls.client_key_file`. |
| `tls.client_key_file` | No | None | Optional PEM client key for mutual TLS. Set it with `tls.client_cert_file`. |

The batch acknowledgement and the deferred rejection each get the `timeout_secs` timeout. If either operation fails, the connection close shares the timeout of the failed operation.

Connection setup, consumer setup, rejection during collection, and other connection closes each use a separate timeout.

If an acknowledgement, rejection, or close deadline exceeds the clock limit at runtime, the source uses the 30-second default for that deadline.

The source sets the RabbitMQ consumer prefetch to `batch_size`, so the broker can send
up to that many unacknowledged deliveries and a batch can contain up to that many
messages. A batch can also end before it reaches that limit when `batch_timeout`
expires or when adding another message would exceed the batch size limit in bytes.
The source acknowledges the batch before it collects the next one.

A batch that Iggy does not accept stays pending and is replayed on the next poll, with
the retry delay backing off to five seconds. The source retries without a limit by
default. Set `max_consecutive_nacks` in `[plugin_config]` to a positive integer to stop
the source after that many consecutive rejections. The source closes its connection
when it reaches the limit so RabbitMQ can redeliver unacknowledged messages.

Each batch contains at most 64,000,000 bytes of prepared payloads. The source keeps
one copy for retry and makes another copy for the runtime, for up to 128,000,000
payload bytes across those copies. It can also retain one delivery of up to
64,000,000 payload bytes for the next batch. Together, these payloads can use
up to 192,000,000 bytes.

RabbitMQ prefetch counts messages, not bytes, so it cannot enforce the batch byte
limit before delivery. Before the source acknowledges a batch, the broker can send
up to `batch_size` deliveries. The source receives each full delivery before it
checks the batch byte limit, so estimate memory for prefetched deliveries with the
maximum message size allowed by the broker. Prefetched payload memory can reach
`batch_size` × that maximum, in addition to the batch copies above. With the default
`batch_size` of 100, multiply the broker's maximum message size by 100, then add up
to 192,000,000 bytes for the batch copies and overflow delivery described above.
Lower `batch_size` when the queue carries large messages. Headers, serialization,
and runtime buffers use more memory, so this estimate does not bound total process
memory. In metadata mode, the 64,000,000-byte batch limit counts the JSON envelope,
including its Base64 body.

Use `amqps://` when the RabbitMQ listener uses TLS. If you add a `[plugin_config.tls]` table, the URL must use `amqps://`. The client certificate and key must appear together.

## Runtime Configuration Examples

This complete example uses raw mode:

```toml
type = "source"
key = "rabbitmq"
enabled = true
version = 1
name = "RabbitMQ source"
path = "target/debug/libiggy_connector_rabbitmq_source"
plugin_config_format = "json"

[[streams]]
stream = "events"
topic = "rabbitmq"
schema = "raw"
batch_length = 100
linger_time = "5ms"

[plugin_config]
amqp_url = "amqp://rabbit_user:replace-me@127.0.0.1:5672/%2f"
queue = "events"
batch_size = 100
batch_timeout = "10ms"
include_metadata = false
timeout_secs = 30
verbose_logging = false
```

This complete example uses a JSON envelope for each delivery:

```toml
type = "source"
key = "rabbitmq"
enabled = true
version = 1
name = "RabbitMQ source"
path = "target/debug/libiggy_connector_rabbitmq_source"
plugin_config_format = "json"

[[streams]]
stream = "events"
topic = "rabbitmq"
schema = "json"
batch_length = 100
linger_time = "5ms"

[plugin_config]
amqp_url = "amqp://rabbit_user:replace-me@127.0.0.1:5672/%2f"
queue = "events"
batch_size = 100
batch_timeout = "10ms"
include_metadata = true
timeout_secs = 30
verbose_logging = false
```

Use one example per connector configuration file. Change the stream, topic, queue, URL, and plugin path for your environment.

The `amqp_url` value identifies the broker, port, credentials, and virtual host. Use a broker host name and port that the connectors runtime can reach.

Use this form for a RabbitMQ listener without TLS:

```text
amqp://user:password@broker.example:5672/%2f
```

Use this form when the RabbitMQ listener uses TLS:

```text
amqps://user:password@broker.example:5671/%2f
```

The default virtual host is `/`. Encode it as `%2f` in the URL path. Encode reserved characters in usernames and passwords. Do not commit real credentials.

### AMQP frame size

When `amqp_url` omits `frame_max`, the source leaves it unset and lets Lapin negotiate a limit
with RabbitMQ. Lapin caps its default request at 16 MiB, and the negotiated value also depends on
the broker. To request an explicit value, set it in the URL:

```text
amqp://user:password@broker.example:5672/%2f?frame_max=131072
```

`frame_max` limits an individual AMQP frame, not the total delivery size. RabbitMQ can split a
message body across frames, but its properties and headers are carried together in one content
header frame. If that frame exceeds the negotiated limit, Lapin closes the connection before the
source receives a delivery, so the source cannot reject it. RabbitMQ can requeue the unacknowledged
message and the source may encounter it repeatedly. Set an explicit `frame_max` high enough for
the largest properties and headers your producers send.

## TLS and Mutual TLS

For TLS, use an `amqps://` URL. If the broker certificate uses a trusted CA, the connector can use the platform trust store. Set `ca_file` for a private CA:

```toml
[plugin_config.tls]
ca_file = "/absolute/path/to/ca.pem"
```

For mutual TLS, add the client certificate and key:

```toml
[plugin_config.tls]
ca_file = "/absolute/path/to/ca.pem"
client_cert_file = "/absolute/path/to/client-cert.pem"
client_key_file = "/absolute/path/to/client-key.pem"
```

The broker must trust the client certificate's CA and require client certificates. RabbitMQ username and password authentication still applies. Use absolute certificate paths because the runtime reads them from its own filesystem.

## Message Payloads and Headers

Set the destination schema to match `include_metadata`. With `false`, Iggy receives the original body as raw bytes. The source adds selected AMQP values, such as the exchange, routing key, redelivery flag, and message ID, as Iggy headers. With `true`, the source sends a JSON envelope with the body as Base64. The envelope contains AMQP properties, headers, and delivery details.

| `include_metadata` | Schema | Output |
| :--- | :--- | :--- |
| `false` | `raw` | Original body bytes and selected AMQP properties in Iggy headers. |
| `true` | `json` | Versioned JSON envelope with a Base64 body and AMQP metadata. |

In raw mode, the connector adds these headers when values are available:

| Iggy header | AMQP value |
| :--- | :--- |
| `amqp.exchange` | Exchange name. Omitted for the default exchange. |
| `amqp.routing_key` | Routing key. Omitted when empty. |
| `amqp.redelivered` | Redelivery flag. |
| `amqp.message_id` | Message ID. |

Raw mode does not copy user-defined AMQP headers. It omits `amqp.message_id` when its value is empty or exceeds 255 bytes. It does not add the other AMQP properties as Iggy headers.

The connector leaves Iggy's message ID unset. Iggy assigns its own ID. The RabbitMQ `message_id` remains in AMQP metadata. Consumers can use that value to recognize duplicates after redelivery. The connector does not remove duplicates automatically.

Metadata mode sets the `json` schema and wraps the body as Base64. The envelope contains `version`, `body_base64`, `properties`, `headers`, and `delivery`. AMQP header values include their type. Binary header values use Base64.

The `properties` object contains each AMQP basic property that the publisher set, except `headers`, which has its own envelope field. String properties retain their values. `delivery_mode` and `priority` are JSON numbers. `timestamp` is a decimal string representing seconds since the Unix epoch. The AMQP message type uses the `type` key. Properties that the publisher did not set are omitted.

Lapin's AMQP parser allows up to 64 levels of tables and arrays, including the top-level headers table. This limit applies in both raw and metadata modes. If a message exceeds the limit, Lapin fails to parse the frame before the source receives the delivery. The source cannot acknowledge or reject the message. [RabbitMQ can requeue the unacknowledged message](https://www.rabbitmq.com/docs/confirms#automatic-requeueing) when the connection closes and redeliver it when the source reconnects.

If the same message keeps causing reconnects, stop the source. Use a RabbitMQ client that can read the message to move it out of the queue or reject it without requeuing. If you republish the message, first reduce the header nesting. Restart the source after you remove the original message from the queue.

The metadata encoder also has a 400-level limit that applies after parsing. Leave `frame_max` unset unless you need to set it explicitly. If you set it, make sure that it can accommodate the largest frame that contains message properties and headers. Changing `frame_max` does not change the parser's nesting limit.

```json
{
  "version": 1,
  "body_base64": "SGVsbG8gZnJvbSBSYWJiaXRNUS4=",
  "properties": {
    "content_type": "application/octet-stream"
  },
  "headers": {
    "sensor_id": {
      "type": "short_string",
      "value": "sensor-7"
    }
  },
  "delivery": {
    "exchange": "",
    "routing_key": "events",
    "redelivered": false
  }
}
```

## Redelivery and Acknowledgements

RabbitMQ holds each supported delivery until Iggy accepts its batch.

```text
RabbitMQ → source holds delivery → runtime writes batch to Iggy
         ← source acknowledges after Iggy accepts the batch
```

The source keeps one batch in flight. If Iggy rejects a batch, the source retries that batch before it reads newer deliveries. RabbitMQ does not receive an acknowledgement for that batch.

By default the source retries a batch that Iggy rejects without a limit, with capped backoff between attempts. If the source reaches `max_consecutive_nacks`, it closes its RabbitMQ connection so RabbitMQ can redeliver any unacknowledged messages. Restore the Iggy connection and restart the source or connectors runtime.

If the connector stops while a delivery is unacknowledged, RabbitMQ can requeue it. Iggy can receive a duplicate if RabbitMQ redelivers a message after Iggy accepted it but before RabbitMQ received its acknowledgement.

Repeated channel or connection closures can cause unacknowledged messages to exceed a quorum queue's
[delivery limit](https://www.rabbitmq.com/docs/quorum-queues#poison-message-handling), which defaults to 20 in RabbitMQ 4.0 and later.
RabbitMQ sends messages that exceed the limit to the configured [dead-letter exchange](https://www.rabbitmq.com/docs/dlx).
If the queue has no dead-letter exchange, RabbitMQ drops them.
To retain them, bind a destination queue to the exchange so that it receives those messages.

After Iggy accepts a batch, the source acknowledges the last delivery with `multiple: true`.
If the acknowledgement fails or times out, the source attempts to close its RabbitMQ
connection and returns success from `on_batch_result` because the batch is already in Iggy.
It does not retry the acknowledgement or replay the batch. Consecutive acknowledgement
failures wait before the next poll with the same jittered backoff as other RabbitMQ
failures, from 1 to 2 seconds up to 5 to 6 seconds. On the next poll, the source attempts
to reconnect. RabbitMQ can redeliver unacknowledged messages, which can create duplicates
in Iggy. The source resets its retry counters only after a clean acknowledgement.

## Failure Handling

| Condition | Behavior |
| :--- | :--- |
| RabbitMQ is unavailable at startup | Source initialization fails. Start RabbitMQ, then restart the connectors runtime. |
| RabbitMQ disconnects after startup | The source waits before each retry with jittered exponential backoff: 1 to 2 seconds, then 2 to 3 seconds, 4 to 5 seconds, and 5 to 6 seconds for every attempt after that. It then retries the connection and consume operations. |
| Lapin reports an oversized AMQP frame while consuming | The source logs a `frame_max` error and recommends raising the URL parameter. RabbitMQ can requeue the unacknowledged delivery, so an undersized explicit limit can cause repeated delivery failures. |
| Iggy rejects a batch | The source retains and retries the batch. RabbitMQ deliveries remain unacknowledged. |
| A broker acknowledgement fails | The source attempts to close its RabbitMQ connection, waits with jittered exponential backoff (1 to 2 seconds, up to 5 to 6 seconds), and attempts to reconnect on the next poll. RabbitMQ can redeliver unacknowledged messages, which can create duplicates in Iggy. |
| Empty body in raw mode | See [Unsupported deliveries](#unsupported-deliveries). |
| Encoded message exceeds 64,000,000 bytes | See [Unsupported deliveries](#unsupported-deliveries). |
| RabbitMQ header nesting exceeds 400 levels | The post-parse encoder rejects the delivery before emitting Iggy payload data. It does not change lapin/amq-protocol's parser behavior. |
| Delivery preparation fails | See [Unsupported deliveries](#unsupported-deliveries). |
| Empty body in metadata mode | The connector can encode the empty body in the JSON envelope. |

The 64,000,000-byte limit applies to each encoded Iggy message and to the sum of the encoded message sizes in a batch. In raw mode, the size includes the original body, the fixed Iggy message header, and the encoded Iggy headers that carry selected AMQP values. In metadata mode, it includes the JSON envelope and the fixed Iggy message header.

The source applies the size limit and the 400-level encoder cap after parsing, so neither limits parser recursion. Use the optional `frame_max` URL parameter to request an AMQP frame size limit.

### Unsupported deliveries

For an unsupported delivery, the source logs the reason and sends `basic.reject` with requeuing disabled. If valid deliveries are pending, the source ends batch collection and waits for Iggy to accept the batch. Once the source acknowledges the batch to RabbitMQ, it attempts the rejection with a new `timeout_secs` timeout.

If a rejection fails, the source attempts to close the connection.

If RabbitMQ accepts the rejection, it dead-letters the message when a dead-letter route exists. Otherwise, RabbitMQ drops it. If the rejection times out, RabbitMQ may already have applied it. RabbitMQ requeues only deliveries that remain unsettled when the connection closes.

## Operations

Read the connectors runtime logs for startup, connection, and delivery errors. A running source status alone does not prove that RabbitMQ has an active consumer. Inspect the queue's consumer count and its ready and unacknowledged message counts in RabbitMQ. Publish a message to the queue. Read it from the configured Iggy topic to make sure that the full path works.

If the source fails to start, inspect the plugin path, broker URL, queue name, credentials, and TLS files. After you correct the problem, restart the source or connectors runtime. If RabbitMQ disconnects after startup, the source retries the connection.
