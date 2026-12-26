# Apache Paimon Sink

The Paimon sink writes JSON objects from Iggy to an existing, unpartitioned Parquet append table
in a local filesystem warehouse. Use `bucket = -1` and create the table without a primary key.
Leave `data-evolution.enabled` unset or set it to `false` in the table options.
The table must omit `rowkind.field` so that every accepted message is an insert.
The table schema must omit `VARIANT`, including in nested types.
The filesystem catalog does not support tables with `query-auth.enabled = true`, even when
`write-only = true`.
Any custom `data-file.path-directory`, active `data-file.external-paths`, or
`global-index.external-path` must stay on the local filesystem.
At startup the sink checks write and commit settings, including local data paths, Parquet and
manifest compression, page and block sizes, dictionary encoding, page indexes, and metadata
statistics.
Automatic compaction requires a positive integer for `write.compaction.parallelism` and a
positive memory size for `write-buffer-size`. The sink also checks compaction reader settings.
Automatically maintained global indexes require `row-tracking.enabled = true` and compatible
column types. The sink checks index types, column options, and compaction thresholds at
startup, while Paimon validates some training parameters only when building non-empty index
shards. Each column can appear only once across all automatic index declarations.
Paimon skips both automatic maintenance steps when `write-only = true`.

Start with the [example connector configuration](../../runtime/example_config/connectors/paimon_sink.toml).
Set the warehouse to an absolute local path without a `file://` prefix. Set the target database
and table, then enable the connector.

```toml
[plugin_config]
sink_id = "paimon_sink"
warehouse = "/tmp/paimon-warehouse"
database = "example"
table = "events"
```

Each JSON object supplies one row. The sink rejects unknown fields and missing non-nullable
columns. Omitted nullable columns are written as `NULL`. If a producer adds a field, update
the table schema and restart the connector before sending the new field.

For messages such as `{"data":{"event_id":1}}`, extract the row before schema validation.

```toml
[transforms.unwrap_envelope]
enabled = true
field = "data"
```

Each `MULTISET` count must be a positive integer.
Use JSON integers for integer columns and for numeric date, time, and timestamp values.
Dates count days since the Unix epoch. Numeric timestamps count time since the Unix epoch
in seconds at precision `0`, milliseconds at `1..=3`, microseconds at `4..=6`, and
nanoseconds at `7..=9`.
Dates and timestamps must fall within years `0000` through `9999`, and times must fall within
`0` through `86_399_999` milliseconds since midnight.
Send fractional decimal values as strings, such as `"1234567890123456.78"`. Decimal strings must
fit the table's precision and scale without loss and may use scientific notation.
`FLOAT` and `DOUBLE` values must be finite after decoding.
Keys in each `MAP` must be unique after conversion to the table's key type.
The sink rejects tables with Boolean or composite `MAP` keys at startup because JSON object keys are strings.

`CHAR(n)` and `BINARY(n)` require exactly `n` Unicode characters and decoded bytes, respectively.
`VARCHAR(n)` and `VARBINARY(n)` allow up to `n`. Send binary values as hexadecimal strings.
`TIME` and `TIMESTAMP` inputs must fit the declared fractional-second precision without losing
nonzero digits. `TIME` values must also be representable in whole milliseconds.
Time strings must use seconds from `00` through `59`, which excludes leap seconds.

The Paimon sink requires `[delivery]` with `guarantee = "at_least_once"` and refuses to open
with `at_most_once`. The sink commits each batch to Paimon before the runtime stores its
consumer group offset.

The `sink_id` field is required. Give each logical sink or consumer group writing to the
same table a distinct, nonempty ID and keep it stable across restarts. The sink records
this ID in `iggy.sink-id`. Snapshots with a missing or different ID cannot prove delivery.
Reusing an ID can cause one sink to skip another sink's messages.

The sink scans backwards until the first missing snapshot or overwrite. Only appends with
a positive row count can prove delivery. Each data append records the stream, topic,
partition ID, first offset, and last message identity in Paimon snapshot properties
(`iggy.*`). When the runtime redelivers
messages after a crash between snapshot commit and offset store, an uncertain commit error, or
a restart after a rejected row, the sink reads recent snapshots and skips messages the table
already holds instead of appending them again. Only a proven contiguous prefix of a
redelivered batch is skipped; if a gap appears (for example when a previously skipped offset
becomes valid), that message and the remaining messages in the batch are appended. If
snapshots have expired or a redelivered batch does not carry the last message of a recorded
append, the sink cannot prove the prefix and appends the batch again. Restart recovery covers runtime process restarts; crash
durability after sudden host power loss depends on the underlying local filesystem and
Paimon's local file commit behavior.

Before each batch, the sink checks the table location, schema, and options on disk.
A missing or changed table stops delivery for the affected topic.
Stop writes before dropping or altering the table. Restart the connector after changes
to load the new schema and options.

The failure stage determines which rows reached Paimon.

- **Runtime decoding or transformation.** By default, malformed JSON or a failed
  transform stops delivery before the runtime sends any row of the batch to the sink.
  Setting `invalid_messages = "skip"` lets the runtime skip these messages.
- **Paimon row validation.** If a decoded row fails schema or value checks, the sink
  commits the valid rows before it in the same `consume` call and logs the rejected
  row's partition and offset. The call fails without writing the remaining rows.
  `invalid_messages = "skip"` does not apply to plugin errors.

When delivery stops, the stored offset stays below the rejected message. Restarting skips
already-committed rows when Paimon snapshots still prove the committed prefix before failing
on the same rejected message. To skip a row rejected by the plugin, verify that all preceding
rows reached Paimon, use an SDK client to join the sink's consumer group and wait for
assignment of the affected partition, store the rejected row's offset from the plugin log,
leave the group, then restart the sink with `POST /sinks/paimon/restart`.

The runtime retries transient failures indefinitely by default.
A failed commit can leave unreferenced Parquet files on each attempt. Set
`retry_max_attempts` in `[delivery]` to bound retries and use Paimon's orphan file
cleanup to remove stale files.

If automatic compaction or indexing fails after Paimon confirms the append snapshot,
the sink logs a warning with the snapshot ID and acknowledges the batch. The runtime can
then store the offset. Check the table's maintenance settings and storage access before
running any required maintenance separately.

For end-to-end tests, build the Iggy server at the core pin, the runtime and the sink:

```bash
./scripts/build-test-server.sh
cargo build -p iggy-connectors -p iggy_connector_paimon_sink
cargo nextest run -p iggy_connector_paimon_sink --test paimon
```
