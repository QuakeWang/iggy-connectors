# OpenSearch Sink Connector

A sink connector that consumes messages from Iggy streams and indexes them
into an OpenSearch index or alias through the official Rust SDK. It is tested
against OpenSearch 3.8.

## Configuration

```toml
[plugin_config]
url = "https://opensearch.example.com:9200"
index = "iggy_messages"
# username = "admin"
# password = "..."
# tls_ca_cert_path = "/etc/iggy/opensearch-ca.pem"  # only used for https://
# document_id_field = "order_id"
create_index_if_not_exists = true
include_metadata = true
batch_size = 1000
max_bulk_bytes = 5242880
timeout = "30s"
# refresh = "false"
max_retries = 3
retry_delay = "500ms"
max_retry_delay = "5s"
max_open_retries = 5
verbose_logging = false
```

An unknown key or a value of the wrong type fails config parsing before
`open()` runs, so a misspelled option is not silently ignored. The SDK code in
the plugin then logs `Failed to parse configuration for sink connector with
ID: <id>` with the reason. The text options `url`, `index`, `username`,
`document_id_field` and `tls_ca_cert_path` are trimmed. `url` and `index` are
required, so a blank one fails `open()`, while a blank optional one counts as
unset, as does a blank `password`. A blank duration or `refresh` is not unset:
see those options.

The runtime reads environment overrides as numbers or booleans when they look
like one, and as a JSON array when wrapped in `[ ]`, so an override such as
`..._PLUGIN_CONFIG_INDEX=2026` arrives as a number and fails parsing for a
text option. Set such values in the TOML file as quoted strings instead.

- `url`: OpenSearch base URL. A path is kept and used as the base every
  request is joined onto, so OpenSearch behind a reverse-proxy subpath
  (`https://proxy.example.com/opensearch`) works. Query strings and
  fragments are ignored. A URL without a scheme is treated as `http://`, and
  any scheme other than `http` or `https` fails `open()`. It must not embed
  credentials (`https://user:pass@host`). Use `username` and `password`
  instead, or `open()` fails config validation. A URL that contains `@`
  anywhere is rejected the same way. Write a literal `@` in a base path as
  `%40`.
- `index`: Target index name. It must be one concrete index or alias name
  that follows OpenSearch's naming rules: lowercase, at most 255 bytes, not
  `.` or `..`, no leading `_`, `-` or `+`, and none of
  `\ / * ? " < > | , # :` or a space. Wildcards and comma lists fail config
  validation, since `_bulk` rejects every document sent to them. A date math
  expression such as `<logs-{now/d}>` fails it too: `_bulk` would accept one,
  but the sink does not support them. A data stream is not supported: it
  passes `open()`, but the sink writes with the bulk `index` action, which
  data streams reject, so every document fails. An alias works when set up as
  [Aliases and Rollover](#aliases-and-rollover) describes.
- `username` / `password`: Optional HTTP Basic authentication. Both must be
  set together, or neither, and setting only one fails config validation.
  `password` is a `SecretString` and is never logged. A number or boolean is
  taken as its text, so a digits-only override does not fail, but the runtime
  has already parsed it as a number: `0123` arrives as `123` and `1e3` as
  `1000.0`. The same holds for booleans, so `True` arrives as `true`. Set a
  password that looks like a number or boolean in the TOML file as a quoted
  string. With credentials and an `http://` URL for a host other than
  loopback, `open()` logs a warning that they are sent without TLS. AWS SigV4
  (for AWS-managed OpenSearch / OpenSearch Serverless) is not supported, only
  basic auth.
- `tls_ca_cert_path`: Optional path to a PEM file with one or more CA
  certificates to trust for an `https://` URL, in addition to the system's
  trusted CAs, for a cluster signed by a private CA. The hostname is still
  verified, so the URL's host must be one of the names in the cluster's
  certificate. OpenSearch's demo certificate names only `node-0.example.com`,
  `localhost`, `127.0.0.1` and `::1`. The operating system's certificate
  verifier applies its own rules too, so on macOS, for example, a server
  certificate valid for over 825 days is rejected even when its CA is trusted,
  and the demo certificate is valid for ten years. The file is read once at
  `open()`, which fails with a config error if it is missing or holds no valid
  certificate, even when the URL is `http://`. With an `http://` URL the
  certificate is never used, and `open()` logs a warning saying so. A cluster
  certificate the CA does not cover is retried like a refused connection, up
  to `max_open_retries`, before `open()` fails. A rotated CA takes effect when
  the connector restarts. There is no option to accept any certificate.
- `document_id_field`: Optional top-level payload field supplying the
  document `_id`. Only a direct top-level key is looked up, so nested paths
  (for example `"order.id"`) are not supported. The value must be a string,
  integer, or boolean, not empty or only whitespace, and at most 512 bytes
  (OpenSearch's `_id` limit). A number written with a fraction or an exponent,
  `1.0` included, is not accepted. Only a JSON object supplies the field: a
  `Payload::Json` that is an object, or a `Payload::Raw` or `Payload::Proto`
  that parses to one. The fields the sink wraps other payloads in (`value`,
  `data`, `data_type`, `data_encoding`, `text`) never do, as
  [Behavior](#behavior) describes. When the field is absent from a message,
  the payload is not a JSON object, or the option is unset, the connector
  falls back to a generated, deterministic `_id`. A field that is present but
  `null`, an array, an object, a number with a fraction or an exponent, empty,
  only whitespace or too long does not fall back: the record is dropped as
  described in [Dropped Records](#dropped-records). `"_id"` itself is allowed
  and is removed from the indexed body. Other OpenSearch metadata fields
  (`_index`, `_routing`, `_source`, `_seq_no`, `_version`, `_primary_term`,
  `_ignored`, `_field_names`) fail config validation. See [Document
  ID](#document-id) for the number rules and what each mode buys you.
- `create_index_if_not_exists`: Create the index during `open()` when
  missing. Defaults to `true`. When `false` and no index or alias of that
  name exists, `open()` fails.
- `index_mapping`: Optional body of the create-index request (with `mappings`
  and, if wanted, `settings` at its top level), sent when the index is
  created. With `include_metadata = true` the sink adds its metadata templates
  to it, so it must be a table, and its `mappings` and
  `mappings.dynamic_templates`, when present, must be a table and an array, or
  `open()` fails config validation. It applies only to an index the sink
  creates (see [Aliases and Rollover](#aliases-and-rollover)). For example:

  ```toml
  [plugin_config.index_mapping.mappings.properties.count]
  type = "integer"
  ```

- `include_metadata`: Add `iggy_*` provenance fields to each document.
  Defaults to `true`.
- `batch_size`: Maximum documents per OpenSearch `_bulk` request. Defaults
  to `1000`. A value of `0` is raised to `1`. A request never holds more than
  one runtime batch, so the stream's `batch_length` caps it too, and a
  `batch_size` above `batch_length` has no effect.
- `max_bulk_bytes`: Maximum size in bytes of one `_bulk` request body.
  Defaults to `5242880` (5 MiB), and a value of `0` is raised to `1`. A
  request closes at whichever of `batch_size` and `max_bulk_bytes` it
  reaches first, and a document larger than the limit is sent on its own.
  OpenSearch rejects a body over its `http.max_content_length` (100 MiB by
  default, 10 MiB on some managed clusters) with a 413, which fails every
  document of the request permanently, so keep the limit below the
  cluster's. A single document larger than the cluster's limit fails on its
  own whatever this is set to.
- `timeout`: Per-request timeout as a humantime string, for example `30s`.
  Defaults to `30s`, and values under 1s are raised to 1s. Applies to every
  request the connector makes, including reading the response body. A value
  that does not parse logs a warning and becomes `1s`, not the default, and
  the same holds for `retry_delay` and `max_retry_delay`.
- `refresh`: OpenSearch bulk `refresh` parameter: `"false"`, `"true"`, or
  `"wait_for"`. Unset by default, which leaves OpenSearch's own default,
  `false`. Booleans are accepted for `true` and `false`, so an environment
  override such as `..._REFRESH=true` works. Any other value, a blank one
  included, fails config parsing. `"wait_for"` blocks the bulk response
  until the write is visible to search, but only at the *next* scheduled
  OpenSearch refresh cycle (default interval ~1s), not immediately. Do not
  assume a fixed short delay is enough to observe a write via `_search`
  afterward.
- `max_retries`: Maximum transient retries for a bulk request after the
  initial attempt, so `3` (the default) allows up to 4 attempts. The
  OpenSearch source and the Elasticsearch sink count total attempts in their
  `max_retries` instead. Each request has its own retry budget, so against an
  unreachable host a `consume()` call can block for about 2 minutes per
  request with the defaults: 4 attempts of up to the 30s `timeout`, plus
  backoff.
- `retry_delay` / `max_retry_delay`: Exponential backoff bounds for transient
  retries, shared by both bulk requests and `open()`-time requests (see
  `max_open_retries` below). Defaults to `500ms` / `5s`. If configured with
  `retry_delay > max_retry_delay`, the values are swapped and a warning is
  logged. A `Retry-After` header (in seconds) on a 429 answer to the whole
  bulk request can lengthen the computed backoff but never shorten it, so
  `Retry-After: 0` still waits the backoff. A 429 on one document inside a
  successful response carries no header, and other statuses, 503 included,
  ignore it. On a 429 it is honored up to `max_retry_delay`, and a longer
  value waits a random time between 80% of that limit and the limit. With the
  defaults, a `Retry-After: 30` uses up all retries in 12 to 15s of backoff.
  Raise `max_retry_delay`, `max_retries`, or both, to cover the rate-limit
  windows you expect.
- `max_open_retries`: Maximum transient retries for each `open()`-time
  request after its first attempt: the cluster health check, the index
  existence check, and index creation. Defaults to `5`. Paced by the same
  `retry_delay` / `max_retry_delay` backoff bounds used for bulk requests. A
  permanent failure (for example a rejected index mapping) is not retried and
  fails `open()` immediately. Against an unreachable host, `open()` can block
  for about 3 minutes with the defaults: 6 attempts of up to the 30s
  `timeout`, plus backoff. The runtime opens its sinks one at a time, so this
  also delays every connector loaded after this one. Lower `max_open_retries`
  or `timeout` to fail faster.
- `verbose_logging`: Log per-batch receive and index counts at `info` instead
  of `debug`. Defaults to `false`.

## Required Privileges

With the security plugin enabled, the configured user needs
`cluster_composite_ops` (for `_bulk`) at cluster scope, plus `crud` and
`indices:admin/get` on the target index pattern. It needs `create_index` there
too when the sink has to create the index, that is with
`create_index_if_not_exists = true` and no index of that name yet. For an
alias, a pattern that matches the alias name is enough, before and after a
rollover (see [Aliases and Rollover](#aliases-and-rollover)).

`open()` also probes `GET /_cluster/health`, which needs the cluster-scoped
`cluster:monitor/health` privilege. That privilege is deliberately *not*
required: a `403` on the probe still proves the cluster answered and the
credentials authenticated, so the connector logs a warning and continues. A
`401` (credentials rejected) still fails `open()`.

## Behavior

`Payload::Json` object values are indexed as documents. Non-object JSON
(arrays, scalars) is wrapped under a `value` field, since OpenSearch
documents must be objects. `Payload::Raw` bytes are parsed as JSON when
possible, otherwise indexed as `{data: <base64>, data_type: "raw",
data_encoding: "base64"}`. `Payload::Text` is indexed as `{text, data_type:
"text"}`. `Payload::Proto` holds text, for example from a `proto_convert`
transform on a stream. If the text is a JSON document it is indexed like
`Payload::Json`, otherwise like `Payload::Text`.

The sink writes a raw JSON payload compactly, with each number, string value
and other scalar as the text the producer sent, so numbers of any size stay
exact.
The keys of each object are written in sorted order. When an object repeats a
key, at any depth, the last value is written, as on a `json` stream. A raw
payload nested deeper than 127 levels of objects and arrays is indexed as
base64, although it is valid JSON. OpenSearch has a lower limit of its own:
with the default `index.mapping.depth.limit` of 20, it rejects a document
nested from 21 to 127 levels, and that document fails permanently.

A raw payload with a lone surrogate escape such as `\ud800` in any string is
indexed as base64 too. OpenSearch would store that string as sent, and a
strict JSON client then fails to read any search result that returns it.

Exact text does not make OpenSearch accept every number: it rejects one that
the type of its field cannot hold, such as `1e400` or a 30-digit integer in a
field it mapped as `float` or `long`, and that document fails permanently.

### Dropped Records

Two kinds of record cannot be indexed at all and are dropped:

- a `Payload::FlatBuffer` or `Payload::Avro` record, which the sink does not
  support
- a JSON object payload whose `document_id_field` value is `null`, an array,
  an object (such as a MongoDB `{"$oid": "..."}`), a number with a fraction
  or an exponent, empty, only whitespace, or over 512 bytes

The rest of the batch is still indexed, and `consume()` then returns
`InvalidRecordValue`, or the bulk error when the bulk request of the same
call fails too, so the call counts as failed in the runtime's `/stats`
`errors`. The first drop is logged as a warning and later ones at `debug`,
and the failed call's `error!` line lists every dropped offset (see [Delivery
Semantics](#delivery-semantics)). At most once, the runtime has already
committed the consumer offset, so a dropped record is not redelivered. At
least once, the call fails permanently and stops the delivery of that topic.
There is no dead-letter queue for these drops.

The sink acts on the payload variant it receives after decoding and
transforms, not on the stream's configured schema. A stream with a `json`
schema can therefore deliver `Payload::Proto` when a `proto_convert`
transform is applied.

### Ingest Pipelines

A pipeline on the index, set as `index.default_pipeline` or
`index.final_pipeline`, runs on every document the sink writes. When its
`drop` processor discards a document, OpenSearch answers that bulk item with a
2xx status (200 in practice) and `"result": "noop"`, without an error,
although the document is not in the index. The sink treats such an item as a
permanent failure, so it is never counted as indexed.

At most once, the rest of the batch is still indexed and the call fails. That
counts once in the runtime's `/stats` `errors`, and the sink logs the offset.
At least once, the delivery of the topic stops at that document (see [Delivery
Semantics](#delivery-semantics)). A restart does not help, since the pipeline
discards the document again. Change the pipeline so that it keeps the
document, or move the consumer offset past it.

A pipeline that discards documents on purpose therefore does not fit this
sink. Leave those messages out at the producer instead.

### Document ID

When `document_id_field` names a top-level field of a payload that is, or for
`Payload::Raw` and `Payload::Proto` parses to, a JSON object, that value, a
string, integer or boolean, becomes the document `_id` as its text. Otherwise
the connector generates a deterministic `_id` by hashing the exact Iggy
stream, topic, partition, offset, and message ID (blake3, hex-encoded),
prefixed `iggy_`. Hashing keeps the ID a fixed length regardless of how long
the stream and topic names are, where encoding them verbatim could exceed
OpenSearch's 512-byte `_id` limit. Because bulk `index` upserts on a repeated
`_id`, both modes make replaying the same message idempotent rather than
duplicating it: the generated ID is stable for a given stream, topic,
partition, offset, and message ID, and the natural-key ID is stable for a
given `document_id_field` value. With `document_id_field`, replaying an older
message overwrites a newer document that has the same `_id`, and the older
content stays until the newer message is written again.

The natural-key ID is stable only while the field holds the same value each
time the message is processed. The runtime runs the sink's transforms again on
a redelivered or replayed message, so a field that a transform fills with a
computed value, such as `uuid_v7`, gives a new `_id` each time, and the
message is indexed again as another document. Name a field the producer sends
and no transform computes, or leave `document_id_field` unset.

Since the `_id` is the value's text, the integer `17` and the string `"17"`
are the same `_id`, as are `true` and `"true"`. `-0` becomes `0`.

A number written with a fraction or an exponent, such as `1.5` or `1e2`, is
not accepted as an `_id`, and neither is `1.0`, although its value is whole. A
`json` stream, and Proto text that holds JSON, decode such a number as a
64-bit float, which rounds distinct numbers to one `_id`. A raw stream keeps
the number exact but rejects it too, so that one message gets the same `_id`
whatever the stream's schema. A record with such a key is one the sink cannot
index (see [Dropped Records](#dropped-records)): at most once it is dropped,
and at least once it stops the delivery of its topic, which [Delivery
Semantics](#delivery-semantics) says how to resume. This affects a producer
that writes whole numbers as floats. Python's `json.dumps` writes a `float` as
`1.0`, and pandas turns an integer column with missing values into floats.
Have such a producer send the key as an integer or a string.

An integer below -2^63 or above 2^64 - 1 supplies the `_id` only on a raw
stream: a `json` stream fails to decode the message, and Proto text that holds
one does not parse as JSON, so the whole document is indexed as text under a
generated `_id`.

Either way, an `_id` is unique only within one concrete index, so an alias
whose write index changes can hold two copies of one `_id` (see [Duplicate
IDs Across Backing Indices](#duplicate-ids-across-backing-indices)).

If a user-provided `document_id_field` value collides across otherwise
distinct messages, those messages will collapse into a single document in one
concrete index. Operators choosing this field are responsible for its
uniqueness.

When several messages of one batch have the same `_id`, the sink sends every
one of them, in message order, and OpenSearch writes them in that order, so
the last message's content is the one that stays. Each write raises the
document's `_version`, so a key that changes often costs one write for each
message. A message that OpenSearch rejects fails the call whichever copy it
is. Each message counts once, as indexed or as failed, and the count leans
toward failed: when a retry request gets no usable answer, a copy that was
written before and sent again in it counts as failed too.

When OpenSearch rejects one of these copies with a 429 or a 5xx, the sink
sends it again together with every later copy of the same `_id` that
had been written, in order. Sent alone, the retried copy would be written
last, and its older content would stay. Those later copies are written a
second time, which raises `_version` again.

When any copy of an `_id` fails, the document can be left with an older
copy's content. At least once, the
runtime redelivers the batch after a transient failure, which writes every
copy again, and a permanent one stops the delivery of the topic until its
cause is fixed (see [Delivery Semantics](#delivery-semantics)). At most
once, the older content stays until a newer message is written, and the sink
logs the offset.

The order rests on two things. OpenSearch runs the writes of one request to
one shard in the order they were sent. That is how it works, not something
its documentation promises, so with `document_id_field` the sink checks it
on every response: the copies of an `_id` written to one index must come
back with rising `_seq_no` values, or the response counts as malformed and
the request is sent again. A response that leaves out `_seq_no` for a
repeated `_id`, as a proxy that filters it would, cannot be checked and is a
permanent failure. The sink's tests also check the order against a live
cluster. And every copy of an `_id` reaches the same shard, which holds
unless an ingest pipeline rewrites `_id`, `_routing` or `_index`. Across the
requests of one batch the order holds because the sink finishes each
request, retries included, before it sends the next.

That order holds for requests the sink got an answer to. A bulk request that
the sink retried or gave up on can still reach OpenSearch later, after a
later request, of the same batch or of a later one, wrote a newer value for
the same `document_id_field` value. Bulk `index` is
last write wins, so the late request puts the older value back, and the sink
reports no error. It takes a request that OpenSearch processes after the sink
stopped waiting for it: after `timeout` has passed, for example on an
overloaded node, or after a dropped connection or a proxy's 502 or 504. A
generated `_id` belongs to one message, so there a late request rewrites the
same message. What can go back is whatever differs between two times the
message is processed: `iggy_ingested_at`, when the sink writes it, and any
value a transform takes from the clock or generates at random, such as
`timestamp_millis` or `uuid_v7`. A longer `timeout` makes a late request
rarer, and only leaving `document_id_field` unset rules out an older message
replacing a newer one.

OpenSearch rejects a document whose body has a top-level metadata field such
as `_id` or `_routing`. Payloads that already carry their own `_id`, such as
MongoDB- or CDC-shaped JSON, can set `document_id_field = "_id"`: the value
becomes the document `_id` and the key is removed from the indexed body, so
nothing is lost. An integer `_id` is stored as its string form. A MongoDB
extended JSON `_id` such as `{"$oid": "..."}` is an object, so the record is
dropped (see [Dropped Records](#dropped-records)).

Any other top-level metadata field is sent unchanged, and OpenSearch rejects
that document permanently while the rest of the batch still indexes. To drop
such a field before it reaches the sink, use the `delete_fields` transform.
It only acts on `json`-schema payloads, so JSON that arrives on a `raw` or
`text` stream has to be switched to the `json` schema first.

### Metadata

When `include_metadata` is enabled, the connector writes reserved `iggy_*`
fields after payload parsing, overwriting any same-named payload fields so
provenance reflects the true stream, topic, partition, offset, checksum, and
timestamps: `iggy_message_id`, `iggy_offset`, `iggy_stream`, `iggy_topic`,
`iggy_partition`, `iggy_checksum` (stored as a string, since checksums exceed
the precision JSON numbers can represent exactly), `iggy_timestamp`,
`iggy_origin_timestamp`, `iggy_ingested_at`, and `iggy_headers` when the
message carries headers. A message without headers has any `iggy_headers`
field of its payload removed, so the field keeps one shape across documents. A
top-level payload key that continues one of these names with a dot, such as
`iggy_headers.trace` or `iggy_offset.x`, is removed too, with or without
headers, since OpenSearch reads the dot as a path into the field. Under
`iggy_headers` the key would set the type of that header's field, and every
later document carrying the header could be rejected. Under any other field it
would make an object of a value the sink writes, and OpenSearch would reject
the document. No transform renames a field, so to keep such a value the
producer has to send it under another name.

Each header becomes a field under `iggy_headers`. Every value uses the same
shape, `{data: <string>, data_encoding: "utf8" | "base64"}`, so that one header
keeps one field type across messages:

```json
"iggy_headers": {
  "trace-id": {"data": "abc", "data_encoding": "utf8"},
  "~int32:1": {"data": "7", "data_encoding": "utf8"}
}
```

- A string key keeps its own name. A string key that starts with `~` becomes
  `~string:<key>`, and a string key that is not valid UTF-8 becomes
  `~string_b64:<base64url>`.
- A key of any other kind becomes `~<kind>:<value>`, for example `~int32:1`,
  `~bool:true`, `~float64:3ff8000000000000` (hex of the float bits) or
  `~raw:AQI` (unpadded base64url). Integer `1` and string `"1"` never share a
  name.
- `data` holds a string value as text, a raw value or a string value that is
  not valid UTF-8 as standard base64 (`data_encoding: "base64"`), and every
  other value as decimal or `true` / `false` text.

These names come from the SDK `headers` module, so they match the other sinks
that use it.

The sink also adds eight dynamic templates to the index it creates. Without
them, OpenSearch's date detection, or numeric detection when `index_mapping`
enables it, would map a field by its first value, as `date` for
`2026-12-11` or as a number for `123`, and reject every later value of
another kind:

- Four map `iggy_headers.*.data` as `keyword` whether a value reads as a
  string, a date or a number. Each names its `match_mapping_type`, so that a
  header key such as `x.data`, whose object lands on the same path, is not
  mapped as `keyword` and rejected.
- Four map `iggy_stream`, `iggy_topic`, `iggy_message_id` and
  `iggy_checksum` with OpenSearch's default string mapping, `text` with a
  `keyword` subfield, whatever their first value reads as. They match every
  type, since the sink only writes these fields as strings, and they come
  first, so they override any template of your own for these four fields.
  To keep your own mapping for one of them, give your template the sink's
  name for it, such as `iggy_stream_string`, and the sink does not add its
  own. An object in one of them is rejected too, for example from another
  writer sharing the index, or after `include_metadata` is turned off, since
  the templates stay on the index.

The templates are placed ahead of any `dynamic_templates` in
`index_mapping`, a template whose name is already there is not added again,
and all eight are skipped when `include_metadata = false`. An index that
already exists keeps its mapping, so add the templates to it by hand.
Updating a mapping replaces its whole `dynamic_templates` list, so read the
current list first with `GET <index>/_mapping`, put these eight ahead of its
entries, and send the merged list in `PUT <index>/_mapping`. Sending only
these eight would delete the index's own templates.

```json
[
  {"iggy_header_data": {"path_match": "iggy_headers.*.data", "match_mapping_type": "string", "mapping": {"type": "keyword"}}},
  {"iggy_header_data_date": {"path_match": "iggy_headers.*.data", "match_mapping_type": "date", "mapping": {"type": "keyword"}}},
  {"iggy_header_data_long": {"path_match": "iggy_headers.*.data", "match_mapping_type": "long", "mapping": {"type": "keyword"}}},
  {"iggy_header_data_double": {"path_match": "iggy_headers.*.data", "match_mapping_type": "double", "mapping": {"type": "keyword"}}},
  {"iggy_stream_string": {"path_match": "iggy_stream", "match_mapping_type": "*", "mapping": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}}},
  {"iggy_topic_string": {"path_match": "iggy_topic", "match_mapping_type": "*", "mapping": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}}},
  {"iggy_message_id_string": {"path_match": "iggy_message_id", "match_mapping_type": "*", "mapping": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}}},
  {"iggy_checksum_string": {"path_match": "iggy_checksum", "match_mapping_type": "*", "mapping": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}}}
]
```

A rolling alias needs them in an index template instead (see [Aliases and
Rollover](#aliases-and-rollover)).

Three hazards remain, all inherent to using header keys as field names:

- A header key containing a `.` is read as a path. Two keys collide when one
  extends the other with a `.data` or `.data_encoding` segment: with `a` and
  `a.data`, the path `iggy_headers.a.data` holds a string for one key and an
  object for the other. The document that comes second fails with a
  `mapper_parsing_exception`, or with an `illegal_argument_exception` when one
  document carries both keys. Keys such as `a` and `a.b` do not collide.
- A header key that starts with a `.`, has two in a row, or is only
  whitespace gives a field name OpenSearch does not accept, and the document
  fails.
- Header key cardinality is unbounded, but an index has a
  `index.mapping.total_fields.limit` (1000 by default). Past that limit,
  documents introducing a new header key fail with
  `illegal_argument_exception`. Set `include_metadata = false`, or raise the
  limit through `index_mapping` (or the index template of a rolling alias),
  if messages carry high-cardinality header keys.

All three are permanent per-item failures: at most once the document is lost,
and at least once the delivery of its topic stops at it (see [Delivery
Semantics](#delivery-semantics)).

**The timestamp fields do not share a unit.** `iggy_timestamp` and
`iggy_origin_timestamp` come from the Iggy message header and are
**microseconds** since the Unix epoch. `iggy_ingested_at` is stamped by this
connector and is **milliseconds**, matching the `meilisearch_sink`
convention. All three are indexed as `long`, so subtracting
one from another without converting first is off by a factor of 1000.

### Aliases and Rollover

`index` can name an alias, and the sink writes through it like an index. The
sink does not create an alias or its backing indices: with
`create_index_if_not_exists = true` and no alias yet, it creates a plain
index under that name, which cannot be rolled over. [Moving an existing
index behind the alias](#moving-an-existing-index-behind-the-alias) covers
that case. If the alias is removed later, `_bulk` creates the same plain
index on the next write, unless `action.auto_create_index` forbids it, and
that index matches no backing index template either.

`index_mapping` and the metadata templates from [Metadata](#metadata) apply
only to an index the sink creates, so the backing indices get them only from
an index template. Set up an alias `orders` before the sink first starts, in
OpenSearch Dashboards Dev Tools syntax:

1. Create the index template, before any backing index exists:

   ```text
   PUT _index_template/orders
   {
     "index_patterns": ["orders-*"],
     "priority": 100,
     "template": {
       "settings": {
         "index.mapping.total_fields.limit": 2000,
         "plugins.index_state_management.rollover_alias": "orders"
       },
       "mappings": {
         "dynamic_templates": [
           {"iggy_header_data": {"path_match": "iggy_headers.*.data", "match_mapping_type": "string", "mapping": {"type": "keyword"}}},
           {"iggy_header_data_date": {"path_match": "iggy_headers.*.data", "match_mapping_type": "date", "mapping": {"type": "keyword"}}},
           {"iggy_header_data_long": {"path_match": "iggy_headers.*.data", "match_mapping_type": "long", "mapping": {"type": "keyword"}}},
           {"iggy_header_data_double": {"path_match": "iggy_headers.*.data", "match_mapping_type": "double", "mapping": {"type": "keyword"}}},
           {"iggy_stream_string": {"path_match": "iggy_stream", "match_mapping_type": "*", "mapping": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}}},
           {"iggy_topic_string": {"path_match": "iggy_topic", "match_mapping_type": "*", "mapping": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}}},
           {"iggy_message_id_string": {"path_match": "iggy_message_id", "match_mapping_type": "*", "mapping": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}}},
           {"iggy_checksum_string": {"path_match": "iggy_checksum", "match_mapping_type": "*", "mapping": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}}}
         ]
       }
     }
   }
   ```

   It holds what `index_mapping` would, under its `template` object. The
   field limit stands in for any setting of your own and is optional. Its
   `priority` must be higher than that of any other template matching
   `orders-*`, or that other template applies instead. The eight metadata
   templates come first in `dynamic_templates`, since OpenSearch applies the
   first one that matches. The alias goes on the first index in setup step 3,
   never in the `aliases` of this template or of its component templates, or
   OpenSearch refuses to roll it over. A template that sets `data_stream`
   cannot be used: it only creates data streams, which the sink cannot write
   to. `POST _index_template/_simulate_index/orders-000002` shows what each
   backing index will get.
2. For rollover by ISM, create a policy, say `orders-rollover`, with an
   `ism_template` for `orders-*` and a `rollover` action that has a
   condition, such as `min_index_age` or `min_primary_shard_size`. A
   `rollover` action without one rolls over on every ISM run. The
   `ism_template` attaches the policy to each backing index as rollover
   creates it, and ISM reads the alias from the template's
   `plugins.index_state_management.rollover_alias`. Without ISM, roll over
   by hand with `POST orders/_rollover`.
3. Create the first backing index with the alias as its write index. The
   name ends in `-` and a number, which rollover increments:

   ```text
   PUT orders-000001
   {"aliases": {"orders": {"is_write_index": true}}}
   ```

   If the policy was created after this index, attach it once with
   `POST _plugins/_ism/add/orders-000001` and the body
   `{"policy_id": "orders-rollover"}`.
4. Check that `GET _alias/orders` shows `orders-000001` with
   `"is_write_index": true`. Without a write index, `_bulk` rejects every
   document with `no write index is defined for alias [orders]...` once the
   alias spans several indices, while `open()` only checks that the name
   exists. That failure is permanent: at most once every document is lost,
   and at least once the delivery of the topic stops at it (see [Delivery
   Semantics](#delivery-semantics)). An alias over a single unmarked index
   does accept writes, but a rollover then moves the alias to the new index,
   and searches through it lose the older documents.
5. Point the sink at the alias, so that a missing alias fails `open()`:

   ```toml
   [plugin_config]
   index = "orders"
   create_index_if_not_exists = false
   ```

The sink needs no restart or config change on rollover.

#### Moving an Existing Index Behind the Alias

To move a plain `orders` index that the sink already created, plan for
downtime: the sink is stopped from migration step 1 to step 6, so the
topic's retention (`message_expiry` and `max_topic_size`) must outlast it
(see the runtime's [sink delivery
guarantees](../../runtime/README.md#sink-delivery-guarantees)). The calls
need cluster-admin rights, not the sink's credentials. Check with
`GET _cat/allocation?v` that each node has room for a second copy of
`orders`, since crossing the flood-stage disk watermark makes every index
with a shard on that node read-only. Do setup steps 1 and 2, and check that
`POST _index_template/_simulate_index/orders-000001` shows the template's
mapping. Then:

1. Stop the sink on every runtime that runs it. With the local config
   provider, set `enabled = false` in the file of its active config version,
   and in `IGGY_CONNECTORS_SINK_<KEY>_ENABLED` if that is set, since it
   overrides the file. With the HTTP config provider, make a version with
   `enabled = false` the active one on the config server. Then restart the
   runtime process, or stop the runtime. Do not use
   `POST /sinks/{key}/restart` for this: it never checks `enabled`, so it
   starts the sink again. Wait for the log line
   `Sink: <name> is disabled (<key>)` on each runtime, or for the process to
   exit.

   A sink still writing hits the write block set in migration step 2. With
   `at_most_once` it drops every batch until it stops, and logs their
   offsets. With `at_least_once` its delivery stops at the first rejected
   batch and resumes from it after the restart in migration step 6.

2. Block other writers and make every acknowledged write visible to
   `_reindex`:

   ```text
   PUT orders/_block/write
   POST orders/_refresh
   ```

3. Create the copy without the alias, since `orders` is still an index name,
   and keep ISM off it until the swap, since its rollover fails without the
   alias. Then copy into it as a task:

   ```text
   PUT orders-000001
   {"settings": {"index.plugins.index_state_management.auto_manage": false}}

   POST _reindex?refresh=true&wait_for_completion=false
   {"source": {"index": "orders"}, "dest": {"index": "orders-000001"}}
   ```

   Go on only when `GET _tasks/<task id>` shows `"completed": true`, no
   `error`, empty `response.failures`, and `response.created` equal to
   `response.total`. Then check that both indices return the same `_count`,
   and that `GET orders-000001/_mapping` maps each field as the template
   intends, compared with `GET orders/_mapping`.

4. Unless the data in `orders` is disposable, snapshot it, and go on only on
   `"state": "SUCCESS"`:

   ```text
   PUT _snapshot/<repository>/<snapshot>?wait_for_completion=true
   {"indices": "orders", "include_global_state": false}
   ```

   Then wait for the copy's replicas, and go on only on `"timed_out": false`.
   On a single node, wait for `yellow` instead:

   ```text
   GET _cluster/health/orders-000001?wait_for_status=green&timeout=5m
   ```

5. Swap the alias, which deletes `orders` for good. First check that
   `GET orders/_alias` lists no other alias you still need, since those go
   with the index:

   ```text
   POST _aliases
   {"actions": [
     {"add": {"index": "orders-000001", "alias": "orders", "is_write_index": true}},
     {"remove_index": {"index": "orders"}}
   ]}
   ```

   Go on only if it returns `"acknowledged": true`.

6. Check the write index as in setup step 4. With ISM, attach the policy
   with `POST _plugins/_ism/add/orders-000001` and the body
   `{"policy_id": "orders-rollover"}`. If the copy already meets a size or
   document-count condition, ISM rolls it over within a few job runs.
   `min_index_age` counts from the copy's creation. Apply setup step 5, and
   undo migration step 1 on every runtime, wherever `enabled` was set. Then
   wait until `GET /sinks/{key}` returns `"status": "running"` on every
   runtime that runs the sink. A sink that failed to start returns
   `"status": "error"`. If its `last_error` says only that the plugin failed
   to initialize, the cause is in a log message starting
   `Failed to open OpenSearch sink connector`, or for a configuration the
   sink could not parse, `Failed to parse configuration for sink connector`.
   Fix the cause and restart that runtime. `running` means only that the
   sink started. [Delivery Semantics](#delivery-semantics) covers writes
   that fail afterwards.

Before migration step 5, `orders` still holds every document:

- If a check in migration step 3 fails, delete the copy with
  `DELETE orders-000001`, since a wrong mapping needs a new index. Fix the
  cause and retry from migration step 3.
- If the snapshot or the health check in migration step 4 fails, fix the
  cause and repeat that step.
- To abort, delete the copy, lift the write block, and undo migration step 1
  on every runtime. The template and policy from setup steps 1 and 2 stay in
  place for a later attempt:

  ```text
  PUT orders/_settings
  {"index.blocks.write": null}
  ```

After migration step 5, `orders` comes back only from the snapshot. Restore
it with both `rename_pattern` and `rename_replacement`, since the alias now
holds the name `orders`, under a name outside `orders-*`, such as
`restored-orders`, so that the template and the ISM policy do not match it.
Then copy it into the alias without overwriting what the sink wrote after
migration step 6:

```text
POST _reindex
{"source": {"index": "restored-orders"}, "dest": {"index": "orders", "op_type": "create"}, "conflicts": "proceed"}
```

Documents the sink already wrote again count as `version_conflicts`, so
`created` does not equal `total` here. A document whose `_id` sits in an
older backing index is still copied (see [Duplicate IDs Across Backing
Indices](#duplicate-ids-across-backing-indices)). See [Restore
snapshots](https://docs.opensearch.org/latest/tuning-your-cluster/availability-and-recovery/snapshots/snapshot-restore/).

#### Duplicate IDs Across Backing Indices

An `_id` is unique only within one concrete index. When the write index
changes between two writes of the same `_id`, on rollover or a manual alias
swap, the second write creates a new document in the new write index instead
of replacing the first. This covers a replayed message and an ordinary update
to the same `document_id_field` value alike, and a search over the alias can
return both copies while the old index stays in it.

Where that matters, write to a concrete index, or deduplicate at query time:
collapse on a keyword field that holds the key, sorted newest first, for
example by `iggy_timestamp` (written with `include_metadata = true`). `_id`
itself cannot be collapsed on, and a string field under default mapping is
`text`, so use its `.keyword` subfield or map it as `keyword` in the
template. Which field holds the key depends on how the sink sets `_id`:

- With `document_id_field`, collapse on the field it names. Two settings
  leave no field that holds the key. With `document_id_field = "_id"`, the
  sink removes `_id` from the indexed body. With one of the sink's own
  [metadata](#metadata) fields, such as `iggy_offset`, and
  `include_metadata = true`, the `_id` takes the payload's value, and the
  sink then replaces that field in the indexed body with its own metadata
  value, or removes it. In both, the producer has to send the key in a
  second field whose name does not start with `iggy_`, since no transform
  copies one field into another. For a metadata field,
  `include_metadata = false` keeps the payload's value too, but drops
  `iggy_timestamp`, the sort field suggested above.
- With generated IDs, no field holds the key. The closest is
  `iggy_message_id.keyword`, written only with `include_metadata = true` and
  unique only if producers keep message IDs unique.

## Delivery Semantics

The sink supports both of the runtime's sink delivery guarantees (see the
[runtime README](../../runtime/README.md#sink-delivery-guarantees)).

The runtime re-emits the sink's log lines under the target `connector`, with
the module path of each line in the `connector_target` field: this crate's
lines carry `iggy_connector_opensearch_sink`, and those of the SDK code built
into the plugin, such as config-parse errors and open-time retry warnings,
carry `iggy_connector_sdk`. Filter on that field, not on the target, and
include both prefixes.

**A failure at `open()` time is visible in both modes.** A missing index or
alias with `create_index_if_not_exists = false`, a persistently unreachable
cluster, and similar setup failures put the connector in `"status": "error"`
on the runtime's `GET /sinks/{key}`. Its `last_error` only says the plugin
failed to initialize, so the sink logs the cause as an `error!` reading
`Failed to open OpenSearch sink connector with ID: <id>: <cause>`.

**At most once (the default), a failed batch is lost.** A failed `consume()`
counts in `/stats` `errors`, but the status stays `"running"`, `last_error`
stays empty, the runtime does not redeliver the batch, and the connector keeps
indexing later messages. Alert on the `/stats` `errors` counter.

**At least once (`[delivery] guarantee = "at_least_once"`), no message is
skipped.** OpenSearch acknowledges a bulk write once it is in the translog,
which with the default `index.translog.durability = request` is fsynced first.
The sink writes inside `consume()` and fails the call whenever any document of
it was not indexed, and after the first failed chunk it sends nothing more of
that call, since the runtime hands the batch over again from its first
unflushed message. Document IDs are deterministic, so a redelivered document
overwrites itself instead of duplicating, as long as it lands in the same
concrete index (see [Duplicate IDs Across Backing
Indices](#duplicate-ids-across-backing-indices)) and no transform computes
its `document_id_field` value (see [Document ID](#document-id)).

- A transient failure (HTTP 429 or 5xx, a client-side `timeout`, a refused
  connection, an unreadable response) that outlasts `max_retries` is retried
  by the runtime, until the cause clears or, when `retry_max_attempts` is
  set, until the attempts run out, which stops the delivery of that topic. A
  call with both a transient and a permanent failure counts as transient, so
  it is retried until the transient cause clears and then stops at the
  permanent one. A malformed `_bulk` response also counts as transient, so
  a proxy that keeps returning one is retried without end unless
  `retry_max_attempts` is set. Such a response has the wrong number of
  items, an item without a 2xx, 4xx or 5xx status, a successful item whose
  `result` is missing or is not `created`, `updated` or `noop`, copies of
  one `_id` whose `_seq_no` values do not rise, or a top-level `errors` flag
  that disagrees with the items.
- A permanent failure stops the delivery of that topic at that batch, while
  the sink's other topics keep delivering: a mapping conflict, an
  index with `index.blocks.write` set, a reserved field such as `_id` in the
  body, a document an [ingest pipeline](#ingest-pipelines) discards, a record
  the sink cannot index at all, a response without `_seq_no` for a repeated
  `_id` (see [Document ID](#document-id)), or any other whole-request
  status, such as 401, 403, an HTTP 408 or 413 (see `max_bulk_bytes`). Fix
  the cause and restart the sink, or move the consumer offset past the
  document as the runtime's [sink delivery
  guarantees](../../runtime/README.md#sink-delivery-guarantees) describe.

A stopped delivery shows on `GET /sinks/{key}` as `"status": "error"` with a
`last_error`. At least once, alert on that status.

**Every failed call names its lost or rejected documents.** The sink logs one
`error!` with the stream, topic, partition and the offsets of the documents it
did not index, as ranges such as `offsets [10-19, 25]`. It gives the error the
call returned and, when the call also dropped records the sink cannot index,
their count and the first one's reason. At most once, these are the offsets to
replay. With `document_id_field`, replaying an offset overwrites any newer
document with the same `_id`. At least once, they are the documents that
failed, and the runtime hands the whole batch over again from its first
unflushed message: after its capped backoff following a transient failure, or
after a restart once a permanent one is fixed. Documents left unsent after an
at-least-once failure are not indexed either, and the line gives only their
count, as "not attempted", since that redelivery covers them.

Within a single `consume()` call, a `_bulk` request can return HTTP 200 while
individual documents fail. This connector parses the per-item `items[]`
results rather than trusting the top-level status, so a batch with one bad
document among many still indexes the valid ones. Item failures are classified
as retryable (HTTP 429/5xx, or a 2xx item that carries an error) or permanent
(any other 4xx, including OpenSearch mapping/parsing errors, and a 2xx item
with `"result": "noop"`, which an [ingest pipeline](#ingest-pipelines)
discarded). Retryable items are resent under the same `max_retries` and
backoff bounds that govern a whole-request failure, so a `429` from a
saturated indexing queue does not cost those documents. The retry leaves out
the documents already settled, except that with `document_id_field` the
later copies of a resent item's `_id` that had been written go with it (see
[Document ID](#document-id)).
Permanent item failures are never resent.
Anything still failing once retries are exhausted is reported as a failed
document for the batch, with the consequences described above for each
delivery guarantee. When retries run out on a failure of the whole request,
such as a timeout, a 5xx or a malformed response, every document of that
request is reported as failed, including any that OpenSearch may already have
indexed.

**Counters.** In the runtime's `/stats` `errors`, each failed `consume()` call
adds one. The sink's own retries, up to `max_retries` for each bulk request,
run inside one call, so a call that fails after them counts once. At least
once, each redelivery by the runtime is a new call and counts again if it
fails. When the delivery stops, for example on a permanent failure or once
`retry_max_attempts` runs out, the runtime counts the stop as well, so the
last failed call and the stop together add two.

The sink's own counters, reported in its close-time log line, count documents:
`documents_indexed` the messages OpenSearch indexed and `errors` the
dropped or failed ones, leaving out those not attempted. `errors` can include
documents OpenSearch indexed but did not confirm. Both counters count
messages, not distinct documents, so a redelivered or replayed batch is
indexed and counted again, while a message the sink sends again in a retry
counts once. A retry by the sink resends the same `_id`, so it adds no extra
copy within one concrete index. A redelivered or replayed batch
adds none either, unless a transform computes its `document_id_field` value
(see [Document ID](#document-id)).
