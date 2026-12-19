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

//! Indexes Iggy messages into an `OpenSearch` index or alias with the `_bulk` API.

use async_trait::async_trait;
use base64::{display::Base64Display, engine::general_purpose};
use bytes::{BufMut, Bytes, BytesMut};
use iggy_common::{IggyTimestamp, calculate_256};
use iggy_connector_sdk::{
    ConsumedMessage, Error, JsonHeaders, MessagesMetadata, Payload, Sink, TopicMetadata,
    retry::{
        RetryPolicy, is_transient_status, parse_duration, requested_retry_after, retry_after_delay,
        retry_async, retry_backoff,
    },
    sink_connector,
};
use opensearch::{
    OpenSearch,
    auth::Credentials,
    cert::{Certificate, CertificateValidation},
    cluster::ClusterHealthParts,
    http::{
        Method, StatusCode,
        headers::HeaderMap,
        response::Response,
        transport::{SingleNodeConnectionPool, TransportBuilder},
    },
    indices::{IndicesCreateParts, IndicesExistsParts},
    params::Refresh,
};
use secrecy::{ExposeSecret, SecretString};
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{IgnoredAny, Visitor},
    ser::SerializeMap,
};
use serde_json::{Map, Value, json, value::RawValue};
use simd_json::{OwnedValue, StaticNode, owned::Object as DecodedObject};
use std::{
    borrow::Cow,
    collections::{
        BTreeMap, HashMap, HashSet,
        hash_map::{DefaultHasher, Entry},
    },
    future::Future,
    hash::{Hash, Hasher},
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::Duration,
};
use tokio::time::sleep;
use tracing::{debug, error, info, warn};
use url::{Host, Url};

sink_connector!(OpenSearchSink);

const HEADER_DATA_PATH_MATCH: &str = "iggy_headers.*.data";
const HEADERS_FIELD: &str = "iggy_headers";
/// Every field `DocumentMetadata` writes. A payload field of the same name is
/// dropped, so the document never holds one name twice.
const METADATA_FIELDS: [&str; 10] = [
    "iggy_message_id",
    "iggy_offset",
    "iggy_stream",
    "iggy_topic",
    "iggy_partition",
    "iggy_checksum",
    "iggy_timestamp",
    "iggy_origin_timestamp",
    "iggy_ingested_at",
    HEADERS_FIELD,
];
/// Name and `match_mapping_type` of each keyword template for header `data`.
/// `long` and `double` cover an index with `numeric_detection` enabled.
const HEADER_DATA_TEMPLATES: [(&str, &str); 4] = [
    ("iggy_header_data", "string"),
    ("iggy_header_data_date", "date"),
    ("iggy_header_data_long", "long"),
    ("iggy_header_data_double", "double"),
];
/// Name and field of each template that maps a string field the sink writes
/// with `OpenSearch`'s default string mapping, whatever date or numeric
/// detection makes of its first value.
const STRING_METADATA_TEMPLATES: [(&str, &str); 4] = [
    ("iggy_stream_string", "iggy_stream"),
    ("iggy_topic_string", "iggy_topic"),
    ("iggy_message_id_string", "iggy_message_id"),
    ("iggy_checksum_string", "iggy_checksum"),
];
const DEFAULT_CREATE_INDEX_IF_NOT_EXISTS: bool = true;
const DEFAULT_INCLUDE_METADATA: bool = true;
const DEFAULT_BATCH_SIZE: usize = 1000;
// Below the 10 MiB `http.max_content_length` of small managed clusters.
const DEFAULT_MAX_BULK_BYTES: usize = 5 * 1024 * 1024;
const DEFAULT_TIMEOUT: &str = "30s";
const DEFAULT_RETRY_DELAY: &str = "500ms";
const DEFAULT_MAX_RETRY_DELAY: &str = "5s";
const DEFAULT_MAX_RETRIES: u32 = 3;
const DEFAULT_MAX_OPEN_RETRIES: u32 = 5;
const ENCODING_BASE64: &str = "base64";
/// Room beside a binary payload's base64 text for the action line and the
/// metadata of a typical message. Longer names or headers grow the buffer.
const BINARY_LINE_OVERHEAD: usize = 1024;
const GENERATED_ID_PREFIX: &str = "iggy_";
const INDEX_ALREADY_EXISTS_ERROR: &str = "resource_already_exists_exception";
const NOOP_ITEM_REASON: &str = "OpenSearch did not index the document (result noop), likely because an ingest \
     pipeline's drop processor (index.default_pipeline or index.final_pipeline) discarded it";

/// `OpenSearch` rejects `_id` values longer than 512 bytes. Payload-supplied IDs
/// are checked before the batch is built because that rejection fails the whole
/// `_bulk` call with an `action_request_validation_exception` rather than the
/// one item: a single oversized ID would cost every document in its chunk.
const MAX_DOCUMENT_ID_BYTES: usize = 512;
/// Levels of objects and arrays `RawJsonReader` reads. It recurses for each
/// level, so the limit bounds its stack. A deeper raw payload is indexed as
/// base64.
const MAX_RAW_JSON_DEPTH: usize = 127;
const MAX_ERROR_BODY_CHARS: usize = 512;
const MAX_INDEX_NAME_BYTES: usize = 255;
const FORBIDDEN_INDEX_NAME_CHARS: [char; 12] =
    ['\\', '/', '*', '?', '"', '<', '>', '|', ' ', ',', '#', ':'];
const FORBIDDEN_INDEX_NAME_PREFIXES: [char; 3] = ['_', '-', '+'];
const ID_METADATA_FIELD: &str = "_id";
// OpenSearch rejects each of these in a document body, and unlike `_id` the
// sink has nowhere to put the value, so as `document_id_field` every document
// that carries one would fail.
const METADATA_FIELDS_INVALID_AS_DOCUMENT_ID: [&str; 8] = [
    "_index",
    "_routing",
    "_source",
    "_seq_no",
    "_version",
    "_primary_term",
    "_ignored",
    "_field_names",
];

// Connector-owned rather than exposing `opensearch::params::Refresh` directly:
// keeps this config's wire format under this connector's own control instead
// of an internal detail of the opensearch crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(try_from = "RefreshPolicyRepr")]
/// The `_bulk` `refresh` parameter.
pub enum RefreshPolicy {
    /// Refresh the affected shards before responding.
    True,
    /// Do not refresh, `OpenSearch`'s default.
    False,
    /// Respond once a scheduled refresh has made the documents searchable.
    WaitFor,
}

// The runtime parses environment overrides into typed JSON, so
// `..._REFRESH=true` arrives as a boolean while TOML writes the string "true".
#[derive(Deserialize)]
#[serde(untagged)]
enum RefreshPolicyRepr {
    Flag(bool),
    Name(String),
}

impl TryFrom<RefreshPolicyRepr> for RefreshPolicy {
    type Error = String;

    fn try_from(repr: RefreshPolicyRepr) -> Result<Self, Self::Error> {
        match repr {
            RefreshPolicyRepr::Flag(true) => Ok(Self::True),
            RefreshPolicyRepr::Flag(false) => Ok(Self::False),
            RefreshPolicyRepr::Name(name) => match name.as_str() {
                "true" => Ok(Self::True),
                "false" => Ok(Self::False),
                "wait_for" => Ok(Self::WaitFor),
                other => Err(format!(
                    "unknown refresh policy '{other}', expected true, false or wait_for"
                )),
            },
        }
    }
}

impl From<RefreshPolicy> for Refresh {
    fn from(policy: RefreshPolicy) -> Self {
        match policy {
            RefreshPolicy::True => Self::True,
            RefreshPolicy::False => Self::False,
            RefreshPolicy::WaitFor => Self::WaitFor,
        }
    }
}

// The runtime parses environment overrides into typed JSON, so a password of
// digits arrives as a number. Rejecting it would fail parsing with an error
// that quotes the value, and the SDK logs that error.
#[derive(Deserialize)]
#[serde(untagged)]
enum PasswordRepr {
    Text(String),
    Number(serde_json::Number),
    Flag(bool),
}

impl From<PasswordRepr> for SecretString {
    fn from(repr: PasswordRepr) -> Self {
        match repr {
            PasswordRepr::Text(text) => Self::from(text),
            PasswordRepr::Number(number) => Self::from(number.to_string()),
            PasswordRepr::Flag(flag) => Self::from(flag.to_string()),
        }
    }
}

fn deserialize_password<'de, D>(deserializer: D) -> Result<Option<SecretString>, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<PasswordRepr>::deserialize(deserializer)?.map(SecretString::from))
}

/// The `plugin_config` table of an `OpenSearch` sink connector.
// No `Serialize`: nothing serializes this type, and `serde_secret::serialize_secret`
// writes a `SecretString` credential in plaintext.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenSearchSinkConfig {
    /// Base URL of the cluster. A path is kept as the base for every request.
    pub url: String,
    /// Target index or alias.
    pub index: String,
    /// HTTP Basic user. Set together with `password`.
    pub username: Option<String>,
    /// HTTP Basic password. Set together with `username`.
    #[serde(default, deserialize_with = "deserialize_password")]
    pub password: Option<SecretString>,
    /// Top-level payload field whose value becomes the document `_id`.
    /// Without it, the `_id` is generated.
    pub document_id_field: Option<String>,
    /// Create a missing index at startup. Defaults to `true`.
    pub create_index_if_not_exists: Option<bool>,
    /// Body of the create-index request, applied only to an index the sink creates.
    pub index_mapping: Option<Value>,
    /// Add the `iggy_*` provenance fields to each document. Defaults to `true`.
    pub include_metadata: Option<bool>,
    /// Maximum documents per `_bulk` request. Defaults to 1000.
    pub batch_size: Option<usize>,
    /// Maximum bytes per `_bulk` request. Defaults to 5 MiB.
    pub max_bulk_bytes: Option<usize>,
    /// Timeout per request, such as `"30s"`. Values under 1s become 1s.
    pub timeout: Option<String>,
    /// `refresh` parameter of each `_bulk` request. Unset leaves `OpenSearch`'s default.
    pub refresh: Option<RefreshPolicy>,
    /// Transient retries for a bulk request after the first attempt. Defaults to 3.
    pub max_retries: Option<u32>,
    /// First backoff delay for bulk and startup retries. Defaults to `"500ms"`.
    pub retry_delay: Option<String>,
    /// Longest backoff delay for bulk and startup retries. Defaults to `"5s"`.
    pub max_retry_delay: Option<String>,
    /// Transient retries for each startup request after the first attempt. Defaults to 5.
    pub max_open_retries: Option<u32>,
    /// Log per-batch counts at info instead of debug.
    pub verbose_logging: Option<bool>,
    /// PEM file of extra CA certificates to trust for an `https://` URL.
    pub tls_ca_cert_path: Option<String>,
}

// A derived `Debug` would print `url` verbatim, credentials included, which
// `open()` rejects but only after this value may have been formatted.
impl std::fmt::Debug for OpenSearchSinkConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenSearchSinkConfig")
            .field("url", &redact_url_credentials(&self.url))
            .field("index", &self.index)
            .field("username", &self.username)
            .field("password", &self.password)
            .field("document_id_field", &self.document_id_field)
            .field(
                "create_index_if_not_exists",
                &self.create_index_if_not_exists,
            )
            .field("index_mapping", &self.index_mapping)
            .field("include_metadata", &self.include_metadata)
            .field("batch_size", &self.batch_size)
            .field("max_bulk_bytes", &self.max_bulk_bytes)
            .field("timeout", &self.timeout)
            .field("refresh", &self.refresh)
            .field("max_retries", &self.max_retries)
            .field("retry_delay", &self.retry_delay)
            .field("max_retry_delay", &self.max_retry_delay)
            .field("max_open_retries", &self.max_open_retries)
            .field("verbose_logging", &self.verbose_logging)
            .field("tls_ca_cert_path", &self.tls_ca_cert_path)
            .finish()
    }
}

/// Indexes consumed messages into `OpenSearch` with the `_bulk` API.
pub struct OpenSearchSink {
    id: u32,
    config: ResolvedOpenSearchSinkConfig,
    client: Option<OpenSearch>,
    invocations_count: AtomicU64,
    documents_indexed: AtomicU64,
    errors_count: AtomicU64,
    // Warns at most once per connector instance instead of once per record,
    // so a persistently misconfigured document_id_field can't flood logs.
    missing_document_id_field_warned: AtomicBool,
    // A stream with an unsupported schema would otherwise warn at the message rate.
    invalid_record_warned: AtomicBool,
    // When set, a failed chunk ends the call, since the runtime redelivers the
    // batch.
    at_least_once: bool,
}

// `OpenSearch` derives `Debug` down through its `Transport`, and
// `opensearch::auth::Credentials::Basic` derives `Debug` on its raw
// `(String, String)` without redaction, so a derived `Debug` on this struct
// would print the Basic-auth password in plaintext once `client` is set.
impl std::fmt::Debug for OpenSearchSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenSearchSink")
            .field("id", &self.id)
            .field("config", &self.config)
            .field("client", &self.client.is_some())
            .field("invocations_count", &self.invocations_count)
            .field("documents_indexed", &self.documents_indexed)
            .field("errors_count", &self.errors_count)
            .field(
                "missing_document_id_field_warned",
                &self.missing_document_id_field_warned,
            )
            .field("invalid_record_warned", &self.invalid_record_warned)
            .field("at_least_once", &self.at_least_once)
            .finish()
    }
}

struct ResolvedOpenSearchSinkConfig {
    url: String,
    index: String,
    username: Option<String>,
    password: Option<SecretString>,
    document_id_field: Option<String>,
    create_index_if_not_exists: bool,
    index_mapping: Option<Value>,
    include_metadata: bool,
    batch_size: usize,
    max_bulk_bytes: usize,
    timeout: Duration,
    refresh: Option<Refresh>,
    max_retries: u32,
    retry_delay: Duration,
    max_retry_delay: Duration,
    max_open_retries: u32,
    verbose_logging: bool,
    tls_ca_cert_path: Option<String>,
}

// `derive(Debug)` would print `url` verbatim; `open()` isn't what redacts it.
impl std::fmt::Debug for ResolvedOpenSearchSinkConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedOpenSearchSinkConfig")
            .field("url", &redact_url_credentials(&self.url))
            .field("index", &self.index)
            .field("username", &self.username)
            .field("password", &self.password)
            .field("document_id_field", &self.document_id_field)
            .field(
                "create_index_if_not_exists",
                &self.create_index_if_not_exists,
            )
            .field("index_mapping", &self.index_mapping)
            .field("include_metadata", &self.include_metadata)
            .field("batch_size", &self.batch_size)
            .field("max_bulk_bytes", &self.max_bulk_bytes)
            .field("timeout", &self.timeout)
            .field("refresh", &self.refresh)
            .field("max_retries", &self.max_retries)
            .field("retry_delay", &self.retry_delay)
            .field("max_retry_delay", &self.max_retry_delay)
            .field("max_open_retries", &self.max_open_retries)
            .field("verbose_logging", &self.verbose_logging)
            .field("tls_ca_cert_path", &self.tls_ca_cert_path)
            .finish()
    }
}

impl ResolvedOpenSearchSinkConfig {
    // Not a `From` impl: the swap warning below needs the connector ID,
    // which only the caller (`OpenSearchSink::new`) has in scope.
    fn resolve(id: u32, config: OpenSearchSinkConfig) -> Self {
        let mut retry_delay = parse_duration(config.retry_delay.as_deref(), DEFAULT_RETRY_DELAY);
        let mut max_retry_delay =
            parse_duration(config.max_retry_delay.as_deref(), DEFAULT_MAX_RETRY_DELAY);
        if retry_delay > max_retry_delay {
            warn!(
                "OpenSearch sink connector ID: {id}: retry_delay ({:?}) exceeds max_retry_delay ({:?}). Swapping values.",
                retry_delay, max_retry_delay
            );
            std::mem::swap(&mut retry_delay, &mut max_retry_delay);
        }

        Self {
            url: config.url,
            index: config.index.trim().to_string(),
            username: trimmed_non_empty(config.username),
            password: config
                .password
                .filter(|password| !is_blank_secret(password)),
            document_id_field: trimmed_non_empty(config.document_id_field),
            create_index_if_not_exists: config
                .create_index_if_not_exists
                .unwrap_or(DEFAULT_CREATE_INDEX_IF_NOT_EXISTS),
            index_mapping: config.index_mapping,
            include_metadata: config.include_metadata.unwrap_or(DEFAULT_INCLUDE_METADATA),
            // Clamped to 1, where both already mean one document per request.
            batch_size: config.batch_size.unwrap_or(DEFAULT_BATCH_SIZE).max(1),
            max_bulk_bytes: config
                .max_bulk_bytes
                .unwrap_or(DEFAULT_MAX_BULK_BYTES)
                .max(1),
            // Clamped to 1s: a zero timeout expires every request at once, so open() never connects.
            timeout: parse_duration(config.timeout.as_deref(), DEFAULT_TIMEOUT)
                .max(Duration::from_secs(1)),
            refresh: config.refresh.map(Into::into),
            max_retries: config.max_retries.unwrap_or(DEFAULT_MAX_RETRIES),
            retry_delay,
            max_retry_delay,
            max_open_retries: config.max_open_retries.unwrap_or(DEFAULT_MAX_OPEN_RETRIES),
            verbose_logging: config.verbose_logging.unwrap_or(false),
            tls_ca_cert_path: trimmed_non_empty(config.tls_ca_cert_path),
        }
    }
}

impl OpenSearchSink {
    /// Creates the sink. It connects in `open()`.
    #[must_use]
    pub fn new(id: u32, config: OpenSearchSinkConfig) -> Self {
        Self {
            id,
            config: ResolvedOpenSearchSinkConfig::resolve(id, config),
            client: None,
            invocations_count: AtomicU64::new(0),
            documents_indexed: AtomicU64::new(0),
            errors_count: AtomicU64::new(0),
            missing_document_id_field_warned: AtomicBool::new(false),
            invalid_record_warned: AtomicBool::new(false),
            at_least_once: false,
        }
    }

    fn validate_config(&self) -> Result<(), Error> {
        if self.config.index.is_empty() {
            return Err(Error::InvalidConfigValue(
                "OpenSearch index cannot be empty".to_string(),
            ));
        }

        validate_index_name(&self.config.index)?;
        if let Some(field) = self.config.document_id_field.as_deref()
            && METADATA_FIELDS_INVALID_AS_DOCUMENT_ID.contains(&field)
        {
            return Err(Error::InvalidConfigValue(format!(
                "OpenSearch document_id_field '{field}' is a metadata field that OpenSearch rejects in a document"
            )));
        }
        let _: Option<Value> = self.index_creation_body()?;

        match (&self.config.username, &self.config.password) {
            (Some(_), None) => Err(Error::InvalidConfigValue(
                "OpenSearch username is set without a password".to_string(),
            )),
            (None, Some(_)) => Err(Error::InvalidConfigValue(
                "OpenSearch password is set without a username".to_string(),
            )),
            _ => Ok(()),
        }
    }

    async fn connect(&mut self) -> Result<(), Error> {
        self.validate_config()?;
        let normalized_url = normalize_url(self.id, &self.config.url)?;
        info!(
            "Opening OpenSearch sink connector with ID: {} for URL: {}, index: {}",
            self.id,
            redact_url_credentials(&normalized_url),
            self.config.index
        );

        let ca_certificate = self.load_ca_certificate().await?;
        let client = self.create_client(&normalized_url, ca_certificate)?;
        self.check_connectivity(&client).await?;
        self.ensure_index_exists(&client).await?;
        self.client = Some(client);

        info!(
            "Successfully opened OpenSearch sink connector with ID: {}",
            self.id
        );
        Ok(())
    }

    /// Reads `tls_ca_cert_path` once at `open()`, so a wrong path or a file
    /// without a PEM certificate fails the connector before any request.
    async fn load_ca_certificate(&self) -> Result<Option<Certificate>, Error> {
        let Some(path) = self.config.tls_ca_cert_path.as_deref() else {
            return Ok(None);
        };
        let pem = tokio::fs::read(path).await.map_err(|error| {
            Error::InvalidConfigValue(format!(
                "Cannot read OpenSearch tls_ca_cert_path '{path}': {error}"
            ))
        })?;
        Certificate::from_pem(&pem).map(Some).map_err(|error| {
            Error::InvalidConfigValue(format!(
                "OpenSearch tls_ca_cert_path '{path}' holds no usable PEM certificate: {error}"
            ))
        })
    }

    /// Takes the normalized URL rather than normalizing again, so
    /// `normalize_url`'s warnings are emitted once per `open()`.
    fn create_client(
        &self,
        normalized_url: &str,
        ca_certificate: Option<Certificate>,
    ) -> Result<OpenSearch, Error> {
        warn_if_credentials_use_insecure_http(
            self.id,
            &self.config.url,
            normalized_url,
            self.config.password.is_some(),
        );

        let url = Url::parse(normalized_url)
            .map_err(|error| Error::Connection(format!("Invalid OpenSearch URL: {error}")))?;
        let plain_http = url.scheme() == "http";
        // The transport defaults to no timeout at all, and unlike the per-call
        // `tokio::time::timeout` guards this also covers reading response bodies.
        let mut builder =
            TransportBuilder::new(SingleNodeConnectionPool::new(url)).timeout(self.config.timeout);
        if let (Some(username), Some(password)) = (&self.config.username, &self.config.password) {
            builder = builder.auth(Credentials::Basic(
                username.to_owned(),
                password.expose_secret().to_owned(),
            ));
        }
        if let Some(certificate) = ca_certificate {
            if plain_http {
                warn!(
                    "OpenSearch sink connector ID: {}: tls_ca_cert_path is set but the URL uses http://, so the certificate is never used.",
                    self.id
                );
            }
            // Trusts the CA and still checks the hostname, so a private CA does
            // not weaken verification the way accepting any certificate would.
            builder = builder.cert_validation(CertificateValidation::Full(certificate));
        }

        // A CA certificate's body is only parsed here, after load checked its
        // PEM markers, so a damaged one surfaces as a build error and is
        // reported as config.
        let transport = builder.build().map_err(|error| {
            self.config.tls_ca_cert_path.as_deref().map_or_else(
                || {
                    Error::Connection(format!(
                        "Failed to build OpenSearch transport: {}",
                        ErrorChain(&error)
                    ))
                },
                |path| {
                    Error::InvalidConfigValue(format!(
                        "OpenSearch TLS setup with tls_ca_cert_path '{path}' failed: {}",
                        ErrorChain(&error)
                    ))
                },
            )
        })?;
        Ok(OpenSearch::new(transport))
    }

    /// Retries a transiently failing `open()`-time call, so one blip does not
    /// park the connector in `Error` until an operator restarts it.
    async fn retry_on_open<T, F, Fut>(&self, operation: &str, call: F) -> Result<T, Error>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T, Error>>,
    {
        let policy = RetryPolicy {
            max_attempts: self.config.max_open_retries.saturating_add(1),
            base_delay: self.config.retry_delay,
            max_delay: self.config.max_retry_delay,
        };
        retry_async(
            policy,
            &format!("OpenSearch sink connector ID: {}: {operation}", self.id),
            is_transient_error,
            call,
        )
        .await
        .map_err(|failure| {
            if failure.exhausted {
                Error::InitError(format!(
                    "OpenSearch {operation} failed after {} retries ({})",
                    self.config.max_open_retries, failure.error
                ))
            } else {
                failure.into_error()
            }
        })
    }

    async fn check_connectivity(&self, client: &OpenSearch) -> Result<(), Error> {
        self.retry_on_open("health check", || self.cluster_health(client))
            .await
    }

    async fn cluster_health(&self, client: &OpenSearch) -> Result<(), Error> {
        let response = tokio::time::timeout(
            self.config.timeout,
            client.cluster().health(ClusterHealthParts::None).send(),
        )
        .await
        .map_err(|_| {
            Error::HttpRequestFailed(format!(
                "OpenSearch health check timed out after {:?}",
                self.config.timeout
            ))
        })?
        .map_err(|error| map_client_error("health check", &error))?;

        let status = response.status_code();
        if status.is_success() {
            return Ok(());
        }

        // A 403 only means cluster:monitor/health is missing, not that the cluster is down.
        if status == StatusCode::FORBIDDEN {
            warn!(
                "OpenSearch sink connector ID: {}: health check returned 403: the configured user lacks the cluster-scoped cluster:monitor/health privilege. Treating the cluster as reachable; grant that privilege to restore the check.",
                self.id
            );
            return Ok(());
        }

        let body = response.text().await.unwrap_or_default();
        Err(map_status_error("health check", status, &body))
    }

    async fn ensure_index_exists(&self, client: &OpenSearch) -> Result<(), Error> {
        if self
            .retry_on_open("index existence check", || self.index_exists(client))
            .await?
        {
            info!(
                "OpenSearch sink connector ID: {}: index '{}' already exists",
                self.id, self.config.index
            );
            return Ok(());
        }

        if !self.config.create_index_if_not_exists {
            return Err(Error::InitError(format!(
                "OpenSearch index '{}' does not exist and create_index_if_not_exists=false",
                self.config.index
            )));
        }

        self.retry_on_open("index creation", || self.create_index(client))
            .await
    }

    async fn index_exists(&self, client: &OpenSearch) -> Result<bool, Error> {
        let response = client
            .indices()
            .exists(IndicesExistsParts::Index(&[&self.config.index]))
            .send()
            .await
            .map_err(|error| map_client_error("index existence check", &error))?;

        let status = response.status_code();
        if status.is_success() {
            return Ok(true);
        }

        // A missing index comes back as a 404 response, not a transport error,
        // so anything else is a genuine failure worth surfacing.
        if status == StatusCode::NOT_FOUND {
            return Ok(false);
        }

        let body = response.text().await.unwrap_or_default();
        Err(map_status_error("index existence check", status, &body))
    }

    /// The user's `index_mapping` with the sink's own metadata templates in
    /// front. Dynamic date detection would otherwise map the first date-like
    /// header value, stream name or topic name as `date`, after which any
    /// ordinary string in that field is rejected. The templates come first
    /// because `OpenSearch` applies the first matching one.
    fn index_creation_body(&self) -> Result<Option<Value>, Error> {
        let mut body = match &self.config.index_mapping {
            Some(mapping) => mapping.clone(),
            None if self.config.include_metadata => Value::Object(Map::new()),
            None => return Ok(None),
        };
        if self.config.include_metadata {
            prepend_metadata_templates(&mut body)?;
        }
        Ok(Some(body))
    }

    async fn create_index(&self, client: &OpenSearch) -> Result<(), Error> {
        info!(
            "OpenSearch sink connector ID: {}: creating index '{}'",
            self.id, self.config.index
        );

        let indices = client.indices();
        let request = indices.create(IndicesCreateParts::Index(&self.config.index));
        let response = if let Some(body) = self.index_creation_body()? {
            request.body(body).send().await
        } else {
            request.send().await
        }
        .map_err(|error| map_client_error("index creation", &error))?;

        let status = response.status_code();
        if status.is_success() {
            info!(
                "OpenSearch sink connector ID: {}: created index '{}'",
                self.id, self.config.index
            );
            return Ok(());
        }

        let body = response.text().await.unwrap_or_default();
        // Another runtime instance winning the create race is not an error.
        if is_index_already_exists_error(&body) {
            info!(
                "OpenSearch sink connector ID: {}: index '{}' was created concurrently",
                self.id, self.config.index
            );
            return Ok(());
        }

        Err(map_status_error("index creation", status, &body))
    }

    fn prepare_document(
        &self,
        topic_metadata: &TopicMetadata,
        messages_metadata: &MessagesMetadata,
        mut message: ConsumedMessage,
    ) -> Result<PreparedDocument, Error> {
        let payload =
            std::mem::replace(&mut message.payload, Payload::Raw(Vec::new())).into_json_document();

        // Outlives the document, which borrows a raw payload's values from it.
        let raw_bytes;
        let PayloadDocument {
            fields: mut document,
            is_object,
        } = match payload {
            Payload::Json(value) => PayloadDocument::from_decoded(value),
            Payload::Raw(bytes) => {
                raw_bytes = bytes;
                PayloadDocument::from_raw(&raw_bytes)
            }
            Payload::Text(text) | Payload::Proto(text) => PayloadDocument::from_text(text),
            // The payload's own type, since a transform can change it from
            // the stream schema. Not its `Display`, which prints the content.
            other @ (Payload::FlatBuffer(_) | Payload::Avro(_)) => {
                return Err(Error::InvalidRecordValue(format!(
                    "Unsupported payload format for OpenSearch sink: {}",
                    other.schema()
                )));
            }
        };

        let id = match self.document_id_from_field(is_object.then_some(&document))? {
            Some(id) => {
                // OpenSearch rejects `_id` in the body, and its value lives on
                // as the document `_id`, so nothing is lost.
                if self.config.document_id_field.as_deref() == Some(ID_METADATA_FIELD) {
                    document.remove(ID_METADATA_FIELD);
                }
                id
            }
            None => generated_document_id(
                topic_metadata,
                messages_metadata,
                message.offset,
                message.id,
            ),
        };

        let metadata = if self.config.include_metadata {
            remove_reserved_fields(self.id, &mut document);
            Some(DocumentMetadata {
                topic_metadata,
                messages_metadata,
                message: &message,
                ingested_at: IggyTimestamp::now().as_millis(),
            })
        } else {
            None
        };

        PreparedDocument::new(
            &self.config.index,
            id,
            message.offset,
            &IndexedDocument {
                fields: &document,
                metadata,
            },
            document.line_capacity(),
        )
    }

    fn log_invalid_record(&self, error: &Error) {
        if self.invalid_record_warned.swap(true, Ordering::Relaxed) {
            debug!(
                "Dropping invalid OpenSearch sink record for connector ID: {}, reason: {error}",
                self.id
            );
            return;
        }
        warn!(
            "Dropping invalid OpenSearch sink record for connector ID: {}, reason: {error}. Further drops are counted and logged at debug level.",
            self.id
        );
    }

    /// `object` is `None` when the payload was not a JSON object. The sink
    /// then wrapped it in fields of its own, such as `data_type` or `value`,
    /// which are not fields of the message and must not supply its `_id`.
    fn document_id_from_field(
        &self,
        object: Option<&DocumentFields<'_>>,
    ) -> Result<Option<String>, Error> {
        let Some(field) = self.config.document_id_field.as_deref() else {
            return Ok(None);
        };
        let Some(candidate) = object.and_then(|object| object.id_candidate(field)) else {
            if !self
                .missing_document_id_field_warned
                .swap(true, Ordering::Relaxed)
            {
                warn!(
                    "OpenSearch sink connector ID: {}: document_id_field '{field}' missing from a message, or its payload is not a JSON object. Falling back to a generated ID. Further occurrences will not be logged individually.",
                    self.id
                );
            }
            return Ok(None);
        };

        let id = match candidate {
            IdCandidate::Text(id) => id,
            IdCandidate::NonInteger => {
                return Err(Error::InvalidRecordValue(format!(
                    "OpenSearch document_id_field '{field}' must be an integer, not a number with a fraction or an exponent"
                )));
            }
            IdCandidate::Unsupported => {
                return Err(Error::InvalidRecordValue(format!(
                    "OpenSearch document_id_field '{field}' must be a string, integer, or boolean"
                )));
            }
        };

        // Checked via `.trim()`, but `id` itself stays untrimmed - whitespace can be meaningful.
        if id.trim().is_empty() {
            return Err(Error::InvalidRecordValue(format!(
                "OpenSearch document_id_field '{field}' is empty"
            )));
        }
        if id.len() > MAX_DOCUMENT_ID_BYTES {
            return Err(Error::InvalidRecordValue(format!(
                "OpenSearch document_id_field '{field}' exceeds the {MAX_DOCUMENT_ID_BYTES} byte limit"
            )));
        }

        Ok(Some(id.into_owned()))
    }

    async fn index_documents(
        &self,
        client: &OpenSearch,
        documents: Vec<PreparedDocument>,
    ) -> Result<usize, PartialIndexError> {
        let mut indexed = 0;
        let mut failed_offsets = Vec::new();
        // At most once, stopping early would lose the remaining chunks, and the
        // first error is kept as the one to act on. At least once, the runtime
        // redelivers the batch, so the loop stops at the first failed chunk.
        let mut first_error: Option<Error> = None;

        let chunks = BulkChunks {
            documents: &documents,
            max_documents: self.config.batch_size,
            max_bytes: self.config.max_bulk_bytes,
        };
        for chunk in chunks {
            let outcome = self.index_chunk(client, chunk).await;
            indexed += outcome.indexed;
            first_error = first_error.or_else(|| outcome.error(&self.config.index));
            failed_offsets.extend(outcome.failed_offsets);
            debug!(
                "OpenSearch sink with ID: {} indexed {}/{} documents",
                self.id,
                indexed,
                documents.len()
            );
            if self.at_least_once && first_error.is_some() {
                break;
            }
        }

        first_error.map_or(Ok(indexed), |error| {
            Err(PartialIndexError {
                indexed,
                not_attempted: documents.len() - indexed - failed_offsets.len(),
                failed_offsets,
                error,
            })
        })
    }

    /// Sends one chunk until each document is indexed or has failed for good.
    ///
    /// Copies of one `_id` go in message order, and the last one stays:
    /// `OpenSearch` runs a request's items for one shard in order. That is
    /// observed, not documented, so `check_copy_order` verifies it on every
    /// response and the delivery tests check it live. It assumes no ingest
    /// pipeline rewrites `_id`, `_routing` or `_index`.
    async fn index_chunk(
        &self,
        client: &OpenSearch,
        documents: &[PreparedDocument],
    ) -> BulkOutcome {
        let mut delivery = ChunkDelivery::new(documents);
        // Rebuilt only when the pending set changes. Cloning `Bytes` is cheap.
        let mut body = build_bulk_body(&delivery.pending_documents());
        let mut retries = 0u32;

        loop {
            let mut retry_after = None;
            let failure = match tokio::time::timeout(
                self.config.timeout,
                self.send_bulk(client, &body),
            )
            .await
            {
                Ok(Ok(response)) => {
                    let status = response.status_code();
                    if status.is_success() {
                        // A bulk call answers 200 even when individual documents
                        // fail, so the per-item results decide the outcome.
                        match response.json::<BulkResponseBody>().await {
                            Ok(payload) => {
                                let parsed = parse_bulk_response(&payload, delivery.pending.len())
                                    .and_then(|attempt| {
                                        // Generated IDs never repeat.
                                        if self.config.document_id_field.is_some() {
                                            check_copy_order(
                                                &payload,
                                                &delivery.pending_documents(),
                                            )?;
                                        }
                                        Ok(attempt)
                                    });
                                match parsed {
                                    Ok(attempt) => {
                                        let rejected = attempt.retryable.len();
                                        delivery.record(attempt);
                                        if rejected == 0 || retries >= self.config.max_retries {
                                            return delivery.into_outcome();
                                        }
                                        if delivery.retry() {
                                            body = build_bulk_body(&delivery.pending_documents());
                                        }
                                        format!(
                                            "{rejected} document(s) rejected with a transient status, first: {}",
                                            delivery
                                                .transient_failure
                                                .as_deref()
                                                .unwrap_or("unknown")
                                        )
                                    }
                                    // No retry would bring the missing number, so
                                    // this stops the delivery and does not loop.
                                    Err(error @ BulkResponseError::CopyOrderUnknown { .. }) => {
                                        delivery.fail_pending(
                                            DocumentState::Permanent,
                                            format!("unverifiable bulk response: {error}"),
                                        );
                                        return delivery.into_outcome();
                                    }
                                    // Outcome unknown, so retry. Sending it again
                                    // does no harm: the request ends with each
                                    // `_id`'s newest copy that can still be written.
                                    Err(error) => {
                                        format!("untrusted bulk response: {error}")
                                    }
                                }
                            }
                            // Outcome unknown, so retry, as above.
                            Err(error) => {
                                format!(
                                    "failed to parse bulk response body: {}",
                                    ErrorChain(&error)
                                )
                            }
                        }
                    } else {
                        // Read before the body is consumed below: `text()`/`json()`
                        // take `response` by value, so the header is gone once
                        // either is called.
                        if status == StatusCode::TOO_MANY_REQUESTS {
                            retry_after = requested_retry_after(response.headers());
                        }
                        let response_body = response.text().await.unwrap_or_default();
                        let error = if status == StatusCode::PAYLOAD_TOO_LARGE {
                            payload_too_large(delivery.pending.len(), body.len())
                        } else {
                            map_status_error("bulk request", status, &response_body)
                        };
                        if !is_transient_status(status) {
                            // Fails only what this request held.
                            delivery.fail_pending(DocumentState::Permanent, error.to_string());
                            return delivery.into_outcome();
                        }
                        error.to_string()
                    }
                }
                // A send error never carries an HTTP status: the transport
                // returns every status as a response, so all of them are
                // retried like a timeout.
                Ok(Err(error)) => ErrorChain(&error).to_string(),
                Err(_) => format!("timed out after {:?}", self.config.timeout),
            };

            if retries >= self.config.max_retries {
                delivery.fail_pending(
                    DocumentState::Transient,
                    format!(
                        "OpenSearch bulk request failed after {} retries ({failure})",
                        self.config.max_retries
                    ),
                );
                return delivery.into_outcome();
            }

            retries += 1;
            self.sleep_before_retry(retries, &failure, retry_after)
                .await;
        }
    }

    /// Sends the prebuilt NDJSON body as is. `Bulk::body` wraps it in the
    /// crate's newline-delimited body type, which the transport copies into a
    /// fresh buffer on every request, while a `Bytes` body is passed through as
    /// a refcount clone.
    async fn send_bulk(
        &self,
        client: &OpenSearch,
        body: &Bytes,
    ) -> Result<Response, opensearch::Error> {
        #[derive(Serialize)]
        struct BulkQuery {
            #[serde(skip_serializing_if = "Option::is_none")]
            refresh: Option<Refresh>,
        }

        client
            .transport()
            .send(
                Method::Post,
                "/_bulk",
                HeaderMap::new(),
                Some(&BulkQuery {
                    refresh: self.config.refresh,
                }),
                Some(body),
                None,
            )
            .await
    }

    /// Waits out the backoff before a bulk retry, for an already-incremented
    /// `retries`.
    /// `retry_after` can lengthen that wait up to `max_retry_delay` but never
    /// shorten it: a `Retry-After: 0` would otherwise spend every retry at
    /// once, and an hours-long one would stall the sink.
    async fn sleep_before_retry(&self, retries: u32, failure: &str, retry_after: Option<Duration>) {
        let max_delay = self.config.max_retry_delay;
        let backoff = retry_backoff(self.config.retry_delay, retries, max_delay);
        let delay = retry_after_delay(retry_after, backoff, max_delay);
        warn!(
            "OpenSearch sink connector ID: {}: bulk request failed (retry {}/{}): {}.{} Retrying in {:?}...",
            self.id,
            retries,
            self.config.max_retries,
            failure,
            RetryAfterCapNote {
                requested: retry_after,
                max_delay,
            },
            delay
        );
        sleep(delay).await;
    }
}

#[async_trait]
impl Sink for OpenSearchSink {
    async fn open(&mut self) -> Result<(), Error> {
        let result = self.connect().await;
        if let Err(error) = &result {
            // The runtime keeps only "Plugin initialization failed", so this
            // line is the only place the cause is recorded.
            error!(
                "Failed to open OpenSearch sink connector with ID: {}: {error}",
                self.id
            );
        }
        result
    }

    async fn consume(
        &self,
        topic_metadata: &TopicMetadata,
        messages_metadata: MessagesMetadata,
        messages: Vec<ConsumedMessage>,
    ) -> Result<(), Error> {
        let invocation = self.invocations_count.fetch_add(1, Ordering::Relaxed) + 1;

        let verbose = self.config.verbose_logging;
        macro_rules! log_progress {
            ($($tt:tt)+) => {
                if verbose {
                    info!($($tt)+)
                } else {
                    debug!($($tt)+)
                }
            };
        }

        log_progress!(
            "OpenSearch sink with ID: {} received: {} messages, schema: {}, stream: {}, topic: {}, partition: {}, offset: {}, invocation: {}",
            self.id,
            messages.len(),
            messages_metadata.schema,
            topic_metadata.stream,
            topic_metadata.topic,
            messages_metadata.partition_id,
            messages_metadata.current_offset,
            invocation
        );

        let client = self
            .client
            .as_ref()
            .ok_or_else(|| Error::Connection("OpenSearch client not initialized".to_string()))?;

        let messages_count = messages.len();
        let mut documents = Vec::with_capacity(messages_count);
        let mut lost_offsets = Vec::new();
        let mut first_invalid = None;
        for message in messages {
            let offset = message.offset;
            // One message failing preparation must not discard the documents
            // already built from earlier messages in this batch.
            match self.prepare_document(topic_metadata, &messages_metadata, message) {
                Ok(document) => documents.push(document),
                Err(error) => {
                    lost_offsets.push(offset);
                    self.log_invalid_record(&error);
                    let _: &mut Error = first_invalid.get_or_insert(error);
                }
            }
        }
        let invalid_records = lost_offsets.len();
        if invalid_records > 0 {
            let _: u64 = self
                .errors_count
                .fetch_add(invalid_records as u64, Ordering::Relaxed);
        }
        // Kept for the log line, since a bulk error replaces it as the result.
        let first_invalid_reason = first_invalid.as_ref().map(ToString::to_string);

        // Invalid records are reported after the valid ones are indexed, so the
        // drops reach /stats without costing their siblings.
        let mut indexed = 0;
        let mut not_attempted = 0;
        let mut result = first_invalid.map_or(Ok(()), Err);
        if !documents.is_empty() {
            match self.index_documents(client, documents).await {
                Ok(count) => {
                    indexed = count;
                    log_progress!(
                        "OpenSearch sink connector ID: {}: indexed {} of {} messages into index '{}'",
                        self.id,
                        indexed,
                        messages_count,
                        self.config.index
                    );
                }
                Err(partial) => {
                    indexed = partial.indexed;
                    not_attempted = partial.not_attempted;
                    let _: u64 = self
                        .errors_count
                        .fetch_add(partial.failed_offsets.len() as u64, Ordering::Relaxed);
                    lost_offsets.extend(partial.failed_offsets);
                    result = Err(partial.error);
                }
            }
            let _: u64 = self
                .documents_indexed
                .fetch_add(indexed as u64, Ordering::Relaxed);
        }

        if let Err(error) = &result {
            lost_offsets.sort_unstable();
            error!(
                "Failed to index OpenSearch sink batch for connector ID: {}, index: {}, stream: {}, topic: {}, partition: {}, indexed: {}, failed: {} at offsets [{}], not attempted: {}, error: {}{}",
                self.id,
                self.config.index,
                topic_metadata.stream,
                topic_metadata.topic,
                messages_metadata.partition_id,
                indexed,
                lost_offsets.len(),
                OffsetRanges(&lost_offsets),
                not_attempted,
                error,
                InvalidRecordsNote {
                    count: invalid_records,
                    first_reason: first_invalid_reason.as_deref(),
                }
            );
        }
        result
    }

    fn enable_at_least_once(&mut self) -> Result<(), Error> {
        self.at_least_once = true;
        Ok(())
    }

    async fn close(&mut self) -> Result<(), Error> {
        info!(
            "OpenSearch sink connector with ID: {} is closing. Stats: {} invocations, {} documents indexed, {} errors",
            self.id,
            self.invocations_count.load(Ordering::Relaxed),
            self.documents_indexed.load(Ordering::Relaxed),
            self.errors_count.load(Ordering::Relaxed)
        );

        self.client = None;
        info!("OpenSearch sink connector with ID: {} is closed.", self.id);
        Ok(())
    }
}

/// A document serialized once as its two bulk lines, so chunking measures the
/// exact bytes every bulk body and retry then reuses.
#[derive(Debug)]
struct PreparedDocument {
    /// Also inside `lines`. Kept apart to find copies of one `_id` on a retry.
    id: String,
    offset: u64,
    /// The `index` action line and the document source, each ending in a newline.
    lines: Bytes,
}

impl PreparedDocument {
    /// `capacity` is the expected length of the lines where it is known
    /// before they are written, and zero otherwise.
    fn new(
        index: &str,
        id: String,
        offset: u64,
        document: &impl Serialize,
        capacity: usize,
    ) -> Result<Self, Error> {
        let mut lines = Vec::with_capacity(capacity);
        serde_json::to_writer(
            &mut lines,
            &BulkActionLine {
                index: BulkActionTarget { index, id: &id },
            },
        )
        .map_err(|error| {
            Error::Serialization(format!(
                "Failed to serialize OpenSearch bulk action: {error}"
            ))
        })?;
        lines.push(b'\n');
        serde_json::to_writer(&mut lines, document).map_err(|error| {
            Error::Serialization(format!("Failed to serialize OpenSearch document: {error}"))
        })?;
        lines.push(b'\n');
        // `Bytes` keeps a `Vec`'s spare capacity, which growth leaves at up to
        // the length again, for as long as the batch is held.
        lines.shrink_to_fit();
        Ok(Self {
            id,
            offset,
            lines: Bytes::from(lines),
        })
    }

    /// Bytes this document adds to a bulk body.
    const fn bulk_bytes(&self) -> usize {
        self.lines.len()
    }
}

/// Splits documents into bulk requests of at most `max_documents` documents
/// and `max_bytes` bytes, since a body above the cluster's
/// `http.max_content_length` is rejected whole with a 413. A document larger
/// than `max_bytes` cannot be split, so it goes alone, and one above the
/// cluster's limit still gets a 413.
struct BulkChunks<'a> {
    documents: &'a [PreparedDocument],
    max_documents: usize,
    max_bytes: usize,
}

impl<'a> Iterator for BulkChunks<'a> {
    type Item = &'a [PreparedDocument];

    fn next(&mut self) -> Option<Self::Item> {
        if self.documents.is_empty() {
            return None;
        }
        let mut bytes = 0;
        let mut end = 0;
        // At least one document per chunk, or a zero limit would loop forever.
        for document in self.documents.iter().take(self.max_documents.max(1)) {
            let size = document.bulk_bytes();
            if end > 0 && bytes + size > self.max_bytes {
                break;
            }
            bytes += size;
            end += 1;
        }
        debug_assert!(end > 0, "a chunk must hold at least one document");
        let (chunk, rest) = self.documents.split_at(end);
        self.documents = rest;
        Some(chunk)
    }
}

#[derive(Debug)]
struct PartialIndexError {
    indexed: usize,
    failed_offsets: Vec<u64>,
    /// Left unsent after an at-least-once failure, to be redelivered.
    not_attempted: usize,
    error: Error,
}

/// Result of one chunk across its attempts. Each document counts once.
#[derive(Debug, PartialEq, Eq)]
struct BulkOutcome {
    indexed: usize,
    failed_offsets: Vec<u64>,
    transient: bool,
    first_failure: Option<String>,
}

impl BulkOutcome {
    fn error(&self, index: &str) -> Option<Error> {
        let failure = self.first_failure.as_deref()?;
        let failed = self.failed_offsets.len();
        let message = format!(
            "OpenSearch bulk indexing into '{index}' failed for {failed} of {} documents: {failure}",
            failed + self.indexed
        );
        Some(if self.transient {
            Error::HttpRequestFailed(message)
        } else {
            Error::PermanentHttpError(message)
        })
    }
}

/// Per-item breakdown of a single `_bulk` call. `OpenSearch` answers 200 with a
/// per-item list in request order, so `permanent` and `retryable` hold
/// positions into the slice that was sent.
#[derive(Debug, Default, PartialEq, Eq)]
struct BulkAttempt {
    indexed: usize,
    permanent: Vec<usize>,
    first_permanent_failure: Option<String>,
    retryable: Vec<usize>,
    first_retryable_failure: Option<String>,
}

/// A chunk document's state after the last attempt that sent it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DocumentState {
    Unsent,
    Indexed,
    /// Rejected for good or dropped by a pipeline. Never resent.
    Permanent,
    /// Rejected with a 429 or 5xx, or sent in a request with no usable answer.
    Transient,
}

/// One chunk's documents across attempts. Holds a state per document, not
/// totals, since `retry` can resend an indexed one.
struct ChunkDelivery<'a> {
    documents: &'a [PreparedDocument],
    states: Vec<DocumentState>,
    /// Positions in `documents` to send next, in message order.
    pending: Vec<usize>,
    first_permanent_failure: Option<String>,
    /// Why the `Transient` documents failed.
    transient_failure: Option<String>,
}

impl<'a> ChunkDelivery<'a> {
    fn new(documents: &'a [PreparedDocument]) -> Self {
        Self {
            documents,
            states: vec![DocumentState::Unsent; documents.len()],
            pending: (0..documents.len()).collect(),
            first_permanent_failure: None,
            transient_failure: None,
        }
    }

    fn pending_documents(&self) -> Vec<&'a PreparedDocument> {
        self.pending
            .iter()
            .map(|&position| &self.documents[position])
            .collect()
    }

    /// Applies a response to the pending documents. The attempt's positions
    /// index `pending`.
    fn record(&mut self, attempt: BulkAttempt) {
        for &position in &self.pending {
            self.states[position] = DocumentState::Indexed;
        }
        for &sent in &attempt.permanent {
            self.states[self.pending[sent]] = DocumentState::Permanent;
        }
        for &sent in &attempt.retryable {
            self.states[self.pending[sent]] = DocumentState::Transient;
        }
        if self.first_permanent_failure.is_none() {
            self.first_permanent_failure = attempt.first_permanent_failure;
        }
        self.transient_failure = attempt.first_retryable_failure;
    }

    /// Narrows `pending` to the rejected documents plus each later indexed
    /// copy of their `_id`, and says whether it changed. Resent alone, an
    /// older copy would land after the newer one and its content would stay.
    ///
    /// Invariant: a request with a copy of an `_id` has every later copy
    /// that can still be written.
    fn retry(&mut self) -> bool {
        let mut rejected_ids = HashSet::new();
        let documents = self.documents;
        let states = &self.states;
        let retried: Vec<usize> = self
            .pending
            .iter()
            .copied()
            .filter(|&position| {
                let id = documents[position].id.as_str();
                match states[position] {
                    DocumentState::Transient => {
                        let _: bool = rejected_ids.insert(id);
                        true
                    }
                    DocumentState::Indexed => rejected_ids.contains(id),
                    DocumentState::Permanent | DocumentState::Unsent => false,
                }
            })
            .collect();
        let changed = retried.len() != self.pending.len();
        self.pending = retried;
        changed
    }

    /// Fails every pending document, including an indexed copy this request
    /// resent. That errs on the side of failure: the index holds the copy
    /// before it only if the request was applied in part.
    fn fail_pending(&mut self, state: DocumentState, reason: String) {
        for &position in &self.pending {
            self.states[position] = state;
        }
        if state == DocumentState::Transient {
            self.transient_failure = Some(reason);
        } else if self.first_permanent_failure.is_none() {
            self.first_permanent_failure = Some(reason);
        }
    }

    /// A transient reason wins over a permanent one, since the outcome is
    /// retried. A document with no recorded result counts as failed for now,
    /// so a chunk never passes with one unaccounted for.
    fn into_outcome(self) -> BulkOutcome {
        let failed_offsets: Vec<u64> = self
            .documents
            .iter()
            .zip(&self.states)
            .filter(|&(_, &state)| state != DocumentState::Indexed)
            .map(|(document, _)| document.offset)
            .collect();
        let transient = self
            .states
            .iter()
            .any(|&state| matches!(state, DocumentState::Transient | DocumentState::Unsent));
        let reason = if transient {
            self.transient_failure.or(self.first_permanent_failure)
        } else {
            self.first_permanent_failure
        };
        BulkOutcome {
            indexed: self.documents.len() - failed_offsets.len(),
            first_failure: if failed_offsets.is_empty() {
                None
            } else {
                Some(reason.unwrap_or_else(|| "no result was recorded".to_string()))
            },
            failed_offsets,
            transient,
        }
    }
}

/// Log-line tail saying that a `Retry-After` went past `max_retry_delay`, so
/// the shorter logged delay does not look like a bug. Empty for a header
/// within the limit or no header at all.
struct RetryAfterCapNote {
    requested: Option<Duration>,
    max_delay: Duration,
}

impl std::fmt::Display for RetryAfterCapNote {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.requested
            .filter(|requested| *requested > self.max_delay)
            .map_or(Ok(()), |requested| {
                write!(
                    f,
                    " Retry-After asked for {requested:?}, past the {:?} max_retry_delay.",
                    self.max_delay
                )
            })
    }
}

/// Log-line tail naming the records the sink could not index at all. Empty
/// when there are none.
struct InvalidRecordsNote<'a> {
    count: usize,
    first_reason: Option<&'a str>,
}

impl std::fmt::Display for InvalidRecordsNote<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.first_reason {
            Some(reason) if self.count > 0 => write!(
                f,
                ", invalid records: {}, first invalid record: {reason}",
                self.count
            ),
            _ => Ok(()),
        }
    }
}

/// Sorted offsets shown as ranges, such as `10-19, 25`, to keep one log line
/// per failed batch.
struct OffsetRanges<'a>(&'a [u64]);

impl std::fmt::Display for OffsetRanges<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut offsets = self.0.iter().copied().peekable();
        let mut first = true;
        while let Some(start) = offsets.next() {
            let mut end = start;
            while offsets.next_if(|&next| next == end + 1).is_some() {
                end += 1;
            }
            if !first {
                f.write_str(", ")?;
            }
            first = false;
            if start == end {
                write!(f, "{start}")?;
            } else {
                write!(f, "{start}-{end}")?;
            }
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct BulkActionLine<'a> {
    index: BulkActionTarget<'a>,
}

#[derive(Serialize)]
struct BulkActionTarget<'a> {
    #[serde(rename = "_index")]
    index: &'a str,
    #[serde(rename = "_id")]
    id: &'a str,
}

/// Concatenates the `_bulk` NDJSON payload (alternating action line and
/// document line per document) into one `Bytes` buffer, or shares the lines of
/// a single document. Takes references so a retry can rebuild just the
/// rejected subset without cloning documents.
fn build_bulk_body(documents: &[&PreparedDocument]) -> Bytes {
    // A single document's lines already form a whole body, so share them
    // instead of copying. This matters most for a document larger than
    // `max_bulk_bytes`, which `BulkChunks` sends alone.
    if let [document] = documents {
        return document.lines.clone();
    }
    let capacity: usize = documents.iter().map(|document| document.bulk_bytes()).sum();
    let mut buffer = BytesMut::with_capacity(capacity);
    for document in documents {
        buffer.put_slice(&document.lines);
    }
    buffer.freeze()
}

/// Only the fields this sink reads are typed, so `serde_json` skips the rest without allocating.
#[derive(Debug, Deserialize)]
struct BulkResponseBody {
    #[serde(default)]
    errors: Option<bool>,
    items: Vec<BulkItem>,
}

/// One `_bulk` response item, e.g.
/// `{"index": {"status": 201, "result": "created"}}`. `index` is
/// hardcoded rather than kept dynamic: this sink only ever sends `index`
/// actions (`build_bulk_body`), and `OpenSearch` always echoes back the same
/// action verb it was sent, so the response key is guaranteed. Unknown keys
/// (never expected, but not fatal) are ignored regardless of position.
#[derive(Debug, Default, Deserialize)]
struct BulkItem {
    index: Option<BulkItemResult>,
}

#[derive(Debug, Default, Deserialize)]
struct BulkItemResult {
    status: Option<u16>,
    /// Where the write sits in its shard's sequence of operations.
    #[serde(rename = "_seq_no")]
    seq_no: Option<i64>,
    /// A hash of the index the item was written to, which tells two indices
    /// apart without holding a name for every item.
    #[serde(default, rename = "_index", deserialize_with = "deserialize_index_key")]
    index_key: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_outcome")]
    result: BulkItemOutcome,
    error: Option<BulkItemErrorDetail>,
}

/// What `OpenSearch` did with a bulk item, from its `result` field.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum BulkItemOutcome {
    /// `created` or `updated`: the document is in the index.
    Written,
    /// The document was not written, although the item has a 2xx status and
    /// no error. `build_bulk_body` only sends `index` actions, which always
    /// write, so this is an ingest pipeline dropping the document.
    Noop,
    /// Any other value, or no `result` at all, as on a failed item. On an
    /// item that reports success it leaves open whether the document was
    /// written, since `result` is the only field that tells a dropped
    /// document from an indexed one.
    #[default]
    Unknown,
}

/// Reads any JSON value, so that a `result` of an unexpected type on a failed
/// item cannot fail a whole response whose `status` and `error` fields are
/// sound.
fn deserialize_outcome<'de, D>(deserializer: D) -> Result<BulkItemOutcome, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Repr<'a> {
        Text(#[serde(borrow)] Cow<'a, str>),
        Other(IgnoredAny),
    }

    Ok(match Repr::deserialize(deserializer)? {
        Repr::Text(text) => match text.as_ref() {
            "created" | "updated" => BulkItemOutcome::Written,
            "noop" => BulkItemOutcome::Noop,
            _ => BulkItemOutcome::Unknown,
        },
        Repr::Other(_) => BulkItemOutcome::Unknown,
    })
}

fn deserialize_index_key<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    struct IndexKey;

    impl Visitor<'_> for IndexKey {
        type Value = Option<u64>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("an index name or null")
        }

        fn visit_str<E>(self, name: &str) -> Result<Self::Value, E> {
            let mut hasher = DefaultHasher::new();
            name.hash(&mut hasher);
            Ok(Some(hasher.finish()))
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
    }

    deserializer.deserialize_any(IndexKey)
}

#[derive(Debug, Deserialize)]
struct BulkItemErrorDetail {
    reason: Option<String>,
}

/// Why a `_bulk` response could not be trusted to reflect what `OpenSearch` did
/// with every pending document. A missing `items` field fails earlier, at
/// `BulkResponseBody` deserialization.
#[derive(Debug)]
enum BulkResponseError {
    ItemCountMismatch {
        expected: usize,
        actual: usize,
    },
    MalformedItem {
        position: usize,
    },
    /// A 2xx item with no error whose `result` is missing or is not
    /// `created`, `updated` or `noop`.
    UnknownResult {
        position: usize,
    },
    /// A written copy of an `_id` whose `_seq_no` does not follow that of
    /// the copy sent before it.
    CopyOutOfOrder {
        position: usize,
    },
    /// A written copy of a repeated `_id` without a `_seq_no`, so the order
    /// cannot be checked.
    CopyOrderUnknown {
        position: usize,
    },
    /// `errors: true` with no failed item. `OpenSearch` sets the flag only
    /// when an item failed, so the items may have lost that failure.
    ContradictoryErrorsFlag,
}

impl std::fmt::Display for BulkResponseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ItemCountMismatch { expected, actual } => write!(
                f,
                "response `items` array has {actual} entries, expected {expected}"
            ),
            Self::MalformedItem { position } => {
                write!(f, "item at position {position} has no recognizable outcome")
            }
            Self::UnknownResult { position } => write!(
                f,
                "item at position {position} reports success, but its `result` is missing or is not `created`, `updated` or `noop`"
            ),
            Self::CopyOutOfOrder { position } => write!(
                f,
                "item at position {position} has a `_seq_no` that does not follow the earlier copy of its `_id`, so the copies were not written in the order sent"
            ),
            Self::CopyOrderUnknown { position } => write!(
                f,
                "item at position {position} repeats an `_id` and has no `_seq_no`, so the order its copies were written in cannot be checked"
            ),
            Self::ContradictoryErrorsFlag => {
                f.write_str("response reports `errors: true` but no item failed")
            }
        }
    }
}

/// Requires exactly one item per pending document, and an `errors` flag that
/// agrees with the items. A short or malformed `items` array, or a flag that
/// contradicts it, leaves the true per-item outcome unknown, so the whole
/// response is rejected rather than silently under-accounted: a chunk must not
/// be treated as cleanly handled just because nothing came back marked failed.
fn parse_bulk_response(
    response: &BulkResponseBody,
    expected: usize,
) -> Result<BulkAttempt, BulkResponseError> {
    let items = &response.items;

    if items.len() != expected {
        return Err(BulkResponseError::ItemCountMismatch {
            expected,
            actual: items.len(),
        });
    }

    let trusts_clean_flag = !response.errors.unwrap_or(true);
    let mut attempt = BulkAttempt::default();
    let mut saw_failed_item = false;
    for (position, item) in items.iter().enumerate() {
        let Some(result) = item.index.as_ref() else {
            return Err(BulkResponseError::MalformedItem { position });
        };

        // Without a status of a class OpenSearch reports per item (2xx, 4xx or
        // 5xx) the item's outcome is unknown, like a missing `index` object, so
        // the whole response counts as transient.
        let Some(status) = result
            .status
            .and_then(|code| StatusCode::from_u16(code).ok())
            .filter(|status| {
                status.is_success() || status.is_client_error() || status.is_server_error()
            })
        else {
            return Err(BulkResponseError::MalformedItem { position });
        };
        if result.error.is_none() && status.is_success() {
            match result.result {
                BulkItemOutcome::Written => attempt.indexed += 1,
                // Permanent: a resend is dropped again, and counting it as
                // indexed would let the runtime store its offset. OpenSearch
                // leaves `errors` false for it, so it does not set
                // `saw_failed_item`.
                BulkItemOutcome::Noop => {
                    attempt.permanent.push(position);
                    let _: &mut String = attempt.first_permanent_failure.get_or_insert_with(|| {
                        format!("status {}: {NOOP_ITEM_REASON}", status.as_u16())
                    });
                }
                // With no known `result` a dropped document looks like an
                // indexed one, so the outcome is unknown.
                BulkItemOutcome::Unknown => {
                    return Err(BulkResponseError::UnknownResult { position });
                }
            }
            continue;
        }

        // `errors: false` claims every item succeeded, so one failed item makes the whole response untrusted.
        if trusts_clean_flag {
            return Err(BulkResponseError::MalformedItem { position });
        }
        saw_failed_item = true;

        let failure = || {
            let reason = result
                .error
                .as_ref()
                .and_then(|error| error.reason.as_deref())
                .unwrap_or("unknown error");
            format!("status {}: {}", status.as_u16(), ErrorBody(reason))
        };

        // A 2xx status reaching here always means `error` was present (the
        // `error.is_none() && 2xx` case above already returned) - the same
        // contradictory shape the `errors: false` check above treats as untrusted.
        // Retryable, not permanent: OpenSearch may have indexed the document
        // already, and a resend is safe (idempotent by `_id`).
        if status.is_success() || is_transient_status(status) {
            attempt.retryable.push(position);
            let _: &mut String = attempt.first_retryable_failure.get_or_insert_with(failure);
            continue;
        }

        attempt.permanent.push(position);
        let _: &mut String = attempt.first_permanent_failure.get_or_insert_with(failure);
    }

    // Only an explicit `true`: a missing flag claims nothing, so the items decide.
    if response.errors == Some(true) && !saw_failed_item {
        return Err(BulkResponseError::ContradictoryErrorsFlag);
    }

    Ok(attempt)
}

/// Checks that the written copies of each `_id` were written in the order
/// sent, which `OpenSearch` does but does not promise. Copies of one `_id` in
/// one index share a shard, where a later write has a higher `_seq_no`.
/// Copies an ingest pipeline sent to different indices are not compared.
fn check_copy_order(
    response: &BulkResponseBody,
    sent: &[&PreparedDocument],
) -> Result<(), BulkResponseError> {
    let mut last_written: HashMap<(&str, Option<u64>), Option<i64>> = HashMap::new();
    for (position, (item, document)) in response.items.iter().zip(sent).enumerate() {
        let Some(result) = item
            .index
            .as_ref()
            .filter(|result| result.error.is_none() && result.result == BulkItemOutcome::Written)
        else {
            continue;
        };
        match last_written.entry((document.id.as_str(), result.index_key)) {
            Entry::Vacant(first) => {
                let _: &mut Option<i64> = first.insert(result.seq_no);
            }
            Entry::Occupied(mut earlier) => {
                let (Some(before), Some(after)) = (*earlier.get(), result.seq_no) else {
                    return Err(BulkResponseError::CopyOrderUnknown { position });
                };
                if after <= before {
                    return Err(BulkResponseError::CopyOutOfOrder { position });
                }
                let _: Option<i64> = earlier.insert(result.seq_no);
            }
        }
    }
    Ok(())
}

/// A payload as the fields of an `OpenSearch` document. A document must be an
/// object, so a payload that is not one is wrapped in fields of the sink's own.
struct PayloadDocument<'a> {
    fields: DocumentFields<'a>,
    /// Whether the payload was itself a JSON object rather than wrapped in one.
    is_object: bool,
}

impl<'a> PayloadDocument<'a> {
    /// Keeps the decoded value as it is. Converting it to `serde_json` would
    /// rebuild every object and array and, with `arbitrary_precision`, store
    /// every number as its own `String`.
    fn from_decoded(value: OwnedValue) -> Self {
        match value {
            OwnedValue::Object(fields) => Self {
                fields: DocumentFields::Decoded(*fields),
                is_object: true,
            },
            other @ (OwnedValue::Static(_) | OwnedValue::String(_) | OwnedValue::Array(_)) => {
                let mut fields = DecodedObject::default();
                let _: Option<OwnedValue> = fields.insert("value".to_string(), other);
                Self {
                    fields: DocumentFields::Decoded(fields),
                    is_object: false,
                }
            }
        }
    }

    /// Reads the payload as a `RawJson`, not a `serde_json::Value`. With
    /// `arbitrary_precision` or `raw_value`, a `Value` reads an object keyed
    /// by one of `serde_json`'s private tokens as a number or as the JSON
    /// inside a string, and such an object could then supply an `_id`.
    ///
    /// The parse borrows `bytes` and leaves them as they are, so the base64
    /// fallback encodes the original payload.
    fn from_raw(bytes: &'a [u8]) -> Self {
        match RawJson::parse(bytes) {
            Some(RawJson::Object(fields)) => Self {
                fields: DocumentFields::Raw(fields),
                is_object: true,
            },
            Some(other @ (RawJson::Array(_) | RawJson::Scalar(_))) => Self {
                fields: DocumentFields::Raw(BTreeMap::from([(Cow::Borrowed("value"), other)])),
                is_object: false,
            },
            None => Self {
                fields: DocumentFields::Binary(bytes),
                is_object: false,
            },
        }
    }

    fn from_text(text: String) -> Self {
        Self::wrapped([
            ("text", Value::String(text)),
            ("data_type", Value::String("text".to_string())),
        ])
    }

    fn wrapped<const N: usize>(fields: [(&str, Value); N]) -> Self {
        Self {
            fields: DocumentFields::Wrapped(
                fields
                    .into_iter()
                    .map(|(field, value)| (field.to_string(), value))
                    .collect(),
            ),
            is_object: false,
        }
    }
}

/// The fields of a document, in the form its payload arrived in, so that they
/// are written without being rebuilt.
enum DocumentFields<'a> {
    /// A `Payload::Json`, or Proto text holding a JSON document. A value that
    /// is not an object is wrapped under `value`.
    ///
    /// Written as it is, so it relies on every SDK producer of a
    /// `Payload::Json` keeping one copy of a repeated key: a second copy
    /// would reach `OpenSearch`.
    Decoded(DecodedObject),
    /// A raw payload that is JSON: the fields of an object, or any other
    /// value under `value`.
    Raw(BTreeMap<Cow<'a, str>, RawJson<'a>>),
    /// Raw bytes that are not JSON, written as `data` in base64 with
    /// `data_type` and `data_encoding` beside it. The text is encoded
    /// straight into the output and never held as a `String` of its own.
    /// None of the three is a field of the message, so `remove` and `retain`
    /// leave them all.
    Binary(&'a [u8]),
    /// The sink's wrapper around text. None of its fields is a field of the
    /// message.
    Wrapped(Map<String, Value>),
}

impl DocumentFields<'_> {
    fn id_candidate(&self, field: &str) -> Option<IdCandidate<'_>> {
        match self {
            Self::Decoded(fields) => fields.get(field).map(IdCandidate::from),
            Self::Raw(fields) => fields.get(field).map(IdCandidate::from),
            Self::Binary(_) | Self::Wrapped(_) => None,
        }
    }

    /// Bytes to reserve for the bulk lines, where their length is known
    /// before they are written. Zero lets the buffer grow as it fills.
    fn line_capacity(&self) -> usize {
        match self {
            // The base64 text arrives in small chunks, so without room for it
            // the buffer would double again and again, copying each time.
            Self::Binary(bytes) => base64::encoded_len(bytes.len(), true)
                .map_or(0, |encoded| encoded.saturating_add(BINARY_LINE_OVERHEAD)),
            Self::Decoded(_) | Self::Raw(_) | Self::Wrapped(_) => 0,
        }
    }

    fn remove(&mut self, field: &str) {
        match self {
            Self::Decoded(fields) => {
                let _: Option<OwnedValue> = fields.remove(field);
            }
            Self::Raw(fields) => {
                let _: Option<RawJson<'_>> = fields.remove(field);
            }
            Self::Binary(_) => {}
            Self::Wrapped(fields) => {
                let _: Option<Value> = fields.remove(field);
            }
        }
    }

    fn retain(&mut self, mut keep: impl FnMut(&str) -> bool) {
        match self {
            Self::Decoded(fields) => fields.retain(|field, _| keep(field)),
            Self::Raw(fields) => fields.retain(|field, _| keep(field)),
            Self::Binary(_) => {}
            Self::Wrapped(fields) => fields.retain(|field, _| keep(field)),
        }
    }

    fn serialize_entries<M: SerializeMap>(&self, map: &mut M) -> Result<(), M::Error> {
        match self {
            Self::Decoded(fields) => {
                for (field, value) in fields {
                    map.serialize_entry(field, value)?;
                }
            }
            Self::Raw(fields) => {
                for (field, value) in fields {
                    map.serialize_entry(field, value)?;
                }
            }
            Self::Binary(bytes) => {
                let data = Base64Display::new(bytes, &general_purpose::STANDARD);
                map.serialize_entry("data", &AsText(data))?;
                map.serialize_entry("data_type", "raw")?;
                map.serialize_entry("data_encoding", ENCODING_BASE64)?;
            }
            Self::Wrapped(fields) => {
                for (field, value) in fields {
                    map.serialize_entry(field, value)?;
                }
            }
        }
        Ok(())
    }
}

/// A raw payload's JSON with each object and array read and each scalar kept
/// as the text the producer wrote, so every number stays exact. An object
/// keeps the last copy of a repeated key, as the JSON decoder does: `OpenSearch`
/// rejects a document that holds a key twice. Its keys are sorted. Written
/// back without the payload's whitespace, so a line break in it cannot end
/// the document's line of the `_bulk` body early.
enum RawJson<'a> {
    Object(BTreeMap<Cow<'a, str>, Self>),
    Array(Vec<Self>),
    Scalar(&'a RawValue),
}

impl Serialize for RawJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Object(fields) => serializer.collect_map(fields),
            Self::Array(values) => serializer.collect_seq(values),
            Self::Scalar(value) => value.serialize(serializer),
        }
    }
}

impl<'a> RawJson<'a> {
    /// `None` for bytes that are not one JSON value, or for a value with more
    /// than `MAX_RAW_JSON_DEPTH` levels of objects and arrays.
    fn parse(bytes: &'a [u8]) -> Option<Self> {
        let mut reader = RawJsonReader {
            json: std::str::from_utf8(bytes).ok()?,
            position: 0,
        };
        let value = reader.value(MAX_RAW_JSON_DEPTH)?;
        reader.skip_whitespace();
        (reader.position == reader.json.len()).then_some(value)
    }
}

/// Reads a `RawJson` in one pass over the text.
///
/// `serde_json` alone would be less code, but neither way to use it fits:
///
/// - A map or a list of `RawValue`s gives one level, and reading each member
///   the same way gives the next. A `RawValue` is read as a whole, though, so
///   every level reads its own text again, and 127 levels cost 127 passes.
/// - A custom visitor reads in one pass. When a workspace member enables
///   `arbitrary_precision`, it gets a number as a map keyed by `serde_json`'s
///   private number token, the same as an object that holds that key, so it
///   cannot tell the two apart.
///
/// This type only finds where each key and scalar starts and ends, and the
/// punctuation between them. `serde_json` then checks each key and scalar.
struct RawJsonReader<'a> {
    json: &'a str,
    position: usize,
}

impl<'a> RawJsonReader<'a> {
    fn value(&mut self, depth: usize) -> Option<RawJson<'a>> {
        self.skip_whitespace();
        match self.peek()? {
            b'{' => self.object(depth.checked_sub(1)?),
            b'[' => self.array(depth.checked_sub(1)?),
            b'"' => {
                let text = self.string()?;
                // A `RawValue` accepts a lone surrogate escape, half of a
                // surrogate pair. `OpenSearch` stores such a
                // string and returns it in search results, which a strict
                // JSON client then fails to read.
                if text.contains("\\u") {
                    let _: Unescaped<'_> = serde_json::from_str(text).ok()?;
                }
                serde_json::from_str(text).ok().map(RawJson::Scalar)
            }
            _ => serde_json::from_str(self.literal()?)
                .ok()
                .map(RawJson::Scalar),
        }
    }

    fn object(&mut self, depth: usize) -> Option<RawJson<'a>> {
        self.position += 1;
        let mut fields = BTreeMap::new();
        self.skip_whitespace();
        if self.peek()? == b'}' {
            self.position += 1;
            return Some(RawJson::Object(fields));
        }
        loop {
            self.skip_whitespace();
            let Unescaped(field) = serde_json::from_str(self.string()?).ok()?;
            self.skip_whitespace();
            if self.next()? != b':' {
                return None;
            }
            let value = self.value(depth)?;
            let _: Option<RawJson<'_>> = fields.insert(field, value);
            self.skip_whitespace();
            match self.next()? {
                b',' => {}
                b'}' => return Some(RawJson::Object(fields)),
                _ => return None,
            }
        }
    }

    fn array(&mut self, depth: usize) -> Option<RawJson<'a>> {
        self.position += 1;
        let mut values = Vec::new();
        self.skip_whitespace();
        if self.peek()? == b']' {
            self.position += 1;
            return Some(RawJson::Array(values));
        }
        loop {
            values.push(self.value(depth)?);
            self.skip_whitespace();
            match self.next()? {
                b',' => {}
                b']' => return Some(RawJson::Array(values)),
                _ => return None,
            }
        }
    }

    /// The text of a string, quotes included. `None` unless one starts here
    /// and is closed.
    fn string(&mut self) -> Option<&'a str> {
        let start = self.position;
        if self.next()? != b'"' {
            return None;
        }
        loop {
            match self.next()? {
                b'"' => return self.json.get(start..self.position),
                b'\\' => self.position += 1,
                _ => {}
            }
        }
    }

    /// The text of a number, `true`, `false` or `null`, up to the next
    /// punctuation or whitespace.
    fn literal(&mut self) -> Option<&'a str> {
        let start = self.position;
        while self
            .peek()
            .is_some_and(|byte| !matches!(byte, b',' | b']' | b'}') && !is_json_whitespace(byte))
        {
            self.position += 1;
        }
        self.json.get(start..self.position)
    }

    fn skip_whitespace(&mut self) {
        while self.peek().is_some_and(is_json_whitespace) {
            self.position += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.json.as_bytes().get(self.position).copied()
    }

    fn next(&mut self) -> Option<u8> {
        let byte = self.peek()?;
        self.position += 1;
        Some(byte)
    }
}

const fn is_json_whitespace(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | b'\r')
}

/// A JSON string's text, borrowed unless it holds an escape.
#[derive(Deserialize)]
struct Unescaped<'a>(#[serde(borrow)] Cow<'a, str>);

/// A payload value as a candidate document `_id`.
enum IdCandidate<'a> {
    /// A string value stays borrowed until it passes the checks, so a
    /// rejected one is never cloned.
    Text(Cow<'a, str>),
    /// A number written with a fraction or an exponent. A json stream decodes
    /// one through f64, which can round two numbers to one `_id`. Raw rejects
    /// them too, so the `_id` does not depend on the schema.
    NonInteger,
    /// `null`, an array or an object.
    Unsupported,
}

impl<'a> From<&'a OwnedValue> for IdCandidate<'a> {
    fn from(value: &'a OwnedValue) -> Self {
        match value {
            OwnedValue::String(text) => Self::Text(Cow::Borrowed(text)),
            OwnedValue::Static(StaticNode::I64(number)) => {
                Self::Text(Cow::Owned(number.to_string()))
            }
            OwnedValue::Static(StaticNode::U64(number)) => {
                Self::Text(Cow::Owned(number.to_string()))
            }
            OwnedValue::Static(StaticNode::F64(_)) => Self::NonInteger,
            OwnedValue::Static(StaticNode::Bool(flag)) => Self::from(*flag),
            OwnedValue::Static(StaticNode::Null) | OwnedValue::Array(_) | OwnedValue::Object(_) => {
                Self::Unsupported
            }
        }
    }
}

/// Reads the kind of a scalar from the first byte of its text. The text is
/// never parsed into a `Value`, so only a number the payload wrote as a
/// number can be a numeric `_id`.
impl<'a> From<&RawJson<'a>> for IdCandidate<'a> {
    fn from(value: &RawJson<'a>) -> Self {
        let RawJson::Scalar(scalar) = value else {
            return Self::Unsupported;
        };
        let text: &'a str = scalar.get();
        match text.as_bytes().first() {
            Some(b'"') => serde_json::from_str::<Unescaped<'a>>(text)
                .map_or(Self::Unsupported, |Unescaped(id)| Self::Text(id)),
            Some(b't') => Self::from(true),
            Some(b'f') => Self::from(false),
            Some(b'n') | None => Self::Unsupported,
            // The JSON decoder reads `-0` as 0, and a raw payload keeps the sign.
            Some(_) if text == "-0" => Self::Text(Cow::Borrowed("0")),
            Some(_) if is_integer_text(text) => Self::Text(Cow::Borrowed(text)),
            Some(_) => Self::NonInteger,
        }
    }
}

impl From<bool> for IdCandidate<'_> {
    fn from(flag: bool) -> Self {
        Self::Text(Cow::Borrowed(if flag { "true" } else { "false" }))
    }
}

/// Removes the payload fields that the sink's metadata replaces, so provenance
/// always reflects the true message coordinates. A payload `iggy_headers` goes
/// even when the message has no headers, or it would pin the field to its own
/// type and later documents with real headers would fail to index.
///
/// A key that continues one of these names with a dot goes too, since
/// `OpenSearch` reads a dotted key as a path. `iggy_headers.trace` would map
/// that header's field to the payload value's type, and later documents with a
/// real `trace` header fail. `iggy_offset.x` makes an object of the field the
/// sink writes a number to, and the document itself is rejected.
fn remove_reserved_fields(id: u32, document: &mut DocumentFields<'_>) {
    document.retain(|field| {
        let name = field.split_once('.').map_or(field, |(name, _)| name);
        let is_reserved = METADATA_FIELDS.contains(&name);
        if is_reserved {
            debug!(
                "OpenSearch sink connector ID: {id}: dropping payload field '{field}', which the sink's metadata reserves"
            );
        }
        !is_reserved
    });
}

/// A document as it is indexed: the payload's fields, then the sink's metadata.
///
/// The metadata is written straight into the output. Putting it in the
/// payload's map first would allocate a `String` for each field name and each
/// string value, one for each number with `arbitrary_precision`, and a `Value`
/// tree for the headers.
struct IndexedDocument<'a> {
    /// When `metadata` is set, `remove_reserved_fields` has taken out every
    /// field of `METADATA_FIELDS` and every key that continues one with a dot,
    /// so that no name is written twice.
    fields: &'a DocumentFields<'a>,
    metadata: Option<DocumentMetadata<'a>>,
}

impl Serialize for IndexedDocument<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        self.fields.serialize_entries(&mut map)?;
        if let Some(metadata) = &self.metadata {
            metadata.serialize_entries(&mut map)?;
        }
        map.end()
    }
}

/// The `iggy_*` provenance fields of one message.
struct DocumentMetadata<'a> {
    topic_metadata: &'a TopicMetadata,
    messages_metadata: &'a MessagesMetadata,
    message: &'a ConsumedMessage,
    ingested_at: u64,
}

impl DocumentMetadata<'_> {
    /// Writes the fields that `METADATA_FIELDS` names.
    fn serialize_entries<M: SerializeMap>(&self, map: &mut M) -> Result<(), M::Error> {
        let message = self.message;
        map.serialize_entry("iggy_message_id", &AsText(message.id))?;
        map.serialize_entry("iggy_offset", &message.offset)?;
        map.serialize_entry("iggy_stream", &self.topic_metadata.stream)?;
        map.serialize_entry("iggy_topic", &self.topic_metadata.topic)?;
        map.serialize_entry("iggy_partition", &self.messages_metadata.partition_id)?;
        // A string: checksums exceed the 2^53 range JSON represents exactly.
        map.serialize_entry("iggy_checksum", &AsText(message.checksum))?;
        map.serialize_entry("iggy_timestamp", &message.timestamp)?;
        map.serialize_entry("iggy_origin_timestamp", &message.origin_timestamp)?;
        map.serialize_entry("iggy_ingested_at", &self.ingested_at)?;
        // Left out without headers, so the field keeps one shape across documents.
        if let Some(headers) = message
            .headers
            .as_ref()
            .filter(|headers| !headers.is_empty())
        {
            map.serialize_entry(HEADERS_FIELD, &JsonHeaders(headers))?;
        }
        Ok(())
    }
}

/// A value written as a JSON string of its `Display` text, without building
/// the string first.
struct AsText<T>(T);

impl<T: std::fmt::Display> Serialize for AsText<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&self.0)
    }
}

/// Prepends the metadata templates to `body.mappings.dynamic_templates`,
/// except those whose name is there.
///
/// Each header template names its `match_mapping_type`. Without one, a header
/// key such as `x.data` expands to an object at `iggy_headers.x.data`, the
/// template maps that object as keyword, and `OpenSearch` rejects the document.
/// Date detection reports a date-like string as `date`, and numeric detection,
/// when enabled, reports a number-like one as `long` or `double`, so a
/// `string` template alone misses those values.
fn prepend_metadata_templates(body: &mut Value) -> Result<(), Error> {
    let invalid =
        |detail: &str| Error::InvalidConfigValue(format!("OpenSearch index_mapping {detail}"));
    let templates = body
        .as_object_mut()
        .ok_or_else(|| invalid("must be an object"))?
        .entry("mappings")
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| invalid("'mappings' must be an object"))?
        .entry("dynamic_templates")
        .or_insert_with(|| Value::Array(Vec::new()))
        .as_array_mut()
        .ok_or_else(|| invalid("'mappings.dynamic_templates' must be an array"))?;
    let header_templates = HEADER_DATA_TEMPLATES
        .iter()
        .map(|&(name, mapping_type)| (name, header_data_template(name, mapping_type)));
    let string_templates = STRING_METADATA_TEMPLATES
        .iter()
        .map(|&(name, field)| (name, string_metadata_template(name, field)));
    let missing: Vec<Value> = header_templates
        .chain(string_templates)
        .filter(|(name, _)| {
            !templates
                .iter()
                .any(|template| template.get(*name).is_some())
        })
        .map(|(_, template)| template)
        .collect();
    drop(templates.splice(0..0, missing));
    Ok(())
}

fn header_data_template(name: &str, mapping_type: &str) -> Value {
    json!({
        name: {
            "path_match": HEADER_DATA_PATH_MATCH,
            "match_mapping_type": mapping_type,
            "mapping": { "type": "keyword" }
        }
    })
}

/// Matches every detected type, since the sink only writes these fields as
/// strings, never as objects.
fn string_metadata_template(name: &str, field: &str) -> Value {
    json!({
        name: {
            "path_match": field,
            "match_mapping_type": "*",
            "mapping": {
                "type": "text",
                "fields": { "keyword": { "type": "keyword", "ignore_above": 256 } }
            }
        }
    })
}

/// Stream and topic names can each reach `iggy_common::MAX_NAME_LENGTH`
/// (255), so encoding them into the ID verbatim can exceed
/// `MAX_DOCUMENT_ID_BYTES`. Hashing keeps the ID a fixed 69 bytes
/// (`GENERATED_ID_PREFIX` + 64 hex chars) regardless of input length, while
/// staying deterministic: same stream, topic, partition, offset, and message
/// ID always produce the same ID, preserving the upsert-based idempotency
/// this function exists for.
fn generated_document_id(
    topic_metadata: &TopicMetadata,
    messages_metadata: &MessagesMetadata,
    offset: u64,
    message_id: u128,
) -> String {
    let components = (
        topic_metadata.stream.as_str(),
        topic_metadata.topic.as_str(),
        messages_metadata.partition_id,
        offset,
        AsText(message_id),
    );
    #[expect(
        clippy::expect_used,
        reason = "serde_json fails only on a float map key or a failing custom Serialize, and these components are neither"
    )]
    let bytes =
        serde_json::to_vec(&components).expect("generated document ID components always serialize");
    format!("{GENERATED_ID_PREFIX}{}", calculate_256(&bytes))
}

/// Whether a JSON number's text is an integer: digits after an optional minus
/// sign, with no fraction or exponent. Reads the text, not `is_i64`/`is_u64`,
/// which would turn away the integers beyond 64 bits that a raw payload
/// keeps exact.
fn is_integer_text(text: &str) -> bool {
    let digits = text.strip_prefix('-').unwrap_or(text);
    !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
}

const fn is_transient_error(error: &Error) -> bool {
    matches!(error, Error::HttpRequestFailed(_))
}

fn is_transient_client_error(error: &opensearch::Error) -> bool {
    if error.is_timeout() {
        return true;
    }
    error.status_code().is_none_or(is_transient_status)
}

fn map_client_error(operation: &str, error: &opensearch::Error) -> Error {
    let message = format!("OpenSearch {operation} failed: {}", ErrorChain(error));
    if is_transient_client_error(error) {
        Error::HttpRequestFailed(message)
    } else {
        Error::PermanentHttpError(message)
    }
}

/// A response body or item reason for an error message, cut to
/// `MAX_ERROR_BODY_CHARS`, so a proxy's HTML error page or a long field-value
/// preview is not repeated whole in every retry warning.
struct ErrorBody<'a>(&'a str);

impl std::fmt::Display for ErrorBody<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0.char_indices().nth(MAX_ERROR_BODY_CHARS) {
            Some((end, _)) => write!(f, "{}... ({} bytes in total)", &self.0[..end], self.0.len()),
            None => f.write_str(self.0),
        }
    }
}

/// An error followed by each of its causes. A client error's own text names
/// only the failed request, so its causes are what name a refused connection
/// or a rejected certificate. A wrapper that prints its cause as its own text,
/// as `opensearch::Error` does, is written once.
struct ErrorChain<'a>(&'a dyn std::error::Error);

impl std::fmt::Display for ErrorChain<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut written = self.0.to_string();
        f.write_str(&written)?;
        let mut cause = self.0.source();
        while let Some(error) = cause {
            let text = error.to_string();
            if text != written {
                write!(f, ": {text}")?;
            }
            written = text;
            cause = error.source();
        }
        Ok(())
    }
}

/// A 413 names the fix that can work: `max_bulk_bytes` cannot shrink a
/// request that already holds a single document.
fn payload_too_large(documents: usize, bytes: usize) -> Error {
    let advice = if documents > 1 {
        "lower max_bulk_bytes below the cluster's http.max_content_length"
    } else {
        "a single document exceeds the cluster's http.max_content_length, so raise that limit or shrink the document"
    };
    Error::PermanentHttpError(format!(
        "OpenSearch rejected a bulk request of {documents} document(s) and {bytes} bytes as too large (413): {advice}"
    ))
}

fn map_status_error(operation: &str, status: StatusCode, body: &str) -> Error {
    let message = format!(
        "OpenSearch {operation} failed with status {status}: {}",
        ErrorBody(body)
    );
    if is_transient_status(status) {
        Error::HttpRequestFailed(message)
    } else {
        Error::PermanentHttpError(message)
    }
}

fn is_index_already_exists_error(body: &str) -> bool {
    let Ok(value) = serde_json::from_str::<Value>(body) else {
        return false;
    };
    value
        .get("error")
        .and_then(|error| error.get("type"))
        .and_then(Value::as_str)
        == Some(INDEX_ALREADY_EXISTS_ERROR)
}

/// Mirrors `OpenSearch`'s own index name rules. The existence check is a HEAD
/// that resolves wildcards and comma lists, so `logs-*` or `a,b` passes it
/// whenever matching indices exist, `open()` succeeds, and only every `_bulk`
/// item is then rejected with `invalid_index_name_exception`.
fn validate_index_name(index: &str) -> Result<(), Error> {
    let reason = if index.len() > MAX_INDEX_NAME_BYTES {
        format!("exceeds the {MAX_INDEX_NAME_BYTES} byte limit")
    } else if index == "." || index == ".." {
        "cannot be '.' or '..'".to_string()
    } else if index.starts_with(FORBIDDEN_INDEX_NAME_PREFIXES) {
        format!("cannot start with any of {FORBIDDEN_INDEX_NAME_PREFIXES:?}")
    } else if index.contains(FORBIDDEN_INDEX_NAME_CHARS) {
        format!("cannot contain any of {FORBIDDEN_INDEX_NAME_CHARS:?}")
    } else if index.to_lowercase() != index {
        "must be lowercase".to_string()
    } else {
        return Ok(());
    };
    Err(Error::InvalidConfigValue(format!(
        "OpenSearch index '{index}' {reason}"
    )))
}

fn trimmed_non_empty(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

// Only checks blankness, never trims: unlike a username, trimming a
// password would silently alter a secret that may legitimately contain
// leading/trailing whitespace.
fn is_blank_secret(value: &SecretString) -> bool {
    value.expose_secret().trim().is_empty()
}

fn normalize_url(id: u32, raw: &str) -> Result<String, Error> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(Error::Connection(
            "Invalid OpenSearch URL: host cannot be empty".to_string(),
        ));
    }

    // `://` (rather than a plain colon) is the marker of an explicit scheme,
    // since a bare `host:port` also contains a colon. Detected
    // case-insensitively so `HTTPS://host` isn't missed and mistaken for a
    // schemeless host, which would otherwise get `http://` prepended and
    // send the request to a bogus host built from the original string.
    let with_scheme = match trimmed.split_once("://") {
        Some((scheme, _))
            if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") =>
        {
            trimmed.to_string()
        }
        // Not echoed: the text before `://` may be a credential.
        Some(_) => {
            return Err(Error::Connection(
                "Invalid OpenSearch URL: unsupported scheme, expected http or https".to_string(),
            ));
        }
        None => format!("http://{trimmed}"),
    };
    // reqwest sends URL userinfo as Basic auth, past the insecure-http
    // warning and the `SecretString` redaction. Any `@` is rejected, since
    // credentials can parse outside the userinfo, as in `admin:12/pw@host`.
    if trimmed.contains('@') {
        return Err(Error::InvalidConfigValue(
            "OpenSearch URL must not contain '@'; use the username/password config fields for credentials, and write a literal '@' in a base path as %40".to_string(),
        ));
    }
    let mut url = Url::parse(&with_scheme)
        .map_err(|error| Error::Connection(format!("Invalid OpenSearch URL: {error}")))?;
    if url.query().is_some() || url.fragment().is_some() {
        warn!(
            "OpenSearch sink connector ID: {id}: ignoring the query string and fragment on the configured URL"
        );
    }
    url.set_query(None);
    url.set_fragment(None);

    // Kept, not stripped: the transport joins request paths onto it, so a proxy subpath works.
    if url.path() != "/" {
        warn!(
            "OpenSearch sink connector ID: {id}: using '{}' as the base path, so requests are sent to paths like '{}/_bulk'",
            url.path(),
            url.path().trim_end_matches('/')
        );
    }
    Ok(url.as_str().trim_end_matches('/').to_string())
}

/// Textual, not `Url::parse`-based: a schemeless URL has no `//` authority for
/// `Url` to strip credentials from, so it would leave them untouched.
///
/// An `@` after the first `/` is either part of the path or the end of a
/// password that holds an unencoded `/`. The two cannot be told apart, so
/// everything before that `@` is hidden.
///
/// Only `http` and `https` count as a scheme: other text before `://` may be
/// a credential.
fn redact_url_credentials(raw: &str) -> String {
    let (scheme, rest) = match raw.split_once("://") {
        Some((scheme, rest))
            if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") =>
        {
            (scheme, rest)
        }
        _ => ("", raw),
    };
    let authority_end = rest.find('/').unwrap_or(rest.len());
    let (authority, remainder) = rest.split_at(authority_end);
    let redacted = if let Some((_, tail)) = remainder.rsplit_once('@') {
        format!("[REDACTED]@{tail}")
    } else if let Some((_, host)) = authority.rsplit_once('@') {
        format!("{host}{remainder}")
    } else {
        rest.to_string()
    };

    if scheme.is_empty() {
        redacted
    } else {
        format!("{scheme}://{redacted}")
    }
}

// Case-insensitive for the same reason as `normalize_url`'s scheme check:
// `HTTP://host` is an explicit scheme, just not a lowercase one.
fn explicit_http_scheme_hint(raw: &str) -> &'static str {
    match raw.trim().split_once("://") {
        Some((scheme, _)) if scheme.eq_ignore_ascii_case("http") => "explicit http://",
        _ => "implicit http://",
    }
}

fn warn_if_credentials_use_insecure_http(id: u32, raw: &str, normalized: &str, has_password: bool) {
    if !has_password {
        return;
    }

    let Ok(url) = Url::parse(normalized) else {
        return;
    };
    if url.scheme() != "http" {
        return;
    }
    let Some(host) = url.host() else {
        return;
    };
    if is_loopback_host(&host) {
        return;
    }

    let scheme_hint = explicit_http_scheme_hint(raw);
    warn!(
        "OpenSearch sink connector ID: {id}: credentials are configured with {scheme_hint} for non-loopback host '{host}'. They will be sent without TLS; use https:// unless this is intentional."
    );
}

// Takes the parsed host, not its text: the text of an IPv6 host carries
// brackets, which do not parse as an address.
const fn is_loopback_host(host: &Host<&str>) -> bool {
    match host {
        Host::Domain(domain) => domain.eq_ignore_ascii_case("localhost"),
        Host::Ipv4(address) => address.is_loopback(),
        Host::Ipv6(address) => address.is_loopback(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::routing::{get, head};
    use axum_server::tls_rustls::RustlsConfig;
    use base64::Engine as _;
    use iggy_common::{HeaderKey, HeaderValue};
    use iggy_connector_sdk::decoders::json::JsonStreamDecoder;
    use iggy_connector_sdk::headers::DATA_ENCODING_UTF8;
    use iggy_connector_sdk::{Schema, StreamDecoder};
    use iggy_connector_testing::headers::{header_case_map, header_cases};
    use serde_json::json;
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU32, AtomicUsize};
    use std::sync::{Arc, Mutex};
    use tracing::field::{Field, Visit};
    use tracing::{Level, Subscriber};
    use tracing_subscriber::Layer;
    use tracing_subscriber::layer::{Context as LayerContext, SubscriberExt};
    use tracing_subscriber::registry::Registry;
    use uuid::Uuid;
    use wiremock::matchers::{body_bytes, body_json, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const TEST_INDEX: &str = "iggy_messages";

    thread_local! {
        static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
        static ALLOCATED_BYTES: Cell<usize> = const { Cell::new(0) };
    }

    /// Counts the allocations of each thread and the bytes they ask for, so
    /// that a test can tell what preparing one document costs whatever the
    /// other tests are doing.
    struct CountingAllocator;

    #[expect(
        unsafe_code,
        reason = "a test-only allocator that counts and then defers to the system allocator"
    )]
    // SAFETY: every call goes to `System` with the arguments it was given.
    unsafe impl GlobalAlloc for CountingAllocator {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            count_allocation(layout.size());
            // SAFETY: the caller upholds `GlobalAlloc::alloc`'s contract.
            unsafe { System.alloc(layout) }
        }

        unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
            // SAFETY: the caller upholds `GlobalAlloc::dealloc`'s contract.
            unsafe { System.dealloc(pointer, layout) }
        }

        unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            count_allocation(new_size);
            // SAFETY: the caller upholds `GlobalAlloc::realloc`'s contract.
            unsafe { System.realloc(pointer, layout, new_size) }
        }
    }

    #[global_allocator]
    static ALLOCATOR: CountingAllocator = CountingAllocator;

    fn count_allocation(bytes: usize) {
        ALLOCATIONS.with(|count| count.set(count.get() + 1));
        ALLOCATED_BYTES.with(|total| total.set(total.get() + bytes));
    }

    /// Allocations and reallocations this thread makes while `work` runs.
    fn count_allocations<T>(work: impl FnOnce() -> T) -> (T, usize) {
        let before = ALLOCATIONS.with(Cell::get);
        let result = work();
        (result, ALLOCATIONS.with(Cell::get) - before)
    }

    /// Bytes this thread asks the allocator for while `work` runs. A
    /// reallocation counts its whole new size.
    fn count_allocated_bytes<T>(work: impl FnOnce() -> T) -> (T, usize) {
        let before = ALLOCATED_BYTES.with(Cell::get);
        let result = work();
        (result, ALLOCATED_BYTES.with(Cell::get) - before)
    }

    /// Counts the warnings logged under its subscriber.
    struct Warnings(Arc<AtomicUsize>);

    impl<S: Subscriber> Layer<S> for Warnings {
        fn on_event(&self, event: &tracing::Event<'_>, _: LayerContext<'_, S>) {
            if *event.metadata().level() == Level::WARN {
                let _: usize = self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Keeps the message of every error logged under its subscriber.
    struct ErrorMessages(Arc<Mutex<Vec<String>>>);

    struct MessageField<'a>(&'a mut String);

    impl Visit for MessageField<'_> {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                *self.0 = format!("{value:?}");
            }
        }
    }

    impl<S: Subscriber> Layer<S> for ErrorMessages {
        fn on_event(&self, event: &tracing::Event<'_>, _: LayerContext<'_, S>) {
            if *event.metadata().level() == Level::ERROR {
                let mut message = String::new();
                event.record(&mut MessageField(&mut message));
                self.0.lock().expect("error log lock").push(message);
            }
        }
    }

    impl PreparedDocument {
        fn line(&self, position: usize) -> Value {
            let line = self
                .lines
                .split(|&byte| byte == b'\n')
                .nth(position)
                .expect("prepared line");
            serde_json::from_slice(line).expect("prepared line is JSON")
        }

        fn action(&self) -> Value {
            self.line(0)
        }

        fn document(&self) -> Value {
            self.line(1)
        }
    }

    /// A document prepared for `TEST_INDEX`, the index of `base_config`.
    fn prepared_document(id: &str, offset: u64, document: &Value) -> PreparedDocument {
        PreparedDocument::new(TEST_INDEX, id.to_string(), offset, document, 0)
            .expect("prepare test document")
    }

    fn topic_metadata() -> TopicMetadata {
        TopicMetadata {
            stream: "orders.stream".to_string(),
            topic: "created/topic".to_string(),
        }
    }

    fn messages_metadata() -> MessagesMetadata {
        MessagesMetadata {
            partition_id: 7,
            current_offset: 10,
            schema: Schema::Json,
        }
    }

    fn message(payload: Payload) -> ConsumedMessage {
        ConsumedMessage {
            id: 42,
            offset: 11,
            checksum: 12,
            timestamp: 13,
            origin_timestamp: 14,
            headers: None,
            payload,
        }
    }

    fn base_config() -> OpenSearchSinkConfig {
        OpenSearchSinkConfig {
            url: "http://localhost:9200".to_string(),
            index: TEST_INDEX.to_string(),
            ..Default::default()
        }
    }

    fn sink_with_config(config: OpenSearchSinkConfig) -> OpenSearchSink {
        OpenSearchSink::new(1, config)
    }

    fn expected_generated_id(message: &ConsumedMessage) -> String {
        generated_document_id(
            &topic_metadata(),
            &messages_metadata(),
            message.offset,
            message.id,
        )
    }

    // Pins the hash input encoding: changing it re-keys every previously generated ID,
    // so a replayed message would index a duplicate instead of upserting.
    #[test]
    fn given_fixed_message_should_generate_stable_document_id() {
        let id = generated_document_id(&topic_metadata(), &messages_metadata(), 11, 42);

        assert_eq!(
            id,
            "iggy_51964d3e4cdb12d5e71a33e98892cfc7ac1f08f9c7f8e7d5a0dc95a8fa694542"
        );
    }

    #[test]
    fn given_empty_config_should_apply_documented_defaults() {
        let sink = sink_with_config(base_config());

        assert!(sink.config.create_index_if_not_exists);
        assert!(sink.config.include_metadata);
        assert_eq!(sink.config.batch_size, DEFAULT_BATCH_SIZE);
        assert_eq!(sink.config.max_bulk_bytes, DEFAULT_MAX_BULK_BYTES);
        assert_eq!(sink.config.timeout, Duration::from_secs(30));
        assert_eq!(sink.config.max_retries, DEFAULT_MAX_RETRIES);
        assert_eq!(sink.config.retry_delay, Duration::from_millis(500));
        assert_eq!(sink.config.max_retry_delay, Duration::from_secs(5));
        assert_eq!(sink.config.max_open_retries, DEFAULT_MAX_OPEN_RETRIES);
        assert!(sink.config.refresh.is_none());
        assert!(sink.config.document_id_field.is_none());
    }

    #[test]
    fn given_timeout_under_one_second_should_clamp_to_one_second() {
        for raw in ["0s", "0ms", "500ms"] {
            let mut config = base_config();
            config.timeout = Some(raw.to_string());

            let resolved = ResolvedOpenSearchSinkConfig::resolve(1, config);

            assert_eq!(resolved.timeout, Duration::from_secs(1), "timeout {raw}");
        }
    }

    #[test]
    fn given_refresh_policy_should_resolve_to_the_matching_opensearch_variant() {
        let cases = [
            (RefreshPolicy::True, Refresh::True),
            (RefreshPolicy::False, Refresh::False),
            (RefreshPolicy::WaitFor, Refresh::WaitFor),
        ];

        for (policy, expected) in cases {
            let mut config = base_config();
            config.refresh = Some(policy);

            let resolved = ResolvedOpenSearchSinkConfig::resolve(1, config);

            assert_eq!(resolved.refresh, Some(expected));
        }
    }

    #[tokio::test]
    async fn given_refresh_configured_should_send_it_as_a_query_parameter() {
        let server = MockServer::start().await;
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        config.max_retries = Some(1);
        config.refresh = Some(RefreshPolicy::WaitFor);
        let sink = sink_with_config(config);
        let client = mock_client(&sink);
        let documents = [prepared("a")];

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(query_param("refresh", "wait_for"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [{ "index": { "_id": "a", "status": 201, "result": "created" } }]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let outcome = sink.index_chunk(&client, &documents).await;

        assert_eq!(outcome.indexed, 1);
    }

    #[test]
    fn given_zero_batch_size_should_clamp_to_one() {
        let mut config = base_config();
        config.batch_size = Some(0);

        assert_eq!(sink_with_config(config).config.batch_size, 1);
    }

    fn repo_ca_certificate_path() -> String {
        format!(
            "{}/../../certs/iggy_ca_cert.pem",
            env!("CARGO_MANIFEST_DIR")
        )
    }

    fn sink_with_ca_path(path: &str) -> OpenSearchSink {
        let mut config = base_config();
        config.tls_ca_cert_path = Some(path.to_string());
        sink_with_config(config)
    }

    #[tokio::test]
    async fn given_no_tls_ca_cert_path_should_load_no_certificate() {
        let sink = sink_with_config(base_config());

        let certificate = sink.load_ca_certificate().await.expect("nothing to load");

        assert!(certificate.is_none());
    }

    #[tokio::test]
    async fn given_blank_tls_ca_cert_path_should_be_ignored() {
        let sink = sink_with_ca_path("   ");

        assert!(sink.config.tls_ca_cert_path.is_none());
        assert!(
            sink.load_ca_certificate()
                .await
                .expect("nothing to load")
                .is_none()
        );
    }

    #[tokio::test]
    async fn given_missing_tls_ca_cert_file_should_fail_with_config_error() {
        let sink = sink_with_ca_path("/nonexistent/iggy/ca.pem");

        let Err(Error::InvalidConfigValue(message)) = sink.load_ca_certificate().await else {
            panic!("a missing file should fail with InvalidConfigValue");
        };
        assert!(message.contains("/nonexistent/iggy/ca.pem"), "{message}");
    }

    /// A file under the temp dir, removed on drop even if the test panics.
    struct TempFile(std::path::PathBuf);

    impl TempFile {
        fn with_contents(contents: &str) -> Self {
            let path = std::env::temp_dir().join(format!("iggy-ca-{}.pem", Uuid::new_v4()));
            std::fs::write(&path, contents).expect("write test file");
            Self(path)
        }

        fn path(&self) -> &str {
            self.0.to_str().expect("utf-8 temp path")
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            drop(std::fs::remove_file(&self.0));
        }
    }

    #[tokio::test]
    async fn given_tls_ca_cert_file_without_certificate_should_fail_with_config_error() {
        let file = TempFile::with_contents("not a certificate");
        let sink = sink_with_ca_path(file.path());

        let result = sink.load_ca_certificate().await;

        assert!(matches!(result, Err(Error::InvalidConfigValue(_))));
    }

    // PEM markers pass the load-time scan, and the body is only parsed when
    // the client is built.
    #[tokio::test]
    async fn given_damaged_certificate_between_pem_markers_should_fail_with_config_error() {
        let file = TempFile::with_contents(
            "-----BEGIN CERTIFICATE-----\nnot base64 at all\n-----END CERTIFICATE-----\n",
        );
        let mut config = base_config();
        config.url = "https://localhost:9200".to_string();
        config.tls_ca_cert_path = Some(file.path().to_string());
        let sink = sink_with_config(config);
        let normalized = normalize_url(sink.id, &sink.config.url).expect("normalize");

        let certificate = sink
            .load_ca_certificate()
            .await
            .expect("the PEM markers pass the load-time scan");

        let Err(Error::InvalidConfigValue(message)) =
            sink.create_client(&normalized, certificate).map(drop)
        else {
            panic!("a damaged certificate should fail as a config error");
        };
        assert!(message.contains(file.path()), "{message}");
    }

    #[tokio::test]
    async fn given_valid_tls_ca_cert_should_build_a_client_trusting_it() {
        let mut config = base_config();
        config.url = "https://localhost:9200".to_string();
        config.tls_ca_cert_path = Some(repo_ca_certificate_path());
        let sink = sink_with_config(config);

        let certificate = sink
            .load_ca_certificate()
            .await
            .expect("the repository CA is valid PEM");
        let normalized = normalize_url(sink.id, &sink.config.url).expect("normalize");
        let warnings = Arc::new(AtomicUsize::new(0));
        let _subscriber = tracing::subscriber::set_default(
            Registry::default().with(Warnings(Arc::clone(&warnings))),
        );

        let _: OpenSearch = sink
            .create_client(&normalized, certificate)
            .expect("a client trusting the CA should build");

        assert_eq!(warnings.load(Ordering::Relaxed), 0);
    }

    // A CA only matters for https, so with http it is a misconfiguration.
    #[tokio::test]
    async fn given_tls_ca_cert_with_http_url_should_warn() {
        let sink = sink_with_ca_path(&repo_ca_certificate_path());
        let certificate = sink
            .load_ca_certificate()
            .await
            .expect("the repository CA is valid PEM");
        let warnings = Arc::new(AtomicUsize::new(0));
        let _subscriber = tracing::subscriber::set_default(
            Registry::default().with(Warnings(Arc::clone(&warnings))),
        );
        let normalized = normalize_url(sink.id, &sink.config.url).expect("normalize");

        let _: OpenSearch = sink
            .create_client(&normalized, certificate)
            .expect("the client should still build");

        assert_eq!(warnings.load(Ordering::Relaxed), 1);
    }

    /// Serves `/_cluster/health` over TLS with the repository's `localhost`
    /// certificate, signed by `certs/iggy_ca_cert.pem`, and returns the port.
    async fn serve_tls_cluster_health() -> u16 {
        let certs = format!("{}/../../certs", env!("CARGO_MANIFEST_DIR"));
        let tls = RustlsConfig::from_pem_file(
            format!("{certs}/iggy_cert.pem"),
            format!("{certs}/iggy_key.pem"),
        )
        .await
        .expect("load the repository TLS certificate");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a local port");
        let port = listener.local_addr().expect("local address").port();
        let app = Router::new()
            .route(
                "/_cluster/health",
                get(|| async { axum::Json(json!({ "status": "green" })) }),
            )
            .route("/{index}", head(|| async { StatusCode::OK }));
        let server = axum_server::from_tcp_rustls(listener, tls).expect("start the TLS server");
        drop(tokio::spawn(async move {
            server.serve(app.into_make_service()).await
        }));
        port
    }

    /// Opens a sink against the TLS server, so the CA travels the real
    /// `open()` path.
    async fn open_over_tls(url: String, ca_cert_path: Option<String>) -> Result<(), Error> {
        let mut config = fast_retry_config(0);
        config.url = url;
        config.tls_ca_cert_path = ca_cert_path;
        sink_with_config(config).open().await
    }

    fn assert_tls_rejection(result: Result<(), Error>, reason: &str) {
        let message = result
            .expect_err("the TLS connection should be rejected")
            .to_string();
        assert!(
            message.to_lowercase().replace(' ', "").contains(reason),
            "expected a {reason} certificate error: {message}"
        );
    }

    #[tokio::test]
    #[cfg_attr(
        target_os = "macos",
        ignore = "the macOS verifier rejects TLS server certificates valid for over 825 days, and certs/iggy_cert.pem is"
    )]
    async fn given_tls_ca_cert_should_trust_a_cluster_it_signed() {
        let port = serve_tls_cluster_health().await;

        open_over_tls(
            format!("https://localhost:{port}"),
            Some(repo_ca_certificate_path()),
        )
        .await
        .expect("the CA should make the cluster trusted");
    }

    #[tokio::test]
    async fn given_no_tls_ca_cert_should_reject_a_privately_signed_cluster() {
        // Needs system CA roots on the runner: with none, the verifier fails to
        // build before it can reject the issuer.
        let port = serve_tls_cluster_health().await;

        let result = open_over_tls(format!("https://localhost:{port}"), None).await;

        // On macOS the repository certificate's validity period is rejected
        // before its issuer is checked.
        let reason = if cfg!(target_os = "macos") {
            "certificate"
        } else {
            "unknownissuer"
        };
        assert_tls_rejection(result, reason);
    }

    // The certificate names only `localhost`, so the hostname check has to
    // reject the same server reached by IP address.
    #[tokio::test]
    #[cfg_attr(
        target_os = "macos",
        ignore = "the macOS verifier rejects TLS server certificates valid for over 825 days, and certs/iggy_cert.pem is"
    )]
    async fn given_tls_ca_cert_should_still_verify_the_hostname() {
        let port = serve_tls_cluster_health().await;

        let result = open_over_tls(
            format!("https://127.0.0.1:{port}"),
            Some(repo_ca_certificate_path()),
        )
        .await;

        assert_tls_rejection(result, "notvalidforname");
    }

    #[test]
    fn given_zero_max_bulk_bytes_should_clamp_to_one() {
        let mut config = base_config();
        config.max_bulk_bytes = Some(0);

        assert_eq!(sink_with_config(config).config.max_bulk_bytes, 1);
    }

    #[test]
    fn given_reversed_retry_delays_should_swap_them() {
        let mut config = base_config();
        config.retry_delay = Some("10s".to_string());
        config.max_retry_delay = Some("1s".to_string());

        let sink = sink_with_config(config);

        assert_eq!(sink.config.retry_delay, Duration::from_secs(1));
        assert_eq!(sink.config.max_retry_delay, Duration::from_secs(10));
    }

    #[test]
    fn given_blank_index_should_fail_validation() {
        let mut config = base_config();
        config.index = "   ".to_string();

        let error = sink_with_config(config)
            .validate_config()
            .expect_err("blank index should be rejected");

        assert!(matches!(error, Error::InvalidConfigValue(_)));
    }

    #[test]
    fn given_invalid_index_name_should_fail_validation() {
        let too_long = "a".repeat(MAX_INDEX_NAME_BYTES + 1);
        let invalid = [
            "logs-*",
            "orders,payments",
            "Orders",
            "_orders",
            "-orders",
            "+orders",
            ".",
            "..",
            "orders/2026",
            "orders?",
            "orders#1",
            "orders:1",
            "orders 1",
            "orders\\1",
            "orders\"1",
            "orders>1",
            "orders|1",
            "<orders-{now/d}>",
            too_long.as_str(),
        ];

        for index in invalid {
            let mut config = base_config();
            config.index = index.to_string();

            let error = sink_with_config(config)
                .validate_config()
                .expect_err(&format!("index '{index}' should be rejected"));

            assert!(
                matches!(error, Error::InvalidConfigValue(_)),
                "index '{index}' gave {error:?}"
            );
        }
    }

    #[test]
    fn given_valid_index_name_should_pass_validation() {
        let longest = "a".repeat(MAX_INDEX_NAME_BYTES);
        let valid = [
            "orders",
            "orders-2026.11",
            "orders_v2",
            ".orders",
            "zamówienia",
            longest.as_str(),
        ];

        for index in valid {
            let mut config = base_config();
            config.index = index.to_string();

            sink_with_config(config)
                .validate_config()
                .unwrap_or_else(|error| panic!("index '{index}' should be accepted: {error:?}"));
        }
    }

    #[test]
    fn given_username_without_password_should_fail_validation() {
        let mut config = base_config();
        config.username = Some("admin".to_string());

        let error = sink_with_config(config)
            .validate_config()
            .expect_err("username without password should be rejected");

        assert!(matches!(error, Error::InvalidConfigValue(_)));
    }

    #[test]
    fn given_blank_password_with_username_should_fail_validation() {
        let mut config = base_config();
        config.username = Some("admin".to_string());
        config.password = Some(SecretString::from("   "));

        let error = sink_with_config(config)
            .validate_config()
            .expect_err("a whitespace-only password should be treated as unset");

        assert!(matches!(error, Error::InvalidConfigValue(_)));
    }

    #[test]
    fn given_password_without_username_should_fail_validation() {
        let mut config = base_config();
        config.password = Some(SecretString::from("secret"));

        let error = sink_with_config(config)
            .validate_config()
            .expect_err("password without username should be rejected");

        assert!(matches!(error, Error::InvalidConfigValue(_)));
    }

    #[test]
    fn given_json_payload_should_inject_metadata_and_generated_id() {
        let sink = sink_with_config(base_config());
        let message = message(Payload::Json(simd_json::json!({ "name": "Alice" })));
        let expected_id = expected_generated_id(&message);

        let prepared = sink
            .prepare_document(&topic_metadata(), &messages_metadata(), message)
            .expect("prepare document");

        assert_eq!(prepared.id, expected_id);
        assert_eq!(prepared.action()["index"]["_index"], TEST_INDEX);
        assert_eq!(prepared.action()["index"]["_id"], expected_id);
        assert_eq!(prepared.document()["name"], "Alice");
        assert_eq!(prepared.document()["iggy_offset"], 11);
        assert_eq!(prepared.document()["iggy_stream"], "orders.stream");
        assert_eq!(prepared.document()["iggy_topic"], "created/topic");
        assert_eq!(prepared.document()["iggy_partition"], 7);
        assert_eq!(prepared.document()["iggy_checksum"], "12");
        assert_eq!(prepared.document()["iggy_message_id"], "42");
        assert_eq!(prepared.document()["iggy_timestamp"], 13);
        assert_eq!(prepared.document()["iggy_origin_timestamp"], 14);
        // Milliseconds of the current time, not micro- or nanoseconds.
        let ingested_at = prepared.document()["iggy_ingested_at"]
            .as_i64()
            .expect("iggy_ingested_at is a number");
        assert!(
            (1_600_000_000_000..10_000_000_000_000).contains(&ingested_at),
            "{ingested_at}"
        );
    }

    #[test]
    fn given_include_metadata_disabled_should_omit_provenance_fields() {
        let mut config = base_config();
        config.include_metadata = Some(false);
        let sink = sink_with_config(config);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(simd_json::json!({ "name": "Alice" }))),
            )
            .expect("prepare document");

        assert_eq!(prepared.document()["name"], "Alice");
        assert!(prepared.document().get("iggy_offset").is_none());
        assert!(prepared.document().get("iggy_stream").is_none());
        assert!(prepared.id.starts_with(GENERATED_ID_PREFIX));
    }

    #[test]
    fn given_payload_reusing_metadata_names_should_overwrite_with_provenance() {
        let sink = sink_with_config(base_config());
        let payload = Payload::Json(simd_json::json!({
            "iggy_offset": 999,
            "iggy_stream": "spoofed",
            "iggy_checksum": 999
        }));

        let prepared = sink
            .prepare_document(&topic_metadata(), &messages_metadata(), message(payload))
            .expect("prepare document");

        assert_eq!(prepared.document()["iggy_offset"], 11);
        assert_eq!(prepared.document()["iggy_stream"], "orders.stream");
        assert_eq!(prepared.document()["iggy_checksum"], "12");
    }

    #[test]
    fn given_non_object_json_should_wrap_in_value_field() {
        let sink = sink_with_config(base_config());

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(simd_json::json!(["a", "b"]))),
            )
            .expect("prepare document");

        assert_eq!(prepared.document()["value"], json!(["a", "b"]));
    }

    #[test]
    fn given_raw_json_payload_should_index_parsed_document() {
        let sink = sink_with_config(base_config());
        let bytes = br#"{"name":"from-raw"}"#.to_vec();

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Raw(bytes)),
            )
            .expect("prepare document");

        assert_eq!(prepared.document()["name"], "from-raw");
    }

    #[test]
    fn given_raw_non_json_payload_should_base64_encode_original_bytes() {
        let sink = sink_with_config(base_config());

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Raw(vec![0, 1, 2, 3])),
            )
            .expect("prepare document");

        assert_eq!(prepared.document()["data"], "AAECAw==");
        assert_eq!(prepared.document()["data_encoding"], ENCODING_BASE64);
        assert_eq!(prepared.document()["data_type"], "raw");
    }

    // The base64 text is written in chunks, so this spans several of them.
    #[test]
    fn given_raw_non_json_payload_longer_than_one_chunk_should_base64_encode_every_byte() {
        let bytes: Vec<u8> = (0..=u8::MAX).cycle().take(5000).collect();
        let expected = general_purpose::STANDARD.encode(&bytes);

        let prepared = sink_with_config(base_config())
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Raw(bytes)),
            )
            .expect("prepare document");

        let lines = std::str::from_utf8(&prepared.lines).expect("bulk lines are UTF-8");
        assert!(
            lines.contains(&format!(
                r#"{{"data":"{expected}","data_type":"raw","data_encoding":"base64","#
            )),
            "{lines}"
        );
    }

    #[test]
    fn given_truncated_json_raw_payload_should_preserve_original_bytes() {
        let sink = sink_with_config(base_config());
        let bytes = b"[1,2,3".to_vec();
        let expected = general_purpose::STANDARD.encode(&bytes);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Raw(bytes)),
            )
            .expect("prepare document");

        assert_eq!(prepared.document()["data"], expected);
    }

    #[test]
    fn given_message_with_headers_should_index_iggy_headers_field() {
        let sink = sink_with_config(base_config());
        let mut message = message(Payload::Json(simd_json::json!({ "name": "Alice" })));
        message.headers = Some(BTreeMap::from([
            (
                HeaderKey::try_from("x-correlation-id").unwrap(),
                HeaderValue::try_from("abc-123").unwrap(),
            ),
            (
                HeaderKey::try_from("x-raw").unwrap(),
                HeaderValue::try_from([1u8, 2, 3].as_slice()).unwrap(),
            ),
        ]));

        let prepared = sink
            .prepare_document(&topic_metadata(), &messages_metadata(), message)
            .expect("prepare document");

        let headers = &prepared.document()["iggy_headers"];
        assert_eq!(headers["x-correlation-id"]["data"], "abc-123");
        assert_eq!(
            headers["x-correlation-id"]["data_encoding"],
            DATA_ENCODING_UTF8
        );
        assert_eq!(
            headers["x-raw"]["data"],
            general_purpose::STANDARD.encode([1u8, 2, 3])
        );
        assert_eq!(headers["x-raw"]["data_encoding"], ENCODING_BASE64);
    }

    // OpenSearch pins iggy_headers.<key> to whatever type the first document
    // uses, so a string header and a raw header must serialize to the same
    // shape or the second kind fails with a mapper_parsing_exception.
    #[test]
    fn given_string_and_raw_header_values_should_use_one_document_shape() {
        let headers = serde_json::to_value(JsonHeaders(&BTreeMap::from([
            (
                HeaderKey::try_from("x-text").unwrap(),
                HeaderValue::try_from("plain").unwrap(),
            ),
            (
                HeaderKey::try_from("x-number").unwrap(),
                HeaderValue::from(7u32),
            ),
            (
                HeaderKey::try_from("x-raw").unwrap(),
                HeaderValue::try_from([1u8, 2, 3].as_slice()).unwrap(),
            ),
        ])))
        .expect("headers should serialize");

        let entries = headers.as_object().expect("headers should be an object");
        assert_eq!(entries.len(), 3);
        for (key, value) in entries {
            let entry = value
                .as_object()
                .unwrap_or_else(|| panic!("header '{key}' should be an object"));
            assert_eq!(
                entry.keys().map(String::as_str).collect::<Vec<_>>(),
                ["data", "data_encoding"],
                "header '{key}' has a divergent shape"
            );
            assert!(
                entry["data"].is_string(),
                "header '{key}' data is not a string"
            );
        }
        assert_eq!(entries["x-text"]["data_encoding"], DATA_ENCODING_UTF8);
        assert_eq!(entries["x-number"]["data_encoding"], DATA_ENCODING_UTF8);
        assert_eq!(entries["x-raw"]["data_encoding"], ENCODING_BASE64);
    }

    #[test]
    fn given_shared_header_cases_should_write_expected_names() {
        let sink = sink_with_config(base_config());
        let cases = header_cases();
        let mut message = message(Payload::Json(simd_json::json!({ "name": "Alice" })));
        message.headers = Some(header_case_map());

        let prepared = sink
            .prepare_document(&topic_metadata(), &messages_metadata(), message)
            .expect("prepare document");

        let document = prepared.document();
        let headers = document["iggy_headers"]
            .as_object()
            .expect("headers should be an object");
        assert_eq!(headers.len(), cases.len());
        for case in &cases {
            assert_eq!(
                headers.get(&case.expected_name),
                Some(&json!({ "data": case.label, "data_encoding": DATA_ENCODING_UTF8 })),
                "case {}",
                case.label
            );
        }
    }

    #[test]
    fn given_message_without_headers_should_omit_iggy_headers_field() {
        let sink = sink_with_config(base_config());

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(simd_json::json!({ "name": "Alice" }))),
            )
            .expect("prepare document");

        assert!(prepared.document().get("iggy_headers").is_none());
    }

    #[test]
    fn given_dotted_iggy_headers_payload_key_should_drop_it_with_or_without_real_headers() {
        let sink = sink_with_config(base_config());
        let payload = || {
            Payload::Json(simd_json::json!({
                "order_id": "D-1",
                "iggy_headers.trace": 1,
                "iggy_headers.trace.data": "spoofed",
                "iggy_offset.x": 1,
                "iggy_stream.name": "spoofed",
                "iggy_headers_note": "kept"
            }))
        };
        let mut with_headers = message(payload());
        with_headers.headers = Some(BTreeMap::from([(
            HeaderKey::try_from("trace").expect("header key"),
            HeaderValue::try_from("abc").expect("header value"),
        )]));

        for (consumed, expected_trace) in [(message(payload()), None), (with_headers, Some("abc"))]
        {
            let prepared = sink
                .prepare_document(&topic_metadata(), &messages_metadata(), consumed)
                .expect("prepare document");

            let document = prepared.document();
            assert!(document.get("iggy_headers.trace").is_none(), "{document}");
            assert!(
                document.get("iggy_headers.trace.data").is_none(),
                "{document}"
            );
            assert!(document.get("iggy_offset.x").is_none(), "{document}");
            assert!(document.get("iggy_stream.name").is_none(), "{document}");
            assert_eq!(document["iggy_headers_note"], "kept");
            match expected_trace {
                Some(data) => assert_eq!(document["iggy_headers"]["trace"]["data"], data),
                None => assert!(document.get("iggy_headers").is_none(), "{document}"),
            }
        }
    }

    // A parsed document hides a repeated key, since the last one wins, so this
    // reads the serialized line itself.
    #[test]
    fn given_payload_with_every_metadata_field_should_write_each_name_once() {
        let sink = sink_with_config(base_config());
        let spoofed: serde_json::Map<String, Value> = METADATA_FIELDS
            .iter()
            .map(|&field| (field.to_string(), json!("spoofed")))
            .collect();
        let mut consumed = message(Payload::Raw(
            serde_json::to_vec(&spoofed).expect("serialize payload"),
        ));
        consumed.headers = Some(BTreeMap::from([(
            HeaderKey::try_from("trace").expect("header key"),
            HeaderValue::try_from("abc").expect("header value"),
        )]));

        let prepared = sink
            .prepare_document(&topic_metadata(), &messages_metadata(), consumed)
            .expect("prepare document");

        let lines = std::str::from_utf8(&prepared.lines).expect("bulk lines are UTF-8");
        for field in METADATA_FIELDS {
            assert_eq!(
                lines.matches(&format!("\"{field}\":")).count(),
                1,
                "{field} in {lines}"
            );
        }
        assert!(!lines.contains("spoofed"), "{lines}");
    }

    #[test]
    fn given_empty_payload_object_should_write_exactly_the_metadata_fields() {
        let sink = sink_with_config(base_config());
        let mut consumed = message(Payload::Raw(b"{}".to_vec()));
        consumed.headers = Some(BTreeMap::from([(
            HeaderKey::try_from("trace").expect("header key"),
            HeaderValue::try_from("abc").expect("header value"),
        )]));

        let prepared = sink
            .prepare_document(&topic_metadata(), &messages_metadata(), consumed)
            .expect("prepare document");

        let document = prepared.document();
        // Sorted on both sides: the map's own order depends on whether another
        // workspace member enables serde_json's `preserve_order`.
        let mut written: Vec<&str> = document
            .as_object()
            .expect("document object")
            .keys()
            .map(String::as_str)
            .collect();
        written.sort_unstable();
        let mut expected = METADATA_FIELDS.to_vec();
        expected.sort_unstable();
        assert_eq!(written, expected);
    }

    #[test]
    fn given_metadata_disabled_should_keep_a_dotted_iggy_headers_payload_key() {
        let mut config = base_config();
        config.include_metadata = Some(false);
        let sink = sink_with_config(config);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(simd_json::json!({ "iggy_headers.trace": 1 }))),
            )
            .expect("prepare document");

        assert_eq!(prepared.document()["iggy_headers.trace"], 1);
    }

    #[test]
    fn given_payload_iggy_headers_without_real_headers_should_drop_it() {
        let sink = sink_with_config(base_config());

        for headers in [None, Some(BTreeMap::new())] {
            let mut message = message(Payload::Json(simd_json::json!({
                "name": "Alice",
                "iggy_headers": "spoofed"
            })));
            message.headers = headers;

            let prepared = sink
                .prepare_document(&topic_metadata(), &messages_metadata(), message)
                .expect("prepare document");

            assert_eq!(prepared.document()["name"], "Alice");
            assert!(prepared.document().get("iggy_headers").is_none());
        }
    }

    #[test]
    fn given_text_payload_should_index_text_field() {
        let sink = sink_with_config(base_config());

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Text("hello".to_string())),
            )
            .expect("prepare document");

        assert_eq!(prepared.document()["text"], "hello");
        assert_eq!(prepared.document()["data_type"], "text");
    }

    #[test]
    fn given_proto_payload_with_json_text_should_index_as_json_document() {
        let sink = sink_with_config(base_config());

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Proto(
                    r#"{"name":"user_1","amount":2.5}"#.to_string(),
                )),
            )
            .expect("prepare document");

        assert_eq!(prepared.document()["name"], "user_1");
        assert_eq!(prepared.document()["amount"], 2.5);
        assert!(prepared.document().get("data_type").is_none());
    }

    #[test]
    fn given_proto_payload_with_non_json_text_should_index_text_field() {
        let sink = sink_with_config(base_config());

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Proto("name: \"user_1\"".to_string())),
            )
            .expect("prepare document");

        assert_eq!(prepared.document()["text"], "name: \"user_1\"");
        assert_eq!(prepared.document()["data_type"], "text");
    }

    #[test]
    fn given_unsupported_payload_should_return_invalid_record() {
        let sink = sink_with_config(base_config());

        let error = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Avro(vec![1, 2, 3])),
            )
            .expect_err("unsupported payload should be rejected");

        assert!(matches!(error, Error::InvalidRecordValue(_)));
    }

    #[test]
    fn given_document_id_field_should_use_payload_value_as_id() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(simd_json::json!({ "order_id": "A-1" }))),
            )
            .expect("prepare document");

        assert_eq!(prepared.id, "A-1");
    }

    #[test]
    fn given_numeric_document_id_field_should_stringify_it() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(simd_json::json!({ "order_id": 17 }))),
            )
            .expect("prepare document");

        assert_eq!(prepared.id, "17");
    }

    fn assert_rejected_as_non_integer(result: &Result<PreparedDocument, Error>, input: &str) {
        assert!(
            matches!(result, Err(Error::InvalidRecordValue(reason)) if reason.contains("fraction or an exponent")),
            "{input} gave {result:?}"
        );
    }

    #[test]
    fn given_float_document_id_when_json_decoded_should_return_invalid_record() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        for body in [
            r#"{"order_id":9007199254740992.0}"#,
            r#"{"order_id":9007199254740993.0}"#,
            r#"{"order_id":1.0}"#,
            r#"{"order_id":1.5}"#,
            r#"{"order_id":1e2}"#,
            r#"{"order_id":1E2}"#,
            r#"{"order_id":-1e-2}"#,
            r#"{"order_id":-0.0}"#,
        ] {
            let payload = JsonStreamDecoder
                .decode(body.as_bytes().to_vec())
                .expect("decode JSON payload");

            let result =
                sink.prepare_document(&topic_metadata(), &messages_metadata(), message(payload));

            assert_rejected_as_non_integer(&result, body);
        }
    }

    #[test]
    fn given_non_integer_raw_document_id_should_return_invalid_record() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        for body in [
            r#"{"order_id":1.5}"#,
            r#"{"order_id":1.0}"#,
            r#"{"order_id":1e2}"#,
            r#"{"order_id":1E2}"#,
            r#"{"order_id":-1e-2}"#,
            r#"{"order_id":-0.0}"#,
            r#"{"order_id":9007199254740993.0}"#,
        ] {
            let result = sink.prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Raw(body.as_bytes().to_vec())),
            );

            assert_rejected_as_non_integer(&result, body);
        }
    }

    /// Allocations made preparing a decoded JSON document whose `values`
    /// field holds `integers` integers.
    fn allocations_preparing_decoded_integers(integers: usize) -> usize {
        let sink = sink_with_config(base_config());
        let values: Vec<String> = (0..integers).map(|value| value.to_string()).collect();
        let body = format!(r#"{{"order_id":"A-1","values":[{}]}}"#, values.join(","));
        let payload = JsonStreamDecoder
            .decode(body.into_bytes())
            .expect("decode JSON payload");
        let consumed = message(payload);
        let (topic, messages) = (topic_metadata(), messages_metadata());

        let (prepared, allocations) =
            count_allocations(|| sink.prepare_document(&topic, &messages, consumed));

        let prepared = prepared.expect("prepare document");
        assert_eq!(
            prepared.document()["values"]
                .as_array()
                .expect("values array")
                .len(),
            integers
        );
        allocations
    }

    // Each number must not get its own allocation. `serde_json` would give it
    // one whenever a workspace member enables `arbitrary_precision`.
    #[test]
    fn given_many_integers_when_json_decoded_should_not_allocate_per_integer() {
        // The output buffer still grows a few times for the longer line.
        const OUTPUT_GROWTH_ALLOWANCE: usize = 16;

        // The small case runs first, so one-time setup allocations do not
        // count against the large one.
        let few = allocations_preparing_decoded_integers(10);
        let many = allocations_preparing_decoded_integers(1000);

        assert!(
            many <= few + OUTPUT_GROWTH_ALLOWANCE,
            "10 integers took {few} allocations and 1000 took {many}"
        );
    }

    // The decoder keeps an object of more than 32 keys in a hash map and a
    // smaller one in a list, so the field rules have to hold for both.
    #[test]
    fn given_decoded_json_with_many_fields_should_apply_the_same_field_rules() {
        let mut config = base_config();
        config.document_id_field = Some("_id".to_string());
        let sink = sink_with_config(config);
        let fields: Vec<String> = (0..40)
            .map(|number| format!(r#""field_{number}":{number}"#))
            .collect();
        let body = format!(
            r#"{{"_id":17,"iggy_offset":"spoofed","iggy_headers.trace":1,{}}}"#,
            fields.join(",")
        );
        let payload = JsonStreamDecoder
            .decode(body.into_bytes())
            .expect("decode JSON payload");
        let Payload::Json(OwnedValue::Object(object)) = &payload else {
            panic!("the decoder should give an object: {payload:?}");
        };
        assert!(
            !object.is_vec(),
            "43 keys should be past the size the decoder keeps in a list"
        );

        let prepared = sink
            .prepare_document(&topic_metadata(), &messages_metadata(), message(payload))
            .expect("prepare document");

        assert_eq!(prepared.id, "17");
        let document = prepared.document();
        assert!(document.get("_id").is_none(), "{document}");
        assert!(document.get("iggy_headers.trace").is_none(), "{document}");
        assert_ne!(document["iggy_offset"], "spoofed");
        for number in 0..40 {
            assert_eq!(document[format!("field_{number}")], number, "{document}");
        }
        let lines = std::str::from_utf8(&prepared.lines).expect("bulk lines are UTF-8");
        assert_eq!(lines.matches("\"iggy_offset\":").count(), 1, "{lines}");
    }

    #[test]
    fn given_raw_payload_with_id_as_document_id_field_should_remove_it_from_the_body() {
        let mut config = base_config();
        config.document_id_field = Some("_id".to_string());
        let sink = sink_with_config(config);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Raw(br#"{"_id":"r-1","name":"Alice"}"#.to_vec())),
            )
            .expect("prepare document");

        assert_eq!(prepared.id, "r-1");
        let document = prepared.document();
        assert!(document.get("_id").is_none(), "{document}");
        assert_eq!(document["name"], "Alice");
    }

    // The sink writes a decoded payload as it is, so it relies on the decoder
    // keeping only the last copy of a repeated key.
    #[test]
    fn given_repeated_key_when_json_decoded_should_use_and_write_the_last_copy_once() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);
        let payload = JsonStreamDecoder
            .decode(br#"{"order_id":"A","name":"first","order_id":"B","name":"last"}"#.to_vec())
            .expect("decode JSON payload");

        let prepared = sink
            .prepare_document(&topic_metadata(), &messages_metadata(), message(payload))
            .expect("prepare document");

        assert_eq!(prepared.id, "B");
        let lines = std::str::from_utf8(&prepared.lines).expect("bulk lines are UTF-8");
        assert_eq!(lines.matches("\"order_id\":").count(), 1, "{lines}");
        assert_eq!(lines.matches("\"name\":").count(), 1, "{lines}");
        assert_eq!(prepared.document()["name"], "last");
    }

    #[test]
    fn given_float_document_id_in_proto_text_should_return_invalid_record() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        let result = sink.prepare_document(
            &topic_metadata(),
            &messages_metadata(),
            message(Payload::Proto(r#"{"order_id": 1.5}"#.to_string())),
        );

        assert_rejected_as_non_integer(&result, "proto text 1.5");
    }

    #[test]
    fn given_proto_text_with_integer_beyond_u64_should_index_it_as_text_under_a_generated_id() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Proto(
                    r#"{"order_id":18446744073709551616}"#.to_string(),
                )),
            )
            .expect("prepare document");

        assert!(
            prepared.id.starts_with(GENERATED_ID_PREFIX),
            "{}",
            prepared.id
        );
        let lines = std::str::from_utf8(&prepared.lines).expect("bulk lines are UTF-8");
        assert!(lines.contains(r#""data_type":"text""#), "{lines}");
    }

    #[test]
    fn given_integer_document_id_at_or_beyond_the_64_bit_bounds_should_keep_its_text() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);
        let decoded = JsonStreamDecoder
            .decode(br#"{"order_id":18446744073709551615}"#.to_vec())
            .expect("decode JSON payload");
        let below_i64 = Payload::Raw(br#"{"order_id":-9223372036854775809}"#.to_vec());

        for (payload, expected) in [
            (decoded, "18446744073709551615"),
            (below_i64, "-9223372036854775809"),
        ] {
            let prepared = sink
                .prepare_document(&topic_metadata(), &messages_metadata(), message(payload))
                .expect("prepare document");

            assert_eq!(prepared.id, expected);
        }
    }

    // Guards the README's claim that such a message never reaches the sink.
    #[test]
    fn given_integer_outside_64_bits_when_json_decoded_should_fail_to_decode() {
        for body in [
            r#"{"order_id":18446744073709551616}"#,
            r#"{"order_id":-9223372036854775809}"#,
        ] {
            let result = JsonStreamDecoder.decode(body.as_bytes().to_vec());

            assert!(
                matches!(result, Err(Error::CannotDecode(_))),
                "{body} gave {result:?}"
            );
        }
    }

    #[test]
    fn given_negative_zero_document_id_should_be_zero_on_every_payload_path() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);
        let body = br#"{"order_id":-0}"#;
        let decoded = JsonStreamDecoder
            .decode(body.to_vec())
            .expect("decode JSON payload");

        let proto = Payload::Proto(r#"{"order_id":-0}"#.to_string());

        for payload in [decoded, Payload::Raw(body.to_vec()), proto] {
            let prepared = sink
                .prepare_document(&topic_metadata(), &messages_metadata(), message(payload))
                .expect("prepare document");

            assert_eq!(prepared.id, "0");
        }
    }

    #[test]
    fn given_negative_integer_document_id_when_json_decoded_should_keep_its_text() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);
        let payload = JsonStreamDecoder
            .decode(br#"{"order_id":-17}"#.to_vec())
            .expect("decode JSON payload");

        let prepared = sink
            .prepare_document(&topic_metadata(), &messages_metadata(), message(payload))
            .expect("prepare document");

        assert_eq!(prepared.id, "-17");
    }

    #[test]
    fn given_raw_document_ids_beyond_u64_should_stay_distinct() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        let documents: Vec<PreparedDocument> = [
            br#"{"order_id":18446744073709551616}"#,
            br#"{"order_id":18446744073709551617}"#,
        ]
        .into_iter()
        .map(|bytes| {
            sink.prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Raw(bytes.to_vec())),
            )
            .expect("prepare document")
        })
        .collect();

        let ids: Vec<&str> = documents
            .iter()
            .map(|document| document.id.as_str())
            .collect();
        assert_eq!(ids, ["18446744073709551616", "18446744073709551617"]);
    }

    #[test]
    fn given_raw_payload_with_number_beyond_u64_should_keep_it_exact_in_the_document() {
        let sink = sink_with_config(base_config());

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Raw(br#"{"total":18446744073709551617}"#.to_vec())),
            )
            .expect("prepare document");

        let lines = std::str::from_utf8(&prepared.lines).expect("bulk lines are UTF-8");
        assert!(lines.contains(r#""total":18446744073709551617"#), "{lines}");
    }

    /// The bulk lines of a raw payload prepared with `document_id_field` unset.
    fn raw_payload_lines(body: &str) -> String {
        let prepared = sink_with_config(base_config())
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Raw(body.as_bytes().to_vec())),
            )
            .expect("prepare document");
        String::from_utf8(prepared.lines.to_vec()).expect("bulk lines are UTF-8")
    }

    // `serde_json` reads an object keyed by this token as a number when a
    // workspace member enables `arbitrary_precision`, and unescapes the key
    // first, so a search of the payload bytes would miss the second body.
    #[test]
    fn given_raw_document_id_keyed_by_the_private_number_token_should_return_invalid_record() {
        let mut config = base_config();
        config.document_id_field = Some(ID_METADATA_FIELD.to_string());
        let sink = sink_with_config(config);

        for body in [
            r#"{"_id":{"$serde_json::private::Number":"42"},"a":1}"#,
            r#"{"_id":{"\u0024serde_json::private::Number":"42"},"a":1}"#,
            r#"{"_id":{"$serde_json::private::RawValue":"\"abc\""}}"#,
        ] {
            let result = sink.prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Raw(body.as_bytes().to_vec())),
            );

            assert!(
                matches!(
                    &result,
                    Err(Error::InvalidRecordValue(reason))
                        if reason.contains("must be a string, integer, or boolean")
                ),
                "{body} gave {result:?}"
            );
        }
    }

    #[test]
    fn given_raw_payload_keyed_by_a_private_token_should_write_the_object_unchanged() {
        for body in [
            r#"{"$serde_json::private::Number":"42"}"#,
            r#"{"$serde_json::private::RawValue":"\"abc\""}"#,
            r#"{"x":{"$serde_json::private::Number":"42"}}"#,
            r#"{"x":{"$serde_json::private::Number":"abc"}}"#,
            r#"{"x":{"$serde_json::private::Number":42}}"#,
            r#"{"x":{"$serde_json::private::Number":"42","b":1}}"#,
            r#"{"x":{"$serde_json::private::RawValue":"\"abc\""}}"#,
        ] {
            let lines = raw_payload_lines(body);

            // Each body lists its keys in sorted order, as the sink writes them.
            let fields = &body[..body.len() - 1];
            assert!(lines.contains(&format!("\n{fields},")), "{body} in {lines}");
            assert!(!lines.contains("data_encoding"), "{body} in {lines}");
        }
    }

    #[test]
    fn given_raw_array_holding_a_private_token_object_should_wrap_it_unchanged() {
        let lines = raw_payload_lines(r#"[{"$serde_json::private::Number":"42"}]"#);

        assert!(
            lines.contains(r#""value":[{"$serde_json::private::Number":"42"}]"#),
            "{lines}"
        );
    }

    #[test]
    fn given_raw_payload_with_line_breaks_should_write_one_document_line() {
        let lines = raw_payload_lines(
            "{\n  \"name\": \"multi\\nline\",\r\n  \"nested\": {\n    \"values\": [1,\r\n 2]\n  }\n}\n",
        );

        assert_eq!(lines.matches('\n').count(), 2, "{lines:?}");
        assert!(
            lines.contains(r#""name":"multi\nline","nested":{"values":[1,2]}"#),
            "{lines:?}"
        );
    }

    // OpenSearch rejects a document that holds a key twice, at any depth.
    #[test]
    fn given_raw_payload_with_repeated_keys_should_write_the_last_value_once() {
        let lines = raw_payload_lines(
            r#"{"total":1,"total":2,"nested":{"x":1,"x":2},"list":[{"y":1,"y":2}]}"#,
        );

        assert!(
            lines.contains(r#""list":[{"y":2}],"nested":{"x":2},"total":2"#),
            "{lines}"
        );
    }

    #[test]
    fn given_raw_keys_equal_once_unescaped_should_write_the_last_value_once() {
        let lines = raw_payload_lines(r#"{"total":1,"\u0074otal":2}"#);

        assert_eq!(lines.matches("total").count(), 1, "{lines}");
        assert!(lines.contains(r#""total":2"#), "{lines}");
    }

    #[test]
    fn given_raw_reserved_key_written_with_an_escape_should_drop_it() {
        let lines = raw_payload_lines(
            r#"{"iggy\u005foffset":"spoofed","iggy_headers\u002etrace":"spoofed"}"#,
        );

        assert!(!lines.contains("spoofed"), "{lines}");
        assert_eq!(lines.matches(r#""iggy_offset":"#).count(), 1, "{lines}");
    }

    // OpenSearch can still reject such a number for the type of its field.
    #[test]
    fn given_raw_numbers_should_write_each_as_the_payload_spelled_it() {
        let body = r#"{"a":1e400,"b":-0.0,"c":1.50,"d":1E+2,"e":-0}"#;

        let lines = raw_payload_lines(body);

        let fields = &body[..body.len() - 1];
        assert!(lines.contains(&format!("\n{fields},")), "{lines}");
    }

    #[test]
    fn given_raw_json_shaped_bytes_that_are_not_utf8_should_base64_encode_them() {
        let bytes = b"{\"name\":\"\xff\"}".to_vec();
        let expected = general_purpose::STANDARD.encode(&bytes);

        let prepared = sink_with_config(base_config())
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Raw(bytes)),
            )
            .expect("prepare document");

        assert_eq!(prepared.document()["data"], expected);
    }

    #[test]
    fn given_raw_payload_nested_past_the_depth_limit_should_base64_encode_it() {
        let arrays = |levels: usize| format!("{}{}", "[".repeat(levels), "]".repeat(levels));
        let objects =
            |levels: usize| format!("{}1{}", r#"{"a":"#.repeat(levels), "}".repeat(levels));

        for nested in [arrays, objects] {
            let within = raw_payload_lines(&nested(MAX_RAW_JSON_DEPTH));
            let past = raw_payload_lines(&nested(MAX_RAW_JSON_DEPTH + 1));

            assert!(!within.contains("data_encoding"), "{within}");
            assert!(past.contains(r#""data_encoding":"base64""#), "{past}");
        }
    }

    // The reader must stop at the depth limit: recursing for each level here
    // would overflow the stack.
    #[test]
    fn given_raw_payload_nested_a_million_levels_should_base64_encode_it() {
        const LEVELS: usize = 1_000_000;
        let body = format!("{}{}", "[".repeat(LEVELS), "]".repeat(LEVELS));

        let lines = raw_payload_lines(&body);

        assert!(lines.contains(r#""data_encoding":"base64""#));
    }

    /// Allocations made preparing a raw payload of `bytes`.
    fn allocations_preparing_raw(bytes: &[u8]) -> usize {
        let sink = sink_with_config(base_config());
        let consumed = message(Payload::Raw(bytes.to_vec()));
        let (topic, messages) = (topic_metadata(), messages_metadata());

        let (prepared, allocations) =
            count_allocations(|| sink.prepare_document(&topic, &messages, consumed));

        assert!(prepared.is_ok(), "{prepared:?}");
        allocations
    }

    // A count cannot tell a `String` of the base64 text from any other
    // allocation, so this adds up the bytes asked for. The line is sized once
    // and then trimmed to length, and that reallocation counts its whole new
    // size, which makes twice the text. A `String` of the text would make it
    // three times.
    #[test]
    fn given_raw_non_json_payload_should_ask_for_under_three_times_its_base64_length() {
        let sink = sink_with_config(base_config());
        let (topic, messages) = (topic_metadata(), messages_metadata());
        let encoded = 1024 * 1024;
        let payload = || message(Payload::Raw(vec![0xff; 768 * 1024]));

        // Run first, so one-time setup allocations do not count below.
        let warm_up = sink.prepare_document(&topic, &messages, payload());
        assert!(warm_up.is_ok(), "{warm_up:?}");
        let consumed = payload();
        let (prepared, bytes) =
            count_allocated_bytes(|| sink.prepare_document(&topic, &messages, consumed));

        assert!(prepared.is_ok(), "{prepared:?}");
        assert!(
            bytes < encoded * 5 / 2,
            "{bytes} bytes were asked for to write {encoded} bytes of base64"
        );
    }

    /// Allocations made preparing a raw payload whose `values` field holds
    /// `integers` integers.
    fn allocations_preparing_raw_integers(integers: usize) -> usize {
        let values: Vec<String> = (0..integers).map(|value| value.to_string()).collect();
        let body = format!(r#"{{"order_id":"A-1","values":[{}]}}"#, values.join(","));
        allocations_preparing_raw(body.as_bytes())
    }

    #[test]
    fn given_many_integers_in_a_raw_payload_should_not_allocate_per_integer() {
        // The array and the output buffer each grow a few more times.
        const GROWTH_ALLOWANCE: usize = 32;

        let few = allocations_preparing_raw_integers(10);
        let many = allocations_preparing_raw_integers(1000);

        assert!(
            many <= few + GROWTH_ALLOWANCE,
            "10 integers took {few} allocations and 1000 took {many}"
        );
    }

    #[test]
    fn given_raw_json_with_surrounding_whitespace_should_index_the_object() {
        let lines = raw_payload_lines(" \r\n\t{\"name\" : [1,\r 2]} \n");

        assert!(lines.contains(r#"{"name":[1,2],"#), "{lines:?}");
        assert_eq!(lines.matches('\n').count(), 2, "{lines:?}");
    }

    #[test]
    fn given_raw_payload_that_is_not_whole_json_should_base64_encode_it() {
        for body in [
            "{",
            r#"{"a":1"#,
            r#"{"a":1} x"#,
            "\u{feff}{}",
            "",
            "[1,]",
            "[1 2]",
            r#"{"a":1,}"#,
            r#"{"a" 1}"#,
            "{key:1}",
            r#"{"a":01}"#,
            r#"{"a":nul}"#,
            r#"{"a":"unclosed}"#,
            "{\"a\":\"line\nbreak\"}",
            "{\"tab\tkey\":1}",
            r#"{"a\ud800":1}"#,
            "1 2",
        ] {
            let lines = raw_payload_lines(body);

            assert!(
                lines.contains(r#""data_encoding":"base64""#),
                "{body:?} in {lines}"
            );
        }
    }

    // The last copy is also the one written, so the `_id` matches the document.
    #[test]
    fn given_raw_payload_repeating_the_document_id_key_should_use_the_last_value() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Raw(br#"{"order_id":"A","order_id":"B"}"#.to_vec())),
            )
            .expect("prepare document");

        assert_eq!(prepared.id, "B");
        assert_eq!(prepared.document()["order_id"], "B");
    }

    #[test]
    fn given_raw_scalar_document_ids_should_supply_their_text() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        for (body, expected) in [
            (r#"{"order_id":true}"#, "true"),
            (r#"{"order_id":false}"#, "false"),
            (r#"{"order_id":-17}"#, "-17"),
            (r#"{"order_id" : 17 }"#, "17"),
        ] {
            let prepared = sink
                .prepare_document(
                    &topic_metadata(),
                    &messages_metadata(),
                    message(Payload::Raw(body.as_bytes().to_vec())),
                )
                .expect("prepare document");

            assert_eq!(prepared.id, expected, "{body}");
        }
    }

    #[test]
    fn given_raw_null_document_id_should_return_invalid_record() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        let result = sink.prepare_document(
            &topic_metadata(),
            &messages_metadata(),
            message(Payload::Raw(br#"{"order_id":null}"#.to_vec())),
        );

        assert!(
            matches!(
                &result,
                Err(Error::InvalidRecordValue(reason))
                    if reason.contains("must be a string, integer, or boolean")
            ),
            "{result:?}"
        );
    }

    // OpenSearch stores such a string and returns it in search results, which
    // a strict JSON client then fails to read.
    #[test]
    fn given_raw_string_with_a_lone_surrogate_escape_should_base64_encode_the_payload() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        for body in [
            r#"{"order_id":"\ud800x"}"#,
            r#"{"order_id":"R-1","note":"\ud800x"}"#,
            r#"{"order_id":"R-1","notes":[{"text":"x\udc00"}]}"#,
        ] {
            let message = message(Payload::Raw(body.as_bytes().to_vec()));
            let expected_id = expected_generated_id(&message);

            let prepared = sink
                .prepare_document(&topic_metadata(), &messages_metadata(), message)
                .expect("prepare document");

            assert_eq!(prepared.id, expected_id, "{body}");
            assert_eq!(
                prepared.document()["data_encoding"],
                ENCODING_BASE64,
                "{body}"
            );
        }
    }

    // Both halves name one character, so this is not a lone surrogate.
    #[test]
    fn given_raw_string_with_a_surrogate_pair_should_write_it_unchanged() {
        let lines = raw_payload_lines(r#"{"note":"\ud83d\ude00"}"#);

        assert!(lines.contains(r#"{"note":"\ud83d\ude00","#), "{lines}");
    }

    #[test]
    fn given_raw_string_with_a_reversed_surrogate_pair_should_base64_encode_the_payload() {
        let lines = raw_payload_lines(r#"{"note":"\ude00\ud83d"}"#);

        assert!(lines.contains(r#""data_encoding":"base64""#), "{lines}");
    }

    // An escaped backslash before the closing quote, and an escaped quote in a
    // key, must not move where the reader ends a string.
    #[test]
    fn given_raw_strings_with_escaped_quotes_and_backslashes_should_write_them_unchanged() {
        let body = r#"{"path":"C:\\","say \"hi\"":"x\\\"y"}"#;

        let lines = raw_payload_lines(body);

        let fields = &body[..body.len() - 1];
        assert!(lines.contains(&format!("\n{fields},")), "{lines}");
    }

    #[test]
    fn given_raw_object_keys_should_write_them_sorted() {
        let lines = raw_payload_lines(r#"{"b":1,"a":{"d":2,"c":3}}"#);

        assert!(lines.contains(r#"{"a":{"c":3,"d":2},"b":1,"#), "{lines}");
    }

    #[test]
    fn given_raw_json_string_should_wrap_it_in_value_field() {
        let lines = raw_payload_lines(r#""hello""#);

        assert!(lines.contains(r#"{"value":"hello","#), "{lines}");
    }

    #[test]
    fn given_raw_document_id_with_an_escape_should_supply_the_unescaped_text() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Raw(br#"{"order_id":"R\u002d7"}"#.to_vec())),
            )
            .expect("prepare document");

        assert_eq!(prepared.id, "R-7");
    }

    #[test]
    fn given_boolean_document_id_field_should_stringify_it() {
        let mut config = base_config();
        config.document_id_field = Some("archived".to_string());
        let sink = sink_with_config(config);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(simd_json::json!({ "archived": true }))),
            )
            .expect("prepare document");

        assert_eq!(prepared.id, "true");
    }

    #[test]
    fn given_missing_document_id_field_should_fall_back_to_generated_id() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);
        let message = message(Payload::Json(simd_json::json!({ "name": "Alice" })));
        let expected_id = expected_generated_id(&message);

        let prepared = sink
            .prepare_document(&topic_metadata(), &messages_metadata(), message)
            .expect("prepare document");

        assert_eq!(prepared.id, expected_id);
    }

    #[test]
    fn given_document_id_field_naming_a_wrapper_key_should_generate_ids_for_wrapped_payloads() {
        let cases = [
            ("data_type", Payload::Raw(vec![0xff, 0x00, 0x01])),
            ("data_encoding", Payload::Raw(vec![0xff, 0x00, 0x01])),
            // Reading the wrapper would give the payload's base64 as an `_id`
            // that looks valid.
            ("data", Payload::Raw(vec![0xff, 0x00, 0x01])),
            // Its base64 exceeds the 512 byte `_id` limit, so reading the
            // wrapper would drop the record rather than give a wrong ID.
            ("data", Payload::Raw(vec![0xfe; 600])),
            ("data_type", Payload::Text("plain text".to_string())),
            ("text", Payload::Text("plain text".to_string())),
            ("text", Payload::Proto("not json".to_string())),
            // Text is never parsed as JSON, so an object in it is not the payload.
            (
                "order_id",
                Payload::Text(r#"{"order_id": "T-1"}"#.to_string()),
            ),
            ("value", Payload::Json(simd_json::json!(42))),
            // `null` and an array are dropped when read as an ID value.
            ("value", Payload::Json(simd_json::json!(null))),
            ("value", Payload::Json(simd_json::json!([1, 2]))),
            ("value", Payload::Raw(b"[1, 2]".to_vec())),
            ("value", Payload::Raw(b"42".to_vec())),
        ];
        for (row, (field, payload)) in cases.into_iter().enumerate() {
            let mut config = base_config();
            config.document_id_field = Some(field.to_string());
            let sink = sink_with_config(config);
            let message = message(payload);
            let expected_id = expected_generated_id(&message);

            let prepared = sink
                .prepare_document(&topic_metadata(), &messages_metadata(), message)
                .unwrap_or_else(|error| panic!("row {row}, '{field}': {error}"));

            assert_eq!(prepared.id, expected_id, "row {row}, '{field}'");
        }
    }

    #[test]
    fn given_raw_json_object_payload_should_supply_document_id() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Raw(br#"{"order_id": "R-7"}"#.to_vec())),
            )
            .expect("prepare document");

        assert_eq!(prepared.id, "R-7");
    }

    #[test]
    fn given_json_object_with_field_named_like_a_wrapper_key_should_supply_document_id() {
        let mut config = base_config();
        config.document_id_field = Some("value".to_string());
        let sink = sink_with_config(config);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(simd_json::json!({ "value": "abc" }))),
            )
            .expect("prepare document");

        assert_eq!(prepared.id, "abc");
    }

    #[test]
    fn given_proto_text_holding_json_object_should_supply_document_id() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Proto(r#"{"order_id": "P-3"}"#.to_string())),
            )
            .expect("prepare document");

        assert_eq!(prepared.id, "P-3");
    }

    #[test]
    fn given_id_as_document_id_field_should_use_value_and_remove_it_from_body() {
        let mut config = base_config();
        config.document_id_field = Some("_id".to_string());
        let sink = sink_with_config(config);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(
                    simd_json::json!({ "_id": "mongo-1", "name": "Alice" }),
                )),
            )
            .expect("prepare document");

        assert_eq!(prepared.id, "mongo-1");
        assert!(prepared.document().get("_id").is_none());
        assert_eq!(prepared.document()["name"], "Alice");
    }

    #[test]
    fn given_numeric_id_as_document_id_field_should_stringify_and_remove_it_from_body() {
        let mut config = base_config();
        config.document_id_field = Some("_id".to_string());
        let sink = sink_with_config(config);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(
                    simd_json::json!({ "_id": 42, "name": "Alice" }),
                )),
            )
            .expect("prepare document");

        assert_eq!(prepared.id, "42");
        assert!(prepared.document().get("_id").is_none());
    }

    #[test]
    fn given_id_as_document_id_field_missing_should_fall_back_and_keep_body() {
        let mut config = base_config();
        config.document_id_field = Some("_id".to_string());
        config.include_metadata = Some(false);
        let sink = sink_with_config(config);
        let message = message(Payload::Json(simd_json::json!({ "name": "Alice" })));
        let expected_id = expected_generated_id(&message);

        let prepared = sink
            .prepare_document(&topic_metadata(), &messages_metadata(), message)
            .expect("prepare document");

        assert_eq!(prepared.id, expected_id);
        assert_eq!(prepared.document(), serde_json::json!({ "name": "Alice" }));
    }

    #[test]
    fn given_payload_id_with_another_document_id_field_should_keep_id_in_body() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(
                    simd_json::json!({ "_id": "mongo-1", "order_id": "A-1" }),
                )),
            )
            .expect("prepare document");

        assert_eq!(prepared.id, "A-1");
        assert_eq!(prepared.document()["_id"], "mongo-1");
        assert_eq!(prepared.document()["order_id"], "A-1");
    }

    #[test]
    fn given_metadata_field_as_document_id_field_should_fail_validation() {
        let fields = [
            "_index",
            "_routing",
            "_source",
            "_seq_no",
            "_version",
            "_primary_term",
            "_ignored",
            "_field_names",
        ];
        for field in fields {
            let mut config = base_config();
            config.document_id_field = Some(field.to_string());

            let error = sink_with_config(config)
                .validate_config()
                .expect_err(&format!("document_id_field '{field}' should be rejected"));

            assert!(
                matches!(error, Error::InvalidConfigValue(_)),
                "document_id_field '{field}' gave {error:?}"
            );
        }
    }

    #[test]
    fn given_id_or_underscore_user_field_as_document_id_field_should_pass_validation() {
        for field in ["_id", "_key"] {
            let mut config = base_config();
            config.document_id_field = Some(field.to_string());

            sink_with_config(config)
                .validate_config()
                .unwrap_or_else(|error| {
                    panic!("document_id_field '{field}' should be accepted: {error:?}")
                });
        }
    }

    #[test]
    fn given_repeated_missing_document_id_field_should_warn_only_once() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);
        let warnings = Arc::new(AtomicUsize::new(0));
        let _subscriber = tracing::subscriber::set_default(
            Registry::default().with(Warnings(Arc::clone(&warnings))),
        );

        for name in ["Alice", "Bob", "Carol"] {
            let _: PreparedDocument = sink
                .prepare_document(
                    &topic_metadata(),
                    &messages_metadata(),
                    message(Payload::Json(simd_json::json!({ "name": name }))),
                )
                .expect("prepare document");
        }

        assert_eq!(warnings.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn given_repeated_invalid_records_should_warn_only_once() {
        let sink = sink_with_config(base_config());
        let warnings = Arc::new(AtomicUsize::new(0));
        let _subscriber = tracing::subscriber::set_default(
            Registry::default().with(Warnings(Arc::clone(&warnings))),
        );

        for _ in 0..3 {
            sink.log_invalid_record(&Error::InvalidRecordValue(
                "unsupported payload".to_string(),
            ));
        }

        assert_eq!(warnings.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn given_oversized_document_id_field_should_return_invalid_record() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);
        let oversized = "x".repeat(MAX_DOCUMENT_ID_BYTES + 1);

        let error = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(simd_json::json!({ "order_id": oversized }))),
            )
            .expect_err("oversized document ID should be rejected");

        assert!(matches!(error, Error::InvalidRecordValue(_)));
    }

    #[test]
    fn given_document_id_field_at_the_byte_limit_should_be_accepted() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);
        let longest = "x".repeat(MAX_DOCUMENT_ID_BYTES);

        let prepared = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(simd_json::json!({ "order_id": longest }))),
            )
            .expect("a 512-byte document ID is within OpenSearch's limit");

        assert_eq!(prepared.id, longest);
    }

    #[test]
    fn given_whitespace_only_document_id_field_should_return_invalid_record() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        let error = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(simd_json::json!({ "order_id": "   " }))),
            )
            .expect_err("whitespace-only document ID should be rejected");

        assert!(matches!(error, Error::InvalidRecordValue(_)));
    }

    #[test]
    fn given_object_document_id_field_should_return_invalid_record() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());
        let sink = sink_with_config(config);

        let error = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(
                    simd_json::json!({ "order_id": { "nested": true } }),
                )),
            )
            .expect_err("non-scalar document ID should be rejected");

        assert!(matches!(error, Error::InvalidRecordValue(_)));
    }

    // Bulk `index` upserts on a repeated `_id`, so a stable ID across replays
    // of the same offset is what makes redelivery idempotent.
    #[test]
    fn given_replayed_message_at_same_offset_should_prepare_same_document_id() {
        let sink = sink_with_config(base_config());

        let first = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(simd_json::json!({ "name": "Alice" }))),
            )
            .expect("prepare document");
        let second = sink
            .prepare_document(
                &topic_metadata(),
                &messages_metadata(),
                message(Payload::Json(simd_json::json!({ "name": "Alice" }))),
            )
            .expect("prepare document");

        assert_eq!(first.id, second.id);
        assert!(first.id.starts_with(GENERATED_ID_PREFIX));
    }

    #[test]
    fn given_generated_id_should_be_prefixed_url_safe_and_within_limit() {
        let first = expected_generated_id(&message(Payload::Text("x".to_string())));

        assert!(first.starts_with(GENERATED_ID_PREFIX));
        assert!(
            first
                .chars()
                .all(|character| character.is_ascii_alphanumeric()
                    || character == '-'
                    || character == '_')
        );
        assert!(first.len() <= MAX_DOCUMENT_ID_BYTES);
    }

    #[test]
    fn given_separator_shuffled_names_should_not_collide() {
        let first = TopicMetadata {
            stream: "orders.stream".to_string(),
            topic: "created/topic".to_string(),
        };
        let second = TopicMetadata {
            stream: "orders/stream".to_string(),
            topic: "created.topic".to_string(),
        };

        let first_id = generated_document_id(&first, &messages_metadata(), 11, 42);
        let second_id = generated_document_id(&second, &messages_metadata(), 11, 42);

        assert_ne!(first_id, second_id);
    }

    // Zero is the ID of a message whose producer set none, and the largest
    // one has the most digits. Like the fixed message above, these pin the
    // hash input, here for how the message ID is written into it.
    #[test]
    fn given_smallest_and_largest_message_ids_should_generate_stable_document_ids() {
        for (message_id, expected) in [
            (
                0,
                "iggy_1a835c499f7ff7c977499c031db848b8d1a1e312c97c7aeed39817040ab5c9ba",
            ),
            (
                u128::MAX,
                "iggy_3ae9fbbffe64b9bd2d5f00c1c2660d29d55f79cf236230ba2c431ac402bbae60",
            ),
        ] {
            let id = generated_document_id(&topic_metadata(), &messages_metadata(), 11, message_id);

            assert_eq!(id, expected, "message ID {message_id}");
        }
    }

    #[test]
    fn given_max_length_stream_and_topic_names_should_generate_id_within_byte_limit() {
        // iggy_common::MAX_NAME_LENGTH is 255, and two such names encoded
        // verbatim would exceed MAX_DOCUMENT_ID_BYTES. Hashing keeps the ID a
        // constant length regardless of input length.
        let topic_metadata = TopicMetadata {
            stream: "s".repeat(255),
            topic: "t".repeat(255),
        };

        let id = generated_document_id(&topic_metadata, &messages_metadata(), u64::MAX, u128::MAX);

        assert!(id.len() <= MAX_DOCUMENT_ID_BYTES);
        assert!(id.starts_with(GENERATED_ID_PREFIX));
    }

    // The bulk-response fixtures below are verbatim captures from OpenSearch
    // 3.8.0; the shapes are measured, not assumed.

    impl BulkAttempt {
        /// The outcome of a chunk with this attempt as its only response,
        /// where each offset is its position.
        fn into_outcome_at_offsets(self) -> BulkOutcome {
            let count = self.indexed + self.permanent.len() + self.retryable.len();
            let documents: Vec<PreparedDocument> = (0..count as u64)
                .map(|offset| prepared_document(&offset.to_string(), offset, &json!({})))
                .collect();
            let mut delivery = ChunkDelivery::new(&documents);
            delivery.record(self);
            delivery.into_outcome()
        }
    }

    // Adapts existing `json!` fixtures to the typed `BulkResponseBody`.
    fn parsed(response: &Value, expected: usize) -> Result<BulkAttempt, BulkResponseError> {
        let body: BulkResponseBody =
            serde_json::from_value(response.clone()).expect("test fixture should deserialize");
        parse_bulk_response(&body, expected)
    }

    #[test]
    fn given_clean_bulk_response_should_count_every_document_as_indexed() {
        let response = json!({
            "took": 4,
            "errors": false,
            "items": [
                { "index": { "_index": "iggy_probe", "_id": "iggy_abc", "_version": 1, "result": "created", "status": 201 } },
                { "index": { "_index": "iggy_probe", "_id": "iggy_def", "_version": 1, "result": "created", "status": 201 } }
            ]
        });

        let attempt = parsed(&response, 2).expect("well-formed response");

        assert_eq!(
            attempt,
            BulkAttempt {
                indexed: 2,
                permanent: Vec::new(),
                first_permanent_failure: None,
                retryable: Vec::new(),
                first_retryable_failure: None,
            }
        );
        assert!(
            attempt
                .into_outcome_at_offsets()
                .error("iggy_probe")
                .is_none()
        );
    }

    // A replay overwrites with `result: "updated"` and status 200, which the
    // item scan counts as indexed just like a fresh `created` insert.
    #[test]
    fn given_replayed_bulk_response_should_count_updates_as_indexed() {
        let response = json!({
            "took": 3,
            "errors": false,
            "items": [
                { "index": { "_id": "iggy_abc", "_version": 2, "result": "updated", "status": 200 } },
                { "index": { "_id": "iggy_def", "_version": 1, "result": "created", "status": 201 } }
            ]
        });

        assert_eq!(
            parsed(&response, 2).expect("well-formed response").indexed,
            2
        );
    }

    #[test]
    fn given_errors_true_bulk_response_with_only_successful_items_should_be_rejected_as_unparsable()
    {
        let response = json!({
            "took": 3,
            "errors": true,
            "items": [
                { "index": { "_id": "iggy_abc", "result": "created", "status": 201 } },
                { "index": { "_id": "iggy_def", "result": "created", "status": 201 } }
            ]
        });

        assert!(matches!(
            parsed(&response, 2),
            Err(BulkResponseError::ContradictoryErrorsFlag)
        ));
    }

    #[test]
    fn given_missing_errors_flag_with_only_successful_items_should_count_every_document_as_indexed()
    {
        let response = json!({
            "took": 3,
            "items": [
                { "index": { "_id": "iggy_abc", "result": "created", "status": 201 } },
                { "index": { "_id": "iggy_def", "result": "created", "status": 201 } }
            ]
        });

        assert_eq!(
            parsed(&response, 2)
                .expect("a missing flag defers to the items")
                .indexed,
            2
        );
    }

    // The second item is what OpenSearch 3.8 answered for a document that a
    // `drop` processor discarded.
    #[test]
    fn given_noop_bulk_item_without_error_should_fail_permanently() {
        let response = json!({
            "took": 3,
            "errors": false,
            "items": [
                { "index": { "_id": "kept", "_version": 1, "result": "created", "status": 201 } },
                { "index": {
                    "_index": "orders",
                    "_id": "dropped",
                    "_version": -3,
                    "result": "noop",
                    "_shards": { "total": 0, "successful": 0, "failed": 0 },
                    "status": 200
                } }
            ]
        });

        let attempt = parsed(&response, 2).expect("well-formed response");

        assert_eq!(attempt.indexed, 1);
        assert_eq!(attempt.permanent, [1]);
        assert_eq!(attempt.retryable, [] as [usize; 0]);
        let error = attempt
            .into_outcome_at_offsets()
            .error("iggy_probe")
            .expect("a dropped document should produce an error");
        assert!(
            matches!(&error, Error::PermanentHttpError(reason) if reason.contains("result noop")),
            "{error:?}"
        );
    }

    #[test]
    fn given_bulk_items_created_or_updated_should_count_as_indexed() {
        let response = json!({
            "errors": false,
            "items": [
                { "index": { "_id": "created", "_version": 1, "result": "created", "status": 201 } },
                { "index": { "_id": "updated", "_version": 2, "result": "updated", "status": 200 } }
            ]
        });

        let attempt = parsed(&response, 2).expect("well-formed response");

        assert_eq!(attempt.indexed, 2);
        assert_eq!(attempt.permanent, [] as [usize; 0]);
    }

    #[test]
    fn given_successful_bulk_item_without_a_known_result_should_be_rejected_as_unparsable() {
        for item in [
            json!({ "index": { "_id": "absent", "status": 201 } }),
            json!({ "index": { "_id": "null", "result": null, "status": 201 } }),
            json!({ "index": { "_id": "unknown", "result": "something_else", "status": 200 } }),
            json!({ "index": { "_id": "case", "result": "Created", "status": 201 } }),
            json!({ "index": { "_id": "number", "result": 7, "status": 201 } }),
            json!({ "index": { "_id": "object", "result": { "noop": true }, "status": 201 } }),
        ] {
            let response = json!({
                "errors": false,
                "items": [
                    { "index": { "_id": "kept", "result": "created", "status": 201 } },
                    item
                ]
            });

            assert!(
                matches!(
                    parsed(&response, 2),
                    Err(BulkResponseError::UnknownResult { position: 1 })
                ),
                "{response}"
            );
        }
    }

    // The failed item makes `errors: true` honest, and the item beside it
    // still cannot be counted without its `result`.
    #[test]
    fn given_failed_item_beside_a_successful_one_without_a_result_should_be_rejected_as_unparsable()
    {
        let response = json!({
            "errors": true,
            "items": [
                { "index": { "_id": "rejected", "status": 400, "error": { "reason": "mapping" } } },
                { "index": { "_id": "unknown", "status": 201 } }
            ]
        });

        let error = parsed(&response, 2).expect_err("the second item's outcome is unknown");

        assert!(
            matches!(error, BulkResponseError::UnknownResult { position: 1 }),
            "{error:?}"
        );
        assert!(error.to_string().contains("`result`"), "{error}");
    }

    // A failed item has no `result`, and its status and error decide it.
    #[test]
    fn given_failed_bulk_item_without_a_result_should_classify_it_by_status() {
        let response = json!({
            "errors": true,
            "items": [
                { "index": { "_id": "kept", "result": "created", "status": 201 } },
                { "index": { "_id": "rejected", "status": 400, "error": { "reason": "mapping" } } },
                { "index": { "_id": "busy", "status": 429, "error": { "reason": "queue full" } } }
            ]
        });

        let attempt = parsed(&response, 3).expect("well-formed response");

        assert_eq!(attempt.indexed, 1);
        assert_eq!(attempt.permanent, [1]);
        assert_eq!(attempt.retryable, [2]);
    }

    #[test]
    fn given_noop_bulk_item_next_to_a_429_should_stay_permanent_and_not_be_retried() {
        let response = json!({
            "errors": true,
            "items": [
                { "index": { "_id": "dropped", "result": "noop", "status": 200 } },
                { "index": { "_id": "busy", "status": 429, "error": { "reason": "rejected execution" } } },
                { "index": { "_id": "kept", "result": "created", "status": 201 } }
            ]
        });

        let attempt = parsed(&response, 3).expect("well-formed response");

        assert_eq!(attempt.indexed, 1);
        assert_eq!(attempt.permanent, [0]);
        assert_eq!(attempt.retryable, [1]);
    }

    #[test]
    fn given_errors_true_bulk_response_with_a_noop_but_no_failed_item_should_be_rejected_as_unparsable()
     {
        let response = json!({
            "errors": true,
            "items": [
                { "index": { "_id": "dropped", "result": "noop", "status": 200 } },
                { "index": { "_id": "kept", "result": "created", "status": 201 } }
            ]
        });

        assert!(matches!(
            parsed(&response, 2),
            Err(BulkResponseError::ContradictoryErrorsFlag)
        ));
    }

    // The sink parses the response from bytes, where an escaped string cannot
    // be borrowed.
    #[test]
    fn given_escaped_noop_result_in_response_bytes_should_fail_permanently() {
        let body: BulkResponseBody = serde_json::from_slice(
            br#"{"errors":false,"items":[{"index":{"result":"no\u006fp","status":200}}]}"#,
        )
        .expect("parse response bytes");

        let attempt = parse_bulk_response(&body, 1).expect("well-formed response");

        assert_eq!(attempt.indexed, 0);
        assert_eq!(attempt.permanent, [0]);
    }

    #[test]
    fn given_mixed_bulk_response_should_account_per_item() {
        let response = json!({
            "took": 6,
            "errors": true,
            "items": [
                { "index": {
                    "_id": "iggy_bad",
                    "status": 400,
                    "error": {
                        "type": "mapper_parsing_exception",
                        "reason": "failed to parse field [count] of type [integer] in document with id 'iggy_bad'. Preview of field's value: 'not-an-integer'"
                    }
                } },
                { "index": { "_id": "iggy_ok", "_version": 1, "result": "created", "status": 201 } }
            ]
        });

        let attempt = parsed(&response, 2).expect("well-formed response");

        assert_eq!(attempt.indexed, 1);
        assert_eq!(attempt.permanent.len(), 1);
        assert_eq!(attempt.retryable, [] as [usize; 0]);
        assert!(
            attempt
                .first_permanent_failure
                .as_deref()
                .is_some_and(|failure| failure.contains("mapper_parsing_exception")
                    || failure.contains("failed to parse field"))
        );
    }

    #[test]
    fn given_mapper_parsing_failure_should_map_to_permanent_error() {
        let response = json!({
            "errors": true,
            "items": [
                { "index": { "status": 400, "error": { "type": "mapper_parsing_exception", "reason": "bad field" } } }
            ]
        });

        let error = parsed(&response, 1)
            .expect("well-formed response")
            .into_outcome_at_offsets()
            .error("iggy_probe")
            .expect("failed items should produce an error");

        assert!(matches!(error, Error::PermanentHttpError(_)));
    }

    #[test]
    fn given_rejected_execution_should_map_to_transient_error() {
        let response = json!({
            "errors": true,
            "items": [
                { "index": { "status": 429, "error": { "type": "es_rejected_execution_exception", "reason": "queue full" } } }
            ]
        });

        let error = parsed(&response, 1)
            .expect("well-formed response")
            .into_outcome_at_offsets()
            .error("iggy_probe")
            .expect("failed items should produce an error");

        assert!(matches!(error, Error::HttpRequestFailed(_)));
    }

    #[test]
    fn given_any_transient_item_failure_should_prefer_retryable_error() {
        let response = json!({
            "errors": true,
            "items": [
                { "index": { "status": 400, "error": { "type": "mapper_parsing_exception", "reason": "bad field" } } },
                { "index": { "status": 503, "error": { "type": "unavailable_shards_exception", "reason": "primary shard unavailable" } } }
            ]
        });

        let outcome = parsed(&response, 2)
            .expect("well-formed response")
            .into_outcome_at_offsets();

        assert_eq!(outcome.failed_offsets.len(), 2);
        assert!(outcome.transient);
        assert!(
            outcome
                .first_failure
                .as_deref()
                .is_some_and(|failure| failure.contains("primary shard unavailable")),
            "a transient outcome should give a transient reason: {:?}",
            outcome.first_failure
        );
        assert!(matches!(
            outcome.error("iggy_probe"),
            Some(Error::HttpRequestFailed(_))
        ));
    }

    /// A copy of `id`, told apart by its offset.
    fn copy_at(id: &str, offset: u64) -> PreparedDocument {
        prepared_document(id, offset, &json!({ "id": id, "version": offset }))
    }

    /// An attempt on `sent` documents that rejected the given positions.
    fn attempt_rejecting(sent: usize, permanent: &[usize], retryable: &[usize]) -> BulkAttempt {
        BulkAttempt {
            indexed: sent - permanent.len() - retryable.len(),
            permanent: permanent.to_vec(),
            first_permanent_failure: (!permanent.is_empty())
                .then(|| "mapping conflict".to_string()),
            retryable: retryable.to_vec(),
            first_retryable_failure: (!retryable.is_empty()).then(|| "queue full".to_string()),
        }
    }

    fn pending_offsets(delivery: &ChunkDelivery<'_>) -> Vec<u64> {
        delivery
            .pending_documents()
            .iter()
            .map(|document| document.offset)
            .collect()
    }

    #[test]
    fn given_rejected_copy_should_retry_it_with_the_later_indexed_copies_of_its_id() {
        let documents = [
            copy_at("a", 1),
            copy_at("k", 2),
            copy_at("b", 3),
            copy_at("k", 4),
            copy_at("k", 5),
            copy_at("k", 6),
            copy_at("c", 7),
        ];
        let mut delivery = ChunkDelivery::new(&documents);

        // Offset 2 is rejected for now, offset 5 for good.
        delivery.record(attempt_rejecting(7, &[4], &[1]));
        let changed = delivery.retry();

        assert!(changed);
        assert_eq!(pending_offsets(&delivery), [2, 4, 6]);
    }

    #[test]
    fn given_rejected_newer_copy_should_retry_it_without_the_older_indexed_copy() {
        let documents = [copy_at("k", 1), copy_at("k", 2)];
        let mut delivery = ChunkDelivery::new(&documents);

        delivery.record(attempt_rejecting(2, &[], &[1]));
        let changed = delivery.retry();

        assert!(changed);
        assert_eq!(pending_offsets(&delivery), [2]);
    }

    #[test]
    fn given_every_copy_rejected_should_retry_them_all_unchanged() {
        let documents = [copy_at("k", 1), copy_at("k", 2)];
        let mut delivery = ChunkDelivery::new(&documents);

        delivery.record(attempt_rejecting(2, &[], &[0, 1]));
        let changed = delivery.retry();

        assert!(!changed);
        assert_eq!(pending_offsets(&delivery), [1, 2]);
    }

    #[test]
    fn given_rejected_documents_with_distinct_ids_should_retry_only_those() {
        let documents = [copy_at("a", 1), copy_at("b", 2), copy_at("c", 3)];
        let mut delivery = ChunkDelivery::new(&documents);

        delivery.record(attempt_rejecting(3, &[], &[1]));
        let changed = delivery.retry();

        assert!(changed);
        assert_eq!(pending_offsets(&delivery), [2]);
    }

    // Indexed, then rejected on the retry: failed, not also indexed.
    #[test]
    fn given_copy_indexed_and_then_rejected_on_a_retry_should_count_once_as_failed() {
        let documents = [
            copy_at("a", 1),
            copy_at("k", 2),
            copy_at("k", 4),
            copy_at("b", 5),
        ];
        let mut delivery = ChunkDelivery::new(&documents);

        delivery.record(attempt_rejecting(4, &[], &[1]));
        assert!(delivery.retry());
        delivery.record(attempt_rejecting(2, &[], &[1]));
        let outcome = delivery.into_outcome();

        assert_eq!(
            outcome,
            BulkOutcome {
                indexed: 3,
                failed_offsets: vec![4],
                transient: true,
                first_failure: Some("queue full".to_string()),
            }
        );
    }

    #[test]
    fn given_request_failing_on_a_retry_should_fail_only_the_documents_it_sent() {
        let documents = [copy_at("a", 1), copy_at("k", 2), copy_at("k", 3)];
        let mut delivery = ChunkDelivery::new(&documents);

        delivery.record(attempt_rejecting(3, &[], &[1]));
        assert!(delivery.retry());
        delivery.fail_pending(DocumentState::Transient, "timed out".to_string());
        let outcome = delivery.into_outcome();

        assert_eq!(
            outcome,
            BulkOutcome {
                indexed: 1,
                failed_offsets: vec![2, 3],
                transient: true,
                first_failure: Some("timed out".to_string()),
            }
        );
    }

    #[test]
    fn given_permanent_failures_in_two_attempts_should_keep_the_first_reason() {
        let documents = [copy_at("a", 1), copy_at("b", 2), copy_at("c", 3)];
        let mut delivery = ChunkDelivery::new(&documents);

        delivery.record(attempt_rejecting(3, &[0], &[1, 2]));
        assert!(delivery.retry());
        delivery.fail_pending(DocumentState::Permanent, "forbidden".to_string());
        let outcome = delivery.into_outcome();

        assert_eq!(
            outcome,
            BulkOutcome {
                indexed: 0,
                failed_offsets: vec![1, 2, 3],
                transient: false,
                first_failure: Some("mapping conflict".to_string()),
            }
        );
    }

    #[test]
    fn given_documents_with_no_recorded_result_should_count_as_failed_for_now() {
        let documents = [copy_at("a", 1), copy_at("b", 2)];

        let outcome = ChunkDelivery::new(&documents).into_outcome();

        assert_eq!(
            outcome,
            BulkOutcome {
                indexed: 0,
                failed_offsets: vec![1, 2],
                transient: true,
                first_failure: Some("no result was recorded".to_string()),
            }
        );
        assert!(matches!(
            outcome.error("iggy_probe"),
            Some(Error::HttpRequestFailed(_))
        ));
    }

    #[test]
    fn given_permanent_and_transient_failures_should_report_the_transient_reason() {
        let documents = [copy_at("a", 1), copy_at("b", 2)];
        let mut delivery = ChunkDelivery::new(&documents);

        delivery.record(attempt_rejecting(2, &[0], &[1]));
        let outcome = delivery.into_outcome();

        assert!(outcome.transient);
        assert_eq!(outcome.first_failure.as_deref(), Some("queue full"));
        assert_eq!(outcome.failed_offsets, [1, 2]);
    }

    #[test]
    fn given_bulk_response_without_items_should_be_rejected_as_unparsable() {
        // Fails at deserialization, one layer before parse_bulk_response.
        assert!(serde_json::from_value::<BulkResponseBody>(json!({})).is_err());
    }

    #[test]
    fn given_bulk_response_with_short_items_array_should_be_rejected_as_unparsable() {
        let response = json!({
            "errors": false,
            "items": [
                { "index": { "_id": "a", "status": 201, "result": "created" } }
            ]
        });

        assert!(matches!(
            parsed(&response, 2),
            Err(BulkResponseError::ItemCountMismatch {
                expected: 2,
                actual: 1
            })
        ));
    }

    #[test]
    fn given_bulk_response_with_malformed_item_should_be_rejected_as_unparsable() {
        let response = json!({
            "errors": true,
            "items": [
                { "index": { "_id": "a", "status": 201, "result": "created" } },
                {}
            ]
        });

        assert!(matches!(
            parsed(&response, 2),
            Err(BulkResponseError::MalformedItem { position: 1 })
        ));
    }

    #[test]
    fn given_bulk_response_with_item_missing_status_should_be_rejected_as_unparsable() {
        let items_without_status = [
            json!({ "index": { "_id": "b", "error": { "reason": "bad field" } } }),
            json!({ "index": { "_id": "b" } }),
        ];
        for errors in [json!(true), Value::Null] {
            for item in &items_without_status {
                let response = json!({
                    "errors": errors,
                    "items": [
                        { "index": { "_id": "a", "status": 201, "result": "created" } },
                        item
                    ]
                });

                assert!(
                    matches!(
                        parsed(&response, 2),
                        Err(BulkResponseError::MalformedItem { position: 1 })
                    ),
                    "errors: {errors}, item: {item}"
                );
            }
        }
    }

    #[test]
    fn given_bulk_response_with_item_invalid_status_should_be_rejected_as_unparsable() {
        // 0, 99 and 1000 are not status codes at all. The rest are, but of a
        // class OpenSearch never reports per item, and 100 and 999 bound the
        // codes `StatusCode` accepts.
        for status in [0, 99, 100, 199, 300, 399, 600, 999, 1000] {
            let response = json!({
                "errors": true,
                "items": [{ "index": { "_id": "a", "status": status } }]
            });

            assert!(
                matches!(
                    parsed(&response, 1),
                    Err(BulkResponseError::MalformedItem { position: 0 })
                ),
                "status: {status}"
            );
        }
    }

    #[test]
    fn given_bulk_item_status_at_the_client_error_bounds_should_fail_permanently() {
        for status in [400, 499] {
            let response = json!({
                "errors": true,
                "items": [{ "index": { "_id": "a", "status": status } }]
            });

            let attempt = parsed(&response, 1).expect("well-formed response");

            assert_eq!(attempt.permanent, [0], "status: {status}");
            assert!(attempt.retryable.is_empty(), "status: {status}");
            // The bare code, not `StatusCode`'s `Display`, which reads "400 Bad Request".
            assert_eq!(
                attempt.first_permanent_failure.as_deref(),
                Some(format!("status {status}: unknown error").as_str())
            );
        }
    }

    #[test]
    fn given_bulk_item_status_at_the_success_bounds_should_count_as_indexed() {
        for status in [200, 299] {
            let response = json!({
                "errors": false,
                "items": [{ "index": { "_id": "a", "status": status, "result": "updated" } }]
            });

            let attempt = parsed(&response, 1).expect("well-formed response");

            assert_eq!(attempt.indexed, 1, "status: {status}");
            assert!(attempt.permanent.is_empty(), "status: {status}");
            assert!(attempt.retryable.is_empty(), "status: {status}");
        }
    }

    #[test]
    fn given_bulk_item_status_at_the_server_error_bounds_should_be_retryable() {
        for status in [500, 599] {
            let response = json!({
                "errors": true,
                "items": [{ "index": { "_id": "a", "status": status } }]
            });

            let attempt = parsed(&response, 1).expect("well-formed response");

            assert_eq!(attempt.retryable, [0], "status: {status}");
            assert!(attempt.permanent.is_empty(), "status: {status}");
            assert_eq!(attempt.indexed, 0, "status: {status}");
        }
    }

    #[test]
    fn given_clean_flag_bulk_response_with_malformed_item_should_be_rejected_as_unparsable() {
        let response = json!({
            "errors": false,
            "items": [{}]
        });

        assert!(matches!(
            parsed(&response, 1),
            Err(BulkResponseError::MalformedItem { position: 0 })
        ));
    }

    #[test]
    fn given_clean_flag_bulk_response_with_item_error_should_be_rejected_as_unparsable() {
        let response = json!({
            "errors": false,
            "items": [
                { "index": { "_id": "a", "status": 201, "error": { "reason": "conflict" } } }
            ]
        });

        assert!(matches!(
            parsed(&response, 1),
            Err(BulkResponseError::MalformedItem { position: 0 })
        ));
    }

    // A 500 would be retryable under `errors: true`, so this also catches the
    // trust check moving below the retryable branch.
    #[test]
    fn given_clean_flag_bulk_response_with_later_failed_item_should_report_its_position() {
        let response = json!({
            "errors": false,
            "items": [
                { "index": { "_id": "a", "status": 201, "result": "created" } },
                { "index": { "_id": "b", "status": 500 } }
            ]
        });

        assert!(matches!(
            parsed(&response, 2),
            Err(BulkResponseError::MalformedItem { position: 1 })
        ));
    }

    #[test]
    fn given_errors_true_bulk_response_with_item_error_despite_2xx_status_should_be_retryable() {
        let response = json!({
            "errors": true,
            "items": [
                { "index": { "_id": "a", "status": 201, "error": { "reason": "conflict" } } }
            ]
        });

        let attempt = parsed(&response, 1).expect("well-formed response");

        assert_eq!(attempt.indexed, 0);
        assert_eq!(attempt.permanent.len(), 0);
        assert_eq!(attempt.retryable, vec![0]);
    }

    #[test]
    fn given_transient_item_failures_should_report_their_positions_for_retry() {
        let response = json!({
            "errors": true,
            "items": [
                { "index": { "_id": "a", "_version": 1, "result": "created", "status": 201 } },
                { "index": { "_id": "b", "status": 429, "error": { "type": "es_rejected_execution_exception", "reason": "queue full" } } },
                { "index": { "_id": "c", "status": 400, "error": { "type": "mapper_parsing_exception", "reason": "bad field" } } },
                { "index": { "_id": "d", "status": 503, "error": { "type": "unavailable_shards_exception", "reason": "primary shard unavailable" } } }
            ]
        });

        let attempt = parsed(&response, 4).expect("well-formed response");

        assert_eq!(attempt.indexed, 1);
        assert_eq!(attempt.permanent.len(), 1);
        assert_eq!(attempt.retryable, vec![1, 3]);
    }

    // `index_chunk` resends the previous body when every document is
    // retryable, which holds only if this lists each position once, in order.
    #[test]
    fn given_every_item_rejected_transiently_should_report_every_position_in_order() {
        let rejected = json!({ "index": { "status": 429, "error": { "type": "es_rejected_execution_exception", "reason": "queue full" } } });
        let response = json!({
            "errors": true,
            "items": [rejected, rejected, rejected]
        });

        let attempt = parsed(&response, 3).expect("well-formed response");

        assert_eq!(attempt.indexed, 0);
        assert_eq!(attempt.permanent, [] as [usize; 0]);
        assert_eq!(attempt.retryable, vec![0, 1, 2]);
    }

    #[test]
    fn given_only_permanent_item_failures_should_have_nothing_to_retry() {
        let response = json!({
            "errors": true,
            "items": [
                { "index": { "status": 400, "error": { "type": "mapper_parsing_exception", "reason": "bad field" } } }
            ]
        });

        assert_eq!(
            parsed(&response, 1)
                .expect("well-formed response")
                .retryable,
            [] as [usize; 0]
        );
    }

    fn prepared(id: &str) -> PreparedDocument {
        prepared_document(id, 0, &json!({ "id": id }))
    }

    fn created_item() -> Value {
        json!({ "index": { "status": 201, "result": "created" } })
    }

    fn updated_item() -> Value {
        json!({ "index": { "status": 200, "result": "updated" } })
    }

    fn busy_item() -> Value {
        json!({ "index": { "status": 429, "error": { "reason": "queue full" } } })
    }

    fn unmappable_item() -> Value {
        json!({
            "index": {
                "status": 400,
                "error": {
                    "type": "mapper_parsing_exception",
                    "reason": "failed to parse field [version]"
                }
            }
        })
    }

    /// A response of `items`, where each written one gets the next `_seq_no`,
    /// as a shard gives it.
    fn bulk_response(items: &[Value]) -> ResponseTemplate {
        let errors = items.iter().any(|item| item["index"]["error"].is_object());
        let items: Vec<Value> = items
            .iter()
            .zip(0u64..)
            .map(|(item, seq_no)| {
                let mut item = item.clone();
                if item["index"]["error"].is_null() {
                    item["index"]["_seq_no"] = json!(seq_no);
                }
                item
            })
            .collect();
        ResponseTemplate::new(200).set_body_json(json!({ "errors": errors, "items": items }))
    }

    fn items_of(items: &Value) -> BulkResponseBody {
        serde_json::from_value(json!({ "errors": false, "items": items }))
            .expect("bulk response fixture")
    }

    fn written(seq_no: impl Into<Value>) -> Value {
        json!({ "index": { "status": 200, "result": "updated", "_seq_no": seq_no.into() } })
    }

    #[test]
    fn given_copies_written_in_the_order_sent_should_pass_the_order_check() {
        let documents = [
            copy_at("k", 1),
            copy_at("a", 2),
            copy_at("k", 3),
            copy_at("k", 4),
        ];
        let sent: Vec<&PreparedDocument> = documents.iter().collect();
        let response = items_of(&json!([
            written(7),
            // Another shard, so its number says nothing about `k`.
            written(900),
            unmappable_item(),
            written(9),
        ]));

        assert!(check_copy_order(&response, &sent).is_ok());
    }

    #[test]
    fn given_copy_without_a_later_sequence_number_should_fail_the_order_check() {
        let documents = [copy_at("k", 1), copy_at("a", 2), copy_at("k", 3)];
        let sent: Vec<&PreparedDocument> = documents.iter().collect();

        for (first, second) in [(9, 7), (7, 7)] {
            let response = items_of(&json!([written(first), written(900), written(second)]));

            let result = check_copy_order(&response, &sent);

            assert!(
                matches!(
                    result,
                    Err(BulkResponseError::CopyOutOfOrder { position: 2 })
                ),
                "{first} then {second} gave {result:?}"
            );
        }
    }

    #[test]
    fn given_repeated_copy_without_a_sequence_number_should_leave_the_order_unknown() {
        let documents = [copy_at("k", 1), copy_at("k", 2)];
        let sent: Vec<&PreparedDocument> = documents.iter().collect();

        for (first, second) in [(json!(7), Value::Null), (Value::Null, json!(7))] {
            let response = items_of(&json!([written(first.clone()), written(second.clone())]));

            let result = check_copy_order(&response, &sent);

            assert!(
                matches!(
                    result,
                    Err(BulkResponseError::CopyOrderUnknown { position: 1 })
                ),
                "{first} then {second} gave {result:?}"
            );
        }
    }

    // An ingest pipeline can send copies of one `_id` to different indices,
    // whose shards number their writes apart.
    #[test]
    fn given_copies_written_to_different_indices_should_not_be_compared() {
        let documents = [copy_at("k", 1), copy_at("k", 2), copy_at("k", 3)];
        let sent: Vec<&PreparedDocument> = documents.iter().collect();
        let written_to = |index: &str, seq_no: i64| json!({ "index": { "_index": index, "status": 201, "result": "created", "_seq_no": seq_no } });

        let apart = items_of(&json!([
            written_to("logs-11", 40),
            written_to("logs-12", 3)
        ]));
        let together = items_of(&json!([
            written_to("logs-11", 40),
            written_to("logs-12", 3),
            written_to("logs-11", 39)
        ]));

        assert!(check_copy_order(&apart, &sent).is_ok());
        assert!(matches!(
            check_copy_order(&together, &sent),
            Err(BulkResponseError::CopyOutOfOrder { position: 2 })
        ));
    }

    #[test]
    fn given_distinct_ids_without_sequence_numbers_should_pass_the_order_check() {
        let documents = [copy_at("a", 1), copy_at("b", 2)];
        let sent: Vec<&PreparedDocument> = documents.iter().collect();
        let response = items_of(&json!([created_item(), created_item()]));

        assert!(check_copy_order(&response, &sent).is_ok());
    }

    #[tokio::test]
    async fn given_copies_always_reported_out_of_order_should_fail_once_retries_run_out() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 2);
        let client = mock_client(&sink);
        let documents = vec![copy_at("k", 1), copy_at("k", 2)];

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [written(8), written(7)]
            })))
            .expect(3)
            .mount(&server)
            .await;

        let partial = sink
            .index_documents(&client, documents)
            .await
            .expect_err("the order was never confirmed");

        assert_eq!(partial.indexed, 0);
        assert_eq!(partial.failed_offsets, [1, 2]);
        assert!(
            matches!(&partial.error, Error::HttpRequestFailed(reason) if reason.contains("`_seq_no`")),
            "{:?}",
            partial.error
        );
    }

    // Sending it again would not bring the number, so the call fails for good
    // after one request.
    #[tokio::test]
    async fn given_repeated_copies_without_sequence_numbers_should_fail_for_good() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 3);
        let client = mock_client(&sink);
        let documents = vec![copy_at("k", 1), copy_at("k", 2)];

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [created_item(), updated_item()]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let partial = sink
            .index_documents(&client, documents)
            .await
            .expect_err("the order cannot be checked");

        assert_eq!(partial.failed_offsets, [1, 2]);
        assert!(
            matches!(&partial.error, Error::PermanentHttpError(reason) if reason.contains("cannot be checked")),
            "{:?}",
            partial.error
        );
    }

    // The newer copy is written, sent again behind the busy older one, and
    // then rejected for good, which leaves the older content in the index.
    #[tokio::test]
    async fn given_copy_sent_again_and_then_rejected_for_good_should_fail_its_offset() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 3);
        let client = mock_client(&sink);
        let documents = vec![copy_at("k", 1), copy_at("k", 2)];

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(bulk_response(&[busy_item(), created_item()]))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(bulk_response(&[created_item(), unmappable_item()]))
            .expect(1)
            .mount(&server)
            .await;

        let partial = sink
            .index_documents(&client, documents)
            .await
            .expect_err("the newer copy is not in the index");

        assert_eq!(partial.indexed, 1);
        assert_eq!(partial.failed_offsets, [2]);
        assert!(matches!(partial.error, Error::PermanentHttpError(_)));
    }

    // Generated IDs never repeat, so their responses are not checked.
    #[tokio::test]
    async fn given_no_document_id_field_should_not_check_the_order_of_copies() {
        let server = MockServer::start().await;
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        let sink = sink_with_config(config);
        let client = mock_client(&sink);
        let documents = vec![copy_at("k", 1), copy_at("k", 2)];

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [created_item(), updated_item()]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let indexed = sink
            .index_documents(&client, documents)
            .await
            .expect("the response is taken as it is");

        assert_eq!(indexed, 2);
    }

    #[tokio::test]
    async fn given_at_least_once_when_consume_gets_two_copies_of_an_id_should_send_both_in_order() {
        let server = MockServer::start().await;
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        config.batch_size = Some(1);
        config.document_id_field = Some("order_id".to_string());
        config.include_metadata = Some(false);
        let mut sink = sink_with_config(config);
        sink.enable_at_least_once()
            .expect("the sink supports at-least-once delivery");
        sink.client = Some(mock_client(&sink));

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(bulk_response(&[created_item()]))
            .expect(2)
            .mount(&server)
            .await;

        let messages = [(10, 1), (11, 2)]
            .into_iter()
            .map(|(offset, version)| ConsumedMessage {
                offset,
                ..message(Payload::Raw(
                    format!(r#"{{"order_id":"K","v":{version}}}"#).into_bytes(),
                ))
            })
            .collect();
        sink.consume(&topic_metadata(), messages_metadata(), messages)
            .await
            .expect("both copies should be acknowledged");

        let bodies: Vec<String> = received_bulk_bodies(&server)
            .await
            .into_iter()
            .map(|body| String::from_utf8(body).expect("bulk bodies are UTF-8"))
            .collect();
        let action = format!(r#"{{"index":{{"_index":"{TEST_INDEX}","_id":"K"}}}}"#);
        assert_eq!(
            bodies,
            [
                format!("{action}\n{{\"order_id\":\"K\",\"v\":1}}\n"),
                format!("{action}\n{{\"order_id\":\"K\",\"v\":2}}\n"),
            ]
        );
    }

    // The request is sent again, which ends on the newest copy.
    #[tokio::test]
    async fn given_copies_reported_out_of_order_should_send_the_request_again() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 1);
        let client = mock_client(&sink);
        let documents = vec![copy_at("k", 1), copy_at("k", 2)];

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [written(8), written(7)]
            })))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(bulk_response(&[updated_item(), updated_item()]))
            .expect(1)
            .mount(&server)
            .await;

        let indexed = sink
            .index_documents(&client, documents)
            .await
            .expect("the second answer is in order");

        assert_eq!(indexed, 2);
    }

    /// `_bulk` request bodies in arrival order.
    async fn received_bulk_bodies(server: &MockServer) -> Vec<Vec<u8>> {
        server
            .received_requests()
            .await
            .expect("the server records its requests")
            .into_iter()
            .map(|request| request.body)
            .collect()
    }

    #[tokio::test]
    async fn given_repeated_document_id_should_send_every_copy_in_message_order() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 0);
        let client = mock_client(&sink);
        let documents = vec![copy_at("a", 1), copy_at("b", 2), copy_at("a", 3)];
        let expected_body = build_bulk_body(&[&documents[0], &documents[1], &documents[2]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(expected_body))
            .respond_with(bulk_response(&[
                created_item(),
                created_item(),
                updated_item(),
            ]))
            .expect(1)
            .mount(&server)
            .await;

        let indexed = sink
            .index_documents(&client, documents)
            .await
            .expect("every copy should be acknowledged");

        assert_eq!(indexed, 3);
    }

    #[tokio::test]
    async fn given_rejected_newest_copy_should_count_the_earlier_copies_as_indexed() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 0);
        let client = mock_client(&sink);
        let documents = vec![copy_at("a", 1), copy_at("a", 2), copy_at("a", 3)];

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(bulk_response(&[
                created_item(),
                updated_item(),
                unmappable_item(),
            ]))
            .expect(1)
            .mount(&server)
            .await;

        let partial = sink
            .index_documents(&client, documents)
            .await
            .expect_err("a rejected newest copy should fail the batch");

        assert_eq!(partial.indexed, 2);
        assert_eq!(partial.failed_offsets, [3]);
        assert_eq!(partial.not_attempted, 0);
        assert!(matches!(partial.error, Error::PermanentHttpError(_)));
    }

    // The body proves the older copy is sent.
    #[tokio::test]
    async fn given_unmappable_older_copy_and_valid_newer_copy_should_fail_the_older_offset() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 3);
        let client = mock_client(&sink);
        let documents = vec![copy_at("a", 1), copy_at("a", 2)];
        let both = build_bulk_body(&[&documents[0], &documents[1]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(both))
            .respond_with(bulk_response(&[unmappable_item(), created_item()]))
            .expect(1)
            .mount(&server)
            .await;

        let partial = sink
            .index_documents(&client, documents)
            .await
            .expect_err("a rejected older copy should fail the batch");

        assert_eq!(partial.indexed, 1);
        assert_eq!(partial.failed_offsets, [1]);
        assert!(matches!(partial.error, Error::PermanentHttpError(_)));
    }

    // Alone, the older copy would land last and its content would stay.
    #[tokio::test]
    async fn given_busy_older_copy_and_indexed_newer_copy_should_send_both_again_in_order() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 3);
        let client = mock_client(&sink);
        let documents = vec![copy_at("k", 1), copy_at("k", 2)];
        let both = build_bulk_body(&[&documents[0], &documents[1]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(bulk_response(&[busy_item(), created_item()]))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(bulk_response(&[created_item(), updated_item()]))
            .mount(&server)
            .await;

        let indexed = sink
            .index_documents(&client, documents)
            .await
            .expect("both copies should be acknowledged after the retry");

        assert_eq!(indexed, 2);
        assert_eq!(
            received_bulk_bodies(&server).await,
            [both.to_vec(), both.to_vec()]
        );
    }

    #[tokio::test]
    async fn given_busy_newer_copy_and_indexed_older_copy_should_send_only_the_newer_again() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 3);
        let client = mock_client(&sink);
        let documents = vec![copy_at("k", 1), copy_at("k", 2)];
        let both = build_bulk_body(&[&documents[0], &documents[1]]);
        let newer = build_bulk_body(&[&documents[1]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(both.clone()))
            .respond_with(bulk_response(&[created_item(), busy_item()]))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(newer.clone()))
            .respond_with(bulk_response(&[updated_item()]))
            .expect(1)
            .mount(&server)
            .await;

        let indexed = sink
            .index_documents(&client, documents)
            .await
            .expect("both copies should be acknowledged after the retry");

        assert_eq!(indexed, 2);
        assert_eq!(
            received_bulk_bodies(&server).await,
            [both.to_vec(), newer.to_vec()]
        );
    }

    #[tokio::test]
    async fn given_busy_copy_among_other_ids_should_send_again_only_the_copies_of_its_id() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 3);
        let client = mock_client(&sink);
        let documents = vec![
            copy_at("a", 1),
            copy_at("k", 2),
            copy_at("b", 3),
            copy_at("k", 4),
        ];
        let copies_of_k = build_bulk_body(&[&documents[1], &documents[3]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(copies_of_k))
            .respond_with(bulk_response(&[created_item(), updated_item()]))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(bulk_response(&[
                created_item(),
                busy_item(),
                created_item(),
                created_item(),
            ]))
            .expect(1)
            .mount(&server)
            .await;

        let indexed = sink
            .index_documents(&client, documents)
            .await
            .expect("every document should be acknowledged after the retry");

        assert_eq!(indexed, 4);
    }

    // Indexed, then rejected when resent, with no retry left.
    #[tokio::test]
    async fn given_retries_running_out_on_a_copy_sent_again_should_fail_its_offset() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 1);
        let client = mock_client(&sink);
        let documents = vec![copy_at("k", 1), copy_at("k", 2)];
        let both = build_bulk_body(&[&documents[0], &documents[1]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(bulk_response(&[busy_item(), created_item()]))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(bulk_response(&[created_item(), busy_item()]))
            .expect(1)
            .mount(&server)
            .await;

        let partial = sink
            .index_documents(&client, documents)
            .await
            .expect_err("the newer copy is not in the index");

        assert_eq!(partial.indexed, 1);
        assert_eq!(partial.failed_offsets, [2]);
        assert_eq!(partial.not_attempted, 0);
        assert!(matches!(partial.error, Error::HttpRequestFailed(_)));
        assert_eq!(
            received_bulk_bodies(&server).await,
            [both.to_vec(), both.to_vec()]
        );
    }

    // The newer copy was resent in the failed request, so it fails too.
    #[tokio::test]
    async fn given_unavailable_cluster_on_a_retry_should_fail_the_copies_sent_again() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 1);
        let client = mock_client(&sink);
        let documents = vec![copy_at("a", 1), copy_at("k", 2), copy_at("k", 3)];
        let copies_of_k = build_bulk_body(&[&documents[1], &documents[2]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(copies_of_k))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(bulk_response(&[
                created_item(),
                busy_item(),
                created_item(),
            ]))
            .expect(1)
            .mount(&server)
            .await;

        let partial = sink
            .index_documents(&client, documents)
            .await
            .expect_err("the copies of k are not known to be in the index");

        assert_eq!(partial.indexed, 1);
        assert_eq!(partial.failed_offsets, [2, 3]);
        assert_eq!(partial.not_attempted, 0);
        assert!(matches!(partial.error, Error::HttpRequestFailed(_)));
    }

    // The cluster wrote nothing, so the indexed copy resent in the refused
    // request is over-reported as failed. Pinned as the safe side.
    #[tokio::test]
    async fn given_forbidden_retry_request_should_fail_the_indexed_copy_it_resent() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 1);
        let client = mock_client(&sink);
        let documents = vec![copy_at("a", 1), copy_at("k", 2), copy_at("k", 3)];
        let copies_of_k = build_bulk_body(&[&documents[1], &documents[2]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(copies_of_k))
            .respond_with(ResponseTemplate::new(403))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(bulk_response(&[
                created_item(),
                busy_item(),
                created_item(),
            ]))
            .expect(1)
            .mount(&server)
            .await;

        let partial = sink
            .index_documents(&client, documents)
            .await
            .expect_err("the refused request should fail the batch");

        assert_eq!(partial.indexed, 1);
        assert_eq!(partial.failed_offsets, [2, 3]);
        assert!(matches!(partial.error, Error::PermanentHttpError(_)));
    }

    // The newer copy waits for the redelivery.
    #[tokio::test]
    async fn given_at_least_once_when_an_older_copy_is_rejected_should_not_send_the_newer_copy() {
        let server = MockServer::start().await;
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        config.batch_size = Some(1);
        config.document_id_field = Some("id".to_string());
        let mut sink = sink_with_config(config);
        sink.enable_at_least_once()
            .expect("the sink supports at-least-once delivery");
        let client = mock_client(&sink);
        let documents = vec![copy_at("k", 1), copy_at("k", 2)];
        let older = build_bulk_body(&[&documents[0]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(bulk_response(&[unmappable_item()]))
            .expect(1)
            .mount(&server)
            .await;

        let partial = sink
            .index_documents(&client, documents)
            .await
            .expect_err("the rejected older copy should fail the batch");

        assert_eq!(partial.indexed, 0);
        assert_eq!(partial.failed_offsets, [1]);
        assert_eq!(partial.not_attempted, 1);
        assert_eq!(received_bulk_bodies(&server).await, [older.to_vec()]);
    }

    #[tokio::test]
    async fn given_at_least_once_when_an_id_repeats_with_one_document_per_request_should_send_each_copy_in_order()
     {
        let server = MockServer::start().await;
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        config.batch_size = Some(1);
        config.document_id_field = Some("id".to_string());
        let mut sink = sink_with_config(config);
        sink.enable_at_least_once()
            .expect("the sink supports at-least-once delivery");
        let client = mock_client(&sink);
        let documents = vec![copy_at("k", 1), copy_at("k", 2)];
        let bodies = [
            build_bulk_body(&[&documents[0]]).to_vec(),
            build_bulk_body(&[&documents[1]]).to_vec(),
        ];

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(bulk_response(&[created_item()]))
            .expect(2)
            .mount(&server)
            .await;

        let indexed = sink
            .index_documents(&client, documents)
            .await
            .expect("both copies should be acknowledged");

        assert_eq!(indexed, 2);
        assert_eq!(received_bulk_bodies(&server).await, bodies);
    }

    #[test]
    fn given_document_id_with_json_special_characters_should_be_escaped_not_corrupted() {
        let index = "iggy_probe";
        let document = PreparedDocument::new(
            index,
            "a\"b\\c\nd".to_string(),
            0,
            &json!({ "value": 1 }),
            0,
        )
        .expect("prepare document");

        let body = build_bulk_body(&[&document]);
        let mut lines = std::str::from_utf8(&body).expect("valid utf8").lines();

        let action_line: Value = serde_json::from_str(lines.next().expect("action line"))
            .expect("action line should stay valid JSON despite special characters in the ID");

        assert_eq!(action_line["index"]["_index"], index);
        assert_eq!(action_line["index"]["_id"], document.id);
    }

    #[test]
    fn given_single_document_should_share_its_lines_instead_of_copying() {
        let document = prepared_document("a", 0, &json!({ "value": 1 }));

        let body = build_bulk_body(&[&document]);

        assert_eq!(body, document.lines);
        assert_eq!(body.as_ptr(), document.lines.as_ptr());
    }

    #[test]
    fn given_several_documents_should_concatenate_their_lines_in_order() {
        let first = prepared_document("a", 0, &json!({ "value": 1 }));
        let second = prepared_document("b", 1, &json!({ "value": 2 }));

        let body = build_bulk_body(&[&first, &second]);

        assert_eq!(body, [first.lines.as_ref(), second.lines.as_ref()].concat());
    }

    fn fast_retry_config(max_open_retries: u32) -> OpenSearchSinkConfig {
        let mut config = base_config();
        config.max_open_retries = Some(max_open_retries);
        config.retry_delay = Some("1ms".to_string());
        config.max_retry_delay = Some("2ms".to_string());
        config
    }

    #[tokio::test]
    async fn given_transient_open_failure_should_retry_until_success() {
        let sink = sink_with_config(fast_retry_config(5));
        let attempts = AtomicU32::new(0);

        let result = sink
            .retry_on_open("index existence check", || async {
                if attempts.fetch_add(1, Ordering::Relaxed) < 2 {
                    return Err(Error::HttpRequestFailed("shard not ready".to_string()));
                }
                Ok(true)
            })
            .await;

        assert!(result.expect("third attempt should succeed"));
        assert_eq!(attempts.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn given_permanent_open_failure_should_not_retry() {
        let sink = sink_with_config(fast_retry_config(5));
        let attempts = AtomicU32::new(0);

        let error = sink
            .retry_on_open("index creation", || async {
                let _: u32 = attempts.fetch_add(1, Ordering::Relaxed);
                Err::<(), Error>(Error::PermanentHttpError("invalid mapping".to_string()))
            })
            .await
            .expect_err("a permanent error should surface immediately");

        assert!(matches!(error, Error::PermanentHttpError(_)));
        assert_eq!(attempts.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn given_exhausted_open_retries_should_report_init_error() {
        let sink = sink_with_config(fast_retry_config(2));
        let attempts = AtomicU32::new(0);

        let error = sink
            .retry_on_open("health check", || async {
                let _: u32 = attempts.fetch_add(1, Ordering::Relaxed);
                Err::<(), Error>(Error::HttpRequestFailed("connection refused".to_string()))
            })
            .await
            .expect_err("exhausted retries should fail");

        let Error::InitError(message) = error else {
            panic!("expected InitError, got {error:?}");
        };
        assert!(
            message.contains("health check") && message.contains("after 2 retries"),
            "the error should name the operation and the retries: {message}"
        );
        // The initial attempt plus max_open_retries retries.
        assert_eq!(attempts.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn given_zero_open_retries_should_try_once_and_report_init_error() {
        let sink = sink_with_config(fast_retry_config(0));
        let attempts = AtomicU32::new(0);

        let error = sink
            .retry_on_open("health check", || async {
                let _: u32 = attempts.fetch_add(1, Ordering::Relaxed);
                Err::<(), Error>(Error::HttpRequestFailed("connection refused".to_string()))
            })
            .await
            .expect_err("a transient failure with no retries left should fail");

        assert!(matches!(error, Error::InitError(_)));
        assert_eq!(attempts.load(Ordering::Relaxed), 1);
    }

    // Paused time makes the sleeps exact: the first retry waits about
    // retry_delay and the second about twice that, each within the ±20%
    // jitter window and never above max_retry_delay.
    #[tokio::test(start_paused = true)]
    async fn given_transient_open_failures_should_wait_the_configured_backoff() {
        let mut config = base_config();
        config.max_open_retries = Some(2);
        config.retry_delay = Some("100ms".to_string());
        config.max_retry_delay = Some("150ms".to_string());
        let sink = sink_with_config(config);
        let attempts = AtomicU32::new(0);

        let start = tokio::time::Instant::now();
        let _: Error = sink
            .retry_on_open("health check", || async {
                let _: u32 = attempts.fetch_add(1, Ordering::Relaxed);
                Err::<(), Error>(Error::HttpRequestFailed("connection refused".to_string()))
            })
            .await
            .expect_err("exhausted retries should fail");
        let waited = start.elapsed();

        assert_eq!(attempts.load(Ordering::Relaxed), 3);
        // 80..=120ms for the first retry, then 2 x 100ms capped at 150ms.
        assert!(
            waited >= Duration::from_millis(80 + 120) && waited <= Duration::from_millis(120 + 150),
            "expected backoff from retry_delay and max_retry_delay, waited {waited:?}"
        );
    }

    // The invocation counter is bumped before the client is looked up, so a
    // batch that never reaches OpenSearch still counts as an invocation.
    #[tokio::test]
    async fn given_unopened_sink_should_count_invocation_and_fail() {
        let sink = sink_with_config(base_config());

        let error = sink
            .consume(&topic_metadata(), messages_metadata(), Vec::new())
            .await
            .expect_err("consuming without an open client should fail");

        assert!(matches!(error, Error::Connection(_)));
        assert_eq!(sink.invocations_count.load(Ordering::Relaxed), 1);
        assert_eq!(sink.documents_indexed.load(Ordering::Relaxed), 0);
        assert_eq!(sink.errors_count.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn given_invalid_record_beside_valid_one_should_index_valid_and_return_invalid_record() {
        let server = MockServer::start().await;
        let mut sink = mock_bulk_sink(&server, 0);
        sink.client = Some(mock_client(&sink));

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [{ "index": { "_id": "a", "status": 201, "result": "created" } }]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let error = sink
            .consume(
                &topic_metadata(),
                messages_metadata(),
                vec![
                    message(Payload::Text("hello".to_string())),
                    message(Payload::Avro(vec![1, 2, 3])),
                ],
            )
            .await
            .expect_err("a dropped record should surface as an error");

        assert!(matches!(error, Error::InvalidRecordValue(_)));
        assert_eq!(sink.documents_indexed.load(Ordering::Relaxed), 1);
        assert_eq!(sink.errors_count.load(Ordering::Relaxed), 1);
    }

    // The bulk error becomes the result, so the log line must carry the
    // invalid record's reason itself.
    #[tokio::test]
    async fn given_invalid_record_and_rejected_document_should_log_both_offsets_and_reasons() {
        let server = MockServer::start().await;
        let mut sink = mock_bulk_sink(&server, 0);
        sink.client = Some(mock_client(&sink));
        let errors = Arc::new(Mutex::new(Vec::new()));
        let _subscriber = tracing::subscriber::set_default(
            Registry::default().with(ErrorMessages(Arc::clone(&errors))),
        );

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": true,
                "items": [{ "index": { "_id": "a", "status": 400, "error": { "type": "mapper_parsing_exception", "reason": "bad field" } } }]
            })))
            .expect(1)
            .mount(&server)
            .await;

        // Invalid offsets are collected before bulk ones, so these arrive as
        // [7, 5] and only the sort makes the log read in order.
        let rejected = ConsumedMessage {
            offset: 5,
            ..message(Payload::Text("hello".to_string()))
        };
        let invalid = ConsumedMessage {
            offset: 7,
            ..message(Payload::Avro(vec![1, 2, 3]))
        };
        let error = sink
            .consume(
                &topic_metadata(),
                messages_metadata(),
                vec![rejected, invalid],
            )
            .await
            .expect_err("both drops should surface as an error");

        assert!(matches!(error, Error::PermanentHttpError(_)));
        assert_eq!(sink.documents_indexed.load(Ordering::Relaxed), 0);
        assert_eq!(sink.errors_count.load(Ordering::Relaxed), 2);
        let line = errors
            .lock()
            .expect("error log lock")
            .iter()
            .find(|line| line.starts_with("Failed to index OpenSearch sink batch"))
            .cloned()
            .expect("the failed batch should be logged");
        assert!(line.contains("failed: 2 at offsets [5, 7]"), "{line}");
        assert!(line.contains("bad field"), "{line}");
        assert!(line.contains("invalid records: 1"), "{line}");
        assert!(line.contains("Unsupported payload format"), "{line}");
    }

    // Unsent documents are redelivered, so they are logged but not counted as
    // errors.
    #[tokio::test]
    async fn given_at_least_once_when_a_chunk_fails_should_log_the_rest_as_not_attempted() {
        let server = MockServer::start().await;
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        config.batch_size = Some(1);
        config.max_retries = Some(0);
        let mut sink = sink_with_config(config);
        sink.enable_at_least_once()
            .expect("the sink supports at-least-once delivery");
        sink.client = Some(mock_client(&sink));
        let errors = Arc::new(Mutex::new(Vec::new()));
        let _subscriber = tracing::subscriber::set_default(
            Registry::default().with(ErrorMessages(Arc::clone(&errors))),
        );

        // One request only: a second would mean the early break is gone.
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(400))
            .expect(1)
            .mount(&server)
            .await;

        let messages = [10, 11]
            .into_iter()
            .map(|offset| ConsumedMessage {
                offset,
                ..message(Payload::Text("hello".to_string()))
            })
            .collect();
        let error = sink
            .consume(&topic_metadata(), messages_metadata(), messages)
            .await
            .expect_err("the failed chunk should surface an error");

        assert!(matches!(error, Error::PermanentHttpError(_)));
        assert_eq!(sink.errors_count.load(Ordering::Relaxed), 1);
        let line = errors
            .lock()
            .expect("error log lock")
            .iter()
            .find(|line| line.starts_with("Failed to index OpenSearch sink batch"))
            .cloned()
            .expect("the failed batch should be logged");
        assert!(line.contains("failed: 1 at offsets [10]"), "{line}");
        assert!(line.contains("not attempted: 1"), "{line}");
    }

    // A call that fails after indexing some documents still counts those as
    // indexed.
    #[tokio::test]
    async fn given_partly_rejected_batch_should_count_its_indexed_documents() {
        let server = MockServer::start().await;
        let mut sink = mock_bulk_sink(&server, 0);
        sink.client = Some(mock_client(&sink));

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": true,
                "items": [
                    { "index": { "_id": "a", "status": 201, "result": "created" } },
                    { "index": { "_id": "b", "status": 400, "error": { "type": "mapper_parsing_exception", "reason": "bad field" } } }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let messages = [1, 2]
            .into_iter()
            .map(|offset| ConsumedMessage {
                offset,
                ..message(Payload::Text("hello".to_string()))
            })
            .collect();
        let _: Error = sink
            .consume(&topic_metadata(), messages_metadata(), messages)
            .await
            .expect_err("the rejected document should fail the call");

        assert_eq!(sink.documents_indexed.load(Ordering::Relaxed), 1);
        assert_eq!(sink.errors_count.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn given_only_invalid_records_should_skip_bulk_and_return_invalid_record() {
        let server = MockServer::start().await;
        let mut sink = mock_bulk_sink(&server, 0);
        sink.client = Some(mock_client(&sink));

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;

        let error = sink
            .consume(
                &topic_metadata(),
                messages_metadata(),
                vec![message(Payload::Avro(vec![1, 2, 3]))],
            )
            .await
            .expect_err("an all-invalid batch should surface as an error");

        assert!(matches!(error, Error::InvalidRecordValue(_)));
        assert_eq!(sink.errors_count.load(Ordering::Relaxed), 1);
    }

    fn mock_health_sink(server: &MockServer, base_path: &str) -> OpenSearchSink {
        let mut config = fast_retry_config(1);
        config.url = format!("{}{base_path}", server.uri());
        sink_with_config(config)
    }

    fn mock_client(sink: &OpenSearchSink) -> OpenSearch {
        let normalized = normalize_url(sink.id, &sink.config.url).expect("normalize");
        sink.create_client(&normalized, None).expect("build client")
    }

    fn mock_bulk_sink(server: &MockServer, max_retries: u32) -> OpenSearchSink {
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        config.max_retries = Some(max_retries);
        // Turns on the check of the order copies were written in.
        config.document_id_field = Some("id".to_string());
        sink_with_config(config)
    }

    // An index-scoped ingest user is not normally granted the cluster-scoped
    // cluster:monitor/health privilege, and a 403 still proves the cluster
    // answered and the credentials authenticated.
    #[tokio::test]
    async fn given_forbidden_health_check_should_treat_cluster_as_reachable() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/_cluster/health"))
            .respond_with(ResponseTemplate::new(403).set_body_json(json!({
                "error": {
                    "type": "security_exception",
                    "reason": "no permissions for [cluster:monitor/health]"
                },
                "status": 403
            })))
            .expect(1)
            .mount(&server)
            .await;
        let sink = mock_health_sink(&server, "");
        let client = mock_client(&sink);

        sink.check_connectivity(&client)
            .await
            .expect("a denied health check should not fail open()");
    }

    #[tokio::test]
    async fn given_unauthorized_health_check_should_fail_open() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/_cluster/health"))
            .respond_with(ResponseTemplate::new(401))
            .mount(&server)
            .await;
        let sink = mock_health_sink(&server, "");
        let client = mock_client(&sink);

        let error = sink
            .check_connectivity(&client)
            .await
            .expect_err("rejected credentials should still fail open()");

        assert!(matches!(error, Error::PermanentHttpError(_)));
    }

    // Proves the preserved base path reaches the wire, not just normalize_url:
    // an unmatched request would land on the mock's 404 and fail this.
    #[tokio::test]
    async fn given_base_path_url_should_send_requests_under_that_path() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/opensearch/_cluster/health"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "status": "green" })))
            .expect(1)
            .mount(&server)
            .await;
        let sink = mock_health_sink(&server, "/opensearch");
        let client = mock_client(&sink);

        sink.check_connectivity(&client)
            .await
            .expect("health check should resolve under the base path");
    }

    #[tokio::test]
    async fn given_transient_item_failure_should_retry_only_rejected_documents() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 2);
        let client = mock_client(&sink);
        let documents = [prepared("a"), prepared("b")];
        let full_body = build_bulk_body(&[&documents[0], &documents[1]]);
        let retry_body = build_bulk_body(&[&documents[1]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(full_body))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": true,
                "items": [
                    { "index": { "_id": "a", "status": 201, "result": "created" } },
                    { "index": { "_id": "b", "status": 429, "error": { "type": "es_rejected_execution_exception", "reason": "queue full" } } }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(retry_body))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [
                    { "index": { "_id": "b", "status": 200, "result": "updated" } }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let outcome = sink.index_chunk(&client, &documents).await;

        assert_eq!(outcome.indexed, 2);
        assert_eq!(outcome.failed_offsets.len(), 0);
    }

    // The permanent half is settled before the retry, so its offsets must be
    // recorded then, not when the retry finishes.
    #[tokio::test]
    async fn given_permanent_and_transient_items_should_retry_transient_and_report_permanent_offset()
     {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 2);
        let client = mock_client(&sink);
        let documents = [at_offset("a", 40), at_offset("b", 41), at_offset("c", 42)];
        let full_body = build_bulk_body(&[&documents[0], &documents[1], &documents[2]]);
        let retry_body = build_bulk_body(&[&documents[1]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(full_body))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": true,
                "items": [
                    { "index": { "_id": "a", "status": 400, "error": { "type": "mapper_parsing_exception", "reason": "bad field" } } },
                    { "index": { "_id": "b", "status": 429, "error": { "type": "es_rejected_execution_exception", "reason": "queue full" } } },
                    { "index": { "_id": "c", "status": 201, "result": "created" } }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(retry_body))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [{ "index": { "_id": "b", "status": 201, "result": "created" } }]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let outcome = sink.index_chunk(&client, &documents).await;

        assert_eq!(outcome.indexed, 2);
        assert_eq!(outcome.failed_offsets, [40]);
        assert!(!outcome.transient);
        assert!(
            outcome
                .first_failure
                .as_deref()
                .is_some_and(|failure| failure.contains("bad field")),
            "{:?}",
            outcome.first_failure
        );
    }

    #[tokio::test]
    async fn given_every_item_rejected_transiently_should_resend_the_same_body() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 1);
        let client = mock_client(&sink);
        let documents = [prepared("a"), prepared("b"), prepared("c")];
        let full_body = build_bulk_body(&[&documents[0], &documents[1], &documents[2]]);
        let rejected = json!({ "index": { "status": 429, "error": { "type": "es_rejected_execution_exception", "reason": "queue full" } } });
        let created = json!({ "index": { "status": 201, "result": "created" } });

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(full_body.clone()))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": true,
                "items": [rejected, rejected, rejected]
            })))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(full_body))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [created, created, created]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let outcome = sink.index_chunk(&client, &documents).await;

        assert_eq!(outcome.indexed, 3);
        assert_eq!(outcome.failed_offsets, [] as [u64; 0]);
    }

    // After the batch shrinks, item positions point into the smaller batch,
    // so position 1 of the retry is `c`, not `b`.
    #[tokio::test]
    async fn given_permanent_failure_after_partial_retry_should_report_its_offset_from_the_retried_batch()
     {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 2);
        let client = mock_client(&sink);
        let documents = [at_offset("a", 40), at_offset("b", 41), at_offset("c", 42)];
        let full_body = build_bulk_body(&[&documents[0], &documents[1], &documents[2]]);
        let retry_body = build_bulk_body(&[&documents[1], &documents[2]]);
        let rejected = json!({ "index": { "status": 429, "error": { "type": "es_rejected_execution_exception", "reason": "queue full" } } });
        let created = json!({ "index": { "status": 201, "result": "created" } });

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(full_body))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": true,
                "items": [created, rejected, rejected]
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(retry_body))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": true,
                "items": [
                    created,
                    { "index": { "status": 400, "error": { "type": "mapper_parsing_exception", "reason": "bad field" } } }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let outcome = sink.index_chunk(&client, &documents).await;

        assert_eq!(outcome.indexed, 2);
        assert_eq!(outcome.failed_offsets, [42]);
        assert!(!outcome.transient);
    }

    #[tokio::test]
    async fn given_unreachable_cluster_should_report_every_offset_as_failed() {
        let mut config = fast_retry_config(1);
        config.url = "http://127.0.0.1:1".to_string();
        config.max_retries = Some(0);
        let sink = sink_with_config(config);
        let client = mock_client(&sink);
        let documents = vec![at_offset("a", 50), at_offset("b", 51)];

        let error = sink
            .index_documents(&client, documents)
            .await
            .expect_err("a refused connection should surface an error");

        assert!(
            matches!(error.error, Error::HttpRequestFailed(_)),
            "a refused connection is transient: {:?}",
            error.error
        );
        assert_eq!(error.indexed, 0);
        assert_eq!(error.failed_offsets, [50, 51]);
        let message = error.error.to_string();
        assert!(
            message.to_lowercase().contains("refused"),
            "the cause should name the refused connection: {message}"
        );
        assert_eq!(
            message.matches("error sending request").count(),
            1,
            "the request text should appear once: {message}"
        );
    }

    // The item's own reason is reported, and the timeout turns a missing
    // retry cap into a failure instead of a hang.
    #[tokio::test]
    async fn given_item_always_rejected_transiently_should_stop_at_max_retries() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 2);
        let client = mock_client(&sink);
        let documents = [at_offset("a", 70)];

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": true,
                "items": [{ "index": { "_id": "a", "status": 429, "error": { "type": "es_rejected_execution_exception", "reason": "queue full" } } }]
            })))
            .expect(3)
            .mount(&server)
            .await;

        let outcome = tokio::time::timeout(
            Duration::from_secs(10),
            sink.index_chunk(&client, &documents),
        )
        .await
        .expect("retries should stop at max_retries");

        assert_eq!(outcome.failed_offsets, [70]);
        assert!(outcome.transient);
        // The item's own reason, not the request-level cap's summary.
        assert!(
            outcome.first_failure.as_deref().is_some_and(
                |failure| failure.contains("queue full") && !failure.contains("failed after")
            ),
            "{:?}",
            outcome.first_failure
        );
    }

    #[tokio::test]
    async fn given_bulk_response_slower_than_timeout_should_fail_transiently() {
        let server = MockServer::start().await;
        let mut sink = mock_bulk_sink(&server, 0);
        sink.config.timeout = Duration::from_millis(300);
        let client = mock_client(&sink);
        let documents = [at_offset("a", 80)];

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(2)))
            .mount(&server)
            .await;

        let outcome = sink.index_chunk(&client, &documents).await;

        assert_eq!(outcome.failed_offsets, [80]);
        assert!(outcome.transient, "a timeout is retried by the runtime");
        assert!(
            outcome
                .first_failure
                .as_deref()
                .is_some_and(|failure| failure.contains("timed out")),
            "{:?}",
            outcome.first_failure
        );
    }

    #[tokio::test]
    async fn given_transient_bulk_status_should_resend_full_chunk() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 2);
        let client = mock_client(&sink);
        let documents = [prepared("a"), prepared("b")];
        let full_body = build_bulk_body(&[&documents[0], &documents[1]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(full_body.clone()))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(full_body))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [
                    { "index": { "_id": "a", "status": 201, "result": "created" } },
                    { "index": { "_id": "b", "status": 201, "result": "created" } }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let outcome = sink.index_chunk(&client, &documents).await;

        assert_eq!(outcome.indexed, 2);
        assert_eq!(outcome.failed_offsets.len(), 0);
    }

    #[test]
    fn given_retry_after_past_max_retry_delay_should_note_it_in_the_warning() {
        let note = |requested| {
            RetryAfterCapNote {
                requested,
                max_delay: Duration::from_secs(5),
            }
            .to_string()
        };

        assert_eq!(
            note(Some(Duration::from_secs(30))),
            " Retry-After asked for 30s, past the 5s max_retry_delay."
        );
        assert_eq!(note(Some(Duration::from_secs(5))), "");
        assert_eq!(note(None), "");
    }

    #[tokio::test]
    async fn given_retry_after_header_on_503_should_be_ignored() {
        let server = MockServer::start().await;
        // max_retry_delay above the 5s header value, so honoring it would show.
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        config.max_retries = Some(1);
        config.max_retry_delay = Some("10s".to_string());
        let sink = sink_with_config(config);
        let client = mock_client(&sink);
        let documents = [prepared("a")];
        let body = build_bulk_body(&[&documents[0]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(body.clone()))
            .respond_with(ResponseTemplate::new(503).insert_header("retry-after", "5"))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(body))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [{ "index": { "_id": "a", "status": 201, "result": "created" } }]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let start = std::time::Instant::now();
        let outcome = sink.index_chunk(&client, &documents).await;
        let elapsed = start.elapsed();

        assert_eq!(outcome.indexed, 1);
        assert!(
            elapsed < Duration::from_secs(2),
            "expected the 1ms backoff, not the 5s Retry-After: waited {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn given_retry_after_header_on_429_should_lengthen_the_computed_backoff() {
        let server = MockServer::start().await;
        // max_retry_delay raised above the 1s header value used below, so this
        // test isolates "header lengthens the computed backoff" from capping,
        // which a paused-clock test covers.
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        config.max_retries = Some(1);
        config.max_retry_delay = Some("5s".to_string());
        let sink = sink_with_config(config);
        let client = mock_client(&sink);
        let documents = [prepared("a")];
        let body = build_bulk_body(&[&documents[0]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(body.clone()))
            .respond_with(ResponseTemplate::new(429).insert_header("retry-after", "1"))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(body))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [{ "index": { "_id": "a", "status": 201, "result": "created" } }]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let start = std::time::Instant::now();
        let outcome = sink.index_chunk(&client, &documents).await;
        let elapsed = start.elapsed();

        assert_eq!(outcome.indexed, 1);
        // fast_retry_config's computed backoff is about 1ms, so a wait near
        // 1s shows the Retry-After header lengthened it.
        assert!(
            elapsed >= Duration::from_millis(900),
            "expected the Retry-After header to be honored, waited only {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn given_bulk_retries_exhausted_should_fail_transiently() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 1);
        let client = mock_client(&sink);
        let documents = [prepared("a")];

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(503))
            .expect(2) // the initial attempt plus one retry (max_retries = 1)
            .mount(&server)
            .await;

        let outcome = sink.index_chunk(&client, &documents).await;

        assert_eq!(outcome.indexed, 0);
        assert_eq!(outcome.failed_offsets.len(), 1);
        assert!(outcome.transient);
        let error = outcome
            .error(&sink.config.index)
            .expect("a failed outcome must produce an error");
        assert!(matches!(error, Error::HttpRequestFailed(_)));
    }

    #[tokio::test]
    async fn given_permanent_bulk_status_should_fail_without_retry() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 3);
        let client = mock_client(&sink);
        let documents = [prepared("a")];

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "error": { "type": "illegal_argument_exception", "reason": "malformed request" }
            })))
            .expect(1)
            .mount(&server)
            .await;

        let outcome = sink.index_chunk(&client, &documents).await;

        assert_eq!(outcome.indexed, 0);
        assert_eq!(outcome.failed_offsets.len(), 1);
        assert!(!outcome.transient);
        let error = outcome
            .error(&sink.config.index)
            .expect("a failed outcome must produce an error");
        assert!(matches!(error, Error::PermanentHttpError(_)));
    }

    // Attempt 1 partially succeeds (document `a` indexed, `b` rejected
    // transiently) and only the retry of `b` hits a permanent whole-request
    // status. `a`'s success must survive into the final outcome.
    #[tokio::test]
    async fn given_permanent_bulk_status_after_partial_retry_should_keep_earlier_indexed_count() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 2);
        let client = mock_client(&sink);
        let documents = [prepared("a"), prepared("b")];
        let full_body = build_bulk_body(&[&documents[0], &documents[1]]);
        let retry_body = build_bulk_body(&[&documents[1]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(full_body))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": true,
                "items": [
                    { "index": { "_id": "a", "status": 201, "result": "created" } },
                    { "index": { "_id": "b", "status": 429, "error": { "type": "es_rejected_execution_exception", "reason": "queue full" } } }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(retry_body))
            .respond_with(ResponseTemplate::new(401))
            .expect(1)
            .mount(&server)
            .await;

        let outcome = sink.index_chunk(&client, &documents).await;

        assert_eq!(
            outcome.indexed, 1,
            "document `a` from the first attempt must still count as indexed"
        );
        assert_eq!(outcome.failed_offsets.len(), 1);
        assert!(!outcome.transient);
    }

    #[tokio::test]
    async fn given_retries_exhausted_after_partial_retry_should_keep_earlier_indexed_count() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 2);
        let client = mock_client(&sink);
        let documents = [at_offset("a", 10), at_offset("b", 11)];
        let full_body = build_bulk_body(&[&documents[0], &documents[1]]);
        let retry_body = build_bulk_body(&[&documents[1]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(full_body))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": true,
                "items": [
                    { "index": { "_id": "a", "status": 201, "result": "created" } },
                    { "index": { "_id": "b", "status": 429, "error": { "type": "es_rejected_execution_exception", "reason": "queue full" } } }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(retry_body))
            .respond_with(ResponseTemplate::new(503))
            .expect(2)
            .mount(&server)
            .await;

        let outcome = sink.index_chunk(&client, &documents).await;

        assert_eq!(
            outcome.indexed, 1,
            "document `a` from the first attempt must still count as indexed"
        );
        assert_eq!(outcome.failed_offsets, [11]);
        assert!(outcome.transient);
        let error = outcome
            .error(&sink.config.index)
            .expect("a failed outcome must produce an error");
        assert!(matches!(error, Error::HttpRequestFailed(_)));
    }

    #[tokio::test]
    async fn given_unparsable_bulk_response_body_should_be_retried_as_transient() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 1);
        let client = mock_client(&sink);
        let documents = [prepared("a")];

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_raw("not json", "application/json"))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [
                    { "index": { "_id": "a", "status": 201, "result": "created" } }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let outcome = sink.index_chunk(&client, &documents).await;

        assert_eq!(outcome.indexed, 1);
        assert_eq!(outcome.failed_offsets.len(), 0);
    }

    // A missing `items` array must never be read as zero failures: a chunk
    // OpenSearch didn't fully account for must not be treated as cleanly
    // handled, it must be retried instead.
    #[tokio::test]
    async fn given_bulk_response_missing_items_should_be_retried_as_transient() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 1);
        let client = mock_client(&sink);
        let documents = [prepared("a")];

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "errors": false })))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [
                    { "index": { "_id": "a", "status": 201, "result": "created" } }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let outcome = sink.index_chunk(&client, &documents).await;

        assert_eq!(outcome.indexed, 1);
        assert_eq!(outcome.failed_offsets.len(), 0);
    }

    // Unlike a body without `items`, which fails to deserialize, this reaches
    // the branch where `parse_bulk_response` rejects the items.
    #[tokio::test]
    async fn given_bulk_item_without_status_should_be_retried_as_transient() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 1);
        let client = mock_client(&sink);
        let documents = [prepared("a")];

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": true,
                "items": [{ "index": { "_id": "a" } }]
            })))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [
                    { "index": { "_id": "a", "status": 201, "result": "created" } }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let outcome = sink.index_chunk(&client, &documents).await;

        assert_eq!(outcome.indexed, 1);
        assert_eq!(outcome.failed_offsets.len(), 0);
    }

    #[tokio::test]
    async fn given_errors_true_bulk_response_with_only_successful_items_should_be_retried_as_transient()
     {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 1);
        let client = mock_client(&sink);
        let documents = [prepared("a")];

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": true,
                "items": [
                    { "index": { "_id": "a", "status": 201, "result": "created" } }
                ]
            })))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [
                    { "index": { "_id": "a", "status": 201, "result": "created" } }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let outcome = sink.index_chunk(&client, &documents).await;

        assert_eq!(outcome.indexed, 1);
        assert_eq!(outcome.failed_offsets.len(), 0);
    }

    #[tokio::test]
    async fn given_batch_larger_than_batch_size_should_split_into_multiple_bulk_calls() {
        let server = MockServer::start().await;
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        config.batch_size = Some(2);
        let sink = sink_with_config(config);
        let client = mock_client(&sink);
        let documents: Vec<PreparedDocument> = ["a", "b", "c", "d", "e"]
            .into_iter()
            .map(prepared)
            .collect();

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(|request: &wiremock::Request| {
                let sent_documents = std::str::from_utf8(&request.body)
                    .expect("bulk body should be valid utf8")
                    .lines()
                    .filter(|line| !line.is_empty())
                    .count()
                    / 2;
                let items = vec![
                    json!({ "index": { "status": 201, "result": "created" } });
                    sent_documents
                ];
                ResponseTemplate::new(200).set_body_json(json!({ "errors": false, "items": items }))
            })
            .expect(3) // chunks of [2, 2, 1] for 5 documents at batch_size = 2
            .mount(&server)
            .await;

        let indexed = sink
            .index_documents(&client, documents)
            .await
            .expect("every chunk should be attempted and counted");

        assert_eq!(indexed, 5);
    }

    // At most once, a failed chunk must not stop the chunks behind it. A live
    // server gives the same document count either way, so only per-chunk
    // mocks with `.expect(1)` can show that every chunk was sent.
    #[tokio::test]
    async fn given_permanently_failing_chunk_should_not_abandon_later_chunks() {
        let server = MockServer::start().await;
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        config.batch_size = Some(2);
        let sink = sink_with_config(config);
        let client = mock_client(&sink);
        let documents: Vec<PreparedDocument> = ["a", "b", "c", "d", "e"]
            .into_iter()
            .map(prepared)
            .collect();
        let chunk1_body = build_bulk_body(&[&documents[0], &documents[1]]);
        let chunk2_body = build_bulk_body(&[&documents[2], &documents[3]]);
        let chunk3_body = build_bulk_body(&[&documents[4]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(chunk1_body))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "error": { "type": "illegal_argument_exception", "reason": "malformed request" }
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(chunk2_body))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [
                    { "index": { "_id": "c", "status": 201, "result": "created" } },
                    { "index": { "_id": "d", "status": 201, "result": "created" } }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(chunk3_body))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [
                    { "index": { "_id": "e", "status": 201, "result": "created" } }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let error = sink
            .index_documents(&client, documents)
            .await
            .expect_err("a permanently failing first chunk should still surface an error");

        assert_eq!(
            error.indexed, 3,
            "documents from the two chunks after the failing one must still be indexed"
        );
        assert_eq!(error.failed_offsets.len(), 2);
        assert_eq!(error.not_attempted, 0);
    }

    /// The failure of indexing two chunks of two documents each, where the
    /// first chunk gets `first` and the second gets `second`. With no retries,
    /// each chunk is sent once.
    async fn index_two_failing_chunks(
        first: ResponseTemplate,
        second: ResponseTemplate,
    ) -> PartialIndexError {
        let server = MockServer::start().await;
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        config.batch_size = Some(2);
        config.max_retries = Some(0);
        let sink = sink_with_config(config);
        let client = mock_client(&sink);
        let documents: Vec<PreparedDocument> =
            ["a", "b", "c", "d"].into_iter().map(prepared).collect();
        let chunk_bodies = [
            build_bulk_body(&[&documents[0], &documents[1]]),
            build_bulk_body(&[&documents[2], &documents[3]]),
        ];

        for (chunk_body, response) in chunk_bodies.into_iter().zip([first, second]) {
            Mock::given(method("POST"))
                .and(path("/_bulk"))
                .and(body_bytes(chunk_body))
                .respond_with(response)
                .expect(1)
                .mount(&server)
                .await;
        }

        sink.index_documents(&client, documents)
            .await
            .expect_err("both chunks failing should surface an error")
    }

    fn malformed_request_response() -> ResponseTemplate {
        ResponseTemplate::new(400).set_body_json(json!({
            "error": { "type": "illegal_argument_exception", "reason": "malformed request" }
        }))
    }

    // index_documents must report the first chunk's failure, not whichever
    // chunk fails last, since that is the one an operator can act on.
    #[tokio::test]
    async fn given_permanent_then_transient_chunk_failures_should_keep_the_permanent_error() {
        let error =
            index_two_failing_chunks(malformed_request_response(), ResponseTemplate::new(503))
                .await;

        assert!(
            matches!(
                &error.error,
                Error::PermanentHttpError(reason)
                    if reason.contains("malformed request") && !reason.contains("503")
            ),
            "expected the first chunk's permanent error to survive, got {:?}",
            error.error
        );
        assert_eq!(error.indexed, 0);
        assert_eq!(error.failed_offsets.len(), 4);
    }

    #[tokio::test]
    async fn given_transient_then_permanent_chunk_failures_should_keep_the_transient_error() {
        let error =
            index_two_failing_chunks(ResponseTemplate::new(503), malformed_request_response())
                .await;

        assert!(
            matches!(
                &error.error,
                Error::HttpRequestFailed(reason)
                    if reason.contains("503") && !reason.contains("malformed request")
            ),
            "expected the first chunk's transient error to survive, got {:?}",
            error.error
        );
        assert_eq!(error.indexed, 0);
        assert_eq!(error.failed_offsets.len(), 4);
    }

    fn at_offset(id: &str, offset: u64) -> PreparedDocument {
        PreparedDocument {
            offset,
            ..prepared(id)
        }
    }

    // At least once, later chunks would only be indexed twice.
    #[tokio::test]
    async fn given_at_least_once_when_a_chunk_fails_should_not_send_later_chunks() {
        let server = MockServer::start().await;
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        config.batch_size = Some(2);
        config.max_retries = Some(0);
        let mut sink = sink_with_config(config);
        sink.enable_at_least_once()
            .expect("the sink supports at-least-once delivery");
        let client = mock_client(&sink);
        let documents: Vec<PreparedDocument> = [("a", 10), ("b", 11), ("c", 12), ("d", 13)]
            .into_iter()
            .map(|(id, offset)| at_offset(id, offset))
            .collect();
        let chunk1_body = build_bulk_body(&[&documents[0], &documents[1]]);
        let chunk2_body = build_bulk_body(&[&documents[2], &documents[3]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(chunk1_body))
            .respond_with(ResponseTemplate::new(400))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(chunk2_body))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;

        let error = sink
            .index_documents(&client, documents)
            .await
            .expect_err("the failed chunk should surface an error");

        assert_eq!(error.indexed, 0);
        assert_eq!(error.failed_offsets, [10, 11]);
        assert_eq!(error.not_attempted, 2);
    }

    #[tokio::test]
    async fn given_at_least_once_when_a_chunk_fails_transiently_should_stop_and_report_transient() {
        let server = MockServer::start().await;
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        config.batch_size = Some(1);
        config.max_retries = Some(0);
        let mut sink = sink_with_config(config);
        sink.enable_at_least_once()
            .expect("the sink supports at-least-once delivery");
        let client = mock_client(&sink);
        let documents: Vec<PreparedDocument> = [("a", 30), ("b", 31)]
            .into_iter()
            .map(|(id, offset)| at_offset(id, offset))
            .collect();
        let chunk1_body = build_bulk_body(&[&documents[0]]);
        let chunk2_body = build_bulk_body(&[&documents[1]]);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(chunk1_body))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(chunk2_body))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;

        let error = sink
            .index_documents(&client, documents)
            .await
            .expect_err("the failed chunk should surface an error");

        assert!(
            matches!(error.error, Error::HttpRequestFailed(_)),
            "a transient failure should stay transient: {:?}",
            error.error
        );
        assert_eq!(error.failed_offsets, [30]);
        assert_eq!(error.not_attempted, 1);
    }

    #[tokio::test]
    async fn given_rejected_items_should_report_their_offsets() {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 0);
        let client = mock_client(&sink);
        let documents: Vec<PreparedDocument> = [("a", 20), ("b", 21), ("c", 22)]
            .into_iter()
            .map(|(id, offset)| at_offset(id, offset))
            .collect();

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "errors": true,
                "items": [
                    { "index": { "_id": "a", "status": 201, "result": "created" } },
                    { "index": { "_id": "b", "status": 400, "error": { "type": "mapper_parsing_exception", "reason": "bad field" } } },
                    { "index": { "_id": "c", "status": 201, "result": "created" } }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let error = sink
            .index_documents(&client, documents)
            .await
            .expect_err("a rejected item should surface an error");

        assert_eq!(error.indexed, 2);
        assert_eq!(error.failed_offsets, [21]);
        assert_eq!(error.not_attempted, 0);
    }

    fn chunk_sizes(
        documents: &[PreparedDocument],
        max_documents: usize,
        max_bytes: usize,
    ) -> Vec<usize> {
        BulkChunks {
            documents,
            max_documents,
            max_bytes,
        }
        .map(<[PreparedDocument]>::len)
        // Bounded, so a chunker that yields empty chunks fails instead of hanging.
        .take(documents.len() + 1)
        .collect()
    }

    #[test]
    fn given_documents_within_both_limits_should_fit_one_chunk() {
        let documents: Vec<PreparedDocument> = ["a", "b", "c"].into_iter().map(prepared).collect();

        assert_eq!(chunk_sizes(&documents, 10, usize::MAX), [3]);
    }

    #[test]
    fn given_more_documents_than_batch_size_should_split_by_count() {
        let documents: Vec<PreparedDocument> = ["a", "b", "c", "d", "e"]
            .into_iter()
            .map(prepared)
            .collect();

        assert_eq!(chunk_sizes(&documents, 2, usize::MAX), [2, 2, 1]);
    }

    #[test]
    fn given_documents_over_max_bulk_bytes_should_split_by_size() {
        let documents: Vec<PreparedDocument> =
            ["a", "b", "c", "d"].into_iter().map(prepared).collect();
        let two_documents = documents[0].bulk_bytes() + documents[1].bulk_bytes();

        assert_eq!(chunk_sizes(&documents, 10, two_documents), [2, 2]);
    }

    #[test]
    fn given_both_limits_should_close_each_chunk_at_whichever_comes_first() {
        let big = prepared_document("big", 0, &json!({ "pad": "x".repeat(100) }));
        let documents = vec![
            prepared("a"),
            prepared("b"),
            big,
            prepared("c"),
            prepared("d"),
        ];
        let two_small = documents[0].bulk_bytes() + documents[1].bulk_bytes();

        // Count closes [a, b], size closes [big] alone, count closes [c, d].
        assert_eq!(chunk_sizes(&documents, 2, two_small), [2, 1, 2]);
    }

    #[test]
    fn given_zero_max_documents_should_still_take_one_document_per_chunk() {
        let documents: Vec<PreparedDocument> = ["a", "b"].into_iter().map(prepared).collect();

        assert_eq!(chunk_sizes(&documents, 0, usize::MAX), [1, 1]);
    }

    #[test]
    fn given_document_larger_than_max_bulk_bytes_should_go_alone() {
        let documents: Vec<PreparedDocument> = ["a", "b"].into_iter().map(prepared).collect();

        assert_eq!(chunk_sizes(&documents, 10, 1), [1, 1]);
    }

    #[test]
    fn given_no_documents_should_yield_no_chunks() {
        assert_eq!(chunk_sizes(&[], 10, usize::MAX), [] as [usize; 0]);
    }

    // Counting the raw `_id` would put both escaped documents in one request,
    // but escaping makes them too large together.
    #[test]
    fn given_ids_that_grow_when_escaped_should_split_where_plain_ids_fit() {
        let plain = [
            prepared_document(&"a".repeat(100), 0, &json!({})),
            prepared_document(&"b".repeat(100), 1, &json!({})),
        ];
        let escaped = [
            prepared_document(&"\u{1}".repeat(100), 0, &json!({})),
            prepared_document(&"\u{2}".repeat(100), 1, &json!({})),
        ];
        let max_bytes = plain[0].bulk_bytes() + plain[1].bulk_bytes();

        assert_eq!(chunk_sizes(&plain, 10, max_bytes), [2]);
        assert_eq!(chunk_sizes(&escaped, 10, max_bytes), [1, 1]);
        assert_eq!(
            build_bulk_body(&[&escaped[0], &escaped[1]]).len(),
            escaped[0].bulk_bytes() + escaped[1].bulk_bytes()
        );
    }

    #[tokio::test]
    async fn given_small_documents_over_max_bulk_bytes_should_split_requests_by_size() {
        let server = MockServer::start().await;
        let documents = vec![at_offset("a", 1), at_offset("b", 2), at_offset("c", 3)];
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        config.max_bulk_bytes = Some(documents[0].bulk_bytes() + documents[1].bulk_bytes());
        let sink = sink_with_config(config);
        let client = mock_client(&sink);
        let first = build_bulk_body(&[&documents[0], &documents[1]]);
        let second = build_bulk_body(&[&documents[2]]);

        for (body, ids) in [(first, vec!["a", "b"]), (second, vec!["c"])] {
            let items: Vec<Value> = ids
                .into_iter()
                .map(|id| json!({ "index": { "_id": id, "status": 201, "result": "created" } }))
                .collect();
            Mock::given(method("POST"))
                .and(path("/_bulk"))
                .and(body_bytes(body))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(json!({ "errors": false, "items": items })),
                )
                .expect(1)
                .mount(&server)
                .await;
        }

        let indexed = sink
            .index_documents(&client, documents)
            .await
            .expect("both requests should be indexed");

        assert_eq!(indexed, 3);
    }

    #[tokio::test]
    async fn given_batch_over_max_bulk_bytes_should_send_one_bulk_request_per_chunk() {
        let server = MockServer::start().await;
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        config.max_bulk_bytes = Some(1);
        let sink = sink_with_config(config);
        let client = mock_client(&sink);
        let documents = vec![at_offset("a", 1), at_offset("b", 2)];
        let bodies = [
            build_bulk_body(&[&documents[0]]),
            build_bulk_body(&[&documents[1]]),
        ];

        for (body, id) in bodies.into_iter().zip(["a", "b"]) {
            Mock::given(method("POST"))
                .and(path("/_bulk"))
                .and(body_bytes(body))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "errors": false,
                    "items": [{ "index": { "_id": id, "status": 201, "result": "created" } }]
                })))
                .expect(1)
                .mount(&server)
                .await;
        }

        let indexed = sink
            .index_documents(&client, documents)
            .await
            .expect("both chunks should be indexed");

        assert_eq!(indexed, 2);
    }

    async fn payload_too_large_message(documents: Vec<PreparedDocument>) -> (String, Vec<u64>) {
        let server = MockServer::start().await;
        let sink = mock_bulk_sink(&server, 2);
        let client = mock_client(&sink);

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .respond_with(ResponseTemplate::new(413))
            .expect(1)
            .mount(&server)
            .await;

        let error = sink
            .index_documents(&client, documents)
            .await
            .expect_err("a 413 should surface an error");
        let Error::PermanentHttpError(message) = error.error else {
            panic!("a 413 is permanent: {:?}", error.error);
        };
        (message, error.failed_offsets)
    }

    #[tokio::test]
    async fn given_payload_too_large_for_several_documents_should_name_max_bulk_bytes() {
        let (message, failed_offsets) =
            payload_too_large_message(vec![at_offset("a", 60), at_offset("b", 61)]).await;

        assert!(message.contains("lower max_bulk_bytes"), "{message}");
        assert_eq!(failed_offsets, [60, 61]);
    }

    // max_bulk_bytes cannot shrink a request that holds one document.
    #[tokio::test]
    async fn given_payload_too_large_for_one_document_should_name_the_cluster_limit() {
        let (message, failed_offsets) = payload_too_large_message(vec![at_offset("a", 60)]).await;

        assert!(message.contains("single document"), "{message}");
        assert!(!message.contains("lower max_bulk_bytes"), "{message}");
        assert_eq!(failed_offsets, [60]);
    }

    /// Indexes `a`, then a document over `max_bulk_bytes`, then `c`, so each
    /// goes in a request of its own, and answers the oversized one with a 413.
    async fn index_oversized_document_between_siblings(at_least_once: bool) -> PartialIndexError {
        let max_bytes = 200;
        let server = MockServer::start().await;
        let mut config = fast_retry_config(1);
        config.url = server.uri();
        config.max_bulk_bytes = Some(max_bytes);
        let mut sink = sink_with_config(config);
        if at_least_once {
            sink.enable_at_least_once()
                .expect("the sink supports at-least-once delivery");
        }
        let client = mock_client(&sink);
        let documents = vec![
            at_offset("a", 20),
            prepared_document("big", 21, &json!({ "blob": "x".repeat(500) })),
            at_offset("c", 22),
        ];
        assert!(documents[1].bulk_bytes() > max_bytes);
        let created = |id: &str| {
            ResponseTemplate::new(200).set_body_json(json!({
                "errors": false,
                "items": [{ "index": { "_id": id, "status": 201, "result": "created" } }]
            }))
        };

        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(build_bulk_body(&[&documents[0]])))
            .respond_with(created("a"))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(build_bulk_body(&[&documents[1]])))
            .respond_with(ResponseTemplate::new(413))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_bulk"))
            .and(body_bytes(build_bulk_body(&[&documents[2]])))
            .respond_with(created("c"))
            .expect(u64::from(!at_least_once))
            .mount(&server)
            .await;

        sink.index_documents(&client, documents)
            .await
            .expect_err("the 413 should surface an error")
    }

    fn assert_single_document_too_large(error: &Error) {
        let Error::PermanentHttpError(message) = error else {
            panic!("a 413 is permanent: {error:?}");
        };
        assert!(message.contains("single document"), "{message}");
    }

    #[tokio::test]
    async fn given_at_most_once_when_an_oversized_document_gets_413_should_index_its_siblings() {
        let error = index_oversized_document_between_siblings(false).await;

        assert_single_document_too_large(&error.error);
        assert_eq!(error.indexed, 2);
        assert_eq!(error.failed_offsets, [21]);
        assert_eq!(error.not_attempted, 0);
    }

    // At least once, the runtime redelivers from the failed offset, so `c`
    // would only be indexed twice.
    #[tokio::test]
    async fn given_at_least_once_when_an_oversized_document_gets_413_should_not_send_later_documents()
     {
        let error = index_oversized_document_between_siblings(true).await;

        assert_single_document_too_large(&error.error);
        assert_eq!(error.indexed, 1);
        assert_eq!(error.failed_offsets, [21]);
        assert_eq!(error.not_attempted, 1);
    }

    #[test]
    fn given_payload_too_large_on_open_should_not_mention_max_bulk_bytes() {
        let error = map_status_error("index creation", StatusCode::PAYLOAD_TOO_LARGE, "");

        assert!(!error.to_string().contains("max_bulk_bytes"), "{error}");
    }

    #[derive(Debug)]
    struct TestError {
        text: &'static str,
        cause: Option<Box<Self>>,
    }

    impl std::fmt::Display for TestError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.text)
        }
    }

    impl std::error::Error for TestError {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.cause
                .as_deref()
                .map(|cause| cause as &(dyn std::error::Error + 'static))
        }
    }

    fn test_error(texts: &[&'static str]) -> TestError {
        let (first, rest) = texts.split_first().expect("at least one error");
        TestError {
            text: first,
            cause: (!rest.is_empty()).then(|| Box::new(test_error(rest))),
        }
    }

    #[test]
    fn given_error_with_causes_should_write_each_after_a_colon() {
        let error = test_error(&["request failed", "connect", "connection refused"]);

        assert_eq!(
            ErrorChain(&error).to_string(),
            "request failed: connect: connection refused"
        );
    }

    // `opensearch::Error` prints its inner error as its own text and also
    // returns it as the source.
    #[test]
    fn given_wrapper_printing_its_cause_should_write_that_text_once() {
        let error = test_error(&[
            "error sending request",
            "error sending request",
            "connection refused",
        ]);

        assert_eq!(
            ErrorChain(&error).to_string(),
            "error sending request: connection refused"
        );
    }

    fn parsed_config(value: Value) -> Result<OpenSearchSinkConfig, serde_json::Error> {
        serde_json::from_value(value)
    }

    // The runtime turns an environment override of digits into a number, and a
    // type error would quote the password in the SDK's parse-failure log.
    #[test]
    fn given_numeric_or_boolean_password_should_parse_as_text() {
        for (raw, expected) in [(json!(123_456), "123456"), (json!(true), "true")] {
            let config = parsed_config(json!({
                "url": "http://localhost:9200",
                "index": "iggy",
                "username": "admin",
                "password": raw,
            }))
            .expect("a scalar password should parse");

            assert_eq!(
                config.password.expect("password set").expose_secret(),
                expected
            );
        }
    }

    #[test]
    fn given_unknown_config_key_should_fail_to_parse() {
        let error = parsed_config(json!({
            "url": "http://localhost:9200",
            "index": "iggy",
            "document_id": "order_id",
        }))
        .expect_err("a misspelled key should not be ignored");

        assert!(error.to_string().contains("document_id"), "{error}");
    }

    #[test]
    fn given_long_error_body_should_be_cut_with_its_full_size() {
        let body = "x".repeat(MAX_ERROR_BODY_CHARS + 100);

        let shown = ErrorBody(&body).to_string();

        assert!(shown.starts_with(&"x".repeat(MAX_ERROR_BODY_CHARS)));
        assert!(shown.ends_with(&format!("... ({} bytes in total)", body.len())));
        assert_eq!(ErrorBody("short").to_string(), "short");
    }

    // The runtime records only "Plugin initialization failed", so the cause
    // has to reach the sink's own log.
    #[tokio::test]
    async fn given_open_failure_should_log_the_cause() {
        let mut config = base_config();
        config.index = "Orders".to_string();
        let mut sink = sink_with_config(config);
        let errors = Arc::new(Mutex::new(Vec::new()));
        let _subscriber = tracing::subscriber::set_default(
            Registry::default().with(ErrorMessages(Arc::clone(&errors))),
        );

        let _: Error = sink
            .open()
            .await
            .expect_err("an invalid index should fail open()");

        let errors = errors.lock().expect("error log lock").clone();
        assert!(
            errors.iter().any(
                |line| line.starts_with("Failed to open OpenSearch sink connector")
                    && line.contains("must be lowercase")
            ),
            "{errors:?}"
        );
    }

    // The only notice that credentials go out without TLS.
    #[test]
    fn given_credentials_should_warn_only_for_plain_http_to_a_remote_host() {
        let cases = [
            ("http://search.example.com:9200", true, 1),
            ("https://search.example.com:9200", true, 0),
            ("http://localhost:9200", true, 0),
            ("http://[::1]:9200", true, 0),
            ("http://[2001:db8::1]:9200", true, 1),
            ("http://search.example.com:9200", false, 0),
        ];
        for (url, has_password, expected) in cases {
            let warnings = Arc::new(AtomicUsize::new(0));
            let _subscriber = tracing::subscriber::set_default(
                Registry::default().with(Warnings(Arc::clone(&warnings))),
            );

            warn_if_credentials_use_insecure_http(1, url, url, has_password);

            assert_eq!(
                warnings.load(Ordering::Relaxed),
                expected,
                "url {url}, password {has_password}"
            );
        }
    }

    fn paced_sink(retry_delay: &str, max_retry_delay: &str) -> OpenSearchSink {
        let mut config = base_config();
        config.retry_delay = Some(retry_delay.to_string());
        config.max_retry_delay = Some(max_retry_delay.to_string());
        sink_with_config(config)
    }

    #[tokio::test(start_paused = true)]
    async fn given_bulk_retry_without_retry_after_should_wait_the_configured_backoff() {
        let sink = paced_sink("100ms", "150ms");

        let start = tokio::time::Instant::now();
        sink.sleep_before_retry(1, "queue full", None).await;
        let first = start.elapsed();
        sink.sleep_before_retry(2, "queue full", None).await;
        let second = start.elapsed().checked_sub(first).unwrap();

        // 100ms within the 20% jitter, then 200ms capped at 150ms.
        assert!(
            first >= Duration::from_millis(80) && first <= Duration::from_millis(120),
            "{first:?}"
        );
        assert!(
            second >= Duration::from_millis(120) && second <= Duration::from_millis(150),
            "{second:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_retry_after_should_lengthen_the_backoff_up_to_max_retry_delay() {
        let sink = paced_sink("100ms", "5s");

        let start = tokio::time::Instant::now();
        sink.sleep_before_retry(1, "busy", Some(Duration::from_secs(1)))
            .await;
        let honored = start.elapsed();
        sink.sleep_before_retry(1, "busy", Some(Duration::from_secs(3600)))
            .await;
        let capped = start.elapsed().checked_sub(honored).unwrap();

        assert_eq!(honored, Duration::from_secs(1));
        // Past the cap, the wait is drawn from the jitter window that ends at
        // it. The cap itself is a valid draw, and the timer rounds a wait up
        // to the next millisecond, so 5s is included.
        assert!(
            capped >= Duration::from_secs(4) && capped <= Duration::from_secs(5),
            "{capped:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_retry_after_below_the_backoff_should_wait_the_backoff() {
        let sink = paced_sink("100ms", "5s");

        for requested in [Duration::ZERO, Duration::from_millis(10)] {
            let start = tokio::time::Instant::now();
            sink.sleep_before_retry(1, "busy", Some(requested)).await;
            let waited = start.elapsed();

            // The 100ms backoff, within its 20% jitter.
            assert!(
                waited >= Duration::from_millis(80) && waited <= Duration::from_millis(120),
                "Retry-After {requested:?} waited {waited:?}"
            );
        }
    }

    // A refused connection has no HTTP status and must be retried, so a
    // cluster still restarting does not fail open() at once.
    #[tokio::test]
    async fn given_unreachable_cluster_on_open_should_retry_then_report_init_error() {
        let mut config = fast_retry_config(2);
        config.url = "http://127.0.0.1:1".to_string();
        let mut sink = sink_with_config(config);

        let error = sink.open().await.expect_err("nothing listens on port 1");

        let Error::InitError(message) = error else {
            panic!("an exhausted transient failure should be InitError: {error:?}");
        };
        assert!(message.contains("after 2 retries"), "{message}");
    }

    #[tokio::test]
    async fn given_health_check_unavailable_once_should_retry_and_open() {
        let server = MockServer::start().await;
        let mut config = fast_retry_config(2);
        config.url = server.uri();
        let mut sink = sink_with_config(config);

        Mock::given(method("GET"))
            .and(path("/_cluster/health"))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/_cluster/health"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "status": "green" })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("HEAD"))
            .and(path("/iggy_messages"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        sink.open()
            .await
            .expect("a 503 health check should be retried");
    }

    #[test]
    fn given_config_with_url_credentials_should_redact_them_in_debug() {
        let config = OpenSearchSinkConfig {
            url: "https://admin:hunter2@search.example.com:9200".to_string(),
            index: "iggy".to_string(),
            ..Default::default()
        };

        let formatted = format!("{config:?}");

        assert!(!formatted.contains("hunter2"), "{formatted}");
        assert!(formatted.contains("search.example.com"), "{formatted}");
    }

    // A response without `errors` cannot vouch that every item succeeded, so
    // each item is checked.
    #[test]
    fn given_bulk_response_without_errors_field_should_check_each_item() {
        let response = json!({
            "items": [
                { "index": { "_id": "a", "status": 400, "error": { "type": "mapper_parsing_exception", "reason": "bad field" } } }
            ]
        });

        let attempt = parsed(&response, 1).expect("a missing errors field is not malformed");

        assert_eq!(attempt.permanent, [0]);
    }

    // A transform can turn a `json` stream's payload into a FlatBuffer, so the
    // error has to name what arrived, not the stream schema.
    #[test]
    fn given_unsupported_payload_on_json_stream_should_name_the_payload_type() {
        let sink = sink_with_config(base_config());

        let Err(Error::InvalidRecordValue(message)) = sink.prepare_document(
            &topic_metadata(),
            &messages_metadata(),
            message(Payload::FlatBuffer(vec![1, 2, 3])),
        ) else {
            panic!("a FlatBuffer payload should be rejected as invalid");
        };

        assert!(
            message.ends_with(&format!(": {}", Schema::FlatBuffer)),
            "{message}"
        );
    }

    #[test]
    fn given_long_item_reason_should_be_cut_like_a_body() {
        let reason = "x".repeat(MAX_ERROR_BODY_CHARS + 100);
        let response = json!({
            "errors": true,
            "items": [{ "index": { "_id": "a", "status": 400, "error": { "type": "mapper_parsing_exception", "reason": reason } } }]
        });

        let attempt = parsed(&response, 1).expect("well-formed response");
        let failure = attempt
            .first_permanent_failure
            .expect("the rejected item has a reason");

        assert!(
            failure.ends_with(&format!("... ({} bytes in total)", reason.len())),
            "{failure}"
        );
    }

    #[test]
    fn given_offsets_should_display_consecutive_runs_as_ranges() {
        let cases: [(&[u64], &str); 5] = [
            (&[], ""),
            (&[5], "5"),
            (&[3, 4], "3-4"),
            (&[10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 25], "10-19, 25"),
            (&[1, 3, 4, 7], "1, 3-4, 7"),
        ];

        for (offsets, expected) in cases {
            assert_eq!(OffsetRanges(offsets).to_string(), expected);
        }
    }

    #[test]
    fn given_invalid_records_should_name_them_only_when_there_are_some() {
        let none = InvalidRecordsNote {
            count: 0,
            first_reason: None,
        };
        let some = InvalidRecordsNote {
            count: 2,
            first_reason: Some("unsupported payload"),
        };

        assert_eq!(none.to_string(), "");
        assert_eq!(
            some.to_string(),
            ", invalid records: 2, first invalid record: unsupported payload"
        );
    }

    fn metadata_templates() -> Vec<Value> {
        let header_templates = [
            ("iggy_header_data", "string"),
            ("iggy_header_data_date", "date"),
            ("iggy_header_data_long", "long"),
            ("iggy_header_data_double", "double"),
        ]
        .map(|(name, mapping_type)| {
            json!({ name: {
                "path_match": "iggy_headers.*.data",
                "match_mapping_type": mapping_type,
                "mapping": { "type": "keyword" }
            } })
        });
        let string_field_templates = [
            ("iggy_stream_string", "iggy_stream"),
            ("iggy_topic_string", "iggy_topic"),
            ("iggy_message_id_string", "iggy_message_id"),
            ("iggy_checksum_string", "iggy_checksum"),
        ]
        .map(|(name, field)| {
            json!({ name: {
                "path_match": field,
                "match_mapping_type": "*",
                "mapping": {
                    "type": "text",
                    "fields": { "keyword": { "type": "keyword", "ignore_above": 256 } }
                }
            } })
        });
        header_templates
            .into_iter()
            .chain(string_field_templates)
            .collect()
    }

    #[test]
    fn given_no_index_mapping_should_create_index_with_metadata_templates() {
        let body = sink_with_config(base_config())
            .index_creation_body()
            .expect("valid body");

        assert_eq!(
            body,
            Some(json!({ "mappings": { "dynamic_templates": metadata_templates() } }))
        );
    }

    #[test]
    fn given_user_mapping_should_keep_it_and_put_metadata_templates_first() {
        let existing_template =
            json!({ "strings": { "match_mapping_type": "string", "mapping": { "type": "text" } } });
        let mut config = base_config();
        config.index_mapping = Some(json!({
            "settings": { "number_of_shards": 1 },
            "mappings": {
                "properties": { "count": { "type": "integer" } },
                "dynamic_templates": [existing_template]
            }
        }));

        let body = sink_with_config(config)
            .index_creation_body()
            .expect("valid body");

        assert_eq!(
            body,
            Some(json!({
                "settings": { "number_of_shards": 1 },
                "mappings": {
                    "properties": { "count": { "type": "integer" } },
                    "dynamic_templates": ([metadata_templates(), vec![existing_template]].concat())
                }
            }))
        );
    }

    #[test]
    fn given_user_template_with_a_metadata_template_name_should_keep_it_and_not_add_ours() {
        let own_topic_template = json!({ "iggy_topic_string": {
            "path_match": "iggy_topic",
            "match_mapping_type": "*",
            "mapping": { "type": "keyword" }
        } });
        let mut config = base_config();
        config.index_mapping = Some(json!({
            "mappings": { "dynamic_templates": [own_topic_template] }
        }));

        let body = sink_with_config(config)
            .index_creation_body()
            .expect("valid body");

        let mut expected: Vec<Value> = metadata_templates()
            .into_iter()
            .filter(|template| template.get("iggy_topic_string").is_none())
            .collect();
        expected.push(own_topic_template);
        assert_eq!(
            body,
            Some(json!({ "mappings": { "dynamic_templates": expected } }))
        );
    }

    #[test]
    fn given_metadata_disabled_without_mapping_should_send_no_index_body() {
        let mut config = base_config();
        config.include_metadata = Some(false);

        let body = sink_with_config(config)
            .index_creation_body()
            .expect("valid body");

        assert_eq!(body, None);
    }

    #[test]
    fn given_metadata_disabled_with_mapping_should_send_it_unchanged() {
        let mapping = json!({ "mappings": { "properties": { "count": { "type": "integer" } } } });
        let mut config = base_config();
        config.include_metadata = Some(false);
        config.index_mapping = Some(mapping.clone());

        let body = sink_with_config(config)
            .index_creation_body()
            .expect("valid body");

        assert_eq!(body, Some(mapping));
    }

    #[test]
    fn given_malformed_dynamic_templates_should_fail_validation() {
        for mapping in [
            json!([]),
            json!({ "mappings": [] }),
            json!({ "mappings": { "dynamic_templates": {} } }),
        ] {
            let mut config = base_config();
            config.index_mapping = Some(mapping);

            let error = sink_with_config(config)
                .validate_config()
                .expect_err("malformed index_mapping should be rejected");

            assert!(matches!(error, Error::InvalidConfigValue(_)));
        }
    }

    #[tokio::test]
    async fn given_index_creation_should_send_metadata_templates_body() {
        let server = MockServer::start().await;
        let sink = mock_health_sink(&server, "");
        let client = mock_client(&sink);

        Mock::given(method("PUT"))
            .and(path(format!("/{}", sink.config.index)))
            .and(body_json(
                json!({ "mappings": { "dynamic_templates": metadata_templates() } }),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "acknowledged": true })))
            .expect(1)
            .mount(&server)
            .await;

        sink.create_index(&client)
            .await
            .expect("index creation should send the metadata templates");
    }

    #[tokio::test]
    async fn given_concurrent_index_creation_should_not_fail_open() {
        let server = MockServer::start().await;
        let sink = mock_health_sink(&server, "");
        let client = mock_client(&sink);

        Mock::given(method("PUT"))
            .and(path(format!("/{}", sink.config.index)))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "error": {
                    "type": "resource_already_exists_exception",
                    "reason": "index [iggy_messages/abc] already exists"
                },
                "status": 400
            })))
            .expect(1)
            .mount(&server)
            .await;

        sink.create_index(&client)
            .await
            .expect("another instance winning the create race should not fail open()");
    }

    // Only an index that already exists may be treated as created. A rejected
    // mapping must fail open(), or the first bulk request would create the
    // index with dynamic mapping and without the metadata templates.
    #[tokio::test]
    async fn given_rejected_index_mapping_should_fail_index_creation() {
        let server = MockServer::start().await;
        let sink = mock_health_sink(&server, "");
        let client = mock_client(&sink);

        Mock::given(method("PUT"))
            .and(path(format!("/{}", sink.config.index)))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "error": {
                    "type": "mapper_parsing_exception",
                    "reason": "unknown parameter [typo]"
                },
                "status": 400
            })))
            .expect(1)
            .mount(&server)
            .await;

        let error = sink
            .create_index(&client)
            .await
            .expect_err("a rejected mapping should fail index creation");

        assert!(
            matches!(error, Error::PermanentHttpError(_)),
            "a rejected mapping is permanent: {error:?}"
        );
    }

    #[test]
    fn given_error_variants_should_classify_open_time_retryability() {
        assert!(is_transient_error(&Error::HttpRequestFailed(
            "503".to_string()
        )));
        assert!(!is_transient_error(&Error::PermanentHttpError(
            "400".to_string()
        )));
        assert!(!is_transient_error(&Error::InitError(
            "missing".to_string()
        )));
    }

    #[test]
    fn given_url_without_scheme_should_default_to_http() {
        assert_eq!(
            normalize_url(1, "localhost:9200").expect("normalize"),
            "http://localhost:9200"
        );
    }

    #[test]
    fn given_uppercase_scheme_should_be_recognized_not_double_prefixed() {
        assert_eq!(
            normalize_url(1, "HTTPS://localhost:9200").expect("normalize"),
            "https://localhost:9200"
        );
    }

    #[test]
    fn given_scheme_other_than_http_or_https_should_fail_without_echoing_it() {
        for raw in [
            "ftp://localhost:9200",
            "admin:hunter2://x@opensearch.example.com:9200",
            "hunter2://x@opensearch.example.com:9200",
            "my_token://x@opensearch.example.com:9200",
            "\"https://opensearch.example.com:9200\"",
        ] {
            let error = normalize_url(1, raw).expect_err("the URL should be rejected");

            assert!(
                matches!(
                    &error,
                    Error::Connection(message)
                        if message == "Invalid OpenSearch URL: unsupported scheme, expected http or https"
                ),
                "{raw}: {error}"
            );
        }
    }

    #[test]
    fn given_url_with_query_and_fragment_should_strip_them_and_keep_the_base_path() {
        assert_eq!(
            normalize_url(1, "https://localhost:9200/opensearch?foo=bar#section")
                .expect("normalize"),
            "https://localhost:9200/opensearch"
        );
    }

    // A reverse proxy exposing OpenSearch under a subpath is a supported
    // topology: the transport joins every request path onto this base.
    #[test]
    fn given_url_with_base_path_should_preserve_it() {
        assert_eq!(
            normalize_url(1, "https://proxy.example.com/opensearch/").expect("normalize"),
            "https://proxy.example.com/opensearch"
        );
    }

    #[test]
    fn given_root_url_should_normalize_to_bare_origin() {
        assert_eq!(
            normalize_url(1, "https://localhost:9200/").expect("normalize"),
            "https://localhost:9200"
        );
    }

    #[test]
    fn given_blank_url_should_fail_normalization() {
        assert!(matches!(normalize_url(1, "   "), Err(Error::Connection(_))));
    }

    #[test]
    fn given_malformed_url_should_fail_normalization() {
        let error = normalize_url(1, "http://[::1")
            .expect_err("an unterminated IPv6 literal should not parse");

        assert!(matches!(error, Error::Connection(_)));
    }

    #[test]
    fn given_credentials_embedded_in_url_should_fail_normalization() {
        let error = normalize_url(1, "https://admin:hunter2@opensearch.example.com:9200")
            .expect_err("embedded credentials should be rejected");

        assert!(matches!(error, Error::InvalidConfigValue(_)));
    }

    #[test]
    fn given_username_only_embedded_in_url_should_fail_normalization() {
        let error = normalize_url(1, "https://admin@opensearch.example.com:9200")
            .expect_err("embedded username without a password should still be rejected");

        assert!(matches!(error, Error::InvalidConfigValue(_)));
    }

    #[test]
    fn given_credentials_that_parse_outside_the_userinfo_should_fail_normalization() {
        for raw in [
            "https:/admin:hunter2@opensearch.example.com:9200",
            "https://admin:/hunter2@opensearch.example.com:9200",
            "https://admin:12/hunter2@opensearch.example.com:9200",
            "https://AbC/hunter2@opensearch.example.com:9200",
            "https://admin:1234?hunter2@opensearch.example.com:9200",
            "https://admin:1234#hunter2@opensearch.example.com:9200",
            "https://admin?hunter2@opensearch.example.com:9200",
            "https://admin:hunter2x/@opensearch.example.com:9200",
            "https://opensearch.example.com:9200/?owner=a@b",
        ] {
            let error = normalize_url(1, raw).expect_err("an '@' in the URL should be rejected");

            assert!(
                matches!(&error, Error::InvalidConfigValue(message) if message.contains("must not contain '@'")),
                "{raw}: {error}"
            );
            assert!(!format!("{error}").contains("hunter2"), "{raw}: {error}");
        }
    }

    #[test]
    fn given_percent_encoded_at_sign_in_base_path_should_normalize() {
        assert_eq!(
            normalize_url(1, "https://proxy.example.com/team%40search").expect("normalize"),
            "https://proxy.example.com/team%40search"
        );
    }

    #[test]
    fn given_url_hosts_should_detect_only_loopback_ones() {
        let cases = [
            ("http://localhost:9200", true),
            ("http://LOCALHOST:9200", true),
            ("http://127.0.0.1:9200", true),
            ("http://[::1]:9200", true),
            ("http://opensearch.prod:9200", false),
            ("http://10.0.0.5:9200", false),
            ("http://[2001:db8::1]:9200", false),
        ];
        for (url, loopback) in cases {
            let url = Url::parse(url).expect("a valid URL");
            let host = url.host().expect("a URL with a host");

            assert_eq!(is_loopback_host(&host), loopback, "url: {url}");
        }
    }

    // An uppercase scheme is still explicit, matching
    // normalize_url's case-insensitive scheme detection.
    #[test]
    fn given_uppercase_http_scheme_should_be_reported_as_explicit() {
        assert_eq!(
            explicit_http_scheme_hint("HTTP://host:9200"),
            "explicit http://"
        );
    }

    #[test]
    fn given_lowercase_http_scheme_should_be_reported_as_explicit() {
        assert_eq!(
            explicit_http_scheme_hint("http://host:9200"),
            "explicit http://"
        );
    }

    #[test]
    fn given_schemeless_url_should_be_reported_as_implicit() {
        assert_eq!(explicit_http_scheme_hint("host:9200"), "implicit http://");
    }

    #[test]
    fn given_refresh_booleans_from_env_overrides_should_deserialize() {
        assert_eq!(
            serde_json::from_value::<RefreshPolicy>(json!(true)).unwrap(),
            RefreshPolicy::True
        );
        assert_eq!(
            serde_json::from_value::<RefreshPolicy>(json!(false)).unwrap(),
            RefreshPolicy::False
        );
    }

    #[test]
    fn given_unknown_refresh_value_should_be_rejected() {
        for value in [json!("sometimes"), json!(1), json!(null)] {
            assert!(serde_json::from_value::<RefreshPolicy>(value).is_err());
        }
    }

    #[test]
    fn given_refresh_wire_values_should_deserialize_to_the_matching_variant() {
        assert_eq!(
            serde_json::from_str::<RefreshPolicy>("\"true\"").unwrap(),
            RefreshPolicy::True
        );
        assert_eq!(
            serde_json::from_str::<RefreshPolicy>("\"false\"").unwrap(),
            RefreshPolicy::False
        );
        assert_eq!(
            serde_json::from_str::<RefreshPolicy>("\"wait_for\"").unwrap(),
            RefreshPolicy::WaitFor
        );
    }

    #[test]
    fn given_debug_formatted_config_should_redact_password() {
        let mut config = base_config();
        config.username = Some("admin".to_string());
        config.password = Some(SecretString::from("hunter2"));

        let rendered = format!("{config:?}");

        assert!(!rendered.contains("hunter2"), "{rendered}");
        assert!(rendered.contains("admin"), "{rendered}");
    }

    #[test]
    fn given_debug_formatted_sink_should_redact_password() {
        let mut config = base_config();
        config.username = Some("admin".to_string());
        config.password = Some(SecretString::from("hunter2"));

        let rendered = format!("{:?}", sink_with_config(config));

        assert!(!rendered.contains("hunter2"), "{rendered}");
    }

    // Formatting an unopened sink never touches `client`
    // (it's `None`), so it can't catch a leak coming from inside the
    // `OpenSearch` client itself. Install a real authenticated client, as
    // `open()` would, before formatting.
    #[test]
    fn given_debug_formatted_sink_with_open_client_should_redact_password() {
        let mut config = base_config();
        config.username = Some("admin".to_string());
        config.password = Some(SecretString::from("hunter2"));
        let mut sink = sink_with_config(config);
        sink.client = Some(mock_client(&sink));

        let rendered = format!("{sink:?}");

        assert!(!rendered.contains("hunter2"), "{rendered}");
    }

    #[test]
    fn given_document_id_field_configured_should_appear_in_debug_output() {
        let mut config = base_config();
        config.document_id_field = Some("order_id".to_string());

        let rendered = format!("{:?}", sink_with_config(config));

        assert!(rendered.contains("document_id_field"), "{rendered}");
        assert!(rendered.contains("order_id"), "{rendered}");
    }

    // Debug can run before open() ever validates the URL.
    #[test]
    fn given_debug_formatted_sink_with_url_credentials_should_redact_them() {
        for url in [
            "https://admin:hunter2@opensearch.example.com:9200",
            "admin:hunter2://x@opensearch.example.com:9200",
        ] {
            let mut config = base_config();
            config.url = url.to_string();

            let rendered = format!("{:?}", sink_with_config(config));

            assert!(!rendered.contains("hunter2"), "{rendered}");
            assert!(rendered.contains("opensearch.example.com"), "{rendered}");
        }
    }

    #[test]
    fn given_url_without_credentials_should_be_unchanged() {
        assert_eq!(
            redact_url_credentials("https://opensearch.example.com:9200/path"),
            "https://opensearch.example.com:9200/path"
        );
        assert_eq!(
            redact_url_credentials("ftp://opensearch.example.com:9200"),
            "ftp://opensearch.example.com:9200"
        );
    }

    #[test]
    fn given_url_with_credentials_should_redact_them() {
        assert_eq!(
            redact_url_credentials("https://admin:hunter2@opensearch.example.com:9200/path"),
            "https://opensearch.example.com:9200/path"
        );
        assert_eq!(
            redact_url_credentials("HTTPS://admin:hunter2@opensearch.example.com:9200/path"),
            "HTTPS://opensearch.example.com:9200/path"
        );
    }

    #[test]
    fn given_password_with_an_unencoded_slash_should_hide_everything_before_the_host() {
        for (raw, expected) in [
            (
                "https://admin:hun/ter2@opensearch.example.com:9200/path",
                "https://[REDACTED]@opensearch.example.com:9200/path",
            ),
            (
                "admin:hu@n/ter2@opensearch.example.com:9200",
                "[REDACTED]@opensearch.example.com:9200",
            ),
        ] {
            let redacted = redact_url_credentials(raw);

            assert_eq!(redacted, expected);
            assert!(!redacted.contains("ter2"), "{redacted}");
        }
    }

    #[test]
    fn given_schemeless_url_with_credentials_should_redact_them() {
        assert_eq!(
            redact_url_credentials("admin:hunter2@opensearch.example.com:9200"),
            "opensearch.example.com:9200"
        );
    }

    #[test]
    fn given_scheme_separator_inside_schemeless_credentials_should_redact_them() {
        for raw in [
            "admin:hunter2://x@opensearch.example.com:9200",
            "hunter2://x@opensearch.example.com:9200",
            "my_token://x@opensearch.example.com:9200",
        ] {
            assert_eq!(
                redact_url_credentials(raw),
                "[REDACTED]@opensearch.example.com:9200"
            );
        }
    }

    #[test]
    fn given_toml_config_should_deserialize_password_into_secret() {
        let config: OpenSearchSinkConfig = toml::from_str(
            r#"
            url = "http://localhost:9200"
            index = "iggy_messages"
            username = "admin"
            password = "hunter2"
            refresh = "wait_for"
            "#,
        )
        .expect("config should deserialize");

        assert_eq!(
            config
                .password
                .as_ref()
                .map(|password| password.expose_secret().to_string()),
            Some("hunter2".to_string())
        );
        assert_eq!(config.refresh, Some(RefreshPolicy::WaitFor));
    }
}
