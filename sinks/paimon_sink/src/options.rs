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
use std::num::NonZeroUsize;

use paimon::spec::CoreOptions;
use paimon::table::{Table, normalize_global_index_type};
use paimon::vindex::is_vindex_index_type;
use paimon::{Error, Result};
use url::Url;

const MANIFEST_CODECS: &[&str] = &[
    "zstd",
    "zstandard",
    "null",
    "none",
    "uncompressed",
    "deflate",
    "snappy",
    "bzip2",
    "xz",
];
const PARQUET_CODECS: &[&str] = &[
    "none",
    "uncompressed",
    "snappy",
    "gzip",
    "gz",
    "lz4",
    "lz4_raw",
    "zstd",
];

// Paimon 0.5.0 defers these checks until it opens a file or commits a batch.
// Fail before polling so a bad table option cannot cause repeated writes.
pub async fn validate(table: &Table) -> Result<()> {
    let options = table.schema().core_options();
    if let Some(path) = options.data_file_path_directory()
        && !is_local_directory(path)
    {
        return Err(invalid(format!(
            "data-file.path-directory must be local, got {path:?}"
        )));
    }
    validate_external_paths(table.schema().options())?;
    validate_parquet(table)?;
    validate_codec(
        "manifest.compression",
        options.manifest_compression(),
        MANIFEST_CODECS,
    )?;
    if options.write_only()? {
        return Ok(());
    }
    match table.new_compact_builder().new_planner() {
        Ok(_) => {
            let _parallelism = options.write_compaction_parallelism()?;
            // The executor and its Parquet reader are created only after publication.
            let _buffer_size = options.write_buffer_size()?;
            let _reader = table.new_read_builder().new_read()?;
            let _filter_index = options.parquet_filter_column_index_enabled()?;
        }
        // Paimon skips automatic compaction for these table modes.
        Err(Error::Unsupported { .. }) => {}
        Err(error) => return Err(error),
    }
    validate_auto_indexes(table).await
}

fn validate_external_paths(values: &HashMap<String, String>) -> Result<()> {
    const PATHS: &str = "data-file.external-paths";
    const WEIGHTS: &str = "data-file.external-paths.weights";
    // ExternalPathProvider parses weights even for inactive paths.
    let mut weight_count = 0_usize;
    if let Some(weights) = values.get(WEIGHTS) {
        let mut total = 0_u64;
        for raw in weights.trim_end_matches(',').split(',') {
            let Ok(weight @ 1..) = raw.trim().parse::<i32>() else {
                return Err(invalid(format!("{WEIGHTS} must contain positive integers")));
            };
            total = total
                .checked_add(u64::from(weight.cast_unsigned()))
                .ok_or_else(|| invalid(format!("{WEIGHTS} overflow")))?;
            weight_count += 1;
        }
    }

    let Some(paths) = values.get(PATHS).filter(|paths| !paths.is_empty()) else {
        return Ok(());
    };
    let strategy = values
        .get("data-file.external-paths.strategy")
        .map(|value| value.to_ascii_lowercase());
    let scheme = match strategy.as_deref() {
        None | Some("none") => return Ok(()),
        Some("specific-fs") => {
            let required = "data-file.external-paths.specific-fs";
            Some(
                values
                    .get(required)
                    .ok_or_else(|| invalid(format!("{required} is required")))?,
            )
        }
        Some("round-robin" | "weight-robin" | "entropy-inject") => None,
        Some(other) => return Err(invalid(format!("Unsupported {PATHS}.strategy: {other}"))),
    };

    let mut roots = 0_usize;
    for path in paths.trim_end_matches(',').split(',').map(str::trim) {
        let uri = Url::parse(path)
            .map_err(|_| invalid(format!("{PATHS} requires a URI scheme: {path:?}")))?;
        if scheme.is_some_and(|scheme| !uri.scheme().eq_ignore_ascii_case(scheme)) {
            continue;
        }
        if !is_local_file_uri(path, &uri) {
            return Err(invalid(format!(
                "{PATHS} requires a local file:/ URI without a host, got {path:?}"
            )));
        }
        roots += 1;
    }
    if roots == 0 {
        return Err(invalid(format!(
            "{PATHS} must select at least one local path"
        )));
    }
    if strategy.as_deref() == Some("weight-robin")
        && roots > 1
        && weight_count != 0
        && weight_count != roots
    {
        return Err(invalid(format!(
            "{WEIGHTS} count must match selected external paths"
        )));
    }
    Ok(())
}

fn is_local_directory(path: &str) -> bool {
    if path
        .split_once(':')
        .is_some_and(|(scheme, _)| !scheme.contains('/'))
    {
        return Url::parse(path).is_ok_and(|uri| is_local_file_uri(path, &uri));
    }
    !path.starts_with("//") || path.starts_with("///")
}

fn is_local_file_uri(path: &str, uri: &Url) -> bool {
    let trimmed = path.trim_end_matches('/');
    // Paimon's LocalFs strips lowercase `file:/` literally and ignores URL hosts.
    uri.scheme() == "file"
        && uri.host_str().is_none()
        && (trimmed.starts_with("file:///")
            || (trimmed.starts_with("file:/") && !trimmed.starts_with("file://")))
}

fn validate_parquet(table: &Table) -> Result<()> {
    let options = table.schema().core_options();
    validate_codec(
        "file.compression",
        options.file_compression(),
        PARQUET_CODECS,
    )?;
    let _page_index = options.parquet_write_page_index_enabled()?;
    let values = table.schema().options();
    if let Some(size) = values.get("file.block-size") {
        // Paimon's private file_block_size uses the same size parser as write_buffer_size.
        let buffer = HashMap::from([("write-buffer-size".to_owned(), size.clone())]);
        let _block_size = CoreOptions::new(&buffer).write_buffer_size().map_err(|_| {
            invalid(format!(
                "file.block-size must be a positive memory size, got {size:?}"
            ))
        })?;
    }

    for (key, value) in values {
        match key.as_str() {
            "parquet.block.size" if values.contains_key("file.block-size") => {}
            "parquet.block.size"
            | "parquet.page.size"
            | "parquet.dictionary.page.size"
            | "parquet.page.row.count.limit"
            | "parquet.page.size.row.check.min" => {
                let _size = value.trim().parse::<NonZeroUsize>().map_err(|_| {
                    invalid(format!("{key} must be a positive integer, got {value:?}"))
                })?;
            }
            "metadata.stats-keep-first-n-columns" if value.parse::<i32>().is_err() => {
                return Err(invalid(format!("{key} must be an integer, got {value:?}")));
            }
            "metadata.stats-mode" => validate_stats_mode(key, value)?,
            "parquet.enable.dictionary" => validate_dictionary(key, value)?,
            _ if key.starts_with("parquet.enable.dictionary#") => validate_dictionary(key, value)?,
            _ => {}
        }
    }
    for field in table.schema().fields() {
        let key = format!("fields.{}.stats-mode", field.name());
        if let Some(value) = values.get(&key) {
            validate_stats_mode(&key, value)?;
        }
    }
    Ok(())
}

fn validate_codec(key: &str, value: &str, codecs: &[&str]) -> Result<()> {
    if codecs.iter().any(|codec| value.eq_ignore_ascii_case(codec)) {
        return Ok(());
    }
    Err(invalid(format!(
        "{key} must be one of {}, got {value:?}",
        codecs.join(", ")
    )))
}

fn validate_dictionary(key: &str, value: &str) -> Result<()> {
    if let Some((_, path)) = key.split_once('#')
        && path.split('.').any(str::is_empty)
    {
        return Err(invalid(format!(
            "{key} requires a nonempty Parquet column path"
        )));
    }
    let flag = value.trim();
    if !flag.eq_ignore_ascii_case("true") && !flag.eq_ignore_ascii_case("false") {
        return Err(invalid(format!(
            "{key} must be true or false, got {value:?}"
        )));
    }
    Ok(())
}

fn validate_stats_mode(key: &str, value: &str) -> Result<()> {
    let mode = value.trim().to_ascii_lowercase();
    if matches!(mode.as_str(), "none" | "counts" | "full")
        || mode
            .strip_prefix("truncate(")
            .and_then(|length| length.strip_suffix(')'))
            .is_some_and(|length| length.parse::<NonZeroUsize>().is_ok())
    {
        return Ok(());
    }
    Err(invalid(format!(
        "{key} must be none, counts, full or truncate(N) with N > 0, got {value:?}"
    )))
}

async fn validate_auto_indexes(table: &Table) -> Result<()> {
    let options = table.schema().core_options();
    for kind in options.global_index_types() {
        if kind != "vector" && normalize_global_index_type(&kind).is_none() {
            return Err(invalid(format!("Unsupported global index type: {kind}")));
        }
    }
    // The public builder validates before resolving its input. Pin an empty view
    // so opening a populated table never creates index files.
    let empty = table.copy_with_pinned_snapshot(None);
    let values = table.schema().options();
    let mut owners = HashMap::new();
    for family in ["btree", "bitmap", "multivalue", "fm", "full-text", "vector"] {
        let columns = if family == "vector" {
            options.vector_index_columns()
        } else {
            options.global_index_columns(family)
        };
        for column in columns {
            if column.is_empty() {
                return Err(invalid(format!(
                    "global-index.{family}.index-columns contains an empty column"
                )));
            }
            if let Some(previous) = owners.insert(column.clone(), family) {
                if previous == family {
                    return Err(invalid(format!(
                        "global-index.{family}.index-columns contains duplicate column {column:?}"
                    )));
                }
                return Err(invalid(format!(
                    "Column {column:?} belongs to multiple global indexes: {previous}, {family}"
                )));
            }
            let mut builder = empty.new_global_index_build_builder();
            let (index, mut resolved, declared_kind) = if family == "vector" {
                let vector = options.vector_index_options(None, &column, true)?;
                let kind = vector.index_type.ok_or_else(|| {
                    invalid(format!("Missing vector index type for column {column:?}"))
                })?;
                let normalized = normalize_global_index_type(&kind)
                    .filter(|normalized| is_vindex_index_type(normalized))
                    .ok_or_else(|| {
                        invalid(format!(
                            "Unsupported vector index type for {column}: {kind}"
                        ))
                    })?;
                let declared_prefix = (kind != normalized).then(|| format!("{kind}."));
                (
                    builder.with_index_type(normalized),
                    vector.options,
                    declared_prefix,
                )
            } else {
                (
                    builder.with_index_type(family),
                    options.global_index_options(family, &column)?,
                    None,
                )
            };
            // CoreOptions already merged table defaults and column overrides.
            if let Some(path) = resolved.get("global-index.external-path")
                && !is_local_index_root(path)
            {
                return Err(invalid(format!(
                    "global-index.external-path must be an absolute local path or local file:/ URI, got {path:?}"
                )));
            }
            validate_index_compaction(&resolved)?;
            resolved.retain(|key, value| values.get(key) != Some(value));
            // Paimon 0.5.0 keeps declaration key casing in resolved options; any remaining
            // non-lowercase prefix fails later during vindex shard builds.
            if let Some(prefix) = declared_kind
                && resolved.keys().any(|key| key.starts_with(&prefix))
            {
                return Err(invalid(format!(
                    "Unsupported vector index type for {column}: {}",
                    prefix.trim_end_matches('.')
                )));
            }
            let _messages = index
                .with_index_column(&column)
                .with_options(resolved)
                .build()
                .await?;
        }
    }
    Ok(())
}

fn is_local_index_root(path: &str) -> bool {
    let root = path.trim_end_matches('/');
    (root.starts_with('/') || root.starts_with("file:/")) && is_local_directory(path)
}

fn validate_index_compaction(options: &HashMap<String, String>) -> Result<()> {
    for (key, minimum) in [
        ("global-index.num-sorted-run.compaction-trigger", 1),
        ("global-index.compaction.size-ratio", 0),
        ("global-index.compaction.max-size-amplification-percent", 0),
    ] {
        if let Some(value) = options.get(key)
            && !value.parse::<i32>().is_ok_and(|number| number >= minimum)
        {
            return Err(invalid(format!(
                "{key} must be an integer of at least {minimum}, got {value:?}"
            )));
        }
    }
    Ok(())
}

const fn invalid(message: String) -> Error {
    Error::ConfigInvalid { message }
}
