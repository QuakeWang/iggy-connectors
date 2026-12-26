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

//! Tracks which partition offsets a Paimon table already holds via snapshot properties.

use std::collections::{BTreeMap, HashMap};
use std::fmt;

use iggy_connector_sdk::{ConsumedMessage, Error, FlushPartition, TopicMetadata};
use paimon::catalog::Identifier;
use paimon::spec::CommitKind;
use paimon::table::Table;
use tokio::sync::Mutex;
use tracing::{debug, warn};

use crate::write_error;

const MAX_SNAPSHOT_LIST_ATTEMPTS: usize = 3;
const SINK_ID_PROPERTY: &str = "iggy.sink-id";
const STREAM_PROPERTY: &str = "iggy.stream";
const TOPIC_PROPERTY: &str = "iggy.topic";
const PARTITION_ID_PROPERTY: &str = "iggy.partition-id";
const FIRST_OFFSET_PROPERTY: &str = "iggy.first-offset";
const LAST_OFFSET_PROPERTY: &str = "iggy.last-offset";
const LAST_MESSAGE_ID_PROPERTY: &str = "iggy.last-message-id";
const LAST_TIMESTAMP_PROPERTY: &str = "iggy.last-timestamp";
const OFFSET_RANGES_PROPERTY: &str = "iggy.offset-ranges";

#[derive(Debug, Clone, Copy)]
pub struct BatchOrigin<'a> {
    pub stream: &'a str,
    pub topic: &'a str,
    pub partition_id: u32,
}

impl fmt::Display for BatchOrigin<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}/{} partition_id={}",
            self.stream, self.topic, self.partition_id
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LastMessage {
    pub offset: u64,
    pub id: u128,
    pub timestamp: u64,
}

impl From<&ConsumedMessage> for LastMessage {
    fn from(message: &ConsumedMessage) -> Self {
        Self {
            offset: message.offset,
            id: message.id,
            timestamp: message.timestamp,
        }
    }
}

impl LastMessage {
    fn from_properties(properties: &HashMap<String, String>) -> Option<Self> {
        Some(Self {
            offset: properties.get(LAST_OFFSET_PROPERTY)?.parse().ok()?,
            id: properties.get(LAST_MESSAGE_ID_PROPERTY)?.parse().ok()?,
            timestamp: properties.get(LAST_TIMESTAMP_PROPERTY)?.parse().ok()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Append {
    first: u64,
    last: LastMessage,
    ranges: Vec<(u64, u64)>,
}

impl Append {
    pub fn from_messages(offsets: impl IntoIterator<Item = u64>, last: LastMessage) -> Self {
        let mut ranges: Vec<(u64, u64)> = Vec::new();
        for offset in offsets {
            match ranges.last_mut() {
                Some((_, end)) if end.checked_add(1) == Some(offset) => *end = offset,
                _ => ranges.push((offset, offset)),
            }
        }
        let first = ranges.first().map_or(last.offset, |(start, _)| *start);
        if ranges.is_empty() {
            ranges.push((first, last.offset));
        }
        Self {
            first,
            last,
            ranges,
        }
    }

    pub fn merge(&mut self, next: Self) {
        for (start, end) in next.ranges {
            match self.ranges.last_mut() {
                Some((_, prev_end)) if prev_end.checked_add(1) == Some(start) => *prev_end = end,
                _ => self.ranges.push((start, end)),
            }
        }
        self.last = next.last;
    }

    fn merge_same_last(&mut self, other: &Self) {
        debug_assert_eq!(self.last, other.last);
        self.ranges.extend_from_slice(&other.ranges);
        self.ranges.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(self.ranges.len());
        for (start, end) in self.ranges.drain(..) {
            match merged.last_mut() {
                Some((_, prev_end)) if start <= prev_end.saturating_add(1) => {
                    *prev_end = (*prev_end).max(end);
                }
                _ => merged.push((start, end)),
            }
        }
        self.first = merged.first().map_or(self.last.offset, |(start, _)| *start);
        self.ranges = merged;
    }

    fn from_properties(properties: &HashMap<String, String>) -> Option<Self> {
        let first = properties.get(FIRST_OFFSET_PROPERTY)?.parse().ok()?;
        let last = LastMessage::from_properties(properties)?;
        if first > last.offset {
            return None;
        }
        let ranges = match properties.get(OFFSET_RANGES_PROPERTY) {
            Some(raw) => parse_offset_ranges(raw, first, last.offset)?,
            None => vec![(first, last.offset)],
        };
        Some(Self {
            first,
            last,
            ranges,
        })
    }

    fn is_contiguous(&self) -> bool {
        self.ranges.len() == 1 && self.ranges[0] == (self.first, self.last.offset)
    }
}

pub fn snapshot_properties(
    sink_id: &str,
    origin: &BatchOrigin<'_>,
    append: &Append,
) -> HashMap<String, String> {
    let mut properties = HashMap::from([
        (SINK_ID_PROPERTY.to_owned(), sink_id.to_owned()),
        (STREAM_PROPERTY.to_owned(), origin.stream.to_owned()),
        (TOPIC_PROPERTY.to_owned(), origin.topic.to_owned()),
        (
            PARTITION_ID_PROPERTY.to_owned(),
            origin.partition_id.to_string(),
        ),
        (FIRST_OFFSET_PROPERTY.to_owned(), append.first.to_string()),
        (
            LAST_OFFSET_PROPERTY.to_owned(),
            append.last.offset.to_string(),
        ),
        (
            LAST_MESSAGE_ID_PROPERTY.to_owned(),
            append.last.id.to_string(),
        ),
        (
            LAST_TIMESTAMP_PROPERTY.to_owned(),
            append.last.timestamp.to_string(),
        ),
    ]);
    if !append.is_contiguous() {
        let encoded = append
            .ranges
            .iter()
            .map(|(start, end)| format!("{start}-{end}"))
            .collect::<Vec<_>>()
            .join(",");
        let _: Option<_> = properties.insert(OFFSET_RANGES_PROPERTY.to_owned(), encoded);
    }
    properties
}

fn parse_offset_ranges(raw: &str, first: u64, last: u64) -> Option<Vec<(u64, u64)>> {
    let mut ranges: Vec<(u64, u64)> = Vec::new();
    for token in raw.split(',') {
        let (start, end) = token.split_once('-')?;
        let start = start.parse::<u64>().ok()?;
        let end = end.parse::<u64>().ok()?;
        if start > end {
            return None;
        }
        if let Some(&(_, prev_end)) = ranges.last()
            && start <= prev_end
        {
            return None;
        }
        ranges.push((start, end));
    }
    (ranges.first().map(|(start, _)| *start) == Some(first)
        && ranges.last().map(|(_, end)| *end) == Some(last))
    .then_some(ranges)
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct PartitionKey {
    stream: String,
    topic: String,
    partition_id: u32,
}

impl From<&BatchOrigin<'_>> for PartitionKey {
    fn from(origin: &BatchOrigin<'_>) -> Self {
        Self {
            stream: origin.stream.to_owned(),
            topic: origin.topic.to_owned(),
            partition_id: origin.partition_id,
        }
    }
}

impl PartitionKey {
    fn from_properties(properties: &HashMap<String, String>, sink_id: &str) -> Option<Self> {
        if properties.get(SINK_ID_PROPERTY).map(String::as_str) != Some(sink_id) {
            return None;
        }
        Some(Self {
            stream: properties.get(STREAM_PROPERTY)?.clone(),
            topic: properties.get(TOPIC_PROPERTY)?.clone(),
            partition_id: properties.get(PARTITION_ID_PROPERTY)?.parse().ok()?,
        })
    }
}

#[derive(Debug, Default)]
struct Appends {
    by_last: BTreeMap<u64, Append>,
}

impl Appends {
    fn record(&mut self, append: Append) {
        let last = append.last.offset;
        match self.by_last.get_mut(&last) {
            Some(existing) if existing.last == append.last => existing.merge_same_last(&append),
            _ => {
                let _: Option<_> = self.by_last.insert(last, append);
            }
        }
    }
}

#[derive(Debug, Default)]
struct TableHistory {
    loaded: bool,
    snapshot_id: Option<i64>,
    partitions: HashMap<PartitionKey, Appends>,
}

impl TableHistory {
    fn evaluate(&self, key: &PartitionKey, messages: &[ConsumedMessage]) -> Prefix {
        self.partitions
            .get(key)
            .map_or(Prefix::Held(0), |appends| held_prefix(messages, appends))
    }

    fn apply(
        &mut self,
        key: &PartitionKey,
        origin: &BatchOrigin<'_>,
        table: &Identifier,
        messages: &[ConsumedMessage],
        prefix: Prefix,
    ) -> usize {
        match prefix {
            Prefix::Held(held) => held,
            Prefix::NewHistory => {
                warn!(
                    "Paimon table {table} holds other messages at the offsets of the batch ({origin}), so the partition has a new history. Appending every message of the batch"
                );
                if let Some(appends) = self.partitions.get_mut(key) {
                    appends.by_last.clear();
                }
                0
            }
            Prefix::Unproven => {
                warn!(
                    "Paimon table {table} holds messages between offset: {} and offset: {} ({origin}), but the batch carries no message that proves which ones. Appending every message of the batch, which can append some twice",
                    messages[0].offset,
                    messages[messages.len() - 1].offset,
                );
                0
            }
        }
    }
}

#[derive(Debug)]
pub struct HeldMessages {
    pub(super) sink_id: String,
    state: Mutex<TableHistory>,
}

impl HeldMessages {
    pub fn new(sink_id: String) -> Self {
        Self {
            sink_id,
            state: Mutex::default(),
        }
    }

    pub async fn held_count(
        &self,
        origin: &BatchOrigin<'_>,
        table: &Table,
        messages: &[ConsumedMessage],
        commit_lock: &Mutex<()>,
    ) -> Result<usize, Error> {
        let key = PartitionKey::from(origin);
        let cached = {
            let state = self.state.lock().await;
            if state.loaded && state.evaluate(&key, messages) == Prefix::Held(0) {
                return Ok(0);
            }
            state.loaded.then_some(state.snapshot_id)
        };
        if let Some(snapshot_id) = cached
            && latest_snapshot_id(table).await? == snapshot_id
        {
            let mut state = self.state.lock().await;
            if state.loaded && state.snapshot_id == snapshot_id {
                let prefix = state.evaluate(&key, messages);
                return Ok(state.apply(&key, origin, table.identifier(), messages, prefix));
            }
        }

        // Serialize reloads with local commits. Another partition may already have refreshed the table.
        let _guard = commit_lock.lock().await;
        let (loaded, snapshot_id) = {
            let state = self.state.lock().await;
            (state.loaded, state.snapshot_id)
        };
        let mut state = if loaded && latest_snapshot_id(table).await? == snapshot_id {
            self.state.lock().await
        } else {
            let history = load_table_history(table, &self.sink_id).await?;
            let mut state = self.state.lock().await;
            *state = history;
            state
        };
        let prefix = state.evaluate(&key, messages);
        Ok(state.apply(&key, origin, table.identifier(), messages, prefix))
    }

    pub async fn committed(
        &self,
        origin: &BatchOrigin<'_>,
        append: Append,
        append_snapshot_id: Option<i64>,
        latest_snapshot_id: Option<i64>,
    ) {
        let mut state = self.state.lock().await;
        let contiguous = state.loaded
            && match (state.snapshot_id, append_snapshot_id) {
                (None, Some(1)) => true,
                (Some(prev), Some(id)) => prev.checked_add(1) == Some(id),
                _ => false,
            };
        if !contiguous {
            // An intervening snapshot could have overwritten any partition.
            *state = TableHistory::default();
            return;
        }
        state
            .partitions
            .entry(PartitionKey::from(origin))
            .or_default()
            .record(append);
        state.snapshot_id = latest_snapshot_id.or(append_snapshot_id);
    }

    pub async fn forget(&self) {
        *self.state.lock().await = TableHistory::default();
    }

    pub async fn flushed(&self, topic_metadata: &TopicMetadata, partitions: &[FlushPartition]) {
        if partitions.is_empty() {
            return;
        }
        let mut key = PartitionKey {
            stream: topic_metadata.stream.clone(),
            topic: topic_metadata.topic.clone(),
            partition_id: 0,
        };
        let mut state = self.state.lock().await;
        for partition in partitions {
            key.partition_id = partition.partition_id;
            if let Some(appends) = state.partitions.get_mut(&key) {
                appends.by_last.retain(|&last, _| last > partition.offset);
            }
        }
    }
}

async fn latest_snapshot_id(table: &Table) -> Result<Option<i64>, Error> {
    let snapshots = table.snapshot_manager();
    // List first so a concurrent append can advance the hint without making it look stale.
    let dir_max = snapshots
        .list_all_ids()
        .await
        .map_err(|error| write_error(&error, Error::WriteFailure))?
        .last()
        .copied();
    let hint_latest = snapshots
        .get_latest_snapshot_id()
        .await
        .map_err(|error| write_error(&error, Error::WriteFailure))?;
    ensure_latest_hint_consistent(table.identifier(), dir_max, hint_latest)?;
    Ok(dir_max.max(hint_latest))
}

fn ensure_latest_hint_consistent(
    table: &Identifier,
    dir_max: Option<i64>,
    hint_latest: Option<i64>,
) -> Result<(), Error> {
    if let (Some(hint), Some(max)) = (hint_latest, dir_max)
        && hint < max
    {
        return Err(Error::WriteFailure(format!(
            "Paimon table {table} LATEST hint ({hint}) lags behind snapshot {max} across a missing snapshot"
        )));
    }
    Ok(())
}

async fn consistent_snapshot_ids<F>(
    table: &Identifier,
    mut read: impl FnMut() -> F,
) -> Result<Option<Vec<i64>>, Error>
where
    F: Future<Output = paimon::Result<(Vec<i64>, Option<i64>)>>,
{
    for _ in 0..MAX_SNAPSHOT_LIST_ATTEMPTS {
        let (ids, hint_latest) = read()
            .await
            .map_err(|error| write_error(&error, Error::WriteFailure))?;
        let dir_max = ids.last().copied();
        ensure_latest_hint_consistent(table, dir_max, hint_latest)?;
        if hint_latest == dir_max {
            return Ok(Some(ids));
        }
    }
    // A concurrent OVERWRITE may be missing from every list we read.
    Ok(None)
}

async fn load_table_history(table: &Table, sink_id: &str) -> Result<TableHistory, Error> {
    debug!(
        "Loading snapshot history for Paimon table {}",
        table.identifier()
    );
    let snapshots = table.snapshot_manager();
    let Some(ids) = consistent_snapshot_ids(table.identifier(), || async {
        let ids = snapshots.list_all_ids().await?;
        let hint_latest = snapshots.get_latest_snapshot_id().await?;
        Ok((ids, hint_latest))
    })
    .await?
    else {
        return Ok(TableHistory::default());
    };
    let mut history = TableHistory {
        loaded: true,
        snapshot_id: ids.last().copied(),
        partitions: HashMap::new(),
    };
    let Some(mut expected_id) = history.snapshot_id else {
        return Ok(history);
    };
    for id in ids.into_iter().rev() {
        // A missing snapshot may hide an OVERWRITE, even between unrelated appends.
        if id != expected_id {
            break;
        }
        expected_id = id.saturating_sub(1);
        let snapshot = match snapshots.get_snapshot(id).await {
            Ok(snapshot) => snapshot,
            Err(paimon::Error::SnapshotNotExist { .. }) => break,
            Err(paimon::Error::IoUnexpected { source, .. })
                if source.kind().into_static() == "NotFound" =>
            {
                break;
            }
            Err(error) => return Err(write_error(&error, Error::WriteFailure)),
        };
        match snapshot.commit_kind() {
            CommitKind::OVERWRITE => break,
            // Index-only appends can inherit the properties of an earlier data append.
            CommitKind::APPEND if snapshot.delta_record_count().is_some_and(|count| count > 0) => {}
            CommitKind::APPEND | CommitKind::COMPACT | CommitKind::ANALYZE => continue,
        }
        let Some(properties) = snapshot.properties() else {
            continue;
        };
        let Some(key) = PartitionKey::from_properties(properties, sink_id) else {
            continue;
        };
        let Some(append) = Append::from_properties(properties) else {
            warn!(
                "Paimon table {} has snapshot {id} of {key:?} without readable offsets. Skipping it",
                table.identifier()
            );
            continue;
        };
        // Newer histories win at the same offset. Merge only proofs of the same last message.
        let appends = history.partitions.entry(key).or_default();
        match appends.by_last.get_mut(&append.last.offset) {
            Some(existing) if existing.last == append.last => existing.merge_same_last(&append),
            Some(_) => {}
            None => {
                let _: Option<_> = appends.by_last.insert(append.last.offset, append);
            }
        }
    }
    Ok(history)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Prefix {
    Held(usize),
    NewHistory,
    Unproven,
}

fn held_prefix(messages: &[ConsumedMessage], appends: &Appends) -> Prefix {
    let (Some(first), Some(last)) = (messages.first(), messages.last()) else {
        return Prefix::Held(0);
    };
    let mut proven = Vec::new();
    let mut other_history = false;
    for message in messages {
        match appends.by_last.get(&message.offset) {
            Some(append) if append.last == LastMessage::from(message) => {
                proven.extend_from_slice(&append.ranges);
            }
            Some(_) => other_history = true,
            None => {}
        }
    }
    if !proven.is_empty() {
        proven.sort_unstable();
        return Prefix::Held(covered_prefix(messages, &proven));
    }
    if other_history {
        return Prefix::NewHistory;
    }
    let covered = appends.by_last.range(first.offset..).any(|(_, append)| {
        append
            .ranges
            .iter()
            .any(|&(start, end)| start <= last.offset && end >= first.offset)
    });
    if covered {
        Prefix::Unproven
    } else {
        Prefix::Held(0)
    }
}

fn covered_prefix(messages: &[ConsumedMessage], ranges: &[(u64, u64)]) -> usize {
    let mut next = 0;
    let mut covered_to = None;
    messages
        .iter()
        .take_while(|message| {
            while let Some(&(first, last)) = ranges.get(next)
                && first <= message.offset
            {
                covered_to = covered_to.max(Some(last));
                next += 1;
            }
            covered_to.is_some_and(|to| message.offset <= to)
        })
        .count()
}

#[cfg(test)]
mod tests {
    use std::future::ready;

    use iggy_connector_sdk::Payload;

    use super::*;

    const ORIGIN: BatchOrigin<'static> = BatchOrigin {
        stream: "stream",
        topic: "topic",
        partition_id: 2,
    };

    fn message(offset: u64) -> ConsumedMessage {
        ConsumedMessage {
            id: u128::from(offset) + 1,
            offset,
            checksum: 0,
            timestamp: offset * 10,
            origin_timestamp: 0,
            headers: None,
            payload: Payload::Raw(Vec::new()),
        }
    }

    fn messages(range: std::ops::RangeInclusive<u64>) -> Vec<ConsumedMessage> {
        range.map(message).collect()
    }

    fn appends(offsets: &[(u64, u64)]) -> Appends {
        let mut appends = Appends::default();
        for &(first, last) in offsets {
            appends.record(Append::from_messages(
                first..=last,
                LastMessage::from(&message(last)),
            ));
        }
        appends
    }

    async fn list_from<const N: usize>(
        reads: [(Vec<i64>, Option<i64>); N],
    ) -> Result<Option<Vec<i64>>, Error> {
        let table = Identifier::new("poc", "events");
        let mut reads = reads.into_iter();
        let result = consistent_snapshot_ids(&table, || {
            ready(Ok(reads.next().expect("unexpected snapshot list attempt")))
        })
        .await;
        assert_eq!(reads.len(), 0, "not all expected attempts were made");
        result
    }

    #[tokio::test]
    async fn given_a_matching_hint_when_listing_snapshots_should_accept_the_first_list()
    -> Result<(), Error> {
        let ids = list_from([(vec![1], Some(1))]).await?;
        assert_eq!(ids, Some(vec![1]));
        Ok(())
    }

    #[tokio::test]
    async fn given_a_concurrent_overwrite_when_listing_snapshots_should_retry_and_include_it()
    -> Result<(), Error> {
        let ids = list_from([(vec![1], Some(2)), (vec![1, 2], Some(2))]).await?;
        assert_eq!(ids, Some(vec![1, 2]));
        Ok(())
    }

    #[tokio::test]
    async fn given_continuous_commits_when_listing_snapshots_should_discard_unsettled_lists()
    -> Result<(), Error> {
        let ids = list_from([
            (vec![1], Some(2)),
            (vec![1, 2], Some(3)),
            (vec![1, 2, 3], Some(4)),
        ])
        .await?;
        assert_eq!(ids, None);
        Ok(())
    }

    #[tokio::test]
    async fn given_a_lagging_hint_when_listing_snapshots_should_fail_without_retrying() {
        let result = list_from([(vec![1, 3], Some(1))]).await;
        assert!(matches!(result, Err(Error::WriteFailure(_))));
    }

    #[test]
    fn given_nothing_held_when_checking_prefix_should_append_every_message() {
        assert_eq!(
            held_prefix(&messages(0..=1), &Appends::default()),
            Prefix::Held(0)
        );
    }

    #[test]
    fn given_a_batch_carrying_the_newest_append_when_checking_prefix_should_hold_up_to_it() {
        assert_eq!(
            held_prefix(&messages(3..=5), &appends(&[(0, 4)])),
            Prefix::Held(2)
        );
    }

    #[test]
    fn given_mixed_partition_histories_when_checking_prefix_should_not_skip_unwritten_offsets() {
        let mut appends = appends(&[(0, 2)]);
        let mut new_zero = message(0);
        new_zero.id = 100;
        new_zero.timestamp = 1_000;
        let mut new_one = message(1);
        new_one.id = 101;
        new_one.timestamp = 1_010;
        let mut new_three = message(3);
        new_three.id = 103;
        new_three.timestamp = 1_030;
        appends.record(Append::from_messages([0], LastMessage::from(&new_zero)));
        appends.record(Append::from_messages([3], LastMessage::from(&new_three)));
        assert_eq!(held_prefix(&[new_zero, new_one], &appends), Prefix::Held(1));
    }

    #[test]
    fn given_inconsistent_offset_ranges_when_parsing_properties_should_reject_them() {
        let base = snapshot_properties(
            "paimon_sink",
            &ORIGIN,
            &Append::from_messages([0, 2], LastMessage::from(&message(2))),
        );
        for malformed in ["0-9", "1-2", "0-1", "2-2,0-0", "0-1,1-2", "0-2,2-2", ""] {
            let mut properties = base.clone();
            let _: Option<_> =
                properties.insert(OFFSET_RANGES_PROPERTY.to_owned(), malformed.to_owned());
            assert_eq!(Append::from_properties(&properties), None, "{malformed}");
        }
    }

    #[test]
    fn given_a_gap_between_appends_when_checking_prefix_should_hold_only_before_the_gap() {
        assert_eq!(
            held_prefix(&messages(0..=7), &appends(&[(0, 1), (6, 7)]),),
            Prefix::Held(2)
        );
    }

    #[test]
    fn given_another_message_at_an_appended_offset_when_checking_prefix_should_detect_new_history()
    {
        let mut batch = messages(3..=4);
        batch[1].timestamp += 1;
        assert_eq!(held_prefix(&batch, &appends(&[(0, 4)])), Prefix::NewHistory);
    }

    #[test]
    fn given_a_batch_without_a_matching_last_message_when_checking_prefix_should_be_unproven() {
        assert_eq!(
            held_prefix(&messages(2..=3), &appends(&[(0, 1), (2, 4)]),),
            Prefix::Unproven
        );
    }

    #[test]
    fn given_snapshot_properties_when_round_tripped_should_preserve_origin_and_bounds() {
        let append = Append::from_messages(3..=5, LastMessage::from(&message(5)));
        let properties = snapshot_properties("paimon_sink", &ORIGIN, &append);
        assert_eq!(
            PartitionKey::from_properties(&properties, "paimon_sink"),
            Some(PartitionKey::from(&ORIGIN))
        );
        assert_eq!(PartitionKey::from_properties(&properties, "other"), None);
        let mut legacy = properties.clone();
        assert_eq!(
            legacy.remove(SINK_ID_PROPERTY).as_deref(),
            Some("paimon_sink")
        );
        assert_eq!(PartitionKey::from_properties(&legacy, "paimon_sink"), None);
        assert!(!properties.contains_key(OFFSET_RANGES_PROPERTY));
        assert_eq!(Append::from_properties(&properties), Some(append));

        let sparse = Append::from_messages([0, 2, 3], LastMessage::from(&message(3)));
        let sparse_properties = snapshot_properties("paimon_sink", &ORIGIN, &sparse);
        assert_eq!(
            sparse_properties
                .get(OFFSET_RANGES_PROPERTY)
                .map(String::as_str),
            Some("0-0,2-3")
        );
        assert_eq!(Append::from_properties(&sparse_properties), Some(sparse));
    }

    #[test]
    fn given_a_sparse_append_when_redelivering_the_skipped_offset_should_not_drop_it() {
        let mut appends = Appends::default();
        appends.record(Append::from_messages(
            [0, 2],
            LastMessage::from(&message(2)),
        ));
        assert_eq!(
            held_prefix(&[message(0), message(2)], &appends),
            Prefix::Held(2)
        );
        assert_eq!(held_prefix(&messages(0..=2), &appends), Prefix::Held(1));
    }

    #[test]
    fn given_appends_when_merged_across_chunks_should_preserve_contiguous_and_sparse_ranges() {
        let mut contiguous = Append::from_messages(0..=1, LastMessage::from(&message(1)));
        contiguous.merge(Append::from_messages(2..=4, LastMessage::from(&message(4))));
        assert!(contiguous.is_contiguous());
        assert_eq!(
            contiguous,
            Append::from_messages(0..=4, LastMessage::from(&message(4)))
        );

        let mut sparse = Append::from_messages([0, 2], LastMessage::from(&message(2)));
        sparse.merge(Append::from_messages(
            [3, 6],
            LastMessage::from(&message(6)),
        ));
        assert!(!sparse.is_contiguous());
        assert_eq!(
            sparse,
            Append::from_messages([0, 2, 3, 6], LastMessage::from(&message(6)))
        );
    }

    #[test]
    fn given_sparse_appends_with_same_last_message_when_recorded_should_merge_proven_ranges() {
        let mut appends = Appends::default();
        appends.record(Append::from_messages(
            [0, 2],
            LastMessage::from(&message(2)),
        ));
        appends.record(Append::from_messages(
            [1, 2],
            LastMessage::from(&message(2)),
        ));
        assert_eq!(held_prefix(&messages(0..=2), &appends), Prefix::Held(3));

        let mut other_history = message(2);
        other_history.id = 999;
        other_history.timestamp = 9_999;
        appends.record(Append::from_messages(
            [1, 2],
            LastMessage::from(&other_history),
        ));
        assert_eq!(held_prefix(&messages(0..=2), &appends), Prefix::NewHistory);
    }
}
