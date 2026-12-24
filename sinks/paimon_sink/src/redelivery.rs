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
use tracing::{info, warn};

use crate::write_error;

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

pub fn snapshot_properties(origin: &BatchOrigin<'_>, append: &Append) -> HashMap<String, String> {
    let mut properties = HashMap::from([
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

#[derive(Debug, Default)]
struct Appends {
    by_last: BTreeMap<u64, Append>,
    snapshot_id: Option<i64>,
}

impl Appends {
    fn record(
        &mut self,
        append: Append,
        append_snapshot_id: Option<i64>,
        latest_snapshot_id: Option<i64>,
    ) {
        // Keep older cached entries anchored to their last verified snapshot when any
        // intervening snapshot (such as an external OVERWRITE) appeared before this append.
        let contiguous = self.by_last.is_empty()
            || self.snapshot_id.is_some_and(|prev| {
                append_snapshot_id.is_some_and(|id| prev.checked_add(1) == Some(id))
            });
        let last = append.last.offset;
        match self.by_last.get_mut(&last) {
            Some(existing) if contiguous && existing.last == append.last => {
                existing.merge_same_last(&append);
            }
            _ => {
                let _: Option<_> = self.by_last.insert(last, append);
            }
        }
        if contiguous {
            self.snapshot_id = latest_snapshot_id.or(append_snapshot_id);
        }
    }
}

#[derive(Debug, Default)]
pub struct HeldMessages {
    known: Mutex<HashMap<PartitionKey, Appends>>,
}

impl HeldMessages {
    pub async fn held_count(
        &self,
        origin: &BatchOrigin<'_>,
        table: &Table,
        messages: &[ConsumedMessage],
    ) -> Result<usize, Error> {
        let key = PartitionKey::from(origin);
        let cached_snapshot = {
            self.known
                .lock()
                .await
                .get(&key)
                .map(|appends| appends.snapshot_id)
        };
        if let Some(cached_snapshot_id) = cached_snapshot {
            let held = self
                .evaluate_cached(&key, origin, table.identifier(), messages)
                .await;
            if held == 0 {
                return Ok(0);
            }
            // Only on a replay that would skip rows, verify no external OVERWRITE moved the table.
            let latest = table
                .snapshot_manager()
                .get_latest_snapshot_id()
                .await
                .map_err(|error| write_error(&error, Error::WriteFailure))?;
            if latest == cached_snapshot_id {
                return Ok(held);
            }
        }
        let loaded = appends_in(table, origin).await?;
        let mut known = self.known.lock().await;
        let appends = known.entry(key).or_default();
        *appends = loaded;
        let held = apply_prefix(origin, table.identifier(), messages, appends);
        drop(known);
        Ok(held)
    }

    async fn evaluate_cached(
        &self,
        key: &PartitionKey,
        origin: &BatchOrigin<'_>,
        table: &Identifier,
        messages: &[ConsumedMessage],
    ) -> usize {
        self.known
            .lock()
            .await
            .get_mut(key)
            .map_or(0, |appends| apply_prefix(origin, table, messages, appends))
    }

    pub async fn committed(
        &self,
        origin: &BatchOrigin<'_>,
        append: Append,
        append_snapshot_id: Option<i64>,
        latest_snapshot_id: Option<i64>,
    ) {
        self.known
            .lock()
            .await
            .entry(PartitionKey::from(origin))
            .or_default()
            .record(append, append_snapshot_id, latest_snapshot_id);
    }

    pub async fn forget(&self, origin: &BatchOrigin<'_>) {
        let _: Option<_> = self.known.lock().await.remove(&PartitionKey::from(origin));
    }

    pub async fn flushed(&self, topic_metadata: &TopicMetadata, partitions: &[FlushPartition]) {
        let mut known = self.known.lock().await;
        for (key, appends) in known.iter_mut() {
            if key.stream != topic_metadata.stream || key.topic != topic_metadata.topic {
                continue;
            }
            if let Some(flushed) = partitions
                .iter()
                .find(|partition| partition.partition_id == key.partition_id)
            {
                appends.by_last.retain(|&last, _| last > flushed.offset);
            }
        }
    }
}

async fn appends_in(table: &Table, origin: &BatchOrigin<'_>) -> Result<Appends, Error> {
    let snapshots = table.snapshot_manager();
    let ids = snapshots
        .list_all_ids()
        .await
        .map_err(|error| write_error(&error, Error::WriteFailure))?;
    let partition_id = origin.partition_id.to_string();
    let mut appends = Appends {
        snapshot_id: ids.last().copied(),
        ..Appends::default()
    };
    for id in ids.into_iter().rev() {
        let snapshot = match snapshots.get_snapshot(id).await {
            Ok(snapshot) => snapshot,
            // Older snapshots can expire concurrently while walking backward.
            Err(paimon::Error::SnapshotNotExist { .. }) => break,
            Err(error) => return Err(write_error(&error, Error::WriteFailure)),
        };
        match snapshot.commit_kind() {
            CommitKind::OVERWRITE => break,
            CommitKind::APPEND => {}
            CommitKind::COMPACT | CommitKind::ANALYZE => continue,
        }
        let Some(properties) = snapshot.properties() else {
            continue;
        };
        if !records(properties, origin, &partition_id) {
            continue;
        }
        let Some(append) = Append::from_properties(properties) else {
            warn!(
                "Paimon table {} has snapshot {} of {origin} without readable offsets. Skipping it",
                table.identifier(),
                snapshot.id()
            );
            continue;
        };
        // Walk runs newest to oldest, so a newer history at the same offset wins.
        // Multiple sparse appends that share the exact same last message prove the union of their ranges.
        let last_offset = append.last.offset;
        match appends.by_last.get_mut(&last_offset) {
            Some(existing) if existing.last == append.last => existing.merge_same_last(&append),
            Some(_) => {}
            None => {
                let _: Option<_> = appends.by_last.insert(last_offset, append);
            }
        }
    }
    Ok(appends)
}

fn records(
    properties: &HashMap<String, String>,
    origin: &BatchOrigin<'_>,
    partition_id: &str,
) -> bool {
    properties.get(STREAM_PROPERTY).map(String::as_str) == Some(origin.stream)
        && properties.get(TOPIC_PROPERTY).map(String::as_str) == Some(origin.topic)
        && properties.get(PARTITION_ID_PROPERTY).map(String::as_str) == Some(partition_id)
}

#[derive(Debug, PartialEq, Eq)]
enum Prefix {
    Held(usize),
    NewHistory,
    Unproven,
}

fn apply_prefix(
    origin: &BatchOrigin<'_>,
    table: &Identifier,
    messages: &[ConsumedMessage],
    appends: &mut Appends,
) -> usize {
    match held_prefix(origin, table, messages, appends) {
        Prefix::Held(held) => held,
        Prefix::NewHistory => {
            appends.by_last.clear();
            0
        }
        Prefix::Unproven => 0,
    }
}

fn held_prefix(
    origin: &BatchOrigin<'_>,
    table: &Identifier,
    messages: &[ConsumedMessage],
    appends: &Appends,
) -> Prefix {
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
    if proven.is_empty() {
        return prefix_without_proof(
            origin,
            table,
            first.offset,
            last.offset,
            appends,
            other_history,
        );
    }
    proven.sort_unstable();
    let held = covered_prefix(messages, &proven);
    if held > 0 {
        info!(
            "Skipping {held} messages from offset: {} to offset: {} ({origin}) that Paimon table {table} already holds",
            first.offset,
            messages[held - 1].offset,
        );
    }
    Prefix::Held(held)
}

fn prefix_without_proof(
    origin: &BatchOrigin<'_>,
    table: &Identifier,
    first: u64,
    last: u64,
    appends: &Appends,
    other_history: bool,
) -> Prefix {
    if other_history {
        warn!(
            "Paimon table {table} holds other messages at the offsets of the batch ({origin}), so the partition has a new history. Appending every message of the batch"
        );
        return Prefix::NewHistory;
    }
    let covered = appends.by_last.range(first..).any(|(_, append)| {
        append
            .ranges
            .iter()
            .any(|&(start, end)| start <= last && end >= first)
    });
    if !covered {
        return Prefix::Held(0);
    }
    warn!(
        "Paimon table {table} holds messages between offset: {first} and offset: {last} ({origin}), but the batch carries no message that proves which ones. Appending every message of the batch, which can append some twice"
    );
    Prefix::Unproven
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
    use iggy_connector_sdk::Payload;

    use super::*;

    const ORIGIN: BatchOrigin<'static> = BatchOrigin {
        stream: "stream",
        topic: "topic",
        partition_id: 2,
    };

    fn table() -> Identifier {
        Identifier::new("poc", "events")
    }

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
            appends.record(
                Append::from_messages(first..=last, LastMessage::from(&message(last))),
                None,
                None,
            );
        }
        appends
    }

    #[test]
    fn given_nothing_held_when_checking_prefix_should_append_every_message() {
        assert_eq!(
            held_prefix(&ORIGIN, &table(), &messages(0..=1), &Appends::default()),
            Prefix::Held(0)
        );
    }

    #[test]
    fn given_a_batch_carrying_the_newest_append_when_checking_prefix_should_hold_up_to_it() {
        assert_eq!(
            held_prefix(&ORIGIN, &table(), &messages(3..=5), &appends(&[(0, 4)])),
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
        appends.record(
            Append::from_messages([0], LastMessage::from(&new_zero)),
            None,
            None,
        );
        appends.record(
            Append::from_messages([3], LastMessage::from(&new_three)),
            None,
            None,
        );
        assert_eq!(
            held_prefix(&ORIGIN, &table(), &[new_zero, new_one], &appends),
            Prefix::Held(1)
        );
    }

    #[test]
    fn given_inconsistent_offset_ranges_when_parsing_properties_should_reject_them() {
        let base = snapshot_properties(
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
            held_prefix(
                &ORIGIN,
                &table(),
                &messages(0..=7),
                &appends(&[(0, 1), (6, 7)]),
            ),
            Prefix::Held(2)
        );
    }

    #[test]
    fn given_another_message_at_an_appended_offset_when_checking_prefix_should_detect_new_history()
    {
        let mut batch = messages(3..=4);
        batch[1].timestamp += 1;
        assert_eq!(
            held_prefix(&ORIGIN, &table(), &batch, &appends(&[(0, 4)])),
            Prefix::NewHistory
        );
    }

    #[test]
    fn given_a_batch_without_a_matching_last_message_when_checking_prefix_should_be_unproven() {
        assert_eq!(
            held_prefix(
                &ORIGIN,
                &table(),
                &messages(2..=3),
                &appends(&[(0, 1), (2, 4)]),
            ),
            Prefix::Unproven
        );
    }

    #[test]
    fn given_snapshot_properties_when_round_tripped_should_preserve_origin_and_bounds() {
        let append = Append::from_messages(3..=5, LastMessage::from(&message(5)));
        let properties = snapshot_properties(&ORIGIN, &append);
        assert!(records(&properties, &ORIGIN, "2"));
        assert!(!records(&properties, &ORIGIN, "3"));
        assert!(!properties.contains_key(OFFSET_RANGES_PROPERTY));
        assert_eq!(Append::from_properties(&properties), Some(append));

        let sparse = Append::from_messages([0, 2, 3], LastMessage::from(&message(3)));
        let sparse_properties = snapshot_properties(&ORIGIN, &sparse);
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
        appends.record(
            Append::from_messages([0, 2], LastMessage::from(&message(2))),
            Some(1),
            Some(1),
        );
        assert_eq!(
            held_prefix(&ORIGIN, &table(), &[message(0), message(2)], &appends),
            Prefix::Held(2)
        );
        assert_eq!(
            held_prefix(&ORIGIN, &table(), &messages(0..=2), &appends),
            Prefix::Held(1)
        );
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
        appends.record(
            Append::from_messages([0, 2], LastMessage::from(&message(2))),
            Some(1),
            Some(1),
        );
        appends.record(
            Append::from_messages([1, 2], LastMessage::from(&message(2))),
            Some(2),
            Some(2),
        );
        assert_eq!(
            held_prefix(&ORIGIN, &table(), &messages(0..=2), &appends),
            Prefix::Held(3)
        );

        let mut other_history = message(2);
        other_history.id = 999;
        other_history.timestamp = 9_999;
        appends.record(
            Append::from_messages([1, 2], LastMessage::from(&other_history)),
            Some(3),
            Some(3),
        );
        assert_eq!(
            held_prefix(&ORIGIN, &table(), &messages(0..=2), &appends),
            Prefix::NewHistory
        );
    }
}
