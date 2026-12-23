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

use paimon::spec::{DataField, DataType};
use simd_json::{OwnedValue, StaticNode};

pub fn validate_row(row: &OwnedValue, fields: &[DataField]) -> Result<(), String> {
    if let OwnedValue::Object(columns) = row {
        for field in fields {
            if let Some(value) = columns.get(field.name()) {
                validate(field.name(), field.data_type(), value)?;
            }
        }
    }
    Ok(())
}

fn validate(name: &str, data_type: &DataType, value: &OwnedValue) -> Result<(), String> {
    let fits = match (data_type, value) {
        (_, OwnedValue::String(text)) => return validate_text(name, data_type, text),
        (_, OwnedValue::Static(StaticNode::I64(value))) => integer_fits(data_type, *value),
        // The Arrow value checks reject unsigned inputs outside the signed storage range.
        (_, OwnedValue::Static(StaticNode::U64(value))) => {
            i64::try_from(*value).map_or(true, |value| integer_fits(data_type, value))
        }
        (DataType::Row(row), _) => return validate_row(value, row.fields()),
        (DataType::Array(array), OwnedValue::Array(values)) => {
            return values
                .iter()
                .try_for_each(|element| validate(name, array.element_type(), element));
        }
        (DataType::Vector(_), OwnedValue::Array(values))
            if values
                .iter()
                .any(|element| matches!(element, OwnedValue::Static(StaticNode::Null))) =>
        {
            return Err(format!("column {name} contains a null vector element"));
        }
        (DataType::Map(map), OwnedValue::Object(entries)) => {
            for (key, entry) in entries.iter() {
                validate_text(name, map.key_type(), key)?;
                validate(name, map.value_type(), entry)?;
            }
            return Ok(());
        }
        (DataType::Multiset(multiset), OwnedValue::Object(entries)) => {
            for (key, count) in entries.iter() {
                validate_text(name, multiset.element_type(), key)?;
                let positive = match count {
                    OwnedValue::Static(StaticNode::I64(number)) => *number > 0,
                    OwnedValue::Static(StaticNode::U64(number)) => *number > 0,
                    OwnedValue::String(text) => text.parse::<i32>().is_ok_and(|number| number > 0),
                    OwnedValue::Static(
                        StaticNode::Bool(_) | StaticNode::Null | StaticNode::F64(_),
                    )
                    | OwnedValue::Array(_)
                    | OwnedValue::Object(_) => false,
                };
                if !positive {
                    return Err(format!(
                        "column {name} requires positive integer MULTISET counts"
                    ));
                }
            }
            return Ok(());
        }
        _ => true,
    };
    check(name, data_type, fits)
}

fn check(name: &str, data_type: &DataType, fits: bool) -> Result<(), String> {
    if fits {
        return Ok(());
    }
    Err(format!(
        "column {name} does not fit the length or precision of {data_type}"
    ))
}

fn validate_text(name: &str, data_type: &DataType, text: &str) -> Result<(), String> {
    if has_leap_second(data_type, text) {
        return Err(format!("column {name} contains a leap second"));
    }

    // Arrow accepts integer strings as millisecond counts for TIME.
    if matches!(data_type, DataType::Time(_))
        && let Ok(milliseconds) = text.parse::<i32>()
    {
        return check(
            name,
            data_type,
            integer_fits(data_type, i64::from(milliseconds)),
        );
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Only character and binary types have a declared length"
    )]
    let fits = match data_type {
        DataType::Char(character) => text.chars().count() == character.length(),
        DataType::VarChar(varchar) => text.chars().nth(varchar.length() as usize).is_none(),
        // Arrow consumes hex pairs and decodes a final unpaired digit as one byte.
        DataType::Binary(binary) => text.len().div_ceil(2) == binary.length(),
        DataType::VarBinary(varbinary) => text.len().div_ceil(2) <= varbinary.length() as usize,
        _ => match (temporal_precision(data_type), text.split_once('.')) {
            (Some((declared, stored)), Some((_, fraction))) => fraction
                .bytes()
                .take_while(u8::is_ascii_digit)
                .skip(declared.min(stored) as usize)
                .all(|digit| digit == b'0'),
            _ => true,
        },
    };
    check(name, data_type, fits)
}

fn has_leap_second(data_type: &DataType, text: &str) -> bool {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Only time and date parsers accept leap seconds"
    )]
    match data_type {
        DataType::Time(_) => text
            .split(':')
            .nth(2)
            .is_some_and(|seconds| seconds.starts_with("60")),
        DataType::Date(_) | DataType::Timestamp(_) | DataType::LocalZonedTimestamp(_) => {
            let Some([b'T' | b't' | b' ', time @ ..]) = text.as_bytes().get(10..) else {
                return false;
            };
            // Arrow accepts both HH:MM:SS and HHMMSS after the date separator.
            let start = if time.get(2) == Some(&b':') { 6 } else { 4 };
            time.get(start..start + 2) == Some(b"60")
        }
        _ => false,
    }
}

fn integer_fits(data_type: &DataType, value: i64) -> bool {
    temporal_precision(data_type)
        .is_none_or(|(declared, stored)| value % 10_i64.pow(stored.saturating_sub(declared)) == 0)
}

fn temporal_precision(data_type: &DataType) -> Option<(u32, u32)> {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Only TIME and timestamp types declare fractional second precision"
    )]
    let precision = match data_type {
        DataType::Time(time) => return Some((time.precision(), 3)),
        DataType::Timestamp(timestamp) => timestamp.precision(),
        DataType::LocalZonedTimestamp(timestamp) => timestamp.precision(),
        _ => return None,
    };
    // Paimon chooses the next Arrow unit that can represent the declared precision.
    Some((precision, precision.next_multiple_of(3)))
}
