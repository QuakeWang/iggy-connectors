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

use std::ops::RangeInclusive;

use arrow_array_59::cast::AsArray;
use arrow_array_59::types::{
    ArrowTimestampType, Date32Type, Decimal128Type, DecimalType, Float32Type, Float64Type,
    Time32MillisecondType, TimestampMicrosecondType, TimestampMillisecondType, TimestampSecondType,
};
use arrow_array_59::{Array, ArrayRef, ArrowPrimitiveType, MapArray, RecordBatch};
use arrow_ord_59::ord::make_comparator;
use arrow_schema_59::{DECIMAL128_MAX_PRECISION, DataType, Field, Fields, SortOptions, TimeUnit};
use simd_json::{OwnedValue, StaticNode};

// Paimon's calendar range is 0000-01-01 through 9999-12-31.
const FIRST_DAY: i32 = -719_528;
const LAST_DAY: i32 = 2_932_896;
const SECONDS_PER_DAY: i64 = 86_400;

pub fn prepare_row(row: &mut OwnedValue, fields: &Fields) -> Result<(), String> {
    if let OwnedValue::Object(columns) = row {
        for field in fields {
            if let Some(value) = columns.get_mut(field.name().as_str()) {
                prepare(value, field)?;
            }
        }
    }
    Ok(())
}

pub fn validate_batch(batch: &RecordBatch) -> Result<(), String> {
    validate_decoded_columns(batch.schema_ref().fields(), batch.columns())
}

fn validate_decoded_columns(fields: &Fields, columns: &[ArrayRef]) -> Result<(), String> {
    fields
        .iter()
        .zip(columns)
        .try_for_each(|(field, array)| validate_decoded_array(field.name(), array.as_ref()))
}

fn validate_decoded_array(name: &str, array: &dyn Array) -> Result<(), String> {
    let data_type = array.data_type();
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Only Arrow types with extra Paimon constraints need post-decode checks"
    )]
    let fits = match data_type {
        DataType::Float32 => {
            return validate_float::<Float32Type>(name, array, f32::MIN..=f32::MAX);
        }
        DataType::Float64 => {
            return validate_float::<Float64Type>(name, array, f64::MIN..=f64::MAX);
        }
        DataType::Date32 => values_in_range::<Date32Type>(array, FIRST_DAY..=LAST_DAY),
        DataType::Time32(TimeUnit::Millisecond) => {
            values_in_range::<Time32MillisecondType>(array, 0..=86_399_999)
        }
        DataType::Timestamp(unit, _) => match unit {
            TimeUnit::Second => timestamps_in_range::<TimestampSecondType>(array, 1),
            TimeUnit::Millisecond => timestamps_in_range::<TimestampMillisecondType>(array, 1_000),
            TimeUnit::Microsecond => {
                timestamps_in_range::<TimestampMicrosecondType>(array, 1_000_000)
            }
            // Every i64 nanosecond timestamp falls within Paimon's calendar range.
            TimeUnit::Nanosecond => return Ok(()),
        },
        DataType::Struct(fields) => {
            return validate_decoded_columns(fields, array.as_struct().columns());
        }
        DataType::List(item) => {
            return validate_decoded_array(item.name(), array.as_list::<i32>().values().as_ref());
        }
        DataType::FixedSizeList(item, _) => {
            return validate_decoded_array(
                item.name(),
                array.as_fixed_size_list().values().as_ref(),
            );
        }
        DataType::Map(..) => {
            let map = array.as_map();
            let entries = map.entries();
            validate_decoded_columns(entries.fields(), entries.columns())?;
            return validate_map_keys(name, map);
        }
        _ => return Ok(()),
    };
    if !fits {
        return Err(format!(
            "temporal column {name} is outside the Paimon value range for {data_type}"
        ));
    }
    Ok(())
}

fn validate_map_keys(name: &str, map: &MapArray) -> Result<(), String> {
    let keys = map.keys().as_ref();
    if keys.len() < 2 {
        return Ok(());
    }
    let compare = make_comparator(keys, keys, SortOptions::default())
        .map_err(|error| format!("cannot compare MAP keys in column {name}: {error}"))?;
    let mut indices = Vec::new();
    for offsets in map.value_offsets().windows(2) {
        let start = usize::try_from(offsets[0])
            .map_err(|_| format!("negative MAP offset in column {name}"))?;
        let end = usize::try_from(offsets[1])
            .map_err(|_| format!("negative MAP offset in column {name}"))?;
        if end - start < 2 {
            continue;
        }
        indices.clear();
        indices.extend(start..end);
        indices.sort_unstable_by(|left, right| compare(*left, *right));
        if indices
            .windows(2)
            .any(|pair| compare(pair[0], pair[1]).is_eq())
        {
            return Err(format!(
                "MAP column {name} has duplicate keys after conversion"
            ));
        }
    }
    Ok(())
}

fn timestamps_in_range<T: ArrowTimestampType>(array: &dyn Array, units_per_second: i64) -> bool {
    let units_per_day = SECONDS_PER_DAY * units_per_second;
    let min = i64::from(FIRST_DAY) * units_per_day;
    let max = (i64::from(LAST_DAY) + 1) * units_per_day - 1;
    values_in_range::<T>(array, min..=max)
}

fn values_in_range<T: ArrowPrimitiveType>(
    array: &dyn Array,
    range: RangeInclusive<T::Native>,
) -> bool
where
    T::Native: PartialOrd,
{
    array
        .as_primitive::<T>()
        .iter()
        .flatten()
        .all(|value| range.contains(&value))
}

fn validate_float<T: ArrowPrimitiveType>(
    name: &str,
    array: &dyn Array,
    range: RangeInclusive<T::Native>,
) -> Result<(), String>
where
    T::Native: PartialOrd,
{
    if !values_in_range::<T>(array, range) {
        return Err(format!("floating-point column {name} must be finite"));
    }
    Ok(())
}

fn prepare(value: &mut OwnedValue, field: &Field) -> Result<(), String> {
    match (field.data_type(), value) {
        (
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
            OwnedValue::Static(StaticNode::F64(_)),
        ) => Err(format!(
            "integer column {} requires an integer",
            field.name()
        )),
        (
            DataType::Date32 | DataType::Time32(_) | DataType::Timestamp(..),
            OwnedValue::Static(value),
        ) => validate_temporal(*value, field),
        (DataType::Decimal128(..), OwnedValue::Static(StaticNode::F64(_))) => Err(format!(
            "decimal column {} requires a string for floating-point JSON numbers",
            field.name()
        )),
        (DataType::Decimal128(precision, scale), OwnedValue::String(text)) => {
            prepare_decimal(text, field, *precision, *scale)
        }
        (DataType::Struct(fields), value) => prepare_row(value, fields),
        (DataType::List(item) | DataType::FixedSizeList(item, _), OwnedValue::Array(values)) => {
            values
                .iter_mut()
                .try_for_each(|element| prepare(element, item))
        }
        (DataType::Map(entries, _), OwnedValue::Object(values)) => {
            let DataType::Struct(fields) = entries.data_type() else {
                return Ok(());
            };
            let [key, item] = &fields[..] else {
                return Ok(());
            };
            if let DataType::Decimal128(precision, scale) = key.data_type() {
                let original = std::mem::take(values.as_mut());
                values.reserve(original.len());
                for (mut name, entry) in original {
                    prepare_decimal(&mut name, key, *precision, *scale)?;
                    if values.insert(name, entry).is_some() {
                        return Err(format!(
                            "MAP column {} has duplicate keys after conversion",
                            field.name()
                        ));
                    }
                }
            }
            values
                .values_mut()
                .try_for_each(|element| prepare(element, item))
        }
        _ => Ok(()),
    }
}

fn validate_temporal(value: StaticNode, field: &Field) -> Result<(), String> {
    let (min, max) = if matches!(field.data_type(), DataType::Timestamp(..)) {
        (i64::MIN, i64::MAX)
    } else {
        (i64::from(i32::MIN), i64::from(i32::MAX))
    };
    let fits = match value {
        StaticNode::F64(_) => false,
        StaticNode::I64(value) => (min..=max).contains(&value),
        StaticNode::U64(value) => value <= max.cast_unsigned(),
        StaticNode::Bool(_) | StaticNode::Null => true,
    };
    if !fits {
        return Err(format!(
            "temporal column {} requires an integer in range for {}",
            field.name(),
            field.data_type()
        ));
    }
    Ok(())
}

fn prepare_decimal(
    text: &mut String,
    field: &Field,
    precision: u8,
    scale: i8,
) -> Result<(), String> {
    let coefficient = decimal_coefficient(text, precision, scale).ok_or_else(|| {
        format!(
            "decimal column {} requires an exact decimal string fitting DECIMAL({precision}, {scale})",
            field.name()
        )
    })?;
    // Arrow's exponent parser checks the intermediate mantissa and rejects some spellings of zero.
    if text.contains(['e', 'E']) {
        *text = Decimal128Type::format_decimal(coefficient, precision, scale);
    }
    Ok(())
}

fn decimal_coefficient(text: &str, precision: u8, scale: i8) -> Option<i128> {
    let scale = u8::try_from(scale).ok()?;
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (mantissa, exponent) = unsigned.split_once(['e', 'E']).unwrap_or((unsigned, "0"));
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = whole.bytes().chain(fraction.bytes());
    let exponent_digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
    if (whole.is_empty() && fraction.is_empty())
        || !digits.clone().all(|digit| digit.is_ascii_digit())
        || exponent_digits.is_empty()
        || !exponent_digits.bytes().all(|digit| digit.is_ascii_digit())
    {
        return None;
    }

    let significant = digits.clone().skip_while(|&digit| digit == b'0');
    let significant_len = significant.clone().count() as i128;
    if significant_len == 0 {
        return Some(0);
    }

    let exponent = exponent.parse::<i64>().ok()?;
    let shift = i128::from(scale) + i128::from(exponent) - fraction.len() as i128;
    let width = significant_len + shift;
    if !(1..=i128::from(precision.min(DECIMAL128_MAX_PRECISION))).contains(&width) {
        return None;
    }
    if shift < 0
        && digits
            .rev()
            .take(usize::try_from(-shift).ok()?)
            .any(|digit| digit != b'0')
    {
        return None;
    }

    // Only the digits of the final coefficient enter the i128 accumulator.
    let coefficient = significant
        .take(usize::try_from(width).ok()?)
        .fold(0_i128, |value, digit| value * 10 + i128::from(digit - b'0'))
        * 10_i128.pow(u32::try_from(shift.max(0)).ok()?);
    Some(if text.starts_with('-') {
        -coefficient
    } else {
        coefficient
    })
}
