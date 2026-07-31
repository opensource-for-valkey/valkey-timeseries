//! ALP-backed block encoding for time-series samples.
//!
//! ALP compresses floating-point values. Timestamps use signed delta-of-delta
//! varints so the adapter can preserve their exact signed representation while
//! compressing regular sampling intervals.

use super::block_adapter::BlockEncoder;
use crate::common::Timestamp;
use crate::common::encoding::{try_read_signed_varint, write_signed_varint};
use crate::error::{TsdbError, TsdbResult};

const MAGIC: [u8; 4] = *b"TSAL";
const VERSION: u8 = 2;
const HEADER_LEN: usize = 24;

/// Block encoder that stores timestamps verbatim and values in ALP's v1 wire format.
pub(crate) struct AlpBlockEncoder;

impl BlockEncoder for AlpBlockEncoder {
    fn encode(timestamps: &[Timestamp], values: &[f64]) -> TsdbResult<Vec<u8>> {
        if timestamps.len() != values.len() {
            return Err(TsdbError::ChunkEncoding);
        }

        let count = u64::try_from(timestamps.len()).map_err(|_| TsdbError::ChunkEncoding)?;
        let timestamp_data = encode_timestamps(timestamps);
        let timestamp_len =
            u64::try_from(timestamp_data.len()).map_err(|_| TsdbError::ChunkEncoding)?;
        let compressed_values = entropack_alp::compress(values).to_bytes();
        let capacity = HEADER_LEN
            .checked_add(timestamp_data.len())
            .and_then(|length| length.checked_add(compressed_values.len()))
            .ok_or(TsdbError::ChunkEncoding)?;
        let mut encoded = Vec::with_capacity(capacity);

        encoded.extend_from_slice(&MAGIC);
        encoded.push(VERSION);
        encoded.extend_from_slice(&[0; 3]);
        encoded.extend_from_slice(&count.to_le_bytes());
        encoded.extend_from_slice(&timestamp_len.to_le_bytes());
        encoded.extend_from_slice(&timestamp_data);
        encoded.extend_from_slice(&compressed_values);
        Ok(encoded)
    }

    fn decode(data: &[u8]) -> TsdbResult<(Vec<Timestamp>, Vec<f64>)> {
        if data.len() < HEADER_LEN
            || data[..4] != MAGIC
            || data[4] != VERSION
            || data[5..8] != [0; 3]
        {
            return Err(TsdbError::ChunkDecoding);
        }

        let count = u64::from_le_bytes(data[8..16].try_into().expect("count size"));
        let count = usize::try_from(count).map_err(|_| TsdbError::ChunkDecoding)?;
        let timestamp_bytes =
            u64::from_le_bytes(data[16..HEADER_LEN].try_into().expect("header size"));
        let timestamp_bytes =
            usize::try_from(timestamp_bytes).map_err(|_| TsdbError::ChunkDecoding)?;
        let values_offset = HEADER_LEN
            .checked_add(timestamp_bytes)
            .ok_or(TsdbError::ChunkDecoding)?;
        if values_offset > data.len() {
            return Err(TsdbError::ChunkDecoding);
        }

        let compressed_values = entropack_alp::Compressed::from_bytes(&data[values_offset..])
            .map_err(|_| TsdbError::ChunkDecoding)?;
        let values = entropack_alp::decompress(&compressed_values);
        if values.len() != count {
            return Err(TsdbError::ChunkDecoding);
        }

        let timestamps = decode_timestamps(&data[HEADER_LEN..values_offset], count)?;
        Ok((timestamps, values))
    }
}

fn encode_timestamps(timestamps: &[Timestamp]) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(timestamps.len().saturating_mul(2));
    let Some((&first, rest)) = timestamps.split_first() else {
        return encoded;
    };

    write_signed_varint(&mut encoded, first);
    let mut previous_timestamp = first;
    let mut previous_delta: Timestamp = 0;
    for &timestamp in rest {
        let delta = timestamp.wrapping_sub(previous_timestamp);
        write_signed_varint(&mut encoded, delta.wrapping_sub(previous_delta));
        previous_timestamp = timestamp;
        previous_delta = delta;
    }
    encoded
}

fn decode_timestamps(data: &[u8], count: usize) -> TsdbResult<Vec<Timestamp>> {
    if count == 0 {
        return if data.is_empty() {
            Ok(Vec::new())
        } else {
            Err(TsdbError::ChunkDecoding)
        };
    }

    let mut data = data;
    let first = try_read_signed_varint(&mut data).map_err(|_| TsdbError::ChunkDecoding)?;
    let mut timestamps = Vec::with_capacity(count);
    timestamps.push(first);

    let mut previous_timestamp = first;
    let mut previous_delta: Timestamp = 0;
    for _ in 1..count {
        let delta_of_delta =
            try_read_signed_varint(&mut data).map_err(|_| TsdbError::ChunkDecoding)?;
        let delta = previous_delta.wrapping_add(delta_of_delta);
        let timestamp = previous_timestamp.wrapping_add(delta);
        timestamps.push(timestamp);
        previous_timestamp = timestamp;
        previous_delta = delta;
    }

    if data.is_empty() {
        Ok(timestamps)
    } else {
        Err(TsdbError::ChunkDecoding)
    }
}

#[cfg(test)]
mod tests {
    use super::AlpBlockEncoder;
    use crate::common::Sample;
    use crate::series::chunks::block_adapter::{BlockChunkAdapter, BlockEncoder};

    #[test]
    fn adapter_roundtrips_timestamps_and_float_bits() {
        let samples = [
            Sample::new(-10, -0.0),
            Sample::new(0, f64::from_bits(0x7ff8_0000_0000_0042)),
            Sample::new(20, f64::INFINITY),
        ];
        let mut adapter = BlockChunkAdapter::<AlpBlockEncoder, 2>::new();
        for sample in samples {
            adapter.add_sample(sample).unwrap();
        }

        let decoded = adapter.samples().unwrap();
        assert_eq!(
            decoded
                .iter()
                .map(|sample| sample.timestamp)
                .collect::<Vec<_>>(),
            [-10, 0, 20]
        );
        assert_eq!(
            decoded
                .iter()
                .map(|sample| sample.value.to_bits())
                .collect::<Vec<_>>(),
            samples
                .iter()
                .map(|sample| sample.value.to_bits())
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn delta_of_delta_timestamps_roundtrip_and_are_compact() {
        let timestamps = [-10, 0, 10, 20, 30];
        let values = [1.0, 2.0, 3.0, 4.0, 5.0];
        let encoded = AlpBlockEncoder::encode(&timestamps, &values).unwrap();
        let timestamp_len = u64::from_le_bytes(encoded[16..24].try_into().unwrap()) as usize;

        assert!(timestamp_len < size_of_val(&timestamps));
        assert_eq!(
            AlpBlockEncoder::decode(&encoded).unwrap(),
            (timestamps.to_vec(), values.to_vec())
        );
    }

    #[test]
    fn rejects_invalid_alp_payloads() {
        assert!(AlpBlockEncoder::decode(b"not an ALP block").is_err());
    }
}
