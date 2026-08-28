use crate::common::logging::log_warning;
use crate::common::{Sample, Timestamp};
use crate::error_consts;
use crate::series::chunks::block::CodecError;
use pco::FULL_BATCH_N;
use pco::data_types::Number;
use pco::standalone::{DecompressorItem, FileDecompressor};
use valkey_module::{ValkeyError, ValkeyResult};

const EMPTY_SLICE: [u8; 0] = [];

pub struct StreamState<'a, T: Number> {
    decompressor: Option<FileDecompressor>,
    chunk_decompressor: DecompressorItem<T, &'a [u8]>,
    values: [T; FULL_BATCH_N],
    cursor: &'a [u8],
    count: usize,
    /// index within the current chunk
    chunk_idx: usize,
    is_finished: bool,
    finished_chunk: bool,
}

impl<'a, T: Number + Default> StreamState<'a, T> {
    pub fn new(src: &'a [u8]) -> Result<Self, CodecError> {
        if src.is_empty() {
            return Ok(Self {
                decompressor: None,
                chunk_decompressor: DecompressorItem::EndOfData(&EMPTY_SLICE),
                cursor: &EMPTY_SLICE,
                count: 0,
                chunk_idx: 0,
                is_finished: true,
                finished_chunk: true,
                values: [T::default(); FULL_BATCH_N],
            });
        }

        let (decompressor, cursor) =
            FileDecompressor::new(src).map_err(|e| CodecError::ProviderError(e.to_string()))?;

        let mut state = Self {
            decompressor: Some(decompressor),
            chunk_decompressor: DecompressorItem::EndOfData(&EMPTY_SLICE),
            cursor,
            count: 0,
            chunk_idx: 0,
            is_finished: false,
            finished_chunk: false,
            values: [T::default(); FULL_BATCH_N],
        };

        state.next_chunk()?;
        Ok(state)
    }

    // https://docs.rs/pco/0.3.1/src/pco/standalone/decompressor.rs.html
    fn next_chunk(&mut self) -> Result<bool, CodecError> {
        if self.is_finished {
            return Ok(false);
        }
        self.count = 0;
        self.chunk_idx = 0;
        loop {
            if let DecompressorItem::Chunk(chunk_decompressor) = &mut self.chunk_decompressor {
                let progress = chunk_decompressor
                    .read(&mut self.values)
                    .map_err(|e| CodecError::ProviderError(e.to_string()))?;
                self.finished_chunk = progress.finished;
                self.count = progress.n_processed;
                if self.finished_chunk {
                    let mut replacement = DecompressorItem::<T, &[u8]>::EndOfData(&EMPTY_SLICE);
                    std::mem::swap(&mut self.chunk_decompressor, &mut replacement);
                    match replacement {
                        DecompressorItem::Chunk(replacement) => {
                            self.cursor = replacement.into_src();
                        }
                        DecompressorItem::EndOfData(_) => {
                            self.is_finished = true;
                        }
                    }
                    if !self.is_finished {
                        self.next_chunk_decompressor()?;
                    }
                }
                if self.count > 0 {
                    return Ok(true);
                }
                if self.finished_chunk {
                    if self.is_finished {
                        return Ok(false);
                    }
                    continue;
                }
            }

            if self.next_chunk_decompressor()? {
                continue;
            } else {
                self.is_finished = true;
                return Ok(false);
            }
        }
    }

    fn next_chunk_decompressor(&mut self) -> Result<bool, CodecError> {
        let Some(decompressor) = &self.decompressor else {
            self.is_finished = true;
            return Ok(false);
        };
        match decompressor.chunk_decompressor::<T, _>(self.cursor) {
            Ok(DecompressorItem::EndOfData(_)) => {
                self.is_finished = true;
                Ok(false)
            }
            Ok(decompressor) => {
                self.chunk_decompressor = decompressor;
                self.finished_chunk = false;
                Ok(true)
            }
            Err(err) => Err(CodecError::ProviderError(err.to_string())),
        }
    }

    fn next_value(&mut self) -> Result<Option<T>, CodecError> {
        if self.chunk_idx >= self.count {
            if self.is_finished {
                return Ok(None);
            }
            if !self.next_chunk()? {
                return Ok(None);
            }
        }

        let value = self.values[self.chunk_idx];
        self.chunk_idx += 1;
        Ok(Some(value))
    }
}

impl<T: Number + Default> Iterator for StreamState<'_, T> {
    type Item = T;

    fn next(&mut self) -> Option<Self::Item> {
        match self.next_value() {
            Ok(Some(v)) => Some(v),
            Ok(None) => None,
            Err(err) => {
                // replace debug stderr output with structured logging
                log_warning(format!("Error {err:?}"));
                None
            }
        }
    }
}

pub struct PcoSampleIterator<'a> {
    timestamp_state: StreamState<'a, Timestamp>,
    values_state: StreamState<'a, f64>,
    first_ts: Timestamp,
    last_ts: Timestamp,
    idx: usize,
    count: usize,
    filtered: bool,
}

impl<'a> PcoSampleIterator<'a> {
    pub fn new(timestamps: &'a [u8], values: &'a [u8]) -> ValkeyResult<Self> {
        let timestamp_state = StreamState::new(timestamps)
            .map_err(|_| ValkeyError::Str(error_consts::CHUNK_DECOMPRESSION))?;
        let values_state = StreamState::new(values)
            .map_err(|_| ValkeyError::Str(error_consts::CHUNK_DECOMPRESSION))?;

        Ok(Self {
            timestamp_state,
            values_state,
            first_ts: 0,
            last_ts: 0,
            idx: 0,
            count: timestamps.len(),
            filtered: false,
        })
    }

    pub fn new_range(
        timestamps: &'a [u8],
        values: &'a [u8],
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> ValkeyResult<Self> {
        let mut iter = Self::new(timestamps, values)?;
        iter.filtered = true;
        iter.first_ts = start_ts;
        iter.last_ts = end_ts;
        Ok(iter)
    }

    fn next_item<T: Number + Default>(state: &mut StreamState<'a, T>) -> Option<T> {
        state.next()
    }
}

impl Iterator for PcoSampleIterator<'_> {
    type Item = Sample;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match (
                Self::next_item(&mut self.timestamp_state),
                Self::next_item(&mut self.values_state),
            ) {
                (Some(ts), Some(val)) => {
                    self.idx += 1;
                    if self.filtered {
                        if ts < self.first_ts {
                            continue;
                        }
                        if ts > self.last_ts {
                            return None;
                        }
                    }
                    break Some(Sample {
                        timestamp: ts,
                        value: val,
                    });
                }
                _ => break None,
            }
        }
    }
}

impl ExactSizeIterator for PcoSampleIterator<'_> {
    fn len(&self) -> usize {
        self.count - self.idx
    }
}

#[cfg(test)]
mod tests {
    use super::PcoSampleIterator;
    use crate::common::Sample;
    use crate::series::chunks::pco::pco_utils::{compress_timestamps, compress_values};
    use crate::tests::generators::{DataGenerator, ValueWorkload};
    use std::time::Duration;

    #[test]
    fn test_pco_sample_iterator() {
        const SAMPLE_COUNT: usize = 1000;

        let epoch = 10000;
        let values = DataGenerator::builder()
            .start(epoch)
            .samples(SAMPLE_COUNT)
            .significant_digits(6)
            .maybe_interval(Some(Duration::from_millis(5000)))
            .algorithm(ValueWorkload::StdNorm)
            .build()
            .generate();

        let timestamps = values.iter().map(|v| v.timestamp).collect::<Vec<_>>();
        let values = values.iter().map(|v| v.value).collect::<Vec<_>>();

        let mut timestamp_buf: Vec<u8> = Vec::with_capacity(1024);
        let mut values_buf: Vec<u8> = Vec::with_capacity(1024);

        compress_timestamps(&mut timestamp_buf, &timestamps)
            .expect("Unable to compress timestamps");
        compress_values(&mut values_buf, &values).expect("Unable to compress values");

        let expected: Vec<_> = timestamps
            .iter()
            .zip(values.iter())
            .map(|(ts, val)| Sample {
                timestamp: *ts,
                value: *val,
            })
            .collect();

        let iterator =
            PcoSampleIterator::new(&timestamp_buf, &values_buf).expect("Unable to create iterator");
        let actual: Vec<Sample> = iterator.collect();

        assert_eq!(actual.len(), expected.len());
        for (i, sample) in actual.iter().enumerate() {
            assert_eq!(sample, &expected[i]);
        }
    }
}
