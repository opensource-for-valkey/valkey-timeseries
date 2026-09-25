use crate::common::logging::log_warning;
use crate::series::chunks::block::CodecError;
use pco::FULL_BATCH_N;
use pco::data_types::Number;
use pco::standalone::{DecompressorItem, FileDecompressor};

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
