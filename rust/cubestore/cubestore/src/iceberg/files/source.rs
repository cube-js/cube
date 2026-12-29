//! Reads parts of a file into memory.

use crate::iceberg::storage::with_version;
use bytes::buf::Reader;
use bytes::{Buf, Bytes};
use datafusion::common::exec_err;
use datafusion::error::Result;
use futures::{StreamExt, TryStreamExt};
use iceberg::io::{FileIO, FileRead};
use iceberg_datafusion::to_datafusion_error;
use orc_rust::reader::ChunkReader;
use std::io::{Error, ErrorKind};
use std::ops::Range;

const CONCURRENT_READS: usize = 8;

/// When to read more than what is needed, because every read takes a while.
#[derive(Clone, Copy)]
pub struct ReadLimits {
    /// Ranges closer than this are read together.
    pub max_gap: u64,
    /// Smaller stripes are read whole, with the columns that are not needed.
    pub small_stripe: u64,
}

impl Default for ReadLimits {
    fn default() -> Self {
        Self {
            max_gap: 1 << 20,
            small_stripe: 4 << 20,
        }
    }
}

pub struct FileSource {
    reader: Box<dyn FileRead>,
    size: u64,
    pub limits: ReadLimits,
}

impl FileSource {
    pub async fn open(file_io: &FileIO, path: &str, size: u64) -> Result<Self> {
        let input = file_io.new_input(path).map_err(to_datafusion_error)?;
        let reader = input.reader().await.map_err(to_datafusion_error)?;
        Ok(Self {
            reader,
            size,
            limits: ReadLimits::default(),
        })
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        if range.start > range.end || range.end > self.size {
            return exec_err!("The file is corrupt: it refers to bytes that it doesn't have");
        }
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        let length = range.end - range.start;
        let bytes = self.reader.read(range).await.map_err(to_datafusion_error)?;
        if bytes.len() as u64 != length {
            return exec_err!("The file is shorter than its table says");
        }
        Ok(bytes)
    }

    /// Of a file that can be replaced by another one.
    pub async fn open_version(
        file_io: &FileIO,
        path: &str,
        size: u64,
        version: Option<i64>,
    ) -> Result<Self> {
        with_version(version, Self::open(file_io, path, size)).await
    }

    async fn read_part(&self, range: Range<u64>) -> Result<(u64, Bytes)> {
        Ok((range.start, self.read(range).await?))
    }

    pub async fn read_ranges(&self, ranges: Vec<Range<u64>>) -> Result<FileParts> {
        let ranges = coalesce(ranges, self.limits.max_gap);
        let reads = ranges.into_iter().map(|range| self.read_part(range));
        // Not `map` of the stream, whose futures the compiler can't tell are `Send`.
        let parts = futures::stream::iter(reads.collect::<Vec<_>>())
            .buffered(CONCURRENT_READS)
            .try_collect::<Vec<_>>()
            .await?;
        Ok(FileParts {
            parts,
            size: self.size,
        })
    }
}

fn coalesce(mut ranges: Vec<Range<u64>>, max_gap: u64) -> Vec<Range<u64>> {
    ranges.retain(|r| !r.is_empty());
    ranges.sort_by_key(|r| r.start);
    let mut result: Vec<Range<u64>> = Vec::with_capacity(ranges.len());
    for range in ranges {
        match result.last_mut() {
            Some(last) if range.start <= last.end.saturating_add(max_gap) => {
                last.end = last.end.max(range.end)
            }
            _ => result.push(range),
        }
    }
    result
}

/// The parts of a file that were read.
pub struct FileParts {
    /// By offset.
    parts: Vec<(u64, Bytes)>,
    size: u64,
}

impl FileParts {
    fn from(&self, offset: u64) -> std::io::Result<Bytes> {
        let after = self.parts.partition_point(|(start, _)| *start <= offset);
        let part = after.checked_sub(1).map(|i| &self.parts[i]);
        match part {
            Some((start, bytes)) if offset - start <= bytes.len() as u64 => {
                Ok(bytes.slice((offset - start) as usize..))
            }
            _ => Err(Error::new(
                ErrorKind::UnexpectedEof,
                format!("Offset {} was not read", offset),
            )),
        }
    }
}

impl FileParts {
    pub fn part(&self, range: &Range<u64>) -> std::io::Result<Bytes> {
        self.get_bytes(range.start, range.end.saturating_sub(range.start))
    }
}

impl ChunkReader for FileParts {
    type T = Reader<Bytes>;

    fn len(&self) -> u64 {
        self.size
    }

    fn get_read(&self, offset: u64) -> std::io::Result<Self::T> {
        Ok(self.from(offset)?.reader())
    }

    fn get_bytes(&self, offset: u64, length: u64) -> std::io::Result<Bytes> {
        if length == 0 {
            return Ok(Bytes::new());
        }
        let bytes = self.from(offset)?;
        if (bytes.len() as u64) < length {
            return Err(Error::new(
                ErrorKind::UnexpectedEof,
                format!("{} bytes at {} were not read", length, offset),
            ));
        }
        Ok(bytes.slice(..length as usize))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn close_ranges_are_read_together() {
        let ranges = vec![100..105, 10..20, 0..5, 30..30, 12..15];
        assert_eq!(coalesce(ranges, 5), vec![0..20, 100..105]);
    }

    #[test]
    fn only_what_was_read_is_returned() {
        let parts = FileParts {
            parts: vec![
                (0, Bytes::from_static(b"ab")),
                (10, Bytes::from_static(b"cd")),
            ],
            size: 20,
        };
        assert_eq!(parts.get_bytes(10, 2).unwrap().as_ref(), b"cd");
        assert_eq!(parts.get_bytes(1, 1).unwrap().as_ref(), b"b");
        assert_eq!(parts.get_bytes(5, 0).unwrap().len(), 0);
        for (offset, length) in [(5, 1), (11, 2), (1, 5)] {
            assert!(parts.get_bytes(offset, length).is_err());
        }
    }
}
