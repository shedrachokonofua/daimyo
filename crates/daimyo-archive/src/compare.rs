//! Compares a day's stored archive with the database, holding one window of
//! each at a time.

use std::ops::Range;

use daimyo_store::audit::AuditRow;
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectMeta, ObjectStore};
use serde_json::Value;
use zstd::stream::raw::{Decoder, Operation as _};

use crate::error::Result;

/// Compressed bytes held at once. Each window is its own ranged request, so no
/// request stays open while the database pages are read, whatever the client's
/// request timeout.
const WINDOW_BYTES: u64 = 4 * 1024 * 1024;

/// Decompressed bytes held at once.
const DECODED_BYTES: usize = 64 * 1024;

/// The longest record line read from an archive, far above a real record.
const MAX_LINE_BYTES: usize = 64 * 1024 * 1024;

/// Why an archive did not give up its next record.
#[derive(Debug)]
pub(crate) enum Unread {
    /// The stored bytes are not a readable archive.
    Corrupt(String),
    /// The object store did not return them; a later attempt may.
    Failed(crate::ArchiveError),
}

/// The record lines of a stored archive, in order.
pub(crate) struct ArchiveLines<'a> {
    client: &'a dyn ObjectStore,
    key: &'a Path,
    meta: ObjectMeta,
    /// Compressed bytes requested so far.
    fetched: u64,
    input: bytes::Bytes,
    consumed: usize,
    decoder: Decoder<'static>,
    out: Box<[u8]>,
    out_range: Range<usize>,
    /// The decoder may hold output that did not fit `out`.
    more_output: bool,
    /// Zero only between two complete zstd frames.
    remaining: usize,
    line: Vec<u8>,
}

impl<'a> ArchiveLines<'a> {
    /// Reads the object `meta` describes; a replaced object fails the read.
    pub(crate) fn new(
        client: &'a dyn ObjectStore,
        key: &'a Path,
        meta: ObjectMeta,
    ) -> Result<Self> {
        Ok(Self {
            client,
            key,
            meta,
            fetched: 0,
            input: bytes::Bytes::new(),
            consumed: 0,
            decoder: Decoder::new()?,
            out: vec![0; DECODED_BYTES].into_boxed_slice(),
            out_range: 0..0,
            more_output: false,
            remaining: 1,
            line: Vec::new(),
        })
    }

    /// The next line without its newline, or `None` after the last one.
    pub(crate) async fn next(&mut self) -> std::result::Result<Option<&[u8]>, Unread> {
        self.line.clear();
        loop {
            if !self.out_range.is_empty() {
                let decoded = &self.out[self.out_range.clone()];
                let end = decoded.iter().position(|&byte| byte == b'\n');
                let taken = end.unwrap_or(decoded.len());
                if self.line.len() + taken > MAX_LINE_BYTES {
                    return Err(Unread::Corrupt("a record line is too long".to_owned()));
                }
                self.line.extend_from_slice(&decoded[..taken]);
                self.out_range.start += taken + usize::from(end.is_some());
                if end.is_some() {
                    return Ok(Some(&self.line));
                }
                continue;
            }
            if self.consumed == self.input.len() && !self.more_output {
                if self.fetched >= self.meta.size {
                    return match (self.remaining, self.line.is_empty()) {
                        (0, true) => Ok(None),
                        (0, false) => Err(Unread::Corrupt("the last line has no end".to_owned())),
                        _ => Err(Unread::Corrupt("the zstd stream is cut short".to_owned())),
                    };
                }
                self.fetch().await?;
            }
            let status = self
                .decoder
                .run_on_buffers(&self.input[self.consumed..], &mut self.out)
                .map_err(|error| Unread::Corrupt(format!("zstd: {error}")))?;
            self.consumed += status.bytes_read;
            self.out_range = 0..status.bytes_written;
            self.remaining = status.remaining;
            self.more_output = status.bytes_written == self.out.len() && status.remaining != 0;
        }
    }

    async fn fetch(&mut self) -> std::result::Result<(), Unread> {
        let end = self.meta.size.min(self.fetched + WINDOW_BYTES);
        let options = GetOptions {
            range: Some(GetRange::Bounded(self.fetched..end)),
            if_match: self.meta.e_tag.clone(),
            ..Default::default()
        };
        let failed = |error: object_store::Error| Unread::Failed(error.into());
        self.input = self
            .client
            .get_opts(self.key, options)
            .await
            .map_err(failed)?
            .bytes()
            .await
            .map_err(failed)?;
        if self.input.len() as u64 != end - self.fetched {
            return Err(Unread::Corrupt("a ranged read came back short".to_owned()));
        }
        self.consumed = 0;
        self.fetched = end;
        Ok(())
    }
}

/// Whether `line` holds the same JSON value as `row` archives as. Identical
/// bytes need no parsing.
pub(crate) fn same_record(
    line: &[u8],
    row: &AuditRow,
    expected: &mut Vec<u8>,
) -> std::result::Result<bool, serde_json::Error> {
    expected.clear();
    serde_json::to_writer(&mut *expected, row)?;
    if line == expected.as_slice() {
        return Ok(true);
    }
    let Ok(stored) = serde_json::from_slice::<Value>(line) else {
        return Ok(false);
    };
    Ok(stored == serde_json::from_slice::<Value>(expected)?)
}

#[cfg(test)]
mod tests {
    use object_store::ObjectStoreExt as _;
    use object_store::memory::InMemory;

    use super::*;

    /// Every line of `object`, or why reading stopped.
    async fn read(object: Vec<u8>) -> std::result::Result<Vec<Vec<u8>>, Unread> {
        let store = InMemory::new();
        let key = Path::from("day");
        store.put(&key, object.into()).await.expect("put");
        let meta = store.head(&key).await.expect("head");
        let mut lines = ArchiveLines::new(&store, &key, meta).expect("decoder");
        let mut read = Vec::new();
        while let Some(line) = lines.next().await? {
            read.push(line.to_vec());
        }
        Ok(read)
    }

    #[tokio::test]
    async fn lines_survive_every_buffer_boundary() {
        // Highly compressible lines, so one input window decodes to many
        // output buffers, and one line longer than a buffer.
        let mut expected: Vec<Vec<u8>> = (0..20_000).map(|n| format!("{n:0>40}").into()).collect();
        expected.push(vec![b'x'; 3 * DECODED_BYTES]);
        expected.push(Vec::new());
        let mut text = Vec::new();
        for line in &expected {
            text.extend_from_slice(line);
            text.push(b'\n');
        }
        let object = zstd::encode_all(text.as_slice(), 9).expect("compress");
        assert_eq!(read(object).await.expect("read"), expected);
    }

    #[tokio::test]
    async fn an_unreadable_archive_is_corrupt_not_shorter() {
        let whole = zstd::encode_all(&b"one\ntwo\n"[..], 9).expect("compress");
        let cut = whole[..whole.len() - 3].to_vec();
        let unterminated = zstd::encode_all(&b"one\ntwo"[..], 9).expect("compress");
        for object in [cut, unterminated, b"not zstd".to_vec(), Vec::new()] {
            let outcome = read(object.clone()).await;
            assert!(
                matches!(outcome, Err(Unread::Corrupt(_))),
                "{object:?}: {outcome:?}"
            );
        }
    }
}
