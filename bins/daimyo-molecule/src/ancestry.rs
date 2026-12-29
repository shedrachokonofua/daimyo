//! Fast-forward proof from a pushed pack.
//!
//! The runner's Git remote sees the `git-receive-pack` request and nothing of
//! the forge's history. A fast-forward is still provable from the request
//! alone: the new tip and its ancestors down to the old tip are commits the
//! forge does not have, so the client sends them, and each names its parents
//! by content hash. A parent chain from the new object id to the old one in
//! the pushed commits therefore proves ancestry; the forge's own
//! compare-and-swap on the old id does the rest. Anything this cannot prove
//! (a tip the forge already holds, a delta against an object outside the
//! pack, a SHA-256 repository) is refused.

use std::collections::{HashMap, HashSet};
use std::io::Read;

use flate2::bufread::ZlibDecoder;
use sha1::{Digest, Sha1};

/// The most commit and delta bytes kept while reading one pack.
const MAX_KEPT_BYTES: usize = 64 * 1024 * 1024;

const COMMIT: u8 = 1;
const OFS_DELTA: u8 = 6;
const REF_DELTA: u8 = 7;

/// The commits of one pushed pack, by object id, with their parents.
#[derive(Debug, Default)]
pub struct PushedCommits {
    parents: HashMap<String, Vec<String>>,
}

enum Base {
    Offset(usize),
    Id(String),
}

impl PushedCommits {
    /// Reads the pack of a whole `git-receive-pack` request body: the bytes
    /// after the command list and, when negotiated, the push options.
    pub fn from_request(body: &[u8], push_options: bool) -> Result<Self, String> {
        let mut rest = skip_section(body)?;
        if push_options {
            rest = skip_section(rest)?;
        }
        if rest.is_empty() {
            return Ok(Self::default());
        }
        Self::from_pack(rest)
    }

    fn from_pack(pack: &[u8]) -> Result<Self, String> {
        if pack.len() < 32 || &pack[..4] != b"PACK" {
            return Err("pushed data is not a pack".to_owned());
        }
        let count = u32::from_be_bytes([pack[8], pack[9], pack[10], pack[11]]);
        let body = &pack[..pack.len() - 20];
        let mut at = 12;
        let mut kept = 0;
        // Commit contents by pack offset, and the deltas still to resolve.
        let mut commits: HashMap<usize, Vec<u8>> = HashMap::new();
        let mut by_id: HashMap<String, usize> = HashMap::new();
        let mut deltas: Vec<(usize, Base, Vec<u8>)> = Vec::new();
        let mut parents = HashMap::new();
        for _ in 0..count {
            let start = at;
            let mut byte = next(body, &mut at)?;
            let kind = (byte >> 4) & 7;
            while byte & 0x80 != 0 {
                byte = next(body, &mut at)?;
            }
            let base = match kind {
                OFS_DELTA => {
                    let mut byte = next(body, &mut at)?;
                    let mut back = usize::from(byte & 0x7f);
                    while byte & 0x80 != 0 {
                        byte = next(body, &mut at)?;
                        back = back
                            .checked_add(1)
                            .and_then(|n| n.checked_mul(128))
                            .ok_or_else(truncated)?
                            | usize::from(byte & 0x7f);
                    }
                    Some(Base::Offset(start.checked_sub(back).ok_or_else(truncated)?))
                }
                REF_DELTA => {
                    let id = body.get(at..at + 20).ok_or_else(truncated)?;
                    at += 20;
                    Some(Base::Id(hex(id)))
                }
                _ => None,
            };
            let keep = kind == COMMIT || base.is_some();
            let mut decoder = ZlibDecoder::new(&body[at..]);
            let mut data = Vec::new();
            if keep {
                (&mut decoder)
                    .take((MAX_KEPT_BYTES - kept + 1) as u64)
                    .read_to_end(&mut data)
                    .map_err(|_| truncated())?;
                kept += data.len();
                if kept > MAX_KEPT_BYTES {
                    return Err("pushed pack exceeds the fast-forward check limit".to_owned());
                }
            } else {
                std::io::copy(&mut decoder, &mut std::io::sink()).map_err(|_| truncated())?;
            }
            at += usize::try_from(decoder.total_in()).map_err(|_| truncated())?;
            match base {
                Some(base) => deltas.push((start, base, data)),
                None if kind == COMMIT => {
                    record(start, data, &mut commits, &mut by_id, &mut parents);
                }
                None => {}
            }
        }
        // A delta is a commit when its base is one. Deltas of other kinds
        // never resolve and are dropped.
        loop {
            let before = deltas.len();
            let mut unresolved = Vec::new();
            for (start, base, delta) in deltas {
                let offset = match &base {
                    Base::Offset(offset) => Some(*offset),
                    Base::Id(id) => by_id.get(id).copied(),
                };
                match offset.and_then(|offset| commits.get(&offset)) {
                    Some(source) => {
                        let data = apply(source, &delta)?;
                        kept += data.len();
                        if kept > MAX_KEPT_BYTES {
                            return Err(
                                "pushed pack exceeds the fast-forward check limit".to_owned()
                            );
                        }
                        record(start, data, &mut commits, &mut by_id, &mut parents);
                    }
                    None => unresolved.push((start, base, delta)),
                }
            }
            deltas = unresolved;
            if deltas.len() == before {
                break;
            }
        }
        Ok(Self { parents })
    }

    /// Proves that `old` is an ancestor of `new` through pushed commits.
    pub fn descends(&self, old: &str, new: &str) -> Result<(), String> {
        let mut queue = vec![new];
        let mut seen = HashSet::new();
        while let Some(id) = queue.pop() {
            for parent in self.parents.get(id).into_iter().flatten() {
                if parent == old {
                    return Ok(());
                }
                if seen.insert(parent.as_str()) {
                    queue.push(parent);
                }
            }
        }
        Err(format!(
            "git fastForwardOnly: the pushed commits do not show that {new} descends from {old}"
        ))
    }
}

fn record(
    offset: usize,
    data: Vec<u8>,
    commits: &mut HashMap<usize, Vec<u8>>,
    by_id: &mut HashMap<String, usize>,
    parents: &mut HashMap<String, Vec<String>>,
) {
    let mut hasher = Sha1::new();
    hasher.update(format!("commit {}\0", data.len()));
    hasher.update(&data);
    let id = hex(&hasher.finalize());
    // Git reads parents only from the lines directly after `tree`. A
    // `parent` line anywhere else names no parent to the forge either.
    let named = data
        .split(|byte| *byte == b'\n')
        .skip(1)
        .take_while(|line| line.starts_with(b"parent "))
        .filter_map(|line| line.strip_prefix(b"parent "))
        .filter_map(|id| std::str::from_utf8(id).ok())
        .map(str::to_owned)
        .collect();
    parents.insert(id.clone(), named);
    by_id.insert(id, offset);
    commits.insert(offset, data);
}

/// Applies one Git delta to `source`.
fn apply(source: &[u8], delta: &[u8]) -> Result<Vec<u8>, String> {
    let mut at = 0;
    let size = |at: &mut usize| -> Result<usize, String> {
        let (mut value, mut shift) = (0usize, 0u32);
        loop {
            let byte = next(delta, at)?;
            value |= usize::from(byte & 0x7f)
                .checked_shl(shift)
                .ok_or_else(truncated)?;
            shift += 7;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
    };
    if size(&mut at)? != source.len() {
        return Err(truncated());
    }
    let target = size(&mut at)?;
    if target > MAX_KEPT_BYTES {
        return Err("pushed pack exceeds the fast-forward check limit".to_owned());
    }
    let mut out = Vec::with_capacity(target);
    while at < delta.len() {
        let op = next(delta, &mut at)?;
        if op & 0x80 != 0 {
            let (mut offset, mut length) = (0usize, 0usize);
            for bit in 0..4 {
                if op & (1 << bit) != 0 {
                    offset |= usize::from(next(delta, &mut at)?) << (8 * bit);
                }
            }
            for bit in 0..3 {
                if op & (0x10 << bit) != 0 {
                    length |= usize::from(next(delta, &mut at)?) << (8 * bit);
                }
            }
            if length == 0 {
                length = 0x10000;
            }
            let copied = source.get(offset..offset + length).ok_or_else(truncated)?;
            out.extend_from_slice(copied);
        } else {
            let length = usize::from(op);
            let added = delta.get(at..at + length).ok_or_else(truncated)?;
            at += length;
            out.extend_from_slice(added);
        }
        if out.len() > target {
            return Err(truncated());
        }
    }
    if out.len() == target {
        Ok(out)
    } else {
        Err(truncated())
    }
}

/// The bytes after the next flush-terminated pkt-line section.
fn skip_section(mut bytes: &[u8]) -> Result<&[u8], String> {
    loop {
        let header = bytes.get(..4).ok_or_else(truncated)?;
        let length = std::str::from_utf8(header)
            .ok()
            .and_then(|text| usize::from_str_radix(text, 16).ok())
            .ok_or_else(truncated)?;
        if length == 0 {
            return Ok(&bytes[4..]);
        }
        if length < 4 {
            return Err(truncated());
        }
        bytes = bytes.get(length..).ok_or_else(truncated)?;
    }
}

fn next(bytes: &[u8], at: &mut usize) -> Result<u8, String> {
    let byte = *bytes.get(*at).ok_or_else(truncated)?;
    *at += 1;
    Ok(byte)
}

fn truncated() -> String {
    "pushed pack is malformed".to_owned()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
