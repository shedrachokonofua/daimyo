//! Validation of Git smart-HTTP `git-receive-pack` ref updates (decision 137, §8.6).
//!
//! When a Git grant carries scoped `refs` or `expectedOldSha`, the proxy (the
//! sidecar, the server git route or molecule's `GrantGit`)
//! incrementally parses only the flush-terminated (`0000`) pkt-line command
//! block of `POST /<repo>.git/git-receive-pack` (streaming the packfile bytes
//! that follow without buffering). Any disallowed ref, forbidden deletion,
//! mismatched `expectedOldSha`, or malformed command block rejects the entire
//! push fail-closed before forwarding any bytes upstream.

use crate::git_pattern::{RefPattern, valid_literal_ref};

/// Maximum `git-receive-pack` pkt-line command header block buffered for ref
/// validation (1 MiB). Packfile bytes after the `0000` flush packet are
/// streamed directly upstream with no size cap.
pub const MAX_GIT_COMMAND_BLOCK_BYTES: usize = 1024 * 1024;

/// One proposed ref update parsed from a `git-receive-pack` request body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefUpdate {
    /// Previous object id (`0000...` on creation).
    pub old_oid: String,
    /// Proposed new object id (`0000...` on deletion).
    pub new_oid: String,
    /// Fully qualified ref name, e.g. `refs/heads/main`.
    pub refname: String,
}

impl RefUpdate {
    /// Whether this update creates a new ref (`old_oid` is all zeros).
    pub fn is_create(&self) -> bool {
        is_zero_oid(&self.old_oid)
    }

    /// Whether this update deletes an existing ref (`new_oid` is all zeros).
    pub fn is_delete(&self) -> bool {
        is_zero_oid(&self.new_oid)
    }
}

/// Incremental scan result of the pkt-line header block at the start of a
/// `git-receive-pack` HTTP request body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScanOutcome {
    /// Need more bytes from the request stream before the `0000` flush packet arrives.
    NeedMore,
    /// Pure `0000` flush-only probe sent by git when a pack exceeds `http.postBuffer`
    /// (modifies zero refs; safe to forward unchanged).
    EmptyProbe,
    /// Complete pkt-line command list parsed up to the terminating `0000` flush packet.
    Complete(Vec<RefUpdate>),
    /// Malformed, truncated, or disallowed pkt-line command list (reject fail-closed).
    Invalid(String),
}

/// Incrementally scans `buf` for the flush-terminated (`0000`) pkt-line command
/// list at the start of a `git-receive-pack` request.
///
/// Accepts leading `shallow <oid>` pkt-lines (used by `--depth` shallow clones)
/// before the `<old-oid> <new-oid> <refname>` update lines, and accepts a pure
/// `0000` empty probe at EOF (used by git for packs larger than `http.postBuffer`).
pub fn scan_command_block(buf: &[u8], eof: bool) -> ScanOutcome {
    let mut pos = 0usize;
    let mut updates = Vec::new();
    let mut saw_flush = false;

    while pos < buf.len() {
        if buf.len() - pos < 4 {
            return if eof {
                ScanOutcome::Invalid("truncated pkt-line length header".to_owned())
            } else {
                ScanOutcome::NeedMore
            };
        }
        let Ok(len_hex) = std::str::from_utf8(&buf[pos..pos + 4]) else {
            return ScanOutcome::Invalid("non-ASCII pkt-line length header".to_owned());
        };
        let Ok(len) = usize::from_str_radix(len_hex, 16) else {
            return ScanOutcome::Invalid(format!("invalid pkt-line length {len_hex:?}"));
        };
        pos += 4;

        if len == 0 {
            saw_flush = true;
            break;
        }
        if len < 4 {
            return ScanOutcome::Invalid(format!("unexpected pkt-line control packet {len_hex}"));
        }
        let payload_len = len - 4;
        if buf.len() - pos < payload_len {
            return if eof {
                ScanOutcome::Invalid("truncated pkt-line payload".to_owned())
            } else {
                ScanOutcome::NeedMore
            };
        }
        let payload = &buf[pos..pos + payload_len];
        pos += payload_len;

        // Shallow pushes (`git clone --depth N`) send `shallow <oid>\n` lines
        // BEFORE the ref-update commands.
        if updates.is_empty()
            && !payload.contains(&0)
            && let Ok(text) = std::str::from_utf8(payload)
        {
            let trimmed = text.strip_suffix('\n').unwrap_or(text);
            if let Some(oid) = trimmed.strip_prefix("shallow ") {
                if valid_oid(oid) {
                    continue;
                }
                return ScanOutcome::Invalid(
                    "invalid object id in git-receive-pack shallow line".to_owned(),
                );
            }
        }

        // First ref-update line may carry `\0<capabilities>`; subsequent lines do not.
        let command_bytes = match payload.iter().position(|&b| b == 0) {
            Some(nul) => {
                if !updates.is_empty() {
                    return ScanOutcome::Invalid(
                        "unexpected NUL capabilities on non-first command line".to_owned(),
                    );
                }
                &payload[..nul]
            }
            None => payload,
        };
        let Ok(command) = std::str::from_utf8(command_bytes) else {
            return ScanOutcome::Invalid("non-UTF-8 git-receive-pack command line".to_owned());
        };
        let command = command.strip_suffix('\n').unwrap_or(command);
        let mut parts = command.split(' ');
        let (Some(old_oid), Some(new_oid), Some(refname), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return ScanOutcome::Invalid("malformed git-receive-pack ref update line".to_owned());
        };
        if !valid_oid(old_oid) || !valid_oid(new_oid) || old_oid.len() != new_oid.len() {
            return ScanOutcome::Invalid(
                "invalid object id in git-receive-pack command".to_owned(),
            );
        }
        if !valid_literal_ref(refname) {
            return ScanOutcome::Invalid(format!(
                "invalid ref name {refname:?} in git-receive-pack"
            ));
        }
        updates.push(RefUpdate {
            old_oid: old_oid.to_ascii_lowercase(),
            new_oid: new_oid.to_ascii_lowercase(),
            refname: refname.to_owned(),
        });
    }

    if !saw_flush {
        return if eof {
            ScanOutcome::Invalid(
                "git-receive-pack command list missing flush-pkt (0000)".to_owned(),
            )
        } else {
            ScanOutcome::NeedMore
        };
    }

    if updates.is_empty() {
        // Only a pure `0000` flush probe with zero trailing bytes is valid.
        if pos == 4 && buf.len() == 4 {
            if eof {
                return ScanOutcome::EmptyProbe;
            }
            return ScanOutcome::NeedMore;
        }
        return ScanOutcome::Invalid("git-receive-pack contained no ref updates".to_owned());
    }

    ScanOutcome::Complete(updates)
}

/// Parses a complete `git-receive-pack` request body (for tests and full-body checks).
pub fn parse_receive_pack_updates(body: &[u8]) -> Result<Vec<RefUpdate>, String> {
    match scan_command_block(body, true) {
        ScanOutcome::Complete(updates) => Ok(updates),
        ScanOutcome::EmptyProbe => Ok(Vec::new()),
        ScanOutcome::Invalid(reason) => Err(reason),
        ScanOutcome::NeedMore => Err("git-receive-pack command list incomplete".to_owned()),
    }
}

/// Validates parsed ref updates against the grant's `refs` allowlist and
/// optional `expected_old_sha` constraint.
pub fn validate_receive_pack_updates(
    updates: &[RefUpdate],
    refs: Option<&[RefPattern]>,
    expected_old_sha: Option<&str>,
) -> Result<(), String> {
    if let Some(expected_sha) = expected_old_sha {
        if updates.len() != 1 {
            return Err(format!(
                "expectedOldSha grant permits exactly one ref update, got {}",
                updates.len()
            ));
        }
        let update = &updates[0];
        if update.is_create() || update.is_delete() {
            return Err("expectedOldSha grant forbids ref creation and deletion".to_owned());
        }
        if !update.old_oid.eq_ignore_ascii_case(expected_sha) {
            return Err(format!(
                "ref {} old SHA {} does not match granted expectedOldSha {}",
                update.refname, update.old_oid, expected_sha
            ));
        }
    }
    if let Some(allowed) = refs {
        for update in updates {
            if update.is_delete() {
                return Err(format!(
                    "scoped git grant forbids deleting ref {}",
                    update.refname
                ));
            }
            if !allowed
                .iter()
                .any(|pattern| pattern.matches_ref(&update.refname))
            {
                return Err(format!(
                    "push to ref {} is outside the granted git refs",
                    update.refname
                ));
            }
        }
    }
    Ok(())
}

/// Validates every proposed ref update in a complete `body` against the grant's
/// `refs` allowlist and optional `expected_old_sha` constraint.
pub fn validate_receive_pack_body(
    body: &[u8],
    refs: Option<&[RefPattern]>,
    expected_old_sha: Option<&str>,
) -> Result<Vec<RefUpdate>, String> {
    match scan_command_block(body, true) {
        ScanOutcome::EmptyProbe => Ok(Vec::new()),
        ScanOutcome::Complete(updates) => {
            validate_receive_pack_updates(&updates, refs, expected_old_sha)?;
            Ok(updates)
        }
        ScanOutcome::Invalid(reason) => Err(reason),
        ScanOutcome::NeedMore => Err("git-receive-pack command list incomplete".to_owned()),
    }
}

fn valid_oid(oid: &str) -> bool {
    (oid.len() == 40 || oid.len() == 64) && oid.bytes().all(|b| b.is_ascii_hexdigit())
}

fn is_zero_oid(oid: &str) -> bool {
    !oid.is_empty() && oid.bytes().all(|b| b == b'0')
}

#[cfg(test)]
mod tests {
    use super::*;

    const ZERO: &str = "0000000000000000000000000000000000000000";
    const OLD: &str = "1111111111111111111111111111111111111111";
    const NEW: &str = "2222222222222222222222222222222222222222";

    fn pkt_line(payload: &[u8]) -> Vec<u8> {
        let len = payload.len() + 4;
        let mut out = format!("{len:04x}").into_bytes();
        out.extend_from_slice(payload);
        out
    }

    fn receive_pack_body(lines: &[&[u8]]) -> Vec<u8> {
        let mut body = Vec::new();
        for line in lines {
            body.extend_from_slice(&pkt_line(line));
        }
        body.extend_from_slice(b"0000PACKdummy");
        body
    }

    #[test]
    fn parses_valid_single_multi_and_shallow_ref_updates() {
        let shallow = format!("shallow {OLD}\n");
        let first = format!("{OLD} {NEW} refs/heads/cicada/a\0report-status side-band-64k\n");
        let second = format!("{ZERO} {NEW} refs/heads/cicada/b\n");
        let body = receive_pack_body(&[shallow.as_bytes(), first.as_bytes(), second.as_bytes()]);
        let parsed = parse_receive_pack_updates(&body).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].refname, "refs/heads/cicada/a");
        assert_eq!(parsed[1].refname, "refs/heads/cicada/b");
        assert!(parsed[1].is_create());

        // Pure 0000 probe at EOF is accepted as EmptyProbe; 0000 followed by pack is rejected.
        assert_eq!(scan_command_block(b"0000", true), ScanOutcome::EmptyProbe);
        assert_eq!(scan_command_block(b"0000", false), ScanOutcome::NeedMore);
        assert!(matches!(
            scan_command_block(b"0000PACKdata", true),
            ScanOutcome::Invalid(_)
        ));
    }

    #[test]
    fn enforces_ref_scope_mixed_push_delete_and_expected_old_sha() {
        let allowed = vec![RefPattern::parse("refs/heads/cicada/action-42").unwrap()];

        // Allowed literal ref passes.
        let ok_line = format!("{OLD} {NEW} refs/heads/cicada/action-42\0report-status\n");
        let ok_body = receive_pack_body(&[ok_line.as_bytes()]);
        assert!(validate_receive_pack_body(&ok_body, Some(&allowed), None).is_ok());

        // Disallowed ref fails.
        let bad_line = format!("{OLD} {NEW} refs/heads/main\0report-status\n");
        let bad_body = receive_pack_body(&[bad_line.as_bytes()]);
        assert!(validate_receive_pack_body(&bad_body, Some(&allowed), None).is_err());

        // Mixed push (one allowed + one disallowed) fails atomically.
        let mixed = receive_pack_body(&[
            ok_line.as_bytes(),
            format!("{OLD} {NEW} refs/heads/main\n").as_bytes(),
        ]);
        assert!(validate_receive_pack_body(&mixed, Some(&allowed), None).is_err());

        // Deletion fails under scoped refs.
        let del = format!("{OLD} {ZERO} refs/heads/cicada/action-42\0report-status\n");
        let del_body = receive_pack_body(&[del.as_bytes()]);
        assert!(validate_receive_pack_body(&del_body, Some(&allowed), None).is_err());

        // expectedOldSha matches and mismatches.
        assert!(validate_receive_pack_body(&ok_body, Some(&allowed), Some(OLD)).is_ok());
        assert!(validate_receive_pack_body(&ok_body, Some(&allowed), Some(NEW)).is_err());

        // Malformed / truncated body fails closed.
        assert!(validate_receive_pack_body(b"0010short", Some(&allowed), None).is_err());
        assert!(validate_receive_pack_body(b"0000PACK", Some(&allowed), None).is_err());
    }
}
