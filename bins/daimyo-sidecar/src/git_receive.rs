//! Validation of Git smart-HTTP `git-receive-pack` ref updates (decision 137, §8.6).
//!
//! When a Git grant carries scoped `refs` or `expectedOldSha`, the sidecar
//! parses the complete pkt-line command block of `POST /<repo>.git/git-receive-pack`
//! before forwarding any bytes upstream. Any disallowed ref, forbidden
//! deletion, mismatched `expectedOldSha`, or malformed/unparseable command
//! block rejects the entire push fail-closed.

use daimyo_types::git_pattern::{RefPattern, valid_literal_ref};

/// Maximum `git-receive-pack` request body buffered for ref validation (64 MiB).
pub const MAX_GIT_PUSH_BODY_BYTES: usize = 64 * 1024 * 1024;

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

/// Parses the flush-terminated (`0000`) pkt-line command list from the start of
/// a `git-receive-pack` HTTP request body.
///
/// Fails closed if the stream is truncated, malformed, carries unexpected
/// control packets (`0001`/`0002`), or contains zero ref updates.
pub fn parse_receive_pack_updates(body: &[u8]) -> Result<Vec<RefUpdate>, String> {
    let mut pos = 0usize;
    let mut updates = Vec::new();
    let mut saw_flush = false;

    while pos < body.len() {
        if body.len() - pos < 4 {
            return Err("truncated pkt-line length header".to_owned());
        }
        let len_hex = std::str::from_utf8(&body[pos..pos + 4])
            .map_err(|_| "non-ASCII pkt-line length header".to_owned())?;
        let len = usize::from_str_radix(len_hex, 16)
            .map_err(|_| format!("invalid pkt-line length {len_hex:?}"))?;
        pos += 4;

        if len == 0 {
            saw_flush = true;
            break;
        }
        if len < 4 {
            return Err(format!("unexpected pkt-line control packet {len_hex}"));
        }
        let payload_len = len - 4;
        if body.len() - pos < payload_len {
            return Err("truncated pkt-line payload".to_owned());
        }
        let payload = &body[pos..pos + payload_len];
        pos += payload_len;

        // First command line may carry `\0<capabilities>`; subsequent lines do not.
        let command_bytes = match payload.iter().position(|&b| b == 0) {
            Some(nul) => {
                if !updates.is_empty() {
                    return Err("unexpected NUL capabilities on non-first command line".to_owned());
                }
                &payload[..nul]
            }
            None => payload,
        };
        let command = std::str::from_utf8(command_bytes)
            .map_err(|_| "non-UTF-8 git-receive-pack command line".to_owned())?;
        let command = command.strip_suffix('\n').unwrap_or(command);
        let mut parts = command.split(' ');
        let (Some(old_oid), Some(new_oid), Some(refname), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err("malformed git-receive-pack ref update line".to_owned());
        };
        if !valid_oid(old_oid) || !valid_oid(new_oid) || old_oid.len() != new_oid.len() {
            return Err("invalid object id in git-receive-pack command".to_owned());
        }
        if !valid_literal_ref(refname) {
            return Err(format!("invalid ref name {refname:?} in git-receive-pack"));
        }
        updates.push(RefUpdate {
            old_oid: old_oid.to_ascii_lowercase(),
            new_oid: new_oid.to_ascii_lowercase(),
            refname: refname.to_owned(),
        });
    }

    if !saw_flush {
        return Err("git-receive-pack command list missing flush-pkt (0000)".to_owned());
    }
    if updates.is_empty() {
        return Err("git-receive-pack contained no ref updates".to_owned());
    }
    Ok(updates)
}

/// Validates every proposed ref update in `body` against the grant's `refs`
/// allowlist and optional `expected_old_sha` constraint.
pub fn validate_receive_pack_body(
    body: &[u8],
    refs: Option<&[RefPattern]>,
    expected_old_sha: Option<&str>,
) -> Result<Vec<RefUpdate>, String> {
    let updates = parse_receive_pack_updates(body)?;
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
        for update in &updates {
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
    Ok(updates)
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
    fn parses_valid_single_and_multi_ref_updates() {
        let first = format!("{OLD} {NEW} refs/heads/cicada/a\0report-status side-band-64k\n");
        let second = format!("{ZERO} {NEW} refs/heads/cicada/b\n");
        let body = receive_pack_body(&[first.as_bytes(), second.as_bytes()]);
        let parsed = parse_receive_pack_updates(&body).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].refname, "refs/heads/cicada/a");
        assert_eq!(parsed[1].refname, "refs/heads/cicada/b");
        assert!(parsed[1].is_create());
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
        assert!(validate_receive_pack_body(b"0000", Some(&allowed), None).is_err());
    }
}
