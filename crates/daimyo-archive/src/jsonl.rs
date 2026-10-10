//! Streaming JSON Lines validation for dataset uploads (§15.3).
//!
//! Every non-blank line must be one JSON value; the first bad line is named by
//! its 1-based number so the caller can fix the file.

use crate::error::ArchiveError;

/// Validates a JSON Lines body chunk by chunk, buffering only the current line.
#[derive(Debug, Default)]
pub(crate) struct JsonLines {
    /// Bytes of the line not yet terminated by `\n`.
    pending: Vec<u8>,
    /// Number of the line `pending` belongs to (1-based once started).
    line: usize,
}

impl JsonLines {
    /// Validates every line `chunk` completes.
    pub(crate) fn feed(&mut self, chunk: &[u8]) -> Result<(), ArchiveError> {
        let mut rest = chunk;
        while let Some(end) = rest.iter().position(|&byte| byte == b'\n') {
            self.pending.extend_from_slice(&rest[..end]);
            self.check_pending()?;
            rest = &rest[end + 1..];
        }
        self.pending.extend_from_slice(rest);
        Ok(())
    }

    /// Validates the final, unterminated line.
    pub(crate) fn finish(mut self) -> Result<(), ArchiveError> {
        if self.pending.is_empty() {
            return Ok(());
        }
        self.check_pending()
    }

    /// Checks the buffered line and starts the next one.
    fn check_pending(&mut self) -> Result<(), ArchiveError> {
        self.line += 1;
        let line = std::mem::take(&mut self.pending);
        let text = line.strip_suffix(b"\r").unwrap_or(&line);
        if text.iter().all(u8::is_ascii_whitespace) {
            return Ok(());
        }
        serde_json::from_slice::<serde::de::IgnoredAny>(text)
            .map(|_| ())
            .map_err(|err| ArchiveError::InvalidJsonLines {
                line: self.line,
                detail: err.to_string(),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn validate(chunks: &[&[u8]]) -> Result<(), ArchiveError> {
        let mut lines = JsonLines::default();
        for chunk in chunks {
            lines.feed(chunk)?;
        }
        lines.finish()
    }

    #[test]
    fn accepts_json_lines_split_across_chunks() {
        validate(&[b"{\"a\":", b"1}\n[1,2]\r\n\n\"x\""]).unwrap();
        validate(&[b"{\"a\":1}\n"]).unwrap();
        validate(&[]).unwrap();
    }

    #[test]
    fn names_the_first_invalid_line() {
        let err = validate(&[b"{\"a\":1}\nnot json\n{}\n"]).unwrap_err();
        assert!(
            matches!(err, ArchiveError::InvalidJsonLines { line: 2, .. }),
            "{err:?}"
        );
        let err = validate(&[b"{}\n{\"open\":"]).unwrap_err();
        assert!(
            matches!(err, ArchiveError::InvalidJsonLines { line: 2, .. }),
            "{err:?}"
        );
        let err = validate(&[b"hello world"]).unwrap_err();
        assert!(
            matches!(err, ArchiveError::InvalidJsonLines { line: 1, .. }),
            "{err:?}"
        );
    }
}
