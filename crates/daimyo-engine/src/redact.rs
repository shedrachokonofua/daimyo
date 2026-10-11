//! Key material kept out of stored failure messages (§9.1).
//!
//! LiteLLM names the virtual key a refused call belongs to in its own message,
//! as `sk-` followed by the key or a truncated tail (`sk-...cwaA`). A harness
//! passes such a message through as the task's failure. The engine stores that
//! message on the task row, on its state event and in its API view, so every
//! failure message is redacted before it is kept.

/// Stands in for each key fragment.
const REDACTED: &str = "[redacted key]";

/// The prefix of every virtual key the gateway issues.
const KEY_PREFIX: &str = "sk-";

/// Replaces every `sk-` key fragment in `message` with [`REDACTED`].
///
/// A fragment starts at `sk-` on a word boundary and runs over the characters
/// a key or its truncated tail is made of. A word that merely ends in `sk-`
/// (`task-`, `risk-`) is kept as it is.
pub(crate) fn failure_message(message: &str) -> String {
    let mut out = String::with_capacity(message.len());
    let mut rest = message;
    while let Some(at) = rest.find(KEY_PREFIX) {
        let tail = &rest[at + KEY_PREFIX.len()..];
        let run = tail.find(|c: char| !is_key_char(c)).unwrap_or(tail.len());
        let on_boundary = rest[..at]
            .chars()
            .next_back()
            .is_none_or(|c| !c.is_ascii_alphanumeric());
        if run == 0 || !on_boundary {
            out.push_str(&rest[..at + KEY_PREFIX.len()]);
            rest = tail;
            continue;
        }
        out.push_str(&rest[..at]);
        out.push_str(REDACTED);
        rest = &tail[run..];
    }
    out.push_str(rest);
    out
}

/// Whether `c` can appear in a key or in the `...` a gateway truncates it with.
fn is_key_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '…')
}

#[cfg(test)]
mod tests {
    use super::failure_message;

    #[test]
    fn a_gateway_key_tail_is_redacted_and_the_rest_kept() {
        let message = "claude-code: model budget exceeded: Budget has been exceeded! \
                       Key=key (sk-...cwaA)";
        let redacted = failure_message(message);
        assert_eq!(
            redacted,
            "claude-code: model budget exceeded: Budget has been exceeded! \
             Key=key ([redacted key])"
        );
        assert!(!redacted.contains("sk-"));
    }

    #[test]
    fn every_key_in_a_message_is_redacted() {
        let redacted = failure_message("tried sk-e2e-0123456789abcdef, then sk-live_b.c…");
        assert_eq!(redacted, "tried [redacted key], then [redacted key]");
        assert!(!redacted.contains("sk-"));
    }

    #[test]
    fn words_that_end_in_the_prefix_are_kept() {
        let message = "task-1 risk-averse desk-lamp sk- and sk-";
        assert_eq!(failure_message(message), message);
    }

    #[test]
    fn a_message_without_a_key_is_unchanged() {
        let message = "the agent refused the task stream";
        assert_eq!(failure_message(message), message);
    }
}
