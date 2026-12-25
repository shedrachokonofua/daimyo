//! Server-Sent Events framing for A2A streaming responses.
//!
//! The JSON-RPC binding puts one [`JsonRpcResponse`] in each event's `data`
//! field. Events are separated by a blank line; a line break inside `data` is
//! written as consecutive `data:` lines, which this decoder rejoins with `\n`.

use futures::Stream;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio_util::bytes::Bytes;

use crate::error::A2aError;
use crate::protocol::{JsonRpcResponse, StreamResult};

/// One complete SSE event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SseEvent {
    /// The `event:` field, when the server set one.
    pub event: Option<String>,
    /// The rejoined `data:` payload.
    pub data: String,
    /// The `id:` field, when the server set one.
    pub id: Option<String>,
}

/// Decodes an SSE byte stream into [`SseEvent`]s.
///
/// A chunk boundary may fall anywhere, including inside a UTF-8 sequence or a
/// line, so input is buffered until a full event (terminated by a blank line)
/// is available.
pub struct SseDecoder<S> {
    inner: S,
    buf: Vec<u8>,
    finished: bool,
}

impl<S> SseDecoder<S> {
    /// Wraps `inner`.
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            buf: Vec::new(),
            finished: false,
        }
    }
}

impl<S, E> Stream for SseDecoder<S>
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    type Item = Result<SseEvent, A2aError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if let Some(split) = event_boundary(&this.buf) {
                let raw = this.buf.drain(..split.at).collect::<Vec<_>>();
                this.buf.drain(..split.skip);
                match parse_event(&raw) {
                    Ok(None) => continue,
                    Ok(Some(event)) => return Poll::Ready(Some(Ok(event))),
                    Err(error) => return Poll::Ready(Some(Err(error))),
                }
            }
            if this.finished {
                if this.buf.iter().all(u8::is_ascii_whitespace) {
                    return Poll::Ready(None);
                }
                // A last event without its closing blank line is still
                // delivered when its data is whole JSON (every A2A payload
                // is). Anything else means the stream stopped in the middle
                // of an event: the agent may be gone (a pod deleted
                // mid-write, a reset connection), so this is a transport
                // failure, not malformed content.
                let raw = std::mem::take(&mut this.buf);
                return Poll::Ready(Some(match parse_event(&raw) {
                    Ok(Some(event))
                        if serde_json::from_str::<serde::de::IgnoredAny>(&event.data).is_ok() =>
                    {
                        Ok(event)
                    }
                    _ => Err(A2aError::Transport(
                        "stream ended inside an event".to_owned(),
                    )),
                }));
            }
            match Pin::new(&mut this.inner).poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => this.finished = true,
                Poll::Ready(Some(Err(error))) => {
                    // The byte stream itself failed (a reqwest body/transport
                    // error, e.g. "error decoding response body"): the agent
                    // may be gone, so this is a transport failure.
                    return Poll::Ready(Some(Err(A2aError::Transport(error.to_string()))));
                }
                Poll::Ready(Some(Ok(chunk))) => this.buf.extend_from_slice(&chunk),
            }
        }
    }
}

struct Boundary {
    /// Index of the first byte past the event.
    at: usize,
    /// Bytes of the separator to drop after the event.
    skip: usize,
}

/// Finds the first blank line, accepting both `\n\n` and `\r\n\r\n`.
fn event_boundary(buf: &[u8]) -> Option<Boundary> {
    let mut i = 0;
    while i + 1 < buf.len() {
        if buf[i] == b'\n' && buf[i + 1] == b'\n' {
            return Some(Boundary { at: i, skip: 2 });
        }
        if buf[i] == b'\r'
            && buf[i + 1] == b'\n'
            && i + 3 < buf.len()
            && buf[i + 2] == b'\r'
            && buf[i + 3] == b'\n'
        {
            return Some(Boundary { at: i, skip: 4 });
        }
        i += 1;
    }
    None
}

/// Parses one event block. `Ok(None)` is a comment-only or empty block.
fn parse_event(raw: &[u8]) -> Result<Option<SseEvent>, A2aError> {
    let text = std::str::from_utf8(raw)
        .map_err(|_| A2aError::Malformed("event is not utf-8".to_owned()))?;
    let mut event = None;
    let mut id = None;
    let mut data: Vec<&str> = Vec::new();
    for line in text.split('\n') {
        let line = line.strip_suffix('\r').unwrap_or(line);
        if line.is_empty() || line.starts_with(':') {
            continue;
        }
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "event" => event = Some(value.to_owned()),
            "id" => id = Some(value.to_owned()),
            "data" => data.push(value),
            _ => {}
        }
    }
    if data.is_empty() && event.is_none() {
        return Ok(None);
    }
    Ok(Some(SseEvent {
        event,
        data: data.join("\n"),
        id,
    }))
}

/// Decodes a `message/stream` or `tasks/resubscribe` body into JSON-RPC responses.
pub fn decode_responses<S, E>(
    body: S,
) -> impl Stream<Item = Result<JsonRpcResponse<StreamResult>, A2aError>>
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    futures::StreamExt::filter_map(SseDecoder::new(body), |event| {
        let item = match event {
            Err(error) => Some(Err(error)),
            Ok(event) => Some(decode_data::<JsonRpcResponse<StreamResult>>(&event.data)),
        };
        async move { item }
    })
}

/// Deserializes an SSE `data` payload, with every NUL character in it replaced
/// by U+FFFD.
///
/// JSON allows `\u0000` in a string and an agent's tool output can hold one,
/// but PostgreSQL stores it in neither `jsonb` nor `text`. Passed on, it fails
/// the write of its event, and a reattached stream replays that same event, so
/// the turn would fail again on every retry.
pub fn decode_data<T: DeserializeOwned>(data: &str) -> Result<T, A2aError> {
    if data.is_empty() {
        return Err(A2aError::Malformed("event has no data".to_owned()));
    }
    let malformed = |error: serde_json::Error| A2aError::Malformed(error.to_string());
    // A NUL reaches a JSON string only as this escape. An escaped backslash
    // before `u0000` also matches; the parsed text decides.
    if !data.contains("\\u0000") {
        return serde_json::from_str(data).map_err(malformed);
    }
    let mut value = serde_json::from_str(data).map_err(malformed)?;
    replace_nul(&mut value);
    serde_json::from_value(value).map_err(malformed)
}

/// Replaces NUL in `value`'s strings and object keys. Of two keys that become
/// equal, the later one in the object's order wins.
fn replace_nul(value: &mut Value) {
    match value {
        Value::String(text) if text.contains('\0') => *text = text.replace('\0', "\u{FFFD}"),
        Value::Array(items) => items.iter_mut().for_each(replace_nul),
        Value::Object(fields) => {
            fields.values_mut().for_each(replace_nul);
            if fields.keys().any(|key| key.contains('\0')) {
                *fields = std::mem::take(fields)
                    .into_iter()
                    .map(|(key, value)| (key.replace('\0', "\u{FFFD}"), value))
                    .collect();
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;

    #[tokio::test]
    async fn rejoins_split_chunks_and_multiline_data() {
        let chunks = vec![
            Ok::<_, String>(Bytes::from("data: {\"a\":")),
            Ok(Bytes::from("1}\n\ndata: line-1\ndata: line-2\n\n")),
        ];
        let mut decoded = SseDecoder::new(futures::stream::iter(chunks));
        let first = decoded.next().await.unwrap().unwrap();
        assert_eq!(first.data, "{\"a\":1}");
        let second = decoded.next().await.unwrap().unwrap();
        assert_eq!(second.data, "line-1\nline-2");
        assert!(decoded.next().await.is_none());
    }

    #[tokio::test]
    async fn accepts_crlf_and_ignores_comments() {
        let raw = ": keep-alive\r\ndata: {\"ok\":true}\r\n\r\n";
        let mut decoded =
            SseDecoder::new(futures::stream::iter([Ok::<_, String>(Bytes::from(raw))]));
        let event = decoded.next().await.unwrap().unwrap();
        assert_eq!(event.data, "{\"ok\":true}");
    }

    #[tokio::test]
    async fn a_body_error_mid_transfer_is_transport_not_malformed() {
        let chunks = vec![
            Ok::<_, String>(Bytes::from("data: {\"a\":1}\n\n")),
            Err("error decoding response body".to_owned()),
        ];
        let mut decoded = SseDecoder::new(futures::stream::iter(chunks));
        assert!(decoded.next().await.unwrap().is_ok());
        let error = decoded.next().await.unwrap().unwrap_err();
        assert!(
            matches!(&error, A2aError::Transport(message) if message.contains("error decoding response body")),
            "got {error:?}"
        );
    }

    #[tokio::test]
    async fn a_stream_ending_inside_an_event_is_transport_not_malformed() {
        let chunks = vec![Ok::<_, String>(Bytes::from("data: {\"a\":"))];
        let mut decoded = SseDecoder::new(futures::stream::iter(chunks));
        let error = decoded.next().await.unwrap().unwrap_err();
        assert!(matches!(&error, A2aError::Transport(_)), "got {error:?}");
    }

    #[tokio::test]
    async fn a_whole_last_event_without_its_blank_line_is_delivered() {
        let chunks = vec![Ok::<_, String>(Bytes::from("data: {\"final\":true}"))];
        let mut decoded = SseDecoder::new(futures::stream::iter(chunks));
        let event = decoded.next().await.unwrap().unwrap();
        assert_eq!(event.data, "{\"final\":true}");
        assert!(decoded.next().await.is_none());
    }

    #[test]
    fn a_nul_in_a_string_or_key_is_replaced() {
        let value: Value = decode_data(
            r#"{"result":{"text":"a\u0000b","list":["\u0000",1],"k\u0000":{"deep":"x\u0000"}}}"#,
        )
        .unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "result": {
                    "text": "a\u{FFFD}b",
                    "list": ["\u{FFFD}", 1],
                    "k\u{FFFD}": {"deep": "x\u{FFFD}"}
                }
            })
        );
    }

    #[test]
    fn text_that_only_spells_the_escape_is_kept() {
        let value: Value = decode_data(r#"{"text":"a\\u0000b"}"#).unwrap();
        assert_eq!(value["text"], r"a\u0000b");
    }

    #[tokio::test]
    async fn bad_json_in_a_complete_event_stays_malformed() {
        let chunks = vec![Ok::<_, String>(Bytes::from("data: {not-json\n\n"))];
        let mut decoded = SseDecoder::new(futures::stream::iter(chunks));
        let event = decoded.next().await.unwrap().unwrap();
        let error = decode_data::<serde_json::Value>(&event.data).unwrap_err();
        assert!(matches!(&error, A2aError::Malformed(_)), "got {error:?}");
    }
}
