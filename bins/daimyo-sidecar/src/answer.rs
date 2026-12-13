//! Learning how a proxied `tools/call` ended, from its answer as it streams
//! to the agent (§15.4).
//!
//! The answer is never held: [`TracedAnswer`] passes every frame on as it
//! arrives and feeds a copy through [`Scan`], which reads JSON one byte at a
//! time and keeps only the few fields that say whether the call failed. So a
//! JSON answer of any size, chunked or not, and an SSE stream are read alike,
//! and the call's span ends when the answer does, not when it starts.

use bytes::Bytes;
use hyper::body::{Body, Frame, SizeHint};

use crate::proxy::ProxyBody;

/// The longest key or scalar a scan keeps: enough for `isError` and any
/// JSON-RPC error code; anything longer cannot be one of them.
const FIELD_MAX: usize = 24;

/// What one JSON-RPC message said about the call, once it closed.
#[derive(Debug, PartialEq, Eq)]
pub enum Message {
    /// A request or notification the server sent on the stream (it has a
    /// `method`): not the answer.
    Other,
    /// The answer: `None` for a successful call, else its `error.type`.
    Answer(Option<String>),
}

/// The top-level key a scan is inside.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Top {
    Method,
    Result,
    Error,
    Other,
}

/// The second-level key a scan is inside.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Inner {
    IsError,
    Code,
    Other,
}

/// What the scan is collecting the bytes of.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Collect {
    Nothing,
    Key,
    IsError,
    Code,
}

/// An incremental reader of one JSON value that remembers only whether it is
/// a JSON-RPC request (`method`), an error (`error.code`), or a tool result
/// that failed (`result.isError: true`).
#[derive(Default)]
pub struct Scan {
    /// One entry per open container: `true` for an object.
    stack: Vec<bool>,
    in_string: bool,
    escaped: bool,
    /// The next string in the innermost object is a key.
    expect_key: bool,
    /// A scalar (number, `true`, ...) is being read.
    in_scalar: bool,
    collect: Option<Collect>,
    field: Vec<u8>,
    top: Option<Top>,
    inner: Option<Inner>,
    method: bool,
    error: bool,
    code: Option<String>,
    is_error: bool,
    /// The value is not one JSON object: nothing it says counts.
    not_object: bool,
}

impl Scan {
    /// Reads `bytes`, and returns the message once its top-level value has
    /// closed; bytes after that are not read.
    pub fn feed(&mut self, bytes: &[u8]) -> Option<Message> {
        for &byte in bytes {
            if let Some(message) = self.byte(byte) {
                return Some(message);
            }
        }
        None
    }

    fn byte(&mut self, byte: u8) -> Option<Message> {
        if self.in_string {
            if self.escaped {
                self.escaped = false;
            } else if byte == b'\\' {
                self.escaped = true;
            } else if byte == b'"' {
                self.in_string = false;
                return self.end_string();
            }
            self.keep(byte);
            return None;
        }
        if self.in_scalar {
            if matches!(byte, b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r') {
                self.end_scalar();
                if self.stack.is_empty() {
                    // A bare top-level scalar: nothing to read.
                    self.not_object = true;
                    return Some(self.message());
                }
            } else {
                self.keep(byte);
                return None;
            }
        }
        match byte {
            b' ' | b'\t' | b'\n' | b'\r' | b':' => None,
            b'"' => {
                self.in_string = true;
                if self.expect_key && self.stack.last() == Some(&true) {
                    self.expect_key = false;
                    self.start(Collect::Key, self.stack.len() <= 2);
                } else {
                    self.value(false);
                }
                None
            }
            b'{' | b'[' => {
                let object = byte == b'{';
                self.value(object);
                if self.stack.is_empty() && !object {
                    self.not_object = true;
                }
                self.stack.push(object);
                self.expect_key = object;
                None
            }
            b'}' | b']' => {
                self.stack.pop();
                self.expect_key = false;
                self.stack.is_empty().then(|| self.message())
            }
            b',' => {
                self.expect_key = self.stack.last() == Some(&true);
                None
            }
            _ => {
                self.in_scalar = true;
                let collect = match (self.stack.len(), self.top, self.inner) {
                    (2, Some(Top::Result), Some(Inner::IsError)) => Collect::IsError,
                    (2, Some(Top::Error), Some(Inner::Code)) => Collect::Code,
                    _ => Collect::Nothing,
                };
                self.start(collect, true);
                self.keep(byte);
                None
            }
        }
    }

    /// A value starts at the current depth; `object` when it is an object.
    fn value(&mut self, object: bool) {
        if self.stack.len() == 1 {
            match self.top {
                Some(Top::Method) => self.method = true,
                Some(Top::Error) if object => self.error = true,
                _ => {}
            }
        }
        if !self.in_string {
            return;
        }
        // A string value: read through without collecting.
        self.start(Collect::Nothing, false);
    }

    fn start(&mut self, collect: Collect, keep: bool) {
        self.field.clear();
        self.collect = keep.then_some(collect);
    }

    fn keep(&mut self, byte: u8) {
        match self.collect {
            Some(Collect::Nothing) | None => {}
            Some(_) if self.field.len() >= FIELD_MAX => self.collect = None,
            Some(_) => self.field.push(byte),
        }
    }

    fn end_string(&mut self) -> Option<Message> {
        if self.collect == Some(Collect::Key) {
            let key = self.field.as_slice();
            match self.stack.len() {
                1 => {
                    self.top = Some(match key {
                        b"method" => Top::Method,
                        b"result" => Top::Result,
                        b"error" => Top::Error,
                        _ => Top::Other,
                    });
                    self.inner = None;
                }
                2 => {
                    self.inner = Some(match key {
                        b"isError" => Inner::IsError,
                        b"code" => Inner::Code,
                        _ => Inner::Other,
                    });
                }
                _ => {}
            }
        } else if self.stack.is_empty() {
            self.not_object = true;
            self.collect = None;
            return Some(self.message());
        }
        self.collect = None;
        None
    }

    fn end_scalar(&mut self) {
        self.in_scalar = false;
        match self.collect.take() {
            Some(Collect::IsError) => self.is_error = self.field == b"true",
            Some(Collect::Code) => self.code = String::from_utf8(self.field.clone()).ok(),
            _ => {}
        }
    }

    fn message(&self) -> Message {
        if self.not_object || self.method {
            return Message::Other;
        }
        if self.error {
            let code = self.code.clone().filter(|code| !code.is_empty());
            return Message::Answer(Some(code.unwrap_or_else(|| "jsonrpc_error".to_owned())));
        }
        Message::Answer(self.is_error.then(|| "tool_error".to_owned()))
    }

    /// Ends a value cut short: a top-level scalar ends with its bytes.
    fn finish(&mut self) -> Option<Message> {
        if self.in_scalar && self.stack.is_empty() {
            self.not_object = true;
            return Some(Message::Other);
        }
        None
    }
}

/// Where an SSE line is.
#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum Line {
    /// Reading the field name.
    #[default]
    Field,
    /// In a `data` value, before its first byte (one space is skipped).
    DataStart,
    Data,
    /// In any other field's value, or a field name too long to be `data`.
    Skip,
}

/// Reads SSE events and the JSON-RPC message each one's `data` carries.
#[derive(Default)]
pub struct Events {
    line: Line,
    field: Vec<u8>,
    /// The current line is empty so far.
    empty: bool,
    /// The last byte was `\r`, so a following `\n` ends nothing more.
    after_cr: bool,
    /// The event has had a `data` line, so the next one starts with `\n`.
    had_data: bool,
    scan: Scan,
    /// The current event's message has closed; later data is ignored.
    read: bool,
}

impl Events {
    fn new() -> Self {
        Self {
            empty: true,
            ..Self::default()
        }
    }

    /// Reads `bytes`, and returns the first answer that closes in them.
    pub fn feed(&mut self, bytes: &[u8]) -> Option<Option<String>> {
        for &byte in bytes {
            if let Some(answer) = self.byte(byte) {
                return Some(answer);
            }
        }
        None
    }

    fn byte(&mut self, byte: u8) -> Option<Option<String>> {
        if byte == b'\n' && self.after_cr {
            self.after_cr = false;
            return None;
        }
        self.after_cr = byte == b'\r';
        if matches!(byte, b'\n' | b'\r') {
            let event_end = self.empty;
            if self.line == Line::Field && self.field == b"data" {
                // `data` with no colon is a data line with an empty value.
                self.data_line();
            }
            self.line = Line::Field;
            self.field.clear();
            self.empty = true;
            if event_end {
                return self.end_event();
            }
            return None;
        }
        self.empty = false;
        match self.line {
            Line::Field if byte == b':' => {
                self.line = if self.field == b"data" {
                    self.data_line();
                    Line::DataStart
                } else {
                    Line::Skip
                };
            }
            Line::Field if self.field.len() < 8 => self.field.push(byte),
            Line::Field => self.line = Line::Skip,
            Line::DataStart if byte == b' ' => self.line = Line::Data,
            Line::DataStart | Line::Data => {
                self.line = Line::Data;
                return self.data(&[byte]);
            }
            Line::Skip => {}
        }
        None
    }

    /// A `data` line starts: lines after the first are joined with `\n`.
    fn data_line(&mut self) {
        if self.had_data {
            let _ = self.data(b"\n");
        }
        self.had_data = true;
    }

    fn data(&mut self, bytes: &[u8]) -> Option<Option<String>> {
        if self.read {
            return None;
        }
        match self.scan.feed(bytes)? {
            Message::Answer(error) => Some(error),
            Message::Other => {
                self.read = true;
                None
            }
        }
    }

    fn end_event(&mut self) -> Option<Option<String>> {
        let answer = match (self.read, self.scan.finish()) {
            (false, Some(Message::Answer(error))) => Some(error),
            _ => None,
        };
        self.scan = Scan::default();
        self.read = false;
        self.had_data = false;
        answer
    }
}

/// How an answer is read.
enum Reader {
    Json(Scan),
    Sse(Events),
    /// The answer has been read; the rest streams through unread.
    Done,
}

/// An upstream answer to one `tools/call`, streamed to the agent while it
/// is read for how the call ended, which goes on `span` as `error.type`.
///
/// The span lives as long as this body: it ends when the answer has been
/// sent whole, or when the agent stops reading. An answer that never came
/// is `no_answer`, a stream the agent dropped first is `cancelled`, and an
/// upstream that failed mid-answer is `upstream_error`.
pub struct TracedAnswer {
    inner: ProxyBody,
    reader: Reader,
    span: tracing::Span,
    ended: bool,
}

impl TracedAnswer {
    /// Reads `inner`, an SSE stream when `event_stream`, else one JSON message.
    pub fn new(inner: ProxyBody, event_stream: bool, span: tracing::Span) -> Self {
        Self {
            inner,
            reader: if event_stream {
                Reader::Sse(Events::new())
            } else {
                Reader::Json(Scan::default())
            },
            span,
            ended: false,
        }
    }

    fn read(&mut self, bytes: &[u8]) {
        let answer = match &mut self.reader {
            Reader::Json(scan) => match scan.feed(bytes) {
                Some(Message::Answer(error)) => Some(error),
                Some(Message::Other) => Some(None),
                None => None,
            },
            Reader::Sse(events) => events.feed(bytes),
            Reader::Done => None,
        };
        if let Some(error) = answer {
            self.reader = Reader::Done;
            if let Some(error) = error {
                self.span.record("error.type", error.as_str());
            }
        }
    }

    fn end(&mut self, error: Option<&str>) {
        if std::mem::replace(&mut self.ended, true) {
            return;
        }
        if let Reader::Json(scan) = &mut self.reader
            && let Some(message) = scan.finish()
        {
            self.reader = Reader::Done;
            if let Message::Answer(Some(error)) = message {
                self.span.record("error.type", error.as_str());
            }
        }
        if let Reader::Sse(events) = &mut self.reader
            && let Some(answer) = events.end_event()
        {
            self.reader = Reader::Done;
            if let Some(error) = answer {
                self.span.record("error.type", error.as_str());
            }
        }
        let error = error.or(match self.reader {
            Reader::Done => None,
            _ => Some("no_answer"),
        });
        if let Some(error) = error {
            self.span.record("error.type", error);
        }
    }
}

impl Drop for TracedAnswer {
    fn drop(&mut self) {
        let cut = (!self.inner.ended()).then_some("cancelled");
        self.end(cut.filter(|_| !matches!(self.reader, Reader::Done)));
    }
}

impl Body for TracedAnswer {
    type Data = Bytes;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let polled = std::pin::Pin::new(&mut self.inner).poll_frame(cx);
        match &polled {
            std::task::Poll::Ready(Some(Ok(frame))) => {
                if let Some(bytes) = frame.data_ref() {
                    let bytes = bytes.clone();
                    self.read(&bytes);
                }
                if self.inner.ended() {
                    self.end(None);
                }
            }
            std::task::Poll::Ready(Some(Err(_))) => self.end(Some("upstream_error")),
            std::task::Poll::Ready(None) => self.end(None),
            std::task::Poll::Pending => {}
        }
        polled
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// Reads a whole body for tests.
#[cfg(test)]
pub(crate) async fn collect(body: TracedAnswer) -> Bytes {
    use http_body_util::BodyExt as _;
    body.collect().await.unwrap().to_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn json(body: &[u8]) -> Option<Message> {
        Scan::default().feed(body)
    }

    /// Every way of cutting `body` into two chunks reads the same.
    fn every_split(body: &[u8], read: impl Fn(&[&[u8]]) -> Option<Option<String>>) {
        let whole = read(&[body]);
        for at in 0..=body.len() {
            assert_eq!(read(&[&body[..at], &body[at..]]), whole, "split at {at}");
        }
        let bytes: Vec<&[u8]> = body.chunks(1).collect();
        assert_eq!(read(&bytes), whole, "byte by byte");
    }

    fn json_chunks(chunks: &[&[u8]]) -> Option<Option<String>> {
        let mut scan = Scan::default();
        for chunk in chunks {
            if let Some(message) = scan.feed(chunk) {
                return match message {
                    Message::Answer(error) => Some(error),
                    Message::Other => Some(Some("other".into())),
                };
            }
        }
        None
    }

    fn sse_chunks(chunks: &[&[u8]]) -> Option<Option<String>> {
        let mut events = Events::new();
        for chunk in chunks {
            if let Some(answer) = events.feed(chunk) {
                return Some(answer);
            }
        }
        events.end_event()
    }

    #[test]
    fn a_json_answer_names_how_the_call_ended() {
        let ok = br#"{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"isError: true"}],"isError":false}}"#;
        assert_eq!(json(ok), Some(Message::Answer(None)));
        let failed =
            br#"{ "jsonrpc" : "2.0", "id" : 1, "result" : { "content" : [], "isError" : true } }"#;
        assert_eq!(
            json(failed),
            Some(Message::Answer(Some("tool_error".into())))
        );
        let error =
            br#"{"jsonrpc":"2.0","id":1,"error":{"message":"bad \"code\": 1","code":-32602}}"#;
        assert_eq!(json(error), Some(Message::Answer(Some("-32602".into()))));
        let no_code = br#"{"jsonrpc":"2.0","id":1,"error":{"message":"bad"}}"#;
        assert_eq!(
            json(no_code),
            Some(Message::Answer(Some("jsonrpc_error".into())))
        );
        let nested =
            br#"{"id":1,"result":{"structuredContent":{"isError":true,"error":{"code":1}}}}"#;
        assert_eq!(
            json(nested),
            Some(Message::Answer(None)),
            "only the top level counts"
        );
        let notification = br#"{"jsonrpc":"2.0","method":"notifications/progress","params":{}}"#;
        assert_eq!(json(notification), Some(Message::Other));
        assert_eq!(json(br#"[{"id":1,"result":{}}]"#), Some(Message::Other));
        assert_eq!(json(br#""text""#), Some(Message::Other));
        assert_eq!(json(br#"{"id":1,"result":{"#), None, "not closed yet");
    }

    #[test]
    fn a_json_answer_reads_the_same_however_it_is_chunked() {
        for body in [
            &br#"{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"a\\\"}b"}],"isError":true}}"#[..],
            br#"{"jsonrpc":"2.0","id":1,"error":{"code":-32001,"message":"x"}}"#,
            br#"{"id":1,"result":{"isError":false}}"#,
        ] {
            every_split(body, json_chunks);
        }
    }

    #[test]
    fn an_sse_answer_is_the_first_event_without_a_method() {
        let stream = b"event: message\r\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\r\ndata: \"params\":{\"isError\":true}}\r\n\r\n: keepalive\r\n\r\nid: 7\ndata:{\"jsonrpc\":\"2.0\",\"id\":3,\ndata: \"result\":{\"content\":[],\"isError\":true}}\n\n";
        assert_eq!(sse_chunks(&[stream]), Some(Some("tool_error".into())));
        every_split(stream, sse_chunks);

        let ok = b"data: {\"id\":3,\"result\":{\"content\":[]}}\n\n";
        assert_eq!(sse_chunks(&[ok]), Some(None));
        every_split(ok, sse_chunks);

        let only_progress = b"data: {\"method\":\"notifications/progress\"}\n\n";
        assert_eq!(sse_chunks(&[only_progress]), None, "no answer came");
    }

    fn traced(body: Bytes, event_stream: bool) -> TracedAnswer {
        TracedAnswer::new(ProxyBody::once(body), event_stream, tracing::Span::none())
    }

    #[tokio::test]
    async fn the_answer_streams_through_unchanged() {
        let body = Bytes::from_static(b"data: {\"id\":1,\"result\":{}}\n\n");
        let answer = traced(body.clone(), true);
        assert_eq!(answer.size_hint().exact(), Some(body.len() as u64));
        assert_eq!(collect(answer).await, body);
    }

    /// Streams `body` through a traced answer under an exporting subscriber,
    /// reading `frames` of it (all when `None`), and returns the tool span.
    fn exported(body: &'static [u8], frames: Option<usize>) -> opentelemetry_sdk::trace::SpanData {
        let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
        let provider = daimyo_telemetry::tracer_provider("daimyo-sidecar", exporter.clone());
        // See mcp.rs: a second dispatcher keeps callsite interest per thread.
        let _second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        tracing::subscriber::with_default(
            daimyo_telemetry::subscriber("daimyo-sidecar", std::io::sink, Some(&provider)),
            || {
                tracing::callsite::rebuild_interest_cache();
                let span =
                    tracing::info_span!("execute_tool", "error.type" = tracing::field::Empty);
                // Two frames, so an early drop leaves the answer unread.
                let (head, tail) = body.split_at(body.len() / 2);
                let inner =
                    ProxyBody::chunks(vec![Bytes::from_static(head), Bytes::from_static(tail)]);
                let mut answer = TracedAnswer::new(inner, body.starts_with(b"data"), span);
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap();
                runtime.block_on(async {
                    use http_body_util::BodyExt as _;
                    let mut read = 0;
                    while frames.is_none_or(|frames| read < frames) {
                        if answer.frame().await.is_none() {
                            break;
                        }
                        read += 1;
                    }
                });
                drop(answer);
            },
        );
        provider.force_flush().unwrap();
        exporter
            .get_finished_spans()
            .unwrap()
            .into_iter()
            .find(|span| span.name == "execute_tool")
            .expect("the span ended with the answer")
    }

    fn error_type(span: &opentelemetry_sdk::trace::SpanData) -> Option<String> {
        span.attributes
            .iter()
            .find(|kv| kv.key.as_str() == "error.type")
            .map(|kv| kv.value.as_str().into_owned())
    }

    #[test]
    fn the_span_ends_with_how_the_answer_said_the_call_ended() {
        let sse = b"data: {\"method\":\"notifications/progress\"}\n\ndata: {\"id\":1,\"result\":{\"isError\":true}}\n\n";
        assert_eq!(
            error_type(&exported(sse, None)).as_deref(),
            Some("tool_error")
        );
        let json = br#"{"id":1,"error":{"code":-32603,"message":"boom"}}"#;
        assert_eq!(error_type(&exported(json, None)).as_deref(), Some("-32603"));
        let ok = br#"{"id":1,"result":{"content":[]}}"#;
        assert_eq!(error_type(&exported(ok, None)), None);
        let progress = b"data: {\"method\":\"notifications/progress\"}\n\n";
        assert_eq!(
            error_type(&exported(progress, None)).as_deref(),
            Some("no_answer")
        );
        assert_eq!(
            error_type(&exported(ok, Some(1))).as_deref(),
            Some("cancelled")
        );
    }

    #[test]
    fn an_answer_ends_once() {
        let mut answer = traced(Bytes::new(), false);
        answer.end(None);
        assert!(matches!(answer.reader, Reader::Json(_)), "no answer came");
        answer.end(Some("upstream_error"));
        assert!(answer.ended);
    }
}
