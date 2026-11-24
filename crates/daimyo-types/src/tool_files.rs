//! File rules on an `mcp` grant (§9.1, §9.6): how a tool's file argument or
//! file result travels as plain HTTP through one of the agent's `http`
//! grants instead of as base64 inside JSON-RPC.
//!
//! This is a Daimyo convention, not part of MCP. A tool call names a file by
//! path — `{"$file": "<path>"}` as the value of the argument a rule names,
//! or a string `"$out"` argument — and the sidecar, which holds the
//! credential and a writable view of the workspace, moves the bytes. The
//! shapes here are shared by the compiler, which validates a rule, and the
//! sidecar, which applies it.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// The key of the object that names a file to upload: `{"$file": "<path>"}`.
pub const FILE_KEY: &str = "$file";

/// The argument that names where a download is saved: `"$out": "<path>"`.
pub const OUT_KEY: &str = "$out";

/// The reserved placeholder for the file's base name in a path template.
const FILE_NAME_PLACEHOLDER: &str = "$name";

/// Headers a rule may not set: the credential's and the ones that describe
/// the connection or the body, which the sidecar writes itself.
const FORBIDDEN_HEADERS: [&str; 11] = [
    "authorization",
    "proxy-authorization",
    "x-api-key",
    "host",
    "content-length",
    "transfer-encoding",
    "connection",
    "keep-alive",
    "upgrade",
    "te",
    "trailer",
];

/// One file rule of an `mcp` grant (§9.6): one tool, and how its file
/// argument (`upload`), its file result (`download`), or both travel.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct McpFileRule {
    /// The tool the rule applies to, by its exact name on the server.
    pub tool: String,
    /// How a file argument of the tool is sent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upload: Option<McpFileUpload>,
    /// How a file result of the tool is fetched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub download: Option<McpFileDownload>,
}

/// The HTTP method an upload is sent with (§9.6).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
pub enum UploadMethod {
    /// `PUT`, as WebDAV takes a file.
    #[default]
    #[serde(rename = "PUT")]
    Put,
    /// `POST`.
    #[serde(rename = "POST")]
    Post,
}

impl UploadMethod {
    /// The method's name on the wire.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Put => "PUT",
            Self::Post => "POST",
        }
    }
}

/// How a tool's file argument is sent (§9.6): when the call passes
/// `{"$file": "<path>"}` as `argument`, the file is the body of one request
/// through the `via` grant and the call never reaches the MCP server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct McpFileUpload {
    /// The tool argument that may carry a file.
    pub argument: String,
    /// Name of an `http` grant of the same agent: its base URL, path
    /// prefixes and credential carry the request.
    pub via: String,
    /// The request method; `PUT` when omitted.
    #[serde(default)]
    pub method: UploadMethod,
    /// The request path below the grant's base URL. `{name}` is the call's
    /// string argument `name`, each of its `/`-separated segments
    /// percent-encoded; `{$name}` is the file's base name.
    pub path: String,
    /// Extra request headers.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub headers: Vec<McpFileHeader>,
}

/// One request header of an upload (§9.6).
///
/// Exactly one of `value` and `argument` is set. With `argument` the header
/// carries that string argument of the call and is sent only when the call
/// has it; with `unlessArgument` the header is sent only when the call lacks
/// that argument.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct McpFileHeader {
    /// The header's name.
    pub name: String,
    /// A fixed value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    /// The string argument of the call whose value is sent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub argument: Option<String>,
    /// An argument whose presence in the call suppresses the header.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unless_argument: Option<String>,
}

/// How a tool's file result is fetched (§9.6): when the call passes a
/// string `"$out"`, the sidecar GETs `path` through the `via` grant into
/// that file and the call never reaches the MCP server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct McpFileDownload {
    /// Name of an `http` grant of the same agent.
    pub via: String,
    /// The request path below the grant's base URL, a template as for an
    /// upload; `{$name}` is the base name of `$out`.
    pub path: String,
}

impl McpFileRule {
    /// Checks the rule's own shape: a tool, at least one direction, argument
    /// and header names, and well-formed path templates. That `via` names an
    /// `http` grant and that the tool is in the grant's allowlist is checked
    /// by the compiler, which sees the whole agent.
    pub fn validate(&self) -> Result<(), String> {
        if self.tool.is_empty() {
            return Err("tool is empty".to_owned());
        }
        if self.upload.is_none() && self.download.is_none() {
            return Err(format!(
                "the rule for tool {:?} sets neither upload nor download",
                self.tool
            ));
        }
        if let Some(upload) = &self.upload {
            upload
                .validate()
                .map_err(|error| format!("tool {:?} upload: {error}", self.tool))?;
        }
        if let Some(download) = &self.download {
            PathTemplate::parse(&download.path)
                .map_err(|error| format!("tool {:?} download: {error}", self.tool))?;
        }
        Ok(())
    }
}

impl McpFileUpload {
    /// Checks the upload's argument name, path template and headers.
    fn validate(&self) -> Result<(), String> {
        if !is_argument_name(&self.argument) {
            return Err(format!(
                "argument {:?} is not an argument name",
                self.argument
            ));
        }
        PathTemplate::parse(&self.path)?;
        for header in &self.headers {
            header.validate()?;
        }
        Ok(())
    }
}

impl McpFileHeader {
    /// Checks the header's name and that exactly one source is set.
    fn validate(&self) -> Result<(), String> {
        let name = self.name.as_str();
        if name.is_empty() || !name.bytes().all(is_token_byte) {
            return Err(format!("header {name:?} is not a header name"));
        }
        if FORBIDDEN_HEADERS.contains(&name.to_ascii_lowercase().as_str()) {
            return Err(format!("header {name:?} is set by the sidecar"));
        }
        match (&self.value, &self.argument) {
            (Some(value), None) => {
                if value
                    .bytes()
                    .any(|byte| byte.is_ascii_control() && byte != b'\t')
                {
                    return Err(format!("header {name:?} value has a control character"));
                }
            }
            (None, Some(argument)) => {
                if !is_argument_name(argument) {
                    return Err(format!(
                        "header {name:?} argument {argument:?} is not an argument name"
                    ));
                }
            }
            _ => {
                return Err(format!(
                    "header {name:?} sets exactly one of value and argument"
                ));
            }
        }
        if let Some(unless) = &self.unless_argument
            && !is_argument_name(unless)
        {
            return Err(format!(
                "header {name:?} unlessArgument {unless:?} is not an argument name"
            ));
        }
        Ok(())
    }
}

/// Whether `name` can be a tool argument a rule refers to: letters, digits,
/// `_`, `-` and `.`, not starting with `$` (reserved for this convention).
fn is_argument_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}

/// Whether `byte` may appear in an HTTP header name (RFC 9110 `tchar`).
fn is_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

/// One piece of a parsed path template.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Part {
    /// Text copied as written; the operator percent-encodes it.
    Literal(String),
    /// `{name}`: a string argument of the call.
    Argument(String),
    /// `{$name}`: the file's base name.
    FileName,
}

/// A rule's `path`, parsed (§9.6).
///
/// The template starts with `/` and names no query or fragment. `{name}`
/// stands for the call's string argument `name` and `{$name}` for the
/// file's base name; no other `{` or `}` is allowed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PathTemplate {
    parts: Vec<Part>,
}

impl PathTemplate {
    /// Parses `template`, refusing a malformed one with the reason.
    pub fn parse(template: &str) -> Result<Self, String> {
        if !template.starts_with('/') {
            return Err(format!("path {template:?} must start with /"));
        }
        if template
            .chars()
            .any(|c| c == '?' || c == '#' || c.is_whitespace() || c.is_control())
        {
            return Err(format!(
                "path {template:?} may not hold a query, a fragment, whitespace or control characters"
            ));
        }
        let mut parts = Vec::new();
        let mut rest = template;
        while !rest.is_empty() {
            let Some(open) = rest.find(['{', '}']) else {
                parts.push(Part::Literal(rest.to_owned()));
                break;
            };
            if rest.as_bytes()[open] == b'}' {
                return Err(format!("path {template:?} has a }} without a {{"));
            }
            if open > 0 {
                parts.push(Part::Literal(rest[..open].to_owned()));
            }
            let after = &rest[open + 1..];
            let Some(close) = after.find('}') else {
                return Err(format!("path {template:?} has an unclosed {{"));
            };
            let name = &after[..close];
            if name == FILE_NAME_PLACEHOLDER {
                parts.push(Part::FileName);
            } else if is_argument_name(name) {
                parts.push(Part::Argument(name.to_owned()));
            } else {
                return Err(format!(
                    "path {template:?} placeholder {{{name}}} is neither an argument name nor {{$name}}"
                ));
            }
            rest = &after[close + 1..];
        }
        Ok(Self { parts })
    }

    /// The path for one call: every `{name}` replaced by that string
    /// argument of `arguments`, every `{$name}` by `file_name`.
    ///
    /// An argument's value is split on `/` and each segment percent-encoded,
    /// so a value cannot add a query, and a `.` or `..` segment is refused
    /// rather than left for the upstream to resolve. A missing, non-string
    /// or empty argument is an error naming it.
    pub fn expand(
        &self,
        arguments: &Map<String, Value>,
        file_name: &str,
    ) -> Result<String, String> {
        let mut path = String::new();
        for part in &self.parts {
            match part {
                Part::Literal(text) => path.push_str(text),
                Part::FileName => path.push_str(&encode_segment(file_name)),
                Part::Argument(name) => {
                    let value = arguments
                        .get(name)
                        .and_then(Value::as_str)
                        .ok_or_else(|| format!("the call needs a string argument {name:?}"))?;
                    let segments: Vec<&str> =
                        value.split('/').filter(|part| !part.is_empty()).collect();
                    if segments.is_empty() {
                        return Err(format!("argument {name:?} is empty"));
                    }
                    if segments.iter().any(|part| *part == "." || *part == "..") {
                        return Err(format!("argument {name:?} may not hold a . or .. segment"));
                    }
                    let encoded: Vec<String> = segments.into_iter().map(encode_segment).collect();
                    path.push_str(&encoded.join("/"));
                }
            }
        }
        Ok(path)
    }
}

/// Percent-encodes one path segment: only RFC 3986 unreserved bytes pass.
fn encode_segment(segment: &str) -> String {
    let mut encoded = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

/// The path a `{"$file": "<path>"}` value names, when `value` is exactly
/// that object: one key, a string. `Err` when the object carries `$file`
/// in any other shape, which is never forwarded.
pub fn file_reference(value: &Value) -> Result<Option<&str>, String> {
    let Some(object) = value.as_object() else {
        return Ok(None);
    };
    let Some(path) = object.get(FILE_KEY) else {
        return Ok(None);
    };
    match path.as_str() {
        Some(path) if object.len() == 1 => Ok(Some(path)),
        _ => Err(format!(
            "a file argument is exactly {{\"{FILE_KEY}\": \"<path>\"}}"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn arguments(value: Value) -> Map<String, Value> {
        value.as_object().cloned().unwrap()
    }

    #[test]
    fn a_template_expands_arguments_segment_by_segment() {
        let template = PathTemplate::parse("/remote.php/dav/files/abc/{path}").unwrap();
        let path = template
            .expand(
                &arguments(json!({"path": "/Documents/Réunion été/notes 1.pdf"})),
                "ignored",
            )
            .unwrap();
        assert_eq!(
            path,
            "/remote.php/dav/files/abc/Documents/R%C3%A9union%20%C3%A9t%C3%A9/notes%201.pdf"
        );
    }

    #[test]
    fn the_file_name_placeholder_is_the_base_name_encoded() {
        let template = PathTemplate::parse("/upload/{folder}/{$name}").unwrap();
        let path = template
            .expand(&arguments(json!({"folder": "in box"})), "a b?.pdf")
            .unwrap();
        assert_eq!(path, "/upload/in%20box/a%20b%3F.pdf");
    }

    #[test]
    fn an_argument_cannot_climb_or_smuggle_a_query() {
        let template = PathTemplate::parse("/dav/{path}").unwrap();
        for bad in ["../secret", "a/../../b", "./a", "", "///"] {
            assert!(
                template
                    .expand(&arguments(json!({"path": bad})), "f")
                    .is_err(),
                "{bad}"
            );
        }
        let path = template
            .expand(&arguments(json!({"path": "a?x=1#f/%2e%2e"})), "f")
            .unwrap();
        assert_eq!(path, "/dav/a%3Fx%3D1%23f/%252e%252e");
        assert!(template.expand(&arguments(json!({})), "f").is_err());
        assert!(
            template
                .expand(&arguments(json!({"path": 3})), "f")
                .is_err()
        );
    }

    #[test]
    fn malformed_templates_are_refused() {
        for bad in [
            "dav/{path}",
            "/dav/{path",
            "/dav/path}",
            "/dav/{}",
            "/dav/{$file}",
            "/dav/{a b}",
            "/dav/{path}?x=1",
            "/dav/{path}#f",
            "/dav/ {path}",
        ] {
            assert!(PathTemplate::parse(bad).is_err(), "{bad}");
        }
    }

    fn upload() -> McpFileUpload {
        McpFileUpload {
            argument: "content".to_owned(),
            via: "files".to_owned(),
            method: UploadMethod::Put,
            path: "/dav/{path}".to_owned(),
            headers: Vec::new(),
        }
    }

    #[test]
    fn a_rule_needs_a_direction_and_valid_headers() {
        let empty = McpFileRule {
            tool: "write".to_owned(),
            upload: None,
            download: None,
        };
        assert!(empty.validate().is_err());
        let header = |name: &str, value: Option<&str>, argument: Option<&str>| McpFileHeader {
            name: name.to_owned(),
            value: value.map(str::to_owned),
            argument: argument.map(str::to_owned),
            unless_argument: None,
        };
        let with = |headers: Vec<McpFileHeader>| McpFileRule {
            tool: "write".to_owned(),
            upload: Some(McpFileUpload {
                headers,
                ..upload()
            }),
            download: None,
        };
        assert!(
            with(vec![
                header("If-Match", None, Some("if_match")),
                header("If-None-Match", Some("*"), None),
            ])
            .validate()
            .is_ok()
        );
        for bad in [
            header("Authorization", Some("Bearer x"), None),
            header("content-length", Some("1"), None),
            header("If Match", Some("x"), None),
            header("If-Match", None, None),
            header("If-Match", Some("x"), Some("y")),
            header("If-Match", Some("x\r\ny: z"), None),
            header("If-Match", None, Some("$file")),
        ] {
            assert!(with(vec![bad.clone()]).validate().is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_rule_reads_as_the_grant_writes_it() {
        let rule: McpFileRule = serde_json::from_value(json!({
            "tool": "nc_webdav_write_file",
            "upload": {
                "argument": "content",
                "via": "nextcloud_files",
                "path": "/remote.php/dav/files/abc/{path}",
                "headers": [
                    {"name": "If-Match", "argument": "if_match"},
                    {"name": "If-None-Match", "value": "*", "unlessArgument": "if_match"},
                ],
            },
        }))
        .unwrap();
        rule.validate().unwrap();
        let upload = rule.upload.unwrap();
        assert_eq!(upload.method, UploadMethod::Put);
        assert_eq!(
            upload.headers[1].unless_argument.as_deref(),
            Some("if_match")
        );
        let post: McpFileUpload = serde_json::from_value(json!({
            "argument": "file", "via": "api", "method": "POST", "path": "/v1/files",
        }))
        .unwrap();
        assert_eq!(post.method, UploadMethod::Post);
    }

    #[test]
    fn only_the_exact_object_is_a_file_reference() {
        assert_eq!(
            file_reference(&json!({"$file": "a.pdf"})),
            Ok(Some("a.pdf"))
        );
        assert_eq!(file_reference(&json!("text")), Ok(None));
        assert_eq!(file_reference(&json!({"file": "a"})), Ok(None));
        assert!(file_reference(&json!({"$file": "a", "x": 1})).is_err());
        assert!(file_reference(&json!({"$file": 3})).is_err());
    }
}
