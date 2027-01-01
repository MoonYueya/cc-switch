//! Validated, single-use zstd body for native Codex POST Responses only.
//! Caller must gate provider capability and rule out all rewrites for passthrough.
//! Policies requiring the original text must consume the validated source instead.
use super::handlers::MAX_REQUEST_BODY_BYTES;
use bytes::Bytes;
use futures::Stream;
use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::Value;
use std::io::{self, Read};
use tokio::sync::{mpsc, oneshot, Semaphore, SemaphorePermit};

const CHUNK: usize = 64 * 1024;
pub(super) const MAX_DECODED: usize = 400 * 1024 * 1024;
static SLOTS: Semaphore = Semaphore::const_new(2);

#[cfg(test)]
pub(super) fn occupy_upload_slots() -> SemaphorePermit<'static> {
    SLOTS.try_acquire_many(2).unwrap()
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum InspectError {
    Busy,
    TooLarge,
    InvalidZstd,
    Worker,
}

pub(crate) enum Inspection {
    /// Original compressed bytes: keep headers and run the existing decoder.
    Small(Bytes),
    Large(LargeBody),
    NeedsValidation(FullSource),
}

// Not eligible for passthrough: no stream or raw bytes API.
pub(crate) struct FullSource {
    compressed: Bytes,
    decoded_len: usize,
    _permit: SemaphorePermit<'static>,
}

pub(crate) struct LargeBody {
    pub(crate) model: String,
    pub(crate) stream: bool,
    /// For LargeUpload::attach and native policy checks only, never serialization.
    pub(crate) projection: Value,
    pub(crate) decoded_len: usize,
    pub(super) fits_gateway_window: bool,
    pub(super) may_hide_tool_media: bool,
    compressed: Bytes,
    permit: SemaphorePermit<'static>,
}

fn decoder(data: &[u8]) -> io::Result<impl Read + '_> {
    let mut reader = zstd::stream::read::Decoder::with_buffer(data)?;
    reader.window_log_max(27)?; // zstd's normal 128 MiB streaming ceiling
    Ok(reader)
}

/// Only for a single zstd coding. Never queue waiting upload buffers.
pub(crate) async fn inspect(compressed: Bytes) -> Result<Inspection, InspectError> {
    inspect_with(compressed, MAX_REQUEST_BODY_BYTES, MAX_DECODED, &SLOTS).await
}

async fn inspect_with(
    compressed: Bytes,
    small: usize,
    max: usize,
    slots: &'static Semaphore,
) -> Result<Inspection, InspectError> {
    static CHECKS: Semaphore = Semaphore::const_new(4);
    inspect_limited(compressed, small, max, slots, &CHECKS).await
}

async fn inspect_limited(
    compressed: Bytes,
    small: usize,
    max: usize,
    slots: &'static Semaphore,
    checks: &'static Semaphore,
) -> Result<Inspection, InspectError> {
    // Apply the two ceilings independently; a large wire body can decode
    // to arbitrarily little (even zero with skippable frames).
    if compressed.len() > max {
        return Err(InspectError::TooLarge);
    }
    let mut permit = if compressed.len() > small {
        Some(slots.try_acquire().map_err(|_| InspectError::Busy)?)
    } else {
        None
    };
    let check = checks.try_acquire().map_err(|_| InspectError::Busy)?;
    let (tx, rx) = oneshot::channel();
    tokio::task::spawn_blocking(move || {
        let result = (|| {
            let mut reader = decoder(&compressed).map_err(|_| InspectError::InvalidZstd)?;
            let mut buf = vec![0; CHUNK];
            let mut len = 0;
            let mut parser = Some(Projection::default());
            loop {
                if tx.is_closed() {
                    return Err(InspectError::Worker);
                }
                let capacity = CHUNK.min(max - len + 1);
                let n = reader
                    .read(&mut buf[..capacity])
                    .map_err(|_| InspectError::InvalidZstd)?;
                if n == 0 {
                    break;
                }
                len += n;
                if len > max {
                    return Err(InspectError::TooLarge);
                }
                if len > small && permit.is_none() {
                    permit = Some(slots.try_acquire().map_err(|_| InspectError::Busy)?);
                }
                // Never apply the narrow large-body schema to legacy requests.
                if let Some(p) = &mut parser {
                    if p.feed(&buf[..n]).is_err() {
                        parser = None;
                    }
                }
            }
            drop(reader);
            if permit.is_none() {
                return Ok(Inspection::Small(compressed));
            }
            let may_hide_tool_media = parser.as_ref().is_some_and(|p| p.may_hide_tool_media);
            let Some(meta) = parser.and_then(Projection::finish) else {
                return Ok(Inspection::NeedsValidation(FullSource {
                    compressed,
                    decoded_len: len,
                    _permit: permit.take().ok_or(InspectError::Worker)?,
                }));
            };
            Ok(Inspection::Large(LargeBody {
                model: meta["model"]
                    .as_str()
                    .ok_or(InspectError::Worker)?
                    .to_owned(),
                stream: meta["stream"].as_bool().unwrap_or(false),
                projection: meta,
                decoded_len: len,
                fits_gateway_window: super::zstd_window::fits_gateway_window(&compressed),
                may_hide_tool_media,
                compressed,
                permit: permit.take().ok_or(InspectError::Worker)?,
            }))
        })();
        drop(permit);
        drop(check);
        let _ = tx.send(result);
    });
    rx.await.map_err(|_| InspectError::Worker)?
}

static PROCESSING: Semaphore = Semaphore::const_new(1);

#[derive(Clone)]
pub(super) struct ProcessedLarge {
    pub decoded_len: usize,
    _permit: std::sync::Arc<SemaphorePermit<'static>>,
}

#[cfg(test)]
pub(super) fn occupy_processing_slot() -> Option<SemaphorePermit<'static>> {
    PROCESSING.try_acquire().ok()
}

impl FullSource {
    pub(super) async fn validate(self) -> Result<(Value, ProcessedLarge), super::ProxyError> {
        // Keep the independent permit in the worker even if the caller disconnects.
        use super::ProxyError;
        let permit = PROCESSING
            .try_acquire()
            .map_err(|_| ProxyError::LargeBodyBusy)?;
        tokio::task::spawn_blocking(move || {
            let guard = ProcessedLarge {
                decoded_len: self.decoded_len,
                _permit: std::sync::Arc::new(permit),
            };
            let invalid = || ProxyError::InvalidRequest("Invalid large Responses body".into());
            let mut bytes = vec![0; self.decoded_len];
            let mut reader = decoder(&self.compressed).map_err(|_| invalid())?;
            reader.read_exact(&mut bytes).map_err(|_| invalid())?;
            if reader.read(&mut [0]).map_err(|_| invalid())? != 0 {
                return Err(invalid());
            }
            drop(reader);
            drop(self);
            let result = bounded_json(&bytes);
            drop(bytes);
            let body = result
                .and_then(check_upload)
                .map_err(|reason| {
                    log::warn!("[Codex] Large Responses rejected: {reason}");
                    match reason.category {
                        "function arguments size limit" => {
                            ProxyError::RequestBodyTooLarge(MAX_ARGUMENT_BYTES)
                        }
                        _ => ProxyError::InvalidRequest(format!("Large Responses: {reason}")),
                    }
                })?;
            Ok((body, guard))
        })
        .await
        .map_err(|_| ProxyError::Internal("Large Responses worker failed".into()))?
    }
}

impl LargeBody {
    pub(super) async fn into_json(self) -> Result<(Value, ProcessedLarge), super::ProxyError> {
        FullSource {
            compressed: self.compressed,
            decoded_len: self.decoded_len,
            _permit: self.permit,
        }
        .validate()
        .await
    }

    /// Transport can retain slices after the stream drops. Charge both the
    /// original input buffer and the upload slot until the last slice drops.
    pub(super) fn into_zstd(self) -> Bytes {
        struct Charged {
            bytes: Bytes,
            _permit: SemaphorePermit<'static>,
        }
        impl AsRef<[u8]> for Charged {
            fn as_ref(&self) -> &[u8] {
                &self.bytes
            }
        }
        Bytes::from_owner(Charged {
            bytes: self.compressed,
            _permit: self.permit,
        })
    }

    /// Consumes the validated immutable source. Drop the stream to cancel; do not retry.
    pub(crate) fn into_stream(self) -> impl Stream<Item = io::Result<Bytes>> + Send + 'static {
        async_stream::try_stream! {
            let (tx, mut rx) = mpsc::channel(2);
            let worker = tokio::task::spawn_blocking(move || -> io::Result<()> {
                let _permit = self.permit;
                let mut reader = decoder(&self.compressed)?;
                let mut left = self.decoded_len;
                while !tx.is_closed() {
                    let mut buf = vec![0; CHUNK.min(left + 1)];
                    let n = reader.read(&mut buf)?;
                    if n > left || (n == 0 && left != 0) {
                        return Err(io::Error::other("zstd length mismatch"));
                    }
                    if n == 0 { break; }
                    left -= n;
                    buf.truncate(n);
                    if tx.blocking_send(Bytes::from(buf)).is_err() { break; }
                }
                Ok(())
            });
            while let Some(chunk) = rx.recv().await { yield chunk; }
            worker.await.map_err(|_| io::Error::other("zstd worker stopped"))??;
        }
    }
}

// Retain punctuation and small tokens verbatim. Long strings are validated in
// independent JSON string fragments and replaced with an overlong model token.
// Only free text can accept that token. The projection is NEVER sent upstream.
const LONG_TEXT: [u8; 257] = [b'x'; 257];

#[derive(Default)]
struct Projection {
    json: Vec<u8>,
    string: Vec<u8>,
    escaped: bool,
    long: bool,
    replaced: bool,
    media_prefix: bool,
    may_hide_tool_media: bool,
    separators: usize,
    last_string_start: usize,
}

impl Projection {
    fn feed(&mut self, bytes: &[u8]) -> Result<(), ()> {
        for &b in bytes {
            if self.string.is_empty() {
                if self.json.len() >= 2 * 1024 * 1024 {
                    return Err(());
                }
                // Never replace keys: validation must see the real decoded name.
                if b == b':' && self.replaced {
                    return Err(());
                }
                if matches!(b, b',' | b':' | b'{' | b'[') {
                    self.separators += 1;
                    if self.separators > 128 * 1024 {
                        return Err(());
                    }
                }
                if b == b'"' {
                    self.string.push(b);
                } else {
                    self.json.push(b);
                }
                continue;
            }
            if !self.escaped && b == b'"' {
                self.string.push(b);
                // Only these policy inputs need more than a 256-byte token.
                // Decode the preceding key (including escapes) before deciding
                // to elide a value. Never let a fragment stand in for either.
                let over_token = self.long || self.string.len() > 1538;
                let key = if over_token { self.value_key()? } else { None };
                let retain = matches!(
                    key.as_deref(),
                    Some("type" | "arguments" | "x-codex-turn-metadata" | "encrypted_content" | "signature" | "data")
                );
                if retain && (self.long || self.string.len() > CHUNK) {
                    return Err(());
                }
                self.last_string_start = self.json.len();
                self.replaced = over_token && !retain;
                if self.replaced {
                    self.validate_fragment()?;
                    self.may_hide_tool_media |= self.media_prefix && key.as_deref() == Some("output");
                    self.json.push(b'"');
                    self.json.extend_from_slice(&LONG_TEXT);
                    self.json.push(b'"');
                } else {
                    self.json.extend_from_slice(&self.string);
                }
                self.string.clear();
                self.long = false;
                continue;
            }
            // Cut only before a UTF-8 lead byte, outside escapes. Incomplete
            // unicode escapes (including surrogate pairs) need up to 12 bytes.
            if self.string.len() >= CHUNK && !self.escaped && b & 0xc0 != 0x80 {
                self.string.push(b'"');
                if self.validate_fragment().is_ok() {
                    self.string.truncate(1);
                    self.long = true;
                } else {
                    self.string.pop();
                    if self.string.len() > CHUNK + 12 {
                        return Err(());
                    }
                }
            }
            self.escaped = !self.escaped && b == b'\\';
            self.string.push(b);
            if self.string.len() > CHUNK + 16 {
                return Err(());
            }
        }
        Ok(())
    }

    fn value_key(&self) -> Result<Option<String>, ()> {
        let Some(key) = self.json[self.last_string_start..]
            .trim_ascii_end()
            .strip_suffix(b":")
        else {
            return Ok(None);
        };
        serde_json::from_slice::<String>(key).map(Some).map_err(|_| ())
    }

    fn validate_fragment(&mut self) -> Result<(), ()> {
        let fragment = serde_json::from_slice::<String>(&self.string).map_err(|_| ())?;
        if !self.long {
            // The stand-in must not manufacture a nonempty image source or
            // conceal a state prefix under a nested carrier. If the first
            // fragment is inconclusive, keep the original for full validation.
            let prefix = fragment.trim_start();
            if prefix.len() < "ccswitch-".len()
                || super::providers::codex_compaction::is_ccswitch_envelope(prefix)
            {
                return Err(());
            }
            // tool_media examines whole data URLs or serialized JSON. Only a
            // string, array or object can yield media after JSON decoding. Keep
            // this first-fragment fact across cuts, never the payload itself.
            self.media_prefix = prefix.starts_with(['"', '[', '{'])
                || prefix.get(..5).is_some_and(|s| s.eq_ignore_ascii_case("data:"));
        }
        Ok(())
    }

    fn finish(self) -> Option<Value> {
        if !self.string.is_empty() {
            return None;
        }
        // A projection failure is only a miss: inspect_limited keeps the source
        // for the bounded parser, which is the only path that may reject input.
        let body = bounded_json(&self.json).ok()?;
        if !can_project(&body) {
            return None;
        }
        check_upload(body).ok()
    }
}

#[cfg(test)]
pub(super) async fn projected_upload(body: &Value) -> LargeBody {
    static ONE: Semaphore = Semaphore::const_new(1);
    let raw = serde_json::to_vec(body).unwrap();
    let wire = zstd::stream::encode_all(raw.as_slice(), 1).unwrap();
    match inspect_with(wire.into(), 1, MAX_DECODED, &ONE).await.unwrap() {
        Inspection::Large(source) => source,
        _ => panic!("expected a validated projection"),
    }
}

#[cfg(test)]
pub(super) fn project(body: &Value) -> Option<Value> {
    let mut projection = Projection::default();
    projection.feed(&serde_json::to_vec(body).unwrap()).ok()?;
    projection.finish()
}

// Only compile-time categories and numeric offsets may reach the log or client.
// In particular, don't include serde errors, extension keys, tags or identifiers.
#[derive(Debug, PartialEq, Eq)]
struct Rejection {
    category: &'static str,
    item: Option<usize>,
    part: Option<(&'static str, usize)>,
}

impl From<&'static str> for Rejection {
    fn from(category: &'static str) -> Self {
        Self {
            category,
            item: None,
            part: None,
        }
    }
}

impl Rejection {
    fn at_item(mut self, index: usize) -> Self {
        self.item = Some(index);
        self
    }

    fn at_part(mut self, field: &'static str, index: usize) -> Self {
        self.part = Some((field, index));
        self
    }
}

impl std::fmt::Display for Rejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(index) = self.item {
            write!(f, "input[{index}]")?;
            if let Some((field, part)) = self.part {
                write!(f, ".{field}[{part}]")?;
            }
            f.write_str(": ")?;
        }
        f.write_str(self.category)
    }
}

const MAX_DEPTH: usize = 48;
const MAX_STRUCTURE: usize = 256 * 1024;

enum JsonFailure {
    Syntax(&'static str),
    Policy(&'static str),
}

impl From<JsonFailure> for Rejection {
    fn from(error: JsonFailure) -> Self {
        match error {
            JsonFailure::Syntax(reason) | JsonFailure::Policy(reason) => reason.into(),
        }
    }
}

fn bounded_json(bytes: &[u8]) -> Result<Value, Rejection> {
    parse_bounded_json(bytes).map_err(Rejection::from)
}

// Bound allocations before building a tree. Each non-root value costs at least
// one colon, comma or opening bracket, including the first element of an array.
fn parse_bounded_json(bytes: &[u8]) -> Result<Value, JsonFailure> {
    use JsonFailure::{Policy, Syntax};
    let (mut depth, mut separators) = (0usize, 0usize);
    let (mut quoted, mut escaped) = (false, false);
    for &b in bytes {
        if quoted {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                quoted = false;
            }
            continue;
        }
        match b {
            b'"' => quoted = true,
            b'{' | b'[' => {
                depth += 1;
                if depth > MAX_DEPTH {
                    return Err(Policy("JSON depth limit"));
                }
                separators += 1;
            }
            b'}' | b']' => depth = depth.checked_sub(1).ok_or(Syntax("unbalanced JSON"))?,
            b',' | b':' => separators += 1,
            _ => continue,
        }
        if separators > MAX_STRUCTURE {
            return Err(Policy("JSON structural budget exceeded"));
        }
    }
    serde_json::from_slice::<Strict>(bytes)
        .map(|s| s.0)
        .map_err(|e| {
            if e.is_syntax() || e.is_eof() {
                Syntax("malformed JSON")
            } else {
                Policy("private or duplicate JSON field")
            }
        })
}

const MAX_ARGUMENT_BYTES: usize = 16 * 1024 * 1024;
// Each embedded document has its own bounded_json depth limit. Also bound
// the number of such documents that can be live on one validation stack.
const MAX_ARGUMENT_DEPTH: usize = 4;

// One stringified tool result, under the same byte, depth and structure limits
// as an embedded argument. Never collapse duplicate fields during redaction.
pub(super) fn bounded_tool_result(raw: &str) -> Option<Value> {
    if raw.len() > MAX_ARGUMENT_BYTES {
        return None;
    }
    // Unlike uploads, redaction has no request context or subsequent state walk.
    fn public(value: &Value) -> bool {
        match value {
            Value::Array(items) => items.iter().all(public),
            Value::Object(map) => map.iter().all(|(k, v)| !k.starts_with('_') && public(v)),
            _ => true,
        }
    }
    bounded_json(raw.as_bytes()).ok().filter(public)
}

// Only a whole, existing local summary in a top-level input slot can be
// recovered losslessly. Validate here; the shared native path owns replay.
fn check_item_state(entry: &Value, argument_bytes_left: &mut usize) -> Result<(), Rejection> {
    use super::providers::codex_compaction as compact;
    let Some(payload) = entry["encrypted_content"]
        .as_str()
        .filter(|s| compact::is_ccswitch_envelope(s))
    else {
        return check_nested_state(entry, StateSlot::InputItem, false, 0, argument_bytes_left);
    };
    if !compact::is_compaction_item(entry)
        || !fields(entry, |k, v| match k {
            "type" | "encrypted_content" => true,
            "id" | "status" => v.is_null() || token(v),
            _ => false,
        })
    {
        return Err("unsupported local state item".into());
    }
    compact::decode_compaction_summary(payload)
        .filter(|s| {
            // A wrapped carrier can also occur inside a serialized item; never
            // turn it into visible text or recursively unpack private state.
            let text = s.trim(); // validation only; replay keeps the original whitespace
            if text.is_empty() || text == "ccswitch-" {
                return false;
            }
            let mut parts = text.split_inclusive("ccswitch-");
            let leading = parts.next() == Some("ccswitch-");
            parts.enumerate().all(|(i, suffix)| {
                let first = leading && i == 0;
                // A project name can start the summary too. Inspect only its
                // token, not a later colon in the prose or the next envelope.
                let end = suffix.find(|c: char| !c.is_ascii_alphanumeric() && c != '-')
                    .unwrap_or(suffix.len());
                let (name, tail) = suffix.split_at(end);
                let versioned = name.rsplit_once("-v").is_some_and(|(_, version)| {
                    !version.is_empty() && version.bytes().all(|b| b.is_ascii_digit())
                });
                if let Some(payload) = tail.strip_prefix(':') {
                    !versioned
                        && (!first || name.starts_with(|c: char| c.is_ascii_alphabetic()))
                        && (payload.starts_with(char::is_whitespace) || (!first && payload.is_empty()))
                } else {
                    // Only ASCII ':' separates an envelope name from its payload.
                    // Other token boundaries are prose, except for a truncated
                    // versioned carrier or a malformed leading name.
                    !first || (!versioned && name.starts_with(|c: char| c.is_ascii_alphabetic()))
                }
            })
        })
        .ok_or("invalid local compaction summary")?;
    Ok(())
}

// No JSON key (including an empty key or an embedded document's `input`)
// can grant the root or direct input item's native rewrite privileges.
#[derive(Clone, Copy)]
enum StateSlot<'a> {
    Root,
    InputItem,
    Nested(&'a str, Scope),
}

// FilterScope identifies user-controlled names. Only admit those scopes at
// Responses protocol positions, not under arbitrary same-named extensions.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Scope {
    Protocol,
    Tools,
    Tool,
    Text,
    Format,
    Schema,
    Schemas,
    Names,
    Literal,
    Arguments,
}

impl Scope {
    fn field(parent: StateSlot<'_>, object: &Value, key: &str, child: &Value) -> Self {
        use super::body_filter::FilterScope;
        use Scope::*;
        let kind = object["type"].as_str();
        match (parent, key) {
            (StateSlot::Root, "tools") if child.is_array() => Tools,
            (StateSlot::Root, "text") => Text,
            (StateSlot::InputItem, "arguments")
                if kind == Some("function_call")
                    && FilterScope::for_field(key, false, token(&object["name"]))
                        == FilterScope::UserData
                    && (child.is_object() || child.is_string()) => Arguments,
            (StateSlot::InputItem, "tools")
                if super::providers::codex_compaction::input_item_tools(object).is_some() => Tools,
            (StateSlot::Nested(_, Tool), "tools" | "children")
                if kind == Some("namespace") && child.is_array()
                    && (key == "tools" || object.get("tools").is_none()) => Tools,
            (StateSlot::Nested(_, Tool), "parameters") if kind == Some("function") => Schema,
            (StateSlot::Nested(_, Text), "format") => Format,
            (StateSlot::Nested(_, Format), "schema") if kind == Some("json_schema") => Schema,
            (StateSlot::Nested(_, Names), _) => Schema,
            (StateSlot::Nested(_, Schema), _) => match key {
                _ if child.is_object()
                    && FilterScope::for_field(key, false, false) == FilterScope::SchemaNameMap => Names,
                "examples" | "enum" if child.is_array() => Literal,
                "default" | "const" => Literal,
                "allOf" | "anyOf" | "oneOf" | "prefixItems" | "items" if child.is_array() => Schemas,
                "items" | "additionalItems" | "additionalProperties" | "contains" | "propertyNames"
                | "unevaluatedItems" | "unevaluatedProperties" | "not" | "if" | "then" | "else" => Schema,
                _ => Protocol,
            },
            (StateSlot::Nested(_, scope @ (Arguments | Literal)), _) => scope,
            _ => Protocol,
        }
    }

    fn element(self) -> Self {
        match self {
            Self::Tools => Self::Tool,
            Self::Schemas => Self::Schema,
            Self::Arguments | Self::Literal => self,
            _ => Self::Protocol,
        }
    }
}

fn check_nested_state(
    value: &Value,
    parent: StateSlot<'_>,
    in_carrier: bool,
    argument_depth: usize,
    argument_bytes_left: &mut usize,
) -> Result<(), Rejection> {
    use super::providers::codex_compaction as compact;
    let (key, scope) = match parent {
        StateSlot::Nested(key, scope) => (key, scope),
        StateSlot::Root | StateSlot::InputItem => ("", Scope::Protocol),
    };
    let carrier = in_carrier || matches!(key, "encrypted_content" | "signature" | "data");
    match value {
        Value::Object(map) => {
            if compact::is_compaction_trigger(value) && !matches!(parent, StateSlot::InputItem) {
                return Err("compaction trigger requires rewrite".into());
            }
            // Native agent-message replay trims type tags before selecting the
            // encrypted_content fallback. Match that interpretation here too.
            let kind = map.get("type").and_then(Value::as_str).map(str::trim);
            for (name, child) in map {
                if name.starts_with('_') && !matches!(scope, Scope::Names | Scope::Arguments) {
                    return Err("private or duplicate JSON field".into());
                }
                let child_scope = Scope::field(parent, value, name, child);
                let field = match (key, name.as_str()) {
                    ("output", "content") => "output.content",
                    (_, field) => field,
                };
                if let (StateSlot::Root, "input", Value::Array(items)) = (parent, field, child) {
                    for (index, entry) in items.iter().enumerate() {
                        check_item_state(entry, argument_bytes_left).map_err(|e| e.at_item(index))?;
                    }
                    continue;
                }
                if let (Some("function_call"), "arguments", Value::String(raw)) =
                    (kind, field, child)
                {
                    // A new serialized document does not inherit the outer call's
                    // private-key exemption merely by resembling another call.
                    let embedded = match parent {
                        StateSlot::InputItem => child_scope,
                        StateSlot::Nested(_, Scope::Arguments | Scope::Literal) => Scope::Literal,
                        _ => Scope::Protocol,
                    };
                    check_arguments(raw, embedded, carrier, argument_depth, argument_bytes_left)?;
                    continue;
                }
                // encrypted_content blocks can carry ciphertext in `text` instead,
                // including in agent_message.content. Ordinary text stays text.
                let opaque = carrier || (kind == Some("encrypted_content") && field == "text");
                check_nested_state(
                    child, StateSlot::Nested(field, child_scope), opaque, argument_depth,
                    argument_bytes_left,
                )?;
            }
        }
        Value::Array(_) if key == "encrypted_content" => {
            return Err("invalid encrypted state field".into());
        }
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                check_nested_state(
                    item, StateSlot::Nested("", scope.element()), carrier, argument_depth,
                    argument_bytes_left,
                ).map_err(
                    |e| match key {
                        "content" => e.at_part("content", index),
                        "output.content" => e.at_part("output.content", index),
                        "summary" => e.at_part("summary", index),
                        "output" => e.at_part("output", index),
                        _ => e,
                    },
                )?;
            }
        }
        Value::String(s) if carrier && compact::is_ccswitch_envelope(s.trim_start()) => {
            return Err("unsupported local state envelope".into());
        }
        _ => {}
    }
    Ok(())
}

// Only function calls embed a JSON argument object in a string. A public
// extension named `arguments` on an unrelated item need not even be JSON.
fn check_arguments(
    raw: &str,
    scope: Scope,
    in_carrier: bool,
    depth: usize,
    argument_bytes_left: &mut usize,
) -> Result<(), Rejection> {
    // Data may depict a call without following its protocol. Still inspect JSON
    // containers for state under the same recursion and allocation bounds.
    if scope == Scope::Literal && !raw.trim_start().starts_with(['{', '[', '"']) {
        if in_carrier && super::providers::codex_compaction::is_ccswitch_envelope(raw.trim_start()) {
            return Err("unsupported local state envelope".into());
        }
        return Ok(());
    }
    if raw.len() > MAX_ARGUMENT_BYTES {
        return Err("function arguments size limit".into());
    }
    if depth >= MAX_ARGUMENT_DEPTH {
        return Err("function arguments depth limit".into());
    }
    *argument_bytes_left = argument_bytes_left
        .checked_sub(raw.len())
        .ok_or("function arguments budget exceeded")?;
    let arguments = match parse_bounded_json(raw.as_bytes()) {
        Err(JsonFailure::Syntax(_)) if scope == Scope::Literal => return Ok(()),
        result => result?,
    };
    check_nested_state(
        &arguments, StateSlot::Nested("", scope), in_carrier, depth + 1, argument_bytes_left,
    )?;
    if scope != Scope::Literal && !arguments.is_object() {
        return Err("expected function arguments object".into());
    }
    Ok(())
}

// Large upload boundary only. The native forwarder owns all public Responses
// semantics. Unknown options and unusual input shapes still get the state scan.
fn check_upload(body: Value) -> Result<Value, Rejection> {
    let fields = body.as_object().ok_or("expected request object")?;
    let model = body["model"].as_str().ok_or("missing model")?;
    // Routing copies the identifier; never let that copy scale with the body.
    if !token(&body["model"]) || model.chars().any(char::is_control) {
        return Err("invalid native model".into());
    }
    let mut remaining = MAX_DECODED;
    for (key, value) in fields {
        match (key.as_str(), value) {
            ("client_metadata", Value::Object(metadata)) => {
                if let Some(turn) = metadata.get("x-codex-turn-metadata") {
                    let raw = turn.as_str().filter(|s| s.len() <= 16 * 1024)
                        .ok_or("invalid client metadata")?;
                    let nested = bounded_json(raw.as_bytes())?;
                    if !nested.is_object() {
                        return Err("invalid client metadata".into());
                    }
                    check_nested_state(
                        &nested, StateSlot::Nested("", Scope::Protocol), false, 0, &mut remaining,
                    )?;
                }
            }
            // Only explicit false disables storage; null can select the upstream default.
            ("store", v) if v != false => return Err("storage not permitted".into()),
            // These nullable Responses controls have no target or work when unset.
            // Do not generalize to empty IDs, credentials, routing or protocol fields.
            ("previous_response_id" | "conversation" | "prompt" | "background"
            | "metadata" | "context_management", Value::Null)
            | ("background", Value::Bool(false)) => {}
            ("metadata", Value::Object(entries)) if entries.is_empty() => {}
            ("context_management", Value::Array(rules)) if rules.is_empty() => {}
            // Keep persistence, protocol switching, credentials and routing out
            // of single-use uploads, regardless of provider capabilities.
            ("previous_response_id" | "conversation" | "background" | "context_management"
            | "prompt" | "messages" | "system" | "thinking" | "functions" | "function_call"
            | "metadata" | "user" | "safety_identifier" | "api_key" | "authorization"
            | "headers" | "base_url" | "provider" | "extra_body" | "extra_headers"
            | "encrypted_content" | "internal_chat_message_metadata_passthrough", _) => {
                return Err("restricted upload control".into());
            }
            _ if key.starts_with("internal_") || key.starts_with("ccswitch_")
                || key.chars().any(char::is_control) => return Err("restricted upload control".into()),
            _ => {}
        }
    }
    check_nested_state(&body, StateSlot::Root, false, 0, &mut remaining)?;
    Ok(body)
}

// A positive proof for the raw transport, not a protocol validator. No need
// to expand this subset when the native path gains another option.
fn can_project(body: &Value) -> bool {
    body.get("input").is_some_and(|v| v.is_string() || array(v, projected_item))
        && fields(body, |k, v| match k {
            "model" | "input" | "store" => true,
            "stream" | "parallel_tool_calls" => v.is_boolean(),
            "instructions" => v.is_string(),
            "prompt_cache_key" => token(v),
            "client_metadata" => fields(v, |key, value| {
                key == "x-codex-turn-metadata" || token(value)
            }),
            "reasoning" => fields(v, |key, val| {
                matches!(key, "effort" | "summary" | "generate_summary") && token(val)
            }),
            "tools" => array(v, tool),
            "tool_choice" => {
                matches!(v.as_str(), Some("auto" | "none" | "required"))
                    || (v["type"] == "function"
                        && token(&v["name"])
                        && fields(v, |k, _| matches!(k, "type" | "name")))
            }
            "include" => array(v, |x| {
                token(x) && !super::providers::CODEX_PRIVATE_INCLUDE_MARKERS
                    .contains(&x.as_str().unwrap())
            }),
            "text" => fields(v, |key, val| match key {
                "verbosity" => token(val),
                "format" => {
                    matches!(
                        val["type"].as_str(),
                        Some("text" | "json_object" | "json_schema")
                    ) && fields(val, |k, x| match k {
                        "type" | "name" => token(x),
                        "description" => x.is_string(),
                        "strict" => x.is_boolean(),
                        "schema" => x.is_object(),
                        _ => false,
                    })
                }
                _ => false,
            }),
            _ => false,
        })
}

// Value alone silently accepts duplicate keys. Enforce uniqueness recursively,
// including user-defined JSON Schema objects, before interpreting any fields.
struct Strict(Value);
impl<'de> Deserialize<'de> for Strict {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Check;
        impl<'de> Visitor<'de> for Check {
            type Value = Strict;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("unique public JSON fields")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Strict, A::Error> {
                let mut obj = serde_json::Map::new();
                while let Some(k) = map.next_key::<String>()? {
                    // Private names depend on ancestors and sibling discriminators;
                    // enforce those after parsing, independently of field order.
                    if obj.contains_key(&k) {
                        return Err(serde::de::Error::custom("duplicate field"));
                    }
                    obj.insert(k, map.next_value::<Strict>()?.0);
                }
                Ok(Strict(Value::Object(obj)))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Strict, A::Error> {
                let mut list = Vec::new();
                while let Some(Strict(v)) = seq.next_element()? {
                    list.push(v);
                }
                Ok(Strict(Value::Array(list)))
            }
            fn visit_str<E>(self, v: &str) -> Result<Strict, E> {
                Ok(Strict(v.into()))
            }
            fn visit_unit<E>(self) -> Result<Strict, E> {
                Ok(Strict(Value::Null))
            }
            fn visit_bool<E>(self, v: bool) -> Result<Strict, E> {
                Ok(Strict(v.into()))
            }
            fn visit_i64<E>(self, v: i64) -> Result<Strict, E> {
                Ok(Strict(v.into()))
            }
            fn visit_u64<E>(self, v: u64) -> Result<Strict, E> {
                Ok(Strict(v.into()))
            }
            fn visit_f64<E>(self, v: f64) -> Result<Strict, E> {
                Ok(Strict(v.into()))
            }
        }
        d.deserialize_any(Check)
    }
}

fn fields(v: &Value, valid: impl Fn(&str, &Value) -> bool) -> bool {
    v.as_object()
        .is_some_and(|o| o.iter().all(|(k, x)| valid(k, x)))
}
fn array(v: &Value, valid: impl Fn(&Value) -> bool) -> bool {
    v.as_array().is_some_and(|a| a.iter().all(valid))
}
fn token(v: &Value) -> bool {
    v.as_str()
        .is_some_and(|s| s.len() <= 256 && !s.trim().is_empty())
}
fn tool(v: &Value) -> bool {
    v["type"] == "function"
        && token(&v["name"])
        && fields(v, |k, x| match k {
            "type" | "name" => true,
            "description" => x.is_string(),
            "parameters" => x.is_object(),
            "strict" => x.is_boolean() || x.is_null(),
            _ => false,
        })
}

fn text_part(v: &Value, kind: &str) -> bool {
    v["type"] == kind
        && v["text"].is_string()
        && fields(v, |k, x| match k {
            "type" | "text" => true,
            "annotations" | "logprobs" if kind == "output_text" => {
                x.as_array().is_some_and(Vec::is_empty)
            }
            _ => false,
        })
}
fn content(v: &Value, assistant: bool) -> bool {
    v.is_string()
        || array(v, |part| {
            if assistant {
                return text_part(part, "output_text") || text_part(part, "input_text");
            }
            text_part(part, "input_text")
                || (part["type"] == "input_image"
                    && (part["image_url"].as_str().is_some_and(|s| !s.trim().is_empty())
                        || token(&part["file_id"]))
                    && fields(part, |k, x| match k {
                        "type" => true,
                        "image_url" => x.is_string(),
                        "detail" | "file_id" => token(x),
                        _ => false,
                    }))
        })
}

fn projected_item(v: &Value) -> bool {
    let kind = match v.get("type") {
        None => "message",
        Some(Value::String(s)) => s.as_str(),
        _ => return false,
    };
    let valid = match kind {
        "message" => {
            matches!(
                v["role"].as_str(),
                Some("developer" | "system" | "user" | "assistant")
            ) && content(&v["content"], v["role"] == "assistant")
        }
        // Native Responses may parse and deduplicate the embedded argument JSON.
        // It must see the complete string, never the long-text stand-in.
        "function_call" => {
            token(&v["call_id"])
                && token(&v["name"])
                && v["arguments"]
                    .as_str()
                    .is_some_and(|s| s.as_bytes() != LONG_TEXT)
        }
        "function_call_output" => token(&v["call_id"]) && content(&v["output"], false),
        "reasoning" => {
            v.get("summary").is_some()
                || v["encrypted_content"].is_string()
                || v.get("content").is_some()
        }
        _ => false,
    };
    valid
        && fields(v, |k, x| match (kind, k) {
            (_, "type") => true,
            (_, "id") => token(x),
            (_, "status") => matches!(
                x.as_str(),
                Some("completed" | "in_progress" | "incomplete" | "failed")
            ),
            ("message", "role" | "content") => true,
            ("message", "phase") => {
                v["role"] == "assistant"
                    && matches!(x.as_str(), Some("commentary" | "final_answer"))
            }
            ("function_call", "name" | "arguments" | "call_id") => true,
            ("function_call_output", "output" | "call_id") => true,
            ("reasoning", "summary") => array(x, |p| text_part(p, "summary_text")),
            ("reasoning", "content") => array(x, |p| text_part(p, "reasoning_text")),
            ("reasoning", "encrypted_content") => x.is_string(),
            _ => false,
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;

    fn encode(data: &[u8]) -> Bytes {
        zstd::encode_all(data, 1).unwrap().into()
    }

    #[tokio::test]
    async fn validated_zstd_retains_source_and_slot_until_last_wire_slice() {
        static ONE: Semaphore = Semaphore::const_new(1);
        let data = br#"{"model":"gpt-test","input":"hello"}"#;
        let raw = encode(data);
        let Inspection::Large(body) = inspect_with(raw.clone(), 1, raw.len().max(data.len()), &ONE)
            .await
            .unwrap()
        else {
            panic!("expected large upload");
        };
        let wire = body.into_zstd();
        assert_eq!(wire, raw);
        assert_eq!(wire.as_ptr(), raw.as_ptr());
        let tail = wire.slice(1..);
        drop(wire);
        assert_eq!(ONE.available_permits(), 0);
        drop(tail);
        assert_eq!(ONE.available_permits(), 1);
    }

    #[tokio::test]
    async fn limits_and_legacy() {
        static ONE: Semaphore = Semaphore::const_new(1);
        let data = br#"{"model":"gpt-test","input":"hello"}                                  "#;
        let n = data.len();
        assert!(encode(data).len() < n);
        assert!(matches!(
            inspect_with(encode(data), 1, n - 1, &ONE).await,
            Err(InspectError::TooLarge)
        ));
        assert!(matches!(
            inspect_with(encode(data), n - 1, n, &ONE).await,
            Ok(Inspection::Large(_))
        ));
        let raw = encode(b"not even JSON");
        let wire = raw.len();
        assert!(
            matches!(inspect_with(raw.clone(), wire, wire, &ONE).await, Ok(Inspection::Small(b)) if b == raw)
        );
        assert!(matches!(
            inspect_with(raw.slice(..wire - 1), wire, wire, &ONE).await,
            Err(InspectError::InvalidZstd)
        ));
    }

    #[tokio::test]
    async fn scaled_wire_limits_include_skippable_frames_and_charge_even_empty_output() {
        static ONE: Semaphore = Semaphore::const_new(1);
        const SMALL: usize = 256;
        const MAX: usize = 512;
        let plain = br#"{"model":"test","input":"x"}"#;
        let padded = |size: usize, data: &[u8]| {
            let mut wire = encode(data).to_vec();
            let padding = size - wire.len() - 8;
            wire.extend_from_slice(&0x184d2a50u32.to_le_bytes());
            wire.extend_from_slice(&(padding as u32).to_le_bytes());
            wire.resize(size, 0);
            Bytes::from(wire)
        };
        for size in [SMALL, SMALL + 1, MAX, MAX + 1] {
            match inspect_with(padded(size, plain), SMALL, MAX, &ONE).await {
                Ok(Inspection::Small(_)) => assert_eq!(size, SMALL),
                Ok(Inspection::Large(body)) => {
                    assert!(size > SMALL && size <= MAX);
                    assert_eq!(body.decoded_len, plain.len());
                    assert_eq!(ONE.available_permits(), 0);
                }
                Err(InspectError::TooLarge) => assert_eq!(size, MAX + 1),
                _ => panic!("unexpected result for {size}"),
            }
            assert_eq!(ONE.available_permits(), 1);
        }
        let _held = ONE.try_acquire().unwrap();
        assert!(matches!(
            inspect_with(padded(MAX, b""), SMALL, MAX, &ONE).await,
            Err(InspectError::Busy)
        ));
    }

    #[tokio::test]
    async fn scaled_limits_count_all_frames_and_release_unsent_uploads() {
        static ONE: Semaphore = Semaphore::const_new(1);
        const SMALL: usize = CHUNK;
        const MAX: usize = 2 * SMALL;
        for len in [SMALL, SMALL + 1, MAX, MAX + 1] {
            let mut plain = br#"{"model":"test","input":"x"}"#.to_vec();
            plain.resize(len, b' ');
            let mut frames = encode(&plain[..SMALL]).to_vec();
            frames.extend_from_slice(&encode(&plain[SMALL..]));
            let raw = Bytes::from(frames);
            match inspect_with(raw.clone(), SMALL, MAX, &ONE).await {
                Ok(Inspection::Small(bytes)) => {
                    assert_eq!(len, SMALL);
                    assert_eq!(bytes, raw);
                }
                Ok(Inspection::Large(body)) => {
                    assert!(len > SMALL && len <= MAX);
                    assert_eq!(body.decoded_len, len);
                    if len == MAX {
                        let mut stream = Box::pin(body.into_stream());
                        let mut remaining = plain.as_slice();
                        while let Some(chunk) = stream.next().await {
                            remaining = remaining.strip_prefix(chunk.unwrap().as_ref()).unwrap();
                        }
                        assert!(remaining.is_empty());
                    } else {
                        drop(body); // provider rejected before the first upstream poll
                    }
                }
                Err(InspectError::TooLarge) => assert_eq!(len, MAX + 1),
                _ => panic!("unexpected inspection result for {len} bytes"),
            }
            let _permit = tokio::time::timeout(std::time::Duration::from_secs(2), ONE.acquire())
                .await
                .unwrap()
                .unwrap();
        }
    }

    #[tokio::test]
    async fn round_trip_multi_frame_and_cancel() {
        static ONE: Semaphore = Semaphore::const_new(1);
        let text = r#"中\uD83D\uDE00\"\\"#.repeat(CHUNK);
        let data = format!(
            r#" {{"input":[{{"role":"user","content":[{{"type":"input_text","text":"{text}"}}]}}],"model":"gpt-test","stream":true}} "#
        );
        let mut raw = encode(&data.as_bytes()[..57]).to_vec();
        raw.extend_from_slice(&encode(&data.as_bytes()[57..]));
        for cancel in [false, true] {
            let Inspection::Large(body) =
                inspect_with(Bytes::copy_from_slice(&raw), 8, data.len(), &ONE)
                    .await
                    .unwrap()
            else {
                panic!()
            };
            assert_eq!(body.model, "gpt-test");
            assert!(body.stream);
            assert_eq!(body.decoded_len, data.len());
            assert!(matches!(
                inspect_with(encode(b"abc"), 1, 64, &ONE).await,
                Err(InspectError::Busy)
            ));
            let mut stream = Box::pin(body.into_stream());
            let mut result = Vec::new();
            while let Some(chunk) = stream.next().await {
                result.extend_from_slice(&chunk.unwrap());
                if cancel {
                    break;
                }
            }
            drop(stream);
            if !cancel {
                assert!(result == data.as_bytes());
            }
            let _slot = tokio::time::timeout(std::time::Duration::from_secs(2), ONE.acquire())
                .await
                .unwrap()
                .unwrap();
        }
    }

    #[tokio::test]
    async fn saturated_uploads_do_not_block_legacy_frames() {
        static TWO: Semaphore = Semaphore::const_new(2);
        static CHECK: Semaphore = Semaphore::const_new(1);
        let _both = TWO.try_acquire_many(2).unwrap();
        let frame = encode(&[b'x'; 64]);
        assert_eq!(
            zstd::zstd_safe::get_frame_content_size(&frame).unwrap(),
            None
        );
        let pair = Bytes::from([frame.as_ref(), frame.as_ref()].concat());
        for raw in [frame, pair.clone()] {
            assert!(
                matches!(inspect_limited(raw.clone(),128,256,&TWO,&CHECK).await,Ok(Inspection::Small(b)) if b==raw)
            );
        }
        assert!(matches!(
            inspect_limited(pair.clone(), 127, 256, &TWO, &CHECK).await,
            Err(InspectError::Busy)
        ));
        let _check = CHECK.try_acquire().unwrap();
        assert!(matches!(
            inspect_limited(pair, 128, 256, &TWO, &CHECK).await,
            Err(InspectError::Busy)
        ));
    }

    #[tokio::test]
    async fn native_turns_preserve_wire_and_policy_fields() {
        static ONE: Semaphore = Semaphore::const_new(1);
        let data = serde_json::json!({
            "model":"gpt-test", "stream":true,"instructions":"test", "store":false,
            "reasoning":{"effort":"high","summary":"auto"}, "prompt_cache_key":"synthetic",
            "tools":[{"type":"function","name":"lookup","strict":false,"parameters":{"type":"object","properties":{"q":{"anyOf":[{"type":"string"},{"type":"null"}]}},"required":["q"],"additionalProperties":false}}],
            "tool_choice":{"type":"function","name":"lookup"}, "parallel_tool_calls":true,"include":["reasoning.encrypted_content"],
            "input":[{"role":"developer","content":"test"},{"role":"user","content":[{"type":"input_text","text":"test"},{"type":"input_image","image_url":"A".repeat(CHUNK*3)}]},
            {"type":"reasoning","summary":[{"type":"summary_text","text":"test"}],"encrypted_content":"synthetic"},
            {"type":"function_call","call_id":"call","name":"lookup","arguments":"{}"},
            {"type":"function_call_output","call_id":"call","output":"中\"\\".repeat(CHUNK)},
            {"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok","annotations":[]}]},
            {"role":"user","content":"again"}]
        });
        let wire = serde_json::to_vec(&data).unwrap();
        let Inspection::Large(body) = inspect_with(encode(&wire), CHUNK, wire.len(), &ONE)
            .await
            .unwrap()
        else {
            panic!()
        };
        for key in [
            "reasoning",
            "prompt_cache_key",
            "tools",
            "tool_choice",
            "include",
            "store",
        ] {
            assert_eq!(body.projection[key], data[key]);
        }
        assert!(body.projection.to_string().len() < 4096);
        let mut stream = Box::pin(body.into_stream());
        let mut rest = wire.as_slice();
        while let Some(chunk) = stream.next().await {
            rest = rest.strip_prefix(chunk.unwrap().as_ref()).unwrap();
        }
        assert!(rest.is_empty());
    }

    #[test]
    fn policy_strings_survive_escaped_keys_and_chunk_boundaries() {
        let turn =
            serde_json::json!({"request_kind":"turn","padding":"t".repeat(4096)}).to_string();
        let args = serde_json::json!({"q":"a".repeat(8192)}).to_string();
        let data = format!(
            r#"{{"model":"test","client_metadata":{{"x-codex-turn-metadat\u0061" : {} }},"input":[{{"type":"function_call","name":"lookup","call_id":"c","argum\u0065nts": {} }}]}}"#,
            Value::from(turn.clone()),
            Value::from(args.clone())
        );
        let mut parser = Projection::default();
        for chunk in data.as_bytes().chunks(37) {
            parser.feed(chunk).unwrap();
        }
        let body = parser.finish().unwrap();
        assert_eq!(body["client_metadata"]["x-codex-turn-metadata"], turn);
        assert_eq!(body["input"][0]["arguments"], args);
    }

    #[test]
    fn large_responses_integration_projection_classifies_elided_outputs_only() {
        use serde_json::json;
        let url = format!("DATA:image/png;base64,{}", "A".repeat(CHUNK * 2));
        let image = json!({"type":"input_image", "image_url":url});
        for (output, hidden) in [
            (format!(" \n{url}"), true),
            (json!([image]).to_string(), true),
            (json!(url).to_string(), true),
            ("ordinary text".repeat(CHUNK), false),
            ("{".repeat(512), false), // retained in full
        ] {
            let raw = json!({"model":"m", "input":[
                {"type":"function_call_output", "call_id":"a", "output":output},
                {"type":"function_call_output", "call_id":"b", "output":"x".repeat(4096)},
                {"role":"user", "content":url}
            ]}).to_string().replace("\"output\"", r#""outp\u0075t""#).replace("DATA:", r"\u0044ATA:");
            let mut parser = Projection::default();
            for chunk in raw.as_bytes().chunks(193) {
                parser.feed(chunk).unwrap();
            }
            assert_eq!(parser.may_hide_tool_media, hidden);
            assert!(parser.finish().is_some());
        }
    }

    #[test]
    fn fallback_bounds_structure_and_checks_embedded_arguments() {
        let nested = |n| format!("{}0{}", "[".repeat(n), "]".repeat(n));
        assert!(bounded_json(nested(MAX_DEPTH).as_bytes()).is_ok());
        assert_eq!(
            bounded_json(nested(MAX_DEPTH + 1).as_bytes()),
            Err("JSON depth limit".into())
        );
        let many = format!("[{}0]", "0,".repeat(MAX_STRUCTURE));
        assert_eq!(
            bounded_json(many.as_bytes()),
            Err("JSON structural budget exceeded".into())
        );
        for raw in [
            r#"{"a":0,"\u0061":1}"#,
            r#"{"_hidden":0,"\u005fhidden":true}"#,
            "{}{}",
            "[1]",
        ] {
            let body = serde_json::json!({"model":"a","input":[{"type":"function_call","name":"f","call_id":"c","arguments":raw}]});
            let mut projection = Projection::default();
            projection
                .feed(&serde_json::to_vec(&body).unwrap())
                .unwrap();
            assert!(projection.finish().is_none());
            assert!(check_upload(body).is_err());
        }
    }

    #[test]
    fn large_responses_public_names_and_examples_are_position_dependent() {
        use serde_json::json;
        let schema = json!({"$defs":{"_row":{"anyOf":[{"properties":{"__value":{
            "examples":[{"type":"function_call","arguments":"placeholder"}]
        }}}]}},"definitions":{"_other":{}},"patternProperties":{"_.*":{}}});
        let mut body = json!({"model":"m","input":[{"type":"function_call","name":"f",
            "call_id":"c","arguments":r#"{"\u005fhidden":true,"list":[{"__value":1}]}"#}],
            "tools":[{"type":"function","name":"f","parameters":schema}],
            "text":{"format":{"type":"json_schema","name":"result","schema":schema}}});
        assert_eq!(project(&body).unwrap(), body);
        let full = |v: &Value| bounded_json(&serde_json::to_vec(v).unwrap()).and_then(check_upload);
        assert_eq!(full(&body).unwrap(), body);
        body["input"][0]["arguments"] = json!({"_rows":[{"__value":1}]});
        assert!(project(&body).is_none());
        assert_eq!(full(&body).unwrap(), body);
        for state in [
            json!({"type":"compaction_trigger"}),
            json!({"signature":"ccswitch-future:abc"}),
        ] {
            for args in [json!({"_rows":[state]}), json!({"_rows":[state]}).to_string().into()] {
                body["input"][0]["arguments"] = args;
                assert!(project(&body).is_none());
                assert!(full(&body).is_err());
            }
            body["input"][0]["arguments"] = json!("{}");
            body["tools"][0]["parameters"]["examples"] = json!([
                {"type":"function_call","arguments":state.to_string()}
            ]);
            assert!(project(&body).is_none());
            assert!(full(&body).is_err());
            body["tools"][0]["parameters"] = schema.clone();
        }
    }

    #[test]
    fn large_responses_namespace_children_only_when_selected() {
        use serde_json::json;
        let mut body = json!({"model":"m", "input":"x", "tools":[{
            "type":"namespace", "name":"fs", "children":[{
                "type":"function", "name":"read", "parameters":{"properties":{"_id":{}}}
            }]
        }]});
        assert_eq!(check_upload(body.clone()).unwrap(), body);
        // Both native and Chat select `tools` first, even when empty.
        body["tools"][0]["tools"] = json!([]);
        assert!(check_upload(body).is_err());
    }

    #[test]
    fn large_responses_no_private_exemption_for_lookalikes() {
        use serde_json::json;
        for extra in [
            json!({"extension":{"properties":{"_x":{}}}}),
            json!({"extension":{"examples":[{"type":"function_call","arguments":"placeholder"}]}}),
            json!({"extension":{"type":"function_call","name":"f","arguments":{"_x":0}}}),
            json!({"input":[{"type":"future","name":"f","arguments":{"_x":0}}]}),
            json!({"input":[{"type":"function_call","name":"f","_x":0,"arguments":"{}"}]}),
            json!({"tools":[{"type":"function","name":"f","parameters":{"properties":{"_x":{"_x":0}}}}]}),
            json!({"tools":[{"type":"function","name":"f","parameters":{"examples":[{"_x":0}]}}]}),
            json!({"tools":[{"type":"function","name":"f","parameters":{"extra":{"properties":{"_x":{}}}}}]}),
            json!({"client_metadata":{"x-codex-turn-metadata":r#"{"properties":{"_x":0}}"#}}),
        ] {
            let mut body = json!({"model":"m","input":"x"});
            body.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
            assert!(project(&body).is_none());
            assert!(check_upload(body).is_err());
        }
        assert!(bounded_tool_result(r#"{"rows":[{"\u005fx":0}]}"#).is_none());
    }

    #[test]
    fn depicted_calls_scan_embedded_state_without_requiring_protocol_shape() {
        use serde_json::json;
        let request = |raw: &str| {
            let arguments = json!({"items":[{"type":"function_call","arguments":raw}]});
            json!({"model":"m","input":[{"type":"function_call","name":"f","call_id":"c",
                "arguments":arguments.to_string()}]})
        };
        for (raw, reason) in [
            (r#"{"a":1,"\u0061":2}"#, "private or duplicate JSON field"),
            (r#"{"\u005fsecret":1}"#, "private or duplicate JSON field"),
            (r#"{"type":"compaction_trigger"}"#, "compaction trigger requires rewrite"),
            (r#"{"signature":"ccswitch-future:abc"}"#, "unsupported local state envelope"),
            (r#"{"type":"encrypted_content","text":"ccswitch-future:abc"}"#,
                "unsupported local state envelope"),
            (r#"[{"type":"compaction_trigger"}]"#, "compaction trigger requires rewrite"),
        ] {
            let body = request(raw);
            let mut projection = Projection::default();
            projection.feed(&serde_json::to_vec(&body).unwrap()).unwrap();
            assert!(projection.finish().is_none());
            assert_eq!(check_upload(body), Err(Rejection::from(reason).at_item(0)));
        }
        for (raw, reason) in [
            ("not JSON", "malformed JSON"),
            ("[x]]", "unbalanced JSON"),
            ("[x]", "malformed JSON"),
            ("[", "malformed JSON"),
            ("[]", "expected function arguments object"),
        ] {
            let mut body = request(raw);
            assert_eq!(project(&body).unwrap(), body);
            assert_eq!(check_upload(body.clone()).unwrap(), body);
            body["input"][0]["arguments"] = json!(raw);
            assert!(project(&body).is_none());
            assert_eq!(check_upload(body), Err(Rejection::from(reason).at_item(0)));
        }
        let ordinary = request(
            r#"{"type":"future","arguments":"not JSON","text":"ccswitch-future:abc"}"#,
        );
        assert_eq!(project(&ordinary).unwrap(), ordinary);
        assert_eq!(check_upload(ordinary.clone()).unwrap(), ordinary);
    }

    #[test]
    fn embedded_argument_limits_are_per_path_and_per_request() {
        use serde_json::json;
        let call = |raw: &str| {
            json!({"type":"function_call","name":"f","call_id":"c","arguments":raw})
        };
        let mut item = json!({});
        let mut total = 0;
        for _ in 0..MAX_ARGUMENT_DEPTH {
            let raw = item.to_string();
            total += raw.len();
            item = call(&raw);
        }
        // An exact budget admits every embedded document once, not twice.
        let mut remaining = total;
        check_item_state(&item, &mut remaining).unwrap();
        assert_eq!(remaining, 0);
        assert_eq!(
            check_item_state(&call("{}"), &mut remaining),
            Err("function arguments budget exceeded".into())
        );
        let mut remaining = MAX_DECODED;
        assert_eq!(
            check_item_state(&call(&item.to_string()), &mut remaining),
            Err("function arguments depth limit".into())
        );
        let mut extension = json!({"type":"future","nested":call("{}")});
        extension["nested"]["arguments"] = Value::String("x".repeat(MAX_ARGUMENT_BYTES + 1));
        assert_eq!(
            check_item_state(&extension, &mut remaining),
            Err("function arguments size limit".into())
        );
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn fallback_checks_escaped_duplicate_after_long_argument_prefix() {
        static ONE: Semaphore = Semaphore::const_new(1);
        for (tail, duplicate) in [(r"\u0062", false), (r"\u0061", true)] {
            let args = format!(r#"{{"pad":"{}","a":0,"{tail}":1}}"#, "x".repeat(65537));
            let body = serde_json::json!({"model":"m","input":[{
                "type":"function_call","call_id":"c","name":"f","arguments":args
            }]});
            let raw = serde_json::to_vec(&body).unwrap();
            let Inspection::NeedsValidation(source) =
                inspect_with(encode(&raw), 1, raw.len(), &ONE)
                    .await
                    .unwrap()
            else {
                panic!("long arguments must go through full validation")
            };
            let result = source.validate().await;
            if duplicate {
                assert!(matches!(
                    result,
                    Err(crate::proxy::ProxyError::InvalidRequest(ref reason))
                        if reason == "Large Responses: input[0]: private or duplicate JSON field"
                ));
            } else {
                assert_eq!(result.unwrap().0, body);
            }
        }
    }

    #[test]
    fn public_tool_and_history_variants_use_full_processing() {
        use serde_json::json;
        for options in [
            json!({"max_tool_calls":0}),
            json!({"max_tool_calls":null}),
            json!({"max_tool_calls":42}),
            json!({"tool_choice":{"type":"namespace","name":"fs"}}),
            json!({"tool_choice":{"type":"web_search"}}),
            json!({"tool_choice":{"type":"tool_search"}}),
            json!({"tool_choice":{"type":"allowed_tools","mode":"auto","tools":[{"type":"custom","name":"write"}]}}),
            json!({"tools":[{"type":"namespace","name":"fs","tools":[{"type":"mystery"}]}]}),
            json!({"tools":[{"type":"custom","name":"patch","format":{"type":"grammar","syntax":"unknown","definition":"x"}}]}),
            json!({"tools":[{"type":"web_search","filters":{"blocked_domains":["example.com"]}}]}),
            json!({"tools":[{"type":"web_search","max_uses":0}]}),
            json!({"tool_choice":{"type":"custom","name":""}}),
            json!({"input":[{"type":"custom_tool_call_output","output":"x"}]}),
            json!({"input":[{"type":"custom_tool_call","call_id":"c","name":"patch","input":{}}]}),
            json!({"input":[{"type":"tool_search_output","call_id":"s","tools":[{"type":"unknown"}]}]}),
            json!({"input":[{"type":"web_search_call","action":{"type":"search","query":"x","unknown":true}}]}),
        ] {
            let mut body = json!({"model":"m","input":"x"});
            body.as_object_mut()
                .unwrap()
                .extend(options.as_object().unwrap().clone());
            assert!(project(&body).is_none());
            assert_eq!(check_upload(body.clone()).unwrap(), body);
        }
    }

    #[test]
    fn public_extensions_still_get_the_entire_state_scan() {
        use serde_json::json;
        for body in [
            json!({"model":"m","input":[{"type":"web_search_call","action":{"type":"search",
                "query":"q","sources":[{"type":"url","url":"https://example.invalid/",
                "extra":{"type":"compaction_trigger"}}]}}]}),
            json!({"model":"m","type":"function_call",
                "arguments":"{\"type\":\"compaction_trigger\"}"}),
            json!({"model":"m","input":{"nested":{"type":"compaction_trigger"}}}),
            json!({"model":"m","reasoning":{"extra":[{"type":"compaction_trigger"}]}}),
            json!({"model":"m","future-Option":{"type":"function_call",
                "arguments":"{\"type\":\"compaction_trigger\"}"}}),
        ] {
            assert!(project(&body).is_none());
            assert_eq!(check_upload(body).unwrap_err().category, "compaction trigger requires rewrite");
        }
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn fallback_preserves_long_history_namespace_and_phase() {
        static ONE: Semaphore = Semaphore::const_new(1);
        let mut body = serde_json::json!({"model":"a", "tools":[{"type":"namespace","name":"ns","tools":[{"type":"function","name":"f","parameters":{"type":"object"}}]}]});
        body["input"] = Value::Array(vec![
            serde_json::json!({"role":"assistant","phase":"commentary","content":"x".repeat(1024)});
            2100
        ]);
        let raw = serde_json::to_vec(&body).unwrap();
        let Inspection::NeedsValidation(source) = inspect_with(encode(&raw), 1, raw.len(), &ONE)
            .await
            .unwrap()
        else {
            panic!()
        };
        let (actual, guard) = source.validate().await.unwrap();
        assert_eq!(actual, body);
        assert!(occupy_processing_slot().is_none());
        drop(guard);
        assert!(occupy_processing_slot().is_some());
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn same_history_either_side_of_projection_threshold() {
        static ONE: Semaphore = Semaphore::const_new(1);
        let raw = br#"{"model":"m","input":[{"type":"reasoning","summary":[],"content":null,"encrypted_content":null},{"role":"user","metadata":{"revision":3},"content":[{"type":"input_text","text":"hello","annotations":null},{"type":"future_part","payload":[42]}]},{"type":"future_event","id":"evt1"}]}"#;
        let Inspection::Small(small) = inspect_with(encode(raw), raw.len(), raw.len(), &ONE)
            .await
            .unwrap()
        else {
            panic!()
        };
        let Inspection::NeedsValidation(source) =
            inspect_with(encode(raw), raw.len() - 1, raw.len(), &ONE)
                .await
                .unwrap()
        else {
            panic!()
        };
        assert_eq!(
            source.validate().await.unwrap().0,
            serde_json::from_reader::<_, Value>(decoder(&small).unwrap()).unwrap()
        );
    }

    #[test]
    fn untyped_messages_require_the_same_official_field_cleanup_as_messages() {
        use super::super::providers::strip_codex_openai_only_request_fields;
        use serde_json::json;
        let mut body = json!({"model":"m","input":[
            {"role":"user","content":"keep","encrypted_content":"remove"},
            {"role":"assistant","content":[],"encrypted_content":"remove"}
        ]});
        assert!(project(&body).is_none());
        body["input"].as_array_mut().unwrap().extend([
            json!({"type":"message","role":"user","content":"text","encrypted_content":"remove"}),
            json!({"type":"reasoning","encrypted_content":"native"}),
            json!({"type":"compaction","encrypted_content":"native"}),
            json!({"type":"future","role":"user","content":"text","encrypted_content":"native"}),
        ]);
        let mut expected = body.clone();
        for index in 0..3 {
            expected["input"][index].as_object_mut().unwrap().remove("encrypted_content");
        }
        let mut actual = check_upload(body).unwrap();
        assert!(strip_codex_openai_only_request_fields(&mut actual));
        assert_eq!(actual, expected);
        assert!(!strip_codex_openai_only_request_fields(&mut actual));
    }

    #[test]
    fn local_summary_matches_native_replay_only_after_full_validation() {
        use super::super::providers::codex_compaction as compact;
        use serde_json::json;
        let text = format!("  首行\n{}\nlast  ", "x".repeat(CHUNK));
        for kind in ["compaction", "compaction_summary", "context_compaction"] {
            let mut item = compact::compaction_output_item(&text);
            item["type"] = json!(kind);
            let mut body = json!({"model":"m", "input":[
                {"role":"user", "content":"before"}, item, {"role":"user", "content":"after"}
            ]});
            assert!(project(&body).is_none());
            let mut actual = check_upload(body.clone()).unwrap();
            assert_eq!(actual, body); // The parser must not rewrite history.
            assert!(compact::prepare_native_third_party_request(&mut actual));
            body["input"][1] = compact::own_compaction_message(&text);
            assert_eq!(actual, body);
            assert!(!compact::prepare_native_third_party_request(&mut actual));
        }
    }

    #[test]
    fn local_summary_distinguishes_prose_labels_from_embedded_envelopes() {
        use super::super::providers::codex_compaction as compact;
        use serde_json::json;
        let request = |text: &str| json!({"model":"m","input":[{
            "type":"compaction","encrypted_content":compact::encode_compaction_summary(text)
        }]});
        for text in ["Project ccswitch-docs:", "Project ccswitch-docs: current tasks"] {
            let mut body = check_upload(request(text)).unwrap();
            assert!(compact::prepare_native_third_party_request(&mut body));
            assert_eq!(body["input"][0], compact::own_compaction_message(text));
        }
        for text in [
            "Project ccswitch-unknown:abc",
            "Project ccswitch-unknown:ccswitch-docs",
            "ccswitch-unknown-v2:abc",
        ] {
            assert_eq!(
                check_upload(request(text)).unwrap_err().category,
                "invalid local compaction summary"
            );
        }
    }

    #[test]
    fn large_responses_integration_boundary_summary_label() {
        use super::super::providers::codex_compaction as compact;
        use serde_json::json;
        let request = |middle: Value| json!({"model":"m","input":[
            {"role":"user","content":"before"}, middle, {"role":"user","content":"after"}
        ]});
        let saved = |text: &str| request(json!({"type":"compaction",
            "encrypted_content":compact::encode_compaction_summary(text)}));
        for text in [
            "ccswitch-docs",
            "ccswitch-docs：中文",
            "ccswitch-docs, text",
            "ccswitch-docs（进度）",
            "ccswitch-docs progress: current tasks",
            "ccswitch-docs: current tasks",
            " \n ccswitch-docs: current tasks\nlast  ",
        ] {
            let mut body = check_upload(saved(text)).unwrap();
            assert!(compact::prepare_native_third_party_request(&mut body));
            assert_eq!(body, request(json!({"type":"message","role":"user","content":[
                {"type":"input_text","text":format!("{}\n{text}", compact::SUMMARY_PREFIX)}
            ]})));
        }
        for text in [
            "ccswitch-compaction-v1",
            "ccswitch-compaction-v1：损坏",
            "ccswitch-docs：中文，ccswitch-unknown:abc",
            "ccswitch-docs, text: ccswitch-compaction-v1:c2F2ZWQ",
            "ccswitch-docs progress\nccswitch-compaction-v1:c2F2ZWQ",
            "ccswitch-compaction-v1:",
            " ccswitch-compaction-v1: broken",
            "ccswitch-docs: current tasks\nccswitch-compaction-v1:c2F2ZWQ",
            "ccswitch-docs: current tasks\nccswitch-compaction-v1: broken",
            "ccswitch-docs: current tasks\nccswitch-unknown:abc",
        ] {
            assert_eq!(
                check_upload(saved(text)).unwrap_err().category,
                "invalid local compaction summary"
            );
        }
    }

    #[test]
    fn encrypted_block_text_is_a_carrier_but_user_text_is_not() {
        use super::super::providers::codex_compaction::encode_compaction_summary;
        use serde_json::json;
        let payload = encode_compaction_summary("saved");
        let mut body = json!({"model":"m","input":[
            {"role":"user","content":[{"type":"input_text","text":payload}]},
            {"type":"agent_message","content":[
                {"type":"input_text","text":"visible"},
                {"type":"encrypted_content","text":"opaque"}
            ]}
        ]});
        assert_eq!(check_upload(body.clone()).unwrap(), body);
        body["input"][1]["content"][1]["text"] = json!(format!(" \n{payload}"));
        assert_eq!(
            check_upload(body).unwrap_err().to_string(),
            "input[1].content[1]: unsupported local state envelope"
        );
    }

    #[test]
    fn large_responses_integration_normalized_encrypted_block_cannot_replay_local_text() {
        use serde_json::json;
        // The native agent-message compatibility path trims the type tag before
        // it reads the text fallback. Validate the same carrier before replay.
        let block = json!({"type":" encrypted_content ", "text":"ccswitch-unknown:abc"});
        let body = json!({"model":"m","input":[{"type":"agent_message","content":[block]}]});
        assert_eq!(
            check_upload(body).err().expect("accepted a normalized carrier").to_string(),
            "input[0].content[0]: unsupported local state envelope"
        );
        let example = json!({"type":format!("encrypted_content{}", " ".repeat(2048)),
            "text":"ccswitch-unknown:abc"});
        let body = json!({"model":"m","input":"x","tools":[{"type":"function","name":"f",
            "parameters":{"example":example}}]});
        let mut projection = Projection::default();
        assert!(projection.feed(&serde_json::to_vec(&body).unwrap()).is_err()
            || projection.finish().is_none());
        assert!(check_upload(body).is_err());
    }

    #[test]
    fn long_text_projection_cannot_hide_encrypted_examples_or_embedded_calls() {
        use serde_json::json;
        // Tool schema examples are eligible for the projected path. The text may
        // precede its discriminator or split a decoded prefix at a chunk boundary.
        for example in [
            json!({"text":format!("ccswitch-future:{}", "x".repeat(2048)),
                "type":"encrypted_content"}),
            json!({"text":format!("{}ccswitch-future:abc", " ".repeat(CHUNK - 9)),
                "type":"encrypted_content"}),
            json!({"type":"function_call","arguments":json!({"pad":"x".repeat(CHUNK),
                "nested":{"type":"compaction_trigger"}}).to_string()}),
        ] {
            let raw = json!({"model":"m","input":"x","tools":[{"type":"function","name":"f",
                "parameters":{"example":example}}]}).to_string()
                .replace("ccswitch-", r"\u0063cswitch-")
                .replace("arguments", r"argum\u0065nts");
            let mut projection = Projection::default();
            assert!(projection.feed(raw.as_bytes()).is_err() || projection.finish().is_none());
            assert!(check_upload(bounded_json(raw.as_bytes()).unwrap()).is_err());
        }
    }

    #[test]
    fn local_state_cannot_hide_in_projection_or_nested_history() {
        use super::super::providers::codex_compaction::encode_compaction_summary;
        use serde_json::json;
        let envelope = encode_compaction_summary("saved");
        for item in [
            json!({"type":"reasoning", "encrypted_content":envelope}),
            json!({"type":"reasoning", "encrypted_content":"ccswitch-unknown-v1:abc"}),
            json!({"type":"compaction", "encrypted_content":encode_compaction_summary(&envelope)}),
            json!({"type":"compaction", "encrypted_content":encode_compaction_summary(&json!({"encrypted_content":envelope}).to_string())}),
            json!({"type":"future", "payload":{"encrypted_content":[envelope]}}),
            json!({"type":"compaction", "encrypted_content":encode_compaction_summary("  ")}),
            json!({"type":"compaction", "encrypted_content":envelope, "content":"extra"}),
            json!({"type":"future", "payload":[{"encrypted_content":envelope}]}),
            json!({"type":"future", "payload":{"encrypted_content":{"value":envelope}}}),
            json!({"type":"future", "payload":{"signature":[{"value":envelope}]}}),
            json!({"type":"future", "data":{"extra":[envelope]}}),
            json!({"type":"thinking", "signature":"ccswitch-openai-reasoning-v1:abc"}),
            json!({"type":"function_call", "name":"f", "call_id":"c", "arguments":json!({"encrypted_content":envelope}).to_string()}),
        ] {
            let body = json!({"model":"m","input":[item]});
            assert!(project(&body).is_none());
            assert!(check_upload(body).is_err());
        }
        for n in [1, 2048, CHUNK * 2] {
            let raw = format!(
                r#"{{"model":"m","input":[{{"type":"reasoning","encrypted_\u0063ontent" : "\u0063cswitch-unknown:{}"}}]}}"#,
                "a".repeat(n)
            );
            let mut parser = Projection::default();
            assert!(parser.feed(raw.as_bytes()).is_err() || parser.finish().is_none());
            assert!(check_upload(bounded_json(raw.as_bytes()).unwrap()).is_err());
        }
    }

    #[test]
    fn elision_cannot_mask_empty_sources_or_nested_state() {
        use serde_json::json;
        let empty_image = json!({"model":"a","input":[{"role":"user","content":[
            {"type":"input_image","image_url":" ".repeat(CHUNK * 2)}
        ]}]});
        assert!(project(&empty_image).is_none());
        assert_eq!(check_upload(empty_image.clone()).unwrap(), empty_image);
        for body in [
            json!({"model":"a","input":"x","tools":[{"type":"function","name":"f",
                "parameters":{"data":{"payload":format!("ccswitch-unknown:{}", "s".repeat(CHUNK))}}
            }]}),
            json!({"model":"a","input":"x","client_metadata":{
                "x-codex-turn-metadata":json!({"nested":{"type":"compaction_trigger"}}).to_string()
            }}),
        ] {
            let raw = serde_json::to_vec(&body).unwrap();
            let mut projection = Projection::default();
            assert!(projection.feed(&raw).is_err() || projection.finish().is_none());
            assert!(check_upload(bounded_json(&raw).unwrap()).is_err());
        }
    }

    #[test]
    fn unusual_history_shape_is_not_a_security_error() {
        for item in serde_json::json!([
            {"type":"reasoning","content":{}}, {"type":"item_reference","id":null},
            {"type":"future"}, {"type":"future tag","text":"x"},
            {"role":"user","content":[{"type":"input_text","text":false}]},
            {"role":"user","content":[{"type":"input_image","image_url":null}]},
            {"role":"assistant","content":[{"type":"output_text","text":"x","annotations":[1]}]},
            {"type":"function_call_output","call_id":{},"output":"x"}, ["user","x"]
        ]).as_array().unwrap() {
            let body = serde_json::json!({"model":"m","input":[item]});
            assert!(project(&body).is_none());
            assert_eq!(check_upload(body.clone()).unwrap(), body);
        }
    }

    #[test]
    fn direct_trigger_requires_full_native_processing() {
        use super::super::providers::codex_compaction as compact;
        use serde_json::json;
        let body = json!({"model":"m","input":[
            {"role":"user","content":"before"},
            {"type":"compaction_trigger","id":"synthetic_id"}
        ]});
        assert!(project(&body).is_none());
        let mut full = check_upload(body.clone()).unwrap();
        assert_eq!(full, body);
        assert!(compact::prepare_native_third_party_request(&mut full));
        assert_eq!(full["input"][0], body["input"][0]);
        assert_eq!(full["input"][1]["role"], "user");
        assert!(!compact::is_compaction_request(&full));
    }

    #[test]
    fn only_fixed_categories_and_offsets_escape_input_validation() {
        use serde_json::json;
        for (item, expected) in [
            (json!({"type":"compaction","encrypted_content":"ccswitch-compaction-v1:YQ=="}),
                "input[1]: invalid local compaction summary"),
            (json!({"type":"compaction_trigger","extra":{"signature":"ccswitch-unknown:synthetic"}}),
                "input[1]: unsupported local state envelope"),
            (json!({"type":"compaction_trigger","input":[{"type":"compaction_trigger"}]}),
                "input[1]: compaction trigger requires rewrite"),
            (json!({"type":"function_call","name":"synthetic_name","call_id":"synthetic_id","arguments":"not JSON"}),
                "input[1]: malformed JSON"),
            (json!({"role":"user","content":[{"type":"input_text","text":"synthetic_text"},
                {"type":"future","signature":"ccswitch-unknown:synthetic"}]}),
                "input[1].content[1]: unsupported local state envelope"),
            (json!({"type":"function_call_output","output":{"content":[
                {"type":"future","data":"ccswitch-unknown:synthetic"}]}}),
                "input[1].output.content[0]: unsupported local state envelope"),
            (json!({"type":"synthetic_type","payload":{"type":"compaction_trigger"}}),
                "input[1]: compaction trigger requires rewrite"),
        ] {
            let request = json!({"model":"m","input":[{"role":"user","content":"synthetic"}, item]});
            let mut projection = Projection::default();
            projection.feed(&serde_json::to_vec(&request).unwrap()).unwrap();
            assert!(projection.finish().is_none());
            assert_eq!(check_upload(request).unwrap_err().to_string(), expected);
        }
    }

    #[test]
    fn standalone_results_only_use_the_native_rewrite_path() {
        use serde_json::json;
        for id in [None, Some(Value::Null), Some(json!(" "))] {
            let mut item = json!({"type":"function_call_output","output":"x"});
            if let Some(id) = id {
                item["call_id"] = id;
            }
            let body = json!({"model":"a","input":[item]});
            assert!(project(&body).is_none());
            assert_eq!(check_upload(body.clone()).unwrap(), body);
        }
    }

    #[test]
    fn rejects_private_duplicate_malformed_and_ambiguous_fields() {
        for data in [
            r#"{"model":"a","input":[{"type":"future","payload":{"_private":0}}]}"#,
            r#"{"model":"a","input":"x","client_metadata":{"x":"a","\u0078":"b"}}"#,
            r#"{"model":"a","input":"x","client_metadata":{"\u005fprivate":"b"}}"#,
            r#"{"model":"a","input":"x","client_metadata":{"x-codex-turn-metadata":"invalid"}}"#,
            &format!(
                r#"{{"model":"a","input":"x","client_metadata":{{"x-codex-turn-metadata":"{{\"pad\":\"{}\"}}"}}}}"#,
                "p".repeat(16384)
            ),
            &format!(
                r#"{{"model":"a","input":[{{"type":"function_call","name":"lookup","call_id":"c","arguments":"{}"}}]}}"#,
                "x".repeat(CHUNK + 1)
            ),
            r#"{"model":"a","input":"x","store":true}"#,
            r#"{"model":"a","input":"x","include":[{"_private":1}]}"#,
            r#"{"model":"a","input":"x","previous_response_id":"resp_1"}"#,
            r#"{"model":"a","input":"x","context_management":[{"type":"compaction"}]}"#,
            r#"{"model":"a","input":"x","context_management":{}}"#,
            r#"{"model":"a","input":"x","metadata":[]}"#,
            r#"{"model":"a","input":"x","background":true}"#,
            r#"{"model":"a","input":"x","store":null}"#,
            r#"{"model":"a","input":"x","previous_response_id":""}"#,
            r#"{"model":"a","input":"x","conversation":{}}"#,
            r#"{"model":"a","input":"x","prompt":{}}"#,
            r#"{"model":"a","input":"x","authorization":null}"#,
            r#"{"model":"a","input":"x","messages":[]}"#,
            r#"{"model":"a","input":"x","stream_options":{"_hidden":true}}"#,
            r#"{"model":"a","input":"x","ccswitch_private":true}"#,
            r#"{"model":"a","input":"x","future_public_option":{"_private":true}}"#,
            r#"{"model":"a","input":"x","api_key":"synthetic"}"#,
            r#"{"model":"a","input":"x","metadata":{"private":"synthetic"}}"#,
            r#"{"model":"a","input":"x","headers":{}}"#,
            r#"{"model":"a","input":"x","tools":[{"type":"function","name":"f","parameters":{"properties":{"x":{},"\u0078":{}}}}]}"#,
            r#"{"model":"a","input":"x","tools":[{"type":"function","name":"f","parameters":{"anyOf":[{"\u005fhidden":0}]}}]}"#,
            r#"{"model":"a","input":"x","reasoning":{"unknown":{"type":"compaction_trigger"}}}"#,
            r#"{"model":"a","input":"x","_private":true}"#,
            r#"{"model":"a","input":"x","\u006dodel":"b"}"#,
            r#"{"model":"a","input":[{"role":"user","content":"x","content":"y"}]}"#,
            r#"{"model":"a\nsynthetic","input":"x"}"#,
            r#"{"input":"\"model\":\"a\""}"#,
            r#"{"model":"a","input":"x"}{}"#,
            r#"{"model":"a","input":"\uD800"}"#,
            &format!(r#"{{"model":"a","input":"{}\q"}}"#, "x".repeat(CHUNK + 1)),
        ] {
            let mut parser = Projection::default();
            assert!(parser.feed(data.as_bytes()).is_err() || parser.finish().is_none());
            assert!(bounded_json(data.as_bytes())
                .and_then(check_upload)
                .is_err());
        }
    }
}
