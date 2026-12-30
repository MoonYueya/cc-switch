//! Validated, single-use zstd body for native Codex POST Responses only.
//! Caller must independently gate provider capability and rule out *all* rewrites
//! (including privacy filtering). Metadata is not a substitute for those checks.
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
    Unsupported,
    Worker,
}

pub(crate) enum Inspection {
    /// Original compressed bytes: keep headers and run the existing decoder.
    Small(Bytes),
    Large(LargeBody),
}

pub(crate) struct LargeBody {
    pub(crate) model: String,
    pub(crate) stream: bool,
    /// For LargeUpload::attach and native policy checks only, never serialization.
    pub(crate) projection: Value,
    pub(crate) decoded_len: usize,
    pub(super) fits_gateway_window: bool,
    compressed: Bytes,
    permit: SemaphorePermit<'static>,
}

fn decoder(data: &[u8]) -> io::Result<impl Read + '_> {
    let mut reader = zstd::stream::read::Decoder::with_buffer(data)?;
    reader.window_log_max(27)?; // zstd's normal 128 MiB streaming ceiling
    Ok(reader)
}

/// Only for a single zstd coding. No queue of waiting 200 MiB buffers.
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
    if compressed.len() > MAX_REQUEST_BODY_BYTES {
        return Err(InspectError::TooLarge);
    }
    let check = checks.try_acquire().map_err(|_| InspectError::Busy)?;
    let (tx, rx) = oneshot::channel();
    tokio::task::spawn_blocking(move || {
        let mut permit = None;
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
            if len <= small {
                return Ok(Inspection::Small(compressed));
            }
            let meta = parser
                .and_then(Projection::finish)
                .ok_or(InspectError::Unsupported)?;
            Ok(Inspection::Large(LargeBody {
                model: meta["model"]
                    .as_str()
                    .ok_or(InspectError::Unsupported)?
                    .to_owned(),
                stream: meta["stream"].as_bool().unwrap_or(false),
                projection: meta,
                decoded_len: len,
                fits_gateway_window: super::zstd_window::fits_gateway_window(&compressed),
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

impl LargeBody {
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
                let retain = over_token && self.policy_value();
                if retain && (self.long || self.string.len() > CHUNK) {
                    return Err(());
                }
                self.last_string_start = self.json.len();
                self.replaced = over_token && !retain;
                if self.replaced {
                    self.validate_fragment()?;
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

    fn policy_value(&self) -> bool {
        let Some(key) = self.json[self.last_string_start..]
            .trim_ascii_end()
            .strip_suffix(b":")
        else {
            return false;
        };
        matches!(
            serde_json::from_slice::<String>(key).as_deref(),
            Ok("arguments" | "x-codex-turn-metadata")
        )
    }

    fn validate_fragment(&self) -> Result<(), ()> {
        serde_json::from_slice::<String>(&self.string)
            .map(|_| ())
            .map_err(|_| ())
    }

    fn finish(self) -> Option<Value> {
        if !self.string.is_empty() {
            return None;
        }
        let Strict(mut body) = serde_json::from_slice(&self.json).ok()?;
        let model = body.get("model")?.as_str()?;
        if !token(&body["model"])
            || !model
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-._:/".contains(&b))
            || body.get("input").is_none()
            || !fields(&body, |k, v| match k {
                "model" => true,
                "stream" | "parallel_tool_calls" => v.is_boolean(),
                "store" => v == false,
                "instructions" => v.is_string(),
                "input" => v.is_string() || array(v, item),
                "prompt_cache_key" => token(v),
                "client_metadata" => client_metadata(v),
                "reasoning" => fields(v, |key, val| match key {
                    "effort" | "summary" | "generate_summary" => token(val),
                    _ => false,
                }),
                "tools" => array(v, tool),
                "tool_choice" => {
                    matches!(v.as_str(), Some("auto" | "none" | "required"))
                        || (v["type"] == "function"
                            && token(&v["name"])
                            && fields(v, |k, _| matches!(k, "type" | "name")))
                }
                "include" => array(v, token),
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
            || super::providers::strip_codex_openai_only_request_fields(&mut body)
        {
            return None;
        }
        Some(body)
    }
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
                    if k.starts_with('_') || obj.contains_key(&k) {
                        return Err(serde::de::Error::custom("private or duplicate field"));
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
fn client_metadata(v: &Value) -> bool {
    let Some(map) = v.as_object() else {
        return false;
    };
    map.len() <= 32
        && map.iter().all(|(key, value)| {
            !key.is_empty()
                && key.len() <= 128
                && key
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
                && if key == "x-codex-turn-metadata" {
                    value.as_str().is_some_and(|raw| {
                        raw.len() <= 16 * 1024
                            && matches!(
                                serde_json::from_str::<Strict>(raw),
                                Ok(Strict(Value::Object(_)))
                            )
                    })
                } else {
                    token(value)
                }
        })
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
                    && (part["image_url"].is_string() || token(&part["file_id"]))
                    && fields(part, |k, x| match k {
                        "type" => true,
                        "image_url" => x.is_string(),
                        "detail" | "file_id" => token(x),
                        _ => false,
                    }))
        })
}
fn item(v: &Value) -> bool {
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
            (_, "id" | "status") => token(x),
            ("message", "role" | "content") => true,
            ("message", "phase") => token(x),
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
        let Inspection::Large(body) = inspect_with(raw.clone(), 1, data.len(), &ONE)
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
        let data = br#"{"model":"gpt-test","input":"hello"}"#;
        let n = data.len();
        assert!(matches!(
            inspect_with(encode(data), 1, n - 1, &ONE).await,
            Err(InspectError::TooLarge)
        ));
        assert!(matches!(
            inspect_with(encode(data), n - 1, n, &ONE).await,
            Ok(Inspection::Large(_))
        ));
        let raw = encode(b"not even JSON");
        assert!(
            matches!(inspect_with(raw.clone(), 13, 14, &ONE).await, Ok(Inspection::Small(b)) if b == raw)
        );
        assert!(matches!(
            inspect_with(raw.slice(..raw.len() - 1), 13, 14, &ONE).await,
            Err(InspectError::InvalidZstd)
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
                inspect_with(encode(b"abc"), 1, 4, &ONE).await,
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
        let frame = encode(b"legacy");
        assert_eq!(
            zstd::zstd_safe::get_frame_content_size(&frame).unwrap(),
            None
        );
        let pair = Bytes::from([frame.as_ref(), frame.as_ref()].concat());
        for raw in [frame, pair.clone()] {
            assert!(
                matches!(inspect_limited(raw.clone(),12,24,&TWO,&CHECK).await,Ok(Inspection::Small(b)) if b==raw)
            );
        }
        assert!(matches!(
            inspect_limited(pair.clone(), 11, 24, &TWO, &CHECK).await,
            Err(InspectError::Busy)
        ));
        let _check = CHECK.try_acquire().unwrap();
        assert!(matches!(
            inspect_limited(pair, 12, 24, &TWO, &CHECK).await,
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
    fn rejects_private_duplicate_malformed_and_ambiguous_fields() {
        for data in [
            r#"{"model":"a","input":"x","client_metadata":{"x":{},"y":true}}"#,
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
            r#"{"model":"a","input":"x","include":["output.encrypted_content"]}"#,
            r#"{"model":"a","input":[{"type":"function_call_output","call_id":" ","output":"x"}]}"#,
            r#"{"model":"a","input":"x","tools":[{"type":"function","name":"f","parameters":{"properties":{"x":{},"\u0078":{}}}}]}"#,
            r#"{"model":"a","input":"x","tools":[{"type":"function","name":"f","parameters":{"anyOf":[{"\u005fhidden":0}]}}]}"#,
            r#"{"model":"a","input":"x","reasoning":{"unknown":"x"}}"#,
            r#"{"model":"a","input":"x","_private":true}"#,
            r#"{"model":"a","input":"x","\u006dodel":"b"}"#,
            r#"{"model":"a","input":[{"role":"user","content":"x","content":"y"}]}"#,
            r#"{"model":"a","input":[["user","x"]]}"#,
            r#"{"input":"\"model\":\"a\""}"#,
            r#"{"model":"a","input":"x"}{}"#,
            r#"{"model":"a","input":"\uD800"}"#,
            &format!(r#"{{"model":"a","input":"{}\q"}}"#, "x".repeat(CHUNK + 1)),
        ] {
            let mut parser = Projection::default();
            assert!(parser.feed(data.as_bytes()).is_err() || parser.finish().is_none());
        }
    }
}
