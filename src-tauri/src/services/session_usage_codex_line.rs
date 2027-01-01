//! Keep small JSONL records verbatim. For oversized records consume one physical
//! line, validating discarded strings in bounded fragments (including escapes).
use serde_json::Value;
use std::io::{self, BufRead, Read};

pub(super) const SMALL: usize = 64 * 1024;
const MAX_KEY_BYTES: usize = 128;

// Projected records need not retain the usual compact envelope field order.
pub(super) fn timing(line: &str) -> Option<(i64, super::TimingLine)> {
    use super::TimingLine::*;
    let row: Value = serde_json::from_str(line).ok()?;
    let at = super::parse_timestamp_millis(row.get("timestamp")?.as_str()?)?;
    let payload = &row["payload"];
    let kind = match row.get("type")?.as_str()? {
        "turn_context" => Boundary,
        "token_usage_record" => UsageRecord,
        "response_item" => match payload.get("type")?.as_str()? {
            "message" if payload.get("role")?.as_str()? != "assistant" => Boundary,
            "message" | "reasoning" => ModelOutput,
            t if t.ends_with("_call") => ModelOutput,
            t if t.ends_with("_output") => ToolOutput,
            _ => return None,
        },
        "event_msg" => match payload.get("type")?.as_str()? {
            "turn_aborted" | "task_started" => TurnReset,
            "item_completed" if matches!(payload.pointer("/item/type")?.as_str()?, "Reasoning" | "AgentMessage") => OutputItemStarted(payload.get("started_at_ms")?.as_i64()?),
            _ => return None,
        },
        _ => return None,
    };
    Some((at, kind))
}

pub(super) fn read_line(reader: &mut impl BufRead, out: &mut Vec<u8>) -> io::Result<usize> {
    out.clear();
    let n = reader.by_ref().take(SMALL as u64).read_until(b'\n', out)?;
    if n < SMALL || out.ends_with(b"\n") {
        return Ok(n);
    }
    let mut input = Input { reader: out.as_slice().chain(reader), used: 0 };
    let parsed = input.value(0, "root");
    let value = match parsed {
        Ok(v) if input.space()?.is_none() => Some(v),
        Err(e) if !e.get_ref().is_some_and(|cause| cause.is::<Malformed>()) => return Err(e),
        _ => None,
    };
    let mut newline = false;
    loop {
        let buf = input.reader.fill_buf()?;
        if buf.is_empty() { break; }
        let len = match buf.iter().position(|&b| b == b'\n') {
            Some(i) => { newline = true; i + 1 }
            None => buf.len(),
        };
        input.advance(len);
        if newline { break; }
    }
    let count = input.used;
    out.clear();
    if let Some(v) = value {
        serde_json::to_writer(&mut *out, &v)?;
    } else {
        // Keep malformed records distinguishable from blank lines and EOF.
        out.push(b'?');
    }
    if newline { out.push(b'\n'); }
    Ok(count)
}

struct Input<R> { reader: R, used: usize }

#[derive(Debug)]
struct Malformed;
impl std::fmt::Display for Malformed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("malformed JSONL record") }
}
impl std::error::Error for Malformed {}
fn invalid() -> io::Error { io::Error::new(io::ErrorKind::InvalidData, Malformed) }

impl<R: BufRead> Input<R> {
    fn advance(&mut self, n: usize) {
        self.reader.consume(n);
        self.used += n;
    }
    fn peek(&mut self) -> io::Result<Option<u8>> {
        Ok(self.reader.fill_buf()?.first().copied().filter(|b| *b != b'\n'))
    }
    fn space(&mut self) -> io::Result<Option<u8>> {
        loop {
            match self.peek()? {
                Some(b' ' | b'\r' | b'\t') => self.advance(1),
                b => return Ok(b),
            }
        }
    }
    fn next(&mut self) -> io::Result<u8> {
        let b = self.peek()?.ok_or_else(invalid)?;
        self.advance(1);
        Ok(b)
    }
    // Only fields consumed by billing, replay checks, settings or timing survive.
    fn value(&mut self, depth: usize, field: &str) -> io::Result<Value> {
        let keep = !field.is_empty();
        if depth >= 128 { return Err(invalid()); }
        match self.space()?.ok_or_else(invalid)? {
            b'{' | b'[' => {
                let object = self.next()? == b'{';
                let end = if object { b'}' } else { b']' };
                let mut map = serde_json::Map::new();
                let mut updates = Vec::new();
                if self.space()? == Some(end) { self.advance(1); }
                else {
                    loop {
                        let key = if object {
                            self.space()?;
                            let key = self.string(keep, true)?;
                            self.space()?;
                            if self.next()? != b':' { return Err(invalid()); }
                            key
                        } else { String::new() };
                        let retain = object && match field {
                            "root" => matches!(key.as_str(), "type"|"timestamp"|"payload"|"ordinal"),
                            "payload" | "info" | "thread_settings" => matches!(key.as_str(),
                                "type"|"id"|"thread_id"|"threadId"|"session_id"|"response_id"|"forked_from_id"|"source"|"history_base"|"history_mode"|"forked_from_ordinal_exclusive"|"item"|"started_at_ms"|"role"|"usage"|"total_token_usage"|"last_token_usage"|"rate_limits"|"model"|"model_name"|"service_tier"|"response"|"reasoning"|"effort"|"reasoning_effort"|"thinking"|"output_config"|"generationConfig"|"generation_config"|"input") || (field == "payload" && matches!(key.as_str(), "info"|"thread_settings")),
                            "usage"|"total_token_usage"|"last_token_usage" => matches!(key.as_str(),"input_tokens"|"output_tokens"|"cached_input_tokens"|"cache_read_input_tokens"|"cache_write_input_tokens"|"total_tokens"|"reasoning_output_tokens"),
                            "source" => key == "subagent",
                            "subagent" => key == "thread_spawn",
                            "thread_spawn" => key == "parent_thread_id",
                            "history_base" => matches!(key.as_str(), "thread_id"|"end_byte_offset"|"end_ordinal_exclusive"),
                            "item"|"thinking" => key == "type",
                            "rate_limits" => key == "limit_id",
                            "response" => key == "service_tier",
                            "update" => matches!(key.as_str(), "type"|"reasoning"),
                            "reasoning"|"output_config" => key == "effort",
                            "generationConfig"|"generation_config" => matches!(key.as_str(),"thinkingConfig"|"thinking_config"),
                            "thinkingConfig"|"thinking_config" => matches!(key.as_str(),"thinkingLevel"|"thinking_level"),
                            _ => false,
                        };
                        let update = !object && field == "input";
                        let value = self.value(depth+1, if retain { &key } else if update { "update" } else { "" })?;
                        if retain { map.insert(key, value); }
                        else if update && value.get("type").and_then(Value::as_str) == Some("configuration_update")
                            && value.pointer("/reasoning/effort").and_then(Value::as_str).is_some_and(|s| !s.trim().is_empty()) {
                            updates.clear();
                            updates.push(value);
                        }
                        self.space()?;
                        let sep = self.next()?;
                        if sep == end { break; }
                        if sep != b',' { return Err(invalid()); }
                    }
                }
                Ok(if object { Value::Object(map) } else { Value::Array(updates) })
            }
            b'"' => Ok(Value::String(self.string(matches!(field, "type"|"timestamp"|"id"|"thread_id"|"threadId"|"session_id"|"response_id"|"forked_from_id"|"parent_thread_id"|"history_mode"|"role"|"limit_id"|"model"|"model_name"|"service_tier"|"effort"|"reasoning_effort"|"thinkingLevel"|"thinking_level"), false)?)),
            b'-' | b'0'..=b'9' | b't' | b'f' | b'n' => {
                let mut word = Vec::new();
                while let Some(b) = self.peek()? {
                    if matches!(b,b','|b'}'|b']'|b' '|b'\r'|b'\t') { break; }
                    // A token exceeding our parsing budget is a record error,
                    // not a reader failure. Let read_line drain through LF.
                    if word.len() >= SMALL { return Err(invalid()); }
                    word.push(self.next()?);
                }
                serde_json::from_slice(&word).map_err(|_| invalid())
            }
            _ => Err(invalid()),
        }
    }
    fn string(&mut self, mut keep: bool, key: bool) -> io::Result<String> {
        if self.next()? != b'"' { return Err(invalid()); }
        let mut s = String::new();
        loop {
            // A UTF-8 scalar or an escaped surrogate pair must never straddle
            // validation fragments. Decode escapes separately via serde_json.
            let buf = self.reader.fill_buf()?;
            let n = buf.iter().position(|&b| b < 32 || b == b'"' || b == b'\\').unwrap_or(buf.len());
            let text = match std::str::from_utf8(&buf[..n]) {
                Ok(t) => t,
                Err(e) if e.error_len().is_none() => std::str::from_utf8(&buf[..e.valid_up_to()]).unwrap(),
                Err(_) => return Err(invalid()),
            };
            if !text.is_empty() {
                // fill_buf can expose the entire remaining file. Discard an
                // unknown key before copying a potentially huge fragment.
                if key && keep && text.len() > MAX_KEY_BYTES.saturating_sub(s.len()) {
                    s.clear();
                    keep = false;
                }
                if keep { s.push_str(text); }
                let len = text.len();
                self.advance(len);
            } else {
                match self.next()? {
                    b'"' => return Ok(s),
                    b'\\' => {
                        let mut raw = vec![b'"', b'\\', self.next()?];
                        if raw[2] == b'u' {
                            for _ in 0..4 { raw.push(self.next()?); }
                            if matches!(raw[3], b'd'|b'D') && matches!(raw[4], b'8'|b'9'|b'a'|b'A'|b'b'|b'B') {
                                for _ in 0..6 { raw.push(self.next()?); }
                            }
                        }
                        raw.push(b'"');
                        let c: char = serde_json::from_slice(&raw).map_err(|_| invalid())?;
                        if keep { s.push(c); }
                    }
                    b @ 0xc2..=0xf4 => {
                        let mut raw = vec![b];
                        for _ in 0..(1 + usize::from(b >= 0xe0) + usize::from(b >= 0xf0)) { raw.push(self.next()?); }
                        let t = std::str::from_utf8(&raw).map_err(|_| invalid())?;
                        if keep { s.push_str(t); }
                    }
                    _ => return Err(invalid()),
                }
            }
            if key && s.len() > MAX_KEY_BYTES { s.clear(); keep = false; }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::BufReader;

    #[test]
    fn oversized_bad_records_stop_at_their_own_newline() {
        let next = b"{\"type\":\"token_usage_record\"}\n";
        for byte in [0, b'9'] {
            let mut data = vec![byte; SMALL + 1];
            data.extend_from_slice(b"\r\n");
            let bad_len = data.len();
            data.extend_from_slice(next);
            data.resize(data.len() + SMALL + 1, byte);
            let mut reader = BufReader::with_capacity(37, data.as_slice());
            let mut out = Vec::new();
            assert_eq!(read_line(&mut reader, &mut out).unwrap(), bad_len);
            assert_eq!(out.as_slice(), b"?\n");
            assert_eq!(read_line(&mut reader, &mut out).unwrap(), next.len());
            assert_eq!(out.as_slice(), next);
            assert_eq!(read_line(&mut reader, &mut out).unwrap(), SMALL + 1);
            assert_eq!(out.as_slice(), b"?");
            assert_eq!(read_line(&mut reader, &mut out).unwrap(), 0);
        }
    }

    #[test]
    fn large_unknown_key_and_body_leave_a_complete_unterminated_record() {
        let large = "x".repeat(4 * SMALL);
        let data = format!(r#"{{"{large}":"{large}","ordinal":42}}"#);
        let mut reader = data.as_bytes();
        let mut out = Vec::new();
        assert_eq!(read_line(&mut reader, &mut out).unwrap(), data.len());
        assert_eq!(out.as_slice(), br#"{"ordinal":42}"#);
    }

    #[test]
    fn reader_invalid_data_is_not_a_malformed_record() {
        struct Broken;
        impl Read for Broken {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::new(io::ErrorKind::InvalidData, "reader failed"))
            }
        }
        // Fail during draining and during parsing, respectively.
        for byte in [0, b' '] {
            let prefix = vec![byte; SMALL];
            let mut reader = prefix.as_slice().chain(BufReader::new(Broken));
            let err = read_line(&mut reader, &mut Vec::new()).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert_eq!(err.to_string(), "reader failed");
        }
    }
}
