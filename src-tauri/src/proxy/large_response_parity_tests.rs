mod size_parity {
    use super::*;
    use futures::StreamExt;
    use std::io::Write;

    // Whitespace counts towards Projection's 2 MiB budget. Both exact JSON pairs
    // therefore exercise full validation. Only the extra long string can reach
    // the projection fast path; count and remove its synthetic bytes on receipt.
    fn padded(raw: &[u8], in_string: bool) -> Bytes {
        let (at, byte) = if in_string {
            (std::str::from_utf8(raw).unwrap().find("result-a").unwrap(), b'~')
        } else {
            (raw.len(), b' ')
        };
        let mut enc = zstd::stream::Encoder::new(Vec::new(), 1).unwrap();
        enc.window_log(23).unwrap();
        enc.write_all(&raw[..at]).unwrap();
        std::io::copy(
            &mut std::io::Read::take(std::io::repeat(byte), MAX_REQUEST_BODY_BYTES as u64),
            &mut enc,
        ).unwrap();
        enc.write_all(&raw[at..]).unwrap();
        Bytes::from(enc.finish().unwrap())
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_compaction_trigger_roundtrip() {
        use crate::proxy::providers::codex_compaction as compact;
        use std::sync::atomic::{AtomicUsize, Ordering};

        const SUMMARY: &str = "ccswitch-docs：中文";
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut provider = large_loopback_provider(listener.local_addr().unwrap().to_string());
        provider.meta = Some(serde_json::from_value(json!({
            "allowLargeCodexResponses":true, "acceptZstdCodexResponses":true
        })).unwrap());
        let state = proxy_state();
        state.db.save_provider(&AppType::Codex, &provider).unwrap();
        state.db.set_current_provider(&AppType::Codex, &provider.id).unwrap();
        let mut filter = state.db.get_privacy_filter_config().unwrap();
        filter.enabled = false;
        state.db.set_privacy_filter_config(&filter).unwrap();

        let (tx, rx) = std::sync::mpsc::channel();
        let hits = Arc::new(AtomicUsize::new(0));
        let calls = hits.clone();
        let app = axum::Router::new().fallback(move |req: axum::extract::Request| {
            calls.fetch_add(1, Ordering::SeqCst);
            let tx = tx.clone();
            async move {
                assert!(req.headers().get("content-encoding").is_none());
                let mut stream = req.into_body().into_data_stream();
                let mut small = Vec::new();
                let mut total = 0;
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk.unwrap();
                    total += chunk.len();
                    small.extend(chunk.iter().copied().filter(|&b| b != b'~'));
                    assert!(small.len() < 1024 * 1024);
                }
                let seen: Value = serde_json::from_slice(&small).unwrap();
                let text = if seen["input"].as_array().unwrap().len() == 2 { "reply" } else { SUMMARY };
                tx.send((seen, total - small.len())).unwrap();
                let item = json!({"type":"message","role":"assistant","status":"completed","id":"msg_mock",
                    "content":[{"type":"output_text","text":text,"annotations":[]}]});
                let body: String = [
                    json!({"type":"response.output_item.done","output_index":0,"item":item}),
                    json!({"type":"response.completed","response":{"id":"resp_mock","object":"response",
                        "model":"gpt-5.4","status":"completed","output":[item]}}),
                ].into_iter().map(|event| format!("data: {event}\n\n")).collect();
                ([("content-type", "text/event-stream")], body)
            }
        });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut history = vec![compact::compaction_output_item("prior")];
        for i in 0..2014 {
            history.push(json!({"role":"user","content":format!("turn-{i}")}));
        }
        history.push(json!({"type":"function_call","call_id":"c1","name":"lookup","arguments":"{}"}));
        history.push(json!({"type":"function_call_output","call_id":"c1","output":"result-a"}));
        assert_eq!(history.len(), 2017);
        history.push(json!({"type":"compaction_trigger"}));
        // As in fleet_extended_cases, flush the prefix and finish the same zstd
        // frame with raw/RLE blocks. All padding is inside the tool result.
        const WIRE: usize = 221_702_158;
        const DECODED: usize = 296_677_909;
        fn exact_frame(raw: &[u8]) -> Bytes {
            let at = std::str::from_utf8(raw).unwrap().find("result-a").unwrap();
            let suffix = &raw[at..];
            let mut enc = zstd::stream::Encoder::new(Vec::with_capacity(WIRE), 1).unwrap();
            enc.window_log(23).unwrap();
            enc.write_all(&raw[..at]).unwrap();
            enc.flush().unwrap();
            let mut frame = std::mem::take(enc.get_mut());
            let literal = WIRE - frame.len() - 2048 * 3 - 1024 * 4 - 3 - suffix.len();
            let repeated = DECODED - raw.len() - literal;
            for (size, blocks, kind) in [(literal, 2048, 0), (repeated, 1024, 2)] {
                for i in 0..blocks {
                    let n = size / blocks + usize::from(i < size % blocks);
                    assert!((1..=128 * 1024).contains(&n));
                    frame.extend_from_slice(&(((n as u32) << 3) | kind).to_le_bytes()[..3]);
                    frame.resize(frame.len() + if kind == 0 { n } else { 1 }, b'~');
                }
            }
            assert!(suffix.len() <= 128 * 1024);
            frame.extend_from_slice(&(((suffix.len() as u32) << 3) | 1).to_le_bytes()[..3]);
            frame.extend_from_slice(suffix);
            assert_eq!(frame.len(), WIRE);
            Bytes::from(frame)
        }
        let first = json!({"model":"gpt-5.4","stream":true,"store":false,"input":history});
        for (large, large_follow) in [(false, false), (true, false), (true, true)] {
            let mut request = first.clone();
            if large_follow {
                // Remove the prior envelope so only the trigger prevents raw forwarding.
                request["input"][0] = json!({"role":"user","content":"prior"});
            }
            for follow in [false, true] {
                let raw = serde_json::to_vec(&request).unwrap();
                let mut req = http::Request::post("/v1/responses").header("content-type", "application/json");
                let (bytes, expected_padding) = if large_follow {
                    req = req.header("content-encoding", "zstd");
                    (padded(&raw, true), MAX_REQUEST_BODY_BYTES)
                } else if large && !follow {
                    req = req.header("content-encoding", "zstd");
                    (exact_frame(&raw), DECODED - raw.len())
                } else { (Bytes::from(raw), 0) };
                let req = req.header("content-length", bytes.len()).body(axum::body::Body::from(bytes)).unwrap();
                let res = handle_responses(State(state.clone()), req).await.into_response();
                let status = res.status();
                let count = hits.swap(0, Ordering::SeqCst);
                let data = axum::body::to_bytes(res.into_body(), 1024 * 1024).await.unwrap();
                let text = std::str::from_utf8(&data).unwrap();
                let indexed = text.contains("input[2017]: compaction trigger requires rewrite");
                assert_eq!(status, StatusCode::OK, "large={large} follow={follow} upstream={count} indexed_trigger_rejection={indexed}");
                assert_eq!(count, 1);
                let (seen, padding) = rx.try_recv().unwrap();
                assert_eq!(padding, expected_padding);
                assert!(!compact::is_compaction_request(&seen));
                let mut expected = request.clone();
                if follow {
                    expected["input"][0] = compact::own_compaction_message(SUMMARY);
                } else {
                    if !large_follow {
                        expected["input"][0] = compact::own_compaction_message("prior");
                    }
                    expected["input"][2017] = compact::compaction_prompt_item();
                }
                assert!(seen["input"] == expected["input"]);
                let events: Vec<Value> = text.lines().filter_map(|line| line.strip_prefix("data:"))
                    .map(str::trim).filter(|s| *s != "[DONE]").map(|s| serde_json::from_str(s).unwrap()).collect();
                let completed: Vec<_> = events.iter().filter(|e| e["type"] == "response.completed").collect();
                assert_eq!(completed.len(), 1);
                let response = &completed[0]["response"];
                assert!(response["status"] == "completed");
                let output = response["output"].as_array().unwrap();
                let summaries: Vec<_> = output.iter().filter(|v| v["type"] == "compaction").collect();
                let done: Vec<_> = events.iter().filter(|e| e["type"] == "response.output_item.done"
                    && e["item"]["type"] == "compaction").collect();
                assert_eq!(done.len(), usize::from(!follow));
                assert_eq!(summaries.len(), done.len());
                if follow {
                    assert!(output[0]["content"][0]["text"] == "reply");
                } else {
                    let item = summaries[0];
                    assert!(&done[0]["item"] == item);
                    assert_eq!(compact::decode_compaction_summary(item["encrypted_content"].as_str().unwrap()).as_deref(), Some(SUMMARY));
                    let content = if large_follow { "continue result-a" } else { "continue" };
                    request["input"] = json!([item,{"role":"user","content":content}]);
                }
                eprintln!("large={large} large_follow={large_follow} follow={follow} HTTP {status} upstream={count}");
            }
        }
        server.abort();
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_compaction_trigger_private_single_send() {
        use crate::proxy::providers::codex_compaction as compact;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut provider = large_loopback_provider(listener.local_addr().unwrap().to_string());
        provider.meta = Some(serde_json::from_value(json!({
            "allowLargeCodexResponses":true, "acceptZstdCodexResponses":false
        })).unwrap());
        let state = proxy_state();
        state.db.save_provider(&AppType::Codex, &provider).unwrap();
        state.db.set_current_provider(&AppType::Codex, &provider.id).unwrap();
        state.db.set_privacy_filter_config(&audit_config(true)).unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let calls = hits.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let app = axum::Router::new().fallback(move |req: axum::extract::Request| {
            calls.fetch_add(1, Ordering::SeqCst);
            let tx = tx.clone();
            async move {
                let bytes = axum::body::to_bytes(req.into_body(), 1024 * 1024).await.unwrap();
                tx.send(serde_json::from_slice::<Value>(&bytes).unwrap()).unwrap();
                (StatusCode::BAD_REQUEST, Json(json!({"error":{"message":"invalid encrypted content"}})))
            }
        });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for nested in [true, false] {
            let mut body = json!({"model":"gpt-5.4","stream":true,"input":[
                compact::compaction_output_item("prior"),
                {"role":"user","content":"priority"},
                {"type":"function_call","name":"lookup","arguments":"{}","call_id":"c1"},
                {"type":"function_call_output","call_id":"c1","output":"priority"},
                {"type":"compaction_trigger"}
            ]});
            if nested {
                body["input"][4]["extra"] = json!({"type":"compaction_trigger","payload":"synthetic_private"});
            }
            let frame = padded(&serde_json::to_vec(&body).unwrap(), false);
            let req = http::Request::post("/v1/responses").header("content-type", "application/json")
                .header("content-encoding", "zstd").header("content-length", frame.len())
                .body(axum::body::Body::from(frame)).unwrap();
            let response = handle_responses(State(state.clone()), req).await.into_response();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let error = axum::body::to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
            assert_eq!(hits.load(Ordering::SeqCst), usize::from(!nested));
            if nested {
                let message = std::str::from_utf8(&error).unwrap();
                assert!(message.contains("input[4]: compaction trigger requires rewrite"));
                assert!(!message.contains("synthetic_private"));
            } else {
                let seen = rx.try_recv().unwrap();
                assert!(seen["input"][0] == compact::own_compaction_message("prior"));
                assert_eq!(seen["input"][1]["content"], "MASK");
                assert_eq!(seen["input"][3]["output"], "MASK");
                assert!(seen["input"][4] == compact::compaction_prompt_item());
                assert!(!seen.to_string().contains("priority"));
            }
        }
        server.abort();
    }

    // Reuse a single padding chunk; the handler owns the only full wire buffer.
    fn wire_request(frame: &[u8], size: usize, declared: bool) -> axum::extract::Request {
        let mut head = frame.to_vec();
        let padding = size - head.len() - 8;
        head.extend_from_slice(&0x184d2a50u32.to_le_bytes());
        head.extend_from_slice(&(padding as u32).to_le_bytes());
        let block = Bytes::from(vec![0; 1024 * 1024]);
        let chunks = std::iter::once(Bytes::from(head)).chain(
            (0..padding).step_by(block.len()).map(move |i| block.slice(..block.len().min(padding - i))),
        );
        let req = http::Request::post("/v1/responses")
            .header("content-type", "application/json")
            .header("content-encoding", "zstd");
        let req = if declared {
            req.header("content-length", size)
        } else {
            req.header("transfer-encoding", "chunked")
        };
        req.body(axum::body::Body::from_stream(futures::stream::iter(
            chunks.map(Ok::<_, std::io::Error>),
        ))).unwrap()
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    #[ignore = "single 211 MB synthetic wire buffer; run serially"]
    async fn large_responses_wire_only_requires_opt_in_declared_and_chunked() {
        const SIZE: usize = 211_004_198;
        const PLAIN: &[u8] = br#"{"model":"gpt-5.4","stream":false,"store":false,"input":"synthetic"}"#;
        let frame = zstd::bulk::compress(PLAIN, 1).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut provider = large_loopback_provider(listener.local_addr().unwrap().to_string());
        let (tx, rx) = std::sync::mpsc::channel();
        let app = axum::Router::new().fallback(move |req: axum::extract::Request| {
            tx.send(()).unwrap();
            async move {
                assert!(!req.headers().contains_key("content-encoding"));
                assert_eq!(axum::body::to_bytes(req.into_body(), 4096).await.unwrap(), &PLAIN[..]);
                Json(json!({"id":"resp_mock","object":"response","model":"gpt-5.4","status":"completed","output":[]}))
            }
        });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for enabled in [false, true] {
            let state = proxy_state();
            provider.meta = Some(serde_json::from_value(json!({
                "allowLargeCodexResponses": enabled, "acceptZstdCodexResponses": false
            })).unwrap());
            state.db.save_provider(&AppType::Codex, &provider).unwrap();
            state.db.set_current_provider(&AppType::Codex, &provider.id).unwrap();
            for declared in [false, true] {
                let req = wire_request(&frame, SIZE, declared);
                let res = handle_responses(State(state.clone()), req).await.into_response();
                assert_eq!(res.status(), if enabled { StatusCode::OK } else { StatusCode::PAYLOAD_TOO_LARGE });
                assert_eq!(rx.try_iter().count(), usize::from(enabled));
                drop(res);
                // The peer can respond after receiving Content-Length bytes
                // while the blocking worker is still consuming the skipped tail.
                let all = (2 * MAX_REQUEST_BODY_BYTES / INPUT_UNIT) as u32;
                let _released = tokio::time::timeout(
                    std::time::Duration::from_secs(5), BULK_INPUT.acquire_many(all),
                ).await.expect("wire buffer not released").unwrap();
            }
        }
        server.abort();
    }

    // Called by the ignored Node loopback test. Release each encoded segment as
    // the handler consumes it rather than retaining a second full wire body.
    pub(super) async fn fleet_extended_cases(
        state: &ProxyState, provider: &mut crate::provider::Provider, next: &mut impl FnMut() -> Value,
    ) {
        use sha2::{Digest, Sha256};
        const MIB: usize = 1024 * 1024;
        const DECODED: usize = 282_385_650;
        const WIRE: usize = 211_004_198;
        let start = std::str::from_utf8(PREFIX).unwrap().find(r#""input":["#).unwrap() + 8;
        let end = SUFFIX.iter().rposition(|&b| b == b']').unwrap() + 1;
        for (number, accept, exact) in [(4, false, true), (5, true, true), (6, true, false)] {
            provider.meta = Some(serde_json::from_value(json!({
                "allowLargeCodexResponses":true,"acceptZstdCodexResponses":accept
            })).unwrap());
            state.db.save_provider(&AppType::Codex, provider).unwrap();
            state.db.set_current_provider(&AppType::Codex, &provider.id).unwrap();
            let mut enc = zstd::stream::Encoder::new(Vec::new(), 1).unwrap();
            enc.window_log(23).unwrap();
            enc.write_all(PREFIX).unwrap();
            let mut input = Sha256::new();
            input.update(&PREFIX[start..]);
            let mut segments = Vec::new();
            let mut seed = 0x9134_865a_1234_5678u64;
            let mut block = vec![0; MIB];
            let output = DECODED - PREFIX.len() - SUFFIX.len();
            for offset in (0..output).step_by(MIB) {
                let buf = &mut block[..MIB.min(output - offset)];
                if exact && offset >= 265 * MIB {
                    break;
                } else {
                    for byte in buf.iter_mut() {
                        seed ^= seed << 13;
                        seed ^= seed >> 7;
                        seed ^= seed << 17;
                        *byte = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"[(seed >> 58) as usize];
                    }
                }
                input.update(&*buf);
                enc.write_all(buf).unwrap();
                segments.push(Bytes::from(std::mem::take(enc.get_mut())));
            }
            if exact {
                // Keep one standard 8 MiB-window frame: after flushing compressed
                // blocks, finish with RFC 8878 raw/RLE blocks of known wire cost.
                // Skippable padding would correctly disable raw passthrough.
                enc.flush().unwrap();
                segments.push(Bytes::from(std::mem::take(enc.get_mut())));
                let used: usize = segments.iter().map(Bytes::len).sum();
                let mut tail = Vec::new();
                block.fill(b'x');
                let block_of_x = &block;
                let raw = WIRE - used - 32 * (3 + 4) - 3 - SUFFIX.len();
                let repeated = output - 265 * MIB - raw;
                for (len, kind) in [(raw, 0), (repeated, 2)] {
                    for i in 0..32 {
                        let n = len / 32 + usize::from(i < len % 32);
                        assert!((1..=128 * 1024).contains(&n));
                        tail.extend_from_slice(&(((n as u32) << 3) | kind).to_le_bytes()[..3]);
                        tail.resize(tail.len() + if kind == 0 { n } else { 1 }, b'x');
                        input.update(&block_of_x[..n]);
                    }
                }
                tail.extend_from_slice(&(((SUFFIX.len() as u32) << 3) | 1).to_le_bytes()[..3]);
                tail.extend_from_slice(SUFFIX);
                segments.push(Bytes::from(tail));
            } else {
                enc.write_all(SUFFIX).unwrap();
                segments.push(Bytes::from(enc.finish().unwrap()));
            }
            input.update(&SUFFIX[..end]);
            let frame: usize = segments.iter().map(Bytes::len).sum();
            if exact { assert_eq!(frame, WIRE); }
            let size = frame;
            assert!(size > MAX_REQUEST_BODY_BYTES);
            let mut wire = Sha256::new();
            for segment in &segments { wire.update(segment); }
            let req = http::Request::post("/v1/responses")
                .header("content-encoding", "zstd").header("content-type", "application/json");
            let req = if number == 5 { req.header("transfer-encoding", "chunked") }
                else { req.header("content-length", size) };
            let req = req.body(axum::body::Body::from_stream(futures::stream::iter(
                segments.into_iter().map(Ok::<_, std::io::Error>),
            ))).unwrap();
            eprintln!("case {number}: accept={accept} frame={frame} wire={size} decoded={DECODED}");
            let res = handle_responses(State(state.clone()), req).await.into_response();
            assert_eq!(res.status(), StatusCode::OK);
            drop(res);
            let row = next();
            assert_eq!(row["request"], number);
            assert_eq!(row["calls"], 1);
            assert_eq!(row["encoding"], if accept { "zstd" } else { "identity" });
            assert_eq!(row["extended"], true);
            assert_eq!(row["extendedWire"], accept);
            assert_eq!(row["wireBytes"], if accept { size } else { DECODED });
            if accept { assert_eq!(row["wireSha256"], format!("{:x}", wire.finalize())); }
            assert_eq!(row["inputBytes"], DECODED - start - (SUFFIX.len() - end));
            assert_eq!(row["inputSha256"], format!("{:x}", input.finalize()));
            assert_eq!(row["spoolEmpty"], true);
            assert_eq!(BULK_INPUT.available_permits(), 2 * MAX_REQUEST_BODY_BYTES / INPUT_UNIT);
        }

        // A tiny decoded history must still use opt-in, full privacy processing
        // and a single delivery. Final receiver totals also count failed uploads.
        let frame = zstd::bulk::compress(br#"{"model":"gpt-5.4","stream":false,"store":false,"input":[{"role":"user","content":"before 192.0.2.2 after"}]}"#, 1).unwrap();
        for declared in [true, false] {
            for (enabled, size) in [(false, WIRE), (true, MAX_CANDIDATE_WIRE + 1)] {
                provider.meta = Some(serde_json::from_value(json!({
                    "allowLargeCodexResponses":enabled,"acceptZstdCodexResponses":false
                })).unwrap());
                state.db.save_provider(&AppType::Codex, provider).unwrap();
                let req = wire_request(&frame, size, declared);
                let res = handle_responses(State(state.clone()), req).await.into_response();
                assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
            }
        }
        let mut filter = state.db.get_privacy_filter_config().unwrap();
        filter.enabled = true;
        state.db.set_privacy_filter_config(&filter).unwrap();
        let req = wire_request(&frame, WIRE, false);
        let res = handle_responses(State(state.clone()), req).await.into_response();
        assert_eq!(res.status(), StatusCode::OK);
        let row = next();
        assert_eq!(row["request"], 7);
        assert_eq!(row["calls"], 1);
        assert_eq!(row["encoding"], "identity");
        // The privacy writer serializes the transformed object in key order.
        let expected = br#"[{"content":"before [IP] after","role":"user"}]"#;
        assert_eq!(row["inputSha256"], format!("{:x}", Sha256::digest(expected)));
        assert_eq!(row["spoolEmpty"], true);

        // The receiver rejects the next fully consumed upload. A retry would
        // change both the handler response and final receiver totals.
        let req = wire_request(&frame, WIRE, true);
        let res = handle_responses(State(state.clone()), req).await.into_response();
        assert!(res.status().is_client_error() || res.status().is_server_error());
        let row = next();
        assert_eq!(row["request"], 8);
        assert_eq!(row["status"], 401);
        assert_eq!(row["calls"], 1);
        assert_eq!(row["inputSha256"], format!("{:x}", Sha256::digest(expected)));
        assert_eq!(row["spoolEmpty"], true);
    }

    #[tokio::test]
    #[ignore = "isolated loopback only; three serial 91.8 MB requests including a 70 s stream"]
    #[serial_test::serial(large_responses)]
    async fn ordinary_codex_stream_lifetime_91847439() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        use std::time::{Duration, Instant};
        use tokio::time::sleep;
        const WIRE: usize = 68_394_687;
        const PLAIN: usize = 91_847_439;
        const HEAD: &[u8] = br#"{"input":[{"content":"lookup","role":"user"},{"arguments":"{}","call_id":"c1","name":"lookup","type":"function_call"},{"call_id":"c1","output":""#;
        const TAIL: &[u8] = br#"","type":"function_call_output"}],"model":"gpt-5.4","store":false,"stream":true}"#;
        // Single frame like exact_frame, but reuse one raw block throughout upload.
        fn upload() -> reqwest::Body {
            let mut enc = zstd::stream::Encoder::new(Vec::new(), 1).unwrap();
            enc.window_log(23).unwrap();
            enc.write_all(HEAD).unwrap();
            enc.flush().unwrap();
            let mut chunks = vec![Bytes::from(std::mem::take(enc.get_mut()))];
            let block = Bytes::from(vec![b'~'; 128 * 1024]);
            let raw = WIRE - chunks[0].len() - 1024 * 3 - 256 * 4 - 3 - TAIL.len();
            let rle = PLAIN - HEAD.len() - TAIL.len() - raw;
            for (len, count, kind) in [(raw, 1024, 0), (rle, 256, 2), (TAIL.len(), 1, 1)] {
                for i in 0..count {
                    let n = len / count + usize::from(i < len % count);
                    assert!((1..=block.len()).contains(&n));
                    chunks.push(Bytes::copy_from_slice(&(((n as u32) << 3) | kind).to_le_bytes()[..3]));
                    chunks.push(match kind {
                        1 => Bytes::from_static(TAIL), 2 => block.slice(..1), _ => block.slice(..n),
                    });
                }
            }
            assert_eq!(chunks.iter().map(Bytes::len).sum::<usize>(), WIRE);
            reqwest::Body::wrap_stream(futures::stream::iter(chunks.into_iter().map(Ok::<_, std::io::Error>)))
        }
        #[cfg(windows)]
        fn memory() {
            #[repr(C)]
            #[derive(Default)]
            struct Counters { size: u32, faults: u32, peak_ws: usize, ws: usize, rest: [usize; 6] }
            #[link(name = "kernel32")]
            unsafe extern "system" {
                fn GetCurrentProcess() -> *mut std::ffi::c_void;
                fn K32GetProcessMemoryInfo(p: *mut std::ffi::c_void, c: *mut Counters, size: u32) -> i32;
                fn GlobalMemoryStatusEx(status: *mut u64) -> i32;
            }
            let mut c = Counters::default();
            let mut status = [0u64; 8]; // MEMORYSTATUSEX: length/load, physical total/free, commit total/free, ...
            status[0] = 64;
            unsafe {
                assert_ne!(GlobalMemoryStatusEx(status.as_mut_ptr()), 0);
                assert_ne!(K32GetProcessMemoryInfo(GetCurrentProcess(), &mut c, std::mem::size_of::<Counters>() as u32), 0);
            }
            eprintln!("ws={} process_peak_ws={} physical_free={} commit_free={}", c.ws, c.peak_ws, status[2], status[4]);
            assert!(status[2] > 2 << 30 && status[4] > 3 << 30, "insufficient headroom");
        }
        #[cfg(not(windows))]
        fn memory() {}
        let state = proxy_state();
        let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let provider = large_loopback_provider(upstream.local_addr().unwrap().to_string());
        state.db.save_provider(&AppType::Codex, &provider).unwrap();
        state.db.set_current_provider(&AppType::Codex, &provider.id).unwrap();
        assert!(!state.db.get_privacy_filter_config().unwrap().enabled);
        assert!(PLAIN < MAX_REQUEST_BODY_BYTES);
        struct Lifetime {
            tx: tokio::sync::mpsc::UnboundedSender<(usize, &'static str, Instant)>,
            index: usize,
            end: &'static str,
        }
        impl Drop for Lifetime {
            fn drop(&mut self) {
                let _ = self.tx.send((self.index, self.end, Instant::now()));
            }
        }
        let (tx, mut endings) = tokio::sync::mpsc::unbounded_channel();
        let counts = Arc::new((AtomicUsize::new(0), AtomicUsize::new(0)));
        let received = counts.clone();
        let mock = axum::Router::new().fallback(move |req: axum::extract::Request| {
            let counts = received.clone();
            let tx = tx.clone();
            async move {
                let index = counts.0.fetch_add(1, SeqCst);
                assert!(!req.headers().contains_key("content-encoding"));
                let mut stream = req.into_body().into_data_stream();
                let mut total = 0;
                let mut small = Vec::new();
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk.unwrap();
                    total += chunk.len();
                    if !chunk.iter().all(|&b| b == b'~') {
                        small.extend(chunk.iter().copied().filter(|&b| b != b'~'));
                        assert!(small.len() < 4096);
                    }
                }
                let seen: Value = serde_json::from_slice(&small).unwrap();
                if index % 2 == 0 {
                    assert_eq!(total, PLAIN);
                    assert!(seen == serde_json::from_slice::<Value>(&[HEAD, TAIL].concat()).unwrap());
                } else { assert_eq!(seen["input"], "again"); }
                counts.1.fetch_add(1, SeqCst);
                eprintln!("upstream index={index} full_bytes={total}");
                let body = axum::body::Body::from_stream(async_stream::stream! {
                    let mut life = Lifetime { tx, index, end: "dropped" };
                    yield Ok::<_, std::io::Error>(Bytes::from_static(b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_mock\",\"status\":\"in_progress\"}}\n\n"));
                    let beats = match index { 2 => 90, 4 => 3, _ => 0 };
                    for _ in 0..beats {
                        sleep(Duration::from_secs(1)).await;
                        yield Ok(Bytes::from_static(b": pending\n\n"));
                    }
                    if index == 4 {
                        life.end = "aborted";
                        yield Err(std::io::Error::new(std::io::ErrorKind::ConnectionAborted, "synthetic disconnect"));
                    } else {
                        life.end = "completed";
                        let done = json!({"type":"response.completed","response":{"id":format!("resp_{index}"),"object":"response","model":"gpt-5.4","status":"completed","output":[],"usage":{"input_tokens":123,"output_tokens":7,"total_tokens":130}}});
                        yield Ok(Bytes::from(format!("data: {done}\n\n")));
                    }
                });
                ([("content-type", "text/event-stream")], body)
            }
        });
        eprintln!("mock={}", upstream.local_addr().unwrap());
        let peer = tokio::spawn(async move { axum::serve(upstream, mock).await.unwrap() });
        let proxy = crate::proxy::server::ProxyServer::new(crate::proxy::types::ProxyConfig {
            listen_address: "127.0.0.1".into(), listen_port: 0, ..Default::default()
        }, state.db.clone(), None);
        let port = proxy.start().await.unwrap().port;
        assert_ne!(port, 0);
        let url = format!("http://127.0.0.1:{port}/v1/responses");
        let client = reqwest::Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(0).timeout(Duration::from_secs(150)).build().unwrap();
        let usage = || state.db.conn.lock().unwrap().query_row(
            "SELECT count(*), coalesce(sum(input_tokens),0), coalesce(sum(output_tokens),0) FROM proxy_request_logs",
            [], |r| Ok((r.get::<_,u32>(0)?, r.get::<_,u32>(1)?, r.get::<_,u32>(2)?))).unwrap();
        eprintln!("pid={} proxy={url} wire={WIRE} decoded={PLAIN}", std::process::id());
        for (i, case) in ["complete", "small", "cancel", "small", "truncate", "small"].into_iter().enumerate() {
            memory();
            let start = Instant::now();
            let before = usage();
            let request = client.post(&url).header("content-type", "application/json");
            let request = if case == "small" {
                request.json(&json!({"model":"gpt-5.4","stream":true,"store":false,"input":"again"}))
            } else { request.header("content-encoding", "zstd").header("content-length", WIRE).body(upload()) };
            let mut response = request.send().await.unwrap();
            let status = response.status();
            let mut data = response.chunk().await.unwrap().expect("no first chunk").to_vec();
            let first = Instant::now();
            eprintln!("{case} status={status} first={:?} bytes={} active={}", first-start, data.len(), proxy.get_status().await.active_connections);
            let deadline = first + Duration::from_secs(if case == "cancel" { 70 } else { 12 });
            let outcome = loop {
                assert!(data.len() < 65536);
                match tokio::time::timeout_at(deadline.into(), response.chunk()).await {
                    Ok(Ok(Some(chunk))) => data.extend_from_slice(&chunk),
                    Ok(Ok(None)) => break "eof",
                    Ok(Err(e)) => {
                        eprintln!("client error={e:?} connect={} timeout={} body={}", e.is_connect(), e.is_timeout(), e.is_body());
                        assert!(!e.is_timeout());
                        break "error";
                    }
                    Err(_) if case == "cancel" => {
                        assert!(endings.is_empty());
                        eprintln!("cancel active={}", proxy.get_status().await.active_connections);
                        break "cancel";
                    }
                    Err(_) => panic!("{case} stalled"),
                }
            };
            let closed = Instant::now();
            drop(response);
            let elapsed = first.elapsed();
            let text = String::from_utf8_lossy(&data);
            let completed = text.contains("response.completed");
            let ending = tokio::time::timeout(Duration::from_secs(6), endings.recv()).await;
            for _ in 0..100 {
                sleep(Duration::from_millis(20)).await;
                if proxy.get_status().await.active_connections == 0 && usage() != before { break; }
            }
            let live = proxy.get_status().await;
            let active = live.active_connections;
            let hits = (counts.0.load(SeqCst), counts.1.load(SeqCst));
            eprintln!("pid={} running={} {case} status={status} client={outcome} completed={completed} stream={elapsed:?} attempts/full={hits:?} active={active} usage={before:?}->{:?} mock={ending:?} beats={}", std::process::id(), live.running, usage(), text.matches(": pending").count());
            assert!(live.running && live.port == port);
            let (index, end, at) = ending.expect("mock stream still held").unwrap();
            assert_eq!(index, i);
            memory();
            assert_eq!(hits, (i+1, i+1));
            assert_eq!(active, 0);
            assert_eq!(status, StatusCode::OK);
            assert!(text.contains("response.created"));
            assert_eq!(completed, matches!(case, "complete" | "small"));
            match case {
                "cancel" => {
                    assert_eq!((outcome, end), ("cancel", "dropped"));
                    assert!(at >= closed && closed >= deadline);
                    eprintln!("upstream drop after cancel={:?}", at - closed);
                }
                "truncate" => {
                    assert_eq!(end, "aborted");
                    assert!(matches!(outcome, "eof" | "error"));
                }
                _ => {
                    assert_eq!((outcome, end), ("eof", "completed"));
                    assert!(text.contains(&format!("resp_{i}")));
                }
            }
        }
        proxy.stop().await.unwrap();
        peer.abort();
    }

    #[cfg(windows)]
    mod isolated_overlap {
        use super::*;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
        use std::time::{Duration, Instant};

        const WIRE: usize = 68_394_687;
        const PLAIN: usize = 91_847_439;
        const HEAD: &[u8] = br#"{"input":[{"content":"lookup","role":"user"},{"arguments":"{}","call_id":"c1","name":"lookup","type":"function_call"},{"call_id":"c1","output":""#;
        const TAIL: &[u8] = br#"","type":"function_call_output"}],"model":"gpt-5.4","store":false,"stream":true}"#;

        // Same block layout as ordinary_codex_stream_lifetime_91847439.
        fn upload() -> reqwest::Body {
            let mut enc = zstd::stream::Encoder::new(Vec::new(), 1).unwrap();
            enc.window_log(23).unwrap();
            enc.write_all(HEAD).unwrap();
            enc.flush().unwrap();
            let mut chunks = vec![Bytes::from(std::mem::take(enc.get_mut()))];
            let block = Bytes::from(vec![b'~'; 128 * 1024]);
            let raw = WIRE - chunks[0].len() - 1024 * 3 - 256 * 4 - 3 - TAIL.len();
            let rle = PLAIN - HEAD.len() - TAIL.len() - raw;
            for (len, count, kind) in [(raw, 1024, 0), (rle, 256, 2), (TAIL.len(), 1, 1)] {
                for i in 0..count {
                    let n = len / count + usize::from(i < len % count);
                    chunks.push(Bytes::copy_from_slice(&(((n as u32) << 3) | kind).to_le_bytes()[..3]));
                    chunks.push(match kind {
                        1 => Bytes::from_static(TAIL), 2 => block.slice(..1), _ => block.slice(..n),
                    });
                }
            }
            assert_eq!(chunks.iter().map(Bytes::len).sum::<usize>(), WIRE);
            reqwest::Body::wrap_stream(futures::stream::iter(chunks.into_iter().map(Ok::<_, std::io::Error>)))
        }

        #[repr(C)]
        #[derive(Default)]
        struct Memory {
            size: u32, faults: u32, peak_ws: usize, ws: usize, quotas: [usize; 4],
            private: usize, peak_private: usize,
        }
        fn memory() -> Memory {
            use windows_sys::Win32::System::Threading::GetCurrentProcess;
            #[link(name = "psapi")]
            unsafe extern "system" {
                fn GetProcessMemoryInfo(p: *mut std::ffi::c_void, c: *mut Memory, size: u32) -> i32;
            }
            let mut c = Memory::default();
            unsafe {
                assert_ne!(GetProcessMemoryInfo(GetCurrentProcess(), &mut c, std::mem::size_of::<Memory>() as u32), 0);
            }
            c
        }
        fn mark(label: &str) {
            static CLOCK: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
            let t = CLOCK.get_or_init(Instant::now).elapsed();
            let m = memory();
            eprintln!("t={t:?} {label} private={} ws={} lifetime_peak_private={} lifetime_peak_ws={}", m.private, m.ws, m.peak_private, m.peak_ws);
        }
        fn sample(label: &'static str) -> impl FnOnce() {
            let (tx, rx) = std::sync::mpsc::channel::<()>();
            mark(label);
            let worker = std::thread::spawn(move || {
                let start = Instant::now();
                let (mut p, mut w, mut n) = (0, 0, 0);
                loop {
                    let m = memory();
                    p = p.max(m.private);
                    w = w.max(m.ws);
                    n += 1;
                    if !matches!(rx.recv_timeout(Duration::from_millis(2)), Err(std::sync::mpsc::RecvTimeoutError::Timeout)) { break; }
                }
                eprintln!("{label} elapsed={:?} samples={n} max_private={p} max_ws={w}", start.elapsed());
            });
            move || {
                tx.send(()).unwrap();
                worker.join().unwrap();
                mark("stage_end");
            }
        }

        fn fixture() -> (tempfile::TempDir, std::path::PathBuf) {
            let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp");
            let dir = tempfile::tempdir_in(root).unwrap();
            let file = dir.path().join("rollout-2026-01-02T00-00-00-11111111-2222-4333-8444-555555555555.jsonl");
            let mut out = std::fs::File::create_new(&file).unwrap();
            out.write_all(br#"{"timestamp":"2026-01-02T00:00:00Z","type":"session_meta","payload":{"id":"11111111-2222-4333-8444-555555555555"}}
{"timestamp":"2026-01-02T00:00:01Z","type":"turn_context","payload":{"model":"gpt-5.4"}}
{"timestamp":"2026-01-02T00:00:02Z","type":"response_item","payload":{"type":"function_call_output","call_id":"c1","output":""#).unwrap();
            let chunk = vec![b'x'; 65536];
            for _ in 0..1024 { out.write_all(&chunk).unwrap(); }
            out.write_all(br#""}}
{"timestamp":"2026-01-02T00:00:03Z","type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":100,"cached_input_tokens":0,"output_tokens":9,"reasoning_output_tokens":0,"total_tokens":109},"last_token_usage":{"input_tokens":100,"cached_input_tokens":0,"output_tokens":9,"reasoning_output_tokens":0,"total_tokens":109}}}}
"#).unwrap();
            (dir, file)
        }

        #[test]
        #[ignore = "isolated Windows memory diagnostic; run in separate process"]
        fn cursor_reuse() {
            use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessIoCounters, IO_COUNTERS};
            let reads = || unsafe {
                let mut io = IO_COUNTERS::default();
                assert_ne!(GetProcessIoCounters(GetCurrentProcess(), &mut io), 0);
                io.ReadTransferCount
            };
            eprintln!("pid={}", std::process::id());
            let state = proxy_state();
            let (_dir, file) = fixture();
            let sync = |label, expected| {
                let end = sample(label);
                let before = reads();
                crate::services::session_usage_codex::diagnostic_sync_rollout(&state.db, &file, expected);
                let read_bytes = reads() - before;
                eprintln!("{label} process_read_bytes={read_bytes}");
                end();
                if label != "initial" {
                    assert!(read_bytes < 1024 * 1024, "{label} reread history: {read_bytes}");
                }
                assert!(memory().peak_private < 128 * 1024 * 1024, "oversized line allocated in full");
            };
            sync("initial", (1, 4, 1));
            sync("unchanged", (0, 4, 1));
            let usage = |input, output| json!({"input_tokens":input,"cached_input_tokens":0,"output_tokens":output,"reasoning_output_tokens":0,"total_tokens":input+output});
            let record = json!({"timestamp":"2026-01-02T00:00:04Z","type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":usage(120,12),"last_token_usage":usage(20,3)}}});
            writeln!(std::fs::OpenOptions::new().append(true).open(&file).unwrap(), "{record}").unwrap();
            sync("append", (1, 5, 2));
        }

        async fn run(with_proxy: bool, with_sync: bool) {
            run_at(with_proxy, with_sync, false).await;
        }

        #[tokio::test]
        #[ignore = "isolated Windows memory diagnostic; artificial upstream read gate"]
        async fn pre_first_sync() { run_at(true, true, true).await; }

        async fn run_at(with_proxy: bool, with_sync: bool, early: bool) {
            eprintln!("pid={} proxy={with_proxy} sync={with_sync}", std::process::id());
            let state = proxy_state();
            let (_dir, file) = fixture();
            let db = state.db.clone();
            let scan = move || {
                let end = sample("scan");
                crate::services::session_usage_codex::diagnostic_sync_rollout(&db, &file, (1, 4, 1));
                end();
            };
            mark("ready");
            if !with_proxy {
                tokio::task::spawn_blocking(scan).await.unwrap();
                mark("end");
                return;
            }
            let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let provider = large_loopback_provider(upstream.local_addr().unwrap().to_string());
            state.db.save_provider(&AppType::Codex, &provider).unwrap();
            state.db.set_current_provider(&AppType::Codex, &provider.id).unwrap();
            assert!(!state.db.get_privacy_filter_config().unwrap().enabled);
            let release = Arc::new(AtomicBool::new(false));
            let gate = release.clone();
            let hits = Arc::new(AtomicUsize::new(0));
            let seen = hits.clone();
            let early_scan = scan.clone();
            let scanned = Arc::new(AtomicBool::new(false));
            let done = scanned.clone();
            let baseline = memory().private;
            let mock = axum::Router::new().fallback(move |req: axum::extract::Request| {
                let early_scan = early_scan.clone();
                let done = done.clone();
                let gate = gate.clone();
                let index = seen.fetch_add(1, SeqCst);
                async move {
                    assert!(!req.headers().contains_key("content-encoding"));
                    let mut stream = req.into_body().into_data_stream();
                    let mut total = 0;
                    let mut small = Vec::new();
                    while let Some(chunk) = stream.next().await {
                        let chunk = chunk.unwrap();
                        if early && index == 0 && total == 0 && !chunk.is_empty() {
                            // Artificial backpressure: leave the plaintext upload in flight for one scan.
                            assert!(chunk.len() < PLAIN);
                            eprintln!("first_plain_bytes={} baseline={baseline}", chunk.len());
                            mark("read_gate_closed");
                            assert!(memory().private > baseline + PLAIN);
                            tokio::task::spawn_blocking(early_scan.clone()).await.unwrap();
                            assert!(memory().private > baseline + PLAIN);
                            done.store(true, SeqCst);
                            mark("read_gate_open");
                        }
                        total += chunk.len();
                        small.extend(chunk.iter().copied().filter(|&b| b != b'~'));
                        assert!(small.len() < 4096);
                    }
                    let body: Value = serde_json::from_slice(&small).unwrap();
                    if index == 0 {
                        assert_eq!(total, PLAIN);
                        assert_eq!(body, serde_json::from_slice::<Value>(&[HEAD, TAIL].concat()).unwrap());
                    } else { assert_eq!(body["input"], "again"); }
                    eprintln!("request={index} upstream_bytes={total}");
                    let body = axum::body::Body::from_stream(async_stream::stream! {
                        yield Ok::<_, std::io::Error>(Bytes::from_static(b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_mock\",\"status\":\"in_progress\"}}\n\n"));
                        while !gate.load(SeqCst) {
                            tokio::time::sleep(Duration::from_millis(15)).await;
                            yield Ok(Bytes::from_static(b": pending\n\n"));
                        }
                        let done = json!({"type":"response.completed","response":{"id":format!("resp_{index}"),"object":"response","model":"gpt-5.4","status":"completed","output":[],"usage":{"input_tokens":123,"output_tokens":7,"total_tokens":130}}});
                        yield Ok(Bytes::from(format!("data: {done}\n\n")));
                    });
                    ([("content-type", "text/event-stream")], body)
                }
            });
            let peer = tokio::spawn(async move { axum::serve(upstream, mock).await.unwrap() });
            let proxy = crate::proxy::server::ProxyServer::new(crate::proxy::types::ProxyConfig {
                listen_address: "127.0.0.1".into(), listen_port: 0, ..Default::default()
            }, state.db.clone(), None);
            let port = proxy.start().await.unwrap().port;
            assert_ne!(port, 0);
            let url = format!("http://127.0.0.1:{port}/v1/responses");
            let client = reqwest::Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none())
                .pool_max_idle_per_host(0).timeout(Duration::from_secs(120)).build().unwrap();
            let end = sample("upload_to_first");
            let mut response = client.post(&url).header("content-type", "application/json")
                .header("content-encoding", "zstd").header("content-length", WIRE).body(upload()).send().await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let mut data = response.chunk().await.unwrap().unwrap().to_vec();
            assert!(String::from_utf8_lossy(&data).contains("response.created"));
            assert_eq!(scanned.load(SeqCst), early);
            mark("first_created");
            end();
            assert_eq!(proxy.get_status().await.active_connections, 1);
            let mut work = tokio::task::spawn_blocking(move || {
                if with_sync && !early { scan(); } else {
                    let end = sample("idle_sse");
                    std::thread::sleep(Duration::from_millis(500));
                    end();
                }
            });
            loop {
                tokio::select! {
                    result = &mut work => { result.unwrap(); break; }
                    chunk = response.chunk() => data.extend_from_slice(&chunk.unwrap().unwrap()),
                }
            }
            let beats = String::from_utf8_lossy(&data).matches(": pending").count();
            let active = proxy.get_status().await.active_connections;
            eprintln!("before_release active={active} received_beats={beats}");
            assert!(beats > 0 && active == 1);
            release.store(true, SeqCst);
            while let Some(chunk) = response.chunk().await.unwrap() { data.extend_from_slice(&chunk); }
            let text = String::from_utf8(data).unwrap();
            assert!(text.contains("response.completed") && text.contains("resp_0"));
            mark("large_eof");
            let small = client.post(&url).json(&json!({"model":"gpt-5.4","stream":true,"store":false,"input":"again"})).send().await.unwrap();
            assert_eq!(small.status(), StatusCode::OK);
            let text = small.text().await.unwrap();
            assert!(text.contains("response.completed") && text.contains("resp_1"));
            for _ in 0..100 {
                if proxy.get_status().await.active_connections == 0 { break; }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(proxy.get_status().await.active_connections, 0);
            assert_eq!(hits.load(SeqCst), 2);
            eprintln!("large_and_small=200/completed/eof hits=2 active=0");
            proxy.stop().await.unwrap();
            peer.abort();
            mark("end");
        }

        #[tokio::test]
        #[ignore = "isolated Windows memory diagnostic; run in separate process"]
        async fn proxy_only() { run(true, false).await; }
        #[tokio::test]
        #[ignore = "isolated Windows memory diagnostic; run in separate process"]
        async fn sync_only() { run(false, true).await; }
        #[tokio::test]
        #[ignore = "isolated Windows memory diagnostic; run in separate process"]
        async fn sse_sync() { run(true, true).await; }
    }

    #[tokio::test]
    #[ignore = "isolated loopback only; stop listener vs drop child runtime"]
    #[serial_test::serial(large_responses)]
    async fn ordinary_codex_stream_lifetime_shutdown_control() {
        use std::time::Duration;
        use tokio::sync::oneshot;
        use tokio::time::{sleep, timeout};
        const WAIT: Duration = Duration::from_secs(12);
        for stop in [true, false] {
            let case = if stop { "stop" } else { "runtime-drop" };
            let state = proxy_state();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let provider = large_loopback_provider(listener.local_addr().unwrap().to_string());
            state.db.save_provider(&AppType::Codex, &provider).unwrap();
            state.db.set_current_provider(&AppType::Codex, &provider.id).unwrap();
            let usage = || state.db.conn.lock().unwrap().query_row(
                "SELECT count(*), coalesce(sum(input_tokens),0), coalesce(sum(output_tokens),0) FROM proxy_request_logs",
                [], |r| Ok((r.get::<_,u32>(0)?, r.get::<_,u32>(1)?, r.get::<_,u32>(2)?))).unwrap();
            let (release, gate) = oneshot::channel::<()>();
            // Join the actual HTTP connection, not just the accept loop. Keep the
            // completion gated until the control action and fresh dial finish.
            let mock = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let gate = std::sync::Mutex::new(Some(gate));
                let svc = hyper::service::service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                    let gate = gate.lock().unwrap().take().unwrap();
                    async move {
                        let raw = http_body_util::BodyExt::collect(req.into_body()).await.unwrap().to_bytes();
                        assert_eq!(serde_json::from_slice::<Value>(&raw).unwrap()["input"], "control");
                        let body = axum::body::Body::from_stream(async_stream::stream! {
                            yield Ok::<_, std::io::Error>(Bytes::from_static(b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_control\",\"status\":\"in_progress\"}}\n\n"));
                            gate.await.unwrap();
                            let done = json!({"type":"response.completed","response":{"id":"resp_control","object":"response","model":"gpt-5.4","status":"completed","output":[],"usage":{"input_tokens":123,"output_tokens":7,"total_tokens":130}}});
                            yield Ok(Bytes::from(format!("data: {done}\n\n")));
                        });
                        Ok::<_, std::convert::Infallible>(hyper::Response::builder()
                            .header("content-type", "text/event-stream").header("connection", "close")
                            .body(body).unwrap())
                    }
                });
                hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(socket), svc).await
            });
            let proxy = Arc::new(crate::proxy::server::ProxyServer::new(crate::proxy::types::ProxyConfig {
                listen_address: "127.0.0.1".into(), listen_port: 0, ..Default::default()
            }, state.db.clone(), None));
            let child = proxy.clone();
            let (ready, port) = oneshot::channel();
            let (exit, quit) = oneshot::channel();
            let worker = std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
                rt.block_on(async move {
                    ready.send(child.start().await.unwrap().port).unwrap();
                    timeout(Duration::from_secs(60), quit).await.expect("child deadline").unwrap();
                });
                drop(rt);
            });
            let port = timeout(WAIT, port).await.unwrap().unwrap();
            assert_ne!(port, 0);
            let client = reqwest::Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(55)).build().unwrap();
            let mut response = timeout(WAIT, client.post(format!("http://127.0.0.1:{port}/v1/responses"))
                .json(&json!({"model":"gpt-5.4","stream":true,"store":false,"input":"control"})).send())
                .await.unwrap().unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let first = timeout(WAIT, response.chunk()).await.unwrap().unwrap().unwrap();
            assert!(String::from_utf8_lossy(&first).contains("response.created"));
            assert_eq!(usage(), (0, 0, 0));
            assert!(!release.is_closed());
            let shutdown = async move {
                exit.send(()).unwrap();
                timeout(WAIT, tokio::task::spawn_blocking(move || worker.join().unwrap())).await.unwrap().unwrap();
            };
            tokio::pin!(shutdown);
            if stop {
                timeout(WAIT, proxy.stop()).await.unwrap().unwrap();
            } else {
                shutdown.as_mut().await;
            }
            let dial = timeout(WAIT, tokio::net::TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port)))
                .await.expect("fresh dial timed out").unwrap_err();
            eprintln!("{case} port={port} first={} fresh={dial:?} usage={:?}", first.len(), usage());
            assert_eq!(dial.kind(), std::io::ErrorKind::ConnectionRefused);
            if stop {
                release.send(()).expect("upstream dropped before completion");
            } else {
                timeout(WAIT, async { let mut release = release; release.closed().await }).await
                    .expect("mock did not see disconnect while gated");
            }
            let upstream = timeout(WAIT, mock).await.expect("mock connection stalled").unwrap();
            let (tail, error) = timeout(WAIT, async {
                let mut tail = Vec::new();
                loop {
                    match response.chunk().await {
                        Ok(Some(chunk)) => tail.extend_from_slice(&chunk),
                        Ok(None) => break (tail, None),
                        Err(e) => { assert!(!e.is_timeout()); break (tail, Some(e)); }
                    }
                }
            }).await.expect("downstream stalled");
            let completed = String::from_utf8_lossy(&tail).contains("response.completed");
            if stop {
                timeout(WAIT, async { while usage().0 == 0 { sleep(Duration::from_millis(20)).await; } })
                    .await.expect("missing completion usage");
                shutdown.await;
            }
            eprintln!("{case} mock={upstream:?} released={stop} tail={} completed={completed} error={error:?} usage={:?}", tail.len(), usage());
            assert_eq!(completed, stop);
            if stop {
                upstream.unwrap();
                assert!(error.is_none());
                assert_eq!(usage(), (1, 123, 7));
            } else {
                assert!(tail.is_empty());
                assert_eq!(usage(), (0, 0, 0));
            }
        }
    }

    async fn compare(request: Value, privacy: bool) -> Value {
        compare_with_plain(request, privacy, None).await
    }

    async fn compare_with_plain(request: Value, privacy: bool, expected_plain: Option<&Value>) -> Value {
        compare_cases(request, privacy, expected_plain, Coverage::Processing).await
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Coverage {
        Processing,
        NativeContract,
    }

    async fn compare_cases(
        request: Value,
        privacy: bool,
        expected_plain: Option<&Value>,
        coverage: Coverage,
    ) -> Value {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut provider = large_loopback_provider(listener.local_addr().unwrap().to_string());
        provider.meta = Some(serde_json::from_value(json!({
            "allowLargeCodexResponses": true, "acceptZstdCodexResponses": false
        })).unwrap());
        let state = proxy_state();
        state.db.save_provider(&AppType::Codex, &provider).unwrap();
        state.db.set_current_provider(&AppType::Codex, &provider.id).unwrap();
        let mut filter = state.db.get_privacy_filter_config().unwrap();
        if coverage == Coverage::NativeContract {
            filter.custom_rules = audit_config(true).custom_rules;
        }
        filter.enabled = privacy;
        filter.filter_tool_results = privacy;
        state.db.set_privacy_filter_config(&filter).unwrap();

        // The ordinary opaque-state rectifier intentionally retries compaction history
        // on 400/422. Accept the checked histories; keep the original 400 cases intact.
        let expected_status = if expected_plain.is_some() {
            StatusCode::OK
        } else {
            StatusCode::BAD_REQUEST
        };
        let (tx, rx) = std::sync::mpsc::channel();
        let hits = Arc::new(AtomicUsize::new(0));
        let received = hits.clone();
        let app = axum::Router::new().fallback(move |req: axum::extract::Request| {
            received.fetch_add(1, Ordering::SeqCst); // Count even if decoding the upload fails.
            let tx = tx.clone();
            async move {
                assert!(!req.headers().contains_key("content-encoding"));
                let processing = coverage == Coverage::Processing
                    && crate::proxy::large_responses::occupy_processing_slot().is_none();
                let mut stream = req.into_body().into_data_stream();
                let mut small = Vec::new();
                let mut total = 0;
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk.unwrap();
                    total += chunk.len();
                    small.extend(chunk.iter().copied().filter(|&b| b != b'~'));
                    assert!(small.len() < 64 * 1024);
                }
                let seen: Value = serde_json::from_slice(&small).unwrap();
                tx.send((seen, total - small.len(), processing)).unwrap();
                let reply = if expected_status.is_success() {
                    json!({"id":"resp_mock", "object":"response", "model":"gpt-5.4",
                           "status":"completed", "output":[]})
                } else {
                    json!({"error":{"message":"synthetic rejection"}})
                };
                (expected_status, Json(reply))
            }
        });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let raw = Bytes::from(serde_json::to_vec(&request).unwrap());
        let mut baseline = None;
        for case in ["plain", "whitespace", "projected"] {
            if (privacy || coverage == Coverage::NativeContract) && case == "projected" {
                continue;
            }
            let mut req = http::Request::post("/v1/responses").header("content-type", "application/json");
            let bytes = if case == "plain" {
                raw.clone()
            } else {
                req = req.header("content-encoding", "zstd");
                padded(&raw, case == "projected")
            };
            let req = req.header("content-length", bytes.len())
                .body(axum::body::Body::from(bytes)).unwrap();
            let response = handle_responses(State(state.clone()), req).await.into_response();
            let count = hits.swap(0, Ordering::SeqCst);
            let status = response.status();
            if status == StatusCode::BAD_REQUEST && count == 0 {
                let (_, error) = json_of(response).await;
                let message = error["error"]["message"].as_str().unwrap_or_default();
                let reason = [
                    "Large Responses: unsupported input item or content",
                    "Large Responses: invalid reasoning settings",
                    "Large Responses: invalid service tier",
                ].into_iter().find(|s| message.contains(*s)).unwrap_or("other rejection");
                panic!("{case}: HTTP 400, upstream={count} (expected 1): {reason}");
            }
            assert_eq!(status, expected_status, "{case}: upstream={count}");
            assert_eq!(count, 1, "{case}: expected one upstream request");
            let (seen, padding, processing) = rx.try_recv().expect("missing loopback receipt");
            assert_eq!(rx.try_iter().count(), 0, "{case}: duplicate loopback receipt");
            assert_eq!(padding, if case == "projected" { MAX_REQUEST_BODY_BYTES } else { 0 });
            if coverage == Coverage::Processing {
                assert_eq!(processing, case != "plain", "{case}: expected full processing for edits");
            }
            // Check the plain receipt before attempting the large request, even on a red baseline.
            if let Some(expected) = baseline.as_ref().or(expected_plain) {
                assert!(&seen == expected, "{case}: unexpected upstream JSON");
            }
            baseline.get_or_insert(seen);
            eprintln!("{case}: HTTP {status}, upstream={count}, receipt verified");
        }
        server.abort();
        baseline.unwrap()
    }

    async fn native_contract(request: Value, privacy: bool, expected: Value) {
        // Prove the option alone forces fallback, independently of the padding
        // used by the handler comparison to cross the decoded size boundary.
        assert!(crate::proxy::large_responses::project(&request).is_none());
        compare_cases(request, privacy, Some(&expected), Coverage::NativeContract).await;
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_future_option_and_long_result_follow_native_privacy() {
        let mut request = json!({"model":"gpt-5.4","stream":false,"store":false,"input":[
            {"type":"function_call","name":"lookup","call_id":"a","arguments":"{}"},
            {"type":"function_call_output","call_id":"a","output":"x".repeat(32768) + " priority"}
        ]});
        let projection = crate::proxy::large_responses::project(&request).unwrap();
        assert_ne!(projection["input"][1]["output"], request["input"][1]["output"]);
        request["future_option"] = json!({"notes":["priority"]});
        native_contract(request.clone(), false, request.clone()).await;
        let mut expected = request.clone();
        expected["future_option"]["notes"][0] = json!("MASK");
        expected["input"][1]["output"] = json!("x".repeat(32768) + " MASK");
        native_contract(request, true, expected).await;
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_actual_edit_upgrade() {
        let expected = json!({"model":"gpt-5.4","store":false,"stream":false,"input":"result-a","tools":[]});
        let mut request = expected.clone();
        request["tool_choice"] = json!("auto");
        request["parallel_tool_calls"] = json!(true);
        assert!(crate::proxy::large_responses::project(&request).is_some());
        assert_eq!(compare(request, false).await, expected);
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_guarded_upgrade() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut provider = large_loopback_provider(listener.local_addr().unwrap().to_string());
        provider.meta = Some(serde_json::from_value(json!({"allowLargeCodexResponses":true})).unwrap());
        let state = proxy_state();
        state.db.save_provider(&AppType::Codex, &provider).unwrap();
        state.db.set_current_provider(&AppType::Codex, &provider.id).unwrap();
        assert!(!state.db.get_privacy_filter_config().unwrap().enabled);
        let (tx, rx) = std::sync::mpsc::channel();
        let app = axum::Router::new().fallback(move || {
            tx.send(()).unwrap();
            async { StatusCode::BAD_GATEWAY }
        });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for control in [json!({"store":true}), json!({"store":null}), json!({"background":true}),
                        json!({"metadata":{"k":"v"}}), json!({"context_management":[{"type":"compaction"}]}),
                        json!({"headers":{}}), json!({"conversation":"conv_test"}),
                        json!({"tools":[],"tool_choice":"auto"})] {
            let busy = control.get("tools").is_some();
            let mut body = json!({"model":"gpt-5.4","store":false,"input":"result-a"});
            body.as_object_mut().unwrap().extend(control.as_object().unwrap().clone());
            let _slot = busy.then(|| crate::proxy::large_responses::occupy_processing_slot().unwrap());
            let bytes = padded(&serde_json::to_vec(&body).unwrap(), true);
            let req = http::Request::post("/v1/responses").header("content-type", "application/json")
                .header("content-encoding","zstd").header("content-length",bytes.len())
                .body(axum::body::Body::from(bytes)).unwrap();
            let response = handle_responses(State(state.clone()), req).await.into_response();
            assert_eq!(rx.try_iter().count(), 0);
            assert_eq!(response.status(), if busy { StatusCode::SERVICE_UNAVAILABLE } else { StatusCode::BAD_REQUEST });
        }
        server.abort();
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_disabled_controls() {
        for control in [json!({"background":false}), json!({"metadata":{}}),
                        json!({"context_management":[]}),
                        json!({"background":null,"metadata":null,"context_management":null,
                               "previous_response_id":null,"conversation":null,"prompt":null})] {
            let mut request = json!({"model":"gpt-5.4","store":false,"input":"hello"});
            request.as_object_mut().unwrap().extend(control.as_object().unwrap().clone());
            native_contract(request.clone(), false, request).await;
        }
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_contract_null_reasoning() {
        let request = json!({
            "model":"gpt-5.4", "stream":false, "store":false, "reasoning":null,
            "input":[{"role":"user","content":"high 192.0.2.7"}]
        });
        let mut expected = request.clone();
        expected["input"][0]["content"] = json!("MASK [IP]");
        native_contract(request, true, expected).await;
    }

    fn extended_reasoning(effort: &str, text: &str) -> Value {
        json!({
            "model":"gpt-5.4", "stream":false, "store":false,
            "reasoning":{
                "effort":effort, "summary":"auto", "enabled":true, "budget_tokens":4096,
                "options":{"note":text, "limits":{"steps":3}}
            },
            "input":[{"role":"user","content":text}]
        })
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_contract_extended_reasoning_privacy_off() {
        let request = extended_reasoning("high", "high 192.0.2.7");
        native_contract(request.clone(), false, request).await;
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_contract_extended_reasoning_configuration_update() {
        let mut request = extended_reasoning("low", "high 192.0.2.7");
        request["input"].as_array_mut().unwrap().push(json!({
            "type":"configuration_update", "reasoning":{"effort":"high"}
        }));
        // The same word is a public control and private prose; only prose is masked.
        native_contract(request, true, extended_reasoning("high", "MASK [IP]")).await;
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_contract_future_service_tier() {
        let request = json!({
            "model":"gpt-5.4", "stream":false, "store":false, "service_tier":"fast",
            "input":[{"role":"user","content":"priority 192.0.2.7"}]
        });
        let mut expected = request.clone();
        expected["input"][0]["content"] = json!("MASK [IP]");
        native_contract(request, true, expected).await;
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_contract_public_variants() {
        // Each patch alone must reach the same native handler. The synthetic
        // upstream deliberately accepts values outside today's API vocabulary.
        for patch in [
            json!({"reasoning":{"effort":"high","unknown":{"enabled":true}}}),
            json!({"service_tier":"future-tier"}),
            json!({"text":{"format":{"type":"future","options":[1]},"verbosity":null}}),
            json!({"tools":[{"type":"web_search","max_uses":0,"filters":{"blocked_domains":["example.invalid"]}},
                            {"type":"future_tool","options":{"mode":true}}],
                   "tool_choice":{"type":"future_tool"}}),
            json!({"input":[{"type":"web_search_call","action":{"type":"search","query":"q","future":1}},
                            {"role":"user","content":"hello","future-meta":{"note":"keep"}}]}),
            json!({"include":[123,"future.public"]}),
            json!({"stream_options":{"include_obfuscation":"false","future":[null]}}),
            json!({"top_logprobs":21,"max_tool_calls":null,"future-Option":{"nested":1}}),
            json!({"client_metadata":{"originator":7,"x":{},"y":true}}),
            json!({"input":[{"role":"user","content":[{"type":"input_text","text":false,
                "synthetic_private_marker":"synthetic_value"}]}]}),
        ] {
            let mut request = json!({"model":"gpt-5.4","stream":false,"store":false,
                "input":[{"role":"user","content":"hello"}]});
            request.as_object_mut().unwrap().extend(patch.as_object().unwrap().clone());
            native_contract(request.clone(), false, request).await;
        }
    }

    async fn compare_private_history(item: Value, forwarded: Value) {
        let request = json!({
            "model":"gpt-5.4", "stream":false, "store":false,
            "input":[
                {"type":"message","role":"user","content":"before 192.0.2.1 end"},
                item,
                {"type":"message","role":"user","content":"after 192.0.2.2 end"}
            ]
        });
        // [IP] is independent of the UI language. Require both surrounding messages intact.
        let mut expected = request.clone();
        expected["input"][0]["content"] = json!("before [IP] end");
        expected["input"][1] = forwarded;
        expected["input"][2]["content"] = json!("after [IP] end");
        compare_with_plain(request, true, Some(&expected)).await;
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_history_parity_bare_context_compaction() {
        // Historical marker, not a compaction_trigger (providers/codex_compaction.rs).
        let marker = json!({"type":"context_compaction"});
        compare_private_history(marker.clone(), marker).await;
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_history_parity_null_call_id_output() {
        // Same standalone receipt as native_responses_rewrites_call_id_less_outputs_for_non_xai_providers.
        compare_private_history(
            json!({
                "type":"function_call_output", "id":"fco_receipt", "call_id":null,
                "name":"send_message_to_thread", "namespace":"codex_app",
                "output":"receipt 192.0.2.3 end"
            }),
            json!({
                "type":"message", "role":"user", "content":[{
                    "type":"input_text",
                    "text":"[tool_result without a matching tool_call]\nreceipt [IP] end"
                }]
            }),
        ).await;
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_history_parity_missing_and_blank_receipts_are_never_raw() {
        let request = json!({
            "model":"gpt-5.4", "stream":false, "store":false,
            "input":[
                {"role":"user","content":"result-a"},
                {"type":"function_call_output","id":"fco_test","output":"receipt"},
                {"type":"function_call_output","call_id":" ","output":[
                    {"type":"input_text","text":"selection"},
                    {"type":"input_image","image_url":"data:image/png;base64,AAAA"}
                ]}
            ]
        });
        let mut expected = request.clone();
        let marker = "[tool_result without a matching tool_call]";
        expected["input"][1] = json!({"type":"message","role":"user","content":[
            {"type":"input_text","text":format!("{marker}\nreceipt")}
        ]});
        expected["input"][2] = json!({"type":"message","role":"user","content":[
            {"type":"input_text","text":marker},
            request["input"][2]["output"][0], request["input"][2]["output"][1]
        ]});
        // Also try long in-string padding without a privacy policy forcing a parse.
        compare_with_plain(request, false, Some(&expected)).await;
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_history_parity_native_search_and_extensions() {
        let request = json!({
            "model":"gpt-5.4", "stream":false, "store":false,
            "reasoning":{"effort":null}, "tool_choice":"auto",
            "input":[
                {"type":"tool_search_output","tools":[{"type":"function","name":"lookup"}]},
                {"type":"web_search_call","status":"completed","encrypted_content":"native"},
                {"type":"message","role":"assistant","phase":"new_phase","content":"keep"},
                {"type":"message","role":"user","content":[
                    {"type":"input_text","text":"hello 192.0.2.7"},
                    {"type":"future_block","text":{"note":"block 192.0.2.7"},
                     "image_url":{"caption":"extension 192.0.2.7"},"annotations":false}
                ],"tools":{"note":"extra 192.0.2.7"}},
                {"type":"future_record","role":"observer","namespace":{"label":"192.0.2.7"},
                 "arguments":"not embedded JSON 192.0.2.7","tools":{"note":"nested 192.0.2.7"}}
            ]
        });
        let mut expected: Value = serde_json::from_str(
            &request.to_string().replace("192.0.2.7", "[IP]")
        ).unwrap();
        expected["input"][1].as_object_mut().unwrap().remove("encrypted_content");
        compare_with_plain(request, true, Some(&expected)).await;
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_history_parity_structured_results_and_media() {
        let request = json!({
            "model":"gpt-5.4", "stream":false, "store":false,
            "input":[
                {"type":"function_call_output","call_id":"a","output":{
                    "content":[
                        {"type":"input_text","text":"wrapped 192.0.2.7"},
                        {"type":"input_image","image_url":{"url":"data:image/png;base64,AAAA",
                            "caption":"caption 192.0.2.7"}}
                    ], "other":[{"note":"nested 192.0.2.7"}]
                }},
                {"type":"function_call_output","call_id":"b","output":[
                    "plain 192.0.2.7", {"untyped":["leaf 192.0.2.7"]},
                    {"type":"future_result","text":{"note":"note 192.0.2.7"}}
                ]},
                {"role":"user","content":[{"type":"input_image","image_url":{
                    "url":"data:image/png;base64,AAAA","note":"detail 192.0.2.7"}}]}
            ]
        });
        let expected: Value = serde_json::from_str(
            &request.to_string().replace("192.0.2.7", "[IP]")
        ).unwrap();
        compare_with_plain(request, true, Some(&expected)).await;
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_history_parity_existing_summary_and_opaque_markers() {
        use crate::proxy::providers::codex_compaction::{encode_compaction_summary, SUMMARY_PREFIX};
        let summary = "  first line\n192.0.2.7 last line  ";
        let request = json!({
            "model":"gpt-5.4", "stream":false, "store":false,
            "input":[
                {"role":"user","content":"before"},
                {"type":"compaction","encrypted_content":"native-opaque"},
                {"type":"context_compaction"},
                {"type":"compaction_summary","encrypted_content":encode_compaction_summary(summary)},
                {"role":"user","content":"after"}
            ]
        });
        let mut expected = request.clone();
        expected["input"][3] = json!({"type":"message","role":"user","content":[
            {"type":"input_text","text":format!("{SUMMARY_PREFIX}\n  first line\n[IP] last line  ")}
        ]});
        compare_with_plain(request, true, Some(&expected)).await;
    }

    #[test]
    fn large_responses_extension_privacy_preserves_native_exemptions() {
        use crate::proxy::privacy_filter::{
            redact_history_extensions, redact_request_body_with_config, Placeholders,
        };
        use crate::proxy::types::PrivacyFilterConfig;
        let source = json!({"input":[
            {"type":"additional_tools","tools":[{"type":"function","name":"lookup","description":"192.0.2.7"}]},
            {"type":"message","role":"assistant","content":[{"type":"output_text","text":"192.0.2.7"}]},
            {"type":"function_call","call_id":"a","name":"lookup","arguments":"{\"q\":\"192.0.2.7\"}"},
            {"type":"function_call_output","call_id":"a","output":{"content":[
                {"type":"input_text","text":"192.0.2.7"}
            ]}},
            {"type":"message","role":"user","content":"keep","extension":{"nested":["192.0.2.7"]}},
            {"type":"future_record","payload":"future_record"}
        ]});
        for enabled in [true, false] {
            let config = PrivacyFilterConfig {
                enabled: true,
                filter_tool_results: enabled,
                custom_rules: vec![serde_json::from_value(json!({
                    "id":"mock", "pattern":"future_record", "replacement":"compaction_trigger"
                })).unwrap()],
                ..Default::default()
            };
            let mut body = source.clone();
            let labels = Placeholders::for_language("en");
            redact_request_body_with_config(&mut body, labels, &config);
            redact_history_extensions(&mut body, labels, &config);
            let mut expected = source.clone();
            expected["input"][4]["extension"]["nested"][0] = json!("[IP]");
            expected["input"][5]["payload"] = json!("compaction_trigger");
            assert!(!crate::proxy::providers::codex_compaction::is_compaction_request(&body));
            if enabled {
                expected["input"][3]["output"]["content"][0]["text"] = json!("[IP]");
            }
            assert_eq!(body, expected);
        }
    }

    fn audit_config(tool_results: bool) -> crate::proxy::types::PrivacyFilterConfig {
        serde_json::from_value(json!({
            "enabled":true, "filterToolResults":tool_results,
            "customRules":[
                {"id":"word","pattern":"priority","replacement":"MASK"},
                {"id":"effort","pattern":"high","replacement":"MASK"},
                {"id":"execution","pattern":"client","replacement":"MASK"},
                {"id":"second","pattern":"[IP]","replacement":"SECOND"}
            ]
        })).unwrap()
    }

    fn audit_native(mut body: Value, tool_results: bool) -> Value {
        use crate::proxy::privacy_filter::{
            redact_history_extensions, redact_request_body_with_config, Placeholders,
        };
        let config = audit_config(tool_results);
        let labels = Placeholders::for_language("en");
        redact_request_body_with_config(&mut body, labels, &config);
        redact_history_extensions(&mut body, labels, &config);
        body
    }

    // Report only fixture paths, not the payloads. Check all siblings as well.
    #[track_caller]
    fn assert_audit(got: Value, expected: Value, paths: &[&str]) {
        let changed: Vec<_> = paths.iter()
            .filter(|p| got.pointer(p) != expected.pointer(p))
            .collect();
        assert!(changed.is_empty(), "unexpected values at {changed:?}");
        assert!(got == expected, "unexpected sibling fields");
    }

    // Valid base64 that the real entropy detector masks in an ordinary text field.
    const OPAQUE: &str = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789AB";

    #[test]
    fn large_responses_audit_agent_ciphertext_and_text_fallback() {
        let history = |text: &str| json!({"input":[{
            "type":"agent_message","author":"/root","recipient":"/root/worker","content":[
                {"type":"input_text","text":text},
                {"type":"encrypted_content","encrypted_content":OPAQUE,"note":text},
                {"type":"encrypted_content","text":OPAQUE,"note":text}
            ]
        }]});
        assert_audit(audit_native(history("192.0.2.7"), true), history("[IP]"), &[
            "/input/0/content/1/encrypted_content", "/input/0/content/2/text",
        ]);
    }

    #[test]
    fn large_responses_audit_signed_thinking_and_files() {
        let history = |note: &str| json!({"input":[
            {"role":"assistant","content":[
                {"type":"thinking","thinking":"keep","signature":OPAQUE,"note":note}
            ]},
            {"role":"user","content":[
                {"type":"input_file","filename":"test.pdf","file_data":OPAQUE,"note":note},
                {"type":"input_file","file_id":"file_priority","note":note}
            ]}
        ]});
        assert_audit(audit_native(history("priority"), true), history("MASK"), &[
            "/input/0/content/0/signature", "/input/1/content/0/file_data", "/input/1/content/1/file_id",
        ]);
    }

    #[test]
    fn large_responses_audit_media_urls_preserve_only_the_payload() {
        let url = format!("data:image/png;base64,{OPAQUE}");
        let history = |note: &str| json!({"input":[{"role":"user","content":[
            {"type":"input_image","image_url":url,"note":note},
            {"type":"input_image","image_url":{"url":url,"caption":note}}
        ]}]});
        assert!(audit_native(history("priority"), true) == history("MASK"));
    }

    #[test]
    fn large_responses_audit_opaque_names_in_extensions_are_still_text() {
        let history = |s: &str| json!({"input":[{"role":"user","content":[
            {"type":"future_block","encrypted_content":s,"signature":s,"file_data":s,"file_id":s},
            {"type":"input_text","text":s,"signature":s}
        ]}]});
        assert!(audit_native(history(OPAQUE), true) == history("[SECRET]"));
    }

    #[test]
    fn large_responses_audit_non_media_data_prefix() {
        let history = |s: &str| json!({"input":[{"role":"user","content":[
            {"type":"input_image","image_url":s}, {"type":"input_image","image_url":{"url":s}}
        ]}]});
        let got = audit_native(history("data:image/not-a-url 192.0.2.7"), true);
        assert_audit(got, history("data:image/not-a-url [IP]"), &[
            "/input/0/content/0/image_url", "/input/0/content/1/image_url/url",
        ]);
    }

    #[test]
    fn large_responses_audit_control_fields_and_nested_tags() {
        let history = |text: &str| json!({
            "service_tier":"priority", "previous_response_id":"resp_priority",
            "future":{"type":"priority","payload":[{"type":"priority","note":text}]},
            "input":[
                {"type":"configuration_update","reasoning":{"effort":"high"}},
                {"type":"priority","payload":{"type":"priority","text":text}}
            ]
        });
        assert_audit(audit_native(history("priority high"), true), history("MASK MASK"), &[
            "/service_tier", "/previous_response_id", "/input/0/reasoning/effort",
            "/future/type", "/future/payload/0/type", "/input/1/type", "/input/1/payload/type",
        ]);
    }

    #[test]
    fn large_responses_audit_tool_identifiers_definitions_and_model_refusal() {
        let tools = json!([{"type":"function","name":"priority","description":"priority"}]);
        let history = |note: &str| json!({"tools":tools,"input":[
            {"type":"tool_search_output","execution":"client","call_id":"priority","tools":tools,"note":note},
            {"type":"function_call","call_id":"priority","name":"priority","namespace":"priority","arguments":"{}"},
            {"type":"function_call_output","call_id":"priority","output":[
                {"type":"tool_reference","name":"priority","note":note}
            ]},
            {"role":"assistant","id":"msg_priority","content":[
                {"type":"refusal","refusal":"priority","note":note},
                {"type":"thinking","signature":"priority","thinking":"keep","note":note}
            ]}
        ]});
        assert_audit(audit_native(history("priority"), true), history("MASK"), &[
            "/tools", "/input/0/tools", "/input/0/execution", "/input/1", "/input/2/output/0/name",
            "/input/3/content/0/refusal", "/input/3/content/1/signature",
        ]);
    }

    fn audit_results(enabled: bool, expected: &str) {
        let history = |result: &str| json!({"input":[
            {"type":"function_call_output","call_id":"a","output":result},
            {"type":"custom_tool_call_output","call_id":"b","output":{"content":[
                {"type":"input_text","text":result}, {"nested":[result]}
            ]}},
            {"type":"tool_search_output","call_id":"c","output":[
                result, {"note":result}, {"type":"input_text","text":result,"note":result},
                {"type":"future_result","data":result}
            ]},
            {"role":"user","content":[
                {"type":"tool_result","tool_use_id":"d","content":result},
                {"type":"tool_result","tool_use_id":"e","content":[{"type":"text","text":result}]}
            ]}
        ]});
        assert_audit(audit_native(history("192.0.2.7"), enabled), history(expected), &[
            "/input/0/output", "/input/1/output", "/input/2/output/0", "/input/2/output/1",
            "/input/2/output/2", "/input/2/output/3", "/input/3/content/0/content", "/input/3/content/1/content",
        ]);
    }

    #[test]
    fn large_responses_audit_tool_results_disabled() {
        audit_results(false, "192.0.2.7");
    }

    #[test]
    fn large_responses_audit_tool_results_enabled() {
        audit_results(true, "[IP]");
    }

    #[test]
    fn large_responses_audit_tool_result_is_not_scanned_twice() {
        let got = audit_native(json!({"input":[{"role":"user","content":[
            {"type":"input_text","text":"[IP]"},
            {"type":"tool_result","tool_use_id":"a","content":[
                {"type":"text","text":"192.0.2.7"}, {"type":"future_result","note":"192.0.2.7"}
            ]}
        ]}]}), true);
        let parts = &got["input"][0]["content"];
        assert_eq!(parts[0]["text"], "SECOND"); // The custom rule really does match a literal placeholder.
        assert_eq!(parts[1]["content"][0]["text"], "[IP]");
        assert_eq!(parts[1]["content"][1]["note"], "[IP]");
    }

    async fn audit_override(compact: bool) -> Value {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut provider = large_loopback_provider(listener.local_addr().unwrap().to_string());
        provider.meta = Some(serde_json::from_value(json!({
            "localProxyRequestOverrides":{"body":{"future":{"added":"192.0.2.8"}}}
        })).unwrap());
        let state = proxy_state();
        state.db.save_provider(&AppType::Codex, &provider).unwrap();
        state.db.set_current_provider(&AppType::Codex, &provider.id).unwrap();
        state.db.set_privacy_filter_config(&audit_config(true)).unwrap();

        let (tx, rx) = std::sync::mpsc::channel();
        let app = axum::Router::new().fallback(move |Json(body): Json<Value>| async move {
            tx.send(body).unwrap();
            Json(json!({"id":"resp_mock","object":"response","status":"completed","output":[]}))
        });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let path = if compact { "/v1/responses/compact" } else { "/v1/responses" };
        let request = http::Request::post(path).header("content-type", "application/json")
            .body(axum::body::Body::from(json!({
                "model":"gpt-5.4","stream":false,"input":"priority","future":{"original":"192.0.2.7"}
            }).to_string())).unwrap();
        let response = if compact {
            handle_responses_compact(State(state), request).await
        } else {
            handle_responses(State(state), request).await
        }.unwrap();
        server.abort();
        assert_eq!(response.status(), StatusCode::OK);
        let seen = rx.try_recv().expect("missing loopback receipt");
        assert_eq!(rx.try_iter().count(), 0);
        assert_eq!(seen["input"], "MASK"); // Ordinary privacy still runs on both routes.
        seen["future"].clone()
    }

    #[tokio::test]
    async fn large_responses_audit_native_override_scans_only_new_extensions() {
        let seen = audit_override(false).await;
        assert_eq!(seen["original"], "[IP]");
        assert_eq!(seen["added"], "[IP]");
    }

    #[tokio::test]
    async fn large_responses_audit_compact_does_not_scan_extensions() {
        let seen = audit_override(true).await;
        assert_eq!(seen["original"], "192.0.2.7");
        assert_eq!(seen["added"], "192.0.2.8");
    }

    #[test]
    fn large_responses_audit_untyped_message_loses_only_official_fields() {
        let mut body = json!({"input":[{"role":"user","content":"keep","encrypted_content":OPAQUE,
            "internal_chat_message_metadata_passthrough":{},"extension":"keep"}]});
        crate::proxy::providers::strip_codex_openai_only_request_fields(&mut body);
        let expected = json!({"input":[{"role":"user","content":"keep","extension":"keep"}]});
        assert_audit(body, expected, &[
            "/input/0/encrypted_content", "/input/0/internal_chat_message_metadata_passthrough",
        ]);
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_projectable_edits_require_full_processing_without_privacy() {
        let request = json!({
            "model":"gpt-5.4", "stream":false, "store":false,
            "tools":[], "tool_choice":"auto", "parallel_tool_calls":true,
            "input":[
                {"role":"user","content":"lookup"},
                {"type":"reasoning","id":"rs_resp_mock_0","summary":[{"type":"summary_text","text":"keep"}]},
                {"type":"function_call","name":"lookup","call_id":"a","arguments":"{}"},
                {"type":"function_call","name":"lookup","call_id":"b","arguments":"{}"},
                {"type":"function_call_output","call_id":"a","output":"result-a"},
                {"role":"developer","content":"notice"},
                {"type":"function_call_output","call_id":"b","output":"result-b"}
            ]
        });
        let seen = compare(request.clone(), false).await;
        assert!(seen.get("tool_choice").is_none());
        assert!(seen.get("parallel_tool_calls").is_none());
        let mut expected = request["input"].clone();
        expected[1].as_object_mut().unwrap().remove("id");
        expected.as_array_mut().unwrap().swap(5, 6);
        assert_eq!(seen["input"], expected);
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_independent_native_edits() {
        let base = json!({"model":"gpt-5.4", "stream":false, "store":false,
            "input":[{"role":"user", "content":"result-a"}]});
        let mut choice = base.clone();
        choice["tool_choice"] = json!("auto");
        assert_eq!(compare(choice, false).await, base);

        let mut reasoning = base.clone();
        reasoning["input"].as_array_mut().unwrap().push(json!({
            "type":"reasoning", "id":"rs_resp_mock", "summary":[]
        }));
        let seen = compare(reasoning, false).await;
        assert_eq!(seen["input"][1], json!({"type":"reasoning", "summary":[]}));

        let mut grouped = base.clone();
        grouped["input"] = json!([
            {"type":"function_call","name":"lookup","call_id":"a","arguments":"{}"},
            {"role":"system","content":"notice"},
            {"type":"function_call_output","call_id":"a","output":"result-a"}
        ]);
        let seen = compare(grouped, false).await;
        assert_eq!(seen["input"][2]["content"], "notice");

        let mut mixed = base.clone();
        let history = extended_history();
        mixed["input"].as_array_mut().unwrap().extend_from_slice(&history[5..8]);
        let seen = compare(mixed, false).await;
        assert_eq!(seen["input"][2], history[7]);
        assert_eq!(seen["input"][3], history[6]);

        let mut include = base.clone();
        include["include"] = json!(["output.encrypted_content", "reasoning.encrypted_content"]);
        let seen = compare(include, false).await;
        assert_eq!(seen["include"], json!(["reasoning.encrypted_content"]));
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_full_privacy_strips_only_private_fields_after_effort_sync() {
        let seen = compare(json!({
            "model":"gpt-5.4", "stream":false, "store":false,
            "reasoning":{"effort":"low","summary":"auto"},
            "future_public_option":{"mode":"default"},
            "access_programs":{"cyber":"standard"},
            "stream_options":{"reasoning_summary_delivery":"sequential_cutoff","include_obfuscation":false},
            "max_tool_calls":3, "top_logprobs":2, "prompt_cache_retention":"24h",
            "input":[
                {"type":"configuration_update","reasoning":{"effort":"medium"}},
                {"type":"message","role":"user","content":"keep alice@example.com end",
                 "internal_chat_message_metadata_passthrough":{"turn_id":"synthetic"}},
                {"type":"configuration_update","reasoning":{"effort":"high"}}
            ]
        }), true).await;
        assert_eq!(seen["reasoning"], json!({"effort":"high","summary":"auto"}));
        assert!(seen.get("access_programs").is_none());
        assert_eq!(seen["stream_options"], json!({"include_obfuscation":false}));
        assert_eq!(seen["future_public_option"], json!({"mode":"default"}));
        assert_eq!(seen["max_tool_calls"], 3);
        assert_eq!(seen["top_logprobs"], 2);
        assert_eq!(seen["prompt_cache_retention"], "24h");
        assert_eq!(seen["input"].as_array().unwrap().len(), 1);
        let message = &seen["input"][0];
        assert!(message.get("internal_chat_message_metadata_passthrough").is_none());
        assert!(!seen.to_string().contains("alice@example.com"));
        let text = message["content"].as_str().unwrap();
        assert!(text.starts_with("keep ") && text.ends_with(" end") && text.len() > 9);
    }

    // Exercise the same real handler twice per variant: plain, then zstd with
    // whitespace padding only. Check the neutral variant before the suspect one.
    async fn assert_public_data_pair(control: Value, candidate: Value) {
        for (label, request) in [("control", control), ("candidate", candidate)] {
            eprintln!("{label}: expecting unchanged public data");
            compare_cases(request.clone(), false, Some(&request), Coverage::NativeContract).await;
        }
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn chat_namespace_over_budget_stops_before_send() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut provider = large_loopback_provider(listener.local_addr().unwrap().to_string());
        provider.meta = Some(serde_json::from_value(json!({"apiFormat":"openai_chat"})).unwrap());
        let state = proxy_state();
        state.db.save_provider(&AppType::Codex, &provider).unwrap();
        state.db.set_current_provider(&AppType::Codex, &provider.id).unwrap();
        let req = http::Request::post("/v1/responses")
            .header("content-type", "application/json")
            .body(axum::body::Body::from(json!({
                "model":"gpt-5.4", "input":"lookup", "stream":false,
                "tools":[{"type":"namespace", "name":"n".repeat(4096),
                          "tools":[{"type":"function", "name":"x"}]}]
            }).to_string())).unwrap();
        tokio::select! {
            biased;
            _ = listener.accept() => panic!("over-budget Chat request reached upstream"),
            response = handle_responses(State(state), req) => {
                let (status, error) = json_of(response.into_response()).await;
                assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{error}");
            }
        }
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn native_namespace_passthrough_preserves_over_budget_name() {
        let request = json!({
            "model":"gpt-5.4", "stream":false, "store":false, "input":"lookup",
            "tools":[{"type":"namespace", "name":"n".repeat(4096),
                      "tools":[{"type":"function", "name":"x"}]}]
        });
        compare_cases(request.clone(), false, Some(&request), Coverage::NativeContract).await;
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_public_data_schema_id() {
        let request = |key: &str| json!({
            "model":"gpt-5.4", "stream":false, "store":false, "input":"lookup",
            "tools":[{"type":"function", "name":"lookup", "parameters":{
                "type":"object", "properties":{(key):{"type":"string"}}, "required":[key]
            }}]
        });
        assert_public_data_pair(request("id"), request("_id")).await;
        let inline = |key: &str| json!({
            "model":"gpt-5.4", "stream":false, "store":false,
            "input":[{"type":"additional_tools", "tools":request(key)["tools"]},
                     {"type":"message", "role":"user", "content":"lookup"}]
        });
        assert_public_data_pair(inline("id"), inline("_id")).await;
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_public_data_serialized_meta() {
        let request = |key: &str| json!({
            "model":"gpt-5.4", "stream":false, "store":false,
            "input":[
                {"type":"function_call", "name":"lookup", "call_id":"call_a",
                 "arguments":json!({(key):{"page":1}}).to_string()},
                {"type":"function_call_output", "call_id":"call_a", "output":"found"}
            ]
        });
        assert_public_data_pair(request("meta"), request("_meta")).await;
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_public_data_nested_function_call() {
        let request = |kind: &str| {
            let display = json!({"type":kind,"arguments":"placeholder"});
            let list = json!({"type":kind,"arguments":"[1,2]"});
            let text = json!({"type":kind,"arguments":"[x]]"});
            json!({
                "model":"gpt-5.4", "stream":false, "store":false,
                "input":[{"type":"function_call","name":"describe","call_id":"c",
                    "arguments":json!({"values":[display,list,text]}).to_string()},
                    {"type":"function_call_output","call_id":"c","output":"ok"}],
                "tools":[{"type":"function", "name":"describe", "parameters":{
                    "type":"object", "properties":{"example":{"type":"object",
                        "examples":[display,text],"default":list,"const":display,"enum":[list]}}
                }}]
            })
        };
        assert_public_data_pair(request("example_call"), request("function_call")).await;
    }

    #[tokio::test]
    #[serial_test::serial(large_responses)]
    async fn large_responses_public_data_original_frame_and_rejection_boundaries() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut provider = large_loopback_provider(listener.local_addr().unwrap().to_string());
        provider.meta = Some(serde_json::from_value(json!({
            "allowLargeCodexResponses":true, "acceptZstdCodexResponses":true
        })).unwrap());
        let state = proxy_state();
        state.db.save_provider(&AppType::Codex, &provider).unwrap();
        state.db.set_current_provider(&AppType::Codex, &provider.id).unwrap();
        let mut filter = state.db.get_privacy_filter_config().unwrap();
        filter.enabled = false;
        state.db.set_privacy_filter_config(&filter).unwrap();

        let hits = Arc::new(AtomicUsize::new(0));
        let calls = hits.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let app = axum::Router::new().fallback(move |req: axum::extract::Request| {
            calls.fetch_add(1, Ordering::SeqCst);
            let tx = tx.clone();
            async move {
                let encoding = req.headers().get("content-encoding").cloned();
                let body = axum::body::to_bytes(req.into_body(), 1024 * 1024).await.ok();
                tx.send((encoding, body)).unwrap();
                Json(json!({"id":"resp_mock", "object":"response", "model":"gpt-5.4",
                            "status":"completed", "output":[]}))
            }
        });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        // Keep the long string in the result so the raw-frame path is eligible.
        // Change just one location per negative case, retaining the public names.
        let public = json!({
            "model":"gpt-5.4", "stream":false, "store":false,
            "tools":[{"type":"function", "name":"lookup", "parameters":{
                "type":"object", "properties":{"rows":{"type":"array", "items":{
                    "type":"object", "properties":{"_rev":{"type":"integer"}, "_tag":{"type":"string"}},
                    "examples":[{"type":"function_call", "arguments":"placeholder"}]
                }}}
            }}],
            "input":[
                {"type":"function_call", "name":"lookup", "call_id":"c1",
                 "arguments":json!({"rows":[{"_rev":2,"_tag":"blue"}]}).to_string()},
                {"type":"function_call_output", "call_id":"c1", "output":"result-a"}
            ]
        });
        for (case, rejection) in [
            ("public", None),
            ("tool field", Some("private or duplicate JSON field")),
            ("call field", Some("private or duplicate JSON field")),
            ("invalid arguments", Some("malformed JSON")),
            ("unbalanced real call", Some("unbalanced JSON")),
            ("inline tool field", Some("private or duplicate JSON field")),
            ("example duplicate", Some("private or duplicate JSON field")),
            ("example private", Some("private or duplicate JSON field")),
            ("example trigger", Some("compaction trigger requires rewrite")),
            ("example envelope", Some("unsupported local state envelope")),
            ("argument trigger", Some("compaction trigger requires rewrite")),
        ] {
            let mut request = public.clone();
            match case {
                "public" => (),
                "tool field" => request["tools"][0]["_rev"] = json!(2),
                "call field" => request["input"][0]["_tag"] = json!("blue"),
                "invalid arguments" => request["input"][0]["arguments"] = json!("placeholder"),
                "unbalanced real call" => request["input"][0]["arguments"] = json!("[x]]"),
                "inline tool field" => {
                    let mut tools = request.as_object_mut().unwrap().remove("tools").unwrap();
                    tools[0]["_rev"] = json!(2);
                    request["input"].as_array_mut().unwrap().push(json!({
                        "type":"additional_tools", "tools":tools
                    }));
                }
                "example duplicate" | "example private" | "example trigger" => {
                    let raw = match case {
                        "example duplicate" => r#"{"a":1,"\u0061":2}"#,
                        "example private" => r#"{"_private":true}"#,
                        _ => r#"{"type":"compaction_trigger"}"#,
                    };
                    request["tools"][0]["parameters"]["properties"]["rows"]["items"]["examples"][0]
                        ["arguments"] = json!(raw);
                }
                "example envelope" => {
                    request["tools"][0]["parameters"]["properties"]["rows"]["items"]["examples"][0]
                        ["encrypted_content"] = json!("ccswitch-unknown:synthetic");
                }
                "argument trigger" => {
                    request["input"][0]["arguments"] = Value::String(
                        json!({"rows":[{"_rev":2,"_tag":"blue","type":"compaction_trigger"}]}).to_string()
                    );
                }
                _ => unreachable!(),
            }
            let frame = padded(&serde_json::to_vec(&request).unwrap(), true);
            let req = http::Request::post("/v1/responses").header("content-type", "application/json")
                .header("content-encoding", "zstd").header("content-length", frame.len())
                .body(axum::body::Body::from(frame.clone())).unwrap();
            let response = handle_responses(State(state.clone()), req).await.into_response();
            let count = hits.swap(0, Ordering::SeqCst);
            if let Some(reason) = rejection {
                assert_eq!(count, 0, "{case}: unexpected upstream request");
                assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{case}");
                let (_, error) = json_of(response).await;
                let message = error["error"]["message"].as_str().unwrap();
                assert!(message.contains(reason), "{case}: expected {reason}, got {message}");
            } else {
                assert_eq!(response.status(), StatusCode::OK, "{case}: upstream={count}");
                assert_eq!(count, 1);
                let (encoding, body) = rx.try_recv().unwrap();
                assert_eq!(encoding.unwrap(), "zstd");
                assert!(body.unwrap() == frame, "expected the original zstd frame");
            }
            assert!(rx.try_recv().is_err(), "{case}: unexpected receipt");
        }
        server.abort();
    }
}
