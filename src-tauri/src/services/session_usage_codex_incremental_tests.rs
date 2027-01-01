use super::*;
use std::io::{BufReader, Write};

const ID: &str = "98c983db-0db1-419b-afab-f8259831b369";

#[test]
fn projected_line_keeps_late_fields_and_raw_offsets() {
    use std::io::{Cursor, Read};
    let start = br#"{"output":""#;
    let end = br#"\uD83D\uDE00\"\n","type":"event_\u006dsg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":44}}}}
{}"#;
    for n in [65535,65536,65537,1024*1024,16*1024*1024] {
        let padding = n - start.len() - end.len() + 2;
        let source = Cursor::new(start).chain(std::io::repeat(b'x').take(padding as u64)).chain(Cursor::new(end));
        let mut reader = BufReader::with_capacity(8191, source);
        let mut bytes = Vec::new();
        assert_eq!(read_record(&mut reader, &mut bytes).unwrap(), n);
        assert!(bytes.capacity() <= 128 * 1024);
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["type"],"event_msg");
        assert_eq!(v["payload"]["info"]["total_token_usage"]["input_tokens"],44);
        assert_eq!(read_record(&mut reader,&mut bytes).unwrap(),2);
        assert_eq!(bytes,b"{}");
    }
}

fn sync(db: &Database, file: &Path) -> Result<u32,AppError> {
    let mut pass = CodexSyncPass::load(db)?;
    Ok(sync_single_codex_file(db,file,&build_rollout_index(&[file.to_owned()]),&mut pass)?.imported)
}

fn rows(db: &Database) -> Vec<String> {
    let conn = db.conn.lock().unwrap();
    let mut stmt = conn.prepare("SELECT json_array(request_id, model, input_tokens, output_tokens, cache_read_tokens, cache_creation_tokens, total_cost_usd, reasoning_effort, latency_ms) FROM proxy_request_logs ORDER BY request_id").unwrap();
    let result = stmt.query_map([], |row| row.get(0)).unwrap().collect::<Result<Vec<_>,_>>().unwrap();
    result
}

#[test]
fn incremental_matches_cold_scan_and_retries_cursor_failure() -> Result<(),AppError> {
    let dir = tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp")).unwrap();
    let path = dir.path().join(format!("rollout-2026-01-01T00-00-00-{ID}.jsonl"));
    let db = Database::memory()?;
    let mut out = fs::File::create_new(&path).unwrap();
    writeln!(out,"{}",serde_json::json!({"type":"session_meta","payload":{"id":ID}})).unwrap();
    let event = |usage:serde_json::Value| serde_json::json!({"timestamp":"2026-01-01T01:00:00Z","type":"event_msg","payload":{"type":"token_count","info":usage}});
    let first = event(serde_json::json!({"total_token_usage":{"input_tokens":100,"cached_input_tokens":12,"output_tokens":4}}));
    writeln!(out,"{first}").unwrap();
    assert_eq!(sync(&db,&path)?,1);
    writeln!(out,"{first}").unwrap();
    writeln!(out,"{}",event(serde_json::json!({"last_token_usage":{"unknown":3}}))).unwrap();
    writeln!(out,"{}",event(serde_json::json!({"last_token_usage":{"input_tokens":0,"output_tokens":0}}))).unwrap();
    writeln!(out,"{}",serde_json::json!({"type":"turn_context","payload":{"model":"gpt-5.4","effort":"high","service_tier":"fast"}})).unwrap();
    write!(out,"{{\"output\":\"").unwrap();
    out.write_all(&vec![b'x'; 70000]).unwrap();
    assert_eq!(sync(&db,&path)?,0);
    let last = event(serde_json::json!({"total_token_usage":{"input_tokens":151,"cached_input_tokens":31,"cache_write_input_tokens":3,"output_tokens":6},"last_token_usage":{"input_tokens":51,"cached_input_tokens":19,"cache_write_input_tokens":3,"output_tokens":2}}));
    writeln!(out,"\",{}",&last.to_string()[1..]).unwrap();
    assert_eq!(sync(&db,&path)?,1);
    assert_eq!(rows(&db).len(),2);
    // Rewrite an existing counter without changing the old prefix length. A
    // stale high-water would charge the wrong delta after the next append.
    let bytes = fs::read_to_string(&path).unwrap();
    let rewritten = bytes.replace("\"input_tokens\":151", "\"input_tokens\":171");
    assert_ne!(bytes, rewritten);
    drop(out);
    fs::write(&path,rewritten).unwrap();
    let mut out = fs::OpenOptions::new().append(true).open(&path).unwrap();
    writeln!(out,"{}",event(serde_json::json!({"total_token_usage":{"input_tokens":181,"cached_input_tokens":35,"output_tokens":10}}))).unwrap();
    assert_eq!(sync(&db,&path)?,1);
    assert!(rows(&db)[2].contains(",10,4,4,"));
    writeln!(out,"{}",event(serde_json::json!({"total_token_usage":{"input_tokens":203,"cached_input_tokens":37,"output_tokens":19}}))).unwrap();
    db.conn.lock().unwrap().execute_batch("CREATE TRIGGER abort_cursor BEFORE UPDATE ON session_log_sync BEGIN SELECT RAISE(ABORT,'test'); END;")?;
    assert!(sync(&db,&path).is_err());
    assert_eq!(rows(&db).len(),3);
    db.conn.lock().unwrap().execute_batch("DROP TRIGGER abort_cursor")?;
    assert_eq!(sync(&db,&path)?,1);
    assert_eq!(sync(&db,&path)?,0);
    let cold = Database::memory()?;
    assert_eq!(sync(&cold,&path)?,4);
    assert_eq!(rows(&cold),rows(&db));
    Ok(())
}

#[test]
fn batched_late_usage_and_split_timing_match_fresh_ledger() -> Result<(), AppError> {
    fn ledger(db: &Database) -> Vec<Vec<rusqlite::types::Value>> {
        let conn = db.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT * FROM proxy_request_logs ORDER BY request_id").unwrap();
        let width = stmt.column_count();
        let mapped = stmt.query_map([], |r| (0..width).map(|i| r.get(i)).collect()).unwrap();
        mapped.collect::<Result<_, _>>().unwrap()
    }
    let dir = tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp")).unwrap();
    let path = dir.path().join(format!("rollout-2026-01-01T00-00-00-{ID}.jsonl"));
    let mut file = fs::File::create_new(&path).unwrap();
    let db = Database::memory()?;
    let check = |count| -> Result<(), AppError> {
        sync(&db, &path)?;
        let cold = Database::memory()?;
        assert_eq!(sync(&cold, &path)?, count);
        assert_eq!(ledger(&db), ledger(&cold));
        Ok(())
    };
    writeln!(file, "{}", serde_json::json!({"type":"session_meta","payload":{"id":ID}})).unwrap();
    let event = |n: u32| serde_json::json!({"timestamp":format!("2026-01-01T00:00:0{}Z", n*3),"type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":100*n,"cached_input_tokens":10*n,"output_tokens":7*n,"total_tokens":107*n}}}}).to_string();
    writeln!(file, "{}", event(1)).unwrap();
    check(1)?;
    writeln!(file, "{}", event(1)).unwrap();
    file.write_all(br#"{"timestamp":"2026-01-01T00:00:04Z","type":"turn_context","payload":{"model":"gpt-5.4","effort":"high"}}
"#).unwrap();
    check(1)?;
    file.write_all(br#"{"timestamp":"2026-01-01T00:00:05Z","type":"response_item","payload":{"type":"message","role":"assistant"}}
{"output":""#).unwrap();
    file.write_all(&vec![b'a'; 65520]).unwrap();
    check(1)?;
    file.write_all(&vec![b'b'; 8192]).unwrap();
    check(1)?;
    writeln!(file, "\",{}", &event(2)[1..]).unwrap();
    check(2)?;
    writeln!(file, "{}\n{}", event(2), event(3)).unwrap();
    check(3)?;
    let timing: i64 = db.conn.lock().unwrap().query_row(
        "SELECT max(latency_ms) FROM proxy_request_logs", [], |r| r.get(0))?;
    assert!(timing > 0);
    Ok(())
}

#[test]
fn changed_context_before_append_matches_cold_for_replacement_and_in_place() -> Result<(), AppError> {
    use std::io::{Seek, SeekFrom};
    for replace in [true, false] {
        let dir = tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp")).unwrap();
        let path = dir.path().join(format!("rollout-2026-01-01T00-00-00-{ID}.jsonl"));
        let db = Database::memory()?;
        let meta = serde_json::json!({"type":"session_meta","payload":{"id":ID}});
        let usage = |n: u32| serde_json::json!({"timestamp":format!("2026-01-01T00:00:0{n}Z"),"type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":n*100,"output_tokens":n*10}}}});
        let pad = |n| serde_json::json!({"type":"response_item","payload":{"type":"function_call_output","output":"x".repeat(n)}});
        let original = format!("{meta}\n{}\n{}\n{}\n{}\n", usage(1), pad(8192),
            serde_json::json!({"type":"turn_context","payload":{"model":"gpt-5.4"}}), pad(32768));
        fs::write(&path, &original).unwrap();
        assert_eq!(sync(&db, &path)?, 1);
        if replace {
            fs::rename(&path, dir.path().join("previous")).unwrap();
            fs::write(&path, original.replace("gpt-5.4", "gpt-5.2")).unwrap();
        } else {
            let mut f = fs::OpenOptions::new().write(true).open(&path).unwrap();
            f.seek(SeekFrom::Start(original.find("gpt-5.4").unwrap() as u64)).unwrap();
            f.write_all(b"gpt-5.2").unwrap();
        }
        writeln!(fs::OpenOptions::new().append(true).open(&path).unwrap(), "{}", usage(2)).unwrap();
        assert_eq!(sync(&db, &path)?, 1);
        let cold = Database::memory()?;
        assert_eq!(sync(&cold, &path)?, 2);
        // 100 input and 10 output at $1.75/$14 per million, not the stale 5.4 rate.
        let cost: f64 = db.conn.lock().unwrap().query_row(
            "SELECT CAST(total_cost_usd AS REAL) FROM proxy_request_logs WHERE model='gpt-5.2'",
            [], |row| row.get(0),
        )?;
        assert!((cost - 0.000315).abs() < 1e-10, "replace={replace}, cost={cost}");
        assert!(rows(&cold).iter().any(|row| row.contains("gpt-5.2")));
        assert_eq!(rows(&db), rows(&cold), "replace={replace}");
    }
    Ok(())
}

fn count_event(total: u32) -> String {
    serde_json::json!({"timestamp":"2026-01-01T00:00:09Z", "type":"event_msg",
        "payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":total}}}}).to_string()
}

#[test]
fn reused_ordinal_preserves_billed_history() -> Result<(), AppError> {
    for independent in [false, true] {
        let dir = tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp")).unwrap();
        let path = dir.path().join(format!("rollout-2026-01-01T00-00-00-{ID}.jsonl"));
        let db = Database::memory()?;
        let meta = serde_json::json!({"type":"session_meta","payload":{"id":ID}});
        let old = format!("{meta}\n{}\n", count_event(100));
        fs::write(&path, &old).unwrap();
        assert_eq!(sync(&db, &path)?, 1);
        db.conn.lock().unwrap().execute_batch("UPDATE proxy_request_logs SET total_cost_usd='77',cost_multiplier='3',pricing_tier='custom',reasoning_effort='low'")?;
        let mut next: serde_json::Value = serde_json::from_str(&count_event(700)).unwrap();
        next["timestamp"] = "2026-01-01T00:01:09Z".into();
        if independent {
            next["payload"]["info"]["last_token_usage"] = serde_json::json!({"input_tokens":700});
        }
        next["payload"]["info"]["model"] = "gpt-5.4".into();
        let new = format!("{meta}\n{next}\n");
        fs::rename(&path, dir.path().join("previous")).unwrap();
        fs::write(&path, &new).unwrap();
        db.conn.lock().unwrap().execute_batch("CREATE TRIGGER fail_rotation BEFORE UPDATE ON session_log_sync BEGIN SELECT RAISE(ABORT,'test'); END;")?;
        assert!(sync(&db, &path).is_err());
        assert_eq!(rows(&db).len(), 1);
        db.conn.lock().unwrap().execute_batch("DROP TRIGGER fail_rotation")?;
        assert_eq!(sync(&db, &path)?, 1);
        let amount = if independent { 700 } else { 600 };
        let appended = format!("{new}{}\n", count_event(900));
        fs::write(&path, &appended).unwrap();
        assert_eq!(sync(&db, &path)?, 1);
        for replay in [&old, &new, &appended] {
            clear_codex_replay_caches();
            fs::write(&path, replay).unwrap();
            assert_eq!(sync(&db, &path)?, 0);
        }
        let conn = db.conn.lock().unwrap();
        let totals: (i64,i64,i64) = conn.query_row("SELECT count(*),sum(input_tokens),sum(input_tokens=100 AND total_cost_usd='77' AND cost_multiplier='3' AND pricing_tier='custom' AND reasoning_effort='low') FROM proxy_request_logs", [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        assert_eq!(totals, (3, amount + 300, 1));
        let costs: (i64, i64) = conn.query_row("SELECT round(sum(input_cost_usd)*1000000), round(sum(total_cost_usd)*1000000) FROM proxy_request_logs WHERE model='gpt-5.4'", [], |r| Ok((r.get::<_,f64>(0)? as i64,r.get::<_,f64>(1)? as i64)))?;
        let micros = (amount + 200) * 5 / 2;
        assert_eq!(costs, (micros, micros));
        drop(conn);
        assert_eq!(db.rollup_and_prune(0)?, 3);
        for replay in [&old, &appended] {
            clear_codex_replay_caches();
            fs::write(&path, replay).unwrap();
            assert_eq!(sync(&db, &path)?, 0);
        }
        assert!(rows(&db).is_empty());
        let rolled: (i64, i64, i64) = db.conn.lock().unwrap().query_row(
            "SELECT sum(request_count), sum(input_tokens), CAST(round(sum(total_cost_usd)*1000000) AS INTEGER)
             FROM usage_daily_rollups WHERE provider_id='_codex_session'", [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        assert_eq!(rolled, (3, amount + 300, 77_000_000 + micros));
    }
    Ok(())
}

#[test]
fn legacy_conflict_does_not_backfill_or_advance() -> Result<(), AppError> {
    let dir = tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp")).unwrap();
    let path = dir.path().join(format!("rollout-2026-01-01T00-00-00-{ID}.jsonl"));
    let db = Database::memory()?;
    let meta = serde_json::json!({"type":"session_meta","payload":{"id":ID}});
    let old = format!("{meta}\n{}\n",count_event(100));
    fs::write(&path, &old).unwrap();
    assert_eq!(sync(&db,&path)?,1);
    db.conn.lock().unwrap().execute_batch("DELETE FROM session_usage_dedup;
        UPDATE session_log_sync SET reasoning_effort_synced=0;
        UPDATE proxy_request_logs SET total_cost_usd='77',reasoning_effort=NULL;")?;
    let before = rows(&db);
    let context = serde_json::json!({"type":"turn_context","payload":{"effort":"high"}});
    fs::write(&path,format!("{meta}\n{context}\n{}\n",count_event(700))).unwrap();
    assert!(sync(&db,&path).is_err());
    assert_eq!(rows(&db),before);
    assert_eq!(CodexSyncPass::load(&db)?.cursors[path.to_str().unwrap()].last_line_offset,2);
    fs::write(&path, format!("{old}{{}}\n")).unwrap();
    assert_eq!(sync(&db,&path)?,0);
    fs::write(&path,format!("{meta}\n{}\n",count_event(700))).unwrap();
    assert_eq!(sync(&db,&path)?,1);
    let amount: i64 = db.conn.lock().unwrap().query_row("SELECT sum(input_tokens) FROM proxy_request_logs", [], |r| r.get(0))?;
    assert_eq!(amount,700);
    Ok(())
}

#[test]
fn reused_response_and_late_batch_retry() -> Result<(), AppError> {
    let dir = tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp")).unwrap();
    let path = dir.path().join(format!("rollout-2026-01-01T00-00-00-{ID}.jsonl"));
    let db = Database::memory()?;
    let meta = serde_json::json!({"type":"session_meta","payload":{"id":ID}});
    let pair = |id: usize, n: usize| {
        let usage = serde_json::json!({"input_tokens":n});
        let record = serde_json::json!({"type":"token_usage_record","payload":{"response_id":format!("r{id}"),"usage":usage}});
        let count = serde_json::json!({"type":"event_msg","payload":{"type":"token_count","info":{"last_token_usage":usage}}});
        format!("{record}\n{count}\n")
    };
    fs::write(&path, format!("{meta}\n{}",pair(0,100))).unwrap();
    assert_eq!(sync(&db,&path)?,1);
    let mut replacement = format!("{meta}\n{}",pair(1,700));
    for i in 2..=1001 { replacement.push_str(&pair(i,i)); }
    fs::write(&path, &replacement).unwrap();
    db.conn.lock().unwrap().execute_batch("CREATE TRIGGER fail_last BEFORE INSERT ON proxy_request_logs WHEN NEW.input_tokens=1001 BEGIN SELECT RAISE(ABORT,'test'); END;")?;
    assert!(sync(&db,&path).is_err());
    assert_eq!(rows(&db).len(),1001);
    clear_codex_replay_caches();
    db.conn.lock().unwrap().execute_batch("DROP TRIGGER fail_last")?;
    assert_eq!(sync(&db,&path)?,1);
    replacement.push_str(&pair(1,700));
    fs::write(&path, replacement).unwrap();
    assert_eq!(sync(&db,&path)?,0);
    let sum: i64 = db.conn.lock().unwrap().query_row("SELECT sum(input_tokens) FROM proxy_request_logs", [], |r| r.get(0))?;
    assert_eq!(sum,800 + (2..=1001).sum::<i64>());
    Ok(())
}

#[test]
fn rotated_or_truncated_new_second_line_retries_after_insert_abort() -> Result<(), AppError> {
    for replace in [true, false] {
        let dir = tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp")).unwrap();
        let path = dir.path().join(format!("rollout-2026-01-01T00-00-00-{ID}.jsonl"));
        let db = Database::memory()?;
        let meta = serde_json::json!({"type":"session_meta","payload":{"id":ID}});
        let new = format!("{meta}\n{}\n", count_event(700));
        let old = format!("{meta}\n{{}}\n{{}}\n");
        let padding = new.len() - old.len() + if replace { 0 } else { 500 };
        fs::write(&path, old.replacen("{}", &format!("{{{}}}", " ".repeat(padding)), 1)).unwrap();
        assert_eq!(sync(&db, &path)?, 0);
        let original = fs::metadata(&path).unwrap();
        if replace {
            fs::rename(&path, dir.path().join("previous")).unwrap();
        }
        fs::write(&path, new).unwrap();
        if replace {
            fs::OpenOptions::new().write(true).open(&path).unwrap()
                .set_modified(original.modified().unwrap()).unwrap();
            let now = fs::metadata(&path).unwrap();
            assert_eq!(original.modified().unwrap(), now.modified().unwrap());
            assert_eq!(original.len(), now.len());
        }
        db.conn.lock().unwrap().execute_batch("CREATE TRIGGER abort_one BEFORE INSERT ON proxy_request_logs WHEN NEW.input_tokens = 700 BEGIN SELECT RAISE(ABORT,'test'); END;")?;
        for _ in 0..2 {
            assert!(sync(&db, &path).is_err());
            assert!(rows(&db).is_empty());
            let pass = CodexSyncPass::load(&db)?;
            assert_eq!(pass.cursors[path.to_str().unwrap()].last_line_offset, 3);
        }
        db.conn.lock().unwrap().execute_batch("DROP TRIGGER abort_one")?;
        assert_eq!(sync(&db, &path)?, 1);
        assert_eq!(sync(&db, &path)?, 0);
        assert_eq!(rows(&db).len(), 1);
    }
    Ok(())
}

#[test]
fn guarded_append_skips_giant_body_but_checks_interior_state() -> Result<(), AppError> {
    use std::io::{Read, Seek, SeekFrom};
    let dir = tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp")).unwrap();
    let path = dir.path().join(format!("rollout-2026-01-01T00-00-00-{ID}.jsonl"));
    let mut file = fs::File::create_new(&path).unwrap();
    writeln!(file, "{}", serde_json::json!({"type":"session_meta","payload":{"id":ID}})).unwrap();
    let pad = |file: &mut fs::File, size| {
        file.write_all(br#"{"type":"response_item","payload":{"type":"function_call_output","output":""#).unwrap();
        std::io::copy(&mut std::io::repeat(b'x').take(size), file).unwrap();
        file.write_all(b"\"}}\n").unwrap();
    };
    pad(&mut file, 90000);
    let offset = file.stream_position().unwrap();
    let history = format!("{}\n{}\n", count_event(100), r#"{"timestamp":"2026-01-01T00:00:12Z","type":"turn_context","payload":{"model":"gpt-5.4","effort":"high"}}"#);
    file.write_all(history.as_bytes()).unwrap();
    pad(&mut file, 400_000);
    let parse = |cp| parse_from_checkpoint(&path, Some(ID.to_owned()), None, cp);
    let initial = parse(None)?;
    assert!(initial.checkpoint.is_some());
    writeln!(file, "{}", count_event(200).replace("00:00:09", "00:00:19")).unwrap();
    let appended = parse(initial.checkpoint)?;
    assert_eq!(appended.token_events.len(), 1, "must not replay old events");
    assert_eq!(appended.token_events[0].delta.input, 100);
    assert!(appended.checkpoint.is_some());
    let mut cp = appended.checkpoint;
    for (old, new) in [("gpt-5.4", "gpt-5.2"), ("00:00:12", "00:00:13"), ("100", "120")] {
        file.seek(SeekFrom::Start(offset + history.find(old).unwrap() as u64)).unwrap();
        file.write_all(new.as_bytes()).unwrap();
        file.seek(SeekFrom::End(0)).unwrap();
        writeln!(file, "{{}}").unwrap();
        let rescanned = parse(cp)?;
        assert_eq!(rescanned.token_events.len(), 2, "missed {old}");
        assert_eq!(rescanned.token_events[1].model, "gpt-5.2");
        assert_eq!(rescanned.token_events[1].delta.input, if old == "100" { 80 } else { 100 });
        assert_eq!(rescanned.token_events[1].timing.as_ref().unwrap().latency_ms,
                   if old == "gpt-5.4" { 7000 } else { 6000 });
        cp = rescanned.checkpoint;
        assert!(cp.is_some());
    }
    pad(&mut file, 64 * 1024 * 1024);
    let giant = parse(cp)?;
    assert!(giant.token_events.is_empty());
    assert!(giant.checkpoint.as_ref().unwrap().guard.validation_bytes() < 128 * 1024);
    writeln!(file, "{}", count_event(310)).unwrap();
    let tail = parse(giant.checkpoint)?;
    assert_eq!(tail.token_events.len(), 1);
    assert_eq!(tail.token_events[0].delta.input, 110);
    Ok(())
}

#[test]
fn fragmented_context_budget_falls_back_without_losing_model() -> Result<(), AppError> {
    let dir = tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp")).unwrap();
    let path = dir.path().join(format!("rollout-2026-01-01T00-00-00-{ID}.jsonl"));
    let mut file = fs::File::create_new(&path).unwrap();
    writeln!(file, "{}", serde_json::json!({"type":"session_meta","payload":{"id":ID}})).unwrap();
    writeln!(file, "{}", count_event(100)).unwrap();
    writeln!(file, "{}", " ".repeat(70000)).unwrap();
    for _ in 0..300 {
        writeln!(file, "{{}}\n{}", serde_json::json!({"type":"turn_context","payload":{"model":"gpt-5.2"}})).unwrap();
    }
    let parsed = parse_from_checkpoint(&path, Some(ID.to_owned()), None, None)?;
    assert!(parsed.checkpoint.is_none());
    writeln!(file, "{}", count_event(230)).unwrap();
    let full = parse_from_checkpoint(&path, Some(ID.to_owned()), None, parsed.checkpoint)?;
    assert_eq!(full.token_events.len(), 2);
    assert_eq!(full.token_events[1].model, "gpt-5.2");
    assert_eq!(full.token_events[1].delta.input, 130);
    Ok(())
}

#[test]
fn failed_middle_insert_rolls_back_batch_and_retries_once() -> Result<(), AppError> {
    let dir = tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp")).unwrap();
    let path = dir.path().join(format!("rollout-2026-01-01T00-00-00-{ID}.jsonl"));
    let db = Database::memory()?;
    let mut file = fs::File::create_new(&path).unwrap();
    writeln!(file, "{}", serde_json::json!({"type":"session_meta","payload":{"id":ID}})).unwrap();
    writeln!(file, "{}", count_event(100)).unwrap();
    assert_eq!(sync(&db, &path)?, 1);
    let before = rows(&db);
    for total in [300, 600, 1000] {
        writeln!(file, "{}", count_event(total)).unwrap();
    }
    db.conn.lock().unwrap().execute_batch("CREATE TRIGGER abort_middle BEFORE INSERT ON proxy_request_logs WHEN NEW.input_tokens = 300 BEGIN SELECT RAISE(ABORT,'middle'); END;")?;
    assert!(sync(&db, &path).is_err());
    assert_eq!(rows(&db), before);
    assert_eq!(CodexSyncPass::load(&db)?.cursors[path.to_str().unwrap()].last_line_offset, 2);
    db.conn.lock().unwrap().execute_batch("DROP TRIGGER abort_middle")?;
    db.conn.lock().unwrap().execute_batch("CREATE TRIGGER ignore_middle BEFORE INSERT ON proxy_request_logs WHEN NEW.input_tokens = 300 BEGIN SELECT RAISE(IGNORE); END;")?;
    assert!(sync(&db, &path).is_err());
    assert_eq!(rows(&db), before);
    assert_eq!(CodexSyncPass::load(&db)?.cursors[path.to_str().unwrap()].last_line_offset, 2);
    db.conn.lock().unwrap().execute_batch("DROP TRIGGER ignore_middle")?;
    assert_eq!(sync(&db, &path)?, 3);
    assert_eq!(sync(&db, &path)?, 0);
    assert_eq!(rows(&db).len(), 4);
    Ok(())
}

#[test]
fn damaged_lines_do_not_hide_next_billable_record() -> Result<(), AppError> {
    let dir = tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp")).unwrap();
    let path = dir.path().join(format!("rollout-2026-01-01T00-00-00-{ID}.jsonl"));
    let db = Database::memory()?;
    let mut file = fs::File::create_new(&path).unwrap();
    writeln!(file, "{}", serde_json::json!({"type":"session_meta","payload":{"id":ID}})).unwrap();
    for byte in [0, b'9'] {
        file.write_all(&vec![byte; 300_000]).unwrap();
        file.write_all(b"\r\n").unwrap();
    }
    writeln!(file, "{}", count_event(777)).unwrap();
    assert_eq!(sync(&db, &path)?, 1);
    let pass = CodexSyncPass::load(&db)?;
    let cursor = &pass.cursors[path.to_str().unwrap()];
    assert_eq!(cursor.last_line_offset, 4);
    assert_eq!(cursor.last_byte_offset, Some(file.metadata().unwrap().len() as i64));
    assert_eq!(sync(&db, &path)?, 0);
    assert_eq!(rows(&db).len(), 1);
    Ok(())
}

fn priced_count(last: Option<u32>, total: Option<u32>, response: Option<&str>) -> String {
    let mut info = serde_json::json!({"model":"gpt-5.4"});
    let mut lines = String::new();
    if let Some(n) = last {
        let usage = serde_json::json!({"input_tokens":n});
        if let Some(id) = response {
            let record = serde_json::json!({"type":"token_usage_record","payload":{"response_id":id,"usage":usage}});
            lines.push_str(&format!("{record}\n"));
        }
        info["last_token_usage"] = usage;
    }
    if let Some(n) = total {
        info["total_token_usage"] = serde_json::json!({"input_tokens":n});
    }
    let count = serde_json::json!({"timestamp":"2026-01-01T00:00:09Z","type":"event_msg","payload":{"type":"token_count","info":info}});
    format!("{lines}{count}\n")
}

fn check_chain(first: String, next: String, rotate: bool, expected: i64) -> Result<(), AppError> {
    let dir = tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp")).unwrap();
    let path = dir.path().join(format!("rollout-2026-01-01T00-00-00-{ID}.jsonl"));
    let db = Database::memory()?;
    let meta = serde_json::json!({"type":"session_meta","payload":{"id":ID}});
    let old = format!("{meta}\n{first}");
    fs::write(&path, &old).unwrap();
    assert_eq!(sync(&db, &path)?, 1);
    if rotate {
        clear_codex_replay_caches();
        fs::rename(&path, dir.path().join("old")).unwrap();
        fs::write(&path, format!("{meta}\n{next}")).unwrap();
    } else {
        write!(fs::OpenOptions::new().append(true).open(&path).unwrap(), "{next}").unwrap();
    }
    assert_eq!(sync(&db, &path)?, 1);
    for replay in [&old, &format!("{old}{next}")] {
        clear_codex_replay_caches();
        fs::write(&path, replay).unwrap();
        assert_eq!(sync(&db, &path)?, 0);
    }
    let bill: (i64,i64,i64,i64) = db.conn.lock().unwrap().query_row(
        "SELECT count(*),sum(input_tokens),CAST(round(sum(input_cost_usd)*1e6) AS INTEGER),
         CAST(round(sum(total_cost_usd)*1e6) AS INTEGER) FROM proxy_request_logs", [],
        |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
    assert_eq!(bill, (2, expected, expected*5/2, expected*5/2));
    Ok(())
}

#[test]
fn equal_last_append() -> Result<(), AppError> {
    for rotate in [false, true] {
        check_chain(priced_count(Some(100), Some(100), None),
                    priced_count(Some(100), Some(200), None), rotate, 200)?;
    }
    Ok(())
}

#[test]
fn duplicate_slot_replaced() -> Result<(), AppError> {
    let a = priced_count(Some(100),None,Some("r1"));
    let b = priced_count(Some(700),None,Some("r2"));
    check_chain(a.repeat(2), format!("{a}{b}"), true, 800)
}

#[test]
fn pruned_ordinal_without_receipts_is_not_a_duplicate_slot() -> Result<(), AppError> {
    let dir = tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp")).unwrap();
    let path = dir.path().join(format!("rollout-2026-01-01T00-00-00-{ID}.jsonl"));
    let db = Database::memory()?;
    let meta = serde_json::json!({"type":"session_meta","payload":{"id":ID}});
    let a = priced_count(Some(100), None, Some("r1"));
    let b = priced_count(Some(700), None, Some("r2"));
    fs::write(&path, format!("{meta}\n{a}{b}")).unwrap();
    assert_eq!(sync(&db, &path)?, 2);
    assert_eq!(db.rollup_and_prune(0)?, 2);
    db.conn.lock().unwrap().execute_batch("DELETE FROM session_usage_dedup")?;
    clear_codex_replay_caches();
    fs::rename(&path, dir.path().join("old")).unwrap();
    fs::write(&path, format!("{meta}\n{a}{b}{{}}\n")).unwrap();
    assert_eq!(sync(&db, &path)?, 0);
    assert!(rows(&db).is_empty());
    let bill: (i64,i64,i64) = db.conn.lock().unwrap().query_row(
        "SELECT sum(request_count),sum(input_tokens),CAST(round(sum(total_cost_usd)*1e6) AS INTEGER)
         FROM usage_daily_rollups", [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    assert_eq!(bill, (2,800,2000));
    Ok(())
}

#[test]
fn mixed_last_total() -> Result<(), AppError> {
    for rotate in [false, true] {
        check_chain(priced_count(Some(100),None,None), priced_count(None,Some(700),None), rotate, 700)?;
        let a = priced_count(Some(100), None, Some("r1"));
        check_chain(a.repeat(2), priced_count(None, Some(700), None), rotate, 700)?;
    }
    // A distinct rate-limit lane cannot use the previous lane's last as a baseline.
    let other = priced_count(None, Some(700), None).replace(
        "\"type\":\"token_count\"", "\"type\":\"token_count\",\"rate_limits\":{\"limit_id\":\"other\"}");
    check_chain(priced_count(Some(100), None, None), other, false, 800)?;
    Ok(())
}

#[test]
fn rotated_then_equal_last_with_advancing_totals() -> Result<(), AppError> {
    for same_time in [false, true] {
        let dir = tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp")).unwrap();
        let path = dir.path().join(format!("rollout-2026-01-01T00-00-00-{ID}.jsonl"));
        let db = Database::memory()?;
        let meta = serde_json::json!({"type":"session_meta","payload":{"id":ID}});
        let event = |total: u32, second: u8| {
            let mut v: serde_json::Value = serde_json::from_str(&count_event(total)).unwrap();
            v["timestamp"] = format!("2026-01-01T00:00:{second:02}Z").into();
            v["payload"]["info"]["model"] = "gpt-5.4".into();
            if total > 700 {
                v["payload"]["info"]["last_token_usage"] = serde_json::json!({"input_tokens":200});
            }
            v
        };
        fs::write(&path, format!("{meta}\n{}\n", event(100, 1))).unwrap();
        assert_eq!(sync(&db, &path)?, 1);
        fs::rename(&path, dir.path().join("old")).unwrap();
        fs::write(&path, format!("{meta}\n{}\n", event(700, 2))).unwrap();
        assert_eq!(sync(&db, &path)?, 1);
        let append = |v| {
            writeln!(fs::OpenOptions::new().append(true).open(&path).unwrap(), "{v}").unwrap();
            sync(&db, &path)
        };
        assert_eq!(append(event(900, 3))?, 1);
        let added = append(event(1100, if same_time { 3 } else { 4 }))?;
        clear_codex_replay_caches();
        let replay = sync(&db, &path)?;
        let bill: (i64, i64, i64, i64) = db.conn.lock().unwrap().query_row(
            "SELECT count(*),sum(input_tokens),CAST(round(sum(input_cost_usd)*1e6) AS INTEGER),
             CAST(round(sum(total_cost_usd)*1e6) AS INTEGER) FROM proxy_request_logs", [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
        assert_eq!((added, replay, bill), (1, 0, (4, 1100, 2750, 2750)), "same_time={same_time}");
    }
    Ok(())
}

#[test]
fn rotated_delta_paid_by_proxy_then_pruned_and_appended() -> Result<(), AppError> {
    let dir = tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp")).unwrap();
    let path = dir.path().join(format!("rollout-2026-01-01T00-00-00-{ID}.jsonl"));
    let db = Database::memory()?;
    let meta = serde_json::json!({"type":"session_meta","payload":{"id":ID}});
    let event = |total| {
        let mut v: serde_json::Value = serde_json::from_str(&count_event(total)).unwrap();
        v["payload"]["info"]["model"] = "gpt-5.4".into();
        v
    };
    fs::write(&path, format!("{meta}\n{}\n", event(100))).unwrap();
    assert_eq!(sync(&db, &path)?, 1);
    db.conn.lock().unwrap().execute_batch(
        "INSERT INTO proxy_request_logs (request_id,provider_id,app_type,model,request_model,
         input_tokens,output_tokens,cache_read_tokens,cache_creation_tokens,total_cost_usd,
         latency_ms,status_code,created_at,data_source) VALUES ('paid','synthetic','codex',
         'gpt-5.4','gpt-5.4',600,0,0,0,'0.008',100,200,1767225609,'proxy');")?;
    fs::rename(&path, dir.path().join("old")).unwrap();
    fs::write(&path, format!("{meta}\n{}\n", event(700))).unwrap();
    assert_eq!(sync(&db, &path)?, 0);
    assert_eq!(db.rollup_and_prune(0)?, 2);
    clear_codex_replay_caches();
    writeln!(fs::OpenOptions::new().append(true).open(&path).unwrap(), "{}", event(900)).unwrap();
    assert_eq!(sync(&db, &path)?, 1);
    let bill: (i64, i64, i64, i64) = db.conn.lock().unwrap().query_row(
        "SELECT sum(n),sum(input_tokens),CAST(round(sum(total_cost_usd)*1e6) AS INTEGER),sum(live) FROM (
         SELECT request_count n,input_tokens,total_cost_usd,0 live FROM usage_daily_rollups UNION ALL
         SELECT 1,input_tokens,total_cost_usd,input_tokens FROM proxy_request_logs)", [],
        |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
    assert_eq!(bill, (3, 900, 8750, 200));
    Ok(())
}
