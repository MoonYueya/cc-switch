//! A rollout ordinal is a storage address, not an event identity. Keep the
//! evidence in the existing retention-safe ledger, in the same transaction as
//! the bill (also when a matching proxy request already paid for the event).
use super::*;
use rusqlite::{Connection, OptionalExtension};

fn receipt(conn: &Connection, id: &str) -> Result<Option<String>, AppError> {
    Ok(conn.prepare_cached("SELECT semantic_id FROM session_usage_dedup WHERE data_source='codex_session' AND request_id=?1")?
        .query_row([id], |r| r.get(0)).optional()?)
}

fn identity(root: &str, event: &ParsedTokenEvent) -> Option<String> {
    if let Some(response) = &event.response_id {
        return Some(format!("{root}:response:{response}"));
    }
    if !event.exact {
        let t = event.total.as_ref()?;
        return Some(format!(
            "{root}:total:{}:{}:{}:{}",
            t.input, t.cached_input, t.cache_write_input, t.output
        ));
    }
    // Never use the wall-clock fallback used for created_at as identity.
    let time = match event.timestamp.as_deref().and_then(|s| DateTime::parse_from_rfc3339(s).ok()) {
        Some(ts) => ts.to_utc().to_rfc3339(),
        None if event.total.is_some() => "snapshot".to_string(),
        None => return None,
    };
    let d = &event.delta;
    let mut key = format!(
        "{root}:last:{}:{}:{}:{}:{}",
        time,
        d.input,
        d.cached_input,
        d.cache_write_input,
        d.output
    );
    // Equal per-request counters at the same clock tick are not necessarily
    // replays. Keep the full snapshot, including after an ordinal rewrite.
    if let Some(t) = &event.total {
        key.push_str(&format!(":total:{}:{}:{}:{}", t.input, t.cached_input, t.cache_write_input, t.output));
    }
    Some(key)
}

pub(super) fn matches_history(
    conn: &Connection,
    root: &str,
    id: &str,
    event: &ParsedTokenEvent,
) -> Result<bool, AppError> {
    if let Some(saved) = receipt(conn, id)? {
        if identity(root, event).as_deref() != Some(&saved) {
            return Ok(false);
        }
    }
    let Some(ts) = event
        .timestamp
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
    else {
        return Ok(false);
    };
    let d = &event.delta;
    Ok(conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM proxy_request_logs WHERE request_id=?1 AND data_source='codex_session' AND model=?2 AND created_at=?3 AND input_tokens=?4 AND output_tokens=?5 AND cache_read_tokens=?6 AND cache_creation_tokens=?7)")?
        .query_row(rusqlite::params![id,event.model,ts.timestamp(),d.input,d.output,d.cached_input,d.cache_write_input], |r| r.get(0))?)
}

// Preserve the original high-water JSON fields. A last-only token_count is
// evidence of paid usage, not a snapshot. Keep its projected floor separate
// so it cannot consume another rate-limit lane or an unmatched usage record.
#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Baseline {
    #[serde(flatten)]
    high: CumulativeTokens,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    floors: std::collections::BTreeMap<String, CumulativeTokens>,
}

impl Baseline {
    fn covered(&self, lane: &str) -> CumulativeTokens {
        let mut covered = self.high.clone();
        if let Some(floor) = self.floors.get(lane) {
            update_high_water(&mut covered, floor);
        }
        covered
    }

    fn record_last(&mut self, lane: &str, delta: DeltaTokens) {
        let mut floor = self.covered(lane);
        floor.input = floor.input.saturating_add(delta.input.into());
        floor.output = floor.output.saturating_add(delta.output.into());
        floor.cached_input = floor.cached_input.saturating_add(delta.cached_input.into());
        floor.cache_write_input = floor.cache_write_input.saturating_add(delta.cache_write_input.into());
        self.floors.insert(lane.to_owned(), floor);
    }
}

pub(super) struct Batch {
    key: String,
    high: Option<Baseline>,
}

impl Batch {
    pub(super) fn load(conn: &Connection, root: &str) -> Result<Self, AppError> {
        let key = format!("{CODEX_THREAD_REQUEST_ID_PREFIX}:{root}:high");
        let high = receipt(conn, &key)?
            .map(|s| serde_json::from_str(&s))
            .transpose()
            .map_err(|e| AppError::Database(format!("Codex 累计基线损坏: {e}")))?;
        Ok(Self { key, high })
    }

    pub(super) fn save(self, conn: &Connection) -> Result<(), AppError> {
        if let Some(high) = self.high {
            let value =
                serde_json::to_string(&high).map_err(|e| AppError::Database(e.to_string()))?;
            conn.prepare_cached(
                "INSERT INTO session_usage_dedup(data_source, request_id, semantic_id)
                 VALUES('codex_session',?1,?2)
                 ON CONFLICT(data_source,request_id) DO UPDATE SET semantic_id=excluded.semantic_id
                 WHERE semantic_id<>excluded.semantic_id",
            )?
            .execute([self.key, value])?;
        }
        Ok(())
    }

    pub(super) fn claim(
        &mut self,
        conn: &Connection,
        root: &str,
        event: &ParsedTokenEvent,
        suffix: &str,
        behind_cursor: bool,
    ) -> Result<Option<(String, DeltaTokens)>, AppError> {
        let mut id = format!("{CODEX_THREAD_REQUEST_ID_PREFIX}:{root}:{suffix}");
        let saved = receipt(conn, &id)?;
        // A legacy ordinal or an inherited line barrier is not evidence that
        // a missing detail (possibly rolled up) can safely be billed again.
        let legacy =
            saved.is_none() && super::super::usage_stats::proxy_request_id_exists(conn, &id)?;
        if saved.is_none() && behind_cursor && !legacy {
            return Ok(None);
        }
        if legacy && !matches_history(conn, root, &id, event)? {
            // No original snapshot or reliable per-request identity survives.
            // Do not move the local cursor past an unresolved collision.
            return Err(AppError::Config("Codex 历史序号冲突且缺少原始快照".into()));
        }
        let semantic = identity(root, event);
        // An in-place correction of a snapshot is not another request. Only
        // apply this test at the SAME occupied ordinal, with identical time
        // and last, when the advance cannot even cover another such request.
        // Still remember the corrected snapshot and advance the high water.
        let mut correction = false;
        let mut old_key = None;
        if event.exact && event.response_id.is_none() {
            if let (Some(total), Some(b), Some((prefix, _))) = (
                event.total.as_ref(),
                self.high.as_ref(),
                semantic.as_deref().and_then(|s| s.rsplit_once(":total:")),
            ) {
                let advance = compute_delta(&Some(b.high.clone()), total);
                correction = saved.as_deref().is_some_and(|s| {
                    s.rsplit_once(":total:").map_or(s, |(last, _)| last) == prefix
                }) && (advance.input < event.delta.input || advance.output < event.delta.output);
                // Older receipts had no total. Only accept that weaker
                // identity within the previously observed high water.
                if advance.is_zero() && advance.cache_write_input == 0 {
                    old_key = Some(prefix.to_owned());
                }
            }
        }
        let occupied = saved.is_some();
        let lane = event.snapshot_source.as_deref().unwrap_or_default();
        let mut delta = event.delta;
        if let Some(total) = &event.total {
            if !event.exact {
                if occupied && self.high.is_none() {
                    return Err(AppError::Config("Codex 序号冲突且缺少累计基线".into()));
                }
                // Never exceed the parser's delta (parent or previous page).
                let baseline = self.high.as_ref().map(|b| b.covered(lane));
                let remaining = compute_delta(&baseline, total);
                delta.input = delta.input.min(remaining.input);
                delta.output = delta.output.min(remaining.output);
                delta.cached_input = delta.cached_input.min(remaining.cached_input).min(delta.input);
                delta.cache_write_input = delta.cache_write_input.min(remaining.cache_write_input)
                    .min(delta.input - delta.cached_input);
            }
            let baseline = self.high.get_or_insert_with(Default::default);
            update_high_water(&mut baseline.high, total);
            // A smaller snapshot cannot establish a counter reset. Retain
            // coverage until the observed cumulative counters catch up.
            if baseline.floors.contains_key(lane) && baseline.covered(lane) == baseline.high {
                baseline.floors.remove(lane);
            }
        }
        // An untimed last-only record can prove a replay at its own ordinal,
        // not a new charge. Keep its counters to detect ambiguous rewrites.
        let fallback = || {
            let d = &event.delta;
            format!(
                "{root}:untimed:{suffix}:{}:{}:{}:{}",
                d.input, d.cached_input, d.cache_write_input, d.output
            )
        };
        if let Some(old) = saved {
            if semantic.as_ref() == Some(&old) || (semantic.is_none() && old == fallback()) {
                return Ok(None);
            }
            let Some(key) = semantic
                .as_ref()
                .filter(|_| !old.starts_with(&format!("{root}:untimed:")))
            else {
                return Err(AppError::Config("Codex 序号冲突且缺少请求标识".into()));
            };
            id = format!("{CODEX_THREAD_REQUEST_ID_PREFIX}:{key}");
        }
        let key = semantic.unwrap_or_else(fallback);
        let duplicate = conn
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM session_usage_dedup
             WHERE data_source='codex_session' AND semantic_id IN (?1,?2))",
            )?
            .query_row(rusqlite::params![key, old_key], |r| r.get::<_, bool>(0))?;
        // Even a duplicate consumed an ordinal. Save its alias in the same
        // transaction as the cursor; never infer an alias from a missing row.
        if duplicate && occupied {
            return Ok(None);
        }
        let changed = conn
            .prepare_cached(
                "INSERT INTO session_usage_dedup(data_source,request_id,semantic_id,has_entry_id)
             VALUES('codex_session',?1,?2,?3)",
            )?
            .execute(rusqlite::params![id, key, event.response_id.is_some()])?;
        if changed != 1 {
            return Err(AppError::Database("未能保存 Codex 去重收据".into()));
        }
        if duplicate || correction || delta.is_zero() {
            return Ok(None);
        }
        if event.total.is_none() && event.event_index.is_some() {
            self.high.get_or_insert_with(Default::default).record_last(lane, delta);
        }
        Ok((!legacy).then_some((id, delta)))
    }
}
