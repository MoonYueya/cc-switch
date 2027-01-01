use super::*;
use sha2::{Digest, Sha256};
use std::io::{BufRead, Read, Seek, SeekFrom};

// Keep the pricing version as the first component; older cursors have no identity.
// Unlike the in-memory parser, this witness must survive failed inserts and eviction.
pub(super) fn cursor_state(stamp: Option<ParentFileStamp>) -> String {
    let version = reprice::VERSION;
    if let Some(stamp) = stamp {
        #[cfg(unix)]
        return format!("{version}|{}:{}", stamp.device, stamp.inode);
        #[cfg(windows)]
        if let Some((volume, id)) = stamp.identity {
            return format!("{version}|{volume}:{id:x?}");
        }
    }
    version.to_owned()
}

// Hash only bytes consumed by this scan, before projecting large records. Never
// bind parsed state to a second read of a potentially different file revision.
const MAX_BYTES: usize = 256 * 1024;
const MAX_RANGES: usize = 256;

#[derive(Debug)]
struct Range {
    start: u64,
    len: usize,
    hash: Sha256,
}

#[derive(Default, Debug)]
pub(super) struct Guard {
    ranges: Vec<Range>,
    used: usize,
    disabled: bool,
}

impl Guard {
    fn retain(&mut self, start: u64, raw: &[u8]) {
        if self.disabled { return; }
        if raw.len() > MAX_BYTES - self.used {
            self.disabled = true;
            return;
        }
        if !self.ranges.last().is_some_and(|r| r.start + r.len as u64 == start) {
            if self.ranges.len() >= MAX_RANGES {
                self.disabled = true;
                return;
            }
            self.ranges.push(Range { start, len: 0, hash: Default::default() });
        }
        let range = self.ranges.last_mut().unwrap();
        range.hash.update(raw);
        range.len += raw.len();
        self.used += raw.len();
    }

    #[cfg(test)]
    pub fn validation_bytes(&self) -> usize {
        self.ranges.iter().map(|r| r.len).sum()
    }

    fn matches(&self, file: &mut fs::File) -> std::io::Result<bool> {
        let mut buf = Vec::new();
        for range in &self.ranges {
            file.seek(SeekFrom::Start(range.start))?;
            buf.resize(range.len, 0);
            file.read_exact(&mut buf)?;
            if Sha256::digest(&buf) != range.hash.clone().finalize() { return Ok(false); }
        }
        Ok(true)
    }

    // Append-only contract: verify the short prefix and every known state input.
    // No sublinear reader can rule out an ignored body becoming a new event, or
    // arbitrary changes to line structure inside skipped spans.
    pub fn observe(&mut self, start: u64, n: usize, raw: &[u8], line: &str,
                   timing: &Option<(i64, TimingLine)>, usage: bool) {
        if self.disabled { return; }
        if !usage && timing.is_none() {
            let prefix = (line_reader::SMALL as u64).saturating_sub(start) as usize;
            if prefix != 0 { self.retain(start, &raw[..prefix.min(raw.len())]); }
        } else if n == raw.len() {
            self.retain(start, raw);
        } else if usage {
            self.disabled = true;
        } else if timing.is_some() {
            // A giant tool output may still set the timer. Only skip its body
            // if the original compact envelope alone explains that timing.
            let head = &raw[..LINE_HEAD_BYTES];
            let kind = std::str::from_utf8(head).ok().and_then(classify_timing_line);
            if &kind == timing && line.contains("\"response_item\"") {
                self.retain(start, head);
            } else {
                self.disabled = true;
            }
        }
    }
}

// read_record projects at SMALL, so replay the bounded raw buffer only on that
// path. For ordinary lines the parser and guard share the same bytes.
pub(super) fn read(reader: &mut impl BufRead, raw: &mut Vec<u8>, projected: &mut Vec<u8>) -> std::io::Result<usize> {
    raw.clear();
    let n = reader.by_ref().take(MAX_BYTES as u64).read_until(b'\n', raw)?;
    if n < line_reader::SMALL { return Ok(n); }
    read_record(&mut raw.as_slice().chain(reader), projected)
}

/// Only unparented, single-page rollouts with verified metadata are eligible.
/// The SQL cursor alone cannot recover these fields after a restart.
#[derive(Debug)]
pub(super) struct Checkpoint {
    pub stamp: ParentFileStamp,
    pub guard: Guard,
    pub line: i64,
    pub boundary: i64,
    pub root_timestamp: Option<DateTime<Utc>>,
    pub model: String,
    pub speed: SpeedTier,
    pub effort: Option<String>,
    pub timer: RequestTimer,
    pub high_water: Option<CumulativeTokens>,
    pub sources: HashMap<Option<String>, TokenUsageSignature>,
    pub previous: Option<TokenUsageSignature>,
    pub index: u32,
    pub pending: Option<PendingUsageRecord>,
}

fn same_file(old: &ParentFileStamp, new: &ParentFileStamp) -> bool {
    #[cfg(windows)]
    { old.identity.is_some() && old.identity == new.identity }
    #[cfg(unix)]
    { old.device == new.device && old.inode == new.inode }
    #[cfg(not(any(windows,unix)))]
    { false }
}

impl Checkpoint {
    pub fn resume(self, file: &mut fs::File, stamp: &ParentFileStamp) -> Option<Self> {
        if same_file(&self.stamp, stamp) && stamp.size > self.stamp.size
            && stamp.modified_nanos >= self.stamp.modified_nanos
            && self.guard.matches(file).ok()? {
            Some(self)
        } else { None }
    }

    pub fn checked(self, file: fs::File) -> Option<Self> {
        if self.guard.disabled || !same_file(&self.stamp, &self.stamp) || self.sources.len() > 32
            || self.sources.capacity() > 128 || self.sources.keys().flatten().any(|k| k.capacity() > 256)
            || self.model.capacity() > 512 || self.effort.as_ref().is_some_and(|s| s.capacity() > 256)
            || self.pending.as_ref().is_some_and(|p| p.key.capacity() > 512 || p.model.capacity() > 512
                || p.timestamp.as_ref().is_some_and(|s| s.capacity() > 128)
                || p.reasoning_effort.as_ref().is_some_and(|s| s.capacity() > 256)) {
            return None;
        }
        (ParentFileStamp::from_file(&file)? == self.stamp).then_some(self)
    }
}

pub(super) fn publish(path: &Path, parsed: ParsedCodexFile, modified: i64) {
    if let Some(entry) = parsed.checkpoint.filter(|c| c.stamp.modified_nanos == modified) {
        if let Ok(mut cache) = replay_caches().lock() {
            cache.checkpoints.insert(path.to_owned(), entry);
            evict_excess_entries(&mut cache.checkpoints, 128, |c| c.stamp.modified_nanos);
        }
    }
}
