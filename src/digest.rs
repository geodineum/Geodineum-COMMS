//! Anti-mailstorm coalescing & digest queue (ValKey-backed).
//!
//! Absorbs sudden bursts of similar outbound notifications (e.g., grant sweeps,
//! watch alerts, repeated operational failures) into a single structured digest
//! while guaranteeing strict 0 ms pass-through for transactional auth/OTP
//! messages, critical priority=1 alerts, and `dispatch.immediate == true`.
//!
//! ValKey keyspace:
//!   `{<site_id>}:comms:messages:digest:meta:<hash>`  (Hash: bucket metadata & due timestamp)
//!   `{<site_id>}:comms:messages:digest:items:<hash>` (List: JSON-encoded `QueuedDigestItem`s)
//!   `{<site_id>}:comms:messages:digest:ids:<hash>`   (Set: deduplicated message IDs in bucket)
//!
//! Every key sits under `~*:comms:messages:*` (already granted R/W to
//! `geodineum_comms` in both `Geodineum/install.sh` and `scripts/setup-acl-user.sh`)
//! and uses only allowlisted commands (`HSET`, `HSETNX`, `HGETALL`, `RPUSH`,
//! `LRANGE`, `LLEN`, `SADD`, `DEL`, `EXPIRE`, `SCAN`).

use chrono::{DateTime, TimeZone, Utc};
use once_cell::sync::Lazy;
use redis::aio::MultiplexedConnection;
use regex::Regex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use tracing::{debug, info, warn};

use crate::channels::{CommsMessage, DispatchInfo, DispatchStatus, MessageContent};
use crate::config::DigestConfig;
use crate::error::{CommsError, Result};

/// Default ValKey key prefix under `{<site_id>}:<prefix>:*`.
/// Lives inside `~*:comms:messages:*`, which is already granted R/W to
/// `geodineum_comms` without any ACL change.
pub const DEFAULT_DIGEST_KEY_PREFIX: &str = "comms:messages:digest";

/// Transactional auth/OTP message types that MUST ALWAYS bypass the digest
/// buffer with 0 ms added latency.
pub const IMMEDIATE_MESSAGE_TYPES: &[&str] = &[
    "login",
    "otp",
    "verification",
    "passkey",
    "password_reset",
    "2fa",
    "mfa",
    "magic_link",
];

/// Maximum body size (bytes) for a synthesized multi-item digest before
/// remaining items are summarized as `… and M more unique items`.
const MAX_DIGEST_BODY_BYTES: usize = 16 * 1024;
/// Maximum non-empty summary lines rendered per unique entry in a digest
/// (actionable CLI lines are always preserved beyond this cap).
const MAX_LINES_PER_UNIQUE_ITEM: usize = 10;
/// Maximum character length for any single non-CLI line in a digest item.
const MAX_LINE_CHARS: usize = 240;

static RE_ISO_TS: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"\b\d{4}-\d{2}-\d{2}[t ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:z|[+-]\d{2}:?\d{2})?\b")
        .expect("RE_ISO_TS compile failed")
});
static RE_DATE: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"\b\d{4}-\d{2}-\d{2}\b").expect("RE_DATE compile failed"));
static RE_TIME: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"\b\d{2}:\d{2}(?::\d{2})?\b").expect("RE_TIME compile failed"));
static RE_UUID: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b")
        .expect("RE_UUID compile failed")
});
static RE_PREFIXED_ID: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"\b([a-z]{1,12}-)\d[\da-z_-]*\b").expect("RE_PREFIXED_ID compile failed")
});
static RE_HEX_TOKEN: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"\b[0-9a-f]{8,}\b").expect("RE_HEX_TOKEN compile failed"));
static RE_IPV4: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"\b\d{1,3}(?:\.\d{1,3}){3}\b").expect("RE_IPV4 compile failed")
});
static RE_NUMBER: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"#?\d+(?:\.\d+)?").expect("RE_NUMBER compile failed"));
static RE_WHITESPACE: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"\s+").expect("RE_WHITESPACE compile failed"));

/// Returns `true` if `message` MUST bypass the digest queue and dispatch
/// immediately with 0 ms added latency.
pub fn should_bypass(message: &CommsMessage, config: &DigestConfig) -> bool {
    // 0s window disables coalescing globally.
    if !config.is_enabled() {
        return true;
    }

    // Critical emergency priority (priority == 1, or 0) always bypasses.
    if message.priority <= 1 {
        return true;
    }

    // Explicit `dispatch.immediate == true` always bypasses.
    if message.dispatch.as_ref().is_some_and(|d| d.immediate) {
        return true;
    }

    // Also honor `metadata.immediate == true` if a producer sets it there.
    if message
        .metadata
        .get("immediate")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
    {
        return true;
    }

    // Transactional auth/OTP message types always bypass.
    let msg_type = message.message_type.trim().to_ascii_lowercase();
    if IMMEDIATE_MESSAGE_TYPES.contains(&msg_type.as_str()) {
        return true;
    }

    // Record-only sentinel channels never emit external mail/alerts — no reason to buffer.
    if let Some(ref dispatch) = message.dispatch {
        if !dispatch.channels.is_empty()
            && dispatch
                .channels
                .iter()
                .all(|c| matches!(c.as_str(), "record" | "log" | "none"))
        {
            return true;
        }
    }

    false
}

/// Normalize a subject line so bursts of similar messages with varying request
/// IDs, timestamps, UUIDs, IPv4 addresses, hex hashes, or numeric counters map
/// to the same deterministic fingerprint (e.g., `gr-123456-789` -> `gr-*`).
pub fn normalize_subject(subject: &str) -> String {
    let trimmed = subject.trim();
    if trimmed.is_empty() {
        return "(no-subject)".to_string();
    }

    let s = trimmed.to_ascii_lowercase();
    let s = RE_ISO_TS.replace_all(&s, "<ts>");
    let s = RE_DATE.replace_all(&s, "<date>");
    let s = RE_TIME.replace_all(&s, "<time>");
    let s = RE_UUID.replace_all(&s, "<uuid>");
    let s = RE_PREFIXED_ID.replace_all(&s, "${1}*");
    // Only collapse >=8-char hex tokens that contain at least one ASCII digit
    // so ordinary English words like "feedback" or "deadline" stay intact.
    let s = RE_HEX_TOKEN.replace_all(&s, |caps: &regex::Captures<'_>| {
        let tok = &caps[0];
        if tok.bytes().any(|b| b.is_ascii_digit()) {
            "<hex>".to_string()
        } else {
            tok.to_string()
        }
    });
    let s = RE_IPV4.replace_all(&s, "<ip>");
    let s = RE_NUMBER.replace_all(&s, "*");
    let s = RE_WHITESPACE.replace_all(&s, " ");
    s.trim().to_string()
}

/// Extract an explicit `digest_group` hint from `dispatch.digest_group`
/// (preferred) or `metadata.digest_group` (fallback).
pub fn extract_digest_group(message: &CommsMessage) -> Option<String> {
    message
        .dispatch
        .as_ref()
        .and_then(|d| d.digest_group.as_deref())
        .or_else(|| {
            message
                .metadata
                .get("digest_group")
                .and_then(|v| v.as_str())
        })
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Deterministic grouping key for a digest bucket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketKey {
    pub site_id: String,
    pub environment: String,
    pub message_type: String,
    pub explicit_group: Option<String>,
    pub group_label: String,
    pub hash: String,
}

impl BucketKey {
    /// Compute the deterministic bucket key for a message:
    /// `(site_id, environment, message_type, digest_group_or_normalized_subject_fp, target_scope)`
    ///
    /// Including `environment`, addressed `to` target, and explicit `dispatch.channels`
    /// guarantees staging/prod messages, different addressed recipients, and
    /// channel-restricted sends can never bleed into each other.
    pub fn for_message(message: &CommsMessage) -> Self {
        let explicit_group = extract_digest_group(message);
        let group_label = match explicit_group.as_deref() {
            Some(g) => format!("group:{}", g.to_ascii_lowercase()),
            None => {
                let norm = normalize_subject(message.content.subject.as_deref().unwrap_or(""));
                format!("subj:{}", norm)
            }
        };

        let to_scope = match &message.to {
            None => "to:default".to_string(),
            Some(t) if t.operator => "to:operator".to_string(),
            Some(t) if t.telegram.is_some() => {
                format!("to:tg:{}", t.telegram.as_deref().unwrap_or(""))
            }
            Some(t) => format!("to:email:{}", t.email.trim().to_ascii_lowercase()),
        };

        let mut channels = message
            .dispatch
            .as_ref()
            .map(|d| d.channels.clone())
            .unwrap_or_default();
        channels.sort_unstable();
        channels.dedup();
        let channels_scope = channels.join(",");

        let canonical = format!(
            "{}\0{}\0{}\0{}\0{}\0{}",
            message.site_id,
            message.environment.trim().to_ascii_lowercase(),
            message.message_type.trim().to_ascii_lowercase(),
            group_label,
            to_scope,
            channels_scope,
        );

        let digest = Sha256::digest(canonical.as_bytes());
        let hash = hex_prefix_8(&digest);

        Self {
            site_id: message.site_id.clone(),
            environment: message.environment.clone(),
            message_type: message.message_type.clone(),
            explicit_group,
            group_label,
            hash,
        }
    }

    pub fn meta_key(&self, prefix: &str) -> String {
        format!("{{{}}}:{}:meta:{}", self.site_id, prefix, self.hash)
    }

    pub fn items_key(&self, prefix: &str) -> String {
        format!("{{{}}}:{}:items:{}", self.site_id, prefix, self.hash)
    }

    pub fn ids_key(&self, prefix: &str) -> String {
        format!("{{{}}}:{}:ids:{}", self.site_id, prefix, self.hash)
    }
}

fn hex_prefix_8(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(16);
    for b in bytes.iter().take(8) {
        use std::fmt::Write;
        let _ = write!(&mut out, "{:02x}", b);
    }
    out
}

/// One queued message persisted in a ValKey digest bucket.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedDigestItem {
    pub stream_key: String,
    pub stream_entry_id: String,
    pub queued_at_ms: i64,
    pub message: CommsMessage,
}

/// A ready-to-dispatch bucket produced by early flush, due tick, or shutdown.
#[derive(Debug, Clone)]
pub struct FlushedBucket {
    pub site_id: String,
    pub environment: String,
    pub message_type: String,
    pub explicit_group: Option<String>,
    pub bucket_hash: String,
    pub items: Vec<QueuedDigestItem>,
    /// The outbound message to dispatch:
    /// - `items.len() == 1` => original `CommsMessage` completely unchanged.
    /// - `items.len() >= 2` => synthesized digest `CommsMessage`.
    pub outbound: CommsMessage,
}

impl FlushedBucket {
    /// True when the bucket held a single non-burst message (passed through unchanged).
    pub fn is_single(&self) -> bool {
        self.items.len() == 1
    }

    /// Stream key and entry ID of the first item in this bucket (used for archiving & retry).
    pub fn primary_stream_ref(&self) -> (&str, &str) {
        self.items
            .first()
            .map(|i| (i.stream_key.as_str(), i.stream_entry_id.as_str()))
            .unwrap_or(("", ""))
    }
}

/// Result of calling [`DigestQueue::enqueue`].
#[derive(Debug, Clone)]
pub enum EnqueueOutcome {
    /// Item was persisted in ValKey and awaits the bucket deadline (or max_items).
    Buffered {
        bucket_hash: String,
        count: usize,
        due_at_ms: i64,
    },
    /// Bucket reached `max_items` and flushed immediately.
    FlushedEarly(FlushedBucket),
}

/// Check whether a body line is an actionable CLI command that must always be
/// preserved verbatim in a coalesced digest (especially grant approve/deny lines).
fn is_actionable_cli_line(trimmed: &str) -> bool {
    let lower = trimmed.to_ascii_lowercase();
    lower.starts_with("sudo ")
        || lower.starts_with("geodineum ")
        || lower.starts_with("geodineum-comms ")
        || lower.starts_with("valkey-cli ")
        || lower.starts_with("systemctl ")
        || lower.starts_with("re-file with:")
        || (lower.starts_with("on ") && trimmed.contains(": "))
}

/// Parse an item's ISO-8601 timestamp, falling back to `queued_at_ms`.
fn item_timestamp(item: &QueuedDigestItem) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(&item.message.timestamp)
        .map(|dt| dt.with_timezone(&Utc))
        .unwrap_or_else(|_| {
            Utc.timestamp_millis_opt(item.queued_at_ms)
                .single()
                .unwrap_or_else(Utc::now)
        })
}

/// Derive a readable base subject for `[Digest ×N] <base subject>`.
fn derive_base_subject(
    items: &[QueuedDigestItem],
    explicit_group: Option<&str>,
    site_id: &str,
    message_type: &str,
) -> String {
    let subjects: Vec<&str> = items
        .iter()
        .filter_map(|i| i.message.content.subject.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();

    if subjects.is_empty() {
        return match explicit_group {
            Some(g) => format!("[{}] {}", site_id, g),
            None => format!("{} ({})", site_id, message_type),
        };
    }

    // All identical -> keep verbatim.
    let first = subjects[0];
    if subjects.iter().all(|s| *s == first) {
        return first.to_string();
    }

    // Longest common word prefix across all subjects.
    let mut prefix_words: Vec<&str> = first.split_whitespace().collect();
    for s in &subjects[1..] {
        let words: Vec<&str> = s.split_whitespace().collect();
        let common = prefix_words
            .iter()
            .zip(words.iter())
            .take_while(|(a, b)| a.eq_ignore_ascii_case(b))
            .count();
        prefix_words.truncate(common);
        if prefix_words.is_empty() {
            break;
        }
    }

    let joined = prefix_words
        .join(" ")
        .trim_end_matches(|c: char| matches!(c, ':' | '-' | '#' | '/' | ',' | ';'))
        .trim()
        .to_string();

    if joined.len() >= 8 && prefix_words.len() >= 2 {
        return joined;
    }

    if let Some(group) = explicit_group {
        // Keep bracketed site/constellation tag from first subject if present.
        if first.starts_with('[') {
            if let Some(end) = first.find(']') {
                let tag = &first[..=end];
                return format!("{} {}", tag, group);
            }
        }
        return format!("[{}] {}", site_id, group);
    }

    crate::truncate_with_ellipsis(first, 80)
}

/// Extract concise summary lines from a single message body while ALWAYS
/// preserving actionable CLI lines (e.g. `sudo geodineum grants approve ...`).
fn summarize_body_lines(body: &str) -> Vec<String> {
    let raw_lines: Vec<&str> = body
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();

    if raw_lines.is_empty() {
        return vec![];
    }

    let mut chosen: Vec<String> = Vec::new();
    let mut seen_cli: Vec<String> = Vec::new();

    for line in &raw_lines {
        if is_actionable_cli_line(line) {
            if chosen.len() < MAX_LINES_PER_UNIQUE_ITEM {
                chosen.push((*line).to_string());
                seen_cli.push((*line).to_string());
            } else if !seen_cli.iter().any(|c| c == line) {
                // Always preserve actionable CLI commands even on long bodies.
                chosen.push((*line).to_string());
                seen_cli.push((*line).to_string());
            }
        } else if chosen.len() < MAX_LINES_PER_UNIQUE_ITEM {
            chosen.push(crate::truncate_with_ellipsis(line, MAX_LINE_CHARS));
        }
    }

    chosen
}

/// Synthesize the outbound `CommsMessage` for a flushed bucket.
///
/// - `items.len() == 1`: returns the original `CommsMessage` **completely unchanged**.
/// - `items.len() >= 2`: returns ONE structured digest `CommsMessage` with
///   subject `[Digest ×N] <base subject>`, total count, UTC time range,
///   deduplicated identical entries (`×K`), and unique item summaries
///   preserving actionable CLI lines.
pub fn synthesize_digest(
    bucket_hash: &str,
    explicit_group: Option<&str>,
    items: &[QueuedDigestItem],
    now_ms: i64,
) -> CommsMessage {
    debug_assert!(!items.is_empty(), "synthesize_digest called on empty bucket");

    if items.len() == 1 {
        return items[0].message.clone();
    }

    let first = &items[0].message;
    let total_count = items.len();
    let base_subject = derive_base_subject(
        items,
        explicit_group,
        &first.site_id,
        &first.message_type,
    );
    let digest_subject = format!("[Digest \u{00d7}{}] {}", total_count, base_subject);

    // Compute UTC time range.
    let mut min_ts = item_timestamp(&items[0]);
    let mut max_ts = min_ts;
    for item in &items[1..] {
        let ts = item_timestamp(item);
        if ts < min_ts {
            min_ts = ts;
        }
        if ts > max_ts {
            max_ts = ts;
        }
    }
    let fmt_utc = |dt: DateTime<Utc>| dt.format("%Y-%m-%d %H:%M:%S UTC").to_string();
    let time_range = if min_ts == max_ts {
        fmt_utc(min_ts)
    } else {
        format!("{} \u{2013} {}", fmt_utc(min_ts), fmt_utc(max_ts))
    };

    // Deduplicate identical (subject, body) entries preserving first-seen order.
    struct UniqueEntry<'a> {
        subject: &'a str,
        body: &'a str,
        count: usize,
    }
    let mut unique: Vec<UniqueEntry<'_>> = Vec::new();
    let mut index_by_key: HashMap<(&str, &str), usize> = HashMap::new();

    for item in items {
        let subj = item
            .message
            .content
            .subject
            .as_deref()
            .unwrap_or("(no subject)")
            .trim();
        let body = item.message.content.body.as_deref().unwrap_or("").trim();
        if let Some(&idx) = index_by_key.get(&(subj, body)) {
            unique[idx].count += 1;
        } else {
            let idx = unique.len();
            index_by_key.insert((subj, body), idx);
            unique.push(UniqueEntry {
                subject: subj,
                body,
                count: 1,
            });
        }
    }

    let unique_count = unique.len();
    let duplicates_collapsed = total_count.saturating_sub(unique_count);

    // Build structured digest body.
    let mut body = String::new();
    body.push_str(&format!(
        "Coalesced {} {} notifications for {} ({})\n",
        total_count, first.message_type, first.site_id, time_range
    ));
    if duplicates_collapsed > 0 {
        body.push_str(&format!(
            "Unique entries: {} ({} duplicate{} collapsed)\n",
            unique_count,
            duplicates_collapsed,
            if duplicates_collapsed == 1 { "" } else { "s" }
        ));
    } else {
        body.push_str(&format!("Unique entries: {}\n", unique_count));
    }

    let mut rendered_entries = 0usize;
    for (i, entry) in unique.iter().enumerate() {
        let mut chunk = String::new();
        chunk.push('\n');
        if entry.count > 1 {
            chunk.push_str(&format!(
                "{}. {} (\u{00d7}{})\n",
                i + 1,
                entry.subject,
                entry.count
            ));
        } else {
            chunk.push_str(&format!("{}. {}\n", i + 1, entry.subject));
        }
        for line in summarize_body_lines(entry.body) {
            chunk.push_str("  ");
            chunk.push_str(&line);
            chunk.push('\n');
        }

        if body.len() + chunk.len() > MAX_DIGEST_BODY_BYTES && rendered_entries > 0 {
            let remaining = unique_count - rendered_entries;
            body.push_str(&format!(
                "\n\u{2026} and {} more unique entr{} omitted (size cap)\n",
                remaining,
                if remaining == 1 { "y" } else { "ies" }
            ));
            break;
        }
        body.push_str(&chunk);
        rendered_entries += 1;
    }

    // Highest urgency (lowest numeric priority value) across all coalesced items.
    let priority = items
        .iter()
        .map(|i| i.message.priority)
        .min()
        .unwrap_or(first.priority);

    // Build clean metadata: retain site branding/source fields, drop per-item
    // interactive/HTML fields that would be stale or ambiguous on a digest.
    let mut metadata = first.metadata.clone();
    for drop_key in [
        "html",
        "reply_options",
        "context_id",
        "callback_stream",
        "cta_url",
        "cta_label",
    ] {
        metadata.remove(drop_key);
    }
    metadata.insert("digest".to_string(), serde_json::json!(true));
    metadata.insert("digest_count".to_string(), serde_json::json!(total_count));
    metadata.insert(
        "digest_unique_count".to_string(),
        serde_json::json!(unique_count),
    );
    metadata.insert(
        "digest_window_start".to_string(),
        serde_json::json!(min_ts.to_rfc3339()),
    );
    metadata.insert(
        "digest_window_end".to_string(),
        serde_json::json!(max_ts.to_rfc3339()),
    );
    let ids: Vec<&str> = items
        .iter()
        .take(50)
        .map(|i| i.message.id.as_str())
        .collect();
    metadata.insert("digest_message_ids".to_string(), serde_json::json!(ids));
    if let Some(g) = explicit_group {
        metadata.insert("digest_group".to_string(), serde_json::json!(g));
    }

    // Preserve explicit channel selection if set (all items share the same channels scope),
    // but clear single-item `reply_markup` so unlabeled single-item buttons aren't ambiguous.
    let channels = first
        .dispatch
        .as_ref()
        .map(|d| d.channels.clone())
        .unwrap_or_default();
    let dispatch = Some(DispatchInfo {
        channels,
        status: DispatchStatus::Pending,
        attempts: 0,
        last_attempt: None,
        next_retry: None,
        reply_markup: None,
        immediate: false,
        digest_group: explicit_group.map(str::to_string),
    });

    CommsMessage {
        id: format!("digest-{}-{}", bucket_hash, now_ms),
        message_type: first.message_type.clone(),
        timestamp: Utc::now().to_rfc3339(),
        site_id: first.site_id.clone(),
        priority,
        sender: first.sender.clone(),
        content: MessageContent {
            subject: Some(digest_subject),
            body: Some(body.trim_end().to_string()),
            attachments: HashMap::new(),
        },
        metadata,
        environment: first.environment.clone(),
        dispatch,
        to: first.to.clone(),
    }
}

/// ValKey-backed coalescing digest queue.
#[derive(Clone)]
pub struct DigestQueue {
    conn: MultiplexedConnection,
    config: DigestConfig,
    key_prefix: String,
}

impl DigestQueue {
    pub fn new(conn: MultiplexedConnection, config: DigestConfig) -> Self {
        Self {
            conn,
            config,
            key_prefix: DEFAULT_DIGEST_KEY_PREFIX.to_string(),
        }
    }

    /// Override the ValKey key prefix (default `comms:messages:digest`).
    /// Useful for isolating parallel integration tests against one ValKey instance.
    pub fn with_key_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.key_prefix = prefix.into();
        self
    }

    pub fn config(&self) -> &DigestConfig {
        &self.config
    }

    /// Returns true if this message MUST bypass the digest buffer immediately.
    pub fn should_bypass(&self, message: &CommsMessage) -> bool {
        should_bypass(message, &self.config)
    }

    fn safety_ttl_secs(&self) -> i64 {
        // Generous safety TTL (>= 24h) so un-flushed buckets survive daemon
        // restarts or outages while orphaned keys still self-expire.
        (self.config.window_secs.saturating_mul(10)).max(86_400) as i64
    }

    /// Persist a message into its deterministic ValKey digest bucket.
    ///
    /// If adding this item brings the bucket size to `config.max_items`, the
    /// bucket is immediately popped and returned as [`EnqueueOutcome::FlushedEarly`].
    pub async fn enqueue(
        &self,
        stream_key: &str,
        stream_entry_id: &str,
        message: &CommsMessage,
        now_ms: i64,
    ) -> Result<EnqueueOutcome> {
        let bucket = BucketKey::for_message(message);
        let meta_key = bucket.meta_key(&self.key_prefix);
        let items_key = bucket.items_key(&self.key_prefix);
        let ids_key = bucket.ids_key(&self.key_prefix);
        let ttl = self.safety_ttl_secs();
        let window_ms = (self.config.window_secs as i64).saturating_mul(1000);
        let proposed_due_ms = now_ms.saturating_add(window_ms);

        let mut conn = self.conn.clone();

        // Deduplicate by message ID within the open bucket (defends against
        // redelivery before XACK).
        let added: i64 = redis::cmd("SADD")
            .arg(&ids_key)
            .arg(&message.id)
            .query_async(&mut conn)
            .await
            .map_err(CommsError::ValKey)?;

        if added == 0 {
            let count: usize = redis::cmd("LLEN")
                .arg(&items_key)
                .query_async(&mut conn)
                .await
                .unwrap_or(1);
            let due_at_ms: i64 = redis::cmd("HGET")
                .arg(&meta_key)
                .arg("due_at_ms")
                .query_async::<Option<String>>(&mut conn)
                .await
                .ok()
                .flatten()
                .and_then(|s| s.parse().ok())
                .unwrap_or(proposed_due_ms);
            debug!(
                message_id = %message.id,
                bucket = %bucket.hash,
                count,
                "Duplicate message ID already buffered in digest bucket"
            );
            return Ok(EnqueueOutcome::Buffered {
                bucket_hash: bucket.hash,
                count,
                due_at_ms,
            });
        }

        let item = QueuedDigestItem {
            stream_key: stream_key.to_string(),
            stream_entry_id: stream_entry_id.to_string(),
            queued_at_ms: now_ms,
            message: message.clone(),
        };
        let item_json = serde_json::to_string(&item)?;

        // Single pipeline on the same `{site_id}` Cluster hash-slot:
        // set initial created/due timestamps (HSETNX), update metadata,
        // append item (RPUSH), and refresh safety TTLs.
        let mut pipe = redis::pipe();
        pipe.cmd("HSETNX")
            .arg(&meta_key)
            .arg("created_at_ms")
            .arg(now_ms)
            .ignore()
            .cmd("HSETNX")
            .arg(&meta_key)
            .arg("due_at_ms")
            .arg(proposed_due_ms)
            .ignore()
            .cmd("HSET")
            .arg(&meta_key)
            .arg("site_id")
            .arg(&bucket.site_id)
            .arg("environment")
            .arg(&bucket.environment)
            .arg("message_type")
            .arg(&bucket.message_type)
            .arg("explicit_group")
            .arg(bucket.explicit_group.as_deref().unwrap_or(""))
            .arg("group_label")
            .arg(&bucket.group_label)
            .arg("hash")
            .arg(&bucket.hash)
            .arg("updated_at_ms")
            .arg(now_ms)
            .ignore()
            .cmd("RPUSH")
            .arg(&items_key)
            .arg(&item_json)
            .cmd("HGET")
            .arg(&meta_key)
            .arg("due_at_ms")
            .cmd("EXPIRE")
            .arg(&meta_key)
            .arg(ttl)
            .ignore()
            .cmd("EXPIRE")
            .arg(&items_key)
            .arg(ttl)
            .ignore()
            .cmd("EXPIRE")
            .arg(&ids_key)
            .arg(ttl)
            .ignore();

        let (count, due_str): (usize, Option<String>) =
            pipe.query_async(&mut conn).await.map_err(CommsError::ValKey)?;
        let due_at_ms = due_str
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(proposed_due_ms);

        debug!(
            site_id = %bucket.site_id,
            message_type = %bucket.message_type,
            bucket = %bucket.hash,
            count,
            max_items = self.config.max_items,
            due_at_ms,
            "Buffered message in digest bucket"
        );

        if count >= self.config.max_items {
            info!(
                site_id = %bucket.site_id,
                message_type = %bucket.message_type,
                bucket = %bucket.hash,
                count,
                max_items = self.config.max_items,
                "Digest bucket reached max_items — flushing early"
            );
            if let Some(flushed) = self.pop_bucket_by_keys(&meta_key, &items_key, &ids_key, now_ms).await? {
                return Ok(EnqueueOutcome::FlushedEarly(flushed));
            }
        }

        Ok(EnqueueOutcome::Buffered {
            bucket_hash: bucket.hash,
            count,
            due_at_ms,
        })
    }

    /// Scan ValKey for all buckets whose `due_at_ms <= now_ms`, pop them, and
    /// return their synthesized [`FlushedBucket`]s.
    pub async fn flush_due(&self, now_ms: i64) -> Result<Vec<FlushedBucket>> {
        self.flush_matching(Some(now_ms)).await
    }

    /// Pop and return ALL buffered buckets regardless of deadline (used on
    /// clean daemon shutdown so no pending messages sit stranded).
    pub async fn flush_all(&self) -> Result<Vec<FlushedBucket>> {
        self.flush_matching(None).await
    }

    /// Count currently active (un-flushed) digest buckets in ValKey.
    pub async fn pending_count(&self) -> Result<usize> {
        let mut conn = self.conn.clone();
        let pattern = format!("*:{}:meta:*", self.key_prefix);
        let keys = crate::valkey_scan::scan_keys(&mut conn, &pattern).await?;
        Ok(keys.len())
    }

    async fn flush_matching(&self, due_cutoff_ms: Option<i64>) -> Result<Vec<FlushedBucket>> {
        let mut conn = self.conn.clone();
        let pattern = format!("*:{}:meta:*", self.key_prefix);
        let meta_keys = crate::valkey_scan::scan_keys(&mut conn, &pattern).await?;

        let now_ms = due_cutoff_ms.unwrap_or_else(|| Utc::now().timestamp_millis());
        let mut flushed = Vec::new();

        for meta_key in meta_keys {
            let meta: HashMap<String, String> = match redis::cmd("HGETALL")
                .arg(&meta_key)
                .query_async(&mut conn)
                .await
            {
                Ok(m) => m,
                Err(e) => {
                    warn!(key = %meta_key, error = %e, "Failed to read digest bucket metadata");
                    continue;
                }
            };

            if meta.is_empty() {
                continue;
            }

            if let Some(cutoff) = due_cutoff_ms {
                let due_at_ms = meta
                    .get("due_at_ms")
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(0);
                if due_at_ms > cutoff {
                    continue;
                }
            }

            let Some((items_key, ids_key)) = sibling_keys_from_meta(&meta_key, &self.key_prefix)
            else {
                warn!(key = %meta_key, "Malformed digest meta key; skipping");
                continue;
            };

            if let Some(bucket) = self
                .pop_bucket_with_meta(&meta_key, &items_key, &ids_key, &meta, now_ms)
                .await?
            {
                flushed.push(bucket);
            }
        }

        Ok(flushed)
    }

    async fn pop_bucket_by_keys(
        &self,
        meta_key: &str,
        items_key: &str,
        ids_key: &str,
        now_ms: i64,
    ) -> Result<Option<FlushedBucket>> {
        let mut conn = self.conn.clone();
        let meta: HashMap<String, String> = redis::cmd("HGETALL")
            .arg(meta_key)
            .query_async(&mut conn)
            .await
            .map_err(CommsError::ValKey)?;
        self.pop_bucket_with_meta(meta_key, items_key, ids_key, &meta, now_ms)
            .await
    }

    async fn pop_bucket_with_meta(
        &self,
        meta_key: &str,
        items_key: &str,
        ids_key: &str,
        meta: &HashMap<String, String>,
        now_ms: i64,
    ) -> Result<Option<FlushedBucket>> {
        let mut conn = self.conn.clone();

        // Read all items and clear the bucket keys in one pipeline on the same hash-slot.
        let (raw_items,): (Vec<String>,) = redis::pipe()
            .cmd("LRANGE")
            .arg(items_key)
            .arg(0)
            .arg(-1)
            .cmd("DEL")
            .arg(items_key)
            .arg(meta_key)
            .arg(ids_key)
            .ignore()
            .query_async(&mut conn)
            .await
            .map_err(CommsError::ValKey)?;

        let mut items = Vec::with_capacity(raw_items.len());
        for raw in raw_items {
            match serde_json::from_str::<QueuedDigestItem>(&raw) {
                Ok(item) => items.push(item),
                Err(e) => {
                    warn!(key = %items_key, error = %e, "Skipping unparseable digest item");
                }
            }
        }

        if items.is_empty() {
            return Ok(None);
        }

        let bucket_hash = meta
            .get("hash")
            .cloned()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| {
                meta_key
                    .rsplit(':')
                    .next()
                    .unwrap_or("unknown")
                    .to_string()
            });
        let explicit_group = meta
            .get("explicit_group")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let site_id = meta
            .get("site_id")
            .cloned()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| items[0].message.site_id.clone());
        let environment = meta
            .get("environment")
            .cloned()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| items[0].message.environment.clone());
        let message_type = meta
            .get("message_type")
            .cloned()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| items[0].message.message_type.clone());

        let outbound = synthesize_digest(
            &bucket_hash,
            explicit_group.as_deref(),
            &items,
            now_ms,
        );

        Ok(Some(FlushedBucket {
            site_id,
            environment,
            message_type,
            explicit_group,
            bucket_hash,
            items,
            outbound,
        }))
    }
}

fn sibling_keys_from_meta(meta_key: &str, prefix: &str) -> Option<(String, String)> {
    let needle = format!(":{}:meta:", prefix);
    let idx = meta_key.find(&needle)?;
    let site_part = &meta_key[..idx];
    let hash_part = &meta_key[idx + needle.len()..];
    if hash_part.is_empty() {
        return None;
    }
    Some((
        format!("{}:{}:items:{}", site_part, prefix, hash_part),
        format!("{}:{}:ids:{}", site_part, prefix, hash_part),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_msg(
        site: &str,
        msg_type: &str,
        priority: u8,
        subject: &str,
        body: &str,
    ) -> CommsMessage {
        CommsMessage {
            id: uuid::Uuid::new_v4().to_string(),
            message_type: msg_type.to_string(),
            timestamp: "2026-12-24T01:26:00Z".to_string(),
            site_id: site.to_string(),
            priority,
            sender: None,
            content: MessageContent {
                subject: Some(subject.to_string()),
                body: Some(body.to_string()),
                attachments: HashMap::new(),
            },
            metadata: HashMap::new(),
            environment: "production".to_string(),
            dispatch: None,
            to: None,
        }
    }

    #[test]
    fn normalize_subject_strips_ids_timestamps_numbers_and_ips() {
        assert_eq!(
            normalize_subject("[geodineum] grant request gr-123456-789: blog"),
            "[geodineum] grant request gr-*: blog"
        );
        assert_eq!(
            normalize_subject("[geodineum] grant request gr-999888-111: blog"),
            "[geodineum] grant request gr-*: blog"
        );
        assert_eq!(
            normalize_subject("Order #10492 at 2026-12-24T01:26:30Z from 203.0.113.7"),
            "order * at <ts> from <ip>"
        );
        assert_eq!(
            normalize_subject("Order #10493 at 2026-12-24T01:27:05Z from 198.51.100.4"),
            "order * at <ts> from <ip>"
        );
        // English words containing only hex letters a-f must NOT be replaced with <hex>.
        assert_eq!(
            normalize_subject("Feedback received for deadbeef01"),
            "feedback received for <hex>"
        );
        assert_eq!(
            normalize_subject("Job 550e8400-e29b-41d4-a716-446655440000 failed"),
            "job <uuid> failed"
        );
    }

    #[test]
    fn bypass_rules_enforce_zero_delay_for_auth_immediate_priority1_and_disabled() {
        let cfg = DigestConfig::default();

        for auth_type in [
            "login",
            "LOGIN",
            "otp",
            "verification",
            "passkey",
            "password_reset",
            "2fa",
            "mfa",
            "magic_link",
        ] {
            let m = mk_msg("site_a", auth_type, 3, "Your code", "123456");
            assert!(should_bypass(&m, &cfg), "{} must bypass", auth_type);
        }

        // Priority 1 critical emergency bypasses.
        let critical = mk_msg("site_a", "alert", 1, "Disk full", "99%");
        assert!(should_bypass(&critical, &cfg));

        // dispatch.immediate == true bypasses.
        let mut imm = mk_msg("site_a", "alert", 3, "Notice", "Now");
        imm.dispatch = Some(DispatchInfo {
            channels: vec![],
            status: DispatchStatus::Pending,
            attempts: 0,
            last_attempt: None,
            next_retry: None,
            reply_markup: None,
            immediate: true,
            digest_group: Some("grants".into()),
        });
        assert!(should_bypass(&imm, &cfg));

        // Normal priority-2 alert is buffered (NOT bypassed).
        let normal = mk_msg("site_a", "alert", 2, "Grant request", "body");
        assert!(!should_bypass(&normal, &cfg));

        // Window 0 disables coalescing globally.
        let disabled = DigestConfig {
            window_secs: 0,
            ..DigestConfig::default()
        };
        assert!(should_bypass(&normal, &disabled));
    }

    #[test]
    fn bucket_key_groups_explicit_and_normalized_subjects_and_isolates_scopes() {
        let mut g1 = mk_msg("geodineum", "alert", 2, "[geodineum] grant request gr-1-2: blog", "b1");
        g1.dispatch = Some(DispatchInfo {
            channels: vec![],
            status: DispatchStatus::Pending,
            attempts: 0,
            last_attempt: None,
            next_retry: None,
            reply_markup: None,
            immediate: false,
            digest_group: Some("grants".into()),
        });
        let mut g2 = mk_msg("geodineum", "alert", 2, "[geodineum] grant gr-9-8 approved", "b2");
        g2.dispatch = g1.dispatch.clone();
        assert_eq!(BucketKey::for_message(&g1).hash, BucketKey::for_message(&g2).hash);

        // Without explicit group, normalized subject groups gr-123456-789 and gr-999888-111.
        let s1 = mk_msg("geodineum", "alert", 2, "[geodineum] grant request gr-123456-789: blog", "b1");
        let s2 = mk_msg("geodineum", "alert", 2, "[geodineum] grant request gr-999888-111: blog", "b2");
        assert_eq!(BucketKey::for_message(&s1).hash, BucketKey::for_message(&s2).hash);

        // Different sites or environments NEVER share a bucket.
        let mut staging = s1.clone();
        staging.environment = "staging".into();
        assert_ne!(BucketKey::for_message(&s1).hash, BucketKey::for_message(&staging).hash);

        let mut other_site = s1.clone();
        other_site.site_id = "other_site".into();
        assert_ne!(BucketKey::for_message(&s1).hash, BucketKey::for_message(&other_site).hash);
    }

    #[test]
    fn synthesize_single_message_is_completely_unchanged() {
        let mut m = mk_msg("geodineum", "alert", 2, "[geodineum] grant request gr-1-2: blog", "body");
        m.dispatch = Some(DispatchInfo {
            channels: vec![],
            status: DispatchStatus::Pending,
            attempts: 0,
            last_attempt: None,
            next_retry: None,
            reply_markup: Some(serde_json::json!({"inline_keyboard":[[{"text":"Approve","callback_data":"grant:approve:gr-1-2"}]]})),
            immediate: false,
            digest_group: Some("grants".into()),
        });
        let item = QueuedDigestItem {
            stream_key: "{geodineum}:gnode:comms:production".into(),
            stream_entry_id: "1-0".into(),
            queued_at_ms: 1_700_000_000_000,
            message: m.clone(),
        };
        let out = synthesize_digest("abcd1234", Some("grants"), &[item], 1_700_000_060_000);
        assert_eq!(out.id, m.id);
        assert_eq!(out.content.subject, m.content.subject);
        assert_eq!(out.content.body, m.content.body);
        assert!(out.dispatch.as_ref().unwrap().reply_markup.is_some());
    }

    #[test]
    fn synthesize_multi_item_digest_dedups_and_preserves_cli_lines() {
        let make_grant = |rid: &str, svc: &str, ts: &str| {
            let mut m = mk_msg(
                "geodineum",
                "alert",
                2,
                &format!("[geodineum] grant request {}: {}", rid, svc),
                &format!(
                    "Service '{}' requests ValKey access:\n\n  patterns: {{{}}}:cache:*\n\nDecide on the constellation master:\n  sudo geodineum grants approve {}\n  sudo geodineum grants deny {} --reason \"...\"",
                    svc, svc, rid, rid
                ),
            );
            m.timestamp = ts.into();
            QueuedDigestItem {
                stream_key: "{geodineum}:gnode:comms:production".into(),
                stream_entry_id: format!("1-{}", rid),
                queued_at_ms: 1_700_000_000_000,
                message: m,
            }
        };

        let items = vec![
            make_grant("gr-100-1", "blog", "2026-12-24T01:26:01Z"),
            make_grant("gr-100-1", "blog", "2026-12-24T01:26:05Z"), // identical duplicate
            make_grant("gr-100-2", "shop", "2026-12-24T01:26:30Z"),
        ];
        let digest = synthesize_digest("deadbeef01234567", Some("grants"), &items, 1_700_000_060_000);
        let subj = digest.content.subject.as_deref().unwrap();
        let body = digest.content.body.as_deref().unwrap();

        assert_eq!(subj, "[Digest \u{00d7}3] [geodineum] grant request");
        assert!(body.contains("Coalesced 3 alert notifications for geodineum"));
        assert!(body.contains("2026-12-24 01:26:01 UTC \u{2013} 2026-12-24 01:26:30 UTC"));
        assert!(body.contains("Unique entries: 2 (1 duplicate collapsed)"));
        assert!(body.contains("1. [geodineum] grant request gr-100-1: blog (\u{00d7}2)"));
        assert!(body.contains("2. [geodineum] grant request gr-100-2: shop"));
        assert!(body.contains("sudo geodineum grants approve gr-100-1"));
        assert!(body.contains("sudo geodineum grants approve gr-100-2"));
        assert!(digest.dispatch.as_ref().unwrap().reply_markup.is_none());
        assert_eq!(digest.metadata.get("digest"), Some(&serde_json::json!(true)));
        assert_eq!(digest.metadata.get("digest_count"), Some(&serde_json::json!(3)));
    }
}
