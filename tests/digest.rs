//! Anti-mailstorm coalescing & digest queue tests (unit + live ValKey integration).
//!
//! Proves:
//! a) Single non-burst message passes through unchanged after the coalescing window.
//! b) Burst of N similar messages (e.g., 5 grant requests, with duplicates) coalesces
//!    into 1 structured digest with `[Digest ×N]`, accurate total & dedup counts (`×K`),
//!    UTC time range, and preserved actionable CLI lines — both with explicit `digest_group`
//!    and automatically via subject normalization (`gr-123456-789` -> `gr-*`).
//! c) Strict 0 ms bypass for `type=login` (and auth/OTP types), `dispatch.immediate=true`,
//!    `priority=1`, and `window_secs=0` (never queued in ValKey).
//! d) Early flush when a bucket reaches `max_items`.
//! e) Restart durability: items persisted by one `DigestQueue` instance are picked up,
//!    flushed, and dispatched end-to-end by a fresh `DigestQueue` instance.
//! f) Production ACL compatibility: runs all DigestQueue operations under the exact
//!    `geodineum_comms` ACL from `Geodineum/install.sh` (proving zero new ACL grants needed).

use async_trait::async_trait;
use std::collections::HashMap;
use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use geodineum_comms::channels::{
    ChannelConfig, ChannelRegistry, CommsMessage, DispatchInfo, DispatchStatus, MessageContent,
    NotificationChannel, RateLimit, RecipientConfig, RenderedContent, SendResult,
};
use geodineum_comms::config::DigestConfig;
use geodineum_comms::digest::{
    normalize_subject, should_bypass, BucketKey, DigestQueue, EnqueueOutcome,
};
use geodineum_comms::error::Result;
use geodineum_comms::router::MessageDispatcher;
use geodineum_comms::settings::{SettingsStore, SiteSettings};
use geodineum_comms::templates::TemplateRenderer;

/// Ephemeral throwaway `valkey-server` for self-contained live ValKey tests.
struct EphemeralValkey {
    port: u16,
    child: Option<Child>,
    dir: std::path::PathBuf,
}

impl EphemeralValkey {
    async fn start() -> Self {
        if let Ok(port_str) = std::env::var("COMMS_TEST_VALKEY_PORT") {
            if let Ok(port) = port_str.parse::<u16>() {
                return Self {
                    port,
                    child: None,
                    dir: std::path::PathBuf::new(),
                };
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let port = listener.local_addr().unwrap().port();
        drop(listener);

        let dir = std::env::temp_dir().join(format!("comms-digest-vk-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("create temp valkey dir");

        let child = Command::new("valkey-server")
            .args([
                "--port",
                &port.to_string(),
                "--bind",
                "127.0.0.1",
                "--save",
                "",
                "--appendonly",
                "no",
                "--dir",
                dir.to_str().unwrap(),
                "--loglevel",
                "warning",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn valkey-server (required for digest integration tests)");

        // Wait for server to accept connections.
        let url = format!("redis://127.0.0.1:{}/", port);
        for _ in 0..50 {
            if let Ok(client) = redis::Client::open(url.as_str()) {
                if let Ok(mut conn) = client.get_multiplexed_tokio_connection().await {
                    let pong: redis::RedisResult<String> =
                        redis::cmd("PING").query_async(&mut conn).await;
                    if pong.is_ok() {
                        return Self {
                            port,
                            child: Some(child),
                            dir,
                        };
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("valkey-server on port {} did not become ready", port);
    }

    async fn connect(&self) -> redis::aio::MultiplexedConnection {
        let client = redis::Client::open(format!("redis://127.0.0.1:{}/", self.port))
            .expect("redis client");
        client
            .get_multiplexed_tokio_connection()
            .await
            .expect("valkey connection")
    }
}

impl Drop for EphemeralValkey {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
            if !self.dir.as_os_str().is_empty() {
                let _ = std::fs::remove_dir_all(&self.dir);
            }
        }
    }
}

/// Recording channel that captures every dispatched `CommsMessage`.
struct RecordingChannel {
    channel_name: &'static str,
    dispatched: Mutex<Vec<CommsMessage>>,
}

impl RecordingChannel {
    fn new(channel_name: &'static str) -> Self {
        Self {
            channel_name,
            dispatched: Mutex::new(Vec::new()),
        }
    }

    fn take(&self) -> Vec<CommsMessage> {
        std::mem::take(&mut *self.dispatched.lock().unwrap())
    }
}

#[async_trait]
impl NotificationChannel for RecordingChannel {
    fn name(&self) -> &str {
        self.channel_name
    }

    async fn send(
        &self,
        message: &CommsMessage,
        _recipient: &RecipientConfig,
        _config: &ChannelConfig,
    ) -> Result<SendResult> {
        self.dispatched.lock().unwrap().push(message.clone());
        Ok(SendResult::success_with_id(format!(
            "rec-{}",
            message.id
        )))
    }

    fn validate_config(&self, _config: &ChannelConfig) -> Result<()> {
        Ok(())
    }

    fn default_rate_limit(&self) -> RateLimit {
        RateLimit::default()
    }

    async fn render_content(
        &self,
        _message: &CommsMessage,
        _template_name: Option<&str>,
    ) -> Result<RenderedContent> {
        Ok(RenderedContent::plain(String::new()))
    }
}

fn make_grant_msg(
    site: &str,
    id: &str,
    rid: &str,
    svc: &str,
    ts: &str,
    digest_group: Option<&str>,
    with_markup: bool,
) -> CommsMessage {
    let reply_markup = with_markup.then(|| {
        serde_json::json!({
            "inline_keyboard": [[
                {"text": "\u{2713} Approve", "callback_data": format!("grant:approve:{}", rid)},
                {"text": "\u{2717} Deny", "callback_data": format!("grant:deny:{}", rid)},
            ]]
        })
    });
    CommsMessage {
        id: id.to_string(),
        message_type: "alert".to_string(),
        timestamp: ts.to_string(),
        site_id: site.to_string(),
        priority: 2,
        sender: None,
        content: MessageContent {
            subject: Some(format!("[geodineum] grant request {}: {}", rid, svc)),
            body: Some(format!(
                "Service '{}' requests ValKey access:\n\n  patterns: {{{}}}:cache:* (read+write)\n  reason:   page cache\n  timeout:  auto-DENY after 72h\n\nDecide on the constellation master:\n  sudo geodineum grants approve {}\n  sudo geodineum grants deny {} --reason \"...\"\nInspect first:\n  sudo geodineum grants pending",
                svc, svc, rid, rid
            )),
            attachments: HashMap::new(),
        },
        metadata: HashMap::from([("source".to_string(), serde_json::json!("grants"))]),
        environment: "production".to_string(),
        dispatch: Some(DispatchInfo {
            channels: vec![],
            status: DispatchStatus::Pending,
            attempts: 0,
            last_attempt: None,
            next_retry: None,
            reply_markup,
            immediate: false,
            digest_group: digest_group.map(str::to_string),
        }),
        to: None,
    }
}

fn unique_prefix(label: &str) -> String {
    format!(
        "comms:messages:digest_test_{}_{}",
        label,
        uuid::Uuid::new_v4().simple()
    )
}

/// (a) Single non-burst message passes through completely unchanged after the window.
#[tokio::test]
async fn single_message_passes_through_unchanged_after_window() {
    let vk = EphemeralValkey::start().await;
    let conn = vk.connect().await;
    let site = format!("site_{}", uuid::Uuid::new_v4().simple());
    let cfg = DigestConfig {
        window_secs: 60,
        max_items: 50,
        flush_interval_secs: 5,
    };
    let queue = DigestQueue::new(conn, cfg).with_key_prefix(unique_prefix("single"));

    let orig = make_grant_msg(
        &site,
        "grant-msg-1",
        "gr-1700000001-123",
        "blog",
        "2026-12-24T01:26:00Z",
        Some("grants"),
        true,
    );
    let t0 = 1_700_000_000_000i64;
    let outcome = queue
        .enqueue(&format!("{{{}}}:gnode:comms:production", site), "1700000000000-0", &orig, t0)
        .await
        .unwrap();

    match outcome {
        EnqueueOutcome::Buffered { count, due_at_ms, .. } => {
            assert_eq!(count, 1);
            assert_eq!(due_at_ms, t0 + 60_000);
        }
        EnqueueOutcome::FlushedEarly(_) => panic!("single message should not flush early"),
    }

    // Before window expires: nothing flushes.
    assert!(queue.flush_due(t0 + 59_999).await.unwrap().is_empty());
    assert_eq!(queue.pending_count().await.unwrap(), 1);

    // At window expiry: flushes original message UNCHANGED.
    let flushed = queue.flush_due(t0 + 60_000).await.unwrap();
    assert_eq!(flushed.len(), 1);
    assert!(flushed[0].is_single());
    assert_eq!(flushed[0].outbound.id, orig.id);
    assert_eq!(flushed[0].outbound.content.subject, orig.content.subject);
    assert_eq!(flushed[0].outbound.content.body, orig.content.body);
    assert_eq!(
        flushed[0].outbound.dispatch.as_ref().unwrap().reply_markup,
        orig.dispatch.as_ref().unwrap().reply_markup,
        "lone message must keep its reply_markup untouched"
    );
    assert_eq!(queue.pending_count().await.unwrap(), 0);
}

/// (b) Burst of 5 grant requests (with identical duplicates) coalesces into 1 digest
/// with accurate total count, UTC time range, `×K` dedup, and preserved CLI lines;
/// ALSO verifies automatic grouping via normalized subject WITHOUT explicit `digest_group`.
#[tokio::test]
async fn burst_of_five_grants_coalesces_into_one_digest_with_dedup_and_cli() {
    let vk = EphemeralValkey::start().await;
    let conn = vk.connect().await;
    let site = format!("site_{}", uuid::Uuid::new_v4().simple());
    let cfg = DigestConfig {
        window_secs: 60,
        max_items: 50,
        flush_interval_secs: 5,
    };
    let queue = DigestQueue::new(conn, cfg).with_key_prefix(unique_prefix("burst"));
    let stream = format!("{{{}}}:gnode:comms:production", site);
    let t0 = 1_700_000_000_000i64;

    // 5 grant requests sharing digest_group="grants" (two identical for gr-100-1)
    let specs = [
        ("m1", "gr-100-1", "blog", "2026-12-24T01:26:01Z"),
        ("m2", "gr-100-1", "blog", "2026-12-24T01:26:08Z"), // duplicate content, distinct msg id
        ("m3", "gr-100-2", "shop", "2026-12-24T01:26:15Z"),
        ("m4", "gr-100-3", "docs", "2026-12-24T01:26:22Z"),
        ("m5", "gr-100-4", "wiki", "2026-12-24T01:26:40Z"),
    ];

    for (idx, (id, rid, svc, ts)) in specs.iter().enumerate() {
        let msg = make_grant_msg(&site, id, rid, svc, ts, Some("grants"), true);
        let res = queue
            .enqueue(&stream, &format!("170000000000{}-0", idx), &msg, t0 + (idx as i64) * 5_000)
            .await
            .unwrap();
        match res {
            EnqueueOutcome::Buffered { count, .. } => assert_eq!(count, idx + 1),
            EnqueueOutcome::FlushedEarly(_) => panic!("unexpected early flush at {}", idx + 1),
        }
    }

    let flushed = queue.flush_due(t0 + 60_000).await.unwrap();
    assert_eq!(flushed.len(), 1, "5 grant requests must coalesce into 1 bucket");
    assert_eq!(flushed[0].items.len(), 5);
    assert!(!flushed[0].is_single());

    let digest = &flushed[0].outbound;
    let subject = digest.content.subject.as_deref().unwrap();
    let body = digest.content.body.as_deref().unwrap();

    assert!(
        subject.starts_with("[Digest \u{00d7}5] "),
        "subject should start with [Digest ×5]: {}",
        subject
    );
    assert!(body.contains("Coalesced 5 alert notifications"), "{}", body);
    assert!(
        body.contains("2026-12-24 01:26:01 UTC \u{2013} 2026-12-24 01:26:40 UTC"),
        "UTC range missing: {}",
        body
    );
    assert!(body.contains("Unique entries: 4 (1 duplicate collapsed)"), "{}", body);
    assert!(body.contains("1. [geodineum] grant request gr-100-1: blog (\u{00d7}2)"), "{}", body);
    assert!(body.contains("sudo geodineum grants approve gr-100-1"), "{}", body);
    assert!(body.contains("sudo geodineum grants approve gr-100-2"), "{}", body);
    assert!(body.contains("sudo geodineum grants approve gr-100-3"), "{}", body);
    assert!(body.contains("sudo geodineum grants approve gr-100-4"), "{}", body);
    assert!(body.contains("sudo geodineum grants deny gr-100-4"), "{}", body);
    assert_eq!(digest.metadata.get("digest"), Some(&serde_json::json!(true)));
    assert_eq!(digest.metadata.get("digest_count"), Some(&serde_json::json!(5)));
    assert_eq!(digest.metadata.get("digest_unique_count"), Some(&serde_json::json!(4)));

    // Also verify automatic grouping WITHOUT explicit digest_group via subject normalization.
    let no_group_1 = make_grant_msg(&site, "ng1", "gr-123456-789", "blog", "2026-12-24T01:30:00Z", None, false);
    let no_group_2 = make_grant_msg(&site, "ng2", "gr-987654-321", "blog", "2026-12-24T01:30:10Z", None, false);
    assert_eq!(
        normalize_subject(no_group_1.content.subject.as_deref().unwrap()),
        normalize_subject(no_group_2.content.subject.as_deref().unwrap())
    );
    assert_eq!(
        BucketKey::for_message(&no_group_1).hash,
        BucketKey::for_message(&no_group_2).hash
    );

    queue.enqueue(&stream, "2-0", &no_group_1, t0 + 100_000).await.unwrap();
    queue.enqueue(&stream, "2-1", &no_group_2, t0 + 105_000).await.unwrap();
    let auto_flushed = queue.flush_due(t0 + 160_000).await.unwrap();
    assert_eq!(auto_flushed.len(), 1);
    assert_eq!(auto_flushed[0].items.len(), 2);
    assert!(auto_flushed[0]
        .outbound
        .content
        .subject
        .as_deref()
        .unwrap()
        .starts_with("[Digest \u{00d7}2] "));
}

/// (c) Strict zero-delay bypass: `type=login` (and OTP/verification/passkey/password_reset),
/// `dispatch.immediate=true`, `priority=1`, and `window_secs=0` bypass with 0 ms delay
/// and NEVER touch the digest buffer.
#[tokio::test]
async fn strict_zero_delay_bypass_for_auth_immediate_and_priority_one() {
    let vk = EphemeralValkey::start().await;
    let conn = vk.connect().await;
    let cfg = DigestConfig {
        window_secs: 60,
        max_items: 50,
        flush_interval_secs: 5,
    };
    let queue = DigestQueue::new(conn, cfg.clone()).with_key_prefix(unique_prefix("bypass"));

    // 1. Auth / OTP types
    for auth_type in ["login", "otp", "verification", "passkey", "password_reset"] {
        let mut msg = make_grant_msg("site_auth", "id-auth", "gr-1-1", "app", "2026-12-24T01:26:00Z", Some("auth"), false);
        msg.message_type = auth_type.to_string();
        msg.priority = 3;
        assert!(
            queue.should_bypass(&msg),
            "type={} MUST bypass digest buffer immediately",
            auth_type
        );
    }

    // 2. dispatch.immediate == true
    let mut immediate_msg = make_grant_msg("site_auth", "id-imm", "gr-1-2", "app", "2026-12-24T01:26:00Z", Some("grants"), false);
    immediate_msg.priority = 4;
    immediate_msg.dispatch.as_mut().unwrap().immediate = true;
    assert!(queue.should_bypass(&immediate_msg));

    // 3. priority == 1 (critical emergency)
    let mut crit_msg = make_grant_msg("site_auth", "id-crit", "gr-1-3", "app", "2026-12-24T01:26:00Z", Some("grants"), false);
    crit_msg.priority = 1;
    assert!(queue.should_bypass(&crit_msg));

    // 4. window_secs == 0 disables coalescing globally
    let normal = make_grant_msg("site_auth", "id-norm", "gr-1-4", "app", "2026-12-24T01:26:00Z", Some("grants"), false);
    assert!(!queue.should_bypass(&normal));
    assert!(should_bypass(
        &normal,
        &DigestConfig {
            window_secs: 0,
            ..cfg
        }
    ));

    // Verify nothing was queued in ValKey.
    assert_eq!(queue.pending_count().await.unwrap(), 0);
}

/// (d) Early flush triggers immediately when `count == max_items`.
#[tokio::test]
async fn early_flush_triggers_when_bucket_hits_max_items() {
    let vk = EphemeralValkey::start().await;
    let conn = vk.connect().await;
    let site = format!("site_{}", uuid::Uuid::new_v4().simple());
    let cfg = DigestConfig {
        window_secs: 600, // Long window — flush MUST happen via max_items, not time
        max_items: 4,
        flush_interval_secs: 5,
    };
    let queue = DigestQueue::new(conn, cfg).with_key_prefix(unique_prefix("early"));
    let stream = format!("{{{}}}:gnode:comms:production", site);
    let t0 = 1_700_000_000_000i64;

    for i in 1..=3 {
        let msg = make_grant_msg(
            &site,
            &format!("early-{}", i),
            &format!("gr-200-{}", i),
            &format!("svc{}", i),
            "2026-12-24T01:26:00Z",
            Some("grants"),
            false,
        );
        match queue.enqueue(&stream, &format!("1-{}", i), &msg, t0).await.unwrap() {
            EnqueueOutcome::Buffered { count, .. } => assert_eq!(count, i),
            EnqueueOutcome::FlushedEarly(_) => panic!("flushed too early at {}", i),
        }
    }

    // 4th item hits max_items == 4 -> flushes immediately!
    let fourth = make_grant_msg(
        &site,
        "early-4",
        "gr-200-4",
        "svc4",
        "2026-12-24T01:26:02Z",
        Some("grants"),
        false,
    );
    match queue.enqueue(&stream, "1-4", &fourth, t0 + 2_000).await.unwrap() {
        EnqueueOutcome::FlushedEarly(bucket) => {
            assert_eq!(bucket.items.len(), 4);
            assert!(bucket
                .outbound
                .content
                .subject
                .as_deref()
                .unwrap()
                .starts_with("[Digest \u{00d7}4] "));
        }
        EnqueueOutcome::Buffered { .. } => panic!("expected early flush at max_items=4"),
    }

    // Bucket is now empty; a 5th message starts a fresh bucket of size 1.
    assert_eq!(queue.pending_count().await.unwrap(), 0);
    let fifth = make_grant_msg(
        &site,
        "early-5",
        "gr-200-5",
        "svc5",
        "2026-12-24T01:26:03Z",
        Some("grants"),
        false,
    );
    match queue.enqueue(&stream, "1-5", &fifth, t0 + 3_000).await.unwrap() {
        EnqueueOutcome::Buffered { count, .. } => assert_eq!(count, 1),
        EnqueueOutcome::FlushedEarly(_) => panic!("5th item should start fresh bucket"),
    }
    assert_eq!(queue.pending_count().await.unwrap(), 1);
    let drained = queue.flush_all().await.unwrap();
    assert_eq!(drained.len(), 1);
    assert!(drained[0].is_single());
}

/// (e) Crash/restart durability + end-to-end dispatch through `MessageDispatcher`:
/// Instance #1 writes 3 items to ValKey and is dropped; a brand-new Instance #2
/// recovers, flushes, and dispatches the synthesized digest through `MessageDispatcher`.
#[tokio::test]
async fn restart_durability_fresh_instance_picks_up_and_dispatches_bucket() {
    let vk = EphemeralValkey::start().await;
    let site = format!("site_{}", uuid::Uuid::new_v4().simple());
    let prefix = unique_prefix("restart");
    let cfg = DigestConfig {
        window_secs: 60,
        max_items: 50,
        flush_interval_secs: 5,
    };
    let stream = format!("{{{}}}:gnode:comms:production", site);
    let t0 = 1_700_000_000_000i64;

    // Instance #1 buffers 3 grant alerts, then "crashes" (dropped).
    {
        let conn1 = vk.connect().await;
        let queue1 = DigestQueue::new(conn1, cfg.clone()).with_key_prefix(prefix.clone());
        for i in 1..=3 {
            let msg = make_grant_msg(
                &site,
                &format!("crash-{}", i),
                &format!("gr-300-{}", i),
                &format!("svc{}", i),
                &format!("2026-12-24T01:26:0{}Z", i),
                Some("grants"),
                false,
            );
            queue1
                .enqueue(&stream, &format!("10-{}", i), &msg, t0 + (i as i64) * 1000)
                .await
                .unwrap();
        }
        assert_eq!(queue1.pending_count().await.unwrap(), 1);
    } // queue1 + conn1 dropped here (simulated crash/restart)

    // Fresh Instance #2 boots with a fresh ValKey connection and recovers the bucket.
    let conn2 = vk.connect().await;
    let queue2 = DigestQueue::new(conn2.clone(), cfg).with_key_prefix(prefix);
    assert_eq!(queue2.pending_count().await.unwrap(), 1);

    let flushed = queue2.flush_due(t0 + 61_000).await.unwrap();
    assert_eq!(flushed.len(), 1);
    assert_eq!(flushed[0].items.len(), 3);
    assert_eq!(queue2.pending_count().await.unwrap(), 0);

    // Dispatch the recovered digest end-to-end via MessageDispatcher.
    let settings_store = Arc::new(SettingsStore::new(conn2));
    let mut site_cfg = SiteSettings::new(&site);
    site_cfg.channels.email = Some(ChannelConfig {
        enabled: true,
        config: HashMap::new(),
        recipients: vec![RecipientConfig {
            address: HashMap::from([("email".to_string(), "ops@example.invalid".to_string())]),
            types: vec![],
            min_priority: 5,
        }],
    });
    settings_store.save_settings(&site_cfg).await.unwrap();

    let renderer = Arc::new(TemplateRenderer::with_defaults().unwrap());
    let mut registry = ChannelRegistry::new(renderer);
    let recorder = Arc::new(RecordingChannel::new("email"));
    registry.register(recorder.clone());

    let dispatcher = MessageDispatcher::new(Arc::new(registry), settings_store, true, false);
    let result = dispatcher.dispatch(&flushed[0].outbound).await.unwrap();
    assert!(result.is_success());

    let sent = recorder.take();
    assert_eq!(sent.len(), 1, "3 recovered items must dispatch as exactly 1 digest email");
    assert!(sent[0]
        .content
        .subject
        .as_deref()
        .unwrap()
        .starts_with("[Digest \u{00d7}3] "));
    let body = sent[0].content.body.as_deref().unwrap();
    assert!(body.contains("sudo geodineum grants approve gr-300-1"));
    assert!(body.contains("sudo geodineum grants approve gr-300-2"));
    assert!(body.contains("sudo geodineum grants approve gr-300-3"));
}

/// (f) Verify 100% compatibility with the exact production `geodineum_comms` ValKey ACL
/// from `Geodineum/install.sh` (proving NO new ACL key pattern or command grant is needed).
#[tokio::test]
async fn works_under_exact_production_geodineum_comms_acl() {
    // Only run this ACL-mutating test when we own a fresh ephemeral ValKey server
    // (avoid mutating an external COMMS_TEST_VALKEY_PORT server).
    if std::env::var("COMMS_TEST_VALKEY_PORT").is_ok() {
        return;
    }
    let vk = EphemeralValkey::start().await;
    let mut admin = vk.connect().await;

    // Provision the exact `geodineum_comms` ACL from Geodineum/install.sh (note: NO ~*:comms:digest:*,
    // NO +lpop/+rpop, NO +keys, NO +zadd).
    let res: redis::RedisResult<String> = redis::cmd("ACL")
        .arg(&[
            "SETUSER",
            "geodineum_comms",
            "on",
            ">test-comms-secret",
            "resetkeys",
            "clearselectors",
            "~*:gnode:comms:*",
            "~*:comms:config",
            "~*:comms:retry:*",
            "~*:comms:messages:*",
            "~*:comms:stats:*",
            "~*:comms:context:*",
            "~*:comms:active_context:*",
            "resetchannels",
            "&*",
            "-@all",
            "+xread", "+xreadgroup", "+xadd", "+xack", "+xclaim", "+xautoclaim", "+xpending",
            "+xinfo", "+xlen", "+xtrim", "+xrange", "+xrevrange", "+xgroup", "+xdel",
            "+fcall", "+fcall_ro",
            "+get", "+set", "+setex", "+setnx", "+psetex", "+del", "+exists", "+ttl", "+pttl", "+expire", "+pexpire",
            "+mget", "+mset", "+incr", "+decr", "+incrby", "+decrby", "+append",
            "+hget", "+hset", "+hgetall", "+hdel", "+hexists", "+hkeys", "+hvals", "+hincrby", "+hincrbyfloat",
            "+hmget", "+hmset", "+hsetnx", "+hlen", "+hscan",
            "+lrange", "+llen", "+lpush", "+rpush",
            "+sadd", "+smembers", "+sismember", "+srem", "+scard", "+sscan",
            "+scan", "+type", "+object", "+ping", "+echo", "+time", "+auth", "+select",
            "-keys", "-debug", "-client",
            "+client|id", "+client|getname", "+client|setname", "+client|setinfo",
        ])
        .query_async(&mut admin)
        .await;
    res.expect("ACL SETUSER geodineum_comms");

    let client = redis::Client::open(format!(
        "redis://geodineum_comms:test-comms-secret@127.0.0.1:{}/",
        vk.port
    ))
    .unwrap();
    let comms_conn = client.get_multiplexed_tokio_connection().await.unwrap();

    // Use the DEFAULT production key prefix (`comms:messages:digest`), NOT a test override.
    let queue = DigestQueue::new(
        comms_conn,
        DigestConfig {
            window_secs: 60,
            max_items: 50,
            flush_interval_secs: 5,
        },
    );

    let t0 = 1_700_000_000_000i64;
    let m1 = make_grant_msg("geodineum", "acl-1", "gr-900-1", "svc_a", "2026-12-24T01:26:01Z", Some("grants"), false);
    let m2 = make_grant_msg("geodineum", "acl-2", "gr-900-2", "svc_b", "2026-12-24T01:26:05Z", Some("grants"), false);

    queue.enqueue("{geodineum}:gnode:comms:production", "1-0", &m1, t0).await.unwrap();
    queue.enqueue("{geodineum}:gnode:comms:production", "1-1", &m2, t0 + 4_000).await.unwrap();
    assert_eq!(queue.pending_count().await.unwrap(), 1);

    let flushed = queue.flush_due(t0 + 60_000).await.unwrap();
    assert_eq!(flushed.len(), 1);
    assert_eq!(flushed[0].items.len(), 2);
    assert!(flushed[0]
        .outbound
        .content
        .subject
        .as_deref()
        .unwrap()
        .starts_with("[Digest \u{00d7}2] "));
    assert_eq!(queue.pending_count().await.unwrap(), 0);
}
