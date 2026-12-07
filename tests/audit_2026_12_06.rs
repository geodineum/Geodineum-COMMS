//! Regression tests for 2026-12-06 audit findings #7, #8, #9, #10 in Geodineum-COMMS.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use geodineum_comms::channels::channel::{
    ChannelConfig, CommsMessage, MessageContent, NotificationChannel, RecipientConfig,
};
use geodineum_comms::channels::email::smtp::validate_smtp_target;
use geodineum_comms::inbound::auth::{derive_key, sign_entry, verify_entry_fields};
use geodineum_comms::{EmailChannel, SmsChannel, TemplateRenderer};
use tokio::net::TcpListener;

#[test]
fn finding_9_utf8_truncation_never_panics_across_char_boundaries() {
    // 96 ASCII bytes + 4-byte emoji straddling byte index 97 (old `&b[..97]` panicked here!)
    let mut emoji_at_97 = "a".repeat(96);
    emoji_at_97.push('🔥');
    emoji_at_97.push_str("tail-text");
    let out = geodineum_comms::truncate_with_ellipsis(&emoji_at_97, 100);
    assert!(out.ends_with("..."));
    assert!(out.chars().count() <= 100);

    // 1596 ASCII bytes + 4-byte emoji straddling byte index 1597 (old `&content.body[..1597]` panicked!)
    let mut emoji_at_1597 = "x".repeat(1596);
    emoji_at_1597.push('🚀');
    emoji_at_1597.push_str("more-content-here");
    let out_sms = geodineum_comms::truncate_with_ellipsis(&emoji_at_1597, 1600);
    assert!(out_sms.ends_with("..."));
    assert!(out_sms.chars().count() <= 1600);

    // Pure multi-byte string
    let accents = "é".repeat(200);
    let truncated = geodineum_comms::truncate_with_ellipsis(&accents, 100);
    assert_eq!(truncated.chars().count(), 100);
}

#[tokio::test]
async fn finding_9_sms_render_content_handles_multibyte_body_without_panicking() {
    let renderer = Arc::new(TemplateRenderer::new("/nonexistent-templates").unwrap());
    let sms = SmsChannel::new(renderer);

    let mut body = "a".repeat(96);
    body.push('🔥');
    body.push_str("after-emoji-overflow");

    let msg = CommsMessage {
        id: "msg-utf8".into(),
        site_id: "sitea_example".into(),
        environment: "production".into(),
        message_type: "nonexistent_sms_template".into(),
        priority: 2,
        sender: None,
        content: MessageContent {
            subject: Some("Alert".into()),
            body: Some(body),
            attachments: HashMap::new(),
        },
        metadata: HashMap::new(),
        timestamp: "2026-12-07T12:00:00Z".into(),
        dispatch: None,
        to: None,
    };

    let rendered = sms.render_content(&msg, Some("nonexistent_sms_template")).await.unwrap();
    assert!(rendered.body.contains("..."));
}

#[test]
fn finding_8_smtp_target_policy_blocks_external_tarpits_and_internal_ssrf() {
    // Standard loopback SMTP relays are allowed by default
    assert!(validate_smtp_target("127.0.0.1", 25, None, None).is_ok());
    assert!(validate_smtp_target("localhost", 587, None, None).is_ok());
    assert!(validate_smtp_target("::1", 25, None, None).is_ok());

    // Internal non-SMTP ports (e.g. ValKey 47445, metadata service) are BLOCKED
    assert!(validate_smtp_target("127.0.0.1", 47445, None, None).is_err());
    assert!(validate_smtp_target("169.254.169.254", 80, None, None).is_err());

    // Arbitrary attacker-controlled external tarpit host is BLOCKED by default
    assert!(validate_smtp_target("tarpit.attacker.example", 25, None, None).is_err());

    // Explicit root allowlist permits named relay host:port
    assert!(validate_smtp_target(
        "smtp.relay.example",
        587,
        Some("smtp.relay.example:587\n"),
        None
    )
    .is_ok());
    assert!(validate_smtp_target(
        "smtp.relay.example",
        25,
        Some("smtp.relay.example:587\n"),
        None
    )
    .is_err());
}

#[tokio::test]
async fn finding_8_smtp_tarpit_is_aborted_within_bounded_timeout() {
    // Spawn a local TCP listener that accepts and never responds (SMTP tarpit).
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let _server = tokio::spawn(async move {
        let (_sock, _) = listener.accept().await.unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
    });

    // Explicitly allow this local test tarpit port and set tight 1s timeout.
    std::env::set_var("COMMS_ALLOWED_SMTP_HOSTS", format!("127.0.0.1:{}", port));
    std::env::set_var("COMMS_SMTP_TIMEOUT_SECS", "1");
    std::env::set_var("COMMS_SMTP_SEND_TIMEOUT_SECS", "1");
    std::env::set_var("GEODINEUM_DEFAULT_FROM", "noreply@sitea.example");

    let renderer = Arc::new(TemplateRenderer::new("/nonexistent-templates").unwrap());
    let email = EmailChannel::new(renderer);

    let mut cfg_map = HashMap::new();
    cfg_map.insert("smtp_host".into(), serde_json::json!("127.0.0.1"));
    cfg_map.insert("smtp_port".into(), serde_json::json!(port));
    cfg_map.insert("use_tls".into(), serde_json::json!(false));
    cfg_map.insert("from_email".into(), serde_json::json!("noreply@sitea.example"));

    let channel_cfg = ChannelConfig {
        enabled: true,
        config: cfg_map,
        recipients: vec![],
    };

    let mut addr = HashMap::new();
    addr.insert("email".into(), "user@example.com".into());
    let recipient = RecipientConfig {
        address: addr,
        types: vec![],
        min_priority: 5,
    };

    let msg = CommsMessage {
        id: "tarpit-1".into(),
        site_id: "sitea_example".into(),
        environment: "production".into(),
        message_type: "alert".into(),
        priority: 1,
        sender: None,
        content: MessageContent {
            subject: Some("Test".into()),
            body: Some("Body".into()),
            attachments: HashMap::new(),
        },
        metadata: HashMap::new(),
        timestamp: "2026-12-07T12:00:00Z".into(),
        dispatch: None,
        to: None,
    };

    let started = Instant::now();
    let res = email.send(&msg, &recipient, &channel_cfg).await;
    let elapsed = started.elapsed();

    assert!(res.is_err(), "tarpit must return error, not succeed");
    assert!(
        elapsed < Duration::from_secs(5),
        "tarpit must time out quickly, took {:?}",
        elapsed
    );
}

#[test]
fn finding_10_inbound_mac_matches_watch_decisions_python_format() {
    let key = derive_key(b"test-inbound-hmac-secret");
    let stream = "{geodineum}:gnode:comms:inbound:production";
    let mac = sign_entry(
        &key,
        stream,
        "telegram",
        "999",
        "111",
        "F",
        "wd:a:deadbeef",
        "",
        "telegram",
        "",
        "private",
        "true",
        "q",
        "77",
    );
    let mut fields = HashMap::new();
    fields.insert("type".into(), "telegram".into());
    fields.insert("chat_id".into(), "999".into());
    fields.insert("operator_id".into(), "111".into());
    fields.insert("operator_name".into(), "F".into());
    fields.insert("text".into(), "wd:a:deadbeef".into());
    fields.insert("reply_to_msg_id".into(), "".into());
    fields.insert("channel_source".into(), "telegram".into());
    fields.insert("ts".into(), "".into());
    fields.insert("chat_type".into(), "private".into());
    fields.insert("is_callback".into(), "true".into());
    fields.insert("callback_query_id".into(), "q".into());
    fields.insert("callback_message_id".into(), "77".into());
    fields.insert("inbound_mac_v".into(), "1".into());
    fields.insert("inbound_mac".into(), mac);

    assert!(verify_entry_fields(&key, stream, &fields));
}
