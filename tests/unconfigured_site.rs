//! Unconfigured-site handling: archive as failed, alert operators once per site per UTC day,
//! and deliver automatically via retry once `{site}:comms:config` exists.

use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use geodineum_comms::channels::{
    ChannelConfig, ChannelRegistry, CommsMessage, MessageContent, NotificationChannel, RateLimit,
    RecipientConfig, RenderedContent, SendResult,
};
use geodineum_comms::error::{CommsError, Result};
use geodineum_comms::persistence::{ChannelResult, MessageQuery, MessageStatus, MessageStore};
use geodineum_comms::retry::RetryManager;
use geodineum_comms::router::MessageDispatcher;
use geodineum_comms::settings::{SettingsStore, SiteSettings};
use geodineum_comms::templates::TemplateRenderer;

struct Recorder {
    channel_name: &'static str,
    sent: Mutex<Vec<(String, String)>>, // (recipient_addr, subject)
}

impl Recorder {
    fn new(channel_name: &'static str) -> Self {
        Self {
            channel_name,
            sent: Mutex::new(Vec::new()),
        }
    }

    fn take(&self) -> Vec<(String, String)> {
        std::mem::take(&mut *self.sent.lock().unwrap())
    }
}

#[async_trait]
impl NotificationChannel for Recorder {
    fn name(&self) -> &str {
        self.channel_name
    }
    async fn send(&self, m: &CommsMessage, r: &RecipientConfig, _c: &ChannelConfig) -> Result<SendResult> {
        let addr = r
            .address
            .get("chat_id")
            .or_else(|| r.address.get("email"))
            .cloned()
            .unwrap_or_default();
        self.sent
            .lock()
            .unwrap()
            .push((addr, m.content.subject.clone().unwrap_or_default()));
        Ok(SendResult::success())
    }
    fn validate_config(&self, _c: &ChannelConfig) -> Result<()> {
        Ok(())
    }
    fn default_rate_limit(&self) -> RateLimit {
        RateLimit::default()
    }
    async fn render_content(&self, _m: &CommsMessage, _t: Option<&str>) -> Result<RenderedContent> {
        Ok(RenderedContent {
            subject: None,
            body: String::new(),
            body_html: None,
        })
    }
}

fn sample_msg(site: &str, id: &str) -> CommsMessage {
    CommsMessage {
        id: id.into(),
        message_type: "contact".into(),
        timestamp: "2026-12-01T12:00:00Z".into(),
        site_id: site.into(),
        priority: 3,
        sender: None,
        content: MessageContent {
            subject: Some("Hello from unconfigured site".into()),
            body: Some("Please do not drop me.".into()),
            attachments: HashMap::new(),
        },
        metadata: HashMap::new(),
        environment: "production".into(),
        dispatch: None,
        to: None,
    }
}

/// Pure SQLite archive lifecycle test (runs without ValKey):
/// missing config archives as Failed with a `"config"` channel result, then updates to Sent on retry.
#[test]
fn unconfigured_site_message_archives_as_failed_then_sent() {
    let dir = std::env::temp_dir().join(format!("comms-unconf-{}", uuid::Uuid::new_v4()));
    let store = MessageStore::new(&dir).unwrap();
    let msg = sample_msg("brandnew_nl", "msg-1");

    store.archive_received(&msg.site_id, &msg, "1700000000000-0").unwrap();
    store
        .update_status(&msg.site_id, &msg.id, MessageStatus::Failed)
        .unwrap();
    store
        .record_channel_result(
            &msg.site_id,
            &msg.id,
            &ChannelResult {
                channel: "config".into(),
                success: false,
                provider_id: None,
                error: Some("Site not found: brandnew_nl".into()),
                sent_at: Some("2026-12-01T12:00:00Z".into()),
            },
        )
        .unwrap();

    let failed = store
        .list_messages(
            &msg.site_id,
            &MessageQuery {
                status: Some(MessageStatus::Failed),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].id, "msg-1");
    assert_eq!(failed[0].channel_results().len(), 1);
    assert_eq!(failed[0].channel_results()[0].channel, "config");

    // Once settings exist and retry delivers, status flips to Sent.
    store
        .update_status(&msg.site_id, &msg.id, MessageStatus::Sent)
        .unwrap();
    let sent = store
        .list_messages(
            &msg.site_id,
            &MessageQuery {
                status: Some(MessageStatus::Sent),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(sent.len(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

/// ValKey-backed test (runs when COMMS_TEST_VALKEY_PORT is set):
/// 1. Dispatching for an unconfigured site returns SiteNotFound.
/// 2. Operator alert fires once per site per UTC day (second call is suppressed; another site still alerts).
/// 3. Recording retry + saving settings + expedite_site makes the retry due immediately and delivers.
#[tokio::test]
async fn unconfigured_site_alerts_once_per_day_and_retries_when_config_appears() {
    let Ok(port) = std::env::var("COMMS_TEST_VALKEY_PORT") else {
        return;
    };
    let client = redis::Client::open(format!("redis://127.0.0.1:{}", port)).expect("test ValKey");
    let conn = client
        .get_multiplexed_async_connection()
        .await
        .expect("test ValKey");

    let bot_site = format!("bot_{}", uuid::Uuid::new_v4().simple());
    let site_a = format!("unconf_a_{}", uuid::Uuid::new_v4().simple());
    let site_b = format!("unconf_b_{}", uuid::Uuid::new_v4().simple());

    // Configure operator bot site with Telegram enabled
    let settings_store = Arc::new(SettingsStore::new(conn.clone()));
    let mut bot_cfg = SiteSettings::new(&bot_site);
    bot_cfg.channels.telegram = Some(ChannelConfig {
        enabled: true,
        config: HashMap::from([("chat_id".to_string(), serde_json::json!("999000"))]),
        recipients: vec![],
    });
    settings_store.save_settings(&bot_cfg).await.unwrap();

    let renderer = Arc::new(TemplateRenderer::new("templates").expect("template renderer"));
    let mut registry = ChannelRegistry::new(renderer);
    let tg_recorder = Arc::new(Recorder::new("telegram"));
    let email_recorder = Arc::new(Recorder::new("email"));
    registry.register(tg_recorder.clone());
    registry.register(email_recorder.clone());

    let dispatcher = MessageDispatcher::new(Arc::new(registry), settings_store.clone(), true, false)
        .with_operator_site(&bot_site);
    let retry_manager = RetryManager::new(conn.clone());

    let msg_a1 = sample_msg(&site_a, "m-a1");
    let msg_a2 = sample_msg(&site_a, "m-a2");
    let msg_b1 = sample_msg(&site_b, "m-b1");

    // 1. Missing settings yields SiteNotFound
    assert!(matches!(
        dispatcher.dispatch(&msg_a1).await,
        Err(CommsError::SiteNotFound(_))
    ));

    // 2. Daily operator alert fires once for site_a, suppresses second, still alerts for site_b
    assert!(dispatcher
        .alert_operators_unconfigured_site(&site_a, &msg_a1.id, &msg_a1.message_type)
        .await
        .unwrap());
    assert!(!dispatcher
        .alert_operators_unconfigured_site(&site_a, &msg_a2.id, &msg_a2.message_type)
        .await
        .unwrap());
    assert!(dispatcher
        .alert_operators_unconfigured_site(&site_b, &msg_b1.id, &msg_b1.message_type)
        .await
        .unwrap());

    let alerts = tg_recorder.take();
    assert_eq!(alerts.len(), 2);
    assert_eq!(alerts[0].0, "999000");
    assert!(alerts[0].1.contains(&site_a));
    assert!(alerts[1].1.contains(&site_b));

    // 3. Record retry for msg_a1, then save settings for site_a and expedite
    let unconf_policy = RetryManager::unconfigured_retry_settings();
    retry_manager
        .record_failure(
            &msg_a1.id,
            &site_a,
            &format!("{{{}}}:comms:stream", site_a),
            "1700000000000-0",
            "Site not found",
            vec![],
            Some(&unconf_policy),
        )
        .await
        .unwrap();

    let mut cfg_a = SiteSettings::new(&site_a);
    cfg_a.channels.email = Some(ChannelConfig {
        enabled: true,
        config: HashMap::new(),
        recipients: vec![RecipientConfig {
            address: HashMap::from([("email".to_string(), "owner@example.invalid".to_string())]),
            types: vec![],
            min_priority: 5,
        }],
    });
    settings_store.save_settings(&cfg_a).await.unwrap();
    settings_store.invalidate_cache(&site_a);

    let expedited = retry_manager.expedite_site(&site_a).await.unwrap();
    assert_eq!(expedited, 1);

    let due = retry_manager.get_due_retries().await.unwrap();
    let ours = due.iter().find(|r| r.message_id == msg_a1.id).expect("retry should be due");
    let res = dispatcher
        .dispatch_channels(&msg_a1, &ours.failed_channels)
        .await
        .unwrap();
    assert!(res.is_success());
    assert_eq!(email_recorder.take().len(), 1);
}
