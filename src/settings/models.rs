//! Settings data models

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::channels::ChannelConfig;

/// Complete site settings
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SiteSettings {
    /// Site identifier
    pub site_id: String,

    /// Whether notifications are enabled for this site
    #[serde(default = "default_true")]
    pub enabled: bool,

    /// Channel-specific settings
    pub channels: ChannelSettings,

    /// Routing rules for message types
    #[serde(default)]
    pub routing_rules: Vec<RoutingRule>,

    /// Spam filter settings
    #[serde(default)]
    pub filters: FilterSettings,

    /// Messages addressed to one person (`to`): which types may, and how many a day
    #[serde(default)]
    pub addressed: AddressedSettings,
}

/// A producer may name the one person a message goes to, only for these types, at most
/// `daily_cap` a UTC day per site. Planning's invitations and offers are the first user.
/// A type in `type_caps` has its own allowance a UTC day, counted apart: other types cannot
/// use it up, and it does not count against `daily_cap` (a shop's order mail).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AddressedSettings {
    #[serde(default = "default_addressed_types")]
    pub types: Vec<String>,
    #[serde(default = "default_addressed_cap")]
    pub daily_cap: u64,
    #[serde(default)]
    pub type_caps: HashMap<String, u64>,
}

fn default_addressed_types() -> Vec<String> {
    vec!["planning".to_string()]
}

fn default_addressed_cap() -> u64 {
    200
}

impl Default for AddressedSettings {
    fn default() -> Self {
        Self {
            types: default_addressed_types(),
            daily_cap: default_addressed_cap(),
            type_caps: HashMap::new(),
        }
    }
}

fn default_true() -> bool {
    true
}

/// Channel-specific settings container
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ChannelSettings {
    pub email: Option<ChannelConfig>,
    pub telegram: Option<ChannelConfig>,
    pub sms: Option<ChannelConfig>,
    /// Additional custom channels
    #[serde(flatten)]
    pub custom: HashMap<String, ChannelConfig>,
}

/// Routing rule for message types
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoutingRule {
    /// Message type to match (or "all")
    #[serde(rename = "type")]
    pub message_type: String,

    /// Channels to dispatch to
    pub channels: Vec<String>,

    /// Optional priority override
    pub priority_override: Option<u8>,
}

/// Filter settings (spam, blocklists, etc.)
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FilterSettings {
    /// Enable spam filtering
    #[serde(default)]
    pub spam_enabled: bool,

    /// Action to take on spam
    #[serde(default = "default_spam_action")]
    pub spam_action: SpamAction,

    /// Keywords blocklist
    #[serde(default)]
    pub keywords_blocklist: Vec<String>,

    /// IP address blocklist
    #[serde(default)]
    pub ip_blocklist: Vec<String>,

    /// Email domain blocklist
    #[serde(default)]
    pub email_blocklist: Vec<String>,
}

fn default_spam_action() -> SpamAction {
    SpamAction::Flag
}

/// Action to take when spam is detected
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SpamAction {
    /// Reject the message entirely: not delivered, not archived (gCore's form calls it `drop`)
    #[serde(alias = "drop")]
    Reject,
    /// Flag but still process
    #[default]
    Flag,
    /// Move to quarantine
    Quarantine,
}

/// Retry configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetrySettings {
    /// Maximum retry attempts
    #[serde(default = "default_max_attempts")]
    pub max_attempts: u32,

    /// Base delay in seconds (for exponential backoff)
    #[serde(default = "default_base_delay")]
    pub base_delay_secs: u64,

    /// Maximum delay in seconds
    #[serde(default = "default_max_delay")]
    pub max_delay_secs: u64,
}

fn default_max_attempts() -> u32 {
    5
}

fn default_base_delay() -> u64 {
    30
}

fn default_max_delay() -> u64 {
    3600
}

impl Default for RetrySettings {
    fn default() -> Self {
        Self {
            max_attempts: default_max_attempts(),
            base_delay_secs: default_base_delay(),
            max_delay_secs: default_max_delay(),
        }
    }
}

impl SiteSettings {
    /// Create settings with defaults for a site
    pub fn new(site_id: impl Into<String>) -> Self {
        Self {
            site_id: site_id.into(),
            enabled: true,
            channels: ChannelSettings::default(),
            routing_rules: vec![],
            filters: FilterSettings::default(),
            addressed: AddressedSettings::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channels::telegram::TelegramConfig;

    /// The exact shape an operator writes to {site}:comms:config to stand up
    /// an operator channel that can carry approval buttons. Asserted here
    /// against the code that consumes it, because a config that fails to
    /// deserialize takes the site's OTHER channels down with it —
    /// get_settings returns Err for the whole site, not just the bad channel.
    const OPERATOR_CHANNEL_CONFIG: &str = r#"{
      "site_id": "geodine",
      "enabled": true,
      "channels": {
        "email": {
          "enabled": true,
          "config": {},
          "recipients": [{"email": "operator@example.test"}]
        },
        "telegram": {
          "enabled": true,
          "config": {
            "bot_token": "0000000000:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "chat_id": "1234567890"
          },
          "recipients": [{"chat_id": "1234567890"}]
        }
      }
    }"#;

    #[test]
    fn operator_channel_config_deserializes() {
        let s: SiteSettings = serde_json::from_str(OPERATOR_CHANNEL_CONFIG).unwrap();
        assert_eq!(s.site_id, "geodine");
        assert!(s.enabled);
        let tg = s.channels.telegram.expect("telegram channel missing");
        assert!(tg.enabled);
        assert_eq!(tg.recipients.len(), 1);
        // The flattened address map is what bot.rs reads to pick a chat.
        assert_eq!(tg.recipients[0].address.get("chat_id").map(String::as_str), Some("1234567890"));
        // Default min_priority must admit a grant notification (priority 2).
        assert!(tg.recipients[0].should_receive("alert", 2));
    }

    #[test]
    fn operator_channel_yields_a_usable_telegram_config() {
        let s: SiteSettings = serde_json::from_str(OPERATOR_CHANNEL_CONFIG).unwrap();
        let cfg = TelegramConfig::from_channel_config(&s.channels.telegram.unwrap())
            .expect("TelegramConfig extraction failed — bot_token/chat_id shape is wrong");
        assert!(!cfg.bot_token.is_empty());
        assert_eq!(cfg.chat_id, "1234567890");
        // Grant bodies contain -, ., (, ) — escape_markdown_v2 handles them,
        // so the default parse mode is safe to inherit.
        assert_eq!(cfg.parse_mode, "MarkdownV2");
    }

    /// The site writes these settings, so the other domains its mail may link to are not among them: a
    /// `link_domains` a site saves is read as nothing (the operators keep that list, router/links.rs).
    #[test]
    fn link_domains_in_site_settings_is_not_read() {
        let s: SiteSettings = serde_json::from_str(r#"{"site_id":"x_nl","channels":{},"link_domains":["evil.example"]}"#).unwrap();
        assert!(!serde_json::to_string(&s).unwrap().contains("evil.example"));
    }

    /// The custom-channel flatten means an unrecognised key under `channels`
    /// is parsed AS a ChannelConfig. A typo like "telegrm" therefore does not
    /// error — it silently becomes a custom channel nothing dispatches to.
    #[test]
    fn a_misspelled_channel_is_silently_accepted() {
        let s: SiteSettings = serde_json::from_str(
            r#"{"site_id":"x","channels":{"telegrm":{"enabled":true,"config":{},"recipients":[]}}}"#,
        )
        .unwrap();
        assert!(s.channels.telegram.is_none());
        assert!(s.channels.custom.contains_key("telegrm"));
    }

    /// Unused per-site `retry`, `rate_limits`, and per-channel `rate_limit` were dropped from the
    /// schema. Legacy `{site}:comms:config` documents that still carry them must deserialize cleanly
    /// and omit them when saved again.
    #[test]
    fn legacy_unused_rate_and_retry_fields_are_ignored() {
        let legacy = r#"{
            "site_id": "legacy_nl",
            "enabled": true,
            "channels": {
                "email": {
                    "enabled": true,
                    "config": {},
                    "recipients": [],
                    "rate_limit": { "max_per_minute": 5, "max_per_hour": 50, "max_per_day": 500 }
                }
            },
            "rate_limits": { "email": { "max_per_minute": 5, "max_per_hour": 50, "max_per_day": 500 } },
            "retry": { "max_attempts": 9, "base_delay_secs": 30, "max_delay_secs": 900 }
        }"#;
        let s: SiteSettings = serde_json::from_str(legacy).unwrap();
        assert_eq!(s.site_id, "legacy_nl");
        assert!(s.channels.email.as_ref().is_some_and(|e| e.enabled));
        let out = serde_json::to_string(&s).unwrap();
        assert!(!out.contains("rate_limits"));
        assert!(!out.contains("rate_limit"));
        assert!(!out.contains("\"retry\""));
    }
}
