//! Message dispatcher - routes messages to appropriate channels

use std::sync::Arc;
use tracing::{debug, error, info, instrument, warn};

use std::collections::HashMap;

use crate::channels::{AddressedTo, ChannelConfig, ChannelRegistry, CommsMessage, RecipientConfig};
use crate::error::{CommsError, DispatchError, Result};
use crate::settings::{SiteSettings, SettingsStore};

/// Result of dispatching a message
#[derive(Debug)]
pub struct DispatchResult {
    pub message_id: String,
    pub successful_channels: Vec<String>,
    pub failed_channels: Vec<DispatchError>,
    pub skipped_channels: Vec<String>,
    /// Per channel, what the provider said (an email's `queued as …`), for the archive.
    pub results: Vec<crate::persistence::ChannelResult>,
}

impl DispatchResult {
    pub fn is_success(&self) -> bool {
        !self.successful_channels.is_empty() && self.failed_channels.is_empty()
    }

    pub fn is_partial_success(&self) -> bool {
        !self.successful_channels.is_empty() && !self.failed_channels.is_empty()
    }

    pub fn is_failure(&self) -> bool {
        self.successful_channels.is_empty() && !self.failed_channels.is_empty()
    }

    pub fn has_retryable_failures(&self) -> bool {
        self.failed_channels.iter().any(|e| e.retryable)
    }
}

/// What a site may send the operators, and how many a day. Not settings: a site writes its own.
/// `security`: gShield's findings, which only the operators may act on.
const OPERATOR_TYPES: &[&str] = &["change_request", "lead", "security"];
const OPERATOR_DAILY_CAP: u64 = 50;

/// A message to the operators carries no buttons of the site's (a button in that chat can approve a grant) and says which site sent it.
fn to_operators(message: &CommsMessage) -> CommsMessage {
    let mut m = message.clone();
    if let Some(d) = m.dispatch.as_mut() {
        d.reply_markup = None;
    }
    m.metadata.remove("compact");
    let body = m.content.body.take().unwrap_or_default();
    m.content.body = Some(format!("Site {}\n\n{}", m.site_id, body));
    m
}

/// Dispatches messages to notification channels based on site settings
pub struct MessageDispatcher {
    channel_registry: Arc<ChannelRegistry>,
    settings_store: Arc<SettingsStore>,
    /// When false (default), messages whose resolved DTAP environment is not
    /// "production" are dry-run instead of sent (crate::dtap). The safety gate
    /// — non-prod sites must not emit real email/SMS/Telegram.
    allow_nonprod_send: bool,
    /// Master switch: when true no channel `send` is ever reached.
    delivery_off: bool,
    /// The bot site whose Telegram channel carries a message addressed to the operators.
    operator_site: Option<String>,
    /// The operators' list of the other domains a site's mail may link to.
    link_domains_file: std::path::PathBuf,
}

/// Skip markers that mean "intentionally not sent": acknowledged and archived as
/// skipped, never retried.
pub const SKIP_MARKERS: [&str; 3] = ["disabled", "no_recipients", "nonprod_dry_run"];

/// The skip marker that blocks a send before it is attempted, if any.
pub fn send_block(delivery_off: bool, allow_nonprod_send: bool, environment: &str) -> Option<&'static str> {
    if delivery_off {
        return Some("delivery_off");
    }
    if !crate::dtap::is_production(environment) && !allow_nonprod_send {
        return Some("nonprod_dry_run");
    }
    None
}

impl MessageDispatcher {
    pub fn new(
        channel_registry: Arc<ChannelRegistry>,
        settings_store: Arc<SettingsStore>,
        allow_nonprod_send: bool,
        delivery_off: bool,
    ) -> Self {
        Self {
            channel_registry,
            settings_store,
            allow_nonprod_send,
            delivery_off,
            operator_site: None,
            link_domains_file: super::links::LINK_DOMAINS_FILE.into(),
        }
    }

    pub fn with_operator_site(mut self, site: impl Into<String>) -> Self {
        self.operator_site = Some(site.into());
        self
    }

    pub fn with_link_domains_file(mut self, file: impl Into<std::path::PathBuf>) -> Self {
        self.link_domains_file = file.into();
        self
    }

    /// Dispatch a message to all configured channels
    #[instrument(skip(self, message), fields(message_id = %message.id, site_id = %message.site_id))]
    pub async fn dispatch(&self, message: &CommsMessage) -> Result<DispatchResult> {
        self.dispatch_filtered(message, None).await
    }

    /// Re-dispatch restricted to specific channels (the retry path: only the
    /// channels that failed last time). Routing rules, per-recipient filters
    /// and the DTAP gate all still apply — this only narrows the channel set.
    pub async fn dispatch_channels(
        &self,
        message: &CommsMessage,
        only: &[String],
    ) -> Result<DispatchResult> {
        self.dispatch_filtered(message, Some(only)).await
    }

    async fn dispatch_filtered(
        &self,
        message: &CommsMessage,
        only: Option<&[String]>,
    ) -> Result<DispatchResult> {
        let for_operators;
        let message = if message.to.as_ref().is_some_and(|t| t.operator) {
            for_operators = to_operators(message);
            &for_operators
        } else {
            message
        };
        let site_id = &message.site_id;

        // Load site settings
        let settings = self
            .settings_store
            .get_settings(site_id)
            .await?
            .ok_or_else(|| CommsError::SiteNotFound(site_id.clone()))?;
        let own_links;
        let link_domains = super::links::operator_link_domains(&self.link_domains_file, site_id);
        let message = match super::links::own_links_only(message, &link_domains) {
            Some(m) => {
                own_links = m;
                &own_links
            }
            None => message,
        };

        if !settings.enabled {
            info!(site_id = %site_id, "Site notifications disabled, skipping");
            return Ok(DispatchResult {
                message_id: message.id.clone(),
                successful_channels: vec![],
                failed_channels: vec![],
                skipped_channels: vec!["all (site disabled)".to_string()],
                results: vec![],
            });
        }

        // An addressed message goes by email to its one recipient, never to the
        // site's configured recipients, and only if the site allows its type today.
        // One for the operators goes by Telegram, with the bot site's channel.
        let mut linked: Option<SiteSettings> = None;
        let addressed = match &message.to {
            Some(to) if to.operator => match self.operator_recipient(message).await? {
                Ok((r, bot)) => {
                    linked = Some(bot);
                    Some(r)
                }
                Err(refusal) => {
                    warn!(site_id = %site_id, message_type = %message.message_type, refusal, "Message to the operators not sent");
                    return Ok(DispatchResult {
                        message_id: message.id.clone(),
                        successful_channels: vec![],
                        failed_channels: vec![],
                        skipped_channels: vec![format!("telegram ({})", refusal)],
                        results: vec![],
                    });
                }
            },
            Some(to) if to.telegram.is_some() => {
                // A person's Telegram is reached through GeodineBot (Geodine's tg_send), not this bot.
                warn!(site_id = %site_id, message_type = %message.message_type, "Telegram to a person is not COMMS's: not sent");
                return Ok(DispatchResult {
                    message_id: message.id.clone(),
                    successful_channels: vec![],
                    failed_channels: vec![],
                    skipped_channels: vec!["telegram (person_not_here)".to_string()],
                    results: vec![],
                });
            }
            Some(to) => match self.addressed_recipient(&settings, message, to).await? {
                Ok(r) => Some(r),
                Err(refusal) => {
                    warn!(site_id = %site_id, message_type = %message.message_type, refusal, "Addressed message not sent");
                    return Ok(DispatchResult {
                        message_id: message.id.clone(),
                        successful_channels: vec![],
                        failed_channels: vec![],
                        skipped_channels: vec![format!("email ({})", refusal)],
                        results: vec![],
                    });
                }
            },
            None => None,
        };

        // Determine which channels to use based on routing rules
        let mut channels = if linked.is_some() {
            vec!["telegram".to_string()]
        } else if addressed.is_some() {
            vec!["email".to_string()]
        } else {
            self.determine_channels(&settings, message)
        };
        if let Some(only) = only {
            if !only.is_empty() {
                channels.retain(|c| only.contains(c));
            }
        }

        let mut result = DispatchResult {
            message_id: message.id.clone(),
            successful_channels: vec![],
            failed_channels: vec![],
            skipped_channels: vec![],
            results: vec![],
        };
        let done = |channel: &str, success: bool, provider_id: Option<String>, error: Option<String>| crate::persistence::ChannelResult {
            channel: channel.to_string(), success, provider_id, error, sent_at: Some(chrono::Utc::now().to_rfc3339()),
        };

        // Dispatch to each channel
        for channel_name in channels {
            // Sentinel channels record the message — it lands on the stream and
            // is archived as skipped — without any outbound send. This lets the
            // single COMMS hub carry submissions (anonymous polls, signals) that
            // must be seen by the operator but never emailed/messaged.
            if matches!(channel_name.as_str(), "record" | "log" | "none") {
                result.results.push(done(&channel_name, false, None, Some("recorded only".into())));
                result.skipped_channels.push(channel_name);
                continue;
            }
            match self.dispatch_to_channel(&channel_name, message, linked.as_ref().unwrap_or(&settings), addressed.as_ref()).await {
                Ok(provider_id) => {
                    result.results.push(done(&channel_name, true, provider_id, None));
                    result.successful_channels.push(channel_name);
                }
                Err(e) => {
                    if let CommsError::Channel { channel, message: err_msg } = &e {
                        // "disabled", "no_recipients", and "nonprod_dry_run" are
                        // all legitimate skips — record as skipped, not failed,
                        // so they don't enter the retry queue. A silent Ok(())
                        // here would archive the message as Sent without any
                        // send firing. nonprod_dry_run is the non-prod gate: the
                        // intended recipients were logged in dispatch_to_channel
                        // but no real send fired (non-production environment).
                        if err_msg == "delivery_off" || SKIP_MARKERS.contains(&err_msg.as_str()) {
                            result.results.push(done(channel, false, None, Some(err_msg.clone())));
                            result.skipped_channels.push(channel.clone());
                            continue;
                        }
                    }
                    result.results.push(done(&channel_name, false, None, Some(e.to_string())));
                    result.failed_channels.push(DispatchError::new(
                        channel_name,
                        e,
                        true, // Assume retryable for now
                    ));
                }
            }
        }

        if message.to.as_ref().is_some_and(|t| t.operator) {
            if let (Some(bot), true) = (self.operator_site.as_deref(), result.successful_channels.iter().any(|c| c == "telegram")) {
                if let Err(e) = self.settings_store.count_operator(bot, site_id).await {
                    warn!(site_id = %site_id, error = %e, "Could not count a message to the operators");
                }
            }
        } else if addressed.is_some() && result.successful_channels.iter().any(|c| c == "email" || c == "telegram") {
            let (own, _) = addressed_allowance(&settings, &message.message_type);
            if let Err(e) = self.settings_store.count_addressed(site_id, own).await {
                warn!(site_id = %site_id, error = %e, "Could not count an addressed message against the daily cap");
            }
        }

        // Log result
        if result.is_success() {
            info!(
                channels = ?result.successful_channels,
                "Message dispatched successfully"
            );
        } else if result.is_partial_success() {
            warn!(
                successful = ?result.successful_channels,
                failed = result.failed_channels.len(),
                "Message partially dispatched"
            );
        } else if result.is_failure() {
            error!(
                failed = result.failed_channels.len(),
                "Message dispatch failed"
            );
        }

        Ok(result)
    }

    /// The one recipient of an addressed message, or why it may not be sent (a terminal
    /// skip: retrying cannot change the type, the address or today's count).
    async fn addressed_recipient(
        &self,
        settings: &SiteSettings,
        message: &CommsMessage,
        to: &AddressedTo,
    ) -> Result<std::result::Result<RecipientConfig, &'static str>> {
        if !settings.addressed.types.iter().any(|t| t == &message.message_type) {
            return Ok(Err("addressed_type_refused"));
        }
        let email = to.email.trim();
        if email.parse::<lettre::Address>().is_err() {
            return Ok(Err("addressed_invalid"));
        }
        let (own, cap) = addressed_allowance(settings, &message.message_type);
        if self.settings_store.addressed_sent_today(&message.site_id, own).await? >= cap {
            return Ok(Err("addressed_cap"));
        }
        Ok(Ok(addressed_recipient_config(email, to.name.as_deref())))
    }

    /// The operators' chat, from the bot site's own settings. The sending site's settings and counters are its own to
    /// change, so the types and the cap here are not read from them.
    async fn operator_recipient(
        &self,
        message: &CommsMessage,
    ) -> Result<std::result::Result<(RecipientConfig, SiteSettings), &'static str>> {
        if !OPERATOR_TYPES.contains(&message.message_type.as_str()) {
            return Ok(Err("addressed_type_refused"));
        }
        let Some(site) = self.operator_site.as_deref() else { return Ok(Err("no_bot")) };
        if self.settings_store.operator_sent_today(site, &message.site_id).await? >= OPERATOR_DAILY_CAP {
            return Ok(Err("addressed_cap"));
        }
        let Some(bot) = self.settings_store.get_settings(site).await? else { return Ok(Err("no_bot")) };
        let chat = bot.channels.telegram.as_ref().filter(|c| c.enabled).and_then(|c| c.config.get("chat_id")).and_then(|v| match v {
            serde_json::Value::String(s) if !s.is_empty() => Some(s.clone()),
            serde_json::Value::Number(n) => Some(n.to_string()),
            _ => None,
        });
        let Some(chat) = chat else { return Ok(Err("no_bot")) };
        let mut address = HashMap::new();
        address.insert("chat_id".to_string(), chat);
        Ok(Ok((RecipientConfig { address, types: vec![], min_priority: 5 }, bot)))
    }

    /// Alert the operators once per unconfigured site per UTC day when a message arrives
    /// for a site with no `{site}:comms:config`. Uses the bot site's own Telegram channel
    /// so it does not require the missing site's settings.
    pub async fn alert_operators_unconfigured_site(
        &self,
        unconfigured_site: &str,
        message_id: &str,
        message_type: &str,
    ) -> Result<bool> {
        let Some(bot_site) = self.operator_site.as_deref() else {
            return Ok(false);
        };
        if bot_site == unconfigured_site {
            return Ok(false);
        }
        let Some(bot) = self.settings_store.get_settings(bot_site).await? else {
            warn!(bot_site, unconfigured_site, "Cannot alert operators: operator site has no COMMS settings");
            return Ok(false);
        };
        let chat = bot
            .channels
            .telegram
            .as_ref()
            .filter(|c| c.enabled)
            .and_then(|c| c.config.get("chat_id"))
            .and_then(|v| match v {
                serde_json::Value::String(s) if !s.is_empty() => Some(s.clone()),
                serde_json::Value::Number(n) => Some(n.to_string()),
                _ => None,
            });
        let Some(chat) = chat else {
            warn!(bot_site, unconfigured_site, "Cannot alert operators: operator Telegram channel not configured");
            return Ok(false);
        };
        if !self
            .settings_store
            .claim_daily_unconfigured_alert(bot_site, unconfigured_site)
            .await?
        {
            return Ok(false);
        }

        let mut address = HashMap::new();
        address.insert("chat_id".to_string(), chat);
        let recipient = RecipientConfig {
            address,
            types: vec![],
            min_priority: 5,
        };
        let alert = CommsMessage {
            id: format!("unconfigured-{}-{}", unconfigured_site, chrono::Utc::now().format("%Y%m%d")),
            message_type: "alert".to_string(),
            timestamp: chrono::Utc::now().to_rfc3339(),
            site_id: bot_site.to_string(),
            priority: 2,
            sender: None,
            content: crate::channels::MessageContent {
                subject: Some(format!("COMMS: {} has no settings", unconfigured_site)),
                body: Some(format!(
                    "Site {} sent a '{}' message (id {}) but has no {{{}}}:comms:config in ValKey.\n\nThe message was archived as failed and queued for retry until settings exist (further alerts for this site are suppressed until tomorrow UTC).",
                    unconfigured_site, message_type, message_id, unconfigured_site
                )),
                attachments: HashMap::new(),
            },
            metadata: HashMap::new(),
            environment: "production".to_string(),
            dispatch: None,
            to: None,
        };

        match self.dispatch_to_channel("telegram", &alert, &bot, Some(&recipient)).await {
            Ok(_) => {
                info!(unconfigured_site, message_id, "Alerted operators about unconfigured site");
                Ok(true)
            }
            Err(CommsError::Channel { message: ref err_msg, .. })
                if err_msg == "delivery_off" || SKIP_MARKERS.contains(&err_msg.as_str()) =>
            {
                info!(unconfigured_site, reason = %err_msg, "Unconfigured-site operator alert skipped by send gate");
                Ok(false)
            }
            Err(e) => {
                // Transient send error: release today's dedup slot so a later message can alert.
                self.settings_store
                    .release_daily_unconfigured_alert(bot_site, unconfigured_site)
                    .await
                    .ok();
                warn!(unconfigured_site, error = %e, "Failed to send unconfigured-site operator alert");
                Err(e)
            }
        }
    }

    /// Determine which channels to dispatch to based on settings and message type
    fn determine_channels(&self, settings: &SiteSettings, message: &CommsMessage) -> Vec<String> {
        // Check if message specifies channels
        if let Some(ref dispatch) = message.dispatch {
            if !dispatch.channels.is_empty() {
                return dispatch.channels.clone();
            }
        }

        // Check routing rules
        for rule in &settings.routing_rules {
            if rule.message_type == message.message_type || rule.message_type == "all" {
                return rule.channels.clone();
            }
        }

        // Default: use all enabled channels
        let mut channels = Vec::new();

        if settings.channels.email.as_ref().is_some_and(|c| c.enabled) {
            channels.push("email".to_string());
        }
        if settings.channels.telegram.as_ref().is_some_and(|c| c.enabled) {
            channels.push("telegram".to_string());
        }
        if settings.channels.sms.as_ref().is_some_and(|c| c.enabled) {
            channels.push("sms".to_string());
        }

        channels
    }

    /// Dispatch to a specific channel
    async fn dispatch_to_channel(
        &self,
        channel_name: &str,
        message: &CommsMessage,
        settings: &SiteSettings,
        addressed: Option<&RecipientConfig>,
    ) -> Result<Option<String>> {
        if send_block(self.delivery_off, true, &message.environment) == Some("delivery_off") {
            warn!(
                site_id = %message.site_id,
                message_id = %message.id,
                channel = %channel_name,
                "DELIVERY OFF — recorded, nothing sent"
            );
            return Err(CommsError::Channel {
                channel: channel_name.to_string(),
                message: "delivery_off".to_string(),
            });
        }

        // Get channel provider
        let channel = self.channel_registry.get(channel_name).ok_or_else(|| {
            CommsError::Channel {
                channel: channel_name.to_string(),
                message: "Channel not found".to_string(),
            }
        })?;

        // Get channel config
        let channel_config = self.get_channel_config(channel_name, settings)?;

        if !channel_config.enabled {
            return Err(CommsError::Channel {
                channel: channel_name.to_string(),
                message: "disabled".to_string(),
            });
        }

        // Send to each recipient (an addressed message: only its own)
        let recipients = match addressed {
            Some(r) => vec![r.clone()],
            None => self.filter_recipients(&channel_config, message),
        };

        if recipients.is_empty() {
            // warn! + structured fields so journalctl makes "site has no
            // working recipients" instantly visible. Return a distinct
            // "no_recipients" error so the parent dispatch loop classifies
            // this as a SKIP (not a SUCCESS — no SMTP send happened — and
            // not a retryable FAILURE — retrying won't make recipients
            // appear).
            let configured = channel_config.recipients.len();
            let priority_rejects = channel_config
                .recipients
                .iter()
                .filter(|r| message.priority > r.min_priority)
                .count();
            let type_rejects = channel_config
                .recipients
                .iter()
                .filter(|r| {
                    !r.types.is_empty()
                        && !r.types
                            .iter()
                            .any(|t| t == &message.message_type || t == "all")
                })
                .count();
            warn!(
                site_id = %message.site_id,
                channel = %channel_name,
                message_type = %message.message_type,
                priority = message.priority,
                configured_recipients = configured,
                rejected_by_priority = priority_rejects,
                rejected_by_type = type_rejects,
                "No recipients match — message will NOT be delivered. \
                 Inspect {{site_id}}:comms:config recipients[] and the \
                 per-recipient types/min_priority filters."
            );
            return Err(CommsError::Channel {
                channel: channel_name.to_string(),
                message: "no_recipients".to_string(),
            });
        }

        // Non-prod side-effect gate. Recipients are resolved, so this
        // is the last point before a real send. When the message's resolved
        // DTAP environment is not "production" and the daemon was not started
        // with --allow-nonprod-send, we LOG exactly what would have gone out
        // (so non-prod notifications are still debuggable) but fire no real
        // email/SMS/Telegram. Returns the "nonprod_dry_run" skip so the parent
        // loop ACKs the message (terminal — retrying won't change the
        // environment) and records it as skipped, not sent.
        if send_block(false, self.allow_nonprod_send, &message.environment).is_some() {
            let subject = message.content.subject.as_deref().unwrap_or("(no subject)");
            for recipient in &recipients {
                warn!(
                    site_id = %message.site_id,
                    environment = %message.environment,
                    channel = %channel_name,
                    message_type = %message.message_type,
                    recipient = ?recipient.address,
                    subject = %subject,
                    "NON-PROD DRY-RUN — would send but did NOT (no real delivery). \
                     Start the daemon with --allow-nonprod-send to deliver \
                     non-production messages."
                );
                debug!(
                    channel = %channel_name,
                    recipient = ?recipient.address,
                    body = ?message.content.body,
                    "NON-PROD DRY-RUN — message body that would have been sent"
                );
            }
            return Err(CommsError::Channel {
                channel: channel_name.to_string(),
                message: "nonprod_dry_run".to_string(),
            });
        }

        let mut last_error = None;
        let mut success_count = 0;
        let mut provider_ids: Vec<String> = Vec::new();

        for recipient in &recipients {
            match channel.send(message, recipient, &channel_config).await {
                Ok(send_result) => {
                    debug!(
                        channel = %channel_name,
                        recipient = ?recipient.address,
                        provider_id = ?send_result.provider_id,
                        "Sent notification"
                    );
                    if let Some(p) = send_result.provider_id {
                        provider_ids.push(p);
                    }
                    success_count += 1;
                }
                Err(e) => {
                    warn!(
                        channel = %channel_name,
                        recipient = ?recipient.address,
                        error = %e,
                        "Failed to send notification"
                    );
                    last_error = Some(e);
                }
            }
        }

        // If all sends failed, return the last error
        if success_count == 0 {
            if let Some(e) = last_error {
                return Err(e);
            }
        }

        Ok(if provider_ids.is_empty() { None } else { Some(provider_ids.join("; ")) })
    }

    /// Get channel configuration from settings
    fn get_channel_config(&self, channel_name: &str, settings: &SiteSettings) -> Result<ChannelConfig> {
        let config = match channel_name {
            "email" => settings.channels.email.clone(),
            "telegram" => settings.channels.telegram.clone(),
            "sms" => settings.channels.sms.clone(),
            _ => None,
        };

        config.ok_or_else(|| CommsError::Channel {
            channel: channel_name.to_string(),
            message: "Channel not configured".to_string(),
        })
    }

    /// Filter recipients based on message type and priority
    fn filter_recipients(
        &self,
        channel_config: &ChannelConfig,
        message: &CommsMessage,
    ) -> Vec<RecipientConfig> {
        channel_config
            .recipients
            .iter()
            .filter(|r| r.should_receive(&message.message_type, message.priority))
            .cloned()
            .collect()
    }
}

/// Which daily count an addressed type is held to: its own (`type_caps`), else the site's shared `daily_cap`.
fn addressed_allowance<'a>(settings: &SiteSettings, kind: &'a str) -> (Option<&'a str>, u64) {
    match settings.addressed.type_caps.get(kind) {
        Some(cap) => (Some(kind), *cap),
        None => (None, settings.addressed.daily_cap),
    }
}

/// A recipient entry for one addressed person: every type, every priority.
pub fn addressed_recipient_config(email: &str, name: Option<&str>) -> RecipientConfig {
    let mut address = HashMap::new();
    address.insert("email".to_string(), email.to_string());
    if let Some(n) = name.filter(|n| !n.is_empty()) {
        address.insert("name".to_string(), n.to_string());
    }
    RecipientConfig { address, types: vec![], min_priority: 5 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_addressed_recipient_takes_every_type_and_priority() {
        let r = addressed_recipient_config("ana@example.invalid", Some("Ana"));
        assert!(r.should_receive("planning", 5));
        assert_eq!(r.address.get("email").map(String::as_str), Some("ana@example.invalid"));
        assert_eq!(r.address.get("name").map(String::as_str), Some("Ana"));
        assert!(!addressed_recipient_config("b@example.invalid", Some("")).address.contains_key("name"));
    }

    #[test]
    fn a_header_injection_is_not_an_address() {
        for bad in ["a@b.c\r\nBcc: x@y.z", "a@b.c, x@y.z", "not an address", ""] {
            assert!(bad.parse::<lettre::Address>().is_err(), "{:?} parsed", bad);
        }
        assert!("ana@example.invalid".parse::<lettre::Address>().is_ok());
    }

    #[test]
    fn the_operators_take_security_findings_and_no_other_new_type() {
        assert_eq!(OPERATOR_TYPES, &["change_request", "lead", "security"]);
        assert!(!OPERATOR_TYPES.contains(&"alert"));
    }

    #[test]
    fn a_site_cannot_send_the_operators_a_compact_message() {
        let m = CommsMessage {
            id: "m-1".into(),
            message_type: "lead".into(),
            timestamp: "2026-11-17T12:00:00Z".into(),
            site_id: "some_site".into(),
            priority: 3,
            sender: None,
            content: crate::channels::MessageContent { subject: Some("S".into()), body: Some("B".into()), attachments: HashMap::new() },
            metadata: HashMap::from([("compact".to_string(), serde_json::json!(true))]),
            environment: "production".into(),
            dispatch: None,
            to: None,
        };
        let o = to_operators(&m);
        assert!(!o.metadata.contains_key("compact"));
        assert_eq!(o.content.body.as_deref(), Some("Site some_site\n\nB"));
    }

    #[test]
    fn delivery_off_blocks_production() {
        assert_eq!(send_block(true, true, "production"), Some("delivery_off"));
        assert_eq!(send_block(true, false, "production"), Some("delivery_off"));
    }

    #[test]
    fn delivery_on_keeps_the_dtap_gate() {
        assert_eq!(send_block(false, false, "staging"), Some("nonprod_dry_run"));
        assert_eq!(send_block(false, true, "staging"), None);
        assert_eq!(send_block(false, false, "production"), None);
    }
}
