//! SMTP Email Provider using lettre

use async_trait::async_trait;
use lettre::{
    message::{header::ContentType, Mailbox, MultiPart, SinglePart},
    transport::smtp::{
        authentication::Credentials,
        client::{Tls, TlsParameters},
        AsyncSmtpTransport,
    },
    AsyncTransport, Message,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tracing::{debug, error, info, instrument};

/// Default per-I/O socket timeout for SMTP operations (connect/read/write).
pub const DEFAULT_SMTP_IO_TIMEOUT_SECS: u64 = 15;
/// Default overall wall-clock deadline for a single SMTP delivery attempt
/// (bounds slow-drip tarpits that trickle bytes within the per-I/O timeout).
pub const DEFAULT_SMTP_SEND_TIMEOUT_SECS: u64 = 20;
/// Root-owned allowlist of permitted external SMTP relays (`host` or `host:port`, one per line).
pub const ALLOWED_SMTP_HOSTS_FILE: &str = "/etc/geodineum/mail/allowed-smtp-hosts";

fn smtp_io_timeout() -> Duration {
    let secs = std::env::var("COMMS_SMTP_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_SMTP_IO_TIMEOUT_SECS)
        .clamp(1, 60);
    Duration::from_secs(secs)
}

fn smtp_send_timeout() -> Duration {
    let secs = std::env::var("COMMS_SMTP_SEND_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_SMTP_SEND_TIMEOUT_SECS)
        .clamp(1, 60);
    Duration::from_secs(secs)
}

fn is_local_smtp_relay(host: &str, port: u16) -> bool {
    let h = host.trim().trim_matches(|c| c == '[' || c == ']');
    let is_loopback = h.eq_ignore_ascii_case("localhost")
        || h.parse::<std::net::IpAddr>()
            .map_or(false, |ip| ip.is_loopback());
    is_loopback && matches!(port, 25 | 587 | 465 | 2525)
}

fn entry_matches_host(entry: &str, host: &str, port: u16) -> bool {
    let e = entry.trim().to_ascii_lowercase();
    if e.is_empty() || e.starts_with('#') {
        return false;
    }
    if e == "*" {
        return true;
    }
    let h = host.trim().trim_matches(|c| c == '[' || c == ']').to_ascii_lowercase();
    if let Some((eh, ep)) = e.rsplit_once(':') {
        let eh_clean = eh.trim_matches(|c| c == '[' || c == ']');
        if let Ok(p) = ep.parse::<u16>() {
            return eh_clean == h && p == port;
        }
    }
    e.trim_matches(|c| c == '[' || c == ']') == h
}

/// Validate that `smtp_host:smtp_port` is permitted by the root-owned relay policy.
/// By default, only the local mail relay (loopback on standard SMTP ports 25/465/587/2525)
/// is allowed unless explicitly listed in `/etc/geodineum/mail/allowed-smtp-hosts` or
/// `COMMS_ALLOWED_SMTP_HOSTS`. This prevents tenants from aiming COMMS at external tarpits
/// or internal non-SMTP services (SSRF).
pub fn validate_smtp_target(
    host: &str,
    port: u16,
    allowlist_file_body: Option<&str>,
    allowlist_env: Option<&str>,
) -> Result<()> {
    let trimmed = host.trim();
    if trimmed.is_empty()
        || trimmed.contains(char::is_whitespace)
        || trimmed.contains('\r')
        || trimmed.contains('\n')
    {
        return Err(CommsError::Validation("Invalid SMTP host".into()));
    }
    if port == 0 {
        return Err(CommsError::Validation("Invalid SMTP port 0".into()));
    }
    if is_local_smtp_relay(trimmed, port) {
        return Ok(());
    }
    if let Some(env_list) = allowlist_env {
        if env_list
            .split(',')
            .any(|e| entry_matches_host(e, trimmed, port))
        {
            return Ok(());
        }
    }
    if let Some(body) = allowlist_file_body {
        if body
            .lines()
            .map(|l| l.split('#').next().unwrap_or(""))
            .any(|l| entry_matches_host(l, trimmed, port))
        {
            return Ok(());
        }
    }
    Err(CommsError::Email(format!(
        "SMTP target '{}:{}' is not an allowed relay (configure {} or use local relay)",
        trimmed, port, ALLOWED_SMTP_HOSTS_FILE
    )))
}

use crate::channels::channel::{
    ChannelConfig, CommsMessage, NotificationChannel, RateLimit, RecipientConfig, RenderedContent,
    SendResult,
};
use crate::error::{CommsError, Result};
use crate::templates::TemplateRenderer;

/// SMTP-specific configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmtpConfig {
    #[serde(default = "default_smtp_host")]
    pub smtp_host: String,
    #[serde(default = "default_smtp_port")]
    pub smtp_port: u16,
    // gCore's Comms admin does not write auth fields for a localhost relay;
    // empty user ⇒ no SMTP auth (see get_transport). Required-but-absent here
    // was the "missing field smtp_user" launch bug.
    #[serde(default)]
    pub smtp_user: String,
    #[serde(default)]
    pub smtp_pass: String,
    // gCore writes `from_address`; accept it as an alias so a UI-configured site
    // deserializes without a schema migration ("missing field from_email" bug).
    #[serde(alias = "from_address", default)]
    pub from_email: String,
    #[serde(default = "default_from_name")]
    pub from_name: String,
    pub reply_to: Option<String>,
    // gCore writes `smtp_tls`; accept it as an alias. Absent ⇒ see SmtpConfig::tls.
    #[serde(alias = "smtp_tls", default)]
    pub use_tls: Option<bool>,
}

fn default_smtp_host() -> String {
    "localhost".to_string()
}
fn default_smtp_port() -> u16 {
    25
}
fn default_from_name() -> String {
    "Geodineum".to_string()
}

impl SmtpConfig {
    /// An unset TLS flag means plaintext for a loopback relay (its certificate is
    /// the host's self-signed one) and STARTTLS/SMTPS for anything else.
    pub fn tls(&self) -> bool {
        self.use_tls.unwrap_or_else(|| {
            let h = self.smtp_host.trim_matches(|c| c == '[' || c == ']');
            !(h.eq_ignore_ascii_case("localhost")
                || h.parse::<std::net::IpAddr>().map_or(false, |ip| ip.is_loopback()))
        })
    }

    /// Extract SmtpConfig from generic ChannelConfig
    pub fn from_channel_config(config: &ChannelConfig) -> Result<Self> {
        let config_json = serde_json::to_value(&config.config)
            .map_err(|e| CommsError::Config(format!("Failed to serialize config: {}", e)))?;

        serde_json::from_value(config_json)
            .map_err(|e| CommsError::Config(format!("Invalid SMTP config: {}", e)))
    }
}

/// Email notification channel using SMTP
pub struct EmailChannel {
    template_renderer: Arc<TemplateRenderer>,
    transport: RwLock<Option<AsyncSmtpTransport<lettre::Tokio1Executor>>>,
    sender_files: super::sender_policy::SenderFiles,
}

impl EmailChannel {
    pub fn new(template_renderer: Arc<TemplateRenderer>) -> Self {
        Self {
            template_renderer,
            transport: RwLock::new(None),
            sender_files: Default::default(),
        }
    }

    pub fn with_sender_files(mut self, files: super::sender_policy::SenderFiles) -> Self {
        self.sender_files = files;
        self
    }

    /// Get or create the SMTP transport
    async fn get_transport(
        &self,
        smtp_config: &SmtpConfig,
    ) -> Result<AsyncSmtpTransport<lettre::Tokio1Executor>> {
        // Check if we have a cached transport
        {
            let guard = self.transport.read().await;
            if guard.is_some() {
                // For now, always create new - could add connection pooling later
            }
        }

        // Enforce root-owned SMTP relay policy before opening any socket.
        let file_policy = std::fs::read_to_string(ALLOWED_SMTP_HOSTS_FILE).ok();
        let env_policy = std::env::var("COMMS_ALLOWED_SMTP_HOSTS").ok();
        validate_smtp_target(
            &smtp_config.smtp_host,
            smtp_config.smtp_port,
            file_policy.as_deref(),
            env_policy.as_deref(),
        )?;

        let io_timeout = smtp_io_timeout();

        // Create new transport
        // Only set credentials if smtp_user is non-empty (localhost relay needs no auth)
        let creds = if !smtp_config.smtp_user.is_empty() {
            Some(Credentials::new(smtp_config.smtp_user.clone(), smtp_config.smtp_pass.clone()))
        } else {
            None
        };

        let transport = if smtp_config.tls() {
            if smtp_config.smtp_port == 465 {
                // Implicit TLS (SMTPS)
                let mut builder = AsyncSmtpTransport::<lettre::Tokio1Executor>::relay(&smtp_config.smtp_host)
                    .map_err(|e| CommsError::Email(format!("Failed to create relay: {}", e)))?;
                if let Some(c) = creds {
                    builder = builder.credentials(c);
                }
                builder.port(smtp_config.smtp_port).timeout(Some(io_timeout)).build()
            } else {
                // STARTTLS (port 587)
                let tls_params = TlsParameters::new(smtp_config.smtp_host.clone())
                    .map_err(|e| CommsError::Email(format!("Failed to create TLS params: {}", e)))?;

                let mut builder = AsyncSmtpTransport::<lettre::Tokio1Executor>::relay(&smtp_config.smtp_host)
                    .map_err(|e| CommsError::Email(format!("Failed to create relay: {}", e)))?;
                if let Some(c) = creds {
                    builder = builder.credentials(c);
                }
                builder.port(smtp_config.smtp_port)
                    .tls(Tls::Required(tls_params))
                    .timeout(Some(io_timeout))
                    .build()
            }
        } else {
            // No TLS — common for localhost relay (Postfix on port 25)
            let mut builder = AsyncSmtpTransport::<lettre::Tokio1Executor>::builder_dangerous(&smtp_config.smtp_host);
            if let Some(c) = creds {
                builder = builder.credentials(c);
            }
            builder.port(smtp_config.smtp_port).timeout(Some(io_timeout)).build()
        };

        Ok(transport)
    }

    /// Build the email message
    fn build_message(
        &self,
        smtp_config: &SmtpConfig,
        message: &CommsMessage,
        recipient_email: &str,
        content: &RenderedContent,
    ) -> Result<Message> {
        let service_id = &message.site_id;
        // Only send as a sender authorized for THIS site; unauthorized
        // senders fall back to the ecosystem default or fail closed (see sender_policy).
        let sender = super::sender_policy::resolve(&self.sender_files, service_id, &message.message_type, &smtp_config.from_email);
        if !sender.authorized {
            return Err(CommsError::Email(format!(
                "Sender '{}' is not authorized for site '{}'",
                smtp_config.from_email, service_id
            )));
        }
        // The display name is DATA, never parsed as address syntax:
        // Mailbox::new encodes any name correctly. The old format!+parse
        // rejected RFC-comment characters — a from_name containing "(web)"
        // failed construction and silently killed every mail of a site.
        let from_addr: lettre::Address = sender
            .from_email
            .parse()
            .map_err(|e| CommsError::Email(format!("Invalid from address '{}': {}", sender.from_email, e)))?;
        let from = Mailbox::new(Some(smtp_config.from_name.clone()), from_addr);

        let to: Mailbox = recipient_email
            .parse()
            .map_err(|e| CommsError::Email(format!("Invalid recipient address: {}", e)))?;

        let subject = content
            .subject
            .as_deref()
            .unwrap_or("Notification from gNode");

        // The Message-ID names this COMMS message, so the mail log's lines for it can be found (`geodineum-comms watch`, the ledger).
        let domain = sender.from_email.rsplit_once('@').map(|(_, d)| d).unwrap_or("localhost");
        let mut builder = Message::builder()
            .from(from)
            .to(to)
            .subject(subject)
            .message_id(Some(message_id_for(&message.id, domain)));

        // The operators' reply-to for this type, else the site's configured one;
        // when the sender was replaced by the fallback and neither exists, keep
        // the site's own address so answers still reach the service identity.
        if let Some(reply_to) = sender.reply_to.as_ref().or(smtp_config.reply_to.as_ref()) {
            let reply_to_mailbox: Mailbox = reply_to
                .parse()
                .map_err(|e| CommsError::Email(format!("Invalid reply-to address: {}", e)))?;
            builder = builder.reply_to(reply_to_mailbox);
        } else if sender.fallback_applied {
            if let Ok(rt) = smtp_config.from_email.parse::<Mailbox>() {
                builder = builder.reply_to(rt);
            }
        }

        // Build multipart message if we have HTML
        let message = if let Some(ref html) = content.body_html {
            builder
                .multipart(
                    MultiPart::alternative()
                        .singlepart(
                            SinglePart::builder()
                                .header(ContentType::TEXT_PLAIN)
                                .body(content.body.clone()),
                        )
                        .singlepart(
                            SinglePart::builder()
                                .header(ContentType::TEXT_HTML)
                                .body(html.clone()),
                        ),
                )
                .map_err(|e| CommsError::Email(format!("Failed to build message: {}", e)))?
        } else {
            builder
                .body(content.body.clone())
                .map_err(|e| CommsError::Email(format!("Failed to build message: {}", e)))?
        };

        Ok(message)
    }
}

/// `<comms.<id>@<domain>>` with the id reduced to what a Message-ID may carry.
pub fn message_id_for(comms_id: &str, domain: &str) -> String {
    let id: String = comms_id.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '.').take(80).collect();
    format!("<comms.{}@{}>", if id.is_empty() { "x" } else { &id }, domain)
}

#[async_trait]
impl NotificationChannel for EmailChannel {
    fn name(&self) -> &str {
        "email"
    }

    #[instrument(skip(self, message, config), fields(message_id = %message.id, recipient = ?recipient.address.get("email")))]
    async fn send(
        &self,
        message: &CommsMessage,
        recipient: &RecipientConfig,
        config: &ChannelConfig,
    ) -> Result<SendResult> {
        let smtp_config = SmtpConfig::from_channel_config(config)?;

        let recipient_email = recipient
            .address
            .get("email")
            .ok_or_else(|| CommsError::Validation("Recipient email not found".into()))?;

        info!(
            recipient = %recipient_email,
            message_type = %message.message_type,
            "Sending email notification"
        );

        // Render content
        let content = self
            .render_content(message, Some(&message.message_type))
            .await?;

        // Build message
        let email_message = self.build_message(&smtp_config, message, recipient_email, &content)?;

        // Get transport and send with an overall wall-clock deadline so a slow-drip
        // tarpit can never stall the dispatch loop.
        let transport = self.get_transport(&smtp_config).await?;
        let send_deadline = smtp_send_timeout();

        match tokio::time::timeout(send_deadline, transport.send(email_message)).await {
            Ok(Ok(response)) => {
                let message_id = response
                    .message()
                    .next()
                    .map(|m| m.to_string())
                    .unwrap_or_default();

                debug!(message_id = %message_id, "Email sent successfully");

                Ok(SendResult::success_with_id(message_id)
                    .with_metadata("smtp_code", response.code().to_string()))
            }
            Ok(Err(e)) => {
                error!(error = %e, "Failed to send email");
                Err(CommsError::Email(format!("Send failed: {}", e)))
            }
            Err(_) => {
                error!(
                    host = %smtp_config.smtp_host,
                    port = smtp_config.smtp_port,
                    timeout_secs = send_deadline.as_secs(),
                    "SMTP send timed out"
                );
                Err(CommsError::Email(format!(
                    "SMTP send timed out after {}s",
                    send_deadline.as_secs()
                )))
            }
        }
    }

    fn validate_config(&self, config: &ChannelConfig) -> Result<()> {
        let smtp_config = SmtpConfig::from_channel_config(config)?;

        if smtp_config.smtp_host.is_empty() {
            return Err(CommsError::Validation("SMTP host is required".into()));
        }
        if smtp_config.smtp_user.is_empty() {
            return Err(CommsError::Validation("SMTP user is required".into()));
        }
        if smtp_config.smtp_pass.is_empty() {
            return Err(CommsError::Validation("SMTP password is required".into()));
        }
        if smtp_config.from_email.is_empty() {
            return Err(CommsError::Validation("From email is required".into()));
        }

        // Validate recipients have email addresses
        for (i, recipient) in config.recipients.iter().enumerate() {
            if !recipient.address.contains_key("email") {
                return Err(CommsError::Validation(format!(
                    "Recipient {} missing email address",
                    i
                )));
            }
        }

        Ok(())
    }

    fn default_rate_limit(&self) -> RateLimit {
        RateLimit {
            max_requests: 100,
            window_secs: 60,
        }
    }

    async fn render_content(
        &self,
        message: &CommsMessage,
        template_name: Option<&str>,
    ) -> Result<RenderedContent> {
        let template_key = format!(
            "email/{}",
            template_name.unwrap_or(&message.message_type)
        );

        // Build template context
        let mut context = tera::Context::new();
        context.insert("message", message);
        context.insert("sender", &message.sender);
        context.insert("content", &message.content);
        context.insert("metadata", &message.metadata);
        context.insert("site_id", &message.site_id);
        context.insert("timestamp", &message.timestamp);

        // Try to render template, fall back to default
        match self.template_renderer.render(&template_key, &context).await {
            Ok(rendered) => Ok(rendered),
            Err(_) => {
                // Fall back to default template
                let subject = message
                    .content
                    .subject
                    .clone()
                    .unwrap_or_else(|| format!("Notification: {}", message.message_type));

                let body = message
                    .content
                    .body
                    .clone()
                    .unwrap_or_else(|| "No content".to_string());

                let html_body = format!(
                    r#"<!DOCTYPE html>
<html>
<head><title>{}</title></head>
<body>
<h2>{}</h2>
<p>{}</p>
<hr>
<p><small>Site: {} | Type: {} | Time: {}</small></p>
</body>
</html>"#,
                    tera::escape_html(&subject),
                    tera::escape_html(&subject),
                    tera::escape_html(&body).replace('\n', "<br>\n"),
                    tera::escape_html(&message.site_id),
                    tera::escape_html(&message.message_type),
                    tera::escape_html(&message.timestamp)
                );

                Ok(RenderedContent::plain(body)
                    .with_subject(subject)
                    .with_html(html_body))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use lettre::message::Mailbox;

    /// The from_name that killed every palaciodeobras mail for two days:
    /// parentheses are RFC 5322 comment syntax, so string-format + parse
    /// rejects it. Constructing from parts must accept ANY name.
    #[test]
    fn display_name_with_parens_builds() {
        let addr: lettre::Address = "web@palaciodeobras.com".parse().unwrap();
        let mb = Mailbox::new(Some("Palacio de Obras (web)".to_string()), addr);
        assert!(mb.to_string().contains("palaciodeobras.com"));
    }

    #[test]
    fn parse_of_parens_name_still_fails_proving_the_bug() {
        let r: Result<Mailbox, _> = "Palacio de Obras (web) <web@palaciodeobras.com>".parse();
        assert!(r.is_err(), "if this starts passing, the old code path was fine after all");
    }

    /// nierto_com's config named 127.0.0.1:25 without a TLS flag; the old default
    /// (true) demanded STARTTLS against Postfix's self-signed certificate.
    #[test]
    fn unset_tls_follows_the_host() {
        let cfg = |v: serde_json::Value| -> super::SmtpConfig { serde_json::from_value(v).unwrap() };
        assert!(!cfg(serde_json::json!({"smtp_host": "127.0.0.1", "smtp_port": 25})).tls());
        assert!(!cfg(serde_json::json!({})).tls());
        assert!(!cfg(serde_json::json!({"smtp_host": "::1"})).tls());
        assert!(cfg(serde_json::json!({"smtp_host": "smtp.example.org", "smtp_port": 587})).tls());
        assert!(cfg(serde_json::json!({"smtp_host": "127.0.0.1", "smtp_tls": true})).tls());
        assert!(!cfg(serde_json::json!({"smtp_host": "smtp.example.org", "use_tls": false})).tls());
    }
}

#[cfg(test)]
mod message_id_tests {
    use super::message_id_for;

    #[test]
    fn the_message_id_names_the_comms_message_and_carries_nothing_unsafe() {
        assert_eq!(message_id_for("9f61-2ce4", "geodineum.com"), "<comms.9f61-2ce4@geodineum.com>");
        assert_eq!(message_id_for("a b>\r\nX: y", "d.example"), "<comms.abXy@d.example>");
        assert_eq!(message_id_for("", "d.example"), "<comms.x@d.example>");
    }
}
