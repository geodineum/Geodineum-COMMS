//! Geodineum-COMMS: Notification Daemon for the Geodineum Constellation
//!
//! This library provides the core functionality for the Geodineum-COMMS notification daemon,
//! which processes messages from gNode comms streams and dispatches them via various
//! notification channels (email, Telegram, SMS).
//!
//! Supports bidirectional communication: outbound alerts + inbound operator interaction
//! via Telegram (and future channels) with reply-correlation, session management.

pub mod channels;
pub mod cli;
pub mod config;
pub mod consumer;
pub mod digest;
pub mod dtap;
pub mod error;
pub mod filters;
pub mod inbound;
pub mod persistence;
pub mod receipt;
pub mod retry;
pub mod router;
pub mod settings;
pub mod templates;
pub mod watch;
pub mod valkey_scan;

/// The Bot API's base URL. `COMMS_TELEGRAM_API` points it at a test server (scripts/admin-bot-proof.sh).
pub fn telegram_api() -> String {
    std::env::var("COMMS_TELEGRAM_API")
        .ok()
        .filter(|u| !u.is_empty())
        .unwrap_or_else(|| "https://api.telegram.org".to_string())
}

/// Truncate `s` to at most `max_chars` Unicode scalar values without ever
/// slicing inside a multi-byte UTF-8 sequence.
pub fn truncate_chars(s: &str, max_chars: usize) -> &str {
    match s.char_indices().nth(max_chars) {
        Some((byte_idx, _)) => &s[..byte_idx],
        None => s,
    }
}

/// Truncate `s` to at most `max_chars` Unicode scalar values, appending `"..."`
/// when truncation occurs so the returned string is at most `max_chars` chars
/// (or `"..."` if `max_chars <= 3` and truncation is needed). Never panics on
/// multi-byte UTF-8 input.
pub fn truncate_with_ellipsis(s: &str, max_chars: usize) -> String {
    let char_count = s.chars().count();
    if char_count <= max_chars {
        return s.to_string();
    }
    let keep = max_chars.saturating_sub(3);
    format!("{}...", truncate_chars(s, keep))
}

// Re-exports for convenience
pub use channels::{
    ChannelConfig, ChannelRegistry, CommsMessage, EmailChannel, NotificationChannel,
    RecipientConfig, SendResult, SmsChannel, TelegramChannel,
};
pub use config::Config;
pub use consumer::{SiteDiscovery, StreamConsumer};
pub use digest::DigestQueue;
pub use error::{CommsError, Result};
pub use filters::SpamFilter;
pub use inbound::{CommandAction, CommandRouter, ConversationState, TelegramReceiver};
pub use retry::RetryManager;
pub use router::MessageDispatcher;
pub use settings::{SettingsStore, SiteSettings};
pub use templates::TemplateRenderer;
pub use persistence::{MessageStore, ArchivedMessage, MessageStats};
