//! Email channel module

pub mod sender_policy;
pub mod smtp;
pub use sender_policy::SenderFiles;
pub use smtp::{message_id_for, validate_smtp_target, EmailChannel, SmtpConfig};
