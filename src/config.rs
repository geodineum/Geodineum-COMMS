//! Configuration management

use clap::Parser;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// Geodineum-COMMS Notification Daemon
#[derive(Parser, Debug)]
#[command(name = "geodineum-comms")]
#[command(about = "Notification daemon for gNode - dispatches notifications via email, Telegram, and SMS")]
#[command(version)]
pub struct Cli {
    /// ValKey host
    #[arg(long, default_value = "127.0.0.1", env = "VALKEY_HOST")]
    pub redis_host: String,

    /// ValKey port
    #[arg(long, default_value = "47445", env = "VALKEY_PORT")]
    pub redis_port: u16,

    /// ValKey ACL username
    #[arg(long, default_value = "geodineum_comms", env = "VALKEY_USER")]
    pub redis_user: String,

    /// ValKey ACL password. Visible to every local user in the process list; prefer
    /// --redis-auth-file
    #[arg(long, env = "VALKEY_AUTH", conflicts_with = "redis_auth_file")]
    pub redis_auth: Option<String>,

    /// File holding the ValKey ACL password, read once at start
    #[arg(long, env = "VALKEY_AUTH_FILE")]
    pub redis_auth_file: Option<PathBuf>,

    /// Path to configuration file
    #[arg(long, short, default_value = "config/default.yaml")]
    pub config: PathBuf,

    /// Log level
    #[arg(long, default_value = "info", env = "LOG_LEVEL")]
    pub log_level: String,


    /// Unique node identifier
    #[arg(long, env = "NODE_ID")]
    pub node_id: Option<String>,

    /// DTAP environment filter
    #[arg(long, default_value = "production", env = "ENVIRONMENT")]
    pub environment: String,

    /// Allow REAL sends for non-production messages. Off by default: a message
    /// whose resolved DTAP environment is not "production" is dry-run (logged,
    /// not sent). Set only on a deliberately live-sending non-prod daemon.
    #[arg(long, default_value = "false", env = "ALLOW_NONPROD_SEND")]
    pub allow_nonprod_send: bool,

    /// Delivery master switch. `off` makes every outbound send impossible: no email,
    /// Telegram or SMS leaves the process and Telegram inbound is not started. Messages
    /// are still consumed, archived as skipped and acknowledged. For running against
    /// a copy of a live store.
    #[arg(long, value_enum, default_value = "on", env = "COMMS_DELIVERY")]
    pub delivery: Delivery,

    /// Template directory
    #[arg(long, default_value = "config/templates")]
    pub template_dir: String,

    /// Subcommand
    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    On,
    Off,
}

impl Cli {
    /// The ValKey URL, with the password read from `--redis-auth-file` or taken from
    /// `--redis-auth`.
    pub fn redis_url(&self) -> anyhow::Result<String> {
        let auth = match (&self.redis_auth_file, &self.redis_auth) {
            (Some(path), _) => {
                let secret = std::fs::read_to_string(path).map_err(|e| {
                    anyhow::anyhow!("cannot read --redis-auth-file {}: {}", path.display(), e)
                })?;
                let secret = secret.trim().to_string();
                if secret.is_empty() {
                    anyhow::bail!("--redis-auth-file {} is empty", path.display());
                }
                Some(secret)
            }
            (None, auth) => auth.clone(),
        };
        Ok(match auth {
            Some(auth) => format!(
                "redis://{}:{}@{}:{}/",
                self.redis_user, auth, self.redis_host, self.redis_port
            ),
            None => format!("redis://{}:{}/", self.redis_host, self.redis_port),
        })
    }
}

#[derive(clap::Subcommand, Debug)]
pub enum Command {
    /// Start the daemon
    Start,

    /// One watch (a timer runs it hourly): heartbeat, every production delivery receipt, the daily
    /// summary mail and its check in the mail log; alerts to Telegram directly
    Watch {
        /// Mail logs to read the daily mail back from (newest first)
        #[arg(long, default_values_t = vec!["/var/log/mail.log".to_string(), "/var/log/mail.log.1".to_string()])]
        mail_log: Vec<String>,
        /// UTC hour from which the day's summary goes out
        #[arg(long, default_value_t = 5)]
        digest_hour: u32,
        /// Telegram chat for alerts (default: COMMS_WATCH_CHAT, else the first COMMS_ADMIN_IDS)
        #[arg(long)]
        chat: Option<String>,
        /// The day's summary: `own` (its mail and an "all well" line), `report` (the daily report carries it and its
        /// mail is the one checked), `auto` (report once the daily report has left its status file in the jobs dir)
        #[arg(long, env = "COMMS_WATCH_DAILY", default_value = "auto")]
        daily: String,
    },

    /// What a site's mail did: each message, its channels, and (for email) what the mail log says
    Ledger {
        /// Site ID
        site_id: String,
        /// How many days back
        #[arg(long, default_value_t = 7)]
        days: u32,
        /// Mail logs to read (newest first)
        #[arg(long, default_values_t = vec!["/var/log/mail.log".to_string(), "/var/log/mail.log.1".to_string()])]
        mail_log: Vec<String>,
    },

    /// Stop the daemon (sends SIGTERM)
    Stop,

    /// Check daemon status
    Status,

    /// Test notification channels
    Test {
        /// Site ID to test
        #[arg(long)]
        site_id: String,

        /// Channel to test (email, telegram, sms, or all)
        #[arg(long, default_value = "all")]
        channel: String,
    },

    /// Encrypt a secret value
    Encrypt {
        /// Value to encrypt
        #[arg(long)]
        value: String,
    },

    /// List all registered sites
    Sites,

    /// List messages for a site
    Messages {
        /// Site ID (omit for all sites)
        #[arg(long)]
        site_id: Option<String>,

        /// Filter by status (pending, processing, sent, failed, partial_sent)
        #[arg(long, short)]
        status: Option<String>,

        /// Filter by message type (contact_form, newsletter, alert, etc.)
        #[arg(long, short = 't')]
        message_type: Option<String>,

        /// Number of messages to show
        #[arg(long, short, default_value = "20")]
        limit: usize,

        /// Output format (table, json, csv)
        #[arg(long, short, default_value = "table")]
        format: String,

        /// Show full message details
        #[arg(long)]
        verbose: bool,
    },

    /// Show statistics for a site
    Stats {
        /// Site ID (omit for global stats)
        #[arg(long)]
        site_id: Option<String>,

        /// Output format (table, json)
        #[arg(long, short, default_value = "table")]
        format: String,
    },

    /// Show details of a specific message
    Message {
        /// Site ID
        #[arg(long)]
        site_id: String,

        /// Message ID
        #[arg(long)]
        message_id: String,

        /// Output format (table, json)
        #[arg(long, short, default_value = "table")]
        format: String,
    },

    /// Retry a failed message
    Retry {
        /// Site ID
        #[arg(long)]
        site_id: String,

        /// Message ID
        #[arg(long)]
        message_id: String,
    },

    /// Run database cleanup based on retention policies
    Cleanup {
        /// Site ID (omit for all sites)
        #[arg(long)]
        site_id: Option<String>,

        /// Override max age in days
        #[arg(long)]
        max_age_days: Option<u32>,

        /// Delete spam immediately (override config)
        #[arg(long)]
        delete_spam: bool,

        /// Run vacuum after cleanup
        #[arg(long, default_value = "true")]
        vacuum: bool,

        /// Dry run (show what would be deleted without deleting)
        #[arg(long)]
        dry_run: bool,
    },

    /// Show database statistics
    DbStats {
        /// Site ID (omit for all sites)
        #[arg(long)]
        site_id: Option<String>,

        /// Output format (table, json)
        #[arg(long, short, default_value = "table")]
        format: String,
    },
}

/// Configuration loaded from file
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// ValKey connection settings
    #[serde(default)]
    pub valkey: ValKeyConfig,

    /// Consumer settings
    #[serde(default)]
    pub consumer: ConsumerConfig,

    /// Default retry settings
    #[serde(default)]
    pub retry: RetryConfig,

    /// Default spam filter settings
    #[serde(default)]
    pub spam_filter: SpamFilterConfig,

    /// Message retention and cleanup settings
    #[serde(default)]
    pub retention: crate::persistence::RetentionConfig,

    /// Anti-mailstorm coalescing & digest queue settings
    #[serde(default)]
    pub digest: DigestConfig,

    /// Inbound message processing (Telegram polling, command routing)
    #[serde(default)]
    pub inbound: Option<InboundConfig>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            valkey: ValKeyConfig::default(),
            consumer: ConsumerConfig::default(),
            retry: RetryConfig::default(),
            spam_filter: SpamFilterConfig::default(),
            retention: crate::persistence::RetentionConfig::default(),
            digest: DigestConfig::default(),
            inbound: None,
        }
    }
}

/// Anti-mailstorm coalescing & digest queue configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DigestConfig {
    /// Coalescing window in seconds. Set to 0 to disable coalescing entirely.
    #[serde(default = "default_digest_window_secs")]
    pub window_secs: u64,
    /// Maximum number of items per bucket before triggering an early flush.
    #[serde(default = "default_digest_max_items")]
    pub max_items: usize,
    /// Periodic tick interval (seconds) for checking and flushing due buckets.
    #[serde(default = "default_digest_flush_interval_secs")]
    pub flush_interval_secs: u64,
}

fn default_digest_window_secs() -> u64 {
    60
}

fn default_digest_max_items() -> usize {
    50
}

fn default_digest_flush_interval_secs() -> u64 {
    5
}

impl Default for DigestConfig {
    fn default() -> Self {
        Self {
            window_secs: default_digest_window_secs(),
            max_items: default_digest_max_items(),
            flush_interval_secs: default_digest_flush_interval_secs(),
        }
    }
}

impl DigestConfig {
    /// Returns true when digest coalescing is active (`window_secs > 0`).
    pub fn is_enabled(&self) -> bool {
        self.window_secs > 0
    }

    /// Merge environment variable overrides:
    ///   COMMS_DIGEST_WINDOW_S          — coalescing window seconds (default 60; 0 disables)
    ///   COMMS_DIGEST_MAX_ITEMS         — max items per bucket before early flush (default 50)
    ///   COMMS_DIGEST_FLUSH_INTERVAL_S  — periodic flush tick seconds (default 5)
    pub fn merge_env(&mut self) {
        if let Ok(v) = std::env::var("COMMS_DIGEST_WINDOW_S") {
            match v.trim().parse::<u64>() {
                Ok(secs) => self.window_secs = secs,
                Err(_) => tracing::warn!(raw = %v, "Invalid COMMS_DIGEST_WINDOW_S; keeping {}", self.window_secs),
            }
        }
        if let Ok(v) = std::env::var("COMMS_DIGEST_MAX_ITEMS") {
            match v.trim().parse::<usize>() {
                Ok(n) if n >= 1 => self.max_items = n,
                Ok(_) => {
                    tracing::warn!("COMMS_DIGEST_MAX_ITEMS=0 is invalid; clamping to 1");
                    self.max_items = 1;
                }
                Err(_) => tracing::warn!(raw = %v, "Invalid COMMS_DIGEST_MAX_ITEMS; keeping {}", self.max_items),
            }
        }
        if let Ok(v) = std::env::var("COMMS_DIGEST_FLUSH_INTERVAL_S") {
            match v.trim().parse::<u64>() {
                Ok(secs) if secs >= 1 => self.flush_interval_secs = secs,
                Ok(_) => {
                    tracing::warn!("COMMS_DIGEST_FLUSH_INTERVAL_S=0 is invalid; clamping to 1");
                    self.flush_interval_secs = 1;
                }
                Err(_) => tracing::warn!(raw = %v, "Invalid COMMS_DIGEST_FLUSH_INTERVAL_S; keeping {}", self.flush_interval_secs),
            }
        }
        self.max_items = self.max_items.max(1);
        self.flush_interval_secs = self.flush_interval_secs.max(1);
    }
}

/// Inbound processing configuration
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct InboundConfig {
    /// Telegram bot token for inbound polling
    pub bot_token: Option<String>,
    /// Site ID to bind inbound to (default: "geodineum", the Geodineum bot's site)
    pub site_id: Option<String>,
    /// Authorized Telegram user IDs (empty = allow all)
    pub admin_ids: Option<Vec<i64>>,
}

impl InboundConfig {
    /// Merge environment variables into the config. Env vars take precedence
    /// over YAML values, allowing secrets to live outside the repo.
    ///
    /// Env vars:
    ///   TELEGRAM_BOT_TOKEN    — bot token from @BotFather
    ///   COMMS_INBOUND_SITE    — site_id to bind to (default "geodineum")
    ///   COMMS_ADMIN_IDS       — comma-separated Telegram user IDs
    pub fn merge_env(&mut self) {
        if let Ok(token) = std::env::var("TELEGRAM_BOT_TOKEN") {
            if !token.is_empty() {
                self.bot_token = Some(token);
            }
        }
        if let Ok(site) = std::env::var("COMMS_INBOUND_SITE") {
            if !site.is_empty() {
                self.site_id = Some(site);
            }
        }
        // fail-closed on set-but-parses-empty.
        // Pre-fix logic short-circuited both on empty env value AND on
        // parse-yielded-empty — leaving admin_ids at its default (None /
        // "allow-all"). An operator who set COMMS_ADMIN_IDS to `junk,stuff`
        // would unknowingly open the gate to everyone. Post-fix: if the env
        // var is set AT ALL, the admin gate is considered explicitly
        // configured; set admin_ids to Some(parsed) even when parsed is
        // empty so the downstream gate rejects all. Log an error so the
        // operator sees the misconfiguration.
        if let Ok(ids) = std::env::var("COMMS_ADMIN_IDS") {
            let parsed: Vec<i64> = ids
                .split(',')
                .filter_map(|s| s.trim().parse().ok())
                .collect();
            if parsed.is_empty() {
                tracing::error!(
                    raw_value_len = ids.len(),
                    "COMMS_ADMIN_IDS is set but parsed to an empty list — \
                     fail-closed: rejecting ALL inbound operators. Fix by \
                     setting a comma-separated list of Telegram user IDs \
                     (e.g. COMMS_ADMIN_IDS=12345,67890), or unset to allow \
                     all (NOT recommended for production)."
                );
            }
            self.admin_ids = Some(parsed);
        }
    }

    /// Returns true if enough config exists to start inbound polling.
    /// Requires at least a bot_token.
    pub fn is_enabled(&self) -> bool {
        self.bot_token
            .as_ref()
            .map(|t| !t.is_empty())
            .unwrap_or(false)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValKeyConfig {
    #[serde(default = "default_host")]
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    pub user: Option<String>,
    pub password: Option<String>,
}

fn default_host() -> String {
    "127.0.0.1".to_string()
}

fn default_port() -> u16 {
    47445
}

impl Default for ValKeyConfig {
    fn default() -> Self {
        Self {
            host: default_host(),
            port: default_port(),
            user: None,
            password: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerConfig {
    #[serde(default = "default_block_ms")]
    pub block_ms: u64,
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    #[serde(default = "default_idle_claim_ms")]
    pub idle_claim_ms: u64,
    #[serde(default = "default_discovery_interval_secs")]
    pub discovery_interval_secs: u64,
}

fn default_block_ms() -> u64 {
    5000
}

fn default_batch_size() -> usize {
    100
}

fn default_idle_claim_ms() -> u64 {
    30000
}

fn default_discovery_interval_secs() -> u64 {
    60
}

impl Default for ConsumerConfig {
    fn default() -> Self {
        Self {
            block_ms: default_block_ms(),
            batch_size: default_batch_size(),
            idle_claim_ms: default_idle_claim_ms(),
            discovery_interval_secs: default_discovery_interval_secs(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryConfig {
    #[serde(default = "default_max_attempts")]
    pub max_attempts: u32,
    #[serde(default = "default_base_delay_secs")]
    pub base_delay_secs: u64,
    #[serde(default = "default_max_delay_secs")]
    pub max_delay_secs: u64,
}

fn default_max_attempts() -> u32 {
    5
}

fn default_base_delay_secs() -> u64 {
    30
}

fn default_max_delay_secs() -> u64 {
    3600
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: default_max_attempts(),
            base_delay_secs: default_base_delay_secs(),
            max_delay_secs: default_max_delay_secs(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpamFilterConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub keywords_blocklist: Vec<String>,
    #[serde(default)]
    pub ip_blocklist: Vec<String>,
}

impl Default for SpamFilterConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            keywords_blocklist: vec![],
            ip_blocklist: vec![],
        }
    }
}

impl Config {
    /// Load configuration from file and merge env var overrides.
    ///
    /// Precedence: env vars > YAML file > built-in defaults.
    /// Secrets (bot_token, admin_ids) should be supplied via env file
    /// at /etc/geodineum/components/geodineum-comms/geodineum-comms.env
    /// rather than committed to the YAML.
    pub fn load(path: &PathBuf) -> anyhow::Result<Self> {
        let mut config = if path.exists() {
            let contents = std::fs::read_to_string(path)?;
            serde_yaml::from_str::<Config>(&contents)?
        } else {
            tracing::warn!("Config file not found at {:?}, using defaults", path);
            Config::default()
        };

        // Apply digest env var overrides (COMMS_DIGEST_WINDOW_S, etc.)
        config.digest.merge_env();

        // Apply inbound env var overrides (TELEGRAM_BOT_TOKEN, COMMS_ADMIN_IDS, etc.)
        // If inbound section was absent from YAML, create an empty one so env vars
        // alone can activate inbound polling.
        let mut inbound = config.inbound.unwrap_or_default();
        inbound.merge_env();

        // Only keep the inbound config if it's actually enabled (has a bot_token)
        config.inbound = if inbound.is_enabled() {
            Some(inbound)
        } else {
            None
        };

        Ok(config)
    }
}

#[cfg(test)]
mod auth_tests {
    use super::Cli;
    use clap::Parser;

    fn secret_file(name: &str, body: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!("comms-auth-{}-{}", std::process::id(), name));
        std::fs::write(&path, body).unwrap();
        path
    }

    #[test]
    fn the_password_file_is_read_and_trimmed() {
        let path = secret_file("ok", "s3cret\n");
        let cli = Cli::try_parse_from(["geodineum-comms", "--redis-auth-file", path.to_str().unwrap()]).unwrap();
        assert_eq!(cli.redis_url().unwrap(), "redis://geodineum_comms:s3cret@127.0.0.1:47445/");
        std::fs::remove_file(path).ok();
    }

    #[test]
    fn a_missing_or_empty_password_file_is_an_error() {
        let cli = Cli::try_parse_from(["geodineum-comms", "--redis-auth-file", "/nonexistent/comms"]).unwrap();
        assert!(cli.redis_url().is_err());
        let path = secret_file("empty", "  \n");
        let cli = Cli::try_parse_from(["geodineum-comms", "--redis-auth-file", path.to_str().unwrap()]).unwrap();
        assert!(cli.redis_url().unwrap_err().to_string().contains("empty"));
        std::fs::remove_file(path).ok();
    }

    #[test]
    fn a_password_and_a_password_file_together_are_refused() {
        let both = Cli::try_parse_from(["geodineum-comms", "--redis-auth", "x", "--redis-auth-file", "/tmp/y"]);
        assert!(both.is_err());
    }

    #[test]
    fn no_password_means_no_credentials_in_the_url() {
        let cli = Cli::try_parse_from(["geodineum-comms"]).unwrap();
        assert_eq!(cli.redis_url().unwrap(), "redis://127.0.0.1:47445/");
    }

    #[test]
    fn digest_config_defaults_and_yaml_parse() {
        let def = super::DigestConfig::default();
        assert_eq!(def.window_secs, 60);
        assert_eq!(def.max_items, 50);
        assert_eq!(def.flush_interval_secs, 5);
        assert!(def.is_enabled());

        let yaml = "digest:\n  window_secs: 0\n  max_items: 25\n  flush_interval_secs: 3\n";
        let cfg: super::Config = serde_yaml::from_str(yaml).unwrap();
        assert!(!cfg.digest.is_enabled());
        assert_eq!(cfg.digest.max_items, 25);
        assert_eq!(cfg.digest.flush_interval_secs, 3);
    }
}
