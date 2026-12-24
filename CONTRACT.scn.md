# Geodineum-COMMS :: CONTRACT primer (SCN)

> one-line: SCN primer — TRUTH = code on disk, this file is a point-in-time compression. Companion: CONTRACT.md (authoritative).

## ::ROLE

Notification daemon. gNode=Sun, ValKey=common backend. Stateless/state-aware: consumer-group resumes from last `XACK`, restarts safe. Consumes per-site comms streams `{site_id}:gnode:comms:{env}` → dispatches email|telegram|sms → archives SQLite → `XACK`. Non-production = side-effect-gated by default (fail-safe).

## ::ANCHOR

- key types: `CommsMessage` · `MessageContent` · `SenderInfo` · `DispatchInfo`/`DispatchStatus{Pending|Processing|Sent|Failed|Spam}` · `SiteSettings` · `AddressedSettings{types,daily_cap,type_caps}` · `AddressedTo{email,name?,telegram?,operator}` · `ChannelConfig` · `RecipientConfig` · `SendResult` · `DispatchResult`
- stream keys (braces LITERAL = Cluster hash-tag):
  - IN  `{site_id}:gnode:comms:{env}` — outbound dispatch queue (consume)
  - OUT `{bot_site}:gnode:comms:inbound:{env}` — operators' raw Telegram updates (produce; bot site = `COMMS_INBOUND_SITE`, default `geodineum`); command replies go to the alert's `metadata.callback_stream`
  - OUT `{site}:gnode:comms:status:<stream_id>` (hash, 30 d) · `{site}:gnode:receipts:{env}` (strict Hybrid PQ `hybrid-ed25519-mldsa65` [Ed25519+FIPS 204 ML-DSA-65, NO standalone `ed25519`] signed `comms.deliver`, `sn`=`comms`, 64B seed `/var/lib/geodineum-comms/receipt_signing.key` [`0600`, `COMMS_RECEIPT_KEY_FILE`, auto-upgrades legacy `ed25519:` keyfiles preserving `ed_seed` for inbound HMAC], 1984B pubkey `{ns}:gnode:receipt_pubkeys` = `hybrid-ed25519-mldsa65:<3968-hex>`, 3373B deterministic sig `6746-hex`, `signer`=`hex(sha256(pk)[..8])`) · `{site}:comms:retry:<id>` · `{site}:gnode:schema:comms:*`
  - OUT `{site_id}:gnode:comms:workflows:{env}` — workflow requests (produce)
  - CFG `{site_id}:comms:config` — ValKey STRING (single JSON `SiteSettings`, NOT a hash); site-writable, so nothing operator-only in it
  - FILE `/etc/geodineum/mail/link-domains` — operators' (root) list of a site's other mail-link domains
  - FILE `/etc/geodineum/mail/site-senders` — operators' (root) sender grants + per-type From/Reply-To of a site
  - DISCOVER `gnode:site:{site_id}:meta` — sites = union of comms stream keys and these meta keys, every run
- consumer group: `geodineum_comms_dispatch`
- parse: `StreamConsumer::parse_message(&self,stream_key,entry)->CommsMessage` (private) `stream_reader.rs`; JSON fields sender|content|metadata|dispatch|to capped 64KiB each, oversize field dropped, message kept
- read/ack: `XREADGROUP` `stream_reader.rs` · `XACK` `stream_reader.rs`
- route+gate: `dispatch(msg)->DispatchResult` `dispatcher.rs` · retry-narrowed `dispatch_channels(msg,only)` `dispatcher.rs` · gate@`dispatch_to_channel` skip-marker string `"nonprod_dry_run"` `dispatcher.rs` · master switch `--delivery off`/`COMMS_DELIVERY=off` → skip-marker `"delivery_off"` BEFORE channel lookup, inbound Telegram not started, `test` refuses `dispatcher.rs` `main.rs`
- channel trait: `send(msg,recipient,config)->SendResult` `channels/channel.rs`
- dtap: `is_production(env)` case-insensitive `=="production"` ONLY `dtap.rs`
- validation: site_id `^[a-z0-9_-]{1,64}$` `stream_reader.rs` · field cap 64KiB `parse_field_safely`
- db path: `/var/lib/geodineum-comms/{site_id}/messages.db` `store.rs` (binary default `main.rs`)
- env: `VALKEY_HOST|PORT|USER|AUTH|AUTH_FILE` `LOG_LEVEL` `NODE_ID` `ENVIRONMENT` `ALLOW_NONPROD_SEND` `COMMS_DELIVERY` `TELEGRAM_BOT_TOKEN` (inbound polling + watch only) `COMMS_INBOUND_SITE` `COMMS_ADMIN_IDS` `COMMS_TELEGRAM_API` `COMMS_WATCH_JOBS_DIR|CHAT|DAILY` `GNODE_TOPOLOGY_NAMESPACE` `GEODINEUM_COMMS_DATA_DIR` `GEODINEUM_DEFAULT_FROM` `COMMS_RECEIPT_KEY_FILE`; daemon YAML consumer|retry|spam_filter|retention(on, 90 d, 3600 s)|inbound `config.rs`
- retry: delay=base(30)×2^attempts cap 3600 ±20% jitter, stops at attempts≥max_attempts(5) = 4 retries, daemon YAML only; post-ACK re-dispatch loop `main.rs` · re-fetch `fetch_message` XRANGE `stream_reader.rs` · CLI `retry` verb = SQLite status flip ONLY `cli/mod.rs`
- discovery: periodic `maybe_rediscover` `stream_reader.rs` every `discovery_interval_secs` (default 60, 0=startup-only `config.rs`) + at once on `{GNODE_TOPOLOGY_NAMESPACE}:gnode:broadcast:global` `site_registered|component_deployed|service_(de)registered` (non-blocking XREAD ≤1/s from newest entry; NOPERM → off, interval stays; grant `%R~*:gnode:broadcast:global`)
- spam: visitor messages only (sender.email or non-loopback ip); score ≥0.7: ip 1.0 · email domain 0.8 · scattered address (≥5 pieces, ≥4 one-letter) 0.5 · gibberish name 0.5 · gibberish/random subject 0.4 · ≥3 links 0.4 · keyword as whole word 0.3; no weak signal alone (dots never spam by themselves); site `filters.spam_enabled` → built-ins + site lists, `spam_action` flag (deliver, `[spam?]` subject) | quarantine (archive spam, no dispatch) | reject = gCore `drop` (neither); else daemon-wide `spam_filter` (YAML additive) quarantines; `messages --site-id <site> --status spam` lists held; code default without config file = filter off, shipped `config/default.yaml` = on
- CLI enum: `config.rs` (14: start|watch|ledger|stop*|status*|test|encrypt*|sites|messages|stats|message|retry|cleanup|db-stats; *=print-only stub `main.rs`); `sites` lists data-dir archives, no ValKey; manifest verbs `geodineum comms contract|status|test-send|recipients|sender|links`
- entry: `main.rs`, main loop runs StreamConsumer + RetryManager(XAUTOCLAIM + post-ACK re-dispatch); only TelegramReceiver is spawned
- dispatch field: producer-minimal (ALL fields defaulted; `{}` valid); `reply_markup` → telegram inline keyboard verbatim, other channels ignore; `immediate` (bool) forces 0ms digest bypass; `digest_group` (str) hints explicit coalescing bucket. Buttons answered via answerCallbackQuery AFTER stream write (ack = recorded, not received).
- digest: ValKey-backed anti-mailstorm coalescing (`src/digest.rs`), keys `{site}:comms:messages:digest:{meta,items,ids}:<hash>` (within existing `~*:comms:messages:*` ACL); env `COMMS_DIGEST_WINDOW_S` (60, 0=off) · `COMMS_DIGEST_MAX_ITEMS` (50, early flush) · `COMMS_DIGEST_FLUSH_INTERVAL_S` (5); 0ms bypass for `login|otp|verification|passkey|password_reset|2fa|mfa|magic_link`, `dispatch.immediate=true`, `priority<=1`; count=1 → original unchanged, count≥2 → `[Digest ×N]` deduped summary preserving CLI lines; flushed on tick & SIGTERM/SIGINT, crash-durable across restarts.
- liveness: SETEX `{ns}:gnode:heartbeat:{env}:comms:{node}` 120 (node = short hostname; CONTRACTS/heartbeat.md)

## ::ARCHITECTURE

Rust + tokio 1.35 async (full). clap 4.4 CLI. Modules:
- `consumer/` — `SiteDiscovery` (SCAN pattern) + `StreamConsumer` (`XREADGROUP`)
- `router/` — `MessageDispatcher` (routing_rules + per-recipient type/priority gate + DTAP side-effect gate)
- `channels/` — `NotificationChannel` trait → Email(lettre 0.11 SMTP) | Telegram(reqwest 0.12 Bot API) | SMS(Twilio REST)
- `persistence/` — `MessageStore` r2d2 SQLite pool, per-site isolation
- `settings/` — `SettingsStore` ValKey-backed + in-mem RwLock cache
- `inbound/` — `TelegramReceiver` long-poll getUpdates + CommandRouter + ConversationState (reply contexts) + `WorkflowDispatcher` (CONTRACT.md §4.4; refused when no consumer group reads the workflow stream)
- failsafe: email Message-ID `<comms.<id>@domain>`; archive records per-channel provider answer (`queued as`); `watch` (hourly timer, user geodineum-comms + group adm) = heartbeat + failed|partial_sent|skipped receipts of all production sites + daily summary mail (type alert) through COMMS read back from mail.log (signed, delivered) + daily "all well" (`--daily`/`COMMS_WATCH_DAILY` own|report|auto: report = no summary mail, no "all well", the daily report's mail (`metadata.form_type=report.daily`, channel email, today) read back instead, none by digest-hour+3 → alert once; auto = report once `<jobs dir>/daily-report.status` exists; state `last_run_ms`) + nightly jobs' `/var/lib/geodineum-watch/<job>.status` (what/max_age_h/ok_ms/run_ms/error: failed run → once, no success in max_age_h → daily); alerts straight to Telegram; state `{bot}:gnode:comms:watch`; `ledger <site>` = archive + mail log
- the Geodineum bot (site `geodineum`, default): operators in `COMMS_ADMIN_IDS` only (none → answers nobody, logged); alerts + grants + polls + workflow intents + /start /status /help; other text → "no conversations, GeodineBot"; grant press answered once, left for `grants watch`; `to:{telegram}` → `person_not_here`; no write on any `*:gnode:unified:*`; `COMMS_TELEGRAM_API` = Bot API base; proof `scripts/admin-bot-proof.sh` (real binary + install.sh grant + `tests/fake_telegram.py`)
- `dtap.rs` — is_production + environment_from_stream_key (tiers compiled in, no schema file read)
- `templates/` — Tera per-channel · `cli/` — output formatters
KEY design: durable-write-fence (dispatched|skipped|quarantined: `XACK` ONLY after SQLite ok → crash-safe via group rebalance; control types, spam `reject`, dups, dispatch errors ACK unarchived) · fail-safe DTAP (unknown/missing env → non-prod → no real send) · per-site `DispatchRateLimiter` sliding-window 100/60s, MAX_TRACKED_SITES=1024 hard-cap (anti-OOM) · brace-literal hash-tags for Cluster co-location · exp backoff 30s×2^n→1h ±20% (≤4 retries) · post-ACK channel retry (XRANGE re-fetch from stream history, failed-channels-only re-dispatch, success→archive `sent`, trimmed→abandon+warn) · periodic site re-discovery (discovery_interval_secs=60 default, 0=startup-only).
systemd: Type=simple User=geodineum-comms After=valkey-gnode+gnode-daemon, Restart=always RestartSec=15 StartLimitIntervalSec=0 SupplementaryGroups=geodineum-bootstrap EnvironmentFile=-/etc/geodineum/components/geodineum-comms/geodineum-comms.env, ProtectSystem=strict ProtectHome=read-only PrivateTmp=true, ReadWritePaths=.gnode logs + /var/lib/geodineum-comms.

## ::IO

IN ← `{site_id}:gnode:comms:{env}` fields: scalar `id`/`type`/`timestamp`/`site_id`/`environment`/`priority` + JSON-string `sender`/`content`/`metadata`/`dispatch`/`to`. `to`={operator:true} = ADDRESSED-OPERATOR: telegram-only, bot site's channel + its own chat_id; types change_request|lead|security only, 50/day/site together under {bot}:comms:stats:operator:* (site's own settings don't apply: it writes them); site's reply_markup dropped, body starts with site id; `addressed_type_refused`|`addressed_cap`|`no_bot`. `to`={telegram:..} refused: skip `telegram (person_not_here)` (a person is reached through GeodineBot). `to`={email,name?} = ADDRESSED: email-only to that ONE mailbox, never site recipients; gate = type∈settings.addressed.types (default [planning]) ∧ lettre-parses-one-mailbox (CR/LF/list refused) ∧ today<cap (type∈type_caps: its own cap under `{site}:comms:stats:addressed:<type>:YYYYMMDD`, apart from daily_cap; else daily_cap default 200 under `{site}:comms:stats:addressed:YYYYMMDD`; incr on real send only) → else terminal skip `email (addressed_type_refused|addressed_invalid|addressed_cap)`; DTAP gate unchanged. site_id from KEY not body. env resolution: msg.environment → stream-key-suffix → "unknown".
IN ← `{site_id}:comms:config` (JSON SiteSettings; none → error, ACKed undelivered) · `gnode:site:*:meta` (discovery) · channel config in it: email `smtp_host(localhost)|smtp_port(25)|smtp_user|smtp_pass|from_email|from_name|reply_to|use_tls`, telegram `bot_token`+`chat_id` (required) `parse_mode(MarkdownV2)` `disable_notification`, sms `account_sid|auth_token|from_number|messaging_service_sid?`; recipients = flat `{email|chat_id|phone, types, min_priority(5)}`; `rate_limits`/`retry`/`rate_limit` parsed, NOT enforced (rate = fixed 100/60s per site, retry+retention = daemon YAML). `TELEGRAM_BOT_TOKEN` (ENV) = inbound polling + watch only.
OUT → channels: lettre SMTP | Telegram sendMessage/answerCallbackQuery/editMessageText | Twilio SendSMS. Sentinel channels `record`/`log`/`none` = record-only (skipped, no send, still on stream); empty `dispatch.channels` = site `routing_rules` for the type, then ALL enabled (never emit empty). Skip markers `disabled|no_recipients|nonprod_dry_run|delivery_off|all (site disabled)`. Template = `<channel>/<type>` (alert|contact|guest|onboarding|planning|portal|shop) else built-in. `metadata.html` cleaned (ammonia, own-domain https links).
OUT → `{bot_site}:gnode:comms:inbound:{env}` (raw update: type=telegram chat_id operator_id operator_name text reply_to_msg_id channel_source ts chat_type is_callback callback_query_id callback_message_id; group `geodineum_comms_inbound`) · command reply → `metadata.callback_stream` (command context_id component operator_id operator_name channel_source ts); context tracked only if reply_options ∧ context_id ∧ component ∧ (callback_stream ∨ chat_id).
OUT → `{site_id}:gnode:comms:workflows:{env}` (execution_id/workflow_id(rolling_update|backup|lockdown|unlock|restart_service|deploy)/description/params/operator_id/operator_name/status=pending/ts).
OUT → SQLite `messages`+`channel_results` tables (write-fence before XACK); status pending|processing|sent|partial_sent|failed|spam|skipped.
OUT → `XACK ... geodineum_comms_dispatch <id>` post-archive.

## ::CONTRACT

PROVIDES:
- stream-consumer on `{site_id}:gnode:comms:{env}` grp `geodineum_comms_dispatch`; XACK post-SQLite.
- inbound-reply + workflow-dispatch producers (see ::IO).
- per-site SQLite archive file.
- CLI: start|watch|ledger|test|messages|stats|message|sites|retry|cleanup|db-stats (stop|status|encrypt = print-only stubs; retry verb = archive-status flip, real re-sends = daemon loop).
CONSUMES:
- outbound msg format (field table → CONTRACT.md §4.1).
- `{site_id}:comms:config` JSON SiteSettings string.
- DTAP tiers (dev|test|staging|acceptance|prod; prod=only-real-send; compiled in).
- SMTP/Telegram/Twilio settings (per-site config; Telegram bot_token+chat_id in config) · env token for inbound+watch only.

## ::USECASES

alert distribution (type=alert pri 1-2 → multi-channel) · contact-form ingestion → site owner + SQLite · two-way operator automation (reply_options+callback_stream → QUARANTINE/etc) · non-prod dry-run testing (logs, no send) · operators' alert/grant/poll bot (replies, workflow intents) · workflow triggering (UPDATE→workflows stream) · audit/compliance (dispatched/skipped/quarantined persisted pre-XACK) · retry mgmt (pre-ACK: XAUTOCLAIM re-claim; post-ACK: XRANGE re-fetch + failed-channels-only re-dispatch, exp backoff 30s→1h, ≤4 retries) · rate limiting (fixed per-site 100/60s) · spam filtering (curated built-ins + additive YAML blocklists → spam_score/status, archived+ACKed, never dispatched).

## ::LIMITATIONS

- `environment` + `content`: CONTRACT historically "required" but code OPTIONAL with fallback (env→stream-suffix→"unknown"; content→flat subject/body/message, Tera skipped). Drift, not live break.
- `type` free-form (conventional contact|alert|error), `parse_message` does NOT validate → any string stored; type picks the template. SILENT-DROP PAIR: `test` ACKed-and-skipped when daemon `--environment production` (main.rs, no log emitted); `system` never dispatched any env. Delivery probes MUST use `alert` — a `type=test` probe on a production site verifies nothing and times out blaming the daemon. Reserved control type `settings.reload` (producer gNode-Client on every settings save/delete) = per-site settings-cache invalidation only: daemon drops cached settings + ACKs, NEVER dispatched to a channel.
- DTAP gate keys off hardcoded string `"nonprod_dry_run"` (not enum) — fragile if one site changes, gating breaks SILENTLY.
- `callback_stream` must match `^{site}:gnode:comms:callbacks:<name>$` (is_callback_stream; checked at dispatch and at write): anything else, e.g. another site's outbound queue, is refused.
- archived env (from metadata.environment, `store.rs`) MAY diverge from routing env (top-level field) → audit confusion.
- data-dir default `/var/lib/geodineum-comms`, override `GEODINEUM_COMMS_DATA_DIR`.
- reply contexts `{site}:comms:context:*` + `{site}:comms:active_context:*` (24 h): no wire spec beyond §4.3; typed replies resolve only on the bot site
- NO per-daemon admin UI/API: operator surface = wp-admin (Geodineum→Comms) + `geodineum comms` CLI; former src/api retired (git history).
- CLI stop|status|encrypt = print-only stubs (`main.rs`); NO encryption anywhere → per-site creds stored plain in ValKey (ACL-gated).
- SMTP no conn-pool (fresh transport/send) · Telegram long-poll only (no webhook) · single-env per daemon (`--environment` one tier) · SQLite no at-rest encryption (relies on LUKS+perms) · DTAP tiers hardcoded; no per-site rate_limits/retry enforcement.

## ::GRAPH

DEPENDS_ON: ValKey (valkey-gnode.service :47445, ACL user `geodineum_comms`) · gNode daemon (DTAP schema, site meta) · Telegram Bot API + Twilio REST + arbitrary SMTP · Geodineum installer (systemd unit, `/etc/geodineum/credentials/valkey_comms.password`, env file, geodeploy.yaml).
PROVIDES_TO: originating components via inbound-reply stream (callback_stream) · Celery/automation via workflows stream · operators via SQLite archive + CLI.
ADHERES_TO: comms-message wire format (producers gNode-Client `queueCommsMessage`/`queueContactForm`, child-theme+gTemplate direct-XADD — ALL verified ADHERES) · DTAP schema of gNode.
ISOLATED_FROM: gMath · gNode command/health streams (does not parse t/c/p/ss/sn or health metrics) · signed-extension scheme (gNode-CMS).

## ::LATENT

- "XACK only after SQLite — durable write fence, crash-safe via consumer-group rebalance"
- "fail-safe DTAP gate: env→stream-suffix→unknown, is_production=='production' only, nonprod=dry-run-no-send"
- "brace-literal {site_id} hash-tag co-locates per-site data in one Cluster slot"
- "site_id from STREAM KEY not body, regex ^[a-z0-9_-]{1,64}$, 64KiB field cap"
- "stream producers — gNode-Client + gTemplate + child themes — all stamp top-level scalar environment, verified aligned"
- "nonprod_dry_run hardcoded skip-marker string, not an enum — fragile gate coupling"
- "outbound Telegram takes bot_token+chat_id from the site config; the env token feeds inbound polling and watch only"
- "CONTRACT says required, code says optional-with-fallback: environment + content drift"
- "post-ACK retry = XRANGE stream-history re-fetch, failed channels ONLY, all filters re-apply; trim = abandon"
- "YAML spam blocklists ADDITIVE over curated built-ins — config can only strengthen, never weaken"
- "links in a mail: metadata cta_url|site_url|logo_url kept ONLY if https ∧ no userinfo ∧ no port ∧ host == site domain or *.site domain; site domain = site_id with `_`→`.` (from the stream KEY; hyphen look-alikes never match) ∪ the operators' /etc/geodineum/mail/link-domains line `<site_id> <domain>...` (root 0640, read per mail, `sudo geodineum comms links`); a `link_domains` in {site}:comms:config is NOT read (the site writes that key); else the field is removed before any channel + WARN(site, message id, host): mail goes out without that button/link/logo (router/links.rs)"
- "sender policy: from_email domain ∈ /etc/geodineum/mail/authorized-domains (setup-mail-stack.sh writes it) or == GEODINEUM_DEFAULT_FROM's domain ∧ (site's own domain or *.it ∨ the exact default ∨ granted in site-senders) — else sender is REWRITTEN to the default (reply-to keeps the site identity) with a 60s-rate-limited WARN; no default → refused, channel fails (sender_policy.rs)"
- "sender per type: /etc/geodineum/mail/site-senders `<site_id> [<domain|address>...] [type:<message_type>=<address>...] [reply:<message_type>=<address>...]` (root 0640, read per mail, `sudo geodineum comms sender <site> type ...`); type: = From over from_email iff its domain is provisioned, else the site's own sender + WARN; reply: = Reply-To before channel reply_to, works alone; from_name stays; envelope + Message-ID follow From; exact type match, first of a type wins, malformed word ignored + WARN; message/site settings can never set it"
