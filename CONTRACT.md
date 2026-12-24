# Geodineum-COMMS — Integration Contract

Notification daemon that consumes per-site ValKey comms streams
(`{site_id}:gnode:comms:{env}`) and dispatches messages via email / Telegram /
SMS, with non-production side-effect gating. To have a message delivered you
`XADD` it to that stream in the format below. This file is the authoritative,
human-readable contract; print it any time with:

    geodineum comms contract

---

## 1. PROVIDES

Interfaces other components may rely on.

### 1.1 Outbound notification dispatch (stream consumer)

- **Consumes**: `XREADGROUP` from `{site_id}:gnode:comms:{env}`, consumer group
  **`geodineum_comms_dispatch`** (created per stream).
  `src/consumer/stream_reader.rs`
- **Produces**: `XACK` after a terminal outcome. A dispatched, skipped or
  quarantined message is ACKed **only after its SQLite archive row is written**
  (durable write fence). Control types (`settings.reload`, `test` on a
  production daemon, `system`), spam under `reject`, a duplicate of a message
  already `sent`, and a dispatch error (for example a site with no
  `{site_id}:comms:config`) are ACKed with no archive row.
  `src/main.rs`, `src/consumer/stream_reader.rs`
- If SQLite archival fails, the entry stays pending and is re-claimed via
  `XAUTOCLAIM` after `consumer.idle_claim_ms` (default 30000). A message over
  the per-site limit (100 per 60 s) is likewise left pending.
- **Post-ACK channel retry**: a channel-level failure after ACK is retried by
  the daemon — the entry is re-fetched from stream history (`XRANGE` by id;
  entries survive XACK until trimmed) and **only the failed channels** are
  re-dispatched, with routing rules, per-recipient filters and the DTAP gate
  re-applied. Delay is `retry.base_delay_secs` (30) × 2^attempts, capped at
  `max_delay_secs` (3600), ±20 % jitter, from the daemon YAML (`retry:`); the
  retry stops when attempts reach `max_attempts` (5), so at most 4 retries;
  state is `{site_id}:comms:retry:<message id>`. Success flips the SQLite row to `sent`; an
  entry trimmed from stream history abandons the retry with a warning.
  `src/main.rs`, `src/consumer/stream_reader.rs`,
  `src/router/dispatcher.rs`
- **Periodic site discovery**: streams are discovered at startup and
  re-discovered every `consumer.discovery_interval_secs` (default 60; `0` =
  startup-only), so sites onboarded after daemon start are consumed without a
  restart. Discovery also runs at once (looked at no more than once a second,
  between reads) when `{GNODE_TOPOLOGY_NAMESPACE}:gnode:broadcast:global`
  (default `geodineum`) carries `site_registered`, `component_deployed`,
  `service_registered` or `service_deregistered`; started from the stream's
  newest entry, never replayed. Without the read grant the look turns off with
  one warning and the interval stays. `src/consumer/stream_reader.rs`, `src/config.rs`

### 1.2 Inbound operator replies (stream producer)

- The Telegram receiver writes each operator update as received to
  `{bot_site}:gnode:comms:inbound:{env}` (the bot site is `COMMS_INBOUND_SITE`,
  default `geodineum`; fields in §4.3), read back by the daemon's own consumer
  group `geodineum_comms_inbound`. A reply to an alert that carries reply options
  (§6.3) is also written, as a command, to that alert's `metadata.callback_stream`, which must be a
  `{<site>}:gnode:comms:callbacks:<name>` stream: any other value is refused when the alert is dispatched (a
  warning; the alert still goes out) and again when the reply or vote is written.
  `src/inbound/telegram_receiver.rs`, `src/main.rs`

**Email sender policy.** The email channel only sends *as* a domain this host
can authenticate, and only as a sender that is the site's. The domain of
`from_email` must be listed in `/etc/geodineum/mail/authorized-domains`
(written by `setup-mail-stack.sh`) or be the domain of `GEODINEUM_DEFAULT_FROM`
(unit environment, set at ecosystem install); and the address must be on the
site's own domain (the one its id names) or a subdomain of it, be the default
sender itself, or be granted to the site in `site-senders` (below). Any other is
rewritten to the default sender — the site's own address is kept as reply-to
unless a `reply_to` is set — and a rate-limited warning (one per 60 s) names the
service. With no default configured the mail is refused: the channel fails.

**A sender per message type.** `/etc/geodineum/mail/site-senders` (root-owned,
read for every mail, no reload) holds one line per site, `#` comments:

    <site_id> [<domain|address>...] [type:<message_type>=<address>...] [reply:<message_type>=<address>...]
    hotel_sites_example strata.hotel.example type:guest=guests@mail.hotel.example reply:guest=desk@hotel.example

A bare domain (with its subdomains) or address grants the site that sender.
`type:` is the From of that type's mail, whatever the site's `from_email` says;
its domain must be provisioned as above, else the site's own sender is used and
a rate-limited warning says why. `reply:` is that type's Reply-To, before the
channel's `reply_to`; it works without a `type:`. The display name stays the
site's `from_name`; envelope sender and Message-ID follow the From. The type
matches exactly (letters, digits, `_ - .`, up to 64). A malformed word, or a type
named twice (the first counts), is ignored with a warning. Nothing in a message
or in a site's settings sets these. Written by
`sudo geodineum comms sender <site> type <message_type> [from <email>] [reply <email>] | remove`.
`src/channels/email/sender_policy.rs`

**Links in a mail point only at the sending site.** A message's metadata
`cta_url` (the button), `site_url` (the footer link) and `logo_url` (the logo)
are kept only when the URL is https, has no credentials and no explicit port, and its
host is the site's own domain or a subdomain of it. The site's own domain is
the one its id names (`innovagent_nl` is innovagent.nl: `_` read as `.`, so a
hyphenated look-alike never matches; the id comes from the stream key, never
the body), plus any the operators list for it in
`/etc/geodineum/mail/link-domains` (root-owned, one line per site:
`<site_id> <domain> [<domain>...]`, read for every mail; written by
`sudo geodineum comms links <site> set|add|remove|clear`). A site's own
settings cannot add a domain: the site writes them, so a `link_domains` found
there is not read. Anything else is
removed before the message reaches a channel, with a warning naming the site,
the message and the host: the mail goes out without that button, link or logo.
`metadata.html` (a message body in HTML) is cleaned the same way: only the tags
`p br strong b em i u a ul ol li h2 h3 blockquote hr span div`, inline styles of a
short list of text properties, and links that are https (or `mailto`) to the
site's own domains survive. `src/router/links.rs`

### 1.2a The Geodineum bot (Telegram, operators only)

The bot COMMS polls (`TELEGRAM_BOT_TOKEN`, site `COMMS_INBOUND_SITE`, default `geodineum`) carries the
constellation's alerts, grant requests and polls, and nothing conversational: conversations, sessions and a
person's own Telegram are GeodineBot's, inside Geodine; COMMS no longer carries them. Only the operators in
`COMMS_ADMIN_IDS` pass the receiver; without that list the bot answers nobody and says so at startup. What the
operators get: `/start`, `/status`, `/help`, replies to alerts (`QUARANTINE`, `DISMISS`, `RETRY`, …, routed through
`metadata.callback_stream`), workflow intents, poll buttons, and grant buttons (a grant press is answered once by the
receiver and left on `{bot site}:gnode:comms:inbound:{env}` for `geodineum grants watch`). Anything else is answered
with where conversations live. Its menu is `/status` and `/help`.

The bot site's `{geodineum}:comms:config` holds the outbound Telegram channel, `channels.telegram.config`
(`bot_token`, `chat_id`, optional `parse_mode` default `MarkdownV2`, `disable_notification`); only COMMS and operators
may read that key. The env token `TELEGRAM_BOT_TOKEN` feeds inbound polling and `watch`; outbound sends read the token
and chat from the sending site's config. Every Bot API call goes through `COMMS_TELEGRAM_API` (default `https://api.telegram.org`; a proof points it
at `tests/fake_telegram.py`). COMMS writes no site's command stream (`*:gnode:unified:*` is not in its grant).
Proof: `scripts/admin-bot-proof.sh` (real binary, the grant as `install.sh` ships it, a fake Bot API).

### 1.2b The watch and the ledger (the failsafe)

"Sent" means the local mail server accepted a message, never that it left. Every email COMMS sends carries the
Message-ID `<comms.<message id>@<sender domain>>`, and the archive records each channel's result with what the
provider said (`queued as <id>` for email), so a message can be followed into the mail log.

`geodineum-comms watch` (hourly, `config/geodineum-comms-watch.{service,timer}`, installed by `scripts/watch-timer.sh`;
as `geodineum-comms` with group `adm` to read `/var/log/mail.log`): alerts on a missing COMMS heartbeat and on every
`failed`, `partial_sent` or `skipped` delivery receipt of every production site since its last look (the first look
only sets its cursors); once a day (from `--digest-hour`, UTC) it queues a summary mail to the operator site's email
recipients through COMMS itself (type `alert`, channel email) and, from 20 minutes on, reads it back from the mail log:
handed to the mail server, DKIM-signed, delivered; anything short of that after three hours is an alert. Alerts and
the daily "all well" line go to Telegram straight from the watcher (the bot token COMMS holds; chat `COMMS_WATCH_CHAT`
or the first `COMMS_ADMIN_IDS`), so they still go when COMMS is down; a missing daily line means the watcher is.
`--daily` (`COMMS_WATCH_DAILY`) moves the day's summary to a daily report: `own` is the above; `report` sends neither
the summary mail nor the "all well" line, and reads back the daily report's own mail instead (today's entry on the bot
site's stream with `metadata.form_type` `report.daily` and `email` in its channels; none by `--digest-hour` + 3 is an
alert, once a day); `auto` (default) is `report` once `daily-report.status` is in the jobs directory. Each run records
`last_run_ms` in its state, so the report can say when the watcher last ran.
Nightly jobs outside COMMS report through it too: each `<job>.status` in `/var/lib/geodineum-watch`
(`COMMS_WATCH_JOBS_DIR`; readable by group `adm`) holds `key=value` lines `what`, `max_age_h` (default 26), `ok_ms`
(last success), `run_ms` (last run), `error` (empty on success). A run newer than the last success with an `error` is
an alert once; no success within `max_age_h` is an alert once a day; an unreadable file is an alert once a day.
State: `{bot site}:gnode:comms:watch` (cursors per site, the pending daily mail, the last day's alerts, what was last
said per job).

`geodineum-comms ledger <site> [--days 7] [--mail-log PATH]...`: each archived message of a site, its channels with the provider's answer
or the error, and for email what the mail log says (signed, delivered, relay). Read-only; run as `geodineum-comms` in
group `adm`.

### 1.3 Workflow dispatch (stream producer)

- Writes structured workflow requests to `{site_id}:gnode:comms:workflows:{env}`
  when an operator triggers `UPDATE` / `BACKUP` / `LOCKDOWN` / etc. via a Telegram
  reply. `config/schemas/workflow_dispatch.yaml`, `src/inbound/workflow_dispatch.rs`

### 1.4 Per-site message database (file)

- `{data_dir}/{site_id}/messages.db` — SQLite, schema auto-created
  idempotently; `data_dir` is `GEODINEUM_COMMS_DATA_DIR`, default
  `/var/lib/geodineum-comms`. `src/persistence/store.rs`, `src/main.rs::get_data_dir`

### 1.5 CLI commands

| Command | Role | Evidence |
|---------|------|----------|
| `geodineum-comms start` | Daemon entry point. Reads `{site_id}:gnode:comms:{--environment}` (default `production`), dispatches, archives to SQLite. Polls Telegram inbound if `TELEGRAM_BOT_TOKEN` set. | `src/config.rs`, `src/main.rs::main()` |
| `geodineum-comms test --site-id S --channel email\|telegram\|sms\|all` | Validates channel config for a site without sending. | `src/config.rs` |
| `geodineum-comms messages [--site-id] [--status] [--message-type] [--limit] [--format table\|json\|csv] [--verbose]` | Lists archived messages from SQLite with optional filters; held spam: `messages --site-id <site> --status spam`. | `src/config.rs` |
| `geodineum-comms message --site-id S --message-id ID [--format table\|json]` | Shows one archived message. | `src/config.rs` |
| `geodineum-comms stats [--site-id] [--format table\|json]` | Archive statistics, per site or global. | `src/config.rs` |
| `geodineum-comms db-stats [--site-id] [--format table\|json]` | Database size statistics. | `src/config.rs` |
| `geodineum-comms sites` | Lists sites that have an archive (`{data_dir}/{site}/messages.db`); no ValKey access. | `src/config.rs`, `src/persistence/store.rs` |
| `geodineum-comms watch [--mail-log PATH]... [--digest-hour 5] [--chat ID] [--daily own\|report\|auto]` | One watch run (§1.2b). | `src/config.rs`, `src/watch.rs` |
| `geodineum-comms ledger SITE [--days 7] [--mail-log PATH]...` | A site's archived messages against the mail log (§1.2b). | `src/config.rs` |
| `geodineum-comms encrypt --value STR` | **Stub** — prints a masked placeholder; no encryption is implemented. | `src/main.rs` |
| `geodineum-comms retry --site-id S --message-id MSG_ID` | Flips a `failed`/`partial_sent` archive row back to `pending` (SQLite status only; live re-sends happen via the daemon's retry loop, §1.1). | `src/cli/mod.rs` |
| `geodineum-comms cleanup [--site-id] [--max-age-days N] [--delete-spam] [--dry-run]` | Runs retention cleanup against SQLite per site. | `src/config.rs` |

`stop` and `status` are stubs that print a pointer to the systemd unit
(`src/main.rs`).

Global flags (each with the env var in brackets): `--redis-host` [`VALKEY_HOST`,
127.0.0.1], `--redis-port` [`VALKEY_PORT`, 47445], `--redis-user` [`VALKEY_USER`,
`geodineum_comms`], `--redis-auth` [`VALKEY_AUTH`] or `--redis-auth-file`
[`VALKEY_AUTH_FILE`], `--config` (default `config/default.yaml`), `--log-level`
[`LOG_LEVEL`], `--node-id` [`NODE_ID`], `--environment` [`ENVIRONMENT`, default
`production`], `--allow-nonprod-send` [`ALLOW_NONPROD_SEND`], `--delivery on|off`
[`COMMS_DELIVERY`], `--template-dir`. Further environment variables:
`TELEGRAM_BOT_TOKEN`, `COMMS_INBOUND_SITE`, `COMMS_ADMIN_IDS`,
`COMMS_TELEGRAM_API`, `COMMS_WATCH_JOBS_DIR`, `COMMS_WATCH_CHAT`,
`COMMS_WATCH_DAILY`, `GNODE_TOPOLOGY_NAMESPACE` (default `geodineum`),
`GEODINEUM_COMMS_DATA_DIR`, `GEODINEUM_DEFAULT_FROM`, `COMMS_RECEIPT_KEY_FILE`,
`COMMS_DIGEST_WINDOW_S` (default `60`; `0` disables coalescing),
`COMMS_DIGEST_MAX_ITEMS` (default `50`), `COMMS_DIGEST_FLUSH_INTERVAL_S`
(default `5`).

Daemon YAML (`--config`): `valkey`, `consumer {block_ms 5000, batch_size 100,
idle_claim_ms 30000, discovery_interval_secs 60}`, `retry {max_attempts 5,
base_delay_secs 30, max_delay_secs 3600}`, `spam_filter`, `retention {enabled
true, max_age_days 90, cleanup_interval_secs 3600, ...}` (periodic cleanup runs by
default), `digest {window_secs 60, max_items 50, flush_interval_secs 5}`, `inbound`.
`src/config.rs`, `src/digest.rs`, `src/persistence/retention.rs`.

Manifest verbs (`geodeploy.yaml`): `geodineum comms contract|status|test-send|recipients|sender|links`.
Units: `geodineum-comms.service`, `geodineum-comms-watch.service`,
`geodineum-comms-watch.timer`.

### 1.6 Internal API surface (for callers within the daemon)

- `parse_message(&self, stream_key: &str, entry: &StreamEntry) -> Result<CommsMessage>`
  (a private method of `StreamConsumer`) — parses `XREADGROUP` entry fields into a typed `CommsMessage`, resolving
  environment from the stream-key suffix or the explicit field.
  `src/consumer/stream_reader.rs`
- `dispatch(message: &CommsMessage) -> Result<DispatchResult>` — routes to
  enabled channels, applies priority/type filters per-recipient, enforces the
  non-production side-effect gate at `dispatch_to_channel`.
  `src/router/dispatcher.rs`
- `dispatch_channels(message, only: &[String]) -> Result<DispatchResult>` — the
  retry path: same pipeline narrowed to the given (previously failed) channel
  set; all filters and the DTAP gate re-apply. `src/router/dispatcher.rs`
- `send(message, recipient, config) -> Result<SendResult>` — `NotificationChannel`
  trait method. Email via lettre SMTP, Telegram via Bot API, SMS via Twilio REST.
  Returns a provider-specific message id on success.
  `src/channels/channel.rs`

### 1.7 Other keys and files COMMS writes

| Key / file | Content |
|---|---|
| `{site}:gnode:comms:status:<stream id>` | hash `status attempts last_attempt error`, 30 days; the dashboard's overlay on the immutable stream entry |
| `{site}:gnode:receipts:{env}` | one strict Hybrid Post-Quantum (`hybrid-ed25519-mldsa65`: RFC 8032 Ed25519 + NIST FIPS 204 ML-DSA-65; standalone `ed25519` rejected) signed `comms.deliver` receipt per terminal outcome (the installer's `CONTRACTS/receipt-stream.md`); trimmed after 30 days; 64 B seed (`ed25519_seed[32] \|\| mldsa65_seed[32]`) in `/var/lib/geodineum-comms/receipt_signing.key` (`0600`, overridable via `COMMS_RECEIPT_KEY_FILE`; legacy `ed25519:<64-hex>` keyfiles auto-upgrade atomically while keeping `ed25519_seed` for inbound HMAC compatibility), 1,984 B public key (`hybrid-ed25519-mldsa65:<3968-hex>`) in `{ns}:gnode:receipt_pubkeys` under `signer = hex(sha256(hybrid_pk)[..8])`, 3,373 B deterministic signature (`6746-hex`); `sn` is the literal `comms` |
| `{ns}:gnode:heartbeat:{env}:comms:<node>` | SETEX 120 s, refreshed every 60 s |
| `{site}:comms:retry:<message id>` | JSON retry state, TTL 2 × `max_delay_secs` |
| `{site}:comms:messages:digest:{meta,items,ids}:<hash>` | ValKey-backed anti-mailstorm digest buckets (crash-durable, TTL ≥ 24 h; uses existing `~*:comms:messages:*` ACL) |
| `{site}:comms:context:<id>`, `{site}:comms:active_context:<chat>` | reply contexts, 24 h |
| `{site}:comms:stats:addressed[:<type>]:YYYYMMDD`, `{bot}:comms:stats:operator:<site>:YYYYMMDD` | daily caps of the `to` routes (§4.1) |
| `{site}:gnode:schema:comms:*`, `{site}:gnode:schema:_index` | wire schemas published at startup from `config/schemas/*.yaml` |
| `{bot}:gnode:comms:watch` | watch state (§1.2b) |

---

## 2. CONSUMES / REQUIRES

What COMMS needs, and from which component.

| Input | Where / format | From component |
|-------|----------------|---------------|
| Outbound comms stream | `{site_id}:gnode:comms:{env}` (see §4 field table) | gNode, PHP services via gNode-Client |
| Site settings | ValKey **string** key `{site_id}:comms:config` — single JSON `SiteSettings` object | gCore admin UI / `geodineum` CLI (via gNode settings API) |
| DTAP environment tiers | `development · testing · staging · acceptance · production`; only `production` permits real sends. The tiers mirror gNode's `dtap_schema.yaml` but are compiled in (`src/dtap.rs`); COMMS reads no schema file | none (built in) |
| SMTP settings | `{site_id}:comms:config` → `channels.email.config`: `smtp_host` (default `localhost`), `smtp_port` (25), `smtp_user`, `smtp_pass` (empty user = no auth), `from_email` (alias `from_address`), `from_name` (`Geodineum`), `reply_to`, `use_tls` (alias `smtp_tls`; unset = off for a loopback host, otherwise STARTTLS, implicit TLS on port 465). Plain values guarded by the ValKey ACL (the `encrypt` verb is a stub, §1.5) | gCore admin (per-site settings) |
| Telegram settings | `{site_id}:comms:config` → `channels.telegram.config`: `bot_token` and `chat_id` (both required), `parse_mode` (default `MarkdownV2`), `disable_notification`. `TELEGRAM_BOT_TOKEN` (env) is read only by inbound polling and `watch` | gCore admin (per-site settings); `/etc/geodineum/components/geodineum-comms/geodineum-comms.env` |
| Twilio settings | `{site_id}:comms:config` → `channels.sms.config`: `account_sid`, `auth_token`, `from_number`, optional `messaging_service_sid`; ISO phone numbers with country code. Same plain-value storage caveat as SMTP | gCore admin (per-site settings) |
| Spam filter | Only messages a visitor sent are checked (a `sender.email`, or a `sender.ip` that is not loopback); alerts, login codes, receipts and test sends never are. Signals add to a score, spam at 0.7: blocked IP 1.0, blocked email domain 0.8, an address cut into five or more pieces with four of one letter 0.5, gibberish sender name 0.5, gibberish or random-token subject 0.4, three or more links 0.4, each blocked keyword as a whole word 0.3. No weak signal reaches 0.7 alone: dots in an address never make spam by themselves. A site whose `filters.spam_enabled` is true is judged by the built-in lists plus its own, and its `spam_action` decides: `flag` delivers with the subject marked `[spam?]`, `quarantine` archives `status=spam` without dispatch, `reject` (gCore's `drop`) neither dispatches nor archives. Every other site meets the daemon-wide filter (`spam_filter` in `config/default.yaml`, its lists additive over the built-ins, **on** in the shipped `config/default.yaml`; the code default without a config file is off), which quarantines. Held messages: `geodineum-comms messages --site-id <site> --status spam` | site settings, operator config |
| Link domains | `/etc/geodineum/mail/link-domains` (root:geodineum-comms 0640), `<site_id> <domain>...` per line, `#` comments; read for every mail; absent = none | operators: `sudo geodineum comms links` (`scripts/cli/comms-links.sh`) |
| Site senders | `/etc/geodineum/mail/site-senders` (root:geodineum-comms 0640), sender grants and `type:` / `reply:` addresses per site (§1.2); read for every mail; absent = none | operators: `sudo geodineum comms sender` (`scripts/cli/comms-sender.sh`) |
| gNode site registry | `gnode:site:{site_id}:meta` — sites are the union of the `{*}:gnode:comms:{env}` stream keys and these meta keys on every discovery run | gNode daemon |
| Discovery events | `{constellation}:gnode:broadcast:global`, read with `XREVRANGE`/`XREAD` (no group, never blocking); entries `type=<event>` (gNode CONTRACT.md, broadcast stream). Needs the read grant `%R~*:gnode:broadcast:global` | `onboard-service.sh` (`site_registered`), the installer's deploy sweep (`component_deployed`) |

Evidence: `src/settings/store.rs`, `src/settings/models.rs`,
`src/dtap.rs`, `src/channels/email/smtp.rs`, `src/config.rs`,
`src/inbound/telegram_receiver.rs`, `src/channels/sms/twilio.rs`,
`src/consumer/site_discovery.rs`, `src/main.rs`,
`src/filters/spam.rs`.

---

## 3. DTAP environments & the non-prod send gate

Tiers (mirroring gNode's `dtap_schema.yaml`, compiled into `src/dtap.rs`):

    development · testing · staging · acceptance · production

**Only `production` permits real sends.** A message whose resolved
`environment` is anything else is **logged but not delivered** — the daemon
emits a `NON-PROD DRY-RUN` line naming the channel, recipient, and subject (body
at debug level) so non-prod notifications stay debuggable, but fires no real
email/SMS/Telegram.

- **Environment resolution priority**: message `environment` field (explicit) →
  `environment_from_stream_key(stream)` → fallback `"unknown"`.
- `is_production(env)` returns true **only** for a case-insensitive `production`
  match (`src/dtap.rs`). Fail-safe: unknown/missing → non-production.
- The gate is applied at `dispatcher.dispatch_to_channel`. To make a
  non-production daemon deliver for real, start it with `--allow-nonprod-send`
  (env `ALLOW_NONPROD_SEND=true`).

**Delivery master switch.** `--delivery off` (env `COMMS_DELIVERY=off`, default
`on`) makes every outbound send impossible regardless of environment, routing
rules or site settings: `dispatch_to_channel` returns the `delivery_off` skip
before a channel is looked up, Telegram inbound polling and replies are not
started, and the `test` subcommand refuses. Messages are still consumed,
archived as skipped and acknowledged. Use it to run the daemon against a copy
of a live store.

---

## 4. Wire formats

### 4.1 Outbound: `{site_id}:gnode:comms:{env}`

- **Braces are literal** — `{...}` is a ValKey Cluster hash-tag so every per-site
  key lands in the same slot. Write `{example_com}:gnode:comms:production`, not
  `example_com:gnode:comms:production`.
- `site_id` is derived **from the stream key**, not the body. It is validated
  post-brace-strip against `^[a-z0-9_-]{1,64}$`
  (`src/consumer/stream_reader.rs`).
- `env` is the DTAP tier (§3); the daemon's `--environment` filter (default
  `production`) selects which streams it reads.
- The JSON fields `sender`, `content`, `metadata`, `dispatch` and `to` are each
  capped at **64 KiB**; an oversize or unparseable one is dropped (with a
  warning) and the message is still processed (`parse_field_safely`,
  `src/consumer/stream_reader.rs`).

Scalar fields are plain strings. The four structured fields (`sender`,
`content`, `metadata`, `dispatch`) are **JSON-encoded strings** (not nested
objects).

| Field | Req | Type | Notes |
|-------|-----|------|-------|
| `id` | rec | string | Idempotency key; use a UUID. Defaults to the stream entry id if omitted. |
| `type` | rec | string | Free-form, default `unknown`; any string is stored. The type names the template (`<channel>/<type>`; shipped: `alert`, `contact`, `guest`, `onboarding`, `planning`, `portal`, `shop`, with `alert`/`contact` for Telegram and SMS), falling back to a built-in rendering. Conventional values: `contact`, `alert`, `error`. **Three never reach a channel: `test` is dropped outright when the daemon runs `--environment production` (ACKed, no log line), `system` is never dispatched in any environment, and `settings.reload` is a control signal (below). Use `alert` for a delivery probe — `test` proves nothing on a production site.** |
| `timestamp` | rec | string | ISO-8601 (`date -Iseconds`). Defaults to now. |
| `site_id` | opt | string | Informational only — the daemon uses the **stream key**. Include it for readability. |
| `environment` | rec | string | DTAP tier of the originating site (§3). Drives the non-prod send gate. **Recommended, not enforced**: falls back to the stream-key suffix, then `"unknown"`, if omitted — always stamp it explicitly. The archive row stores `metadata.environment` (default `production`), which can differ from this field. |
| `priority` | opt | int | `1`=critical … `5`=low. Default `3` (also for a non-numeric value); not range-checked. Recipients can filter on a minimum priority. |
| `sender` | opt | JSON string | `{"name","email","phone","ip","user_agent"}` — all optional. |
| `content` | rec | JSON string | `{"subject","body","attachments":{}}`. **Has a fallback**: if absent/unparseable, the daemon synthesizes content from flat `subject` / `body` (or `message`) fields (Tera templates are then skipped). |
| `metadata` | opt | JSON string | Free-form object, e.g. `{"form_type","source_url","callback_stream","reply_options","context_id","component"}`. Keys the shipped templates read: `brand`, `brand_color`, `accent_color`, `paper_color`, `logo_url`, `cta_url`, `cta_label`, `footer`, `site_url`, `html`, `lang`, `source`, `source_url`, `code`, and `compact` (Telegram alerts only). Links are policed (§1.2). |
| `dispatch` | opt | JSON string | Producer-minimal: every field is defaulted, so `{"channels":["email"]}` or even `{}` is valid — `status`/`attempts` are COMMS bookkeeping, never producer-supplied (a required `status` once made producer JSON fail deserialization and silently drop the whole block). `channels` overrides site routing when present and non-empty; **never send an empty `channels` array** (it falls through to the site's `routing_rules` for the type, then to all enabled channels). `reply_markup` (optional JSON) passes through verbatim to Telegram as an inline keyboard and is ignored by other channels — how a notification becomes answerable from a phone. `immediate` (optional bool, default `false`) forces 0 ms bypass of the anti-mailstorm digest queue. `digest_group` (optional string, e.g. `"grants"`, `"watch"`) hints explicit coalescing bucket grouping (otherwise subjects are normalized automatically). Auth/OTP types (`login`, `otp`, `verification`, `passkey`, `password_reset`, `2fa`, `mfa`, `magic_link`) and `priority == 1` always bypass with 0 ms delay. Sentinel channel (below) records without sending. |
| `to` | opt | JSON string | `{"email","name"?}` or `{"operator": true}` — the ONE person this message is for. `email`: email only, to that one mailbox, never the site's recipients; allowed when `type` is in the site's `addressed.types` (default `["planning"]`), the address parses as a single mailbox, and today's count is under the cap (`addressed.type_caps[type]` if set, else `daily_cap`, default 200; counted on real sends); otherwise a terminal skip `email (addressed_type_refused\|addressed_invalid\|addressed_cap)`. `operator`: by **Telegram only**, with the bot site's channel, to the chat in that channel's own config (no site names a chat or holds the token). Only types `change_request`, `lead` and `security` (gShield's findings), 50 a day per site together, counted under the bot site's tag: the site's own settings and counters do not apply because the site can write them. The site's `reply_markup` is dropped (a button in that chat can approve a grant) and the body starts with the site id. Skip markers `telegram (addressed_type_refused\|addressed_cap\|no_bot)`. A `telegram` recipient (a person's chat) is refused, skip marker `person_not_here`: a person is reached through GeodineBot (Geodine's `tg_send`). |

Channels: `email`, `telegram`, `sms`; `channels` in the site settings also accepts other names, so a misspelt channel is a custom channel with nothing behind it. Sentinel (record-only, no outbound send —
message still lands on the stream and archives as skipped): `record`, `log`,
`none`. Per-site channel config + recipients live
in the site settings (`{site_id}:comms:config`) — credentials are never sent in
the message. A site with no `{site_id}:comms:config` archives the message in
SQLite as `failed` (channel `config`), writes `failed` status back, alerts the
operators via Telegram at most once per site per UTC day
(`{bot_site}:comms:alert:unconfigured:{site_id}:YYYYMMDD`), and queues the
message for retry up to ~24 h (expedited immediately when `settings.reload`
arrives after settings are created). Skip markers recorded for a channel:
`disabled`, `no_recipients`, `nonprod_dry_run`, `delivery_off`, and `all (site disabled)` when
`enabled` is false.

**Control message `settings.reload`** — a message with type=`settings.reload` is
a per-site settings-cache-invalidation signal, not a deliverable notification.
Producer: gNode-Client, emitted on every settings save/delete. The daemon
invalidates that site's in-memory settings cache, expedites any pending retries
for that site if `{site_id}:comms:config` now exists, and ACKs; it is never
dispatched to a channel.

### 4.2 `XACK`

    XACK {site_id}:gnode:comms:{env} geodineum_comms_dispatch <entry_id>

Fired after the SQLite archive succeeds for dispatched, skipped, quarantined,
and dispatch-error (including unconfigured-site) messages; control types,
dropped spam, and duplicates are ACKed without one (§1.1). `src/main.rs`,
`src/consumer/stream_reader.rs`.

### 4.3 Inbound: `{bot_site}:gnode:comms:inbound:{env}`

The receiver writes each operator update as received (the bot site is
`COMMS_INBOUND_SITE`):

    XADD {bot_site}:gnode:comms:inbound:{env} * \
      type=telegram chat_id=<id> operator_id=<Telegram-user-ID> \
      operator_name=<name> text=<text> reply_to_msg_id=<id|""> \
      channel_source=telegram ts=<ISO-8601> chat_type=<private|group|...> \
      is_callback=<true|false> callback_query_id=<id> callback_message_id=<id>

The daemon's loop consumes it (group `geodineum_comms_inbound`, consumer
`comms_processor`). When a reply resolves to a tracked alert (§6.3), the daemon
writes the command to that alert's `metadata.callback_stream`:

    XADD <callback_stream> * \
      command=<QUARANTINE|DISMISS|RETRY|UPDATE|...> context_id=<ctx-ID> \
      component=<target-component> operator_id=<Telegram-user-ID> \
      operator_name=<name> channel_source=telegram ts=<ISO-8601>

Poll buttons (`poll:` callback data) are answered with the recorded choice and
written to the same kind of stream. `src/inbound/telegram_receiver.rs`,
`src/main.rs`.

### 4.4 Workflow dispatch: `{site_id}:gnode:comms:workflows:{env}`

    XADD {site_id}:gnode:comms:workflows:{env} * \
      execution_id=<wf-type-timestamp> \
      workflow_id=<rolling_update|backup|lockdown|unlock|restart_service|deploy> \
      description=<text> params=<JSON-string> \
      operator_id=<ID> operator_name=<name> \
      status=pending ts=<ISO-8601>

COMMS writes `status=pending` only; later states are the consumer's. A request is
refused (the operator is told) when no consumer group reads the workflow stream.
`src/inbound/workflow_dispatch.rs`.

### 4.5 Site settings: `{site_id}:comms:config`

A ValKey **string** value holding a single JSON-encoded `SiteSettings` object
(not a hash):

    { site_id, enabled (bool, default true),
      channels { email?: ChannelConfig, telegram?: ChannelConfig, sms?: ChannelConfig },
      routing_rules [{ type, channels, priority_override? }],
      filters { spam_enabled, spam_action, keywords_blocklist,
                ip_blocklist, email_blocklist },
      addressed { types [str] (default ["planning"]), daily_cap (int, default 200),
                  type_caps {type: int} (default {}: a type named here has its own
                  daily allowance under {site}:comms:stats:addressed:<type>:YYYYMMDD,
                  apart from daily_cap, which it neither uses nor is limited by) } }

Retry comes from the daemon YAML (`retry:`), one fixed per-site limiter allows
100 messages per 60 s, and retention is the daemon YAML (`retention:`). Legacy
per-site `rate_limits`, `retry`, and per-channel `rate_limit` fields were
removed from the schema (unknown fields in older JSON documents are ignored on
deserialization). An unknown key under `channels` becomes a custom channel
(`ChannelSettings.custom`).

The site's own ValKey user writes this key (gCore's Comms page through
gNode-Client), so nothing that only an operator may decide lives here: the
other domains a mail may link to are in `/etc/geodineum/mail/link-domains`
(§1.2), and an unknown field such as `link_domains` is ignored.

    ChannelConfig { enabled, config {},
      recipients [{ <address keys, flattened: email | chat_id | phone>, types [str],
                    min_priority (int, default 5) }] }

A recipient is one flat object, e.g. `{"email":"a@b.c","types":["alert"],"min_priority":3}`;
a nested `address` object does not parse and makes the whole site config unreadable.

### 4.6 SQLite schema (per site)

`{GEODINEUM_COMMS_DATA_DIR}/{site_id}/messages.db`:

- `TABLE messages` (`id` TEXT PK, `stream_id`, `site_id`, `environment`,
  `message_type`, `priority` INT, `sender_json`, `content_json`,
  `metadata_json`, `status` TEXT [`pending`|`processing`|`sent`|`partial_sent`|`failed`|`spam`|`skipped`],
  `attempts` INT, `channel_results_json` TEXT, `spam_score` REAL,
  `received_at`, `updated_at`, `completed_at`)
- `TABLE channel_results` (`id` INT PK AUTO, `message_id` FK, `channel`,
  `success` INT [0|1], `provider_id`, `error`, `sent_at`)
- Indexes on `status`, `type`, `received_at DESC`, `environment`.

---

## 5. Public types

    CommsMessage { id, message_type, timestamp, site_id, priority: u8,
                   sender: Option<SenderInfo>, content: MessageContent,
                   metadata: HashMap<String,Value>, environment: String,
                   dispatch: Option<DispatchInfo>, to: Option<AddressedTo> }
    AddressedTo { email (default ""), name?, telegram?, operator (bool) }
    SenderInfo { name?, email?, phone?, user_agent?, ip? }
    MessageContent { subject?, body?, attachments: HashMap<String,Value> }
    DispatchInfo { channels: Vec<String>, status: DispatchStatus,
                   attempts: u32, last_attempt?, next_retry? }
    DispatchStatus = Pending | Processing | Sent | Failed | Spam
    SiteSettings { site_id, enabled, channels: ChannelSettings,
                   routing_rules, filters, addressed: AddressedSettings }
    AddressedSettings { types: Vec<String>, daily_cap: u64, type_caps: HashMap<String, u64> }
    ChannelConfig { enabled, config, recipients: Vec<RecipientConfig> }
    RecipientConfig { address: HashMap<String,String> (flattened), types: Vec<String>,
                      min_priority: u8 }
    SendResult { success, provider_id?, metadata: HashMap<String,String> }
    DispatchResult { message_id, successful_channels: Vec<String>,
                     failed_channels: Vec<DispatchError>,
                     skipped_channels: Vec<String> }

---

## 6. Examples

### 6.1 Raw `redis-cli` / `valkey-cli`

    valkey-cli -p 47445 --user geodineum_comms XADD \
      '{example_com}:gnode:comms:production' '*' \
      id "$(uuidgen)" \
      type contact \
      timestamp "$(date -Iseconds)" \
      site_id example_com \
      environment production \
      priority 3 \
      sender  '{"name":"Jane","email":"jane@example.com","ip":"203.0.113.7"}' \
      content '{"subject":"Hello","body":"Message body."}' \
      dispatch '{"channels":["email"]}'

### 6.2 PHP (the supported path)

Use gNode-Client; it builds the key and fields for you and stamps `environment`.
`queueCommsMessage` forwards these metadata keys: `form_type`, `source_url`,
`face_id`, `environment`, and the presentation keys `cta_url`, `cta_label`,
`brand`, `brand_color`, `accent_color`, `paper_color`, `logo_url`, `footer`,
`site_url`, `html`, `lang`, `source`, `compact` (`COMMS_PRESENTATION_METADATA`).
Routing keys (`callback_stream`, `reply_options`, `context_id`, `component`) and a
`reply_markup` need a direct `XADD`; `queueAddressedMessage` is the wrapper for `to`:

    $gNodeClient->queueContactForm($name, $email, $subject, $message, [
        'source_url' => $url,
        'ip'         => $clientIp,
    ]);

    // …or the general form:
    $gNodeClient->queueCommsMessage(
        'alert',                                   // type
        ['name' => 'System', 'email' => 'ops@…'],  // sender
        ['subject' => 'Disk full', 'body' => '…'], // content
        ['form_type' => 'alert'],                  // metadata
        1,                                         // priority (critical)
        ['email', 'telegram']                      // channels
    );

### 6.3 Two-way operator automation

Set `metadata.reply_options = ["QUARANTINE","DISMISS","RETRY"]`,
`metadata.context_id`, `metadata.component` and
`metadata.callback_stream = "{alerting}:gnode:comms:inbound:production"` (braces
literal) on the outbound alert; a context is tracked only when `reply_options`,
`context_id` and `component` are present and either `callback_stream` or a
`metadata.chat_id` is. An operator button press → `callback_query` → `TelegramReceiver`
writes the command to `callback_stream` → the originating daemon polls and
executes it. **No correlation if those are missing**, and
the daemon does **not** validate that `callback_stream` matches the canonical
inbound pattern — a malformed value is written as-is (§7).

---

## 7. Behaviours to know

Producers should stamp `environment` and `content`; the consumer tolerates their
absence (`environment` → stream-key suffix → `"unknown"`; `content` → flat
`subject` / `body` / `message`, Tera skipped) and never validates `type`.

1. **Skip markers are strings.** The non-production skip keys off the literal
   `"nonprod_dry_run"` (`dispatcher.rs`), not an enum variant.
2. **`callback_stream` is not validated.** An outbound `metadata.callback_stream`
   is written to as given; a malformed value can route a reply to the wrong stream.
3. **Archived `environment` may diverge from routing `environment`.** The SQLite
   archive stores `metadata.environment` (`store.rs`, default `production`);
   routing uses the top-level `environment` field.
4. **Reply contexts have no wire spec beyond §4.3.** `{site_id}:comms:context:<id>`
   and `{site_id}:comms:active_context:<chat>` (24 h) are COMMS's own; a typed reply
   resolves only against contexts of the bot site, while poll buttons carry their site.
