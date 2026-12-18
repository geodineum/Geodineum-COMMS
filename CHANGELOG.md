# Changelog

All notable changes to this project are documented here. The format follows Keep a Changelog.

## [0.2.0] — unreleased

### Added

- A message type can leave from its own address with its own Reply-To: `type:<message_type>=<address>` and
  `reply:<message_type>=<address>` on a site's line in `/etc/geodineum/mail/site-senders`, set with
  `sudo geodineum comms sender <site> type <message_type> [from <email>] [reply <email>] | remove`. Only that file
  decides; a sender on a domain this host does not sign for is not used. `comms sender <site> set <email>` now also
  grants the address to the site when its domain is not the site's own: COMMS refused it before.
- A mail's `cta_url`, `site_url` and `logo_url` are kept only when they are https on the sending site's own domain
  (the one its id names, or one the operators list for it in `/etc/geodineum/mail/link-domains`) or a subdomain of
  it; any other is dropped with a warning, so a message written to a site's stream by anyone else cannot carry a
  button to another host. Only root sets the list (`sudo geodineum comms links <site> set|add|remove|clear`; with no
  site it also names any site settings still carrying `link_domains`): the site's own ValKey user writes
  `{site}:comms:config`, so `SiteSettings.link_domains` is gone and a value found there is not read.
- Site discovery runs at once when `{c}:gnode:broadcast:global` announces `site_registered`, `component_deployed`,
  `service_registered` or `service_deregistered`
  (looked at between reads, at most once a second); the interval stays. Needs the read grant `%R~*:gnode:broadcast:global`.
- `watch --daily` (`COMMS_WATCH_DAILY`, default `auto`): with a daily report running, the watcher sends no summary mail
  and no "all well" line; it reads the report's own mail back from the mail log instead and alerts when none came.
  Its state records when it last ran.
- The operators' route (`to: {operator: true}`) takes type `security`: gShield's findings reach the operators' chat
  through COMMS instead of sendmail.
- Addressed messages: an optional `to` names the one person a message is for (email only), for the types a site allows (default `planning`), under a per-site daily cap.
- The failsafe: every email's Message-ID names its COMMS message; the archive records each channel's result (an
  email's `queued as`); `watch` (hourly timer) alerts on Telegram, straight from the bot, on a missing heartbeat and on
  every failed, partly sent or skipped delivery of a production site, mails a daily summary (type `alert`) through COMMS and reads it
  back from the mail log (signed, delivered); `ledger <site>` shows what a site's mail did. Fixed: the archive's channel
  results never read back (0/1 against a boolean), and were never written.
- The watch speaks plainly: one line per message, however often it was retried, naming the message by its subject and
  saying why it was not delivered and what fixes it; its daily counts count messages, not attempts.
- The Geodine paths left COMMS (after the cutover of 2026-11-08/09): the inference relay, the draft-review-guard chain,
  the reply poller, the window link and `to: {telegram}` delivery (now refused, `person_not_here`), the per-chat
  pipeline and session state, `COMMS_ADMIN_BOT`, `COMMS_INBOUND_PIPELINE` and `COMMS_INFERENCE_CHAIN`. The bot is the operators' only; the
  default site is `geodineum`. COMMS's grant no longer reaches any site's command stream (installer).
- Spam: a site's own filter settings now act (they were never read), with its action (`flag` marks the subject and
  delivers, `quarantine` holds, `reject`/gCore's `drop` drops); only what visitors send is checked; keywords match whole
  words; a scattered Gmail-style address counts but never makes spam alone; the daemon-wide filter is on and holds.
- The operators' bot: it carries alerts, grant requests, polls, workflow intents and `/status` for the operators in
  `COMMS_ADMIN_IDS`, and no conversation. `scripts/admin-bot-proof.sh` proves it with the real binary under the real
  grant against a fake Bot API (`tests/fake_telegram.py`).
- Signed delivery receipts: one `comms.deliver` receipt per terminal outcome on `{site}:gnode:receipts:{env}`, signed
  with the key at `/var/lib/geodineum-comms/receipt_signing.key`; the public key is published to
  `{ns}:gnode:receipt_pubkeys`.
- The daemon writes `{site}:gnode:comms:status:<stream id>` (status, attempts, last attempt, error; 30 days) for the dashboard.

### Breaking: the one topology

- Heartbeat key carries the node segment, in the constellation's family.
- ACL grants the heartbeat key in every constellation COMMS serves.
- Master delivery switch (`--delivery off`) makes every send impossible.

