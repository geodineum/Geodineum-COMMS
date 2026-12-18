//! Per-site sender authorization with a known-good fallback.
//!
//! A site writes its own channel settings in ValKey, so `from_email` is
//! tenant-controlled input. Authorizing only by whether a domain is DKIM/SPF
//! provisioned on this host allowed any tenant to spoof any local part at the
//! default domain (e.g. `security@geodineum.io`) or at any other tenant's
//! domain.
//!
//! Policy (enforced per `service_id`, derived from the ValKey stream):
//! 1. The domain must be provisioned on this host: listed in
//!    `/etc/geodineum/mail/authorized-domains` or equal to the domain of
//!    `GEODINEUM_DEFAULT_FROM`.
//! 2. `service_id` must be authorized to send as `configured_from`:
//!    - exact match to `GEODINEUM_DEFAULT_FROM` (never an arbitrary local part
//!      at the default domain); OR
//!    - matches a root-owned per-site grant in `/etc/geodineum/mail/site-senders`
//!      (lines of `<site_id> <domain_or_exact_email> [...]`, `#` comments); OR
//!    - its domain equals (or is a subdomain of) the site's own derived domain
//!      (`crate::router::links::site_domain(service_id)`, e.g. `innovagent_nl`
//!      → `innovagent.nl`).
//! 3. Otherwise:
//!    - if `GEODINEUM_DEFAULT_FROM` is configured, rewrite to that exact default
//!      address (`fallback_applied = true`, `authorized = true`) and WARN;
//!    - if no default is configured, fail closed (`authorized = false`) so
//!      COMMS never emits a spoofed or unauthenticated sender.
//!
//! A message type can have its own addresses, on the site's line in `site-senders`:
//! `type:<message_type>=<address>` is the sender, `reply:<message_type>=<address>` the
//! Reply-To. They come before the site's own settings, which cannot set them; the
//! sender's domain must be provisioned (1), else the site's own sender is resolved as above.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use tracing::warn;

pub const AUTHORIZED_DOMAINS_FILE: &str = "/etc/geodineum/mail/authorized-domains";
/// Root-owned, per site: sender grants and per-type addresses,
/// `<site_id> [<domain_or_exact_email>...] [type:<message_type>=<address>...] [reply:<message_type>=<address>...]`.
pub const SITE_SENDERS_FILE: &str = "/etc/geodineum/mail/site-senders";
pub const DEFAULT_FROM_ENV: &str = "GEODINEUM_DEFAULT_FROM";

/// The operators' files, read for every mail: a change needs no reload.
#[derive(Debug, Clone)]
pub struct SenderFiles {
    pub authorized_domains: PathBuf,
    pub site_senders: PathBuf,
}

impl Default for SenderFiles {
    fn default() -> Self {
        Self {
            authorized_domains: AUTHORIZED_DOMAINS_FILE.into(),
            site_senders: SITE_SENDERS_FILE.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSender {
    pub from_email: String,
    /// The operators' Reply-To for this message type; it goes before the channel's own.
    pub reply_to: Option<String>,
    /// True when the configured sender was replaced by the default.
    pub fallback_applied: bool,
    /// False when the sender is unauthorized for `service_id` and no default
    /// fallback exists; callers must refuse to send.
    pub authorized: bool,
}

fn domain_of(addr: &str) -> Option<String> {
    let (local, dom) = addr.trim().rsplit_once('@')?;
    if local.is_empty() || dom.is_empty() || dom.contains(char::is_whitespace) {
        return None;
    }
    Some(dom.to_ascii_lowercase())
}

fn host_authorized_domains_from(body: &str) -> Vec<String> {
    body.lines()
        .map(|l| l.split('#').next().unwrap_or("").trim())
        .filter(|l| !l.is_empty())
        .map(|l| l.trim_end_matches('.').to_ascii_lowercase())
        .collect()
}

/// The words on `service_id`'s lines, the id itself left out.
fn site_words<'a>(body: &'a str, service_id: &'a str) -> impl Iterator<Item = &'a str> {
    body.lines()
        .map(|l| l.split('#').next().unwrap_or(""))
        .filter_map(move |l| {
            let mut words = l.split_whitespace();
            (words.next() == Some(service_id)).then_some(words)
        })
        .flatten()
}

/// A domain or an address holds no `:`; a word that does is about a message type.
fn site_sender_grants_from(body: &str, service_id: &str) -> Vec<String> {
    site_words(body, service_id)
        .filter(|w| !w.contains(':'))
        .map(|w| w.trim_end_matches('.').to_ascii_lowercase())
        .filter(|w| !w.is_empty())
        .collect()
}

/// What the operators' file names for one message type of one site.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TypeAddresses {
    pub from: Option<String>,
    pub reply_to: Option<String>,
    /// The site's words that count for nothing, each with the reason.
    pub ignored: Vec<String>,
}

fn is_address(a: &str) -> bool {
    a.is_ascii() && domain_of(a).is_some_and(|d| d.contains('.')) && a.parse::<lettre::Address>().is_ok()
}

fn is_message_type(t: &str) -> bool {
    (1..=64).contains(&t.len()) && t.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

/// `(is it a reply address, message type, address)`, or why the word is none of these.
fn parse_type_word(word: &str) -> Result<(bool, &str, &str), &'static str> {
    let (reply, rest) = match word.split_once(':') {
        Some(("type", rest)) => (false, rest),
        Some(("reply", rest)) => (true, rest),
        _ => return Err("starts with neither type: nor reply:"),
    };
    let (kind, address) = rest.split_once('=').ok_or("has no =")?;
    if !is_message_type(kind) {
        return Err("not a message type (letters, digits, _ - . up to 64)");
    }
    if !is_address(address) {
        return Err("not an email address");
    }
    Ok((reply, kind, address))
}

pub fn type_addresses_from(body: &str, service_id: &str, message_type: &str) -> TypeAddresses {
    let mut out = TypeAddresses::default();
    let mut seen = std::collections::HashSet::new();
    for word in site_words(body, service_id).filter(|w| w.contains(':')) {
        match parse_type_word(word) {
            Ok((reply, kind, _)) if !seen.insert((reply, kind)) => {
                out.ignored.push(format!("{:?} (this type is already named, the first counts)", word));
            }
            Ok((reply, kind, address)) if kind == message_type => {
                let slot = if reply { &mut out.reply_to } else { &mut out.from };
                *slot = Some(address.to_string());
            }
            Ok(_) => {}
            Err(why) => out.ignored.push(format!("{:?} ({})", word, why)),
        }
    }
    out
}

fn default_from() -> Option<String> {
    std::env::var(DEFAULT_FROM_ENV)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| domain_of(v).is_some())
}

/// One warning per 60 s window with a suppressed-count, so a form storm from
/// one misconfigured site cannot balloon the journal (the flood-control rule).
/// One per kind of warning: a standing one must not hide another.
struct WarnLimit {
    last: AtomicU64,
    suppressed: AtomicU64,
}

static SITE_SENDER_WARN: WarnLimit = WarnLimit::new();
static TYPE_SENDER_WARN: WarnLimit = WarnLimit::new();
static TYPE_WORDS_WARN: WarnLimit = WarnLimit::new();
static FILE_WARN: WarnLimit = WarnLimit::new();

impl WarnLimit {
    const fn new() -> Self {
        Self { last: AtomicU64::new(0), suppressed: AtomicU64::new(0) }
    }

    fn warn(&self, text: String) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let last = self.last.load(Ordering::Relaxed);
        if now.saturating_sub(last) >= 60
            && self
                .last
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            let n = self.suppressed.swap(0, Ordering::Relaxed);
            if n > 0 {
                warn!("{} (+{} similar suppressed in the last 60s)", text, n);
            } else {
                warn!("{}", text);
            }
        } else {
            self.suppressed.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn is_domain_or_subdomain(dom: &str, base: &str) -> bool {
    dom == base || dom.ends_with(&format!(".{}", base))
}

/// DKIM/SPF are set up on this host for the domain: listed, or the default sender's.
fn is_provisioned(dom: &str, host_domains_body: Option<&str>, default: Option<&str>) -> bool {
    host_domains_body
        .map(host_authorized_domains_from)
        .unwrap_or_default()
        .iter()
        .any(|d| d == dom)
        || default.and_then(domain_of).as_deref() == Some(dom)
}

/// The sender and Reply-To of one message: what the operators name for its type, else the site's own sender.
pub fn resolve_for_type(
    service_id: &str,
    message_type: &str,
    configured_from: &str,
    host_domains_body: Option<&str>,
    site_senders_body: Option<&str>,
    default: Option<&str>,
) -> ResolvedSender {
    let named = site_senders_body
        .map(|b| type_addresses_from(b, service_id, message_type))
        .unwrap_or_default();
    if !named.ignored.is_empty() {
        TYPE_WORDS_WARN.warn(format!(
            "Service: {} has words in {} that are ignored: {}",
            service_id, SITE_SENDERS_FILE, named.ignored.join(", ")
        ));
    }
    if let Some(from) = named.from {
        let dom = domain_of(&from).unwrap_or_default();
        if is_provisioned(&dom, host_domains_body, default) {
            return ResolvedSender {
                from_email: from,
                reply_to: named.reply_to,
                fallback_applied: false,
                authorized: true,
            };
        }
        TYPE_SENDER_WARN.warn(format!(
            "Service: {} type '{}' is to be sent as '{}', but domain '{}' is not in {} — using the site's own sender",
            service_id, message_type, from, dom, AUTHORIZED_DOMAINS_FILE
        ));
    }
    ResolvedSender {
        reply_to: named.reply_to,
        ..resolve_with_policy(service_id, configured_from, host_domains_body, site_senders_body, default)
    }
}

/// The site's own sender, for a message whose type has none (pure, no files).
pub fn resolve_with_policy(
    service_id: &str,
    configured_from: &str,
    host_domains_body: Option<&str>,
    site_senders_body: Option<&str>,
    default: Option<&str>,
) -> ResolvedSender {
    let trimmed = configured_from.trim();
    let Some(dom) = domain_of(trimmed) else {
        // Unparseable configured sender: the Mailbox parse downstream will
        // fail loudly; nothing useful to decide here.
        return ResolvedSender {
            from_email: configured_from.to_string(),
            reply_to: None,
            fallback_applied: false,
            authorized: false,
        };
    };

    let default_trimmed = default.map(str::trim).filter(|v| domain_of(v).is_some());

    // 1. Host-level DKIM/SPF authorization for the domain.
    let domain_provisioned = is_provisioned(&dom, host_domains_body, default_trimmed);

    // 2. Per-site binding: does `service_id` own this sender address?
    let exact_default = default_trimmed
        .map(|d| d.eq_ignore_ascii_case(trimmed))
        .unwrap_or(false);

    let own_domain_match = crate::router::links::site_domain(service_id)
        .map(|own| is_domain_or_subdomain(&dom, &own))
        .unwrap_or(false);

    let explicit_site_grant = site_senders_body
        .map(|b| site_sender_grants_from(b, service_id))
        .unwrap_or_default()
        .iter()
        .any(|grant| {
            if grant.contains('@') {
                grant.eq_ignore_ascii_case(trimmed)
            } else {
                is_domain_or_subdomain(&dom, grant)
            }
        });

    let site_permitted = exact_default || own_domain_match || explicit_site_grant;

    if domain_provisioned && site_permitted {
        return ResolvedSender {
            from_email: trimmed.to_string(),
            reply_to: None,
            fallback_applied: false,
            authorized: true,
        };
    }

    match default_trimmed {
        Some(fallback) => {
            SITE_SENDER_WARN.warn(format!(
                "Service: {} attempted sender '{}' (domain '{}') not authorized for this site — falling back to {}",
                service_id, trimmed, dom, fallback
            ));
            ResolvedSender {
                from_email: fallback.to_string(),
                reply_to: None,
                fallback_applied: true,
                authorized: true,
            }
        }
        None => {
            SITE_SENDER_WARN.warn(format!(
                "Service: {} attempted sender '{}' (domain '{}') not authorized for this site and no {} default is configured — refusing to send",
                service_id, trimmed, dom, DEFAULT_FROM_ENV
            ));
            ResolvedSender {
                from_email: trimmed.to_string(),
                reply_to: None,
                fallback_applied: false,
                authorized: false,
            }
        }
    }
}

/// A missing file is a host without that list; one that cannot be read is said, because its rules then do nothing.
fn read_operator_file(file: &Path) -> Option<String> {
    match std::fs::read_to_string(file) {
        Ok(body) => Some(body),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => {
            FILE_WARN.warn(format!("{} cannot be read ({}): what it allows does not count", file.display(), e));
            None
        }
    }
}

/// Resolve the sender this host should actually use for a `message_type` message of `service_id`.
pub fn resolve(files: &SenderFiles, service_id: &str, message_type: &str, configured_from: &str) -> ResolvedSender {
    resolve_for_type(
        service_id,
        message_type,
        configured_from,
        read_operator_file(&files.authorized_domains).as_deref(),
        read_operator_file(&files.site_senders).as_deref(),
        default_from().as_deref(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn domain_extraction() {
        assert_eq!(domain_of("a@b.co"), Some("b.co".to_string()));
        assert_eq!(domain_of("A@B.CO"), Some("b.co".to_string()));
        assert_eq!(domain_of("nodomain"), None);
        assert_eq!(domain_of("trailing@"), None);
        assert_eq!(domain_of("@leading.co"), None);
    }

    #[test]
    fn unparseable_sender_passes_through() {
        let r = resolve(&SenderFiles::default(), "x", "alert", "not-an-address");
        assert_eq!(r.from_email, "not-an-address");
        assert!(!r.fallback_applied);
        assert!(!r.authorized);
    }

    #[test]
    fn tenant_cannot_spoof_other_tenants_or_default_local_parts() {
        let auth = "sitea.example\nsiteb.example\ngeodineum.example\n";
        let default = Some("noreply@geodineum.example");

        // Own domain allowed
        let own = resolve_with_policy("sitea_example", "sales@sitea.example", Some(auth), None, default);
        assert!(own.authorized);
        assert!(!own.fallback_applied);
        assert_eq!(own.from_email, "sales@sitea.example");

        // Subdomain of own domain allowed if provisioned on host
        let auth_sub = "mail.sitea.example\nsitea.example\n";
        let sub = resolve_with_policy("sitea_example", "info@mail.sitea.example", Some(auth_sub), None, default);
        assert!(sub.authorized);
        assert!(!sub.fallback_applied);

        // Tenant A trying to send as Tenant B's authorized domain -> rewritten to default
        let cross = resolve_with_policy("sitea_example", "ceo@siteb.example", Some(auth), None, default);
        assert!(cross.authorized);
        assert!(cross.fallback_applied);
        assert_eq!(cross.from_email, "noreply@geodineum.example");

        // Tenant A trying to spoof arbitrary local part on default domain -> rewritten to exact default
        let spoof_default = resolve_with_policy("sitea_example", "security@geodineum.example", Some(auth), None, default);
        assert!(spoof_default.authorized);
        assert!(spoof_default.fallback_applied);
        assert_eq!(spoof_default.from_email, "noreply@geodineum.example");

        // Exact default address is allowed without fallback
        let exact_default = resolve_with_policy("sitea_example", "noreply@geodineum.example", Some(auth), None, default);
        assert!(exact_default.authorized);
        assert!(!exact_default.fallback_applied);

        // Explicit root-owned per-site grant in site-senders allows exact address or granted domain
        let grants = "sitea_example billing@geodineum.example brand-alias.example\n";
        let auth_plus = "sitea.example\nbrand-alias.example\ngeodineum.example\n";
        let granted_exact = resolve_with_policy("sitea_example", "billing@geodineum.example", Some(auth_plus), Some(grants), default);
        assert!(granted_exact.authorized);
        assert!(!granted_exact.fallback_applied);
        let granted_other_local = resolve_with_policy("sitea_example", "ceo@geodineum.example", Some(auth_plus), Some(grants), default);
        assert!(granted_other_local.fallback_applied);
        let granted_dom = resolve_with_policy("sitea_example", "hi@brand-alias.example", Some(auth_plus), Some(grants), default);
        assert!(granted_dom.authorized);
        assert!(!granted_dom.fallback_applied);

        // Without a default fallback, unauthorized cross-tenant sender fails closed
        let fail_closed = resolve_with_policy("sitea_example", "ceo@siteb.example", Some(auth), None, None);
        assert!(!fail_closed.authorized);
    }

    const HOST: &str = "mail.hotel.example\nstrata.hotel.example\nsitea.example\n";
    const DEFAULT: Option<&str> = Some("noreply@geodineum.example");

    fn guest(senders: &str, from: &str) -> ResolvedSender {
        resolve_for_type("sitea_example", "guest", from, Some(HOST), Some(senders), DEFAULT)
    }

    #[test]
    fn a_type_has_its_own_sender_and_reply_address() {
        let senders = "# hotel\nsitea_example strata.hotel.example type:guest=guests@mail.hotel.example reply:guest=desk@hotel.example # dns in\n";
        let g = guest(senders, "office@strata.hotel.example");
        assert_eq!(g.from_email, "guests@mail.hotel.example");
        assert_eq!(g.reply_to.as_deref(), Some("desk@hotel.example"));
        assert!(g.authorized && !g.fallback_applied);

        for other in ["staff", "guests", "gues", "Guest", ""] {
            let o = resolve_for_type("sitea_example", other, "office@strata.hotel.example", Some(HOST), Some(senders), DEFAULT);
            assert_eq!(o.from_email, "office@strata.hotel.example", "type {other:?}");
            assert_eq!(o.reply_to, None, "type {other:?}");
            assert!(o.authorized && !o.fallback_applied, "the grant on the same line still counts");
        }
    }

    #[test]
    fn the_sites_own_from_does_not_matter_to_a_type_sender() {
        let senders = "sitea_example type:guest=guests@mail.hotel.example\n";
        for own in ["ceo@siteb.example", "", "not-an-address", "type:guest=guests@mail.hotel.example"] {
            let g = guest(senders, own);
            assert_eq!(g.from_email, "guests@mail.hotel.example", "site from {own:?}");
            assert!(g.authorized && !g.fallback_applied);
            assert_eq!(g.reply_to, None);
        }
    }

    #[test]
    fn a_type_sender_on_an_unprovisioned_domain_is_not_used_but_its_reply_address_is() {
        let senders = "sitea_example type:guest=guests@news.hotel.example reply:guest=desk@hotel.example\n";
        let g = guest(senders, "office@sitea.example");
        assert_eq!(g.from_email, "office@sitea.example");
        assert_eq!(g.reply_to.as_deref(), Some("desk@hotel.example"));
        assert!(g.authorized && !g.fallback_applied);

        let refused = resolve_for_type("sitea_example", "guest", "ceo@siteb.example", Some(HOST), Some(senders), None);
        assert!(!refused.authorized, "no type sender and no default: still fails closed");
        let parent = guest("sitea_example type:guest=guests@hotel.example\n", "office@sitea.example");
        assert_eq!(parent.from_email, "office@sitea.example", "a listed subdomain does not provision its parent");
        let default_domain = guest("sitea_example type:guest=guests@geodineum.example\n", "office@sitea.example");
        assert_eq!(default_domain.from_email, "guests@geodineum.example", "the default sender's domain is provisioned");
    }

    #[test]
    fn a_reply_address_works_without_a_type_sender() {
        let g = guest("sitea_example reply:guest=desk@hotel.example\n", "office@sitea.example");
        assert_eq!(g.from_email, "office@sitea.example");
        assert_eq!(g.reply_to.as_deref(), Some("desk@hotel.example"));
    }

    #[test]
    fn malformed_words_are_ignored_and_named() {
        let body = concat!(
            "sitea_example type:guest type:guest=guests type:guest=a@b type:guest=@mail.hotel.example type:guest=a@b@c.example ",
            "type:=a@mail.hotel.example type:gu/est=a@mail.hotel.example type:guest=g\u{e4}ste@mail.hotel.example ",
            "from:guest=a@mail.hotel.example reply:guest= type:guest=guests@mail.hotel.example type:guest=second@mail.hotel.example\n",
            "sitea_example type:guest=third@mail.hotel.example reply:staff=staff@hotel.example\n",
        );
        let t = type_addresses_from(body, "sitea_example", "guest");
        assert_eq!(t.from.as_deref(), Some("guests@mail.hotel.example"), "the first good one counts");
        assert_eq!(t.reply_to, None);
        assert_eq!(t.ignored.len(), 12, "{:?}", t.ignored);
        let long = format!("sitea_example type:{}=a@mail.hotel.example\n", "x".repeat(65));
        assert_eq!(type_addresses_from(&long, "sitea_example", &"x".repeat(65)).from, None);
        assert_eq!(type_addresses_from("\n \n#\nsitea_example\n", "sitea_example", "guest"), TypeAddresses::default());
    }

    #[test]
    fn another_sites_line_never_counts() {
        let body = "sitea_example_shop type:guest=shop@mail.hotel.example\nsitea type:guest=a@mail.hotel.example broken:\n#sitea_example type:guest=off@mail.hotel.example\nSITEA_EXAMPLE type:guest=b@mail.hotel.example\n";
        assert_eq!(type_addresses_from(body, "sitea_example", "guest"), TypeAddresses::default());
        assert_eq!(guest(body, "office@sitea.example").from_email, "office@sitea.example");
    }

    #[test]
    fn a_type_word_grants_the_site_nothing() {
        let senders = "sitea_example type:guest=guests@mail.hotel.example reply:guest=desk@strata.hotel.example\n";
        for from in ["guests@mail.hotel.example", "desk@strata.hotel.example"] {
            let s = resolve_for_type("sitea_example", "staff", from, Some(HOST), Some(senders), DEFAULT);
            assert!(s.fallback_applied, "{from} is for that type only");
        }
        assert!(site_sender_grants_from(senders, "sitea_example").is_empty());
    }

    #[test]
    fn a_missing_operator_file_allows_nothing() {
        assert_eq!(read_operator_file(Path::new("/nonexistent/site-senders")), None);
    }
}
