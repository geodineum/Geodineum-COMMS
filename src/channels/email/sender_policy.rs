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

use std::sync::atomic::{AtomicU64, Ordering};
use tracing::warn;

pub const AUTHORIZED_DOMAINS_FILE: &str = "/etc/geodineum/mail/authorized-domains";
/// Root-owned per-site sender grants: `<site_id> <domain_or_exact_email> [...]`.
pub const SITE_SENDERS_FILE: &str = "/etc/geodineum/mail/site-senders";
pub const DEFAULT_FROM_ENV: &str = "GEODINEUM_DEFAULT_FROM";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSender {
    pub from_email: String,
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

fn site_sender_grants_from(body: &str, service_id: &str) -> Vec<String> {
    body.lines()
        .map(|l| l.split('#').next().unwrap_or(""))
        .filter_map(|l| {
            let mut words = l.split_whitespace();
            (words.next() == Some(service_id)).then(|| {
                words
                    .map(|w| w.trim().trim_end_matches('.').to_ascii_lowercase())
                    .filter(|w| !w.is_empty())
                    .collect::<Vec<_>>()
            })
        })
        .flatten()
        .collect()
}

fn default_from() -> Option<String> {
    std::env::var(DEFAULT_FROM_ENV)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| domain_of(v).is_some())
}

/// One warning per 60 s window with a suppressed-count, so a form storm from
/// one misconfigured site cannot balloon the journal (the flood-control rule).
fn warn_rate_limited(text: String) {
    static LAST: AtomicU64 = AtomicU64::new(0);
    static SUPPRESSED: AtomicU64 = AtomicU64::new(0);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let last = LAST.load(Ordering::Relaxed);
    if now.saturating_sub(last) >= 60
        && LAST
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        let n = SUPPRESSED.swap(0, Ordering::Relaxed);
        if n > 0 {
            warn!("{} (+{} similar suppressed in the last 60s)", text, n);
        } else {
            warn!("{}", text);
        }
    } else {
        SUPPRESSED.fetch_add(1, Ordering::Relaxed);
    }
}

fn is_domain_or_subdomain(dom: &str, base: &str) -> bool {
    dom == base || dom.ends_with(&format!(".{}", base))
}

/// Pure policy evaluation (used by `resolve` and unit tests).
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
            fallback_applied: false,
            authorized: false,
        };
    };

    let host_domains = host_domains_body
        .map(host_authorized_domains_from)
        .unwrap_or_default();
    let default_trimmed = default.map(str::trim).filter(|v| domain_of(v).is_some());
    let default_dom = default_trimmed.and_then(domain_of);

    // 1. Host-level DKIM/SPF authorization for the domain.
    let domain_provisioned = host_domains.iter().any(|d| d == &dom)
        || default_dom.as_deref() == Some(dom.as_str());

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
            fallback_applied: false,
            authorized: true,
        };
    }

    match default_trimmed {
        Some(fallback) => {
            warn_rate_limited(format!(
                "Service: {} attempted sender '{}' (domain '{}') not authorized for this site — falling back to {}",
                service_id, trimmed, dom, fallback
            ));
            ResolvedSender {
                from_email: fallback.to_string(),
                fallback_applied: true,
                authorized: true,
            }
        }
        None => {
            warn_rate_limited(format!(
                "Service: {} attempted sender '{}' (domain '{}') not authorized for this site and no {} default is configured — refusing to send",
                service_id, trimmed, dom, DEFAULT_FROM_ENV
            ));
            ResolvedSender {
                from_email: trimmed.to_string(),
                fallback_applied: false,
                authorized: false,
            }
        }
    }
}

/// Resolve the sender this host should actually use for `configured_from`.
pub fn resolve(service_id: &str, configured_from: &str) -> ResolvedSender {
    let host_domains = std::fs::read_to_string(AUTHORIZED_DOMAINS_FILE).ok();
    let site_senders = std::fs::read_to_string(SITE_SENDERS_FILE).ok();
    let default = default_from();
    resolve_with_policy(
        service_id,
        configured_from,
        host_domains.as_deref(),
        site_senders.as_deref(),
        default.as_deref(),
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
        let r = resolve("x", "not-an-address");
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
}
