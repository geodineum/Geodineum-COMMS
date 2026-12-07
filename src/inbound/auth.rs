//! Cryptographic authentication for entries on the COMMS inbound stream.
//!
//! Any process with write access to ValKey (or a compromised tenant/peer) could
//! otherwise XADD a forged `operator_id` entry to `{site}:gnode:comms:inbound:{env}`
//! and trigger workflow dispatch in COMMS or root-privileged watch actions in
//! `watch-decisions.py`.
//!
//! `TelegramReceiver` computes an HMAC-SHA256 over the length-prefixed canonical
//! fields of every genuine Telegram message/callback using a domain-separated key
//! derived either from `COMMS_INBOUND_HMAC_KEY` or from COMMS's 0600 signing seed
//! (`/var/lib/geodineum-comms/receipt_signing.key`). Consumers verify the MAC in
//! constant time before trusting `operator_id`, `text`, or `is_callback`.

use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::Path;

pub const INBOUND_MAC_VERSION: &str = "1";
const KEY_DOMAIN_PREFIX: &[u8] = b"geodineum-comms-inbound-v1\n";

/// Derive the 32-byte inbound HMAC key from raw key material (either a 32-byte
/// Ed25519 signing seed or UTF-8 bytes of `COMMS_INBOUND_HMAC_KEY`).
pub fn derive_key(secret_material: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(KEY_DOMAIN_PREFIX);
    h.update(secret_material);
    let out = h.finalize();
    let mut key = [0u8; 32];
    key.copy_from_slice(&out);
    key
}

/// Resolve the inbound HMAC key from `COMMS_INBOUND_HMAC_KEY` (if set and non-empty),
/// falling back to a `NodeSigner`'s private seed, or a key file on disk.
pub fn resolve_key(
    signer: Option<&crate::receipt::NodeSigner>,
    fallback_key_path: Option<&Path>,
) -> Option<[u8; 32]> {
    if let Ok(env_key) = std::env::var("COMMS_INBOUND_HMAC_KEY") {
        let trimmed = env_key.trim();
        if !trimmed.is_empty() {
            return Some(derive_key(trimmed.as_bytes()));
        }
    }
    if let Some(s) = signer {
        return Some(s.derive_inbound_mac_key());
    }
    if let Some(path) = fallback_key_path {
        if let Ok(signer) = crate::receipt::load_or_generate_signer(path) {
            return Some(signer.derive_inbound_mac_key());
        }
    }
    None
}

/// Length-prefixed canonical encoding of all security-relevant inbound stream
/// fields. Must stay byte-identical to `Geodineum/scripts/watch-decisions.py`.
#[allow(clippy::too_many_arguments)]
pub fn canonical_bytes(
    stream_key: &str,
    entry_type: &str,
    chat_id: &str,
    operator_id: &str,
    operator_name: &str,
    text: &str,
    reply_to_msg_id: &str,
    channel_source: &str,
    ts: &str,
    chat_type: &str,
    is_callback: &str,
    callback_query_id: &str,
    callback_message_id: &str,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(256 + text.len());
    out.extend_from_slice(b"v=1\n");
    let pairs = [
        ("stream", stream_key),
        ("type", entry_type),
        ("chat_id", chat_id),
        ("operator_id", operator_id),
        ("operator_name", operator_name),
        ("text", text),
        ("reply_to_msg_id", reply_to_msg_id),
        ("channel_source", channel_source),
        ("ts", ts),
        ("chat_type", chat_type),
        ("is_callback", is_callback),
        ("callback_query_id", callback_query_id),
        ("callback_message_id", callback_message_id),
    ];
    for (k, v) in pairs {
        out.extend_from_slice(k.as_bytes());
        out.push(b'=');
        out.extend_from_slice(v.len().to_string().as_bytes());
        out.push(b':');
        out.extend_from_slice(v.as_bytes());
        out.push(b'\n');
    }
    out
}

/// Compute RFC 2104 HMAC-SHA256 as lowercase hex.
pub fn hmac_sha256_hex(key: &[u8; 32], message: &[u8]) -> String {
    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5cu8; 64];
    for i in 0..32 {
        ipad[i] ^= key[i];
        opad[i] ^= key[i];
    }

    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(message);
    let inner_digest = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_digest);
    let tag = outer.finalize();

    let mut hex = String::with_capacity(64);
    for b in tag {
        hex.push_str(&format!("{:02x}", b));
    }
    hex
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Sign the fields of an inbound stream entry.
#[allow(clippy::too_many_arguments)]
pub fn sign_entry(
    key: &[u8; 32],
    stream_key: &str,
    entry_type: &str,
    chat_id: &str,
    operator_id: &str,
    operator_name: &str,
    text: &str,
    reply_to_msg_id: &str,
    channel_source: &str,
    ts: &str,
    chat_type: &str,
    is_callback: &str,
    callback_query_id: &str,
    callback_message_id: &str,
) -> String {
    let payload = canonical_bytes(
        stream_key,
        entry_type,
        chat_id,
        operator_id,
        operator_name,
        text,
        reply_to_msg_id,
        channel_source,
        ts,
        chat_type,
        is_callback,
        callback_query_id,
        callback_message_id,
    );
    hmac_sha256_hex(key, &payload)
}

/// Verify an inbound stream entry's HMAC in constant time.
pub fn verify_entry_fields(
    key: &[u8; 32],
    stream_key: &str,
    fields: &HashMap<String, String>,
) -> bool {
    let version = fields.get("inbound_mac_v").map(String::as_str).unwrap_or("");
    if version != INBOUND_MAC_VERSION {
        return false;
    }
    let provided = match fields.get("inbound_mac") {
        Some(m) if m.len() == 64 => m.as_bytes(),
        _ => return false,
    };
    let get = |k: &str| fields.get(k).map(String::as_str).unwrap_or("");
    let expected = sign_entry(
        key,
        stream_key,
        get("type"),
        get("chat_id"),
        get("operator_id"),
        get("operator_name"),
        get("text"),
        get("reply_to_msg_id"),
        get("channel_source"),
        get("ts"),
        get("chat_type"),
        get("is_callback"),
        get("callback_query_id"),
        get("callback_message_id"),
    );
    ct_eq(expected.as_bytes(), provided)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_tamper_detection() {
        let key = derive_key(b"test-inbound-secret");
        let stream = "{geodineum}:gnode:comms:inbound:production";
        let mac = sign_entry(
            &key,
            stream,
            "telegram",
            "999",
            "111",
            "Founder",
            "wd:a:0123456789abcdef0123456789abcdef",
            "",
            "telegram",
            "2026-12-07T12:00:00Z",
            "private",
            "true",
            "q1",
            "77",
        );

        let mut fields = HashMap::new();
        fields.insert("type".into(), "telegram".into());
        fields.insert("chat_id".into(), "999".into());
        fields.insert("operator_id".into(), "111".into());
        fields.insert("operator_name".into(), "Founder".into());
        fields.insert("text".into(), "wd:a:0123456789abcdef0123456789abcdef".into());
        fields.insert("reply_to_msg_id".into(), "".into());
        fields.insert("channel_source".into(), "telegram".into());
        fields.insert("ts".into(), "2026-12-07T12:00:00Z".into());
        fields.insert("chat_type".into(), "private".into());
        fields.insert("is_callback".into(), "true".into());
        fields.insert("callback_query_id".into(), "q1".into());
        fields.insert("callback_message_id".into(), "77".into());
        fields.insert("inbound_mac_v".into(), "1".into());
        fields.insert("inbound_mac".into(), mac);

        assert!(verify_entry_fields(&key, stream, &fields));

        // Forged operator_id fails
        let mut forged_op = fields.clone();
        forged_op.insert("operator_id".into(), "222".into());
        assert!(!verify_entry_fields(&key, stream, &forged_op));

        // Cross-stream replay fails
        assert!(!verify_entry_fields(&key, "{other}:gnode:comms:inbound:production", &fields));

        // Missing MAC fails
        let mut unsigned = fields.clone();
        unsigned.remove("inbound_mac");
        assert!(!verify_entry_fields(&key, stream, &unsigned));

        // Wrong key fails
        let other_key = derive_key(b"wrong-secret");
        assert!(!verify_entry_fields(&other_key, stream, &fields));
    }
}
