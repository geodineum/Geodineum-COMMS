//! Signed delivery receipts — COMMS as a receipt PRODUCER.
//!
//! COMMS is the first external producer on the receipt stream. Until now a
//! message's terminal outcome lived only in `writeback_status`: a per-message
//! hash the dashboard overlays, keyed by stream entry id. That hash is a
//! projection — mutable, unsigned, 30-day TTL, and readable only by whoever
//! already knows the key. A receipt is the durable, tamper-evident record of
//! the same outcome, and it is what observers (gFlow, gDash) consume.
//!
//! CRYPTOGRAPHY — STRICT HYBRID POST-QUANTUM (`hybrid-ed25519-mldsa65`)
//! Bit-exact compatible with `gNode/daemon/src/pq_crypto.rs` and
//! `gNode/daemon/src/integration/receipt.rs`:
//!   - Private seed file (`0600`): `hybrid-ed25519-mldsa65:<128 lowercase hex>`
//!     (64 B = `ed25519_seed[32] || mldsa65_seed[32]`).
//!   - Public key: `ed25519_pk[32] || mldsa65_pk[1952]` (1,984 B, 3,968 hex).
//!   - `signer_id`: `hex(SHA256(hybrid_pk)[..8])` (16 lowercase hex chars).
//!   - Registry value in `{topology_ns}:gnode:receipt_pubkeys`:
//!     `hybrid-ed25519-mldsa65:<3968-hex>`.
//!   - Signature: `ed25519_sig[64] || mldsa65_sig[3309]` (3,373 B, 6,746 hex),
//!     deterministic signing via ML-DSA-65 empty context `b""`.
//!   - Verification requires BOTH Ed25519 (`verify_strict`) AND ML-DSA-65
//!     (`verify_with_context(&canonical, b"", &sig)`), and REJECTS standalone
//!     `ed25519` receipts.
//!   - Legacy `ed25519:<64-hex>` keyfiles on disk are automatically upgraded
//!     atomically (`0600`) on load by deriving
//!     `pq_seed = SHA3-256(b"gnode-pq-seed-v1|gnode-receipt-mldsa65|" || ed_seed)`
//!     while preserving `ed_seed` in `[..32]` so `derive_inbound_mac_key()` stays
//!     100% byte-for-byte backward-compatible.
//!
//! COMMS signs with its OWN key and its own fingerprint. It runs as
//! `geodineum-comms` and cannot read the daemon's key (0600 gnode:gnode), and
//! it should not: `signer` identifies the producer, so a receipt written by
//! COMMS must be attributable to COMMS.

use ed25519_dalek::{
    Signature as EdSignature, Signer as EdSigner, SigningKey as EdSigningKey,
    VerifyingKey as EdVerifyingKey,
};
use ml_dsa::{
    EncodedSignature as MlDsaEncodedSig, EncodedVerifyingKey as MlDsaEncodedVk,
    Keypair as MlDsaKeypair, MlDsa65, Signature as MlDsaSig, SigningKey as MlDsaSigningKey,
    VerifyingKey as MlDsaVerifyingKey,
};
use rand::RngCore;
use sha2::{Digest, Sha256};
use sha3::Sha3_256;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// Receipt schema version. Must match the daemon's `RECEIPT_SCHEMA_VERSION`.
pub const RECEIPT_SCHEMA_VERSION: u32 = 1;

/// 30 days, matching the daemon's retention and COMMS's own status TTL.
pub const RECEIPT_RETENTION_MS: u64 = 30 * 24 * 60 * 60 * 1000;

/// Strict Hybrid Post-Quantum signature algorithm identifier.
pub const ALG_HYBRID_ED25519_MLDSA65: &str = "hybrid-ed25519-mldsa65";

pub const ED25519_SEED_LEN: usize = 32;
pub const ED25519_PK_LEN: usize = 32;
pub const ED25519_SIG_LEN: usize = 64;

pub const MLDSA65_SEED_LEN: usize = 32;
pub const MLDSA65_PK_LEN: usize = 1952;
pub const MLDSA65_SIG_LEN: usize = 3309;

pub const HYBRID_SEED_LEN: usize = ED25519_SEED_LEN + MLDSA65_SEED_LEN; // 64
pub const HYBRID_PK_LEN: usize = ED25519_PK_LEN + MLDSA65_PK_LEN; // 1984
pub const HYBRID_SIG_LEN: usize = ED25519_SIG_LEN + MLDSA65_SIG_LEN; // 3373

/// Domain used when upgrading a legacy 32-byte `ed25519` seed to a 64-byte
/// Hybrid seed. Matches `gNode/daemon/src/pq_crypto.rs::hybrid_seed_from_ed25519`.
const LEGACY_UPGRADE_DOMAIN: &[u8] = b"gnode-receipt-mldsa65";

/// Deterministically derive a domain-separated 32-byte ML-DSA-65 seed from a
/// 32-byte Ed25519 seed (`gNode/daemon/src/pq_crypto.rs::derive_mldsa65_seed`).
pub fn derive_mldsa65_seed(master_seed: &[u8; ED25519_SEED_LEN], domain: &[u8]) -> [u8; MLDSA65_SEED_LEN] {
    let mut h = Sha3_256::new();
    h.update(b"gnode-pq-seed-v1|");
    h.update(domain);
    h.update(b"|");
    h.update(master_seed);
    let out = h.finalize();
    let mut seed = [0u8; MLDSA65_SEED_LEN];
    seed.copy_from_slice(&out);
    seed
}

/// Upgrade a legacy 32-byte Ed25519 seed into a 64-byte Hybrid seed
/// (`ed_seed[32] || pq_seed[32]`) while keeping `ed_seed` unchanged in `[..32]`.
pub fn hybrid_seed_from_ed25519(ed_seed: &[u8; ED25519_SEED_LEN]) -> [u8; HYBRID_SEED_LEN] {
    let pq_seed = derive_mldsa65_seed(ed_seed, LEGACY_UPGRADE_DOMAIN);
    let mut combined = [0u8; HYBRID_SEED_LEN];
    combined[..ED25519_SEED_LEN].copy_from_slice(ed_seed);
    combined[ED25519_SEED_LEN..].copy_from_slice(&pq_seed);
    combined
}

/// Derive the 1,984-byte Hybrid public key (`ed25519_pk[32] || mldsa65_pk[1952]`)
/// from a 64-byte Hybrid seed.
pub fn hybrid_public_from_seed(seed: &[u8; HYBRID_SEED_LEN]) -> Vec<u8> {
    let ed_seed: [u8; ED25519_SEED_LEN] = seed[..ED25519_SEED_LEN]
        .try_into()
        .expect("ed25519 seed is 32 bytes");
    let pq_seed: [u8; MLDSA65_SEED_LEN] = seed[ED25519_SEED_LEN..]
        .try_into()
        .expect("mldsa65 seed is 32 bytes");
    let ed_pk = EdSigningKey::from_bytes(&ed_seed).verifying_key().to_bytes();
    let pq_pk = MlDsaSigningKey::<MlDsa65>::from_seed(&pq_seed.into())
        .verifying_key()
        .encode();
    let mut out = Vec::with_capacity(HYBRID_PK_LEN);
    out.extend_from_slice(&ed_pk);
    out.extend_from_slice(pq_pk.as_slice());
    out
}

/// Deterministically sign `msg` with BOTH Ed25519 and ML-DSA-65 (empty context
/// `b""`), returning `ed25519_sig[64] || mldsa65_sig[3309]` (3,373 bytes).
pub fn hybrid_sign(seed: &[u8; HYBRID_SEED_LEN], msg: &[u8]) -> Result<Vec<u8>, String> {
    let ed_seed: [u8; ED25519_SEED_LEN] = seed[..ED25519_SEED_LEN]
        .try_into()
        .expect("ed25519 seed is 32 bytes");
    let pq_seed: [u8; MLDSA65_SEED_LEN] = seed[ED25519_SEED_LEN..]
        .try_into()
        .expect("mldsa65 seed is 32 bytes");
    let ed_sig = EdSigningKey::from_bytes(&ed_seed).sign(msg).to_bytes();
    let mldsa_sk = MlDsaSigningKey::<MlDsa65>::from_seed(&pq_seed.into());
    let pq_sig = mldsa_sk
        .expanded_key()
        .sign_deterministic(msg, b"")
        .map_err(|e| format!("ml-dsa-65 sign failed: {}", e))?;
    let mut out = Vec::with_capacity(HYBRID_SIG_LEN);
    out.extend_from_slice(&ed_sig);
    out.extend_from_slice(pq_sig.encode().as_slice());
    Ok(out)
}

/// Verify BOTH Ed25519 (`verify_strict`) AND ML-DSA-65 (`verify_with_context`
/// with empty context `b""`). Fails closed on any length/encoding mismatch or
/// if EITHER component fails verification.
pub fn hybrid_verify(public_bytes: &[u8], msg: &[u8], sig_bytes: &[u8]) -> bool {
    if public_bytes.len() != HYBRID_PK_LEN || sig_bytes.len() != HYBRID_SIG_LEN {
        return false;
    }
    let ed_pk_arr: [u8; ED25519_PK_LEN] = match public_bytes[..ED25519_PK_LEN].try_into() {
        Ok(v) => v,
        Err(_) => return false,
    };
    let ed_vk = match EdVerifyingKey::from_bytes(&ed_pk_arr) {
        Ok(v) => v,
        Err(_) => return false,
    };
    let ed_sig_arr: [u8; ED25519_SIG_LEN] = match sig_bytes[..ED25519_SIG_LEN].try_into() {
        Ok(v) => v,
        Err(_) => return false,
    };
    if ed_vk
        .verify_strict(msg, &EdSignature::from_bytes(&ed_sig_arr))
        .is_err()
    {
        return false;
    }
    let enc_vk: MlDsaEncodedVk<MlDsa65> = match public_bytes[ED25519_PK_LEN..].try_into() {
        Ok(v) => v,
        Err(_) => return false,
    };
    let vk = MlDsaVerifyingKey::<MlDsa65>::decode(&enc_vk);
    let enc_sig: MlDsaEncodedSig<MlDsa65> = match sig_bytes[ED25519_SIG_LEN..].try_into() {
        Ok(s) => s,
        Err(_) => return false,
    };
    let Some(pq_sig) = MlDsaSig::<MlDsa65>::decode(&enc_sig) else {
        return false;
    };
    vk.verify_with_context(msg, b"", &pq_sig)
}

/// A delivery receipt. Field names and order are wire contract — see
/// `canonical_bytes`.
#[derive(Debug, Clone)]
pub struct Receipt {
    pub correlation_id: String,
    pub command: String,
    pub status: String,
    pub error: Option<String>,
    pub site: String,
    pub node: String,
    pub ts_ms: u64,
    pub body_ref: String,
    pub body_hash: String,
    pub parent_id: Option<String>,
    pub flow_id: Option<String>,
    pub v: u32,
    pub alg: String,
    pub sig: String,
    pub signer: String,
}

impl Receipt {
    /// A receipt for one message-delivery outcome.
    #[allow(clippy::too_many_arguments)]
    pub fn for_delivery(
        correlation_id: impl Into<String>,
        command: impl Into<String>,
        status: impl Into<String>,
        error: Option<String>,
        site: impl Into<String>,
        node: impl Into<String>,
        ts_ms: u64,
        body_ref: impl Into<String>,
        body: &str,
    ) -> Self {
        Receipt {
            correlation_id: correlation_id.into(),
            command: command.into(),
            status: status.into(),
            error,
            site: site.into(),
            node: node.into(),
            ts_ms,
            body_ref: body_ref.into(),
            body_hash: body_hash(body),
            parent_id: None,
            flow_id: None,
            v: RECEIPT_SCHEMA_VERSION,
            alg: String::new(),
            sig: String::new(),
            signer: String::new(),
        }
    }

    /// The exact bytes a signature covers.
    ///
    /// Field ORDER is part of the signature, and an absent optional renders as
    /// the EMPTY STRING rather than an omitted line — a verifier that skips the
    /// line computes different bytes and rejects precisely the healthy
    /// receipts, the ones with no error and no lineage. Byte-identical to the
    /// daemon's `canonical_bytes`.
    pub fn canonical_bytes(&self) -> Vec<u8> {
        let mut s = String::new();
        s.push_str(&format!("v={}\n", self.v));
        s.push_str(&format!("alg={}\n", self.alg));
        s.push_str(&format!("cid={}\n", self.correlation_id));
        s.push_str(&format!("cmd={}\n", self.command));
        s.push_str(&format!("st={}\n", self.status));
        s.push_str(&format!("e={}\n", self.error.as_deref().unwrap_or("")));
        s.push_str(&format!("ss={}\n", self.site));
        s.push_str(&format!("sn={}\n", self.node));
        s.push_str(&format!("ts={}\n", self.ts_ms));
        s.push_str(&format!("bref={}\n", self.body_ref));
        s.push_str(&format!("bh={}\n", self.body_hash));
        s.push_str(&format!("pid={}\n", self.parent_id.as_deref().unwrap_or("")));
        s.push_str(&format!("fid={}\n", self.flow_id.as_deref().unwrap_or("")));
        s.into_bytes()
    }

    /// Sign in place using `hybrid-ed25519-mldsa65`. `alg` is set BEFORE the
    /// canonical bytes are taken so the algorithm is covered by the signature
    /// and cannot be silently downgraded.
    pub fn sign(&mut self, signer: &NodeSigner) -> Result<(), String> {
        self.alg = signer.alg_id().to_string();
        let sig_bytes = signer.sign(&self.canonical_bytes())?;
        self.sig = hex(&sig_bytes);
        self.signer = signer.signer_id();
        Ok(())
    }

    /// Verify this receipt against a producer's 1,984-byte Hybrid PQ public
    /// key. Strictly requires `alg == "hybrid-ed25519-mldsa65"` and checks BOTH
    /// Ed25519 (`verify_strict`) and ML-DSA-65 (`verify_with_context`).
    /// Standalone `ed25519` receipts and any unknown/empty `alg` are rejected.
    pub fn verify(&self, pubkey: &[u8]) -> bool {
        if self.alg != ALG_HYBRID_ED25519_MLDSA65 || self.sig.is_empty() {
            return false;
        }
        let Some(sig_bytes) = unhex(&self.sig) else {
            return false;
        };
        hybrid_verify(pubkey, &self.canonical_bytes(), &sig_bytes)
    }

    /// Wire fields for XADD. Short names, matching the daemon's `to_fields`;
    /// empty optionals are omitted from the wire but still signed as empty.
    pub fn to_fields(&self) -> Vec<(String, String)> {
        let mut f = vec![
            ("v".to_string(), self.v.to_string()),
            ("cid".to_string(), self.correlation_id.clone()),
            ("cmd".to_string(), self.command.clone()),
            ("st".to_string(), self.status.clone()),
            ("ss".to_string(), self.site.clone()),
            ("sn".to_string(), self.node.clone()),
            ("ts".to_string(), self.ts_ms.to_string()),
            ("bref".to_string(), self.body_ref.clone()),
            ("bh".to_string(), self.body_hash.clone()),
        ];
        if let Some(e) = &self.error {
            f.push(("e".to_string(), e.clone()));
        }
        if let Some(p) = &self.parent_id {
            f.push(("pid".to_string(), p.clone()));
        }
        if let Some(fl) = &self.flow_id {
            f.push(("fid".to_string(), fl.clone()));
        }
        if !self.alg.is_empty() {
            f.push(("alg".to_string(), self.alg.clone()));
        }
        if !self.sig.is_empty() {
            f.push(("sig".to_string(), self.sig.clone()));
        }
        if !self.signer.is_empty() {
            f.push(("signer".to_string(), self.signer.clone()));
        }
        f
    }
}

/// This producer's Hybrid Post-Quantum signing identity (`hybrid-ed25519-mldsa65`).
/// The 64-byte private seed (`ed25519_seed[32] || mldsa65_seed[32]`) never
/// leaves the host.
pub struct NodeSigner {
    private_bytes: [u8; HYBRID_SEED_LEN],
    public_bytes: Vec<u8>,
}

impl NodeSigner {
    /// Construct a Hybrid PQ signer from a 64-byte seed (`ed_seed[32] || pq_seed[32]`).
    pub fn from_hybrid_seed(seed: [u8; HYBRID_SEED_LEN]) -> Self {
        let public_bytes = hybrid_public_from_seed(&seed);
        Self {
            private_bytes: seed,
            public_bytes,
        }
    }

    pub fn alg_id(&self) -> &'static str {
        ALG_HYBRID_ED25519_MLDSA65
    }

    pub fn public_bytes(&self) -> &[u8] {
        &self.public_bytes
    }

    pub fn sign(&self, msg: &[u8]) -> Result<Vec<u8>, String> {
        hybrid_sign(&self.private_bytes, msg)
    }

    /// Short fingerprint: first 8 bytes of sha256(hybrid public key), hex (16
    /// lowercase chars). Verifiers resolve this to the published key, so it
    /// must be derived identically everywhere.
    pub fn signer_id(&self) -> String {
        let mut h = Sha256::new();
        h.update(&self.public_bytes);
        hex(&h.finalize()[..8])
    }

    /// Derive the domain-separated 32-byte HMAC key used to authenticate
    /// inbound Telegram stream entries written by COMMS. Uses the leading
    /// 32-byte `ed25519_seed` slice so upgrades from legacy `ed25519:` keyfiles
    /// keep the inbound HMAC key 100% byte-for-byte identical.
    pub fn derive_inbound_mac_key(&self) -> [u8; 32] {
        crate::inbound::auth::derive_key(&self.private_bytes[..ED25519_SEED_LEN])
    }
}

/// Atomically persist a 64-byte Hybrid seed as `hybrid-ed25519-mldsa65:<128-hex>\n`
/// with strict `0600` permissions (write temp file with 0600, fsync, rename).
fn write_keyfile_atomic(path: &Path, seed: &[u8; HYBRID_SEED_LEN]) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }

    let mut nonce = [0u8; 8];
    rand::rngs::OsRng.fill_bytes(&mut nonce);
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("receipt_signing.key");
    let tmp_path = path.with_file_name(format!(".{}.{}.tmp", file_name, hex(&nonce)));
    let payload = format!("{}:{}\n", ALG_HYBRID_ED25519_MLDSA65, hex(seed));

    let write_res = (|| -> io::Result<()> {
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts.open(&tmp_path)?;
        f.write_all(payload.as_bytes())?;
        f.sync_all()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600))?;
        }
        std::fs::rename(&tmp_path, path)?;
        Ok(())
    })();

    if write_res.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    write_res
}

/// Load this producer's Hybrid PQ signing key, upgrading legacy `ed25519:`
/// keyfiles atomically or generating a fresh 64-byte seed on first use.
///
/// File format: one line `hybrid-ed25519-mldsa65:<128 lowercase hex>` (`0600`).
/// If an existing keyfile uses legacy `ed25519:<64-hex>`, the ML-DSA-65 half is
/// deterministically derived via
/// `SHA3-256(b"gnode-pq-seed-v1|gnode-receipt-mldsa65|" || ed_seed)`, the file
/// is atomically rewritten `0600` in the hybrid format, and `ed_seed` remains
/// in `[..32]` so `derive_inbound_mac_key()` is unchanged.
pub fn load_or_generate_signer(path: &Path) -> io::Result<NodeSigner> {
    match std::fs::read_to_string(path) {
        Ok(contents) => {
            if let Some((alg, priv_hex)) = contents.trim().split_once(':') {
                if alg == ALG_HYBRID_ED25519_MLDSA65 {
                    if let Some(private_bytes) = unhex(priv_hex) {
                        if let Ok(seed) = <[u8; HYBRID_SEED_LEN]>::try_from(private_bytes.as_slice()) {
                            return Ok(NodeSigner::from_hybrid_seed(seed));
                        }
                    }
                } else if alg == "ed25519" {
                    if let Some(ed_bytes) = unhex(priv_hex) {
                        if let Ok(ed_seed) = <[u8; ED25519_SEED_LEN]>::try_from(ed_bytes.as_slice()) {
                            let combined = hybrid_seed_from_ed25519(&ed_seed);
                            write_keyfile_atomic(path, &combined)?;
                            return Ok(NodeSigner::from_hybrid_seed(combined));
                        }
                    }
                }
            }
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "unreadable or unsupported signing key at {} (expected {} or legacy ed25519)",
                    path.display(),
                    ALG_HYBRID_ED25519_MLDSA65
                ),
            ))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let mut seed = [0u8; HYBRID_SEED_LEN];
            rand::rngs::OsRng.fill_bytes(&mut seed);
            write_keyfile_atomic(path, &seed)?;
            Ok(NodeSigner::from_hybrid_seed(seed))
        }
        Err(e) => Err(e),
    }
}

/// Where this producer's signing key lives.
///
/// Overridable via `COMMS_RECEIPT_KEY_FILE` (for isolated tests/proofs).
/// Defaults to `/var/lib/geodineum-comms/receipt_signing.key` — service STATE
/// owned by `geodineum-comms` inside `ReadWritePaths`, NOT `/etc/geodineum`.
pub fn default_signer_path() -> PathBuf {
    if let Ok(p) = std::env::var("COMMS_RECEIPT_KEY_FILE") {
        let trimmed = p.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    PathBuf::from("/var/lib/geodineum-comms/receipt_signing.key")
}

/// Registry of verifier keys: field = signer fingerprint, value = `alg:pubkey_hex`.
pub fn pubkey_registry_key(topology_ns: &str) -> String {
    format!("{{{}}}:gnode:receipt_pubkeys", topology_ns)
}

/// `{site}:gnode:receipts:{env}` — same shape the daemon writes, so observers
/// need no special case for COMMS.
pub fn receipt_stream_key(site: &str, environment: &str) -> String {
    format!("{{{}}}:gnode:receipts:{}", site, environment)
}

pub fn body_hash(body: &str) -> String {
    let mut h = Sha256::new();
    h.update(body.as_bytes());
    hex(&h.finalize())
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{:02x}", b)).collect()
}

pub fn unhex(s: &str) -> Option<Vec<u8>> {
    let s = s.trim();
    if s.len() % 2 != 0 {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Canonical wire format & deterministic Hybrid PQ signature match the
    /// shared cross-language golden vectors byte-for-byte, and standalone
    /// `ed25519` receipts from the retired vector are strictly REJECTED.
    #[test]
    fn canonical_wire_format_and_rejects_standalone_ed25519() {
        let raw = include_str!("../tests/receipt-vectors.json");
        let v: serde_json::Value = serde_json::from_str(raw).expect("valid receipt-vectors.json");

        // 1. Golden Hybrid PQ (Ed25519 + NIST FIPS 204 ML-DSA-65) vector — bit-exact
        let hyb = &v["hybrid_ed25519_mldsa65"];
        let hyb_seed_hex = hyb["signer_key"]["seed_hex"].as_str().unwrap();
        let hyb_pub_hex = hyb["signer_key"]["public_hex"].as_str().unwrap();
        let hyb_sid = hyb["signer_key"]["signer_id"].as_str().unwrap();
        let hyb_canon = hyb["canonical_bytes_utf8"].as_str().unwrap();
        let hyb_sig = hyb["signature_hex"].as_str().unwrap();

        let seed_bytes: [u8; HYBRID_SEED_LEN] = unhex(hyb_seed_hex).unwrap().try_into().unwrap();
        let signer = NodeSigner::from_hybrid_seed(seed_bytes);
        assert_eq!(signer.alg_id(), ALG_HYBRID_ED25519_MLDSA65);
        assert_eq!(hex(signer.public_bytes()), hyb_pub_hex, "hybrid pubkey drifted from golden vector");
        assert_eq!(signer.signer_id(), hyb_sid, "hybrid signer_id drifted from golden vector");

        let mut r = Receipt::for_delivery(
            "req-1", "cmd", "ok", None, "site", "node", 42, "ref", "body",
        );
        r.sign(&signer).expect("hybrid sign");
        assert_eq!(
            String::from_utf8(r.canonical_bytes()).unwrap(),
            hyb_canon,
            "hybrid canonical bytes drifted from golden vector"
        );
        assert_eq!(r.sig, hyb_sig, "hybrid signature drifted from golden vector");
        assert!(r.verify(signer.public_bytes()), "golden hybrid vector must verify");

        // 2. Retired standalone ed25519 vector MUST be rejected fail-closed
        let leg = &v["rejected_standalone_ed25519"];
        let leg_seed_hex = leg["signer_key"]["seed_hex"].as_str().unwrap();
        let leg_pub_hex = leg["signer_key"]["public_hex"].as_str().unwrap();
        let leg_canon = leg["canonical_bytes_utf8"].as_str().unwrap();
        let leg_sig = leg["signature_hex"].as_str().unwrap();

        let mut legacy = Receipt::for_delivery(
            "req-1", "cmd", "ok", None, "site", "node", 42, "ref", "body",
        );
        legacy.alg = "ed25519".to_string();
        legacy.sig = leg_sig.to_string();
        legacy.signer = leg["signer_key"]["signer_id"].as_str().unwrap().to_string();
        assert_eq!(String::from_utf8(legacy.canonical_bytes()).unwrap(), leg_canon);

        let legacy_pk = unhex(leg_pub_hex).unwrap();
        assert!(!legacy.verify(&legacy_pk), "standalone ed25519 receipt must be rejected");
        let ed_seed: [u8; 32] = unhex(leg_seed_hex).unwrap().try_into().unwrap();
        let upgraded_signer = NodeSigner::from_hybrid_seed(hybrid_seed_from_ed25519(&ed_seed));
        assert!(!legacy.verify(upgraded_signer.public_bytes()), "standalone ed25519 receipt must be rejected against hybrid pubkey");
        assert_eq!(hex(&upgraded_signer.public_bytes()[..32]), leg_pub_hex);
    }

    #[test]
    fn hybrid_pq_deterministic_sign_and_verify() {
        let ed_seed = [0x07u8; 32];
        let seed = hybrid_seed_from_ed25519(&ed_seed);
        let signer = NodeSigner::from_hybrid_seed(seed);

        assert_eq!(signer.alg_id(), ALG_HYBRID_ED25519_MLDSA65);
        assert_eq!(signer.public_bytes().len(), HYBRID_PK_LEN);
        assert_eq!(hex(signer.public_bytes()).len(), HYBRID_PK_LEN * 2); // 3,968 hex
        assert_eq!(signer.signer_id().len(), 16);

        let mut r1 = Receipt::for_delivery(
            "req-1", "comms.deliver", "sent", None, "site", "comms", 42, "ref", "sent",
        );
        r1.sign(&signer).unwrap();
        assert_eq!(r1.alg, ALG_HYBRID_ED25519_MLDSA65);
        assert_eq!(r1.sig.len(), HYBRID_SIG_LEN * 2); // 6,746 hex
        assert_eq!(r1.signer, signer.signer_id());
        assert!(r1.verify(signer.public_bytes()));

        // Deterministic: signing identical receipt yields identical signature bytes
        let mut r2 = Receipt::for_delivery(
            "req-1", "comms.deliver", "sent", None, "site", "comms", 42, "ref", "sent",
        );
        r2.sign(&signer).unwrap();
        assert_eq!(r1.sig, r2.sig, "hybrid signing must be deterministic");

        // Payload tampering fails closed
        let mut tampered_body = r1.clone();
        tampered_body.status = "failed".to_string();
        assert!(!tampered_body.verify(signer.public_bytes()));

        // Wrong public key fails closed
        let other = NodeSigner::from_hybrid_seed(hybrid_seed_from_ed25519(&[0x08u8; 32]));
        assert!(!r1.verify(other.public_bytes()));
    }

    #[test]
    fn hybrid_pq_tamper_on_ed25519_half_fails_closed() {
        let signer = NodeSigner::from_hybrid_seed(hybrid_seed_from_ed25519(&[0x11u8; 32]));
        let mut r = Receipt::for_delivery(
            "req-ed", "comms.deliver", "sent", None, "site", "comms", 100, "ref", "sent",
        );
        r.sign(&signer).unwrap();
        assert!(r.verify(signer.public_bytes()));

        let mut sig_bytes = unhex(&r.sig).unwrap();
        sig_bytes[10] ^= 0x80; // flip bit inside Ed25519 half [0..64]
        r.sig = hex(&sig_bytes);
        assert!(
            !r.verify(signer.public_bytes()),
            "tamper in Ed25519 half must fail verification"
        );
    }

    #[test]
    fn hybrid_pq_tamper_on_mldsa65_half_fails_closed() {
        let signer = NodeSigner::from_hybrid_seed(hybrid_seed_from_ed25519(&[0x22u8; 32]));
        let mut r = Receipt::for_delivery(
            "req-pq", "comms.deliver", "sent", None, "site", "comms", 101, "ref", "sent",
        );
        r.sign(&signer).unwrap();
        assert!(r.verify(signer.public_bytes()));

        let mut sig_bytes = unhex(&r.sig).unwrap();
        sig_bytes[ED25519_SIG_LEN + 42] ^= 0x01; // flip bit inside ML-DSA-65 half [64..3373]
        r.sig = hex(&sig_bytes);
        assert!(
            !r.verify(signer.public_bytes()),
            "tamper in ML-DSA-65 half must fail verification"
        );
    }

    #[test]
    fn legacy_ed25519_keyfile_auto_upgrades_and_preserves_inbound_mac_key() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("receipt_signing.key");
        let ed_seed = [0x5au8; 32];
        let expected_mac_key = crate::inbound::auth::derive_key(&ed_seed);

        // Write a legacy `ed25519:<64-hex>` keyfile
        std::fs::write(&path, format!("ed25519:{}\n", hex(&ed_seed))).unwrap();

        // Loading auto-upgrades atomically on disk
        let signer = load_or_generate_signer(&path).unwrap();
        assert_eq!(signer.alg_id(), ALG_HYBRID_ED25519_MLDSA65);
        assert_eq!(signer.public_bytes().len(), HYBRID_PK_LEN);

        // Inbound HMAC key MUST remain byte-for-byte identical
        assert_eq!(
            signer.derive_inbound_mac_key(),
            expected_mac_key,
            "derive_inbound_mac_key() must remain backward-compatible after upgrade"
        );

        // File on disk was rewritten as `hybrid-ed25519-mldsa65:<128-hex>` with 0600 perms
        let upgraded = std::fs::read_to_string(&path).unwrap();
        let (alg, seed_hex) = upgraded.trim().split_once(':').unwrap();
        assert_eq!(alg, ALG_HYBRID_ED25519_MLDSA65);
        assert_eq!(seed_hex.len(), HYBRID_SEED_LEN * 2);
        assert_eq!(&seed_hex[..64], hex(&ed_seed));
        let expected_pq = derive_mldsa65_seed(&ed_seed, b"gnode-receipt-mldsa65");
        assert_eq!(&seed_hex[64..], hex(&expected_pq));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "upgraded keyfile must be 0600");
        }

        // Subsequent load reads the upgraded hybrid keyfile identically
        let reloaded = load_or_generate_signer(&path).unwrap();
        assert_eq!(reloaded.signer_id(), signer.signer_id());
        assert_eq!(reloaded.public_bytes(), signer.public_bytes());
        assert_eq!(reloaded.derive_inbound_mac_key(), expected_mac_key);

        let mut r = Receipt::for_delivery(
            "req-up", "comms.deliver", "sent", None, "site", "comms", 200, "ref", "sent",
        );
        r.sign(&signer).unwrap();
        assert!(r.verify(reloaded.public_bytes()));
    }

    #[test]
    fn absent_optionals_sign_as_empty_not_omitted() {
        let r = Receipt::for_delivery("c", "cmd", "ok", None, "s", "n", 1, "ref", "b");
        let canon = String::from_utf8(r.canonical_bytes()).unwrap();
        assert!(canon.contains("\ne=\n"), "absent error must sign as an empty line");
        assert!(canon.contains("\npid=\n"));
        assert!(canon.contains("\nfid=\n"));
        // ...and must NOT appear on the wire, where they are simply omitted.
        let keys: Vec<String> = r.to_fields().into_iter().map(|(k, _)| k).collect();
        assert!(!keys.contains(&"e".to_string()));
        assert!(!keys.contains(&"pid".to_string()));
    }

    #[test]
    fn body_hash_is_sha256_of_the_body() {
        assert_eq!(
            body_hash("body"),
            "230d8358dc8e8890b4c58deeb62912ee2f20357ae92a5cc861b98e68fe31acb5"
        );
        assert_ne!(body_hash("body"), body_hash("bodx"));
    }
}

// ─────────────────────────── producer context ──────────────────────────────
// Mirrors the daemon's ReceiptContext: initialised once at startup, then every
// emission site reads it. The builder REFUSES to produce an unsigned receipt —
// no context or a signing failure means no receipt at all, never an
// unverifiable one on a shared stream that observers are told they can trust.

use std::sync::OnceLock;

pub struct ReceiptContext {
    pub signer: NodeSigner,
    pub node_id: String,
    pub environment: String,
}

static RECEIPT_CTX: OnceLock<ReceiptContext> = OnceLock::new();

pub fn init_receipt_context(signer: NodeSigner, node_id: String, environment: String) {
    let _ = RECEIPT_CTX.set(ReceiptContext { signer, node_id, environment });
}

pub fn receipt_context() -> Option<&'static ReceiptContext> {
    RECEIPT_CTX.get()
}

/// Build a SIGNED delivery receipt, or nothing. Returns None when no context is
/// initialised — deliberately, so a misconfigured producer is silent on the
/// stream rather than writing rows nobody can verify.
#[allow(clippy::too_many_arguments)]
pub fn signed_delivery_receipt(
    correlation_id: &str,
    command: &str,
    status: &str,
    error: Option<String>,
    site: &str,
    body_ref: &str,
    body: &str,
    ts_ms: u64,
) -> Option<Receipt> {
    let ctx = receipt_context()?;
    let mut r = Receipt::for_delivery(
        correlation_id, command, status, error, site, &ctx.node_id, ts_ms, body_ref, body,
    );
    r.sign(&ctx.signer).ok()?;
    Some(r)
}

/// Publish this producer's Hybrid PQ public key (`hybrid-ed25519-mldsa65:<3968-hex>`)
/// so verifiers can resolve its `signer`. Idempotent; safe to call on every start.
pub async fn publish_pubkey(
    conn: &mut redis::aio::MultiplexedConnection,
    topology_ns: &str,
    signer: &NodeSigner,
) -> redis::RedisResult<()> {
    let key = pubkey_registry_key(topology_ns);
    let value = format!("{}:{}", signer.alg_id(), hex(signer.public_bytes()));
    redis::cmd("HSET")
        .arg(&key)
        .arg(signer.signer_id())
        .arg(&value)
        .query_async(conn)
        .await
}

/// XADD the receipt to `{site}:gnode:receipts:{env}`, trimmed by age.
pub async fn emit_receipt(
    conn: &mut redis::aio::MultiplexedConnection,
    receipt: &Receipt,
    site: &str,
    environment: &str,
    now_ms: u64,
) -> redis::RedisResult<String> {
    let stream = receipt_stream_key(site, environment);
    let min_id = format!("{}-0", now_ms.saturating_sub(RECEIPT_RETENTION_MS));
    let mut cmd = redis::cmd("XADD");
    cmd.arg(&stream).arg("MINID").arg("~").arg(&min_id).arg("*");
    for (k, v) in receipt.to_fields() {
        cmd.arg(k).arg(v);
    }
    cmd.query_async(conn).await
}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
