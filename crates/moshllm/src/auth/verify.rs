use base64::Engine as _;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use rand::RngCore;

const B64: base64::engine::general_purpose::GeneralPurpose = base64::engine::general_purpose::STANDARD;
const B64URL: base64::engine::general_purpose::GeneralPurpose =
    base64::engine::general_purpose::URL_SAFE_NO_PAD;

/// The canonical byte string signed during the handshake. Both halves must
/// build it identically, so it lives in one place and is field-separated with a
/// byte that cannot appear in any component.
pub fn signing_payload(
    nonce: &str,
    timestamp: &str,
    client_id: &str,
    protocol_version: u32,
) -> Vec<u8> {
    format!("moshllm-auth-v1\x1f{protocol_version}\x1f{client_id}\x1f{timestamp}\x1f{nonce}")
        .into_bytes()
}

pub fn new_nonce() -> String {
    let mut buf = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut buf);
    B64URL.encode(buf)
}

pub fn verify_challenge(
    public_key_b64: &str,
    signature_b64: &str,
    nonce: &str,
    timestamp: &str,
    client_id: &str,
    protocol_version: u32,
) -> bool {
    let Ok(pk_bytes) = B64.decode(public_key_b64) else { return false };
    let Ok(pk_arr) = <[u8; 32]>::try_from(pk_bytes.as_slice()) else { return false };
    let Ok(vk) = VerifyingKey::from_bytes(&pk_arr) else { return false };

    let Ok(sig_bytes) = B64.decode(signature_b64) else { return false };
    let Ok(sig_arr) = <[u8; 64]>::try_from(sig_bytes.as_slice()) else { return false };
    let sig = Signature::from_bytes(&sig_arr);

    let payload = signing_payload(nonce, timestamp, client_id, protocol_version);
    vk.verify(&payload, &sig).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::device::DeviceKey;

    #[test]
    fn nonces_are_unique() {
        assert_ne!(new_nonce(), new_nonce());
    }

    #[test]
    fn accepts_a_valid_signature() {
        let dir = tempdir();
        let key = DeviceKey::load_or_create(&dir.join("k")).unwrap();
        let nonce = new_nonce();
        let ts = "2026-07-29T00:00:00Z";
        let cid = key.client_id();
        let sig = key.sign_challenge(&nonce, ts, &cid, 1);
        assert!(verify_challenge(&key.public_key_b64(), &sig, &nonce, ts, &cid, 1));
    }

    #[test]
    fn rejects_a_different_nonce() {
        let dir = tempdir();
        let key = DeviceKey::load_or_create(&dir.join("k")).unwrap();
        let cid = key.client_id();
        let sig = key.sign_challenge("nonce-a", "t", &cid, 1);
        assert!(!verify_challenge(&key.public_key_b64(), &sig, "nonce-b", "t", &cid, 1));
    }

    #[test]
    fn rejects_a_different_protocol_version() {
        let dir = tempdir();
        let key = DeviceKey::load_or_create(&dir.join("k")).unwrap();
        let cid = key.client_id();
        let sig = key.sign_challenge("n", "t", &cid, 1);
        assert!(!verify_challenge(&key.public_key_b64(), &sig, "n", "t", &cid, 2));
    }

    #[test]
    fn rejects_a_signature_from_another_key() {
        let dir = tempdir();
        let a = DeviceKey::load_or_create(&dir.join("a")).unwrap();
        let b = DeviceKey::load_or_create(&dir.join("b")).unwrap();
        let cid = a.client_id();
        let sig = a.sign_challenge("n", "t", &cid, 1);
        assert!(!verify_challenge(&b.public_key_b64(), &sig, "n", "t", &cid, 1));
    }

    #[test]
    fn rejects_garbage_inputs_without_panicking() {
        assert!(!verify_challenge("not-base64!!", "also-not", "n", "t", "c", 1));
        assert!(!verify_challenge("", "", "n", "t", "c", 1));
    }

    fn tempdir() -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!("moshllm-test-{}", new_nonce().replace('-', "")));
        std::fs::create_dir_all(&p).unwrap();
        p
    }
}
