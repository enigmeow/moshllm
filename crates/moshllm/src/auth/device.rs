use anyhow::Context;
use base64::Engine as _;
use ed25519_dalek::{Signer, SigningKey};
use std::path::Path;

const B64: base64::engine::general_purpose::GeneralPurpose = base64::engine::general_purpose::STANDARD;

pub struct DeviceKey {
    signing: SigningKey,
}

impl DeviceKey {
    /// Load the device key, creating it on first run with owner-only
    /// permissions. The private key is never printed and never transmitted.
    pub fn load_or_create(path: &Path) -> anyhow::Result<Self> {
        if path.exists() {
            let bytes = std::fs::read(path)
                .with_context(|| format!("reading device key {}", path.display()))?;
            let arr = <[u8; 32]>::try_from(bytes.as_slice())
                .map_err(|_| anyhow::anyhow!("device key {} is not 32 bytes", path.display()))?;
            return Ok(Self { signing: SigningKey::from_bytes(&arr) });
        }

        let signing = SigningKey::generate(&mut rand::rngs::OsRng);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(path, signing.to_bytes())
            .with_context(|| format!("writing device key {}", path.display()))?;
        restrict_permissions(path)?;
        tracing::info!(path = %path.display(), "generated new device key");
        Ok(Self { signing })
    }

    pub fn public_key_b64(&self) -> String {
        B64.encode(self.signing.verifying_key().to_bytes())
    }

    /// Full hex public key. Safe to print in diagnostics.
    pub fn fingerprint(&self) -> String {
        self.signing
            .verifying_key()
            .to_bytes()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }

    pub fn client_id(&self) -> String {
        format!("client_{}", &self.fingerprint()[..16])
    }

    pub fn sign_challenge(
        &self,
        nonce: &str,
        timestamp: &str,
        client_id: &str,
        protocol_version: u32,
    ) -> String {
        let payload = super::verify::signing_payload(nonce, timestamp, client_id, protocol_version);
        B64.encode(self.signing.sign(&payload).to_bytes())
    }
}

#[cfg(unix)]
fn restrict_permissions(path: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .with_context(|| format!("restricting permissions on {}", path.display()))?;
    Ok(())
}

#[cfg(not(unix))]
fn restrict_permissions(_path: &Path) -> anyhow::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tempdir() -> std::path::PathBuf {
        let p = std::env::temp_dir()
            .join(format!("moshllm-dev-{}", crate::auth::verify::new_nonce().replace('-', "")));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn creates_then_reloads_the_same_key() {
        let path = tempdir().join("device.ed25519");
        let a = DeviceKey::load_or_create(&path).unwrap();
        let b = DeviceKey::load_or_create(&path).unwrap();
        assert_eq!(a.public_key_b64(), b.public_key_b64());
        assert_eq!(a.client_id(), b.client_id());
    }

    #[test]
    fn client_id_is_prefixed_and_stable() {
        let path = tempdir().join("device.ed25519");
        let k = DeviceKey::load_or_create(&path).unwrap();
        assert!(k.client_id().starts_with("client_"));
        assert_eq!(k.client_id().len(), "client_".len() + 16);
    }

    #[test]
    fn fingerprint_is_64_hex_chars() {
        let path = tempdir().join("device.ed25519");
        let k = DeviceKey::load_or_create(&path).unwrap();
        let fp = k.fingerprint();
        assert_eq!(fp.len(), 64);
        assert!(fp.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[cfg(unix)]
    #[test]
    fn new_key_file_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let path = tempdir().join("device.ed25519");
        DeviceKey::load_or_create(&path).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "device key must not be group- or world-readable");
    }

    #[test]
    fn rejects_a_truncated_key_file() {
        let path = tempdir().join("device.ed25519");
        std::fs::write(&path, b"too short").unwrap();
        assert!(DeviceKey::load_or_create(&path).is_err());
    }
}
