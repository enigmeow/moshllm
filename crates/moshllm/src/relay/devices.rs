use std::collections::HashMap;

/// Authorized device public keys. Single-tenant: this is a static allowlist read
/// from the environment, not a database.
pub struct DeviceRegistry {
    /// client_id -> base64 public key
    by_client_id: HashMap<String, String>,
}

impl DeviceRegistry {
    pub fn from_keys(keys: impl IntoIterator<Item = String>) -> Self {
        let mut by_client_id = HashMap::new();
        for k in keys {
            let k = k.trim().to_string();
            if k.is_empty() {
                continue;
            }
            if let Some(cid) = client_id_for_key(&k) {
                by_client_id.insert(cid, k);
            } else {
                tracing::warn!("ignoring unparseable authorized key");
            }
        }
        Self { by_client_id }
    }

    pub fn from_env() -> anyhow::Result<Self> {
        let raw = std::env::var("MOSHLLM_AUTHORIZED_KEYS").unwrap_or_default();
        let reg = Self::from_keys(raw.split(['\n', ',']).map(|s| s.to_string()));
        if reg.is_empty() {
            anyhow::bail!(
                "no authorized device keys. Set MOSHLLM_AUTHORIZED_KEYS to the base64 \
                 public key printed by `moshllm local --show-device-id`."
            );
        }
        Ok(reg)
    }

    pub fn is_empty(&self) -> bool {
        self.by_client_id.is_empty()
    }

    pub fn public_key_for(&self, client_id: &str) -> Option<&str> {
        self.by_client_id.get(client_id).map(|s| s.as_str())
    }

    pub fn is_authorized(&self, public_key_b64: &str) -> bool {
        self.by_client_id.values().any(|k| k == public_key_b64)
    }
}

/// Derive the client_id a device with this public key will present. Must match
/// `DeviceKey::client_id`.
fn client_id_for_key(public_key_b64: &str) -> Option<String> {
    use base64::Engine as _;
    let bytes = base64::engine::general_purpose::STANDARD.decode(public_key_b64).ok()?;
    if bytes.len() != 32 {
        return None;
    }
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    Some(format!("client_{}", &hex[..16]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::device::DeviceKey;

    fn key() -> DeviceKey {
        let dir = std::env::temp_dir().join(format!(
            "moshllm-reg-{}",
            crate::auth::verify::new_nonce().replace('-', "")
        ));
        std::fs::create_dir_all(&dir).unwrap();
        DeviceKey::load_or_create(&dir.join("k")).unwrap()
    }

    #[test]
    fn derived_client_id_matches_the_device_key() {
        let k = key();
        let reg = DeviceRegistry::from_keys([k.public_key_b64()]);
        assert_eq!(
            reg.public_key_for(&k.client_id()),
            Some(k.public_key_b64().as_str()),
            "registry must derive the same client_id the gateway presents"
        );
    }

    #[test]
    fn unknown_client_id_has_no_key() {
        let reg = DeviceRegistry::from_keys([key().public_key_b64()]);
        assert!(reg.public_key_for("client_0000000000000000").is_none());
    }

    #[test]
    fn ignores_blank_and_malformed_entries() {
        let k = key();
        let reg = DeviceRegistry::from_keys([
            "".to_string(),
            "   ".to_string(),
            "not-base64!!".to_string(),
            k.public_key_b64(),
        ]);
        assert!(!reg.is_empty());
        assert!(reg.is_authorized(&k.public_key_b64()));
    }

    #[test]
    fn empty_registry_is_detected() {
        assert!(DeviceRegistry::from_keys(Vec::<String>::new()).is_empty());
    }
}
