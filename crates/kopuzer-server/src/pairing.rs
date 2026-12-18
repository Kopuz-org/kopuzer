//! Device pairing session state, validation helpers, and code/token
//! generation. The hub only keeps routing metadata and opaque ciphertext.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::Rng;
use rand::RngCore;
use serde::{Deserialize, Serialize};

/// Unambiguous uppercase alphabet shared with Jam invite codes.
pub const PAIRING_CODE_ALPHABET: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
pub const PAIRING_CODE_LEN: usize = 8;
pub const PAIRING_TOKEN_BYTES: usize = 32;
pub const MAX_PAIRING_TOKEN_LEN: usize = 256;
pub const MAX_DEVICE_NAME_LEN: usize = 128;
pub const MAX_DEVICE_PLATFORM_LEN: usize = 64;
pub const MAX_PUBLIC_KEY_LEN: usize = 4096;
pub const MAX_CIPHERTEXT_LEN: usize = 64 * 1024;
pub const MAX_NONCE_LEN: usize = 64;
pub const MAX_SESSION_ID_LEN: usize = 128;
/// Per-user pairing session creation limit within `PAIRING_CREATE_WINDOW_SECS`.
pub const PAIRING_CREATE_LIMIT: u32 = 30;
pub const PAIRING_CREATE_WINDOW_SECS: u64 = 60;
/// Unauthenticated lookups by token or code that match no session, per client
/// IP within `PAIRING_MISS_WINDOW_SECS`. The 8-character code is short enough
/// that unthrottled guessing could hijack a live session with an attacker key.
pub const PAIRING_MISS_LIMIT: u32 = 20;
pub const PAIRING_MISS_WINDOW_SECS: u64 = 600;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoredPairingStatus {
    WaitingForDevice,
    DeviceReady,
    Completed,
    Expired,
}

impl StoredPairingStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::WaitingForDevice => "waiting_for_device",
            Self::DeviceReady => "device_ready",
            Self::Completed => "completed",
            Self::Expired => "expired",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredPairingSession {
    pub session_id: String,
    pub user_id: String,
    pub pairing_token: String,
    pub pairing_code: String,
    pub status: StoredPairingStatus,
    pub created_at_unix_ms: i64,
    pub expires_at_unix_ms: i64,
    #[serde(default)]
    pub device_name: String,
    #[serde(default)]
    pub device_platform: String,
    /// Base64url encoded public key bytes. Only returned to the owner desktop.
    #[serde(default)]
    pub device_public_key: Option<String>,
    #[serde(default)]
    pub submitted_at_unix_ms: Option<i64>,
    #[serde(default)]
    pub completed_at_unix_ms: Option<i64>,
    /// Base64url encoded encrypted account key bytes.
    #[serde(default)]
    pub ciphertext: Option<String>,
    /// Base64url encoded nonce bytes.
    #[serde(default)]
    pub nonce: Option<String>,
    #[serde(default)]
    pub key_version: u32,
}

impl StoredPairingSession {
    /// Expiry is evaluated at read time so a session with a passed deadline
    /// reports `expired` even before Redis evicts the key.
    pub fn effective_status(&self, now_ms: i64) -> StoredPairingStatus {
        match self.status {
            StoredPairingStatus::Expired => StoredPairingStatus::Expired,
            StoredPairingStatus::Completed => StoredPairingStatus::Completed,
            _ if now_ms >= self.expires_at_unix_ms => StoredPairingStatus::Expired,
            other => other,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DeviceSubmission {
    pub device_name: String,
    pub device_platform: String,
    pub public_key_b64: String,
    pub submitted_at_unix_ms: i64,
}

#[derive(Debug, Clone)]
pub struct PairingCompletion {
    pub user_id: String,
    pub ciphertext_b64: String,
    pub nonce_b64: String,
    pub key_version: u32,
    pub completed_at_unix_ms: i64,
}

#[derive(Debug, Clone)]
pub enum SubmitOutcome {
    Updated(StoredPairingSession),
    Idempotent(StoredPairingSession),
    Conflict,
    NotFound,
    Expired,
    AlreadyCompleted,
}

#[derive(Debug, Clone)]
pub enum CompleteOutcome {
    Completed(Box<StoredPairingSession>),
    NotFound,
    Expired,
    AlreadyCompleted,
    NotOwner,
    DeviceNotReady,
}

#[derive(Debug, Clone)]
pub enum FetchOutcome {
    Pending(StoredPairingSession),
    Expired(StoredPairingSession),
    /// Completed result that has just been atomically consumed from Redis.
    Completed(StoredPairingSession),
    NotFound,
}

pub fn encode_bytes(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

pub fn decode_bytes(raw: &str) -> Result<Vec<u8>, base64::DecodeError> {
    URL_SAFE_NO_PAD.decode(raw)
}

/// Random unguessable bearer token for the new device.
pub fn generate_pairing_token() -> String {
    let mut raw = [0u8; PAIRING_TOKEN_BYTES];
    rand::rng().fill_bytes(&mut raw);
    URL_SAFE_NO_PAD.encode(raw)
}

/// Short human code from the unambiguous alphabet.
pub fn generate_pairing_code() -> String {
    let mut rng = rand::rng();
    (0..PAIRING_CODE_LEN)
        .map(|_| {
            let idx = rng.random_range(0..PAIRING_CODE_ALPHABET.len());
            PAIRING_CODE_ALPHABET[idx] as char
        })
        .collect()
}

pub fn qr_payload(session_id: &str, pairing_token: &str) -> String {
    format!("kopuz://pair?session={session_id}&token={pairing_token}")
}

/// Validate a pairing bearer token (base64url or hex characters).
pub fn validate_pairing_token(raw: &str) -> Result<String, String> {
    let token = raw.trim();
    if token.is_empty() {
        return Err("pairing_token is required".to_string());
    }
    if token.len() > MAX_PAIRING_TOKEN_LEN {
        return Err(format!(
            "pairing_token must be at most {MAX_PAIRING_TOKEN_LEN} characters"
        ));
    }
    if !token
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err("pairing_token contains invalid characters".to_string());
    }
    Ok(token.to_string())
}

/// Validate and normalize a short pairing code to uppercase.
pub fn normalize_pairing_code(raw: &str) -> Result<String, String> {
    let code = raw.trim().to_ascii_uppercase();
    if code.is_empty() {
        return Err("pairing_code is required".to_string());
    }
    if code.len() != PAIRING_CODE_LEN {
        return Err(format!(
            "pairing_code must be {PAIRING_CODE_LEN} characters"
        ));
    }
    if !code.bytes().all(|b| PAIRING_CODE_ALPHABET.contains(&b)) {
        return Err("pairing_code contains characters outside the pairing alphabet".to_string());
    }
    Ok(code)
}

pub fn validate_session_id(raw: &str) -> Result<String, String> {
    let id = raw.trim();
    if id.is_empty() {
        return Err("session_id is required".to_string());
    }
    if id.len() > MAX_SESSION_ID_LEN {
        return Err(format!(
            "session_id must be at most {MAX_SESSION_ID_LEN} characters"
        ));
    }
    Ok(id.to_string())
}

pub fn validate_submission(
    device_name: String,
    device_platform: String,
    public_key: &[u8],
) -> Result<(String, String), String> {
    let device_name = device_name.trim().to_string();
    let device_platform = device_platform.trim().to_string();
    if device_name.len() > MAX_DEVICE_NAME_LEN {
        return Err(format!(
            "device_name must be at most {MAX_DEVICE_NAME_LEN} bytes"
        ));
    }
    if device_platform.len() > MAX_DEVICE_PLATFORM_LEN {
        return Err(format!(
            "device_platform must be at most {MAX_DEVICE_PLATFORM_LEN} bytes"
        ));
    }
    if public_key.is_empty() {
        return Err("public_key is required".to_string());
    }
    if public_key.len() > MAX_PUBLIC_KEY_LEN {
        return Err(format!(
            "public_key must be at most {MAX_PUBLIC_KEY_LEN} bytes"
        ));
    }
    Ok((device_name, device_platform))
}

pub fn validate_completion(ciphertext: &[u8], nonce: &[u8]) -> Result<(), String> {
    if ciphertext.is_empty() {
        return Err("ciphertext is required".to_string());
    }
    if ciphertext.len() > MAX_CIPHERTEXT_LEN {
        return Err(format!(
            "ciphertext must be at most {MAX_CIPHERTEXT_LEN} bytes"
        ));
    }
    if nonce.len() > MAX_NONCE_LEN {
        return Err(format!("nonce must be at most {MAX_NONCE_LEN} bytes"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn pairing_codes_use_the_unambiguous_alphabet() {
        for _ in 0..200 {
            let code = generate_pairing_code();
            assert_eq!(code.len(), PAIRING_CODE_LEN);
            assert!(code.bytes().all(|b| PAIRING_CODE_ALPHABET.contains(&b)));
            assert!(!code.chars().any(|c| matches!(c, '0' | 'O' | '1' | 'I')));
        }
    }

    #[test]
    fn tokens_are_long_random_and_valid() {
        let first = generate_pairing_token();
        let second = generate_pairing_token();
        assert_ne!(first, second);
        assert_eq!(first.len(), 43);
        assert_eq!(validate_pairing_token(&first).unwrap(), first);
        assert!(validate_pairing_token("  ").is_err());
        assert!(validate_pairing_token(&"a".repeat(MAX_PAIRING_TOKEN_LEN + 1)).is_err());
        assert!(validate_pairing_token("bad token/value").is_err());
        assert!(validate_pairing_token(&"deadbeef".repeat(8)).is_ok());
    }

    #[test]
    fn qr_payload_carries_session_and_token() {
        let session_id = "11111111-2222-3333-4444-555555555555";
        let token = generate_pairing_token();
        assert_eq!(
            qr_payload(session_id, &token),
            format!("kopuz://pair?session={session_id}&token={token}")
        );
    }

    #[test]
    fn pairing_codes_normalize_and_reject_bad_input() {
        assert_eq!(normalize_pairing_code("ab2cdefg").unwrap(), "AB2CDEFG");
        assert!(normalize_pairing_code("").is_err());
        assert!(normalize_pairing_code("ABCDEFG").is_err());
        assert!(normalize_pairing_code("ABCDEFGI").is_err()); // I not in alphabet
        assert!(normalize_pairing_code("ABCDEFG0").is_err()); // 0 not in alphabet
    }

    #[test]
    fn malformed_codes_are_all_rejected() {
        let codes = ["ABCDEFG", "ABCDEFG01", "ABCDEFG ", ""];
        for code in codes {
            assert!(normalize_pairing_code(code).is_err(), "{code}");
        }
        let mut seen = HashSet::new();
        for _ in 0..64 {
            seen.insert(generate_pairing_code());
        }
        assert!(seen.len() > 1);
    }

    #[test]
    fn submission_and_completion_limits_are_enforced() {
        assert!(validate_submission("Phone".into(), "ios".into(), b"").is_err());
        assert!(validate_submission("Phone".into(), "ios".into(), &[1]).is_ok());
        assert!(
            validate_submission("P".repeat(MAX_DEVICE_NAME_LEN + 1), "ios".into(), &[1]).is_err()
        );
        assert!(
            validate_submission(
                "Phone".into(),
                "p".repeat(MAX_DEVICE_PLATFORM_LEN + 1),
                &[1]
            )
            .is_err()
        );
        assert!(
            validate_submission(
                "Phone".into(),
                "ios".into(),
                &vec![1; MAX_PUBLIC_KEY_LEN + 1]
            )
            .is_err()
        );
        assert!(validate_completion(&[], &[1]).is_err());
        assert!(validate_completion(&[1], &[0; MAX_NONCE_LEN]).is_ok());
        assert!(validate_completion(&[1], &[0; MAX_NONCE_LEN + 1]).is_err());
        assert!(validate_completion(&vec![1; MAX_CIPHERTEXT_LEN], &[0; 12]).is_ok());
        assert!(validate_completion(&vec![1; MAX_CIPHERTEXT_LEN + 1], &[0; 12]).is_err());
    }
}
