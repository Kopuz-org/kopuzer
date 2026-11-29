//! Authentication primitives: Argon2id password hashing, JWT access tokens,
//! opaque hashed refresh tokens, OAuth (Google, Apple, Facebook), and optional
//! WebAuthn Passkeys.

pub mod oauth;
pub mod passkey;

use anyhow::{Context, Result, anyhow};
use argon2::password_hash::rand_core::OsRng;
use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use argon2::{Algorithm, Argon2, Params, Version};
use base64::Engine;
use chrono::{DateTime, Duration, Utc};
use jsonwebtoken::{DecodingKey, EncodingKey, Header, Validation, decode, encode};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::config::JwtConfig;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccessClaims {
    pub sub: String,
    pub dev: String,
    pub iss: String,
    pub iat: i64,
    pub exp: i64,
}

#[derive(Debug, Clone)]
pub struct AuthenticatedUser {
    pub user_id: Uuid,
    pub device_id: String,
}

/// OWASP-recommended Argon2id parameters (19 MiB memory, 2 iterations, 1 lane).
fn argon2_instance() -> Result<Argon2<'static>> {
    let params = Params::new(19 * 1024, 2, 1, None)
        .map_err(|e| anyhow!("invalid Argon2 parameters: {e}"))?;
    Ok(Argon2::new(Algorithm::Argon2id, Version::V0x13, params))
}

/// Hash a password with Argon2id on a blocking worker thread so the Tokio
/// runtime stays responsive under login load.
pub async fn hash_password(password: String) -> Result<String> {
    tokio::task::spawn_blocking(move || {
        let salt = SaltString::generate(&mut OsRng);
        let argon2 = argon2_instance()?;
        let hash = argon2
            .hash_password(password.as_bytes(), &salt)
            .map_err(|e| anyhow!("password hashing failed: {e}"))?;
        Ok(hash.to_string())
    })
    .await
    .context("password hashing worker panicked")?
}

/// Verify a candidate password against a stored Argon2id PHC string.
pub async fn verify_password(password: String, stored_hash: String) -> Result<bool> {
    tokio::task::spawn_blocking(move || {
        let parsed = PasswordHash::new(&stored_hash)
            .map_err(|e| anyhow!("invalid stored password hash: {e}"))?;
        let argon2 = argon2_instance()?;
        Ok(argon2.verify_password(password.as_bytes(), &parsed).is_ok())
    })
    .await
    .context("password verification worker panicked")?
}

/// Sign a short-lived HS256 JWT access token.
pub fn mint_access_token(
    cfg: &JwtConfig,
    user_id: Uuid,
    device_id: &str,
) -> Result<(String, DateTime<Utc>)> {
    let now = Utc::now();
    let exp = now + Duration::seconds(cfg.access_ttl.as_secs() as i64);
    let claims = AccessClaims {
        sub: user_id.to_string(),
        dev: device_id.to_string(),
        iss: cfg.issuer.clone(),
        iat: now.timestamp(),
        exp: exp.timestamp(),
    };
    let token = encode(
        &Header::default(),
        &claims,
        &EncodingKey::from_secret(cfg.secret.as_bytes()),
    )
    .context("failed to encode JWT access token")?;
    Ok((token, exp))
}

pub fn verify_access_token(cfg: &JwtConfig, token: &str) -> Result<AuthenticatedUser> {
    let mut validation = Validation::default();
    validation.set_issuer(&[&cfg.issuer]);
    let data = decode::<AccessClaims>(
        token,
        &DecodingKey::from_secret(cfg.secret.as_bytes()),
        &validation,
    )
    .context("invalid or expired access token")?;
    let user_id = Uuid::parse_str(&data.claims.sub).context("invalid subject UUID in token")?;
    Ok(AuthenticatedUser {
        user_id,
        device_id: data.claims.dev,
    })
}

/// Generate a cryptographically random opaque refresh token and its SHA-256 hex digest.
pub fn generate_refresh_token() -> (String, String) {
    let mut raw = [0u8; 32];
    rand::rng().fill_bytes(&mut raw);
    let token = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw);
    let hash = hash_refresh_token(&token);
    (token, hash)
}

pub fn hash_refresh_token(token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(token.as_bytes());
    hex::encode(hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn argon2id_hashes_and_verifies_passwords() {
        let hash = hash_password("correct horse battery staple".into())
            .await
            .expect("hash");
        assert!(hash.starts_with("$argon2id$"));
        assert!(
            verify_password("correct horse battery staple".into(), hash.clone())
                .await
                .expect("verify ok")
        );
        assert!(
            !verify_password("wrong password".into(), hash)
                .await
                .expect("verify wrong")
        );
    }

    #[test]
    fn jwt_roundtrips_authenticated_user() {
        let cfg = JwtConfig {
            secret: "0123456789abcdef0123456789abcdef".into(),
            issuer: "kopuzer-test".into(),
            access_ttl: std::time::Duration::from_secs(300),
            refresh_ttl: std::time::Duration::from_secs(3600),
        };
        let uid = Uuid::new_v4();
        let (token, _) = mint_access_token(&cfg, uid, "dev-1").expect("mint");
        let parsed = verify_access_token(&cfg, &token).expect("verify");
        assert_eq!(parsed.user_id, uid);
        assert_eq!(parsed.device_id, "dev-1");
    }
}
