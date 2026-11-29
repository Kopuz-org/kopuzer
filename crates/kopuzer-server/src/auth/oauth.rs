//! OAuth / OIDC verification for Google, Apple, and Facebook.
//!
//! Supports both authorization-code exchange (desktop/web loopback) and direct
//! native SDK tokens (`id_token` for Google/Apple, `access_token` for Facebook).
//! Verified email addresses are returned in [`OAuthUserInfo`] so the DB layer
//! can safely link cross-service logins onto a single account.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use chrono::Utc;
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{
    Algorithm, DecodingKey, EncodingKey, Header, Validation, decode, decode_header, encode,
};
use kopuzer_proto::v1::OauthProvider;
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

use crate::config::{AppleOAuthConfig, FacebookOAuthConfig, GoogleOAuthConfig, OAuthConfig};
use crate::db::OAuthUserInfo;

const GOOGLE_AUTH_URL: &str = "https://accounts.google.com/o/oauth2/v2/auth";
const GOOGLE_TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
const GOOGLE_JWKS_URL: &str = "https://www.googleapis.com/oauth2/v3/certs";

const APPLE_AUTH_URL: &str = "https://appleid.apple.com/auth/authorize";
const APPLE_TOKEN_URL: &str = "https://appleid.apple.com/auth/token";
const APPLE_JWKS_URL: &str = "https://appleid.apple.com/auth/keys";

const FACEBOOK_AUTH_URL: &str = "https://www.facebook.com/v21.0/dialog/oauth";
const FACEBOOK_TOKEN_URL: &str = "https://graph.facebook.com/v21.0/oauth/access_token";
const FACEBOOK_DEBUG_TOKEN_URL: &str = "https://graph.facebook.com/debug_token";
const FACEBOOK_ME_URL: &str = "https://graph.facebook.com/v21.0/me";

const JWKS_CACHE_TTL: Duration = Duration::from_secs(3600);

#[derive(Clone)]
pub struct OAuthVerifier {
    http: reqwest::Client,
    config: OAuthConfig,
    jwks_cache: Arc<RwLock<HashMap<String, (Instant, JwkSet)>>>,
}

#[derive(Debug, Deserialize)]
struct OidcTokenResponse {
    id_token: Option<String>,
    access_token: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GoogleIdClaims {
    sub: String,
    email: Option<String>,
    #[serde(default)]
    email_verified: bool,
    name: Option<String>,
    picture: Option<String>,
}

#[derive(Debug, Deserialize)]
struct AppleIdClaims {
    sub: String,
    email: Option<String>,
    /// Apple sends `email_verified` as either `"true"` or `true`.
    #[serde(default, deserialize_with = "deserialize_bool_or_string")]
    email_verified: bool,
}

#[derive(Debug, Serialize)]
struct AppleClientSecretClaims<'a> {
    iss: &'a str,
    iat: i64,
    exp: i64,
    aud: &'a str,
    sub: &'a str,
}

#[derive(Debug, Deserialize)]
struct FacebookDebugEnvelope {
    data: FacebookDebugData,
}

#[derive(Debug, Deserialize)]
struct FacebookDebugData {
    app_id: String,
    is_valid: bool,
    user_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct FacebookProfile {
    id: String,
    name: Option<String>,
    email: Option<String>,
    picture: Option<FacebookPictureEnvelope>,
}

#[derive(Debug, Deserialize)]
struct FacebookPictureEnvelope {
    data: Option<FacebookPictureData>,
}

#[derive(Debug, Deserialize)]
struct FacebookPictureData {
    url: Option<String>,
}

fn deserialize_bool_or_string<'de, D>(deserializer: D) -> std::result::Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = serde_json::Value::deserialize(deserializer)?;
    match val {
        serde_json::Value::Bool(b) => Ok(b),
        serde_json::Value::String(s) => Ok(s.eq_ignore_ascii_case("true")),
        _ => Ok(false),
    }
}

impl OAuthVerifier {
    pub fn new(config: OAuthConfig) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .context("failed to build OAuth HTTP client")?;
        Ok(Self {
            http,
            config,
            jwks_cache: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    pub fn build_authorize_url(
        &self,
        provider: OauthProvider,
        redirect_uri: &str,
        state: &str,
        code_challenge: &str,
    ) -> Result<String> {
        match provider {
            OauthProvider::Google => {
                let cfg = self
                    .config
                    .google
                    .as_ref()
                    .ok_or_else(|| anyhow!("Google OAuth is not configured"))?;
                let mut url = url::Url::parse(GOOGLE_AUTH_URL)?;
                {
                    let mut q = url.query_pairs_mut();
                    q.append_pair("client_id", &cfg.client_id)
                        .append_pair("redirect_uri", redirect_uri)
                        .append_pair("response_type", "code")
                        .append_pair("scope", "openid email profile")
                        .append_pair("state", state)
                        .append_pair("access_type", "online")
                        .append_pair("prompt", "select_account");
                    if !code_challenge.is_empty() {
                        q.append_pair("code_challenge", code_challenge)
                            .append_pair("code_challenge_method", "S256");
                    }
                }
                Ok(url.to_string())
            }
            OauthProvider::Apple => {
                let cfg = self
                    .config
                    .apple
                    .as_ref()
                    .ok_or_else(|| anyhow!("Apple OAuth is not configured"))?;
                let mut url = url::Url::parse(APPLE_AUTH_URL)?;
                url.query_pairs_mut()
                    .append_pair("client_id", &cfg.client_id)
                    .append_pair("redirect_uri", redirect_uri)
                    .append_pair("response_type", "code")
                    .append_pair("response_mode", "form_post")
                    .append_pair("scope", "name email")
                    .append_pair("state", state);
                Ok(url.to_string())
            }
            OauthProvider::Facebook => {
                let cfg = self
                    .config
                    .facebook
                    .as_ref()
                    .ok_or_else(|| anyhow!("Facebook OAuth is not configured"))?;
                let mut url = url::Url::parse(FACEBOOK_AUTH_URL)?;
                url.query_pairs_mut()
                    .append_pair("client_id", &cfg.app_id)
                    .append_pair("redirect_uri", redirect_uri)
                    .append_pair("response_type", "code")
                    .append_pair("scope", "email,public_profile")
                    .append_pair("state", state);
                Ok(url.to_string())
            }
            OauthProvider::Unspecified => bail!("unspecified OAuth provider"),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn verify(
        &self,
        provider: OauthProvider,
        code: &str,
        redirect_uri: &str,
        code_verifier: &str,
        id_token: &str,
        access_token: &str,
        display_name_hint: &str,
    ) -> Result<OAuthUserInfo> {
        match provider {
            OauthProvider::Google => {
                let cfg = self
                    .config
                    .google
                    .as_ref()
                    .ok_or_else(|| anyhow!("Google OAuth is not configured"))?;
                self.verify_google(cfg, code, redirect_uri, code_verifier, id_token)
                    .await
            }
            OauthProvider::Apple => {
                let cfg = self
                    .config
                    .apple
                    .as_ref()
                    .ok_or_else(|| anyhow!("Apple OAuth is not configured"))?;
                self.verify_apple(cfg, code, redirect_uri, id_token, display_name_hint)
                    .await
            }
            OauthProvider::Facebook => {
                let cfg = self
                    .config
                    .facebook
                    .as_ref()
                    .ok_or_else(|| anyhow!("Facebook OAuth is not configured"))?;
                self.verify_facebook(cfg, code, redirect_uri, access_token)
                    .await
            }
            OauthProvider::Unspecified => bail!("unspecified OAuth provider"),
        }
    }

    async fn verify_google(
        &self,
        cfg: &GoogleOAuthConfig,
        code: &str,
        redirect_uri: &str,
        code_verifier: &str,
        direct_id_token: &str,
    ) -> Result<OAuthUserInfo> {
        let id_token = if !direct_id_token.is_empty() {
            direct_id_token.to_string()
        } else if !code.is_empty() {
            let mut form = vec![
                ("grant_type", "authorization_code"),
                ("code", code),
                ("client_id", cfg.client_id.as_str()),
                ("redirect_uri", redirect_uri),
            ];
            if !cfg.client_secret.is_empty() {
                form.push(("client_secret", cfg.client_secret.as_str()));
            }
            if !code_verifier.is_empty() {
                form.push(("code_verifier", code_verifier));
            }
            let resp: OidcTokenResponse = self
                .http
                .post(GOOGLE_TOKEN_URL)
                .form(&form)
                .send()
                .await
                .context("Google token exchange request failed")?
                .error_for_status()
                .context("Google token exchange rejected")?
                .json()
                .await
                .context("invalid Google token response")?;
            resp.id_token
                .ok_or_else(|| anyhow!("Google token response missing id_token"))?
        } else {
            bail!("Google login requires either an authorization code or an id_token");
        };

        let mut audiences = vec![cfg.client_id.clone()];
        audiences.extend(cfg.extra_client_ids.iter().cloned());
        let claims: GoogleIdClaims = self
            .verify_oidc_jwt(
                &id_token,
                GOOGLE_JWKS_URL,
                &["https://accounts.google.com", "accounts.google.com"],
                &audiences,
            )
            .await?;

        Ok(OAuthUserInfo {
            provider: "google",
            subject: claims.sub,
            email: claims.email,
            email_verified: claims.email_verified,
            display_name: claims.name,
            avatar_url: claims.picture,
        })
    }

    async fn verify_apple(
        &self,
        cfg: &AppleOAuthConfig,
        code: &str,
        redirect_uri: &str,
        direct_id_token: &str,
        display_name_hint: &str,
    ) -> Result<OAuthUserInfo> {
        let id_token = if !direct_id_token.is_empty() {
            direct_id_token.to_string()
        } else if !code.is_empty() {
            let client_secret = build_apple_client_secret(cfg)?;
            let mut form = vec![
                ("grant_type", "authorization_code"),
                ("code", code),
                ("client_id", cfg.client_id.as_str()),
                ("client_secret", client_secret.as_str()),
            ];
            if !redirect_uri.is_empty() {
                form.push(("redirect_uri", redirect_uri));
            }
            let resp: OidcTokenResponse = self
                .http
                .post(APPLE_TOKEN_URL)
                .form(&form)
                .send()
                .await
                .context("Apple token exchange request failed")?
                .error_for_status()
                .context("Apple token exchange rejected")?
                .json()
                .await
                .context("invalid Apple token response")?;
            resp.id_token
                .ok_or_else(|| anyhow!("Apple token response missing id_token"))?
        } else {
            bail!("Apple login requires either an authorization code or an id_token");
        };

        let mut audiences = vec![cfg.client_id.clone()];
        audiences.extend(cfg.extra_client_ids.iter().cloned());
        let claims: AppleIdClaims = self
            .verify_oidc_jwt(
                &id_token,
                APPLE_JWKS_URL,
                &["https://appleid.apple.com"],
                &audiences,
            )
            .await?;

        let display_name =
            (!display_name_hint.trim().is_empty()).then(|| display_name_hint.trim().to_string());

        Ok(OAuthUserInfo {
            provider: "apple",
            subject: claims.sub,
            email: claims.email,
            email_verified: claims.email_verified,
            display_name,
            avatar_url: None,
        })
    }

    async fn verify_facebook(
        &self,
        cfg: &FacebookOAuthConfig,
        code: &str,
        redirect_uri: &str,
        direct_access_token: &str,
    ) -> Result<OAuthUserInfo> {
        let access_token = if !direct_access_token.is_empty() {
            direct_access_token.to_string()
        } else if !code.is_empty() {
            let resp: OidcTokenResponse = self
                .http
                .get(FACEBOOK_TOKEN_URL)
                .query(&[
                    ("client_id", cfg.app_id.as_str()),
                    ("client_secret", cfg.app_secret.as_str()),
                    ("redirect_uri", redirect_uri),
                    ("code", code),
                ])
                .send()
                .await
                .context("Facebook token exchange request failed")?
                .error_for_status()
                .context("Facebook token exchange rejected")?
                .json()
                .await
                .context("invalid Facebook token response")?;
            resp.access_token
                .ok_or_else(|| anyhow!("Facebook token response missing access_token"))?
        } else {
            bail!("Facebook login requires either an authorization code or an access_token");
        };

        // Validate that the token was issued for OUR Facebook App ID.
        let app_token = format!("{}|{}", cfg.app_id, cfg.app_secret);
        let debug: FacebookDebugEnvelope = self
            .http
            .get(FACEBOOK_DEBUG_TOKEN_URL)
            .query(&[
                ("input_token", access_token.as_str()),
                ("access_token", app_token.as_str()),
            ])
            .send()
            .await
            .context("Facebook debug_token failed")?
            .error_for_status()
            .context("Facebook debug_token rejected")?
            .json()
            .await
            .context("invalid Facebook debug_token response")?;

        if !debug.data.is_valid || debug.data.app_id != cfg.app_id {
            bail!("Facebook access token is invalid or issued for another app");
        }

        let profile: FacebookProfile = self
            .http
            .get(FACEBOOK_ME_URL)
            .query(&[
                ("fields", "id,name,email,picture.type(large)"),
                ("access_token", access_token.as_str()),
            ])
            .send()
            .await
            .context("Facebook profile request failed")?
            .error_for_status()
            .context("Facebook profile request rejected")?
            .json()
            .await
            .context("invalid Facebook profile response")?;

        if let Some(debug_uid) = debug.data.user_id.as_deref()
            && debug_uid != profile.id
        {
            bail!("Facebook user ID mismatch");
        }

        // Facebook only returns an email field when the email is confirmed on
        // the account; empty/absent email is treated as unverified.
        let email_verified = profile
            .email
            .as_deref()
            .is_some_and(|e| !e.trim().is_empty());

        Ok(OAuthUserInfo {
            provider: "facebook",
            subject: profile.id,
            email: profile.email,
            email_verified,
            display_name: profile.name,
            avatar_url: profile.picture.and_then(|p| p.data).and_then(|d| d.url),
        })
    }

    async fn verify_oidc_jwt<T: serde::de::DeserializeOwned>(
        &self,
        token: &str,
        jwks_url: &str,
        issuers: &[&str],
        audiences: &[String],
    ) -> Result<T> {
        let header = decode_header(token).context("invalid OIDC JWT header")?;
        let kid = header
            .kid
            .as_deref()
            .ok_or_else(|| anyhow!("OIDC JWT header missing kid"))?;

        let jwk = self.find_jwk(jwks_url, kid).await?;
        let decoding_key =
            DecodingKey::from_jwk(&jwk).context("failed to build decoding key from JWK")?;

        let mut validation = Validation::new(header.alg);
        validation.set_issuer(issuers);
        validation.set_audience(audiences);
        let data = decode::<T>(token, &decoding_key, &validation)
            .context("OIDC ID token verification failed")?;
        Ok(data.claims)
    }

    async fn find_jwk(&self, jwks_url: &str, kid: &str) -> Result<jsonwebtoken::jwk::Jwk> {
        if let Some(jwk) = self.cached_jwk(jwks_url, kid).await {
            return Ok(jwk);
        }
        // Cache miss or key rotation: refresh JWKS from provider.
        let fresh: JwkSet = self
            .http
            .get(jwks_url)
            .send()
            .await
            .with_context(|| format!("failed to fetch JWKS from {jwks_url}"))?
            .error_for_status()
            .with_context(|| format!("JWKS fetch rejected from {jwks_url}"))?
            .json()
            .await
            .context("invalid JWKS JSON")?;
        let found = fresh.find(kid).cloned();
        self.jwks_cache
            .write()
            .await
            .insert(jwks_url.to_string(), (Instant::now(), fresh));
        found.ok_or_else(|| anyhow!("signing key '{kid}' not found in JWKS"))
    }

    async fn cached_jwk(&self, jwks_url: &str, kid: &str) -> Option<jsonwebtoken::jwk::Jwk> {
        let cache = self.jwks_cache.read().await;
        let (fetched_at, set) = cache.get(jwks_url)?;
        if fetched_at.elapsed() > JWKS_CACHE_TTL {
            return None;
        }
        set.find(kid).cloned()
    }
}

fn build_apple_client_secret(cfg: &AppleOAuthConfig) -> Result<String> {
    if cfg.team_id.is_empty() || cfg.key_id.is_empty() || cfg.private_key_pem.is_empty() {
        bail!(
            "Apple OAuth code exchange requires OAUTH_APPLE_TEAM_ID, OAUTH_APPLE_KEY_ID, and OAUTH_APPLE_PRIVATE_KEY_PEM"
        );
    }
    let now = Utc::now().timestamp();
    let claims = AppleClientSecretClaims {
        iss: &cfg.team_id,
        iat: now,
        exp: now + 300,
        aud: "https://appleid.apple.com",
        sub: &cfg.client_id,
    };
    let mut header = Header::new(Algorithm::ES256);
    header.kid = Some(cfg.key_id.clone());
    let key = EncodingKey::from_ec_pem(cfg.private_key_pem.as_bytes())
        .context("invalid Apple ES256 private key PEM")?;
    encode(&header, &claims, &key).context("failed to sign Apple client secret JWT")
}

pub fn provider_from_str(raw: &str) -> OauthProvider {
    match raw {
        "google" => OauthProvider::Google,
        "apple" => OauthProvider::Apple,
        "facebook" => OauthProvider::Facebook,
        _ => OauthProvider::Unspecified,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn apple_email_verified_deserializes_from_string_or_bool() {
        let from_str: AppleIdClaims =
            serde_json::from_str(r#"{"sub":"apple-1","email":"a@b.com","email_verified":"true"}"#)
                .expect("from string");
        assert!(from_str.email_verified);

        let from_bool: AppleIdClaims =
            serde_json::from_str(r#"{"sub":"apple-2","email":"a@b.com","email_verified":true}"#)
                .expect("from bool");
        assert!(from_bool.email_verified);
    }
}
