//! Sign-in against one self-hosted OpenID Connect issuer (Authentik, Keycloak,
//! ...) with the authorization-code flow.
//! Verified email addresses are returned in [`OAuthUserInfo`] so the DB layer
//! can safely link cross-service logins onto a single account.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{DecodingKey, Validation, decode, decode_header};
use kopuzer_proto::v1::OauthProvider;
use serde::Deserialize;
use tokio::sync::RwLock;

use crate::config::{OAuthConfig, OidcOAuthConfig};
use crate::db::OAuthUserInfo;

const JWKS_CACHE_TTL: Duration = Duration::from_secs(3600);

#[derive(Clone)]
pub struct OAuthVerifier {
    http: reqwest::Client,
    config: OAuthConfig,
    jwks_cache: Arc<RwLock<HashMap<String, (Instant, JwkSet)>>>,
    discovery_cache: Arc<RwLock<Option<(Instant, OidcDiscovery)>>>,
}

#[derive(Debug, Clone, Deserialize)]
struct OidcDiscovery {
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    jwks_uri: String,
}

#[derive(Debug, Deserialize)]
struct OidcIdClaims {
    sub: String,
    email: Option<String>,
    #[serde(default, deserialize_with = "deserialize_bool_or_string")]
    email_verified: bool,
    name: Option<String>,
    preferred_username: Option<String>,
    picture: Option<String>,
}

#[derive(Debug, Deserialize)]
struct OidcTokenResponse {
    id_token: Option<String>,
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
            discovery_cache: Arc::new(RwLock::new(None)),
        })
    }

    /// Button label of the configured OIDC issuer, if there is one.
    pub fn oidc_display_name(&self) -> Option<&str> {
        self.config.oidc.as_ref().map(|c| c.display_name.as_str())
    }

    pub async fn build_authorize_url(
        &self,
        provider: OauthProvider,
        redirect_uri: &str,
        state: &str,
        code_challenge: &str,
    ) -> Result<String> {
        match provider {
            OauthProvider::Oidc => {
                let cfg = self.oidc_config()?;
                let discovery = self.discover(cfg).await?;
                let mut url = url::Url::parse(&discovery.authorization_endpoint)?;
                {
                    let mut q = url.query_pairs_mut();
                    q.append_pair("client_id", &cfg.client_id)
                        .append_pair("redirect_uri", redirect_uri)
                        .append_pair("response_type", "code")
                        .append_pair("scope", "openid email profile")
                        .append_pair("state", state);
                    if !code_challenge.is_empty() {
                        q.append_pair("code_challenge", code_challenge)
                            .append_pair("code_challenge_method", "S256");
                    }
                }
                Ok(url.to_string())
            }
            OauthProvider::Unspecified => bail!("unspecified OAuth provider"),
        }
    }

    pub async fn verify(
        &self,
        provider: OauthProvider,
        code: &str,
        redirect_uri: &str,
        code_verifier: &str,
    ) -> Result<OAuthUserInfo> {
        match provider {
            OauthProvider::Oidc => {
                let cfg = self.oidc_config()?;
                self.verify_oidc(cfg, code, redirect_uri, code_verifier)
                    .await
            }
            OauthProvider::Unspecified => bail!("unspecified OAuth provider"),
        }
    }

    fn oidc_config(&self) -> Result<&OidcOAuthConfig> {
        self.config
            .oidc
            .as_ref()
            .ok_or_else(|| anyhow!("OIDC is not configured"))
    }

    async fn discover(&self, cfg: &OidcOAuthConfig) -> Result<OidcDiscovery> {
        if let Some((fetched_at, discovery)) = self.discovery_cache.read().await.as_ref()
            && fetched_at.elapsed() < JWKS_CACHE_TTL
        {
            return Ok(discovery.clone());
        }
        let issuer = cfg.issuer_url.trim_end_matches('/');
        let discovery: OidcDiscovery = self
            .http
            .get(format!("{issuer}/.well-known/openid-configuration"))
            .send()
            .await
            .context("OIDC discovery request failed")?
            .error_for_status()
            .context("OIDC discovery rejected")?
            .json()
            .await
            .context("invalid OIDC discovery document")?;
        if discovery.issuer.trim_end_matches('/') != issuer {
            bail!("OIDC discovery issuer does not match OAUTH_OIDC_ISSUER_URL");
        }
        *self.discovery_cache.write().await = Some((Instant::now(), discovery.clone()));
        Ok(discovery)
    }

    /// Code flow only: a bare ID token from a client is not accepted.
    async fn verify_oidc(
        &self,
        cfg: &OidcOAuthConfig,
        code: &str,
        redirect_uri: &str,
        code_verifier: &str,
    ) -> Result<OAuthUserInfo> {
        if code.is_empty() {
            bail!("OIDC login requires an authorization code");
        }
        let discovery = self.discover(cfg).await?;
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
            .post(&discovery.token_endpoint)
            .form(&form)
            .send()
            .await
            .context("OIDC token exchange request failed")?
            .error_for_status()
            .context("OIDC token exchange rejected")?
            .json()
            .await
            .context("invalid OIDC token response")?;
        let id_token = resp
            .id_token
            .ok_or_else(|| anyhow!("OIDC token response missing id_token"))?;

        let claims: OidcIdClaims = self
            .verify_oidc_jwt(
                &id_token,
                &discovery.jwks_uri,
                &[discovery.issuer.as_str()],
                std::slice::from_ref(&cfg.client_id),
            )
            .await?;

        Ok(OAuthUserInfo {
            provider: "oidc",
            subject: claims.sub,
            email: claims.email,
            email_verified: claims.email_verified,
            display_name: claims.name.or(claims.preferred_username),
            avatar_url: claims.picture,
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

pub fn provider_from_str(raw: &str) -> OauthProvider {
    match raw {
        "oidc" => OauthProvider::Oidc,
        _ => OauthProvider::Unspecified,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn email_verified_deserializes_from_string_or_bool() {
        let from_str: OidcIdClaims =
            serde_json::from_str(r#"{"sub":"user-1","email":"a@b.com","email_verified":"true"}"#)
                .expect("from string");
        assert!(from_str.email_verified);

        let from_bool: OidcIdClaims =
            serde_json::from_str(r#"{"sub":"user-2","email":"a@b.com","email_verified":true}"#)
                .expect("from bool");
        assert!(from_bool.email_verified);
    }

    async fn mock_issuer() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let issuer = format!("http://{}", listener.local_addr().expect("addr"));
        let document = serde_json::json!({
            "issuer": format!("{issuer}/"),
            "authorization_endpoint": format!("{issuer}/authorize"),
            "token_endpoint": format!("{issuer}/token"),
            "jwks_uri": format!("{issuer}/jwks"),
        });
        let app = axum::Router::new().route(
            "/.well-known/openid-configuration",
            axum::routing::get(move || async move { axum::Json(document) }),
        );
        tokio::spawn(async move { axum::serve(listener, app).await });
        issuer
    }

    #[tokio::test]
    async fn oidc_authorize_url_comes_from_discovery() {
        let issuer = mock_issuer().await;
        let verifier = OAuthVerifier::new(OAuthConfig {
            oidc: Some(OidcOAuthConfig {
                issuer_url: issuer.clone(),
                client_id: "oidc-client".into(),
                client_secret: String::new(),
                display_name: "Authentik".into(),
            }),
        })
        .expect("verifier");

        assert_eq!(verifier.oidc_display_name(), Some("Authentik"));
        let url = verifier
            .build_authorize_url(OauthProvider::Oidc, "http://127.0.0.1:1/callback", "s", "c")
            .await
            .expect("authorize url");
        assert!(url.starts_with(&format!("{issuer}/authorize?client_id=oidc-client&")));
        assert!(url.contains("code_challenge=c&code_challenge_method=S256"));
    }
}
