//! Optional WebAuthn / FIDO2 Passkey registration and passwordless login
//! backed by `webauthn-rs` and ephemeral Redis challenge storage.

use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use webauthn_rs::prelude::*;

use crate::config::PasskeyConfig;
use crate::redis_store::RedisStore;

const CHALLENGE_TTL: Duration = Duration::from_secs(300);

#[derive(Serialize, Deserialize)]
struct StoredRegState {
    user_id: Uuid,
    state: PasskeyRegistration,
}

#[derive(Serialize, Deserialize)]
struct StoredAuthState {
    user_id: Option<Uuid>,
    state: PasskeyAuthentication,
}

#[derive(Clone)]
pub struct PasskeyService {
    webauthn: Option<Webauthn>,
}

impl PasskeyService {
    pub fn new(cfg: &PasskeyConfig) -> Result<Self> {
        if !cfg.enabled {
            return Ok(Self { webauthn: None });
        }
        let origin = Url::parse(&cfg.rp_origin).context("invalid WEBAUTHN_RP_ORIGIN URL")?;
        let builder = WebauthnBuilder::new(&cfg.rp_id, &origin)
            .context("invalid WebAuthn RP configuration")?
            .rp_name(&cfg.rp_name);
        let webauthn = builder.build().context("failed to build Webauthn")?;
        Ok(Self {
            webauthn: Some(webauthn),
        })
    }

    fn require(&self) -> Result<&Webauthn> {
        self.webauthn
            .as_ref()
            .ok_or_else(|| anyhow!("passkeys are disabled on this server"))
    }

    pub async fn begin_registration(
        &self,
        redis: &RedisStore,
        user_id: Uuid,
        username: &str,
        display_name: &str,
        existing_credential_ids: Vec<CredentialID>,
    ) -> Result<(String, String)> {
        let webauthn = self.require()?;
        let exclude = (!existing_credential_ids.is_empty()).then_some(existing_credential_ids);
        let (ccr, reg_state) = webauthn
            .start_passkey_registration(user_id, username, display_name, exclude)
            .context("failed to start passkey registration")?;

        let challenge_id = Uuid::new_v4().to_string();
        let stored = serde_json::to_string(&StoredRegState {
            user_id,
            state: reg_state,
        })?;
        redis
            .set_ephemeral(
                &format!("kopuzer:passkey:reg:{challenge_id}"),
                &stored,
                CHALLENGE_TTL,
            )
            .await?;

        let options_json = serde_json::to_string(&ccr)?;
        Ok((challenge_id, options_json))
    }

    pub async fn finish_registration(
        &self,
        redis: &RedisStore,
        expected_user_id: Uuid,
        challenge_id: &str,
        credential_json: &str,
    ) -> Result<Passkey> {
        let webauthn = self.require()?;
        let raw = redis
            .take_ephemeral(&format!("kopuzer:passkey:reg:{challenge_id}"))
            .await?
            .ok_or_else(|| anyhow!("passkey registration challenge expired or invalid"))?;
        let stored: StoredRegState = serde_json::from_str(&raw)?;
        if stored.user_id != expected_user_id {
            bail!("passkey registration challenge does not belong to this user");
        }
        let reg_cred: RegisterPublicKeyCredential =
            serde_json::from_str(credential_json).context("invalid WebAuthn credential JSON")?;
        let passkey = webauthn
            .finish_passkey_registration(&reg_cred, &stored.state)
            .context("WebAuthn passkey registration verification failed")?;
        Ok(passkey)
    }

    pub async fn begin_login(
        &self,
        redis: &RedisStore,
        user_id: Option<Uuid>,
        passkeys: &[Passkey],
    ) -> Result<(String, String)> {
        let webauthn = self.require()?;
        if passkeys.is_empty() {
            bail!("no passkeys registered for this account");
        }
        let (rcr, auth_state) = webauthn
            .start_passkey_authentication(passkeys)
            .context("failed to start passkey authentication")?;

        let challenge_id = Uuid::new_v4().to_string();
        let stored = serde_json::to_string(&StoredAuthState {
            user_id,
            state: auth_state,
        })?;
        redis
            .set_ephemeral(
                &format!("kopuzer:passkey:auth:{challenge_id}"),
                &stored,
                CHALLENGE_TTL,
            )
            .await?;

        let options_json = serde_json::to_string(&rcr)?;
        Ok((challenge_id, options_json))
    }

    pub async fn finish_login(
        &self,
        redis: &RedisStore,
        challenge_id: &str,
        credential_json: &str,
    ) -> Result<(Option<Uuid>, AuthenticationResult)> {
        let webauthn = self.require()?;
        let raw = redis
            .take_ephemeral(&format!("kopuzer:passkey:auth:{challenge_id}"))
            .await?
            .ok_or_else(|| anyhow!("passkey login challenge expired or invalid"))?;
        let stored: StoredAuthState = serde_json::from_str(&raw)?;
        let auth_cred: PublicKeyCredential =
            serde_json::from_str(credential_json).context("invalid WebAuthn assertion JSON")?;
        let auth_result = webauthn
            .finish_passkey_authentication(&auth_cred, &stored.state)
            .context("WebAuthn passkey login verification failed")?;
        Ok((stored.user_id, auth_result))
    }
}
