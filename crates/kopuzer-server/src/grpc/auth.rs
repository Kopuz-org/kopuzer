use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use kopuzer_proto::v1::auth_service_server::AuthService;
use kopuzer_proto::v1::{
    AuthResponse, BeginOauthRequest, BeginOauthResponse, BeginPasskeyLoginRequest,
    BeginPasskeyRegistrationRequest, CompleteOauthRequest, DeletePasskeyRequest, DeviceInfo, Empty,
    FinishPasskeyLoginRequest, FinishPasskeyRegistrationRequest, GetAuthProvidersRequest,
    GetAuthProvidersResponse, GetProfileRequest, LinkedIdentity, ListDevicesRequest,
    ListDevicesResponse, ListPasskeysRequest, ListPasskeysResponse, LoginWithPasswordRequest,
    LogoutRequest, OauthProvider, PasskeyChallengeResponse, PasskeyInfo, RefreshTokenRequest,
    RegisterDeviceRequest, RegisterWithPasswordRequest, RevokeDeviceRequest, UserProfile,
};
use tonic::{Request, Response, Status};
use uuid::Uuid;
use webauthn_rs::prelude::{CredentialID, Passkey};

use crate::auth::oauth::provider_from_str;
use crate::auth::{
    generate_refresh_token, hash_password, hash_refresh_token, mint_access_token, verify_password,
};
use crate::db::{DbError, DeviceRow, IdentityRow, PasskeyRow, UserRow};
use crate::grpc::AppState;

const OAUTH_STATE_TTL: Duration = Duration::from_secs(600);

#[derive(Clone)]
pub struct AuthGrpc {
    state: AppState,
}

impl AuthGrpc {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }

    async fn build_auth_response(
        &self,
        user: UserRow,
        device_id: &str,
        device_name: &str,
        device_platform: &str,
        device_public_key: &[u8],
        linked_existing_account: bool,
    ) -> Result<AuthResponse, Status> {
        let resolved_device_id = if device_id.trim().is_empty() {
            Uuid::new_v4().to_string()
        } else {
            device_id.trim().to_string()
        };
        let device = self
            .state
            .db
            .upsert_device(
                user.id,
                &resolved_device_id,
                device_name,
                device_platform,
                device_public_key,
            )
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        let (access_token, access_exp) =
            mint_access_token(&self.state.config.jwt, user.id, &device.id)
                .map_err(|e| Status::internal(e.to_string()))?;

        let (refresh_token, refresh_hash) = generate_refresh_token();
        let refresh_exp = Utc::now()
            + ChronoDuration::seconds(self.state.config.jwt.refresh_ttl.as_secs() as i64);
        self.state
            .db
            .insert_refresh_token(user.id, &device.id, &refresh_hash, refresh_exp)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        let identities = self
            .state
            .db
            .list_identities(user.id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        Ok(AuthResponse {
            access_token,
            access_expires_at_unix: access_exp.timestamp(),
            refresh_token,
            refresh_expires_at_unix: refresh_exp.timestamp(),
            user: Some(user_to_proto(&user, &identities)),
            device: Some(device_to_proto(&device)),
            linked_existing_account,
        })
    }
}

#[tonic::async_trait]
impl AuthService for AuthGrpc {
    async fn get_auth_providers(
        &self,
        _request: Request<GetAuthProvidersRequest>,
    ) -> Result<Response<GetAuthProvidersResponse>, Status> {
        Ok(Response::new(GetAuthProvidersResponse {
            oidc_display_name: self
                .state
                .oauth
                .oidc_display_name()
                .unwrap_or_default()
                .to_string(),
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn register_with_password(
        &self,
        request: Request<RegisterWithPasswordRequest>,
    ) -> Result<Response<AuthResponse>, Status> {
        let ip = self.state.client_ip(&request);
        self.state.enforce_login_rate_limit(&ip).await?;

        let req = request.into_inner();
        let email = req.email.trim();
        if !email.contains('@') || email.len() < 5 {
            return Err(Status::invalid_argument("invalid email address"));
        }
        if req.password.len() < 10 {
            return Err(Status::invalid_argument(
                "password must be at least 10 characters long",
            ));
        }
        let display_name = if req.display_name.trim().is_empty() {
            email.split('@').next().unwrap_or("Kopuz User").to_string()
        } else {
            req.display_name.trim().to_string()
        };

        let hash = hash_password(req.password)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        let user = self
            .state
            .db
            .create_user_with_password(email, &hash, &display_name)
            .await
            .map_err(|err| match err {
                DbError::EmailAlreadyExists => {
                    Status::already_exists("email is already registered")
                }
                other => Status::internal(other.to_string()),
            })?;

        self.state.note_login_success(&ip).await;
        let resp = self
            .build_auth_response(
                user,
                "",
                &req.device_name,
                &req.device_platform,
                &req.device_public_key,
                false,
            )
            .await?;
        Ok(Response::new(resp))
    }

    #[tracing::instrument(skip(self, request))]
    async fn login_with_password(
        &self,
        request: Request<LoginWithPasswordRequest>,
    ) -> Result<Response<AuthResponse>, Status> {
        let ip = self.state.client_ip(&request);
        self.state.enforce_login_rate_limit(&ip).await?;

        let req = request.into_inner();
        let user = self
            .state
            .db
            .find_user_by_email(&req.email)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        let Some(user) = user else {
            return Err(self.state.note_login_failure(&ip).await);
        };
        let Some(stored_hash) = user.password_hash.clone() else {
            return Err(self.state.note_login_failure(&ip).await);
        };

        let valid = verify_password(req.password, stored_hash)
            .await
            .unwrap_or(false);
        if !valid {
            return Err(self.state.note_login_failure(&ip).await);
        }

        self.state.note_login_success(&ip).await;
        let resp = self
            .build_auth_response(
                user,
                &req.device_id,
                &req.device_name,
                &req.device_platform,
                &req.device_public_key,
                false,
            )
            .await?;
        Ok(Response::new(resp))
    }

    #[tracing::instrument(skip(self, request))]
    async fn begin_oauth(
        &self,
        request: Request<BeginOauthRequest>,
    ) -> Result<Response<BeginOauthResponse>, Status> {
        let req = request.into_inner();
        let provider = OauthProvider::try_from(req.provider).unwrap_or(OauthProvider::Unspecified);
        if req.redirect_uri.trim().is_empty() {
            return Err(Status::invalid_argument("redirect_uri is required"));
        }

        let state_token = Uuid::new_v4().to_string();
        let authorization_url = self
            .state
            .oauth
            .build_authorize_url(
                provider,
                &req.redirect_uri,
                &state_token,
                &req.code_challenge,
            )
            .await
            .map_err(|e| Status::failed_precondition(e.to_string()))?;

        self.state
            .redis
            .set_ephemeral(
                &format!("kopuzer:oauth:state:{state_token}"),
                &format!("{}:{}", req.provider, req.redirect_uri),
                OAUTH_STATE_TTL,
            )
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        Ok(Response::new(BeginOauthResponse {
            authorization_url,
            state: state_token,
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn complete_oauth(
        &self,
        request: Request<CompleteOauthRequest>,
    ) -> Result<Response<AuthResponse>, Status> {
        let ip = self.state.client_ip(&request);
        self.state.enforce_login_rate_limit(&ip).await?;

        let req = request.into_inner();
        let provider = OauthProvider::try_from(req.provider).unwrap_or(OauthProvider::Unspecified);

        // If this came from a browser authorization-code flow, validate the CSRF state.
        if !req.code.is_empty() && !req.state.is_empty() {
            let expected = self
                .state
                .redis
                .take_ephemeral(&format!("kopuzer:oauth:state:{}", req.state))
                .await
                .map_err(|e| Status::internal(e.to_string()))?;
            let Some(expected) = expected else {
                return Err(self.state.note_login_failure(&ip).await);
            };
            if !expected.starts_with(&format!("{}:", req.provider)) {
                return Err(self.state.note_login_failure(&ip).await);
            }
        }

        let info = match self
            .state
            .oauth
            .verify(provider, &req.code, &req.redirect_uri, &req.code_verifier)
            .await
        {
            Ok(info) => info,
            Err(error) => {
                tracing::warn!(%error, "OAuth verification failed");
                return Err(self.state.note_login_failure(&ip).await);
            }
        };

        let (user, linked_existing) = self
            .state
            .db
            .resolve_or_link_oauth_user(&info)
            .await
            .map_err(|err| match err {
                DbError::UnverifiedEmailConflict => Status::failed_precondition(err.to_string()),
                other => Status::internal(other.to_string()),
            })?;

        self.state.note_login_success(&ip).await;
        let resp = self
            .build_auth_response(
                user,
                &req.device_id,
                &req.device_name,
                &req.device_platform,
                &req.device_public_key,
                linked_existing,
            )
            .await?;
        Ok(Response::new(resp))
    }

    #[tracing::instrument(skip(self, request))]
    async fn begin_passkey_registration(
        &self,
        request: Request<BeginPasskeyRegistrationRequest>,
    ) -> Result<Response<PasskeyChallengeResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let user = self
            .state
            .db
            .find_user_by_id(auth.user_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("user not found"))?;
        let existing = self
            .state
            .db
            .list_passkeys_for_user(user.id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        let exclude: Vec<CredentialID> = existing
            .into_iter()
            .map(|p| CredentialID::from(p.credential_id))
            .collect();

        let username = user.email.as_deref().unwrap_or(&user.display_name);
        let (challenge_id, options_json) = self
            .state
            .passkeys
            .begin_registration(
                &self.state.redis,
                user.id,
                username,
                &user.display_name,
                exclude,
            )
            .await
            .map_err(|e| Status::failed_precondition(e.to_string()))?;

        Ok(Response::new(PasskeyChallengeResponse {
            challenge_id,
            options_json,
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn finish_passkey_registration(
        &self,
        request: Request<FinishPasskeyRegistrationRequest>,
    ) -> Result<Response<PasskeyInfo>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let passkey = self
            .state
            .passkeys
            .finish_registration(
                &self.state.redis,
                auth.user_id,
                &req.challenge_id,
                &req.credential_json,
            )
            .await
            .map_err(|e| Status::invalid_argument(e.to_string()))?;

        let cred_id: Vec<u8> = passkey.cred_id().as_slice().to_vec();
        let passkey_json =
            serde_json::to_value(&passkey).map_err(|e| Status::internal(e.to_string()))?;
        let name = if req.passkey_name.trim().is_empty() {
            "Passkey"
        } else {
            req.passkey_name.trim()
        };

        let row = self
            .state
            .db
            .insert_passkey(auth.user_id, &cred_id, name, &passkey_json)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        Ok(Response::new(passkey_to_proto(&row)))
    }

    #[tracing::instrument(skip(self, request))]
    async fn begin_passkey_login(
        &self,
        request: Request<BeginPasskeyLoginRequest>,
    ) -> Result<Response<PasskeyChallengeResponse>, Status> {
        let ip = self.state.client_ip(&request);
        self.state.enforce_login_rate_limit(&ip).await?;

        let req = request.into_inner();
        let email = req.email.trim();
        if email.is_empty() {
            return Err(Status::invalid_argument(
                "email is required to start passkey login",
            ));
        }

        let Some(user) = self
            .state
            .db
            .find_user_by_email(email)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
        else {
            return Err(self.state.note_login_failure(&ip).await);
        };

        let rows = self
            .state
            .db
            .list_passkeys_for_user(user.id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        let passkeys: Vec<Passkey> = rows
            .into_iter()
            .filter_map(|r| serde_json::from_value(r.passkey_json).ok())
            .collect();

        let (challenge_id, options_json) = self
            .state
            .passkeys
            .begin_login(&self.state.redis, Some(user.id), &passkeys)
            .await
            .map_err(|e| Status::failed_precondition(e.to_string()))?;

        Ok(Response::new(PasskeyChallengeResponse {
            challenge_id,
            options_json,
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn finish_passkey_login(
        &self,
        request: Request<FinishPasskeyLoginRequest>,
    ) -> Result<Response<AuthResponse>, Status> {
        let ip = self.state.client_ip(&request);
        self.state.enforce_login_rate_limit(&ip).await?;

        let req = request.into_inner();
        let (stored_user_id, auth_result) = match self
            .state
            .passkeys
            .finish_login(&self.state.redis, &req.challenge_id, &req.credential_json)
            .await
        {
            Ok(res) => res,
            Err(error) => {
                tracing::warn!(%error, "passkey login verification failed");
                return Err(self.state.note_login_failure(&ip).await);
            }
        };

        let row = self
            .state
            .db
            .find_passkey_by_credential_id(auth_result.cred_id().as_slice())
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::unauthenticated("unknown passkey credential"))?;

        if let Some(expected_uid) = stored_user_id
            && expected_uid != row.user_id
        {
            return Err(self.state.note_login_failure(&ip).await);
        }

        if let Ok(mut passkey) = serde_json::from_value::<Passkey>(row.passkey_json.clone()) {
            passkey.update_credential(&auth_result);
            if let Ok(updated_json) = serde_json::to_value(&passkey) {
                let _ = self
                    .state
                    .db
                    .update_passkey_used(row.id, &updated_json)
                    .await;
            }
        }

        let user = self
            .state
            .db
            .find_user_by_id(row.user_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("user not found"))?;

        self.state.note_login_success(&ip).await;
        let resp = self
            .build_auth_response(
                user,
                &req.device_id,
                &req.device_name,
                &req.device_platform,
                &req.device_public_key,
                false,
            )
            .await?;
        Ok(Response::new(resp))
    }

    async fn list_passkeys(
        &self,
        request: Request<ListPasskeysRequest>,
    ) -> Result<Response<ListPasskeysResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let rows = self
            .state
            .db
            .list_passkeys_for_user(auth.user_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(ListPasskeysResponse {
            passkeys: rows.iter().map(passkey_to_proto).collect(),
        }))
    }

    async fn delete_passkey(
        &self,
        request: Request<DeletePasskeyRequest>,
    ) -> Result<Response<Empty>, Status> {
        let auth = self.state.authenticate(&request)?;
        let passkey_id = Uuid::parse_str(&request.into_inner().passkey_id)
            .map_err(|_| Status::invalid_argument("invalid passkey_id"))?;
        let deleted = self
            .state
            .db
            .delete_passkey(auth.user_id, passkey_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        if !deleted {
            return Err(Status::not_found("passkey not found"));
        }
        Ok(Response::new(Empty {}))
    }

    #[tracing::instrument(skip(self, request))]
    async fn refresh_token(
        &self,
        request: Request<RefreshTokenRequest>,
    ) -> Result<Response<AuthResponse>, Status> {
        let req = request.into_inner();
        if req.refresh_token.trim().is_empty() {
            return Err(Status::invalid_argument("refresh_token is required"));
        }
        let hash = hash_refresh_token(&req.refresh_token);
        let Some(token_row) = self
            .state
            .db
            .consume_refresh_token(&hash)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
        else {
            return Err(Status::unauthenticated("invalid or expired refresh token"));
        };

        let user = self
            .state
            .db
            .find_user_by_id(token_row.user_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::unauthenticated("user not found"))?;

        let resp = self
            .build_auth_response(user, &token_row.device_id, "", "", &[], false)
            .await?;
        Ok(Response::new(resp))
    }

    async fn logout(&self, request: Request<LogoutRequest>) -> Result<Response<Empty>, Status> {
        let req = request.into_inner();
        if !req.refresh_token.trim().is_empty() {
            let hash = hash_refresh_token(&req.refresh_token);
            let _ = self.state.db.revoke_refresh_token(&hash).await;
        }
        Ok(Response::new(Empty {}))
    }

    async fn get_profile(
        &self,
        request: Request<GetProfileRequest>,
    ) -> Result<Response<UserProfile>, Status> {
        let auth = self.state.authenticate(&request)?;
        let user = self
            .state
            .db
            .find_user_by_id(auth.user_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("user not found"))?;
        let identities = self
            .state
            .db
            .list_identities(auth.user_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(user_to_proto(&user, &identities)))
    }

    async fn register_device(
        &self,
        request: Request<RegisterDeviceRequest>,
    ) -> Result<Response<DeviceInfo>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let device_id = if req.device_id.trim().is_empty() {
            auth.device_id
        } else {
            req.device_id.trim().to_string()
        };
        let row = self
            .state
            .db
            .upsert_device(
                auth.user_id,
                &device_id,
                &req.name,
                &req.platform,
                &req.public_key,
            )
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(device_to_proto(&row)))
    }

    async fn list_devices(
        &self,
        request: Request<ListDevicesRequest>,
    ) -> Result<Response<ListDevicesResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let devices = self
            .state
            .db
            .list_devices(auth.user_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(ListDevicesResponse {
            devices: devices.iter().map(device_to_proto).collect(),
        }))
    }

    async fn revoke_device(
        &self,
        request: Request<RevokeDeviceRequest>,
    ) -> Result<Response<Empty>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        if req.device_id.trim().is_empty() {
            return Err(Status::invalid_argument("device_id is required"));
        }
        self.state
            .db
            .revoke_device(auth.user_id, req.device_id.trim())
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        let _ = self
            .state
            .redis
            .remove_online_device(&auth.user_id.to_string(), req.device_id.trim())
            .await;
        Ok(Response::new(Empty {}))
    }
}

fn user_to_proto(user: &UserRow, identities: &[IdentityRow]) -> UserProfile {
    UserProfile {
        user_id: user.id.to_string(),
        email: user.email.clone().unwrap_or_default(),
        email_verified: user.email_verified,
        display_name: user.display_name.clone(),
        avatar_url: user.avatar_url.clone(),
        has_password: user.password_hash.is_some(),
        linked_identities: identities
            .iter()
            .map(|id| LinkedIdentity {
                provider: provider_from_str(&id.provider) as i32,
                email: id.email.clone().unwrap_or_default(),
                email_verified: id.email_verified,
                linked_at_unix: id.linked_at.timestamp(),
            })
            .collect(),
        created_at_unix: user.created_at.timestamp(),
    }
}

fn device_to_proto(device: &DeviceRow) -> DeviceInfo {
    DeviceInfo {
        device_id: device.id.clone(),
        name: device.name.clone(),
        platform: device.platform.clone(),
        public_key: device.public_key.clone(),
        created_at_unix: device.created_at.timestamp(),
        last_seen_at_unix: device.last_seen_at.timestamp(),
    }
}

fn passkey_to_proto(passkey: &PasskeyRow) -> PasskeyInfo {
    PasskeyInfo {
        id: passkey.id.to_string(),
        name: passkey.name.clone(),
        created_at_unix: passkey.created_at.timestamp(),
        last_used_at_unix: passkey
            .last_used_at
            .map(|t| t.timestamp())
            .unwrap_or_default(),
    }
}
