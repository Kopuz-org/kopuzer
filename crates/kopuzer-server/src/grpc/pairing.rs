use chrono::Utc;
use kopuzer_proto::v1::pairing_service_server::PairingService;
use kopuzer_proto::v1::{
    CompletePairingRequest, CreatePairingSessionRequest, CreatePairingSessionResponse,
    FetchPairingResultRequest, GetPairingSessionRequest, PairingResult, PairingSession,
    PairingStatus, SubmitNewDeviceRequest,
};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::grpc::AppState;
use crate::pairing::{
    DeviceSubmission, PAIRING_CREATE_LIMIT, PAIRING_CREATE_WINDOW_SECS, PAIRING_MISS_LIMIT,
    PAIRING_MISS_WINDOW_SECS, PairingCompletion, StoredPairingSession, StoredPairingStatus,
    encode_bytes, generate_pairing_code, generate_pairing_token, normalize_pairing_code,
    qr_payload, validate_completion, validate_pairing_token, validate_session_id,
    validate_submission,
};

#[derive(Clone)]
pub struct PairingGrpc {
    state: AppState,
}

impl PairingGrpc {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }

    /// Resolve the session a new device names by token or code. Lookups that
    /// match nothing count against the client IP, and past
    /// `PAIRING_MISS_LIMIT` the IP is refused until the window ends.
    async fn resolve_session_for_device(
        &self,
        ip: &str,
        raw_token: &str,
        raw_code: &str,
    ) -> Result<String, Status> {
        let token = if raw_token.trim().is_empty() {
            None
        } else {
            Some(validate_pairing_token(raw_token).map_err(Status::invalid_argument)?)
        };
        let code = if raw_code.trim().is_empty() {
            None
        } else {
            Some(normalize_pairing_code(raw_code).map_err(Status::invalid_argument)?)
        };
        if token.is_none() && code.is_none() {
            return Err(Status::invalid_argument(
                "pairing_token or pairing_code is required",
            ));
        }
        let misses = self
            .state
            .redis
            .pairing_misses(ip)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        if misses >= PAIRING_MISS_LIMIT {
            self.state.metrics.rate_limit_blocks_total.inc();
            return Err(too_many_misses());
        }
        let resolved = self
            .state
            .redis
            .resolve_pairing_session_id(token.as_deref(), code.as_deref())
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        if let Some(session_id) = resolved {
            return Ok(session_id);
        }
        let misses = self
            .state
            .redis
            .record_pairing_miss(ip, PAIRING_MISS_WINDOW_SECS)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        if misses >= PAIRING_MISS_LIMIT {
            self.state.metrics.rate_limit_blocks_total.inc();
            return Err(too_many_misses());
        }
        Err(Status::not_found(
            "pairing session not found, expired, or already consumed",
        ))
    }
}

#[tonic::async_trait]
impl PairingService for PairingGrpc {
    #[tracing::instrument(skip(self, request))]
    async fn create_pairing_session(
        &self,
        request: Request<CreatePairingSessionRequest>,
    ) -> Result<Response<CreatePairingSessionResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let user_id = auth.user_id.to_string();

        let creations = self
            .state
            .redis
            .record_pairing_creation(&user_id, PAIRING_CREATE_WINDOW_SECS)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        if creations > PAIRING_CREATE_LIMIT {
            return Err(Status::resource_exhausted(
                "too many pairing sessions requested; try again shortly",
            ));
        }

        let ttl_ms = i64::try_from(self.state.config.pairing.ttl.as_millis())
            .unwrap_or(i64::MAX)
            .max(1);
        let now_ms = Utc::now().timestamp_millis();
        let expires_at_unix_ms = now_ms.saturating_add(ttl_ms);
        let session_id = Uuid::new_v4().to_string();

        for _ in 0..5 {
            let pairing_token = generate_pairing_token();
            let pairing_code = generate_pairing_code();
            let session = StoredPairingSession {
                session_id: session_id.clone(),
                user_id: user_id.clone(),
                pairing_token: pairing_token.clone(),
                pairing_code: pairing_code.clone(),
                status: StoredPairingStatus::WaitingForDevice,
                created_at_unix_ms: now_ms,
                expires_at_unix_ms,
                device_name: String::new(),
                device_platform: String::new(),
                device_public_key: None,
                submitted_at_unix_ms: None,
                completed_at_unix_ms: None,
                ciphertext: None,
                nonce: None,
                key_version: 0,
            };
            let created = self
                .state
                .redis
                .create_pairing_session(&session, ttl_ms)
                .await
                .map_err(|e| Status::internal(e.to_string()))?;
            if created {
                self.state.metrics.pairing_sessions_created_total.inc();
                return Ok(Response::new(CreatePairingSessionResponse {
                    session_id: session_id.clone(),
                    qr_payload: qr_payload(&session_id, &pairing_token),
                    pairing_token,
                    pairing_code,
                    expires_at_unix_ms,
                }));
            }
        }
        Err(Status::internal(
            "could not allocate a unique pairing token and code",
        ))
    }

    #[tracing::instrument(skip(self, request))]
    async fn submit_new_device(
        &self,
        request: Request<SubmitNewDeviceRequest>,
    ) -> Result<Response<PairingSession>, Status> {
        let ip = self.state.client_ip(&request);
        let req = request.into_inner();
        let (device_name, device_platform) =
            validate_submission(req.device_name, req.device_platform, &req.public_key)
                .map_err(Status::invalid_argument)?;
        let session_id = self
            .resolve_session_for_device(&ip, &req.pairing_token, &req.pairing_code)
            .await?;
        let now_ms = Utc::now().timestamp_millis();
        let submission = DeviceSubmission {
            device_name,
            device_platform,
            public_key_b64: encode_bytes(&req.public_key),
            submitted_at_unix_ms: now_ms,
        };
        let outcome = self
            .state
            .redis
            .submit_pairing_device(&session_id, &submission)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        match outcome {
            crate::pairing::SubmitOutcome::Updated(session)
            | crate::pairing::SubmitOutcome::Idempotent(session) => {
                let mut response = session_to_proto(&session, now_ms);
                // The new device already knows its own key; non-owner
                // responses omit it.
                response.device_public_key.clear();
                Ok(Response::new(response))
            }
            crate::pairing::SubmitOutcome::Conflict => Err(Status::failed_precondition(
                "pairing session already has a different device key",
            )),
            crate::pairing::SubmitOutcome::NotFound => {
                Err(Status::not_found("pairing session not found or expired"))
            }
            crate::pairing::SubmitOutcome::Expired => {
                Err(Status::failed_precondition("pairing session has expired"))
            }
            crate::pairing::SubmitOutcome::AlreadyCompleted => Err(Status::failed_precondition(
                "pairing session is already completed",
            )),
        }
    }

    #[tracing::instrument(skip(self, request))]
    async fn get_pairing_session(
        &self,
        request: Request<GetPairingSessionRequest>,
    ) -> Result<Response<PairingSession>, Status> {
        let auth = self.state.authenticate(&request)?;
        let session_id = validate_session_id(&request.into_inner().session_id)
            .map_err(Status::invalid_argument)?;
        let session = self
            .state
            .redis
            .get_pairing_session(&session_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("pairing session not found or expired"))?;
        if session.user_id != auth.user_id.to_string() {
            return Err(Status::not_found("pairing session not found"));
        }
        let now_ms = Utc::now().timestamp_millis();
        Ok(Response::new(session_to_proto(&session, now_ms)))
    }

    #[tracing::instrument(skip(self, request))]
    async fn complete_pairing(
        &self,
        request: Request<CompletePairingRequest>,
    ) -> Result<Response<PairingSession>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let session_id = validate_session_id(&req.session_id).map_err(Status::invalid_argument)?;
        validate_completion(&req.ciphertext, &req.nonce).map_err(Status::invalid_argument)?;
        let now_ms = Utc::now().timestamp_millis();
        let completion = PairingCompletion {
            user_id: auth.user_id.to_string(),
            ciphertext_b64: encode_bytes(&req.ciphertext),
            nonce_b64: encode_bytes(&req.nonce),
            key_version: req.key_version,
            completed_at_unix_ms: now_ms,
        };
        let outcome = self
            .state
            .redis
            .complete_pairing_session(&session_id, &completion)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        match outcome {
            crate::pairing::CompleteOutcome::Completed(session) => {
                self.state.metrics.pairing_sessions_completed_total.inc();
                Ok(Response::new(session_to_proto(&session, now_ms)))
            }
            crate::pairing::CompleteOutcome::NotFound
            | crate::pairing::CompleteOutcome::NotOwner => {
                Err(Status::not_found("pairing session not found"))
            }
            crate::pairing::CompleteOutcome::Expired => {
                Err(Status::failed_precondition("pairing session has expired"))
            }
            crate::pairing::CompleteOutcome::AlreadyCompleted => Err(Status::failed_precondition(
                "pairing session is already completed",
            )),
            crate::pairing::CompleteOutcome::DeviceNotReady => Err(Status::failed_precondition(
                "new device has not submitted its public key yet",
            )),
        }
    }

    #[tracing::instrument(skip(self, request))]
    async fn fetch_pairing_result(
        &self,
        request: Request<FetchPairingResultRequest>,
    ) -> Result<Response<PairingResult>, Status> {
        let ip = self.state.client_ip(&request);
        let req = request.into_inner();
        let session_id = self
            .resolve_session_for_device(&ip, &req.pairing_token, &req.pairing_code)
            .await?;
        let now_ms = Utc::now().timestamp_millis();
        let outcome = self
            .state
            .redis
            .fetch_pairing_result(&session_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        match outcome {
            crate::pairing::FetchOutcome::Pending(session) => {
                Ok(Response::new(result_to_proto(&session, now_ms, false)))
            }
            crate::pairing::FetchOutcome::Expired(session) => {
                Ok(Response::new(result_to_proto(&session, now_ms, false)))
            }
            crate::pairing::FetchOutcome::Completed(session) => {
                Ok(Response::new(result_to_proto(&session, now_ms, true)))
            }
            crate::pairing::FetchOutcome::NotFound => Err(Status::not_found(
                "pairing result not found, expired, or already consumed",
            )),
        }
    }
}

fn too_many_misses() -> Status {
    let mut status = Status::resource_exhausted(format!(
        "too many unknown pairing codes from this IP; try again in {PAIRING_MISS_WINDOW_SECS}s"
    ));
    if let Ok(value) = PAIRING_MISS_WINDOW_SECS.to_string().parse() {
        status.metadata_mut().insert("retry-after", value);
    }
    status
}

fn status_to_proto(status: StoredPairingStatus) -> PairingStatus {
    match status {
        StoredPairingStatus::WaitingForDevice => PairingStatus::WaitingForDevice,
        StoredPairingStatus::DeviceReady => PairingStatus::DeviceReady,
        StoredPairingStatus::Completed => PairingStatus::Completed,
        StoredPairingStatus::Expired => PairingStatus::Expired,
    }
}

fn session_to_proto(session: &StoredPairingSession, now_ms: i64) -> PairingSession {
    PairingSession {
        session_id: session.session_id.clone(),
        status: status_to_proto(session.effective_status(now_ms)) as i32,
        created_at_unix_ms: session.created_at_unix_ms,
        expires_at_unix_ms: session.expires_at_unix_ms,
        device_name: session.device_name.clone(),
        device_platform: session.device_platform.clone(),
        device_public_key: session
            .device_public_key
            .as_deref()
            .and_then(|raw| crate::pairing::decode_bytes(raw).ok())
            .unwrap_or_default(),
        submitted_at_unix_ms: session.submitted_at_unix_ms.unwrap_or_default(),
        completed_at_unix_ms: session.completed_at_unix_ms.unwrap_or_default(),
        key_version: session.key_version,
    }
}

fn result_to_proto(
    session: &StoredPairingSession,
    now_ms: i64,
    include_secret: bool,
) -> PairingResult {
    let status = session.effective_status(now_ms);
    let completed = include_secret && status == StoredPairingStatus::Completed;
    PairingResult {
        session_id: session.session_id.clone(),
        status: status_to_proto(status) as i32,
        ciphertext: if completed {
            session
                .ciphertext
                .as_deref()
                .and_then(|raw| crate::pairing::decode_bytes(raw).ok())
                .unwrap_or_default()
        } else {
            Vec::new()
        },
        nonce: if completed {
            session
                .nonce
                .as_deref()
                .and_then(|raw| crate::pairing::decode_bytes(raw).ok())
                .unwrap_or_default()
        } else {
            Vec::new()
        },
        key_version: if completed { session.key_version } else { 0 },
        user_id: if completed {
            session.user_id.clone()
        } else {
            String::new()
        },
        expires_at_unix_ms: session.expires_at_unix_ms,
        device_name: session.device_name.clone(),
        device_platform: session.device_platform.clone(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tonic::metadata::MetadataValue;
    use uuid::Uuid;

    use super::*;
    use crate::auth::mint_access_token;
    use crate::auth::oauth::OAuthVerifier;
    use crate::auth::passkey::PasskeyService;
    use crate::config::{
        BackupConfig, Config, FamilyConfig, JwtConfig, LockerConfig, MetadataConfig, OAuthConfig,
        PairingConfig, PasskeyConfig, RateLimitConfig, ScrobbleConfig, SelfHostConfig,
        SocialConfig, StatsConfig, TelemetryConfig,
    };
    use crate::db::Database;
    use crate::grpc::AppState;
    use crate::locker::Locker;
    use crate::pairing::PAIRING_CODE_ALPHABET;
    use crate::redis_store::{
        RedisStore, pairing_code_key, pairing_miss_key, pairing_session_key, pairing_token_key,
    };
    use crate::self_host::SelfHostLibrary;
    use crate::telemetry::Metrics;

    async fn test_state(ttl: Duration) -> Option<(PairingGrpc, AppState)> {
        let redis = RedisStore::test_redis().await?;
        // Requests without x-forwarded-for share the "unknown" IP; clear its
        // miss counter so earlier runs cannot trip the lookup limit.
        redis
            .test_del(&pairing_miss_key("unknown"))
            .await
            .expect("clear miss counter");
        let config = Config {
            grpc_addr: "127.0.0.1:0".parse().expect("grpc addr"),
            http_addr: "127.0.0.1:0".parse().expect("http addr"),
            database_url: String::new(),
            redis_url: String::new(),
            trust_proxy_headers: true,
            jwt: JwtConfig {
                secret: "0123456789abcdef0123456789abcdef".into(),
                issuer: "kopuzer-test".into(),
                access_ttl: Duration::from_secs(900),
                refresh_ttl: Duration::from_secs(3600),
            },
            rate_limit: RateLimitConfig {
                max_login_attempts: 3,
                cooldown_secs: 3600,
            },
            oauth: OAuthConfig::default(),
            passkey: PasskeyConfig {
                enabled: false,
                rp_id: "localhost".into(),
                rp_origin: "http://localhost:8080".into(),
                rp_name: "Kopuz".into(),
            },
            locker: LockerConfig::for_test(),
            family: FamilyConfig::default(),
            social: SocialConfig {
                now_playing_ttl_secs: 600,
                playlist_share_ttl_secs: 90 * 24 * 60 * 60,
            },
            pairing: PairingConfig { ttl },
            backup: BackupConfig {
                max_bytes: 64 * 1024 * 1024,
                max_per_device: 5,
                max_per_user: 20,
            },
            telemetry: TelemetryConfig {
                otel_enabled: false,
                otlp_endpoint: String::new(),
                service_name: "kopuzer".into(),
                prometheus_metrics_enabled: false,
                json_logs: false,
            },
            stats: StatsConfig {
                recap_share_ttl_secs: 3600,
            },
            self_host: SelfHostConfig {
                music_dir: None,
                scan_on_startup: false,
                rescan_interval_secs: 0,
            },
            metadata: MetadataConfig {
                enabled: false,
                lrclib_base_url: "https://lrclib.net".into(),
                coverart_base_url: "https://coverartarchive.org".into(),
                musicbrainz_base_url: "https://musicbrainz.org".into(),
                user_agent: "kopuzer-test".into(),
                http_timeout: Duration::from_secs(10),
                positive_ttl: Duration::from_secs(3600),
                negative_ttl: Duration::from_secs(300),
            },
            web_player_enabled: true,
            web_player_allowed_origins: vec!["*".into()],
            web_player_dir: std::path::PathBuf::new(),
            scrobble: ScrobbleConfig::default(),
        };
        let library =
            Arc::new(SelfHostLibrary::from_config(&config.self_host).expect("self-host library"));
        let oauth = OAuthVerifier::new(config.oauth.clone()).expect("oauth verifier");
        let passkeys = PasskeyService::new(&config.passkey).expect("passkey service");
        let metrics = Arc::new(Metrics::new().expect("metrics"));
        let db = Database::test_lazy();
        let locker =
            Locker::new(db.clone(), &config.locker, Arc::clone(&metrics)).expect("locker service");
        let family =
            crate::family::FamilyService::new(db.clone(), locker.clone(), config.family.clone());
        let state = AppState {
            config: Arc::new(config),
            db,
            redis,
            oauth,
            passkeys,
            locker,
            family,
            metrics,
            library,
        };
        Some((PairingGrpc::new(state.clone()), state))
    }

    fn authed<T>(state: &AppState, user_id: Uuid, payload: T) -> Request<T> {
        let (token, _) =
            mint_access_token(&state.config.jwt, user_id, "desktop").expect("mint token");
        let mut request = Request::new(payload);
        request.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {token}")).expect("metadata"),
        );
        request
    }

    async fn create(
        grpc: &PairingGrpc,
        state: &AppState,
        user: Uuid,
    ) -> CreatePairingSessionResponse {
        grpc.create_pairing_session(authed(state, user, CreatePairingSessionRequest {}))
            .await
            .expect("create pairing session")
            .into_inner()
    }

    fn submit_request(
        token: &str,
        code: &str,
        name: &str,
        platform: &str,
        key: &[u8],
    ) -> SubmitNewDeviceRequest {
        SubmitNewDeviceRequest {
            pairing_token: token.into(),
            pairing_code: code.into(),
            device_name: name.into(),
            device_platform: platform.into(),
            public_key: key.to_vec(),
        }
    }

    #[tokio::test]
    async fn full_pairing_flow_is_single_use_and_owner_scoped() {
        let Some((grpc, state)) = test_state(Duration::from_secs(120)).await else {
            return;
        };
        let owner = Uuid::new_v4();
        let other = Uuid::new_v4();
        let created = create(&grpc, &state, owner).await;
        assert_eq!(created.pairing_code.len(), 8);
        assert!(
            created
                .pairing_code
                .bytes()
                .all(|b| PAIRING_CODE_ALPHABET.contains(&b))
        );
        assert_eq!(
            created.qr_payload,
            format!(
                "kopuz://pair?session={}&token={}",
                created.session_id, created.pairing_token
            )
        );
        assert!(
            state
                .redis
                .test_ttl_ms(&pairing_session_key(&created.session_id))
                .await
                .unwrap()
                > 0
        );
        assert!(
            state
                .redis
                .test_ttl_ms(&pairing_token_key(&created.pairing_token))
                .await
                .unwrap()
                > 0
        );
        assert!(
            state
                .redis
                .test_ttl_ms(&pairing_code_key(&created.pairing_code))
                .await
                .unwrap()
                > 0
        );

        let waiting = grpc
            .get_pairing_session(authed(
                &state,
                owner,
                GetPairingSessionRequest {
                    session_id: created.session_id.clone(),
                },
            ))
            .await
            .expect("get waiting session")
            .into_inner();
        assert_eq!(waiting.status, PairingStatus::WaitingForDevice as i32);
        assert!(waiting.device_public_key.is_empty());

        // Polling before completion returns status without consuming.
        let pending = grpc
            .fetch_pairing_result(Request::new(FetchPairingResultRequest {
                pairing_token: created.pairing_token.clone(),
                pairing_code: String::new(),
            }))
            .await
            .expect("poll pending")
            .into_inner();
        assert_eq!(pending.status, PairingStatus::WaitingForDevice as i32);
        assert!(pending.ciphertext.is_empty());

        let public_key = vec![7u8; 32];
        let submitted = grpc
            .submit_new_device(Request::new(submit_request(
                "",
                &created.pairing_code.to_ascii_lowercase(),
                "Phone",
                "ios",
                &public_key,
            )))
            .await
            .expect("submit new device")
            .into_inner();
        assert_eq!(submitted.status, PairingStatus::DeviceReady as i32);
        // Non-owner response omits the key.
        assert!(submitted.device_public_key.is_empty());

        // Idempotent retry with the same data succeeds.
        let retried = grpc
            .submit_new_device(Request::new(submit_request(
                &created.pairing_token,
                "",
                "Phone",
                "ios",
                &public_key,
            )))
            .await
            .expect("idempotent submit")
            .into_inner();
        assert_eq!(retried.status, PairingStatus::DeviceReady as i32);

        // A different key cannot take over an already submitted session.
        let conflict = grpc
            .submit_new_device(Request::new(submit_request(
                &created.pairing_token,
                "",
                "Phone",
                "ios",
                &[8u8; 32],
            )))
            .await
            .unwrap_err();
        assert_eq!(conflict.code(), tonic::Code::FailedPrecondition);

        let owner_view = grpc
            .get_pairing_session(authed(
                &state,
                owner,
                GetPairingSessionRequest {
                    session_id: created.session_id.clone(),
                },
            ))
            .await
            .expect("owner get")
            .into_inner();
        assert_eq!(owner_view.status, PairingStatus::DeviceReady as i32);
        assert_eq!(owner_view.device_name, "Phone");
        assert_eq!(owner_view.device_platform, "ios");
        assert_eq!(owner_view.device_public_key, public_key);

        let not_owner_get = grpc
            .get_pairing_session(authed(
                &state,
                other,
                GetPairingSessionRequest {
                    session_id: created.session_id.clone(),
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(not_owner_get.code(), tonic::Code::NotFound);

        let ciphertext = vec![9u8; 96];
        let nonce = vec![3u8; 12];
        let complete_request = CompletePairingRequest {
            session_id: created.session_id.clone(),
            ciphertext: ciphertext.clone(),
            nonce: nonce.clone(),
            key_version: 3,
        };
        let not_owner_complete = grpc
            .complete_pairing(authed(&state, other, complete_request.clone()))
            .await
            .unwrap_err();
        assert_eq!(not_owner_complete.code(), tonic::Code::NotFound);

        let completed = grpc
            .complete_pairing(authed(&state, owner, complete_request))
            .await
            .expect("complete pairing")
            .into_inner();
        assert_eq!(completed.status, PairingStatus::Completed as i32);
        assert_eq!(completed.key_version, 3);

        // Completed sessions cannot be overwritten.
        let overwrite = grpc
            .complete_pairing(authed(
                &state,
                owner,
                CompletePairingRequest {
                    session_id: created.session_id.clone(),
                    ciphertext: vec![1u8; 8],
                    nonce: vec![2u8; 12],
                    key_version: 9,
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(overwrite.code(), tonic::Code::FailedPrecondition);

        let result = grpc
            .fetch_pairing_result(Request::new(FetchPairingResultRequest {
                pairing_token: created.pairing_token.clone(),
                pairing_code: String::new(),
            }))
            .await
            .expect("fetch completed result")
            .into_inner();
        assert_eq!(result.status, PairingStatus::Completed as i32);
        assert_eq!(result.session_id, created.session_id);
        assert_eq!(result.user_id, owner.to_string());
        assert_eq!(result.ciphertext, ciphertext);
        assert_eq!(result.nonce, nonce);
        assert_eq!(result.key_version, 3);

        // Completed result is single-use.
        let second_fetch = grpc
            .fetch_pairing_result(Request::new(FetchPairingResultRequest {
                pairing_token: created.pairing_token.clone(),
                pairing_code: String::new(),
            }))
            .await
            .unwrap_err();
        assert_eq!(second_fetch.code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    async fn wrong_credentials_and_bad_inputs_are_rejected() {
        let Some((grpc, state)) = test_state(Duration::from_secs(120)).await else {
            return;
        };
        let owner = Uuid::new_v4();
        let created = create(&grpc, &state, owner).await;

        let wrong_token = grpc
            .submit_new_device(Request::new(submit_request(
                &"A".repeat(43),
                "",
                "Phone",
                "ios",
                &[1u8; 32],
            )))
            .await
            .unwrap_err();
        assert_eq!(wrong_token.code(), tonic::Code::NotFound);

        let wrong_code = grpc
            .submit_new_device(Request::new(submit_request(
                "", "AAAAAAAA", "Phone", "ios", &[1u8; 32],
            )))
            .await
            .unwrap_err();
        assert_eq!(wrong_code.code(), tonic::Code::NotFound);

        let malformed_code = grpc
            .submit_new_device(Request::new(submit_request(
                "", "BAD-CODE", "Phone", "ios", &[1u8; 32],
            )))
            .await
            .unwrap_err();
        assert_eq!(malformed_code.code(), tonic::Code::InvalidArgument);

        let malformed_token = grpc
            .submit_new_device(Request::new(submit_request(
                "not a token",
                "",
                "Phone",
                "ios",
                &[1u8; 32],
            )))
            .await
            .unwrap_err();
        assert_eq!(malformed_token.code(), tonic::Code::InvalidArgument);

        let empty_key = grpc
            .submit_new_device(Request::new(submit_request(
                &created.pairing_token,
                "",
                "Phone",
                "ios",
                &[],
            )))
            .await
            .unwrap_err();
        assert_eq!(empty_key.code(), tonic::Code::InvalidArgument);

        let oversized_key = grpc
            .submit_new_device(Request::new(submit_request(
                &created.pairing_token,
                "",
                "Phone",
                "ios",
                &vec![1u8; 4097],
            )))
            .await
            .unwrap_err();
        assert_eq!(oversized_key.code(), tonic::Code::InvalidArgument);

        let not_ready = grpc
            .complete_pairing(authed(
                &state,
                owner,
                CompletePairingRequest {
                    session_id: created.session_id.clone(),
                    ciphertext: vec![1u8; 4],
                    nonce: vec![2u8; 12],
                    key_version: 1,
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(not_ready.code(), tonic::Code::FailedPrecondition);

        let empty_ciphertext = grpc
            .complete_pairing(authed(
                &state,
                owner,
                CompletePairingRequest {
                    session_id: created.session_id.clone(),
                    ciphertext: Vec::new(),
                    nonce: vec![2u8; 12],
                    key_version: 1,
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(empty_ciphertext.code(), tonic::Code::InvalidArgument);

        let bad_nonce = grpc
            .complete_pairing(authed(
                &state,
                owner,
                CompletePairingRequest {
                    session_id: created.session_id.clone(),
                    ciphertext: vec![1u8; 4],
                    nonce: vec![0u8; 65],
                    key_version: 1,
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(bad_nonce.code(), tonic::Code::InvalidArgument);

        let wrong_fetch = grpc
            .fetch_pairing_result(Request::new(FetchPairingResultRequest {
                pairing_token: "B".repeat(43),
                pairing_code: String::new(),
            }))
            .await
            .unwrap_err();
        assert_eq!(wrong_fetch.code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    async fn expired_sessions_report_expired_and_reject_writes() {
        let Some((grpc, state)) = test_state(Duration::from_secs(120)).await else {
            return;
        };
        let owner = Uuid::new_v4();
        let created = create(&grpc, &state, owner).await;

        let mut stored = state
            .redis
            .get_pairing_session(&created.session_id)
            .await
            .unwrap()
            .expect("stored session");
        stored.expires_at_unix_ms = Utc::now().timestamp_millis() - 1_000;
        state
            .redis
            .set_ephemeral(
                &pairing_session_key(&created.session_id),
                &serde_json::to_string(&stored).unwrap(),
                Duration::from_secs(60),
            )
            .await
            .unwrap();

        let view = grpc
            .get_pairing_session(authed(
                &state,
                owner,
                GetPairingSessionRequest {
                    session_id: created.session_id.clone(),
                },
            ))
            .await
            .expect("get expired")
            .into_inner();
        assert_eq!(view.status, PairingStatus::Expired as i32);

        let fetched = grpc
            .fetch_pairing_result(Request::new(FetchPairingResultRequest {
                pairing_token: created.pairing_token.clone(),
                pairing_code: String::new(),
            }))
            .await
            .expect("fetch expired")
            .into_inner();
        assert_eq!(fetched.status, PairingStatus::Expired as i32);

        let submit = grpc
            .submit_new_device(Request::new(submit_request(
                &created.pairing_token,
                "",
                "Phone",
                "ios",
                &[1u8; 32],
            )))
            .await
            .unwrap_err();
        assert_eq!(submit.code(), tonic::Code::FailedPrecondition);

        let complete = grpc
            .complete_pairing(authed(
                &state,
                owner,
                CompletePairingRequest {
                    session_id: created.session_id.clone(),
                    ciphertext: vec![1u8; 4],
                    nonce: vec![2u8; 12],
                    key_version: 1,
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(complete.code(), tonic::Code::FailedPrecondition);
    }

    #[tokio::test]
    async fn unknown_codes_are_rate_limited_per_ip() {
        let Some((grpc, state)) = test_state(Duration::from_secs(120)).await else {
            return;
        };
        let ip = format!("198.51.100.{}", rand::random::<u8>());
        state.redis.test_del(&pairing_miss_key(&ip)).await.unwrap();
        let from_ip = |code: &str| {
            let mut request = Request::new(submit_request("", code, "Phone", "android", &[1; 32]));
            request.metadata_mut().insert(
                "x-forwarded-for",
                MetadataValue::try_from(ip.as_str()).unwrap(),
            );
            request
        };
        for _ in 0..PAIRING_MISS_LIMIT - 1 {
            let miss = grpc
                .submit_new_device(from_ip("ZZZZZZZZ"))
                .await
                .unwrap_err();
            assert_eq!(miss.code(), tonic::Code::NotFound);
        }
        let limited = grpc
            .submit_new_device(from_ip("ZZZZZZZZ"))
            .await
            .unwrap_err();
        assert_eq!(limited.code(), tonic::Code::ResourceExhausted);

        // Once blocked, even a valid code is refused from that IP.
        let owner = Uuid::new_v4();
        let created = create(&grpc, &state, owner).await;
        let blocked = grpc
            .submit_new_device(from_ip(&created.pairing_code))
            .await
            .unwrap_err();
        assert_eq!(blocked.code(), tonic::Code::ResourceExhausted);
        // Other clients are unaffected.
        grpc.submit_new_device(Request::new(submit_request(
            "",
            &created.pairing_code,
            "Phone",
            "android",
            &[1; 32],
        )))
        .await
        .expect("other IP submits");
        state.redis.test_del(&pairing_miss_key(&ip)).await.unwrap();
    }

    #[tokio::test]
    async fn pairing_creation_is_rate_limited_per_user() {
        let Some((grpc, state)) = test_state(Duration::from_secs(120)).await else {
            return;
        };
        let user = Uuid::new_v4();
        for _ in 0..PAIRING_CREATE_LIMIT {
            create(&grpc, &state, user).await;
        }
        let limited = grpc
            .create_pairing_session(authed(&state, user, CreatePairingSessionRequest {}))
            .await
            .unwrap_err();
        assert_eq!(limited.code(), tonic::Code::ResourceExhausted);
    }
}
