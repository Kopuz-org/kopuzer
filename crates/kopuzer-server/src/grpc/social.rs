use base64::Engine;
use chrono::{Duration, Utc};
use kopuzer_proto::v1::social_service_server::SocialService;
use kopuzer_proto::v1::{
    CreatePlaylistShareRequest, Friendship, GetNowPlayingRequest, GetPlaylistShareRequest,
    GetPrivacySettingsRequest, ListFriendRequestsRequest, ListFriendRequestsResponse,
    ListFriendsRequest, ListFriendsResponse, ListPublicJamRoomsRequest, ListPublicJamRoomsResponse,
    NowPlaying, PlaylistShare, PlaylistSharePayload, PrivacySettings, ProfileSummary,
    PublicJamRoom, RemoveFriendRequest, RemoveFriendResponse, RespondFriendRequestRequest,
    RevokePlaylistShareRequest, RevokePlaylistShareResponse, SearchProfilesRequest,
    SearchProfilesResponse, SendFriendRequestRequest, UpdateNowPlayingRequest,
    UpdateNowPlayingResponse, UpdatePrivacySettingsRequest,
};
use rand::RngCore;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::db::{
    DbError, FriendshipRow, FriendshipViewRow, NewNowPlaying, NewPlaylistShare, PrivacySettingsRow,
};
use crate::grpc::AppState;

const MAX_NOW_PLAYING_SOURCE: usize = 64;
const MAX_NOW_PLAYING_TRACK_KEY: usize = 512;
const MAX_NOW_PLAYING_TEXT: usize = 512;
const MAX_PLAYLIST_TITLE_CHARS: usize = 200;
const MAX_PLAYLIST_CIPHERTEXT: usize = 2 * 1024 * 1024;
const MAX_PLAYLIST_NONCE: usize = 64;
const MAX_PLAYLIST_SHARE_SECS: i64 = 365 * 24 * 60 * 60;
const DEFAULT_PLAYLIST_SHARE_TTL_SECS: i64 = 90 * 24 * 60 * 60;
const DEFAULT_PUBLIC_JAM_ROOM_LIMIT: u32 = 50;
const MAX_PUBLIC_JAM_ROOM_LIMIT: u32 = 100;
/// Unrevoked, unexpired shares one user may hold; each can carry 2 MiB.
const MAX_ACTIVE_PLAYLIST_SHARES: i64 = 100;
/// Public rooms read from PostgreSQL per page before dropping the ones with
/// no connected members: rooms are never deleted, so most may be idle.
const PUBLIC_JAM_ROOM_CANDIDATES: i64 = 500;

#[derive(Clone)]
pub struct SocialGrpc {
    state: AppState,
}

impl SocialGrpc {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }

    async fn profile_fields(&self, user_id: Uuid) -> Result<(String, String), Status> {
        let user = self
            .state
            .db
            .find_user_by_id(user_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("user not found"))?;
        Ok((user.display_name, user.avatar_url))
    }
}

fn map_db_error(err: DbError) -> Status {
    match err {
        DbError::NotFound => Status::not_found("not found"),
        DbError::NotFoundMessage(message) => Status::not_found(message),
        DbError::InvalidArgument(message) => Status::invalid_argument(message),
        DbError::Conflict(message) => Status::already_exists(message),
        DbError::Precondition(message) => Status::failed_precondition(message),
        DbError::PermissionDenied(message) => Status::permission_denied(message),
        DbError::QuotaExceeded(message) => Status::resource_exhausted(message),
        other => Status::internal(other.to_string()),
    }
}

fn privacy_to_proto(settings: PrivacySettingsRow) -> PrivacySettings {
    PrivacySettings {
        discoverable: settings.discoverable,
        share_now_playing: settings.share_now_playing,
        allow_friend_requests: settings.allow_friend_requests,
    }
}

fn view_to_friendship(row: FriendshipViewRow, status_override: Option<&str>) -> Friendship {
    let status = match status_override {
        Some(status) => status.to_string(),
        None => row.status,
    };
    Friendship {
        user_id: row.other_user_id.to_string(),
        display_name: row.display_name,
        avatar_url: row.avatar_url,
        status,
        requested_by_user_id: row.requested_by.to_string(),
        created_at_unix_ms: row.created_at.timestamp_millis(),
    }
}

fn friendship_from_row(
    row: &FriendshipRow,
    other_user_id: Uuid,
    display_name: String,
    avatar_url: String,
    status: &str,
) -> Friendship {
    Friendship {
        user_id: other_user_id.to_string(),
        display_name,
        avatar_url,
        status: status.to_string(),
        requested_by_user_id: row.requested_by.to_string(),
        created_at_unix_ms: row.created_at.timestamp_millis(),
    }
}

#[derive(Debug)]
struct ValidatedNowPlaying {
    source: String,
    track_key: String,
    title: String,
    artist: String,
    album: String,
    position_ms: i64,
    playing: bool,
}

fn check_field_len(field: &str, value: &str, max: usize) -> Result<(), Status> {
    if value.len() > max {
        return Err(Status::invalid_argument(format!(
            "{field} exceeds {max} bytes"
        )));
    }
    Ok(())
}

fn check_now_playing(req: &UpdateNowPlayingRequest) -> Result<ValidatedNowPlaying, Status> {
    check_field_len("source", &req.source, MAX_NOW_PLAYING_SOURCE)?;
    check_field_len("track_key", &req.track_key, MAX_NOW_PLAYING_TRACK_KEY)?;
    check_field_len("title", &req.title, MAX_NOW_PLAYING_TEXT)?;
    check_field_len("artist", &req.artist, MAX_NOW_PLAYING_TEXT)?;
    check_field_len("album", &req.album, MAX_NOW_PLAYING_TEXT)?;
    if req.position_ms < 0 {
        return Err(Status::invalid_argument("position_ms must be >= 0"));
    }
    Ok(ValidatedNowPlaying {
        source: req.source.clone(),
        track_key: req.track_key.clone(),
        title: req.title.clone(),
        artist: req.artist.clone(),
        album: req.album.clone(),
        position_ms: req.position_ms,
        playing: req.playing,
    })
}

#[derive(Debug)]
struct ValidatedPlaylistShare {
    title: String,
    expires_in_secs: i64,
}

fn check_playlist_share(
    req: &CreatePlaylistShareRequest,
    default_ttl_secs: u64,
) -> Result<ValidatedPlaylistShare, Status> {
    let title = req.title.trim();
    if title.is_empty() {
        return Err(Status::invalid_argument("title must not be empty"));
    }
    if title.chars().count() > MAX_PLAYLIST_TITLE_CHARS {
        return Err(Status::invalid_argument(format!(
            "title exceeds {MAX_PLAYLIST_TITLE_CHARS} characters"
        )));
    }
    if req.ciphertext.is_empty() {
        return Err(Status::invalid_argument("ciphertext must not be empty"));
    }
    if req.ciphertext.len() > MAX_PLAYLIST_CIPHERTEXT {
        return Err(Status::invalid_argument(format!(
            "ciphertext exceeds {MAX_PLAYLIST_CIPHERTEXT} bytes"
        )));
    }
    if req.nonce.len() > MAX_PLAYLIST_NONCE {
        return Err(Status::invalid_argument(format!(
            "nonce exceeds {MAX_PLAYLIST_NONCE} bytes"
        )));
    }
    if req.key_version > i32::MAX as u32 {
        return Err(Status::invalid_argument("key_version is out of range"));
    }
    if req.expires_in_secs < 0 {
        return Err(Status::invalid_argument(
            "expires_in_secs must not be negative",
        ));
    }
    let default_ttl = if default_ttl_secs == 0 {
        DEFAULT_PLAYLIST_SHARE_TTL_SECS
    } else {
        i64::try_from(default_ttl_secs).unwrap_or(i64::MAX)
    };
    let expires_in_secs = if req.expires_in_secs == 0 {
        default_ttl
    } else {
        req.expires_in_secs
    };
    if expires_in_secs > MAX_PLAYLIST_SHARE_SECS {
        return Err(Status::invalid_argument(format!(
            "expires_in_secs exceeds {MAX_PLAYLIST_SHARE_SECS} seconds"
        )));
    }
    Ok(ValidatedPlaylistShare {
        title: title.to_string(),
        expires_in_secs,
    })
}

fn generate_share_token() -> String {
    let mut raw = [0u8; 32];
    rand::rng().fill_bytes(&mut raw);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw)
}

fn public_room_limit(requested: u32) -> i64 {
    let limit = if requested == 0 {
        DEFAULT_PUBLIC_JAM_ROOM_LIMIT
    } else {
        requested
    };
    i64::from(limit.min(MAX_PUBLIC_JAM_ROOM_LIMIT))
}

#[tonic::async_trait]
impl SocialService for SocialGrpc {
    async fn get_privacy_settings(
        &self,
        request: Request<GetPrivacySettingsRequest>,
    ) -> Result<Response<PrivacySettings>, Status> {
        let auth = self.state.authenticate(&request)?;
        let settings = self
            .state
            .db
            .get_privacy_settings(auth.user_id)
            .await
            .map_err(map_db_error)?;
        Ok(Response::new(privacy_to_proto(settings)))
    }

    async fn update_privacy_settings(
        &self,
        request: Request<UpdatePrivacySettingsRequest>,
    ) -> Result<Response<PrivacySettings>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let settings = PrivacySettingsRow {
            discoverable: req.discoverable,
            share_now_playing: req.share_now_playing,
            allow_friend_requests: req.allow_friend_requests,
        };
        let saved = self
            .state
            .db
            .update_privacy_settings(auth.user_id, &settings)
            .await
            .map_err(map_db_error)?;
        Ok(Response::new(privacy_to_proto(saved)))
    }

    async fn search_profiles(
        &self,
        request: Request<SearchProfilesRequest>,
    ) -> Result<Response<SearchProfilesResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let rows = self
            .state
            .db
            .search_discoverable_profiles(auth.user_id, &req.query)
            .await
            .map_err(map_db_error)?;
        Ok(Response::new(SearchProfilesResponse {
            profiles: rows
                .into_iter()
                .map(|row| ProfileSummary {
                    user_id: row.id.to_string(),
                    display_name: row.display_name,
                    avatar_url: row.avatar_url,
                    relationship: row.relationship,
                })
                .collect(),
        }))
    }

    async fn send_friend_request(
        &self,
        request: Request<SendFriendRequestRequest>,
    ) -> Result<Response<Friendship>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let target_id = Uuid::parse_str(req.target_user_id.trim())
            .map_err(|_| Status::invalid_argument("invalid target_user_id"))?;
        let row = self
            .state
            .db
            .send_friend_request(auth.user_id, target_id)
            .await
            .map_err(map_db_error)?;
        let (display_name, avatar_url) = self.profile_fields(target_id).await?;
        Ok(Response::new(friendship_from_row(
            &row,
            target_id,
            display_name,
            avatar_url,
            "pending",
        )))
    }

    async fn respond_friend_request(
        &self,
        request: Request<RespondFriendRequestRequest>,
    ) -> Result<Response<Friendship>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let requester_id = Uuid::parse_str(req.requester_user_id.trim())
            .map_err(|_| Status::invalid_argument("invalid requester_user_id"))?;
        let (row, accepted) = self
            .state
            .db
            .respond_friend_request(auth.user_id, requester_id, req.accept)
            .await
            .map_err(map_db_error)?;
        let (display_name, avatar_url) = self.profile_fields(requester_id).await?;
        let status = if accepted { "accepted" } else { "rejected" };
        Ok(Response::new(friendship_from_row(
            &row,
            requester_id,
            display_name,
            avatar_url,
            status,
        )))
    }

    async fn remove_friend(
        &self,
        request: Request<RemoveFriendRequest>,
    ) -> Result<Response<RemoveFriendResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let friend_id = Uuid::parse_str(req.friend_user_id.trim())
            .map_err(|_| Status::invalid_argument("invalid friend_user_id"))?;
        self.state
            .db
            .remove_friend(auth.user_id, friend_id)
            .await
            .map_err(map_db_error)?;
        Ok(Response::new(RemoveFriendResponse {}))
    }

    async fn list_friends(
        &self,
        request: Request<ListFriendsRequest>,
    ) -> Result<Response<ListFriendsResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let rows = self
            .state
            .db
            .list_friends(auth.user_id)
            .await
            .map_err(map_db_error)?;
        Ok(Response::new(ListFriendsResponse {
            friends: rows
                .into_iter()
                .map(|row| view_to_friendship(row, None))
                .collect(),
        }))
    }

    async fn list_friend_requests(
        &self,
        request: Request<ListFriendRequestsRequest>,
    ) -> Result<Response<ListFriendRequestsResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let (incoming, outgoing) = self
            .state
            .db
            .list_friend_requests(auth.user_id)
            .await
            .map_err(map_db_error)?;
        Ok(Response::new(ListFriendRequestsResponse {
            incoming: incoming
                .into_iter()
                .map(|row| view_to_friendship(row, Some("pending")))
                .collect(),
            outgoing: outgoing
                .into_iter()
                .map(|row| view_to_friendship(row, Some("pending")))
                .collect(),
        }))
    }

    async fn update_now_playing(
        &self,
        request: Request<UpdateNowPlayingRequest>,
    ) -> Result<Response<UpdateNowPlayingResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        if req.clear {
            self.state
                .db
                .clear_now_playing(auth.user_id)
                .await
                .map_err(map_db_error)?;
            return Ok(Response::new(UpdateNowPlayingResponse {}));
        }
        let valid = check_now_playing(&req)?;
        let item = NewNowPlaying {
            source: valid.source,
            track_key: valid.track_key,
            title: valid.title,
            artist: valid.artist,
            album: valid.album,
            position_ms: valid.position_ms,
            playing: valid.playing,
        };
        self.state
            .db
            .set_now_playing(auth.user_id, &item)
            .await
            .map_err(map_db_error)?;
        Ok(Response::new(UpdateNowPlayingResponse {}))
    }

    async fn get_now_playing(
        &self,
        request: Request<GetNowPlayingRequest>,
    ) -> Result<Response<NowPlaying>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let target_id = if req.user_id.trim().is_empty() {
            auth.user_id
        } else {
            Uuid::parse_str(req.user_id.trim())
                .map_err(|_| Status::invalid_argument("invalid user_id"))?
        };
        let row = self
            .state
            .db
            .get_now_playing_for_viewer(
                auth.user_id,
                target_id,
                self.state.config.social.now_playing_ttl_secs,
            )
            .await
            .map_err(map_db_error)?;
        let Some(row) = row else {
            return Ok(Response::new(NowPlaying::default()));
        };
        let display_name = self.profile_fields(row.user_id).await?.0;
        Ok(Response::new(NowPlaying {
            found: true,
            user_id: row.user_id.to_string(),
            display_name,
            source: row.source,
            track_key: row.track_key,
            title: row.title,
            artist: row.artist,
            album: row.album,
            position_ms: row.position_ms,
            playing: row.playing,
            updated_at_unix_ms: row.updated_at.timestamp_millis(),
        }))
    }

    async fn create_playlist_share(
        &self,
        request: Request<CreatePlaylistShareRequest>,
    ) -> Result<Response<PlaylistShare>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let valid = check_playlist_share(&req, self.state.config.social.playlist_share_ttl_secs)?;
        let expires_at = Utc::now() + Duration::seconds(valid.expires_in_secs);
        let token = generate_share_token();
        let row = self
            .state
            .db
            .create_playlist_share(
                &NewPlaylistShare {
                    token: &token,
                    owner_user_id: auth.user_id,
                    title: &valid.title,
                    ciphertext: &req.ciphertext,
                    nonce: &req.nonce,
                    key_version: req.key_version as i32,
                    expires_at,
                },
                MAX_ACTIVE_PLAYLIST_SHARES,
            )
            .await
            .map_err(map_db_error)?;
        Ok(Response::new(PlaylistShare {
            url_path: format!("/s/playlists/{}", row.token),
            token: row.token,
            expires_at_unix_ms: row.expires_at.timestamp_millis(),
        }))
    }

    async fn get_playlist_share(
        &self,
        request: Request<GetPlaylistShareRequest>,
    ) -> Result<Response<PlaylistSharePayload>, Status> {
        let token = request.into_inner().token;
        let token = token.trim();
        if token.is_empty() {
            return Err(Status::not_found("playlist share not found"));
        }
        let row = self
            .state
            .db
            .get_active_playlist_share(token)
            .await
            .map_err(map_db_error)?
            .ok_or_else(|| Status::not_found("playlist share not found"))?;
        Ok(Response::new(PlaylistSharePayload {
            token: row.token,
            title: row.title,
            ciphertext: row.ciphertext,
            nonce: row.nonce,
            key_version: row.key_version as u32,
            created_at_unix_ms: row.created_at.timestamp_millis(),
            expires_at_unix_ms: row.expires_at.timestamp_millis(),
        }))
    }

    async fn revoke_playlist_share(
        &self,
        request: Request<RevokePlaylistShareRequest>,
    ) -> Result<Response<RevokePlaylistShareResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let token = request.into_inner().token;
        let revoked = self
            .state
            .db
            .revoke_playlist_share(token.trim(), auth.user_id)
            .await
            .map_err(map_db_error)?;
        if !revoked {
            return Err(Status::not_found("playlist share not found"));
        }
        Ok(Response::new(RevokePlaylistShareResponse {}))
    }

    async fn list_public_jam_rooms(
        &self,
        request: Request<ListPublicJamRoomsRequest>,
    ) -> Result<Response<ListPublicJamRoomsResponse>, Status> {
        let _auth = self.state.authenticate(&request)?;
        let limit = public_room_limit(request.into_inner().limit);
        // Rooms are never deleted, so list only those with someone connected.
        let candidates = self
            .state
            .db
            .list_public_jam_rooms(PUBLIC_JAM_ROOM_CANDIDATES)
            .await
            .map_err(map_db_error)?;
        let ids: Vec<String> = candidates.iter().map(|row| row.id.to_string()).collect();
        let counts = futures_util::future::join_all(
            ids.iter().map(|id| self.state.redis.jam_member_count(id)),
        )
        .await;
        let mut live = Vec::new();
        for (row, count) in candidates.into_iter().zip(counts) {
            let count = count.map_err(|e| Status::internal(e.to_string()))?;
            if count > 0 {
                live.push((row, count));
            }
            if live.len() as i64 >= limit {
                break;
            }
        }
        Ok(Response::new(ListPublicJamRoomsResponse {
            rooms: live
                .into_iter()
                .map(|(row, count)| PublicJamRoom {
                    member_count: u32::try_from(count).unwrap_or(u32::MAX),
                    room_id: row.id.to_string(),
                    invite_code: row.invite_code,
                    name: row.name,
                    host_user_id: row.host_user_id.to_string(),
                    host_display_name: row.host_display_name,
                    policy: i32::from(row.policy),
                    created_at_unix_ms: row.created_at.timestamp_millis(),
                })
                .collect(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn now_playing_validation_rejects_bad_sizes_and_positions() {
        let valid = UpdateNowPlayingRequest {
            source: "spotify".into(),
            track_key: "track-1".into(),
            title: "Song".into(),
            artist: "Artist".into(),
            album: "Album".into(),
            position_ms: 42,
            playing: true,
            clear: false,
        };
        let checked = check_now_playing(&valid).expect("valid now playing");
        assert_eq!(checked.position_ms, 42);
        assert!(checked.playing);

        let negative = UpdateNowPlayingRequest {
            position_ms: -1,
            ..valid.clone()
        };
        assert_eq!(
            check_now_playing(&negative).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );

        let long_title = UpdateNowPlayingRequest {
            title: "x".repeat(MAX_NOW_PLAYING_TEXT + 1),
            ..valid.clone()
        };
        assert_eq!(
            check_now_playing(&long_title).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );

        let long_source = UpdateNowPlayingRequest {
            source: "x".repeat(MAX_NOW_PLAYING_SOURCE + 1),
            ..valid
        };
        assert_eq!(
            check_now_playing(&long_source).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }

    #[test]
    fn playlist_share_validation_enforces_bounds_and_default_ttl() {
        let base = CreatePlaylistShareRequest {
            title: "Road trip".into(),
            ciphertext: vec![1, 2, 3],
            nonce: vec![4; 12],
            key_version: 1,
            expires_in_secs: 0,
        };
        let checked = check_playlist_share(&base, 0).expect("valid default share");
        assert_eq!(checked.title, "Road trip");
        assert_eq!(checked.expires_in_secs, DEFAULT_PLAYLIST_SHARE_TTL_SECS);

        let checked_custom = check_playlist_share(&base, 3600).expect("valid custom default");
        assert_eq!(checked_custom.expires_in_secs, 3600);

        let explicit = CreatePlaylistShareRequest {
            expires_in_secs: 120,
            ..base.clone()
        };
        assert_eq!(
            check_playlist_share(&explicit, 3600)
                .unwrap()
                .expires_in_secs,
            120
        );

        let mut bad = base.clone();
        bad.title = " ".into();
        assert_eq!(
            check_playlist_share(&bad, 0).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );

        let mut bad = base.clone();
        bad.title = "x".repeat(MAX_PLAYLIST_TITLE_CHARS + 1);
        assert!(check_playlist_share(&bad, 0).is_err());

        let mut bad = base.clone();
        bad.ciphertext = Vec::new();
        assert!(check_playlist_share(&bad, 0).is_err());

        let mut bad = base.clone();
        bad.ciphertext = vec![0; MAX_PLAYLIST_CIPHERTEXT + 1];
        assert!(check_playlist_share(&bad, 0).is_err());

        let mut bad = base.clone();
        bad.nonce = vec![0; MAX_PLAYLIST_NONCE + 1];
        assert!(check_playlist_share(&bad, 0).is_err());

        let mut bad = base.clone();
        bad.expires_in_secs = -1;
        assert!(check_playlist_share(&bad, 0).is_err());

        let mut bad = base.clone();
        bad.expires_in_secs = MAX_PLAYLIST_SHARE_SECS + 1;
        assert!(check_playlist_share(&bad, 0).is_err());

        let mut bad = base;
        bad.key_version = u32::MAX;
        assert!(check_playlist_share(&bad, 0).is_err());
    }

    #[test]
    fn share_tokens_are_url_safe_and_unique() {
        let first = generate_share_token();
        let second = generate_share_token();
        assert_ne!(first, second);
        assert!(first.len() >= 32);
        assert!(
            first
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        );
    }

    #[test]
    fn public_room_limits_default_and_clamp() {
        assert_eq!(public_room_limit(0), 50);
        assert_eq!(public_room_limit(10), 10);
        assert_eq!(public_room_limit(100), 100);
        assert_eq!(public_room_limit(500), 100);
    }
}

#[cfg(test)]
mod integration_tests {
    use super::*;
    use crate::db::tests::test_db;
    use crate::db::{Database, NewPlaylistShare, StoredJamState};

    async fn social_user(db: &Database, display_name: &str) -> Uuid {
        db.create_user_with_password(
            &format!("{}@test.invalid", Uuid::new_v4()),
            "x",
            display_name,
        )
        .await
        .expect("create test user")
        .id
    }

    async fn enable(
        db: &Database,
        user_id: Uuid,
        discoverable: bool,
        share_now_playing: bool,
        allow_friend_requests: bool,
    ) {
        db.update_privacy_settings(
            user_id,
            &PrivacySettingsRow {
                discoverable,
                share_now_playing,
                allow_friend_requests,
            },
        )
        .await
        .expect("update privacy");
    }

    async fn make_friends(db: &Database, a: Uuid, b: Uuid) {
        let a_share = db.get_privacy_settings(a).await.unwrap().share_now_playing;
        let b_share = db.get_privacy_settings(b).await.unwrap().share_now_playing;
        enable(db, a, true, a_share, true).await;
        enable(db, b, true, b_share, true).await;
        db.send_friend_request(a, b).await.expect("send request");
        let (row, accepted) = db.respond_friend_request(b, a, true).await.expect("accept");
        assert!(accepted);
        assert_eq!(row.status, "accepted");
    }

    #[tokio::test]
    async fn privacy_defaults_are_false_and_updates_replace_all_fields() {
        let Some(db) = test_db().await else { return };
        let user = social_user(&db, "Privacy User").await;

        let defaults = db.get_privacy_settings(user).await.unwrap();
        assert!(!defaults.discoverable);
        assert!(!defaults.share_now_playing);
        assert!(!defaults.allow_friend_requests);

        let saved = db
            .update_privacy_settings(
                user,
                &PrivacySettingsRow {
                    discoverable: true,
                    share_now_playing: true,
                    allow_friend_requests: false,
                },
            )
            .await
            .unwrap();
        assert!(saved.discoverable);
        assert!(saved.share_now_playing);
        assert!(!saved.allow_friend_requests);

        let replaced = db
            .update_privacy_settings(
                user,
                &PrivacySettingsRow {
                    discoverable: false,
                    share_now_playing: false,
                    allow_friend_requests: true,
                },
            )
            .await
            .unwrap();
        assert!(!replaced.discoverable);
        assert!(!replaced.share_now_playing);
        assert!(replaced.allow_friend_requests);

        let loaded = db.get_privacy_settings(user).await.unwrap();
        assert_eq!(
            (
                loaded.discoverable,
                loaded.share_now_playing,
                loaded.allow_friend_requests
            ),
            (false, false, true)
        );
    }

    #[tokio::test]
    async fn profile_search_requires_discoverability_and_excludes_caller() {
        let Some(db) = test_db().await else { return };
        let suffix = Uuid::new_v4().to_string();
        let caller = social_user(&db, &format!("Caller {suffix}")).await;
        let hidden = social_user(&db, &format!("Hidden Beta {suffix}")).await;
        let visible = social_user(&db, &format!("Visible Beta {suffix}")).await;
        let visible_email = format!("visible-{suffix}@test.invalid");
        sqlx::query("UPDATE users SET email = $2 WHERE id = $1")
            .bind(visible)
            .bind(&visible_email)
            .execute(db.test_pool())
            .await
            .unwrap();

        enable(&db, caller, true, false, true).await;
        enable(&db, hidden, false, false, false).await;
        enable(&db, visible, true, false, false).await;

        assert!(
            db.search_discoverable_profiles(caller, "   ")
                .await
                .unwrap()
                .is_empty()
        );

        let by_name = db
            .search_discoverable_profiles(caller, &format!("beta {suffix}"))
            .await
            .unwrap();
        assert_eq!(by_name.len(), 1);
        assert_eq!(by_name[0].id, visible);
        assert_eq!(by_name[0].relationship, "none");
        assert!(!by_name.iter().any(|row| row.id == hidden));

        let by_caller_name = db
            .search_discoverable_profiles(caller, &format!("Caller {suffix}"))
            .await
            .unwrap();
        assert!(!by_caller_name.iter().any(|row| row.id == caller));

        let hidden_email = db
            .find_user_by_id(hidden)
            .await
            .unwrap()
            .unwrap()
            .email
            .unwrap();
        assert!(
            db.search_discoverable_profiles(caller, &hidden_email)
                .await
                .unwrap()
                .is_empty()
        );
        let by_email = db
            .search_discoverable_profiles(caller, &visible_email.to_uppercase())
            .await
            .unwrap();
        assert_eq!(by_email.len(), 1);
        assert_eq!(by_email[0].id, visible);

        let literal = db.search_discoverable_profiles(caller, "%").await.unwrap();
        assert!(literal.iter().all(|row| row.id != visible));
    }

    #[tokio::test]
    async fn friend_requests_are_gated_and_lifecycle_works() {
        let Some(db) = test_db().await else { return };
        let suffix = Uuid::new_v4().to_string();
        let alice = social_user(&db, &format!("Alice {suffix}")).await;
        let bob = social_user(&db, &format!("Bob {suffix}")).await;
        let carol = social_user(&db, &format!("Carol {suffix}")).await;

        // Defaults block requests until both discoverability and requests are enabled.
        assert!(matches!(
            db.send_friend_request(alice, bob).await,
            Err(DbError::Precondition(_))
        ));
        enable(&db, bob, true, false, false).await;
        assert!(matches!(
            db.send_friend_request(alice, bob).await,
            Err(DbError::Precondition(_))
        ));
        enable(&db, bob, false, false, true).await;
        assert!(matches!(
            db.send_friend_request(alice, bob).await,
            Err(DbError::Precondition(_))
        ));
        enable(&db, bob, true, false, true).await;

        assert!(matches!(
            db.send_friend_request(alice, alice).await,
            Err(DbError::InvalidArgument(_))
        ));
        assert!(matches!(
            db.send_friend_request(alice, Uuid::new_v4()).await,
            Err(DbError::NotFoundMessage(_))
        ));

        let pending = db.send_friend_request(alice, bob).await.unwrap();
        assert_eq!(pending.status, "pending");
        assert_eq!(pending.requested_by, alice);
        assert!(matches!(
            db.send_friend_request(alice, bob).await,
            Err(DbError::Conflict(_))
        ));

        enable(&db, alice, true, false, true).await;
        assert!(matches!(
            db.send_friend_request(bob, alice).await,
            Err(DbError::Conflict(_))
        ));

        let (alice_incoming, alice_outgoing) = db.list_friend_requests(alice).await.unwrap();
        assert!(alice_incoming.is_empty());
        assert_eq!(alice_outgoing.len(), 1);
        assert_eq!(alice_outgoing[0].other_user_id, bob);
        let (bob_incoming, bob_outgoing) = db.list_friend_requests(bob).await.unwrap();
        assert_eq!(bob_incoming.len(), 1);
        assert_eq!(bob_incoming[0].other_user_id, alice);
        assert!(bob_outgoing.is_empty());
        assert!(db.list_friends(alice).await.unwrap().is_empty());
        assert!(db.list_friends(bob).await.unwrap().is_empty());

        let outgoing_search = db
            .search_discoverable_profiles(alice, &format!("Bob {suffix}"))
            .await
            .unwrap();
        assert_eq!(outgoing_search[0].relationship, "outgoing_request");
        let incoming_search = db
            .search_discoverable_profiles(bob, &format!("Alice {suffix}"))
            .await
            .unwrap();
        assert_eq!(incoming_search[0].relationship, "incoming_request");

        assert!(matches!(
            db.respond_friend_request(alice, bob, true).await,
            Err(DbError::NotFoundMessage(_))
        ));
        assert!(matches!(
            db.respond_friend_request(carol, alice, true).await,
            Err(DbError::NotFoundMessage(_))
        ));

        let (accepted, accepted_flag) = db.respond_friend_request(bob, alice, true).await.unwrap();
        assert!(accepted_flag);
        assert_eq!(accepted.status, "accepted");
        assert!(accepted.responded_at.is_some());
        assert!(matches!(
            db.respond_friend_request(bob, alice, true).await,
            Err(DbError::NotFoundMessage(_))
        ));

        let friends = db.list_friends(alice).await.unwrap();
        assert_eq!(friends.len(), 1);
        assert_eq!(friends[0].other_user_id, bob);
        assert_eq!(friends[0].display_name, format!("Bob {suffix}"));
        assert_eq!(friends[0].status, "accepted");
        let reverse_friends = db.list_friends(bob).await.unwrap();
        assert_eq!(reverse_friends.len(), 1);
        assert_eq!(reverse_friends[0].other_user_id, alice);

        let friend_search = db
            .search_discoverable_profiles(alice, &format!("Bob {suffix}"))
            .await
            .unwrap();
        assert_eq!(friend_search[0].relationship, "friend");

        // Turning discovery off hides the profile from search but keeps the friendship.
        enable(&db, bob, false, false, false).await;
        assert_eq!(db.list_friends(alice).await.unwrap().len(), 1);
        assert!(
            db.search_discoverable_profiles(alice, &format!("Bob {suffix}"))
                .await
                .unwrap()
                .is_empty()
        );
        assert!(db.remove_friend(alice, bob).await.unwrap());
        assert!(!db.remove_friend(alice, bob).await.unwrap());
        assert!(db.list_friends(alice).await.unwrap().is_empty());
        assert!(db.list_friends(bob).await.unwrap().is_empty());

        // Rejection deletes the pending request and reports rejected without persisting it.
        enable(&db, bob, true, false, true).await;
        db.send_friend_request(alice, bob).await.unwrap();
        let (rejected, rejected_flag) = db.respond_friend_request(bob, alice, false).await.unwrap();
        assert!(!rejected_flag);
        assert_eq!(rejected.status, "pending");
        assert!(db.list_friend_requests(alice).await.unwrap().1.is_empty());
        assert!(db.list_friend_requests(bob).await.unwrap().0.is_empty());
        assert!(db.list_friends(alice).await.unwrap().is_empty());
        let after_reject = db
            .search_discoverable_profiles(alice, &format!("Bob {suffix}"))
            .await
            .unwrap();
        assert_eq!(after_reject[0].relationship, "none");
        db.send_friend_request(alice, bob).await.unwrap();
    }

    #[tokio::test]
    async fn now_playing_requires_opt_in_friendship_and_freshness() {
        let Some(db) = test_db().await else { return };
        let suffix = Uuid::new_v4().to_string();
        let alice = social_user(&db, &format!("Alice NP {suffix}")).await;
        let bob = social_user(&db, &format!("Bob NP {suffix}")).await;
        let stranger = social_user(&db, &format!("Stranger NP {suffix}")).await;

        let item = NewNowPlaying {
            source: "spotify".into(),
            track_key: "track-1".into(),
            title: "Song".into(),
            artist: "Artist".into(),
            album: "Album".into(),
            position_ms: 1234,
            playing: true,
        };
        assert!(matches!(
            db.set_now_playing(alice, &item).await,
            Err(DbError::Precondition(_))
        ));
        db.clear_now_playing(alice).await.unwrap();

        enable(&db, alice, true, true, true).await;
        db.set_now_playing(alice, &item).await.unwrap();
        let self_view = db
            .get_now_playing_for_viewer(alice, alice, 600)
            .await
            .unwrap()
            .expect("self now playing");
        assert_eq!(self_view.title, "Song");
        assert_eq!(self_view.position_ms, 1234);
        assert!(self_view.playing);

        assert!(matches!(
            db.get_now_playing_for_viewer(stranger, alice, 600).await,
            Err(DbError::PermissionDenied(_))
        ));
        assert!(matches!(
            db.get_now_playing_for_viewer(bob, alice, 600).await,
            Err(DbError::PermissionDenied(_))
        ));

        make_friends(&db, alice, bob).await;
        let friend_view = db
            .get_now_playing_for_viewer(bob, alice, 600)
            .await
            .unwrap()
            .expect("friend now playing");
        assert_eq!(friend_view.user_id, alice);

        // Revoking sharing visibility at read time hides now playing but keeps the friendship.
        enable(&db, alice, true, false, true).await;
        assert_eq!(db.list_friends(bob).await.unwrap().len(), 1);
        assert!(
            db.get_now_playing_for_viewer(bob, alice, 600)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            db.get_now_playing_for_viewer(alice, alice, 600)
                .await
                .unwrap()
                .is_none()
        );

        enable(&db, alice, true, true, true).await;
        assert!(
            db.get_now_playing_for_viewer(bob, alice, 600)
                .await
                .unwrap()
                .is_some()
        );

        sqlx::query(
            "UPDATE social_now_playing SET updated_at = NOW() - INTERVAL '601 seconds' WHERE user_id = $1",
        )
        .bind(alice)
        .execute(db.test_pool())
        .await
        .unwrap();
        assert!(
            db.get_now_playing_for_viewer(bob, alice, 600)
                .await
                .unwrap()
                .is_none()
        );

        db.set_now_playing(alice, &item).await.unwrap();
        assert!(
            db.get_now_playing_for_viewer(bob, alice, 600)
                .await
                .unwrap()
                .is_some()
        );
        db.clear_now_playing(alice).await.unwrap();
        assert!(
            db.get_now_playing_for_viewer(bob, alice, 600)
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            db.get_now_playing_for_viewer(bob, Uuid::new_v4(), 600)
                .await,
            Err(DbError::NotFoundMessage(_))
        ));
    }

    #[tokio::test]
    async fn active_playlist_shares_are_capped_per_owner() {
        let Some(db) = test_db().await else { return };
        let owner = social_user(&db, "Share Hoarder").await;
        let share = |token: &str, expires_at| {
            (
                token.to_string(),
                NewPlaylistShare {
                    token: "",
                    owner_user_id: owner,
                    title: "Mix",
                    ciphertext: &[1],
                    nonce: &[],
                    key_version: 1,
                    expires_at,
                },
            )
        };
        let mut tokens = Vec::new();
        for _ in 0..2 {
            let (token, mut new) = share(&generate_share_token(), Utc::now() + Duration::hours(1));
            new.token = &token;
            db.create_playlist_share(&new, 2).await.unwrap();
            tokens.push(token);
        }
        let (token, mut new) = share(&generate_share_token(), Utc::now() + Duration::hours(1));
        new.token = &token;
        let err = db.create_playlist_share(&new, 2).await.unwrap_err();
        assert_eq!(map_db_error(err).code(), tonic::Code::ResourceExhausted);

        // Revoking one frees a slot.
        assert!(db.revoke_playlist_share(&tokens[0], owner).await.unwrap());
        db.create_playlist_share(&new, 2).await.unwrap();
    }

    #[tokio::test]
    async fn playlist_shares_are_public_until_revoked_or_expired() {
        let Some(db) = test_db().await else { return };
        let owner = social_user(&db, "Playlist Owner").await;
        let other = social_user(&db, "Playlist Other").await;
        let token = generate_share_token();
        let expires_at = Utc::now() + Duration::hours(1);
        let row = db
            .create_playlist_share(
                &NewPlaylistShare {
                    token: &token,
                    owner_user_id: owner,
                    title: "Road Trip",
                    ciphertext: &[1, 2, 3, 4],
                    nonce: &[5; 12],
                    key_version: 3,
                    expires_at,
                },
                100,
            )
            .await
            .unwrap();
        assert_eq!(row.token, token);
        assert_eq!(row.owner_user_id, owner);
        assert_eq!(row.title, "Road Trip");
        assert_eq!(row.key_version, 3);

        let active = db
            .get_active_playlist_share(&token)
            .await
            .unwrap()
            .expect("active share");
        assert_eq!(active.ciphertext, vec![1, 2, 3, 4]);
        assert_eq!(active.nonce, vec![5; 12]);
        assert_eq!(active.title, "Road Trip");

        assert!(!db.revoke_playlist_share(&token, other).await.unwrap());
        assert!(
            db.get_active_playlist_share(&token)
                .await
                .unwrap()
                .is_some()
        );

        assert!(db.revoke_playlist_share(&token, owner).await.unwrap());
        assert!(
            db.get_active_playlist_share(&token)
                .await
                .unwrap()
                .is_none()
        );
        assert!(!db.revoke_playlist_share(&token, owner).await.unwrap());

        let expired_token = generate_share_token();
        db.create_playlist_share(
            &NewPlaylistShare {
                token: &expired_token,
                owner_user_id: owner,
                title: "Expired",
                ciphertext: &[9, 9],
                nonce: &[1; 12],
                key_version: 1,
                expires_at: Utc::now() - Duration::seconds(5),
            },
            100,
        )
        .await
        .unwrap();
        assert!(
            db.get_active_playlist_share(&expired_token)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            db.get_active_playlist_share("missing-token")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn public_jam_room_listing_only_includes_public_rooms() {
        let Some(db) = test_db().await else { return };
        let suffix = Uuid::new_v4().to_string();
        let host = social_user(&db, &format!("Jam Host {suffix}")).await;
        let state = StoredJamState::default();

        let private = db
            .create_jam_room(
                host,
                &format!("PV{:05}", rand::random::<u32>() % 100000),
                &format!("Private {suffix}"),
                1,
                false,
                &state,
            )
            .await
            .unwrap();
        assert!(!private.is_public);
        let fetched = db.get_jam_room_by_id(private.id).await.unwrap().unwrap();
        assert!(!fetched.is_public);
        let by_code = db
            .get_jam_room_by_code(&private.invite_code.to_lowercase())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(by_code.id, private.id);
        assert!(!by_code.is_public);

        let mut updated_state = state.clone();
        updated_state.rev = 7;
        updated_state.playing = true;
        db.update_jam_room_state(private.id, &updated_state)
            .await
            .unwrap();
        let refreshed = db.get_jam_room_by_id(private.id).await.unwrap().unwrap();
        let stored: StoredJamState = serde_json::from_value(refreshed.state_json).unwrap();
        assert_eq!(stored.rev, 7);
        assert!(stored.playing);

        let public_old = db
            .create_jam_room(
                host,
                &format!("PU{:05}", rand::random::<u32>() % 100000),
                &format!("Public Old {suffix}"),
                2,
                true,
                &state,
            )
            .await
            .unwrap();
        let public_new = db
            .create_jam_room(
                host,
                &format!("PN{:05}", rand::random::<u32>() % 100000),
                &format!("Public New {suffix}"),
                1,
                true,
                &state,
            )
            .await
            .unwrap();
        assert!(public_old.is_public);
        assert!(public_new.is_public);

        sqlx::query(
            "UPDATE jam_rooms SET created_at = NOW() + INTERVAL '30 minutes' WHERE id = $1",
        )
        .bind(public_old.id)
        .execute(db.test_pool())
        .await
        .unwrap();
        sqlx::query("UPDATE jam_rooms SET created_at = NOW() + INTERVAL '1 hour' WHERE id = $1")
            .bind(public_new.id)
            .execute(db.test_pool())
            .await
            .unwrap();

        let listed = db.list_public_jam_rooms(100).await.unwrap();
        assert!(!listed.iter().any(|room| room.id == private.id));
        let new_pos = listed
            .iter()
            .position(|room| room.id == public_new.id)
            .expect("public new room listed");
        let old_pos = listed
            .iter()
            .position(|room| room.id == public_old.id)
            .expect("public old room listed");
        assert!(new_pos < old_pos, "newest public room should come first");
        assert_eq!(
            listed[new_pos].host_display_name,
            format!("Jam Host {suffix}")
        );
        assert_eq!(listed[new_pos].policy, 1);
        assert_eq!(listed[new_pos].invite_code, public_new.invite_code);
        assert_eq!(listed[old_pos].policy, 2);

        let limited = db.list_public_jam_rooms(1).await.unwrap();
        assert_eq!(limited.len(), 1);
        assert_eq!(limited[0].id, public_new.id);
    }
}
