//! Family and household accounts: shared locker libraries with per-member
//! profiles, roles, single-use invites, and optional parental controls.
//!
//! Each member is a separate Kopuz user account, so E2EE sync favorites and
//! listening history remain isolated per user_id. `profile_name` and
//! `avatar_url` on a membership are family-level display overrides only.

use std::sync::Arc;

use base64::Engine;
use chrono::{DateTime, Timelike, Utc};
use kopuzer_proto::v1::{
    Family, FamilyInvite, FamilyMember, FamilyRole, FamilyTrack, ListFamilyTracksResponse,
    ParentalControls, SetParentalControlsRequest, StreamFamilyTrackRequest, UpdateMemberRequest,
};
use rand::Rng;
use tonic::Status;
use uuid::Uuid;

use crate::config::FamilyConfig;
use crate::db::{
    Database, FAMILY_ROLE_ADULT, FAMILY_ROLE_CHILD, FAMILY_ROLE_OWNER, FamilyDbError,
    FamilyMemberRow, FamilyMemberUpdate, FamilyTrackRow, LockerTrackRow, ParentalControlsRow,
};
use crate::locker::{Locker, TrackChunkStream, track_to_proto};

const INVITE_ALPHABET: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const INVITE_CODE_LEN: usize = 8;
const MAX_FAMILY_NAME_LEN: usize = 100;
const MAX_PROFILE_NAME_LEN: usize = 80;
const MAX_AVATAR_URL_LEN: usize = 512;
const DEFAULT_LIST_LIMIT: u32 = 100;
const MAX_LIST_LIMIT: u32 = 500;
const MINUTES_PER_DAY: u32 = 1440;

#[derive(Clone)]
pub struct FamilyService {
    db: Database,
    locker: Locker,
    config: Arc<FamilyConfig>,
}

impl FamilyService {
    pub fn new(db: Database, locker: Locker, config: FamilyConfig) -> Self {
        Self {
            db,
            locker,
            config: Arc::new(config),
        }
    }

    pub async fn create_family(&self, user_id: Uuid, name: &str) -> Result<Family, Status> {
        let name = validate_family_name(name)?;
        self.db
            .create_family(user_id, &name)
            .await
            .map_err(map_db_error)?;
        self.get_family(user_id).await
    }

    pub async fn get_family(&self, user_id: Uuid) -> Result<Family, Status> {
        let (family, members) = self
            .db
            .get_family_for_user(user_id)
            .await
            .map_err(map_db_error)?
            .ok_or_else(|| Status::not_found("family not found"))?;
        Ok(Family {
            id: family.id.to_string(),
            name: family.name,
            owner_user_id: family.owner_user_id.to_string(),
            members: members.into_iter().map(member_to_proto).collect(),
            created_at_unix_ms: family.created_at.timestamp_millis(),
        })
    }

    pub async fn update_family(&self, user_id: Uuid, name: &str) -> Result<Family, Status> {
        let name = validate_family_name(name)?;
        self.db
            .rename_family(user_id, &name)
            .await
            .map_err(map_db_error)?;
        self.get_family(user_id).await
    }

    pub async fn delete_family(&self, user_id: Uuid) -> Result<(), Status> {
        self.db.delete_family(user_id).await.map_err(map_db_error)
    }

    pub async fn create_invite(&self, user_id: Uuid, role: i32) -> Result<FamilyInvite, Status> {
        let role = parse_invite_role(role)?;
        let ttl_secs = self.config.invite_ttl_secs.min(10 * 365 * 24 * 3600) as i64;
        let expires_at = Utc::now() + chrono::Duration::seconds(ttl_secs);
        for _ in 0..8 {
            let code = generate_invite_code();
            if let Some(row) = self
                .db
                .create_family_invite(user_id, &code, role, expires_at)
                .await
                .map_err(map_db_error)?
            {
                return Ok(FamilyInvite {
                    code: row.code,
                    family_id: row.family_id.to_string(),
                    role: role_to_proto(row.role) as i32,
                    expires_at_unix_ms: row.expires_at.timestamp_millis(),
                });
            }
        }
        Err(Status::internal(
            "failed to allocate a unique family invite code",
        ))
    }

    pub async fn join_family(
        &self,
        user_id: Uuid,
        code: &str,
        profile_name: &str,
    ) -> Result<Family, Status> {
        let code = code.trim().to_ascii_uppercase();
        if code.is_empty() {
            return Err(Status::invalid_argument("invite code is required"));
        }
        let profile_name = validate_profile_name(profile_name)?;
        self.db
            .join_family(user_id, &code, &profile_name, self.config.max_members)
            .await
            .map_err(map_db_error)?;
        self.get_family(user_id).await
    }

    pub async fn leave_family(&self, user_id: Uuid) -> Result<(), Status> {
        self.db.leave_family(user_id).await.map_err(map_db_error)
    }

    pub async fn remove_member(&self, user_id: Uuid, target_user_id: &str) -> Result<(), Status> {
        let target = parse_user_id(target_user_id)?;
        self.db
            .remove_family_member(user_id, target)
            .await
            .map_err(map_db_error)
    }

    pub async fn update_member(
        &self,
        user_id: Uuid,
        req: UpdateMemberRequest,
    ) -> Result<FamilyMember, Status> {
        let target_user_id = if req.user_id.trim().is_empty() {
            user_id
        } else {
            parse_user_id(&req.user_id)?
        };
        let (profile_name, avatar_url) = if req.update_profile {
            (
                validate_profile_name(&req.profile_name)?,
                validate_avatar_url(&req.avatar_url)?,
            )
        } else {
            (String::new(), String::new())
        };
        let role = if req.update_role {
            Some(parse_stored_role(req.role)?)
        } else {
            None
        };
        let update = FamilyMemberUpdate {
            caller_user_id: user_id,
            target_user_id,
            profile_name: &profile_name,
            avatar_url: &avatar_url,
            update_profile: req.update_profile,
            share_locker: req.share_locker,
            update_sharing: req.update_sharing,
            role,
            update_role: req.update_role,
        };
        let row = self
            .db
            .update_family_member(&update)
            .await
            .map_err(map_db_error)?;
        Ok(member_to_proto(row))
    }

    pub async fn set_parental_controls(
        &self,
        user_id: Uuid,
        req: SetParentalControlsRequest,
    ) -> Result<ParentalControls, Status> {
        let target_user_id = parse_user_id(&req.user_id)?;
        validate_parental_controls(
            req.max_track_duration_ms,
            req.allowed_start_minute_utc,
            req.allowed_end_minute_utc,
        )?;
        let max_duration_ms = i64::try_from(req.max_track_duration_ms)
            .map_err(|_| Status::invalid_argument("max_track_duration_ms is too large"))?;
        let row = self
            .db
            .set_parental_controls(
                user_id,
                target_user_id,
                req.allow_explicit,
                max_duration_ms,
                req.allowed_start_minute_utc as i32,
                req.allowed_end_minute_utc as i32,
            )
            .await
            .map_err(map_db_error)?;
        Ok(controls_to_proto(row))
    }

    pub async fn get_parental_controls(
        &self,
        user_id: Uuid,
        target_user_id: &str,
    ) -> Result<ParentalControls, Status> {
        let target_user_id = if target_user_id.trim().is_empty() {
            user_id
        } else {
            parse_user_id(target_user_id)?
        };
        let caller = self
            .db
            .get_family_membership(user_id)
            .await
            .map_err(map_db_error)?
            .ok_or_else(|| Status::not_found("not in a family"))?;
        if target_user_id != user_id
            && caller.role != FAMILY_ROLE_OWNER
            && caller.role != FAMILY_ROLE_ADULT
        {
            return Err(Status::permission_denied(
                "only the owner or an adult can read another member's controls",
            ));
        }
        let target = self
            .db
            .get_family_member_row(caller.family_id, target_user_id)
            .await
            .map_err(map_db_error)?
            .ok_or_else(|| Status::not_found("family member not found"))?;
        if target.role != FAMILY_ROLE_CHILD {
            return Ok(default_controls(target_user_id));
        }
        match self
            .db
            .get_parental_controls(caller.family_id, target_user_id)
            .await
            .map_err(map_db_error)?
        {
            Some(row) => Ok(controls_to_proto(row)),
            None => Ok(default_controls(target_user_id)),
        }
    }

    pub async fn list_family_tracks(
        &self,
        user_id: Uuid,
        limit: u32,
        page_token: &str,
    ) -> Result<ListFamilyTracksResponse, Status> {
        let membership = self
            .db
            .get_family_membership(user_id)
            .await
            .map_err(map_db_error)?
            .ok_or_else(|| Status::not_found("not in a family"))?;
        let controls = if membership.role == FAMILY_ROLE_CHILD {
            self.db
                .get_parental_controls(membership.family_id, user_id)
                .await
                .map_err(map_db_error)?
        } else {
            None
        };
        let exclude_explicit = controls.is_some_and(|c| !c.allow_explicit);
        let limit = if limit == 0 {
            DEFAULT_LIST_LIMIT
        } else {
            limit.min(MAX_LIST_LIMIT)
        };
        let cursor = if page_token.trim().is_empty() {
            None
        } else {
            Some(decode_page_token(page_token)?)
        };
        let fetch = i64::from(limit) + 1;
        let mut rows = self
            .db
            .list_family_locker_tracks(membership.family_id, exclude_explicit, fetch, cursor)
            .await
            .map_err(map_db_error)?;
        let has_more = rows.len() as i64 > i64::from(limit);
        if has_more {
            rows.truncate(limit as usize);
        }
        let next_page_token = if has_more {
            rows.last()
                .map(|row| encode_cursor(row.created_at, row.id))
                .unwrap_or_default()
        } else {
            String::new()
        };
        Ok(ListFamilyTracksResponse {
            tracks: rows.into_iter().map(family_track_to_proto).collect(),
            next_page_token,
        })
    }

    pub async fn stream_family_track(
        &self,
        user_id: Uuid,
        req: StreamFamilyTrackRequest,
    ) -> Result<TrackChunkStream, Status> {
        let track_id = Uuid::parse_str(req.track_id.trim())
            .map_err(|_| Status::invalid_argument("invalid track_id"))?;
        let access = self
            .db
            .get_family_track_access(user_id, track_id)
            .await
            .map_err(map_db_error)?
            .ok_or_else(|| Status::not_found("track not found"))?;
        if access.owner_user_id != user_id && !access.owner_share_locker {
            return Err(Status::not_found("track not found"));
        }

        let controls = if access.caller_role == FAMILY_ROLE_CHILD {
            self.db
                .get_parental_controls(access.caller_family_id, user_id)
                .await
                .map_err(map_db_error)?
        } else {
            None
        };
        if let Some(controls) = controls {
            if !controls.allow_explicit && access.explicit {
                return Err(Status::permission_denied(
                    "explicit tracks are disabled by parental controls",
                ));
            }
            let start = controls.allowed_start_minute_utc.max(0) as u32;
            let end = controls.allowed_end_minute_utc.max(0) as u32;
            if !(start == 0 && end == 0) {
                let now = Utc::now();
                let now_minute = now.hour() * 60 + now.minute();
                if !within_allowed_window(start, end, now_minute) {
                    return Err(Status::permission_denied("outside allowed hours"));
                }
            }
        }

        let stream_req = kopuzer_proto::v1::StreamTrackRequest {
            track_id: access.id.to_string(),
            offset: req.offset,
            length: req.length,
            quality: req.quality,
        };
        self.locker
            .stream_track_for_owner(access.owner_user_id, stream_req)
            .await
    }
}

fn parse_user_id(raw: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(raw.trim()).map_err(|_| Status::invalid_argument("invalid user_id"))
}

fn validate_family_name(raw: &str) -> Result<String, Status> {
    let name = raw.trim();
    if name.is_empty() {
        return Err(Status::invalid_argument("family name must not be empty"));
    }
    if name.chars().any(char::is_control) {
        return Err(Status::invalid_argument(
            "family name must not contain control characters",
        ));
    }
    if name.chars().count() > MAX_FAMILY_NAME_LEN {
        return Err(Status::invalid_argument(format!(
            "family name exceeds {MAX_FAMILY_NAME_LEN} characters"
        )));
    }
    Ok(name.to_string())
}

fn validate_profile_name(raw: &str) -> Result<String, Status> {
    let name = raw.trim();
    if name.chars().any(char::is_control) {
        return Err(Status::invalid_argument(
            "profile_name must not contain control characters",
        ));
    }
    if name.chars().count() > MAX_PROFILE_NAME_LEN {
        return Err(Status::invalid_argument(format!(
            "profile_name exceeds {MAX_PROFILE_NAME_LEN} characters"
        )));
    }
    Ok(name.to_string())
}

fn validate_avatar_url(raw: &str) -> Result<String, Status> {
    let url = raw.trim();
    if url.chars().any(char::is_control) {
        return Err(Status::invalid_argument(
            "avatar_url must not contain control characters",
        ));
    }
    if url.chars().count() > MAX_AVATAR_URL_LEN {
        return Err(Status::invalid_argument(format!(
            "avatar_url exceeds {MAX_AVATAR_URL_LEN} characters"
        )));
    }
    Ok(url.to_string())
}

fn parse_invite_role(raw: i32) -> Result<i16, Status> {
    match FamilyRole::try_from(raw) {
        Ok(FamilyRole::Unspecified | FamilyRole::Owner | FamilyRole::Adult) => {
            Ok(FAMILY_ROLE_ADULT)
        }
        Ok(FamilyRole::Child) => Ok(FAMILY_ROLE_CHILD),
        Err(_) => Err(Status::invalid_argument("unknown family role")),
    }
}

fn parse_stored_role(raw: i32) -> Result<i16, Status> {
    match FamilyRole::try_from(raw) {
        Ok(FamilyRole::Owner) => Ok(FAMILY_ROLE_OWNER),
        Ok(FamilyRole::Adult) => Ok(FAMILY_ROLE_ADULT),
        Ok(FamilyRole::Child) => Ok(FAMILY_ROLE_CHILD),
        Ok(FamilyRole::Unspecified) => Err(Status::invalid_argument(
            "role must be specified when update_role is set",
        )),
        Err(_) => Err(Status::invalid_argument("unknown family role")),
    }
}

fn role_to_proto(role: i16) -> FamilyRole {
    match role {
        FAMILY_ROLE_OWNER => FamilyRole::Owner,
        FAMILY_ROLE_ADULT => FamilyRole::Adult,
        FAMILY_ROLE_CHILD => FamilyRole::Child,
        _ => FamilyRole::Unspecified,
    }
}

fn member_to_proto(row: FamilyMemberRow) -> FamilyMember {
    let avatar_url = if row.avatar_url.is_empty() {
        row.account_avatar_url
    } else {
        row.avatar_url
    };
    FamilyMember {
        user_id: row.user_id.to_string(),
        display_name: row.display_name,
        profile_name: row.profile_name,
        avatar_url,
        role: role_to_proto(row.role) as i32,
        share_locker: row.share_locker,
        joined_at_unix_ms: row.joined_at.timestamp_millis(),
    }
}

fn controls_to_proto(row: ParentalControlsRow) -> ParentalControls {
    ParentalControls {
        user_id: row.user_id.to_string(),
        allow_explicit: row.allow_explicit,
        max_track_duration_ms: row.max_track_duration_ms.max(0) as u64,
        allowed_start_minute_utc: row.allowed_start_minute_utc.max(0) as u32,
        allowed_end_minute_utc: row.allowed_end_minute_utc.max(0) as u32,
        updated_at_unix_ms: row.updated_at.timestamp_millis(),
    }
}

fn default_controls(user_id: Uuid) -> ParentalControls {
    ParentalControls {
        user_id: user_id.to_string(),
        allow_explicit: true,
        max_track_duration_ms: 0,
        allowed_start_minute_utc: 0,
        allowed_end_minute_utc: 0,
        updated_at_unix_ms: 0,
    }
}

fn family_track_to_proto(row: FamilyTrackRow) -> FamilyTrack {
    let owner_display_name = if row.owner_profile_name.is_empty() {
        row.owner_display_name.clone()
    } else {
        row.owner_profile_name.clone()
    };
    let locker_row = LockerTrackRow {
        id: row.id,
        user_id: row.owner_user_id,
        blob_hash: row.blob_hash,
        object_key: row.object_key,
        filename: row.filename,
        title: row.title,
        artist: row.artist,
        album: row.album,
        content_type: row.content_type,
        size_bytes: row.size_bytes,
        sha256: row.sha256,
        track_number: row.track_number,
        explicit: row.explicit,
        created_at: row.created_at,
    };
    FamilyTrack {
        track: Some(track_to_proto(locker_row)),
        owner_user_id: row.owner_user_id.to_string(),
        owner_display_name,
    }
}

fn validate_parental_controls(
    _max_track_duration_ms: u64,
    start: u32,
    end: u32,
) -> Result<(), Status> {
    if start > MINUTES_PER_DAY || end > MINUTES_PER_DAY {
        return Err(Status::invalid_argument(
            "allowed minutes must be between 0 and 1440",
        ));
    }
    if start == end && start != 0 {
        return Err(Status::invalid_argument(
            "allowed_start_minute_utc and allowed_end_minute_utc must differ unless both are 0",
        ));
    }
    Ok(())
}

/// Decides whether `minute` (0..1440 UTC) falls in the allowed window.
/// `0/0` means all day; otherwise windows wrap across midnight when
/// `start > end`, and `end` is exclusive.
fn within_allowed_window(start: u32, end: u32, minute: u32) -> bool {
    if start == 0 && end == 0 {
        return true;
    }
    if start < end {
        minute >= start && minute < end
    } else {
        minute >= start || minute < end
    }
}

fn generate_invite_code() -> String {
    let mut rng = rand::rng();
    (0..INVITE_CODE_LEN)
        .map(|_| {
            let idx = rng.random_range(0..INVITE_ALPHABET.len());
            INVITE_ALPHABET[idx] as char
        })
        .collect()
}

fn encode_cursor(created_at: DateTime<Utc>, id: Uuid) -> String {
    let raw = format!("{}:{}", created_at.timestamp_micros(), id);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw)
}

fn decode_page_token(token: &str) -> Result<(DateTime<Utc>, Uuid), Status> {
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(token.trim())
        .map_err(|_| Status::invalid_argument("invalid page_token"))?;
    let text =
        String::from_utf8(bytes).map_err(|_| Status::invalid_argument("invalid page_token"))?;
    let (micros, id) = text
        .split_once(':')
        .ok_or_else(|| Status::invalid_argument("invalid page_token"))?;
    let micros: i64 = micros
        .parse()
        .map_err(|_| Status::invalid_argument("invalid page_token"))?;
    let created_at = DateTime::<Utc>::from_timestamp_micros(micros)
        .ok_or_else(|| Status::invalid_argument("invalid page_token"))?;
    let id = Uuid::parse_str(id).map_err(|_| Status::invalid_argument("invalid page_token"))?;
    Ok((created_at, id))
}

fn map_db_error(error: FamilyDbError) -> Status {
    match error {
        FamilyDbError::NotInFamily => Status::not_found("not in a family"),
        FamilyDbError::AlreadyInFamily => {
            Status::already_exists("user already belongs to a family")
        }
        FamilyDbError::FamilyNotFound => Status::not_found("family not found"),
        FamilyDbError::MemberNotFound => Status::not_found("family member not found"),
        FamilyDbError::PermissionDenied(message) => Status::permission_denied(message),
        FamilyDbError::InviteNotFound => Status::not_found("invite not found"),
        FamilyDbError::InviteExpired => Status::failed_precondition("invite has expired"),
        FamilyDbError::InviteUsed => Status::failed_precondition("invite has already been used"),
        FamilyDbError::FamilyFull => {
            Status::resource_exhausted("family is at the maximum number of members")
        }
        FamilyDbError::OwnerCannotLeave => Status::failed_precondition(
            "owner must transfer ownership or remove remaining members before leaving",
        ),
        FamilyDbError::RemoveSelf => {
            Status::failed_precondition("use LeaveFamily to remove yourself")
        }
        FamilyDbError::InvalidRole => Status::invalid_argument("invalid family role"),
        FamilyDbError::TooManyInvites => Status::resource_exhausted(
            "family has too many pending invites; wait for some to expire or be used",
        ),
        FamilyDbError::Sqlx(error) => Status::internal(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_family_names() {
        assert_eq!(validate_family_name("  Home  ").unwrap(), "Home");
        assert!(validate_family_name("").is_err());
        assert!(validate_family_name("   ").is_err());
        assert!(validate_family_name(&"x".repeat(MAX_FAMILY_NAME_LEN)).is_ok());
        assert!(validate_family_name(&"x".repeat(MAX_FAMILY_NAME_LEN + 1)).is_err());
        assert!(validate_family_name("bad\nname").is_err());
    }

    #[test]
    fn validates_profile_and_avatar_limits() {
        assert_eq!(validate_profile_name("  Alice  ").unwrap(), "Alice");
        assert_eq!(validate_profile_name("").unwrap(), "");
        assert!(validate_profile_name(&"x".repeat(MAX_PROFILE_NAME_LEN)).is_ok());
        assert!(validate_profile_name(&"x".repeat(MAX_PROFILE_NAME_LEN + 1)).is_err());
        assert!(validate_profile_name("tab\tname").is_err());

        assert_eq!(validate_avatar_url("").unwrap(), "");
        assert!(validate_avatar_url(&"https://x/".repeat(60)).is_err());
        assert!(validate_avatar_url(&"x".repeat(MAX_AVATAR_URL_LEN)).is_ok());
        assert!(validate_avatar_url(&"x".repeat(MAX_AVATAR_URL_LEN + 1)).is_err());
    }

    #[test]
    fn invite_roles_default_to_adult_and_never_owner() {
        assert_eq!(
            parse_invite_role(FamilyRole::Unspecified as i32).unwrap(),
            FAMILY_ROLE_ADULT
        );
        assert_eq!(
            parse_invite_role(FamilyRole::Owner as i32).unwrap(),
            FAMILY_ROLE_ADULT
        );
        assert_eq!(
            parse_invite_role(FamilyRole::Adult as i32).unwrap(),
            FAMILY_ROLE_ADULT
        );
        assert_eq!(
            parse_invite_role(FamilyRole::Child as i32).unwrap(),
            FAMILY_ROLE_CHILD
        );
        assert!(parse_invite_role(99).is_err());
    }

    #[test]
    fn invite_codes_have_expected_shape() {
        for _ in 0..50 {
            let code = generate_invite_code();
            assert_eq!(code.len(), INVITE_CODE_LEN);
            assert!(code.bytes().all(|b| INVITE_ALPHABET.contains(&b)));
        }
    }

    #[test]
    fn allowed_window_handles_all_day_and_wraparound() {
        assert!(within_allowed_window(0, 0, 0));
        assert!(within_allowed_window(0, 0, 1439));
        assert!(within_allowed_window(480, 1020, 480));
        assert!(within_allowed_window(480, 1020, 1019));
        assert!(!within_allowed_window(480, 1020, 1020));
        assert!(!within_allowed_window(480, 1020, 479));
        assert!(within_allowed_window(1320, 360, 1400));
        assert!(within_allowed_window(1320, 360, 0));
        assert!(within_allowed_window(1320, 360, 359));
        assert!(!within_allowed_window(1320, 360, 360));
        assert!(!within_allowed_window(1320, 360, 1000));
    }

    #[test]
    fn validates_parental_control_minutes() {
        assert!(validate_parental_controls(0, 0, 0).is_ok());
        assert!(validate_parental_controls(0, 0, 1440).is_ok());
        assert!(validate_parental_controls(0, 1320, 360).is_ok());
        assert!(validate_parental_controls(0, 60, 60).is_err());
        assert!(validate_parental_controls(0, 1441, 0).is_err());
        assert!(validate_parental_controls(0, 0, 1441).is_err());
    }
}
