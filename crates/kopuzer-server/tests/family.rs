use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use chrono::Timelike;
use futures_util::{StreamExt, stream};
use kopuzer_proto::v1::{
    FamilyRole, SetParentalControlsRequest, StreamFamilyTrackRequest, StreamQuality,
    UpdateMemberRequest, UploadTrackMeta,
};
use kopuzer_server::config::{FamilyConfig, LockerConfig, LockerStorageBackend, TranscodeConfig};
use kopuzer_server::db::Database;
use kopuzer_server::family::FamilyService;
use kopuzer_server::locker::Locker;
use kopuzer_server::telemetry::Metrics;
use tonic::{Code, Status};
use uuid::Uuid;

struct TestEnv {
    db: Database,
    locker: Locker,
    family: FamilyService,
    root: PathBuf,
}

impl TestEnv {
    async fn cleanup(self) {
        let _ = tokio::fs::remove_dir_all(&self.root).await;
    }

    async fn user(&self) -> Uuid {
        self.user_named("Test Member").await
    }

    async fn user_named(&self, display_name: &str) -> Uuid {
        self.db
            .create_user_with_password(
                &format!("{}@family-test.invalid", Uuid::new_v4()),
                "x",
                display_name,
            )
            .await
            .expect("create test user")
            .id
    }
}

async fn setup_with(max_members: u32, invite_ttl_secs: u64) -> Option<TestEnv> {
    let url = std::env::var("KOPUZER_TEST_DATABASE_URL").ok()?;
    let db = Database::connect(&url)
        .await
        .expect("connect test database");
    db.migrate().await.expect("migrate test database");
    let root = std::env::temp_dir().join(format!("kopuzer-family-it-{}", Uuid::new_v4()));
    let data_dir = root.join("data");
    let tmp_dir = root.join("tmp");
    let transcode = TranscodeConfig {
        enabled: true,
        ffmpeg_path: "ffmpeg".to_string(),
        cache_dir: data_dir.join("transcodes"),
        cache_max_bytes: 256 * 1024 * 1024,
        timeout: Duration::from_secs(30),
        max_concurrent: 2,
    };
    let locker_config = LockerConfig {
        backend: LockerStorageBackend::Local,
        data_dir,
        tmp_dir,
        max_track_bytes: 1024 * 1024,
        quota_bytes: 10 * 1024 * 1024,
        s3: None,
        transcode,
    };
    let metrics = Arc::new(Metrics::new().expect("metrics"));
    let locker = Locker::new(db.clone(), &locker_config, metrics).expect("locker");
    let family = FamilyService::new(
        db.clone(),
        locker.clone(),
        FamilyConfig {
            max_members,
            invite_ttl_secs,
        },
    );
    Some(TestEnv {
        db,
        locker,
        family,
        root,
    })
}

async fn setup() -> Option<TestEnv> {
    setup_with(3, 3600).await
}

fn unique_bytes(len: usize) -> Vec<u8> {
    let seed = *Uuid::new_v4().as_bytes();
    (0..len)
        .map(|i| seed[i % seed.len()] ^ (i as u8).wrapping_mul(31))
        .collect()
}

fn ffmpeg_available() -> bool {
    std::process::Command::new("ffmpeg")
        .arg("-version")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

/// Builds a small, valid mono 16-bit PCM WAV used to exercise transcoding.
fn wav_pcm() -> Vec<u8> {
    let seed = *Uuid::new_v4().as_bytes();
    let sample_rate: u32 = 16_000;
    let channels: u16 = 1;
    let bits_per_sample: u16 = 16;
    let samples: u32 = 8_000 + u32::from(seed[2]) * 4;
    let data_len = samples * u32::from(channels) * u32::from(bits_per_sample / 8);
    let mut out = Vec::with_capacity(44 + data_len as usize);
    out.extend_from_slice(b"RIFF");
    out.extend_from_slice(&(36 + data_len).to_le_bytes());
    out.extend_from_slice(b"WAVE");
    out.extend_from_slice(b"fmt ");
    out.extend_from_slice(&16u32.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&channels.to_le_bytes());
    out.extend_from_slice(&sample_rate.to_le_bytes());
    let byte_rate = sample_rate * u32::from(channels) * u32::from(bits_per_sample / 8);
    out.extend_from_slice(&byte_rate.to_le_bytes());
    let block_align = channels * (bits_per_sample / 8);
    out.extend_from_slice(&block_align.to_le_bytes());
    out.extend_from_slice(&bits_per_sample.to_le_bytes());
    out.extend_from_slice(b"data");
    out.extend_from_slice(&data_len.to_le_bytes());
    let frequency = 220.0 + f32::from(seed[0]) * 3.0;
    let phase = f32::from(seed[1]) / 255.0 * std::f32::consts::TAU;
    for i in 0..samples {
        let t = i as f32 / sample_rate as f32;
        let sample = ((t * frequency * std::f32::consts::TAU + phase).sin() * 12_000.0) as i16;
        out.extend_from_slice(&sample.to_le_bytes());
    }
    out
}

async fn upload(
    locker: &Locker,
    user: Uuid,
    filename: &str,
    data: &[u8],
    explicit: bool,
) -> kopuzer_proto::v1::LockerTrack {
    let meta = UploadTrackMeta {
        filename: filename.to_string(),
        title: filename.to_string(),
        artist: "Artist".to_string(),
        album: "Album".to_string(),
        explicit,
        ..Default::default()
    };
    let chunks: Vec<Result<Vec<u8>, Status>> = data.chunks(13).map(|c| Ok(c.to_vec())).collect();
    locker
        .upload_track(user, meta, stream::iter(chunks))
        .await
        .expect("upload track")
}

async fn collect_family_stream(
    family: &FamilyService,
    user: Uuid,
    req: StreamFamilyTrackRequest,
) -> Result<Vec<u8>, Status> {
    let mut stream = family.stream_family_track(user, req).await?;
    let mut data = Vec::new();
    while let Some(chunk) = stream.next().await {
        data.extend_from_slice(&chunk?.data);
    }
    Ok(data)
}

async fn add_member(
    env: &TestEnv,
    family: &FamilyService,
    owner: Uuid,
    role: FamilyRole,
    profile_name: &str,
) -> Uuid {
    let invite = family
        .create_invite(owner, role as i32)
        .await
        .expect("create invite");
    let member = env.user().await;
    family
        .join_family(member, &invite.code, profile_name)
        .await
        .expect("join family");
    member
}

#[tokio::test]
async fn create_get_rename_delete_and_one_family_per_user() {
    let Some(env) = setup().await else {
        return;
    };
    let owner = env.user_named("Owner Name").await;

    assert_eq!(
        env.family.get_family(owner).await.unwrap_err().code(),
        Code::NotFound
    );
    assert_eq!(
        env.family
            .create_family(owner, "  ")
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );

    let created = env.family.create_family(owner, "  Home  ").await.unwrap();
    assert_eq!(created.name, "Home");
    assert_eq!(created.owner_user_id, owner.to_string());
    assert_eq!(created.members.len(), 1);
    assert_eq!(created.members[0].role, FamilyRole::Owner as i32);
    assert!(!created.members[0].share_locker);
    assert_eq!(created.members[0].display_name, "Owner Name");

    assert_eq!(
        env.family
            .create_family(owner, "Second")
            .await
            .unwrap_err()
            .code(),
        Code::AlreadyExists
    );

    let fetched = env.family.get_family(owner).await.unwrap();
    assert_eq!(fetched.id, created.id);

    let renamed = env.family.update_family(owner, "Our House").await.unwrap();
    assert_eq!(renamed.name, "Our House");

    env.family.delete_family(owner).await.unwrap();
    assert_eq!(
        env.family.get_family(owner).await.unwrap_err().code(),
        Code::NotFound
    );
    // The user can create a new family after deletion.
    env.family.create_family(owner, "Fresh").await.unwrap();
    env.cleanup().await;
}

#[tokio::test]
async fn rename_requires_owner_or_adult_but_delete_is_owner_only() {
    let Some(env) = setup().await else {
        return;
    };
    let owner = env.user().await;
    env.family.create_family(owner, "Home").await.unwrap();
    let child = add_member(&env, &env.family, owner, FamilyRole::Child, "Kid").await;

    let invite = env
        .family
        .create_invite(owner, FamilyRole::Adult as i32)
        .await
        .unwrap();
    let adult = env.user().await;
    env.family
        .join_family(adult, &invite.code, "Grown Up")
        .await
        .unwrap();

    assert_eq!(
        env.family
            .update_family(child, "Kid Rename")
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        env.family
            .update_family(adult, "Adult Rename")
            .await
            .unwrap()
            .name,
        "Adult Rename"
    );
    assert_eq!(
        env.family.delete_family(adult).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    env.family.delete_family(owner).await.unwrap();
    env.cleanup().await;
}

#[tokio::test]
async fn invites_are_single_use_role_controlled_and_concurrent_joins_succeed_once() {
    let Some(env) = setup().await else {
        return;
    };
    let owner = env.user().await;
    env.family.create_family(owner, "Home").await.unwrap();

    // Child invites are allowed; owner role is coerced to adult.
    let child_invite = env
        .family
        .create_invite(owner, FamilyRole::Child as i32)
        .await
        .unwrap();
    assert_eq!(child_invite.role, FamilyRole::Child as i32);
    assert_eq!(child_invite.code.len(), 8);
    let owner_role_invite = env
        .family
        .create_invite(owner, FamilyRole::Owner as i32)
        .await
        .unwrap();
    assert_eq!(owner_role_invite.role, FamilyRole::Adult as i32);
    assert_eq!(
        env.family
            .create_invite(owner, 99)
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );

    let child = env.user().await;
    let joined = env
        .family
        .join_family(child, &child_invite.code, "Kid")
        .await
        .unwrap();
    let child_member = joined
        .members
        .iter()
        .find(|m| m.user_id == child.to_string())
        .unwrap();
    assert_eq!(child_member.role, FamilyRole::Child as i32);
    assert_eq!(child_member.profile_name, "Kid");

    // Single-use: reuse fails and does not consume anything else.
    let other = env.user().await;
    assert_eq!(
        env.family
            .join_family(other, &child_invite.code, "")
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    // Child cannot create invites.
    assert_eq!(
        env.family
            .create_invite(child, FamilyRole::Adult as i32)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    // Already in a family cannot join another.
    let owner_invite = env
        .family
        .create_invite(owner, FamilyRole::Adult as i32)
        .await
        .unwrap();
    assert_eq!(
        env.family
            .join_family(child, &owner_invite.code, "")
            .await
            .unwrap_err()
            .code(),
        Code::AlreadyExists
    );
    assert_eq!(
        env.family
            .join_family(other, "NOSUCH99", "")
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );

    // Concurrent joins with one code: only one succeeds.
    let concurrent_invite = env
        .family
        .create_invite(owner, FamilyRole::Adult as i32)
        .await
        .unwrap();
    let a = env.user().await;
    let b = env.user().await;
    let (left, right) = tokio::join!(
        env.family.join_family(a, &concurrent_invite.code, ""),
        env.family.join_family(b, &concurrent_invite.code, "")
    );
    assert_eq!(
        [left.is_ok(), right.is_ok()]
            .iter()
            .filter(|ok| **ok)
            .count(),
        1
    );
    env.cleanup().await;
}

#[tokio::test]
async fn enforces_max_members_and_invite_expiry() {
    let Some(env) = setup_with(3, 3600).await else {
        return;
    };
    let owner = env.user().await;
    env.family.create_family(owner, "Packed").await.unwrap();
    add_member(&env, &env.family, owner, FamilyRole::Adult, "Two").await;
    add_member(&env, &env.family, owner, FamilyRole::Adult, "Three").await;

    let fourth_invite = env
        .family
        .create_invite(owner, FamilyRole::Adult as i32)
        .await
        .unwrap();
    let fourth = env.user().await;
    assert_eq!(
        env.family
            .join_family(fourth, &fourth_invite.code, "")
            .await
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );
    env.cleanup().await;

    let Some(env) = setup_with(5, 0).await else {
        return;
    };
    let owner = env.user().await;
    env.family.create_family(owner, "Expiring").await.unwrap();
    let invite = env
        .family
        .create_invite(owner, FamilyRole::Adult as i32)
        .await
        .unwrap();
    let joiner = env.user().await;
    assert_eq!(
        env.family
            .join_family(joiner, &invite.code, "")
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    env.cleanup().await;
}

#[tokio::test]
async fn ownership_transfer_and_member_management_rules() {
    let Some(env) = setup().await else {
        return;
    };
    let owner = env.user().await;
    env.family.create_family(owner, "Home").await.unwrap();
    let adult = add_member(&env, &env.family, owner, FamilyRole::Adult, "Adult").await;
    let child = add_member(&env, &env.family, owner, FamilyRole::Child, "Child").await;

    // Only the owner changes roles.
    let err = env
        .family
        .update_member(
            adult,
            UpdateMemberRequest {
                user_id: child.to_string(),
                role: FamilyRole::Adult as i32,
                update_role: true,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);

    let promoted = env
        .family
        .update_member(
            owner,
            UpdateMemberRequest {
                user_id: child.to_string(),
                role: FamilyRole::Adult as i32,
                update_role: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(promoted.role, FamilyRole::Adult as i32);

    let demoted = env
        .family
        .update_member(
            owner,
            UpdateMemberRequest {
                user_id: child.to_string(),
                role: FamilyRole::Child as i32,
                update_role: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(demoted.role, FamilyRole::Child as i32);

    // Transferring ownership requires an adult target.
    let err = env
        .family
        .update_member(
            owner,
            UpdateMemberRequest {
                user_id: child.to_string(),
                role: FamilyRole::Owner as i32,
                update_role: true,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);

    let new_owner = env
        .family
        .update_member(
            owner,
            UpdateMemberRequest {
                user_id: adult.to_string(),
                role: FamilyRole::Owner as i32,
                update_role: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(new_owner.role, FamilyRole::Owner as i32);
    let family = env.family.get_family(owner).await.unwrap();
    assert_eq!(family.owner_user_id, adult.to_string());
    let old_owner = family
        .members
        .iter()
        .find(|m| m.user_id == owner.to_string())
        .unwrap();
    assert_eq!(old_owner.role, FamilyRole::Adult as i32);

    // Old owner can no longer delete; new owner can.
    assert_eq!(
        env.family.delete_family(owner).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    env.family.delete_family(adult).await.unwrap();
    env.cleanup().await;
}

#[tokio::test]
async fn member_profiles_and_sharing_updates_are_scoped() {
    let Some(env) = setup().await else {
        return;
    };
    let owner = env.user_named("Owner").await;
    env.family.create_family(owner, "Home").await.unwrap();
    let adult = add_member(&env, &env.family, owner, FamilyRole::Adult, "Initial").await;

    let updated = env
        .family
        .update_member(
            adult,
            UpdateMemberRequest {
                user_id: "".into(),
                profile_name: "  My Profile  ".into(),
                avatar_url: "https://example.invalid/a.png".into(),
                update_profile: true,
                share_locker: true,
                update_sharing: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.profile_name, "My Profile");
    assert_eq!(updated.avatar_url, "https://example.invalid/a.png");
    assert!(updated.share_locker);

    // An adult cannot edit another member's profile or sharing.
    let err = env
        .family
        .update_member(
            adult,
            UpdateMemberRequest {
                user_id: owner.to_string(),
                profile_name: "Hacked".into(),
                update_profile: true,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    let err = env
        .family
        .update_member(
            adult,
            UpdateMemberRequest {
                user_id: owner.to_string(),
                share_locker: true,
                update_sharing: true,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);

    // Owner can edit a non-owner's profile.
    let by_owner = env
        .family
        .update_member(
            owner,
            UpdateMemberRequest {
                user_id: adult.to_string(),
                profile_name: "Renamed".into(),
                avatar_url: "".into(),
                update_profile: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(by_owner.profile_name, "Renamed");
    // Cleared avatar override falls back to the account avatar (empty here).
    assert_eq!(by_owner.avatar_url, "");

    let err = env
        .family
        .update_member(
            owner,
            UpdateMemberRequest {
                user_id: adult.to_string(),
                profile_name: "x".repeat(81),
                update_profile: true,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let err = env
        .family
        .update_member(
            owner,
            UpdateMemberRequest {
                user_id: adult.to_string(),
                avatar_url: "x".repeat(513),
                update_profile: true,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    env.family.delete_family(owner).await.unwrap();
    env.cleanup().await;
}

#[tokio::test]
async fn leave_and_remove_follow_ownership_rules() {
    let Some(env) = setup().await else {
        return;
    };
    let owner = env.user().await;
    env.family.create_family(owner, "Home").await.unwrap();
    let adult = add_member(&env, &env.family, owner, FamilyRole::Adult, "Adult").await;
    let child = add_member(&env, &env.family, owner, FamilyRole::Child, "Child").await;

    // Owner cannot leave while other members remain.
    assert_eq!(
        env.family.leave_family(owner).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    // Non-owner can leave.
    env.family.leave_family(child).await.unwrap();
    let family = env.family.get_family(owner).await.unwrap();
    assert_eq!(family.members.len(), 2);

    // Adults cannot remove the owner; children cannot remove anyone.
    assert_eq!(
        env.family
            .remove_member(adult, &owner.to_string())
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        env.family
            .remove_member(owner, &owner.to_string())
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    let child2 = add_member(&env, &env.family, owner, FamilyRole::Child, "Child 2").await;
    assert_eq!(
        env.family
            .remove_member(child2, &adult.to_string())
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    // Owner can remove non-owners; removing a non-member is not found.
    env.family
        .remove_member(owner, &child2.to_string())
        .await
        .unwrap();
    assert_eq!(
        env.family
            .remove_member(owner, &child2.to_string())
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    env.family
        .remove_member(owner, &adult.to_string())
        .await
        .unwrap();

    // Last member (owner) leaving deletes the family.
    env.family.leave_family(owner).await.unwrap();
    assert_eq!(
        env.family.get_family(owner).await.unwrap_err().code(),
        Code::NotFound
    );
    assert_eq!(
        env.family.leave_family(owner).await.unwrap_err().code(),
        Code::NotFound
    );
    env.cleanup().await;
}

#[tokio::test]
async fn family_library_lists_only_shared_tracks_with_pagination() {
    let Some(env) = setup_with(6, 3600).await else {
        return;
    };
    let owner = env.user_named("Owner Account").await;
    let other = env.user().await;
    env.family.create_family(owner, "Home").await.unwrap();
    let adult = add_member(&env, &env.family, owner, FamilyRole::Adult, "").await;

    let owner_track_1 = upload(&env.locker, owner, "o1.flac", &unique_bytes(20), false).await;
    let owner_track_2 = upload(&env.locker, owner, "o2.flac", &unique_bytes(21), false).await;
    let adult_track = upload(&env.locker, adult, "a1.flac", &unique_bytes(22), false).await;
    upload(&env.locker, other, "x.flac", &unique_bytes(23), false).await;

    // Nothing is shared by default, so the family library is empty.
    assert!(
        env.family
            .list_family_tracks(adult, 0, "")
            .await
            .unwrap()
            .tracks
            .is_empty()
    );

    // Owner shares their locker; own tracks appear only when share_locker is true.
    env.family
        .update_member(
            owner,
            UpdateMemberRequest {
                user_id: owner.to_string(),
                profile_name: "Dad".into(),
                update_profile: true,
                share_locker: true,
                update_sharing: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let listed = env.family.list_family_tracks(adult, 0, "").await.unwrap();
    let ids: Vec<String> = listed
        .tracks
        .iter()
        .map(|t| t.track.as_ref().unwrap().id.clone())
        .collect();
    assert_eq!(
        ids,
        vec![owner_track_2.id.clone(), owner_track_1.id.clone()]
    );
    assert!(
        listed
            .tracks
            .iter()
            .all(|t| t.owner_user_id == owner.to_string())
    );
    assert!(listed.tracks.iter().all(|t| t.owner_display_name == "Dad"));

    // Adult's own shared track also shows up, newest first.
    env.family
        .update_member(
            adult,
            UpdateMemberRequest {
                share_locker: true,
                update_sharing: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let listed = env.family.list_family_tracks(adult, 0, "").await.unwrap();
    assert_eq!(listed.tracks.len(), 3);
    assert_eq!(listed.tracks[0].track.as_ref().unwrap().id, adult_track.id);
    // profile fallback to account display_name when override is empty.
    assert_eq!(listed.tracks[0].owner_display_name, "Test Member");

    // Pagination with limit 2 walks all three tracks without duplicates.
    let mut seen = Vec::new();
    let mut token = String::new();
    for _ in 0..4 {
        let page = env
            .family
            .list_family_tracks(adult, 2, &token)
            .await
            .unwrap();
        assert!(page.tracks.len() <= 2);
        for track in &page.tracks {
            seen.push(track.track.as_ref().unwrap().id.clone());
        }
        token = page.next_page_token;
        if token.is_empty() {
            break;
        }
    }
    assert_eq!(seen.len(), 3);
    assert_eq!(
        seen.iter().collect::<std::collections::HashSet<_>>().len(),
        3
    );
    assert!(token.is_empty());
    assert_eq!(
        env.family
            .list_family_tracks(adult, 10, "garbage!")
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    // A non-family user gets NOT_FOUND.
    assert_eq!(
        env.family
            .list_family_tracks(other, 0, "")
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    env.cleanup().await;
}

#[tokio::test]
async fn family_streams_own_and_shared_tracks_with_ranges() {
    let Some(env) = setup().await else {
        return;
    };
    let owner = env.user().await;
    let other = env.user().await;
    env.family.create_family(owner, "Home").await.unwrap();
    let adult = add_member(&env, &env.family, owner, FamilyRole::Adult, "Adult").await;
    let data = wav_pcm();
    let track = upload(&env.locker, owner, "shared.wav", &data, false).await;

    // Unshared: even a family member gets NOT_FOUND through the family API.
    assert_eq!(
        collect_family_stream(
            &env.family,
            adult,
            StreamFamilyTrackRequest {
                track_id: track.id.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );
    // Owner can always stream their own track through the family API.
    let own = collect_family_stream(
        &env.family,
        owner,
        StreamFamilyTrackRequest {
            track_id: track.id.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(own, data);

    env.family
        .update_member(
            owner,
            UpdateMemberRequest {
                share_locker: true,
                update_sharing: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let shared = collect_family_stream(
        &env.family,
        adult,
        StreamFamilyTrackRequest {
            track_id: track.id.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(shared, data);

    let range = collect_family_stream(
        &env.family,
        adult,
        StreamFamilyTrackRequest {
            track_id: track.id.clone(),
            offset: 200,
            length: 300,
            quality: StreamQuality::Original as i32,
        },
    )
    .await
    .unwrap();
    assert_eq!(range, data[200..500]);

    assert_eq!(
        collect_family_stream(
            &env.family,
            adult,
            StreamFamilyTrackRequest {
                track_id: track.id.clone(),
                offset: data.len() as u64 + 1,
                ..Default::default()
            },
        )
        .await
        .unwrap_err()
        .code(),
        Code::OutOfRange
    );
    if ffmpeg_available() {
        let transcoded = collect_family_stream(
            &env.family,
            adult,
            StreamFamilyTrackRequest {
                track_id: track.id.clone(),
                quality: StreamQuality::Opus128 as i32,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(transcoded.starts_with(b"OggS"));
    }
    // Non-member cannot stream a shared track.
    assert_eq!(
        collect_family_stream(
            &env.family,
            other,
            StreamFamilyTrackRequest {
                track_id: track.id.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );
    assert_eq!(
        collect_family_stream(
            &env.family,
            adult,
            StreamFamilyTrackRequest {
                track_id: "not-a-uuid".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    env.cleanup().await;
}

#[tokio::test]
async fn parental_controls_filter_explicit_tracks_and_gate_streams() {
    let Some(env) = setup_with(6, 3600).await else {
        return;
    };
    let owner = env.user().await;
    env.family.create_family(owner, "Home").await.unwrap();
    let adult = add_member(&env, &env.family, owner, FamilyRole::Adult, "Adult").await;
    let child = add_member(&env, &env.family, owner, FamilyRole::Child, "Child").await;
    env.family
        .update_member(
            owner,
            UpdateMemberRequest {
                share_locker: true,
                update_sharing: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let clean = upload(&env.locker, owner, "clean.flac", &unique_bytes(64), false).await;
    let explicit = upload(&env.locker, owner, "explicit.flac", &unique_bytes(64), true).await;

    // Defaults: all explicit allowed, all hours allowed, and round-trips max duration.
    let defaults = env
        .family
        .get_parental_controls(owner, &child.to_string())
        .await
        .unwrap();
    assert!(defaults.allow_explicit);
    assert_eq!(defaults.allowed_start_minute_utc, 0);
    assert_eq!(defaults.allowed_end_minute_utc, 0);
    assert_eq!(defaults.max_track_duration_ms, 0);

    // Invalid controls are rejected.
    for (start, end) in [(60, 60), (1441, 0), (0, 1441)] {
        assert_eq!(
            env.family
                .set_parental_controls(
                    owner,
                    SetParentalControlsRequest {
                        user_id: child.to_string(),
                        allow_explicit: true,
                        max_track_duration_ms: 0,
                        allowed_start_minute_utc: start,
                        allowed_end_minute_utc: end,
                    },
                )
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }
    // Only owner/adults may set controls, and only for children.
    assert_eq!(
        env.family
            .set_parental_controls(
                child,
                SetParentalControlsRequest {
                    user_id: child.to_string(),
                    allow_explicit: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        env.family
            .set_parental_controls(
                owner,
                SetParentalControlsRequest {
                    user_id: adult.to_string(),
                    allow_explicit: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );

    let set = env
        .family
        .set_parental_controls(
            adult,
            SetParentalControlsRequest {
                user_id: child.to_string(),
                allow_explicit: false,
                max_track_duration_ms: 123_456,
                allowed_start_minute_utc: 0,
                allowed_end_minute_utc: 0,
            },
        )
        .await
        .unwrap();
    assert!(!set.allow_explicit);
    assert_eq!(set.max_track_duration_ms, 123_456);
    assert!(set.updated_at_unix_ms > 0);

    // Child can read own controls, parent can read child's, adult's own are defaults.
    let child_read = env.family.get_parental_controls(child, "").await.unwrap();
    assert!(!child_read.allow_explicit);
    assert_eq!(child_read.max_track_duration_ms, 123_456);
    assert_eq!(child_read.user_id, child.to_string());
    let adult_own = env.family.get_parental_controls(adult, "").await.unwrap();
    assert!(adult_own.allow_explicit);
    assert_eq!(adult_own.updated_at_unix_ms, 0);
    // Another child or non-family user cannot read the controls.
    let outsider = env.user().await;
    assert_eq!(
        env.family
            .get_parental_controls(outsider, &child.to_string())
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );

    // List filters explicit tracks for the child, not for adults.
    let child_list = env.family.list_family_tracks(child, 0, "").await.unwrap();
    let child_ids: Vec<String> = child_list
        .tracks
        .iter()
        .map(|t| t.track.as_ref().unwrap().id.clone())
        .collect();
    assert_eq!(child_ids, vec![clean.id.clone()]);
    let adult_list = env.family.list_family_tracks(adult, 0, "").await.unwrap();
    assert_eq!(adult_list.tracks.len(), 2);

    // Streaming explicit track is denied for the child; clean track works.
    assert_eq!(
        collect_family_stream(
            &env.family,
            child,
            StreamFamilyTrackRequest {
                track_id: explicit.id.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    let clean_bytes = collect_family_stream(
        &env.family,
        child,
        StreamFamilyTrackRequest {
            track_id: clean.id.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(clean_bytes.len(), 64);
    // Adults are not affected.
    let adult_bytes = collect_family_stream(
        &env.family,
        adult,
        StreamFamilyTrackRequest {
            track_id: explicit.id.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(adult_bytes.len(), 64);
    env.cleanup().await;
}

#[tokio::test]
async fn parental_controls_enforce_allowed_hours_including_wraparound() {
    let Some(env) = setup_with(6, 3600).await else {
        return;
    };
    let owner = env.user().await;
    env.family.create_family(owner, "Home").await.unwrap();
    let child = add_member(&env, &env.family, owner, FamilyRole::Child, "Child").await;
    env.family
        .update_member(
            owner,
            UpdateMemberRequest {
                share_locker: true,
                update_sharing: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let track = upload(&env.locker, owner, "song.flac", &unique_bytes(32), false).await;
    let now_minute = {
        let now = chrono::Utc::now();
        now.hour() * 60 + now.minute()
    };

    let excluded_start = (now_minute + 30) % 1440;
    let excluded_end = (now_minute + 60) % 1440;
    env.family
        .set_parental_controls(
            owner,
            SetParentalControlsRequest {
                user_id: child.to_string(),
                allow_explicit: true,
                max_track_duration_ms: 0,
                allowed_start_minute_utc: excluded_start,
                allowed_end_minute_utc: excluded_end,
            },
        )
        .await
        .unwrap();
    let err = collect_family_stream(
        &env.family,
        child,
        StreamFamilyTrackRequest {
            track_id: track.id.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert!(err.message().contains("outside allowed hours"));

    // Window that wraps past midnight and includes the current UTC minute.
    let included_start = (now_minute + 1400) % 1440;
    let included_end = (now_minute + 40) % 1440;
    env.family
        .set_parental_controls(
            owner,
            SetParentalControlsRequest {
                user_id: child.to_string(),
                allow_explicit: true,
                max_track_duration_ms: 0,
                allowed_start_minute_utc: included_start,
                allowed_end_minute_utc: included_end,
            },
        )
        .await
        .unwrap();
    let bytes = collect_family_stream(
        &env.family,
        child,
        StreamFamilyTrackRequest {
            track_id: track.id.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(bytes.len(), 32);
    env.cleanup().await;
}

#[tokio::test]
async fn promoted_children_drop_their_parental_controls() {
    let Some(env) = setup_with(6, 3600).await else {
        return;
    };
    let owner = env.user().await;
    env.family.create_family(owner, "Home").await.unwrap();
    let child = add_member(&env, &env.family, owner, FamilyRole::Child, "Kid").await;
    env.family
        .update_member(
            owner,
            UpdateMemberRequest {
                share_locker: true,
                update_sharing: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let explicit = upload(&env.locker, owner, "explicit.flac", &unique_bytes(64), true).await;
    env.family
        .set_parental_controls(
            owner,
            SetParentalControlsRequest {
                user_id: child.to_string(),
                allow_explicit: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let req = || StreamFamilyTrackRequest {
        track_id: explicit.id.clone(),
        ..Default::default()
    };
    assert_eq!(
        collect_family_stream(&env.family, child, req())
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );

    let promote = |role: FamilyRole| UpdateMemberRequest {
        user_id: child.to_string(),
        role: role as i32,
        update_role: true,
        ..Default::default()
    };
    env.family
        .update_member(owner, promote(FamilyRole::Adult))
        .await
        .unwrap();
    // As an adult the old restriction no longer applies...
    collect_family_stream(&env.family, child, req())
        .await
        .expect("promoted member streams explicit tracks");
    let listed = env.family.list_family_tracks(child, 0, "").await.unwrap();
    assert_eq!(listed.tracks.len(), 1);

    // ...and demoting again starts from defaults instead of reviving it.
    env.family
        .update_member(owner, promote(FamilyRole::Child))
        .await
        .unwrap();
    let controls = env.family.get_parental_controls(child, "").await.unwrap();
    assert!(controls.allow_explicit);
    assert_eq!(controls.updated_at_unix_ms, 0);
    collect_family_stream(&env.family, child, req())
        .await
        .expect("demoted member has default controls");
    env.cleanup().await;
}

#[tokio::test]
async fn invites_stop_working_when_their_creator_loses_adult_rights() {
    let Some(env) = setup_with(10, 3600).await else {
        return;
    };
    let owner = env.user().await;
    env.family.create_family(owner, "Home").await.unwrap();
    let demoted = add_member(&env, &env.family, owner, FamilyRole::Adult, "A").await;
    let removed = add_member(&env, &env.family, owner, FamilyRole::Adult, "B").await;
    let from_demoted = env
        .family
        .create_invite(demoted, FamilyRole::Adult as i32)
        .await
        .unwrap();
    let from_removed = env
        .family
        .create_invite(removed, FamilyRole::Adult as i32)
        .await
        .unwrap();

    env.family
        .update_member(
            owner,
            UpdateMemberRequest {
                user_id: demoted.to_string(),
                role: FamilyRole::Child as i32,
                update_role: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    env.family
        .remove_member(owner, &removed.to_string())
        .await
        .unwrap();

    for invite in [&from_demoted, &from_removed] {
        let joiner = env.user().await;
        assert_eq!(
            env.family
                .join_family(joiner, &invite.code, "Alt")
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
    }
    // The owner's own invites are unaffected.
    add_member(&env, &env.family, owner, FamilyRole::Adult, "C").await;
    env.cleanup().await;
}

#[tokio::test]
async fn pending_invites_are_capped_per_family() {
    let Some(env) = setup().await else {
        return;
    };
    let owner = env.user().await;
    env.family.create_family(owner, "Home").await.unwrap();
    for _ in 0..kopuzer_server::db::MAX_PENDING_FAMILY_INVITES {
        env.family
            .create_invite(owner, FamilyRole::Adult as i32)
            .await
            .unwrap();
    }
    assert_eq!(
        env.family
            .create_invite(owner, FamilyRole::Adult as i32)
            .await
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );
    env.cleanup().await;
}
