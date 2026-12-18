use std::path::PathBuf;
use std::sync::Arc;

use futures_util::{StreamExt, stream};
use kopuzer_proto::v1::{LockerTrack, StreamQuality, StreamTrackRequest, UploadTrackMeta};
use kopuzer_server::config::{LockerConfig, LockerStorageBackend};
use kopuzer_server::db::Database;
use kopuzer_server::locker::Locker;
use kopuzer_server::locker::storage::object_key_for_hash;
use kopuzer_server::telemetry::Metrics;
use sha2::{Digest, Sha256};
use tonic::{Code, Status};
use uuid::Uuid;

struct TestEnv {
    db: Database,
    locker: Locker,
    data_dir: PathBuf,
    root: PathBuf,
}

impl TestEnv {
    async fn cleanup(self) {
        let _ = tokio::fs::remove_dir_all(&self.root).await;
    }

    async fn user(&self) -> Uuid {
        self.db
            .create_user_with_password(&format!("{}@locker-test.invalid", Uuid::new_v4()), "x", "")
            .await
            .expect("create test user")
            .id
    }

    fn stored_path(&self, sha256: &str) -> PathBuf {
        self.data_dir.join(object_key_for_hash(sha256))
    }
}

async fn setup(quota_bytes: u64, max_track_bytes: u64) -> Option<TestEnv> {
    let url = std::env::var("KOPUZER_TEST_DATABASE_URL").ok()?;
    let db = Database::connect(&url)
        .await
        .expect("connect test database");
    db.migrate().await.expect("migrate test database");
    let root = std::env::temp_dir().join(format!("kopuzer-locker-it-{}", Uuid::new_v4()));
    let data_dir = root.join("data");
    let tmp_dir = root.join("tmp");
    let config = LockerConfig {
        backend: LockerStorageBackend::Local,
        data_dir: data_dir.clone(),
        tmp_dir,
        max_track_bytes,
        quota_bytes,
        s3: None,
    };
    let metrics = Arc::new(Metrics::new().expect("metrics"));
    let locker = Locker::new(db.clone(), &config, metrics).expect("locker");
    Some(TestEnv {
        db,
        locker,
        data_dir,
        root,
    })
}

fn sha256(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

/// Content-hash dedup is global, so every test run uses fresh bytes to stay
/// independent of blobs left behind in a shared test database.
fn unique_bytes(len: usize) -> Vec<u8> {
    let seed = *Uuid::new_v4().as_bytes();
    (0..len)
        .map(|i| seed[i % seed.len()] ^ (i as u8).wrapping_mul(31))
        .collect()
}

fn meta(filename: &str, title: &str) -> UploadTrackMeta {
    UploadTrackMeta {
        filename: filename.to_string(),
        title: title.to_string(),
        artist: "Artist".to_string(),
        album: "Album".to_string(),
        ..Default::default()
    }
}

async fn upload(
    locker: &Locker,
    user: Uuid,
    filename: &str,
    data: &[u8],
) -> Result<LockerTrack, Status> {
    let chunks: Vec<Result<Vec<u8>, Status>> = if data.is_empty() {
        vec![Ok(Vec::new())]
    } else {
        data.chunks(7).map(|chunk| Ok(chunk.to_vec())).collect()
    };
    locker
        .upload_track(user, meta(filename, ""), stream::iter(chunks))
        .await
}

async fn collect_stream(
    locker: &Locker,
    user: Uuid,
    req: StreamTrackRequest,
) -> Result<Vec<u8>, Status> {
    let mut stream = locker.stream_track(user, req).await?;
    let mut data = Vec::new();
    while let Some(chunk) = stream.next().await {
        data.extend_from_slice(&chunk?.data);
    }
    Ok(data)
}

#[tokio::test]
async fn upload_list_get_stream_delete_roundtrip() {
    let Some(env) = setup(10 * 1024 * 1024, 1024 * 1024).await else {
        return;
    };
    let user = env.user().await;
    let data = unique_bytes(37);

    let track = upload(&env.locker, user, "My Song.flac", &data)
        .await
        .expect("upload");
    assert_eq!(track.title, "My Song");
    assert_eq!(track.content_type, "audio/flac");
    assert_eq!(track.size_bytes, data.len() as u64);
    assert_eq!(track.sha256, sha256(&data));
    assert!(env.stored_path(&track.sha256).exists());

    let fetched = env.locker.get_track(user, &track.id).await.expect("get");
    assert_eq!(fetched.id, track.id);
    assert_eq!(fetched.filename, "My Song.flac");

    let list = env.locker.list_tracks(user, 0, "").await.expect("list");
    assert_eq!(list.tracks.len(), 1);
    assert_eq!(list.tracks[0].id, track.id);
    assert!(list.next_page_token.is_empty());

    let streamed = collect_stream(
        &env.locker,
        user,
        StreamTrackRequest {
            track_id: track.id.clone(),
            ..Default::default()
        },
    )
    .await
    .expect("stream");
    assert_eq!(streamed, data);

    let usage = env.locker.get_usage(user).await.expect("usage");
    assert_eq!(usage.used_bytes, data.len() as u64);
    assert_eq!(usage.quota_bytes, 10 * 1024 * 1024);
    assert_eq!(usage.track_count, 1);

    env.locker
        .delete_track(user, &track.id)
        .await
        .expect("delete");
    assert!(!env.stored_path(&track.sha256).exists());
    assert_eq!(
        env.locker
            .get_track(user, &track.id)
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    let usage = env
        .locker
        .get_usage(user)
        .await
        .expect("usage after delete");
    assert_eq!(usage.used_bytes, 0);
    assert_eq!(usage.track_count, 0);
    env.cleanup().await;
}

#[tokio::test]
async fn deduplicates_blobs_across_users_and_refcounts_them() {
    let Some(env) = setup(10 * 1024 * 1024, 1024 * 1024).await else {
        return;
    };
    let alice = env.user().await;
    let bob = env.user().await;
    let data = unique_bytes(24);
    let hash = sha256(&data);

    let a = upload(&env.locker, alice, "a.flac", &data)
        .await
        .expect("alice upload");
    let stored = env.stored_path(&hash);
    assert!(stored.exists());
    let b = upload(&env.locker, bob, "b.flac", &data)
        .await
        .expect("bob upload");
    assert_ne!(a.id, b.id);
    assert_eq!(a.sha256, hash);
    assert_eq!(b.sha256, hash);
    assert!(stored.exists());

    // Each user pays for the distinct blob once, but both reference it.
    assert_eq!(
        env.locker.get_usage(alice).await.unwrap().used_bytes,
        data.len() as u64
    );
    assert_eq!(
        env.locker.get_usage(bob).await.unwrap().used_bytes,
        data.len() as u64
    );

    // Same user re-uploading the same bytes creates a track without extra quota.
    let c = upload(&env.locker, alice, "a2.flac", &data)
        .await
        .expect("alice duplicate upload");
    assert_ne!(a.id, c.id);
    assert_eq!(
        env.locker.get_usage(alice).await.unwrap().used_bytes,
        data.len() as u64
    );
    assert_eq!(env.locker.get_usage(alice).await.unwrap().track_count, 2);

    env.locker.delete_track(alice, &a.id).await.unwrap();
    assert!(stored.exists());
    env.locker.delete_track(alice, &c.id).await.unwrap();
    assert!(stored.exists(), "bob still references the blob");
    env.locker.delete_track(bob, &b.id).await.unwrap();
    assert!(!stored.exists(), "last reference removes the stored object");
    assert_eq!(env.locker.get_usage(alice).await.unwrap().used_bytes, 0);
    assert_eq!(env.locker.get_usage(bob).await.unwrap().used_bytes, 0);
    env.cleanup().await;
}

#[tokio::test]
async fn enforces_per_user_quota_before_committing_blobs() {
    let Some(env) = setup(1000, 1024 * 1024).await else {
        return;
    };
    let user = env.user().await;
    let other = env.user().await;
    let first = unique_bytes(600);
    let second = unique_bytes(500);

    upload(&env.locker, user, "one.flac", &first)
        .await
        .expect("first fits");
    // Duplicate bytes by the same user cost no extra quota.
    upload(&env.locker, user, "one-again.flac", &first)
        .await
        .expect("duplicate fits");

    let err = upload(&env.locker, user, "two.flac", &second)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);
    assert!(!env.stored_path(&sha256(&second)).exists());
    let usage = env.locker.get_usage(user).await.unwrap();
    assert_eq!(usage.used_bytes, 600);
    assert_eq!(usage.track_count, 2);

    // Another user still has their own quota.
    upload(&env.locker, other, "two.flac", &second)
        .await
        .expect("other user quota");
    env.cleanup().await;
}

#[tokio::test]
async fn concurrent_uploads_cannot_overrun_quota() {
    let Some(env) = setup(1000, 1024 * 1024).await else {
        return;
    };
    let user = env.user().await;
    let a = unique_bytes(800);
    let b = unique_bytes(800);
    let (left, right) = tokio::join!(
        upload(&env.locker, user, "a.flac", &a),
        upload(&env.locker, user, "b.flac", &b)
    );
    let successes = [left.is_ok(), right.is_ok()]
        .iter()
        .filter(|ok| **ok)
        .count();
    assert_eq!(successes, 1, "quota must serialize concurrent uploads");
    let err = match (left, right) {
        (Err(err), Ok(_)) | (Ok(_), Err(err)) => err,
        (Ok(_), Ok(_)) => panic!("both uploads succeeded despite quota"),
        (Err(left), Err(right)) => panic!("both uploads failed: {left} / {right}"),
    };
    assert_eq!(err.code(), Code::ResourceExhausted);
    assert_eq!(env.locker.get_usage(user).await.unwrap().used_bytes, 800);
    env.cleanup().await;
}

#[tokio::test]
async fn rejects_hash_size_and_payload_mismatches() {
    let Some(env) = setup(10 * 1024 * 1024, 100).await else {
        return;
    };
    let user = env.user().await;
    let data = unique_bytes(40);

    let mut bad_hash = meta("a.flac", "A");
    bad_hash.sha256 = "00".repeat(32);
    let err = env
        .locker
        .upload_track(user, bad_hash, stream::iter(vec![Ok(data.clone())]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(!env.stored_path(&sha256(&data)).exists());

    let mut malformed_hash = meta("a.flac", "A");
    malformed_hash.sha256 = "not-a-hash".into();
    let err = env
        .locker
        .upload_track(user, malformed_hash, stream::iter(vec![Ok(data.clone())]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let mut bad_size = meta("a.flac", "A");
    bad_size.size_bytes = 41;
    let err = env
        .locker
        .upload_track(user, bad_size, stream::iter(vec![Ok(data.clone())]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let mut good = meta("a.flac", "A");
    good.sha256 = sha256(&data);
    good.size_bytes = data.len() as u64;
    env.locker
        .upload_track(user, good, stream::iter(vec![Ok(data.clone())]))
        .await
        .expect("matching metadata succeeds");

    let err = upload(&env.locker, user, "big.flac", &unique_bytes(101))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);
    assert_eq!(env.locker.get_usage(user).await.unwrap().used_bytes, 40);
    env.cleanup().await;
}

#[tokio::test]
async fn tracks_are_private_to_their_owner() {
    let Some(env) = setup(10 * 1024 * 1024, 1024 * 1024).await else {
        return;
    };
    let owner = env.user().await;
    let other = env.user().await;
    let track = upload(&env.locker, owner, "mine.flac", &unique_bytes(16))
        .await
        .unwrap();

    assert_eq!(
        env.locker
            .get_track(other, &track.id)
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert_eq!(
        env.locker
            .delete_track(other, &track.id)
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    let err = collect_stream(
        &env.locker,
        other,
        StreamTrackRequest {
            track_id: track.id.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    assert!(
        env.locker
            .list_tracks(other, 0, "")
            .await
            .unwrap()
            .tracks
            .is_empty()
    );
    assert_eq!(env.locker.get_usage(other).await.unwrap().track_count, 0);

    // A failed delete by another user leaves the owner's track intact.
    assert!(env.stored_path(&track.sha256).exists());
    env.locker.get_track(owner, &track.id).await.unwrap();
    env.cleanup().await;
}

#[tokio::test]
async fn streams_ranges_in_64k_chunks_and_handles_quality_and_bounds() {
    let Some(env) = setup(10 * 1024 * 1024, 1024 * 1024).await else {
        return;
    };
    let user = env.user().await;
    let data = unique_bytes(70_000 + 321);
    let track = upload(&env.locker, user, "long.flac", &data).await.unwrap();

    // Range streaming with offset and length.
    let mut stream = env
        .locker
        .stream_track(
            user,
            StreamTrackRequest {
                track_id: track.id.clone(),
                offset: 1000,
                length: 150_000,
                quality: StreamQuality::Original as i32,
            },
        )
        .await
        .unwrap();
    let mut received = Vec::new();
    let mut expected_offset = 1000u64;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.unwrap();
        assert!(chunk.data.len() <= 64 * 1024);
        assert_eq!(chunk.offset, expected_offset);
        assert_eq!(chunk.total_size, data.len() as u64);
        assert_eq!(chunk.content_type, "audio/flac");
        assert!(!chunk.transcoded);
        expected_offset += chunk.data.len() as u64;
        received.extend_from_slice(&chunk.data);
    }
    assert_eq!(received, data[1000..]);
    assert!(expected_offset == data.len() as u64);

    // length 0 means to end, from offset 0, split into <= 64 KiB chunks.
    let mut full = Vec::new();
    let mut chunk_lengths = Vec::new();
    let mut stream = env
        .locker
        .stream_track(
            user,
            StreamTrackRequest {
                track_id: track.id.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.unwrap();
        chunk_lengths.push(chunk.data.len());
        full.extend_from_slice(&chunk.data);
    }
    assert_eq!(full, data);
    assert!(chunk_lengths.len() >= 2);
    assert!(
        chunk_lengths[..chunk_lengths.len() - 1]
            .iter()
            .all(|len| *len == 64 * 1024)
    );

    // offset == size yields an empty stream; past the end is OUT_OF_RANGE.
    let at_end = collect_stream(
        &env.locker,
        user,
        StreamTrackRequest {
            track_id: track.id.clone(),
            offset: data.len() as u64,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(at_end.is_empty());
    let err = collect_stream(
        &env.locker,
        user,
        StreamTrackRequest {
            track_id: track.id.clone(),
            offset: data.len() as u64 + 1,
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::OutOfRange);

    // Transcoding qualities are not implemented yet.
    let err = env
        .locker
        .stream_track(
            user,
            StreamTrackRequest {
                track_id: track.id.clone(),
                quality: StreamQuality::Opus128 as i32,
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("expected unimplemented");
    assert_eq!(err.code(), Code::Unimplemented);
    env.cleanup().await;
}

#[tokio::test]
async fn paginates_newest_first_and_rejects_bad_tokens() {
    let Some(env) = setup(10 * 1024 * 1024, 1024 * 1024).await else {
        return;
    };
    let user = env.user().await;
    let mut ids = Vec::new();
    for i in 0..5 {
        let data = unique_bytes(24);
        let track = upload(&env.locker, user, &format!("t{i}.mp3"), &data)
            .await
            .unwrap();
        ids.push(track.id);
    }
    let mut seen = Vec::new();
    let mut token = String::new();
    for _ in 0..3 {
        let page = env.locker.list_tracks(user, 2, &token).await.unwrap();
        assert!(page.tracks.len() <= 2);
        for track in &page.tracks {
            assert_eq!(track.content_type, "audio/mpeg");
            seen.push(track.id.clone());
        }
        token = page.next_page_token;
        if token.is_empty() {
            break;
        }
    }
    assert_eq!(seen.len(), 5);
    let unique: std::collections::HashSet<_> = seen.iter().collect();
    assert_eq!(unique.len(), 5);
    assert!(token.is_empty());

    let err = env
        .locker
        .list_tracks(user, 10, "garbage!")
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    env.cleanup().await;
}

#[tokio::test]
async fn deleting_the_last_copy_never_removes_a_concurrent_reupload() {
    let Some(env) = setup(1 << 30, 1 << 20).await else {
        return;
    };
    let alice = env.user().await;
    let bob = env.user().await;
    // Race Alice deleting the only reference against Bob uploading the same
    // bytes. Whatever order they land in, Bob's track must stay playable.
    for round in 0..25 {
        let data = unique_bytes(4096);
        let track = upload(&env.locker, alice, "a.mp3", &data).await.unwrap();
        let (deleted, uploaded) = tokio::join!(
            env.locker.delete_track(alice, &track.id),
            upload(&env.locker, bob, "b.mp3", &data),
        );
        deleted.unwrap();
        let uploaded = uploaded.unwrap();
        let streamed = collect_stream(
            &env.locker,
            bob,
            StreamTrackRequest {
                track_id: uploaded.id.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("round {round}: bob's track lost its blob: {error}"));
        assert_eq!(streamed, data, "round {round}");
        env.locker.delete_track(bob, &uploaded.id).await.unwrap();
        assert!(!env.stored_path(&sha256(&data)).exists());
    }
    env.cleanup().await;
}
