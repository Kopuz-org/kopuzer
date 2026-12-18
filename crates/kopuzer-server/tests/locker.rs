use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use kopuzer_proto::v1::{
    LockerTrack, StreamQuality, StreamTrackRequest, TrackChunk, UploadTrackMeta,
};
use kopuzer_server::config::{LockerConfig, LockerStorageBackend, TranscodeConfig};
use kopuzer_server::db::Database;
use kopuzer_server::locker::Locker;
use kopuzer_server::locker::storage::object_key_for_hash;
use kopuzer_server::telemetry::Metrics;
use sha2::{Digest, Sha256};
use tonic::{Code, Status};
use uuid::Uuid;

static TRANSCODE_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct TestEnv {
    db: Database,
    locker: Locker,
    config: LockerConfig,
    root: PathBuf,
    metrics: Arc<Metrics>,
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
        self.config.data_dir.join(object_key_for_hash(sha256))
    }

    fn cache_dir(&self) -> &Path {
        &self.config.transcode.cache_dir
    }

    fn cache_path(&self, sha256: &str, quality_code: i16, extension: &str) -> PathBuf {
        self.cache_dir()
            .join(format!("transcodes/{sha256}/{quality_code}.{extension}"))
    }

    fn rebuild_with_transcode(&mut self, transcode: TranscodeConfig) {
        self.config.transcode = transcode;
        self.locker = Locker::new(self.db.clone(), &self.config, Arc::clone(&self.metrics))
            .expect("locker with transcode config");
    }
}

async fn setup_with(
    quota_bytes: u64,
    max_track_bytes: u64,
    tweak: impl FnOnce(&mut TranscodeConfig),
) -> Option<TestEnv> {
    let url = std::env::var("KOPUZER_TEST_DATABASE_URL").ok()?;
    let db = Database::connect(&url)
        .await
        .expect("connect test database");
    db.migrate().await.expect("migrate test database");
    let root = std::env::temp_dir().join(format!("kopuzer-locker-it-{}", Uuid::new_v4()));
    let data_dir = root.join("data");
    let tmp_dir = root.join("tmp");
    let mut transcode = TranscodeConfig {
        enabled: true,
        ffmpeg_path: "ffmpeg".to_string(),
        cache_dir: data_dir.join("transcodes"),
        cache_max_bytes: 256 * 1024 * 1024,
        timeout: Duration::from_secs(30),
        max_concurrent: 2,
    };
    tweak(&mut transcode);
    let config = LockerConfig {
        backend: LockerStorageBackend::Local,
        data_dir,
        tmp_dir,
        max_track_bytes,
        quota_bytes,
        s3: None,
        transcode,
    };
    let metrics = Arc::new(Metrics::new().expect("metrics"));
    let locker = Locker::new(db.clone(), &config, Arc::clone(&metrics)).expect("locker");
    Some(TestEnv {
        db,
        locker,
        config,
        root,
        metrics,
    })
}

async fn setup(quota_bytes: u64, max_track_bytes: u64) -> Option<TestEnv> {
    setup_with(quota_bytes, max_track_bytes, |_| {}).await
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

fn ffmpeg_available() -> bool {
    std::process::Command::new("ffmpeg")
        .arg("-version")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

/// Builds a small, valid mono 16-bit PCM WAV with a unique tone so content
/// addressed storage and transcode cache entries never collide across tests.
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

fn contains_tmp_file(root: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(root) else {
        return false;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if contains_tmp_file(&path) {
                return true;
            }
        } else if path.extension().and_then(|ext| ext.to_str()) == Some("tmp") {
            return true;
        }
    }
    false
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

async fn collect_chunks(
    locker: &Locker,
    user: Uuid,
    track_id: &str,
    quality: StreamQuality,
    offset: u64,
    length: u64,
) -> Result<Vec<TrackChunk>, Status> {
    let mut stream = locker
        .stream_track(
            user,
            StreamTrackRequest {
                track_id: track_id.to_string(),
                offset,
                length,
                quality: quality as i32,
            },
        )
        .await?;
    let mut chunks = Vec::new();
    while let Some(chunk) = stream.next().await {
        chunks.push(chunk?);
    }
    Ok(chunks)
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

    // Unspecified quality behaves like original.
    let unspecified = collect_stream(
        &env.locker,
        user,
        StreamTrackRequest {
            track_id: track.id.clone(),
            quality: StreamQuality::Unspecified as i32,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(unspecified, data);

    // Unknown quality values are rejected.
    let err = env
        .locker
        .stream_track(
            user,
            StreamTrackRequest {
                track_id: track.id.clone(),
                quality: 99,
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("expected invalid argument");
    assert_eq!(err.code(), Code::InvalidArgument);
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
async fn transcodes_opus_and_aac_with_ranges_and_cache_rows() {
    let _guard = TRANSCODE_TEST_LOCK.lock().await;
    if !ffmpeg_available() {
        return;
    }
    let Some(env) = setup(10 * 1024 * 1024, 1024 * 1024).await else {
        return;
    };
    let user = env.user().await;
    let wav = wav_pcm();
    let track = upload(&env.locker, user, "tone.wav", &wav)
        .await
        .expect("upload wav");
    assert_eq!(track.content_type, "audio/wav");

    let opus_chunks = collect_chunks(&env.locker, user, &track.id, StreamQuality::Opus64, 0, 0)
        .await
        .expect("opus stream");
    assert!(!opus_chunks.is_empty());
    let mut opus = Vec::new();
    let mut next_offset = 0u64;
    let mut total_size = 0u64;
    for chunk in &opus_chunks {
        assert!(chunk.transcoded);
        assert_eq!(chunk.content_type, "audio/ogg");
        assert_eq!(chunk.offset, next_offset);
        if total_size == 0 {
            total_size = chunk.total_size;
        } else {
            assert_eq!(chunk.total_size, total_size);
        }
        next_offset += chunk.data.len() as u64;
        opus.extend_from_slice(&chunk.data);
    }
    assert_eq!(next_offset, total_size);
    assert!(opus.starts_with(b"OggS"));
    let opus_row = env
        .db
        .transcode_cache_get(&track.sha256, 2)
        .await
        .unwrap()
        .expect("opus cache row");
    assert_eq!(
        opus_row.object_key,
        format!("transcodes/{}/2.ogg", track.sha256)
    );
    assert_eq!(opus_row.content_type, "audio/ogg");
    assert_eq!(opus_row.size_bytes, opus.len() as i64);
    assert_eq!(
        std::fs::metadata(env.cache_dir().join(&opus_row.object_key))
            .unwrap()
            .len(),
        opus.len() as u64
    );

    let range_chunks = collect_chunks(&env.locker, user, &track.id, StreamQuality::Opus64, 10, 20)
        .await
        .expect("opus range stream");
    assert_eq!(range_chunks.len(), 1);
    assert_eq!(range_chunks[0].offset, 10);
    assert_eq!(range_chunks[0].total_size, total_size);
    assert_eq!(range_chunks[0].content_type, "audio/ogg");
    assert!(range_chunks[0].transcoded);
    assert_eq!(range_chunks[0].data, opus[10..30]);

    let at_end = collect_chunks(
        &env.locker,
        user,
        &track.id,
        StreamQuality::Opus64,
        total_size,
        0,
    )
    .await
    .expect("offset at end");
    assert!(at_end.is_empty());
    let past_end = collect_chunks(
        &env.locker,
        user,
        &track.id,
        StreamQuality::Opus64,
        total_size + 1,
        0,
    )
    .await
    .unwrap_err();
    assert_eq!(past_end.code(), Code::OutOfRange);

    let aac_chunks = collect_chunks(&env.locker, user, &track.id, StreamQuality::Aac128, 0, 0)
        .await
        .expect("aac stream");
    assert!(!aac_chunks.is_empty());
    let mut aac = Vec::new();
    for chunk in &aac_chunks {
        assert!(chunk.transcoded);
        assert_eq!(chunk.content_type, "audio/aac");
        aac.extend_from_slice(&chunk.data);
    }
    assert!(aac.len() >= 2);
    assert_eq!(aac[0], 0xFF);
    assert_eq!(aac[1] & 0xF0, 0xF0);
    let aac_row = env
        .db
        .transcode_cache_get(&track.sha256, 5)
        .await
        .unwrap()
        .expect("aac cache row");
    assert_eq!(
        aac_row.object_key,
        format!("transcodes/{}/5.aac", track.sha256)
    );
    assert_eq!(aac_row.content_type, "audio/aac");
    assert_eq!(aac_row.size_bytes, aac.len() as i64);
    assert_eq!(
        std::fs::metadata(env.cache_dir().join(&aac_row.object_key))
            .unwrap()
            .len(),
        aac.len() as u64
    );

    assert_eq!(env.metrics.transcode_cache_misses_total.get(), 2);
    assert!(env.metrics.transcode_cache_hits_total.get() >= 1);
    assert!(!contains_tmp_file(env.cache_dir()));
    env.cleanup().await;
}

#[tokio::test]
async fn cached_transcode_is_served_without_ffmpeg() {
    let _guard = TRANSCODE_TEST_LOCK.lock().await;
    if !ffmpeg_available() {
        return;
    }
    let Some(mut env) = setup(10 * 1024 * 1024, 1024 * 1024).await else {
        return;
    };
    let user = env.user().await;
    let track = upload(&env.locker, user, "tone.wav", &wav_pcm())
        .await
        .expect("upload wav");

    let first = collect_stream(
        &env.locker,
        user,
        StreamTrackRequest {
            track_id: track.id.clone(),
            quality: StreamQuality::Opus64 as i32,
            ..Default::default()
        },
    )
    .await
    .expect("initial transcode");
    assert!(!first.is_empty());

    let mut without_ffmpeg = env.config.transcode.clone();
    without_ffmpeg.ffmpeg_path = "/nonexistent/kopuzer-ffmpeg".to_string();
    env.rebuild_with_transcode(without_ffmpeg);

    let second = collect_stream(
        &env.locker,
        user,
        StreamTrackRequest {
            track_id: track.id.clone(),
            quality: StreamQuality::Opus64 as i32,
            ..Default::default()
        },
    )
    .await
    .expect("cache hit must not need ffmpeg");
    assert_eq!(second, first);
    assert!(env.metrics.transcode_cache_hits_total.get() >= 1);

    let err = collect_stream(
        &env.locker,
        user,
        StreamTrackRequest {
            track_id: track.id.clone(),
            quality: StreamQuality::Opus96 as i32,
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err.code(),
        Code::FailedPrecondition | Code::Internal
    ));
    assert!(err.message().to_lowercase().contains("ffmpeg"));
    env.cleanup().await;
}

#[tokio::test]
async fn evicts_cache_entries_over_the_size_cap() {
    let _guard = TRANSCODE_TEST_LOCK.lock().await;
    if !ffmpeg_available() {
        return;
    }
    let Some(env) = setup_with(50 * 1024 * 1024, 2 * 1024 * 1024, |transcode| {
        transcode.cache_max_bytes = 512;
    })
    .await
    else {
        return;
    };
    let user = env.user().await;
    let first = upload(&env.locker, user, "first.wav", &wav_pcm())
        .await
        .expect("upload first");
    let second = upload(&env.locker, user, "second.wav", &wav_pcm())
        .await
        .expect("upload second");

    let first_bytes = collect_stream(
        &env.locker,
        user,
        StreamTrackRequest {
            track_id: first.id.clone(),
            quality: StreamQuality::Opus64 as i32,
            ..Default::default()
        },
    )
    .await
    .expect("first transcode");
    assert!(!first_bytes.is_empty());
    assert!(first_bytes.len() > 512);
    assert!(
        env.db
            .transcode_cache_get(&first.sha256, 2)
            .await
            .unwrap()
            .is_some()
    );
    assert!(env.cache_path(&first.sha256, 2, "ogg").exists());

    let second_bytes = collect_stream(
        &env.locker,
        user,
        StreamTrackRequest {
            track_id: second.id.clone(),
            quality: StreamQuality::Opus64 as i32,
            ..Default::default()
        },
    )
    .await
    .expect("second transcode");
    assert!(!second_bytes.is_empty());

    assert!(
        env.db
            .transcode_cache_get(&first.sha256, 2)
            .await
            .unwrap()
            .is_none()
    );
    assert!(!env.cache_path(&first.sha256, 2, "ogg").exists());
    assert!(
        env.db
            .transcode_cache_get(&second.sha256, 2)
            .await
            .unwrap()
            .is_some()
    );
    assert!(env.cache_path(&second.sha256, 2, "ogg").exists());
    env.cleanup().await;
}

#[tokio::test]
async fn deleting_the_last_track_reference_purges_transcode_cache() {
    let _guard = TRANSCODE_TEST_LOCK.lock().await;
    if !ffmpeg_available() {
        return;
    }
    let Some(env) = setup(10 * 1024 * 1024, 1024 * 1024).await else {
        return;
    };
    let alice = env.user().await;
    let bob = env.user().await;
    let wav = wav_pcm();
    let a = upload(&env.locker, alice, "a.wav", &wav)
        .await
        .expect("alice upload");
    let b = upload(&env.locker, bob, "b.wav", &wav)
        .await
        .expect("bob upload");
    assert_eq!(a.sha256, b.sha256);

    let _ = collect_stream(
        &env.locker,
        alice,
        StreamTrackRequest {
            track_id: a.id.clone(),
            quality: StreamQuality::Opus64 as i32,
            ..Default::default()
        },
    )
    .await
    .expect("transcode");
    let cache_file = env.cache_path(&a.sha256, 2, "ogg");
    assert!(cache_file.exists());

    env.locker
        .delete_track(alice, &a.id)
        .await
        .expect("delete a");
    assert!(
        env.db
            .transcode_cache_get(&a.sha256, 2)
            .await
            .unwrap()
            .is_some(),
        "cache survives while another track references the blob"
    );
    assert!(cache_file.exists());

    env.locker.delete_track(bob, &b.id).await.expect("delete b");
    assert!(
        env.db
            .transcode_cache_get(&a.sha256, 2)
            .await
            .unwrap()
            .is_none()
    );
    assert!(!cache_file.exists());
    assert!(
        !env.cache_dir()
            .join(format!("transcodes/{}", a.sha256))
            .exists()
    );
    env.cleanup().await;
}

#[tokio::test]
async fn reports_disabled_and_missing_ffmpeg_errors_cleanly() {
    let _guard = TRANSCODE_TEST_LOCK.lock().await;

    let Some(env) = setup_with(10 * 1024 * 1024, 1024 * 1024, |transcode| {
        transcode.enabled = false;
    })
    .await
    else {
        return;
    };
    let user = env.user().await;
    let wav = wav_pcm();
    let track = upload(&env.locker, user, "tone.wav", &wav)
        .await
        .expect("upload while disabled");
    let err = collect_stream(
        &env.locker,
        user,
        StreamTrackRequest {
            track_id: track.id.clone(),
            quality: StreamQuality::Opus64 as i32,
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(err.message().contains("transcoding is disabled"));
    let original = collect_stream(
        &env.locker,
        user,
        StreamTrackRequest {
            track_id: track.id.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(original, wav);
    env.cleanup().await;

    let Some(env) = setup_with(10 * 1024 * 1024, 1024 * 1024, |transcode| {
        transcode.ffmpeg_path = "/nonexistent/kopuzer-ffmpeg".to_string();
    })
    .await
    else {
        return;
    };
    let user = env.user().await;
    let track = upload(&env.locker, user, "tone.wav", &wav_pcm())
        .await
        .expect("upload with missing ffmpeg");
    let err = collect_stream(
        &env.locker,
        user,
        StreamTrackRequest {
            track_id: track.id.clone(),
            quality: StreamQuality::Opus64 as i32,
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err.code(),
        Code::FailedPrecondition | Code::Internal
    ));
    assert!(err.message().to_lowercase().contains("ffmpeg"));
    assert!(
        env.db
            .transcode_cache_get(&track.sha256, 2)
            .await
            .unwrap()
            .is_none()
    );
    assert!(!env.cache_path(&track.sha256, 2, "ogg").exists());
    assert!(!contains_tmp_file(env.cache_dir()));
    env.cleanup().await;

    if !ffmpeg_available() {
        return;
    }
    let Some(env) = setup(10 * 1024 * 1024, 1024 * 1024).await else {
        return;
    };
    let user = env.user().await;
    let track = upload(&env.locker, user, "bad.wav", &unique_bytes(512))
        .await
        .expect("upload invalid audio");
    let err = collect_stream(
        &env.locker,
        user,
        StreamTrackRequest {
            track_id: track.id.clone(),
            quality: StreamQuality::Opus64 as i32,
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::Internal);
    assert!(err.message().contains("ffmpeg exited"));
    assert!(!err.message().contains("no stderr output"));
    assert!(
        env.db
            .transcode_cache_get(&track.sha256, 2)
            .await
            .unwrap()
            .is_none()
    );
    assert!(!env.cache_path(&track.sha256, 2, "ogg").exists());
    assert!(!contains_tmp_file(env.cache_dir()));
    env.cleanup().await;
}

#[tokio::test]
async fn concurrent_transcode_requests_run_ffmpeg_once() {
    let _guard = TRANSCODE_TEST_LOCK.lock().await;
    if !ffmpeg_available() {
        return;
    }
    let Some(env) = setup(10 * 1024 * 1024, 1024 * 1024).await else {
        return;
    };
    let user = env.user().await;
    let track = upload(&env.locker, user, "tone.wav", &wav_pcm())
        .await
        .expect("upload wav");

    let mut handles = Vec::new();
    for _ in 0..4 {
        let locker = env.locker.clone();
        let track_id = track.id.clone();
        handles.push(tokio::spawn(async move {
            collect_stream(
                &locker,
                user,
                StreamTrackRequest {
                    track_id,
                    quality: StreamQuality::Opus64 as i32,
                    ..Default::default()
                },
            )
            .await
        }));
    }
    let mut outputs = Vec::new();
    for handle in handles {
        outputs.push(handle.await.expect("task join").expect("stream result"));
    }
    for output in &outputs {
        assert_eq!(output, &outputs[0]);
        assert!(!output.is_empty());
    }
    assert_eq!(env.metrics.transcode_cache_misses_total.get(), 1);
    assert_eq!(env.metrics.transcode_cache_hits_total.get(), 3);
    assert!(
        env.db
            .transcode_cache_get(&track.sha256, 2)
            .await
            .unwrap()
            .is_some()
    );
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

#[cfg(unix)]
#[tokio::test]
async fn transcodes_beyond_the_concurrency_limit_wait_their_turn() {
    use std::os::unix::fs::PermissionsExt;

    let _guard = TRANSCODE_TEST_LOCK.lock().await;
    if !ffmpeg_available() {
        return;
    }
    // A wrapper that logs when each ffmpeg run starts and ends.
    let dir = std::env::temp_dir().join(format!("kopuzer-ffmpeg-wrap-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let log = dir.join("runs.log");
    let script = dir.join("ffmpeg");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\necho start $(date +%s%N) >> '{log}'\nsleep 0.3\nffmpeg \"$@\"\nstatus=$?\necho end $(date +%s%N) >> '{log}'\nexit $status\n",
            log = log.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let Some(env) = setup_with(10 * 1024 * 1024, 1024 * 1024, |t| {
        t.max_concurrent = 1;
        t.ffmpeg_path = script.display().to_string();
    })
    .await
    else {
        return;
    };
    let user = env.user().await;
    let track = upload(&env.locker, user, "tone.wav", &wav_pcm())
        .await
        .expect("upload wav");

    // Three qualities are three separate cache misses.
    let mut handles = Vec::new();
    for quality in [
        StreamQuality::Opus64,
        StreamQuality::Opus96,
        StreamQuality::Aac128,
    ] {
        let locker = env.locker.clone();
        let track_id = track.id.clone();
        handles.push(tokio::spawn(async move {
            collect_stream(
                &locker,
                user,
                StreamTrackRequest {
                    track_id,
                    quality: quality as i32,
                    ..Default::default()
                },
            )
            .await
        }));
    }
    for handle in handles {
        assert!(!handle.await.unwrap().unwrap().is_empty());
    }

    let mut running = 0i32;
    let mut peak = 0i32;
    let mut events: Vec<(u128, i32)> = std::fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(|line| {
            let (kind, at) = line.split_once(' ').unwrap();
            (at.parse().unwrap(), if kind == "start" { 1 } else { -1 })
        })
        .collect();
    events.sort();
    assert_eq!(events.len(), 6);
    for (_, delta) in events {
        running += delta;
        peak = peak.max(running);
    }
    assert_eq!(
        peak, 1,
        "ffmpeg runs overlapped despite TRANSCODE_MAX_CONCURRENT=1"
    );
    let _ = std::fs::remove_dir_all(&dir);
    env.cleanup().await;
}
