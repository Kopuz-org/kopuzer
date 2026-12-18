use base64::Engine;
use chrono::{DateTime, Duration, Utc};
use kopuzer_proto::v1::stats_service_server::StatsService;
use kopuzer_proto::v1::{
    CreateRecapShareRequest, DeleteRecapShareRequest, DeleteRecapShareResponse, GetRecapRequest,
    GetStatsSettingsRequest, Recap, RecapShare, RecordListensRequest, RecordListensResponse,
    StatsSettings, UpdateStatsSettingsRequest,
};
use rand::RngCore;
use tonic::{Request, Response, Status};

use crate::db::{Database, DbError, NewRecapShare};
use crate::grpc::AppState;
use crate::stats::{RecapBounds, RecapSnapshot, resolve_recap_period, validate_listens};

const MAX_SHARE_TTL_YEARS: i64 = 100;
/// Unexpired recap shares one user may hold. There is no RPC to list them,
/// so without a cap a client could create shares it can never find again.
const MAX_ACTIVE_RECAP_SHARES: i64 = 50;

#[derive(Clone)]
pub struct StatsGrpc {
    state: AppState,
}

impl StatsGrpc {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }
}

fn new_share_token() -> String {
    let mut raw = [0u8; 32];
    rand::rng().fill_bytes(&mut raw);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw)
}

fn internal(error: impl std::fmt::Display) -> Status {
    Status::internal(error.to_string())
}

/// Loads the current user's recap snapshot. Disabled stats return an empty
/// snapshot with `enabled = false` rather than exposing retained events.
async fn load_recap_snapshot(
    db: &Database,
    user_id: uuid::Uuid,
    bounds: &RecapBounds,
) -> Result<RecapSnapshot, Status> {
    let enabled = db
        .get_listening_stats_enabled(user_id)
        .await
        .map_err(internal)?;
    if !enabled {
        return Ok(RecapSnapshot::empty(bounds, false));
    }
    let (totals, top_artists, top_tracks, top_albums) = db
        .recap_aggregates(user_id, bounds.start, bounds.end)
        .await
        .map_err(internal)?;
    Ok(RecapSnapshot::from_aggregates(
        bounds,
        totals,
        top_artists,
        top_tracks,
        top_albums,
    ))
}

fn share_expiry(now: DateTime<Utc>, ttl_secs: u64) -> Result<DateTime<Utc>, Status> {
    let ttl_secs = ttl_secs.max(60);
    let max_secs = MAX_SHARE_TTL_YEARS * 365 * 24 * 3600;
    let ttl_secs = i64::try_from(ttl_secs.min(max_secs as u64)).unwrap_or(max_secs);
    let ttl = Duration::try_seconds(ttl_secs)
        .ok_or_else(|| Status::internal("recap share TTL is out of range"))?;
    now.checked_add_signed(ttl)
        .ok_or_else(|| Status::internal("recap share expiry is out of range"))
}

#[tonic::async_trait]
impl StatsService for StatsGrpc {
    #[tracing::instrument(skip(self, request))]
    async fn get_settings(
        &self,
        request: Request<GetStatsSettingsRequest>,
    ) -> Result<Response<StatsSettings>, Status> {
        let auth = self.state.authenticate(&request)?;
        let enabled = self
            .state
            .db
            .get_listening_stats_enabled(auth.user_id)
            .await
            .map_err(internal)?;
        Ok(Response::new(StatsSettings { enabled }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn update_settings(
        &self,
        request: Request<UpdateStatsSettingsRequest>,
    ) -> Result<Response<StatsSettings>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let enabled = self
            .state
            .db
            .set_listening_stats_enabled(auth.user_id, req.enabled, req.purge_existing)
            .await
            .map_err(internal)?;
        Ok(Response::new(StatsSettings { enabled }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn record_listens(
        &self,
        request: Request<RecordListensRequest>,
    ) -> Result<Response<RecordListensResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let enabled = self
            .state
            .db
            .get_listening_stats_enabled(auth.user_id)
            .await
            .map_err(internal)?;
        if !enabled {
            return Err(Status::failed_precondition(
                "listening stats are disabled, enable opt-in first",
            ));
        }
        let events = validate_listens(&req.listens, Utc::now().timestamp_millis())
            .map_err(Status::invalid_argument)?;
        let (accepted, deduplicated) = self
            .state
            .db
            .record_listen_events(auth.user_id, &events)
            .await
            .map_err(internal)?;
        Ok(Response::new(RecordListensResponse {
            accepted,
            deduplicated,
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn get_recap(
        &self,
        request: Request<GetRecapRequest>,
    ) -> Result<Response<Recap>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let bounds =
            resolve_recap_period(&req.period, &req.anchor, req.utc_offset_minutes, Utc::now())
                .map_err(Status::invalid_argument)?;
        let snapshot = load_recap_snapshot(&self.state.db, auth.user_id, &bounds).await?;
        Ok(Response::new(snapshot.to_proto()))
    }

    #[tracing::instrument(skip(self, request))]
    async fn create_recap_share(
        &self,
        request: Request<CreateRecapShareRequest>,
    ) -> Result<Response<RecapShare>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let now = Utc::now();
        let bounds = resolve_recap_period(&req.period, &req.anchor, req.utc_offset_minutes, now)
            .map_err(Status::invalid_argument)?;
        let snapshot = load_recap_snapshot(&self.state.db, auth.user_id, &bounds).await?;
        let snapshot_json = serde_json::to_value(&snapshot).map_err(internal)?;
        let token = new_share_token();
        let expires_at = share_expiry(now, self.state.config.stats.recap_share_ttl_secs)?;
        let row = self
            .state
            .db
            .create_recap_share(
                &NewRecapShare {
                    user_id: auth.user_id,
                    token: &token,
                    period: &bounds.period,
                    anchor: &bounds.anchor,
                    utc_offset_minutes: bounds.utc_offset_minutes,
                    snapshot: &snapshot_json,
                    expires_at,
                },
                MAX_ACTIVE_RECAP_SHARES,
            )
            .await
            .map_err(|error| match error {
                DbError::RecapShareLimit(_) => Status::resource_exhausted(error.to_string()),
                other => internal(other),
            })?;
        Ok(Response::new(RecapShare {
            url_path: format!("/recap/{}", row.token),
            token: row.token,
            expires_at_unix_ms: row.expires_at.timestamp_millis(),
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn delete_recap_share(
        &self,
        request: Request<DeleteRecapShareRequest>,
    ) -> Result<Response<DeleteRecapShareResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let deleted = self
            .state
            .db
            .delete_recap_share(auth.user_id, req.token.trim())
            .await
            .map_err(internal)?;
        if !deleted {
            return Err(Status::not_found("recap share not found"));
        }
        Ok(Response::new(DeleteRecapShareResponse {}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::tests::{test_db, test_user};
    use crate::grpc::test_support::{authed_request, test_state};
    use kopuzer_proto::v1::ListenInput;
    use uuid::Uuid;

    fn at(iso: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(iso)
            .unwrap()
            .with_timezone(&Utc)
    }

    #[allow(clippy::too_many_arguments)]
    fn listen_at(
        client_id: &str,
        source: &str,
        track_key: &str,
        title: &str,
        artist: &str,
        album: &str,
        duration_ms: u64,
        played_at: DateTime<Utc>,
    ) -> ListenInput {
        ListenInput {
            source: source.into(),
            track_key: track_key.into(),
            title: title.into(),
            artist: artist.into(),
            album: album.into(),
            duration_ms,
            played_at_unix_ms: played_at.timestamp_millis(),
            recording_id: String::new(),
            isrc: String::new(),
            client_id: client_id.into(),
        }
    }

    async fn record(
        grpc: &StatsGrpc,
        state: &AppState,
        user: Uuid,
        listens: Vec<ListenInput>,
    ) -> Result<RecordListensResponse, Status> {
        grpc.record_listens(authed_request(
            state,
            user,
            RecordListensRequest { listens },
        ))
        .await
        .map(Response::into_inner)
    }

    async fn set_enabled(
        grpc: &StatsGrpc,
        state: &AppState,
        user: Uuid,
        enabled: bool,
        purge_existing: bool,
    ) -> StatsSettings {
        grpc.update_settings(authed_request(
            state,
            user,
            UpdateStatsSettingsRequest {
                enabled,
                purge_existing,
            },
        ))
        .await
        .unwrap()
        .into_inner()
    }

    async fn recap(
        grpc: &StatsGrpc,
        state: &AppState,
        user: Uuid,
        period: &str,
        anchor: &str,
        offset: i32,
    ) -> Recap {
        grpc.get_recap(authed_request(
            state,
            user,
            GetRecapRequest {
                period: period.into(),
                anchor: anchor.into(),
                utc_offset_minutes: offset,
            },
        ))
        .await
        .unwrap()
        .into_inner()
    }

    #[tokio::test]
    async fn recap_shares_are_capped_per_user() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let snapshot_json = serde_json::to_value(RecapSnapshot::default()).unwrap();
        let share = |token: String| async {
            let token = token;
            db.create_recap_share(
                &NewRecapShare {
                    user_id: user,
                    token: &token,
                    period: "month",
                    anchor: "2026-05",
                    utc_offset_minutes: 0,
                    snapshot: &snapshot_json,
                    expires_at: Utc::now() + Duration::hours(1),
                },
                2,
            )
            .await
        };
        share(format!("cap-a-{}", Uuid::new_v4())).await.unwrap();
        share(format!("cap-b-{}", Uuid::new_v4())).await.unwrap();
        let err = share(format!("cap-c-{}", Uuid::new_v4()))
            .await
            .unwrap_err();
        assert!(matches!(err, DbError::RecapShareLimit(2)));
    }

    #[tokio::test]
    async fn settings_default_disabled_and_record_requires_opt_in() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let state = test_state(db);
        let grpc = StatsGrpc::new(state.clone());

        let settings = grpc
            .get_settings(authed_request(&state, user, GetStatsSettingsRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert!(!settings.enabled);

        let listen = listen_at(
            "c1",
            "spotify",
            "track-1",
            "Song",
            "Artist",
            "Album",
            1000,
            at("2026-05-10T12:00:00Z"),
        );
        let err = record(&grpc, &state, user, vec![listen.clone()])
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            err.message(),
            "listening stats are disabled, enable opt-in first"
        );

        let settings = set_enabled(&grpc, &state, user, true, false).await;
        assert!(settings.enabled);
        let resp = record(&grpc, &state, user, vec![listen]).await.unwrap();
        assert_eq!(resp.accepted, 1);
        assert_eq!(resp.deduplicated, 0);

        let settings = set_enabled(&grpc, &state, user, false, false).await;
        assert!(!settings.enabled);
        let disabled = recap(&grpc, &state, user, "month", "2026-05", 0).await;
        assert!(!disabled.enabled);
        assert_eq!(disabled.total_plays, 0);

        // Disabling without purge keeps history for a later re-enable.
        set_enabled(&grpc, &state, user, true, false).await;
        let enabled = recap(&grpc, &state, user, "month", "2026-05", 0).await;
        assert!(enabled.enabled);
        assert_eq!(enabled.total_plays, 1);
    }

    #[tokio::test]
    async fn record_listens_validates_and_deduplicates_client_ids() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let state = test_state(db);
        let grpc = StatsGrpc::new(state.clone());
        set_enabled(&grpc, &state, user, true, false).await;

        let played = at("2026-05-10T12:00:00Z");
        let first = record(
            &grpc,
            &state,
            user,
            vec![
                listen_at("c1", "spotify", "t1", "One", "Artist", "", 1000, played),
                listen_at("c2", "spotify", "t2", "Two", "Artist", "", 1000, played),
            ],
        )
        .await
        .unwrap();
        assert_eq!((first.accepted, first.deduplicated), (2, 0));

        let retry = record(
            &grpc,
            &state,
            user,
            vec![
                listen_at("c1", "spotify", "t1", "One", "Artist", "", 1000, played),
                listen_at("c2", "spotify", "t2", "Two", "Artist", "", 1000, played),
                listen_at("c3", "spotify", "t3", "Three", "Artist", "", 1000, played),
            ],
        )
        .await
        .unwrap();
        assert_eq!((retry.accepted, retry.deduplicated), (1, 2));

        // Empty client ids are never deduplicated.
        let empty_ids = record(
            &grpc,
            &state,
            user,
            vec![
                listen_at("", "spotify", "t4", "Four", "Artist", "", 1000, played),
                listen_at("", "spotify", "t4", "Four", "Artist", "", 1000, played),
            ],
        )
        .await
        .unwrap();
        assert_eq!((empty_ids.accepted, empty_ids.deduplicated), (2, 0));

        let invalid_source = listen_at("c9", " ", "t9", "Nine", "Artist", "", 1000, played);
        assert_eq!(
            record(&grpc, &state, user, vec![invalid_source])
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        let zero_duration = listen_at("c9", "spotify", "t9", "Nine", "Artist", "", 0, played);
        assert_eq!(
            record(&grpc, &state, user, vec![zero_duration])
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        let future = listen_at(
            "c9",
            "spotify",
            "t9",
            "Nine",
            "Artist",
            "",
            1000,
            Utc::now() + Duration::minutes(6),
        );
        assert_eq!(
            record(&grpc, &state, user, vec![future])
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        let too_many = vec![listen_at("", "spotify", "t", "T", "A", "", 1000, played); 501];
        assert_eq!(
            record(&grpc, &state, user, too_many)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }

    #[tokio::test]
    async fn recap_aggregates_totals_tops_and_deterministic_ties() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let state = test_state(db);
        let grpc = StatsGrpc::new(state.clone());
        set_enabled(&grpc, &state, user, true, false).await;
        let t = at("2026-05-10T12:00:00Z");

        let resp = record(
            &grpc,
            &state,
            user,
            vec![
                listen_at("a1", "s1", "t1", "Song One", "Alpha", "Album A", 1000, t),
                listen_at("a2", "s1", "t1", "Song One", "Alpha", "Album A", 1000, t),
                listen_at("a3", "s1", "t2", "Song Two", "ALPHA", "Album A", 2000, t),
                listen_at("a4", "s2", "t1", "Song One Alt", "Alpha", "Album A", 500, t),
                listen_at("b1", "s1", "t3", "Song Three", "Beta", "Album B", 3000, t),
                listen_at("b2", "s1", "t3", "Song Three", "Beta", "Album B", 3000, t),
                listen_at("c1", "s1", "t4", "Song Four", "Charlie", "", 1000, t),
                listen_at("d1", "s1", "t5", "Song Five", "Delta", "Album C", 1000, t),
            ],
        )
        .await
        .unwrap();
        assert_eq!(resp.accepted, 8);

        let r = recap(&grpc, &state, user, "month", "2026-05", 0).await;
        assert!(r.enabled);
        assert_eq!(r.period, "month");
        assert_eq!(r.period_start, "2026-05-01T00:00:00Z");
        assert_eq!(r.period_end, "2026-06-01T00:00:00Z");
        assert_eq!(r.total_plays, 8);
        assert_eq!(r.total_ms, 12_500);
        assert_eq!(r.unique_artists, 4);
        assert_eq!(r.unique_tracks, 6);

        let artist_keys: Vec<&str> = r.top_artists.iter().map(|i| i.key.as_str()).collect();
        assert_eq!(artist_keys, vec!["alpha", "beta", "charlie", "delta"]);
        assert_eq!(r.top_artists[0].title, "Alpha");
        assert_eq!(r.top_artists[0].artist, "Alpha");
        assert_eq!(r.top_artists[0].plays, 4);
        assert_eq!(r.top_artists[0].total_ms, 4500);
        assert_eq!(r.top_artists[1].plays, 2);
        assert_eq!(r.top_artists[1].total_ms, 6000);

        let track_keys: Vec<&str> = r.top_tracks.iter().map(|i| i.key.as_str()).collect();
        assert_eq!(track_keys, vec!["t3", "t1", "t2", "t4", "t5", "t1"]);
        let track_plays: Vec<u64> = r.top_tracks.iter().map(|i| i.plays).collect();
        assert_eq!(track_plays, vec![2, 2, 1, 1, 1, 1]);
        let track_ms: Vec<u64> = r.top_tracks.iter().map(|i| i.total_ms).collect();
        assert_eq!(track_ms, vec![6000, 2000, 2000, 1000, 1000, 500]);

        let album_keys: Vec<&str> = r.top_albums.iter().map(|i| i.key.as_str()).collect();
        assert_eq!(album_keys, vec!["album a", "album b", "album c"]);
        assert_eq!(r.top_albums[0].plays, 4);
        assert_eq!(r.top_albums[0].title, "Album A");
    }

    #[tokio::test]
    async fn top_lists_are_limited_and_ties_sort_by_key() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let state = test_state(db);
        let grpc = StatsGrpc::new(state.clone());
        set_enabled(&grpc, &state, user, true, false).await;
        let t = at("2026-05-10T12:00:00Z");

        let listens: Vec<ListenInput> = (0..12)
            .map(|i| {
                listen_at(
                    &format!("c{i}"),
                    "s1",
                    &format!("track{i:02}"),
                    &format!("Title {i:02}"),
                    &format!("Artist {i:02}"),
                    &format!("Album {i:02}"),
                    1000,
                    t,
                )
            })
            .collect();
        record(&grpc, &state, user, listens).await.unwrap();

        let r = recap(&grpc, &state, user, "month", "2026-05", 0).await;
        assert_eq!(r.total_plays, 12);
        let artist_keys: Vec<&str> = r.top_artists.iter().map(|i| i.key.as_str()).collect();
        assert_eq!(
            artist_keys,
            vec![
                "artist 00",
                "artist 01",
                "artist 02",
                "artist 03",
                "artist 04"
            ]
        );
        let album_keys: Vec<&str> = r.top_albums.iter().map(|i| i.key.as_str()).collect();
        assert_eq!(
            album_keys,
            vec!["album 00", "album 01", "album 02", "album 03", "album 04"]
        );
        let track_keys: Vec<&str> = r.top_tracks.iter().map(|i| i.key.as_str()).collect();
        assert_eq!(
            track_keys,
            vec![
                "track00", "track01", "track02", "track03", "track04", "track05", "track06",
                "track07", "track08", "track09"
            ]
        );
    }

    #[tokio::test]
    async fn recap_period_bounds_use_utc_offset_and_half_open_ranges() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let state = test_state(db);
        let grpc = StatsGrpc::new(state.clone());
        set_enabled(&grpc, &state, user, true, false).await;

        // UTC+2: March 2026 runs from 2026-02-28T22:00:00Z to 2026-03-31T22:00:00Z.
        record(
            &grpc,
            &state,
            user,
            vec![
                listen_at(
                    "e1",
                    "s",
                    "before",
                    "Before",
                    "A",
                    "",
                    1000,
                    at("2026-02-28T21:59:59.999Z"),
                ),
                listen_at(
                    "e2",
                    "s",
                    "start",
                    "Start",
                    "A",
                    "",
                    1000,
                    at("2026-02-28T22:00:00Z"),
                ),
                listen_at(
                    "e3",
                    "s",
                    "inside",
                    "Inside",
                    "A",
                    "",
                    1000,
                    at("2026-03-31T21:59:59.999Z"),
                ),
                listen_at(
                    "e4",
                    "s",
                    "end",
                    "End",
                    "A",
                    "",
                    1000,
                    at("2026-03-31T22:00:00Z"),
                ),
                listen_at(
                    "e5",
                    "s",
                    "new-year-eve",
                    "New Year Eve",
                    "A",
                    "",
                    1000,
                    at("2026-01-01T04:59:59.999Z"),
                ),
                listen_at(
                    "e6",
                    "s",
                    "new-year",
                    "New Year",
                    "A",
                    "",
                    1000,
                    at("2026-01-01T05:00:00Z"),
                ),
            ],
        )
        .await
        .unwrap();

        let march = recap(&grpc, &state, user, "month", "2026-03", 120).await;
        assert_eq!(march.period_start, "2026-02-28T22:00:00Z");
        assert_eq!(march.period_end, "2026-03-31T22:00:00Z");
        assert_eq!(march.total_plays, 2);

        let february = recap(&grpc, &state, user, "month", "2026-02", 120).await;
        assert_eq!(february.total_plays, 1);

        // UTC-5: 2026 runs from 2026-01-01T05:00:00Z to 2027-01-01T05:00:00Z.
        let year = recap(&grpc, &state, user, "year", "2026", -300).await;
        assert_eq!(year.period_start, "2026-01-01T05:00:00Z");
        assert_eq!(year.period_end, "2027-01-01T05:00:00Z");
        // Everything from 2026-01-01T05:00Z onward is in the year; the 04:59Z
        // event belongs to 2025 in UTC-5.
        assert_eq!(year.total_plays, 5);

        let previous_year = recap(&grpc, &state, user, "year", "2025", -300).await;
        assert_eq!(previous_year.total_plays, 1);
    }

    #[tokio::test]
    async fn purge_existing_deletes_events_and_shares_while_plain_disable_keeps_them() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let state = test_state(db);
        let grpc = StatsGrpc::new(state.clone());
        set_enabled(&grpc, &state, user, true, false).await;
        let t = at("2026-05-10T12:00:00Z");
        record(
            &grpc,
            &state,
            user,
            vec![
                listen_at("p1", "s", "t1", "One", "A", "", 1000, t),
                listen_at("p2", "s", "t2", "Two", "A", "", 1000, t),
            ],
        )
        .await
        .unwrap();
        let share = grpc
            .create_recap_share(authed_request(
                &state,
                user,
                CreateRecapShareRequest {
                    period: "month".into(),
                    anchor: "2026-05".into(),
                    utc_offset_minutes: 0,
                },
            ))
            .await
            .unwrap()
            .into_inner();

        // Enabling with purge does not delete, and disabling without purge retains.
        set_enabled(&grpc, &state, user, true, true).await;
        let kept = recap(&grpc, &state, user, "month", "2026-05", 0).await;
        assert_eq!(kept.total_plays, 2);

        set_enabled(&grpc, &state, user, false, false).await;
        assert!(
            state
                .db
                .get_active_recap_share(&share.token)
                .await
                .unwrap()
                .is_some()
        );
        set_enabled(&grpc, &state, user, true, false).await;
        let still_here = recap(&grpc, &state, user, "month", "2026-05", 0).await;
        assert_eq!(still_here.total_plays, 2);

        set_enabled(&grpc, &state, user, false, true).await;
        assert!(
            state
                .db
                .get_active_recap_share(&share.token)
                .await
                .unwrap()
                .is_none()
        );
        set_enabled(&grpc, &state, user, true, false).await;
        let purged = recap(&grpc, &state, user, "month", "2026-05", 0).await;
        assert_eq!(purged.total_plays, 0);
        assert_eq!(purged.total_ms, 0);
        assert!(purged.top_tracks.is_empty());
    }

    #[tokio::test]
    async fn share_snapshot_is_frozen_and_shares_can_be_deleted() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let other = test_user(&db).await;
        let state = test_state(db);
        let grpc = StatsGrpc::new(state.clone());
        set_enabled(&grpc, &state, user, true, false).await;
        let t = at("2026-05-10T12:00:00Z");
        record(
            &grpc,
            &state,
            user,
            vec![
                listen_at("s1", "s", "t1", "One", "A", "", 1000, t),
                listen_at("s2", "s", "t2", "Two", "A", "", 1000, t),
            ],
        )
        .await
        .unwrap();

        let share = grpc
            .create_recap_share(authed_request(
                &state,
                user,
                CreateRecapShareRequest {
                    period: "month".into(),
                    anchor: "2026-05".into(),
                    utc_offset_minutes: 0,
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(share.url_path, format!("/recap/{}", share.token));
        assert!(share.token.len() >= 32);
        assert!(
            share
                .token
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        );
        let now_ms = Utc::now().timestamp_millis();
        assert!(share.expires_at_unix_ms > now_ms + 3_000_000);

        record(
            &grpc,
            &state,
            user,
            vec![
                listen_at("s3", "s", "t3", "Three", "B", "", 1000, t),
                listen_at("s4", "s", "t4", "Four", "B", "", 1000, t),
            ],
        )
        .await
        .unwrap();
        let frozen = state
            .db
            .get_active_recap_share(&share.token)
            .await
            .unwrap()
            .unwrap();
        let snapshot: RecapSnapshot = serde_json::from_value(frozen.snapshot).unwrap();
        assert_eq!(snapshot.total_plays, 2);
        assert_eq!(snapshot.period, "month");
        assert_eq!(snapshot.anchor, "2026-05");
        let live = recap(&grpc, &state, user, "month", "2026-05", 0).await;
        assert_eq!(live.total_plays, 4);

        // Another user cannot delete the share.
        let err = grpc
            .delete_recap_share(authed_request(
                &state,
                other,
                DeleteRecapShareRequest {
                    token: share.token.clone(),
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound);

        grpc.delete_recap_share(authed_request(
            &state,
            user,
            DeleteRecapShareRequest {
                token: share.token.clone(),
            },
        ))
        .await
        .unwrap();
        assert!(
            state
                .db
                .get_active_recap_share(&share.token)
                .await
                .unwrap()
                .is_none()
        );
        let err = grpc
            .delete_recap_share(authed_request(
                &state,
                user,
                DeleteRecapShareRequest { token: share.token },
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    async fn expired_shares_are_not_returned() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let snapshot = RecapSnapshot {
            period: "month".into(),
            anchor: "2026-05".into(),
            enabled: true,
            ..Default::default()
        };
        let token = format!("expired-{}", Uuid::new_v4());
        let snapshot_json = serde_json::to_value(&snapshot).unwrap();
        let row = db
            .create_recap_share(
                &NewRecapShare {
                    user_id: user,
                    token: &token,
                    period: "month",
                    anchor: "2026-05",
                    utc_offset_minutes: 0,
                    snapshot: &snapshot_json,
                    expires_at: Utc::now() - Duration::seconds(1),
                },
                50,
            )
            .await
            .unwrap();
        assert_eq!(row.token, token);
        assert!(db.get_active_recap_share(&token).await.unwrap().is_none());
    }
}
