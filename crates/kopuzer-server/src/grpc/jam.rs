use std::pin::Pin;

use chrono::Utc;
use futures_util::StreamExt;
use kopuzer_proto::v1::jam_service_server::JamService;
use kopuzer_proto::v1::{
    CreateRoomRequest, GetRoomRequest, JamClientFrame, JamClockPong, JamControlPolicy, JamFrameAck,
    JamMember, JamPlaybackState, JamRoom, JamServerFrame, JamTrack, JoinRoomRequest,
    LeaveRoomRequest, LeaveRoomResponse, SendJamFrameRequest, WatchJamRoomRequest,
    jam_client_frame, jam_server_frame,
};
use rand::Rng;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use crate::db::{JamRoomRow, StoredJamState, StoredJamTrack};
use crate::grpc::AppState;
use crate::redis_store::{JamPresence, jam_room_channel};

const INVITE_ALPHABET: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum JamBroadcast {
    PlaybackUpdated {
        state: StoredJamState,
    },
    MemberJoined {
        user_id: String,
        display_name: String,
        device_id: String,
        is_host: bool,
        joined_at_unix_ms: i64,
    },
    MemberLeft {
        user_id: String,
    },
}

enum FrameEffect {
    Ignored,
    ClockPong(JamClockPong),
    Error(String),
    RoomGone,
}

#[derive(Clone)]
pub struct JamGrpc {
    state: AppState,
}

impl JamGrpc {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }

    /// The devices connected to the room right now. A Redis failure drops the list, not the request.
    async fn members(&self, room_id: Uuid) -> Vec<JamMember> {
        load_members(&self.state, room_id).await
    }
}

async fn load_members(state: &AppState, room_id: Uuid) -> Vec<JamMember> {
    match state.redis.list_jam_members(&room_id.to_string()).await {
        Ok(members) => members.into_iter().map(presence_to_proto).collect(),
        Err(error) => {
            tracing::warn!(%error, %room_id, "failed to list jam members");
            Vec::new()
        }
    }
}

fn presence_to_proto(p: JamPresence) -> JamMember {
    JamMember {
        user_id: p.user_id,
        display_name: p.display_name,
        device_id: p.device_id,
        is_host: p.is_host,
        joined_at_unix_ms: p.joined_at_unix_ms,
    }
}

async fn publish_playback_state(
    state: &AppState,
    channel: &str,
    jam_state: StoredJamState,
) -> FrameEffect {
    if let Ok(json) = serde_json::to_string(&JamBroadcast::PlaybackUpdated { state: jam_state })
        && let Err(error) = state.redis.publish(channel, &json).await
    {
        tracing::warn!(%error, "failed to publish jam playback update");
    }
    FrameEffect::Ignored
}

async fn apply_client_frame(
    state: &AppState,
    room_id: Uuid,
    user_id: &str,
    user_display_name: &str,
    is_host: bool,
    channel: &str,
    payload: Option<jam_client_frame::Payload>,
) -> FrameEffect {
    match payload {
        Some(jam_client_frame::Payload::ClockPing(ping)) => {
            let received = Utc::now().timestamp_millis();
            FrameEffect::ClockPong(JamClockPong {
                client_sent_ms: ping.client_sent_ms,
                server_received_ms: received,
                server_sent_ms: Utc::now().timestamp_millis(),
            })
        }
        Some(jam_client_frame::Payload::SetPlayback(cmd)) => {
            let Ok(Some(current_room)) = state.db.get_jam_room_by_id(room_id).await else {
                return FrameEffect::RoomGone;
            };
            let policy = JamControlPolicy::try_from(i32::from(current_room.policy))
                .unwrap_or(JamControlPolicy::HostTransportSharedQueue);
            let allowed = is_host || policy == JamControlPolicy::Everyone;
            if !allowed {
                return FrameEffect::Error("only the Jam host can control playback".to_string());
            }
            let mut jam_state: StoredJamState =
                serde_json::from_value(current_room.state_json).unwrap_or_default();
            jam_state.rev += 1;
            jam_state.current_index = cmd.current_index;
            jam_state.playing = cmd.playing;
            jam_state.anchor_server_ms = Utc::now().timestamp_millis();
            jam_state.anchor_position_ms = cmd.position_ms;
            if state
                .db
                .update_jam_room_state(room_id, &jam_state)
                .await
                .is_ok()
            {
                publish_playback_state(state, channel, jam_state).await
            } else {
                FrameEffect::Error("failed to update Jam playback state".to_string())
            }
        }
        Some(jam_client_frame::Payload::Enqueue(enq)) => {
            let Ok(Some(current_room)) = state.db.get_jam_room_by_id(room_id).await else {
                return FrameEffect::RoomGone;
            };
            let policy = JamControlPolicy::try_from(i32::from(current_room.policy))
                .unwrap_or(JamControlPolicy::HostTransportSharedQueue);
            let allowed = is_host || policy != JamControlPolicy::HostOnly;
            if !allowed {
                return FrameEffect::Error("only the Jam host can add tracks".to_string());
            }
            let mut jam_state: StoredJamState =
                serde_json::from_value(current_room.state_json).unwrap_or_default();
            let added: Vec<StoredJamTrack> = enq
                .tracks
                .into_iter()
                .map(|t| proto_to_stored_track(t, user_id, user_display_name))
                .collect();
            if enq.play_next && !jam_state.queue.is_empty() {
                let insert_at = ((jam_state.current_index as usize) + 1).min(jam_state.queue.len());
                jam_state.queue.splice(insert_at..insert_at, added);
            } else {
                jam_state.queue.extend(added);
            }
            jam_state.rev += 1;
            if state
                .db
                .update_jam_room_state(room_id, &jam_state)
                .await
                .is_ok()
            {
                publish_playback_state(state, channel, jam_state).await
            } else {
                FrameEffect::Error("failed to update Jam queue".to_string())
            }
        }
        Some(jam_client_frame::Payload::RemoveTrack(rem)) => {
            let Ok(Some(current_room)) = state.db.get_jam_room_by_id(room_id).await else {
                return FrameEffect::RoomGone;
            };
            let policy = JamControlPolicy::try_from(i32::from(current_room.policy))
                .unwrap_or(JamControlPolicy::HostTransportSharedQueue);
            let allowed = is_host || policy == JamControlPolicy::Everyone;
            if !allowed {
                return FrameEffect::Error(
                    "not allowed to remove tracks from this Jam".to_string(),
                );
            }
            let mut jam_state: StoredJamState =
                serde_json::from_value(current_room.state_json).unwrap_or_default();
            jam_state.queue.retain(|t| t.entry_id != rem.entry_id);
            jam_state.rev += 1;
            if state
                .db
                .update_jam_room_state(room_id, &jam_state)
                .await
                .is_ok()
            {
                publish_playback_state(state, channel, jam_state).await
            } else {
                FrameEffect::Error("failed to update Jam queue".to_string())
            }
        }
        Some(jam_client_frame::Payload::Hello(_)) | None => FrameEffect::Ignored,
    }
}

fn broadcast_to_server_frame(event: JamBroadcast) -> JamServerFrame {
    let payload = match event {
        JamBroadcast::PlaybackUpdated { state } => {
            jam_server_frame::Payload::PlaybackUpdated(stored_state_to_proto(state))
        }
        JamBroadcast::MemberJoined {
            user_id,
            display_name,
            device_id,
            is_host,
            joined_at_unix_ms,
        } => jam_server_frame::Payload::MemberJoined(JamMember {
            user_id,
            display_name,
            device_id,
            is_host,
            joined_at_unix_ms,
        }),
        JamBroadcast::MemberLeft { user_id } => {
            jam_server_frame::Payload::MemberLeftUserId(user_id)
        }
    };
    JamServerFrame {
        payload: Some(payload),
    }
}

#[tonic::async_trait]
impl JamService for JamGrpc {
    type JamStreamStream = Pin<Box<dyn Stream<Item = Result<JamServerFrame, Status>> + Send>>;
    type WatchJamRoomStream = Pin<Box<dyn Stream<Item = Result<JamServerFrame, Status>> + Send>>;

    #[tracing::instrument(skip(self, request))]
    async fn create_room(
        &self,
        request: Request<CreateRoomRequest>,
    ) -> Result<Response<JamRoom>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let user = self
            .state
            .db
            .find_user_by_id(auth.user_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("user not found"))?;

        let name = if req.name.trim().is_empty() {
            format!("{}'s Jam", user.display_name)
        } else {
            req.name.trim().to_string()
        };
        let policy = match JamControlPolicy::try_from(req.policy)
            .unwrap_or(JamControlPolicy::HostTransportSharedQueue)
        {
            JamControlPolicy::Unspecified => JamControlPolicy::HostTransportSharedQueue,
            other => other,
        };
        let now_ms = Utc::now().timestamp_millis();
        let queue = req
            .initial_queue
            .into_iter()
            .map(|t| proto_to_stored_track(t, &user.id.to_string(), &user.display_name))
            .collect();
        let initial_state = StoredJamState {
            rev: 1,
            current_index: 0,
            playing: false,
            anchor_server_ms: now_ms,
            anchor_position_ms: 0,
            queue,
        };

        let invite_code = generate_invite_code();
        let row = self
            .state
            .db
            .create_jam_room(
                auth.user_id,
                &invite_code,
                &name,
                policy as i16,
                req.is_public,
                &initial_state,
            )
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        Ok(Response::new(room_row_to_proto(&row, Vec::new())))
    }

    async fn join_room(
        &self,
        request: Request<JoinRoomRequest>,
    ) -> Result<Response<JamRoom>, Status> {
        let _auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let row = self
            .state
            .db
            .get_jam_room_by_code(&req.invite_code)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("jam room not found"))?;
        let members = self.members(row.id).await;
        Ok(Response::new(room_row_to_proto(&row, members)))
    }

    async fn leave_room(
        &self,
        request: Request<LeaveRoomRequest>,
    ) -> Result<Response<LeaveRoomResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        if let Ok(room_id) = Uuid::parse_str(req.room_id.trim()) {
            if let Err(error) = self
                .state
                .redis
                .remove_jam_member(&room_id.to_string(), &auth.device_id)
                .await
            {
                tracing::warn!(%error, %room_id, "failed to remove jam member");
            }
            let msg = JamBroadcast::MemberLeft {
                user_id: auth.user_id.to_string(),
            };
            if let Ok(json) = serde_json::to_string(&msg) {
                let _ = self
                    .state
                    .redis
                    .publish(&jam_room_channel(&room_id.to_string()), &json)
                    .await;
            }
        }
        Ok(Response::new(LeaveRoomResponse {}))
    }

    async fn get_room(
        &self,
        request: Request<GetRoomRequest>,
    ) -> Result<Response<JamRoom>, Status> {
        let _auth = self.state.authenticate(&request)?;
        let room_id = Uuid::parse_str(request.into_inner().room_id.trim())
            .map_err(|_| Status::invalid_argument("invalid room_id"))?;
        let row = self
            .state
            .db
            .get_jam_room_by_id(room_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("jam room not found"))?;
        let members = self.members(room_id).await;
        Ok(Response::new(room_row_to_proto(&row, members)))
    }

    #[tracing::instrument(skip(self, request))]
    async fn jam_stream(
        &self,
        request: Request<Streaming<JamClientFrame>>,
    ) -> Result<Response<Self::JamStreamStream>, Status> {
        let auth = self.state.authenticate(&request)?;
        let user = self
            .state
            .db
            .find_user_by_id(auth.user_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("user not found"))?;

        let mut inbound = request.into_inner();
        let state = self.state.clone();
        let (tx, rx) = mpsc::channel::<Result<JamServerFrame, Status>>(128);

        tokio::spawn(async move {
            let Some(Ok(first)) = inbound.next().await else {
                return;
            };
            let Some(jam_client_frame::Payload::Hello(hello)) = first.payload else {
                let _ = tx
                    .send(Err(Status::invalid_argument(
                        "first JamStream message must be JamHello",
                    )))
                    .await;
                return;
            };
            let Ok(room_id) = Uuid::parse_str(hello.room_id.trim()) else {
                let _ = tx
                    .send(Err(Status::invalid_argument("invalid room_id")))
                    .await;
                return;
            };
            let Ok(Some(room)) = state.db.get_jam_room_by_id(room_id).await else {
                let _ = tx.send(Err(Status::not_found("jam room not found"))).await;
                return;
            };

            let device_id = if hello.device_id.trim().is_empty() {
                auth.device_id.clone()
            } else {
                hello.device_id.trim().to_string()
            };
            let is_host = room.host_user_id == auth.user_id;
            let channel = jam_room_channel(&room_id.to_string());
            let user_id = user.id.to_string();
            let display_name = user.display_name.clone();

            let mut pubsub = match state.redis.open_pubsub().await {
                Ok(ps) => ps,
                Err(error) => {
                    tracing::error!(%error, "failed to open Redis pubsub for jam stream");
                    return;
                }
            };
            if pubsub.subscribe(&channel).await.is_err() {
                return;
            }
            let mut pubsub_stream = pubsub.into_on_message();
            state.metrics.active_jam_members.inc();

            let joined_at = Utc::now().timestamp_millis();
            let room_key = room_id.to_string();
            let presence = JamPresence {
                user_id: user_id.clone(),
                display_name: display_name.clone(),
                device_id: device_id.clone(),
                is_host,
                joined_at_unix_ms: joined_at,
            };
            // Registered before the snapshot, so a late joiner sees everyone already here and itself.
            let mut members = match state.redis.add_jam_member(&room_key, &presence).await {
                Ok(()) => load_members(&state, room_id).await,
                Err(error) => {
                    tracing::warn!(%error, %room_id, "failed to register jam member");
                    Vec::new()
                }
            };
            if !members.iter().any(|m| m.device_id == device_id) {
                members.push(presence_to_proto(presence));
            }
            if tx
                .send(Ok(JamServerFrame {
                    payload: Some(jam_server_frame::Payload::RoomSnapshot(room_row_to_proto(
                        &room, members,
                    ))),
                }))
                .await
                .is_err()
            {
                state.metrics.active_jam_members.dec();
                let _ = state.redis.remove_jam_member(&room_key, &device_id).await;
                return;
            }

            if let Ok(json) = serde_json::to_string(&JamBroadcast::MemberJoined {
                user_id: user_id.clone(),
                display_name: display_name.clone(),
                device_id: device_id.clone(),
                is_host,
                joined_at_unix_ms: joined_at,
            }) {
                let _ = state.redis.publish(&channel, &json).await;
            }

            loop {
                tokio::select! {
                    incoming = inbound.next() => {
                        match incoming {
                            Some(Ok(frame)) => match apply_client_frame(
                                &state,
                                room_id,
                                &user_id,
                                &display_name,
                                is_host,
                                &channel,
                                frame.payload,
                            ).await {
                                FrameEffect::ClockPong(pong) => {
                                    let frame = JamServerFrame {
                                        payload: Some(jam_server_frame::Payload::ClockPong(pong)),
                                    };
                                    if tx.send(Ok(frame)).await.is_err() {
                                        break;
                                    }
                                }
                                FrameEffect::Error(msg) => {
                                    if tx.send(Ok(error_frame(&msg))).await.is_err() {
                                        break;
                                    }
                                }
                                FrameEffect::RoomGone => break,
                                FrameEffect::Ignored => {}
                            },
                            Some(Err(_)) | None => break,
                        }
                    }
                    msg = pubsub_stream.next() => {
                        let Some(msg) = msg else { break };
                        let Ok(raw) = msg.get_payload::<String>() else { continue };
                        let Ok(event) = serde_json::from_str::<JamBroadcast>(&raw) else { continue };
                        if tx.send(Ok(broadcast_to_server_frame(event))).await.is_err() {
                            break;
                        }
                    }
                }
            }

            state.metrics.active_jam_members.dec();
            if let Err(error) = state.redis.remove_jam_member(&room_key, &device_id).await {
                tracing::warn!(%error, %room_id, "failed to remove jam member");
            }
            if let Ok(json) = serde_json::to_string(&JamBroadcast::MemberLeft {
                user_id: user_id.clone(),
            }) {
                let _ = state.redis.publish(&channel, &json).await;
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    #[tracing::instrument(skip(self, request))]
    async fn send_jam_frame(
        &self,
        request: Request<SendJamFrameRequest>,
    ) -> Result<Response<JamFrameAck>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let room_id = Uuid::parse_str(req.room_id.trim())
            .map_err(|_| Status::invalid_argument("invalid room_id"))?;
        let user = self
            .state
            .db
            .find_user_by_id(auth.user_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("user not found"))?;
        let room = self
            .state
            .db
            .get_jam_room_by_id(room_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("jam room not found"))?;
        let Some(frame) = req.frame else {
            return Ok(Response::new(JamFrameAck {
                accepted: false,
                error: "missing Jam frame".to_string(),
                ..Default::default()
            }));
        };
        let device_id = if req.device_id.trim().is_empty() {
            auth.device_id
        } else {
            req.device_id.trim().to_string()
        };
        let is_host = room.host_user_id == auth.user_id;
        let channel = jam_room_channel(&room_id.to_string());
        let user_id = user.id.to_string();
        let is_ping = matches!(frame.payload, Some(jam_client_frame::Payload::ClockPing(_)));
        // State-changing frames come only from a device that is watching the
        // room, so knowing a room id is not enough to drive someone's Jam.
        if !is_ping
            && !self
                .state
                .redis
                .is_jam_member(&room_id.to_string(), &device_id, &user_id)
                .await
                .map_err(|e| Status::internal(e.to_string()))?
        {
            return Err(Status::failed_precondition(
                "open WatchJamRoom or JamStream for this device before sending Jam frames",
            ));
        }
        let effect = apply_client_frame(
            &self.state,
            room_id,
            &user_id,
            &user.display_name,
            is_host,
            &channel,
            frame.payload,
        )
        .await;
        let ack = match effect {
            FrameEffect::Ignored => JamFrameAck {
                accepted: true,
                ..Default::default()
            },
            FrameEffect::Error(error) => JamFrameAck {
                accepted: false,
                error,
                ..Default::default()
            },
            FrameEffect::RoomGone => JamFrameAck {
                accepted: false,
                error: "jam room not found".to_string(),
                ..Default::default()
            },
            // Returned only to the sender: broadcasting would fan every
            // member's pings out to the whole room and add the Redis hop to
            // the measured round trip.
            FrameEffect::ClockPong(pong) => JamFrameAck {
                accepted: true,
                error: String::new(),
                clock_pong: Some(pong),
            },
        };
        tracing::debug!(
            %room_id,
            %device_id,
            accepted = ack.accepted,
            "processed unary Jam frame"
        );
        Ok(Response::new(ack))
    }

    #[tracing::instrument(skip(self, request))]
    async fn watch_jam_room(
        &self,
        request: Request<WatchJamRoomRequest>,
    ) -> Result<Response<Self::WatchJamRoomStream>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let room_id = Uuid::parse_str(req.room_id.trim())
            .map_err(|_| Status::invalid_argument("invalid room_id"))?;
        let user = self
            .state
            .db
            .find_user_by_id(auth.user_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("user not found"))?;
        let room = self
            .state
            .db
            .get_jam_room_by_id(room_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("jam room not found"))?;
        let device_id = if req.device_id.trim().is_empty() {
            auth.device_id
        } else {
            req.device_id.trim().to_string()
        };

        let state = self.state.clone();
        let (tx, rx) = mpsc::channel::<Result<JamServerFrame, Status>>(128);
        tokio::spawn(async move {
            let is_host = room.host_user_id == auth.user_id;
            let channel = jam_room_channel(&room_id.to_string());
            let user_id = user.id.to_string();
            let display_name = user.display_name.clone();

            let mut pubsub = match state.redis.open_pubsub().await {
                Ok(ps) => ps,
                Err(error) => {
                    tracing::error!(%error, "failed to open Redis pubsub for jam watcher");
                    return;
                }
            };
            if pubsub.subscribe(&channel).await.is_err() {
                return;
            }
            let mut pubsub_stream = pubsub.into_on_message();
            state.metrics.active_jam_members.inc();

            let joined_at = Utc::now().timestamp_millis();
            let room_key = room_id.to_string();
            let presence = JamPresence {
                user_id: user_id.clone(),
                display_name: display_name.clone(),
                device_id: device_id.clone(),
                is_host,
                joined_at_unix_ms: joined_at,
            };
            let mut members = match state.redis.add_jam_member(&room_key, &presence).await {
                Ok(()) => load_members(&state, room_id).await,
                Err(error) => {
                    tracing::warn!(%error, %room_id, "failed to register jam watcher");
                    Vec::new()
                }
            };
            if !members.iter().any(|m| m.device_id == device_id) {
                members.push(presence_to_proto(presence));
            }
            if tx
                .send(Ok(JamServerFrame {
                    payload: Some(jam_server_frame::Payload::RoomSnapshot(room_row_to_proto(
                        &room, members,
                    ))),
                }))
                .await
                .is_err()
            {
                state.metrics.active_jam_members.dec();
                let _ = state.redis.remove_jam_member(&room_key, &device_id).await;
                return;
            }

            if let Ok(json) = serde_json::to_string(&JamBroadcast::MemberJoined {
                user_id: user_id.clone(),
                display_name: display_name.clone(),
                device_id: device_id.clone(),
                is_host,
                joined_at_unix_ms: joined_at,
            }) {
                let _ = state.redis.publish(&channel, &json).await;
            }

            loop {
                tokio::select! {
                    _ = tx.closed() => break,
                    msg = pubsub_stream.next() => {
                        let Some(msg) = msg else { break };
                        let Ok(raw) = msg.get_payload::<String>() else { continue };
                        let Ok(event) = serde_json::from_str::<JamBroadcast>(&raw) else { continue };
                        if tx.send(Ok(broadcast_to_server_frame(event))).await.is_err() {
                            break;
                        }
                    }
                }
            }

            state.metrics.active_jam_members.dec();
            if let Err(error) = state.redis.remove_jam_member(&room_key, &device_id).await {
                tracing::warn!(%error, %room_id, "failed to remove jam watcher");
            }
            if let Ok(json) = serde_json::to_string(&JamBroadcast::MemberLeft {
                user_id: user_id.clone(),
            }) {
                let _ = state.redis.publish(&channel, &json).await;
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

fn generate_invite_code() -> String {
    let mut rng = rand::rng();
    (0..6)
        .map(|_| {
            let idx = rng.random_range(0..INVITE_ALPHABET.len());
            INVITE_ALPHABET[idx] as char
        })
        .collect()
}

fn error_frame(msg: &str) -> JamServerFrame {
    JamServerFrame {
        payload: Some(jam_server_frame::Payload::ErrorMessage(msg.to_string())),
    }
}

fn proto_to_stored_track(t: JamTrack, user_id: &str, user_name: &str) -> StoredJamTrack {
    StoredJamTrack {
        entry_id: if t.entry_id.is_empty() {
            Uuid::new_v4().to_string()
        } else {
            t.entry_id
        },
        title: t.title,
        artist: t.artist,
        album: t.album,
        duration_ms: t.duration_ms,
        musicbrainz_recording_id: t.musicbrainz_recording_id,
        isrc: t.isrc,
        source_hints: t.source_hints,
        added_by_user_id: user_id.to_string(),
        added_by_name: user_name.to_string(),
    }
}

fn stored_state_to_proto(state: StoredJamState) -> JamPlaybackState {
    JamPlaybackState {
        rev: state.rev,
        current_index: state.current_index,
        playing: state.playing,
        anchor_server_ms: state.anchor_server_ms,
        anchor_position_ms: state.anchor_position_ms,
        queue: state
            .queue
            .into_iter()
            .map(|t| JamTrack {
                entry_id: t.entry_id,
                title: t.title,
                artist: t.artist,
                album: t.album,
                duration_ms: t.duration_ms,
                musicbrainz_recording_id: t.musicbrainz_recording_id,
                isrc: t.isrc,
                source_hints: t.source_hints,
                added_by_user_id: t.added_by_user_id,
                added_by_name: t.added_by_name,
            })
            .collect(),
    }
}

fn room_row_to_proto(row: &JamRoomRow, members: Vec<JamMember>) -> JamRoom {
    let playback: StoredJamState =
        serde_json::from_value(row.state_json.clone()).unwrap_or_default();
    JamRoom {
        room_id: row.id.to_string(),
        invite_code: row.invite_code.clone(),
        name: row.name.clone(),
        host_user_id: row.host_user_id.to_string(),
        policy: i32::from(row.policy),
        playback: Some(stored_state_to_proto(playback)),
        members,
        created_at_unix_ms: row.created_at.timestamp_millis(),
        is_public: row.is_public,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;

    use kopuzer_proto::v1::{JamClockPing, JamSetPlayback};
    use tonic::metadata::MetadataValue;

    use crate::auth::mint_access_token;
    use crate::auth::oauth::OAuthVerifier;
    use crate::auth::passkey::PasskeyService;
    use crate::config::{
        BackupConfig, Config, FamilyConfig, JwtConfig, LockerConfig, MetadataConfig, OAuthConfig,
        PairingConfig, PasskeyConfig, RateLimitConfig, ScrobbleConfig, SelfHostConfig,
        SocialConfig, StatsConfig, TelemetryConfig,
    };
    use crate::db::tests::{test_db, test_user};
    use crate::locker::Locker;
    use crate::redis_store::RedisStore;
    use crate::self_host::SelfHostLibrary;
    use crate::telemetry::Metrics;

    #[test]
    fn room_conversion_reports_public_flag() {
        let row = JamRoomRow {
            id: Uuid::new_v4(),
            invite_code: "ABC234".into(),
            name: "Room".into(),
            host_user_id: Uuid::new_v4(),
            policy: 1,
            is_public: true,
            state_json: serde_json::json!({}),
            created_at: Utc::now(),
        };
        assert!(room_row_to_proto(&row, Vec::new()).is_public);
        let private = JamRoomRow {
            is_public: false,
            ..row
        };
        assert!(!room_row_to_proto(&private, Vec::new()).is_public);
    }

    async fn test_state() -> Option<AppState> {
        let db = test_db().await?;
        let redis_url = std::env::var("KOPUZER_TEST_REDIS_URL").ok()?;
        let rate_limit = RateLimitConfig {
            max_login_attempts: 3,
            cooldown_secs: 3600,
        };
        let redis = RedisStore::connect(&redis_url, rate_limit.clone())
            .await
            .ok()?;
        let passkey = PasskeyConfig {
            enabled: false,
            rp_id: "localhost".into(),
            rp_origin: "http://localhost:8080".into(),
            rp_name: "Kopuz".into(),
        };
        let config = Config {
            grpc_addr: "127.0.0.1:50051".parse::<SocketAddr>().ok()?,
            http_addr: "127.0.0.1:8080".parse::<SocketAddr>().ok()?,
            database_url: String::new(),
            redis_url: redis_url.clone(),
            trust_proxy_headers: false,
            jwt: JwtConfig {
                secret: "test-secret-that-is-at-least-32-characters-long".into(),
                issuer: "kopuzer-test".into(),
                access_ttl: Duration::from_secs(900),
                refresh_ttl: Duration::from_secs(3600),
            },
            rate_limit,
            oauth: OAuthConfig::default(),
            passkey: passkey.clone(),
            locker: LockerConfig::for_test(),
            family: FamilyConfig::default(),
            stats: StatsConfig {
                recap_share_ttl_secs: 3600,
            },
            social: SocialConfig {
                now_playing_ttl_secs: 600,
                playlist_share_ttl_secs: 90 * 24 * 60 * 60,
            },
            pairing: PairingConfig {
                ttl: Duration::from_secs(120),
            },
            backup: BackupConfig {
                max_bytes: 64 * 1024 * 1024,
                max_per_device: 5,
                max_per_user: 20,
            },
            telemetry: TelemetryConfig {
                otel_enabled: false,
                otlp_endpoint: String::new(),
                service_name: "kopuzer-test".into(),
                prometheus_metrics_enabled: false,
                json_logs: false,
            },
            web_player_enabled: true,
            web_player_allowed_origins: vec!["*".into()],
            web_player_dir: std::path::PathBuf::new(),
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
            self_host: SelfHostConfig::default(),
            scrobble: ScrobbleConfig::default(),
        };
        let library = Arc::new(SelfHostLibrary::from_config(&config.self_host).ok()?);
        let metrics = Arc::new(Metrics::new().ok()?);
        let locker = Locker::new(db.clone(), &config.locker, Arc::clone(&metrics)).ok()?;
        let family =
            crate::family::FamilyService::new(db.clone(), locker.clone(), config.family.clone());
        Some(AppState {
            config: Arc::new(config),
            db,
            redis,
            oauth: OAuthVerifier::new(OAuthConfig::default()).ok()?,
            passkeys: PasskeyService::new(&passkey).ok()?,
            locker,
            family,
            metrics,
            library,
        })
    }

    fn token_for(state: &AppState, user_id: Uuid, device_id: &str) -> String {
        mint_access_token(&state.config.jwt, user_id, device_id)
            .expect("mint test token")
            .0
    }

    fn authed<T>(message: T, token: &str) -> Request<T> {
        let mut req = Request::new(message);
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {token}")).expect("auth metadata"),
        );
        req
    }

    async fn create_room(state: &AppState, host: Uuid, policy: JamControlPolicy) -> JamRoomRow {
        let code = Uuid::new_v4()
            .simple()
            .to_string()
            .chars()
            .take(6)
            .collect::<String>()
            .to_uppercase();
        state
            .db
            .create_jam_room(
                host,
                &code,
                "Test Jam",
                policy as i16,
                false,
                &StoredJamState::default(),
            )
            .await
            .expect("create jam room")
    }

    /// Opens a watch for `device_id` and waits for its snapshot, so the
    /// device is registered as present in the room.
    async fn watch(
        grpc: &JamGrpc,
        token: &str,
        room_id: Uuid,
        device_id: &str,
    ) -> <JamGrpc as JamService>::WatchJamRoomStream {
        let mut stream = grpc
            .watch_jam_room(authed(
                WatchJamRoomRequest {
                    room_id: room_id.to_string(),
                    device_id: device_id.into(),
                },
                token,
            ))
            .await
            .expect("watch jam room")
            .into_inner();
        let first = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("snapshot timeout")
            .expect("snapshot stream ended")
            .expect("snapshot error");
        assert!(matches!(
            first.payload,
            Some(jam_server_frame::Payload::RoomSnapshot(_))
        ));
        stream
    }

    fn playback_frame(playing: bool, position_ms: u64) -> JamClientFrame {
        JamClientFrame {
            payload: Some(jam_client_frame::Payload::SetPlayback(JamSetPlayback {
                current_index: 0,
                playing,
                position_ms,
            })),
        }
    }

    #[tokio::test]
    async fn jam_web_rpcs_require_auth_and_validate_requests() {
        let Some(state) = test_state().await else {
            return;
        };
        let grpc = JamGrpc::new(state.clone());

        let err = grpc
            .send_jam_frame(Request::new(SendJamFrameRequest {
                room_id: "bad".into(),
                device_id: String::new(),
                frame: None,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);

        let err = match grpc
            .watch_jam_room(Request::new(WatchJamRoomRequest {
                room_id: "bad".into(),
                device_id: String::new(),
            }))
            .await
        {
            Ok(_) => panic!("expected unauthenticated watch request"),
            Err(err) => err,
        };
        assert_eq!(err.code(), tonic::Code::Unauthenticated);

        let user = test_user(&state.db).await;
        let token = token_for(&state, user, "web-device");

        let err = grpc
            .send_jam_frame(authed(
                SendJamFrameRequest {
                    room_id: "not-a-uuid".into(),
                    device_id: "web-device".into(),
                    frame: None,
                },
                &token,
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        let err = grpc
            .send_jam_frame(authed(
                SendJamFrameRequest {
                    room_id: Uuid::new_v4().to_string(),
                    device_id: "web-device".into(),
                    frame: None,
                },
                &token,
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound);

        let room = create_room(&state, user, JamControlPolicy::HostTransportSharedQueue).await;
        let ack = grpc
            .send_jam_frame(authed(
                SendJamFrameRequest {
                    room_id: room.id.to_string(),
                    device_id: "web-device".into(),
                    frame: None,
                },
                &token,
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(!ack.accepted);
        assert_eq!(ack.error, "missing Jam frame");
    }

    #[tokio::test]
    async fn send_jam_frame_enforces_room_policy() {
        let Some(state) = test_state().await else {
            return;
        };
        let host = test_user(&state.db).await;
        let member = test_user(&state.db).await;
        let host_token = token_for(&state, host, "web-host");
        let member_token = token_for(&state, member, "web-member");
        let room = create_room(&state, host, JamControlPolicy::HostOnly).await;
        let grpc = JamGrpc::new(state.clone());
        let _host_watch = watch(&grpc, &host_token, room.id, "web-host").await;
        let _member_watch = watch(&grpc, &member_token, room.id, "web-member").await;

        let host_ack = grpc
            .send_jam_frame(authed(
                SendJamFrameRequest {
                    room_id: room.id.to_string(),
                    device_id: "web-host".into(),
                    frame: Some(playback_frame(true, 1500)),
                },
                &host_token,
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(host_ack.accepted, "host frame error: {}", host_ack.error);
        let stored = state.db.get_jam_room_by_id(room.id).await.unwrap().unwrap();
        let playback: StoredJamState = serde_json::from_value(stored.state_json).unwrap();
        assert!(playback.playing);
        assert_eq!(playback.anchor_position_ms, 1500);

        let member_ack = grpc
            .send_jam_frame(authed(
                SendJamFrameRequest {
                    room_id: room.id.to_string(),
                    device_id: "web-member".into(),
                    frame: Some(playback_frame(false, 0)),
                },
                &member_token,
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(!member_ack.accepted);
        assert_eq!(member_ack.error, "only the Jam host can control playback");

        let enqueue_ack = grpc
            .send_jam_frame(authed(
                SendJamFrameRequest {
                    room_id: room.id.to_string(),
                    device_id: "web-member".into(),
                    frame: Some(JamClientFrame {
                        payload: Some(jam_client_frame::Payload::Enqueue(
                            kopuzer_proto::v1::JamEnqueue {
                                tracks: vec![JamTrack {
                                    entry_id: String::new(),
                                    title: "Song".into(),
                                    artist: "Artist".into(),
                                    album: String::new(),
                                    duration_ms: 1000,
                                    musicbrainz_recording_id: String::new(),
                                    isrc: String::new(),
                                    source_hints: std::collections::HashMap::new(),
                                    added_by_user_id: String::new(),
                                    added_by_name: String::new(),
                                }],
                                play_next: false,
                            },
                        )),
                    }),
                },
                &member_token,
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(!enqueue_ack.accepted);
        assert_eq!(enqueue_ack.error, "only the Jam host can add tracks");
    }

    #[tokio::test]
    async fn watch_jam_room_streams_snapshot_and_clock_pongs() {
        let Some(state) = test_state().await else {
            return;
        };
        let host = test_user(&state.db).await;
        let member = test_user(&state.db).await;
        let host_token = token_for(&state, host, "web-host");
        let member_token = token_for(&state, member, "web-member");
        let room = create_room(&state, host, JamControlPolicy::Everyone).await;
        let grpc = JamGrpc::new(state.clone());

        let mut stream = grpc
            .watch_jam_room(authed(
                WatchJamRoomRequest {
                    room_id: room.id.to_string(),
                    device_id: "web-host".into(),
                },
                &host_token,
            ))
            .await
            .expect("watch jam room")
            .into_inner();

        let first = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("snapshot timeout")
            .expect("snapshot stream ended")
            .expect("snapshot error");
        match first.payload {
            Some(jam_server_frame::Payload::RoomSnapshot(snapshot)) => {
                assert_eq!(snapshot.room_id, room.id.to_string());
                assert!(snapshot.members.iter().any(|m| m.device_id == "web-host"));
            }
            other => panic!("expected room snapshot, got {other:?}"),
        }

        // Pings are answered in the ack, not broadcast to other watchers.
        let sent = Utc::now().timestamp_millis();
        let ack = grpc
            .send_jam_frame(authed(
                SendJamFrameRequest {
                    room_id: room.id.to_string(),
                    device_id: "web-member".into(),
                    frame: Some(JamClientFrame {
                        payload: Some(jam_client_frame::Payload::ClockPing(JamClockPing {
                            client_sent_ms: sent,
                        })),
                    }),
                },
                &member_token,
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(ack.accepted, "clock ping error: {}", ack.error);
        let pong = ack.clock_pong.expect("ack carries the clock pong");
        assert_eq!(pong.client_sent_ms, sent);
        assert!(pong.server_received_ms >= sent);
        assert!(pong.server_sent_ms >= pong.server_received_ms);

        while let Ok(Some(frame)) =
            tokio::time::timeout(Duration::from_millis(300), stream.next()).await
        {
            let frame = frame.expect("watch frame");
            assert!(
                !matches!(frame.payload, Some(jam_server_frame::Payload::ClockPong(_))),
                "watcher should not receive another member's pong"
            );
        }
        drop(stream);
    }

    #[tokio::test]
    async fn state_changing_frames_require_a_watching_device() {
        let Some(state) = test_state().await else {
            return;
        };
        let host = test_user(&state.db).await;
        let outsider = test_user(&state.db).await;
        let host_token = token_for(&state, host, "web-host");
        let outsider_token = token_for(&state, outsider, "web-outsider");
        let room = create_room(&state, host, JamControlPolicy::Everyone).await;
        let grpc = JamGrpc::new(state.clone());

        let send = |token: String, device: &'static str| {
            let grpc = grpc.clone();
            let room_id = room.id.to_string();
            async move {
                grpc.send_jam_frame(authed(
                    SendJamFrameRequest {
                        room_id,
                        device_id: device.into(),
                        frame: Some(playback_frame(true, 10)),
                    },
                    &token,
                ))
                .await
            }
        };

        // Not watching: rejected even though the policy lets everyone control.
        let err = send(outsider_token.clone(), "web-outsider")
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);

        // Claiming another user's watching device does not help either.
        let host_watch = watch(&grpc, &host_token, room.id, "web-host").await;
        let err = send(outsider_token, "web-host").await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);

        let ack = send(host_token, "web-host").await.unwrap().into_inner();
        assert!(ack.accepted, "{}", ack.error);
        drop(host_watch);
    }
}
