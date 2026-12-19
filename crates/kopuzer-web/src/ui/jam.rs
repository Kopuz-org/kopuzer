//! Listen-together rooms: the lobby, the live room stream, clock sync, and following along in this tab.

use std::collections::VecDeque;
use std::rc::Rc;
use std::time::Duration;

use gpui::{Context, Entity, EventEmitter, Task};

use crate::clock::{self, ServerClock};
use crate::proto::{self, jam_client_frame, jam_server_frame};
use crate::ui::library::{Library, Track};
use crate::ui::player::Player;
use crate::web::audio::now_ms;
use crate::web::net::Hub;
use crate::wire::Status;

pub use proto::JamControlPolicy as Policy;

pub enum JamEvent {
    Unauthenticated,
    Notice(String),
}

#[derive(Clone, PartialEq)]
pub enum Lobby {
    Idle,
    Loading,
    Ready,
    Off,
    Failed(String),
}

pub struct Jam {
    hub: Hub,
    library: Entity<Library>,
    player: Entity<Player>,
    user_id: String,
    pub public_rooms: Vec<proto::PublicJamRoom>,
    pub lobby: Lobby,
    pub room: Option<proto::JamRoom>,
    pub error: Option<String>,
    pub busy: bool,
    pub connected: bool,
    pub listening: bool,
    clock: ServerClock,
    pending_pings: VecDeque<i64>,
    watch: Option<Task<()>>,
    pinger: Option<Task<()>>,
    follower: Option<Task<()>>,
    lobby_task: Option<Task<()>>,
}

impl EventEmitter<JamEvent> for Jam {}

impl Jam {
    pub fn new(
        hub: Hub,
        library: Entity<Library>,
        player: Entity<Player>,
        user_id: String,
        cx: &mut Context<Self>,
    ) -> Self {
        cx.observe(&library, |this, _, cx| {
            if this.listening {
                this.drive_player(cx);
            }
        })
        .detach();
        let mut this = Self {
            hub,
            library,
            player,
            user_id,
            public_rooms: Vec::new(),
            lobby: Lobby::Idle,
            room: None,
            error: None,
            busy: false,
            connected: false,
            listening: false,
            clock: ServerClock::default(),
            pending_pings: VecDeque::new(),
            watch: None,
            pinger: None,
            follower: None,
            lobby_task: None,
        };
        this.refresh_public(cx);
        this
    }

    pub fn clock(&self) -> &ServerClock {
        &self.clock
    }

    pub fn is_host(&self) -> bool {
        self.room
            .as_ref()
            .is_some_and(|room| room.host_user_id == self.user_id)
    }

    pub fn user_id(&self) -> &str {
        &self.user_id
    }

    pub fn policy(&self) -> Policy {
        self.room
            .as_ref()
            .and_then(|room| Policy::try_from(room.policy).ok())
            .unwrap_or(Policy::HostTransportSharedQueue)
    }

    pub fn can_control(&self) -> bool {
        self.is_host() || self.policy() == Policy::Everyone
    }

    pub fn can_queue(&self) -> bool {
        self.is_host() || self.policy() != Policy::HostOnly
    }

    pub fn playback(&self) -> Option<&proto::JamPlaybackState> {
        self.room.as_ref().and_then(|room| room.playback.as_ref())
    }

    pub fn current_track(&self) -> Option<&proto::JamTrack> {
        let playback = self.playback()?;
        playback.queue.get(playback.current_index as usize)
    }

    pub fn position_ms(&self) -> u64 {
        let Some(playback) = self.playback() else {
            return 0;
        };
        let duration = self.current_track().map(|t| t.duration_ms).unwrap_or(0);
        clock::position_at(
            playback.playing,
            playback.anchor_server_ms,
            playback.anchor_position_ms,
            duration,
            self.clock.server_now(now_ms()),
        )
    }

    pub fn local_match(&self, track: &proto::JamTrack, cx: &gpui::App) -> Option<Rc<Track>> {
        self.library.read(cx).resolve_jam(track)
    }

    pub fn refresh_public(&mut self, cx: &mut Context<Self>) {
        self.lobby = Lobby::Loading;
        cx.notify();
        let hub = self.hub.clone();
        self.lobby_task = Some(cx.spawn(async move |this, cx| {
            let result: Result<proto::ListPublicJamRoomsResponse, Status> = hub
                .unary(
                    "/kopuzer.v1.SocialService/ListPublicJamRooms",
                    &proto::ListPublicJamRoomsRequest { limit: 50 },
                )
                .await;
            this.update(cx, |this, cx| {
                match result {
                    Ok(reply) => {
                        this.public_rooms = reply.rooms;
                        this.lobby = Lobby::Ready;
                    }
                    Err(status) if status.is_unavailable() => {
                        this.public_rooms.clear();
                        this.lobby = Lobby::Off;
                    }
                    Err(status) => {
                        this.report(&status, cx);
                        this.lobby = Lobby::Failed(status.describe());
                    }
                }
                cx.notify();
            })
            .ok();
        }));
    }

    pub fn create(&mut self, name: String, policy: Policy, public: bool, cx: &mut Context<Self>) {
        let request = proto::CreateRoomRequest {
            name,
            policy: policy as i32,
            initial_queue: Vec::new(),
            is_public: public,
        };
        self.enter_with("/kopuzer.v1.JamService/CreateRoom", request, cx);
    }

    pub fn join(&mut self, invite_code: String, cx: &mut Context<Self>) {
        let code = invite_code.trim().to_uppercase();
        if code.is_empty() {
            self.error = Some("Enter the invite code from the host.".into());
            cx.notify();
            return;
        }
        let request = proto::JoinRoomRequest {
            invite_code: code,
            device_id: self.hub.device_id(),
        };
        self.enter_with("/kopuzer.v1.JamService/JoinRoom", request, cx);
    }

    fn enter_with<Req: prost::Message + 'static>(
        &mut self,
        method: &'static str,
        request: Req,
        cx: &mut Context<Self>,
    ) {
        if self.busy {
            return;
        }
        self.busy = true;
        self.error = None;
        cx.notify();
        let hub = self.hub.clone();
        cx.spawn(async move |this, cx| {
            let result: Result<proto::JamRoom, Status> = hub.unary(method, &request).await;
            this.update(cx, |this, cx| {
                this.busy = false;
                match result {
                    Ok(room) => this.enter(room, cx),
                    Err(status) => {
                        this.report(&status, cx);
                        this.error = Some(status.describe());
                    }
                }
                cx.notify();
            })
            .ok();
        })
        .detach();
    }

    fn enter(&mut self, room: proto::JamRoom, cx: &mut Context<Self>) {
        self.clock = ServerClock::default();
        self.pending_pings.clear();
        self.error = None;
        let room_id = room.room_id.clone();
        self.room = Some(room);
        self.start_watch(room_id.clone(), cx);
        self.start_pinger(cx);
        cx.notify();
    }

    pub fn leave(&mut self, cx: &mut Context<Self>) {
        let Some(room) = self.room.take() else {
            return;
        };
        self.set_listening(false, cx);
        self.watch = None;
        self.pinger = None;
        self.connected = false;
        let hub = self.hub.clone();
        cx.spawn(async move |_, _| {
            let _: Result<proto::LeaveRoomResponse, _> = hub
                .unary(
                    "/kopuzer.v1.JamService/LeaveRoom",
                    &proto::LeaveRoomRequest {
                        room_id: room.room_id,
                    },
                )
                .await;
        })
        .detach();
        self.refresh_public(cx);
        cx.notify();
    }

    fn start_watch(&mut self, room_id: String, cx: &mut Context<Self>) {
        let hub = self.hub.clone();
        self.watch = Some(cx.spawn(async move |this, cx| {
            let mut backoff = 1u64;
            loop {
                let request = proto::WatchJamRoomRequest {
                    room_id: room_id.clone(),
                    device_id: hub.device_id(),
                };
                let frames = this.clone();
                let mut frame_cx = cx.clone();
                let result = hub
                    .server_stream(
                        "/kopuzer.v1.JamService/WatchJamRoom",
                        &request,
                        |frame: proto::JamServerFrame| {
                            frames
                                .update(&mut frame_cx, |this, cx| this.on_frame(frame, cx))
                                .ok();
                        },
                    )
                    .await;
                let retry = this
                    .update(cx, |this, cx| {
                        this.connected = false;
                        cx.notify();
                        match &result {
                            Err(status) if status.is_unauthenticated() => {
                                cx.emit(JamEvent::Unauthenticated);
                                false
                            }
                            Err(status)
                                if status.code == crate::wire::code::NOT_FOUND
                                    || status.code == crate::wire::code::PERMISSION_DENIED =>
                            {
                                cx.emit(JamEvent::Notice("The room has closed.".into()));
                                this.room = None;
                                this.set_listening(false, cx);
                                this.refresh_public(cx);
                                false
                            }
                            _ => this.room.is_some(),
                        }
                    })
                    .unwrap_or(false);
                if !retry {
                    break;
                }
                cx.background_executor()
                    .timer(Duration::from_secs(backoff))
                    .await;
                backoff = (backoff * 2).min(15);
            }
        }));
    }

    fn start_pinger(&mut self, cx: &mut Context<Self>) {
        self.pinger = Some(cx.spawn(async move |this, cx| {
            let mut sent = 0u32;
            loop {
                let wait = if sent < 4 { 400 } else { 10_000 };
                cx.background_executor()
                    .timer(Duration::from_millis(wait))
                    .await;
                sent += 1;
                if this.update(cx, |this, cx| this.ping(cx)).is_err() {
                    break;
                }
            }
        }));
    }

    fn ping(&mut self, cx: &mut Context<Self>) {
        if self.room.is_none() {
            return;
        }
        let sent = now_ms();
        self.pending_pings.push_back(sent);
        while self.pending_pings.len() > 16 {
            self.pending_pings.pop_front();
        }
        let frame = jam_client_frame::Payload::ClockPing(proto::JamClockPing {
            client_sent_ms: sent,
        });
        let task = self.send(frame, cx);
        cx.spawn(async move |this, cx| {
            if let Ok(Some(pong)) = task.await {
                this.update(cx, |this, cx| this.on_pong(pong, cx)).ok();
            }
        })
        .detach();
    }

    fn on_pong(&mut self, pong: proto::JamClockPong, cx: &mut Context<Self>) {
        let Some(index) = self
            .pending_pings
            .iter()
            .position(|&sent| sent == pong.client_sent_ms)
        else {
            return;
        };
        self.pending_pings.remove(index);
        self.clock.record(
            pong.client_sent_ms,
            pong.server_received_ms,
            pong.server_sent_ms,
            now_ms(),
        );
        if self.listening {
            self.drive_player(cx);
        }
        cx.notify();
    }

    fn on_frame(&mut self, frame: proto::JamServerFrame, cx: &mut Context<Self>) {
        self.connected = true;
        let Some(payload) = frame.payload else {
            return;
        };
        let Some(room) = self.room.as_mut() else {
            return;
        };
        match payload {
            jam_server_frame::Payload::RoomSnapshot(snapshot) => {
                if snapshot.room_id == room.room_id {
                    *room = snapshot;
                }
            }
            jam_server_frame::Payload::PlaybackUpdated(playback) => {
                let stale = room
                    .playback
                    .as_ref()
                    .is_some_and(|current| playback.rev < current.rev);
                if !stale {
                    room.playback = Some(playback);
                }
            }
            jam_server_frame::Payload::ClockPong(pong) => {
                self.on_pong(pong, cx);
                return;
            }
            jam_server_frame::Payload::MemberJoined(member) => {
                room.members
                    .retain(|m| !(m.user_id == member.user_id && m.device_id == member.device_id));
                room.members.push(member);
            }
            jam_server_frame::Payload::MemberLeftUserId(user_id) => {
                room.members.retain(|m| m.user_id != user_id);
            }
            jam_server_frame::Payload::ErrorMessage(message) => {
                self.error = Some(message);
            }
        }
        if self.listening {
            self.drive_player(cx);
        }
        cx.notify();
    }

    /// Sends one frame; resolves to the clock pong when the hub attaches one.
    fn send(
        &mut self,
        payload: jam_client_frame::Payload,
        cx: &mut Context<Self>,
    ) -> Task<Result<Option<proto::JamClockPong>, ()>> {
        let Some(room) = self.room.as_ref() else {
            return Task::ready(Err(()));
        };
        let request = proto::SendJamFrameRequest {
            room_id: room.room_id.clone(),
            device_id: self.hub.device_id(),
            frame: Some(proto::JamClientFrame {
                payload: Some(payload),
            }),
        };
        let quiet = matches!(
            request.frame.as_ref().and_then(|f| f.payload.as_ref()),
            Some(jam_client_frame::Payload::ClockPing(_))
        );
        let hub = self.hub.clone();
        cx.spawn(async move |this, cx| {
            let result: Result<proto::JamFrameAck, Status> = hub
                .unary("/kopuzer.v1.JamService/SendJamFrame", &request)
                .await;
            this.update(cx, |this, cx| match result {
                Ok(ack) if ack.accepted => Ok(ack.clock_pong),
                Ok(ack) => {
                    if !quiet {
                        this.error = Some(if ack.error.is_empty() {
                            "The room turned that down.".into()
                        } else {
                            ack.error
                        });
                        cx.notify();
                    }
                    Err(())
                }
                Err(status) => {
                    this.report(&status, cx);
                    if !quiet {
                        this.error = Some(status.describe());
                        cx.notify();
                    }
                    Err(())
                }
            })
            .unwrap_or(Err(()))
        })
    }

    fn set_playback(
        &mut self,
        index: u32,
        playing: bool,
        position_ms: u64,
        cx: &mut Context<Self>,
    ) {
        self.error = None;
        let frame = jam_client_frame::Payload::SetPlayback(proto::JamSetPlayback {
            current_index: index,
            playing,
            position_ms,
        });
        self.send(frame, cx).detach();
    }

    pub fn toggle(&mut self, cx: &mut Context<Self>) {
        let Some(playback) = self.playback() else {
            return;
        };
        if playback.queue.is_empty() {
            self.error = Some("Add a track to the queue first.".into());
            cx.notify();
            return;
        }
        let (index, playing) = (playback.current_index, !playback.playing);
        let position = self.position_ms();
        self.set_playback(index, playing, position, cx);
    }

    pub fn skip(&mut self, delta: i64, cx: &mut Context<Self>) {
        let Some(playback) = self.playback() else {
            return;
        };
        let len = playback.queue.len() as i64;
        let target = playback.current_index as i64 + delta;
        if delta < 0 && self.position_ms() > 3000 {
            let (index, playing) = (playback.current_index, playback.playing);
            self.set_playback(index, playing, 0, cx);
            return;
        }
        if target < 0 || target >= len {
            return;
        }
        let playing = playback.playing;
        self.set_playback(target as u32, playing, 0, cx);
    }

    pub fn play_index(&mut self, index: usize, cx: &mut Context<Self>) {
        self.set_playback(index as u32, true, 0, cx);
    }

    pub fn seek_fraction(&mut self, fraction: f32, cx: &mut Context<Self>) {
        let Some(playback) = self.playback() else {
            return;
        };
        let duration = self.current_track().map(|t| t.duration_ms).unwrap_or(0);
        if duration == 0 {
            return;
        }
        let (index, playing) = (playback.current_index, playback.playing);
        self.set_playback(
            index,
            playing,
            (duration as f64 * fraction as f64) as u64,
            cx,
        );
    }

    pub fn enqueue(&mut self, track: &Track, play_next: bool, cx: &mut Context<Self>) {
        self.error = None;
        let frame = jam_client_frame::Payload::Enqueue(proto::JamEnqueue {
            tracks: vec![track.jam_track()],
            play_next,
        });
        let title = track.title.to_string();
        let task = self.send(frame, cx);
        cx.spawn(async move |this, cx| {
            if task.await.is_ok() {
                this.update(cx, |_, cx| {
                    cx.emit(JamEvent::Notice(if play_next {
                        format!("{title} plays next")
                    } else {
                        format!("Added {title} to the room")
                    }))
                })
                .ok();
            }
        })
        .detach();
    }

    pub fn remove(&mut self, entry_id: String, cx: &mut Context<Self>) {
        let frame = jam_client_frame::Payload::RemoveTrack(proto::JamRemoveTrack { entry_id });
        self.send(frame, cx).detach();
    }

    pub fn set_listening(&mut self, listening: bool, cx: &mut Context<Self>) {
        if self.listening == listening {
            return;
        }
        self.listening = listening;
        if listening {
            self.drive_player(cx);
            self.follower = Some(cx.spawn(async move |this, cx| {
                loop {
                    cx.background_executor().timer(Duration::from_secs(2)).await;
                    if this.update(cx, |this, cx| this.drive_player(cx)).is_err() {
                        break;
                    }
                }
            }));
        } else {
            self.follower = None;
            self.player.update(cx, |player, cx| player.unfollow(cx));
        }
        cx.notify();
    }

    /// Points the local player at the room's track and playhead.
    fn drive_player(&mut self, cx: &mut Context<Self>) {
        if !self.listening {
            return;
        }
        let track = self.current_track().cloned();
        let local = track.as_ref().and_then(|t| self.local_match(t, cx));
        let playing = self.playback().is_some_and(|p| p.playing);
        let position = self.position_ms();
        self.player
            .update(cx, |player, cx| player.follow(local, position, playing, cx));
    }

    fn report(&mut self, status: &Status, cx: &mut Context<Self>) {
        if status.is_unauthenticated() {
            cx.emit(JamEvent::Unauthenticated);
        }
    }
}
