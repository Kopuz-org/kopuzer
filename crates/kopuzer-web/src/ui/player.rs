//! Local playback: the queue, transport and the `<audio>` element behind it.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use futures::StreamExt as _;
use gpui::{Context, EventEmitter, Task};
use js_sys::Reflect;

use crate::proto;
use crate::ui::library::{Source, Track};
use crate::web::audio::{self, Audio, MediaKey};
use crate::web::net::Hub;
use crate::web::storage;
use crate::wire::Status;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Repeat {
    Off,
    All,
    One,
}

#[derive(Clone, PartialEq)]
pub enum Phase {
    Idle,
    /// Fetching the stream; `Some((received, total))` while buffering a whole file.
    Loading(Option<(u64, u64)>),
    Ready,
    Failed(String),
}

/// Transport requests the Jam room handles while this tab follows it.
pub enum PlayerEvent {
    Unauthenticated,
}

pub struct Player {
    hub: Hub,
    audio: Audio,
    queue: Vec<Rc<Track>>,
    order: Vec<usize>,
    cursor: usize,
    shuffle: bool,
    repeat: Repeat,
    phase: Phase,
    wants_play: bool,
    playing: bool,
    position_ms: u64,
    duration_ms: u64,
    buffered_ms: u64,
    volume: f32,
    muted: bool,
    /// Set while a Jam room owns this player; local transport is disabled.
    following: bool,
    pub seek_drag: Rc<Cell<Option<f32>>>,
    pub volume_drag: Rc<Cell<Option<f32>>>,
    load_task: Option<Task<()>>,
    _tick: Task<()>,
    _keys: Task<()>,
    load_seq: u64,
    pending_seek: Option<u64>,
}

impl EventEmitter<PlayerEvent> for Player {}

impl Player {
    pub fn new(hub: Hub, cx: &mut Context<Self>) -> Self {
        let volume = storage::local_get(storage::VOLUME)
            .and_then(|v| v.parse::<f32>().ok())
            .unwrap_or(0.8)
            .clamp(0., 1.);
        let audio = Audio::new();
        audio.set_volume(volume);
        let tick = cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor()
                    .timer(Duration::from_millis(200))
                    .await;
                if this.update(cx, |this, cx| this.tick(cx)).is_err() {
                    break;
                }
            }
        });
        let mut keys = audio::media_keys();
        let keys = cx.spawn(async move |this, cx| {
            while let Some(key) = keys.next().await {
                if this.update(cx, |this, cx| this.media_key(key, cx)).is_err() {
                    break;
                }
            }
        });
        Self {
            hub,
            audio,
            queue: Vec::new(),
            order: Vec::new(),
            cursor: 0,
            shuffle: false,
            repeat: Repeat::Off,
            phase: Phase::Idle,
            wants_play: false,
            playing: false,
            position_ms: 0,
            duration_ms: 0,
            buffered_ms: 0,
            volume,
            muted: false,
            following: false,
            seek_drag: Rc::default(),
            volume_drag: Rc::default(),
            load_task: None,
            _tick: tick,
            _keys: keys,
            load_seq: 0,
            pending_seek: None,
        }
    }

    pub fn current(&self) -> Option<&Rc<Track>> {
        self.order.get(self.cursor).and_then(|&i| self.queue.get(i))
    }

    /// Tracks after the current one, in play order.
    pub fn upcoming(&self) -> impl Iterator<Item = (usize, &Rc<Track>)> {
        self.order
            .iter()
            .enumerate()
            .skip(self.cursor + 1)
            .filter_map(|(pos, &i)| self.queue.get(i).map(|t| (pos, t)))
    }

    pub fn phase(&self) -> &Phase {
        &self.phase
    }

    pub fn is_playing(&self) -> bool {
        self.playing || (self.wants_play && matches!(self.phase, Phase::Loading(_)))
    }

    pub fn position_ms(&self) -> u64 {
        self.position_ms
    }

    pub fn duration_ms(&self) -> u64 {
        if self.duration_ms > 0 {
            self.duration_ms
        } else {
            self.current().map(|t| t.duration_ms).unwrap_or(0)
        }
    }

    pub fn buffered_ms(&self) -> u64 {
        self.buffered_ms
    }

    pub fn volume(&self) -> f32 {
        if self.muted { 0. } else { self.volume }
    }

    pub fn shuffle(&self) -> bool {
        self.shuffle
    }

    pub fn repeat(&self) -> Repeat {
        self.repeat
    }

    pub fn following(&self) -> bool {
        self.following
    }

    pub fn has_next(&self) -> bool {
        self.cursor + 1 < self.order.len() || (self.repeat == Repeat::All && !self.order.is_empty())
    }

    /// Replaces the queue with `tracks` and starts at `start`.
    pub fn play_list(&mut self, tracks: Vec<Rc<Track>>, start: usize, cx: &mut Context<Self>) {
        if self.following || tracks.is_empty() {
            return;
        }
        self.queue = tracks;
        self.order = (0..self.queue.len()).collect();
        let start = start.min(self.queue.len() - 1);
        if self.shuffle {
            self.order.retain(|&i| i != start);
            shuffle_in_place(&mut self.order);
            self.order.insert(0, start);
            self.cursor = 0;
        } else {
            self.cursor = start;
        }
        self.load_current(true, None, cx);
    }

    pub fn play_next(&mut self, track: Rc<Track>, cx: &mut Context<Self>) {
        if self.following {
            return;
        }
        if self.current().is_none() {
            self.play_list(vec![track], 0, cx);
            return;
        }
        self.queue.push(track);
        self.order.insert(self.cursor + 1, self.queue.len() - 1);
        cx.notify();
    }

    pub fn jump_to(&mut self, position: usize, cx: &mut Context<Self>) {
        if self.following || position >= self.order.len() {
            return;
        }
        self.cursor = position;
        self.load_current(true, None, cx);
    }

    pub fn remove_upcoming(&mut self, position: usize, cx: &mut Context<Self>) {
        if position > self.cursor && position < self.order.len() {
            self.order.remove(position);
            cx.notify();
        }
    }

    pub fn clear_upcoming(&mut self, cx: &mut Context<Self>) {
        self.order.truncate(self.cursor + 1);
        cx.notify();
    }

    pub fn toggle(&mut self, cx: &mut Context<Self>) {
        if self.following || self.current().is_none() {
            return;
        }
        if self.is_playing() {
            self.wants_play = false;
            self.audio.pause();
        } else {
            if matches!(self.phase, Phase::Failed(_)) || self.audio.ended() {
                self.load_current(true, None, cx);
                return;
            }
            self.wants_play = true;
            self.start_audio(cx);
        }
        self.sync_now(cx);
    }

    pub fn next(&mut self, cx: &mut Context<Self>) {
        if self.following || self.order.is_empty() {
            return;
        }
        if self.cursor + 1 < self.order.len() {
            self.cursor += 1;
        } else if self.repeat == Repeat::All {
            self.cursor = 0;
        } else {
            return;
        }
        self.load_current(true, None, cx);
    }

    /// Restarts the track past its first three seconds, otherwise steps back.
    pub fn previous(&mut self, cx: &mut Context<Self>) {
        if self.following || self.current().is_none() {
            return;
        }
        if self.position_ms > 3000 || self.cursor == 0 {
            self.seek(0, cx);
            return;
        }
        self.cursor -= 1;
        self.load_current(true, None, cx);
    }

    pub fn seek(&mut self, ms: u64, cx: &mut Context<Self>) {
        if self.following {
            return;
        }
        self.seek_local(ms, cx);
    }

    fn seek_local(&mut self, ms: u64, cx: &mut Context<Self>) {
        if self.phase == Phase::Ready {
            self.audio.seek(ms);
        } else {
            self.pending_seek = Some(ms);
        }
        self.position_ms = ms;
        cx.notify();
    }

    pub fn seek_fraction(&mut self, fraction: f32, cx: &mut Context<Self>) {
        let duration = self.duration_ms();
        if duration > 0 {
            self.seek((duration as f64 * fraction as f64) as u64, cx);
        }
    }

    pub fn set_volume(&mut self, volume: f32, commit: bool, cx: &mut Context<Self>) {
        self.volume = volume.clamp(0., 1.);
        self.muted = false;
        self.audio.set_volume(self.volume);
        if commit {
            storage::local_set(storage::VOLUME, &format!("{:.2}", self.volume));
        }
        cx.notify();
    }

    pub fn toggle_mute(&mut self, cx: &mut Context<Self>) {
        self.muted = !self.muted;
        self.audio
            .set_volume(if self.muted { 0. } else { self.volume });
        cx.notify();
    }

    pub fn toggle_shuffle(&mut self, cx: &mut Context<Self>) {
        self.shuffle = !self.shuffle;
        if let Some(&current) = self.order.get(self.cursor) {
            let mut rest: Vec<usize> = (0..self.queue.len()).filter(|&i| i != current).collect();
            if self.shuffle {
                shuffle_in_place(&mut rest);
                self.order = std::iter::once(current).chain(rest).collect();
                self.cursor = 0;
            } else {
                self.order = (0..self.queue.len()).collect();
                self.cursor = current;
            }
        }
        cx.notify();
    }

    pub fn cycle_repeat(&mut self, cx: &mut Context<Self>) {
        self.repeat = match self.repeat {
            Repeat::Off => Repeat::All,
            Repeat::All => Repeat::One,
            Repeat::One => Repeat::Off,
        };
        cx.notify();
    }

    /// Hands the player to a Jam room. `track` is the local match for the room's current track.
    pub fn follow(
        &mut self,
        track: Option<Rc<Track>>,
        position_ms: u64,
        playing: bool,
        cx: &mut Context<Self>,
    ) {
        self.following = true;
        let Some(track) = track else {
            self.stop(cx);
            self.following = true;
            return;
        };
        let same = self
            .current()
            .is_some_and(|current| current.key == track.key);
        if !same {
            self.queue = vec![track];
            self.order = vec![0];
            self.cursor = 0;
            self.load_current(playing, Some(position_ms), cx);
            return;
        }
        self.wants_play = playing;
        if self.phase == Phase::Ready {
            if crate::clock::drifted(self.audio.position_ms(), position_ms) {
                self.audio.seek(position_ms);
                self.position_ms = position_ms;
            }
            if playing {
                self.start_audio(cx);
            } else {
                self.audio.pause();
            }
        } else {
            self.pending_seek = Some(position_ms);
        }
        cx.notify();
    }

    pub fn unfollow(&mut self, cx: &mut Context<Self>) {
        if self.following {
            self.following = false;
            self.stop(cx);
        }
    }

    pub fn stop(&mut self, cx: &mut Context<Self>) {
        self.load_task = None;
        self.load_seq += 1;
        self.audio.clear();
        self.queue.clear();
        self.order.clear();
        self.cursor = 0;
        self.phase = Phase::Idle;
        self.wants_play = false;
        self.playing = false;
        self.position_ms = 0;
        self.duration_ms = 0;
        self.buffered_ms = 0;
        self.pending_seek = None;
        audio::publish_now_playing("", "", "", None);
        audio::set_document_title("Kopuzer");
        cx.notify();
    }

    fn media_key(&mut self, key: MediaKey, cx: &mut Context<Self>) {
        match key {
            MediaKey::Play | MediaKey::Pause => self.toggle(cx),
            MediaKey::Next => self.next(cx),
            MediaKey::Previous => self.previous(cx),
            MediaKey::SeekTo(seconds) => self.seek((seconds * 1000.) as u64, cx),
        }
    }

    fn start_audio(&mut self, cx: &mut Context<Self>) {
        let Some(promise) = self.audio.play() else {
            return;
        };
        let seq = self.load_seq;
        cx.spawn(async move |this, cx| {
            if wasm_bindgen_futures::JsFuture::from(promise).await.is_err() {
                this.update(cx, |this, cx| {
                    if this.load_seq == seq && this.audio.paused() {
                        this.wants_play = false;
                        this.playing = false;
                        cx.notify();
                    }
                })
                .ok();
            }
        })
        .detach();
    }

    fn load_current(&mut self, play: bool, seek: Option<u64>, cx: &mut Context<Self>) {
        let Some(track) = self.current().cloned() else {
            return;
        };
        self.load_seq += 1;
        let seq = self.load_seq;
        self.audio.clear();
        self.phase = Phase::Loading(None);
        self.wants_play = play;
        self.playing = false;
        self.position_ms = seek.unwrap_or(0);
        self.pending_seek = seek.filter(|&ms| ms > 0);
        self.duration_ms = track.duration_ms;
        self.buffered_ms = 0;
        self.publish(cx);
        cx.notify();
        let hub = self.hub.clone();
        self.load_task = Some(cx.spawn(async move |this, cx| {
            let result = match track.source {
                Source::Locker => stream_url(&hub, &track).await.map(Loaded::Url),
                Source::Library => {
                    let progress = {
                        let this = this.clone();
                        let cx = cx.clone();
                        move |received: u64, total: u64| {
                            let mut cx = cx.clone();
                            this.update(&mut cx, |this, cx| {
                                if this.load_seq == seq {
                                    this.phase = Phase::Loading(Some((received, total)));
                                    cx.notify();
                                }
                            })
                            .ok();
                        }
                    };
                    buffer_library_track(&hub, &track, progress)
                        .await
                        .map(Loaded::Bytes)
                }
            };
            this.update(cx, |this, cx| {
                if this.load_seq != seq {
                    return;
                }
                match result {
                    Ok(Loaded::Url(url)) => this.audio.load_url(&url),
                    Ok(Loaded::Bytes((chunks, content_type))) => {
                        if !this.audio.load_bytes(chunks, &content_type) {
                            this.phase =
                                Phase::Failed("The browser could not open this file.".into());
                            cx.notify();
                            return;
                        }
                    }
                    Err(status) => {
                        if status.is_unauthenticated() {
                            cx.emit(PlayerEvent::Unauthenticated);
                        }
                        this.phase = Phase::Failed(status.describe());
                        this.wants_play = false;
                        cx.notify();
                        return;
                    }
                }
                this.phase = Phase::Ready;
                if let Some(ms) = this.pending_seek.take() {
                    this.audio.seek(ms);
                }
                if this.wants_play {
                    this.start_audio(cx);
                }
                cx.notify();
            })
            .ok();
        }));
    }

    fn tick(&mut self, cx: &mut Context<Self>) {
        if self.phase != Phase::Ready {
            return;
        }
        if self.audio.failed() {
            self.phase = Phase::Failed("The browser can't play this format.".into());
            self.wants_play = false;
            self.playing = false;
            cx.notify();
            return;
        }
        let was_playing = self.playing;
        self.playing = !self.audio.paused();
        if self.seek_drag.get().is_none() {
            self.position_ms = self.audio.position_ms();
        }
        if let Some(duration) = self.audio.duration_ms() {
            self.duration_ms = duration;
        }
        self.buffered_ms = self.audio.buffered_ms();
        if self.audio.ended() && self.wants_play && !self.following {
            match self.repeat {
                Repeat::One => {
                    self.audio.seek(0);
                    self.start_audio(cx);
                }
                _ if self.has_next() => self.next(cx),
                _ => {
                    self.wants_play = false;
                    self.playing = false;
                }
            }
        }
        if was_playing != self.playing {
            self.publish(cx);
        }
        cx.notify();
    }

    fn sync_now(&mut self, cx: &mut Context<Self>) {
        self.playing = !self.audio.paused();
        self.publish(cx);
        cx.notify();
    }

    fn publish(&self, _: &mut Context<Self>) {
        match self.current() {
            Some(track) => {
                audio::publish_now_playing(
                    &track.title,
                    &track.artist,
                    &track.album,
                    Some(self.is_playing()),
                );
                let title = if track.artist.is_empty() {
                    format!("{} · Kopuzer", track.title)
                } else {
                    format!("{} · {}", track.title, track.artist)
                };
                audio::set_document_title(&title);
            }
            None => audio::publish_now_playing("", "", "", None),
        }
    }
}

impl Drop for Player {
    fn drop(&mut self) {
        self.audio.clear();
        audio::publish_now_playing("", "", "", None);
        audio::set_document_title("Kopuzer");
    }
}

enum Loaded {
    Url(String),
    Bytes((Vec<Vec<u8>>, String)),
}

/// Locker tracks stream over a signed URL, so the browser can seek with range requests.
async fn stream_url(hub: &Hub, track: &Track) -> Result<String, Status> {
    let json = hub
        .post_json(&format!("/api/v1/hosted/tracks/{}/stream-url", track.id))
        .await?;
    let path = Reflect::get(&json, &"url".into())
        .ok()
        .and_then(|url| url.as_string())
        .unwrap_or_default();
    if path.starts_with("http") {
        Ok(path)
    } else {
        Ok(format!("{}{}", hub.endpoints().http, path))
    }
}

/// Self-hosted tracks come over the gRPC stream; the whole file is buffered before it plays.
async fn buffer_library_track(
    hub: &Hub,
    track: &Track,
    mut progress: impl FnMut(u64, u64),
) -> Result<(Vec<Vec<u8>>, String), Status> {
    let mut chunks = Vec::new();
    let mut content_type = track.content_type.clone();
    let mut received = 0u64;
    let mut total = track.size_bytes;
    let mut last_report = 0u64;
    let request = proto::StreamLibraryTrackRequest {
        track_id: track.id.clone(),
        offset: 0,
        length: 0,
    };
    hub.server_stream(
        "/kopuzer.v1.LibraryService/StreamTrack",
        &request,
        |chunk: proto::LibraryChunk| {
            received += chunk.data.len() as u64;
            if !chunk.content_type.is_empty() {
                content_type = chunk.content_type;
            }
            if chunk.total_size > 0 {
                total = chunk.total_size;
            }
            chunks.push(chunk.data);
            if received - last_report > 256 * 1024 {
                last_report = received;
                progress(received, total);
            }
        },
    )
    .await?;
    if chunks.is_empty() {
        return Err(Status::new(
            crate::wire::code::NOT_FOUND,
            "The hub sent no audio for this track.",
        ));
    }
    if content_type.is_empty() {
        content_type = "audio/mpeg".into();
    }
    Ok((chunks, content_type))
}

fn shuffle_in_place(items: &mut [usize]) {
    for i in (1..items.len()).rev() {
        let j = (js_sys::Math::random() * (i + 1) as f64) as usize;
        items.swap(i, j.min(i));
    }
}
