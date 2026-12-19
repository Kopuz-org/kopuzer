//! Every track the hub can stream to this account: the private locker and the self-hosted library.

use std::rc::Rc;

use gpui::{Context, SharedString, Task};

use crate::proto;
use crate::web::net::Hub;
use crate::wire::Status;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Source {
    Locker,
    Library,
}

impl Source {
    pub fn label(self) -> &'static str {
        match self {
            Source::Locker => "Locker",
            Source::Library => "Self-hosted",
        }
    }

    pub fn icon(self) -> &'static str {
        match self {
            Source::Locker => "cloud",
            Source::Library => "server",
        }
    }

    /// The `JamTrack.source_hints` key other members resolve this track by.
    pub fn hint_key(self) -> &'static str {
        match self {
            Source::Locker => "kopuzer.locker",
            Source::Library => "kopuzer.library",
        }
    }
}

#[derive(Debug)]
pub struct Track {
    pub key: SharedString,
    pub source: Source,
    pub id: String,
    pub title: SharedString,
    pub artist: SharedString,
    pub album: SharedString,
    pub duration_ms: u64,
    pub size_bytes: u64,
    pub content_type: String,
    pub track_number: u32,
    pub explicit: bool,
}

impl Track {
    fn new(source: Source, id: String, title: String, artist: String, album: String) -> Self {
        Self {
            key: format!("{source:?}:{id}").into(),
            source,
            id,
            title: title.into(),
            artist: artist.into(),
            album: album.into(),
            duration_ms: 0,
            size_bytes: 0,
            content_type: String::new(),
            track_number: 0,
            explicit: false,
        }
    }

    fn from_locker(t: proto::LockerTrack) -> Self {
        let title = if t.title.trim().is_empty() {
            strip_extension(&t.filename)
        } else {
            t.title
        };
        Self {
            size_bytes: t.size_bytes,
            content_type: t.content_type,
            track_number: t.track_number,
            explicit: t.explicit,
            ..Self::new(Source::Locker, t.id, title, t.artist, t.album)
        }
    }

    fn from_library(t: proto::LibraryTrack) -> Self {
        let title = if t.title.trim().is_empty() {
            strip_extension(t.relative_path.rsplit('/').next().unwrap_or_default())
        } else {
            t.title
        };
        Self {
            duration_ms: t.duration_ms,
            size_bytes: t.size_bytes,
            content_type: t.content_type,
            track_number: t.track_number,
            explicit: t.explicit,
            ..Self::new(Source::Library, t.id, title, t.artist, t.album)
        }
    }

    pub fn artist_or_unknown(&self) -> SharedString {
        if self.artist.trim().is_empty() {
            "Unknown artist".into()
        } else {
            self.artist.clone()
        }
    }

    pub fn jam_track(&self) -> proto::JamTrack {
        proto::JamTrack {
            title: self.title.to_string(),
            artist: self.artist.to_string(),
            album: self.album.to_string(),
            duration_ms: self.duration_ms,
            source_hints: [(self.source.hint_key().to_string(), self.id.clone())].into(),
            ..Default::default()
        }
    }

    /// Whether a room's track is this one: by hint first, then by tags.
    pub fn matches_jam(&self, track: &proto::JamTrack) -> bool {
        if let Some(id) = track.source_hints.get(self.source.hint_key()) {
            return *id == self.id;
        }
        let same = |a: &str, b: &str| a.trim().eq_ignore_ascii_case(b.trim());
        !track.title.trim().is_empty()
            && same(&track.title, &self.title)
            && same(&track.artist, &self.artist)
    }
}

fn strip_extension(name: &str) -> String {
    match name.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() && ext.len() <= 5 => stem.to_string(),
        _ => name.to_string(),
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Load {
    Idle,
    Loading,
    Ready,
    /// The hub does not run this source.
    Off,
    Failed(String),
}

pub struct Library {
    hub: Hub,
    locker: Vec<Rc<Track>>,
    library: Vec<Rc<Track>>,
    tracks: Vec<Rc<Track>>,
    locker_load: Load,
    library_load: Load,
    tasks: Vec<Task<()>>,
    pub unauthenticated: bool,
}

const PAGE: u32 = 200;
const MAX_PAGES: usize = 100;

impl Library {
    pub fn new(hub: Hub, cx: &mut Context<Self>) -> Self {
        let mut this = Self {
            hub,
            locker: Vec::new(),
            library: Vec::new(),
            tracks: Vec::new(),
            locker_load: Load::Idle,
            library_load: Load::Idle,
            tasks: Vec::new(),
            unauthenticated: false,
        };
        this.refresh(cx);
        this
    }

    pub fn tracks(&self) -> &[Rc<Track>] {
        &self.tracks
    }

    pub fn load(&self, source: Source) -> &Load {
        match source {
            Source::Locker => &self.locker_load,
            Source::Library => &self.library_load,
        }
    }

    pub fn loading(&self) -> bool {
        self.locker_load == Load::Loading || self.library_load == Load::Loading
    }

    pub fn available(&self, source: Source) -> bool {
        !matches!(self.load(source), Load::Off)
    }

    pub fn resolve_jam(&self, track: &proto::JamTrack) -> Option<Rc<Track>> {
        self.tracks.iter().find(|t| t.matches_jam(track)).cloned()
    }

    pub fn refresh(&mut self, cx: &mut Context<Self>) {
        if self.loading() {
            return;
        }
        self.locker_load = Load::Loading;
        self.library_load = Load::Loading;
        cx.notify();
        let locker = self.fetch(Source::Locker, cx);
        let library = self.fetch(Source::Library, cx);
        self.tasks = vec![locker, library];
    }

    fn fetch(&self, source: Source, cx: &mut Context<Self>) -> Task<()> {
        let hub = self.hub.clone();
        cx.spawn(async move |this, cx| {
            let result = match source {
                Source::Locker => fetch_locker(&hub).await,
                Source::Library => fetch_library(&hub).await,
            };
            this.update(cx, |this, cx| {
                let (slot, load) = match source {
                    Source::Locker => (&mut this.locker, &mut this.locker_load),
                    Source::Library => (&mut this.library, &mut this.library_load),
                };
                match result {
                    Ok(tracks) => {
                        *slot = tracks;
                        *load = Load::Ready;
                    }
                    Err(status) if status.is_unavailable() => {
                        slot.clear();
                        *load = Load::Off;
                    }
                    Err(status) => {
                        if status.is_unauthenticated() {
                            this.unauthenticated = true;
                        }
                        *load = Load::Failed(status.describe());
                    }
                }
                this.tracks = this
                    .locker
                    .iter()
                    .chain(this.library.iter())
                    .cloned()
                    .collect();
                cx.notify();
            })
            .ok();
        })
    }
}

async fn fetch_locker(hub: &Hub) -> Result<Vec<Rc<Track>>, Status> {
    let mut tracks = Vec::new();
    let mut page_token = String::new();
    for _ in 0..MAX_PAGES {
        let request = proto::ListTracksRequest {
            limit: PAGE,
            page_token: page_token.clone(),
        };
        let reply: proto::ListTracksResponse = hub
            .unary("/kopuzer.v1.LockerService/ListTracks", &request)
            .await?;
        tracks.extend(
            reply
                .tracks
                .into_iter()
                .map(|t| Rc::new(Track::from_locker(t))),
        );
        if reply.next_page_token.is_empty() || reply.next_page_token == page_token {
            break;
        }
        page_token = reply.next_page_token;
    }
    Ok(tracks)
}

async fn fetch_library(hub: &Hub) -> Result<Vec<Rc<Track>>, Status> {
    let mut tracks = Vec::new();
    let mut page_token = String::new();
    for _ in 0..MAX_PAGES {
        let request = proto::ListLibraryTracksRequest {
            limit: PAGE,
            page_token: page_token.clone(),
            query: String::new(),
        };
        let reply: proto::ListLibraryTracksResponse = hub
            .unary("/kopuzer.v1.LibraryService/ListTracks", &request)
            .await?;
        tracks.extend(
            reply
                .tracks
                .into_iter()
                .map(|t| Rc::new(Track::from_library(t))),
        );
        if reply.next_page_token.is_empty() || reply.next_page_token == page_token {
            break;
        }
        page_token = reply.next_page_token;
    }
    Ok(tracks)
}
