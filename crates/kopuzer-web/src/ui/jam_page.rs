//! Jam: start or join a room, then share a queue and a playhead with everyone in it.

use std::rc::Rc;

use gpui::{Context, Entity, FontWeight, SharedString, Window, div, prelude::*, px};

use crate::format;
use crate::proto;
use crate::ui::input::{InputEvent, TextInput};
use crate::ui::jam::{Jam, Lobby, Policy};
use crate::ui::library::{Library, Track};
use crate::ui::theme;
use crate::ui::widgets::{self, Tone, card, cover, field, icon, icon_button, labeled};
use crate::web::audio::{copy_to_clipboard, now_ms};

pub enum JamPageEvent {
    Copied,
}

impl gpui::EventEmitter<JamPageEvent> for JamPage {}

pub struct JamPage {
    jam: Entity<Jam>,
    library: Entity<Library>,
    room_name: Entity<TextInput>,
    invite: Entity<TextInput>,
    track_search: Entity<TextInput>,
    policy: Policy,
    public: bool,
    play_next: bool,
    compact: bool,
}

const POLICIES: [(Policy, &str, &str); 3] = [
    (
        Policy::HostTransportSharedQueue,
        "Shared queue",
        "You control playback, everyone adds tracks.",
    ),
    (
        Policy::Everyone,
        "Open",
        "Anyone can play, pause, skip and add tracks.",
    ),
    (
        Policy::HostOnly,
        "Host only",
        "Only you control playback and the queue.",
    ),
];

impl JamPage {
    pub fn new(
        jam: Entity<Jam>,
        library: Entity<Library>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let room_name = cx.new(|cx| TextInput::new("Friday night listening", cx).max_len(64));
        let invite = cx.new(|cx| TextInput::new("ABC123", cx).max_len(6));
        let track_search =
            cx.new(|cx| TextInput::new("Search your library to add tracks", cx).clear_on_escape());
        cx.subscribe_in(&room_name, window, |this, _, event, _, cx| {
            if let InputEvent::Submit = event {
                this.create(cx);
            }
        })
        .detach();
        cx.subscribe_in(&invite, window, |this, _, event, _, cx| {
            if let InputEvent::Submit = event {
                this.join(cx);
            }
        })
        .detach();
        cx.subscribe_in(&track_search, window, |_, _, _, _, cx| cx.notify())
            .detach();
        cx.observe(&jam, |_, _, cx| cx.notify()).detach();
        cx.observe(&library, |_, _, cx| cx.notify()).detach();
        Self {
            jam,
            library,
            room_name,
            invite,
            track_search,
            policy: Policy::HostTransportSharedQueue,
            public: false,
            play_next: false,
            compact: false,
        }
    }

    fn create(&mut self, cx: &mut Context<Self>) {
        let name = self.room_name.read(cx).text().trim().to_string();
        let (policy, public) = (self.policy, self.public);
        self.jam
            .update(cx, |jam, cx| jam.create(name, policy, public, cx));
    }

    fn join(&mut self, cx: &mut Context<Self>) {
        let code = self.invite.read(cx).text().to_string();
        self.jam.update(cx, |jam, cx| jam.join(code, cx));
    }

    fn lobby(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let jam = self.jam.read(cx);
        let busy = jam.busy;
        let error = jam.error.clone();
        let policy_index = POLICIES
            .iter()
            .position(|(p, _, _)| *p == self.policy)
            .unwrap_or(0);
        let lobby = jam.lobby.clone();
        let rooms = jam.public_rooms.clone();
        let view = cx.entity();

        div()
            .flex()
            .flex_col()
            .gap(px(28.))
            .child(page_title("Jam", "Listen together. Everyone hears the same track at the same moment."))
            .when_some(error, |d, error| d.child(widgets::notice(error, true)))
            .child(
                div()
                    .flex()
                    .when(self.compact, |d| d.flex_col())
                    .gap(px(16.))
                    .child(
                        card()
                            .flex_1()
                            .p(px(24.))
                            .gap(px(18.))
                            .child(card_heading("broadcast", "Start a room"))
                            .child(labeled("Room name", field(&self.room_name, None, None, window, cx)))
                            .child(labeled(
                                "Who controls playback",
                                div()
                                    .flex()
                                    .flex_col()
                                    .gap(px(8.))
                                    .child(widgets::segmented(
                                        "policy",
                                        &["Shared queue", "Open", "Host only"],
                                        policy_index,
                                        move |index, _, cx| {
                                            view.update(cx, |this, cx| {
                                                this.policy = POLICIES[index].0;
                                                cx.notify();
                                            })
                                        },
                                    ))
                                    .child(
                                        div()
                                            .text_size(px(12.5))
                                            .text_color(theme::text_subtle())
                                            .child(POLICIES[policy_index].2),
                                    ),
                            ))
                            .child(
                                div()
                                    .flex()
                                    .items_center()
                                    .justify_between()
                                    .child(
                                        div()
                                            .flex()
                                            .flex_col()
                                            .gap(px(2.))
                                            .child(
                                                div()
                                                    .text_size(px(13.))
                                                    .font_weight(FontWeight::MEDIUM)
                                                    .text_color(theme::text())
                                                    .child("List publicly"),
                                            )
                                            .child(
                                                div()
                                                    .text_size(px(12.))
                                                    .text_color(theme::text_subtle())
                                                    .child("Signed-in people on this hub can find and join it."),
                                            ),
                                    )
                                    .child(widgets::toggle("public", self.public).on_click(cx.listener(
                                        |this, _, _, cx| {
                                            this.public = !this.public;
                                            cx.notify();
                                        },
                                    ))),
                            )
                            .child(
                                widgets::busy_button("create", "Start room", "Starting…", busy, Tone::Primary)
                                    .on_click(cx.listener(|this, _, _, cx| this.create(cx))),
                            ),
                    )
                    .child(
                        card()
                            .when(!self.compact, |d| d.w(px(320.)))
                            .flex_none()
                            .p(px(24.))
                            .gap(px(18.))
                            .child(card_heading("arrow-right", "Join with a code"))
                            .child(
                                div()
                                    .text_size(px(13.))
                                    .text_color(theme::text_subtle())
                                    .child("Ask the host for the six-character invite code."),
                            )
                            .child(labeled("Invite code", field(&self.invite, None, None, window, cx)))
                            .child(div().flex_1())
                            .child(
                                widgets::busy_button("join", "Join room", "Joining…", busy, Tone::Secondary)
                                    .on_click(cx.listener(|this, _, _, cx| this.join(cx))),
                            ),
                    ),
            )
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap(px(12.))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .justify_between()
                            .child(widgets::section_title("Public rooms"))
                            .child(icon_button("refresh-rooms", "refresh", 30.).on_click(cx.listener(
                                |this, _, _, cx| this.jam.update(cx, |jam, cx| jam.refresh_public(cx)),
                            ))),
                    )
                    .child(match lobby {
                        Lobby::Off => widgets::notice("Public room discovery is off on this hub.", false).into_any_element(),
                        Lobby::Failed(message) => widgets::notice(message, true).into_any_element(),
                        _ if rooms.is_empty() => card()
                            .child(widgets::empty_state(
                                "jam",
                                if matches!(lobby, Lobby::Loading) { "Looking for rooms" } else { "No public rooms right now" },
                                "Start one and switch on public listing so others can find it.",
                            ))
                            .into_any_element(),
                        _ => card()
                            .children({
                                let rows: Vec<_> = rooms
                                    .into_iter()
                                    .enumerate()
                                    .map(|(i, room)| public_room_row(i, room, cx).into_any_element())
                                    .collect();
                                rows
                            })
                            .into_any_element(),
                    }),
            )
    }

    fn room(
        &mut self,
        room: proto::JamRoom,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let jam = self.jam.read(cx);
        let is_host = jam.is_host();
        let can_control = jam.can_control();
        let can_queue = jam.can_queue();
        let listening = jam.listening;
        let connected = jam.connected;
        let error = jam.error.clone();
        let clock = *jam.clock();
        let position = jam.position_ms();
        let user_id = jam.user_id().to_string();
        let playback = room.playback.clone().unwrap_or_default();
        let current = playback.queue.get(playback.current_index as usize).cloned();
        let local = current.as_ref().and_then(|t| jam.local_match(t, cx));
        let policy = Policy::try_from(room.policy).unwrap_or(Policy::HostTransportSharedQueue);
        let policy_name = POLICIES
            .iter()
            .find(|(p, _, _)| *p == policy)
            .map(|(_, n, _)| *n)
            .unwrap_or("Shared queue");
        let invite = room.invite_code.clone();
        let duration = current.as_ref().map(|t| t.duration_ms).unwrap_or(0);
        let fraction = if duration > 0 {
            position as f32 / duration as f32
        } else {
            0.
        };

        let status_line = if !connected {
            "Connecting to the room…".to_string()
        } else if let Some(rtt) = clock.rtt_ms() {
            format!("Live · clock synced within {} ms", (rtt / 2).max(1))
        } else {
            "Live · syncing clock…".to_string()
        };

        div()
            .flex()
            .flex_col()
            .gap(px(24.))
            // Header
            .child(
                div()
                    .flex()
                    .when(self.compact, |d| d.flex_col())
                    .items_start()
                    .justify_between()
                    .gap(px(16.))
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .gap(px(8.))
                            .child(
                                div()
                                    .flex()
                                    .items_center()
                                    .gap(px(10.))
                                    .child(
                                        div()
                                            .text_size(px(28.))
                                            .font_weight(FontWeight::BOLD)
                                            .text_color(theme::text())
                                            .child(if room.name.trim().is_empty() { "Untitled room".to_string() } else { room.name.clone() }),
                                    )
                                    .when(room.is_public, |d| d.child(widgets::pill("Public", theme::text_muted(), theme::hover())))
                                    .when(is_host, |d| d.child(widgets::pill("Host", theme::accent(), theme::accent_wash()))),
                            )
                            .child(
                                div()
                                    .flex()
                                    .items_center()
                                    .gap(px(8.))
                                    .text_size(px(13.))
                                    .text_color(theme::text_subtle())
                                    .child(div().size(px(7.)).rounded(px(4.)).bg(if connected { theme::success() } else { theme::text_faint() }))
                                    .child(status_line)
                                    .child("·")
                                    .child(policy_name),
                            ),
                    )
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(8.))
                            .child(
                                div()
                                    .id("invite")
                                    .flex()
                                    .items_center()
                                    .gap(px(10.))
                                    .h(px(34.))
                                    .px(px(12.))
                                    .rounded(px(8.))
                                    .bg(theme::raised())
                                    .border_1()
                                    .border_color(theme::border())
                                    .cursor_pointer()
                                    .hover(|s| s.border_color(theme::border_strong()))
                                    .child(div().text_size(px(11.)).text_color(theme::text_subtle()).child("Invite"))
                                    .child(
                                        div()
                                            .text_size(px(15.))
                                            .font_weight(FontWeight::BOLD)
                                            .text_color(theme::text())
                                            .child(invite.clone()),
                                    )
                                    .child(icon("copy").size(px(14.)).text_color(theme::text_subtle()))
                                    .on_click(cx.listener(move |_, _, _, cx| {
                                        copy_to_clipboard(&invite);
                                        cx.emit(JamPageEvent::Copied);
                                    })),
                            )
                            .child(
                                widgets::button("leave", "Leave", Tone::Ghost)
                                    .on_click(cx.listener(|this, _, _, cx| this.jam.update(cx, |jam, cx| jam.leave(cx)))),
                            ),
                    ),
            )
            .when_some(error, |d, error| d.child(widgets::notice(error, true)))
            // Now playing + members
            .child(
                div()
                    .flex()
                    .when(self.compact, |d| d.flex_col())
                    .gap(px(16.))
                    .child(
                        card()
                            .flex_1()
                            .min_w_0()
                            .p(px(24.))
                            .gap(px(20.))
                            .child(
                                div()
                                    .flex()
                                    .items_center()
                                    .gap(px(20.))
                                    .child(match &current {
                                        Some(track) => cover(&format!("{}{}", track.artist, track.album), &track.title, 112.).into_any_element(),
                                        None => div()
                                            .size(px(112.))
                                            .rounded(px(12.))
                                            .bg(theme::hover())
                                            .flex()
                                            .items_center()
                                            .justify_center()
                                            .text_color(theme::text_faint())
                                            .child(icon("note").size(px(36.)).text_color(theme::text_faint()))
                                            .into_any_element(),
                                    })
                                    .child(
                                        div()
                                            .flex_1()
                                            .min_w_0()
                                            .flex()
                                            .flex_col()
                                            .gap(px(6.))
                                            .child(div().text_size(px(11.)).font_weight(FontWeight::SEMIBOLD).text_color(theme::text_faint()).child(
                                                if playback.playing { "NOW PLAYING" } else if current.is_some() { "PAUSED" } else { "NOTHING QUEUED" },
                                            ))
                                            .child(
                                                div()
                                                    .truncate()
                                                    .text_size(px(22.))
                                                    .font_weight(FontWeight::BOLD)
                                                    .text_color(theme::text())
                                                    .child(current.as_ref().map(|t| t.title.clone()).unwrap_or_else(|| "Add a track to start".into())),
                                            )
                                            .child(
                                                div()
                                                    .truncate()
                                                    .text_size(px(14.))
                                                    .text_color(theme::text_muted())
                                                    .child(current.as_ref().map(|t| t.artist.clone()).unwrap_or_default()),
                                            )
                                            .when_some(current.as_ref().filter(|t| !t.added_by_name.is_empty()), |d, t| {
                                                d.child(
                                                    div()
                                                        .text_size(px(12.))
                                                        .text_color(theme::text_subtle())
                                                        .child(format!("Added by {}", t.added_by_name)),
                                                )
                                            }),
                                    ),
                            )
                            .child(
                                div()
                                    .flex()
                                    .flex_col()
                                    .gap(px(6.))
                                    .child(
                                        div().h(px(4.)).w_full().rounded(px(2.)).bg(theme::active()).child(
                                            div().h_full().rounded(px(2.)).bg(theme::accent()).w(gpui::relative(fraction.clamp(0., 1.))),
                                        ),
                                    )
                                    .child(
                                        div()
                                            .flex()
                                            .justify_between()
                                            .text_size(px(11.5))
                                            .text_color(theme::text_subtle())
                                            .child(format::duration(position))
                                            .child(if duration > 0 { format::duration(duration) } else { "-:--".into() }),
                                    ),
                            )
                            .child(
                                div()
                                    .flex()
                                    .items_center()
                                    .justify_between()
                                    .gap(px(12.))
                                    .flex_wrap()
                                    .child(
                                        div()
                                            .flex()
                                            .items_center()
                                            .gap(px(8.))
                                            .child(
                                                icon_button("jam-prev", "previous", 34.)
                                                    .when(!can_control, |b| b.opacity(0.3).cursor_default())
                                                    .on_click(cx.listener(|this, _, _, cx| this.jam.update(cx, |jam, cx| jam.skip(-1, cx)))),
                                            )
                                            .child(
                                                div()
                                                    .id("jam-toggle")
                                                    .size(px(42.))
                                                    .rounded(px(21.))
                                                    .flex()
                                                    .items_center()
                                                    .justify_center()
                                                    .bg(theme::text())
                                                    .text_color(theme::bg())
                                                    .when(can_control, |d| d.cursor_pointer())
                                                    .when(!can_control, |d| d.opacity(0.3))
                                                    .child(icon(if playback.playing { "pause" } else { "play" }).size(px(17.)).text_color(theme::bg()))
                                                    .on_click(cx.listener(|this, _, _, cx| this.jam.update(cx, |jam, cx| jam.toggle(cx)))),
                                            )
                                            .child(
                                                icon_button("jam-next", "next", 34.)
                                                    .when(!can_control, |b| b.opacity(0.3).cursor_default())
                                                    .on_click(cx.listener(|this, _, _, cx| this.jam.update(cx, |jam, cx| jam.skip(1, cx)))),
                                            )
                                            .when(!can_control, |d| {
                                                d.child(div().ml(px(6.)).text_size(px(12.)).text_color(theme::text_subtle()).child("The host controls playback"))
                                            }),
                                    )
                                    .child(
                                        div()
                                            .id("listen")
                                            .flex()
                                            .items_center()
                                            .gap(px(10.))
                                            .h(px(36.))
                                            .pl(px(12.))
                                            .pr(px(8.))
                                            .rounded(px(18.))
                                            .cursor_pointer()
                                            .bg(if listening { theme::accent_wash() } else { theme::hover() })
                                            .text_color(if listening { theme::accent() } else { theme::text_muted() })
                                            .child(icon("headphones").size(px(15.)).text_color(if listening { theme::accent() } else { theme::text_muted() }))
                                            .child(div().text_size(px(13.)).font_weight(FontWeight::SEMIBOLD).child(if listening { "Listening here" } else { "Listen in this tab" }))
                                            .child(widgets::toggle("listen-toggle", listening))
                                            .on_click(cx.listener(move |this, _, _, cx| {
                                                this.jam.update(cx, |jam, cx| jam.set_listening(!listening, cx))
                                            })),
                                    ),
                            )
                            .when(listening && current.is_some() && local.is_none(), |d| {
                                d.child(widgets::notice(
                                    "This track isn't in your library, so it stays silent here. Playback picks up on the next one you have.",
                                    false,
                                ))
                            }),
                    )
                    .child(
                        card()
                            .when(!self.compact, |d| d.w(px(260.)))
                            .flex_none()
                            .p(px(20.))
                            .gap(px(12.))
                            .child(widgets::section_title(format!("Listening · {}", room.members.len())))
                            .children(room.members.iter().map(|member| member_row(member, &user_id))),
                    ),
            )
            // Queue + add tracks
            .child(
                div()
                    .flex()
                    .when(self.compact, |d| d.flex_col().items_stretch())
                    .when(!self.compact, |d| d.items_start())
                    .gap(px(16.))
                    .child(self.room_queue(&playback, can_control, &user_id, is_host, cx))
                    .when(can_queue, |d| d.child(self.add_tracks(window, cx))),
            )
    }

    fn room_queue(
        &self,
        playback: &proto::JamPlaybackState,
        can_control: bool,
        user_id: &str,
        is_host: bool,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let current = playback.current_index as usize;
        let compact = self.compact;
        card()
            .flex_1()
            .min_w_0()
            .p(px(8.))
            .child(
                div()
                    .px(px(12.))
                    .pt(px(12.))
                    .pb(px(8.))
                    .child(widgets::section_title(format!(
                        "Queue · {}",
                        format::count(playback.queue.len(), "track", "tracks")
                    ))),
            )
            .when(playback.queue.is_empty(), |d| {
                d.child(widgets::empty_state(
                    "queue",
                    "The queue is empty",
                    "Search your library on the right to add the first track.",
                ))
            })
            .children(playback.queue.iter().enumerate().map(|(index, track)| {
                let is_current = index == current;
                let removable = is_host || track.added_by_user_id == user_id;
                let entry = track.entry_id.clone();
                div()
                    .id(SharedString::from(format!("room-q-{}", track.entry_id)))
                    .group("room-q")
                    .flex()
                    .items_center()
                    .gap(px(12.))
                    .h(px(52.))
                    .px(px(12.))
                    .rounded(px(8.))
                    .when(is_current, |d| d.bg(theme::accent_wash()))
                    .hover(|s| s.bg(theme::hover()))
                    .when(can_control && !is_current, |d| {
                        d.cursor_pointer()
                            .on_click(cx.listener(move |this, _, _, cx| {
                                this.jam.update(cx, |jam, cx| jam.play_index(index, cx))
                            }))
                    })
                    .opacity(if index < current { 0.45 } else { 1. })
                    .child(
                        div()
                            .w(px(20.))
                            .text_size(px(12.))
                            .text_color(if is_current {
                                theme::accent()
                            } else {
                                theme::text_subtle()
                            })
                            .child(if is_current {
                                "▶".to_string()
                            } else {
                                (index + 1).to_string()
                            }),
                    )
                    .child(cover(
                        &format!("{}{}", track.artist, track.album),
                        &track.title,
                        34.,
                    ))
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .flex()
                            .flex_col()
                            .gap(px(2.))
                            .child(
                                div()
                                    .truncate()
                                    .text_size(px(13.5))
                                    .font_weight(FontWeight::MEDIUM)
                                    .text_color(if is_current {
                                        theme::accent()
                                    } else {
                                        theme::text()
                                    })
                                    .child(track.title.clone()),
                            )
                            .child(
                                div()
                                    .truncate()
                                    .text_size(px(12.))
                                    .text_color(theme::text_subtle())
                                    .child(track.artist.clone()),
                            ),
                    )
                    .when(!track.added_by_name.is_empty(), |d| {
                        d.child(
                            div()
                                .flex_none()
                                .text_size(px(12.))
                                .text_color(theme::text_faint())
                                .child(track.added_by_name.clone()),
                        )
                    })
                    .child(
                        div()
                            .w(px(44.))
                            .flex_none()
                            .flex()
                            .justify_end()
                            .text_size(px(12.))
                            .text_color(theme::text_subtle())
                            .child(if track.duration_ms > 0 {
                                format::duration(track.duration_ms)
                            } else {
                                String::new()
                            }),
                    )
                    .child(
                        div()
                            .w(px(28.))
                            .flex_none()
                            .when(removable && !is_current, |d| {
                                d.child(
                                    icon_button(
                                        SharedString::from(format!("rm-{entry}")),
                                        "close",
                                        26.,
                                    )
                                    .when(!compact, |b| {
                                        b.invisible().group_hover("room-q", |s| s.visible())
                                    })
                                    .on_click(cx.listener(
                                        move |this, _, _, cx| {
                                            cx.stop_propagation();
                                            let entry = entry.clone();
                                            this.jam.update(cx, |jam, cx| jam.remove(entry, cx))
                                        },
                                    )),
                                )
                            }),
                    )
            }))
    }

    fn add_tracks(&self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let query = self.track_search.read(cx).text().to_string();
        let library = self.library.read(cx);
        let results: Vec<Rc<Track>> = library
            .tracks()
            .iter()
            .filter(|t| format::matches(&query, &[&t.title, &t.artist, &t.album]))
            .take(40)
            .cloned()
            .collect();
        let total = library.tracks().len();
        let play_next = self.play_next;

        card()
            .when(!self.compact, |d| d.w(px(380.)))
            .flex_none()
            .p(px(16.))
            .gap(px(12.))
            .child(
                div()
                    .flex()
                    .items_center()
                    .justify_between()
                    .child(widgets::section_title("Add tracks"))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(8.))
                            .text_size(px(12.))
                            .text_color(theme::text_subtle())
                            .child("Play next")
                            .child(
                                widgets::toggle("play-next", play_next).on_click(cx.listener(
                                    |this, _, _, cx| {
                                        this.play_next = !this.play_next;
                                        cx.notify();
                                    },
                                )),
                            ),
                    ),
            )
            .child(field(&self.track_search, Some("search"), None, window, cx))
            .child(
                div()
                    .id("add-results")
                    .max_h(px(420.))
                    .overflow_y_scroll()
                    .flex()
                    .flex_col()
                    .when(results.is_empty(), |d| {
                        d.child(
                            div()
                                .py(px(24.))
                                .text_center()
                                .text_size(px(13.))
                                .text_color(theme::text_subtle())
                                .child(if total == 0 {
                                    "Your library is empty."
                                } else {
                                    "No tracks match."
                                }),
                        )
                    })
                    .children(results.into_iter().map(|track| {
                        let add = track.clone();
                        div()
                            .id(SharedString::from(format!("add-{}", track.key)))
                            .flex()
                            .items_center()
                            .gap(px(10.))
                            .h(px(46.))
                            .px(px(8.))
                            .rounded(px(8.))
                            .cursor_pointer()
                            .hover(|s| s.bg(theme::hover()))
                            .on_click(cx.listener(move |this, _, _, cx| {
                                let play_next = this.play_next;
                                let track = add.clone();
                                this.jam
                                    .update(cx, |jam, cx| jam.enqueue(&track, play_next, cx))
                            }))
                            .child(cover(
                                &format!("{}{}", track.artist, track.album),
                                &track.title,
                                30.,
                            ))
                            .child(
                                div()
                                    .flex_1()
                                    .min_w_0()
                                    .flex()
                                    .flex_col()
                                    .child(
                                        div()
                                            .truncate()
                                            .text_size(px(13.))
                                            .text_color(theme::text())
                                            .child(track.title.clone()),
                                    )
                                    .child(
                                        div()
                                            .truncate()
                                            .text_size(px(11.5))
                                            .text_color(theme::text_subtle())
                                            .child(track.artist_or_unknown()),
                                    ),
                            )
                            .child(icon("plus").size(px(15.)).text_color(theme::text_subtle()))
                    })),
            )
    }
}

fn page_title(title: &'static str, subtitle: &'static str) -> impl IntoElement {
    div()
        .flex()
        .flex_col()
        .gap(px(4.))
        .child(
            div()
                .text_size(px(28.))
                .font_weight(FontWeight::BOLD)
                .text_color(theme::text())
                .child(title),
        )
        .child(
            div()
                .text_size(px(13.5))
                .text_color(theme::text_subtle())
                .child(subtitle),
        )
}

fn card_heading(icon_name: &'static str, text: &'static str) -> impl IntoElement {
    div()
        .flex()
        .items_center()
        .gap(px(10.))
        .child(
            div()
                .size(px(30.))
                .rounded(px(8.))
                .bg(theme::accent_wash())
                .text_color(theme::accent())
                .flex()
                .items_center()
                .justify_center()
                .child(icon(icon_name).size(px(15.)).text_color(theme::accent())),
        )
        .child(
            div()
                .text_size(px(15.))
                .font_weight(FontWeight::SEMIBOLD)
                .text_color(theme::text())
                .child(text),
        )
}

fn member_row(member: &proto::JamMember, user_id: &str) -> impl IntoElement {
    let name = if member.display_name.trim().is_empty() {
        "Listener".to_string()
    } else {
        member.display_name.clone()
    };
    let you = member.user_id == user_id;
    div()
        .flex()
        .items_center()
        .gap(px(10.))
        .child(
            div()
                .size(px(30.))
                .flex_none()
                .rounded(px(15.))
                .bg(theme::cover_stops(format::hue(&member.user_id)).1)
                .flex()
                .items_center()
                .justify_center()
                .text_size(px(11.))
                .font_weight(FontWeight::BOLD)
                .text_color(gpui::white())
                .child(format::initials(&name)),
        )
        .child(
            div()
                .flex_1()
                .min_w_0()
                .flex()
                .flex_col()
                .child(
                    div()
                        .truncate()
                        .text_size(px(13.))
                        .text_color(theme::text())
                        .child(if you { format!("{name} (you)") } else { name }),
                )
                .child(
                    div()
                        .text_size(px(11.5))
                        .text_color(theme::text_subtle())
                        .child(format!(
                            "joined {}",
                            format::ago(now_ms(), member.joined_at_unix_ms)
                        )),
                ),
        )
        .when(member.is_host, |d| {
            d.child(icon("crown").size(px(14.)).text_color(theme::accent()))
        })
}

fn public_room_row(
    index: usize,
    room: proto::PublicJamRoom,
    cx: &mut Context<JamPage>,
) -> impl IntoElement {
    let code = room.invite_code.clone();
    div()
        .id(("public-room", index))
        .flex()
        .items_center()
        .gap(px(14.))
        .px(px(16.))
        .h(px(60.))
        .when(index > 0, |d| d.border_t_1().border_color(theme::border()))
        .hover(|s| s.bg(theme::hover()))
        .child(cover(&room.room_id, &room.name, 36.))
        .child(
            div()
                .flex_1()
                .min_w_0()
                .flex()
                .flex_col()
                .gap(px(2.))
                .child(
                    div()
                        .truncate()
                        .text_size(px(14.))
                        .font_weight(FontWeight::MEDIUM)
                        .text_color(theme::text())
                        .child(if room.name.trim().is_empty() {
                            "Untitled room".to_string()
                        } else {
                            room.name.clone()
                        }),
                )
                .child(
                    div()
                        .text_size(px(12.))
                        .text_color(theme::text_subtle())
                        .child(format!(
                            "Hosted by {} · {}",
                            if room.host_display_name.is_empty() {
                                "someone"
                            } else {
                                &room.host_display_name
                            },
                            format::count(room.member_count as usize, "listener", "listeners")
                        )),
                ),
        )
        .child(
            widgets::button(("join-public", index), "Join", Tone::Secondary).on_click(cx.listener(
                move |this, _, _, cx| {
                    let code = code.clone();
                    this.jam.update(cx, |jam, cx| jam.join(code, cx))
                },
            )),
        )
}

impl Render for JamPage {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.compact = widgets::compact(window);
        let room = self.jam.read(cx).room.clone();
        let inner = match room {
            Some(room) => self.room(room, window, cx).into_any_element(),
            None => self.lobby(window, cx).into_any_element(),
        };
        div()
            .id("jam-scroll")
            .size_full()
            .overflow_y_scroll()
            .child(
                div()
                    .max_w(px(1100.))
                    .px(px(if self.compact { 16. } else { 32. }))
                    .py(px(if self.compact { 18. } else { 28. }))
                    .child(inner),
            )
    }
}
