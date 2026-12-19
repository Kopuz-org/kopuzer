//! The bar along the bottom: what's playing, transport, seek and volume. In a Jam it drives the room.

use std::rc::Rc;

use gpui::{Context, Entity, FontWeight, SharedString, Window, div, prelude::*, px};

use crate::format;
use crate::ui::jam::Jam;
use crate::ui::player::{Phase, Player, Repeat};
use crate::ui::theme;
use crate::ui::widgets::{self, cover, icon, icon_button, slider};

pub enum BarEvent {
    ToggleQueue,
    ShowCurrent,
}

impl gpui::EventEmitter<BarEvent> for PlayerBar {}

pub struct PlayerBar {
    player: Entity<Player>,
    jam: Entity<Jam>,
    pub queue_open: bool,
}

impl PlayerBar {
    pub fn new(player: Entity<Player>, jam: Entity<Jam>, cx: &mut Context<Self>) -> Self {
        cx.observe(&player, |_, _, cx| cx.notify()).detach();
        cx.observe(&jam, |_, _, cx| cx.notify()).detach();
        Self {
            player,
            jam,
            queue_open: false,
        }
    }
}

impl Render for PlayerBar {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let player = self.player.read(cx);
        let jam = self.jam.read(cx);
        let in_jam = jam.listening && jam.room.is_some();

        // In a Jam the room is the source of truth for the track, the clock and the controls.
        let (title, artist, key, duration, position, playing, can_control) = if in_jam {
            let track = jam.current_track();
            (
                track.map(|t| SharedString::from(t.title.clone())),
                track
                    .map(|t| SharedString::from(t.artist.clone()))
                    .unwrap_or_default(),
                track
                    .map(|t| format!("{}{}", t.artist, t.album))
                    .unwrap_or_default(),
                track.map(|t| t.duration_ms).unwrap_or(0),
                jam.position_ms(),
                jam.playback().is_some_and(|p| p.playing),
                jam.can_control(),
            )
        } else {
            let track = player.current();
            (
                track.map(|t| t.title.clone()),
                track.map(|t| t.artist_or_unknown()).unwrap_or_default(),
                track
                    .map(|t| format!("{}{}", t.artist, t.album))
                    .unwrap_or_default(),
                player.duration_ms(),
                player.position_ms(),
                player.is_playing(),
                track.is_some(),
            )
        };
        let has_track = title.is_some();
        let drag = player.seek_drag.get();
        let shown_position = match drag {
            Some(f) if duration > 0 => (duration as f64 * f as f64) as u64,
            _ => position,
        };
        let fraction = if duration > 0 {
            (shown_position as f64 / duration as f64) as f32
        } else {
            0.
        };
        let buffered = (!in_jam && duration > 0)
            .then(|| (player.buffered_ms() as f64 / duration as f64) as f32);
        let status: Option<(String, bool)> = if in_jam {
            match jam.current_track() {
                Some(track) if jam.local_match(track, cx).is_none() => {
                    Some(("Not in your library, following silently".into(), false))
                }
                _ => None,
            }
        } else {
            match player.phase() {
                Phase::Loading(Some((received, total))) if *total > 0 => Some((
                    format!(
                        "Buffering {} of {}",
                        format::bytes(*received),
                        format::bytes(*total)
                    ),
                    false,
                )),
                Phase::Loading(_) => Some(("Loading…".into(), false)),
                Phase::Failed(message) => Some((message.clone(), true)),
                _ => None,
            }
        };

        let player_entity = self.player.clone();
        let jam_entity = self.jam.clone();
        let on_seek: widgets::SliderChange = Rc::new(move |f, commit, _, cx| {
            if !commit {
                return;
            }
            if in_jam {
                jam_entity.update(cx, |jam, cx| jam.seek_fraction(f, cx));
            } else {
                player_entity.update(cx, |player, cx| player.seek_fraction(f, cx));
            }
        });
        let player_entity = self.player.clone();
        let on_volume: widgets::SliderChange = Rc::new(move |f, commit, _, cx| {
            player_entity.update(cx, |player, cx| player.set_volume(f, commit, cx));
        });

        let volume = player.volume_drag.get().unwrap_or(player.volume());
        let volume_icon = if volume <= 0.001 {
            "volume-off"
        } else if volume < 0.5 {
            "volume-low"
        } else {
            "volume"
        };
        let shuffle = player.shuffle();
        let repeat = player.repeat();
        let seek_drag = player.seek_drag.clone();
        let volume_drag = player.volume_drag.clone();
        let has_next = if in_jam {
            jam.playback()
                .is_some_and(|p| (p.current_index as usize) + 1 < p.queue.len())
        } else {
            player.has_next()
        };

        let toggle_button = div()
            .id("toggle")
            .flex()
            .items_center()
            .justify_center()
            .size(px(38.))
            .rounded(px(19.))
            .bg(theme::text())
            .text_color(theme::bg())
            .when(can_control, |d| {
                d.cursor_pointer().hover(|s| s.bg(gpui::white()))
            })
            .when(!can_control, |d| d.opacity(0.35))
            .child(
                icon(if playing { "pause" } else { "play" })
                    .size(px(16.))
                    .text_color(theme::bg()),
            )
            .on_click(cx.listener(move |this, _, _, cx| {
                if in_jam {
                    this.jam.update(cx, |jam, cx| jam.toggle(cx));
                } else {
                    this.player.update(cx, |player, cx| player.toggle(cx));
                }
            }));

        let transport = |id: &'static str, name: &'static str, enabled: bool| {
            icon_button(id, name, 32.).when(!enabled, |b| b.opacity(0.35).cursor_default())
        };
        let mode_button = |id: &'static str, name: &'static str, on: bool| {
            widgets::icon_toggle(id, name, 30., on)
                .when(in_jam, |b| b.opacity(0.25).cursor_default())
        };

        div()
            .flex_none()
            .h(px(84.))
            .px(px(20.))
            .flex()
            .items_center()
            .gap(px(24.))
            .bg(theme::sidebar())
            .border_t_1()
            .border_color(theme::border())
            // Now playing
            .child(
                div()
                    .id("now-playing")
                    .w(px(300.))
                    .flex_none()
                    .flex()
                    .items_center()
                    .gap(px(12.))
                    .min_w_0()
                    .when(has_track, |d| {
                        d.cursor_pointer()
                            .on_click(cx.listener(|_, _, _, cx| cx.emit(BarEvent::ShowCurrent)))
                    })
                    .when_some(title.clone(), |d, title| {
                        d.child(cover(&key, &title, 52.)).child(
                            div()
                                .flex()
                                .flex_col()
                                .min_w_0()
                                .gap(px(3.))
                                .child(
                                    div()
                                        .truncate()
                                        .text_size(px(14.))
                                        .font_weight(FontWeight::SEMIBOLD)
                                        .text_color(theme::text())
                                        .child(title),
                                )
                                .child(
                                    div()
                                        .truncate()
                                        .text_size(px(12.5))
                                        .text_color(theme::text_subtle())
                                        .child(artist.clone()),
                                )
                                .when(in_jam, |d| {
                                    d.child(
                                        div()
                                            .flex()
                                            .items_center()
                                            .gap(px(5.))
                                            .text_size(px(11.))
                                            .font_weight(FontWeight::SEMIBOLD)
                                            .text_color(theme::accent())
                                            .child(
                                                icon("jam")
                                                    .size(px(12.))
                                                    .text_color(theme::accent()),
                                            )
                                            .child("Listening together"),
                                    )
                                }),
                        )
                    })
                    .when(!has_track, |d| {
                        d.child(
                            div()
                                .size(px(52.))
                                .flex_none()
                                .rounded(px(8.))
                                .bg(theme::raised())
                                .flex()
                                .items_center()
                                .justify_center()
                                .text_color(theme::text_faint())
                                .child(icon("note").size(px(20.)).text_color(theme::text_faint())),
                        )
                        .child(
                            div()
                                .text_size(px(13.))
                                .text_color(theme::text_faint())
                                .child(if in_jam {
                                    "The room's queue is empty"
                                } else {
                                    "Pick something to play"
                                }),
                        )
                    }),
            )
            // Transport and seek
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .flex()
                    .flex_col()
                    .items_center()
                    .gap(px(6.))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(14.))
                            .child(mode_button("shuffle", "shuffle", shuffle).on_click(
                                cx.listener(move |this, _, _, cx| {
                                    if !in_jam {
                                        this.player.update(cx, |p, cx| p.toggle_shuffle(cx));
                                    }
                                }),
                            ))
                            .child(transport("previous", "previous", can_control).on_click(
                                cx.listener(move |this, _, _, cx| {
                                    if in_jam {
                                        this.jam.update(cx, |jam, cx| jam.skip(-1, cx));
                                    } else {
                                        this.player.update(cx, |p, cx| p.previous(cx));
                                    }
                                }),
                            ))
                            .child(toggle_button)
                            .child(transport("next", "next", can_control && has_next).on_click(
                                cx.listener(move |this, _, _, cx| {
                                    if in_jam {
                                        this.jam.update(cx, |jam, cx| jam.skip(1, cx));
                                    } else {
                                        this.player.update(cx, |p, cx| p.next(cx));
                                    }
                                }),
                            ))
                            .child(
                                mode_button(
                                    "repeat",
                                    if repeat == Repeat::One {
                                        "repeat-one"
                                    } else {
                                        "repeat"
                                    },
                                    repeat != Repeat::Off,
                                )
                                .on_click(cx.listener(
                                    move |this, _, _, cx| {
                                        if !in_jam {
                                            this.player.update(cx, |p, cx| p.cycle_repeat(cx));
                                        }
                                    },
                                )),
                            ),
                    )
                    .child(
                        div()
                            .w_full()
                            .max_w(px(620.))
                            .flex()
                            .items_center()
                            .gap(px(10.))
                            .text_size(px(11.5))
                            .text_color(theme::text_subtle())
                            .child(div().w(px(40.)).flex().justify_end().child(if has_track {
                                format::duration(shown_position)
                            } else {
                                "-:--".into()
                            }))
                            .child(div().flex_1().relative().child(slider(
                                "seek",
                                fraction,
                                buffered,
                                seek_drag,
                                has_track && duration > 0 && can_control,
                                on_seek,
                            )))
                            .child(div().w(px(40.)).child(if duration > 0 {
                                format::duration(duration)
                            } else {
                                "-:--".into()
                            })),
                    ),
            )
            // Status, queue and volume
            .child(
                div()
                    .w(px(300.))
                    .flex_none()
                    .flex()
                    .items_center()
                    .justify_end()
                    .gap(px(8.))
                    .when_some(status, |d, (text, danger)| {
                        d.child(
                            div()
                                .flex_1()
                                .min_w_0()
                                .truncate()
                                .text_size(px(11.5))
                                .text_color(if danger {
                                    theme::danger()
                                } else {
                                    theme::text_subtle()
                                })
                                .child(text),
                        )
                    })
                    .child(
                        widgets::icon_toggle("queue", "queue", 32., self.queue_open)
                            .on_click(cx.listener(|_, _, _, cx| cx.emit(BarEvent::ToggleQueue))),
                    )
                    .child(icon_button("mute", volume_icon, 32.).on_click(cx.listener(
                        |this, _, _, cx| this.player.update(cx, |p, cx| p.toggle_mute(cx)),
                    )))
                    .child(div().w(px(96.)).child(slider(
                        "volume",
                        volume,
                        None,
                        volume_drag,
                        true,
                        on_volume,
                    ))),
            )
    }
}

/// The side panel listing what plays next: the local queue, or the room's queue in a Jam.
pub fn queue_panel(
    player: &Entity<Player>,
    jam: &Entity<Jam>,
    cx: &mut gpui::App,
) -> impl IntoElement + use<> {
    let jam_state = jam.read(cx);
    let in_jam = jam_state.listening && jam_state.room.is_some();
    let mut rows: Vec<gpui::AnyElement> = Vec::new();
    let mut now: Option<gpui::AnyElement> = None;

    if in_jam {
        if let Some(playback) = jam_state.playback() {
            let current = playback.current_index as usize;
            for (index, track) in playback.queue.iter().enumerate() {
                let row = queue_row(
                    SharedString::from(format!("jq-{}", track.entry_id)),
                    &track.title,
                    &track.artist,
                    &format!("{}{}", track.artist, track.album),
                    index == current,
                );
                if index == current {
                    now = Some(row.into_any_element());
                } else if index > current {
                    let jam = jam.clone();
                    rows.push(
                        row.when(jam_state.can_control(), |r| {
                            r.cursor_pointer().on_click(move |_, _, cx| {
                                jam.update(cx, |jam, cx| jam.play_index(index, cx))
                            })
                        })
                        .into_any_element(),
                    );
                }
            }
        }
    } else {
        let state = player.read(cx);
        if let Some(track) = state.current() {
            now = Some(
                queue_row(
                    "q-now".into(),
                    &track.title,
                    &track.artist_or_unknown(),
                    &format!("{}{}", track.artist, track.album),
                    true,
                )
                .into_any_element(),
            );
        }
        for (position, track) in state.upcoming().take(200) {
            let jump = player.clone();
            let remove = player.clone();
            rows.push(
                queue_row(
                    SharedString::from(format!("q-{position}-{}", track.key)),
                    &track.title,
                    &track.artist_or_unknown(),
                    &format!("{}{}", track.artist, track.album),
                    false,
                )
                .cursor_pointer()
                .on_click(move |_, _, cx| jump.update(cx, |p, cx| p.jump_to(position, cx)))
                .child(
                    icon_button(SharedString::from(format!("q-rm-{position}")), "close", 26.)
                        .invisible()
                        .group_hover("queue-row", |s| s.visible())
                        .on_click(move |_, _, cx| {
                            cx.stop_propagation();
                            remove.update(cx, |p, cx| p.remove_upcoming(position, cx));
                        }),
                )
                .into_any_element(),
            );
        }
    }
    let count = rows.len();
    let clear_player = player.clone();

    div()
        .w(px(320.))
        .flex_none()
        .h_full()
        .flex()
        .flex_col()
        .bg(theme::sidebar())
        .border_l_1()
        .border_color(theme::border())
        .child(
            div()
                .flex()
                .items_center()
                .justify_between()
                .px(px(20.))
                .pt(px(24.))
                .pb(px(12.))
                .child(
                    div()
                        .text_size(px(16.))
                        .font_weight(FontWeight::BOLD)
                        .text_color(theme::text())
                        .child(if in_jam { "Room queue" } else { "Queue" }),
                )
                .when(!in_jam && count > 0, |d| {
                    d.child(
                        div()
                            .id("clear-queue")
                            .text_size(px(12.5))
                            .text_color(theme::text_subtle())
                            .cursor_pointer()
                            .hover(|s| s.text_color(theme::text()))
                            .child("Clear")
                            .on_click(move |_, _, cx| {
                                clear_player.update(cx, |p, cx| p.clear_upcoming(cx))
                            }),
                    )
                }),
        )
        .child(
            div()
                .id("queue-scroll")
                .flex_1()
                .overflow_y_scroll()
                .px(px(8.))
                .pb(px(16.))
                .when_some(now, |d, now| {
                    d.child(queue_heading("Now playing")).child(now)
                })
                .child(queue_heading(if count == 0 {
                    "Nothing up next"
                } else {
                    "Up next"
                }))
                .children(rows),
        )
}

fn queue_heading(text: &'static str) -> impl IntoElement {
    div()
        .px(px(12.))
        .pt(px(14.))
        .pb(px(6.))
        .text_size(px(11.))
        .font_weight(FontWeight::SEMIBOLD)
        .text_color(theme::text_faint())
        .child(text)
}

fn queue_row(
    id: SharedString,
    title: &str,
    artist: &str,
    key: &str,
    current: bool,
) -> gpui::Stateful<gpui::Div> {
    div()
        .id(id)
        .group("queue-row")
        .flex()
        .items_center()
        .gap(px(10.))
        .h(px(52.))
        .px(px(12.))
        .rounded(px(8.))
        .hover(|s| s.bg(theme::hover()))
        .child(cover(key, title, 36.))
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
                        .text_size(px(13.))
                        .font_weight(FontWeight::MEDIUM)
                        .text_color(if current {
                            theme::accent()
                        } else {
                            theme::text()
                        })
                        .child(title.to_string()),
                )
                .child(
                    div()
                        .truncate()
                        .text_size(px(12.))
                        .text_color(theme::text_subtle())
                        .child(artist.to_string()),
                ),
        )
}
