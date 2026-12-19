//! The library: one searchable, sortable list over the locker and the self-hosted folder.

use std::rc::Rc;

use gpui::{
    App, ClickEvent, Context, Entity, FontWeight, Hsla, ScrollStrategy, SharedString,
    UniformListScrollHandle, Window, div, prelude::*, px, uniform_list,
};

use crate::format;
use crate::ui::input::{InputEvent, TextInput};
use crate::ui::library::{Library, Load, Source, Track};
use crate::ui::player::Player;
use crate::ui::theme;
use crate::ui::widgets::{self, Tone, icon, icon_button};

#[derive(Clone, Copy, PartialEq, Eq)]
enum SortKey {
    Title,
    Album,
    Duration,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Filter {
    All,
    Only(Source),
}

pub struct LibraryPage {
    library: Entity<Library>,
    player: Entity<Player>,
    pub search: Entity<TextInput>,
    filter: Filter,
    sort: Option<(SortKey, bool)>,
    visible: Rc<Vec<Rc<Track>>>,
    scroll: UniformListScrollHandle,
    selected: Option<SharedString>,
    compact: bool,
}

const ROW: f32 = 52.;

impl LibraryPage {
    pub fn new(
        library: Entity<Library>,
        player: Entity<Player>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let search =
            cx.new(|cx| TextInput::new("Search titles, artists, albums", cx).clear_on_escape());
        cx.subscribe_in(&search, window, |this, _, event, _, cx| match event {
            InputEvent::Changed => this.recompute(cx),
            InputEvent::Submit => this.play_visible(0, cx),
        })
        .detach();
        cx.observe(&library, |this, _, cx| this.recompute(cx))
            .detach();
        cx.observe(&player, |_, _, cx| cx.notify()).detach();
        let mut this = Self {
            library,
            player,
            search,
            filter: Filter::All,
            sort: None,
            visible: Rc::default(),
            scroll: UniformListScrollHandle::new(),
            selected: None,
            compact: false,
        };
        this.recompute(cx);
        this
    }

    fn recompute(&mut self, cx: &mut Context<Self>) {
        let query = self.search.read(cx).text().to_string();
        let filter = self.filter;
        let mut tracks: Vec<Rc<Track>> = self
            .library
            .read(cx)
            .tracks()
            .iter()
            .filter(|t| match filter {
                Filter::All => true,
                Filter::Only(source) => t.source == source,
            })
            .filter(|t| format::matches(&query, &[&t.title, &t.artist, &t.album]))
            .cloned()
            .collect();
        let natural = |a: &Track, b: &Track| {
            lower(&a.artist)
                .cmp(&lower(&b.artist))
                .then_with(|| lower(&a.album).cmp(&lower(&b.album)))
                .then(a.track_number.cmp(&b.track_number))
                .then_with(|| lower(&a.title).cmp(&lower(&b.title)))
        };
        match self.sort {
            None => tracks.sort_by(|a, b| natural(a, b)),
            Some((key, ascending)) => {
                tracks.sort_by(|a, b| {
                    let ordering = match key {
                        SortKey::Title => lower(&a.title).cmp(&lower(&b.title)),
                        SortKey::Album => lower(&a.album).cmp(&lower(&b.album)),
                        SortKey::Duration => a.duration_ms.cmp(&b.duration_ms),
                    }
                    .then_with(|| natural(a, b));
                    if ascending {
                        ordering
                    } else {
                        ordering.reverse()
                    }
                });
            }
        }
        self.visible = Rc::new(tracks);
        cx.notify();
    }

    fn set_filter(&mut self, filter: Filter, cx: &mut Context<Self>) {
        self.filter = filter;
        self.scroll.scroll_to_item(0, ScrollStrategy::Top);
        self.recompute(cx);
    }

    fn sort_by(&mut self, key: SortKey, cx: &mut Context<Self>) {
        self.sort = match self.sort {
            Some((current, true)) if current == key => Some((key, false)),
            Some((current, false)) if current == key => None,
            _ => Some((key, true)),
        };
        self.recompute(cx);
    }

    fn play_visible(&mut self, index: usize, cx: &mut Context<Self>) {
        let tracks = self.visible.as_ref().clone();
        if tracks.is_empty() {
            return;
        }
        self.selected = tracks.get(index).map(|t| t.key.clone());
        self.player
            .update(cx, |player, cx| player.play_list(tracks, index, cx));
    }

    fn shuffle_all(&mut self, cx: &mut Context<Self>) {
        let tracks = self.visible.as_ref().clone();
        if tracks.is_empty() {
            return;
        }
        let start = (js_sys::Math::random() * tracks.len() as f64) as usize;
        self.player.update(cx, |player, cx| {
            if !player.shuffle() {
                player.toggle_shuffle(cx);
            }
            player.play_list(tracks, start, cx);
        });
    }

    pub fn scroll_to_current(&mut self, cx: &mut Context<Self>) {
        let Some(key) = self.player.read(cx).current().map(|t| t.key.clone()) else {
            return;
        };
        if let Some(index) = self.visible.iter().position(|t| t.key == key) {
            self.scroll.scroll_to_item(index, ScrollStrategy::Center);
            cx.notify();
        }
    }

    fn header(&self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let library = self.library.read(cx);
        let all = library.tracks();
        let total_ms: u64 = self.visible.iter().map(|t| t.duration_ms).sum();
        let shown = self.visible.len();
        let summary = if library.loading() && all.is_empty() {
            "Loading your music…".to_string()
        } else if shown == all.len() {
            let mut s = format::count(shown, "track", "tracks");
            if total_ms > 0 {
                s.push_str(" · ");
                s.push_str(&format::runtime(total_ms));
            }
            s
        } else {
            format!(
                "{} of {}",
                shown,
                format::count(all.len(), "track", "tracks")
            )
        };
        let following = self.player.read(cx).following();
        let has_tracks = !self.visible.is_empty() && !following;
        let filters: Vec<(Filter, &'static str)> = std::iter::once((Filter::All, "All"))
            .chain(
                [Source::Locker, Source::Library]
                    .into_iter()
                    .filter(|s| library.available(*s))
                    .map(|s| (Filter::Only(s), s.label())),
            )
            .collect();
        let loading = library.loading();
        let compact = self.compact;

        div()
            .flex()
            .flex_col()
            .gap(px(if compact { 14. } else { 20. }))
            .px(px(if compact { 16. } else { 32. }))
            .pt(px(if compact { 18. } else { 28. }))
            .pb(px(if compact { 10. } else { 16. }))
            .child(
                div()
                    .flex()
                    .items_end()
                    .justify_between()
                    .gap(px(16.))
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .gap(px(4.))
                            .child(
                                div()
                                    .text_size(px(if compact { 24. } else { 28. }))
                                    .font_weight(FontWeight::BOLD)
                                    .text_color(theme::text())
                                    .child("Library"),
                            )
                            .child(
                                div()
                                    .text_size(px(13.))
                                    .text_color(theme::text_subtle())
                                    .child(summary),
                            ),
                    )
                    .when(compact, |d| {
                        d.child(
                            div()
                                .flex()
                                .items_center()
                                .gap(px(6.))
                                .child(
                                    icon_button("refresh-library-compact", "refresh", 40.)
                                        .when(loading, |b| b.opacity(0.4))
                                        .on_click(cx.listener(|this, _, _, cx| {
                                            this.library
                                                .update(cx, |library, cx| library.refresh(cx))
                                        })),
                                )
                                .child(
                                    icon_button("shuffle-all-compact", "shuffle", 40.)
                                        .when(!has_tracks, |b| b.opacity(0.4))
                                        .on_click(
                                            cx.listener(|this, _, _, cx| this.shuffle_all(cx)),
                                        ),
                                )
                                .child(
                                    div()
                                        .id("play-all-compact")
                                        .size(px(44.))
                                        .rounded(px(22.))
                                        .flex()
                                        .items_center()
                                        .justify_center()
                                        .bg(theme::accent())
                                        .when(!has_tracks, |b| b.opacity(0.4))
                                        .child(
                                            icon("play")
                                                .size(px(18.))
                                                .text_color(theme::accent_text()),
                                        )
                                        .on_click(
                                            cx.listener(|this, _, _, cx| this.play_visible(0, cx)),
                                        ),
                                ),
                        )
                    })
                    .when(!compact, |d| {
                        d.child(
                            div()
                                .flex()
                                .gap(px(8.))
                                .child(
                                    widgets::button("shuffle-all", "Shuffle", Tone::Secondary)
                                        .when(!has_tracks, |b| b.opacity(0.4).cursor_default())
                                        .child(
                                            icon("shuffle").size(px(14.)).text_color(theme::text()),
                                        )
                                        .on_click(
                                            cx.listener(|this, _, _, cx| this.shuffle_all(cx)),
                                        ),
                                )
                                .child(
                                    widgets::button("play-all", "Play", Tone::Primary)
                                        .when(!has_tracks, |b| b.opacity(0.4).cursor_default())
                                        .child(
                                            icon("play")
                                                .size(px(12.))
                                                .text_color(theme::accent_text()),
                                        )
                                        .on_click(
                                            cx.listener(|this, _, _, cx| this.play_visible(0, cx)),
                                        ),
                                ),
                        )
                    }),
            )
            .child(
                div()
                    .flex()
                    .when(compact, |d| d.flex_col().items_stretch().gap(px(10.)))
                    .when(!compact, |d| d.items_center().gap(px(12.)))
                    .child(
                        div()
                            .when(compact, |d| d.w_full())
                            .when(!compact, |d| d.w(px(340.)))
                            .child(widgets::field(
                                &self.search,
                                Some("search"),
                                None,
                                window,
                                cx,
                            )),
                    )
                    .child(div().flex().gap(px(6.)).children(filters.into_iter().map(
                        |(filter, name)| {
                            let active = self.filter == filter;
                            div()
                                .id(SharedString::from(format!("filter-{name}")))
                                .px(px(12.))
                                .h(px(30.))
                                .flex()
                                .items_center()
                                .rounded(px(15.))
                                .text_size(px(13.))
                                .font_weight(FontWeight::MEDIUM)
                                .cursor_pointer()
                                .when(active, |d| d.bg(theme::text()).text_color(theme::bg()))
                                .when(!active, |d| {
                                    d.bg(theme::hover())
                                        .text_color(theme::text_muted())
                                        .hover(|s| s.bg(theme::active()).text_color(theme::text()))
                                })
                                .on_click(
                                    cx.listener(move |this, _, _, cx| this.set_filter(filter, cx)),
                                )
                                .child(name)
                        },
                    )))
                    .when(!compact, |d| {
                        d.child(div().flex_1()).child(
                            icon_button("refresh-library", "refresh", 32.)
                                .when(loading, |b| b.opacity(0.4))
                                .on_click(cx.listener(|this, _, _, cx| {
                                    this.library.update(cx, |library, cx| library.refresh(cx))
                                })),
                        )
                    }),
            )
    }

    fn column_header(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let sort = self.sort;
        let column = |key: SortKey, name: &'static str, cx: &mut Context<Self>| {
            let active = sort.is_some_and(|(k, _)| k == key);
            let arrow = match sort {
                Some((k, true)) if k == key => Some("chevron-up"),
                Some((k, false)) if k == key => Some("chevron-down"),
                _ => None,
            };
            div()
                .id(name)
                .flex()
                .items_center()
                .gap(px(4.))
                .cursor_pointer()
                .text_color(if active {
                    theme::text()
                } else {
                    theme::text_subtle()
                })
                .hover(|s| s.text_color(theme::text()))
                .on_click(cx.listener(move |this, _, _, cx| this.sort_by(key, cx)))
                .child(name)
                .when_some(arrow, |d, arrow| {
                    d.child(icon(arrow).size(px(12.)).text_color(theme::text()))
                })
        };
        div()
            .flex()
            .items_center()
            .h(px(36.))
            .mx(px(20.))
            .px(px(12.))
            .gap(px(16.))
            .border_b_1()
            .border_color(theme::border())
            .text_size(px(11.5))
            .font_weight(FontWeight::SEMIBOLD)
            .child(div().w(px(28.)).text_color(theme::text_subtle()).child("#"))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .child(column(SortKey::Title, "Title", cx)),
            )
            .child(
                div()
                    .w(px(240.))
                    .flex_none()
                    .child(column(SortKey::Album, "Album", cx)),
            )
            .child(
                div()
                    .w(px(92.))
                    .flex_none()
                    .child(div().text_color(theme::text_subtle()).child("Source")),
            )
            .child(
                div()
                    .w(px(64.))
                    .flex_none()
                    .flex()
                    .justify_end()
                    .child(column(SortKey::Duration, "Time", cx)),
            )
            .child(div().w(px(28.)).flex_none())
    }

    fn body(&self, cx: &mut Context<Self>) -> gpui::AnyElement {
        let library = self.library.read(cx);
        let failures: Vec<String> = [Source::Locker, Source::Library]
            .into_iter()
            .filter_map(|s| match library.load(s) {
                Load::Failed(message) => Some(format!("{}: {message}", s.label())),
                _ => None,
            })
            .collect();
        let both_off = !library.available(Source::Locker) && !library.available(Source::Library);
        let loading = library.loading();
        let empty_library = library.tracks().is_empty();

        if self.visible.is_empty() {
            let (icon_name, title, body) = if loading && empty_library {
                (
                    "library",
                    "Loading your music",
                    "Fetching tracks from the hub.".to_string(),
                )
            } else if both_off {
                (
                    "server",
                    "No music sources on this hub",
                    "Ask the admin to enable the locker or set SELF_HOST_MUSIC_DIR.".into(),
                )
            } else if !failures.is_empty() && empty_library {
                ("refresh", "Couldn't load your music", failures.join("\n"))
            } else if empty_library {
                (
                    "cloud",
                    "Nothing here yet",
                    "Upload tracks to your locker from the Kopuz app or the hosted API and they show up here."
                        .into(),
                )
            } else {
                (
                    "search",
                    "No matches",
                    "Try fewer or different words.".into(),
                )
            };
            return div()
                .flex_1()
                .child(widgets::empty_state(icon_name, title, body))
                .into_any_element();
        }

        let visible = self.visible.clone();
        let player = self.player.read(cx);
        let current = player.current().map(|t| t.key.clone());
        let playing = player.is_playing();
        let following = player.following();
        let selected = self.selected.clone();
        let view = cx.entity();
        let compact = self.compact;

        div()
            .flex_1()
            .flex()
            .flex_col()
            .min_h_0()
            .when(!failures.is_empty(), |d| {
                d.child(
                    div()
                        .px(px(32.))
                        .pb(px(8.))
                        .child(widgets::notice(failures.join(" · "), true)),
                )
            })
            .when(!self.compact, |d| d.child(self.column_header(cx)))
            .child(
                uniform_list("tracks", visible.len(), move |range, _, cx| {
                    range
                        .map(|index| {
                            let track = visible[index].clone();
                            let is_current = current.as_ref() == Some(&track.key);
                            let is_selected = selected.as_ref() == Some(&track.key);
                            if compact {
                                return compact_row(index, &track, is_current, playing, &view)
                                    .into_any_element();
                            }
                            track_row(
                                index,
                                &track,
                                is_current,
                                playing,
                                is_selected,
                                following,
                                &view,
                                cx,
                            )
                            .into_any_element()
                        })
                        .collect()
                })
                .track_scroll(&self.scroll)
                .flex_1()
                .px(px(if compact { 8. } else { 20. }))
                .pb(px(24.)),
            )
            .into_any_element()
    }
}

/// A phone-width row: cover, title and artist, duration. Tapping plays from here.
fn compact_row(
    index: usize,
    track: &Rc<Track>,
    is_current: bool,
    playing: bool,
    view: &Entity<LibraryPage>,
) -> impl IntoElement + use<> {
    let view = view.clone();
    div()
        .id(track.key.clone())
        .w_full()
        .h(px(60.))
        .px(px(8.))
        .flex()
        .items_center()
        .gap(px(12.))
        .rounded(px(8.))
        .when(is_current, |d| d.bg(theme::accent_wash()))
        .on_click(move |_: &ClickEvent, _, cx| {
            view.update(cx, |page, cx| page.play_visible(index, cx));
        })
        .child(widgets::cover(
            &format!("{}{}", track.artist, track.album),
            &track.album_or_title(),
            44.,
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
                        .text_size(px(14.5))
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
                        .text_size(px(12.5))
                        .text_color(theme::text_subtle())
                        .child(if track.album.trim().is_empty() {
                            track.artist_or_unknown()
                        } else {
                            format!("{} · {}", track.artist_or_unknown(), track.album).into()
                        }),
                ),
        )
        .child(if is_current && playing {
            icon("volume")
                .size(px(16.))
                .text_color(theme::accent())
                .into_any_element()
        } else {
            div()
                .flex_none()
                .text_size(px(12.))
                .text_color(theme::text_faint())
                .child(if track.duration_ms > 0 {
                    format::duration(track.duration_ms)
                } else {
                    String::new()
                })
                .into_any_element()
        })
}

fn lower(s: &str) -> String {
    s.to_lowercase()
}

#[allow(clippy::too_many_arguments)]
fn track_row(
    index: usize,
    track: &Rc<Track>,
    is_current: bool,
    playing: bool,
    selected: bool,
    following: bool,
    view: &Entity<LibraryPage>,
    _: &App,
) -> impl IntoElement + use<> {
    let title_color: Hsla = if is_current {
        theme::accent()
    } else {
        theme::text()
    };
    let group = SharedString::from(format!("row-{}", track.key));
    let number: gpui::AnyElement = if is_current && playing {
        icon("volume")
            .size(px(14.))
            .text_color(theme::accent())
            .into_any_element()
    } else {
        div()
            .group_hover(group.clone(), |s| s.invisible())
            .text_color(if is_current {
                theme::accent()
            } else {
                theme::text_subtle()
            })
            .child((index + 1).to_string())
            .into_any_element()
    };
    let play_view = view.clone();
    let next_view = view.clone();
    let next_track = track.clone();
    div()
        .id(track.key.clone())
        .group(group.clone())
        .w_full()
        .flex()
        .items_center()
        .h(px(ROW))
        .px(px(12.))
        .gap(px(16.))
        .rounded(px(8.))
        .text_size(px(13.5))
        .when(selected && !is_current, |d| d.bg(theme::hover()))
        .when(is_current, |d| d.bg(theme::accent_wash()))
        .hover(|s| s.bg(theme::active()))
        .when(!following, |d| d.cursor_pointer())
        .on_click(move |_: &ClickEvent, _, cx| {
            play_view.update(cx, |page, cx| page.play_visible(index, cx));
        })
        .child(
            div()
                .relative()
                .w(px(28.))
                .flex_none()
                .flex()
                .items_center()
                .text_size(px(12.5))
                .child(number)
                .when(!(is_current && playing), |d| {
                    d.child(
                        div()
                            .absolute()
                            .left_0()
                            .invisible()
                            .group_hover(group.clone(), |s| s.visible())
                            .child(icon("play").size(px(12.)).text_color(theme::text())),
                    )
                }),
        )
        .child(
            div()
                .flex_1()
                .min_w_0()
                .flex()
                .items_center()
                .gap(px(12.))
                .child(widgets::cover(
                    &format!("{}{}", track.artist, track.album),
                    &track.album_or_title(),
                    36.,
                ))
                .child(
                    div()
                        .flex()
                        .flex_col()
                        .min_w_0()
                        .gap(px(2.))
                        .child(
                            div()
                                .flex()
                                .items_center()
                                .gap(px(6.))
                                .min_w_0()
                                .child(
                                    div()
                                        .truncate()
                                        .font_weight(FontWeight::MEDIUM)
                                        .text_color(title_color)
                                        .child(track.title.clone()),
                                )
                                .when(track.explicit, |d| {
                                    d.child(
                                        div()
                                            .flex_none()
                                            .px(px(4.))
                                            .rounded(px(3.))
                                            .bg(theme::active())
                                            .text_size(px(9.5))
                                            .font_weight(FontWeight::BOLD)
                                            .text_color(theme::text_muted())
                                            .child("E"),
                                    )
                                }),
                        )
                        .child(
                            div()
                                .truncate()
                                .text_size(px(12.5))
                                .text_color(theme::text_subtle())
                                .child(track.artist_or_unknown()),
                        ),
                ),
        )
        .child(
            div()
                .w(px(240.))
                .flex_none()
                .truncate()
                .text_color(theme::text_subtle())
                .child(track.album.clone()),
        )
        .child(
            div()
                .w(px(92.))
                .flex_none()
                .flex()
                .items_center()
                .gap(px(6.))
                .text_size(px(12.))
                .text_color(theme::text_faint())
                .child(
                    icon(track.source.icon())
                        .size(px(13.))
                        .text_color(theme::text_faint()),
                )
                .child(track.source.label()),
        )
        .child(
            div()
                .w(px(64.))
                .flex_none()
                .flex()
                .justify_end()
                .text_size(px(12.5))
                .text_color(theme::text_subtle())
                .child(if track.duration_ms > 0 {
                    format::duration(track.duration_ms)
                } else {
                    String::new()
                }),
        )
        .child(div().w(px(28.)).flex_none().when(!following, |d| {
            d.child(
                icon_button(
                    SharedString::from(format!("next-{}", track.key)),
                    "queue",
                    28.,
                )
                .invisible()
                .group_hover(group, |s| s.visible())
                .on_click(move |_, _, cx| {
                    cx.stop_propagation();
                    let track = next_track.clone();
                    next_view.update(cx, |page, cx| {
                        page.player
                            .update(cx, |player, cx| player.play_next(track, cx))
                    });
                }),
            )
        }))
}

impl Track {
    fn album_or_title(&self) -> String {
        if self.album.trim().is_empty() {
            self.title.to_string()
        } else {
            self.album.to_string()
        }
    }
}

impl Render for LibraryPage {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.compact = widgets::compact(window);
        div()
            .size_full()
            .flex()
            .flex_col()
            .child(self.header(window, cx))
            .child(self.body(cx))
    }
}
