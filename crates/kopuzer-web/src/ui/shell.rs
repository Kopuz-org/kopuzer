//! The root view: sign-in until there's a session, then the sidebar, the page and the player bar.

use std::time::Duration;

use gpui::{
    AnyView, App, Context, Entity, FocusHandle, Focusable, FontWeight, KeyBinding, SharedString,
    Subscription, Task, Window, actions, div, prelude::*, px,
};

use crate::format;
use crate::ui::devices_page::{DevicesEvent, DevicesPage};
use crate::ui::jam::{Jam, JamEvent};
use crate::ui::jam_page::{JamPage, JamPageEvent};
use crate::ui::library::Library;
use crate::ui::library_page::LibraryPage;
use crate::ui::login::{LoginView, brand_mark};
use crate::ui::player::{Player, PlayerEvent};
use crate::ui::player_bar::{BarEvent, PlayerBar, queue_panel};
use crate::ui::session::{Phase, Session, SessionEvent};
use crate::ui::theme;
use crate::ui::widgets::{self, icon};
use crate::web::audio::now_ms;

actions!(
    kopuzer,
    [
        TogglePlay,
        NextTrack,
        PreviousTrack,
        FocusSearch,
        FocusNext,
        FocusPrevious,
        ToggleQueue,
        SeekForward,
        SeekBack
    ]
);

pub fn bind_keys(cx: &mut App) {
    let workspace = Some("Workspace && !TextInput");
    cx.bind_keys([
        KeyBinding::new("space", TogglePlay, workspace),
        KeyBinding::new("k", TogglePlay, workspace),
        KeyBinding::new("shift-right", NextTrack, workspace),
        KeyBinding::new("shift-left", PreviousTrack, workspace),
        KeyBinding::new("right", SeekForward, workspace),
        KeyBinding::new("left", SeekBack, workspace),
        KeyBinding::new("q", ToggleQueue, workspace),
        KeyBinding::new("/", FocusSearch, workspace),
        KeyBinding::new("ctrl-k", FocusSearch, Some("Workspace")),
        KeyBinding::new("cmd-k", FocusSearch, Some("Workspace")),
        KeyBinding::new("tab", FocusNext, None),
        KeyBinding::new("shift-tab", FocusPrevious, None),
    ]);
}

pub struct Shell {
    session: Entity<Session>,
    content: Content,
    focus: FocusHandle,
    _subscription: Subscription,
}

enum Content {
    Splash,
    Login(Entity<LoginView>),
    Workspace(Entity<Workspace>),
}

impl Shell {
    pub fn new(session: Entity<Session>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let subscription =
            cx.subscribe_in(&session, window, |this, _, _: &SessionEvent, window, cx| {
                this.rebuild(window, cx)
            });
        let mut this = Self {
            session,
            content: Content::Splash,
            focus: cx.focus_handle(),
            _subscription: subscription,
        };
        this.rebuild(window, cx);
        this
    }

    fn rebuild(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let session = self.session.clone();
        self.content = match session.read(cx).phase() {
            Phase::Restoring => Content::Splash,
            Phase::SignedOut { reason } => {
                let reason = reason.clone();
                Content::Login(cx.new(|cx| LoginView::new(session, reason, window, cx)))
            }
            Phase::SignedIn(profile) => {
                if let Content::Workspace(_) = self.content {
                    return;
                }
                let profile = profile.clone();
                Content::Workspace(cx.new(|cx| Workspace::new(session, profile, window, cx)))
            }
        };
        cx.notify();
    }
}

impl Focusable for Shell {
    fn focus_handle(&self, _: &App) -> FocusHandle {
        self.focus.clone()
    }
}

impl Render for Shell {
    fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
        let content: AnyView = match &self.content {
            Content::Splash => {
                return div()
                    .size_full()
                    .bg(theme::bg())
                    .flex()
                    .items_center()
                    .justify_center()
                    .child(brand_mark(48.))
                    .on_action(|_: &FocusNext, window, cx| window.focus_next(cx))
                    .into_any_element();
            }
            Content::Login(view) => view.clone().into(),
            Content::Workspace(view) => view.clone().into(),
        };
        div()
            .size_full()
            .bg(theme::bg())
            .text_color(theme::text())
            .font_family(crate::ui::assets::FONT)
            .on_action(|_: &FocusNext, window, cx| window.focus_next(cx))
            .on_action(|_: &FocusPrevious, window, cx| window.focus_prev(cx))
            .child(content)
            .into_any_element()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Page {
    Library,
    Jam,
    Devices,
}

pub struct Workspace {
    session: Entity<Session>,
    profile: crate::proto::UserProfile,
    player: Entity<Player>,
    jam: Entity<Jam>,
    library_page: Entity<LibraryPage>,
    jam_page: Entity<JamPage>,
    devices_page: Entity<DevicesPage>,
    bar: Entity<PlayerBar>,
    page: Page,
    queue_open: bool,
    toast: Option<(SharedString, i64)>,
    focus: FocusHandle,
    _tasks: Vec<Task<()>>,
}

impl Workspace {
    fn new(
        session: Entity<Session>,
        profile: crate::proto::UserProfile,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let hub = session.read(cx).hub().clone();
        let library = cx.new(|cx| Library::new(hub.clone(), cx));
        let player = cx.new(|cx| Player::new(hub.clone(), cx));
        let user_id = profile.user_id.clone();
        let jam = cx.new(|cx| Jam::new(hub.clone(), library.clone(), player.clone(), user_id, cx));
        let library_page =
            cx.new(|cx| LibraryPage::new(library.clone(), player.clone(), window, cx));
        let jam_page = cx.new(|cx| JamPage::new(jam.clone(), library.clone(), window, cx));
        let devices_page = cx.new(|cx| DevicesPage::new(hub, cx));
        let bar = cx.new(|cx| PlayerBar::new(player.clone(), jam.clone(), cx));

        cx.observe(&library, |this, library, cx| {
            if library.read(cx).unauthenticated {
                this.expire(cx);
            }
        })
        .detach();
        cx.subscribe(&player, |this, _, event, cx| match event {
            PlayerEvent::Unauthenticated => this.expire(cx),
        })
        .detach();
        cx.subscribe(&jam, |this, _, event, cx| match event {
            JamEvent::Unauthenticated => this.expire(cx),
            JamEvent::Notice(text) => this.toast(text.clone(), cx),
        })
        .detach();
        cx.subscribe(&jam_page, |this, _, event, cx| match event {
            JamPageEvent::Copied => this.toast("Invite code copied".into(), cx),
        })
        .detach();
        cx.subscribe(&devices_page, |this, _, event, cx| match event {
            DevicesEvent::Unauthenticated => this.expire(cx),
            DevicesEvent::Notice(text) => this.toast(text.clone(), cx),
        })
        .detach();
        cx.subscribe(&bar, |this, _, event, cx| match event {
            BarEvent::ToggleQueue => this.toggle_queue(cx),
            BarEvent::ShowCurrent => this.show_current(cx),
        })
        .detach();
        cx.observe(&player, |_, _, cx| cx.notify()).detach();
        cx.observe(&jam, |_, _, cx| cx.notify()).detach();

        // The Jam room's playhead moves without frames from the hub; repaint it while playing.
        let ticker = cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor()
                    .timer(Duration::from_millis(500))
                    .await;
                let alive = this
                    .update(cx, |this, cx| {
                        let jam = this.jam.read(cx);
                        if jam.playback().is_some_and(|p| p.playing) {
                            this.jam_page.update(cx, |_, cx| cx.notify());
                            this.bar.update(cx, |_, cx| cx.notify());
                        }
                        if this
                            .toast
                            .as_ref()
                            .is_some_and(|(_, at)| now_ms() - at > 2600)
                        {
                            this.toast = None;
                            cx.notify();
                        }
                    })
                    .is_ok();
                if !alive {
                    break;
                }
            }
        });

        let focus = cx.focus_handle();
        window.focus(&focus, cx);
        Self {
            session,
            profile,
            player,
            jam,
            library_page,
            jam_page,
            devices_page,
            bar,
            page: Page::Library,
            queue_open: false,
            toast: None,
            focus,
            _tasks: vec![ticker],
        }
    }

    fn expire(&mut self, cx: &mut Context<Self>) {
        self.session.update(cx, |session, cx| session.expire(cx));
    }

    fn toast(&mut self, text: String, cx: &mut Context<Self>) {
        self.toast = Some((text.into(), now_ms()));
        cx.notify();
    }

    fn toggle_queue(&mut self, cx: &mut Context<Self>) {
        self.queue_open = !self.queue_open;
        let open = self.queue_open;
        self.bar.update(cx, |bar, cx| {
            bar.queue_open = open;
            cx.notify();
        });
        cx.notify();
    }

    fn show_current(&mut self, cx: &mut Context<Self>) {
        let jam = self.jam.read(cx);
        if jam.listening && jam.room.is_some() {
            self.page = Page::Jam;
        } else {
            self.page = Page::Library;
            self.library_page
                .update(cx, |page, cx| page.scroll_to_current(cx));
        }
        cx.notify();
    }

    fn in_jam(&self, cx: &App) -> bool {
        let jam = self.jam.read(cx);
        jam.listening && jam.room.is_some()
    }

    fn toggle_play(&mut self, _: &TogglePlay, _: &mut Window, cx: &mut Context<Self>) {
        if self.in_jam(cx) {
            self.jam.update(cx, |jam, cx| {
                if jam.can_control() {
                    jam.toggle(cx)
                }
            });
        } else {
            self.player.update(cx, |p, cx| p.toggle(cx));
        }
    }

    fn next_track(&mut self, _: &NextTrack, _: &mut Window, cx: &mut Context<Self>) {
        if self.in_jam(cx) {
            self.jam.update(cx, |jam, cx| jam.skip(1, cx));
        } else {
            self.player.update(cx, |p, cx| p.next(cx));
        }
    }

    fn previous_track(&mut self, _: &PreviousTrack, _: &mut Window, cx: &mut Context<Self>) {
        if self.in_jam(cx) {
            self.jam.update(cx, |jam, cx| jam.skip(-1, cx));
        } else {
            self.player.update(cx, |p, cx| p.previous(cx));
        }
    }

    fn seek_by(&mut self, delta: i64, cx: &mut Context<Self>) {
        if self.in_jam(cx) {
            return;
        }
        self.player.update(cx, |p, cx| {
            let target = (p.position_ms() as i64 + delta).max(0) as u64;
            p.seek(target, cx)
        });
    }

    fn focus_search(&mut self, _: &FocusSearch, window: &mut Window, cx: &mut Context<Self>) {
        self.page = Page::Library;
        let search = self.library_page.read(cx).search.clone();
        window.focus(&search.focus_handle(cx), cx);
        cx.notify();
    }

    fn nav_item(
        &self,
        page: Page,
        icon_name: &'static str,
        label: &'static str,
        badge: Option<String>,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let active = self.page == page;
        div()
            .id(label)
            .flex()
            .items_center()
            .gap(px(12.))
            .h(px(38.))
            .px(px(12.))
            .rounded(px(8.))
            .cursor_pointer()
            .text_size(px(14.))
            .font_weight(FontWeight::MEDIUM)
            .when(active, |d| d.bg(theme::active()).text_color(theme::text()))
            .when(!active, |d| {
                d.text_color(theme::text_muted())
                    .hover(|s| s.bg(theme::hover()).text_color(theme::text()))
            })
            .on_click(cx.listener(move |this, _, _, cx| {
                this.page = page;
                cx.notify();
            }))
            .child(icon(icon_name).size(px(17.)).text_color(if active {
                theme::accent()
            } else {
                theme::text_subtle()
            }))
            .child(div().flex_1().child(label))
            .when_some(badge, |d, badge| {
                d.child(widgets::pill(badge, theme::accent(), theme::accent_wash()))
            })
    }

    fn sidebar(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let name = if self.profile.display_name.trim().is_empty() {
            self.profile
                .email
                .split('@')
                .next()
                .unwrap_or("You")
                .to_string()
        } else {
            self.profile.display_name.clone()
        };
        let jam_badge = self
            .jam
            .read(cx)
            .room
            .as_ref()
            .map(|room| room.members.len().to_string());
        let hub = self.session.read(cx).hub().endpoints().display();

        div()
            .w(px(232.))
            .flex_none()
            .h_full()
            .flex()
            .flex_col()
            .bg(theme::sidebar())
            .border_r_1()
            .border_color(theme::border())
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(10.))
                    .px(px(20.))
                    .h(px(64.))
                    .child(brand_mark(28.))
                    .child(
                        div()
                            .text_size(px(16.))
                            .font_weight(FontWeight::BOLD)
                            .text_color(theme::text())
                            .child("Kopuzer"),
                    ),
            )
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap(px(2.))
                    .px(px(10.))
                    .child(self.nav_item(Page::Library, "library", "Library", None, cx))
                    .child(self.nav_item(Page::Jam, "jam", "Jam", jam_badge, cx))
                    .child(self.nav_item(Page::Devices, "devices", "Devices", None, cx)),
            )
            .child(div().flex_1())
            .child(
                div()
                    .px(px(20.))
                    .pb(px(10.))
                    .flex()
                    .flex_col()
                    .gap(px(4.))
                    .text_size(px(11.5))
                    .text_color(theme::text_faint())
                    .child(shortcut("Space", "Play or pause"))
                    .child(shortcut("/", "Search"))
                    .child(shortcut("Q", "Queue")),
            )
            .child(
                div()
                    .m(px(10.))
                    .p(px(10.))
                    .flex()
                    .items_center()
                    .gap(px(10.))
                    .rounded(px(10.))
                    .bg(theme::raised())
                    .child(
                        div()
                            .size(px(32.))
                            .flex_none()
                            .rounded(px(16.))
                            .bg(theme::cover_stops(format::hue(&self.profile.user_id)).1)
                            .flex()
                            .items_center()
                            .justify_center()
                            .text_size(px(12.))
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
                                    .font_weight(FontWeight::MEDIUM)
                                    .text_color(theme::text())
                                    .child(name),
                            )
                            .child(
                                div()
                                    .truncate()
                                    .text_size(px(11.5))
                                    .text_color(theme::text_subtle())
                                    .child(hub),
                            ),
                    )
                    .child(
                        widgets::icon_button("sign-out", "logout", 28.).on_click(cx.listener(
                            |this, _, _, cx| this.session.update(cx, |s, cx| s.sign_out(cx)),
                        )),
                    ),
            )
    }
}

impl Workspace {
    /// The narrow-screen replacement for the sidebar.
    fn tab_bar(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let jam_badge = self.jam.read(cx).room.is_some();
        let tab =
            |page: Page, icon_name: &'static str, label: &'static str, cx: &mut Context<Self>| {
                let active = self.page == page;
                let color = if active {
                    theme::accent()
                } else {
                    theme::text_subtle()
                };
                div()
                    .id(SharedString::from(format!("tab-{label}")))
                    .flex_1()
                    .flex()
                    .flex_col()
                    .items_center()
                    .justify_center()
                    .gap(px(3.))
                    .h_full()
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.page = page;
                        this.queue_open = false;
                        this.bar.update(cx, |bar, cx| {
                            bar.queue_open = false;
                            cx.notify();
                        });
                        cx.notify();
                    }))
                    .child(
                        div()
                            .relative()
                            .child(icon(icon_name).size(px(22.)).text_color(color))
                            .when(page == Page::Jam && jam_badge, |d| {
                                d.child(
                                    div()
                                        .absolute()
                                        .top(px(-2.))
                                        .right(px(-4.))
                                        .size(px(8.))
                                        .rounded(px(4.))
                                        .bg(theme::accent()),
                                )
                            }),
                    )
                    .child(
                        div()
                            .text_size(px(11.))
                            .font_weight(FontWeight::MEDIUM)
                            .text_color(color)
                            .child(label),
                    )
            };
        div()
            .flex_none()
            .h(px(60.))
            .flex()
            .bg(theme::sidebar())
            .border_t_1()
            .border_color(theme::border())
            .child(tab(Page::Library, "library", "Library", cx))
            .child(tab(Page::Jam, "jam", "Jam", cx))
            .child(tab(Page::Devices, "devices", "Devices", cx))
            .child(
                div()
                    .id("tab-sign-out")
                    .flex_1()
                    .flex()
                    .flex_col()
                    .items_center()
                    .justify_center()
                    .gap(px(3.))
                    .h_full()
                    .on_click(
                        cx.listener(|this, _, _, cx| {
                            this.session.update(cx, |s, cx| s.sign_out(cx))
                        }),
                    )
                    .child(
                        icon("logout")
                            .size(px(22.))
                            .text_color(theme::text_subtle()),
                    )
                    .child(
                        div()
                            .text_size(px(11.))
                            .font_weight(FontWeight::MEDIUM)
                            .text_color(theme::text_subtle())
                            .child("Sign out"),
                    ),
            )
    }
}

fn shortcut(key: &'static str, label: &'static str) -> impl IntoElement {
    div()
        .flex()
        .items_center()
        .justify_between()
        .child(label)
        .child(
            div()
                .px(px(5.))
                .rounded(px(4.))
                .border_1()
                .border_color(theme::border())
                .text_color(theme::text_subtle())
                .child(key),
        )
}

impl Focusable for Workspace {
    fn focus_handle(&self, _: &App) -> FocusHandle {
        self.focus.clone()
    }
}

impl Render for Workspace {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let compact = widgets::compact(window);
        let expanded = compact && self.bar.read(cx).expanded;
        let page: AnyView = match self.page {
            Page::Library => self.library_page.clone().into(),
            Page::Jam => self.jam_page.clone().into(),
            Page::Devices => self.devices_page.clone().into(),
        };
        let this = cx.entity();
        let queue = self.queue_open.then(|| {
            queue_panel(
                &self.player,
                &self.jam,
                compact,
                move |_, cx| this.update(cx, |this, cx| this.toggle_queue(cx)),
                cx,
            )
        });
        let toast = self.toast.as_ref().map(|(text, _)| text.clone());

        div()
            .key_context("Workspace")
            .track_focus(&self.focus)
            .on_action(cx.listener(Self::toggle_play))
            .on_action(cx.listener(Self::next_track))
            .on_action(cx.listener(Self::previous_track))
            .on_action(cx.listener(Self::focus_search))
            .on_action(cx.listener(|this, _: &ToggleQueue, _, cx| this.toggle_queue(cx)))
            .on_action(cx.listener(|this, _: &SeekForward, _, cx| this.seek_by(10_000, cx)))
            .on_action(cx.listener(|this, _: &SeekBack, _, cx| this.seek_by(-10_000, cx)))
            .relative()
            .size_full()
            .flex()
            .flex_col()
            .bg(theme::bg())
            .map(|d| {
                if compact {
                    d.child(
                        div()
                            .flex_1()
                            .min_h_0()
                            .relative()
                            .child(div().size_full().child(page))
                            .when_some(queue, |d, queue| {
                                d.child(div().absolute().inset_0().flex().child(queue))
                            }),
                    )
                    .when(!expanded, |d| {
                        d.child(self.bar.clone()).child(self.tab_bar(cx))
                    })
                    .when(expanded, |d| {
                        d.child(div().absolute().inset_0().child(self.bar.clone()))
                    })
                } else {
                    d.child(
                        div()
                            .flex_1()
                            .min_h_0()
                            .flex()
                            .child(self.sidebar(cx))
                            .child(div().flex_1().min_w_0().h_full().child(page))
                            .children(queue),
                    )
                    .child(self.bar.clone())
                }
            })
            .when_some(toast, |d, toast| {
                d.child(
                    div()
                        .absolute()
                        .bottom(px(100.))
                        .left_0()
                        .right_0()
                        .flex()
                        .justify_center()
                        .child(
                            div()
                                .flex()
                                .items_center()
                                .gap(px(8.))
                                .px(px(14.))
                                .py(px(9.))
                                .rounded(px(10.))
                                .bg(theme::overlay())
                                .border_1()
                                .border_color(theme::border_strong())
                                .text_size(px(13.))
                                .text_color(theme::text())
                                .child(icon("check").size(px(14.)).text_color(theme::success()))
                                .child(toast),
                        ),
                )
            })
    }
}
