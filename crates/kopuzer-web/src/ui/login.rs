//! Sign in or create an account on this hub.

use gpui::{Context, Entity, FocusHandle, Focusable, FontWeight, Window, div, prelude::*, px};

use crate::ui::input::{InputEvent, TextInput};
use crate::ui::session::{Credentials, Session};
use crate::ui::theme;
use crate::ui::widgets::{self, Tone, field, icon, labeled};
use crate::web::storage;

pub struct LoginView {
    session: Entity<Session>,
    email: Entity<TextInput>,
    password: Entity<TextInput>,
    display_name: Entity<TextInput>,
    register: bool,
    busy: bool,
    error: Option<String>,
    focus: FocusHandle,
}

impl LoginView {
    pub fn new(
        session: Entity<Session>,
        reason: Option<String>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let email = cx.new(|cx| TextInput::new("you@example.com", cx));
        let password = cx.new(|cx| TextInput::new("At least 10 characters", cx).masked());
        let display_name =
            cx.new(|cx| TextInput::new("How others see you in Jam rooms", cx).max_len(64));
        let remembered = storage::local_get(storage::EMAIL);
        if let Some(remembered) = &remembered {
            email.update(cx, |input, cx| input.set_text(remembered.clone(), cx));
        }
        for input in [&email, &password, &display_name] {
            cx.subscribe_in(input, window, |this, _, event, window, cx| match event {
                InputEvent::Submit => this.submit(window, cx),
                InputEvent::Changed => {
                    if this.error.is_some() {
                        this.error = None;
                        cx.notify();
                    }
                }
            })
            .detach();
        }
        let first = if remembered.is_some() {
            &password
        } else {
            &email
        };
        window.focus(&first.focus_handle(cx), cx);
        Self {
            session,
            email,
            password,
            display_name,
            register: false,
            busy: false,
            error: reason,
            focus: cx.focus_handle(),
        }
    }

    fn set_mode(&mut self, register: bool, window: &mut Window, cx: &mut Context<Self>) {
        self.register = register;
        self.error = None;
        let target = if register {
            &self.display_name
        } else {
            &self.email
        };
        window.focus(&target.focus_handle(cx), cx);
        cx.notify();
    }

    fn submit(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.busy {
            return;
        }
        let email = self.email.read(cx).text().trim().to_string();
        let password = self.password.read(cx).text().to_string();
        let display_name = self.display_name.read(cx).text().trim().to_string();
        let problem = if !email.contains('@') || email.len() < 3 {
            Some(("Enter the email you signed up with.", &self.email))
        } else if self.register && password.chars().count() < 10 {
            Some(("Passwords need at least 10 characters.", &self.password))
        } else if password.is_empty() {
            Some(("Enter your password.", &self.password))
        } else {
            None
        };
        if let Some((message, input)) = problem {
            self.error = Some(message.into());
            window.focus(&input.focus_handle(cx), cx);
            cx.notify();
            return;
        }
        storage::local_set(storage::EMAIL, &email);
        self.busy = true;
        self.error = None;
        cx.notify();
        let credentials = Credentials {
            email,
            password,
            display_name,
            device_name: device_name(),
            register: self.register,
        };
        let task = self
            .session
            .update(cx, |session, cx| session.sign_in(credentials, cx));
        cx.spawn_in(window, async move |this, cx| {
            let result = task.await;
            this.update_in(cx, |this, window, cx| {
                this.busy = false;
                if let Err(status) = result {
                    this.error = Some(status.describe());
                    window.focus(&this.password.focus_handle(cx), cx);
                }
                cx.notify();
            })
            .ok();
        })
        .detach();
    }
}

/// "Firefox on Linux" and the like, so the device list says which browser this is.
fn device_name() -> String {
    let agent = web_sys::window()
        .and_then(|w| w.navigator().user_agent().ok())
        .unwrap_or_default();
    let browser = if agent.contains("Firefox/") {
        "Firefox"
    } else if agent.contains("Edg/") {
        "Edge"
    } else if agent.contains("Chrome/") {
        "Chrome"
    } else if agent.contains("Safari/") {
        "Safari"
    } else {
        "Browser"
    };
    let os = if agent.contains("Android") {
        "Android"
    } else if agent.contains("iPhone") || agent.contains("iPad") {
        "iOS"
    } else if agent.contains("Mac OS") {
        "macOS"
    } else if agent.contains("Windows") {
        "Windows"
    } else if agent.contains("Linux") {
        "Linux"
    } else {
        ""
    };
    if os.is_empty() {
        format!("{browser} web player")
    } else {
        format!("{browser} on {os}")
    }
}

impl Focusable for LoginView {
    fn focus_handle(&self, _: &gpui::App) -> FocusHandle {
        self.focus.clone()
    }
}

impl Render for LoginView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let hub = self.session.read(cx).hub().endpoints().display();
        let masked = self.password.read(cx).is_masked();
        let reveal = widgets::icon_button("reveal", if masked { "eye" } else { "eye-off" }, 26.)
            .on_click(cx.listener(|this, _, _, cx| {
                this.password.update(cx, |input, cx| {
                    let masked = input.is_masked();
                    input.set_masked(!masked, cx)
                });
            }))
            .into_any_element();
        let register = self.register;

        div()
            .track_focus(&self.focus)
            .size_full()
            .flex()
            .items_center()
            .justify_center()
            .bg(theme::bg())
            .child(
                div()
                    .w_full()
                    .max_w(px(428.))
                    .px(px(24.))
                    .flex()
                    .flex_col()
                    .gap(px(28.))
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .gap(px(14.))
                            .child(brand_mark(40.))
                            .child(
                                div()
                                    .flex()
                                    .flex_col()
                                    .gap(px(6.))
                                    .child(
                                        div()
                                            .text_size(px(24.))
                                            .font_weight(FontWeight::BOLD)
                                            .text_color(theme::text())
                                            .child(if register {
                                                "Create your account"
                                            } else {
                                                "Sign in to Kopuzer"
                                            }),
                                    )
                                    .child(
                                        div()
                                            .text_size(px(14.))
                                            .text_color(theme::text_muted())
                                            .child(if register {
                                                "One account for sync, remote control and Jam rooms on this hub."
                                            } else {
                                                "Play your locker and self-hosted music, and listen together in Jam rooms."
                                            }),
                                    ),
                            ),
                    )
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .gap(px(16.))
                            .when(register, |this| {
                                this.child(labeled(
                                    "Display name",
                                    field(&self.display_name, None, None, window, cx),
                                ))
                            })
                            .child(labeled("Email", field(&self.email, None, None, window, cx)))
                            .child(labeled(
                                "Password",
                                field(&self.password, None, Some(reveal), window, cx),
                            ))
                            .when_some(self.error.clone(), |this, error| {
                                this.child(widgets::notice(error, true))
                            })
                            .child(
                                widgets::busy_button(
                                    "submit",
                                    if register { "Create account" } else { "Sign in" },
                                    if register { "Creating account…" } else { "Signing in…" },
                                    self.busy,
                                    Tone::Primary,
                                )
                                .w_full()
                                .h(px(40.))
                                .on_click(cx.listener(|this, _, window, cx| this.submit(window, cx))),
                            ),
                    )
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .justify_between()
                            .text_size(px(13.))
                            .child(
                                div()
                                    .flex()
                                    .gap(px(6.))
                                    .text_color(theme::text_subtle())
                                    .child(if register {
                                        "Already have an account?"
                                    } else {
                                        "New here?"
                                    })
                                    .child(
                                        div()
                                            .id("mode")
                                            .cursor_pointer()
                                            .text_color(theme::accent())
                                            .hover(|s| s.text_color(theme::accent_hover()))
                                            .child(if register { "Sign in" } else { "Create an account" })
                                            .on_click(cx.listener(move |this, _, window, cx| {
                                                this.set_mode(!register, window, cx)
                                            })),
                                    ),
                            )
                            .child(
                                div()
                                    .flex()
                                    .items_center()
                                    .gap(px(6.))
                                    .text_color(theme::text_faint())
                                    .child(icon("server").size(px(13.)).text_color(theme::text_faint()))
                                    .child(hub),
                            ),
                    ),
            )
    }
}

pub fn brand_mark(edge: f32) -> impl IntoElement {
    div()
        .flex()
        .flex_none()
        .items_center()
        .justify_center()
        .size(px(edge))
        .rounded(px(edge * 0.28))
        .bg(theme::accent())
        .text_color(theme::accent_text())
        .child(
            icon("note")
                .size(px(edge * 0.55))
                .text_color(theme::accent_text()),
        )
}
