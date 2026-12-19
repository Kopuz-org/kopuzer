//! Devices signed in to this account that are online now, and the relay for end-to-end encrypted commands.

use base64::Engine as _;
use gpui::{Context, Entity, FontWeight, SharedString, Task, Window, div, prelude::*, px};

use crate::format;
use crate::proto;
use crate::ui::input::TextInput;
use crate::ui::theme;
use crate::ui::widgets::{self, Tone, card, field, icon, icon_button, labeled};
use crate::web::audio::now_ms;
use crate::web::net::Hub;
use crate::wire::Status;

pub enum DevicesEvent {
    Unauthenticated,
    Notice(String),
}

impl gpui::EventEmitter<DevicesEvent> for DevicesPage {}

pub struct DevicesPage {
    hub: Hub,
    devices: Vec<proto::OnlineDevice>,
    loading: bool,
    error: Option<String>,
    target: Option<String>,
    ciphertext: Entity<TextInput>,
    nonce: Entity<TextInput>,
    sending: bool,
    send_error: Option<String>,
    advanced: bool,
    _load: Option<Task<()>>,
}

impl DevicesPage {
    pub fn new(hub: Hub, cx: &mut Context<Self>) -> Self {
        let ciphertext =
            cx.new(|cx| TextInput::new("Base64 ciphertext sealed for the target's key", cx));
        let nonce = cx.new(|cx| TextInput::new("Base64 nonce", cx));
        let mut this = Self {
            hub,
            devices: Vec::new(),
            loading: false,
            error: None,
            target: None,
            ciphertext,
            nonce,
            sending: false,
            send_error: None,
            advanced: false,
            _load: None,
        };
        this.refresh(cx);
        this
    }

    pub fn refresh(&mut self, cx: &mut Context<Self>) {
        self.loading = true;
        cx.notify();
        let hub = self.hub.clone();
        self._load = Some(cx.spawn(async move |this, cx| {
            let result: Result<proto::ListOnlineDevicesResponse, Status> = hub
                .unary(
                    "/kopuzer.v1.RemoteControlService/ListOnlineDevices",
                    &proto::ListOnlineDevicesRequest {},
                )
                .await;
            this.update(cx, |this, cx| {
                this.loading = false;
                match result {
                    Ok(reply) => {
                        let own = this.hub.device_id();
                        this.devices = reply
                            .devices
                            .into_iter()
                            .filter(|d| d.device_id != own)
                            .collect();
                        this.devices
                            .sort_by_key(|d| std::cmp::Reverse(d.last_heartbeat_unix_ms));
                        this.error = None;
                        if this
                            .target
                            .as_ref()
                            .is_some_and(|t| !this.devices.iter().any(|d| &d.device_id == t))
                        {
                            this.target = None;
                        }
                    }
                    Err(status) => {
                        if status.is_unauthenticated() {
                            cx.emit(DevicesEvent::Unauthenticated);
                        }
                        this.error = Some(if status.is_unavailable() {
                            "Remote control is off on this hub.".into()
                        } else {
                            status.describe()
                        });
                    }
                }
                cx.notify();
            })
            .ok();
        }));
    }

    fn send(&mut self, cx: &mut Context<Self>) {
        if self.sending {
            return;
        }
        let Some(target) = self.target.clone() else {
            self.send_error = Some("Pick a device first.".into());
            cx.notify();
            return;
        };
        let engine = base64::engine::general_purpose::STANDARD;
        let decode = |text: &str| engine.decode(text.split_whitespace().collect::<String>());
        let ciphertext = match decode(self.ciphertext.read(cx).text()) {
            Ok(bytes) if !bytes.is_empty() => bytes,
            _ => {
                self.send_error = Some("The ciphertext must be non-empty base64.".into());
                cx.notify();
                return;
            }
        };
        let nonce = match decode(self.nonce.read(cx).text()) {
            Ok(bytes) => bytes,
            Err(_) => {
                self.send_error = Some("The nonce must be base64.".into());
                cx.notify();
                return;
            }
        };
        self.sending = true;
        self.send_error = None;
        cx.notify();
        let request = proto::SendCommandRequest {
            from_device_id: self.hub.device_id(),
            target_device_id: target,
            ciphertext,
            nonce,
        };
        let hub = self.hub.clone();
        cx.spawn(async move |this, cx| {
            let result: Result<proto::SendCommandResponse, Status> = hub
                .unary("/kopuzer.v1.RemoteControlService/SendCommand", &request)
                .await;
            this.update(cx, |this, cx| {
                this.sending = false;
                match result {
                    Ok(reply) if reply.delivered => {
                        cx.emit(DevicesEvent::Notice("Command delivered".into()))
                    }
                    Ok(_) => {
                        this.send_error =
                            Some("The device went offline before the command reached it.".into())
                    }
                    Err(status) => {
                        if status.is_unauthenticated() {
                            cx.emit(DevicesEvent::Unauthenticated);
                        }
                        this.send_error = Some(status.describe());
                    }
                }
                cx.notify();
            })
            .ok();
        })
        .detach();
    }
}

fn platform_icon(platform: &str) -> &'static str {
    let p = platform.to_lowercase();
    if p.contains("android") || p.contains("ios") || p.contains("phone") {
        "devices"
    } else if p.contains("web") {
        "globe"
    } else {
        "devices"
    }
}

fn platform_label(platform: &str) -> String {
    match platform.to_lowercase().as_str() {
        "" => "Unknown platform".into(),
        "web" => "Web".into(),
        "linux" => "Linux".into(),
        "macos" | "darwin" => "macOS".into(),
        "windows" => "Windows".into(),
        "android" => "Android".into(),
        "ios" => "iOS".into(),
        other => other.to_string(),
    }
}

impl Render for DevicesPage {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let now = now_ms();
        let target = self.target.clone();
        let advanced = self.advanced;

        let list = if let Some(error) = self.error.clone() {
            widgets::notice(error, true).into_any_element()
        } else if self.devices.is_empty() {
            card()
                .child(widgets::empty_state(
                    "devices",
                    if self.loading { "Looking for devices" } else { "No other devices online" },
                    "Open Kopuz on your desktop or phone, signed in to this account, and it shows up here.",
                ))
                .into_any_element()
        } else {
            card()
                .children(self.devices.iter().enumerate().map(|(index, device)| {
                    let id = device.device_id.clone();
                    let selected = target.as_ref() == Some(&device.device_id);
                    let fresh = now - device.last_heartbeat_unix_ms < 60_000;
                    div()
                        .id(SharedString::from(format!("device-{id}")))
                        .flex()
                        .items_center()
                        .gap(px(14.))
                        .px(px(16.))
                        .h(px(64.))
                        .when(index > 0, |d| d.border_t_1().border_color(theme::border()))
                        .when(selected, |d| d.bg(theme::accent_wash()))
                        .when(advanced, |d| {
                            d.cursor_pointer().hover(|s| s.bg(theme::hover())).on_click(
                                cx.listener(move |this, _, _, cx| {
                                    this.target = Some(id.clone());
                                    cx.notify();
                                }),
                            )
                        })
                        .child(
                            div()
                                .size(px(38.))
                                .rounded(px(10.))
                                .bg(theme::hover())
                                .flex()
                                .items_center()
                                .justify_center()
                                .text_color(theme::text_muted())
                                .child(
                                    icon(platform_icon(&device.platform))
                                        .size(px(18.))
                                        .text_color(theme::text_muted()),
                                ),
                        )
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
                                        .child(if device.name.is_empty() {
                                            "Unnamed device".to_string()
                                        } else {
                                            device.name.clone()
                                        }),
                                )
                                .child(
                                    div()
                                        .text_size(px(12.))
                                        .text_color(theme::text_subtle())
                                        .child(format!(
                                            "{} · seen {}",
                                            platform_label(&device.platform),
                                            format::ago(now, device.last_heartbeat_unix_ms)
                                        )),
                                ),
                        )
                        .child(
                            div()
                                .flex()
                                .items_center()
                                .gap(px(6.))
                                .text_size(px(12.))
                                .text_color(if fresh {
                                    theme::success()
                                } else {
                                    theme::text_subtle()
                                })
                                .child(div().size(px(7.)).rounded(px(4.)).bg(if fresh {
                                    theme::success()
                                } else {
                                    theme::text_faint()
                                }))
                                .child(if fresh { "Online" } else { "Idle" }),
                        )
                        .when(device.public_key.is_empty(), |d| {
                            d.child(widgets::pill(
                                "No key",
                                theme::text_subtle(),
                                theme::hover(),
                            ))
                        })
                }))
                .into_any_element()
        };

        div()
            .id("devices-scroll")
            .size_full()
            .overflow_y_scroll()
            .child(
                div()
                    .max_w(px(880.))
                    .px(px(if widgets::compact(window) { 16. } else { 32. }))
                    .py(px(28.))
                    .flex()
                    .flex_col()
                    .gap(px(24.))
                    .child(
                        div()
                            .flex()
                            .items_end()
                            .justify_between()
                            .gap(px(24.))
                            .child(
                                div()
                                    .flex_1()
                                    .min_w_0()
                                    .max_w(px(620.))
                                    .flex()
                                    .flex_col()
                                    .gap(px(4.))
                                    .child(div().text_size(px(28.)).font_weight(FontWeight::BOLD).text_color(theme::text()).child("Devices"))
                                    .child(div().text_size(px(13.5)).text_color(theme::text_subtle()).child(
                                        "Your other Kopuz apps that are online right now. Their playback state is end-to-end encrypted, so the hub only sees that they're here.",
                                    )),
                            )
                            .child(icon_button("refresh-devices", "refresh", 32.).when(self.loading, |b| b.opacity(0.4)).on_click(cx.listener(|this, _, _, cx| this.refresh(cx)))),
                    )
                    .child(list)
                    .child(
                        div()
                            .id("advanced")
                            .flex()
                            .items_center()
                            .gap(px(6.))
                            .cursor_pointer()
                            .text_size(px(13.))
                            .text_color(theme::text_subtle())
                            .hover(|s| s.text_color(theme::text()))
                            .child(icon(if advanced { "chevron-up" } else { "chevron-down" }).size(px(14.)).text_color(theme::text_subtle()))
                            .child("Send a raw encrypted command")
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.advanced = !this.advanced;
                                cx.notify();
                            })),
                    )
                    .when(advanced, |d| {
                        let target_name = target
                            .as_ref()
                            .and_then(|t| self.devices.iter().find(|d| &d.device_id == t))
                            .map(|d| d.name.clone());
                        d.child(
                            card()
                                .p(px(20.))
                                .gap(px(16.))
                                .child(
                                    div().text_size(px(13.)).text_color(theme::text_subtle()).child(
                                        "The hub relays these bytes untouched. Seal the command for the target device's public key before pasting it here.",
                                    ),
                                )
                                .child(labeled(
                                    "Target",
                                    div()
                                        .text_size(px(14.))
                                        .text_color(if target_name.is_some() { theme::text() } else { theme::text_faint() })
                                        .child(target_name.unwrap_or_else(|| "Pick a device in the list above".into())),
                                ))
                                .child(labeled("Ciphertext", field(&self.ciphertext, None, None, window, cx)))
                                .child(labeled("Nonce (optional)", field(&self.nonce, None, None, window, cx)))
                                .when_some(self.send_error.clone(), |d, error| d.child(widgets::notice(error, true)))
                                .child(
                                    div().flex().justify_end().child(
                                        widgets::busy_button("send", "Send command", "Sending…", self.sending, Tone::Primary)
                                            .child(icon("send").size(px(13.)).text_color(theme::accent_text()))
                                            .on_click(cx.listener(|this, _, _, cx| this.send(cx))),
                                    ),
                                ),
                        )
                    }),
            )
    }
}
