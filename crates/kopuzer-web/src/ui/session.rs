//! Who is signed in. Every other model is built after this reaches `SignedIn` and dropped on sign-out.

use gpui::{Context, EventEmitter, Task};

use crate::proto;
use crate::web::net::Hub;
use crate::wire::Status;

pub enum Phase {
    Restoring,
    SignedOut { reason: Option<String> },
    SignedIn(proto::UserProfile),
}

pub enum SessionEvent {
    Changed,
}

pub struct Session {
    hub: Hub,
    phase: Phase,
    _restore: Option<Task<()>>,
}

impl EventEmitter<SessionEvent> for Session {}

pub struct Credentials {
    pub email: String,
    pub password: String,
    pub display_name: String,
    pub device_name: String,
    pub register: bool,
}

impl Session {
    pub fn new(hub: Hub, cx: &mut Context<Self>) -> Self {
        let mut this = Self {
            hub,
            phase: Phase::Restoring,
            _restore: None,
        };
        this._restore = Some(this.restore(cx));
        this
    }

    pub fn hub(&self) -> &Hub {
        &self.hub
    }

    pub fn phase(&self) -> &Phase {
        &self.phase
    }

    fn set_phase(&mut self, phase: Phase, cx: &mut Context<Self>) {
        self.phase = phase;
        cx.emit(SessionEvent::Changed);
        cx.notify();
    }

    fn restore(&mut self, cx: &mut Context<Self>) -> Task<()> {
        let hub = self.hub.clone();
        cx.spawn(async move |this, cx| {
            if !hub.has_session() {
                this.update(cx, |this, cx| {
                    this.set_phase(Phase::SignedOut { reason: None }, cx)
                })
                .ok();
                return;
            }
            let result = hub
                .unary::<_, proto::UserProfile>(
                    "/kopuzer.v1.AuthService/GetProfile",
                    &proto::GetProfileRequest {},
                )
                .await;
            this.update(cx, |this, cx| match result {
                Ok(profile) => this.set_phase(Phase::SignedIn(profile), cx),
                Err(status) => {
                    hub.forget();
                    let reason = (!status.is_unauthenticated()).then(|| status.describe());
                    this.set_phase(Phase::SignedOut { reason }, cx);
                }
            })
            .ok();
        })
    }

    pub fn sign_in(
        &mut self,
        credentials: Credentials,
        cx: &mut Context<Self>,
    ) -> Task<Result<(), Status>> {
        let hub = self.hub.clone();
        cx.spawn(async move |this, cx| {
            let auth: proto::AuthResponse = if credentials.register {
                let request = proto::RegisterWithPasswordRequest {
                    email: credentials.email,
                    password: credentials.password,
                    display_name: credentials.display_name,
                    device_name: credentials.device_name,
                    device_platform: "web".into(),
                    device_public_key: Vec::new(),
                };
                hub.unary_anonymous("/kopuzer.v1.AuthService/RegisterWithPassword", &request)
                    .await?
            } else {
                let request = proto::LoginWithPasswordRequest {
                    email: credentials.email,
                    password: credentials.password,
                    device_id: hub.device_id(),
                    device_name: credentials.device_name,
                    device_platform: "web".into(),
                    device_public_key: Vec::new(),
                };
                hub.unary_anonymous("/kopuzer.v1.AuthService/LoginWithPassword", &request)
                    .await?
            };
            hub.adopt(&auth);
            let profile = auth.user.unwrap_or_default();
            this.update(cx, |this, cx| this.set_phase(Phase::SignedIn(profile), cx))
                .ok();
            Ok(())
        })
    }

    pub fn sign_out(&mut self, cx: &mut Context<Self>) {
        let hub = self.hub.clone();
        let refresh_token = hub.refresh_token();
        hub.forget();
        self.set_phase(Phase::SignedOut { reason: None }, cx);
        if !refresh_token.is_empty() {
            cx.spawn(async move |_, _| {
                let _ = hub
                    .unary_anonymous::<_, proto::Empty>(
                        "/kopuzer.v1.AuthService/Logout",
                        &proto::LogoutRequest { refresh_token },
                    )
                    .await;
            })
            .detach();
        }
    }

    /// A call came back unauthenticated even after a refresh.
    pub fn expire(&mut self, cx: &mut Context<Self>) {
        if matches!(self.phase, Phase::SignedIn(_)) {
            self.hub.forget();
            self.set_phase(
                Phase::SignedOut {
                    reason: Some("Your session expired. Sign in again.".into()),
                },
                cx,
            );
        }
    }
}
