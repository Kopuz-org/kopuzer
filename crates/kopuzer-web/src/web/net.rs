//! gRPC-web and JSON calls over the browser's `fetch`, with one shared token refresh.

use std::cell::RefCell;
use std::rc::Rc;

use futures::FutureExt as _;
use futures::future::{LocalBoxFuture, Shared};
use js_sys::{Reflect, Uint8Array};
use prost::Message;
use wasm_bindgen::{JsCast as _, JsValue};
use wasm_bindgen_futures::JsFuture;
use web_sys::{
    AbortController, Headers, ReadableStreamDefaultReader, RequestCache, RequestInit, Response,
};

use crate::proto;
use crate::web::storage;
use crate::wire::{Frame, FrameParser, Status, code, status_for_http};

/// Where the hub's gRPC-web and HTTP listeners live, as seen from this page.
#[derive(Clone, Debug)]
pub struct Endpoints {
    pub grpc: String,
    pub http: String,
}

impl Endpoints {
    /// `?grpc=` overrides; the dev compose layout serves HTTP on 8080 and gRPC on 50051.
    pub fn from_location() -> Self {
        let location = web_sys::window().map(|w| w.location());
        let origin = location
            .as_ref()
            .and_then(|l| l.origin().ok())
            .unwrap_or_default();
        let search = location
            .as_ref()
            .and_then(|l| l.search().ok())
            .unwrap_or_default();
        let override_grpc = web_sys::UrlSearchParams::new_with_str(&search)
            .ok()
            .and_then(|params| params.get("grpc"))
            .map(|value| value.trim_end_matches('/').to_string())
            .filter(|value| !value.is_empty());
        let grpc = override_grpc.unwrap_or_else(|| {
            let port = location
                .as_ref()
                .and_then(|l| l.port().ok())
                .unwrap_or_default();
            if port == "8080" {
                let protocol = location
                    .as_ref()
                    .and_then(|l| l.protocol().ok())
                    .unwrap_or_default();
                let host = location
                    .as_ref()
                    .and_then(|l| l.hostname().ok())
                    .unwrap_or_default();
                format!("{protocol}//{host}:50051")
            } else {
                origin.clone()
            }
        });
        Self { grpc, http: origin }
    }

    pub fn display(&self) -> String {
        self.http
            .trim_start_matches("https://")
            .trim_start_matches("http://")
            .to_string()
    }
}

#[derive(Clone, Default)]
pub struct Tokens {
    pub access: String,
    pub refresh: String,
}

type RefreshFuture = Shared<LocalBoxFuture<'static, bool>>;

struct Inner {
    endpoints: Endpoints,
    tokens: RefCell<Tokens>,
    device_id: RefCell<String>,
    refreshing: RefCell<Option<RefreshFuture>>,
}

/// A cheap handle to the hub, cloned into every async task.
#[derive(Clone)]
pub struct Hub(Rc<Inner>);

impl Hub {
    pub fn new(endpoints: Endpoints) -> Self {
        let tokens = Tokens {
            access: storage::session_get(storage::ACCESS).unwrap_or_default(),
            refresh: storage::session_get(storage::REFRESH).unwrap_or_default(),
        };
        Self(Rc::new(Inner {
            endpoints,
            tokens: RefCell::new(tokens),
            device_id: RefCell::new(storage::local_get(storage::DEVICE).unwrap_or_default()),
            refreshing: RefCell::new(None),
        }))
    }

    pub fn endpoints(&self) -> &Endpoints {
        &self.0.endpoints
    }

    pub fn device_id(&self) -> String {
        self.0.device_id.borrow().clone()
    }

    pub fn has_session(&self) -> bool {
        let tokens = self.0.tokens.borrow();
        !tokens.access.is_empty() || !tokens.refresh.is_empty()
    }

    pub fn access_token(&self) -> String {
        self.0.tokens.borrow().access.clone()
    }

    pub fn refresh_token(&self) -> String {
        self.0.tokens.borrow().refresh.clone()
    }

    pub fn adopt(&self, auth: &proto::AuthResponse) {
        let tokens = Tokens {
            access: auth.access_token.clone(),
            refresh: if auth.refresh_token.is_empty() {
                self.refresh_token()
            } else {
                auth.refresh_token.clone()
            },
        };
        storage::session_set(storage::ACCESS, &tokens.access);
        storage::session_set(storage::REFRESH, &tokens.refresh);
        *self.0.tokens.borrow_mut() = tokens;
        if let Some(device) = &auth.device
            && !device.device_id.is_empty()
        {
            storage::local_set(storage::DEVICE, &device.device_id);
            *self.0.device_id.borrow_mut() = device.device_id.clone();
        }
    }

    pub fn forget(&self) {
        storage::session_remove(storage::ACCESS);
        storage::session_remove(storage::REFRESH);
        *self.0.tokens.borrow_mut() = Tokens::default();
    }

    /// One unary call, without the refresh-and-retry dance.
    pub async fn unary_anonymous<Req: Message, Res: Message + Default>(
        &self,
        method: &str,
        request: &Req,
    ) -> Result<Res, Status> {
        let mut reply = None;
        call(
            &self.0.endpoints.grpc,
            method,
            None,
            &request.encode_to_vec(),
            None,
            |bytes| {
                reply.get_or_insert(bytes);
            },
        )
        .await?;
        decode(reply.unwrap_or_default())
    }

    pub async fn unary<Req: Message, Res: Message + Default>(
        &self,
        method: &str,
        request: &Req,
    ) -> Result<Res, Status> {
        let body = request.encode_to_vec();
        let attempt = async |token: String| {
            let mut reply = None;
            call(
                &self.0.endpoints.grpc,
                method,
                Some(&token),
                &body,
                None,
                |bytes| {
                    reply.get_or_insert(bytes);
                },
            )
            .await
            .map(|()| reply.unwrap_or_default())
        };
        let bytes = match attempt(self.access_token()).await {
            Err(status) if status.is_unauthenticated() && self.refresh().await => {
                attempt(self.access_token()).await?
            }
            other => other?,
        };
        decode(bytes)
    }

    /// A server stream; `on_message` sees each message as it lands. Dropping the future aborts it.
    pub async fn server_stream<Req: Message, Res: Message + Default>(
        &self,
        method: &str,
        request: &Req,
        mut on_message: impl FnMut(Res),
    ) -> Result<(), Status> {
        let body = request.encode_to_vec();
        let controller = AbortOnDrop::new();
        let mut first = true;
        loop {
            let token = self.access_token();
            let mut decode_error = None;
            let result = call(
                &self.0.endpoints.grpc,
                method,
                Some(&token),
                &body,
                controller.signal().as_ref(),
                |bytes| match Res::decode(bytes.as_slice()) {
                    Ok(message) => on_message(message),
                    Err(error) => decode_error = Some(error),
                },
            )
            .await;
            if let Some(error) = decode_error {
                return Err(Status::new(
                    code::INTERNAL,
                    format!("malformed reply: {error}"),
                ));
            }
            match result {
                Err(status) if first && status.is_unauthenticated() && self.refresh().await => {
                    first = false;
                }
                other => return other,
            }
        }
    }

    /// Trades the refresh token for a new pair; concurrent callers share one attempt.
    pub async fn refresh(&self) -> bool {
        let pending = self.0.refreshing.borrow().clone();
        let future = match pending {
            Some(future) => future,
            None => {
                let hub = self.clone();
                let future = async move {
                    let refresh_token = hub.refresh_token();
                    let ok = if refresh_token.is_empty() {
                        false
                    } else {
                        let request = proto::RefreshTokenRequest { refresh_token };
                        match hub
                            .unary_anonymous::<_, proto::AuthResponse>(
                                "/kopuzer.v1.AuthService/RefreshToken",
                                &request,
                            )
                            .await
                        {
                            Ok(auth) if !auth.access_token.is_empty() => {
                                hub.adopt(&auth);
                                true
                            }
                            _ => false,
                        }
                    };
                    hub.0.refreshing.borrow_mut().take();
                    ok
                }
                .boxed_local()
                .shared();
                *self.0.refreshing.borrow_mut() = Some(future.clone());
                future
            }
        };
        future.await
    }

    /// POSTs to the hub's HTTP API with the bearer token and returns the parsed JSON.
    pub async fn post_json(&self, path: &str) -> Result<JsValue, Status> {
        let url = format!("{}{}", self.0.endpoints.http, path);
        let attempt = async |token: String| -> Result<JsValue, Status> {
            let headers = Headers::new().map_err(js_status)?;
            headers
                .set("Authorization", &format!("Bearer {token}"))
                .map_err(js_status)?;
            let init = RequestInit::new();
            init.set_method("POST");
            init.set_headers(&headers);
            init.set_cache(RequestCache::NoStore);
            let response = fetch(&url, &init).await?;
            let status = response.status();
            let json = match response.json() {
                Ok(promise) => JsFuture::from(promise).await.unwrap_or(JsValue::NULL),
                Err(_) => JsValue::NULL,
            };
            if response.ok() {
                return Ok(json);
            }
            let message = Reflect::get(&json, &"error".into())
                .ok()
                .and_then(|error| Reflect::get(&error, &"message".into()).ok())
                .and_then(|message| message.as_string())
                .unwrap_or_default();
            Err(Status::new(status_for_http(status), message))
        };
        match attempt(self.access_token()).await {
            Err(status) if status.is_unauthenticated() && self.refresh().await => {
                attempt(self.access_token()).await
            }
            other => other,
        }
    }
}

fn decode<Res: Message + Default>(bytes: Vec<u8>) -> Result<Res, Status> {
    Res::decode(bytes.as_slice())
        .map_err(|error| Status::new(code::INTERNAL, format!("malformed reply: {error}")))
}

fn js_status(error: JsValue) -> Status {
    Status::new(code::INTERNAL, format!("{error:?}"))
}

async fn fetch(url: &str, init: &RequestInit) -> Result<Response, Status> {
    let window = web_sys::window().ok_or_else(|| Status::new(code::INTERNAL, "no window"))?;
    let reply = JsFuture::from(window.fetch_with_str_and_init(url, init))
        .await
        .map_err(|error| {
            let aborted = Reflect::get(&error, &"name".into())
                .ok()
                .and_then(|name| name.as_string())
                .is_some_and(|name| name == "AbortError");
            if aborted {
                Status::new(code::CANCELLED, "cancelled")
            } else {
                Status::new(
                    code::UNAVAILABLE,
                    "Can't reach the hub. Check your connection.",
                )
            }
        })?;
    reply.dyn_into::<Response>().map_err(js_status)
}

async fn call(
    endpoint: &str,
    method: &str,
    token: Option<&str>,
    message: &[u8],
    signal: Option<&web_sys::AbortSignal>,
    mut on_message: impl FnMut(Vec<u8>),
) -> Result<(), Status> {
    let headers = Headers::new().map_err(js_status)?;
    for (name, value) in [
        ("Content-Type", "application/grpc-web+proto"),
        ("X-Grpc-Web", "1"),
        ("X-User-Agent", "kopuzer-web"),
    ] {
        headers.set(name, value).map_err(js_status)?;
    }
    if let Some(token) = token.filter(|token| !token.is_empty()) {
        headers
            .set("Authorization", &format!("Bearer {token}"))
            .map_err(js_status)?;
    }
    let init = RequestInit::new();
    init.set_method("POST");
    init.set_headers(&headers);
    init.set_cache(RequestCache::NoStore);
    init.set_body(&Uint8Array::from(
        crate::wire::encode_frame(message).as_slice(),
    ));
    if let Some(signal) = signal {
        init.set_signal(Some(signal));
    }
    let response = fetch(&format!("{endpoint}{method}"), &init).await?;

    let header_status = response
        .headers()
        .get("grpc-status")
        .ok()
        .flatten()
        .and_then(|value| value.trim().parse::<u32>().ok());
    let header_message = response
        .headers()
        .get("grpc-message")
        .ok()
        .flatten()
        .map(|value| crate::wire::percent_decode(&value))
        .unwrap_or_default();
    match header_status {
        Some(code::OK) => {}
        Some(status) => return Err(Status::new(status, header_message)),
        None if !response.ok() => {
            return Err(Status::new(
                status_for_http(response.status()),
                header_message,
            ));
        }
        None => {}
    }

    let body = response
        .body()
        .ok_or_else(|| Status::new(code::UNAVAILABLE, "empty response"))?;
    let reader: ReadableStreamDefaultReader = body.get_reader().unchecked_into();
    let mut parser = FrameParser::default();
    let mut trailer = None;
    loop {
        let chunk = JsFuture::from(reader.read())
            .await
            .map_err(|_| Status::new(code::UNAVAILABLE, "The connection to the hub dropped."))?;
        let done = Reflect::get(&chunk, &"done".into())
            .ok()
            .and_then(|value| value.as_bool())
            .unwrap_or(true);
        if done {
            break;
        }
        let Ok(value) = Reflect::get(&chunk, &"value".into()) else {
            continue;
        };
        let bytes = Uint8Array::new(&value).to_vec();
        for frame in parser.push(&bytes)? {
            match frame {
                Frame::Message(payload) => on_message(payload),
                Frame::Trailers(status) => trailer = status,
            }
        }
    }
    parser.finish()?;
    match trailer {
        Some(status) if status.code != code::OK => Err(status),
        _ => Ok(()),
    }
}

/// Cancels the in-flight fetch when the task holding it is dropped.
struct AbortOnDrop(Option<AbortController>);

impl AbortOnDrop {
    fn new() -> Self {
        Self(AbortController::new().ok())
    }

    fn signal(&self) -> Option<web_sys::AbortSignal> {
        self.0.as_ref().map(|controller| controller.signal())
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(controller) = &self.0 {
            controller.abort();
        }
    }
}
