//! The page's one `<audio>` element plus the Media Session, so hardware keys and the OS overlay work.

use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use js_sys::{Array, Uint8Array};
use js_sys::{Function, Object, Reflect};
use wasm_bindgen::JsCast as _;
use wasm_bindgen::JsValue;
use wasm_bindgen::closure::Closure;
use web_sys::{Blob, BlobPropertyBag, HtmlAudioElement, Url};

#[derive(Debug, Clone, Copy)]
pub enum MediaKey {
    Play,
    Pause,
    Next,
    Previous,
    SeekTo(f64),
}

pub struct Audio {
    element: Option<HtmlAudioElement>,
    object_url: Option<String>,
}

impl Audio {
    pub fn new() -> Self {
        let element = HtmlAudioElement::new().ok();
        if let Some(element) = &element {
            element.set_preload("auto");
        }
        Self {
            element,
            object_url: None,
        }
    }

    pub fn load_url(&mut self, url: &str) {
        self.release();
        if let Some(element) = &self.element {
            element.set_src(url);
            element.load();
        }
    }

    pub fn load_bytes(&mut self, chunks: Vec<Vec<u8>>, content_type: &str) -> bool {
        let parts = Array::new();
        for chunk in &chunks {
            parts.push(&Uint8Array::from(chunk.as_slice()));
        }
        let options = BlobPropertyBag::new();
        options.set_type(content_type);
        let Ok(blob) = Blob::new_with_u8_array_sequence_and_options(&parts, &options) else {
            return false;
        };
        let Ok(url) = Url::create_object_url_with_blob(&blob) else {
            return false;
        };
        self.load_url(&url);
        self.object_url = Some(url);
        true
    }

    pub fn clear(&mut self) {
        if let Some(element) = &self.element {
            let _ = element.pause();
            element.remove_attribute("src").ok();
            element.load();
        }
        self.release();
    }

    fn release(&mut self) {
        if let Some(url) = self.object_url.take() {
            let _ = Url::revoke_object_url(&url);
        }
    }

    /// Resolves to false when the browser blocks autoplay until a gesture.
    pub fn play(&self) -> Option<js_sys::Promise> {
        self.element
            .as_ref()
            .and_then(|element| element.play().ok())
    }

    pub fn pause(&self) {
        if let Some(element) = &self.element {
            let _ = element.pause();
        }
    }

    pub fn paused(&self) -> bool {
        self.element.as_ref().is_none_or(|element| element.paused())
    }

    pub fn ended(&self) -> bool {
        self.element.as_ref().is_some_and(|element| element.ended())
    }

    pub fn failed(&self) -> bool {
        self.element
            .as_ref()
            .is_some_and(|element| element.error().is_some())
    }

    pub fn position_ms(&self) -> u64 {
        self.element
            .as_ref()
            .map(|element| (element.current_time() * 1000.0).max(0.0) as u64)
            .unwrap_or(0)
    }

    pub fn duration_ms(&self) -> Option<u64> {
        let duration = self.element.as_ref()?.duration();
        (duration.is_finite() && duration > 0.0).then_some((duration * 1000.0) as u64)
    }

    pub fn buffered_ms(&self) -> u64 {
        let Some(element) = &self.element else {
            return 0;
        };
        let ranges = element.buffered();
        let count = ranges.length();
        if count == 0 {
            return 0;
        }
        ranges
            .end(count - 1)
            .map(|end| (end * 1000.0) as u64)
            .unwrap_or(0)
    }

    pub fn seek(&self, ms: u64) {
        if let Some(element) = &self.element {
            element.set_current_time(ms as f64 / 1000.0);
        }
    }

    pub fn set_volume(&self, volume: f32) {
        if let Some(element) = &self.element {
            let curved = (volume.clamp(0.0, 1.0) as f64).powi(2);
            element.set_volume(curved);
        }
    }
}

/// `navigator.mediaSession`, reached dynamically since web-sys gates it behind unstable APIs.
fn media_session() -> Option<JsValue> {
    let navigator = web_sys::window()?.navigator();
    Reflect::get(&navigator, &"mediaSession".into())
        .ok()
        .filter(|session| !session.is_undefined() && !session.is_null())
}

fn call(target: &JsValue, method: &str, args: &[JsValue]) {
    let Ok(function) = Reflect::get(target, &method.into()) else {
        return;
    };
    let Some(function) = function.dyn_ref::<Function>() else {
        return;
    };
    let args: Array = args.iter().collect();
    let _ = function.apply(target, &args);
}

/// Registers Media Session handlers; their presses arrive on the returned channel.
pub fn media_keys() -> UnboundedReceiver<MediaKey> {
    let (sender, receiver) = unbounded();
    let Some(session) = media_session() else {
        return receiver;
    };
    type Map = fn(&JsValue) -> Option<MediaKey>;
    let actions: [(&str, Map); 5] = [
        ("play", |_| Some(MediaKey::Play)),
        ("pause", |_| Some(MediaKey::Pause)),
        ("nexttrack", |_| Some(MediaKey::Next)),
        ("previoustrack", |_| Some(MediaKey::Previous)),
        ("seekto", |details| {
            Reflect::get(details, &"seekTime".into())
                .ok()
                .and_then(|t| t.as_f64())
                .map(MediaKey::SeekTo)
        }),
    ];
    for (action, map) in actions {
        let sender: UnboundedSender<MediaKey> = sender.clone();
        let handler = Closure::<dyn FnMut(JsValue)>::new(move |details: JsValue| {
            if let Some(key) = map(&details) {
                let _ = sender.unbounded_send(key);
            }
        });
        call(
            &session,
            "setActionHandler",
            &[action.into(), handler.as_ref().clone()],
        );
        handler.forget();
    }
    receiver
}

pub fn publish_now_playing(title: &str, artist: &str, album: &str, playing: Option<bool>) {
    let Some(session) = media_session() else {
        return;
    };
    let state = match playing {
        None => {
            let _ = Reflect::set(&session, &"metadata".into(), &JsValue::NULL);
            "none"
        }
        Some(playing) => {
            let init = Object::new();
            let _ = Reflect::set(&init, &"title".into(), &title.into());
            let _ = Reflect::set(&init, &"artist".into(), &artist.into());
            let _ = Reflect::set(&init, &"album".into(), &album.into());
            let constructor = web_sys::window()
                .and_then(|w| Reflect::get(&w, &"MediaMetadata".into()).ok())
                .and_then(|c| c.dyn_into::<Function>().ok());
            if let Some(constructor) = constructor
                && let Ok(metadata) = Reflect::construct(&constructor, &Array::of1(&init))
            {
                let _ = Reflect::set(&session, &"metadata".into(), &metadata);
            }
            if playing { "playing" } else { "paused" }
        }
    };
    let _ = Reflect::set(&session, &"playbackState".into(), &state.into());
}

pub fn set_document_title(title: &str) {
    if let Some(document) = web_sys::window().and_then(|w| w.document()) {
        document.set_title(title);
    }
}

pub fn now_ms() -> i64 {
    js_sys::Date::now() as i64
}

pub fn copy_to_clipboard(text: &str) {
    if let Some(window) = web_sys::window() {
        let _ = window.navigator().clipboard().write_text(text);
    }
}
