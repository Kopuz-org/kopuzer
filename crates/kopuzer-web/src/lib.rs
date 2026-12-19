//! The Kopuzer web player: a GPUI app compiled to WebAssembly and served by the hub at `/`.

pub mod clock;
pub mod format;
pub mod wire;

#[allow(clippy::all, clippy::pedantic)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/kopuzer.v1.rs"));
}

#[cfg(target_family = "wasm")]
mod ui;
#[cfg(target_family = "wasm")]
mod web;

#[cfg(target_family = "wasm")]
#[wasm_bindgen::prelude::wasm_bindgen(start)]
pub fn start() {
    gpui_platform::web_init();
    ui::run();
}
