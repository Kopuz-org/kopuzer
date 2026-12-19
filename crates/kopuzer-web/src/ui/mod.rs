pub mod assets;
pub mod devices_page;
pub mod input;
pub mod jam;
pub mod jam_page;
pub mod library;
pub mod library_page;
pub mod login;
pub mod player;
pub mod player_bar;
pub mod session;
pub mod shell;
pub mod theme;
pub mod widgets;

use gpui::{App, AppContext as _, Bounds, WindowBounds, WindowOptions, px, size};

use crate::web::net::{Endpoints, Hub};

/// `?renderer=webgl` skips WebGPU, for browsers whose WebGPU draws nothing.
fn application() -> gpui::Application {
    let search = web_sys::window()
        .and_then(|w| w.location().search().ok())
        .unwrap_or_default();
    let renderer = web_sys::UrlSearchParams::new_with_str(&search)
        .ok()
        .and_then(|params| params.get("renderer"));
    match renderer.as_deref() {
        Some("webgl") => gpui::Application::with_platform(std::rc::Rc::new(
            gpui_web::WebPlatform::new_with_backend(false, gpui_web::WebBackendPreference::WebGl),
        )),
        _ => gpui_platform::single_threaded_web(),
    }
}

pub fn run() {
    application()
        .with_assets(assets::Assets)
        .run(|cx: &mut App| {
            if let Err(error) = assets::load_fonts(cx) {
                web_sys::console::error_1(&format!("failed to load fonts: {error:#}").into());
                return;
            }
            input::bind_keys(cx);
            shell::bind_keys(cx);
            let hub = Hub::new(Endpoints::from_location());
            let session = cx.new(|cx| session::Session::new(hub, cx));
            let bounds = Bounds::centered(None, size(px(1280.), px(800.)), cx);
            let opened = cx.open_window(
                WindowOptions {
                    window_bounds: Some(WindowBounds::Windowed(bounds)),
                    ..Default::default()
                },
                |window, cx| cx.new(|cx| shell::Shell::new(session, window, cx)),
            );
            if let Err(error) = opened {
                web_sys::console::error_1(&format!("failed to open the player: {error:#}").into());
            }
        });
}
