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

pub fn run() {
    gpui_platform::single_threaded_web()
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
