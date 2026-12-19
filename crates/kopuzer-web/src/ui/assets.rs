//! Embedded fonts and icons; the page fetches nothing beyond the wasm bundle.

use std::borrow::Cow;

use gpui::{App, AssetSource, SharedString};

macro_rules! icons {
    ($($name:literal),* $(,)?) => {
        const ICONS: &[(&str, &[u8])] = &[
            $((concat!("icons/", $name, ".svg"), include_bytes!(concat!("../../assets/icons/", $name, ".svg")))),*
        ];
    };
}

icons!(
    "arrow-right",
    "broadcast",
    "check",
    "chevron-down",
    "chevron-up",
    "close",
    "cloud",
    "copy",
    "crown",
    "devices",
    "eye-off",
    "eye",
    "globe",
    "headphones",
    "jam",
    "library",
    "logout",
    "next",
    "note",
    "pause",
    "play",
    "plus",
    "previous",
    "queue",
    "refresh",
    "repeat-one",
    "repeat",
    "search",
    "send",
    "server",
    "shuffle",
    "sort",
    "trash",
    "volume-low",
    "volume-off",
    "volume",
);

pub struct Assets;

impl AssetSource for Assets {
    fn load(&self, path: &str) -> anyhow::Result<Option<Cow<'static, [u8]>>> {
        Ok(ICONS
            .iter()
            .find(|(name, _)| *name == path)
            .map(|(_, bytes)| Cow::Borrowed(*bytes)))
    }

    fn list(&self, path: &str) -> anyhow::Result<Vec<SharedString>> {
        Ok(ICONS
            .iter()
            .filter(|(name, _)| name.starts_with(path))
            .map(|(name, _)| SharedString::from(*name))
            .collect())
    }
}

pub const FONT: &str = "Inter";

pub fn load_fonts(cx: &App) -> anyhow::Result<()> {
    cx.text_system().add_fonts(vec![
        Cow::Borrowed(include_bytes!("../../assets/fonts/Inter-Regular.ttf").as_slice()),
        Cow::Borrowed(include_bytes!("../../assets/fonts/Inter-Medium.ttf").as_slice()),
        Cow::Borrowed(include_bytes!("../../assets/fonts/Inter-SemiBold.ttf").as_slice()),
        Cow::Borrowed(include_bytes!("../../assets/fonts/Inter-Bold.ttf").as_slice()),
    ])
}
