//! Kopuz's default palette (black ground, warm amber accent), as the desktop app draws it.

use gpui::{Hsla, hsla, rgb};

fn c(hex: u32) -> Hsla {
    rgb(hex).into()
}

fn white(alpha: f32) -> Hsla {
    hsla(0., 0., 1., alpha)
}

pub fn bg() -> Hsla {
    c(0x000000)
}
pub fn sidebar() -> Hsla {
    c(0x0a0a0a)
}
pub fn raised() -> Hsla {
    c(0x171717)
}
pub fn overlay() -> Hsla {
    c(0x1f1f1f)
}
pub fn hover() -> Hsla {
    white(0.06)
}
pub fn active() -> Hsla {
    white(0.10)
}
pub fn border() -> Hsla {
    white(0.08)
}
pub fn border_strong() -> Hsla {
    white(0.16)
}
pub fn text() -> Hsla {
    white(0.92)
}
pub fn text_muted() -> Hsla {
    white(0.58)
}
pub fn text_subtle() -> Hsla {
    white(0.42)
}
pub fn text_faint() -> Hsla {
    white(0.28)
}
pub fn accent() -> Hsla {
    c(0xd9842f)
}
pub fn accent_hover() -> Hsla {
    c(0xe8a866)
}
pub fn accent_text() -> Hsla {
    c(0x1a0f04)
}
pub fn accent_wash() -> Hsla {
    let mut color = accent();
    color.a = 0.14;
    color
}
pub fn selection() -> Hsla {
    let mut color = accent();
    color.a = 0.32;
    color
}
pub fn success() -> Hsla {
    c(0x22c55e)
}
pub fn danger() -> Hsla {
    c(0xf87171)
}
pub fn danger_wash() -> Hsla {
    let mut color = danger();
    color.a = 0.12;
    color
}

/// Artwork stand-in colors: a deep and a light stop of one hue.
pub fn cover_stops(hue: f32) -> (Hsla, Hsla) {
    (
        hsla(hue, 0.42, 0.22, 1.),
        hsla((hue + 0.06) % 1.0, 0.55, 0.42, 1.),
    )
}
