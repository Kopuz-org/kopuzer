//! Shared building blocks; every view draws buttons, fields and covers from here.

use std::cell::Cell;
use std::rc::Rc;

use gpui::{
    AnyElement, App, Bounds, Div, ElementId, Entity, Focusable as _, Hsla, MouseButton,
    MouseDownEvent, MouseMoveEvent, MouseUpEvent, Pixels, SharedString, Stateful, Window, canvas,
    div, fill, linear_color_stop, linear_gradient, point, prelude::*, px, size, svg,
};

use crate::format;
use crate::ui::input::TextInput;
use crate::ui::theme;

/// Phone-width layouts: a bottom tab bar, compact rows and a full-screen player.
pub fn compact(window: &Window) -> bool {
    window.viewport_size().width < px(760.)
}

pub fn icon(name: &'static str) -> gpui::Svg {
    svg()
        .path(SharedString::new_static(icon_path(name)))
        .flex_none()
}

fn icon_path(name: &'static str) -> &'static str {
    macro_rules! table {
        ($($n:literal),*) => { match name { $($n => concat!("icons/", $n, ".svg"),)* _ => "icons/note.svg" } };
    }
    table!(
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
        "eye",
        "eye-off",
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
        "repeat",
        "repeat-one",
        "search",
        "send",
        "server",
        "shuffle",
        "sort",
        "trash",
        "volume",
        "volume-low",
        "volume-off"
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Tone {
    Primary,
    Secondary,
    Ghost,
}

pub fn button(
    id: impl Into<ElementId>,
    label: impl Into<SharedString>,
    tone: Tone,
) -> Stateful<Div> {
    let base = div()
        .id(id.into())
        .flex()
        .flex_none()
        .items_center()
        .justify_center()
        .gap_2()
        .h(px(34.))
        .px(px(14.))
        .rounded(px(8.))
        .text_size(px(13.))
        .font_weight(gpui::FontWeight::SEMIBOLD)
        .cursor_pointer()
        .child(label.into());
    match tone {
        Tone::Primary => base
            .bg(theme::accent())
            .text_color(theme::accent_text())
            .hover(|s| s.bg(theme::accent_hover())),
        Tone::Secondary => base
            .bg(theme::active())
            .text_color(theme::text())
            .hover(|s| s.bg(theme::border_strong())),
        Tone::Ghost => base
            .text_color(theme::text_muted())
            .hover(|s| s.bg(theme::hover()).text_color(theme::text())),
    }
}

/// A button whose label is a fixed-width busy line while `busy`.
pub fn busy_button(
    id: impl Into<ElementId>,
    label: impl Into<SharedString>,
    busy_label: impl Into<SharedString>,
    busy: bool,
    tone: Tone,
) -> Stateful<Div> {
    if busy {
        button(id, busy_label, tone).opacity(0.7).cursor_default()
    } else {
        button(id, label, tone)
    }
}

pub fn icon_button(id: impl Into<ElementId>, name: &'static str, size: f32) -> Stateful<Div> {
    icon_toggle(id, name, size, false)
}

/// An icon button that shows in the accent color while `on`.
pub fn icon_toggle(
    id: impl Into<ElementId>,
    name: &'static str,
    size: f32,
    on: bool,
) -> Stateful<Div> {
    let (rest, hover) = if on {
        (theme::accent(), theme::accent_hover())
    } else {
        (theme::text_muted(), theme::text())
    };
    div()
        .id(id.into())
        .flex()
        .flex_none()
        .items_center()
        .justify_center()
        .size(px(size))
        .rounded(px(size / 2.))
        .group("icon-button")
        .cursor_pointer()
        .hover(|s| s.bg(theme::hover()))
        .child(
            icon(name)
                .size(px((size * 0.5).round()))
                .text_color(rest)
                .group_hover("icon-button", move |s| s.text_color(hover)),
        )
}

/// A text field: border, focus ring, optional leading icon and trailing slot.
pub fn field(
    input: &Entity<TextInput>,
    leading: Option<&'static str>,
    trailing: Option<AnyElement>,
    window: &Window,
    cx: &App,
) -> Div {
    let handle = input.read(cx).focus_handle(cx);
    let focused = handle.is_focused(window);
    div()
        .on_mouse_down(MouseButton::Left, move |_, window, cx| {
            if !handle.is_focused(window) {
                window.focus(&handle, cx);
            }
        })
        .flex()
        .items_center()
        .gap_2()
        .h(px(38.))
        .px(px(12.))
        .rounded(px(8.))
        .bg(theme::raised())
        .border_1()
        .border_color(if focused {
            theme::accent()
        } else {
            theme::border()
        })
        .text_size(px(14.))
        .when_some(leading, |this, name| {
            this.child(icon(name).size(px(15.)).text_color(if focused {
                theme::text_muted()
            } else {
                theme::text_subtle()
            }))
        })
        .child(input.clone())
        .children(trailing)
}

pub fn label(text: impl Into<SharedString>) -> Div {
    div()
        .text_size(px(12.))
        .font_weight(gpui::FontWeight::MEDIUM)
        .text_color(theme::text_muted())
        .child(text.into())
}

pub fn labeled(text: impl Into<SharedString>, child: impl IntoElement) -> Div {
    div()
        .flex()
        .flex_col()
        .gap(px(6.))
        .child(label(text))
        .child(child)
}

/// Album-art stand-in: a two-stop gradient keyed on the album, with initials.
pub fn cover(key: &str, title: &str, edge: f32) -> Div {
    let (deep, light) = theme::cover_stops(format::hue(key));
    div()
        .flex()
        .flex_none()
        .items_center()
        .justify_center()
        .size(px(edge))
        .rounded(px((edge * 0.12).clamp(4., 12.)))
        .bg(linear_gradient(
            135.,
            linear_color_stop(light, 0.),
            linear_color_stop(deep, 1.),
        ))
        .text_size(px((edge * 0.34).max(10.)))
        .font_weight(gpui::FontWeight::BOLD)
        .text_color(gpui::hsla(0., 0., 1., 0.85))
        .child(format::initials(title))
}

pub fn pill(text: impl Into<SharedString>, color: Hsla, wash: Hsla) -> Div {
    div()
        .flex_none()
        .px(px(8.))
        .py(px(2.))
        .rounded(px(999.))
        .bg(wash)
        .text_color(color)
        .text_size(px(11.))
        .font_weight(gpui::FontWeight::SEMIBOLD)
        .child(text.into())
}

pub fn card() -> Div {
    div()
        .flex()
        .flex_col()
        .rounded(px(12.))
        .bg(theme::raised())
        .border_1()
        .border_color(theme::border())
}

pub fn section_title(text: impl Into<SharedString>) -> Div {
    div()
        .text_size(px(13.))
        .font_weight(gpui::FontWeight::SEMIBOLD)
        .text_color(theme::text())
        .child(text.into())
}

pub fn empty_state(
    icon_name: &'static str,
    title: impl Into<SharedString>,
    body: impl Into<SharedString>,
) -> Div {
    div()
        .flex()
        .flex_col()
        .items_center()
        .justify_center()
        .gap_2()
        .py(px(56.))
        .px(px(24.))
        .child(
            div()
                .flex()
                .items_center()
                .justify_center()
                .size(px(44.))
                .rounded(px(22.))
                .bg(theme::hover())
                .text_color(theme::text_subtle())
                .child(
                    icon(icon_name)
                        .size(px(20.))
                        .text_color(theme::text_subtle()),
                ),
        )
        .child(
            div()
                .mt_1()
                .text_size(px(14.))
                .font_weight(gpui::FontWeight::SEMIBOLD)
                .text_color(theme::text())
                .child(title.into()),
        )
        .child(
            div()
                .max_w(px(360.))
                .text_size(px(13.))
                .text_color(theme::text_subtle())
                .text_center()
                .child(body.into()),
        )
}

pub fn notice(text: impl Into<SharedString>, danger: bool) -> Div {
    div()
        .px(px(12.))
        .py(px(9.))
        .rounded(px(8.))
        .text_size(px(13.))
        .bg(if danger {
            theme::danger_wash()
        } else {
            theme::hover()
        })
        .text_color(if danger {
            theme::danger()
        } else {
            theme::text_muted()
        })
        .child(text.into())
}

/// Segmented control; `on_pick` receives the chosen index.
pub fn segmented(
    id: &'static str,
    options: &[&'static str],
    selected: usize,
    on_pick: impl Fn(usize, &mut Window, &mut App) + 'static,
) -> Div {
    let on_pick = Rc::new(on_pick);
    div()
        .flex()
        .p(px(3.))
        .gap(px(2.))
        .rounded(px(9.))
        .bg(theme::raised())
        .border_1()
        .border_color(theme::border())
        .children(options.iter().enumerate().map(|(index, option)| {
            let on_pick = on_pick.clone();
            let active = index == selected;
            div()
                .id((id, index))
                .flex_1()
                .flex()
                .justify_center()
                .px(px(12.))
                .py(px(5.))
                .rounded(px(6.))
                .text_size(px(12.5))
                .font_weight(gpui::FontWeight::MEDIUM)
                .cursor_pointer()
                .when(active, |this| {
                    this.bg(theme::active()).text_color(theme::text())
                })
                .when(!active, |this| {
                    this.text_color(theme::text_subtle())
                        .hover(|s| s.text_color(theme::text_muted()))
                })
                .on_click(move |_, window, cx| on_pick(index, window, cx))
                .child(*option)
        }))
}

pub fn toggle(id: impl Into<ElementId>, on: bool) -> Stateful<Div> {
    div()
        .id(id.into())
        .flex()
        .flex_none()
        .items_center()
        .w(px(34.))
        .h(px(20.))
        .p(px(2.))
        .rounded(px(10.))
        .cursor_pointer()
        .bg(if on { theme::accent() } else { theme::active() })
        .when(on, |this| this.justify_end())
        .child(div().size(px(16.)).rounded(px(8.)).bg(if on {
            theme::accent_text()
        } else {
            theme::text_muted()
        }))
}

pub type SliderChange = Rc<dyn Fn(f32, bool, &mut Window, &mut App)>;

/// A horizontal slider drawn on a canvas so it keeps tracking the pointer outside its bounds.
/// `on_change(fraction, committed)` fires while dragging and once more on release.
pub fn slider(
    id: impl Into<ElementId>,
    value: f32,
    buffered: Option<f32>,
    drag: Rc<Cell<Option<f32>>>,
    enabled: bool,
    on_change: SliderChange,
) -> Stateful<Div> {
    let hovered = Rc::new(Cell::new(false));
    div()
        .id(id.into())
        .h(px(16.))
        .w_full()
        .when(enabled, |this| this.cursor_pointer())
        .child(
            canvas(
                |bounds, _, _| bounds,
                move |_, bounds: Bounds<Pixels>, window: &mut Window, _: &mut App| {
                    let shown = drag.get().unwrap_or(value).clamp(0., 1.);
                    let active = drag.get().is_some();
                    let over = enabled && bounds.contains(&window.mouse_position());
                    hovered.set(over);
                    let track_h = if over || active { px(5.) } else { px(4.) };
                    let top = bounds.top() + (bounds.size.height - track_h) / 2.;
                    let track =
                        Bounds::new(point(bounds.left(), top), size(bounds.size.width, track_h));
                    window.paint_quad(fill(track, theme::active()).corner_radii(track_h / 2.));
                    if let Some(buffered) = buffered {
                        let width = bounds.size.width * buffered.clamp(0., 1.);
                        window.paint_quad(
                            fill(
                                Bounds::new(track.origin, size(width, track_h)),
                                theme::border_strong(),
                            )
                            .corner_radii(track_h / 2.),
                        );
                    }
                    let filled = bounds.size.width * shown;
                    let color = if over || active {
                        theme::accent()
                    } else {
                        theme::text_muted()
                    };
                    if enabled {
                        window.paint_quad(
                            fill(Bounds::new(track.origin, size(filled, track_h)), color)
                                .corner_radii(track_h / 2.),
                        );
                    }
                    if enabled && (over || active) {
                        let r = px(6.);
                        let center = point(
                            bounds.left() + filled,
                            bounds.top() + bounds.size.height / 2.,
                        );
                        window.paint_quad(
                            fill(
                                Bounds::new(
                                    point(center.x - r, center.y - r),
                                    size(r * 2., r * 2.),
                                ),
                                theme::text(),
                            )
                            .corner_radii(r),
                        );
                    }
                    if !enabled {
                        return;
                    }
                    let fraction =
                        move |x: Pixels| ((x - bounds.left()) / bounds.size.width).clamp(0., 1.);
                    {
                        let drag = drag.clone();
                        let on_change = on_change.clone();
                        window.on_mouse_event(move |event: &MouseDownEvent, phase, window, cx| {
                            if phase.bubble()
                                && event.button == MouseButton::Left
                                && bounds.contains(&event.position)
                            {
                                let f = fraction(event.position.x);
                                drag.set(Some(f));
                                on_change(f, false, window, cx);
                                window.refresh();
                            }
                        });
                    }
                    {
                        let drag = drag.clone();
                        let on_change = on_change.clone();
                        let hovered = hovered.clone();
                        window.on_mouse_event(move |event: &MouseMoveEvent, phase, window, cx| {
                            if !phase.bubble() {
                                return;
                            }
                            if drag.get().is_some() {
                                let f = fraction(event.position.x);
                                drag.set(Some(f));
                                on_change(f, false, window, cx);
                                window.refresh();
                            } else if bounds.contains(&event.position) != hovered.get() {
                                window.refresh();
                            }
                        });
                    }
                    {
                        let drag = drag.clone();
                        let on_change = on_change.clone();
                        window.on_mouse_event(move |event: &MouseUpEvent, phase, window, cx| {
                            if phase.bubble()
                                && event.button == MouseButton::Left
                                && let Some(f) = drag.take()
                            {
                                on_change(f, true, window, cx);
                                window.refresh();
                            }
                        });
                    }
                },
            )
            .size_full(),
        )
}
