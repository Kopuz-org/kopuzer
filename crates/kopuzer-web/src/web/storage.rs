//! Browser storage: tokens stay in this tab's session storage, preferences in local storage.

pub const ACCESS: &str = "kopuzer_web_access_token";
pub const REFRESH: &str = "kopuzer_web_refresh_token";
pub const DEVICE: &str = "kopuzer_web_device_id";
pub const EMAIL: &str = "kopuzer_web_last_email";
pub const VOLUME: &str = "kopuzer_web_volume";

fn session() -> Option<web_sys::Storage> {
    web_sys::window()?.session_storage().ok().flatten()
}

fn local() -> Option<web_sys::Storage> {
    web_sys::window()?.local_storage().ok().flatten()
}

pub fn session_get(key: &str) -> Option<String> {
    session()?
        .get_item(key)
        .ok()
        .flatten()
        .filter(|v| !v.is_empty())
}

pub fn session_set(key: &str, value: &str) {
    if let Some(storage) = session() {
        let _ = storage.set_item(key, value);
    }
}

pub fn session_remove(key: &str) {
    if let Some(storage) = session() {
        let _ = storage.remove_item(key);
    }
}

pub fn local_get(key: &str) -> Option<String> {
    local()?
        .get_item(key)
        .ok()
        .flatten()
        .filter(|v| !v.is_empty())
}

pub fn local_set(key: &str, value: &str) {
    if let Some(storage) = local() {
        let _ = storage.set_item(key, value);
    }
}
