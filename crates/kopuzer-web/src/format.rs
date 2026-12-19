//! Text formatting shared by every view.

pub fn duration(ms: u64) -> String {
    let total = ms / 1000;
    let (hours, minutes, seconds) = (total / 3600, (total % 3600) / 60, total % 60);
    if hours > 0 {
        format!("{hours}:{minutes:02}:{seconds:02}")
    } else {
        format!("{minutes}:{seconds:02}")
    }
}

/// A total runtime for page headers: "3 hr 12 min" or "47 min".
pub fn runtime(ms: u64) -> String {
    let minutes = ms / 60_000;
    match (minutes / 60, minutes % 60) {
        (0, 0) if ms > 0 => "under a minute".into(),
        (0, m) => format!("{m} min"),
        (h, 0) => format!("{h} hr"),
        (h, m) => format!("{h} hr {m} min"),
    }
}

pub fn bytes(value: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut size = value as f64;
    let mut unit = 0;
    while size >= 1024.0 && unit < UNITS.len() - 1 {
        size /= 1024.0;
        unit += 1;
    }
    if unit == 0 || size >= 100.0 {
        format!("{size:.0} {}", UNITS[unit])
    } else {
        format!("{size:.1} {}", UNITS[unit])
    }
}

pub fn count(n: usize, one: &str, many: &str) -> String {
    if n == 1 {
        format!("1 {one}")
    } else {
        format!("{n} {many}")
    }
}

/// "just now", "4 min ago", "3 hr ago", "2 days ago".
pub fn ago(now_ms: i64, then_ms: i64) -> String {
    if then_ms <= 0 {
        return "never".into();
    }
    let seconds = (now_ms - then_ms).max(0) / 1000;
    match seconds {
        0..=29 => "just now".into(),
        30..=3599 => format!("{} min ago", (seconds / 60).max(1)),
        3600..=86_399 => format!("{} hr ago", seconds / 3600),
        _ => count((seconds / 86_400) as usize, "day ago", "days ago"),
    }
}

/// Up to two letters standing in for missing artwork.
pub fn initials(text: &str) -> String {
    let mut words = text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|word| !word.is_empty());
    let first = words.next().and_then(|w| w.chars().next());
    let second = words.next().and_then(|w| w.chars().next());
    match (first, second) {
        (Some(a), Some(b)) => a.to_uppercase().chain(b.to_uppercase()).collect(),
        (Some(a), None) => a.to_uppercase().collect(),
        _ => "?".into(),
    }
}

/// A stable hue in `0.0..1.0` for a name, so an album keeps its color across sessions.
pub fn hue(text: &str) -> f32 {
    let hash = text.bytes().fold(0x811c_9dc5_u32, |h, b| {
        (h ^ b as u32).wrapping_mul(0x0100_0193)
    });
    (hash % 360) as f32 / 360.0
}

/// Case-insensitive match of every whitespace-separated term against any field.
pub fn matches(query: &str, fields: &[&str]) -> bool {
    query.split_whitespace().all(|term| {
        let term = term.to_lowercase();
        fields
            .iter()
            .any(|field| field.to_lowercase().contains(&term))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_durations() {
        assert_eq!(duration(0), "0:00");
        assert_eq!(duration(61_000), "1:01");
        assert_eq!(duration(3_723_000), "1:02:03");
    }

    #[test]
    fn formats_runtimes() {
        assert_eq!(runtime(30_000), "under a minute");
        assert_eq!(runtime(47 * 60_000), "47 min");
        assert_eq!(runtime(192 * 60_000), "3 hr 12 min");
        assert_eq!(runtime(120 * 60_000), "2 hr");
    }

    #[test]
    fn formats_sizes() {
        assert_eq!(bytes(512), "512 B");
        assert_eq!(bytes(1536), "1.5 KB");
        assert_eq!(bytes(250 * 1024 * 1024), "250 MB");
    }

    #[test]
    fn formats_ages() {
        assert_eq!(ago(100_000, 95_000), "just now");
        assert_eq!(ago(10 * 60_000, 0), "never");
        assert_eq!(ago(3_600_000 * 5, 3_600_000), "4 hr ago");
        assert_eq!(ago(86_400_000 * 3, 86_400_000), "2 days ago");
    }

    #[test]
    fn picks_initials() {
        assert_eq!(initials("the dark side"), "TD");
        assert_eq!(initials("  "), "?");
        assert_eq!(initials("Ägypten"), "Ä");
    }

    #[test]
    fn matches_every_term() {
        assert!(matches("boards canada", &["Roygbiv", "Boards of Canada"]));
        assert!(!matches("boards aphex", &["Roygbiv", "Boards of Canada"]));
        assert!(matches("", &["anything"]));
    }
}
