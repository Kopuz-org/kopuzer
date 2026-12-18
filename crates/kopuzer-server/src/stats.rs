//! Opt-in listening statistics: recap period bounds, listen validation,
//! snapshots, and shareable HTML/SVG rendering.

use chrono::{DateTime, Datelike, FixedOffset, NaiveDate, SecondsFormat, TimeZone, Utc};
use kopuzer_proto::v1::{ListenInput, Recap, TopItem};
use serde::{Deserialize, Serialize};

use crate::db::{NewListenEvent, TopItemRow};

pub const MAX_LISTENS_PER_REQUEST: usize = 500;
pub const MAX_FUTURE_SKEW_MS: i64 = 5 * 60 * 1000;
pub const MAX_DURATION_MS: u64 = 24 * 60 * 60 * 1000;
pub const MIN_UTC_OFFSET_MINUTES: i32 = -840;
pub const MAX_UTC_OFFSET_MINUTES: i32 = 840;

const MAX_SOURCE: usize = 64;
const MAX_TRACK_KEY: usize = 512;
const MAX_TITLE: usize = 512;
const MAX_ARTIST: usize = 512;
const MAX_ALBUM: usize = 512;
const MAX_RECORDING_ID: usize = 128;
const MAX_ISRC: usize = 64;
const MAX_CLIENT_ID: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecapBounds {
    /// Normalized period, either "month" or "year".
    pub period: String,
    /// Normalized anchor, "YYYY-MM" for months and "YYYY" for years.
    pub anchor: String,
    /// Clamped UTC offset in minutes.
    pub utc_offset_minutes: i32,
    /// Inclusive start in UTC.
    pub start: DateTime<Utc>,
    /// Exclusive end in UTC.
    pub end: DateTime<Utc>,
}

impl RecapBounds {
    pub fn start_rfc3339(&self) -> String {
        self.start.to_rfc3339_opts(SecondsFormat::Secs, true)
    }

    pub fn end_rfc3339(&self) -> String {
        self.end.to_rfc3339_opts(SecondsFormat::Secs, true)
    }
}

/// Resolves a recap period into half-open UTC bounds. Month anchors are
/// `YYYY-MM`, year anchors are `YYYY`, and an empty anchor selects the period
/// containing `now` in the supplied fixed offset. The offset is clamped to
/// -14h..=+14h.
pub fn resolve_recap_period(
    period: &str,
    anchor: &str,
    utc_offset_minutes: i32,
    now: DateTime<Utc>,
) -> Result<RecapBounds, String> {
    let period = period.trim().to_ascii_lowercase();
    let period = if period.is_empty() {
        "month".to_string()
    } else {
        period
    };
    if period != "month" && period != "year" {
        return Err("period must be \"month\" or \"year\"".to_string());
    }

    let offset_minutes = utc_offset_minutes.clamp(MIN_UTC_OFFSET_MINUTES, MAX_UTC_OFFSET_MINUTES);
    let offset = FixedOffset::east_opt(offset_minutes * 60)
        .ok_or_else(|| "invalid utc_offset_minutes".to_string())?;
    let anchor = anchor.trim();
    let local_now = now.with_timezone(&offset);

    let (anchor, start_date, end_date) = if period == "month" {
        let (year, month) = if anchor.is_empty() {
            (local_now.year(), local_now.month())
        } else {
            parse_month_anchor(anchor)?
        };
        let start = NaiveDate::from_ymd_opt(year, month, 1)
            .ok_or_else(|| "invalid month anchor".to_string())?;
        let (end_year, end_month) = if month == 12 {
            (year + 1, 1)
        } else {
            (year, month + 1)
        };
        let end = NaiveDate::from_ymd_opt(end_year, end_month, 1)
            .ok_or_else(|| "invalid month anchor".to_string())?;
        (format!("{year:04}-{month:02}"), start, end)
    } else {
        let year = if anchor.is_empty() {
            let year = local_now.year();
            if !(1..=9999).contains(&year) {
                return Err("year anchor must be between 0001 and 9999".to_string());
            }
            year
        } else {
            parse_year_anchor(anchor)?
        };
        let start =
            NaiveDate::from_ymd_opt(year, 1, 1).ok_or_else(|| "invalid year anchor".to_string())?;
        let end = NaiveDate::from_ymd_opt(year + 1, 1, 1)
            .ok_or_else(|| "invalid year anchor".to_string())?;
        (format!("{year:04}"), start, end)
    };

    let start = local_midnight_utc(start_date, offset)?;
    let end = local_midnight_utc(end_date, offset)?;
    Ok(RecapBounds {
        period,
        anchor,
        utc_offset_minutes: offset_minutes,
        start,
        end,
    })
}

fn parse_month_anchor(anchor: &str) -> Result<(i32, u32), String> {
    if !anchor.is_ascii() || anchor.len() != 7 || anchor.as_bytes()[4] != b'-' {
        return Err("month anchor must be formatted as YYYY-MM".to_string());
    }
    let year = parse_year_digits(&anchor[0..4])?;
    let month = parse_ascii_digits(&anchor[5..7])
        .filter(|month| (1..=12).contains(month))
        .ok_or_else(|| "month anchor month must be between 01 and 12".to_string())?;
    Ok((year, month))
}

fn parse_year_anchor(anchor: &str) -> Result<i32, String> {
    if !anchor.is_ascii() || anchor.len() != 4 {
        return Err("year anchor must be formatted as YYYY".to_string());
    }
    parse_year_digits(anchor)
}

fn parse_year_digits(raw: &str) -> Result<i32, String> {
    let year = parse_ascii_digits(raw)
        .filter(|year| (1..=9999).contains(year))
        .ok_or_else(|| "year must be between 0001 and 9999".to_string())?;
    Ok(year as i32)
}

fn parse_ascii_digits(raw: &str) -> Option<u32> {
    if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    raw.parse().ok()
}

fn local_midnight_utc(date: NaiveDate, offset: FixedOffset) -> Result<DateTime<Utc>, String> {
    let naive = date
        .and_hms_opt(0, 0, 0)
        .ok_or_else(|| "invalid period date".to_string())?;
    offset
        .from_local_datetime(&naive)
        .single()
        .map(|local| local.with_timezone(&Utc))
        .ok_or_else(|| "could not resolve period bounds".to_string())
}

fn required_field(raw: &str, field: &str, max: usize) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(format!("{field} must not be empty"));
    }
    if trimmed.len() > max {
        return Err(format!("{field} must be at most {max} bytes"));
    }
    Ok(trimmed.to_string())
}

fn optional_field(raw: &str, field: &str, max: usize) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.len() > max {
        return Err(format!("{field} must be at most {max} bytes"));
    }
    Ok(trimmed.to_string())
}

/// Validates and normalizes a batch of listens. Bounds are checked against
/// `now_ms` so callers control the clock in tests.
pub fn validate_listens(
    listens: &[ListenInput],
    now_ms: i64,
) -> Result<Vec<NewListenEvent>, String> {
    if listens.len() > MAX_LISTENS_PER_REQUEST {
        return Err(format!(
            "at most {MAX_LISTENS_PER_REQUEST} listens can be recorded per request"
        ));
    }
    let max_played_ms = now_ms.saturating_add(MAX_FUTURE_SKEW_MS);
    let mut out = Vec::with_capacity(listens.len());
    for (index, listen) in listens.iter().enumerate() {
        let event = validate_listen(listen, max_played_ms)
            .map_err(|message| format!("listen {index}: {message}"))?;
        out.push(event);
    }
    Ok(out)
}

fn validate_listen(listen: &ListenInput, max_played_ms: i64) -> Result<NewListenEvent, String> {
    let source = required_field(&listen.source, "source", MAX_SOURCE)?;
    let track_key = required_field(&listen.track_key, "track_key", MAX_TRACK_KEY)?;
    let title = required_field(&listen.title, "title", MAX_TITLE)?;
    let artist = required_field(&listen.artist, "artist", MAX_ARTIST)?;
    let album = optional_field(&listen.album, "album", MAX_ALBUM)?;
    let recording_id = optional_field(&listen.recording_id, "recording_id", MAX_RECORDING_ID)?;
    let isrc = optional_field(&listen.isrc, "isrc", MAX_ISRC)?;
    let client_id = optional_field(&listen.client_id, "client_id", MAX_CLIENT_ID)?;

    if listen.duration_ms == 0 {
        return Err("duration_ms must be greater than 0".to_string());
    }
    if listen.duration_ms > MAX_DURATION_MS {
        return Err(format!("duration_ms must be at most {MAX_DURATION_MS}"));
    }
    if listen.played_at_unix_ms <= 0 {
        return Err("played_at_unix_ms must be positive".to_string());
    }
    if listen.played_at_unix_ms > max_played_ms {
        return Err("played_at_unix_ms cannot be more than 5 minutes in the future".to_string());
    }
    let played_at = DateTime::from_timestamp_millis(listen.played_at_unix_ms)
        .ok_or_else(|| "played_at_unix_ms is out of range".to_string())?;

    Ok(NewListenEvent {
        source,
        track_key,
        title,
        artist,
        album,
        duration_ms: listen.duration_ms as i64,
        played_at,
        recording_id,
        isrc,
        client_id,
    })
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopItemSnapshot {
    pub key: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub plays: u64,
    pub total_ms: u64,
}

impl From<TopItemRow> for TopItemSnapshot {
    fn from(row: TopItemRow) -> Self {
        Self {
            key: row.key,
            title: row.title,
            artist: row.artist,
            album: row.album,
            plays: row.plays.max(0) as u64,
            total_ms: row.total_ms.max(0) as u64,
        }
    }
}

impl From<TopItemSnapshot> for TopItem {
    fn from(item: TopItemSnapshot) -> Self {
        Self {
            key: item.key,
            title: item.title,
            artist: item.artist,
            album: item.album,
            plays: item.plays,
            total_ms: item.total_ms,
        }
    }
}

/// Frozen recap payload stored in `recap_shares.snapshot`. The extra anchor
/// and offset fields only exist so shared pages can label the period.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecapSnapshot {
    pub period: String,
    pub period_start: String,
    pub period_end: String,
    pub total_plays: u64,
    pub total_ms: u64,
    pub unique_artists: u64,
    pub unique_tracks: u64,
    pub top_artists: Vec<TopItemSnapshot>,
    pub top_tracks: Vec<TopItemSnapshot>,
    pub top_albums: Vec<TopItemSnapshot>,
    pub enabled: bool,
    #[serde(default)]
    pub anchor: String,
    #[serde(default)]
    pub utc_offset_minutes: i32,
}

impl RecapSnapshot {
    pub fn empty(bounds: &RecapBounds, enabled: bool) -> Self {
        Self {
            period: bounds.period.clone(),
            period_start: bounds.start_rfc3339(),
            period_end: bounds.end_rfc3339(),
            enabled,
            anchor: bounds.anchor.clone(),
            utc_offset_minutes: bounds.utc_offset_minutes,
            ..Default::default()
        }
    }

    pub fn from_aggregates(
        bounds: &RecapBounds,
        totals: crate::db::RecapTotals,
        top_artists: Vec<TopItemRow>,
        top_tracks: Vec<TopItemRow>,
        top_albums: Vec<TopItemRow>,
    ) -> Self {
        Self {
            period: bounds.period.clone(),
            period_start: bounds.start_rfc3339(),
            period_end: bounds.end_rfc3339(),
            total_plays: totals.total_plays.max(0) as u64,
            total_ms: totals.total_ms.max(0) as u64,
            unique_artists: totals.unique_artists.max(0) as u64,
            unique_tracks: totals.unique_tracks.max(0) as u64,
            top_artists: top_artists.into_iter().map(Into::into).collect(),
            top_tracks: top_tracks.into_iter().map(Into::into).collect(),
            top_albums: top_albums.into_iter().map(Into::into).collect(),
            enabled: true,
            anchor: bounds.anchor.clone(),
            utc_offset_minutes: bounds.utc_offset_minutes,
        }
    }

    pub fn to_proto(&self) -> Recap {
        Recap {
            period: self.period.clone(),
            period_start: self.period_start.clone(),
            period_end: self.period_end.clone(),
            total_plays: self.total_plays,
            total_ms: self.total_ms,
            unique_artists: self.unique_artists,
            unique_tracks: self.unique_tracks,
            top_artists: self.top_artists.iter().cloned().map(Into::into).collect(),
            top_tracks: self.top_tracks.iter().cloned().map(Into::into).collect(),
            top_albums: self.top_albums.iter().cloned().map(Into::into).collect(),
            enabled: self.enabled,
        }
    }
}

pub fn escape_html(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(ch),
        }
    }
    out
}

fn truncate(input: &str, max_chars: usize) -> String {
    let count = input.chars().count();
    if count <= max_chars {
        return input.to_string();
    }
    let keep = max_chars.saturating_sub(3);
    let mut out: String = input.chars().take(keep).collect();
    out.push_str("...");
    out
}

fn period_label(snapshot: &RecapSnapshot) -> String {
    if matches!(snapshot.period.as_str(), "month" | "year") && !snapshot.anchor.is_empty() {
        format!("{} recap", snapshot.anchor)
    } else {
        "Listening recap".to_string()
    }
}

pub fn format_duration_ms(total_ms: u64) -> String {
    let seconds = total_ms / 1000;
    let hours = seconds / 3600;
    let minutes = (seconds % 3600) / 60;
    if hours > 0 {
        format!("{hours}h {minutes}m")
    } else if minutes > 0 {
        format!("{minutes}m")
    } else if seconds > 0 {
        format!("{seconds}s")
    } else {
        "0m".to_string()
    }
}

fn svg_list(items: &[TopItemSnapshot], include_artist: bool) -> String {
    if items.is_empty() {
        return r##"<text x="0" y="0" fill="#8b8b96" font-size="14">No plays yet</text>"##
            .to_string();
    }
    let mut out = String::new();
    for (index, item) in items.iter().take(5).enumerate() {
        let y = index as i32 * 30;
        let label = if include_artist && !item.artist.is_empty() {
            format!(
                "{} - {}",
                truncate(&item.title, 34),
                truncate(&item.artist, 22)
            )
        } else {
            truncate(&item.title, 46)
        };
        out.push_str(&format!(
            r##"<text x="0" y="{y}" fill="#e6e6ec" font-size="14">{rank}. {label}</text><text x="320" y="{y}" fill="#9d8df1" font-size="14" text-anchor="end">{plays} plays</text>"##,
            rank = index + 1,
            label = escape_html(&label),
            plays = item.plays,
        ));
    }
    out
}

pub fn render_recap_svg(snapshot: &RecapSnapshot) -> String {
    let label = escape_html(&period_label(snapshot));
    let top_artists = svg_list(&snapshot.top_artists, false);
    let top_tracks = svg_list(&snapshot.top_tracks, true);
    format!(
        r##"<svg xmlns="http://www.w3.org/2000/svg" width="820" height="460" viewBox="0 0 820 460" role="img" aria-label="Kopuz listening recap">
  <rect width="820" height="460" rx="24" fill="#0f0f14"/>
  <rect x="0" y="0" width="820" height="8" rx="4" fill="#8b5cf6"/>
  <text x="40" y="62" fill="#f5f5f7" font-size="28" font-weight="700" font-family="Arial, Helvetica, sans-serif">Kopuz Recap</text>
  <text x="40" y="90" fill="#a1a1ad" font-size="16" font-family="Arial, Helvetica, sans-serif">{label}</text>
  <g font-family="Arial, Helvetica, sans-serif">
    <rect x="40" y="116" width="175" height="76" rx="14" fill="#1a1a22"/>
    <text x="56" y="144" fill="#a1a1ad" font-size="13" font-family="Arial, Helvetica, sans-serif">Plays</text>
    <text x="56" y="174" fill="#f5f5f7" font-size="26" font-weight="700" font-family="Arial, Helvetica, sans-serif">{total_plays}</text>
    <rect x="227" y="116" width="175" height="76" rx="14" fill="#1a1a22"/>
    <text x="243" y="144" fill="#a1a1ad" font-size="13" font-family="Arial, Helvetica, sans-serif">Listening time</text>
    <text x="243" y="174" fill="#f5f5f7" font-size="26" font-weight="700" font-family="Arial, Helvetica, sans-serif">{duration}</text>
    <rect x="414" y="116" width="175" height="76" rx="14" fill="#1a1a22"/>
    <text x="430" y="144" fill="#a1a1ad" font-size="13" font-family="Arial, Helvetica, sans-serif">Artists</text>
    <text x="430" y="174" fill="#f5f5f7" font-size="26" font-weight="700" font-family="Arial, Helvetica, sans-serif">{unique_artists}</text>
    <rect x="601" y="116" width="179" height="76" rx="14" fill="#1a1a22"/>
    <text x="617" y="144" fill="#a1a1ad" font-size="13" font-family="Arial, Helvetica, sans-serif">Tracks</text>
    <text x="617" y="174" fill="#f5f5f7" font-size="26" font-weight="700" font-family="Arial, Helvetica, sans-serif">{unique_tracks}</text>
    <text x="40" y="236" fill="#f5f5f7" font-size="18" font-weight="700" font-family="Arial, Helvetica, sans-serif">Top artists</text>
    <g transform="translate(40, 272)">{top_artists}</g>
    <text x="430" y="236" fill="#f5f5f7" font-size="18" font-weight="700" font-family="Arial, Helvetica, sans-serif">Top tracks</text>
    <g transform="translate(430, 272)">{top_tracks}</g>
  </g>
</svg>"##,
        total_plays = snapshot.total_plays,
        duration = escape_html(&format_duration_ms(snapshot.total_ms)),
        unique_artists = snapshot.unique_artists,
        unique_tracks = snapshot.unique_tracks,
    )
}

fn html_list(items: &[TopItemSnapshot], include_artist: bool) -> String {
    if items.is_empty() {
        return r#"<p class="muted">No plays in this period.</p>"#.to_string();
    }
    let mut out = String::from("<ol class=\"items\">");
    for item in items {
        let primary = escape_html(&truncate(&item.title, 80));
        let secondary = if include_artist && !item.artist.is_empty() && item.artist != item.title {
            format!(
                " <span class=\"muted\">{}</span>",
                escape_html(&truncate(&item.artist, 80))
            )
        } else {
            String::new()
        };
        out.push_str(&format!(
            "<li><span class=\"item\">{primary}{secondary}</span><span class=\"plays\">{} plays</span></li>",
            item.plays
        ));
    }
    out.push_str("</ol>");
    out
}

pub fn render_recap_html(snapshot: &RecapSnapshot) -> String {
    let label = escape_html(&period_label(snapshot));
    let svg = render_recap_svg(snapshot);
    let disabled_note = if snapshot.enabled {
        ""
    } else {
        r#"<p class="muted">Listening stats are currently disabled for this profile.</p>"#
    };
    let top_artists = html_list(&snapshot.top_artists, false);
    let top_tracks = html_list(&snapshot.top_tracks, true);
    let top_albums = html_list(&snapshot.top_albums, true);
    format!(
        r##"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>{label} - Kopuz</title>
  <style>
    :root {{ color-scheme: dark; }}
    body {{ margin: 0; background: #08080b; color: #f5f5f7; font-family: system-ui, -apple-system, "Segoe UI", sans-serif; }}
    main {{ max-width: 860px; margin: 0 auto; padding: 32px 20px 56px; }}
    h1 {{ font-size: 30px; margin: 0 0 4px; }}
    h2 {{ font-size: 18px; margin: 28px 0 12px; }}
    .muted {{ color: #9c9ca8; }}
    .totals {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(140px, 1fr)); gap: 12px; margin: 20px 0 28px; }}
    .stat {{ background: #15151c; border-radius: 14px; padding: 14px 16px; }}
    .stat .value {{ font-size: 24px; font-weight: 700; margin-top: 4px; }}
    .card {{ border-radius: 20px; overflow: hidden; margin: 18px 0 8px; }}
    .card svg {{ display: block; width: 100%; height: auto; }}
    .items {{ list-style: none; margin: 0; padding: 0; }}
    .items li {{ display: flex; justify-content: space-between; gap: 16px; padding: 10px 0; border-bottom: 1px solid #1d1d26; }}
    .item {{ min-width: 0; overflow-wrap: anywhere; }}
    .plays {{ color: #b9a9ff; white-space: nowrap; }}
    footer {{ margin-top: 36px; color: #777783; font-size: 13px; }}
  </style>
</head>
<body>
  <main>
    <h1>{label}</h1>
    <p class="muted">{period_start} to {period_end} (UTC)</p>
    {disabled_note}
    <section class="totals">
      <div class="stat"><div class="muted">Plays</div><div class="value">{total_plays}</div></div>
      <div class="stat"><div class="muted">Listening time</div><div class="value">{duration}</div></div>
      <div class="stat"><div class="muted">Artists</div><div class="value">{unique_artists}</div></div>
      <div class="stat"><div class="muted">Tracks</div><div class="value">{unique_tracks}</div></div>
    </section>
    <div class="card">{svg}</div>
    <h2>Top artists</h2>
    {top_artists}
    <h2>Top tracks</h2>
    {top_tracks}
    <h2>Top albums</h2>
    {top_albums}
    <footer>Shared from Kopuz</footer>
  </main>
</body>
</html>"##,
        period_start = escape_html(&snapshot.period_start),
        period_end = escape_html(&snapshot.period_end),
        total_plays = snapshot.total_plays,
        duration = escape_html(&format_duration_ms(snapshot.total_ms)),
        unique_artists = snapshot.unique_artists,
        unique_tracks = snapshot.unique_tracks,
        top_artists = top_artists,
        top_tracks = top_tracks,
        top_albums = top_albums,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(iso: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(iso)
            .unwrap()
            .with_timezone(&Utc)
    }

    fn listen(source: &str, track_key: &str, title: &str, artist: &str) -> ListenInput {
        ListenInput {
            source: source.into(),
            track_key: track_key.into(),
            title: title.into(),
            artist: artist.into(),
            album: "Album".into(),
            duration_ms: 180_000,
            played_at_unix_ms: 1_700_000_000_000,
            recording_id: String::new(),
            isrc: String::new(),
            client_id: String::new(),
        }
    }

    #[test]
    fn month_bounds_respect_fixed_timezone_offsets() {
        let now = at("2026-06-15T12:00:00Z");
        let east = resolve_recap_period("month", "2026-01", 60, now).unwrap();
        assert_eq!(east.period, "month");
        assert_eq!(east.anchor, "2026-01");
        assert_eq!(east.start_rfc3339(), "2025-12-31T23:00:00Z");
        assert_eq!(east.end_rfc3339(), "2026-01-31T23:00:00Z");

        let west = resolve_recap_period("month", "2026-12", -300, now).unwrap();
        assert_eq!(west.start_rfc3339(), "2026-12-01T05:00:00Z");
        assert_eq!(west.end_rfc3339(), "2027-01-01T05:00:00Z");
    }

    #[test]
    fn year_bounds_respect_offset_and_half_open_end() {
        let now = at("2026-06-15T12:00:00Z");
        let year = resolve_recap_period("year", "2026", 120, now).unwrap();
        assert_eq!(year.anchor, "2026");
        assert_eq!(year.start_rfc3339(), "2025-12-31T22:00:00Z");
        assert_eq!(year.end_rfc3339(), "2026-12-31T22:00:00Z");
        assert_eq!(year.start, at("2025-12-31T22:00:00Z"));
        assert_eq!(year.end, at("2026-12-31T22:00:00Z"));
    }

    #[test]
    fn empty_anchors_use_local_time_in_the_supplied_offset() {
        // In UTC-5 this is still 2025-12-31, so the default period is December 2025.
        let now = at("2026-01-01T02:00:00Z");
        let month = resolve_recap_period("", "", -300, now).unwrap();
        assert_eq!(month.period, "month");
        assert_eq!(month.anchor, "2025-12");
        assert_eq!(month.start_rfc3339(), "2025-12-01T05:00:00Z");
        assert_eq!(month.end_rfc3339(), "2026-01-01T05:00:00Z");

        let year = resolve_recap_period("year", "", -300, now).unwrap();
        assert_eq!(year.anchor, "2025");
        assert_eq!(year.start_rfc3339(), "2025-01-01T05:00:00Z");
    }

    #[test]
    fn offsets_are_clamped_to_fourteen_hours() {
        let now = at("2026-06-15T12:00:00Z");
        let east = resolve_recap_period("month", "2026-06", 5000, now).unwrap();
        assert_eq!(east.utc_offset_minutes, 840);
        assert_eq!(east.start_rfc3339(), "2026-05-31T10:00:00Z");
        let west = resolve_recap_period("month", "2026-06", -5000, now).unwrap();
        assert_eq!(west.utc_offset_minutes, -840);
        assert_eq!(west.start_rfc3339(), "2026-06-01T14:00:00Z");
    }

    #[test]
    fn invalid_periods_and_anchors_are_rejected() {
        let now = at("2026-06-15T12:00:00Z");
        assert!(resolve_recap_period("week", "", 0, now).is_err());
        assert!(resolve_recap_period("month", "2026-13", 0, now).is_err());
        assert!(resolve_recap_period("month", "2026-1", 0, now).is_err());
        assert!(resolve_recap_period("month", "2026/01", 0, now).is_err());
        assert!(resolve_recap_period("year", "26", 0, now).is_err());
        assert!(resolve_recap_period("year", "0000", 0, now).is_err());
        assert!(resolve_recap_period("month", "2026-00", 0, now).is_err());
        assert_eq!(
            resolve_recap_period("month", "2026-01", 0, at("2020-01-01T00:00:00Z"))
                .unwrap()
                .start_rfc3339(),
            "2026-01-01T00:00:00Z"
        );
    }

    #[test]
    fn listen_validation_enforces_bounds() {
        let now_ms = 1_700_000_000_000i64;
        let valid = validate_listens(&[listen("spotify", "t1", "Title", "Artist")], now_ms)
            .expect("valid listen");
        assert_eq!(valid.len(), 1);
        assert_eq!(valid[0].duration_ms, 180_000);

        let empty_source = ListenInput {
            source: "   ".into(),
            ..listen("spotify", "t1", "Title", "Artist")
        };
        assert!(validate_listens(&[empty_source], now_ms).is_err());

        let long_title = ListenInput {
            title: "x".repeat(MAX_TITLE + 1),
            ..listen("spotify", "t1", "Title", "Artist")
        };
        assert!(validate_listens(&[long_title], now_ms).is_err());

        let zero_duration = ListenInput {
            duration_ms: 0,
            ..listen("spotify", "t1", "Title", "Artist")
        };
        assert!(validate_listens(&[zero_duration], now_ms).is_err());

        let long_duration = ListenInput {
            duration_ms: MAX_DURATION_MS + 1,
            ..listen("spotify", "t1", "Title", "Artist")
        };
        assert!(validate_listens(&[long_duration], now_ms).is_err());

        let epoch_zero = ListenInput {
            played_at_unix_ms: 0,
            ..listen("spotify", "t1", "Title", "Artist")
        };
        assert!(validate_listens(&[epoch_zero], now_ms).is_err());

        let future_ok = ListenInput {
            played_at_unix_ms: now_ms + MAX_FUTURE_SKEW_MS,
            ..listen("spotify", "t1", "Title", "Artist")
        };
        assert!(validate_listens(&[future_ok], now_ms).is_ok());

        let too_future = ListenInput {
            played_at_unix_ms: now_ms + MAX_FUTURE_SKEW_MS + 1,
            ..listen("spotify", "t1", "Title", "Artist")
        };
        assert!(validate_listens(&[too_future], now_ms).is_err());

        let batch = vec![listen("spotify", "t1", "Title", "Artist"); MAX_LISTENS_PER_REQUEST + 1];
        assert!(validate_listens(&batch, now_ms).is_err());
        let batch = vec![listen("spotify", "t1", "Title", "Artist"); MAX_LISTENS_PER_REQUEST];
        assert!(validate_listens(&batch, now_ms).is_ok());
    }

    #[test]
    fn html_and_svg_escape_untrusted_text() {
        let snapshot = RecapSnapshot {
            period: "month".into(),
            anchor: "2026-01".into(),
            period_start: "2026-01-01T00:00:00Z".into(),
            period_end: "2026-02-01T00:00:00Z".into(),
            total_plays: 3,
            total_ms: 540_000,
            unique_artists: 1,
            unique_tracks: 1,
            top_artists: vec![TopItemSnapshot {
                key: "a&b".into(),
                title: r#"A & "B" <script>alert('x')</script>"#.into(),
                artist: "A".into(),
                album: String::new(),
                plays: 3,
                total_ms: 540_000,
            }],
            top_tracks: vec![TopItemSnapshot {
                key: "t".into(),
                title: r#"<img src=x onerror="alert(1)">"#.into(),
                artist: "A & B".into(),
                album: r#""quoted""#.into(),
                plays: 3,
                total_ms: 540_000,
            }],
            top_albums: vec![],
            enabled: true,
            ..Default::default()
        };
        let svg = render_recap_svg(&snapshot);
        assert!(svg.contains("&lt;script&gt;alert(&#39;x&#39;)&lt;/script&gt;"));
        assert!(svg.contains("A &amp; B"));
        assert!(svg.contains("&lt;img src=x onerror=&quot;alert(1)&quot;&gt;"));
        assert!(!svg.contains("<script>"));
        assert!(!svg.contains("<img"));

        let html = render_recap_html(&snapshot);
        assert!(html.contains("&lt;script&gt;alert(&#39;x&#39;)&lt;/script&gt;"));
        assert!(html.contains("&lt;img src=x onerror=&quot;alert(1)&quot;&gt;"));
        assert!(!html.contains("<script>"));
        assert!(!html.contains("<img"));
        assert!(html.contains("<svg"));
    }
}
