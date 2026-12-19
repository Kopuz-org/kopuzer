//! Jam clock sync: estimates the hub's clock from ping round trips and projects playback onto it.

/// The offset from the lowest-latency sample wins, since queuing delay only ever inflates it.
#[derive(Debug, Default, Clone, Copy)]
pub struct ServerClock {
    best_rtt_ms: Option<i64>,
    offset_ms: i64,
}

impl ServerClock {
    pub fn record(
        &mut self,
        client_sent_ms: i64,
        server_received_ms: i64,
        server_sent_ms: i64,
        client_received_ms: i64,
    ) {
        let rtt = (client_received_ms - client_sent_ms) - (server_sent_ms - server_received_ms);
        let rtt = rtt.max(0);
        let offset =
            ((server_received_ms - client_sent_ms) + (server_sent_ms - client_received_ms)) / 2;
        if self.best_rtt_ms.is_none_or(|best| rtt <= best) {
            self.best_rtt_ms = Some(rtt);
            self.offset_ms = offset;
        }
    }

    pub fn synced(&self) -> bool {
        self.best_rtt_ms.is_some()
    }

    pub fn rtt_ms(&self) -> Option<i64> {
        self.best_rtt_ms
    }

    pub fn server_now(&self, client_now_ms: i64) -> i64 {
        client_now_ms + self.offset_ms
    }
}

/// Where the room's playhead is at `server_now_ms`, clamped to the track.
pub fn position_at(
    playing: bool,
    anchor_server_ms: i64,
    anchor_position_ms: u64,
    duration_ms: u64,
    server_now_ms: i64,
) -> u64 {
    let mut position = anchor_position_ms;
    if playing && anchor_server_ms > 0 {
        position += (server_now_ms - anchor_server_ms).max(0) as u64;
    }
    if duration_ms > 0 {
        position = position.min(duration_ms);
    }
    position
}

/// Local audio further than this from the room gets snapped back to it.
pub const DRIFT_TOLERANCE_MS: u64 = 750;

pub fn drifted(local_ms: u64, room_ms: u64) -> bool {
    local_ms.abs_diff(room_ms) > DRIFT_TOLERANCE_MS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_the_lowest_latency_offset() {
        let mut clock = ServerClock::default();
        assert!(!clock.synced());
        clock.record(1_000, 6_050, 6_050, 1_100);
        assert_eq!(clock.rtt_ms(), Some(100));
        assert_eq!(clock.server_now(2_000), 7_000);
        clock.record(2_000, 7_500, 7_500, 3_000);
        assert_eq!(clock.server_now(2_000), 7_000);
        clock.record(3_000, 8_010, 8_010, 3_020);
        assert_eq!(clock.rtt_ms(), Some(20));
        assert_eq!(clock.server_now(3_010), 8_010);
    }

    #[test]
    fn projects_a_playing_anchor() {
        assert_eq!(position_at(true, 10_000, 5_000, 0, 12_500), 7_500);
        assert_eq!(position_at(false, 10_000, 5_000, 0, 12_500), 5_000);
        assert_eq!(position_at(true, 10_000, 5_000, 6_000, 12_500), 6_000);
        assert_eq!(position_at(true, 10_000, 5_000, 0, 9_000), 5_000);
    }

    #[test]
    fn detects_drift() {
        assert!(!drifted(10_000, 10_700));
        assert!(drifted(10_000, 10_800));
    }
}
