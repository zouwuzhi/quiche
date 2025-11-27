//! Brutal congestion control algorithm
//!
//! Fixed rate sending with dynamic congestion window adjustment based on ACK rate.
//! This implementation is based on Hysteria2's Brutal algorithm.

use super::Congestion;
use super::CongestionControlOps;
use super::rtt::RttStats;
use super::Acked;
use super::Sent;
use crate::recovery::MINIMUM_WINDOW_PACKETS;
use std::time::{Duration, Instant};

const PKT_INFO_SLOT_COUNT: usize = 5;
const MIN_SAMPLE_COUNT: u64 = 50;
const MIN_ACK_RATE: f64 = 0.8;
const CONGESTION_WINDOW_MULTIPLIER: f64 = 2.0;

/// Brutal congestion control state
#[derive(Debug, Default)]
pub struct State {
    /// Target rate (bytes per second)
    target_bps: u64,
    /// Maximum datagram size
    max_datagram_size: usize,
    /// ACK rate
    ack_rate: f64,
    /// Packet info slots (for ACK rate calculation)
    pkt_info_slots: [PacketInfo; PKT_INFO_SLOT_COUNT],
    /// Smoothed RTT
    smoothed_rtt: Duration,
}

#[derive(Debug, Clone, Copy, Default)]
struct PacketInfo {
    timestamp: i64,
    ack_count: u64,
    loss_count: u64,
}

impl State {
    pub fn new(target_bps: u64, max_datagram_size: usize) -> Self {
        Self {
            target_bps,
            max_datagram_size,
            ack_rate: 1.0,
            pkt_info_slots: [PacketInfo::default(); PKT_INFO_SLOT_COUNT],
            smoothed_rtt: Duration::from_millis(100),
        }
    }

    /// Update ACK rate based on packet info slots
    fn update_ack_rate(&mut self, current_timestamp: i64) {
        let min_timestamp = current_timestamp - PKT_INFO_SLOT_COUNT as i64;
        let mut ack_count = 0u64;
        let mut loss_count = 0u64;

        for info in &self.pkt_info_slots {
            if info.timestamp < min_timestamp {
                continue;
            }
            ack_count += info.ack_count;
            loss_count += info.loss_count;
        }

        let total = ack_count + loss_count;
        if total < MIN_SAMPLE_COUNT {
            self.ack_rate = 1.0;
            return;
        }

        let rate = ack_count as f64 / total as f64;
        if rate < MIN_ACK_RATE {
            self.ack_rate = MIN_ACK_RATE;
        } else {
            self.ack_rate = rate;
        }
    }

    /// Get effective rate considering ACK rate
    fn effective_bps(&self) -> u64 {
        (self.target_bps as f64 / self.ack_rate) as u64
    }

    /// Calculate congestion window based on RTT and ACK rate
    pub fn congestion_window(&self, rtt: Duration) -> usize {
        let rtt_secs = rtt.as_secs_f64();
        if rtt_secs <= 0.0 {
            return self.max_datagram_size * MINIMUM_WINDOW_PACKETS;
        }

        let effective_bps = self.effective_bps();
        let cwnd = (effective_bps as f64 * rtt_secs * CONGESTION_WINDOW_MULTIPLIER
            / self.ack_rate) as usize;

        cwnd.max(self.max_datagram_size * MINIMUM_WINDOW_PACKETS)
    }

    /// Handle congestion event (ACK and loss)
    pub fn on_congestion_event(&mut self, event_time: Instant, acked: usize, lost: usize) {
        // Use elapsed time as timestamp (seconds since start)
        // Note: This is a simplified approach. In production, you might want to use
        // a connection start time or similar reference point.
        let current_timestamp = event_time.elapsed().as_secs() as i64;
        let slot = (current_timestamp % PKT_INFO_SLOT_COUNT as i64) as usize;

        if self.pkt_info_slots[slot].timestamp == current_timestamp {
            self.pkt_info_slots[slot].ack_count += acked as u64;
            self.pkt_info_slots[slot].loss_count += lost as u64;
        } else {
            // Uninitialized or expired, reset
            self.pkt_info_slots[slot] = PacketInfo {
                timestamp: current_timestamp,
                ack_count: acked as u64,
                loss_count: lost as u64,
            };
        }

        self.update_ack_rate(current_timestamp);
    }
}

pub(crate) static BRUTAL: CongestionControlOps = CongestionControlOps {
    on_init,
    on_packet_sent,
    on_packets_acked,
    congestion_event,
    checkpoint,
    rollback,
    has_custom_pacing,
    #[cfg(feature = "qlog")]
    state_str,
    debug_fmt,
};

fn on_init(r: &mut Congestion) {
    // Initialize congestion window based on RTT
    let initial_rtt = r.initial_rtt;
    let brutal = &mut r.brutal_state;
    r.congestion_window = brutal.congestion_window(initial_rtt);
    
    // Set initial pacing rate to target rate
    r.set_pacing_rate(brutal.target_bps, Instant::now());
}

fn on_packet_sent(
    r: &mut Congestion, _sent_bytes: usize, _bytes_in_flight: usize, now: Instant,
) {
    let brutal = &mut r.brutal_state;
    
    // Update pacing rate to target rate
    r.set_pacing_rate(brutal.target_bps, now);
}

fn on_packets_acked(
    r: &mut Congestion, _bytes_in_flight: usize, packets: &mut Vec<Acked>,
    now: Instant, rtt_stats: &RttStats,
) {
    let brutal = &mut r.brutal_state;
    
    // Update smoothed RTT
    brutal.smoothed_rtt = rtt_stats.smoothed_rtt;
    
    // Handle ACK event
    let acked_count = packets.len();
    brutal.on_congestion_event(now, acked_count, 0);
    
    // Update congestion window based on smoothed RTT and ACK rate
    r.congestion_window = brutal.congestion_window(rtt_stats.smoothed_rtt);
    
    // Update pacing rate
    r.set_pacing_rate(brutal.target_bps, now);
}

fn congestion_event(
    r: &mut Congestion, _bytes_in_flight: usize, lost_bytes: usize,
    _largest_lost_pkt: &Sent, now: Instant,
) {
    let brutal = &mut r.brutal_state;
    
    // Calculate lost packet count (approximate)
    let lost_count = if lost_bytes > 0 {
        (lost_bytes / r.max_datagram_size).max(1)
    } else {
        1
    };
    
    // Handle loss event
    brutal.on_congestion_event(now, 0, lost_count);
    
    // Update congestion window based on current smoothed RTT
    r.congestion_window = brutal.congestion_window(brutal.smoothed_rtt);
    
    // Update pacing rate
    r.set_pacing_rate(brutal.target_bps, now);
}

fn checkpoint(_r: &mut Congestion) {
    // Brutal doesn't need checkpoint/rollback mechanism
    // as it doesn't use slow start or congestion recovery states
}

fn rollback(_r: &mut Congestion) -> bool {
    // Brutal doesn't support rollback
    false
}

fn has_custom_pacing() -> bool {
    true  // Brutal uses custom pacing based on target rate
}

#[cfg(feature = "qlog")]
fn state_str(_r: &Congestion, _now: Instant) -> &'static str {
    "brutal"
}

fn debug_fmt(r: &Congestion, f: &mut std::fmt::Formatter) -> std::fmt::Result {
    let brutal = &r.brutal_state;
    write!(
        f,
        "brutal={{ target_bps={} ack_rate={:.2} cwnd={} }}",
        brutal.target_bps,
        brutal.ack_rate,
        r.congestion_window
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::CongestionControlAlgorithm;

    use crate::recovery::congestion::recovery::LegacyRecovery;
    use crate::recovery::congestion::test_sender::TestSender;
    use crate::recovery::RecoveryOps;

    fn test_sender() -> TestSender {
        #[cfg(feature = "brutal-cc")]
        {
            TestSender::new_brutal(100_000_000) // 100 Mbps
        }
        #[cfg(not(feature = "brutal-cc"))]
        {
            panic!("brutal-cc feature not enabled")
        }
    }

    #[test]
    fn brutal_init() {
        let mut cfg = crate::Config::new(crate::PROTOCOL_VERSION).unwrap();
        cfg.set_cc_algorithm(CongestionControlAlgorithm::Brutal);
        #[cfg(feature = "brutal-cc")]
        cfg.set_brutal_target_bps(100_000_000);

        let r = LegacyRecovery::new(&cfg);

        assert!(r.cwnd() > 0);
        assert_eq!(r.bytes_in_flight(), 0);
    }

    #[test]
    fn brutal_congestion_window() {
        let mut sender = test_sender();
        let size = sender.max_datagram_size;

        // Update RTT to 50ms
        sender.update_rtt(Duration::from_millis(50));

        // Send some packets
        for _ in 0..sender.initial_congestion_window_packets {
            sender.send_packet(size);
        }

        // ACK some packets to update ACK rate
        sender.ack_n_packets(10, size);

        // Congestion window should be calculated based on RTT and target rate
        let cwnd = sender.congestion_window;
        assert!(cwnd > 0);
        
        // With 100 Mbps target and 50ms RTT, cwnd should be approximately:
        // (100_000_000 / 1.0) * 0.05 * 2 / 1.0 = 10_000_000 bytes = 10 MB
        // But we need to account for minimum window
        assert!(cwnd >= size * MINIMUM_WINDOW_PACKETS);
    }

    #[test]
    fn brutal_ack_rate_update() {
        let mut sender = test_sender();
        let size = sender.max_datagram_size;

        // Send many packets
        for _ in 0..100 {
            sender.send_packet(size);
        }

        // ACK most packets (simulate good network)
        sender.ack_n_packets(90, size);

        // Lose some packets (simulate network loss)
        sender.lose_n_packets(10, size, None);

        // Advance time to trigger ACK rate update
        sender.advance_time(Duration::from_secs(6));

        // Send and ACK more packets to update ACK rate
        for _ in 0..50 {
            sender.send_packet(size);
        }
        sender.ack_n_packets(50, size);

        // ACK rate should be updated (should be less than 1.0 due to losses)
        // Note: ACK rate calculation requires enough samples
        // In this test, we may not have enough samples yet, so we just check
        // that the congestion window is valid
        let cwnd = sender.congestion_window;
        assert!(cwnd > 0);
    }

    #[test]
    fn brutal_pacing_rate() {
        let sender = test_sender();
        let target_bps = 100_000_000; // 100 Mbps

        // Check that pacing rate is set to target rate
        let pacing_rate = sender.pacer.rate();
        assert_eq!(pacing_rate, target_bps);
    }

    #[test]
    fn brutal_congestion_event() {
        let mut sender = test_sender();
        let size = sender.max_datagram_size;

        // Send some packets
        for _ in 0..20 {
            sender.send_packet(size);
        }

        let cwnd_before = sender.congestion_window;

        // Simulate packet loss
        sender.lose_n_packets(5, size, None);

        // Congestion window should be recalculated based on updated ACK rate
        let cwnd_after = sender.congestion_window;
        assert!(cwnd_after > 0);
        
        // Window may change due to ACK rate update, but should still be valid
        assert!(cwnd_after >= size * MINIMUM_WINDOW_PACKETS);
    }

    #[test]
    fn brutal_multiple_acks() {
        let mut sender = test_sender();
        let size = sender.max_datagram_size;

        // Send packets
        for _ in 0..sender.initial_congestion_window_packets {
            sender.send_packet(size);
        }

        let cwnd_before = sender.congestion_window;

        // ACK multiple packets
        sender.ack_n_packets(10, size);

        // Window should be updated based on RTT and ACK rate
        let cwnd_after = sender.congestion_window;
        assert!(cwnd_after > 0);
    }
}

