use crate::models::NetworkAdapter;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct AutoTuneRecommendation {
    pub max_concurrency: u32,
    pub segments_per_file: u32,
    pub buffer_size_kb: u32,
    pub per_adapter_max_conns: HashMap<String, u32>,
    pub total_socket_budget: u32,
    pub profile_label: String,
}

struct TunerState {
    penalty_by_ip: HashMap<String, u32>,
    last_error_ts: HashMap<String, Instant>,
    clean_completions: HashMap<String, u32>,
    cooldown_until: HashMap<String, Instant>,
    aimd_bonus: HashMap<String, u32>,
    aimd_last_sample: HashMap<String, (Instant, f64, u32)>,
    aimd_saturated: HashMap<String, bool>,
    last_rec: Option<AutoTuneRecommendation>,
}

pub struct SmartAutoTuner {
    pub enabled: bool,
    state: Mutex<TunerState>,
}

impl SmartAutoTuner {
    const BURST_MAX_SOCKETS_PER_IP: u32 = 24;
    const MAX_AIMD_BONUS: u32 = 12;
    const AIMD_PROBE_INTERVAL_SECS: f64 = 4.0;
    const MIN_SOCKETS_PER_IP: u32 = 1;
    const MAX_PENALTY: u32 = 10;

    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
            state: Mutex::new(TunerState {
                penalty_by_ip: HashMap::new(),
                last_error_ts: HashMap::new(),
                clean_completions: HashMap::new(),
                cooldown_until: HashMap::new(),
                aimd_bonus: HashMap::new(),
                aimd_last_sample: HashMap::new(),
                aimd_saturated: HashMap::new(),
                last_rec: None,
            }),
        }
    }

    pub fn register_cooldown(&self, ip: Option<&str>, seconds: f64) {
        let Some(ip) = ip else { return };
        if seconds <= 0.0 {
            return;
        }
        let now = Instant::now();
        let until = now + Duration::from_secs_f64(seconds.min(120.0));
        let mut st = self.state.lock();
        let prev = st.cooldown_until.get(ip).copied().unwrap_or(now);
        st.cooldown_until.insert(ip.to_string(), prev.max(until));
    }

    pub fn get_cooldown_remaining(&self, ip: Option<&str>) -> f64 {
        let Some(ip) = ip else { return 0.0 };
        let st = self.state.lock();
        let Some(&until) = st.cooldown_until.get(ip) else {
            return 0.0;
        };
        let now = Instant::now();
        if until > now {
            (until - now).as_secs_f64()
        } else {
            0.0
        }
    }

    pub fn record_stream_error(&self, ip: Option<&str>, msg: &str) {
        let Some(ip) = ip else { return };
        let lower = msg.to_lowercase();
        let pressure = ["56", "reset", "truncated", "429", "503", "timeout", "stalled", "closed", "http 200"]
            .iter()
            .any(|sig| lower.contains(sig));
        let step = if pressure { 2 } else { 1 };
        let mut st = self.state.lock();
        let cur = *st.penalty_by_ip.get(ip).unwrap_or(&0);
        st.penalty_by_ip.insert(ip.to_string(), (cur + step).min(Self::MAX_PENALTY));
        st.last_error_ts.insert(ip.to_string(), Instant::now());
        st.clean_completions.insert(ip.to_string(), 0);
        // AIMD Multiplicative Decrease on socket pressure / errors
        if let Some(b) = st.aimd_bonus.get_mut(ip) {
            *b /= 2;
        }
        st.aimd_saturated.insert(ip.to_string(), true);
    }

    pub fn penalty_for(&self, ip: Option<&str>) -> u32 {
        let Some(ip) = ip else { return 0 };
        *self.state.lock().penalty_by_ip.get(ip).unwrap_or(&0)
    }

    pub fn record_stream_success(&self, ip: Option<&str>) {
        let Some(ip) = ip else { return };
        let mut st = self.state.lock();
        let should_dec = {
            let cnt = st.clean_completions.entry(ip.to_string()).or_insert(0);
            *cnt += 1;
            *cnt >= 3
        };
        if should_dec {
            let mut reset = false;
            if let Some(p) = st.penalty_by_ip.get_mut(ip) {
                if *p > 0 {
                    *p -= 1;
                    reset = true;
                }
            }
            if reset {
                st.clean_completions.insert(ip.to_string(), 0);
            }
        }
    }

    fn adapter_speed_mbps(ad: &NetworkAdapter) -> f64 {
        let best = if ad.ewma_speed_bytes > 65536.0 {
            ad.ewma_speed_bytes
        } else {
            ad.ewma_speed_bytes.max(ad.current_speed_bytes)
        };
        best / (1024.0 * 1024.0)
    }

    pub fn evaluate(&self, adapters: &[NetworkAdapter]) -> AutoTuneRecommendation {
        let active: Vec<&NetworkAdapter> = adapters
            .iter()
            .filter(|a| a.is_enabled && a.is_up)
            .collect();

        let mut st = self.state.lock();
        if active.is_empty() {
            let rec = AutoTuneRecommendation {
                max_concurrency: 1,
                segments_per_file: 1,
                buffer_size_kb: 256,
                per_adapter_max_conns: HashMap::new(),
                total_socket_budget: 1,
                profile_label: "Standby (No Active Adapter)".to_string(),
            };
            st.last_rec = Some(rec.clone());
            return rec;
        }

        let now = Instant::now();
        let mut caps = HashMap::new();
        let mut total_sockets = 0u32;
        let mut total_speed = 0.0f64;

        let fastest_mbps = active
            .iter()
            .map(|a| Self::adapter_speed_mbps(a))
            .fold(0.0_f64, f64::max);
        let mut fast_count = 0usize;

        for ad in &active {
            let ip = &ad.ip_address;
            let speed = Self::adapter_speed_mbps(ad);
            let is_ultra_slow = fastest_mbps >= 2.0 && speed > 0.0 && speed < fastest_mbps * 0.10;
            // Clean connections below saturation scale up rather than down so per-stream-throttled
            // CDNs (e.g. 0.5 MB/s/conn) aggregate across multiple sockets unless Reset-Guard intervenes.
            let target = if is_ultra_slow {
                1
            } else if speed <= 0.1 {
                if active.len() == 1 { 8 } else { 4 }
            } else if speed < 20.0 {
                if active.len() == 1 { 12 } else { 6 }
            } else if speed < 45.0 {
                if active.len() == 1 { 14 } else { 8 }
            } else {
                Self::BURST_MAX_SOCKETS_PER_IP
            };

            let mut penalty = *st.penalty_by_ip.get(ip).unwrap_or(&0);
            if penalty > 0 {
                if let Some(&last_err) = st.last_error_ts.get(ip) {
                    if now.duration_since(last_err).as_secs_f64() > 20.0 {
                        penalty -= 1;
                        st.penalty_by_ip.insert(ip.clone(), penalty);
                        st.last_error_ts.insert(ip.clone(), now);
                    }
                }
            }

            // AIMD Marginal-Gain Controller: probe higher socket counts (+2 every 4s) while
            // aggregate speed scales >= 10% and no Reset-Guard errors occur; freeze at plateau knee.
            let mut bonus = *st.aimd_bonus.get(ip).unwrap_or(&0);
            if !is_ultra_slow && penalty == 0 && speed > 0.2 {
                let saturated = *st.aimd_saturated.get(ip).unwrap_or(&false);
                if !saturated && ad.active_connections >= ad.max_concurrency_cap.saturating_sub(2).max(1) {
                    match st.aimd_last_sample.get(ip).copied() {
                        Some((last_ts, prev_speed, prev_bonus))
                            if now.duration_since(last_ts).as_secs_f64() >= Self::AIMD_PROBE_INTERVAL_SECS =>
                        {
                            if prev_bonus == bonus {
                                if bonus == 0 || speed >= prev_speed * 1.10 {
                                    bonus = (bonus + 2).min(Self::MAX_AIMD_BONUS);
                                    st.aimd_bonus.insert(ip.clone(), bonus);
                                    st.aimd_last_sample.insert(ip.clone(), (now, speed, bonus));
                                } else {
                                    bonus = bonus.saturating_sub(2);
                                    st.aimd_bonus.insert(ip.clone(), bonus);
                                    st.aimd_saturated.insert(ip.clone(), true);
                                    st.aimd_last_sample.insert(ip.clone(), (now, speed, bonus));
                                }
                            } else {
                                st.aimd_last_sample.insert(ip.clone(), (now, speed, bonus));
                            }
                        }
                        None => {
                            st.aimd_last_sample.insert(ip.clone(), (now, speed, bonus));
                        }
                        _ => {}
                    }
                }
            } else if speed <= 0.1 {
                st.aimd_saturated.insert(ip.clone(), false);
            }

            let effective_target = (target + if is_ultra_slow || penalty > 0 { 0 } else { bonus })
                .min(Self::BURST_MAX_SOCKETS_PER_IP);
            let cap = effective_target.saturating_sub(penalty).max(Self::MIN_SOCKETS_PER_IP);
            caps.insert(ip.clone(), cap);
            if !is_ultra_slow {
                total_sockets += cap;
                fast_count += 1;
            }
            total_speed += speed;
        }

        let fast_nets = fast_count.max(1) as u32;
        let (concurrency, segments) = if total_sockets <= 2 {
            (1, total_sockets.max(1))
        } else if total_sockets <= 4 {
            (2, 2)
        } else if total_sockets <= 6 {
            (2, fast_nets.clamp(2, 3))
        } else if total_sockets <= 10 {
            let segs = if fast_nets >= 2 { fast_nets.clamp(2, 4) } else { 4 };
            let conc = (total_sockets / segs).clamp(2, 5);
            (conc, segs)
        } else {
            let segs = if fast_nets >= 2 { fast_nets.clamp(2, 4) } else { 4 };
            let conc = (total_sockets / segs).clamp(2, 6);
            (conc, segs)
        };

        let buffer_kb = if total_speed >= 80.0 {
            2048
        } else if total_speed >= 25.0 {
            1024
        } else if total_speed >= 8.0 {
            512
        } else {
            256
        };

        let has_penalties = st.penalty_by_ip.values().any(|&v| v > 0);
        let net_desc = format!("{} net{}", active.len(), if active.len() > 1 { "s" } else { "" });
        let speed_desc = if total_speed > 0.1 {
            format!("{total_speed:.1} MB/s")
        } else {
            "probing".to_string()
        };
        let guard = if has_penalties { " · Reset-Guard" } else { "" };

        let rec = AutoTuneRecommendation {
            max_concurrency: concurrency,
            segments_per_file: segments,
            buffer_size_kb: buffer_kb,
            per_adapter_max_conns: caps,
            total_socket_budget: total_sockets,
            profile_label: format!(
                "Auto: {concurrency} files × {segments} segs ({net_desc}, {speed_desc}){guard}"
            ),
        };
        st.last_rec = Some(rec.clone());
        rec
    }

    pub fn last_profile_label(&self) -> Option<String> {
        self.state
            .lock()
            .last_rec
            .as_ref()
            .map(|r| r.profile_label.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_resolve_cooldown_does_not_crush_stream_caps() {
        let tuner = SmartAutoTuner::new(true);
        tuner.register_cooldown(Some("172.39.2.179"), 45.0);
        let mk = |ip: &str, mbps: f64| NetworkAdapter {
            name: ip.to_string(),
            ip_address: ip.to_string(),
            is_up: true,
            has_gateway: true,
            speed_mbps: 1000,
            friendly_type: "Test".to_string(),
            is_enabled: true,
            current_speed_bytes: mbps * 1024.0 * 1024.0,
            ewma_speed_bytes: mbps * 1024.0 * 1024.0,
            active_connections: 0,
            max_concurrency_cap: 3,
            allocated_slots: 3,
            bandwidth_share_pct: 0.0,
        };
        let rec = tuner.evaluate(&[
            mk("172.39.2.179", 19.0),
            mk("10.215.196.88", 19.0),
            mk("10.31.190.159", 0.5),
        ]);
        assert!(*rec.per_adapter_max_conns.get("172.39.2.179").unwrap() >= 3);
        assert_eq!(*rec.per_adapter_max_conns.get("10.31.190.159").unwrap(), 1);
        assert_eq!(rec.segments_per_file, 2);
        assert!(rec.max_concurrency >= 2);
    }

    #[test]
    fn test_solo_clean_slow_adapter_scales_up_unless_penalized() {
        let tuner = SmartAutoTuner::new(true);
        let mk = |ip: &str, mbps: f64| NetworkAdapter {
            name: ip.to_string(),
            ip_address: ip.to_string(),
            is_up: true,
            has_gateway: true,
            speed_mbps: 433,
            friendly_type: "Wi-Fi".to_string(),
            is_enabled: true,
            current_speed_bytes: mbps * 1024.0 * 1024.0,
            ewma_speed_bytes: mbps * 1024.0 * 1024.0,
            active_connections: 0,
            max_concurrency_cap: 3,
            allocated_slots: 3,
            bandwidth_share_pct: 100.0,
        };

        // Per-connection-throttled CDN (~0.9 MB/s total cleanly) must scale UP sockets instead of dropping to 2
        let rec = tuner.evaluate(&[mk("10.19.27.236", 0.9)]);
        assert_eq!(*rec.per_adapter_max_conns.get("10.19.27.236").unwrap(), 12);
        assert!(rec.total_socket_budget >= 12);
        assert!(rec.max_concurrency >= 2);
        assert!(rec.segments_per_file >= 3);

        // Actual stream errors must dial sockets down via Reset-Guard
        for _ in 0..5 {
            tuner.record_stream_error(Some("10.19.27.236"), "HTTP 429 reset");
        }
        let penalized = tuner.evaluate(&[mk("10.19.27.236", 0.9)]);
        assert_eq!(*penalized.per_adapter_max_conns.get("10.19.27.236").unwrap(), 2);
    }

    #[test]
    fn test_aimd_marginal_gain_ramps_and_freezes_on_plateau() {
        let tuner = SmartAutoTuner::new(true);
        let mk = |mbps: f64, active: u32, cap: u32| NetworkAdapter {
            name: "Wi-Fi".to_string(),
            ip_address: "10.19.27.236".to_string(),
            is_up: true,
            has_gateway: true,
            speed_mbps: 433,
            friendly_type: "Wi-Fi".to_string(),
            is_enabled: true,
            current_speed_bytes: mbps * 1024.0 * 1024.0,
            ewma_speed_bytes: mbps * 1024.0 * 1024.0,
            active_connections: active,
            max_concurrency_cap: cap,
            allocated_slots: cap,
            bandwidth_share_pct: 100.0,
        };

        // Initial sample sets baseline
        let r0 = tuner.evaluate(&[mk(5.0, 12, 12)]);
        assert_eq!(*r0.per_adapter_max_conns.get("10.19.27.236").unwrap(), 12);

        // Simulate 5s elapsed with >10% throughput gain -> ramps to 14
        {
            let mut st = tuner.state.lock();
            if let Some(entry) = st.aimd_last_sample.get_mut("10.19.27.236") {
                entry.0 = Instant::now() - Duration::from_secs(5);
            }
        }
        let r1 = tuner.evaluate(&[mk(5.7, 12, 12)]);
        assert_eq!(*r1.per_adapter_max_conns.get("10.19.27.236").unwrap(), 14);

        // Simulate 5s elapsed with <1% gain (saturated plateau) -> steps back to 12 & marks saturated
        {
            let mut st = tuner.state.lock();
            if let Some(entry) = st.aimd_last_sample.get_mut("10.19.27.236") {
                entry.0 = Instant::now() - Duration::from_secs(5);
            }
        }
        let r2 = tuner.evaluate(&[mk(5.72, 14, 14)]);
        assert_eq!(*r2.per_adapter_max_conns.get("10.19.27.236").unwrap(), 12);
        assert_eq!(*tuner.state.lock().aimd_saturated.get("10.19.27.236").unwrap(), true);
    }
}
