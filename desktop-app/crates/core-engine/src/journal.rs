use std::cmp::{max, min};

/// Maintains an exact, coalesced set of downloaded byte intervals [start, end] (inclusive).
#[derive(Debug, Clone)]
pub struct IntervalJournal {
    pub file_size: u64,
    pub intervals: Vec<(u64, u64)>,
}

impl IntervalJournal {
    pub fn new(file_size: u64) -> Self {
        Self {
            file_size,
            intervals: Vec::new(),
        }
    }

    pub fn from_intervals(file_size: u64, intervals: Vec<(u64, u64)>) -> Self {
        let mut j = Self::new(file_size);
        for (s, e) in intervals {
            j.add_range(s, e);
        }
        j
    }

    pub fn add_range(&mut self, start: u64, end: u64) {
        if self.file_size == 0 {
            return;
        }
        let mut s = start;
        let mut e = min(self.file_size - 1, end);
        if s > e {
            return;
        }

        // O(1) in-place fast path for sequential appends and extensions at the tail
        if let Some(last) = self.intervals.last_mut() {
            if last.1.saturating_add(1) < s {
                self.intervals.push((s, e));
                return;
            } else if s >= last.0 {
                last.1 = max(last.1, e);
                return;
            }
        }

        let mut merged = Vec::with_capacity(self.intervals.len() + 1);
        let mut inserted = false;

        for &(cur_s, cur_e) in &self.intervals {
            if cur_e.saturating_add(1) < s {
                merged.push((cur_s, cur_e));
            } else if e.saturating_add(1) < cur_s {
                if !inserted {
                    merged.push((s, e));
                    inserted = true;
                }
                merged.push((cur_s, cur_e));
            } else {
                s = min(s, cur_s);
                e = max(e, cur_e);
            }
        }

        if !inserted {
            merged.push((s, e));
        }
        self.intervals = merged;
    }

    pub fn total_downloaded(&self) -> u64 {
        self.intervals.iter().map(|&(s, e)| e - s + 1).sum()
    }

    pub fn is_complete(&self) -> bool {
        self.file_size > 0
            && self.intervals.len() == 1
            && self.intervals[0] == (0, self.file_size - 1)
    }

    pub fn missing_ranges(&self) -> Vec<(u64, u64)> {
        if self.file_size == 0 {
            return Vec::new();
        }
        let mut holes = Vec::new();
        let mut cursor = 0u64;
        for &(s, e) in &self.intervals {
            if cursor < s {
                holes.push((cursor, s - 1));
            }
            cursor = max(cursor, e.saturating_add(1));
        }
        if cursor < self.file_size {
            holes.push((cursor, self.file_size - 1));
        }
        holes
    }

    pub fn plan_hole_slices(&self, max_slices: usize) -> Vec<(u64, u64)> {
        let holes = self.missing_ranges();
        if holes.is_empty() {
            return Vec::new();
        }
        let max_slices = max(1, max_slices);
        let total_missing: u64 = holes.iter().map(|&(s, e)| e - s + 1).sum();
        let min_chunk = 256 * 1024u64;
        let target_chunk = max(
            min_chunk,
            total_missing.div_ceil(max_slices as u64),
        );

        let mut slices = Vec::new();
        for (h_start, h_end) in holes {
            let mut cur = h_start;
            while cur <= h_end {
                if slices.len() >= max_slices - 1 {
                    slices.push((cur, h_end));
                    break;
                }
                let mut nxt_end = min(h_end, cur + target_chunk - 1);
                if h_end - nxt_end < min_chunk {
                    nxt_end = h_end;
                }
                slices.push((cur, nxt_end));
                cur = nxt_end + 1;
            }
        }
        slices
    }

    /// Plans hole slices proportionally to per-adapter throughput weights.
    pub fn plan_weighted_hole_slices(&self, weights: &[f64]) -> Vec<(u64, u64)> {
        if weights.len() <= 1 {
            return self.plan_hole_slices(weights.len().max(1));
        }
        let holes = self.missing_ranges();
        if holes.is_empty() {
            return Vec::new();
        }
        let total_missing: u64 = holes.iter().map(|&(s, e)| e - s + 1).sum();
        let min_chunk = 256 * 1024u64;
        if total_missing < min_chunk * (weights.len() as u64) {
            return self.plan_hole_slices(weights.len());
        }

        let safe_weights: Vec<f64> = weights.iter().map(|&w| w.max(1.0)).collect();
        let sum_w: f64 = safe_weights.iter().sum();
        let mut budgets: Vec<u64> = Vec::with_capacity(safe_weights.len());
        let mut assigned = 0u64;
        for (i, &w) in safe_weights.iter().enumerate() {
            if i + 1 == safe_weights.len() {
                budgets.push(total_missing.saturating_sub(assigned).max(1));
            } else {
                let b = ((total_missing as f64) * (w / sum_w)).round() as u64;
                let max_allow = total_missing.saturating_sub(assigned).saturating_sub((safe_weights.len() - 1 - i) as u64);
                let b_clamped = b.clamp(min_chunk.min(max_allow.max(1)), max_allow.max(1));
                budgets.push(b_clamped);
                assigned += b_clamped;
            }
        }

        let mut slices = Vec::new();
        let mut b_idx = 0usize;
        let mut b_rem = budgets[0];

        for (h_start, h_end) in holes {
            let mut cur = h_start;
            while cur <= h_end {
                let hole_rem = h_end - cur + 1;
                if b_idx + 1 >= budgets.len() || hole_rem <= b_rem {
                    slices.push((cur, h_end));
                    b_rem = b_rem.saturating_sub(hole_rem);
                    if b_rem == 0 && b_idx + 1 < budgets.len() {
                        b_idx += 1;
                        b_rem = budgets[b_idx];
                    }
                    break;
                } else {
                    let seg_end = cur + b_rem - 1;
                    slices.push((cur, seg_end));
                    cur = seg_end + 1;
                    b_idx += 1;
                    b_rem = budgets[b_idx];
                }
            }
        }
        slices
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_coalesce_and_holes() {
        let mut j = IntervalJournal::new(1000);
        j.add_range(0, 99);
        j.add_range(100, 199);
        j.add_range(500, 599);
        assert_eq!(j.intervals, vec![(0, 199), (500, 599)]);
        assert_eq!(j.total_downloaded(), 300);
        assert_eq!(j.missing_ranges(), vec![(200, 499), (600, 999)]);
        assert!(!j.is_complete());

        j.add_range(200, 499);
        j.add_range(600, 999);
        assert!(j.is_complete());
    }

    #[test]
    fn test_weighted_hole_slices_full_coverage() {
        let size = 100 * 1024 * 1024;
        let j = IntervalJournal::new(size);
        let slices = j.plan_weighted_hole_slices(&[19.0, 1.0]);
        assert_eq!(slices.len(), 2);
        assert_eq!(slices[0].0, 0);
        assert_eq!(slices[0].1 + 1, slices[1].0);
        assert_eq!(slices[1].1, size - 1);
        let len0 = slices[0].1 - slices[0].0 + 1;
        let len1 = slices[1].1 - slices[1].0 + 1;
        assert!(len0 > len1 * 10);
    }

    #[test]
    fn test_tail_append_fast_path_coalesces_seamlessly() {
        let mut j = IntervalJournal::new(10000);
        j.add_range(0, 999);
        j.add_range(1000, 1999); // contiguous tail extend
        j.add_range(3000, 3999); // disjoint tail append
        j.add_range(3500, 4499); // overlapping tail extend
        assert_eq!(j.intervals, vec![(0, 1999), (3000, 4499)]);
        j.add_range(2000, 2999); // bridge gap cleanly
        assert_eq!(j.intervals, vec![(0, 4499)]);
    }
}
