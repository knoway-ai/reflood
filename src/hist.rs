use std::cmp::Ordering;
use std::collections::BTreeMap;

use crate::report::MetricStat;

const KEPT_BITS: u32 = 12;
const SHIFT: u32 = 52 - KEPT_BITS;
const SIGN: u64 = 1 << 63;

#[derive(Debug, Clone)]
pub struct Hist {
    buckets: BTreeMap<u32, u64>,
    count: u64,
    min: f64,
    max: f64,
    /// It starts at -0.0, like a plain `f64` sum, so all -0.0 samples sum to -0.0.
    sum: f64,
    carry: f64,
}

impl Default for Hist {
    fn default() -> Self {
        Self::new()
    }
}

fn canonical(v: f64) -> f64 {
    match (v.is_nan(), v.is_sign_negative()) {
        (false, _) => v,
        (true, false) => f64::NAN,
        (true, true) => -f64::NAN,
    }
}

fn ordered(v: f64) -> u64 {
    let bits = v.to_bits();
    if bits & SIGN == 0 { bits | SIGN } else { !bits }
}

fn key_of(v: f64) -> u32 {
    #[allow(clippy::cast_possible_truncation)]
    let key = (ordered(v) >> SHIFT) as u32;
    key
}

fn bound_of(key: u32) -> f64 {
    let low = u64::from(key) << SHIFT;
    let bits = if low & SIGN == 0 {
        !(low | ((1 << SHIFT) - 1))
    } else {
        low & !SIGN
    };
    f64::from_bits(bits)
}

impl Hist {
    #[must_use]
    pub fn new() -> Self {
        Self {
            buckets: BTreeMap::new(),
            count: 0,
            min: 0.0,
            max: 0.0,
            sum: -0.0,
            carry: 0.0,
        }
    }

    pub fn record(&mut self, v: f64) {
        let v = canonical(v);
        if self.count == 0 {
            self.min = v;
            self.max = v;
        } else {
            if v.total_cmp(&self.min) == Ordering::Less {
                self.min = v;
            }
            if v.total_cmp(&self.max) == Ordering::Greater {
                self.max = v;
            }
        }
        self.count += 1;
        let t = self.sum + v;
        self.carry += if self.sum.abs() >= v.abs() {
            (self.sum - t) + v
        } else {
            (v - t) + self.sum
        };
        self.sum = t;
        *self.buckets.entry(key_of(v)).or_insert(0) += 1;
    }

    #[must_use]
    pub fn count(&self) -> u64 {
        self.count
    }

    #[must_use]
    pub fn sum(&self) -> f64 {
        if !self.sum.is_finite() || self.carry == 0.0 {
            self.sum
        } else {
            self.sum + self.carry
        }
    }

    #[must_use]
    pub fn quantile(&self, p: f64) -> Option<f64> {
        if self.count == 0 {
            return None;
        }
        // The same arithmetic as `report::percentile`.
        #[allow(
            clippy::cast_precision_loss,
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss
        )]
        let idx = ((p * self.count as f64).floor() as u64).min(self.count - 1);
        if idx == 0 {
            return Some(self.min);
        }
        if idx == self.count - 1 {
            return Some(self.max);
        }
        let mut seen = 0u64;
        for (key, n) in &self.buckets {
            seen += n;
            if seen > idx {
                let v = bound_of(*key);
                if v.total_cmp(&self.min) == Ordering::Less {
                    return Some(self.min);
                }
                if v.total_cmp(&self.max) == Ordering::Greater {
                    return Some(self.max);
                }
                return Some(v);
            }
        }
        Some(self.max)
    }

    #[must_use]
    pub fn stats(&self, report: &[String], replay_secs: f64) -> Vec<MetricStat> {
        if self.count == 0 {
            return Vec::new();
        }
        let sum = self.sum();
        #[allow(clippy::cast_precision_loss)]
        let mean = sum / self.count as f64;
        pick_stats(report, [self.min, self.max, sum, mean], replay_secs, |p| {
            self.quantile(p)
        })
    }
}

#[must_use]
pub fn pick_stats(
    report: &[String],
    [min, max, sum, mean]: [f64; 4],
    replay_secs: f64,
    quantile: impl Fn(f64) -> Option<f64>,
) -> Vec<MetricStat> {
    report
        .iter()
        .filter_map(|stat| {
            let value = match stat.as_str() {
                "min" => min,
                "p50" => quantile(0.50)?,
                "p90" => quantile(0.90)?,
                "p95" => quantile(0.95)?,
                "p99" => quantile(0.99)?,
                "max" => max,
                "mean" => mean,
                "sum" => sum,
                "rate" if replay_secs > 0.0 => sum / replay_secs,
                _ => return None,
            };
            Some(MetricStat {
                stat: stat.clone(),
                value,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::STATS;
    use crate::report::{metric_stats, percentile};
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    fn hist_of(values: &[f64]) -> Hist {
        let mut h = Hist::new();
        for v in values {
            h.record(*v);
        }
        h
    }

    fn sorted(values: &[f64]) -> Vec<f64> {
        let mut v = values.to_vec();
        v.sort_by(f64::total_cmp);
        v
    }

    fn within_bound(exact: f64, got: f64) -> bool {
        let tol = exact.abs() / f64::from(1u32 << KEPT_BITS);
        exact.to_bits() == got.to_bits() || (got.abs() <= exact.abs() && (exact - got).abs() < tol)
    }

    #[test]
    fn an_empty_histogram_has_no_statistics() {
        let h = Hist::new();
        assert_eq!(h.count(), 0);
        assert_eq!(h.quantile(0.5), None);
        let all: Vec<String> = STATS.iter().map(ToString::to_string).collect();
        assert!(h.stats(&all, 10.0).is_empty());
    }

    #[test]
    fn one_sample_reads_back_for_every_statistic() {
        let h = hist_of(&[12.345]);
        for p in [0.0, 0.5, 0.99, 1.0] {
            assert_eq!(h.quantile(p), Some(12.345), "min and max clamp p{p}");
        }
    }

    #[test]
    fn integers_up_to_8192_read_back_exactly() {
        let values: Vec<f64> = (0..=8192).map(f64::from).collect();
        let h = hist_of(&values);
        let s = sorted(&values);
        for p in [0.1, 0.25, 0.5, 0.9, 0.95, 0.99, 0.999] {
            assert_eq!(h.quantile(p), percentile(&s, p), "p{p}");
        }
        for v in [1.0, 2.0, 3.0, 4095.0, 4097.0, 8191.0, 8192.0] {
            assert_eq!(bound_of(key_of(v)), v);
        }
        assert_eq!(bound_of(key_of(-8191.0)), -8191.0);
        assert_ne!(bound_of(key_of(8193.0)), 8193.0, "14 bits do not fit");
    }

    #[test]
    fn negative_values_zeros_and_tiny_values_keep_their_order() {
        let values = [-3.5, -0.0, 0.0, 1e-9, -1e-9, 2.0, 1e15, -1e15, 0.25];
        let h = hist_of(&values);
        let s = sorted(&values);
        for i in 0..values.len() {
            #[allow(clippy::cast_precision_loss)]
            let p = i as f64 / values.len() as f64;
            let exact = percentile(&s, p).unwrap();
            let got = h.quantile(p).unwrap();
            assert!(within_bound(exact, got), "p{p}: exact {exact}, got {got}");
        }
        assert_eq!(h.quantile(0.0), Some(-1e15));
        assert_eq!(h.quantile(1.0), Some(1e15));
    }

    #[test]
    fn a_bucket_reads_toward_zero_by_less_than_the_bound() {
        let v = 12.345;
        let b = bound_of(key_of(v));
        assert!(b < v && (v - b) / v < 1.0 / 4096.0, "{b}");
        let b = bound_of(key_of(-v));
        assert!(b > -v && (b + v) / v < 1.0 / 4096.0, "{b}");
    }

    #[test]
    fn a_nan_reads_as_a_nan_of_its_sign_at_its_place() {
        let low = f64::from_bits(0x7FF0_0000_0000_0001);
        let neg = f64::from_bits(0xFFF0_0000_0000_0001);
        for nan in [low, f64::NAN] {
            let h = hist_of(&[nan, 1.0, 2.0, 3.0, 4.0]);
            let p = h.quantile(0.8).unwrap();
            assert!(p.is_nan() && p.is_sign_positive(), "{p}");
            assert_eq!(h.quantile(0.5), Some(3.0));
        }
        let h = hist_of(&[neg, 1.0, 2.0, 3.0, 4.0, 5.0]);
        let p = h.quantile(0.2).unwrap();
        assert_eq!(p, 1.0, "the second rank is the smallest number");
        let all: Vec<String> = STATS.iter().map(ToString::to_string).collect();
        for s in h.stats(&all, 1.0) {
            if s.stat == "max" {
                assert_eq!(s.value, 5.0);
            } else if !matches!(s.stat.as_str(), "p50" | "p90" | "p95" | "p99") {
                assert!(s.value.is_nan(), "{} reads NaN: {}", s.stat, s.value);
            }
        }
        assert!(bound_of(key_of(canonical(low))).is_nan());
        assert!(bound_of(key_of(canonical(neg))).is_nan());
    }

    #[test]
    fn a_subnormal_reads_less_than_2_pow_minus_1034_toward_zero() {
        let step = f64::from_bits(1 << SHIFT);
        assert_eq!(step * 2f64.powi(60), 2f64.powi(-974));
        let tiny = f64::from_bits(5);
        let h = hist_of(&[-1.0, tiny, 1.0]);
        assert_eq!(h.quantile(0.5), Some(0.0));
        let sub = f64::from_bits((3 << SHIFT) + 12_345);
        let h = hist_of(&[-1.0, sub, 1.0]);
        let got = h.quantile(0.5).unwrap();
        assert!(got <= sub && sub - got < step, "{sub:e} read as {got:e}");
    }

    #[test]
    fn a_value_above_2_pow_53_keeps_the_bound() {
        let big = 2f64.powi(53) + 2.0;
        let huge = 1.234_567_891e300;
        let h = hist_of(&[0.0, big, huge, huge]);
        assert!(within_bound(big, h.quantile(0.25).unwrap()));
        assert!(within_bound(huge, h.quantile(0.5).unwrap()));
        assert_eq!(h.quantile(1.0), Some(huge), "the last rank is exact");
    }

    #[test]
    fn negative_zeros_sum_to_negative_zero() {
        let h = hist_of(&[-0.0, -0.0, -0.0]);
        let all: Vec<String> = STATS.iter().map(ToString::to_string).collect();
        let exact = metric_stats(&all, &sorted(&[-0.0, -0.0, -0.0]), 1.0);
        for (e, g) in exact.iter().zip(h.stats(&all, 1.0)) {
            assert_eq!(e.value.to_bits(), g.value.to_bits(), "{}", e.stat);
        }
        assert_eq!(h.sum().to_bits(), (-0.0f64).to_bits());
    }

    #[test]
    fn the_sum_does_not_depend_on_the_order() {
        for values in [[1e16, -1e16, 1.0], [1.0, 1e16, -1e16], [-1e16, 1.0, 1e16]] {
            assert_eq!(hist_of(&values).sum(), 1.0, "{values:?}");
        }
        assert_eq!(hist_of(&[1.0, f64::INFINITY]).sum(), f64::INFINITY);
        assert!(hist_of(&[f64::INFINITY, f64::NEG_INFINITY]).sum().is_nan());
    }

    #[test]
    fn infinities_sort_like_the_exact_path() {
        let values = [f64::NEG_INFINITY, 1.0, f64::INFINITY];
        let h = hist_of(&values);
        assert_eq!(h.quantile(0.0), Some(f64::NEG_INFINITY));
        assert_eq!(h.quantile(0.5), Some(1.0));
        assert_eq!(h.quantile(0.99), Some(f64::INFINITY));
    }

    #[test]
    fn every_statistic_matches_the_exact_path_within_the_bound() {
        let all: Vec<String> = STATS.iter().map(ToString::to_string).collect();
        let mut rng = StdRng::seed_from_u64(22);
        let shapes: [fn(&mut StdRng) -> f64; 5] = [
            |r| r.random_range(0.0f64..1.0).powi(4) * 5000.0,
            |r| f64::from(r.random_range(0u32..20_000)),
            |r| r.random_range(-1e3..1e3),
            |r| r.random_range(1e-7..1e-3),
            |r| f64::from(r.random_range(0u32..4)) * 0.1,
        ];
        for (shape, draw) in shapes.iter().enumerate() {
            for n in [1usize, 2, 3, 10, 101, 5000] {
                let values: Vec<f64> = (0..n).map(|_| draw(&mut rng)).collect();
                let s = sorted(&values);
                let mag: f64 = s.iter().map(|v| v.abs()).sum();
                #[allow(clippy::cast_precision_loss)]
                let scale = |stat: &str| match stat {
                    "mean" => mag / n as f64,
                    "rate" => mag / 7.5,
                    _ => mag,
                };
                let exact = metric_stats(&all, &s, 7.5);
                let got = hist_of(&values).stats(&all, 7.5);
                assert_eq!(exact.len(), got.len(), "shape {shape}, n {n}");
                for (e, g) in exact.iter().zip(&got) {
                    assert_eq!(e.stat, g.stat);
                    let ok = match e.stat.as_str() {
                        "min" | "max" => e.value.to_bits() == g.value.to_bits(),
                        "sum" | "mean" | "rate" => {
                            (e.value - g.value).abs() <= 1e-12 * scale(&e.stat)
                        }
                        _ => within_bound(e.value, g.value),
                    };
                    assert!(
                        ok,
                        "shape {shape}, n {n}, {}: exact {}, got {}",
                        e.stat, e.value, g.value
                    );
                }
            }
        }
    }
}
