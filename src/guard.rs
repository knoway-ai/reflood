use std::collections::BTreeMap;

use anyhow::{Context, Result, anyhow, bail};

#[derive(Debug, Clone, Copy)]
pub struct GuardConfig {
    pub min_per_window: f64,
    pub window_secs: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    Baseline,
    Pass { rate: f64 },
    Skip { reason: &'static str },
    Low { rate: f64 },
    Aborted { reason: &'static str },
}

impl Outcome {
    #[must_use]
    pub fn label(&self) -> &'static str {
        match self {
            Outcome::Baseline => "BASELINE",
            Outcome::Pass { .. } => "PASS",
            Outcome::Skip { .. } => "SKIP",
            Outcome::Low { .. } => "LOW",
            Outcome::Aborted { .. } => "ABORTED",
        }
    }

    #[must_use]
    pub fn rate(&self) -> Option<f64> {
        match self {
            Outcome::Pass { rate } | Outcome::Low { rate } => Some(*rate),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub struct Guard {
    cfg: GuardConfig,
    prev: Option<(f64, BTreeMap<String, f64>)>,
    grace: bool,
    low: u32,
    scrape_errs: u32,
}

impl Guard {
    #[must_use]
    pub fn new(cfg: GuardConfig) -> Self {
        Self {
            cfg,
            prev: None,
            grace: false,
            low: 0,
            scrape_errs: 0,
        }
    }

    pub fn sample(&mut self, t: f64, values: BTreeMap<String, f64>) -> Outcome {
        self.scrape_errs = 0;
        let Some((prev_t, prev_values)) = self.prev.take() else {
            self.prev = Some((t, values));
            return Outcome::Baseline;
        };

        let reset = values
            .iter()
            .any(|(k, v)| prev_values.get(k).is_some_and(|p| *v < *p));
        if reset {
            self.prev = Some((t, values));
            self.grace = true;
            self.low = 0;
            return Outcome::Skip {
                reason: "counter-reset",
            };
        }
        if self.grace {
            self.grace = false;
            self.prev = Some((t, values));
            return Outcome::Skip { reason: "grace" };
        }
        let dt = t - prev_t;
        if dt <= 0.0 {
            self.prev = Some((t, values));
            return Outcome::Skip {
                reason: "no-elapsed-time",
            };
        }
        let increase: f64 = values
            .iter()
            .filter_map(|(k, v)| prev_values.get(k).map(|p| v - p))
            .sum();
        let rate = increase / dt * self.cfg.window_secs;
        self.prev = Some((t, values));
        if rate < self.cfg.min_per_window {
            self.low += 1;
            if self.low >= 2 {
                return Outcome::Aborted { reason: "guard" };
            }
            return Outcome::Low { rate };
        }
        self.low = 0;
        Outcome::Pass { rate }
    }

    pub fn scrape_failed(&mut self) -> Outcome {
        self.scrape_errs += 1;
        if self.scrape_errs >= 3 {
            Outcome::Aborted {
                reason: "scrape-error",
            }
        } else {
            Outcome::Skip {
                reason: "scrape-error",
            }
        }
    }
}

pub fn validate_url(url: &str) -> Result<()> {
    let parsed = reqwest::Url::parse(url).with_context(|| format!("--guard-url {url}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        bail!("--guard-url {url} must be http or https");
    }
    if !parsed.path().ends_with("/metrics") {
        bail!("--guard-url {url} must end in /metrics (the guard only reads counters)");
    }
    Ok(())
}

pub fn parse_metric(body: &str, metric: &str) -> Result<f64> {
    let mut total = 0.0;
    let mut found = false;
    for line in body.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some(rest) = line.strip_prefix(metric) else {
            continue;
        };
        let rest = if rest.starts_with('{') {
            match after_labels(rest) {
                Some(after) => after,
                None => continue,
            }
        } else if rest.starts_with(char::is_whitespace) {
            rest
        } else {
            continue;
        };
        let Some(value) = rest.split_whitespace().next() else {
            continue;
        };
        if let Ok(v) = value.parse::<f64>() {
            total += v;
            found = true;
        }
    }
    if found {
        Ok(total)
    } else {
        Err(anyhow!("metric `{metric}` is not in the scraped body"))
    }
}

fn after_labels(rest: &str) -> Option<&str> {
    let mut quoted = false;
    let mut escaped = false;
    for (i, c) in rest.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match c {
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            '}' if !quoted => return Some(&rest[i + 1..]),
            _ => {}
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one(v: f64) -> BTreeMap<String, f64> {
        BTreeMap::from([("u|m".to_string(), v)])
    }

    #[track_caller]
    fn assert_near(o: &Outcome, label: &str, rate: f64) {
        assert_eq!(o.label(), label, "outcome was {o:?}");
        let got = o.rate().expect("this outcome carries a rate");
        assert!((got - rate).abs() < 1e-9, "rate {got} is not {rate}");
    }

    fn cfg() -> GuardConfig {
        GuardConfig {
            min_per_window: 20.0,
            window_secs: 300.0,
        }
    }

    #[test]
    fn the_reference_sequence_aborts_on_the_second_low() {
        let mut g = Guard::new(cfg());
        let samples = [100.0, 110.0, 105.0, 106.0, 107.0, 108.0];
        let mut seen = Vec::new();
        for (i, v) in samples.iter().enumerate() {
            #[allow(clippy::cast_precision_loss)]
            let t = i as f64 * 60.0;
            seen.push(g.sample(t, one(*v)));
        }
        assert_eq!(seen[0], Outcome::Baseline);
        assert_near(&seen[1], "PASS", 50.0);
        assert_eq!(
            seen[2],
            Outcome::Skip {
                reason: "counter-reset"
            }
        );
        assert_eq!(seen[3], Outcome::Skip { reason: "grace" });
        assert_near(&seen[4], "LOW", 5.0);
        assert_eq!(seen[5], Outcome::Aborted { reason: "guard" });
    }

    #[test]
    fn a_reset_in_one_metric_resets_the_window() {
        let mut g = Guard::new(cfg());
        let v1 = BTreeMap::from([("a".to_string(), 100.0), ("b".to_string(), 100.0)]);
        let v2 = BTreeMap::from([("a".to_string(), 90.0), ("b".to_string(), 400.0)]);
        assert_eq!(g.sample(0.0, v1), Outcome::Baseline);
        assert_eq!(
            g.sample(60.0, v2),
            Outcome::Skip {
                reason: "counter-reset"
            },
            "one metric going backwards is a reset even if the other grew"
        );
    }

    #[test]
    fn the_rate_is_normalised_by_measured_elapsed_time() {
        let mut g = Guard::new(cfg());
        g.sample(0.0, one(0.0));
        assert_near(&g.sample(60.0, one(10.0)), "PASS", 50.0);
        let mut g2 = Guard::new(cfg());
        g2.sample(0.0, one(0.0));
        assert_near(&g2.sample(30.0, one(10.0)), "PASS", 100.0);
    }

    #[test]
    fn a_low_window_between_resets_does_not_abort() {
        let mut g = Guard::new(cfg());
        g.sample(0.0, one(100.0));
        assert!(matches!(g.sample(60.0, one(101.0)), Outcome::Low { .. }));
        assert_eq!(
            g.sample(120.0, one(5.0)),
            Outcome::Skip {
                reason: "counter-reset"
            }
        );
        assert_eq!(g.sample(180.0, one(6.0)), Outcome::Skip { reason: "grace" });
        assert!(
            matches!(g.sample(240.0, one(7.0)), Outcome::Low { .. }),
            "the reset cleared the low counter"
        );
    }

    #[test]
    fn three_scrape_errors_abort_and_two_do_not() {
        let mut g = Guard::new(cfg());
        assert_eq!(
            g.scrape_failed(),
            Outcome::Skip {
                reason: "scrape-error"
            }
        );
        assert_eq!(
            g.scrape_failed(),
            Outcome::Skip {
                reason: "scrape-error"
            }
        );
        assert_eq!(
            g.scrape_failed(),
            Outcome::Aborted {
                reason: "scrape-error"
            }
        );
    }

    #[test]
    fn a_good_scrape_clears_the_error_run() {
        let mut g = Guard::new(cfg());
        g.scrape_failed();
        g.scrape_failed();
        g.sample(0.0, one(1.0));
        assert_eq!(
            g.scrape_failed(),
            Outcome::Skip {
                reason: "scrape-error"
            }
        );
    }

    #[test]
    fn guard_urls_must_be_metrics_endpoints() {
        assert!(validate_url("http://127.0.0.1:9100/metrics").is_ok());
        assert!(validate_url("https://example.invalid/x/metrics").is_ok());
        assert!(validate_url("http://127.0.0.1:9100/").is_err());
        assert!(validate_url("http://127.0.0.1:9100/metrics/all").is_err());
        assert!(validate_url("ftp://127.0.0.1/metrics").is_err());
        assert!(validate_url("not a url").is_err());
    }

    #[test]
    fn metric_parsing_sums_every_series() {
        let body = "# HELP x help\n# TYPE x counter\nx{a=\"1\"} 3\nx{a=\"2\"} 4\nxx 100\ny 7\n";
        assert!((parse_metric(body, "x").unwrap() - 7.0).abs() < f64::EPSILON);
        assert!((parse_metric(body, "y").unwrap() - 7.0).abs() < f64::EPSILON);
        assert!(parse_metric(body, "zz").is_err());
    }

    #[test]
    fn metric_parsing_skips_a_brace_inside_a_label_value() {
        let body = "m{path=\"/a}\"} 5\nm{path=\"b\\\"}\"} 2\n";
        assert!((parse_metric(body, "m").unwrap() - 7.0).abs() < f64::EPSILON);
    }

    #[test]
    fn metric_parsing_reads_an_unlabelled_series() {
        assert!(
            (parse_metric("work_done_total 42\n", "work_done_total").unwrap() - 42.0).abs()
                < f64::EPSILON
        );
    }
}
