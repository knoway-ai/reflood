use std::path::Path;
use std::time::Instant;

use anyhow::{Context, Result, bail};

use crate::report::percentile;

pub const CONTROL: &str = "control";
pub const REPLAY: &str = "replay";
pub const RAMP: &str = "ramp";

#[derive(Debug, Clone)]
pub struct ProbeSample {
    pub phase: &'static str,
    pub pass: u32,
    pub route: String,
    pub ms: f64,
    pub status: Option<u16>,
    pub error: String,
    pub connect_failed: bool,
}

#[derive(Debug, Clone)]
pub struct RouteStats {
    pub route: String,
    pub control_median: Option<f64>,
    pub replay_p99: Option<f64>,
    pub replay_samples: usize,
    pub errors: usize,
}

pub fn read_routes(path: &Path) -> Result<Vec<String>> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("read probe routes {}", path.display()))?;
    let routes: Vec<String> = text
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .filter_map(|l| l.split_whitespace().next().map(ToString::to_string))
        .collect();
    if routes.is_empty() {
        bail!("probe route file {} lists no route", path.display());
    }
    Ok(routes)
}

pub async fn run_pass(
    client: &reqwest::Client,
    base: &str,
    routes: &[String],
    phase: &'static str,
    pass: u32,
    ramp_end: Option<Instant>,
) -> Vec<ProbeSample> {
    let mut out = Vec::with_capacity(routes.len());
    for route in routes {
        let url = format!("{}{}", base.trim_end_matches('/'), route);
        let started = Instant::now();
        let phase = if ramp_end.is_some_and(|end| started < end) {
            RAMP
        } else {
            phase
        };
        let res = client.get(&url).send().await;
        let ms = started.elapsed().as_secs_f64() * 1000.0;
        let sample = match res {
            Ok(resp) => {
                let status = resp.status().as_u16();
                ProbeSample {
                    phase,
                    pass,
                    route: route.clone(),
                    ms,
                    status: Some(status),
                    error: if status >= 500 {
                        format!("status {status}")
                    } else {
                        String::new()
                    },
                    connect_failed: false,
                }
            }
            Err(e) => ProbeSample {
                phase,
                pass,
                route: route.clone(),
                ms,
                status: None,
                error: e.to_string(),
                connect_failed: e.is_connect(),
            },
        };
        out.push(sample);
    }
    out
}

#[must_use]
pub fn pass_is_dead(samples: &[ProbeSample]) -> bool {
    !samples.is_empty() && samples.iter().all(|s| s.connect_failed)
}

#[must_use]
pub fn summarise(routes: &[String], samples: &[ProbeSample]) -> Vec<RouteStats> {
    routes
        .iter()
        .map(|route| {
            let mut control: Vec<f64> = samples
                .iter()
                .filter(|s| s.route == *route && s.phase == CONTROL && s.error.is_empty())
                .map(|s| s.ms)
                .collect();
            let mut replay: Vec<f64> = samples
                .iter()
                .filter(|s| s.route == *route && s.phase == REPLAY && s.error.is_empty())
                .map(|s| s.ms)
                .collect();
            control.sort_by(f64::total_cmp);
            replay.sort_by(f64::total_cmp);
            let errors = samples
                .iter()
                .filter(|s| s.route == *route && s.phase != RAMP && !s.error.is_empty())
                .count();
            RouteStats {
                route: route.clone(),
                control_median: percentile(&control, 0.50),
                replay_p99: percentile(&replay, 0.99),
                replay_samples: replay.len(),
                errors,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(phase: &'static str, route: &str, ms: f64) -> ProbeSample {
        ProbeSample {
            phase,
            pass: 1,
            route: route.to_string(),
            ms,
            status: Some(200),
            error: String::new(),
            connect_failed: false,
        }
    }

    #[test]
    fn routes_come_from_the_first_column() {
        let dir = std::env::temp_dir().join(format!("reflood-routes-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("routes.tsv");
        std::fs::write(&p, "# a comment\n\n/\t2\n/search?q=x\t182\n/robots.txt 0\n").unwrap();
        assert_eq!(
            read_routes(&p).unwrap(),
            ["/", "/search?q=x", "/robots.txt"]
        );
        std::fs::write(&p, "# only comments\n").unwrap();
        assert!(read_routes(&p).is_err());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_timed_out_pass_is_not_a_dead_target() {
        let mut slow = s(REPLAY, "/", 10_000.0);
        slow.error = "operation timed out".to_string();
        slow.status = None;
        slow.connect_failed = false;
        assert!(
            !pass_is_dead(std::slice::from_ref(&slow)),
            "a slow target is still a target"
        );
        let stats = summarise(&["/".to_string()], &[slow]);
        assert_eq!(stats[0].errors, 1, "it counts as a probe error instead");
    }

    #[test]
    fn a_ramp_sample_stays_out_of_the_errors_and_the_statistics() {
        let mut bad = s(RAMP, "/", 5_000.0);
        bad.error = "operation timed out".to_string();
        bad.status = None;
        let slow = s(RAMP, "/", 9_000.0);
        let samples = vec![s(CONTROL, "/", 10.0), s(REPLAY, "/", 20.0), bad, slow];
        let stats = summarise(&["/".to_string()], &samples);
        assert_eq!(stats[0].errors, 0, "a ramp error is not a probe error");
        assert_eq!(stats[0].replay_samples, 1, "only the replay sample");
        assert_eq!(stats[0].replay_p99, Some(20.0));
        assert_eq!(stats[0].control_median, Some(10.0));
    }

    #[test]
    fn a_dead_pass_needs_every_route_to_fail_to_connect() {
        let mut a = s(REPLAY, "/", 1.0);
        a.connect_failed = true;
        a.error = "connect".to_string();
        let b = s(REPLAY, "/x", 1.0);
        assert!(pass_is_dead(&[a.clone()]));
        assert!(!pass_is_dead(&[a, b]));
        assert!(!pass_is_dead(&[]));
    }

    #[test]
    fn summarise_splits_control_from_replay() {
        let routes = vec!["/".to_string()];
        let samples = vec![
            s(CONTROL, "/", 10.0),
            s(CONTROL, "/", 20.0),
            s(CONTROL, "/", 30.0),
            s(REPLAY, "/", 100.0),
        ];
        let stats = summarise(&routes, &samples);
        assert!((stats[0].control_median.unwrap() - 20.0).abs() < f64::EPSILON);
        assert!((stats[0].replay_p99.unwrap() - 100.0).abs() < f64::EPSILON);
        assert_eq!(stats[0].replay_samples, 1);
        assert_eq!(stats[0].errors, 0);
    }
}
