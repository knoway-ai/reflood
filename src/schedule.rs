use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread::Thread;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::runtime::Handle;
use tokio::sync::{Notify, oneshot, watch};
use tokio::time::Instant;

#[must_use]
pub fn ramp_warp(s: f64, ramp: f64) -> f64 {
    if s < ramp / 2.0 {
        (2.0 * ramp * s).sqrt()
    } else {
        s + ramp / 2.0
    }
}

pub const MAX_RAMP_SECS: f64 = 86_400.0;
const MAX_OFFSET_SECS: f64 = 3.2e9;

#[must_use]
pub fn ramp_until(from: f64, speed: f64, ramp_secs: f64) -> f64 {
    from + speed * ramp_secs / 2.0
}

pub fn offsets(timestamps: &[f64], from: f64, speed: f64, ramp_secs: f64) -> Result<Vec<Duration>> {
    if speed <= 0.0 || !speed.is_finite() {
        bail!("--speed must be a finite number greater than 0 (got {speed})");
    }
    if !(0.0..=MAX_RAMP_SECS).contains(&ramp_secs) {
        bail!("--ramp-secs must be a number from 0 to {MAX_RAMP_SECS} (got {ramp_secs})");
    }
    let mut out = Vec::with_capacity(timestamps.len());
    let mut last = Duration::ZERO;
    for ts in timestamps {
        let secs = ramp_warp(((ts - from) / speed).max(0.0), ramp_secs);
        let d = Duration::try_from_secs_f64(secs)
            .ok()
            .filter(|_| secs <= MAX_OFFSET_SECS)
            .with_context(|| {
            format!("a record is due {secs} s after the window start, too late to schedule: check --speed and the corpus timestamps")
        })?;
        let d = if d < last { last } else { d };
        last = d;
        out.push(d);
    }
    Ok(out)
}

/// The count holds 1 more while the dispatch runs, so it reaches 0 once.
#[derive(Debug)]
pub struct InFlight {
    count: AtomicUsize,
    idle: Notify,
    cap: Option<NonZeroUsize>,
    dispatcher: OnceLock<Thread>,
    start: std::time::Instant,
    freed: AtomicU64,
}

const NOT_FREED: u64 = u64::MAX;

impl InFlight {
    #[must_use]
    pub fn len(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub async fn wait(&self) {
        loop {
            let idle = self.idle.notified();
            if self.is_empty() {
                return;
            }
            idle.await;
        }
    }

    fn new(start: std::time::Instant, cap: Option<NonZeroUsize>) -> Self {
        Self {
            count: AtomicUsize::new(0),
            idle: Notify::new(),
            cap,
            dispatcher: OnceLock::new(),
            start,
            freed: AtomicU64::new(NOT_FREED),
        }
    }

    fn freed_at(&self) -> Option<std::time::Instant> {
        let ns = self.freed.load(Ordering::Acquire);
        (ns != NOT_FREED).then(|| self.start + Duration::from_nanos(ns))
    }

    fn enter(&self) {
        self.count.fetch_add(1, Ordering::AcqRel);
    }

    fn leave(&self) {
        let before = self.count.fetch_sub(1, Ordering::AcqRel);
        if before == 1 {
            self.idle.notify_one();
        }
        if self.cap.is_some_and(|cap| before > cap.get()) {
            #[allow(clippy::cast_possible_truncation)]
            let ns = self.start.elapsed().as_nanos() as u64;
            self.freed.fetch_min(ns, Ordering::AcqRel);
            if let Some(thread) = self.dispatcher.get() {
                thread.unpark();
            }
        }
    }
}

#[derive(Default)]
struct Held {
    spans: VecDeque<(std::time::Instant, std::time::Instant)>,
    total: Duration,
}

impl Held {
    fn push(&mut self, from: std::time::Instant, to: std::time::Instant) {
        if to > from {
            self.spans.push_back((from, to));
            self.total += to - from;
        }
    }

    /// The plan is in order, so the spans that end before `due` go.
    fn since(&mut self, due: std::time::Instant) -> Duration {
        while let Some(&(from, to)) = self.spans.front()
            && to <= due
        {
            self.total -= to - from;
            self.spans.pop_front();
        }
        match self.spans.front() {
            Some(&(from, _)) if from < due => self.total - (due - from),
            _ => self.total,
        }
    }
}

struct Slot(Arc<InFlight>);

impl Slot {
    fn take(inflight: &Arc<InFlight>) -> Self {
        inflight.enter();
        Self(Arc::clone(inflight))
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.leave();
    }
}

pub async fn drive<F, Fut>(
    plan: Arc<Vec<Duration>>,
    start: Instant,
    cap: Option<NonZeroUsize>,
    send: F,
    mut stop: watch::Receiver<bool>,
) -> Result<Arc<InFlight>>
where
    F: Fn(usize, Duration) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let handle = Handle::current();
    let stopped = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stopped);
    let (done_tx, mut done_rx) = oneshot::channel();
    let start = start.into_std();
    let inflight = Arc::new(InFlight::new(start, cap));
    let sends = Arc::clone(&inflight);
    let thread = std::thread::Builder::new()
        .name("dispatch".into())
        .spawn(move || {
            let _ = sends.dispatcher.set(std::thread::current());
            let own = Slot::take(&sends);
            dispatch(&plan, start, &handle, &flag, &send, &sends);
            drop(own);
            let _ = done_tx.send(());
        })
        .context("start the dispatch thread")?;
    let done = tokio::select! {
        done = &mut done_rx => done,
        _ = stop.changed() => {
            stopped.store(true, Ordering::Release);
            thread.thread().unpark();
            done_rx.await
        }
    };
    done.context("the dispatch thread stopped before its end")?;
    Ok(inflight)
}

fn dispatch<F, Fut>(
    plan: &[Duration],
    start: std::time::Instant,
    handle: &Handle,
    stopped: &AtomicBool,
    send: &F,
    inflight: &Arc<InFlight>,
) where
    F: Fn(usize, Duration) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    let mut held = Held::default();
    let mut next = 0;
    while next < plan.len() && !stopped.load(Ordering::Acquire) {
        let now = std::time::Instant::now();
        let due = start + plan[next];
        if due > now {
            std::thread::park_timeout(due - now);
            continue;
        }
        while next < plan.len() && start + plan[next] <= now {
            if let Some(cap) = inflight.cap
                && inflight.len() > cap.get()
            {
                let from = std::time::Instant::now();
                inflight.freed.store(NOT_FREED, Ordering::Release);
                while inflight.len() > cap.get() {
                    if stopped.load(Ordering::Acquire) {
                        return;
                    }
                    std::thread::park();
                }
                if let Some(to) = inflight.freed_at() {
                    held.push(from, to);
                }
            }
            let cap_wait = held.since(start + plan[next]);
            let slot = Slot::take(inflight);
            let fut = send(next, cap_wait);
            drop(handle.spawn(async move {
                let _slot = slot;
                fut.await;
            }));
            next += 1;
            if next % 1024 == 0 && stopped.load(Ordering::Acquire) {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn offsets_are_relative_to_the_window_start() {
        let plan = offsets(&[100.0, 100.5, 103.0], 100.0, 1.0, 0.0).unwrap();
        assert_eq!(plan[0], Duration::ZERO);
        assert_eq!(plan[1], Duration::from_millis(500));
        assert_eq!(plan[2], Duration::from_secs(3));
    }

    #[test]
    fn speed_divides_the_offsets() {
        let plan = offsets(&[0.0, 10.0], 0.0, 10.0, 0.0).unwrap();
        assert_eq!(plan[1], Duration::from_secs(1));
    }

    #[test]
    fn ties_keep_input_order_and_never_go_backwards() {
        let plan = offsets(&[5.0, 5.0, 4.999], 0.0, 1.0, 0.0).unwrap();
        assert_eq!(plan[0], plan[1]);
        assert!(plan[2] >= plan[1], "a late-arriving record never rewinds");
    }

    #[test]
    fn zero_or_negative_speed_is_rejected() {
        assert!(offsets(&[0.0], 0.0, 0.0, 0.0).is_err());
        assert!(offsets(&[0.0], 0.0, -1.0, 0.0).is_err());
        assert!(offsets(&[0.0], 0.0, f64::NAN, 0.0).is_err());
    }

    #[test]
    fn a_bad_ramp_is_rejected() {
        assert!(offsets(&[0.0], 0.0, 1.0, -1.0).is_err());
        assert!(offsets(&[0.0], 0.0, 1.0, f64::NAN).is_err());
        assert!(offsets(&[0.0, 1e9], 0.0, 1.0, 1e300).is_err());
        assert!(offsets(&[0.0], 0.0, 1.0, MAX_RAMP_SECS).is_ok());
        assert!(offsets(&[0.0], 0.0, 1.0, f64::INFINITY).is_err());
    }

    #[test]
    fn an_offset_too_large_to_schedule_is_rejected() {
        assert!(offsets(&[0.0, 2e19], 0.0, 1.0, 0.0).is_err());
        assert!(offsets(&[0.0, 1.2e19], 0.0, 1.0, 0.0).is_err());
        assert!(offsets(&[0.0, 1000.0], 0.0, 1e-17, 0.0).is_err());
        assert!(offsets(&[0.0, f64::INFINITY], 0.0, 1.0, 0.0).is_err());
        assert!(offsets(&[0.0, 1e9], 0.0, 1.0, 0.0).is_ok());
    }

    #[test]
    fn a_zero_ramp_is_the_identity() {
        for s in [0.0, 1e-9, 0.25, 1.0, 3600.0] {
            assert_eq!(ramp_warp(s, 0.0).to_bits(), s.to_bits(), "s = {s}");
        }
        let ts = [100.0, 100.000_001, 100.5, 103.0];
        assert_eq!(
            offsets(&ts, 100.0, 2.0, 0.0).unwrap(),
            ts.iter()
                .map(|t| Duration::from_secs_f64((t - 100.0) / 2.0))
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn the_warp_meets_the_full_rate_at_half_the_ramp() {
        let n = 4.0;
        assert!((ramp_warp(0.5, n) - 2.0).abs() < 1e-12);
        assert!((ramp_warp(2.0, n) - 4.0).abs() < 1e-12);
        assert!((ramp_warp(3.0, n) - 5.0).abs() < 1e-12);
        let below = ramp_warp(2.0 - 1e-9, n);
        assert!(below < n && n - below < 1e-6, "{below}");
        assert_eq!(ramp_warp(0.0, n), 0.0);
    }

    #[test]
    fn the_warp_is_monotone() {
        let n = 5.0;
        let mut last = -1.0;
        for i in 0..10_000 {
            let t = ramp_warp(f64::from(i) * 0.001, n);
            assert!(t > last, "step {i}: {t} after {last}");
            last = t;
        }
    }

    #[test]
    fn the_send_rate_rises_through_the_ramp() {
        let ts: Vec<f64> = (0..600).map(|i| f64::from(i) * 0.01 + 0.003).collect();
        let plan = offsets(&ts, 0.0, 1.0, 4.0).unwrap();
        assert_eq!(plan.len(), 600, "every request is sent");
        let mut per_sec = [0u32; 9];
        for d in &plan {
            #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
            let sec = d.as_secs_f64() as usize;
            per_sec[sec] += 1;
        }
        assert_eq!(per_sec[..4], [13, 37, 63, 87], "{per_sec:?}");
        assert!(per_sec[..4].is_sorted(), "{per_sec:?}");
        assert_eq!(per_sec[4..8], [100, 100, 100, 100], "{per_sec:?}");
        assert_eq!(per_sec[8], 0, "the run takes N/2 = 2 s longer: {per_sec:?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn finished_sends_leave_the_count_during_the_run() {
        let ts: Vec<f64> = (0..10_000).map(|i| f64::from(i) * 0.0001).collect();
        let plan = Arc::new(offsets(&ts, 0.0, 1.0, 0.0).unwrap());
        let sent = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&sent);
        let (_stop_tx, stop_rx) = watch::channel(false);
        let sends = drive(
            plan,
            Instant::now(),
            None,
            move |_i, _| {
                counter.fetch_add(1, Ordering::SeqCst);
                async {}
            },
            stop_rx,
        )
        .await
        .unwrap();
        assert_eq!(sent.load(Ordering::SeqCst), 10_000, "every send started");
        assert!(
            sends.len() < 5_000,
            "the count holds only the sends in flight, not {} finished ones",
            sends.len()
        );
        sends.wait().await;
        assert!(sends.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_wait_ends_after_the_slow_sends_in_flight() {
        let plan = Arc::new(offsets(&[0.0, 0.0, 0.0], 0.0, 1.0, 0.0).unwrap());
        let done = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&done);
        let (_stop_tx, stop_rx) = watch::channel(false);
        let start = Instant::now();
        let sends = drive(
            plan,
            start,
            None,
            move |i, _| {
                let counter = Arc::clone(&counter);
                async move {
                    assert!(i < 2, "a send that panics still leaves the count");
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    counter.fetch_add(1, Ordering::SeqCst);
                }
            },
            stop_rx,
        )
        .await
        .unwrap();
        sends.wait().await;
        assert_eq!(done.load(Ordering::SeqCst), 2, "the wait ended early");
        assert!(sends.is_empty());
        assert!(
            start.elapsed() >= Duration::from_millis(300),
            "{:?}",
            start.elapsed()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_send_that_panics_gives_back_its_slot() {
        let plan = Arc::new(offsets(&[0.0], 0.0, 1.0, 0.0).unwrap());
        let (_stop_tx, stop_rx) = watch::channel(false);
        let sends = drive(
            plan,
            Instant::now(),
            None,
            move |_i, _| async { panic!("a send that panics") },
            stop_rx,
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), sends.wait())
            .await
            .expect("the slot of the send that panicked is given back");
        assert!(sends.is_empty());
    }

    #[test]
    fn a_blocked_worker_does_not_delay_the_dispatch() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let dispatched = Arc::new(std::sync::Mutex::new(Vec::new()));
        let polled = Arc::new(std::sync::Mutex::new(Vec::new()));
        rt.block_on(async {
            let (ready_tx, ready_rx) = std::sync::mpsc::channel();
            tokio::spawn(async move {
                ready_tx.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(300));
            });
            ready_rx.recv().unwrap();
            let plan = Arc::new(offsets(&[0.01, 0.02, 0.03], 0.0, 1.0, 0.0).unwrap());
            let start = Instant::now();
            let log = Arc::clone(&dispatched);
            let first = Arc::clone(&polled);
            let (_stop_tx, stop_rx) = watch::channel(false);
            let sends = drive(
                plan,
                start,
                None,
                move |_i, _| {
                    log.lock().unwrap().push(Instant::now() - start);
                    let first = Arc::clone(&first);
                    async move { first.lock().unwrap().push(Instant::now() - start) }
                },
                stop_rx,
            )
            .await
            .unwrap();
            sends.wait().await;
        });
        let dispatched = dispatched.lock().unwrap();
        assert_eq!(dispatched.len(), 3, "every send is dispatched");
        assert!(
            dispatched[2] < Duration::from_millis(200),
            "the last send is dispatched {:?} after the start, not about 30 ms",
            dispatched[2]
        );
        for (d, due) in dispatched.iter().zip([10, 20, 30]) {
            assert!(
                *d >= Duration::from_millis(due),
                "a send is dispatched before its offset: {dispatched:?}"
            );
        }
        let polled = polled.lock().unwrap();
        assert!(
            polled.iter().all(|d| *d >= Duration::from_millis(250)),
            "{polled:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stop_ends_the_dispatch_at_once() {
        let plan = Arc::new(offsets(&[0.0, 60.0], 0.0, 1.0, 0.0).unwrap());
        let sent = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&sent);
        let seen = Arc::clone(&sent);
        let (stop_tx, stop_rx) = watch::channel(false);
        let start = Instant::now();
        let stopper = tokio::spawn(async move {
            while seen.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            stop_tx.send(true).unwrap();
            stop_tx
        });
        let sends = drive(
            plan,
            start,
            None,
            move |_i, _| {
                counter.fetch_add(1, Ordering::SeqCst);
                async {}
            },
            stop_rx,
        )
        .await
        .unwrap();
        assert_eq!(sent.load(Ordering::SeqCst), 1, "no send after the stop");
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "the stop did not wait for the next send: {:?}",
            start.elapsed()
        );
        sends.wait().await;
        drop(stopper.await.unwrap());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pending_response_does_not_delay_the_next_send() {
        let plan = Arc::new(offsets(&[0.0, 0.1, 0.2], 0.0, 1.0, 0.0).unwrap());
        let started = Arc::new(AtomicUsize::new(0));
        let start = Instant::now();
        let counter = Arc::clone(&started);
        let (_stop_tx, stop_rx) = watch::channel(false);
        let sends = drive(
            plan,
            start,
            None,
            move |_i, _| {
                counter.fetch_add(1, Ordering::SeqCst);
                async { std::future::pending::<()>().await }
            },
            stop_rx,
        )
        .await
        .unwrap();
        assert_eq!(started.load(Ordering::SeqCst), 3, "every send started");
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "no send waited for an answer"
        );
        assert_eq!(sends.len(), 3, "the sends that never answer stay in flight");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_cap_holds_the_sends_and_counts_their_wait() {
        let plan = Arc::new(offsets(&[0.0; 6], 0.0, 1.0, 0.0).unwrap());
        let waits = Arc::new(std::sync::Mutex::new(vec![Duration::MAX; 6]));
        let now = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let (log, running, top) = (Arc::clone(&waits), Arc::clone(&now), Arc::clone(&peak));
        let (_stop_tx, stop_rx) = watch::channel(false);
        let sends = drive(
            plan,
            Instant::now(),
            NonZeroUsize::new(2),
            move |i, cap_wait| {
                log.lock().unwrap()[i] = cap_wait;
                let running = Arc::clone(&running);
                let top = Arc::clone(&top);
                async move {
                    top.fetch_max(running.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    running.fetch_sub(1, Ordering::SeqCst);
                }
            },
            stop_rx,
        )
        .await
        .unwrap();
        sends.wait().await;
        assert_eq!(peak.load(Ordering::SeqCst), 2, "at most 2 sends in flight");
        let waits = waits.lock().unwrap().clone();
        let ms = |lo: u64, hi: u64| Duration::from_millis(lo)..Duration::from_millis(hi);
        assert_eq!(waits[..2], [Duration::ZERO; 2], "{waits:?}");
        assert!(
            waits[2..4].iter().all(|w| ms(90, 195).contains(w)),
            "{waits:?}"
        );
        assert!(
            waits[4..].iter().all(|w| ms(190, 1000).contains(w)),
            "{waits:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_send_late_before_its_wait_counts_only_the_wait() {
        let plan = Arc::new(offsets(&[0.0, 0.0], 0.0, 1.0, 0.0).unwrap());
        let waits = Arc::new(std::sync::Mutex::new(vec![Duration::MAX; 2]));
        let log = Arc::clone(&waits);
        let (_stop_tx, stop_rx) = watch::channel(false);
        let sends = drive(
            plan,
            Instant::now(),
            NonZeroUsize::new(1),
            move |i, cap_wait| {
                log.lock().unwrap()[i] = cap_wait;
                if i == 0 {
                    std::thread::sleep(Duration::from_millis(100));
                }
                async { tokio::time::sleep(Duration::from_millis(100)).await }
            },
            stop_rx,
        )
        .await
        .unwrap();
        sends.wait().await;
        let waits = waits.lock().unwrap().clone();
        assert_eq!(waits[0], Duration::ZERO, "{waits:?}");
        let ms = Duration::from_millis;
        assert!(
            (ms(90)..ms(180)).contains(&waits[1]),
            "the wait counts from its start: {waits:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stop_ends_a_cap_wait_at_once() {
        let plan = Arc::new(offsets(&[0.0, 0.0], 0.0, 1.0, 0.0).unwrap());
        let sent = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&sent);
        let seen = Arc::clone(&sent);
        let (stop_tx, stop_rx) = watch::channel(false);
        let start = Instant::now();
        let stopper = tokio::spawn(async move {
            while seen.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            stop_tx.send(true).unwrap();
            stop_tx
        });
        let sends = tokio::time::timeout(
            Duration::from_secs(5),
            drive(
                plan,
                start,
                NonZeroUsize::new(1),
                move |_i, _| {
                    counter.fetch_add(1, Ordering::SeqCst);
                    std::future::pending::<()>()
                },
                stop_rx,
            ),
        )
        .await
        .expect("the stop ends the cap wait")
        .unwrap();
        assert_eq!(sent.load(Ordering::SeqCst), 1, "no send after the stop");
        assert_eq!(sends.len(), 1, "the first send stays in flight");
        drop(stopper.await.unwrap());
    }
}
