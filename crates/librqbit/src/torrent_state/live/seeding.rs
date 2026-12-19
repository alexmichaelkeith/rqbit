//! Seeding time uses a monotonic clock and accumulates only when selected
//! data is complete and uploads are enabled. Each live torrent with a rule
//! sleeps until its next deadline. Unlimited torrents need no timer.
use std::{num::NonZeroU64, sync::Arc, time::Duration};

use serde::{Deserialize, Serialize};
use tokio::time::Instant;
use tracing::debug_span;

use super::TorrentStateLive;
use crate::{ManagedTorrent, ManagedTorrentState, Session, TransferTotals};

/// The first reached limit pauses a torrent. All limits default to disabled.
/// Embedders may choose the appropriate limits per tracker or category.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SeedLimits {
    pub max_ratio: Option<f64>,
    pub max_seconds: Option<NonZeroU64>,
    pub max_idle_seconds: Option<NonZeroU64>,
}

impl SeedLimits {
    pub(crate) fn validate(self) -> Result<(), SeedLimitError> {
        if self.max_ratio.is_some_and(|v| !v.is_finite() || v <= 0.0) {
            return Err(SeedLimitError::Ratio);
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SeedLimitError {
    #[error("The share ratio must be finite and positive")]
    Ratio,
    #[error("This session no longer manages the torrent")]
    Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SeedLimit {
    Ratio,
    Time,
    Idle,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeedStats {
    pub active: bool,
    pub elapsed_ms: u64,
    pub idle_ms: u64,
    pub paused_by: Option<SeedLimit>,
}

pub(crate) struct Clock {
    configured: SeedLimits,
    limits: SeedLimits,
    elapsed: Duration,
    since: Option<Instant>,
    last_upload: Option<Instant>,
    paused_by: Option<SeedLimit>,
}

fn millis(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}

enum Alarm {
    Sleep(Option<Duration>),
    Pause(SeedLimit),
    Stop,
}

impl Clock {
    pub(crate) fn new(elapsed_ms: u64, limits: SeedLimits) -> Self {
        Self {
            configured: limits,
            limits,
            elapsed: Duration::from_millis(elapsed_ms),
            since: None,
            last_upload: None,
            paused_by: None,
        }
    }

    fn elapsed(&self, now: Instant) -> Duration {
        self.elapsed.saturating_add(
            self.since
                .map(|start| now.saturating_duration_since(start))
                .unwrap_or_default(),
        )
    }

    fn idle(&self, now: Instant) -> Duration {
        self.last_upload
            .map(|last| now.saturating_duration_since(last))
            .unwrap_or_default()
    }

    fn activity(&mut self, now: Instant, active: bool) {
        if self.since.is_some() == active {
            return;
        }
        self.elapsed = self.elapsed(now);
        self.since = active.then_some(now);
        self.last_upload = self.since;
        if active {
            self.paused_by = None;
        }
    }

    fn uploaded(&mut self, now: Instant) -> bool {
        if self.since.is_some() {
            self.last_upload = Some(now);
            return self.limits.max_ratio.is_some();
        }
        false
    }

    fn alarm(&self, now: Instant, totals: TransferTotals, size: u64) -> Alarm {
        if self.since.is_none() {
            return Alarm::Sleep(None);
        }
        // Imported seeds have no network download history.
        let base = if totals.downloaded_bytes == 0 {
            size
        } else {
            totals.downloaded_bytes
        };
        if base > 0
            && self
                .limits
                .max_ratio
                .is_some_and(|ratio| totals.uploaded_bytes as f64 / base as f64 >= ratio)
        {
            return Alarm::Pause(SeedLimit::Ratio);
        }
        let mut wait = None;
        for (limit, elapsed, reason) in [
            (self.limits.max_seconds, self.elapsed(now), SeedLimit::Time),
            (
                self.limits.max_idle_seconds,
                self.idle(now),
                SeedLimit::Idle,
            ),
        ] {
            if let Some(seconds) = limit {
                let remaining = Duration::from_secs(seconds.get()).saturating_sub(elapsed);
                if remaining.is_zero() {
                    return Alarm::Pause(reason);
                }
                wait = Some(wait.map_or(remaining, |current: Duration| current.min(remaining)));
            }
        }
        Alarm::Sleep(wait)
    }
}

impl ManagedTorrent {
    /// The explicit per-torrent limits. Empty means inherit session policy.
    pub fn configured_seed_limits(&self) -> SeedLimits {
        self.shared.seeding.lock().configured
    }

    /// The effective limits, including category and tracker policy.
    pub fn seed_limits(&self) -> SeedLimits {
        self.shared.seeding.lock().limits
    }

    pub fn seed_stats(&self) -> SeedStats {
        let clock = self.shared.seeding.lock();
        let now = Instant::now();
        SeedStats {
            active: clock.since.is_some(),
            elapsed_ms: millis(clock.elapsed(now)),
            idle_ms: millis(clock.idle(now)),
            paused_by: clock.paused_by,
        }
    }
}

impl Session {
    pub async fn update_seed_limits(
        &self,
        torrent: &Arc<ManagedTorrent>,
        limits: SeedLimits,
    ) -> Result<(), SeedLimitError> {
        limits.validate()?;
        if !self
            .get(torrent.id().into())
            .is_some_and(|t| Arc::ptr_eq(&t, torrent))
        {
            return Err(SeedLimitError::Missing);
        }
        torrent.shared.seeding.lock().configured = limits;
        self.apply_seed_rules(torrent);
        self.try_update_persistence_metadata(torrent).await;
        Ok(())
    }

    pub(crate) fn apply_seed_rules(&self, torrent: &ManagedTorrent) {
        {
            let mut clock = torrent.shared.seeding.lock();
            let effective = if clock.configured == SeedLimits::default() {
                self.seed_rules.read().inherited(torrent)
            } else {
                clock.configured
            };
            if clock.limits == effective {
                return;
            }
            clock.limits = effective;
        }
        if let Some(live) = torrent.live() {
            live.watch_seed_limits();
            live.seed_alarm.notify_one();
        }
    }
}

impl TorrentStateLive {
    pub(super) fn set_seeding(&self, complete: bool) {
        let mut clock = self.shared.seeding.lock();
        clock.activity(
            Instant::now(),
            complete
                && !self.shared.options.disable_upload()
                && !self.cancellation_token.is_cancelled(),
        );
        if clock.limits != SeedLimits::default() {
            self.seed_alarm.notify_one();
        }
    }

    pub(super) fn seed_upload(&self) {
        let mut clock = self.shared.seeding.lock();
        if clock.uploaded(Instant::now()) {
            // Only wake for a ratio that has actually reached the threshold.
            let totals = self.shared.transfers.snapshot();
            if matches!(
                clock.alarm(Instant::now(), totals, self.metadata.payload_length()),
                Alarm::Pause(_)
            ) {
                self.seed_alarm.notify_one();
            }
        }
    }

    pub(super) fn watch_seed_limits(self: &Arc<Self>) {
        if self.shared.seeding.lock().limits == SeedLimits::default() {
            return;
        }
        let Some(session) = self.shared.session.upgrade() else {
            return;
        };
        self.seed_task.call_once(|| {
            let live = self.clone();
            // The task belongs to the session so it can persist the pause and
            // finish the stopped announce after cancelling the live state.
            session.spawn(
                debug_span!(parent:self.shared.span.clone(),"seed_limits"),
                "seed_limits",
                async move {
                    loop {
                        if live.cancellation_token.is_cancelled() {
                            return Ok(());
                        }
                        let Some(session) = live.shared.session.upgrade() else {
                            return Ok(());
                        };
                        let Some(torrent) = session.get(live.shared.id.into()) else {
                            return Ok(());
                        };
                        let (alarm, trackers) = live.check_seed_limit(&torrent)?;
                        match alarm {
                            Alarm::Stop => return Ok(()),
                            Alarm::Pause(_) => {
                                session.activity.refresh();
                                session.try_update_persistence_metadata(&torrent).await;
                                if let Some(trackers) = trackers {
                                    trackers.stop().await;
                                }
                                return Ok(());
                            }
                            Alarm::Sleep(delay) => {
                                drop(torrent);
                                drop(session);
                                let timer = async {
                                    match delay {
                                        Some(d) => {
                                            tokio::time::sleep(d.min(Duration::from_secs(86400)))
                                                .await
                                        }
                                        None => std::future::pending::<()>().await,
                                    }
                                };
                                tokio::select! {
                                    _ = live.cancellation_token.cancelled() => return Ok(()),
                                    _ = live.seed_alarm.notified() => {},
                                    _ = timer => {},
                                }
                            }
                        }
                    }
                },
            );
        });
    }

    fn check_seed_limit(
        self: &Arc<Self>,
        torrent: &ManagedTorrent,
    ) -> anyhow::Result<(Alarm, Option<tracker_comms::TrackerHandle>)> {
        let mut state = torrent.locked.write();
        if !matches!(&state.state,ManagedTorrentState::Live(live) if Arc::ptr_eq(live,self)) {
            return Ok((Alarm::Stop, None));
        }
        let alarm = self.shared.seeding.lock().alarm(
            Instant::now(),
            torrent.transfer_totals(),
            self.metadata.payload_length(),
        );
        if let Alarm::Pause(reason) = alarm {
            let paused = self.pause()?;
            self.shared.seeding.lock().paused_by = Some(reason);
            state.paused = true;
            state.state = ManagedTorrentState::Paused(paused);
            torrent.state_change_notify.notify_waiters();
            return Ok((alarm, self.take_trackers()));
        }
        Ok((alarm, None))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seed_clock_counts_only_active_time_and_uploads_restart_the_idle_period() {
        let mut clock = Clock::new(
            1000,
            SeedLimits {
                max_idle_seconds: NonZeroU64::new(5),
                max_seconds: NonZeroU64::new(12),
                ..Default::default()
            },
        );
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let check = |clock: &Clock, t| clock.alarm(at(t), TransferTotals::default(), 1);
        clock.activity(at(10), true);
        clock.uploaded(at(14));
        assert!(matches!(check(&clock,17),Alarm::Sleep(Some(d)) if d==Duration::from_secs(2)));
        assert!(matches!(check(&clock, 19), Alarm::Pause(SeedLimit::Idle)));
        clock.activity(at(19), false);
        assert_eq!(clock.elapsed(at(120)), Duration::from_secs(10));
        assert_eq!(clock.idle(at(120)), Duration::ZERO);
        clock.activity(at(121), true);
        assert!(matches!(check(&clock,122),Alarm::Sleep(Some(d)) if d==Duration::from_secs(1)));
        assert!(matches!(check(&clock, 123), Alarm::Pause(SeedLimit::Time)));
    }

    #[test]
    fn seed_clock_ratio_uses_payload_size_for_imports_or_lifetime_downloaded_bytes() {
        let now = Instant::now();
        let mut clock = Clock::new(
            0,
            SeedLimits {
                max_ratio: Some(1.5),
                ..Default::default()
            },
        );
        clock.activity(now, true);
        let reached = |uploaded_bytes, downloaded_bytes| {
            matches!(
                clock.alarm(
                    now,
                    TransferTotals {
                        uploaded_bytes,
                        downloaded_bytes
                    },
                    100
                ),
                Alarm::Pause(SeedLimit::Ratio)
            )
        };
        assert!(!reached(149, 0));
        assert!(reached(150, 0));
        assert!(!reached(150, 200));
        assert!(reached(300, 200));
    }
}
