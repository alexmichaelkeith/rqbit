use arc_swap::ArcSwapOption;
use governor::InsufficientCapacity;
use serde::Deserialize;
use serde::Serialize;
use std::num::NonZeroU32;
use std::sync::Arc;
use tokio::{
    sync::Mutex,
    time::{Duration, Instant},
};

#[derive(Default, Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct LimitsConfig {
    pub upload_bps: Option<NonZeroU32>,
    pub download_bps: Option<NonZeroU32>,
}

struct ConfiguredRate {
    bps: NonZeroU32,
    // One waiting peer sleeps at a time. Tokio's FIFO mutex gives every
    // peer a turn, and dropping the wait spends no bytes.
    bucket: Mutex<ByteBucket>,
}

// Credit in billionths of a byte. Rounding a *per-byte* interval down to
// whole nanoseconds overpays fast connections, reaching zero above 1 GB/s.
// Rounding only the wait for a complete block avoids this and keeps the
// fractional remainder between calls, including short final pieces.
const SCALE: u128 = 1_000_000_000;

struct ByteBucket {
    last: Instant,
    credit: u128,
}

impl ConfiguredRate {
    fn burst(bps: NonZeroU32) -> u32 {
        bps.get().max(librqbit_core::constants::CHUNK_SIZE)
    }

    fn new(bps: NonZeroU32) -> Self {
        Self {
            bps,
            bucket: Mutex::new(ByteBucket {
                last: Instant::now(),
                credit: u128::from(Self::burst(bps)) * SCALE,
            }),
        }
    }

    async fn acquire(&self, size: NonZeroU32) -> crate::Result<()> {
        let burst = Self::burst(self.bps);
        if size.get() > burst {
            return Err(InsufficientCapacity(burst).into());
        }
        let cost = u128::from(size.get()) * SCALE;
        let ceiling = u128::from(burst) * SCALE;
        let rate = u128::from(self.bps.get());
        let mut bucket = self.bucket.lock().await;
        loop {
            let now = Instant::now();
            let elapsed = now.saturating_duration_since(bucket.last).as_nanos();
            bucket.last = now;
            bucket.credit = (bucket.credit + elapsed * rate).min(ceiling);
            if bucket.credit >= cost {
                bucket.credit -= cost;
                return Ok(());
            }
            // At the minimum rate a single wait cannot exceed one block
            // in seconds. Recheck on wake so timer granularity never adds debt.
            let wait_ns = u64::try_from((cost - bucket.credit).div_ceil(rate))
                .expect("block wait fits in nanoseconds");
            tokio::time::sleep_until(now + Duration::from_nanos(wait_ns)).await;
        }
    }
}

struct Limit {
    limiter: ArcSwapOption<ConfiguredRate>,
    changed: tokio::sync::Notify,
}

impl Limit {
    fn new_inner(bps: Option<NonZeroU32>) -> Option<Arc<ConfiguredRate>> {
        bps.map(|rate| Arc::new(ConfiguredRate::new(rate)))
    }

    fn new(bps: Option<NonZeroU32>) -> Self {
        Self {
            limiter: ArcSwapOption::new(Self::new_inner(bps)),
            changed: Default::default(),
        }
    }

    async fn acquire(&self, size: NonZeroU32) -> crate::Result<()> {
        loop {
            let changed = self.changed.notified();
            let Some(rl) = self.limiter.load_full() else {
                return Ok(());
            };
            tokio::select! {
                biased;
                _ = changed => continue,
                result = rl.acquire(size) => return result,
            }
        }
    }

    fn set(&self, limit: Option<NonZeroU32>) {
        if self.get() != limit {
            self.limiter.store(Self::new_inner(limit));
            self.changed.notify_waiters();
        }
    }

    fn get(&self) -> Option<NonZeroU32> {
        self.limiter.load().as_ref().map(|rate| rate.bps)
    }
}

pub struct Limits {
    down: Limit,
    up: Limit,
}

impl Limits {
    pub fn new(config: LimitsConfig) -> Self {
        Self {
            down: Limit::new(config.download_bps),
            up: Limit::new(config.upload_bps),
        }
    }

    pub async fn prepare_for_upload(&self, len: NonZeroU32) -> crate::Result<()> {
        self.up.acquire(len).await
    }

    pub async fn prepare_for_download(&self, len: NonZeroU32) -> crate::Result<()> {
        self.down.acquire(len).await
    }

    pub fn set_upload_bps(&self, bps: Option<NonZeroU32>) {
        self.up.set(bps);
    }

    pub fn set_download_bps(&self, bps: Option<NonZeroU32>) {
        self.down.set(bps);
    }

    pub fn get_upload_bps(&self) -> Option<NonZeroU32> {
        self.up.get()
    }

    pub fn get_download_bps(&self) -> Option<NonZeroU32> {
        self.down.get()
    }

    pub fn get_config(&self) -> LimitsConfig {
        LimitsConfig {
            upload_bps: self.get_upload_bps(),
            download_bps: self.get_download_bps(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
pub struct TorrentLimits {
    pub peer_limit: usize,
    #[serde(flatten)]
    pub rates: LimitsConfig,
}

// Incoming sockets must never wait for an outbound connection to release
// capacity. Only the single peer-adder task waits for a free slot.
#[derive(Default)]
struct PeerUsage {
    used: usize,
    configured: Option<usize>,
}

pub(crate) struct PeerLimit {
    session_default: usize,
    usage: parking_lot::Mutex<PeerUsage>,
    available: tokio::sync::Notify,
}

pub(crate) struct PeerPermit(Arc<PeerLimit>);

impl Drop for PeerPermit {
    fn drop(&mut self) {
        self.0.usage.lock().used -= 1;
        self.0.available.notify_one();
    }
}

impl PeerLimit {
    pub fn new(configured: Option<usize>, session_default: usize) -> Arc<Self> {
        Arc::new(Self {
            session_default,
            usage: parking_lot::Mutex::new(PeerUsage {
                used: 0,
                configured,
            }),
            available: Default::default(),
        })
    }

    pub fn get(&self) -> usize {
        self.configured().unwrap_or(self.session_default)
    }

    pub fn configured(&self) -> Option<usize> {
        self.usage.lock().configured
    }

    pub fn set(&self, limit: Option<usize>) {
        self.usage.lock().configured = limit;
        self.available.notify_one();
    }

    pub fn try_acquire(self: &Arc<Self>) -> Option<PeerPermit> {
        let mut usage = self.usage.lock();
        if usage.used >= usage.configured.unwrap_or(self.session_default) {
            return None;
        }
        usage.used += 1;
        Some(PeerPermit(self.clone()))
    }

    pub async fn acquire(self: &Arc<Self>) -> PeerPermit {
        loop {
            if let Some(permit) = self.try_acquire() {
                return permit;
            }
            self.available.notified().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn torrent_limits_shrink_wait_and_grow_without_dropping_active_peers() {
        let peers = PeerLimit::new(None, 2);
        let a = peers.try_acquire().unwrap();
        let b = peers.try_acquire().unwrap();
        let waiting = peers.acquire();
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        peers.set(Some(1));
        drop(a);
        assert!(futures::poll!(&mut waiting).is_pending());
        peers.set(None);
        assert!(futures::poll!(&mut waiting).is_ready());
        drop(b);
        assert!(peers.try_acquire().is_some());
    }

    #[tokio::test]
    async fn torrent_limits_allow_a_block_at_low_rates_and_wake_on_change() {
        let rates = Limits::new(LimitsConfig {
            upload_bps: NonZeroU32::new(1024),
            ..Default::default()
        });
        let block = NonZeroU32::new(16384).unwrap();
        rates.prepare_for_upload(block).await.unwrap();
        let wait = rates.prepare_for_upload(block);
        tokio::pin!(wait);
        assert!(futures::poll!(&mut wait).is_pending());
        rates.set_upload_bps(None);
        assert!(matches!(
            futures::poll!(&mut wait),
            std::task::Poll::Ready(Ok(()))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn torrent_limits_keep_exact_byte_rates_above_one_gigabyte_per_second() {
        for bps in [700_000_000, 1_000_000_001, u32::MAX] {
            let size = NonZeroU32::new(bps).unwrap();
            let limits = Limits::new(LimitsConfig {
                download_bps: Some(size),
                upload_bps: None,
            });
            limits.prepare_for_download(size).await.unwrap();
            let waiting = limits.prepare_for_download(size);
            tokio::pin!(waiting);
            assert!(futures::poll!(&mut waiting).is_pending());
            tokio::time::advance(Duration::from_millis(999)).await;
            assert!(futures::poll!(&mut waiting).is_pending());
            tokio::time::advance(Duration::from_millis(2)).await;
            assert!(matches!(
                futures::poll!(&mut waiting),
                std::task::Poll::Ready(Ok(()))
            ));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn torrent_limits_cancellation_preserves_credit_and_fifo_order() {
        let limits = Limits::new(LimitsConfig {
            upload_bps: NonZeroU32::new(3),
            download_bps: None,
        });
        let block = NonZeroU32::new(librqbit_core::constants::CHUNK_SIZE).unwrap();
        let one = NonZeroU32::new(1).unwrap();
        limits.prepare_for_upload(block).await.unwrap();
        let mut slow = Box::pin(limits.prepare_for_upload(block));
        let next = limits.prepare_for_upload(one);
        tokio::pin!(next);
        assert!(futures::poll!(&mut slow).is_pending());
        tokio::time::advance(Duration::from_millis(500)).await;
        // A short piece should not repeatedly jump ahead of a block.
        assert!(futures::poll!(&mut next).is_pending());
        drop(slow);
        assert!(matches!(
            futures::poll!(&mut next),
            std::task::Poll::Ready(Ok(()))
        ));
        // Half a byte of credit remains. No per-call rounding of fractions.
        tokio::time::advance(Duration::from_millis(167)).await;
        let mut third = Box::pin(limits.prepare_for_upload(one));
        assert!(matches!(
            futures::poll!(&mut third),
            std::task::Poll::Ready(Ok(()))
        ));
        assert!(
            limits
                .prepare_for_upload(NonZeroU32::new(block.get() + 1).unwrap())
                .await
                .is_err()
        );
    }
}
