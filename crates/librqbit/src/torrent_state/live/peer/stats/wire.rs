//! Rates are recorded on block transfers. No per-peer timers or scans of
//! idle seed connections are needed, even when nobody polls the API.
use parking_lot::Mutex;
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;

const SECONDS: usize = 5;

#[derive(Debug, Default, Clone, Copy)]
struct Bucket {
    second: u64,
    received: u64,
    sent: u64,
}

#[derive(Debug)]
pub(crate) struct Traffic {
    start: Instant,
    samples: [Bucket; SECONDS],
    pub interested: bool,
    pub peer_choking: bool,
}

impl Default for Traffic {
    fn default() -> Self {
        Self {
            start: Instant::now(),
            samples: Default::default(),
            interested: false,
            peer_choking: true,
        }
    }
}

impl Traffic {
    pub(crate) fn record(&mut self, received: u64, sent: u64) {
        let second = self.start.elapsed().as_secs();
        let slot = usize::try_from(second % SECONDS as u64).expect("sample slot fits in usize");
        let bucket = &mut self.samples[slot];
        if bucket.second != second {
            *bucket = Bucket {
                second,
                ..Default::default()
            };
        }
        bucket.received += received;
        bucket.sent += sent;
    }

    pub(crate) fn elapsed(&self) -> Duration {
        self.start.elapsed()
    }

    pub(crate) fn rates(&self, elapsed: Duration) -> (u64, u64) {
        let first = elapsed.as_secs().saturating_sub(SECONDS as u64 - 1);
        let window = elapsed.saturating_sub(Duration::from_secs(first));
        let millis = u64::try_from(window.as_millis())
            .expect("five-second sample fits in millis")
            .max(1000);
        let mut downloaded = 0;
        let mut uploaded = 0;
        for sample in self.samples.iter().filter(|sample| sample.second >= first) {
            downloaded += sample.received;
            uploaded += sample.sent;
        }
        (downloaded * 1000 / millis, uploaded * 1000 / millis)
    }
}

#[derive(Debug)]
pub(crate) struct Wire {
    pub traffic: Arc<Mutex<Traffic>>,
    pub incoming: bool,
    pub encrypted: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_rates_age_out_without_a_background_timer() {
        let mut traffic = Traffic::default();
        traffic.record(420, 80);
        traffic.record(80, 20);
        assert_eq!(traffic.rates(Duration::from_millis(500)), (500, 100));
        assert_eq!(traffic.rates(Duration::from_secs(2)), (250, 50));
        assert_eq!(traffic.rates(Duration::from_secs(5)), (0, 0));
        traffic.start -= Duration::from_secs(5);
        traffic.record(2000, 4000);
        assert_eq!(traffic.rates(Duration::from_secs(5)), (500, 1000));
    }
}
