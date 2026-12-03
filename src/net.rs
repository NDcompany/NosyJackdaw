//! Shared network rate-limiting primitives.

use std::fmt;
use std::time::Duration;

use tokio::sync::Mutex;
use tokio::time::{sleep_until, Instant};

/// Error returned when constructing a [`RateLimiter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimitError {
    msg: &'static str,
}

impl fmt::Display for RateLimitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.msg)
    }
}

impl std::error::Error for RateLimitError {}

/// Token-pacing rate limiter enforcing at most `qps` operations per second.
pub struct RateLimiter {
    interval: Duration,
    next_allowed: Mutex<Instant>,
}

impl RateLimiter {
    /// Create a rate limiter allowing at most `qps` acquisitions per second.
    pub fn new(qps: u32) -> Result<Self, RateLimitError> {
        if qps == 0 {
            return Err(RateLimitError {
                msg: "qps must be greater than 0",
            });
        }
        Ok(Self {
            interval: Duration::from_secs(1) / qps,
            next_allowed: Mutex::new(Instant::now()),
        })
    }

    /// Wait until the next rate-limit slot is available.
    pub async fn acquire(&self) {
        let sleep_target = {
            let mut next = self.next_allowed.lock().await;
            let now = Instant::now();
            if now >= *next {
                *next = now + self.interval;
                None
            } else {
                let slot = *next;
                *next = slot + self.interval;
                Some(slot)
            }
        };

        if let Some(target) = sleep_target {
            sleep_until(target).await;
        }
    }
}
