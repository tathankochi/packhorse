use std::time::Duration;

/// How long to wait before trying again: the pause doubles each time up to a limit.
///
/// Each pause is shortened by a random part of up to one half, so that many messages that failed
/// together don't all come back in the same moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Backoff {
    first: Duration,
    limit: Duration,
}

impl Backoff {
    /// Waits about `first` after the first failure, then twice as long each time, never more
    /// than `limit`.
    pub const fn new(first: Duration, limit: Duration) -> Self {
        Self { first, limit }
    }

    /// The pause after a number of failures in a row. One failure is `failures == 1`.
    pub fn delay(&self, failures: u32) -> Duration {
        let doublings = failures.saturating_sub(1).min(31);
        // The last limit, about 136 years, keeps the multiplication below from overflowing.
        let full = self
            .first
            .saturating_mul(1 << doublings)
            .min(self.limit)
            .min(Duration::from_secs(u32::MAX.into()));
        full.mul_f64(1.0 - fastrand::f64() / 2.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grows_up_to_the_limit() {
        let backoff = Backoff::new(Duration::from_millis(100), Duration::from_secs(5));
        for (failures, full) in [
            (0, 100),
            (1, 100),
            (2, 200),
            (3, 400),
            (7, 5000),
            (u32::MAX, 5000),
        ] {
            for _ in 0..200 {
                let delay = backoff.delay(failures).as_millis();
                assert!((full / 2..=full).contains(&delay), "{failures}: {delay}");
            }
        }
    }

    #[test]
    fn huge_values_do_not_overflow() {
        Backoff::new(Duration::MAX, Duration::MAX).delay(9);
    }
}
