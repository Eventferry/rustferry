use std::time::Duration;

use crate::types::PublishErrorKind;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum BackoffStrategy {
    Fixed,
    Linear,
    Exponential,
}

#[derive(Debug, Clone)]
pub struct RetryConfig {
    pub max_attempts: i32,
    pub strategy: BackoffStrategy,
    pub base: Duration,
    pub max: Duration,
    /// Full jitter: the delay is drawn uniformly from `[0, delay]`.
    pub jitter: bool,
    pub backpressure_delay: Duration,
    pub quota_multiplier: u32,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            strategy: BackoffStrategy::Exponential,
            base: Duration::from_millis(200),
            max: Duration::from_millis(30_000),
            jitter: true,
            backpressure_delay: Duration::from_millis(1_000),
            quota_multiplier: 5,
        }
    }
}

/// Delay before the next retry; `attempt` is the 1-based attempt that just failed.
pub fn compute_backoff(config: &RetryConfig, attempt: i32) -> Duration {
    let base = config.base.as_millis();
    let delay = match config.strategy {
        BackoffStrategy::Fixed => base,
        BackoffStrategy::Linear => base.saturating_mul(attempt.max(0) as u128),
        // The exponent is capped so the shift cannot overflow before clamping.
        BackoffStrategy::Exponential => base << attempt.saturating_sub(1).clamp(0, 30),
    };
    let delay = delay.min(config.max.as_millis()) as u64;
    let delay = if config.jitter {
        fastrand::u64(0..=delay)
    } else {
        delay
    };
    Duration::from_millis(delay)
}

/// Delay until the next attempt, or `None` when the record must not be retried.
/// The relay does not ask for `Backpressure` and `Fenced`: it requeues those records without a
/// counted attempt. Here the first is treated like `Retriable`, and the second is not retried.
pub fn retry_delay(
    config: &RetryConfig,
    attempts: i32,
    kind: PublishErrorKind,
) -> Option<Duration> {
    use PublishErrorKind::*;
    match kind {
        Fatal | Poison | Fenced => return None,
        Retriable | Backpressure | Quota => {}
    }
    if attempts >= config.max_attempts {
        return None;
    }
    let delay = compute_backoff(config, attempts);
    Some(if kind == Quota {
        delay
            .saturating_mul(config.quota_multiplier)
            .min(config.max.saturating_mul(10))
    } else {
        delay
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::PublishErrorKind::*;
    use BackoffStrategy::*;
    use std::time::Duration;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }
    fn cfg(strategy: BackoffStrategy) -> RetryConfig {
        RetryConfig {
            strategy,
            base: ms(100),
            max: ms(1_000),
            jitter: false,
            ..RetryConfig::default()
        }
    }

    #[test]
    fn defaults_match_the_ts_relay() {
        let d = RetryConfig::default();
        assert_eq!(
            (d.max_attempts, d.base, d.max, d.jitter),
            (5, ms(200), ms(30_000), true)
        );
        assert_eq!((d.backpressure_delay, d.quota_multiplier), (ms(1_000), 5));
        assert_eq!(d.strategy, BackoffStrategy::Exponential);
    }
    #[test]
    fn strategies_scale_and_clamp() {
        assert_eq!(compute_backoff(&cfg(Fixed), 3), ms(100));
        assert_eq!(compute_backoff(&cfg(Linear), 3), ms(300));
        assert_eq!(compute_backoff(&cfg(Exponential), 3), ms(400));
        assert_eq!(compute_backoff(&cfg(Exponential), 1_000), ms(1_000)); // no overflow
    }
    #[test]
    fn jitter_stays_within_zero_and_the_delay() {
        let c = RetryConfig {
            jitter: true,
            ..cfg(Fixed)
        };
        assert!((0..1_000).all(|_| compute_backoff(&c, 1) <= ms(100)));
    }
    #[test]
    fn retry_delay_applies_kind_rules() {
        let c = cfg(Fixed);
        assert_eq!(retry_delay(&c, 1, Retriable), Some(ms(100)));
        assert_eq!(retry_delay(&c, 1, Quota), Some(ms(500))); // x5
        assert_eq!(retry_delay(&c, 5, Retriable), None); // budget spent
        for kind in [Fatal, Poison, Fenced] {
            assert_eq!(retry_delay(&c, 1, kind), None);
        }
        let slow = RetryConfig {
            base: ms(1_000),
            quota_multiplier: 50,
            ..cfg(Fixed)
        };
        assert_eq!(retry_delay(&slow, 1, Quota), Some(ms(10_000))); // capped at max x 10
    }
}
