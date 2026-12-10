use std::time::Duration;

use super::Epoch;

/// token thresholds are local estimates of the projection's input tokens
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdvancePolicy {
    pub high_watermark: u64,
    pub low_watermark: u64,
    pub min_reduction: u64,
    pub cache_retention: Duration,
}

#[derive(Clone, Copy, Debug)]
pub struct AdvanceInput<'a> {
    pub epoch: Epoch,
    pub estimated_tokens: u64,
    /// estimated savings per compactable exchange outside the retained window, oldest first
    pub savings: &'a [u64],
    pub idle: Duration,
    pub definitions_changed: bool,
    /// epoch named by `x-ctx-reap-advance`
    pub requested: Option<Epoch>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trigger {
    Request,
    ColdPrefix,
    Pressure,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Advance {
    pub trigger: Trigger,
    /// how many of the oldest candidates to compact
    pub exchanges: usize,
    pub saved_tokens: u64,
}

impl AdvancePolicy {
    pub fn evaluate(&self, input: &AdvanceInput) -> Option<Advance> {
        let trigger = if input.requested == Some(input.epoch) {
            Trigger::Request
        } else if input.definitions_changed || input.idle > self.cache_retention {
            Trigger::ColdPrefix
        } else if input.estimated_tokens > self.high_watermark {
            Trigger::Pressure
        } else {
            return None;
        };

        // a request or cold prefix forfeits the cache anyway, so it compacts everything
        // eligible; pressure stops at the low watermark to keep the rest of the prefix warm
        let mut exchanges = 0;
        let mut saved_tokens = 0;
        for &saving in input.savings {
            if trigger == Trigger::Pressure
                && input.estimated_tokens.saturating_sub(saved_tokens) < self.low_watermark
            {
                break;
            }
            exchanges += 1;
            saved_tokens += saving;
        }

        (exchanges > 0 && saved_tokens >= self.min_reduction).then_some(Advance {
            trigger,
            exchanges,
            saved_tokens,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const POLICY: AdvancePolicy = AdvancePolicy {
        high_watermark: 10_000,
        low_watermark: 6_000,
        min_reduction: 500,
        cache_retention: Duration::from_secs(300),
    };

    fn input(estimated_tokens: u64, savings: &[u64]) -> AdvanceInput<'_> {
        AdvanceInput {
            epoch: Epoch(2),
            estimated_tokens,
            savings,
            idle: Duration::from_secs(10),
            definitions_changed: false,
            requested: None,
        }
    }

    fn advance(trigger: Trigger, exchanges: usize, saved_tokens: u64) -> Option<Advance> {
        Some(Advance {
            trigger,
            exchanges,
            saved_tokens,
        })
    }

    #[test]
    fn stays_below_the_high_watermark_while_the_cache_is_warm() {
        assert_eq!(POLICY.evaluate(&input(10_000, &[3_000, 3_000])), None);
    }

    #[test]
    fn pressure_compacts_oldest_exchanges_until_below_the_low_watermark() {
        assert_eq!(
            POLICY.evaluate(&input(12_000, &[2_000, 3_000, 2_000, 4_000])),
            advance(Trigger::Pressure, 3, 7_000)
        );
    }

    #[test]
    fn pressure_compacts_everything_when_the_low_watermark_is_out_of_reach() {
        assert_eq!(
            POLICY.evaluate(&input(20_000, &[1_000, 2_000])),
            advance(Trigger::Pressure, 2, 3_000)
        );
    }

    #[test]
    fn cold_prefix_compacts_every_candidate() {
        let idle = AdvanceInput {
            idle: Duration::from_secs(301),
            ..input(4_000, &[600, 700, 800])
        };
        let changed = AdvanceInput {
            definitions_changed: true,
            ..input(4_000, &[600, 700, 800])
        };

        assert_eq!(
            POLICY.evaluate(&idle),
            advance(Trigger::ColdPrefix, 3, 2_100)
        );
        assert_eq!(
            POLICY.evaluate(&changed),
            advance(Trigger::ColdPrefix, 3, 2_100)
        );
    }

    #[test]
    fn request_for_the_current_epoch_compacts_every_candidate() {
        let requested = AdvanceInput {
            requested: Some(Epoch(2)),
            ..input(4_000, &[600, 700])
        };

        assert_eq!(
            POLICY.evaluate(&requested),
            advance(Trigger::Request, 2, 1_300)
        );
    }

    #[test]
    fn stale_request_is_not_a_trigger() {
        let stale = AdvanceInput {
            requested: Some(Epoch(1)),
            ..input(4_000, &[600, 700])
        };
        let stale_under_pressure = AdvanceInput {
            requested: Some(Epoch(1)),
            ..input(12_000, &[7_000])
        };

        assert_eq!(POLICY.evaluate(&stale), None);
        assert_eq!(
            POLICY.evaluate(&stale_under_pressure),
            advance(Trigger::Pressure, 1, 7_000)
        );
    }

    #[test]
    fn stays_when_the_reduction_is_below_the_minimum() {
        let requested = AdvanceInput {
            requested: Some(Epoch(2)),
            ..input(4_000, &[200, 200])
        };

        assert_eq!(POLICY.evaluate(&requested), None);
        assert_eq!(POLICY.evaluate(&input(12_000, &[])), None);
        assert_eq!(POLICY.evaluate(&input(12_000, &[499])), None);
    }
}
