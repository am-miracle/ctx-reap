use std::time::Duration;

use super::Epoch;

/// token thresholds are local estimates of the projection's input tokens
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdvancePolicy {
    pub high_watermark: u64,
    pub low_watermark: u64,
    pub min_reduction: u64,
    pub cache_retention: Duration,
    pub cached_token_cost_percent: u64,
    pub payback_requests: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct AdvanceInput<'a> {
    pub epoch: Epoch,
    pub estimated_tokens: u64,
    /// estimated savings per compactable exchange outside the retained window, oldest first
    pub savings: &'a [u64],
    /// estimate of the projection ahead of the oldest candidate, which an advance keeps cached
    pub unchanged_tokens: u64,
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

        if exchanges == 0 || saved_tokens < self.min_reduction {
            return None;
        }
        if trigger == Trigger::Pressure
            && input.estimated_tokens <= self.ceiling()
            && !self.pays_back(input, saved_tokens)
        {
            return None;
        }
        Some(Advance {
            trigger,
            exchanges,
            saved_tokens,
        })
    }

    /// past this estimate pressure advances even when it does not pay back, so a
    /// growing history still reaches the provider in a size it accepts
    pub fn ceiling(&self) -> u64 {
        self.high_watermark
            .saturating_add(self.high_watermark.saturating_sub(self.low_watermark) / 2)
    }

    /// the least `advance` may still save after outlines spend part of its reduction,
    /// so the advance committed meets the same conditions as the one chosen
    pub fn required_savings(&self, input: &AdvanceInput, advance: &Advance) -> u64 {
        let required = match advance.trigger {
            Trigger::Pressure => {
                let reach = advance
                    .saved_tokens
                    .min(input.estimated_tokens.saturating_sub(self.low_watermark));
                let payback = if input.estimated_tokens <= self.ceiling() {
                    self.payback_savings(input)
                } else {
                    0
                };
                reach.max(payback)
            }
            Trigger::Request | Trigger::ColdPrefix => 0,
        };
        required.max(self.min_reduction)
    }

    fn pays_back(&self, input: &AdvanceInput, saved_tokens: u64) -> bool {
        saved_tokens >= self.payback_savings(input)
    }

    /// the least saving that, at the cached price, repays the rebuilt prefix at the
    /// uncached price over `payback_requests`; the tokens removed would mostly have
    /// been cached, while the rebuilt prefix is reprocessed in full once. Solves
    /// `saved × c × n ≥ (estimated − unchanged − saved) × (100 − c)` for `saved`.
    fn payback_savings(&self, input: &AdvanceInput) -> u64 {
        let cached = u128::from(self.cached_token_cost_percent.min(100));
        let changed = u128::from(
            input
                .estimated_tokens
                .saturating_sub(input.unchanged_tokens),
        );
        let weight = cached * u128::from(self.payback_requests) + (100 - cached);
        if weight == 0 {
            return 0;
        }
        u64::try_from((changed * (100 - cached)).div_ceil(weight)).unwrap_or(u64::MAX)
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
        cached_token_cost_percent: 100,
        payback_requests: 20,
    };

    const PRICED: AdvancePolicy = AdvancePolicy {
        cached_token_cost_percent: 10,
        ..POLICY
    };

    fn input(estimated_tokens: u64, savings: &[u64]) -> AdvanceInput<'_> {
        AdvanceInput {
            epoch: Epoch(2),
            estimated_tokens,
            savings,
            unchanged_tokens: 0,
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

    #[test]
    fn pressure_waits_while_the_savings_would_not_repay_the_rebuilt_prefix() {
        // 2,500 saved at 10% over 20 requests is 5,000; rebuilding 8,000 at 90% is 7,200
        let small = input(10_500, &[2_500]);
        // 4,500 saved is worth 9,000 and rebuilds 6,500, which costs 5,850
        let large = input(11_000, &[4_500]);

        assert_eq!(PRICED.evaluate(&small), None);
        assert_eq!(
            POLICY.evaluate(&small),
            advance(Trigger::Pressure, 1, 2_500)
        );
        assert_eq!(
            PRICED.evaluate(&large),
            advance(Trigger::Pressure, 1, 4_500)
        );
    }

    #[test]
    fn outlines_may_spend_only_what_the_payback_check_leaves() {
        // close watermarks: reaching 9,000 needs only 1,500 of the 4,500 saved
        let close = AdvancePolicy {
            low_watermark: 9_000,
            ..PRICED
        };
        let chosen = input(10_500, &[4_500]);
        let advance = close.evaluate(&chosen).unwrap();

        // 10,500 × 90 / 290 rounds up to 3,259
        let required = close.required_savings(&chosen, &advance);
        assert_eq!(required, 3_259);
        assert!(close.pays_back(&chosen, required));
        assert!(!close.pays_back(&chosen, required - 1));

        let past_ceiling = input(10_501, &[4_500]);
        let advance = close.evaluate(&past_ceiling).unwrap();
        assert_eq!(close.required_savings(&past_ceiling, &advance), 1_501);
        let requested = AdvanceInput {
            requested: Some(Epoch(2)),
            ..chosen
        };
        let advance = close.evaluate(&requested).unwrap();
        assert_eq!(close.required_savings(&requested, &advance), 500);
    }

    #[test]
    fn the_unchanged_prefix_is_not_counted_as_rebuilt() {
        let behind = AdvanceInput {
            unchanged_tokens: 3_000,
            ..input(10_500, &[2_500])
        };

        assert_eq!(
            PRICED.evaluate(&behind),
            advance(Trigger::Pressure, 1, 2_500)
        );
    }

    #[test]
    fn pressure_advances_past_the_ceiling_even_when_it_does_not_pay_back() {
        assert_eq!(PRICED.ceiling(), 12_000);
        assert_eq!(PRICED.evaluate(&input(12_000, &[1_000])), None);
        assert_eq!(
            PRICED.evaluate(&input(12_001, &[1_000])),
            advance(Trigger::Pressure, 1, 1_000)
        );
    }

    #[test]
    fn requests_and_cold_prefixes_skip_the_payback_check() {
        let requested = AdvanceInput {
            requested: Some(Epoch(2)),
            ..input(4_000, &[600])
        };
        let idle = AdvanceInput {
            idle: Duration::from_secs(301),
            ..input(4_000, &[600])
        };

        assert_eq!(
            PRICED.evaluate(&requested),
            advance(Trigger::Request, 1, 600)
        );
        assert_eq!(PRICED.evaluate(&idle), advance(Trigger::ColdPrefix, 1, 600));
    }
}
