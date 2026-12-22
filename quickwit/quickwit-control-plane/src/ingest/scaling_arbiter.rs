// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::num::NonZeroUsize;

use quickwit_common::{rate_limited_error, shared_consts};
use quickwit_config::IngestApiConfig;
use tokio::sync::watch;

use crate::metrics::SCALE_UPS_DENIED_TOTAL;
use crate::model::ShardStats;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum ScalingMode {
    /// Scale up by adding this number of shards
    Up(usize),
    /// Scale down by removing this number of shards
    Down(usize),
}

pub(crate) struct ScalingArbiter {
    // Threshold in MiB/s below which we decrease the number of shards.
    scale_down_shards_threshold_mib_per_sec: f32,
    // Per shard threshold in MiB/s above which we increase the number of shards.
    //
    // We want scaling up to be reactive, so we first inspect the short
    // term threshold.
    //
    // However, this threshold is based on a very short window of time: 5s.
    //
    // In order to avoid having back and forth scaling up and down in response to temporary
    // punctual spikes of a few MB, we also compute what would be the long term ingestion rate
    // after scaling up, and double check that it is above the long term threshold.
    scale_up_shards_short_term_threshold_mib_per_sec: f32,
    scale_up_shards_long_term_threshold_mib_per_sec: f32,
    // The max increase factor of the number of shards in one scale up operation
    shard_scale_up_factor: f32,
    // The max number of shards that can be closed in one scale down operation.
    shard_scale_down_step: NonZeroUsize,
    // The number of shards scale ups may still open across the cluster, `None` if unbounded.
    shard_budget_rx: watch::Receiver<Option<usize>>,
}

impl ScalingArbiter {
    pub fn new(
        ingest_api_config: &IngestApiConfig,
        shard_budget_rx: watch::Receiver<Option<usize>>,
    ) -> ScalingArbiter {
        let max_shard_throughput_mib_per_sec: f32 =
            ingest_api_config.shard_throughput_limit.as_u64() as f32 / shared_consts::MIB as f32;
        ScalingArbiter {
            scale_up_shards_short_term_threshold_mib_per_sec: max_shard_throughput_mib_per_sec
                * ingest_api_config.shard_scale_up_short_term_ratio,
            scale_up_shards_long_term_threshold_mib_per_sec: max_shard_throughput_mib_per_sec
                * ingest_api_config.shard_scale_up_long_term_ratio,
            scale_down_shards_threshold_mib_per_sec: max_shard_throughput_mib_per_sec
                * ingest_api_config.shard_scale_down_ratio,
            shard_scale_down_step: ingest_api_config.shard_scale_down_step,
            shard_scale_up_factor: ingest_api_config.shard_scale_up_factor,
            shard_budget_rx,
        }
    }

    /// Limits a scale up to the shard budget published by the indexing scheduler.
    fn clamp_to_shard_budget(&self, num_shards_to_open: usize) -> usize {
        let Some(shard_budget) = *self.shard_budget_rx.borrow() else {
            return num_shards_to_open;
        };
        if shard_budget == 0 {
            rate_limited_error!(
                limit_per_min = 6,
                "failed to scale up shards: cluster shard budget exhausted"
            );
            SCALE_UPS_DENIED_TOTAL.inc();
        }
        num_shards_to_open.min(shard_budget)
    }

    /// Computes the maximum number of shards we can have without going below
    /// the long term scale up threshold
    fn long_term_scale_up_threshold_max_shards(&self, shard_stats: ShardStats) -> usize {
        (shard_stats.avg_long_term_ingestion_rate * shard_stats.num_open_shards as f32
            / self.scale_up_shards_long_term_threshold_mib_per_sec)
            .floor() as usize
    }

    /// Computes the next number of shards we should have according the scaling factor
    fn scale_up_factor_target_shards(&self, shard_stats: ShardStats) -> usize {
        (shard_stats.num_open_shards as f32 * self.shard_scale_up_factor).ceil() as usize
    }

    /// Computes how many shards to close to get back to the long term scale up threshold, without
    /// going below min_shards and closing at most shard_scale_down_step shards
    fn num_shards_to_close(&self, shard_stats: ShardStats, min_shards: NonZeroUsize) -> usize {
        let target_num_shards = usize::max(
            min_shards.get(),
            self.long_term_scale_up_threshold_max_shards(shard_stats),
        );
        let num_shards_above_target = shard_stats
            .num_open_shards
            .saturating_sub(target_num_shards);
        usize::min(num_shards_above_target, self.shard_scale_down_step.get())
    }

    /// Scale based on the "per shard average" metric
    ///
    /// Returns `None` when there are no open shards because in that case routers are expected to
    /// make the [`quickwit_proto::control_plane::GetOrCreateOpenShardsRequest`]
    pub(crate) fn should_scale(
        &self,
        shard_stats: ShardStats,
        min_shards: NonZeroUsize,
    ) -> Option<ScalingMode> {
        // If ingest is idle, there is nothing to do. Idle shards are automatically closed by
        // ingesters (see `quickwit_ingest::ingest_v2::idle::CloseIdleShardsTask`).
        if shard_stats.num_open_shards == 0 || shard_stats.avg_long_term_ingestion_rate == 0.0 {
            return None;
        }
        if shard_stats.num_open_shards < min_shards.get() {
            let num_shards_to_open = min_shards.get() - shard_stats.num_open_shards;
            let scaling_mode = ScalingMode::Up(num_shards_to_open);
            return Some(scaling_mode);
        }
        // Scale up based on the short term metric value while making sure that
        // the long term value doesn't get near the scale down threshold.
        if shard_stats.avg_short_term_ingestion_rate
            >= self.scale_up_shards_short_term_threshold_mib_per_sec
        {
            let new_calculated_num_shards = usize::min(
                self.long_term_scale_up_threshold_max_shards(shard_stats),
                self.scale_up_factor_target_shards(shard_stats),
            );

            let target_num_shards = usize::max(min_shards.get(), new_calculated_num_shards);

            if target_num_shards > shard_stats.num_open_shards {
                let num_shards_to_open =
                    self.clamp_to_shard_budget(target_num_shards - shard_stats.num_open_shards);
                if num_shards_to_open == 0 {
                    return None;
                }
                let scaling_mode = ScalingMode::Up(num_shards_to_open);
                return Some(scaling_mode);
            }
        }
        // On the other hand, scale down only based on the long term metric value to avoid
        // being sensitive to very short drops in ingestion
        if shard_stats.avg_long_term_ingestion_rate <= self.scale_down_shards_threshold_mib_per_sec
        {
            let num_shards_to_close = self.num_shards_to_close(shard_stats, min_shards);

            if num_shards_to_close > 0 {
                let scaling_mode = ScalingMode::Down(num_shards_to_close);
                return Some(scaling_mode);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use bytesize::ByteSize;
    use quickwit_config::IngestApiConfig;

    use super::{ScalingArbiter, ScalingMode, watch};
    use crate::model::ShardStats;

    fn unbounded_shard_budget_rx() -> watch::Receiver<Option<usize>> {
        watch::channel(None).1
    }

    fn scaling_arbiter_for_test(shard_scale_up_factor: f32) -> ScalingArbiter {
        let mut ingest_api_config = IngestApiConfig::default();
        ingest_api_config.shard_throughput_limit = ByteSize::mib(10);
        ingest_api_config.shard_scale_up_factor = shard_scale_up_factor;
        ScalingArbiter::new(&ingest_api_config, unbounded_shard_budget_rx())
    }

    #[test]
    fn test_scaling_arbiter_respects_shard_budget() {
        let mut ingest_api_config = IngestApiConfig::default();
        ingest_api_config.shard_throughput_limit = ByteSize::mib(10);
        ingest_api_config.shard_scale_up_factor = 2.0;
        let hot_shard_stats = ShardStats {
            num_open_shards: 2,
            num_closed_shards: 0,
            avg_short_term_ingestion_rate: 9.0,
            avg_long_term_ingestion_rate: 9.0,
        };
        let min_shards = NonZeroUsize::MIN;

        let scaling_arbiter = ScalingArbiter::new(&ingest_api_config, unbounded_shard_budget_rx());
        assert_eq!(
            scaling_arbiter.should_scale(hot_shard_stats, min_shards),
            Some(ScalingMode::Up(2))
        );
        let scaling_arbiter = ScalingArbiter::new(&ingest_api_config, watch::channel(Some(1)).1);
        assert_eq!(
            scaling_arbiter.should_scale(hot_shard_stats, min_shards),
            Some(ScalingMode::Up(1))
        );
        let scaling_arbiter = ScalingArbiter::new(&ingest_api_config, watch::channel(Some(0)).1);
        assert_eq!(
            scaling_arbiter.should_scale(hot_shard_stats, min_shards),
            None
        );
        assert_eq!(
            scaling_arbiter.should_scale(hot_shard_stats, NonZeroUsize::new(3).unwrap()),
            Some(ScalingMode::Up(1))
        );
    }

    #[test]
    fn test_scaling_arbiter_one_by_one() {
        // use shard throughput 10MiB to simplify calculations
        // with a factor close to 1 shards are effectively added 1 by 1
        let scaling_arbiter = scaling_arbiter_for_test(1.01);
        assert_eq!(
            scaling_arbiter.should_scale(
                ShardStats {
                    num_open_shards: 0,
                    num_closed_shards: 0,
                    avg_short_term_ingestion_rate: 0.0,
                    avg_long_term_ingestion_rate: 0.0,
                },
                NonZeroUsize::MIN
            ),
            None,
        );
        assert_eq!(
            scaling_arbiter.should_scale(
                ShardStats {
                    num_open_shards: 1,
                    num_closed_shards: 0,
                    avg_short_term_ingestion_rate: 5.0,
                    avg_long_term_ingestion_rate: 6.0,
                },
                NonZeroUsize::MIN
            ),
            None
        );
        assert_eq!(
            scaling_arbiter.should_scale(
                ShardStats {
                    num_open_shards: 1,
                    num_closed_shards: 0,
                    avg_short_term_ingestion_rate: 8.1,
                    avg_long_term_ingestion_rate: 8.1,
                },
                NonZeroUsize::MIN
            ),
            Some(ScalingMode::Up(1))
        );
        assert_eq!(
            scaling_arbiter.should_scale(
                ShardStats {
                    num_open_shards: 2,
                    num_closed_shards: 0,
                    avg_short_term_ingestion_rate: 8.1,
                    avg_long_term_ingestion_rate: 8.1,
                },
                NonZeroUsize::MIN
            ),
            Some(ScalingMode::Up(1))
        );
        assert_eq!(
            scaling_arbiter.should_scale(
                ShardStats {
                    num_open_shards: 2,
                    num_closed_shards: 0,
                    avg_short_term_ingestion_rate: 3.0,
                    avg_long_term_ingestion_rate: 1.5,
                },
                NonZeroUsize::MIN
            ),
            Some(ScalingMode::Down(1))
        );
        assert_eq!(
            scaling_arbiter.should_scale(
                ShardStats {
                    num_open_shards: 1,
                    num_closed_shards: 0,
                    avg_short_term_ingestion_rate: 3.0,
                    avg_long_term_ingestion_rate: 1.5,
                },
                NonZeroUsize::MIN
            ),
            None,
        );
        assert_eq!(
            scaling_arbiter.should_scale(
                ShardStats {
                    num_open_shards: 1,
                    num_closed_shards: 0,
                    avg_short_term_ingestion_rate: 8.0,
                    avg_long_term_ingestion_rate: 3.0,
                },
                NonZeroUsize::MIN
            ),
            None,
        );
    }

    #[test]
    fn test_scaling_arbiter_2x() {
        // use shard throughput 10MiB to simplify calculations
        let scaling_arbiter = scaling_arbiter_for_test(2.);
        assert_eq!(
            scaling_arbiter.should_scale(
                ShardStats {
                    num_open_shards: 0,
                    num_closed_shards: 0,
                    avg_short_term_ingestion_rate: 0.0,
                    avg_long_term_ingestion_rate: 0.0,
                },
                NonZeroUsize::MIN
            ),
            None,
        );
        assert_eq!(
            scaling_arbiter.should_scale(
                ShardStats {
                    num_open_shards: 2,
                    num_closed_shards: 0,
                    avg_short_term_ingestion_rate: 5.0,
                    avg_long_term_ingestion_rate: 6.0,
                },
                NonZeroUsize::MIN
            ),
            None
        );
        assert_eq!(
            scaling_arbiter.should_scale(
                ShardStats {
                    num_open_shards: 1,
                    num_closed_shards: 0,
                    avg_short_term_ingestion_rate: 8.1,
                    avg_long_term_ingestion_rate: 8.1,
                },
                NonZeroUsize::MIN
            ),
            Some(ScalingMode::Up(1))
        );
        assert_eq!(
            scaling_arbiter.should_scale(
                ShardStats {
                    num_open_shards: 2,
                    num_closed_shards: 0,
                    avg_short_term_ingestion_rate: 8.1,
                    avg_long_term_ingestion_rate: 8.1,
                },
                NonZeroUsize::MIN
            ),
            Some(ScalingMode::Up(2))
        );
        assert_eq!(
            scaling_arbiter.should_scale(
                ShardStats {
                    num_open_shards: 2,
                    num_closed_shards: 0,
                    avg_short_term_ingestion_rate: 3.0,
                    avg_long_term_ingestion_rate: 1.5,
                },
                NonZeroUsize::MIN
            ),
            Some(ScalingMode::Down(1))
        );
        assert_eq!(
            scaling_arbiter.should_scale(
                ShardStats {
                    num_open_shards: 1,
                    num_closed_shards: 0,
                    avg_short_term_ingestion_rate: 3.0,
                    avg_long_term_ingestion_rate: 1.5,
                },
                NonZeroUsize::MIN
            ),
            None,
        );
        assert_eq!(
            scaling_arbiter.should_scale(
                ShardStats {
                    num_open_shards: 1,
                    num_closed_shards: 0,
                    avg_short_term_ingestion_rate: 8.0,
                    avg_long_term_ingestion_rate: 3.1,
                },
                NonZeroUsize::MIN
            ),
            None,
        );
        // Scale by just 1 if 2 would bring us too close to the scale down threshold
        assert_eq!(
            scaling_arbiter.should_scale(
                ShardStats {
                    num_open_shards: 2,
                    num_closed_shards: 0,
                    avg_short_term_ingestion_rate: 8.1,
                    avg_long_term_ingestion_rate: 5.,
                },
                NonZeroUsize::MIN
            ),
            Some(ScalingMode::Up(1)),
        );
    }

    #[test]
    fn test_scale_up_computations() {
        // use shard throughput 10MiB to simplify calculations
        let scaling_arbiter = scaling_arbiter_for_test(1.5);

        let shard_stats = ShardStats {
            num_open_shards: 0,
            num_closed_shards: 0,
            avg_short_term_ingestion_rate: 0.,
            avg_long_term_ingestion_rate: 0.,
        };
        assert_eq!(
            scaling_arbiter.long_term_scale_up_threshold_max_shards(shard_stats),
            0
        );
        assert_eq!(
            scaling_arbiter.scale_up_factor_target_shards(shard_stats),
            0
        );

        let shard_stats = ShardStats {
            num_open_shards: 1,
            num_closed_shards: 0,
            avg_short_term_ingestion_rate: 5.0,
            avg_long_term_ingestion_rate: 6.1,
        };
        assert_eq!(
            scaling_arbiter.long_term_scale_up_threshold_max_shards(shard_stats),
            2
        );
        assert_eq!(
            scaling_arbiter.scale_up_factor_target_shards(shard_stats),
            2
        );

        let shard_stats = ShardStats {
            num_open_shards: 2,
            num_closed_shards: 0,
            avg_short_term_ingestion_rate: 5.0,
            avg_long_term_ingestion_rate: 1.1,
        };
        assert_eq!(
            scaling_arbiter.long_term_scale_up_threshold_max_shards(shard_stats),
            0
        );
        assert_eq!(
            scaling_arbiter.scale_up_factor_target_shards(shard_stats),
            3
        );

        let shard_stats = ShardStats {
            num_open_shards: 2,
            num_closed_shards: 0,
            avg_short_term_ingestion_rate: 5.0,
            avg_long_term_ingestion_rate: 6.1,
        };
        assert_eq!(
            scaling_arbiter.long_term_scale_up_threshold_max_shards(shard_stats),
            4
        );
        assert_eq!(
            scaling_arbiter.scale_up_factor_target_shards(shard_stats),
            3
        );

        let shard_stats = ShardStats {
            num_open_shards: 5,
            num_closed_shards: 0,
            avg_short_term_ingestion_rate: 5.0,
            avg_long_term_ingestion_rate: 1.1,
        };
        assert_eq!(
            scaling_arbiter.long_term_scale_up_threshold_max_shards(shard_stats),
            1
        );
        assert_eq!(
            scaling_arbiter.scale_up_factor_target_shards(shard_stats),
            8
        );
    }

    #[test]
    fn test_scaling_arbiter_idle() {
        let scaling_arbiter = scaling_arbiter_for_test(1.5);

        let shard_stats = ShardStats {
            num_open_shards: 0,
            num_closed_shards: 0,
            avg_short_term_ingestion_rate: 0.0,
            avg_long_term_ingestion_rate: 0.0,
        };
        let min_shards = NonZeroUsize::MIN;
        let scaling_mode = scaling_arbiter.should_scale(shard_stats, min_shards);
        assert!(scaling_mode.is_none());

        let shard_stats = ShardStats {
            num_open_shards: 1,
            num_closed_shards: 0,
            avg_short_term_ingestion_rate: 0.0,
            avg_long_term_ingestion_rate: 0.0,
        };
        let min_shards = NonZeroUsize::new(2).unwrap();
        let scaling_mode = scaling_arbiter.should_scale(shard_stats, min_shards);
        assert!(scaling_mode.is_none());
    }

    #[test]
    fn test_scaling_arbiter_min_shards() {
        let scaling_arbiter = scaling_arbiter_for_test(1.5);

        let shard_stats = ShardStats {
            num_open_shards: 1,
            num_closed_shards: 0,
            avg_short_term_ingestion_rate: 5.0,
            avg_long_term_ingestion_rate: 1.0,
        };
        let min_shards = NonZeroUsize::new(5).unwrap();
        let scaling_mode = scaling_arbiter
            .should_scale(shard_stats, min_shards)
            .unwrap();
        assert_eq!(scaling_mode, ScalingMode::Up(4));
    }

    #[test]
    fn test_scaling_arbiter_uses_configured_ratios() {
        let mut ingest_api_config = IngestApiConfig::default();
        ingest_api_config.shard_throughput_limit = ByteSize::mib(10);
        ingest_api_config.shard_scale_up_factor = 2.0;
        ingest_api_config.shard_scale_up_short_term_ratio = 0.5;
        ingest_api_config.shard_scale_up_long_term_ratio = 0.25;
        ingest_api_config.shard_scale_down_ratio = 0.1;
        let custom_scaling_arbiter =
            ScalingArbiter::new(&ingest_api_config, unbounded_shard_budget_rx());
        let default_scaling_arbiter = scaling_arbiter_for_test(2.0);
        let min_shards = NonZeroUsize::MIN;

        let busy_shard_stats = ShardStats {
            num_open_shards: 2,
            num_closed_shards: 0,
            avg_short_term_ingestion_rate: 6.0,
            avg_long_term_ingestion_rate: 6.0,
        };
        assert_eq!(
            custom_scaling_arbiter.should_scale(busy_shard_stats, min_shards),
            Some(ScalingMode::Up(2))
        );
        assert_eq!(
            default_scaling_arbiter.should_scale(busy_shard_stats, min_shards),
            None
        );

        let quiet_shard_stats = ShardStats {
            num_open_shards: 2,
            num_closed_shards: 0,
            avg_short_term_ingestion_rate: 1.5,
            avg_long_term_ingestion_rate: 1.5,
        };
        assert_eq!(
            custom_scaling_arbiter.should_scale(quiet_shard_stats, min_shards),
            None
        );
        assert_eq!(
            default_scaling_arbiter.should_scale(quiet_shard_stats, min_shards),
            Some(ScalingMode::Down(1))
        );
    }

    #[test]
    fn test_scaling_arbiter_num_shards_to_close() {
        // use shard throughput 10MiB to simplify calculations: the long term scale up threshold is
        // 3MiB/s and the scale down threshold is 2MiB/s
        let mut ingest_api_config = IngestApiConfig::default();
        ingest_api_config.shard_throughput_limit = ByteSize::mib(10);
        ingest_api_config.shard_scale_down_step = NonZeroUsize::new(3).unwrap();
        let scaling_arbiter = ScalingArbiter::new(&ingest_api_config, unbounded_shard_budget_rx());

        let shard_stats = ShardStats {
            num_open_shards: 10,
            num_closed_shards: 0,
            avg_short_term_ingestion_rate: 0.3,
            avg_long_term_ingestion_rate: 0.3,
        };
        // Bounded by the scale down step.
        assert_eq!(
            scaling_arbiter.num_shards_to_close(shard_stats, NonZeroUsize::MIN),
            3
        );
        assert_eq!(
            scaling_arbiter.should_scale(shard_stats, NonZeroUsize::MIN),
            Some(ScalingMode::Down(3))
        );
        // Bounded by `min_shards`.
        assert_eq!(
            scaling_arbiter.num_shards_to_close(shard_stats, NonZeroUsize::new(8).unwrap()),
            2
        );
        // Bounded by the default scale down step.
        assert_eq!(
            scaling_arbiter_for_test(1.5).num_shards_to_close(shard_stats, NonZeroUsize::MIN),
            1
        );

        // Bounded by the long term scale up threshold: 4 shards at 1.5MiB/s can go down to 2.
        let shard_stats = ShardStats {
            num_open_shards: 4,
            num_closed_shards: 0,
            avg_short_term_ingestion_rate: 1.5,
            avg_long_term_ingestion_rate: 1.5,
        };
        assert_eq!(
            scaling_arbiter.num_shards_to_close(shard_stats, NonZeroUsize::MIN),
            2
        );

        // Already at `min_shards`.
        let shard_stats = ShardStats {
            num_open_shards: 2,
            num_closed_shards: 0,
            avg_short_term_ingestion_rate: 0.3,
            avg_long_term_ingestion_rate: 0.3,
        };
        let min_shards = NonZeroUsize::new(2).unwrap();
        assert_eq!(
            scaling_arbiter.num_shards_to_close(shard_stats, min_shards),
            0
        );
        assert_eq!(scaling_arbiter.should_scale(shard_stats, min_shards), None);
    }
}
