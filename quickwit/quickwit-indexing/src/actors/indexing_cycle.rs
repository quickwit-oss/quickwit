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

use std::sync::Arc;
use std::time::Duration;

use quickwit_config::IndexerConfig;
use quickwit_proto::indexing::{
    CpuCapacity, IndexingPipelineId, PIPELINE_FULL_CAPACITY, PipelineMetrics,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

use super::pipeline_schedule::{MAX_PIPELINE_TIMEOUT_NUDGE, PipelineSchedule};

#[derive(Clone, Default)]
pub struct IndexingCycle {
    /// Cooperative indexing is a mechanism to deal with a large amount of pipelines. It's off
    /// by default.
    ///
    /// Instead of having all pipelines index concurrently, cooperative indexing:
    /// - have them take turn, making sure that at most only N pipelines are indexing at the same
    ///   time. This has the benefit is reducing RAM using (by having a limited number of
    ///   `IndexWriter` at the same time), reducing context switching.
    /// - keeps the different pipelines work uniformously spread in time. If the system is not at
    ///   capacity, we prefer to have the indexing pipeline as desynchronized as possible to make
    ///   sure they don't all use the same resources (disk/cpu/network) at the same time.
    ///
    /// It works by:
    /// - a semaphore is used to restrict the number of pipelines indexing at the same time.
    /// - in the indexer when `on_drain` is called, the indexer will cut a split and "go to sleep"
    ///   for a given amount of time.
    ///
    /// The key logic is in the computation of that sleep time.
    ///
    /// We want to set it in order to steer the pipeline toward the ideal cycle of its
    /// `PipelineSchedule`.
    ///
    /// Each period of this cycle is divided into three stages.
    /// - waking [t_wake..t_work_start) acquisition of the period guard (this is instantaneous)
    ///   acquisition of the semaphore
    /// - working [t_work_start..t_work_end)
    /// - sleeping [t=t_work_end..t_sleep_end)
    ///
    /// The idea is to first pick the sleep time to to create a cycle of period
    /// `commit_timeout`.
    ///   sleep_time := max(0, commit_timeout - (t_workend - t_wake))
    ///
    /// If the work phase is too long, the regular commit timeout mechanism
    /// kicks in an the pipeline will create a split without waiting for the
    /// mailbox to be drained.
    ///
    /// We then allow ourselves to tweak the sleep time one way or another by at
    /// most `MAX_PIPELINE_TIMEOUT_NUDGE` to eventually nudge the system toward the target phase.
    cooperative_indexing_permits_opt: Option<Arc<Semaphore>>,
}

impl IndexingCycle {
    pub(super) fn from_indexer_config(
        indexer_config: &IndexerConfig,
        num_blocking_threads: usize,
    ) -> Self {
        if !indexer_config.enable_cooperative_indexing {
            return Self::default();
        }
        Self {
            cooperative_indexing_permits_opt: Some(Arc::new(Semaphore::new(num_blocking_threads))),
        }
    }

    #[cfg(test)]
    pub(super) fn cooperative_for_test(cooperative_indexing_permits: Arc<Semaphore>) -> Self {
        Self {
            cooperative_indexing_permits_opt: Some(cooperative_indexing_permits),
        }
    }

    pub(super) fn for_pipeline(
        self,
        pipeline_id: &IndexingPipelineId,
        commit_timeout: Duration,
    ) -> PipelineIndexingCycle {
        PipelineIndexingCycle {
            schedule: PipelineSchedule::new(pipeline_id, commit_timeout),
            cooperative_indexing_permits_opt: self.cooperative_indexing_permits_opt,
        }
    }

    #[cfg(test)]
    pub(super) fn with_schedule(self, schedule: PipelineSchedule) -> PipelineIndexingCycle {
        PipelineIndexingCycle {
            schedule,
            cooperative_indexing_permits_opt: self.cooperative_indexing_permits_opt,
        }
    }
}

pub(super) struct PipelineIndexingCycle {
    schedule: PipelineSchedule,
    cooperative_indexing_permits_opt: Option<Arc<Semaphore>>,
}

impl PipelineIndexingCycle {
    pub fn initial_sleep_duration(&self) -> Option<Duration> {
        match &self.cooperative_indexing_permits_opt {
            // when spreading indexing pipelines is enabled, start indexing immediately and nudge
            // pipelines on further commit timeout. This way, we are using all available CPU
            // right away instead of idling on the first indexing cycle
            None => None,
            Some(_) => {
                let initial_sleep = self.schedule.time_until_target_phase(Instant::now());
                if initial_sleep + 2 * MAX_PIPELINE_TIMEOUT_NUDGE > self.schedule.period() {
                    // We are reasonably close to the target phase. No need to sleep. The nudge
                    // will be enough.
                    return None;
                }
                Some(initial_sleep)
            }
        }
    }

    pub fn commit_timeout(&self, now: Instant) -> Duration {
        match &self.cooperative_indexing_permits_opt {
            None => self.schedule.nudged_commit_timeout(now),
            // with cooperative indexing, the nudging is done only when the actor mailbox is empty
            Some(_) => self.schedule.period(),
        }
    }

    pub async fn acquire_indexing_permit(&self) -> Option<IndexingPermit> {
        match &self.cooperative_indexing_permits_opt {
            // Indexing permits are only a feature of cooperative indexing. Standard pipelines are
            // always running.
            None => None,
            Some(cooperative_indexing_permits) => {
                let t_wake = Instant::now();
                let permit = Semaphore::acquire_owned(cooperative_indexing_permits.clone())
                    .await
                    .expect("the indexing permits semaphore is never closed");
                let t_work_start = Instant::now();
                Some(IndexingPermit {
                    t_wake,
                    t_work_start,
                    _permit: permit,
                })
            }
        }
    }

    /// This drops the indexing permit, allowing another indexer to start indexing.
    /// This function also returns the amount of time to sleep until the next period.
    pub fn yield_indexing_permit(
        &self,
        indexing_permit: IndexingPermit,
        uncompressed_num_bytes: u64,
    ) -> (Duration, PipelineMetrics) {
        let t_work_end = Instant::now();
        let sleep_duration = self.compute_sleep_duration(indexing_permit.t_wake, t_work_end);
        let metrics = compute_pipeline_metrics(
            self.schedule.period(),
            indexing_permit.t_work_start,
            t_work_end,
            uncompressed_num_bytes,
        );
        (sleep_duration, metrics)
    }

    fn compute_sleep_duration(&self, t_wake: Instant, t_work_end: Instant) -> Duration {
        let elapsed = Duration::from_millis((t_work_end - t_wake).as_millis() as u64);
        self.schedule
            .nudged_commit_timeout(t_work_end)
            .saturating_sub(elapsed)
    }
}

fn compute_pipeline_metrics(
    commit_timeout: Duration,
    t_work_start: Instant,
    t_work_end: Instant,
    uncompressed_num_bytes: u64,
) -> PipelineMetrics {
    let elapsed = t_work_end - t_work_start;
    let throughput_mb_per_sec: u64 = uncompressed_num_bytes / (1u64 + elapsed.as_micros() as u64);
    let pipeline_throughput_fraction =
        (elapsed.as_micros() as f32 / commit_timeout.as_micros() as f32).min(1.0f32);
    let cpu_load: CpuCapacity = PIPELINE_FULL_CAPACITY * pipeline_throughput_fraction;
    PipelineMetrics {
        cpu_load,
        throughput_mb_per_sec: throughput_mb_per_sec as u16,
    }
}

pub(super) struct IndexingPermit {
    // measured right before the acquisition of the indexing semaphore
    t_wake: Instant,
    // measured after the acquisition of the semaphore.
    t_work_start: Instant,
    _permit: OwnedSemaphorePermit,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::actors::pipeline_schedule::PHASE_ORIGIN;

    #[track_caller]
    fn assert_approx_equal_sleep_time(left: Duration, right: Duration) {
        let delta = (left.as_millis() as i128 - right.as_millis() as i128).unsigned_abs();
        if delta >= MAX_PIPELINE_TIMEOUT_NUDGE.mul_f32(1.1).as_millis() {
            panic!("{left:?} and {right:?} are not approximately equal.");
        }
    }

    #[track_caller]
    fn assert_approx_equal(left: u32, right: u32) {
        assert!(
            left.abs_diff(right) * 10 <= (left + right),
            "inequal values {left} != {right}"
        );
    }

    #[track_caller]
    fn assert_approx_metrics(left_metrics: &PipelineMetrics, right_metrics: &PipelineMetrics) {
        assert_approx_equal(
            left_metrics.throughput_mb_per_sec as u32,
            right_metrics.throughput_mb_per_sec as u32,
        );
        assert_approx_equal(
            left_metrics.cpu_load.cpu_millis(),
            right_metrics.cpu_load.cpu_millis(),
        );
    }

    #[tokio::test]
    async fn test_initial_sleep_time() {
        tokio::time::pause();
        let t0 = *PHASE_ORIGIN;
        for target_phase_secs in [0, 1, 2, 5, 10, 15, 20, 25, 29, 30, 1_000] {
            for start_time_secs in [0, 1, 2, 5, 10, 15, 20, 25, 29, 30] {
                let target_phase = Duration::from_secs(target_phase_secs);
                let semaphore = Arc::new(Semaphore::new(1));
                tokio::time::sleep(Duration::from_secs(start_time_secs)).await;
                let cooperative_indexing =
                    IndexingCycle::cooperative_for_test(semaphore.clone()).with_schedule(
                        PipelineSchedule::new_with_phase(target_phase, Duration::from_secs(30)),
                    );
                let initial_sleep_duration: Duration = cooperative_indexing
                    .initial_sleep_duration()
                    .unwrap_or_default();
                tokio::time::sleep(initial_sleep_duration).await;
                let target_phase_millis =
                    cooperative_indexing.schedule.target_phase().as_millis() as i64;
                let commit_timeout_ms = cooperative_indexing.schedule.period().as_millis() as i64;
                let phase_millis =
                    (t0.elapsed().as_millis() as i64 - target_phase_millis) % commit_timeout_ms;
                assert!(phase_millis >= -100, "{phase_millis}");
                assert!(phase_millis <= (MAX_PIPELINE_TIMEOUT_NUDGE.as_millis() as i64) * 2 + 100);
            }
        }
    }

    #[tokio::test]
    async fn test_cooperative_indexing_simple() {
        tokio::time::pause();
        let semaphore = Arc::new(Semaphore::new(1));
        let cooperative_indexing = IndexingCycle::cooperative_for_test(semaphore.clone())
            .with_schedule(PipelineSchedule::new("id", Duration::from_secs(30)));
        let guard = cooperative_indexing
            .acquire_indexing_permit()
            .await
            .unwrap();
        tokio::time::advance(Duration::from_secs(10)).await;
        let (sleep_time, metrics) = cooperative_indexing.yield_indexing_permit(guard, 100_000_000);
        assert_approx_equal_sleep_time(sleep_time, Duration::from_secs(20));
        let expected_metrics = PipelineMetrics {
            cpu_load: CpuCapacity::from_cpu_millis(PIPELINE_FULL_CAPACITY.cpu_millis() * 10 / 30),
            throughput_mb_per_sec: 10u16,
        };
        assert_approx_metrics(&metrics, &expected_metrics)
    }

    fn drop_after<T: Send + 'static>(guard: T, duration: Duration) {
        tokio::task::spawn(async move {
            tokio::time::sleep(duration).await;
            drop(guard);
        });
    }

    #[tokio::test]
    async fn test_cooperative_indexing_maximum_throughput() {
        tokio::time::pause();
        let semaphore = Arc::new(Semaphore::new(1));
        let cooperative_indexing = IndexingCycle::cooperative_for_test(semaphore.clone())
            .with_schedule(PipelineSchedule::new("id", Duration::from_secs(30)));
        let semaphore_guard = Semaphore::acquire_owned(semaphore).await;
        drop_after(semaphore_guard, Duration::from_secs(30));
        let cycle_guard = cooperative_indexing
            .acquire_indexing_permit()
            .await
            .unwrap();
        tokio::time::advance(Duration::from_secs(15)).await;
        let (sleep_time, metrics) =
            cooperative_indexing.yield_indexing_permit(cycle_guard, 30_000_000);
        let expected_metrics = PipelineMetrics {
            cpu_load: CpuCapacity::from_cpu_millis(PIPELINE_FULL_CAPACITY.cpu_millis() * 15 / 30),
            throughput_mb_per_sec: 1u16,
        };
        assert_approx_metrics(&metrics, &expected_metrics);
        assert!(sleep_time.is_zero());
    }

    #[tokio::test]
    async fn test_cooperative_indexing_simple_contention() {
        tokio::time::pause();
        let semaphore = Arc::new(Semaphore::new(1));
        let cooperative_indexing = IndexingCycle::cooperative_for_test(semaphore.clone())
            .with_schedule(PipelineSchedule::new("id", Duration::from_secs(30)));
        let semaphore_guard = Semaphore::acquire_owned(semaphore).await;
        drop_after(semaphore_guard, Duration::from_secs(10));
        let cycle_guard = cooperative_indexing
            .acquire_indexing_permit()
            .await
            .unwrap();
        tokio::time::advance(Duration::from_secs(10)).await;
        let (sleep_time, metrics) =
            cooperative_indexing.yield_indexing_permit(cycle_guard, 100_000_000);
        assert_approx_equal_sleep_time(sleep_time, Duration::from_secs(10));
        let expected_metrics = PipelineMetrics {
            cpu_load: CpuCapacity::from_cpu_millis(PIPELINE_FULL_CAPACITY.cpu_millis() * 10 / 30),
            throughput_mb_per_sec: 10u16,
        };
        assert_approx_metrics(&metrics, &expected_metrics);
    }

    #[tokio::test]
    async fn test_cooperative_indexing_nudge_to_phase() {
        tokio::time::pause();
        let num_threads = 10;
        let num_pipelines = 100;
        let num_steps = 15;
        let semaphore = Arc::new(Semaphore::new(num_threads));
        let commit_timeout = Duration::from_secs(30);
        let t0 = *PHASE_ORIGIN;
        let mut handles = Vec::new();
        for i in 0..num_pipelines {
            let target_phase =
                Duration::from_millis(commit_timeout.as_millis() as u64 * i / num_pipelines);
            let cooperative_indexing =
                IndexingCycle::cooperative_for_test(semaphore.clone()).with_schedule(
                    PipelineSchedule::new_with_phase(target_phase, commit_timeout),
                );
            let join_handle = tokio::task::spawn(async move {
                let mut last_phase = 0;
                for _ in 0..num_steps {
                    let cycle_guard = cooperative_indexing
                        .acquire_indexing_permit()
                        .await
                        .unwrap();
                    let work_time = Duration::from_millis(10);
                    tokio::time::sleep(work_time).await;
                    last_phase =
                        t0.elapsed().as_millis() as u64 % commit_timeout.as_millis() as u64;
                    let (sleep_time, _) =
                        cooperative_indexing.yield_indexing_permit(cycle_guard, 1_000_000);
                    tokio::time::sleep(sleep_time).await;
                }
                last_phase
            });
            handles.push(join_handle);
        }
        for (i, phase_handle) in handles.into_iter().enumerate() {
            let phase = phase_handle.await.unwrap() as u32;
            let expected_phase_millis: u32 =
                commit_timeout.as_millis() as u32 * i as u32 / num_pipelines as u32;
            assert!(phase.abs_diff(expected_phase_millis) < 3);
        }
    }
}
