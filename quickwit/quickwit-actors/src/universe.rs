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

use std::collections::HashMap;
use std::thread;
use std::time::Duration;

use quickwit_common::RuntimeEnv;

use crate::mailbox::create_mailbox;
use crate::registry::ActorObservation;
use crate::scheduler::{start_scheduler, start_scheduler_on};
use crate::spawn_builder::{SpawnBuilder, SpawnContext};
use crate::{Actor, ActorExitStatus, Command, Inbox, Mailbox, QueueCapacity};

/// Universe serves as the top-level context in which Actor can be spawned.
///
/// It is *not* a singleton. A typical application will usually have only one universe hosting all
/// of the actors but it is not a requirement.
///
/// In particular, unit test all have their own universe and hence can be executed in parallel.
pub struct Universe {
    pub(crate) spawn_ctx: SpawnContext,
}

impl Default for Universe {
    fn default() -> Universe {
        Universe::new()
    }
}

impl Universe {
    /// Creates a new universe.
    pub fn new() -> Universe {
        Self::with_runtime_env(RuntimeEnv::default())
    }

    /// Creates a new universe with an injected [`RuntimeEnv`] (wall clock + RNG).
    pub fn with_runtime_env(runtime_env: RuntimeEnv) -> Universe {
        let scheduler_client = start_scheduler();
        Universe {
            spawn_ctx: SpawnContext::with_runtime_env(scheduler_client, runtime_env),
        }
    }

    /// Creates a new universe whose actors (and scheduler) all execute on `runtime_handle`
    /// instead of the process-global `quickwit_common::runtimes` pool.
    ///
    /// Useful for Deterministic Simulation Testing (for example `turmoil`), where each simulated
    /// node runs on its own single-threaded Tokio runtime.
    pub fn with_runtime_handle(runtime_handle: tokio::runtime::Handle) -> Universe {
        Self::with_runtime_handle_and_env(runtime_handle, RuntimeEnv::default())
    }

    /// Creates a new universe pinned to `runtime_handle` with an injected [`RuntimeEnv`].
    pub fn with_runtime_handle_and_env(
        runtime_handle: tokio::runtime::Handle,
        runtime_env: RuntimeEnv,
    ) -> Universe {
        let scheduler_client = start_scheduler_on(&runtime_handle);
        Universe {
            spawn_ctx: SpawnContext::with_runtime_handle_and_env(
                scheduler_client,
                runtime_handle,
                runtime_env,
            ),
        }
    }

    /// Returns the injectable [`RuntimeEnv`] attached to this universe.
    pub fn runtime_env(&self) -> &RuntimeEnv {
        self.spawn_ctx.runtime_env()
    }

    /// Creates a universe were time is accelerated.
    ///
    /// Time is accelerated in a way to exhibit a behavior as close as possible
    /// to what would have happened with normal time but faster.
    ///
    /// The time "jumps" only happen when no actor is processing any message,
    /// running initialization or finalize.
    #[cfg(any(test, feature = "testsuite"))]
    pub fn with_accelerated_time() -> Universe {
        let universe = Universe::new();
        universe.spawn_ctx().scheduler_client.accelerate_time();
        universe
    }

    pub fn spawn_ctx(&self) -> &SpawnContext {
        &self.spawn_ctx
    }

    pub fn create_test_mailbox<A: Actor>(&self) -> (Mailbox<A>, Inbox<A>) {
        create_mailbox("test-mailbox".to_string(), QueueCapacity::Unbounded, None)
    }

    pub fn create_mailbox<A: Actor>(
        &self,
        actor_name: impl ToString,
        queue_capacity: QueueCapacity,
    ) -> (Mailbox<A>, Inbox<A>) {
        self.spawn_ctx.create_mailbox(actor_name, queue_capacity)
    }

    pub fn get<A: Actor>(&self) -> Vec<Mailbox<A>> {
        self.spawn_ctx.registry.get::<A>()
    }

    pub fn get_one<A: Actor>(&self) -> Option<Mailbox<A>> {
        self.spawn_ctx.registry.get_one::<A>()
    }

    pub fn get_or_spawn_one<A: Actor + Default>(&self) -> Mailbox<A> {
        if let Some(actor_mailbox) = self.spawn_ctx.registry.get_one::<A>() {
            actor_mailbox
        } else {
            let actor_default = A::default();
            let (mailbox, _handler) = self.spawn_builder().spawn(actor_default);
            mailbox
        }
    }

    pub async fn observe(&self, timeout: Duration) -> Vec<ActorObservation> {
        self.spawn_ctx.registry.observe(timeout).await
    }

    pub fn kill(&self) {
        self.spawn_ctx.kill_switch.kill();
    }

    /// This function acts as a drop-in replacement of
    /// `tokio::time::sleep`.
    ///
    /// It can however be accelerated when using a time-accelerated
    /// universe.
    pub async fn sleep(&self, duration: Duration) {
        self.spawn_ctx.scheduler_client.sleep(duration).await;
    }

    pub fn spawn_builder<A: Actor>(&self) -> SpawnBuilder<A> {
        self.spawn_ctx.spawn_builder()
    }

    /// Inform an actor to process pending message and then stop processing new messages
    /// and exit successfully.
    pub async fn send_exit_with_success<A: Actor>(
        &self,
        mailbox: &Mailbox<A>,
    ) -> Result<(), crate::SendError> {
        mailbox.send_message(Command::ExitWithSuccess).await?;
        Ok(())
    }

    /// Gracefully quits all registered actors.
    pub async fn quit(&self) -> HashMap<String, ActorExitStatus> {
        self.spawn_ctx.registry.quit().await
    }

    /// Gracefully quits all registered actors and asserts that none of them panicked.
    ///
    /// This is useful for testing purposes to detect failed asserts in actors.
    #[cfg(any(test, feature = "testsuite"))]
    pub async fn assert_quit(self) {
        assert!(
            !self
                .quit()
                .await
                .values()
                .any(|status| matches!(status, ActorExitStatus::Panicked))
        );
    }
}

impl Drop for Universe {
    fn drop(&mut self) {
        if cfg!(any(test, feature = "testsuite"))
            && !self.spawn_ctx.registry.is_empty()
            && !thread::panicking()
        {
            panic!(
                "There are still running actors at the end of the test. Did you call \
                 universe.assert_quit()?"
            );
        }
        self.spawn_ctx.kill_switch.kill();
    }
}

#[cfg(test)]
mod tests {
    use core::panic;
    use std::time::Duration;

    use async_trait::async_trait;

    use crate::{Actor, ActorContext, ActorExitStatus, Handler, Universe};

    #[derive(Default)]
    pub struct CountingMinutesActor {
        count: usize,
    }

    #[async_trait]
    impl Actor for CountingMinutesActor {
        type ObservableState = usize;

        fn observable_state(&self) -> usize {
            self.count
        }

        async fn initialize(&mut self, ctx: &ActorContext<Self>) -> Result<(), ActorExitStatus> {
            self.handle(Loop, ctx).await
        }
    }

    #[derive(Debug)]
    struct Loop;

    #[async_trait]
    impl Handler<Loop> for CountingMinutesActor {
        type Reply = ();
        async fn handle(
            &mut self,
            _msg: Loop,
            ctx: &ActorContext<Self>,
        ) -> Result<(), ActorExitStatus> {
            self.count += 1;
            ctx.schedule_self_msg(Duration::from_mins(1), Loop);
            Ok(())
        }
    }

    #[derive(Default)]
    pub struct ExitPanickingActor {}

    #[async_trait]
    impl Actor for ExitPanickingActor {
        type ObservableState = ();

        fn observable_state(&self) -> Self::ObservableState {}
    }

    impl Drop for ExitPanickingActor {
        fn drop(&mut self) {
            panic!("Panicking on drop")
        }
    }

    #[tokio::test]
    async fn test_schedule_for_actor() {
        let universe = Universe::with_accelerated_time();
        let actor_with_schedule = CountingMinutesActor::default();
        let (_mailbox, handler) = universe.spawn_builder().spawn(actor_with_schedule);
        let count_after_initialization = handler.process_pending_and_observe().await.state;
        assert_eq!(count_after_initialization, 1);
        universe.sleep(Duration::from_secs(200)).await;
        let count_after_advance_time = handler.process_pending_and_observe().await.state;
        assert_eq!(count_after_advance_time, 4);
        universe.assert_quit().await;
    }

    #[tokio::test]
    async fn test_actor_quit_after_universe_quit() {
        let universe = Universe::with_accelerated_time();
        let actor_with_schedule = CountingMinutesActor::default();
        let (_mailbox, handler) = universe.spawn_builder().spawn(actor_with_schedule);
        universe.sleep(Duration::from_secs(200)).await;
        let res = universe.quit().await;
        assert_eq!(res.len(), 1);
        assert!(matches!(
            res.values().next().unwrap(),
            ActorExitStatus::Quit
        ));
        assert!(matches!(handler.quit().await, (ActorExitStatus::Quit, 4)));
    }

    #[tokio::test]
    async fn test_universe_join_after_actor_quit() {
        let universe = Universe::default();
        let actor_with_schedule = CountingMinutesActor::default();
        let (_mailbox, handler) = universe.spawn_builder().spawn(actor_with_schedule);
        assert!(matches!(handler.quit().await, (ActorExitStatus::Quit, 1)));
        assert!(
            !universe
                .quit()
                .await
                .values()
                .any(|status| matches!(status, ActorExitStatus::Panicked))
        );
    }

    #[tokio::test]
    async fn test_universe_quit_with_panicking_actor() {
        let universe = Universe::default();
        let panicking_actor = ExitPanickingActor::default();
        let actor_with_schedule = CountingMinutesActor::default();
        let (_mailbox, _handler) = universe.spawn_builder().spawn(panicking_actor);
        let (_mailbox, _handler) = universe.spawn_builder().spawn(actor_with_schedule);
        assert!(
            universe
                .quit()
                .await
                .values()
                .any(|status| matches!(status, ActorExitStatus::Panicked))
        );
    }

    #[tokio::test]
    #[should_panic(
        expected = "There are still running actors at the end of the test. Did you call \
                    universe.assert_quit()?"
    )]
    async fn test_enforce_universe_assert_quit_calls() {
        let universe = Universe::with_accelerated_time();
        let actor_with_schedule = CountingMinutesActor::default();
        let _ = universe.spawn_builder().spawn(actor_with_schedule);
    }

    #[test]
    fn test_universe_with_runtime_handle_and_env_pins_scheduler_and_propagates_env() {
        use std::sync::Arc;
        use std::time::{SystemTime, UNIX_EPOCH};

        use quickwit_common::RuntimeEnv;
        use quickwit_common::clock::Clock;
        use quickwit_common::rand::RngProvider;

        #[derive(Debug)]
        struct FixedClock(u64);

        impl Clock for FixedClock {
            fn now_system(&self) -> SystemTime {
                UNIX_EPOCH + Duration::from_secs(self.0)
            }
        }

        #[derive(Default)]
        struct EnvInspectActor {
            observed_nanos: u64,
            observed_sample: Vec<u32>,
        }

        #[async_trait]
        impl Actor for EnvInspectActor {
            type ObservableState = (u64, Vec<u32>);

            fn observable_state(&self) -> Self::ObservableState {
                (self.observed_nanos, self.observed_sample.clone())
            }

            async fn initialize(
                &mut self,
                ctx: &ActorContext<Self>,
            ) -> Result<(), ActorExitStatus> {
                ctx.sleep(Duration::from_millis(5)).await;
                self.observed_nanos = ctx.clock().now_unix_nanos();
                self.observed_sample = ctx.rng().sample_iter(0..20u32, 5);
                Ok(())
            }
        }

        let target_rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let env = RuntimeEnv::new(Arc::new(FixedClock(1_767_225_600)), RngProvider::seeded(77));

        // Constructing `Universe::with_runtime_handle_and_env` from *outside* `target_rt`
        // proves the scheduler spawns onto `target_rt` rather than requiring a current runtime.
        let universe = Universe::with_runtime_handle_and_env(target_rt.handle().clone(), env);

        target_rt.block_on(async {
            let (_mailbox, handle) = universe.spawn_builder().spawn(EnvInspectActor::default());
            let (observed_nanos, observed_sample) =
                handle.process_pending_and_observe().await.state;
            assert_eq!(observed_nanos, 1_767_225_600 * 1_000_000_000);
            assert_eq!(
                observed_sample,
                RngProvider::seeded(77).sample_iter(0..20u32, 5)
            );
            universe.assert_quit().await;
        });
    }
}
