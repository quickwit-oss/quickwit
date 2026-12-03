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

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use tokio::sync::watch;
use tracing::{debug, error};

#[derive(Clone, Default)]
pub struct KillSwitch {
    inner: Arc<Inner>,
}

struct Inner {
    alive: AtomicBool,
    alive_tx: watch::Sender<bool>,
    fault: OnceLock<Arc<anyhow::Error>>,
    children: Mutex<Vec<Weak<Inner>>>,
}

impl Default for Inner {
    fn default() -> Self {
        Self {
            alive: AtomicBool::new(true),
            alive_tx: watch::Sender::new(true),
            fault: OnceLock::new(),
            children: Mutex::default(),
        }
    }
}

fn garbage_collect(children: &mut Vec<Weak<Inner>>) {
    let mut i = 0;
    while i < children.len() {
        if Weak::strong_count(&children[i]) == 0 {
            children.swap_remove(i);
        } else {
            i += 1;
        }
    }
}

impl KillSwitch {
    pub fn is_alive(&self) -> bool {
        self.inner.alive.load(Ordering::Acquire)
    }

    pub fn is_dead(&self) -> bool {
        !self.is_alive()
    }

    pub async fn wait_until_dead(&self) {
        let mut alive_rx = self.inner.alive_tx.subscribe();
        if self.is_dead() {
            return;
        }
        let _ = alive_rx.wait_for(|&alive| !alive).await;
    }

    pub fn kill(&self) {
        self.inner.kill();
    }

    pub fn kill_with_fault(&self, fault: anyhow::Error) {
        if self.is_alive() {
            let fault = Arc::new(fault);
            if self.inner.fault.set(fault.clone()).is_ok() {
                error!(cause = %format!("{fault:#}"), "actor-fault");
            }
        }
        self.kill();
    }

    pub fn fault(&self) -> Option<Arc<anyhow::Error>> {
        self.inner.fault.get().cloned()
    }

    // Creates a child killswitch.
    //
    // If the parent kill switch is dead to begin with, the child will be dead too.
    pub fn child(&self) -> KillSwitch {
        let mut lock = self.inner.children.lock().unwrap();
        let is_alive = self.is_alive();
        let child_inner = Inner {
            alive: AtomicBool::new(is_alive),
            alive_tx: watch::Sender::new(is_alive),
            ..Default::default()
        };
        garbage_collect(&mut lock);
        let child_inner_arc = Arc::new(child_inner);
        lock.push(Arc::downgrade(&child_inner_arc));
        KillSwitch {
            inner: child_inner_arc,
        }
    }
}

impl Inner {
    pub fn kill(&self) {
        debug!("kill-switch-activated");
        self.alive.store(false, Ordering::Release);
        self.alive_tx.send_if_modified(|alive| {
            if *alive {
                *alive = false;
                true
            } else {
                false
            }
        });
        let mut lock = self.children.lock().unwrap();
        for weak in lock.drain(..) {
            if let Some(inner) = weak.upgrade() {
                inner.kill();
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::KillSwitch;

    #[test]
    fn test_kill_switch() {
        let kill_switch = KillSwitch::default();
        assert!(kill_switch.is_alive());
        assert!(!kill_switch.is_dead());
        kill_switch.kill();
        assert!(!kill_switch.is_alive());
        assert!(kill_switch.is_dead());
        kill_switch.kill();
        assert!(!kill_switch.is_alive());
        assert!(kill_switch.is_dead());
    }

    #[test]
    fn test_kill_switch_child() {
        let kill_switch = KillSwitch::default();
        let child_kill_switch = kill_switch.child();
        let child_kill_switch2 = kill_switch.child();
        assert!(child_kill_switch.is_alive());
        assert!(child_kill_switch2.is_alive());
        kill_switch.kill();
        assert!(child_kill_switch.is_dead());
        assert!(child_kill_switch2.is_dead());
    }

    #[test]
    fn test_kill_switch_grandchildren() {
        let kill_switch = KillSwitch::default();
        let child_kill_switch = kill_switch.child();
        let grandchild_kill_switch = child_kill_switch.child();
        assert!(kill_switch.is_alive());
        assert!(child_kill_switch.is_alive());
        assert!(grandchild_kill_switch.is_alive());
        kill_switch.kill();
        assert!(kill_switch.is_dead());
        assert!(child_kill_switch.is_dead());
        assert!(grandchild_kill_switch.is_dead());
    }

    #[test]
    fn test_kill_switch_fault() {
        let kill_switch = KillSwitch::default();
        assert!(kill_switch.fault().is_none());

        kill_switch.kill_with_fault(anyhow::anyhow!("indexer blew up"));
        assert!(kill_switch.is_dead());
        let fault = kill_switch.fault().expect("fault should be recorded");
        assert_eq!(fault.to_string(), "indexer blew up");

        // The first fault is the root cause: actors dying because of it must not overwrite it.
        kill_switch.kill_with_fault(anyhow::anyhow!("publisher noticed and gave up"));
        let fault = kill_switch.fault().expect("fault should be recorded");
        assert_eq!(fault.to_string(), "indexer blew up");
    }

    #[test]
    fn test_kill_switch_without_fault_records_nothing() {
        let kill_switch = KillSwitch::default();
        kill_switch.kill();
        assert!(kill_switch.is_dead());
        assert!(kill_switch.fault().is_none());

        // An error hit while already dying is a consequence of the kill, not a root cause.
        kill_switch.kill_with_fault(anyhow::anyhow!("directory kill switch was activated"));
        assert!(kill_switch.fault().is_none());
    }

    #[test]
    fn test_kill_switch_to_quoque_me_fili() {
        let kill_switch = KillSwitch::default();
        let child_kill_switch = kill_switch.child();
        assert!(kill_switch.is_alive());
        assert!(child_kill_switch.is_alive());
        child_kill_switch.kill();
        assert!(kill_switch.is_alive());
        assert!(child_kill_switch.is_dead());
    }

    #[tokio::test]
    async fn test_kill_switch_wait_until_dead() {
        let kill_switch = KillSwitch::default();
        let child_kill_switch = kill_switch.child();
        let child_waiter = tokio::spawn(async move {
            child_kill_switch.wait_until_dead().await;
        });
        tokio::task::yield_now().await;
        assert!(!child_waiter.is_finished());

        kill_switch.kill();
        tokio::time::timeout(std::time::Duration::from_secs(1), child_waiter)
            .await
            .expect("child waiter should wake on parent kill")
            .unwrap();

        // Waiting on an already-dead kill switch (including a child created after kill) returns
        // immediately.
        let dead_child = kill_switch.child();
        tokio::time::timeout(
            std::time::Duration::from_millis(50),
            dead_child.wait_until_dead(),
        )
        .await
        .expect("already-dead child kill switch should resolve immediately");
    }
}
