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

use tracing::{debug, error};

#[derive(Clone, Default)]
pub struct KillSwitch {
    inner: Arc<Inner>,
}

struct Inner {
    alive: AtomicBool,
    fault: OnceLock<Arc<anyhow::Error>>,
    children: Mutex<Vec<Weak<Inner>>>,
}

impl Default for Inner {
    fn default() -> Self {
        Self {
            alive: AtomicBool::new(true),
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
        self.inner.is_alive()
    }

    pub fn is_dead(&self) -> bool {
        !self.is_alive()
    }

    pub fn kill(&self) {
        self.inner.kill();
    }

    pub fn kill_with_fault(&self, fault: anyhow::Error) {
        self.inner.kill_with_fault(fault);
    }

    pub fn fault(&self) -> Option<Arc<anyhow::Error>> {
        self.inner.fault.get().cloned()
    }

    // Creates a child killswitch.
    //
    // If the parent kill switch is dead to begin with, the child will be dead too.
    pub fn child(&self) -> KillSwitch {
        let mut lock = self.inner.children.lock().unwrap();
        let child_inner = Inner {
            alive: AtomicBool::new(self.is_alive()),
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
    pub fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }

    pub fn kill(&self) {
        self.kill_inner(None);
    }

    pub fn kill_with_fault(&self, fault: anyhow::Error) {
        self.kill_inner(Some(fault));
    }

    fn kill_inner(&self, fault: Option<anyhow::Error>) {
        // Hold `children` across the `fault.set` + `alive` transition so concurrent
        // `kill()`/`kill_with_fault()` calls cannot flip `alive` before the fault is
        // published, keep children registered until propagation finishes so concurrent
        // callers do not return while descendants are still alive, and log outside the lock.
        let (children, recorded_fault, was_alive) = {
            let lock = self.children.lock().unwrap();
            let mut recorded_fault = None;
            if let Some(fault) = fault
                && self.is_alive()
            {
                let fault = Arc::new(fault);
                if self.fault.set(fault.clone()).is_ok() {
                    recorded_fault = Some(fault);
                }
            }
            let was_alive = self.alive.swap(false, Ordering::AcqRel);
            (lock.clone(), recorded_fault, was_alive)
        };
        if let Some(fault) = recorded_fault {
            error!(cause = %format!("{fault:#}"), "actor-fault");
        }
        if was_alive {
            debug!("kill-switch-activated");
        }
        if !children.is_empty() {
            for weak in children {
                if let Some(inner) = weak.upgrade() {
                    inner.kill();
                }
            }
            self.children.lock().unwrap().clear();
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

    #[test]
    fn test_kill_switch_fault_visible_once_dead() {
        for _ in 0..200 {
            let kill_switch = KillSwitch::default();
            let reader = kill_switch.clone();
            let handle = std::thread::spawn(move || {
                while !reader.is_dead() {
                    std::hint::spin_loop();
                }
                assert!(
                    reader.fault().is_some(),
                    "fault must be visible as soon as is_dead() becomes true"
                );
            });
            kill_switch.kill_with_fault(anyhow::anyhow!("boom"));
            handle.join().unwrap();
        }
    }
}
