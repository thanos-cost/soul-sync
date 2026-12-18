//! Fault injection for the steps of a file placement, so tests can prove that a failure at any
//! step leaves staging, old files, custom tags, and delivery records as they were.
//!
//! Production code never builds a plan with entries: [`super::DeliveryService::new`] uses an
//! empty plan, which only counts calls.

use std::collections::HashMap;
use std::fmt;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

/// One step of placing a file or album folder under the dest root.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PlacementStep {
    /// Copying the source into the `.soulsync.tmp.*` temp file.
    Copy,
    /// Comparing the copied file's byte size with the source's.
    SizeCheck,
    /// `full_fsync` of the copied temp file.
    FullFsync,
    /// `rename_exclusive` of the temp file or folder onto its final name.
    RenameExclusive,
}

type Hook = Box<dyn FnOnce(&Path) + Send>;

#[derive(Default)]
struct FaultState {
    calls: HashMap<PlacementStep, usize>,
    failures: Vec<(PlacementStep, usize)>,
    hooks: Vec<(PlacementStep, usize, Hook)>,
}

/// A shared plan of injected placement failures and hooks. Clones share one plan.
#[derive(Clone, Default)]
pub struct DeliveryFaults {
    state: Arc<Mutex<FaultState>>,
}

impl fmt::Debug for DeliveryFaults {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeliveryFaults").finish_non_exhaustive()
    }
}

impl DeliveryFaults {
    /// A plan with no failures.
    pub fn new() -> Self {
        Self::default()
    }

    /// Fail the `call`-th run (1-based, counted from this plan's creation) of `step`.
    pub fn fail_on_call(&self, step: PlacementStep, call: usize) {
        self.lock().failures.push((step, call));
    }

    /// Run `hook` with the step's path just before the `call`-th run of `step`. For
    /// [`PlacementStep::RenameExclusive`] the path is the final target name, so a hook can put
    /// a user's file there or rename the target folder.
    pub fn before_call(
        &self,
        step: PlacementStep,
        call: usize,
        hook: impl FnOnce(&Path) + Send + 'static,
    ) {
        self.lock().hooks.push((step, call, Box::new(hook)));
    }

    /// How many times `step` ran.
    pub fn calls(&self, step: PlacementStep) -> usize {
        self.lock().calls.get(&step).copied().unwrap_or(0)
    }

    fn lock(&self) -> MutexGuard<'_, FaultState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Count one run of `step`, run its hook, and return `true` when the plan says it fails.
    pub(super) fn enter(&self, step: PlacementStep, path: &Path) -> bool {
        let (hook, fail) = {
            let mut state = self.lock();
            let call = {
                let count = state.calls.entry(step).or_insert(0);
                *count += 1;
                *count
            };
            let hook = state
                .hooks
                .iter()
                .position(|(s, c, _)| *s == step && *c == call)
                .map(|index| state.hooks.remove(index).2);
            let fail = state.failures.contains(&(step, call));
            (hook, fail)
        };
        if let Some(hook) = hook {
            hook(path);
        }
        fail
    }
}
