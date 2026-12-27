//! Divides the memory of a node among the steps of its Iceberg queries.

use datafusion::common::resources_datafusion_err;
use datafusion::error::Result;
use datafusion::execution::memory_pool::{
    human_readable_size, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use std::fmt::{Display, Formatter};
use std::sync::{Mutex, MutexGuard};

/// Half of the memory is divided equally among the steps that can use the disk, and each always
/// gets its part. They take the rest in the order that they ask for it. `FairSpillPool` divides
/// all of it, so with many idle steps the others go to disk or fail early.
///
/// The limit can be passed by up to half: steps get their part even if others took all before they
/// started. Without it they would fail, as steps can't make others give memory back.
#[derive(Debug)]
pub struct SharedPool {
    limit: usize,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// The number of steps that can use the disk, and the bytes they hold.
    spilling_steps: usize,
    spillable: usize,
    /// Bytes of the steps that can't.
    unspillable: usize,
}

impl State {
    /// The bytes that a step can still take, if it holds `held` now.
    fn available(&self, limit: usize, can_spill: bool, held: usize) -> usize {
        let limit = limit.saturating_sub(self.unspillable);
        let free = limit.saturating_sub(self.spillable);
        if !can_spill {
            return free;
        }
        let part = limit / self.spilling_steps.max(1) / 2;
        let others = part * self.spilling_steps.saturating_sub(1);
        free.saturating_sub(others).max(part.saturating_sub(held))
    }

    fn held(&mut self, can_spill: bool) -> &mut usize {
        match can_spill {
            true => &mut self.spillable,
            false => &mut self.unspillable,
        }
    }
}

impl SharedPool {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            state: Mutex::default(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl MemoryPool for SharedPool {
    fn name(&self) -> &str {
        "shared"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        if consumer.can_spill() {
            self.state().spilling_steps += 1;
        }
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        if consumer.can_spill() {
            self.state().spilling_steps -= 1;
        }
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        *self.state().held(reservation.consumer().can_spill()) += additional;
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        *self.state().held(reservation.consumer().can_spill()) -= shrink;
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        let can_spill = reservation.consumer().can_spill();
        let mut state = self.state();
        let available = state.available(self.limit, can_spill, reservation.size());
        if additional > available {
            return Err(resources_datafusion_err!(
                "Failed to allocate additional {} for {} with {} already allocated - {} remain available of the {} pool",
                human_readable_size(additional),
                reservation.consumer().name(),
                human_readable_size(reservation.size()),
                human_readable_size(available),
                self
            ));
        }
        *state.held(can_spill) += additional;
        Ok(())
    }

    fn reserved(&self) -> usize {
        let state = self.state();
        state.spillable + state.unspillable
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.limit)
    }
}

impl Display for SharedPool {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}({})", self.name(), human_readable_size(self.limit))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn step(pool: &Arc<dyn MemoryPool>, can_spill: bool) -> MemoryReservation {
        let consumer = MemoryConsumer::new("step").with_can_spill(can_spill);
        consumer.register(pool)
    }

    #[test]
    fn idle_steps_leave_memory_to_others() {
        let pool: Arc<dyn MemoryPool> = Arc::new(SharedPool::new(1000));
        let steps = (0..10).map(|_| step(&pool, true)).collect::<Vec<_>>();
        // 50 are kept for each of the others.
        steps[0].try_grow(550).unwrap();
        steps[0].try_grow(1).unwrap_err();
        // Rows of steps that can't use the disk fit next to it.
        let rows = step(&pool, false);
        rows.try_grow(451).unwrap_err();
        rows.try_grow(450).unwrap();
        rows.free();

        for step in &steps[1..] {
            step.try_grow(50).unwrap();
            step.try_grow(1).unwrap_err();
        }
        assert_eq!(pool.reserved(), 1000);
        drop(steps);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn late_steps_get_their_part_of_a_full_pool() {
        let pool: Arc<dyn MemoryPool> = Arc::new(SharedPool::new(1000));
        let first = step(&pool, true);
        first.try_grow(1000).unwrap();
        let late = (0..9).map(|_| step(&pool, true)).collect::<Vec<_>>();
        for step in &late {
            step.try_grow(50).unwrap();
            step.try_grow(1).unwrap_err();
        }
        first.try_grow(1).unwrap_err();
        first.shrink(450);
        assert_eq!(pool.reserved(), 1000);

        // What steps that can't use the disk hold is not divided.
        late.iter().for_each(|step| step.shrink(50));
        let rows = step(&pool, false);
        rows.try_grow(400).unwrap();
        for step in &late {
            step.try_grow(30).unwrap();
            step.try_grow(1).unwrap_err();
        }
    }

    #[test]
    fn a_step_can_take_all_memory_when_alone() {
        for can_spill in [true, false] {
            let pool: Arc<dyn MemoryPool> = Arc::new(SharedPool::new(1000));
            let step = step(&pool, can_spill);
            step.try_grow(1000).unwrap();
            step.try_grow(1).unwrap_err();
        }
    }
}
