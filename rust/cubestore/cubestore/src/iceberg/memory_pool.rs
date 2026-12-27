//! Divides the memory of a node among the steps of its Iceberg queries.

use datafusion::common::resources_datafusion_err;
use datafusion::error::Result;
use datafusion::execution::memory_pool::{
    human_readable_size, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use std::collections::HashMap;
use std::fmt::{Display, Formatter};
use std::sync::{Mutex, MutexGuard};

/// Steps that can use the disk are always granted an equal part of half the limit, even if the pool
/// is full, because steps can't make others give memory back. The rest goes to who asks first.
#[derive(Debug)]
pub struct SharedPool {
    limit: usize,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// The bytes that each step that can use the disk holds, by the id of its consumer.
    spilling_steps: HashMap<usize, usize>,
    spillable: usize,
    /// Bytes of the steps that can't.
    unspillable: usize,
}

impl State {
    /// The bytes that the consumer can still take.
    fn available(&self, limit: usize, consumer: &MemoryConsumer) -> usize {
        let used = self.spillable + self.unspillable;
        let free = limit.saturating_sub(used);
        if !consumer.can_spill() {
            return free;
        }
        let steps = &self.spilling_steps;
        let part = limit.saturating_sub(self.unspillable) / steps.len().max(1) / 2;
        let missing = |id: usize| part.saturating_sub(steps.get(&id).copied().unwrap_or(0));
        let own = missing(consumer.id());
        let kept_for_others = steps.keys().map(|id| missing(*id)).sum::<usize>() - own;
        // Parts shrink as more steps start, so what is granted in a full pool needs an end.
        let guaranteed = own.min((limit + limit / 2).saturating_sub(used));
        free.saturating_sub(kept_for_others).max(guaranteed)
    }

    fn change(&mut self, consumer: &MemoryConsumer, change: impl Fn(&mut usize)) {
        if !consumer.can_spill() {
            return change(&mut self.unspillable);
        }
        change(&mut self.spillable);
        change(self.spilling_steps.entry(consumer.id()).or_default());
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
            self.state().spilling_steps.insert(consumer.id(), 0);
        }
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.state().spilling_steps.remove(&consumer.id());
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        let mut state = self.state();
        state.change(reservation.consumer(), |bytes| *bytes += additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        let mut state = self.state();
        state.change(reservation.consumer(), |bytes| *bytes -= shrink);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        let consumer = reservation.consumer();
        let mut state = self.state();
        let available = state.available(self.limit, consumer);
        if additional > available {
            return Err(resources_datafusion_err!(
                "Failed to allocate additional {} for {} with {} already allocated - {} remain available of the {} pool",
                human_readable_size(additional),
                consumer.name(),
                human_readable_size(reservation.size()),
                human_readable_size(available),
                self
            ));
        }
        state.change(consumer, |bytes| *bytes += additional);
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
    fn busy_steps_can_take_all_memory() {
        let pool: Arc<dyn MemoryPool> = Arc::new(SharedPool::new(1000));
        let steps = (0..10).map(|_| step(&pool, true)).collect::<Vec<_>>();
        for step in &steps {
            step.try_grow(50).unwrap();
        }
        // A step may hold its memory in several reservations.
        let more = steps[0].new_empty();
        more.try_grow(300).unwrap();
        steps[1].try_grow(200).unwrap();
        steps[2].try_grow(1).unwrap_err();
        assert_eq!(pool.reserved(), 1000);
    }

    #[test]
    fn steps_that_start_one_after_another_have_an_end() {
        let pool: Arc<dyn MemoryPool> = Arc::new(SharedPool::new(1000));
        let mut steps = Vec::new();
        for granted in [1000, 250, 166, 84, 0] {
            let step = step(&pool, true);
            step.try_grow(granted).unwrap();
            step.try_grow(1).unwrap_err();
            steps.push(step);
        }
        assert_eq!(pool.reserved(), 1500);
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
