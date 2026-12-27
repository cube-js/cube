//! Divides the memory of a node among the steps of its Iceberg queries.

use datafusion::error::Result;
use datafusion::execution::memory_pool::{
    FairSpillPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use std::fmt::{Display, Formatter};
use std::sync::Mutex;

/// `FairSpillPool` gives each step that can use the disk an equal share, even if most hold nothing.
/// Here steps can go past their share while they and all others hold less than half of the memory.
#[derive(Debug)]
pub struct SharedPool {
    fair: FairSpillPool,
    /// Up to this size of the whole pool, shares don't count.
    free_for_all: usize,
    past_share: Mutex<()>,
}

impl SharedPool {
    pub fn new(limit: usize) -> Self {
        Self {
            fair: FairSpillPool::new(limit),
            free_for_all: limit / 2,
            past_share: Mutex::new(()),
        }
    }
}

impl MemoryPool for SharedPool {
    fn name(&self) -> &str {
        "shared"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.fair.register(consumer)
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.fair.unregister(consumer)
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.fair.grow(reservation, additional)
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.fair.shrink(reservation, shrink)
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        if reservation.consumer().can_spill() {
            // Steps that grow at once would otherwise all count the same free memory as theirs.
            let _guard = self.past_share.lock().unwrap_or_else(|e| e.into_inner());
            if self.fair.reserved().saturating_add(additional) <= self.free_for_all {
                self.fair.grow(reservation, additional);
                return Ok(());
            }
        }
        self.fair.try_grow(reservation, additional)
    }

    fn reserved(&self) -> usize {
        self.fair.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.fair.memory_limit()
    }
}

impl Display for SharedPool {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.fair)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn idle_steps_leave_their_share_to_others() {
        let pool: Arc<dyn MemoryPool> = Arc::new(SharedPool::new(1000));
        let step = |name: &str| {
            let consumer = MemoryConsumer::new(name).with_can_spill(true);
            consumer.register(&pool)
        };
        let steps = (0..10).map(|n| step(&n.to_string())).collect::<Vec<_>>();
        // The share of each is 100.
        steps[0].try_grow(400).unwrap();
        steps[1].try_grow(101).unwrap_err();
        // A share is there for everyone, whatever others hold.
        for step in &steps[1..] {
            step.try_grow(100).unwrap();
            step.try_grow(1).unwrap_err();
        }
        steps[0].try_grow(1).unwrap_err();

        drop(steps);
        assert_eq!(pool.reserved(), 0);
        // Steps that can't use the disk get what is free.
        let step = MemoryConsumer::new("rows").register(&pool);
        step.try_grow(1000).unwrap();
        step.try_grow(1).unwrap_err();
    }
}
