use std::{
    collections::{HashMap, VecDeque},
    future::{poll_fn, Future},
    hash::Hash,
    sync::{Arc, Mutex},
    task::Poll,
};

use tokio::sync::{Notify, Semaphore};

use super::{PoolError, TimeoutType};

// The ring has one entry per database, regardless of its number of roles or requests.
pub(super) struct Scheduler<L> {
    state: Mutex<State<L>>,
    changed: Arc<Notify>,
}

struct State<L> {
    ring: VecDeque<L>,
    queues: HashMap<L, VecDeque<Arc<()>>>,
}

pub(super) struct Request<L: Clone + Eq + Hash> {
    scheduler: Arc<Scheduler<L>>,
    database: L,
    ticket: Option<Arc<()>>,
}

impl<L: Clone + Eq + Hash> Scheduler<L> {
    pub(super) fn new(changed: Arc<Notify>) -> Self {
        Self {
            state: Mutex::new(State {
                ring: VecDeque::new(),
                queues: HashMap::new(),
            }),
            changed,
        }
    }

    pub(super) fn queue_lengths(&self) -> Vec<(L, usize)> {
        let state = self.state.lock().unwrap();
        state
            .ring
            .iter()
            .map(|database| (database.clone(), state.queues[database].len()))
            .collect()
    }

    pub(super) fn enqueue(self: &Arc<Self>, database: L) -> Request<L> {
        let mut request = Request {
            scheduler: self.clone(),
            database,
            ticket: None,
        };
        request.requeue();
        request
    }
}

impl<L: Clone + Eq + Hash> Request<L> {
    pub(super) fn requeue(&mut self) {
        debug_assert!(self.ticket.is_none());
        let ticket = Arc::new(());
        let mut state = self.scheduler.state.lock().unwrap();
        if !state.queues.contains_key(&self.database) {
            state.ring.push_back(self.database.clone());
        }
        state
            .queues
            .entry(self.database.clone())
            .or_default()
            .push_back(ticket.clone());
        self.ticket = Some(ticket);
        drop(state);
        self.scheduler.changed.notify_waiters();
    }

    fn is_turn(&self) -> bool {
        let state = self.scheduler.state.lock().unwrap();
        state.ring.front() == Some(&self.database)
            && state
                .queues
                .get(&self.database)
                .and_then(|queue| queue.front())
                .zip(self.ticket.as_ref())
                .map_or(false, |(head, ticket)| Arc::ptr_eq(head, ticket))
    }

    pub(super) async fn wait_turn<E>(
        &self,
        pool_semaphore: &Semaphore,
        non_blocking: bool,
    ) -> Result<(), PoolError<E>> {
        let mut notification = Box::pin(self.scheduler.changed.notified());
        poll_fn(|cx| {
            // Register before checking state so a completed or cancelled turn cannot be missed.
            while notification.as_mut().poll(cx).is_ready() {
                notification.set(self.scheduler.changed.notified());
            }
            if pool_semaphore.is_closed() {
                return Poll::Ready(Err(PoolError::Closed));
            }
            if self.is_turn() {
                Poll::Ready(Ok(()))
            } else if non_blocking {
                Poll::Ready(Err(PoolError::Timeout(TimeoutType::Wait)))
            } else {
                Poll::Pending
            }
        })
        .await
    }

    // Advance only after reserving a connection or creation capacity. Backend work
    // then proceeds without holding up the next database's admission.
    pub(super) fn complete(&mut self) {
        self.remove(true);
    }

    fn remove(&mut self, admitted: bool) {
        let Some(ticket) = self.ticket.take() else {
            return;
        };
        let mut state = self.scheduler.state.lock().unwrap();
        let queue = state.queues.get_mut(&self.database).unwrap();
        queue.retain(|queued| !Arc::ptr_eq(queued, &ticket));
        if queue.is_empty() {
            let _ = state.queues.remove(&self.database);
            state.ring.retain(|database| database != &self.database);
        } else if admitted {
            debug_assert!(state.ring.front() == Some(&self.database));
            let database = state.ring.pop_front().unwrap();
            state.ring.push_back(database);
        }
        drop(state);
        self.scheduler.changed.notify_waiters();
    }
}

impl<L: Clone + Eq + Hash> Drop for Request<L> {
    fn drop(&mut self) {
        // Cancellation does not consume a turn for the remaining requests of this database.
        self.remove(false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_robin_preserves_fifo_and_removes_empty_queues() {
        let scheduler = Arc::new(Scheduler::new(Arc::new(Notify::new())));
        let mut a1 = scheduler.enqueue(1);
        let mut a2 = scheduler.enqueue(1);
        let mut b1 = scheduler.enqueue(2);
        let mut b2 = scheduler.enqueue(2);
        let mut c1 = scheduler.enqueue(3);
        for request in [&mut a1, &mut b1, &mut c1, &mut a2, &mut b2] {
            assert!(request.is_turn());
            request.complete();
        }
        let state = scheduler.state.lock().unwrap();
        assert!(state.ring.is_empty());
        assert!(state.queues.is_empty());
    }

    #[test]
    fn cancelling_head_and_tail_preserves_remaining_turns() {
        let scheduler = Arc::new(Scheduler::new(Arc::new(Notify::new())));
        let a1 = scheduler.enqueue(1);
        let a2 = scheduler.enqueue(1);
        let a3 = scheduler.enqueue(1);
        let b1 = scheduler.enqueue(2);
        drop(a3);
        drop(a1);
        assert!(a2.is_turn());
        drop(a2);
        assert!(b1.is_turn());
        drop(b1);
        assert!(scheduler.state.lock().unwrap().queues.is_empty());
    }
}
