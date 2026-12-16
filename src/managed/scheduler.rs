use std::{
    collections::{HashMap, VecDeque},
    future::poll_fn,
    hash::Hash,
    sync::{Arc, Mutex},
    task::{Poll, Waker},
};

use tokio::sync::Semaphore;

use super::{PoolError, TimeoutType};

// The ring has one entry per database, regardless of its number of roles or requests.
pub(super) struct Scheduler<L> {
    state: Mutex<State<L>>,
}

struct State<L> {
    ring: VecDeque<L>,
    queues: HashMap<L, VecDeque<Ticket>>,
}

// Only the head request can be admitted, so a queue change wakes that request alone.
// Each ticket holds the waker of its request while the request waits for its turn.
type Ticket = Arc<Mutex<Option<Waker>>>;

impl<L: Clone + Eq + Hash> State<L> {
    fn head(&self) -> Option<&Ticket> {
        self.ring
            .front()
            .and_then(|database| self.queues.get(database))
            .and_then(|queue| queue.front())
    }

    fn take_head_waker(&self) -> Option<Waker> {
        self.head().and_then(|ticket| ticket.lock().unwrap().take())
    }
}

pub(super) struct Request<L: Clone + Eq + Hash> {
    scheduler: Arc<Scheduler<L>>,
    database: L,
    ticket: Option<Ticket>,
}

impl<L: Clone + Eq + Hash> Scheduler<L> {
    pub(super) fn new() -> Self {
        Self {
            state: Mutex::new(State {
                ring: VecDeque::new(),
                queues: HashMap::new(),
            }),
        }
    }

    // A closed pool's requests must see the closure wherever they wait in the queues.
    pub(super) fn wake_all(&self) {
        let wakers: Vec<Waker> = {
            let state = self.state.lock().unwrap();
            state
                .queues
                .values()
                .flatten()
                .filter_map(|ticket| ticket.lock().unwrap().take())
                .collect()
        };
        wakers.into_iter().for_each(Waker::wake);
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
    // A new request joins the back of its database's queue, so it never takes the head's turn
    // and wakes nobody.
    pub(super) fn requeue(&mut self) {
        debug_assert!(self.ticket.is_none());
        let ticket = Ticket::default();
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
    }

    #[cfg(test)]
    fn is_turn(&self) -> bool {
        self.is_turn_in(&self.scheduler.state.lock().unwrap())
    }

    fn is_turn_in(&self, state: &State<L>) -> bool {
        state
            .head()
            .zip(self.ticket.as_ref())
            .is_some_and(|(head, ticket)| Arc::ptr_eq(head, ticket))
    }

    pub(super) async fn wait_turn<E>(
        &self,
        pool_semaphore: &Semaphore,
        non_blocking: bool,
    ) -> Result<(), PoolError<E>> {
        poll_fn(|cx| {
            // Check and register under the scheduler lock. A turn change or a pool closure that
            // follows takes the same lock, so it finds this waker.
            let state = self.scheduler.state.lock().unwrap();
            if pool_semaphore.is_closed() {
                return Poll::Ready(Err(PoolError::Closed));
            }
            if self.is_turn_in(&state) {
                Poll::Ready(Ok(()))
            } else if non_blocking {
                Poll::Ready(Err(PoolError::Timeout(TimeoutType::Wait)))
            } else {
                if let Some(ticket) = &self.ticket {
                    *ticket.lock().unwrap() = Some(cx.waker().clone());
                }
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
        let next = state.take_head_waker();
        drop(state);
        if let Some(next) = next {
            next.wake();
        }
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
    use std::future::Future;

    use super::*;

    #[test]
    fn round_robin_preserves_fifo_and_removes_empty_queues() {
        let scheduler = Arc::new(Scheduler::new());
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

    struct CountingWaker(std::sync::atomic::AtomicUsize);

    impl std::task::Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            let _ = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl CountingWaker {
        fn new() -> Arc<Self> {
            Arc::new(Self(std::sync::atomic::AtomicUsize::new(0)))
        }
        fn count(&self) -> usize {
            self.0.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    fn poll_turn(
        turn: &mut std::pin::Pin<Box<impl Future<Output = Result<(), PoolError<()>>>>>,
        waker: &Arc<CountingWaker>,
    ) -> Poll<Result<(), PoolError<()>>> {
        let waker = Waker::from(waker.clone());
        turn.as_mut()
            .poll(&mut std::task::Context::from_waker(&waker))
    }

    #[test]
    fn queue_changes_wake_only_the_request_whose_turn_it_is() {
        let scheduler = Arc::new(Scheduler::new());
        let semaphore = Semaphore::new(1);
        let mut a = scheduler.enqueue(1);
        let b = scheduler.enqueue(2);
        let c = scheduler.enqueue(3);
        let (b_waker, c_waker) = (CountingWaker::new(), CountingWaker::new());
        let mut b_turn = Box::pin(b.wait_turn::<()>(&semaphore, false));
        let mut c_turn = Box::pin(c.wait_turn::<()>(&semaphore, false));
        assert!(poll_turn(&mut b_turn, &b_waker).is_pending());
        assert!(poll_turn(&mut c_turn, &c_waker).is_pending());

        // A new request joins the back of the ring: nobody's turn changes.
        let d = scheduler.enqueue(4);
        assert_eq!((b_waker.count(), c_waker.count()), (0, 0));

        // The head's turn ends: only the next request wakes.
        a.complete();
        assert_eq!((b_waker.count(), c_waker.count()), (1, 0));
        assert!(matches!(
            poll_turn(&mut b_turn, &b_waker),
            Poll::Ready(Ok(()))
        ));

        // A cancelled head hands its turn on in the same way.
        drop(b_turn);
        drop(b);
        assert_eq!(c_waker.count(), 1);
        assert!(matches!(
            poll_turn(&mut c_turn, &c_waker),
            Poll::Ready(Ok(()))
        ));
        drop(d);
    }

    #[test]
    fn cancelling_head_and_tail_preserves_remaining_turns() {
        let scheduler = Arc::new(Scheduler::new());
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
