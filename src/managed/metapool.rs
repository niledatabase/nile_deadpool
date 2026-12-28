use std::{
    collections::{BTreeMap, HashMap},
    fmt,
    marker::PhantomData,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};

use tokio::sync::{Notify, Semaphore};

use super::{
    scheduler::Scheduler, BuildError, Manager, Object, ObjectInner, Pool, PoolBuilder, PoolConfig,
    PoolError, PoolInner, Runtime, Timeouts,
};

pub(super) type PoolKey<L> = (L, Option<String>);

/// An observational snapshot of a [`MetaPool`].
///
/// Fields are sampled separately and may change during collection. Identity rows
/// cover registered pools only; allocated capacity also includes removed pools
/// whose connections are still in use. Row order is unspecified.
#[derive(Clone, Debug)]
#[must_use]
pub struct MetaPoolStatus<L> {
    /// Maximum shared connection capacity.
    pub max_size: usize,
    /// Reserved capacity, including creation in progress and removed pools.
    pub allocated: usize,
    /// Unreserved capacity. Idle connections still occupy capacity.
    pub available: usize,
    /// Idle connections in registered pools.
    pub idle: usize,
    /// Requests awaiting admission or capacity, excluding backend work.
    pub waiting: usize,
    /// Idle connections reclaimed for other identities since construction.
    /// Disconnection and failed recycling do not increment this counter.
    pub reclaimed: u64,
    /// Usage for each registered database and role pair.
    pub identities: Vec<MetaPoolIdentityStatus<L>>,
    /// Queued requests per database, in admission order. Roles share a queue.
    pub database_queues: Vec<MetaPoolDatabaseQueueStatus<L>>,
}

/// Usage for one registered database and role pair.
#[derive(Clone, Debug)]
pub struct MetaPoolIdentityStatus<L> {
    /// Logical database identifier.
    pub ldb_id: L,
    /// Explicit role, or the configured default role for `None`.
    pub rolname: Option<String>,
    /// Established connections, including recycling but excluding creation.
    pub size: usize,
    /// Connections immediately available for reuse by this identity.
    pub idle: usize,
    /// Outstanding checkout requests plus checked-out objects.
    /// Includes waiting, creation and recycling; this is not a connection count.
    pub users: usize,
}

/// Requests waiting for a database's admission or connection capacity.
#[derive(Clone, Debug)]
pub struct MetaPoolDatabaseQueueStatus<L> {
    /// Logical database identifier.
    pub ldb_id: L,
    /// Queued requests across all roles, excluding creation and recycling.
    pub waiting: usize,
}

/// Pools connections by database and role using a shared connection budget.
///
/// Any identity can use all available capacity. When the budget is full, an idle
/// connection from another identity is handed over with [`Manager::switch()`], or
/// destroyed to make room if it can't be switched. Connections currently in use are
/// never reclaimed. Named roles and the default role are distinct identities;
/// recycling never requires switching database or role.
///
/// Waiting requests are admitted in FIFO order within each database and round-robin
/// order across databases. Roles share their database's turn. A turn ends once a
/// connection or creation capacity is reserved, before backend work begins; completion
/// order can differ. Failed recycling rejoins the queue for a new turn.
///
/// Idle connections, creation in progress, and connections checked out from removed
/// pools count toward the limit. Explicitly detached objects leave pool accounting.
/// Backend disconnection may finish asynchronously after an object is dropped.
pub struct MetaPool<M: Manager, W: From<Object<M>> = Object<M>> {
    inner: Arc<MetaPoolInner<M>>,
    _wrapper: PhantomData<fn() -> W>,
}

// Which pool each idle connection is in, the one idle longest first. Its lock may be taken while
// a pool's slots are locked, never the other way around.
pub(super) struct IdleList<M: Manager> {
    next_sequence: AtomicU64,
    pools: Mutex<BTreeMap<u64, Weak<PoolInner<M>>>>,
}

// An idle connection's place in the list. Dropping it takes the connection off the list.
pub(super) struct IdleEntry<M: Manager> {
    list: Arc<IdleList<M>>,
    pub(super) sequence: u64,
}

impl<M: Manager> IdleList<M> {
    pub(super) fn add(self: &Arc<Self>, pool: &Arc<PoolInner<M>>) -> IdleEntry<M> {
        let sequence = self.next_sequence.fetch_add(1, Ordering::Relaxed);
        let _ = self
            .pools
            .lock()
            .unwrap()
            .insert(sequence, Arc::downgrade(pool));
        IdleEntry {
            list: self.clone(),
            sequence,
        }
    }

    fn oldest(&self, from: u64) -> Option<(u64, Weak<PoolInner<M>>)> {
        let pools = self.pools.lock().unwrap();
        pools
            .range(from..)
            .next()
            .map(|(sequence, pool)| (*sequence, pool.clone()))
    }
}

// Leaves out the list, which every idle connection shares.
impl<M: Manager> fmt::Debug for IdleEntry<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IdleEntry")
            .field("sequence", &self.sequence)
            .finish()
    }
}

impl<M: Manager> Drop for IdleEntry<M> {
    fn drop(&mut self) {
        let _ = self.list.pools.lock().unwrap().remove(&self.sequence);
    }
}

pub(super) struct MetaPoolInner<M: Manager> {
    manager: Arc<M>,
    config: PoolConfig,
    runtime: Runtime,
    pools: Mutex<HashMap<PoolKey<M::LdbId>, Pool<M>>>,
    connection_budget: Arc<Semaphore>,
    pub(super) availability_changed: Arc<Notify>,
    pub(super) idle: Arc<IdleList<M>>,
    reclaimed: AtomicU64,
    pub(super) scheduler: Arc<Scheduler<M::LdbId>>,
}

impl<M: Manager> MetaPoolInner<M> {
    // Reclaim one oldest idle connection for the admitted request, even if the
    // donor has queued requests. The scheduler decides which database gets the
    // next connection. No lock is held when this returns, so the caller can invoke the manager.
    pub(super) fn reclaim_idle(&self, requester: &Arc<PoolInner<M>>) -> Option<ObjectInner<M>> {
        let mut from = 0;
        while let Some((sequence, pool)) = self.idle.oldest(from) {
            from = sequence + 1;
            let Some(pool) = pool.upgrade() else {
                continue;
            };
            if Arc::ptr_eq(&pool, requester) {
                continue;
            }
            // If the connection was taken in the meantime, try the one idle longest after it.
            if let Some(reclaimed) = pool.reclaim_idle(sequence) {
                let _ = self.reclaimed.fetch_add(1, Ordering::Relaxed);
                return Some(reclaimed);
            }
        }
        None
    }

    // Called by whatever takes a pool's last connection or ends a request in it, so that empty
    // pools don't need to be searched for. No lock may be held.
    pub(super) fn remove_if_empty(&self, pool: &PoolInner<M>) {
        let Some(key) = &pool.key else {
            return;
        };
        let mut pools = self.pools.lock().unwrap();
        // After a disconnect, the database may already have a new pool.
        let registered = pools
            .get(key)
            .is_some_and(|registered| std::ptr::eq(&*registered.inner, pool));
        let mut slots = pool.slots.lock().unwrap();
        if registered && pool.users.load(Ordering::Relaxed) == 0 && slots.size == 0 {
            let _ = pools.remove(key);
            // Close it like a disconnected pool. A leftover handle must not create or keep
            // connections, since disconnect_ldb() couldn't reach them.
            slots.max_size = 0;
            pool.semaphore.close();
        }
    }
}

impl<M: Manager + 'static, W: From<Object<M>> + 'static> MetaPool<M, W> {
    /// Instantiates a builder for a new [`MetaPool`].
    pub fn builder(manager: M) -> MetaPoolBuilder<M, W> {
        MetaPoolBuilder::new(Arc::new(manager))
    }

    pub(crate) fn from_builder(builder: MetaPoolBuilder<M, W>) -> Result<Self, BuildError> {
        let runtime = builder.runtime.ok_or(BuildError::NoRuntimeSpecified)?;
        let availability_changed = Arc::new(Notify::new());
        let scheduler = Arc::new(Scheduler::new());
        Ok(Self {
            inner: Arc::new(MetaPoolInner {
                manager: builder.manager,
                connection_budget: Arc::new(Semaphore::new(builder.config.max_size)),
                config: builder.config,
                runtime,
                pools: Mutex::new(HashMap::new()),
                availability_changed,
                idle: Arc::new(IdleList {
                    next_sequence: AtomicU64::new(0),
                    pools: Mutex::new(BTreeMap::new()),
                }),
                reclaimed: AtomicU64::new(0),
                scheduler,
            }),
            _wrapper: PhantomData,
        })
    }

    /// Returns the manager shared by all identity pools.
    #[must_use]
    pub fn manager(&self) -> &M {
        &self.inner.manager
    }

    /// Samples capacity, identity usage and database queues without backend calls.
    ///
    /// This is an observational snapshot, not a reservation or a consistent view
    /// across all pools. See [`MetaPoolStatus`] for accounting boundaries.
    #[must_use]
    pub fn status(&self) -> MetaPoolStatus<M::LdbId> {
        let identities: Vec<_> = self
            .inner
            .pools
            .lock()
            .unwrap()
            .iter()
            .map(|((ldb_id, rolname), pool)| {
                let slots = pool.inner.slots.lock().unwrap();
                MetaPoolIdentityStatus {
                    ldb_id: ldb_id.clone(),
                    rolname: rolname.clone(),
                    size: slots.size,
                    idle: slots.vec.len(),
                    users: pool.inner.users.load(Ordering::Relaxed),
                }
            })
            .collect();
        let database_queues: Vec<_> = self
            .inner
            .scheduler
            .queue_lengths()
            .into_iter()
            .map(|(ldb_id, waiting)| MetaPoolDatabaseQueueStatus { ldb_id, waiting })
            .collect();
        let available = self.inner.connection_budget.available_permits();
        MetaPoolStatus {
            max_size: self.inner.config.max_size,
            allocated: self.inner.config.max_size - available,
            available,
            idle: identities.iter().map(|identity| identity.idle).sum(),
            waiting: database_queues.iter().map(|queue| queue.waiting).sum(),
            reclaimed: self.inner.reclaimed.load(Ordering::Relaxed),
            identities,
            database_queues,
        }
    }

    /// Gets a connection for exactly this database and role.
    ///
    /// `None` selects the configured default role. An explicit role is pooled
    /// separately, even if its name matches the configured default user.
    /// Uses the timeouts configured on the builder.
    pub async fn get(
        &self,
        ldb_id: &M::LdbId,
        rolname: Option<&str>,
    ) -> Result<W, PoolError<M::Error>> {
        let key = (ldb_id.clone(), rolname.map(str::to_owned));
        let pool = {
            let mut pools = self.inner.pools.lock().unwrap();
            let pool = pools
                .entry(key)
                .or_insert_with_key(|key| {
                    let mut builder =
                        PoolBuilder::with_config(self.inner.manager.clone(), self.inner.config)
                            .runtime(self.inner.runtime);
                    builder.connection_budget = Some(self.inner.connection_budget.clone());
                    builder.coordinator = Some(Arc::downgrade(&self.inner));
                    builder.key = Some(key.clone());
                    // The runtime was validated when the MetaPool was built.
                    builder.build().expect("MetaPool supplies a runtime")
                })
                .clone();
            // Counted before the lock is released, so that the pool isn't removed before checkout.
            let _ = pool.inner.users.fetch_add(1, Ordering::Relaxed);
            pool
        };
        let request = self.inner.scheduler.enqueue(ldb_id.clone());
        pool.scheduled_get(ldb_id, rolname, request)
            .await
            .map(W::from)
    }

    /// Removes every role pool for the database.
    ///
    /// Idle connections are dropped immediately; checked-out connections are
    /// dropped when returned and remain counted until then. Requests waiting for
    /// capacity on removed pools return `PoolError::Closed`.
    /// The caller must prevent concurrent new requests if the database must stay
    /// disconnected. This does not wait for backend disconnection.
    pub async fn disconnect_ldb(&self, ldb_id: &M::LdbId) {
        let removed = {
            let mut pools = self.inner.pools.lock().unwrap();
            let keys: Vec<_> = pools
                .keys()
                .filter(|(db, _)| db == ldb_id)
                .cloned()
                .collect();
            keys.into_iter()
                .filter_map(|key| pools.remove(&key))
                .collect::<Vec<_>>()
        };
        for pool in removed {
            pool.close();
        }
    }
}

impl<M, W> fmt::Debug for MetaPool<M, W>
where
    M: fmt::Debug + Manager,
    M::Type: fmt::Debug,
    W: From<Object<M>>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetaPool")
            .field("manager", &self.inner.manager)
            .field("config", &self.inner.config)
            .finish()
    }
}

/// Builder for [`MetaPool`]s.
///
/// Instances of this are created by calling the [`MetaPool::builder()`] method.
#[must_use = "builder does nothing itself, use `.build()` to build it"]
pub struct MetaPoolBuilder<M, W = Object<M>>
where
    M: Manager,
    W: From<Object<M>>,
{
    pub(crate) manager: Arc<M>,
    pub(crate) config: PoolConfig,
    pub(crate) runtime: Option<Runtime>,
    _wrapper: PhantomData<fn() -> W>,
}

// Implemented manually to avoid unnecessary trait bound on `W` type parameter.
impl<M, W> fmt::Debug for MetaPoolBuilder<M, W>
where
    M: fmt::Debug + Manager,
    W: From<Object<M>>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetaPoolBuilder")
            .field("manager", &self.manager)
            .field("config", &self.config)
            .field("runtime", &self.runtime)
            .field("_wrapper", &self._wrapper)
            .finish()
    }
}

impl<M, W> MetaPoolBuilder<M, W>
where
    M: Manager + 'static,
    W: From<Object<M>> + 'static,
{
    pub(crate) fn new(manager: Arc<M>) -> Self {
        Self {
            manager,
            config: PoolConfig::default(),
            runtime: None,
            _wrapper: PhantomData,
        }
    }

    /// Builds the [`MetaPool`].
    ///
    /// # Errors
    ///
    /// See [`BuildError`] for details.
    pub fn build(self) -> Result<MetaPool<M, W>, BuildError> {
        // Waiting for shared capacity requires the selected runtime.
        if self.runtime.is_none() {
            return Err(BuildError::NoRuntimeSpecified);
        }
        MetaPool::from_builder(self)
    }

    /// Sets a [`PoolConfig`] to build the ['MetaPool']'s [`Pool`] with.
    pub fn config(mut self, value: PoolConfig) -> Self {
        self.config = value;
        self
    }

    /// Sets the [`PoolConfig::max_size`].
    pub fn max_size(mut self, value: usize) -> Self {
        self.config.max_size = value;
        self
    }

    /// Sets the [`PoolConfig::timeouts`].
    pub fn timeouts(mut self, value: Timeouts) -> Self {
        self.config.timeouts = value;
        self
    }

    /// Sets the [`Timeouts::wait`] value of the [`PoolConfig::timeouts`].
    pub fn wait_timeout(mut self, value: Option<Duration>) -> Self {
        self.config.timeouts.wait = value;
        self
    }

    /// Sets the [`Timeouts::create`] value of the [`PoolConfig::timeouts`].
    pub fn create_timeout(mut self, value: Option<Duration>) -> Self {
        self.config.timeouts.create = value;
        self
    }

    /// Sets the [`Timeouts::recycle`] value of the [`PoolConfig::timeouts`].
    pub fn recycle_timeout(mut self, value: Option<Duration>) -> Self {
        self.config.timeouts.recycle = value;
        self
    }

    /// Sets the required [`Runtime`].
    ///
    /// [`MetaPoolBuilder::build()`] returns [`BuildError::NoRuntimeSpecified`]
    /// if this is not set, even when no timeouts are configured.
    pub fn runtime(mut self, value: Runtime) -> Self {
        self.runtime = Some(value);
        self
    }
}

#[cfg(all(test, feature = "rt_tokio_1"))]
mod tests {
    use std::{
        future::Future,
        task::{Context, Poll, Wake},
    };

    use super::*;
    use crate::managed::{
        budget_tests::{assert_pending, run, TestManager},
        QueueMode,
    };

    #[test]
    fn empty_identity_metadata_is_pruned() {
        run(async {
            let pool = MetaPool::<TestManager>::builder(TestManager::default())
                .max_size(1)
                .runtime(Runtime::Tokio1)
                .build()
                .unwrap();
            for db in 0..100 {
                drop(pool.get(&db, Some("reader")).await.unwrap());
                // Taking the previous group's only connection removed that group.
                assert_eq!(registered(&pool), 1);
            }
        });
    }

    fn metapool(size: usize, wait_timeout: Option<Duration>) -> MetaPool<TestManager> {
        MetaPool::builder(TestManager::default())
            .max_size(size)
            .wait_timeout(wait_timeout)
            .runtime(Runtime::Tokio1)
            .build()
            .unwrap()
    }

    fn listed(pool: &MetaPool<TestManager>) -> usize {
        pool.inner.idle.pools.lock().unwrap().len()
    }

    fn registered(pool: &MetaPool<TestManager>) -> usize {
        pool.inner.pools.lock().unwrap().len()
    }

    #[test]
    fn requests_that_end_without_a_connection_leave_no_pool() {
        run(async {
            let pool = metapool(1, Some(Duration::from_millis(1)));
            let _in_use = pool.get(&1, None).await.unwrap();
            assert!(pool.get(&2, None).await.is_err());
            assert_eq!(registered(&pool), 1);

            let mut cancelled = Box::pin(pool.get(&2, None));
            assert_pending(cancelled.as_mut()).await;
            assert_eq!(registered(&pool), 2);
            drop(cancelled);
            assert_eq!(registered(&pool), 1);
        });
    }

    #[test]
    fn connections_taken_out_for_good_leave_no_pool() {
        run(async {
            let pool = metapool(1, Some(Duration::ZERO));
            let connection = pool.get(&1, None).await.unwrap();
            let handle = Object::pool(&connection).unwrap();
            drop(Object::take(connection));
            assert_eq!(registered(&pool), 0);
            // disconnect_ldb() couldn't reach connections that the handle creates or keeps.
            assert!(matches!(handle.get(&1, None).await, Err(PoolError::Closed)));
            assert_eq!(handle.status().max_size, 0);

            let connection = pool.get(&1, None).await.unwrap();
            let handle = Object::pool(&connection).unwrap();
            drop(connection);
            let _ = handle.retain(|_, _| false);
            assert_eq!(registered(&pool), 0);

            // Never kept for reuse.
            let pool = MetaPool::<TestManager>::builder(TestManager::default())
                .config(PoolConfig {
                    max_size: 1,
                    queue_mode: QueueMode::None,
                    ..PoolConfig::default()
                })
                .runtime(Runtime::Tokio1)
                .build()
                .unwrap();
            drop(pool.get(&1, None).await.unwrap());
            assert_eq!(registered(&pool), 0);
        });
    }

    #[test]
    fn a_pool_closed_through_its_handle_is_replaced_once_empty() {
        run(async {
            let pool = metapool(1, Some(Duration::ZERO));
            for returned_first in [true, false] {
                let connection = pool.get(&1, None).await.unwrap();
                let handle = Object::pool(&connection).unwrap();
                if returned_first {
                    drop(connection);
                    handle.close();
                } else {
                    handle.close();
                    drop(connection);
                }
                assert_eq!(registered(&pool), 0);
            }
            assert!(pool.get(&1, None).await.is_ok());
        });
    }

    #[test]
    fn emptying_a_disconnected_pool_keeps_the_pool_that_replaced_it() {
        run(async {
            let pool = metapool(2, Some(Duration::ZERO));
            let old = pool.get(&1, None).await.unwrap();
            // Like a request still in progress, this keeps the old pool around.
            let _handle = Object::pool(&old).unwrap();
            pool.disconnect_ldb(&1).await;
            drop(pool.get(&1, None).await.unwrap());
            drop(old);
            assert_eq!(pool.status().idle, 1);
        });
    }

    #[test]
    fn a_pool_with_connections_left_is_kept() {
        run(async {
            let pool = metapool(2, Some(Duration::ZERO));
            let first = pool.get(&1, None).await.unwrap();
            let second = pool.get(&1, None).await.unwrap();
            drop(first);
            drop(Object::take(second));
            assert_eq!(pool.status().idle, 1);
        });
    }

    struct NoWaker;

    impl Wake for NoWaker {
        fn wake(self: Arc<Self>) {}
    }

    #[test]
    fn a_pool_is_kept_while_a_request_is_about_to_use_it() {
        // Two databases compete for one connection. Neither thread waits to be woken, so that one
        // often takes the connection just as the other looks up its own pool.
        let pool = metapool(1, None);
        let compete = |db: u32| {
            let waker = Arc::new(NoWaker).into();
            let mut cx = Context::from_waker(&waker);
            for _ in 0..5_000 {
                let mut request = Box::pin(pool.get(&db, None));
                let connection = loop {
                    if let Poll::Ready(result) = request.as_mut().poll(&mut cx) {
                        break result.expect("the pool was removed");
                    }
                    std::thread::yield_now();
                };
                drop(connection);
            }
        };
        std::thread::scope(|scope| {
            let _ = scope.spawn(|| compete(1));
            let _ = scope.spawn(|| compete(2));
        });
        assert_eq!(registered(&pool), 1);
        assert_eq!(pool.status().idle, 1);
    }

    #[test]
    fn reclaiming_takes_the_next_connection_when_the_oldest_cannot_be_taken() {
        run(async {
            let pool = metapool(2, Some(Duration::ZERO));
            drop(pool.get(&1, None).await.unwrap());
            drop(pool.get(&2, None).await.unwrap());
            // As if requests for database 1 had reserved its pool and were about to reuse it.
            let oldest = pool.inner.pools.lock().unwrap()[&(1, None)].clone();
            let reserved = oldest.inner.semaphore.try_acquire_many(2).unwrap();

            let _connection = pool.get(&3, None).await.unwrap();
            drop(reserved);
            assert_eq!(oldest.status().available, 1);
            assert_eq!(pool.status().reclaimed, 1);
        });
    }

    #[test]
    fn connections_leave_the_idle_list_however_they_stop_being_idle() {
        run(async {
            // Reused by its own database, then switched to another one.
            let pool = metapool(1, Some(Duration::ZERO));
            pool.manager().can_switch.store(true, Ordering::SeqCst);
            drop(pool.get(&1, None).await.unwrap());
            for db in [1, 2] {
                assert_eq!(listed(&pool), 1);
                let _in_use = pool.get(&db, None).await.unwrap();
                assert_eq!(listed(&pool), 0);
            }

            // Removed by Pool::retain().
            let pool = metapool(2, Some(Duration::ZERO));
            drop(pool.get(&1, None).await.unwrap());
            let first = pool.inner.pools.lock().unwrap()[&(1, None)].clone();
            let _ = first.retain(|_, _| false);
            assert_eq!(listed(&pool), 0);

            // Closed with their database.
            drop(pool.get(&1, None).await.unwrap());
            pool.disconnect_ldb(&1).await;
            assert_eq!(listed(&pool), 0);

            // Dropped with their pool. A reservation keeps close() from closing the connection.
            drop(pool.get(&2, None).await.unwrap());
            let second = pool.inner.pools.lock().unwrap()[&(2, None)].clone();
            let reserved = second.inner.semaphore.try_acquire_many(2).unwrap();
            pool.disconnect_ldb(&2).await;
            assert_eq!(listed(&pool), 1);
            drop(reserved);
            drop(second);
            assert_eq!(listed(&pool), 0);
        });
    }

    #[test]
    fn idle_list_matches_the_idle_connections_after_concurrent_churn() {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                let pool = Arc::new(metapool(4, Some(Duration::from_secs(5))));
                let mut tasks = Vec::new();
                for i in 0..16 {
                    let pool = pool.clone();
                    tasks.push(tokio::spawn(async move {
                        for round in 0..200 {
                            match pool.get(&((i + round) % 6), None).await {
                                Ok(connection) => {
                                    tokio::task::yield_now().await;
                                    drop(connection);
                                }
                                Err(PoolError::Closed) => (),
                                Err(e) => panic!("{e:?}"),
                            }
                            if i == 0 && round % 20 == 0 {
                                pool.disconnect_ldb(&(round % 6)).await;
                            }
                        }
                    }));
                }
                for task in tasks {
                    task.await.unwrap();
                }
                let status = pool.status();
                assert_eq!(status.idle, status.allocated);
                assert_eq!(listed(&pool), status.idle);
            });
    }
}
