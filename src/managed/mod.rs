//! Managed version of the pool.
//!
//! "Managed" means that it requires a [`Manager`] which is responsible for
//! creating and recycling objects as they are needed.
//!
//! # Example
//!
//! ```rust
//! use deadpool::managed;
//!
//! #[derive(Debug)]
//! enum Error { Fail }
//!
//! struct Computer {}
//!
//! impl Computer {
//!     async fn get_answer(&self) -> i32 {
//!         42
//!     }
//! }
//!
//! struct Manager {}
//!
//! impl managed::Manager for Manager {
//!     type Type = Computer;
//!     type Error = Error;
//!
//!     async fn create(&self) -> Result<Computer, Error> {
//!         Ok(Computer {})
//!     }
//!     async fn recycle(&self, conn: &mut Computer, _: &managed::Metrics) -> managed::RecycleResult<Error> {
//!         Ok(())
//!     }
//! }
//!
//! type Pool = managed::Pool<Manager>;
//!
//! #[tokio::main]
//! async fn main() {
//!     let mgr = Manager {};
//!     let pool = Pool::builder(mgr).max_size(16).build().unwrap();
//!     let mut conn = pool.get().await.unwrap();
//!     let answer = conn.get_answer().await;
//!     assert_eq!(answer, 42);
//! }
//! ```
//!
//! For a more complete example please see
//! [`deadpool-postgres`](https://crates.io/crates/deadpool-postgres) crate.

mod builder;
#[cfg(all(test, feature = "rt_tokio_1"))]
mod budget_tests;
mod config;
mod dropguard;
mod errors;
mod hooks;
mod metapool;
mod metrics;
mod scheduler;
pub mod reexports;

use std::{
    collections::VecDeque,
    fmt,
    future::Future,
    hash::Hash,
    marker::PhantomData,
    ops::{Deref, DerefMut},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};

#[cfg(not(target_arch = "wasm32"))]
use std::time::Instant;

use deadpool_runtime::Runtime;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, TryAcquireError};

pub use crate::Status;

use self::dropguard::DropGuard;
pub use self::{
    builder::{BuildError, PoolBuilder},
    config::{CreatePoolError, PoolConfig, QueueMode, Timeouts},
    errors::{PoolError, RecycleError, TimeoutType},
    hooks::{Hook, HookError, HookFuture, HookResult},
    metapool::{MetaPool, MetaPoolDatabaseQueueStatus, MetaPoolIdentityStatus, MetaPoolStatus},
    metrics::Metrics,
};

/// Result type of the [`Manager::recycle()`] method.
pub type RecycleResult<E> = Result<(), RecycleError<E>>;

/// Manager responsible for creating new [`Object`]s or recycling existing ones.
pub trait Manager: Sync + Send {
    /// Type of [`Object`]s that this [`Manager`] creates and recycles.
    type Type: Send;
    /// Error that this [`Manager`] can return when creating and/or recycling
    /// [`Object`]s.
    type Error: Send;
    /// Type for the logical database identifier
    type LdbId: Sync + Send + Hash + Eq + Clone + 'static;

    /// Creates a new instance of [`Manager::Type`].
    ///
    /// If `rolname` isn't `None`, then it should override the [`Pool`] default role.
    fn create(
        &self,
        ldb_id: &Self::LdbId,
        rolname: Option<&str>,
    ) -> impl Future<Output = Result<Self::Type, Self::Error>> + Send;

    /// Tries to recycle an instance of [`Manager::Type`].
    ///
    /// # Errors
    ///
    /// Returns [`Manager::Error`] if the instance couldn't be recycled.
    fn recycle(
        &self,
        obj: &mut Self::Type,
        metrics: &Metrics,
        ldb_id: &Self::LdbId,
        rolname: Option<&str>,
    ) -> impl Future<Output = RecycleResult<Self::Error>> + Send;

    /// Tries to switch an idle instance of [`Manager::Type`] to another database and role.
    ///
    /// A [`MetaPool`] whose connection budget is full calls this to hand an idle connection
    /// over to the database and role that need one, instead of closing it and creating a new
    /// one. The instance must come out as clean as a new one.
    ///
    /// # Errors
    ///
    /// Returns an error if the instance couldn't be switched. The [`MetaPool`] then drops it and
    /// creates a new one, which is what the default implementation leads to.
    fn switch(
        &self,
        _obj: &mut Self::Type,
        _ldb_id: &Self::LdbId,
        _rolname: Option<&str>,
    ) -> impl Future<Output = RecycleResult<Self::Error>> + Send {
        async { Err(RecycleError::message("switching is not supported")) }
    }

    /// Detaches an instance of [`Manager::Type`] from this [`Manager`].
    ///
    /// This method is called when using the [`Object::take()`] method for
    /// removing an [`Object`] from a [`Pool`]. If the [`Manager`] doesn't hold
    /// any references to the handed out [`Object`]s then the default
    /// implementation can be used which does nothing.
    fn detach(&self, _obj: &mut Self::Type) {}
}

/// Wrapper around the actual pooled object which implements [`Deref`],
/// [`DerefMut`] and [`Drop`] traits.
///
/// Use this object just as if it was of type `T` and upon leaving a scope the
/// [`Drop::drop()`] will take care of returning it to the pool.
#[must_use]
pub struct Object<M: Manager> {
    /// The actual object
    inner: Option<ObjectInner<M>>,

    /// Pool to return the pooled object to.
    pool: Weak<PoolInner<M>>,
}

impl<M> fmt::Debug for Object<M>
where
    M: fmt::Debug + Manager,
    M::Type: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Object")
            .field("inner", &self.inner)
            .finish()
    }
}

enum CreatePermit<M: Manager> {
    Ready(Option<OwnedSemaphorePermit>),
    /// An idle connection taken from another pool, holding its own capacity.
    Switch(ObjectInner<M>),
    Retry,
}

/// What a request reserved, before any backend work.
enum Reserved<M: Manager> {
    Idle(ObjectInner<M>),
    Switch(ObjectInner<M>),
    Create(Option<OwnedSemaphorePermit>),
}

#[derive(Debug)]
struct ConnectionPermit {
    permit: Option<OwnedSemaphorePermit>,
    availability_changed: Option<Arc<Notify>>,
}

impl Drop for ConnectionPermit {
    fn drop(&mut self) {
        drop(self.permit.take());
        if let Some(changed) = &self.availability_changed {
            changed.notify_waiters();
        }
    }
}

struct UnreadyObject<'a, M: Manager> {
    inner: Option<ObjectInner<M>>,
    pool: &'a PoolInner<M>,
}

impl<M: Manager> UnreadyObject<'_, M> {
    fn ready(mut self) -> ObjectInner<M> {
        self.inner.take().unwrap()
    }
    fn inner(&mut self) -> &mut ObjectInner<M> {
        self.inner.as_mut().unwrap()
    }
}

impl<M: Manager> Drop for UnreadyObject<'_, M> {
    fn drop(&mut self) {
        if let Some(mut inner) = self.inner.take() {
            self.pool.slots.lock().unwrap().size -= 1;
            self.pool.manager.detach(&mut inner.obj);
        }
    }
}

#[derive(Debug)]
pub(crate) struct ObjectInner<M: Manager> {
    /// Actual pooled object.
    obj: M::Type,

    /// Object metrics.
    metrics: Metrics,

    // Keep capacity reserved until the object is dropped or detached from pool management.
    // This field follows `obj` so the object is dropped before capacity is released.
    _connection_permit: ConnectionPermit,
    // Set while the connection is idle in a MetaPool.
    idle_entry: Option<metapool::IdleEntry<M>>,
}

impl<M: Manager> Object<M> {
    /// Takes this [`Object`] from its [`Pool`] permanently. This reduces the
    /// size of the [`Pool`]. The detached object no longer counts toward a
    /// [`MetaPool`] connection budget.
    #[must_use]
    pub fn take(mut this: Self) -> M::Type {
        let mut inner = this.inner.take().unwrap().obj;
        if let Some(pool) = Object::pool(&this) {
            pool.inner.detach_object(&mut inner)
        }
        inner
    }

    /// Get object statistics
    pub fn metrics(this: &Self) -> &Metrics {
        &this.inner.as_ref().unwrap().metrics
    }

    /// Returns the [`Pool`] this [`Object`] belongs to.
    ///
    /// Since [`Object`]s only hold a [`Weak`] reference to the [`Pool`] they
    /// come from, this can fail and return [`None`] instead.
    ///
    /// A [`MetaPool`] closes this [`Pool`] once it has no connections or requests left.
    pub fn pool(this: &Self) -> Option<Pool<M>> {
        this.pool.upgrade().map(|inner| Pool {
            inner,
            _wrapper: PhantomData,
        })
    }
}

impl<M: Manager> Drop for Object<M> {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            if let Some(pool) = self.pool.upgrade() {
                pool.return_object(inner)
            }
        }
    }
}

impl<M: Manager> Deref for Object<M> {
    type Target = M::Type;
    fn deref(&self) -> &M::Type {
        &self.inner.as_ref().unwrap().obj
    }
}

impl<M: Manager> DerefMut for Object<M> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner.as_mut().unwrap().obj
    }
}

impl<M: Manager> AsRef<M::Type> for Object<M> {
    fn as_ref(&self) -> &M::Type {
        self
    }
}

impl<M: Manager> AsMut<M::Type> for Object<M> {
    fn as_mut(&mut self) -> &mut M::Type {
        self
    }
}

/// Generic object and connection pool.
///
/// This struct can be cloned and transferred across thread boundaries and uses
/// reference counting for its internal state.
pub struct Pool<M: Manager, W: From<Object<M>> = Object<M>> {
    inner: Arc<PoolInner<M>>,
    _wrapper: PhantomData<fn() -> W>,
}

// Implemented manually to avoid unnecessary trait bound on `W` type parameter.
impl<M, W> fmt::Debug for Pool<M, W>
where
    M: fmt::Debug + Manager,
    M::Type: fmt::Debug,
    W: From<Object<M>>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pool")
            .field("inner", &self.inner)
            .field("wrapper", &self._wrapper)
            .finish()
    }
}

impl<M: Manager, W: From<Object<M>>> Clone for Pool<M, W> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            _wrapper: PhantomData,
        }
    }
}

impl<M: Manager, W: From<Object<M>>> Pool<M, W> {
    /// Instantiates a builder for a new [`Pool`].
    ///
    /// This is the only way to create a [`Pool`] instance.
    pub fn builder(manager: Arc<M>) -> PoolBuilder<M, W> {
        PoolBuilder::new(manager)
    }

    pub(crate) fn from_builder(builder: PoolBuilder<M, W>) -> Self {
        Self {
            inner: Arc::new(PoolInner {
                manager: builder.manager,
                slots: Mutex::new(Slots {
                    vec: VecDeque::with_capacity(if builder.coordinator.is_some() {
                        0
                    } else {
                        builder.config.max_size
                    }),
                    size: 0,
                    max_size: builder.config.max_size,
                }),
                users: AtomicUsize::new(0),
                semaphore: Semaphore::new(builder.config.max_size),
                connection_budget: builder.connection_budget,
                coordinator: builder.coordinator,
                key: builder.key,
                availability_changed: Notify::new(),
                config: builder.config,
                hooks: builder.hooks,
                runtime: builder.runtime,
            }),
            _wrapper: PhantomData,
        }
    }

    /// Retrieves an [`Object`] from this [`Pool`] or waits for one to
    /// become available.
    ///
    /// # Errors
    ///
    /// See [`PoolError`] for details.
    pub async fn get(
        &self,
        ldb_id: &M::LdbId,
        rolname: Option<&str>,
    ) -> Result<W, PoolError<M::Error>> {
        self.timeout_get(&self.timeouts(), ldb_id, rolname).await
    }

    /// Retrieves an [`Object`] from this [`Pool`] using a different `timeout`
    /// than the configured one.
    ///
    /// # Errors
    ///
    /// See [`PoolError`] for details.
    pub async fn timeout_get(
        &self,
        timeouts: &Timeouts,
        ldb_id: &M::LdbId,
        rolname: Option<&str>,
    ) -> Result<W, PoolError<M::Error>> {
        self.checkout(timeouts, ldb_id, rolname, None).await
    }

    async fn scheduled_get(
        &self,
        ldb_id: &M::LdbId,
        rolname: Option<&str>,
        request: scheduler::Request<M::LdbId>,
    ) -> Result<W, PoolError<M::Error>> {
        self.checkout(&self.timeouts(), ldb_id, rolname, Some(request))
            .await
    }

    async fn checkout(
        &self,
        timeouts: &Timeouts,
        ldb_id: &M::LdbId,
        rolname: Option<&str>,
        mut request: Option<scheduler::Request<M::LdbId>>,
    ) -> Result<W, PoolError<M::Error>> {
        // MetaPool::get() already counted its request.
        if request.is_none() {
            let _ = self.inner.users.fetch_add(1, Ordering::Relaxed);
        }
        let users_guard = DropGuard(|| {
            let _ = self.inner.users.fetch_sub(1, Ordering::Relaxed);
            if let Some(coordinator) = self.inner.coordinator.as_ref().and_then(Weak::upgrade) {
                coordinator.remove_if_empty(&self.inner);
                coordinator.availability_changed.notify_waiters();
            }
        });
        let non_blocking = timeouts.wait == Some(Duration::ZERO);

        loop {
            let reserve = async {
                if let Some(request) = &request {
                    request
                        .wait_turn::<M::Error>(&self.inner.semaphore, non_blocking)
                        .await?;
                }
                let permit = if non_blocking {
                    self.inner.semaphore.try_acquire().map_err(|e| match e {
                        TryAcquireError::Closed => PoolError::Closed,
                        TryAcquireError::NoPermits => PoolError::Timeout(TimeoutType::Wait),
                    })?
                } else {
                    self.inner
                        .semaphore
                        .acquire()
                        .await
                        .map_err(|_| PoolError::Closed)?
                };
                // One wait timeout covers scheduling, the local slot and global capacity.
                let capacity_timeouts = Timeouts {
                    wait: if non_blocking {
                        Some(Duration::ZERO)
                    } else {
                        None
                    },
                    ..*timeouts
                };
                loop {
                    let inner_obj = match self.inner.config.queue_mode {
                        QueueMode::Fifo => self.inner.slots.lock().unwrap().vec.pop_front(),
                        QueueMode::Lifo => self.inner.slots.lock().unwrap().vec.pop_back(),
                        QueueMode::None => None,
                    };
                    if let Some(mut inner_obj) = inner_obj {
                        inner_obj.idle_entry = None;
                        return Ok::<_, PoolError<M::Error>>((permit, Reserved::Idle(inner_obj)));
                    }
                    match self.acquire_connection_permit(&capacity_timeouts).await? {
                        CreatePermit::Ready(connection_permit) => {
                            return Ok((permit, Reserved::Create(connection_permit)));
                        }
                        CreatePermit::Switch(inner_obj) => {
                            return Ok((permit, Reserved::Switch(inner_obj)));
                        }
                        CreatePermit::Retry => (),
                    }
                }
            };
            let (permit, reserved) = if non_blocking {
                reserve.await?
            } else {
                apply_timeout(
                    self.inner.runtime,
                    TimeoutType::Wait,
                    timeouts.wait,
                    reserve,
                )
                .await?
            };
            if let Some(request) = &mut request {
                request.complete();
            }

            let inner_obj = match reserved {
                Reserved::Idle(inner_obj) => {
                    self.try_recycle(timeouts, inner_obj, ldb_id, rolname)
                        .await?
                }
                Reserved::Switch(inner_obj) => {
                    match self.try_switch(timeouts, inner_obj, ldb_id, rolname).await {
                        Ok(inner_obj) => Some(inner_obj),
                        Err(connection_permit) => {
                            self.try_create(timeouts, ldb_id, rolname, connection_permit)
                                .await?
                        }
                    }
                }
                Reserved::Create(connection_permit) => {
                    self.try_create(timeouts, ldb_id, rolname, connection_permit)
                        .await?
                }
            };
            if let Some(inner_obj) = inner_obj {
                users_guard.disarm();
                permit.forget();
                return Ok(Object {
                    inner: Some(inner_obj),
                    pool: Arc::downgrade(&self.inner),
                }
                .into());
            }
            // Recycling failed. Release the local reservation and take another turn.
            drop(permit);
            if let Some(request) = &mut request {
                request.requeue();
            }
        }
    }

    #[inline]
    async fn try_recycle(
        &self,
        timeouts: &Timeouts,
        inner_obj: ObjectInner<M>,
        ldb_id: &M::LdbId,
        rolname: Option<&str>,
    ) -> Result<Option<ObjectInner<M>>, PoolError<M::Error>> {
        let mut unready_obj = UnreadyObject {
            inner: Some(inner_obj),
            pool: &self.inner,
        };
        let inner = unready_obj.inner();

        // Apply pre_recycle hooks
        if let Err(_e) = self.inner.hooks.pre_recycle.apply(inner).await {
            // TODO log pre_recycle error
            return Ok(None);
        }

        if apply_timeout(
            self.inner.runtime,
            TimeoutType::Recycle,
            timeouts.recycle,
            self.inner.manager.recycle(&mut inner.obj, &inner.metrics, ldb_id, rolname),
        )
        .await
        .is_err()
        {
            return Ok(None);
        }

        // Apply post_recycle hooks
        if let Err(_e) = self.inner.hooks.post_recycle.apply(inner).await {
            // TODO log post_recycle error
            return Ok(None);
        }

        inner.metrics.recycle_count += 1;
        #[cfg(not(target_arch = "wasm32"))]
        {
            inner.metrics.recycled = Some(Instant::now());
        }

        Ok(Some(unready_obj.ready()))
    }

    // Hands an idle connection taken from another pool over to this one. On failure, closes the
    // connection and returns its capacity, for a new connection to use.
    async fn try_switch(
        &self,
        timeouts: &Timeouts,
        mut inner: ObjectInner<M>,
        ldb_id: &M::LdbId,
        rolname: Option<&str>,
    ) -> Result<ObjectInner<M>, Option<OwnedSemaphorePermit>> {
        let switched = apply_timeout(
            self.inner.runtime,
            TimeoutType::Create,
            timeouts.create,
            self.inner.manager.switch(&mut inner.obj, ldb_id, rolname),
        )
        .await;
        if switched.is_err() {
            self.inner.manager.detach(&mut inner.obj);
            let ObjectInner {
                obj,
                mut _connection_permit,
                ..
            } = inner;
            drop(obj);
            return Err(_connection_permit.permit.take());
        }
        self.inner.slots.lock().unwrap().size += 1;
        inner.metrics.recycle_count += 1;
        #[cfg(not(target_arch = "wasm32"))]
        {
            inner.metrics.recycled = Some(Instant::now());
        }
        Ok(inner)
    }

    // The shared budget counts idle objects and in-flight creation as well as checkouts.
    async fn acquire_connection_permit(
        &self,
        timeouts: &Timeouts,
    ) -> Result<CreatePermit<M>, PoolError<M::Error>> {
        let Some(budget) = &self.inner.connection_budget else {
            return Ok(CreatePermit::Ready(None));
        };
        if !self.inner.slots.lock().unwrap().vec.is_empty() {
            return Ok(CreatePermit::Retry);
        }
        let coordinator = self.inner.coordinator.as_ref().and_then(Weak::upgrade);
        if timeouts.wait == Some(Duration::ZERO) {
            if budget.available_permits() == 0 {
                if let Some(inner) = coordinator
                    .as_ref()
                    .and_then(|coordinator| coordinator.reclaim_idle(&self.inner))
                {
                    return Ok(CreatePermit::Switch(inner));
                }
            }
            return budget
                .clone()
                .try_acquire_owned()
                .map(|permit| CreatePermit::Ready(Some(permit)))
                .map_err(|e| match e {
                    TryAcquireError::Closed => PoolError::Closed,
                    TryAcquireError::NoPermits => PoolError::Timeout(TimeoutType::Wait),
                });
        }

        // Keep the same timeout and semaphore waiter across notifications from other groups.
        let shared_changed = coordinator.as_ref().map(|c| c.availability_changed.clone());
        let shared_changed = shared_changed
            .as_deref()
            .unwrap_or(&self.inner.availability_changed);
        let mut shared_notification = Box::pin(shared_changed.notified());
        let mut changed = Box::pin(self.inner.availability_changed.notified());
        let mut acquire = Box::pin(budget.clone().acquire_owned());
        apply_timeout(
            self.inner.runtime,
            TimeoutType::Wait,
            timeouts.wait,
            std::future::poll_fn(|cx| {
                while changed.as_mut().poll(cx).is_ready() {
                    changed.set(self.inner.availability_changed.notified());
                }
                while shared_notification.as_mut().poll(cx).is_ready() {
                    shared_notification.set(shared_changed.notified());
                }
                if self.inner.semaphore.is_closed() {
                    return std::task::Poll::Ready(Err(PoolError::Closed));
                }
                if !self.inner.slots.lock().unwrap().vec.is_empty() {
                    return std::task::Poll::Ready(Ok(CreatePermit::Retry));
                }
                let result = acquire.as_mut().poll(cx);
                if result.is_pending() {
                    if let Some(inner) = coordinator
                        .as_ref()
                        .and_then(|coordinator| coordinator.reclaim_idle(&self.inner))
                    {
                        return std::task::Poll::Ready(Ok(CreatePermit::Switch(inner)));
                    }
                }
                result.map(|result| {
                    result
                        .map(|permit| CreatePermit::Ready(Some(permit)))
                        .map_err(|_| PoolError::Closed)
                })
            }),
        )
        .await
    }

    #[inline]
    async fn try_create(
        &self,
        timeouts: &Timeouts,
        ldb_id: &M::LdbId,
        rolname: Option<&str>,
        connection_permit: Option<OwnedSemaphorePermit>,
    ) -> Result<Option<ObjectInner<M>>, PoolError<M::Error>> {
        let mut unready_obj = UnreadyObject {
            inner: Some(ObjectInner {
                obj: apply_timeout(
                    self.inner.runtime,
                    TimeoutType::Create,
                    timeouts.create,
                    self.inner.manager.create(ldb_id, rolname),
                )
                .await?,
                metrics: Metrics::default(),
                _connection_permit: ConnectionPermit {
                    permit: connection_permit,
                    availability_changed: self
                        .inner
                        .coordinator
                        .as_ref()
                        .and_then(Weak::upgrade)
                        .map(|coordinator| coordinator.availability_changed.clone()),
                },
                idle_entry: None,
            }),
            pool: &self.inner,
        };

        self.inner.slots.lock().unwrap().size += 1;

        // Apply post_create hooks
        if let Err(e) = self
            .inner
            .hooks
            .post_create
            .apply(unready_obj.inner())
            .await
        {
            return Err(PoolError::PostCreateHook(e));
        }

        Ok(Some(unready_obj.ready()))
    }

    /**
     * Resize the pool. This change the `max_size` of the pool dropping
     * excess objects and/or making space for new ones.
     *
     * If the pool is closed this method does nothing. The [`Pool::status`] method
     * always reports a `max_size` of 0 for closed pools.
     */
    pub fn resize(&self, max_size: usize) {
        if self.inner.semaphore.is_closed() {
            return;
        }
        let mut slots = self.inner.slots.lock().unwrap();
        let old_max_size = slots.max_size;
        slots.max_size = max_size;
        // shrink pool
        if max_size < old_max_size {
            while slots.size > slots.max_size {
                if let Ok(permit) = self.inner.semaphore.try_acquire() {
                    permit.forget();
                    if slots.vec.pop_front().is_some() {
                        slots.size -= 1;
                    }
                } else {
                    break;
                }
            }
            // Create a new VecDeque with a smaller capacity
            let mut vec = VecDeque::with_capacity(max_size);
            for obj in slots.vec.drain(..) {
                vec.push_back(obj);
            }
            slots.vec = vec;
        }
        // grow pool
        if max_size > old_max_size {
            let additional = slots.max_size - old_max_size;
            slots.vec.reserve_exact(additional);
            self.inner.semaphore.add_permits(additional);
        }
        drop(slots);
        self.inner.remove_if_empty();
    }

    /// Retains only the objects specified by the given function.
    ///
    /// Removed objects no longer count toward a [`MetaPool`] connection budget.
    ///
    /// This function is typically used to remove objects from
    /// the pool based on their current state or metrics.
    ///
    /// **Caution:** This function blocks the entire pool while
    /// it is running. Therefore the given function should not
    /// block.
    ///
    /// The following example starts a background task that
    /// runs every 30 seconds and removes objects from the pool
    /// that haven't been used for more than one minute.
    ///
    /// ```rust,ignore
    /// let interval = Duration::from_secs(30);
    /// let max_age = Duration::from_secs(60);
    /// tokio::spawn(async move {
    ///     loop {
    ///         tokio::time::sleep(interval).await;
    ///         pool.retain(|_, metrics| metrics.last_used() < max_age);
    ///     }
    /// });
    /// ```
    pub fn retain(
        &self,
        mut predicate: impl FnMut(&M::Type, Metrics) -> bool,
    ) -> RetainResult<M::Type> {
        let mut removed = Vec::with_capacity(self.status().size);
        let mut guard = self.inner.slots.lock().unwrap();
        let mut i = 0;
        // This code can be simplified once `Vec::extract_if` lands in stable Rust.
        // https://doc.rust-lang.org/std/vec/struct.Vec.html#method.extract_if
        while i < guard.vec.len() {
            let obj = &mut guard.vec[i];
            if predicate(&mut obj.obj, obj.metrics) {
                i += 1;
            } else {
                let mut obj = guard.vec.remove(i).unwrap();
                self.manager().detach(&mut obj.obj);
                removed.push(obj.obj);
            }
        }
        guard.size -= removed.len();
        drop(guard);
        self.inner.remove_if_empty();
        RetainResult {
            retained: i,
            removed,
        }
    }

    /// Get current timeout configuration
    pub fn timeouts(&self) -> Timeouts {
        self.inner.config.timeouts
    }

    /// Closes this [`Pool`].
    ///
    /// All current and future tasks waiting for [`Object`]s will return
    /// [`PoolError::Closed`] immediately.
    ///
    /// This operation resizes the pool to 0.
    pub fn close(&self) {
        self.resize(0);
        self.inner.semaphore.close();
        self.inner.availability_changed.notify_waiters();
        if let Some(coordinator) = self.inner.coordinator.as_ref().and_then(Weak::upgrade) {
            coordinator.availability_changed.notify_waiters();
            coordinator.scheduler.wake_all();
        }
    }

    /// Indicates whether this [`Pool`] has been closed.
    pub fn is_closed(&self) -> bool {
        self.inner.semaphore.is_closed()
    }

    /// Retrieves [`Status`] of this [`Pool`].
    #[must_use]
    pub fn status(&self) -> Status {
        let slots = self.inner.slots.lock().unwrap();
        let users = self.inner.users.load(Ordering::Relaxed);
        let (available, waiting) = if users < slots.size {
            (slots.size - users, 0)
        } else {
            (0, users - slots.size)
        };
        Status {
            max_size: slots.max_size,
            size: slots.size,
            available,
            waiting,
        }
    }

    /// Returns [`Manager`] of this [`Pool`].
    #[must_use]
    pub fn manager(&self) -> &M {
        &self.inner.manager
    }
}

struct PoolInner<M: Manager> {
    manager: Arc<M>,
    slots: Mutex<Slots<ObjectInner<M>>>,
    /// Number of available [`Object`]s in the [`Pool`]. If there are no
    /// [`Object`]s in the [`Pool`] this number can become negative and store
    /// the number of [`Future`]s waiting for an [`Object`].
    users: AtomicUsize,
    semaphore: Semaphore,
    connection_budget: Option<Arc<Semaphore>>,
    coordinator: Option<Weak<metapool::MetaPoolInner<M>>>,
    // The database and role this pool is registered under in its MetaPool.
    key: Option<metapool::PoolKey<M::LdbId>>,
    availability_changed: Notify,
    config: PoolConfig,
    runtime: Option<Runtime>,
    hooks: hooks::Hooks<M>,
}

#[derive(Debug)]
struct Slots<T> {
    vec: VecDeque<T>,
    size: usize,
    max_size: usize,
}

// Implemented manually to avoid unnecessary trait bound on the struct.
impl<M> fmt::Debug for PoolInner<M>
where
    M: fmt::Debug + Manager,
    M::Type: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PoolInner")
            .field("manager", &self.manager)
            .field("slots", &self.slots)
            .field("used", &self.users)
            .field("semaphore", &self.semaphore)
            .field("config", &self.config)
            .field("runtime", &self.runtime)
            .field("hooks", &self.hooks)
            .finish()
    }
}

impl<M: Manager> PoolInner<M> {
    fn remove_if_empty(&self) {
        if let Some(coordinator) = self.coordinator.as_ref().and_then(Weak::upgrade) {
            coordinator.remove_if_empty(self);
        }
    }

    // The connection leaves this pool but keeps its capacity, for the pool that takes it.
    fn reclaim_idle(&self, sequence: u64) -> Option<ObjectInner<M>> {
        let mut slots = self.slots.lock().unwrap();
        let oldest = slots.vec.front()?.idle_entry.as_ref()?;
        if oldest.sequence != sequence {
            return None;
        }
        let permit = self.semaphore.try_acquire().ok()?;
        let mut inner = slots.vec.pop_front().unwrap();
        inner.idle_entry = None;
        slots.size -= 1;
        let empty = slots.size == 0;
        drop(slots);
        drop(permit);
        if empty {
            self.remove_if_empty();
        }
        Some(inner)
    }

    fn return_object(self: &Arc<Self>, mut inner: ObjectInner<M>) {
        let _ = self.users.fetch_sub(1, Ordering::Relaxed);
        let mut slots = self.slots.lock().unwrap();
        if self.config.queue_mode == QueueMode::None {
            // Do not restore capacity removed by a resize.
            let add_permits = slots.size <= slots.max_size;
            slots.size -= 1;
            drop(slots);
            self.manager.detach(&mut inner.obj);
            if add_permits {
                self.semaphore.add_permits(1);
            }
            self.remove_if_empty();
        } else if slots.size <= slots.max_size {
            let coordinator = self.coordinator.as_ref().and_then(Weak::upgrade);
            if let Some(coordinator) = &coordinator {
                inner.idle_entry = Some(coordinator.idle.add(self));
            }
            slots.vec.push_back(inner);
            drop(slots);
            self.semaphore.add_permits(1);
            // A request waiting for global capacity can reuse this object instead.
            self.availability_changed.notify_waiters();
            if let Some(coordinator) = coordinator {
                coordinator.availability_changed.notify_waiters();
            }
        } else {
            slots.size -= 1;
            drop(slots);
            self.manager.detach(&mut inner.obj);
            self.remove_if_empty();
        }
    }
    fn detach_object(&self, obj: &mut M::Type) {
        let _ = self.users.fetch_sub(1, Ordering::Relaxed);
        let mut slots = self.slots.lock().unwrap();
        let add_permits = slots.size <= slots.max_size;
        slots.size -= 1;
        drop(slots);
        if add_permits {
            self.semaphore.add_permits(1);
        }
        self.manager.detach(obj);
        self.remove_if_empty();
    }
}

async fn apply_timeout<O, E>(
    runtime: Option<Runtime>,
    timeout_type: TimeoutType,
    duration: Option<Duration>,
    future: impl Future<Output = Result<O, impl Into<PoolError<E>>>>,
) -> Result<O, PoolError<E>> {
    match (runtime, duration) {
        (_, None) => future.await.map_err(Into::into),
        (Some(runtime), Some(duration)) => runtime
            .timeout(duration, future)
            .await
            .ok_or(PoolError::Timeout(timeout_type))?
            .map_err(Into::into),
        (None, Some(_)) => Err(PoolError::NoRuntimeSpecified),
    }
}

#[derive(Debug)]
/// This is the result returned by `Pool::retain`
pub struct RetainResult<T> {
    /// Number of retained objects
    pub retained: usize,
    /// Objects that were removed from the pool
    pub removed: Vec<T>,
}

impl<T> Default for RetainResult<T> {
    fn default() -> Self {
        Self {
            retained: Default::default(),
            removed: Default::default(),
        }
    }
}
