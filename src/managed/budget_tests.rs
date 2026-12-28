use std::{
    future::{poll_fn, Future},
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    task::Poll,
    time::Duration,
};

use tokio::sync::Semaphore;

use super::{
    BuildError, Hook, HookError, Manager, MetaPool, Metrics, Object, Pool, PoolBuilder, PoolError,
    QueueMode, RecycleError, RecycleResult, Runtime, TimeoutType,
};

#[derive(Debug, Default)]
pub(super) struct TestManager {
    live: Arc<AtomicUsize>,
    created: AtomicUsize,
    fail_create: AtomicBool,
    fail_recycle: AtomicBool,
    pub(super) can_switch: AtomicBool,
    create_gate: Mutex<Option<Arc<Semaphore>>>,
    recycle_gate: Mutex<Option<Arc<Semaphore>>>,
    switch_gate: Mutex<Option<Arc<Semaphore>>>,
}

#[derive(Debug)]
pub(super) struct Connection {
    id: usize,
    db: u32,
    role: Option<String>,
    live: Arc<AtomicUsize>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        let _ = self.live.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Manager for TestManager {
    type Type = Connection;
    type Error = &'static str;
    type LdbId = u32;

    async fn create(&self, db: &u32, role: Option<&str>) -> Result<Connection, Self::Error> {
        let gate = self.create_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.acquire().await.unwrap().forget();
        }
        if self.fail_create.swap(false, Ordering::SeqCst) {
            return Err("creation failed");
        }
        let id = self.created.fetch_add(1, Ordering::SeqCst);
        let _ = self.live.fetch_add(1, Ordering::SeqCst);
        Ok(Connection {
            id,
            db: *db,
            role: role.map(str::to_owned),
            live: self.live.clone(),
        })
    }

    async fn recycle(
        &self,
        connection: &mut Connection,
        _: &Metrics,
        db: &u32,
        role: Option<&str>,
    ) -> RecycleResult<Self::Error> {
        assert_eq!(connection.db, *db, "recycle must not switch databases");
        assert_eq!(
            connection.role.as_deref(),
            role,
            "recycle must not switch roles"
        );
        let gate = self.recycle_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.acquire().await.unwrap().forget();
        }
        if self.fail_recycle.swap(false, Ordering::SeqCst) {
            Err(RecycleError::message("recycling failed"))
        } else {
            Ok(())
        }
    }

    async fn switch(
        &self,
        connection: &mut Connection,
        db: &u32,
        role: Option<&str>,
    ) -> RecycleResult<Self::Error> {
        let gate = self.switch_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.acquire().await.unwrap().forget();
        }
        if !self.can_switch.load(Ordering::SeqCst) {
            return Err(RecycleError::message("switching failed"));
        }
        connection.db = *db;
        connection.role = role.map(str::to_owned);
        Ok(())
    }
}

pub(super) fn run(future: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(future);
}

fn builder(manager: &Arc<TestManager>, budget: &Arc<Semaphore>) -> PoolBuilder<TestManager> {
    let mut builder = Pool::builder(manager.clone())
        .max_size(4)
        .runtime(Runtime::Tokio1)
        .wait_timeout(Some(Duration::ZERO));
    builder.connection_budget = Some(budget.clone());
    builder
}

pub(super) async fn assert_pending<T>(mut future: Pin<&mut impl Future<Output = T>>) {
    poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
}

fn assert_wait_timeout(result: Result<Object<TestManager>, PoolError<&'static str>>) {
    assert!(matches!(result, Err(PoolError::Timeout(TimeoutType::Wait))));
}

#[test]
fn idle_connections_keep_capacity_and_reuse_needs_no_new_permit() {
    run(async {
        let manager = Arc::new(TestManager::default());
        let budget = Arc::new(Semaphore::new(1));
        let first = builder(&manager, &budget).build().unwrap();
        let second = builder(&manager, &budget).build().unwrap();
        drop(first.get(&1, None).await.unwrap());
        assert_eq!(budget.available_permits(), 0);
        assert_wait_timeout(second.get(&2, None).await);
        drop(first.get(&1, None).await.unwrap());
        assert_eq!(manager.created.load(Ordering::SeqCst), 1);
        drop(first);
        assert_eq!(manager.live.load(Ordering::SeqCst), 0);
        assert_eq!(budget.available_permits(), 1);
        assert!(second.get(&2, None).await.is_ok());
    });
}

#[test]
fn checked_out_connections_keep_capacity_after_pool_drop() {
    run(async {
        let manager = Arc::new(TestManager::default());
        let budget = Arc::new(Semaphore::new(1));
        let first = builder(&manager, &budget).build().unwrap();
        let second = builder(&manager, &budget).build().unwrap();
        let connection = first.get(&1, None).await.unwrap();
        drop(first);
        assert_eq!(budget.available_permits(), 0);
        assert_wait_timeout(second.get(&2, None).await);
        drop(connection);
        assert_eq!(manager.live.load(Ordering::SeqCst), 0);
        assert!(second.get(&2, None).await.is_ok());
    });
}

#[test]
fn creation_failure_cancellation_and_timeout_release_capacity() {
    run(async {
        let manager = Arc::new(TestManager::default());
        let budget = Arc::new(Semaphore::new(1));
        let pool = builder(&manager, &budget)
            .create_timeout(Some(Duration::from_millis(1)))
            .build()
            .unwrap();
        manager.fail_create.store(true, Ordering::SeqCst);
        assert!(matches!(
            pool.get(&1, None).await,
            Err(PoolError::Backend(_))
        ));
        assert_eq!(budget.available_permits(), 1);

        *manager.create_gate.lock().unwrap() = Some(Arc::new(Semaphore::new(0)));
        let mut request = Box::pin(pool.get(&1, None));
        assert_pending(request.as_mut()).await;
        assert_eq!(budget.available_permits(), 0);
        drop(request);
        assert_eq!(budget.available_permits(), 1);
        assert!(matches!(
            pool.get(&1, None).await,
            Err(PoolError::Timeout(TimeoutType::Create))
        ));
        assert_eq!(budget.available_permits(), 1);
        assert_eq!(pool.status().size, 0);
        assert_eq!(pool.status().waiting, 0);
        *manager.create_gate.lock().unwrap() = None;
        assert!(pool.get(&1, None).await.is_ok());
    });
}

#[test]
fn hooks_release_capacity_on_error_and_cancellation() {
    run(async {
        let manager = Arc::new(TestManager::default());
        let budget = Arc::new(Semaphore::new(1));
        let rejected = builder(&manager, &budget)
            .post_create(Hook::sync_fn(|_, _| Err(HookError::message("rejected"))))
            .build()
            .unwrap();
        assert!(matches!(
            rejected.get(&1, None).await,
            Err(PoolError::PostCreateHook(_))
        ));
        assert_eq!(budget.available_permits(), 1);
        assert_eq!(manager.live.load(Ordering::SeqCst), 0);

        let blocked = builder(&manager, &budget)
            .post_create(Hook::async_fn(|_, _| Box::pin(std::future::pending())))
            .build()
            .unwrap();
        let mut request = Box::pin(blocked.get(&1, None));
        assert_pending(request.as_mut()).await;
        assert_eq!(budget.available_permits(), 0);
        assert_eq!(manager.live.load(Ordering::SeqCst), 1);
        drop(request);
        assert_eq!(budget.available_permits(), 1);
        assert_eq!(manager.live.load(Ordering::SeqCst), 0);
    });
}

#[test]
fn failed_recycling_releases_capacity_before_replacement() {
    run(async {
        let manager = Arc::new(TestManager::default());
        let budget = Arc::new(Semaphore::new(1));
        let pool = builder(&manager, &budget).build().unwrap();
        drop(pool.get(&1, None).await.unwrap());
        manager.fail_recycle.store(true, Ordering::SeqCst);
        let connection = pool.get(&1, None).await.unwrap();
        assert_eq!(manager.created.load(Ordering::SeqCst), 2);
        assert_eq!(manager.live.load(Ordering::SeqCst), 1);
        pool.close();
        drop(connection);
        assert_eq!(budget.available_permits(), 1);
    });
}

#[test]
fn budget_wait_respects_timeout_cancellation_and_pool_close() {
    run(async {
        let manager = Arc::new(TestManager::default());
        let budget = Arc::new(Semaphore::new(1));
        let holder = builder(&manager, &budget).build().unwrap();
        let connection = holder.get(&1, None).await.unwrap();
        let timed = builder(&manager, &budget)
            .wait_timeout(Some(Duration::from_millis(1)))
            .build()
            .unwrap();
        assert_wait_timeout(timed.get(&2, None).await);
        assert_eq!(timed.status().waiting, 0);

        let waiting = builder(&manager, &budget)
            .wait_timeout(None)
            .build()
            .unwrap();
        let mut request = Box::pin(waiting.get(&2, None));
        assert_pending(request.as_mut()).await;
        drop(request);
        assert_eq!(waiting.status().waiting, 0);
        let mut request = Box::pin(waiting.get(&2, None));
        assert_pending(request.as_mut()).await;
        waiting.close();
        assert!(matches!(request.await, Err(PoolError::Closed)));
        assert_eq!(budget.available_permits(), 0);
        holder.close();
        drop(connection);
        assert_eq!(budget.available_permits(), 1);
    });
}

#[test]
fn budget_wait_wakes_when_a_connection_is_destroyed() {
    run(async {
        let manager = Arc::new(TestManager::default());
        let budget = Arc::new(Semaphore::new(1));
        let holder = builder(&manager, &budget)
            .queue_mode(QueueMode::None)
            .build()
            .unwrap();
        let waiting = builder(&manager, &budget)
            .wait_timeout(None)
            .build()
            .unwrap();
        let connection = holder.get(&1, None).await.unwrap();
        let mut request = Box::pin(waiting.get(&2, None));
        assert_pending(request.as_mut()).await;
        drop(connection);
        assert!(request.await.is_ok());
        assert_eq!(manager.live.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn explicit_detachment_releases_capacity() {
    run(async {
        let manager = Arc::new(TestManager::default());
        let budget = Arc::new(Semaphore::new(1));
        let pool = builder(&manager, &budget).build().unwrap();
        let detached = Object::take(pool.get(&1, None).await.unwrap());
        assert_eq!(budget.available_permits(), 1);
        drop(detached);
        drop(pool.get(&1, None).await.unwrap());
        let retained = pool.retain(|_, _| false);
        assert_eq!(retained.removed.len(), 1);
        assert_eq!(budget.available_permits(), 1);
    });
}

#[test]
fn metapool_shares_budget_with_named_and_disconnected_pools() {
    run(async {
        let pool = MetaPool::<TestManager>::builder(TestManager::default())
            .max_size(10)
            .runtime(Runtime::Tokio1)
            .wait_timeout(Some(Duration::ZERO))
            .build()
            .unwrap();
        let mut old = Vec::new();
        for _ in 0..5 {
            old.push(pool.get(&1, None).await.unwrap());
        }
        pool.disconnect_ldb(&1).await;
        let mut current = Vec::new();
        for _ in 0..5 {
            current.push(pool.get(&2, None).await.unwrap());
        }
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 10);
        assert_wait_timeout(pool.get(&3, Some("reader")).await);
        drop(old.pop());
        let named = pool.get(&3, Some("reader")).await.unwrap();
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 10);
        drop(named);
        // Named connections are now retained for reuse.
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 10);
        drop(old);
        drop(current);
        drop(pool);
    });
}

#[test]
fn metapool_still_requires_a_runtime() {
    assert!(matches!(
        MetaPool::<TestManager>::builder(TestManager::default()).build(),
        Err(BuildError::NoRuntimeSpecified)
    ));
}

#[test]
fn concurrent_pools_cannot_exceed_the_shared_budget() {
    run(async {
        let manager = Arc::new(TestManager::default());
        let budget = Arc::new(Semaphore::new(3));
        let pools: Vec<_> = (0..2)
            .map(|_| {
                builder(&manager, &budget)
                    .max_size(10)
                    .wait_timeout(None)
                    .queue_mode(QueueMode::None)
                    .build()
                    .unwrap()
            })
            .collect();
        let mut tasks = Vec::new();
        for i in 0..20 {
            let pool = pools[i % 2].clone();
            let manager = manager.clone();
            tasks.push(tokio::spawn(async move {
                for _ in 0..5 {
                    let connection = pool.get(&(i as u32), None).await.unwrap();
                    tokio::task::yield_now().await;
                    assert!(manager.live.load(Ordering::SeqCst) <= 3);
                    drop(connection);
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(manager.created.load(Ordering::SeqCst), 100);
        assert_eq!(manager.live.load(Ordering::SeqCst), 0);
        assert_eq!(budget.available_permits(), 3);
    });
}

#[test]
fn budget_wait_retries_recycling_when_an_idle_connection_returns() {
    run(async {
        let manager = Arc::new(TestManager::default());
        let budget = Arc::new(Semaphore::new(1));
        let pool = builder(&manager, &budget)
            .wait_timeout(None)
            .build()
            .unwrap();
        let connection = pool.get(&1, None).await.unwrap();
        let mut request = Box::pin(pool.get(&1, None));
        assert_pending(request.as_mut()).await;
        drop(connection);
        let recycled = tokio::time::timeout(Duration::from_secs(1), request)
            .await
            .expect("returned connections must wake budget waiters")
            .unwrap();
        assert_eq!(manager.created.load(Ordering::SeqCst), 1);
        assert_eq!(Object::metrics(&recycled).recycle_count, 1);
    });
}

fn metapool(size: usize) -> MetaPool<TestManager> {
    MetaPool::builder(TestManager::default())
        .max_size(size)
        .runtime(Runtime::Tokio1)
        .wait_timeout(Some(Duration::ZERO))
        .build()
        .unwrap()
}

#[test]
fn one_identity_can_use_the_entire_budget() {
    run(async {
        let pool = metapool(12);
        let mut connections = Vec::new();
        for _ in 0..12 {
            connections.push(pool.get(&1, Some("reader")).await.unwrap());
        }
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 12);
        assert_wait_timeout(pool.get(&1, Some("reader")).await);
        assert_wait_timeout(pool.get(&2, None).await);
        drop(connections);
        let mut replacements = Vec::new();
        for _ in 0..12 {
            replacements.push(pool.get(&2, None).await.unwrap());
        }
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 12);
    });
}

#[test]
fn recycling_is_separated_by_database_and_role() {
    run(async {
        let pool = metapool(4);
        let identities = [
            (1, None),
            (1, Some("reader")),
            (1, Some("")),
            (2, Some("reader")),
        ];
        let mut ids = Vec::new();
        for (db, role) in identities {
            let connection = pool.get(&db, role).await.unwrap();
            ids.push(connection.id);
        }
        for ((db, role), id) in identities.into_iter().zip(ids) {
            let connection = pool.get(&db, role).await.unwrap();
            assert_eq!(connection.id, id);
            assert_eq!(Object::metrics(&connection).recycle_count, 1);
        }
        assert_eq!(pool.manager().created.load(Ordering::SeqCst), 4);
    });
}

#[test]
fn reclamation_uses_return_order_and_leaves_busy_connections_alone() {
    run(async {
        let pool = metapool(3);
        let oldest_created = pool.get(&1, None).await.unwrap();
        let newer_created = pool.get(&2, None).await.unwrap();
        let busy = pool.get(&3, None).await.unwrap();
        // The second connection becomes idle first, so it is the reclamation victim.
        drop(newer_created);
        let kept_id = oldest_created.id;
        drop(oldest_created);
        let replacement = pool.get(&4, Some("reader")).await.unwrap();
        let kept = pool.get(&1, None).await.unwrap();
        assert_eq!(kept.id, kept_id);
        assert_eq!(busy.db, 3);
        assert_eq!(replacement.db, 4);
        assert_eq!(pool.manager().created.load(Ordering::SeqCst), 4);
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 3);
    });
}

#[test]
fn pressure_between_roles_reclaims_idle_connections() {
    run(async {
        let pool = metapool(1);
        drop(pool.get(&1, Some("admin")).await.unwrap());
        let reader = pool.get(&1, Some("reader")).await.unwrap();
        assert_eq!(reader.role.as_deref(), Some("reader"));
        assert_eq!(pool.manager().created.load(Ordering::SeqCst), 2);
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn waiting_identity_reclaims_a_connection_returned_by_another_identity() {
    run(async {
        let pool = MetaPool::<TestManager>::builder(TestManager::default())
            .max_size(1)
            .runtime(Runtime::Tokio1)
            .build()
            .unwrap();
        let first = pool.get(&1, None).await.unwrap();
        let mut second = Box::pin(pool.get(&2, Some("reader")));
        assert_pending(second.as_mut()).await;
        drop(first);
        let second = tokio::time::timeout(Duration::from_secs(1), second)
            .await
            .expect("idle returns must wake other identities")
            .unwrap();
        assert_eq!(second.db, 2);
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn disconnect_removes_all_roles_and_closes_waiting_requests() {
    run(async {
        let pool = MetaPool::<TestManager>::builder(TestManager::default())
            .max_size(2)
            .runtime(Runtime::Tokio1)
            .build()
            .unwrap();
        let admin = pool.get(&1, Some("admin")).await.unwrap();
        let reader = pool.get(&1, Some("reader")).await.unwrap();
        let mut waiting = Box::pin(pool.get(&1, Some("reader")));
        assert_pending(waiting.as_mut()).await;
        pool.disconnect_ldb(&1).await;
        assert!(matches!(waiting.await, Err(PoolError::Closed)));
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 2);
        drop(admin);
        drop(reader);
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 0);
        drop(pool.get(&1, Some("reader")).await.unwrap());
        drop(pool.get(&1, Some("admin")).await.unwrap());
        pool.disconnect_ldb(&1).await;
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 0);
    });
}

#[test]
fn small_and_zero_capacities_respect_the_budget() {
    run(async {
        assert_wait_timeout(metapool(0).get(&1, None).await);
        for size in [1, 2] {
            let pool = metapool(size);
            let mut connections = Vec::new();
            for _ in 0..size {
                connections.push(pool.get(&1, Some("reader")).await.unwrap());
            }
            assert_wait_timeout(pool.get(&2, None).await);
            drop(connections);
            assert!(pool.get(&2, None).await.is_ok());
        }
    });
}

#[test]
fn failed_or_cancelled_requests_do_not_strand_other_identities() {
    run(async {
        let pool = MetaPool::<TestManager>::builder(TestManager::default())
            .max_size(1)
            .runtime(Runtime::Tokio1)
            .build()
            .unwrap();
        let first = pool.get(&1, None).await.unwrap();
        let mut cancelled = Box::pin(pool.get(&2, Some("reader")));
        assert_pending(cancelled.as_mut()).await;
        drop(cancelled);
        let mut next = Box::pin(pool.get(&3, None));
        assert_pending(next.as_mut()).await;
        drop(first);
        let next = tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .unwrap()
            .unwrap();
        drop(next);
        pool.manager().fail_create.store(true, Ordering::SeqCst);
        assert!(matches!(
            pool.get(&4, None).await,
            Err(PoolError::Backend(_))
        ));
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 0);
        assert!(pool.get(&5, None).await.is_ok());
    });
}

#[test]
fn metapool_wait_timeout_is_preserved_under_pressure() {
    run(async {
        let pool = MetaPool::<TestManager>::builder(TestManager::default())
            .max_size(1)
            .runtime(Runtime::Tokio1)
            .wait_timeout(Some(Duration::from_millis(5)))
            .build()
            .unwrap();
        let _first = pool.get(&1, None).await.unwrap();
        let mut waiting = Box::pin(pool.get(&2, Some("reader")));
        assert_pending(waiting.as_mut()).await;
        assert_wait_timeout(
            tokio::time::timeout(Duration::from_secs(1), waiting)
                .await
                .unwrap(),
        );
    });
}

#[test]
fn concurrent_identity_churn_keeps_connections_separate_and_bounded() {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            let pool = Arc::new(
                MetaPool::<TestManager>::builder(TestManager::default())
                    .max_size(3)
                    .runtime(Runtime::Tokio1)
                    .build()
                    .unwrap(),
            );
            let mut tasks = Vec::new();
            for i in 0..20 {
                let pool = pool.clone();
                tasks.push(tokio::spawn(async move {
                    let role = if i % 2 == 0 { None } else { Some("reader") };
                    for _ in 0..25 {
                        let connection = pool.get(&(i % 3), role).await.unwrap();
                        assert_eq!(connection.db, i % 3);
                        assert_eq!(connection.role.as_deref(), role);
                        assert!(pool.manager().live.load(Ordering::SeqCst) <= 3);
                        tokio::task::yield_now().await;
                        drop(connection);
                    }
                }));
            }
            for task in tasks {
                tokio::time::timeout(Duration::from_secs(2), task)
                    .await
                    .unwrap()
                    .unwrap();
            }
            assert!(pool.manager().live.load(Ordering::SeqCst) <= 3);
        });
}

fn waiting_metapool(size: usize) -> MetaPool<TestManager> {
    MetaPool::builder(TestManager::default())
        .max_size(size)
        .runtime(Runtime::Tokio1)
        .build()
        .unwrap()
}

#[test]
fn databases_take_turns_and_roles_share_fifo_order() {
    run(async {
        let pool = waiting_metapool(1);
        let holder = pool.get(&0, None).await.unwrap();
        let identities = [
            (1, Some("admin")),
            (1, Some("reader")),
            (1, None),
            (2, None),
            (2, Some("reader")),
            (3, None),
        ];
        let mut requests = Vec::new();
        for (db, role) in &identities {
            let mut request = Box::pin(pool.get(db, *role));
            assert_pending(request.as_mut()).await;
            requests.push(Some(request));
        }
        drop(holder);
        for index in [0, 3, 5, 1, 4, 2] {
            // Poll every other waiter first: executor polling order must not affect admission.
            for (other_index, request) in requests.iter_mut().enumerate() {
                if other_index != index {
                    if let Some(request) = request {
                        assert_pending(request.as_mut()).await;
                    }
                }
            }
            let connection =
                tokio::time::timeout(Duration::from_secs(1), requests[index].take().unwrap())
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(connection.db, identities[index].0);
            assert_eq!(connection.role.as_deref(), identities[index].1);
            drop(connection);
        }
    });
}

#[test]
fn warm_identity_cannot_bypass_another_databases_turn() {
    run(async {
        let pool = waiting_metapool(1);
        let holder = pool.get(&1, None).await.unwrap();
        let mut other = Box::pin(pool.get(&2, None));
        assert_pending(other.as_mut()).await;
        let mut same = Box::pin(pool.get(&1, None));
        assert_pending(same.as_mut()).await;
        drop(holder);
        assert_pending(same.as_mut()).await;
        drop(other.await.unwrap());
        assert!(same.await.is_ok());
    });
}

#[test]
fn cancelled_database_turn_does_not_block_other_databases() {
    run(async {
        let pool = waiting_metapool(1);
        let holder = pool.get(&0, None).await.unwrap();
        let mut cancelled = Box::pin(pool.get(&1, Some("reader")));
        assert_pending(cancelled.as_mut()).await;
        let mut next = Box::pin(pool.get(&2, None));
        assert_pending(next.as_mut()).await;
        drop(cancelled);
        drop(holder);
        assert!(tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .unwrap()
            .is_ok());
    });
}

#[test]
fn queued_requests_have_independent_wait_timeouts() {
    run(async {
        let pool = MetaPool::<TestManager>::builder(TestManager::default())
            .max_size(1)
            .runtime(Runtime::Tokio1)
            .wait_timeout(Some(Duration::from_millis(5)))
            .build()
            .unwrap();
        let holder = pool.get(&0, None).await.unwrap();
        let mut first = Box::pin(pool.get(&1, None));
        assert_pending(first.as_mut()).await;
        let mut second = Box::pin(pool.get(&2, None));
        assert_pending(second.as_mut()).await;
        // The second request must time out even while the first request is not polled.
        assert_wait_timeout(
            tokio::time::timeout(Duration::from_secs(1), second)
                .await
                .unwrap(),
        );
        assert_wait_timeout(first.await);
        drop(holder);
        assert!(pool.get(&3, None).await.is_ok());
    });
}

#[test]
fn slow_creation_does_not_hold_the_scheduler_turn() {
    run(async {
        let pool = waiting_metapool(2);
        *pool.manager().create_gate.lock().unwrap() = Some(Arc::new(Semaphore::new(0)));
        let mut slow = Box::pin(pool.get(&1, None));
        assert_pending(slow.as_mut()).await;
        *pool.manager().create_gate.lock().unwrap() = None;
        let other = tokio::time::timeout(Duration::from_secs(1), pool.get(&2, None))
            .await
            .unwrap()
            .unwrap();
        drop(slow);
        // Cancelling creation also returns its already-reserved capacity.
        let third = pool.get(&3, Some("reader")).await.unwrap();
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 2);
        drop(other);
        drop(third);
    });
}

#[test]
fn slow_recycling_does_not_hold_the_scheduler_turn() {
    run(async {
        let pool = waiting_metapool(2);
        drop(pool.get(&1, Some("reader")).await.unwrap());
        *pool.manager().recycle_gate.lock().unwrap() = Some(Arc::new(Semaphore::new(0)));
        let mut slow = Box::pin(pool.get(&1, Some("reader")));
        assert_pending(slow.as_mut()).await;
        let other = tokio::time::timeout(Duration::from_secs(1), pool.get(&2, None))
            .await
            .unwrap()
            .unwrap();
        drop(slow);
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 1);
        drop(other);
    });
}

#[test]
fn failed_recycling_takes_a_new_turn_behind_waiting_databases() {
    run(async {
        let pool = waiting_metapool(1);
        drop(pool.get(&1, None).await.unwrap());
        let gate = Arc::new(Semaphore::new(0));
        *pool.manager().recycle_gate.lock().unwrap() = Some(gate.clone());
        pool.manager().fail_recycle.store(true, Ordering::SeqCst);
        let mut retrying = Box::pin(pool.get(&1, None));
        assert_pending(retrying.as_mut()).await;
        let mut next = Box::pin(pool.get(&2, None));
        assert_pending(next.as_mut()).await;
        *pool.manager().recycle_gate.lock().unwrap() = None;
        gate.add_permits(1);
        assert_pending(retrying.as_mut()).await;
        drop(next.await.unwrap());
        assert!(retrying.await.is_ok());
    });
}

#[test]
fn disconnect_wakes_requests_waiting_for_their_scheduling_turn() {
    run(async {
        let pool = waiting_metapool(1);
        let holder = pool.get(&0, None).await.unwrap();
        let mut first = Box::pin(pool.get(&1, None));
        assert_pending(first.as_mut()).await;
        let mut disconnected = Box::pin(pool.get(&2, Some("reader")));
        assert_pending(disconnected.as_mut()).await;
        pool.disconnect_ldb(&2).await;
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), disconnected)
                .await
                .unwrap(),
            Err(PoolError::Closed)
        ));
        drop(holder);
        assert!(first.await.is_ok());
    });
}

#[test]
fn disconnect_wakes_a_request_queued_in_another_task() {
    run(async {
        let pool = Arc::new(waiting_metapool(1));
        let holder = pool.get(&0, None).await.unwrap();
        let mut first = Box::pin(pool.get(&1, None));
        assert_pending(first.as_mut()).await;
        // Only a wake-up can finish this task: nothing else polls it again.
        let queued = tokio::spawn({
            let pool = pool.clone();
            async move { pool.get(&2, None).await.map(drop) }
        });
        while pool.status().waiting < 2 {
            tokio::task::yield_now().await;
        }
        pool.disconnect_ldb(&2).await;
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), queued)
                .await
                .expect("the queued request was never woken")
                .unwrap(),
            Err(PoolError::Closed)
        ));
        drop(holder);
        assert!(first.await.is_ok());
    });
}

#[test]
fn metapool_status_tracks_identity_reuse_and_reclamation() {
    run(async {
        let pool = waiting_metapool(2);
        let empty = pool.status();
        assert_eq!(
            (empty.max_size, empty.allocated, empty.available),
            (2, 0, 2)
        );
        assert!(empty.identities.is_empty());
        let default = pool.get(&1, None).await.unwrap();
        let named = pool.get(&1, Some("reader")).await.unwrap();
        drop(default);
        let status = pool.status();
        assert_eq!((status.allocated, status.available, status.idle), (2, 0, 1));
        assert_eq!(status.identities.len(), 2);
        for identity in status.identities {
            assert_eq!(identity.ldb_id, 1);
            assert_eq!(identity.size, 1);
            if identity.rolname.is_none() {
                assert_eq!((identity.idle, identity.users), (1, 0));
            } else {
                assert_eq!(identity.rolname.as_deref(), Some("reader"));
                assert_eq!((identity.idle, identity.users), (0, 1));
            }
        }
        drop(pool.get(&1, None).await.unwrap());
        assert_eq!(pool.status().reclaimed, 0);
        let other = pool.get(&2, None).await.unwrap();
        assert_eq!(pool.status().reclaimed, 1);
        drop(named);
        drop(other);
        pool.disconnect_ldb(&1).await;
        pool.disconnect_ldb(&2).await;
        let status = pool.status();
        assert_eq!((status.allocated, status.available, status.idle), (0, 2, 0));
        assert_eq!(status.reclaimed, 1);
        assert!(status.identities.is_empty());
    });
}

#[test]
fn metapool_status_counts_creation_and_removed_pool_capacity() {
    run(async {
        let pool = waiting_metapool(1);
        *pool.manager().create_gate.lock().unwrap() = Some(Arc::new(Semaphore::new(0)));
        let mut creating = Box::pin(pool.get(&1, None));
        assert_pending(creating.as_mut()).await;
        let status = pool.status();
        assert_eq!((status.allocated, status.idle, status.waiting), (1, 0, 0));
        assert_eq!(
            (status.identities[0].size, status.identities[0].users),
            (0, 1)
        );
        drop(creating);
        assert_eq!(pool.status().allocated, 0);
        *pool.manager().create_gate.lock().unwrap() = None;
        let held = pool.get(&1, None).await.unwrap();
        pool.disconnect_ldb(&1).await;
        let status = pool.status();
        assert!(status.identities.is_empty());
        assert_eq!((status.allocated, status.available), (1, 0));
        drop(held);
        assert_eq!(pool.status().allocated, 0);
    });
}

#[test]
fn metapool_status_counts_database_queues_and_cancellation() {
    run(async {
        let pool = waiting_metapool(1);
        let held = pool.get(&0, None).await.unwrap();
        let mut a = Box::pin(pool.get(&1, None));
        let mut a_role = Box::pin(pool.get(&1, Some("reader")));
        let mut b = Box::pin(pool.get(&2, None));
        assert_pending(a.as_mut()).await;
        assert_pending(a_role.as_mut()).await;
        assert_pending(b.as_mut()).await;
        let status = pool.status();
        assert_eq!(status.waiting, 3);
        let queues: Vec<_> = status
            .database_queues
            .iter()
            .map(|q| (q.ldb_id, q.waiting))
            .collect();
        assert_eq!(queues, [(1, 2), (2, 1)]);
        assert_eq!(status.identities.iter().map(|i| i.users).sum::<usize>(), 4);
        drop(a);
        assert_eq!(pool.status().waiting, 2);
        drop(a_role);
        assert_eq!(pool.status().database_queues[0].ldb_id, 2);
        drop(b);
        assert_eq!(pool.status().waiting, 0);
        assert!(pool.status().database_queues.is_empty());
        drop(held);
    });
}

#[test]
fn metapool_status_excludes_backend_recycling_from_queues_and_evictions() {
    run(async {
        let pool = waiting_metapool(1);
        drop(pool.get(&1, None).await.unwrap());
        *pool.manager().recycle_gate.lock().unwrap() = Some(Arc::new(Semaphore::new(0)));
        let mut recycling = Box::pin(pool.get(&1, None));
        assert_pending(recycling.as_mut()).await;
        let status = pool.status();
        assert_eq!((status.allocated, status.idle, status.waiting), (1, 0, 0));
        assert_eq!(
            (status.identities[0].size, status.identities[0].users),
            (1, 1)
        );
        drop(recycling);
        assert_eq!(pool.status().allocated, 0);
        *pool.manager().recycle_gate.lock().unwrap() = None;
        drop(pool.get(&1, None).await.unwrap());
        pool.manager().fail_recycle.store(true, Ordering::SeqCst);
        drop(pool.get(&1, None).await.unwrap());
        assert_eq!(pool.status().reclaimed, 0);
    });
}

fn switching_metapool(size: usize, wait_timeout: Option<Duration>) -> MetaPool<TestManager> {
    let manager = TestManager::default();
    manager.can_switch.store(true, Ordering::SeqCst);
    MetaPool::builder(manager)
        .max_size(size)
        .runtime(Runtime::Tokio1)
        .wait_timeout(wait_timeout)
        .create_timeout(Some(Duration::from_millis(50)))
        .build()
        .unwrap()
}

#[test]
fn full_budget_switches_the_connection_idle_longest_instead_of_replacing_it() {
    run(async {
        // The first timeout never waits for capacity; the second goes through the waiting path.
        for wait_timeout in [Some(Duration::ZERO), Some(Duration::from_secs(1))] {
            let pool = switching_metapool(2, wait_timeout);
            let first = pool.get(&1, None).await.unwrap();
            let second = pool.get(&2, None).await.unwrap();
            let (first_id, second_id) = (first.id, second.id);
            let second_created = Object::metrics(&second).created;
            drop(second);
            drop(first);

            let switched = pool.get(&3, Some("reader")).await.unwrap();
            assert_eq!(switched.id, second_id);
            assert_eq!((switched.db, switched.role.as_deref()), (3, Some("reader")));
            // The connection keeps its age, so managers still retire it on time.
            assert_eq!(Object::metrics(&switched).created, second_created);
            drop(switched);

            // It now belongs to its new database and role, and the other one is untouched.
            assert_eq!(pool.get(&3, Some("reader")).await.unwrap().id, second_id);
            assert_eq!(pool.get(&1, None).await.unwrap().id, first_id);
            assert_eq!(pool.manager().created.load(Ordering::SeqCst), 2);
            let status = pool.status();
            assert_eq!((status.allocated, status.idle), (2, 2));
        }
    });
}

#[test]
fn failed_or_stuck_switch_creates_a_connection_within_the_budget() {
    run(async {
        for stuck in [false, true] {
            let pool = switching_metapool(1, Some(Duration::from_secs(1)));
            drop(pool.get(&1, None).await.unwrap());
            if stuck {
                *pool.manager().switch_gate.lock().unwrap() = Some(Arc::new(Semaphore::new(0)));
            } else {
                pool.manager().can_switch.store(false, Ordering::SeqCst);
            }
            // Creating waits until the test looks: the old connection must be gone by then.
            let create_gate = Arc::new(Semaphore::new(0));
            *pool.manager().create_gate.lock().unwrap() = Some(create_gate.clone());
            let live = pool.manager().live.clone();
            let request = pool.get(&2, None);
            let check = async {
                tokio::time::sleep(Duration::from_millis(if stuck { 75 } else { 10 })).await;
                assert_eq!(live.load(Ordering::SeqCst), 0);
                create_gate.add_permits(1);
            };
            let (created, ()) = tokio::join!(request, check);
            let created = created.unwrap();
            assert_eq!((created.id, created.db), (1, 2));
            assert_eq!(pool.status().allocated, 1);
            drop(created);
            assert_eq!(pool.status().idle, 1);
        }
    });
}

#[test]
fn cancelled_switch_closes_the_connection_and_releases_capacity() {
    run(async {
        let pool = switching_metapool(1, Some(Duration::from_secs(1)));
        drop(pool.get(&1, None).await.unwrap());
        *pool.manager().switch_gate.lock().unwrap() = Some(Arc::new(Semaphore::new(0)));
        let mut request = Box::pin(pool.get(&2, None));
        assert_pending(request.as_mut()).await;
        // The connection is open but between two databases, so neither may use it.
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 1);
        assert_eq!(pool.status().idle, 0);
        assert_eq!(pool.status().allocated, 1);
        drop(request);
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 0);
        assert_eq!(pool.status().allocated, 0);
        assert!(pool.get(&3, None).await.is_ok());
    });
}
