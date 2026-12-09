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
struct TestManager {
    live: Arc<AtomicUsize>,
    created: AtomicUsize,
    fail_create: AtomicBool,
    fail_recycle: AtomicBool,
    create_gate: Mutex<Option<Arc<Semaphore>>>,
}

#[derive(Debug)]
struct Connection {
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

    async fn create(&self, _: &u32, _: Option<&str>) -> Result<Connection, Self::Error> {
        let gate = self.create_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.acquire().await.unwrap().forget();
        }
        if self.fail_create.swap(false, Ordering::SeqCst) {
            return Err("creation failed");
        }
        let _ = self.created.fetch_add(1, Ordering::SeqCst);
        let _ = self.live.fetch_add(1, Ordering::SeqCst);
        Ok(Connection {
            live: self.live.clone(),
        })
    }

    async fn recycle(
        &self,
        _: &mut Connection,
        _: &Metrics,
        _: &u32,
        _: Option<&str>,
    ) -> RecycleResult<Self::Error> {
        if self.fail_recycle.swap(false, Ordering::SeqCst) {
            Err(RecycleError::message("recycling failed"))
        } else {
            Ok(())
        }
    }
}

fn run(future: impl Future<Output = ()>) {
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

async fn assert_pending<T>(mut future: Pin<&mut impl Future<Output = T>>) {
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
fn metapool_shares_budget_with_generic_and_disconnected_pools() {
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
        assert_eq!(pool.manager().live.load(Ordering::SeqCst), 9);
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
