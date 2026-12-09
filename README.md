# Nile Deadpool

/!\ This is a prototype only, and NOT ready for production. /!\

Nile Deadpool is a fork of [deadpool](https://github.com/deadpool-rs/deadpool).
It adds a thin layer on top of it to handle a "meta-pool" feature using a new
`managed::MetaPool`.  This struct allows to connect to different databases in
the same server configured in that `MetaPool`, with the guarantee that a
recycled connection will be for the same database as the one requested.  The
list of databases is entirely dynamic, and it's not necessary to reserve a
fixed amount of connections on each database.

`MetaPool` keeps separate reusable pools for each `(ldb_id, rolname)` pair.
An explicit role and the configured default role (`None`) are separate identities.
The manager creates connections for that identity; recycling is only called with
the same database and role, so it never needs to switch either one.

All identities share a connection budget. Any identity can use all available
capacity. When the budget is full, the oldest available idle connection from
another identity is closed to make room. Connections in use are never reclaimed.
There is no fixed reservation per database or role, and empty groups are removed
as requests arrive. Idle connections are kept for reuse until capacity is needed;
there is no background idle expiry in this implementation.

Waiting requests take turns by database, with FIFO ordering within each database.
Roles share the database's turn instead of receiving additional scheduling priority.
Each turn reserves a reusable connection or capacity to create one, then releases
scheduling to the next database before creation or recycling runs. This orders
admission, not completion. A failed recycle rejoins the queue for another turn.
Cancellation, wait timeouts and database disconnection remove pending requests.
The wait timeout covers scheduling and capacity acquisition together; creation and
recycling use their own configured timeouts. Direct use of an ordinary `Pool`
does not participate in MetaPool's database scheduling.

Idle connections, connections being created, and checked-out connections from
removed pools all count toward the global limit. Explicitly detached connections
leave pool accounting; backend disconnection may complete asynchronously after
an object is dropped. `disconnect_ldb()` removes all roles for the database.

`MetaPool::status()` reports reserved and free global capacity, idle connections,
queued requests by database, and connection and user counts for each database/role
pair. The cumulative `reclaimed` counter counts idle connections evicted for another
identity; it excludes explicit disconnection and recycling failures. Compare its
change over time to see how often demand moves capacity between identities.
The snapshot is observational: fields can change while it is collected. Identity
rows cover registered pools, while global capacity also counts creation in progress
and connections still held from removed pools. Queue counts exclude backend work;
identity `users` includes both pending requests and checked-out objects.

Changes are also done on `managed::Pool`.  The `Manager` trait has a new
associated type:

```rust
    /// Type for the logical database identifier
    type LdbId: Sync + Send + Hash + Eq + Clone + 'static;
```

which is used in 2 of the trait functions:

```rust
    /// Creates a new instance of [`Manager::Type`].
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
```

Finally, the `managed::config::QueueMode` has a new variant:

```rust
    /// Never keep and recycle objects, destroy them immediately after use.
    None,
```

With `QueueMode::None`, connections still share the global budget but are
destroyed on return instead of retained for reuse.

## Deadpool

Deadpool is a dead simple async pool for connections and objects
of any type.

This crate provides two implementations:

- Managed pool (`deadpool::managed::Pool`)
  - Creates and recycles objects as needed
  - Useful for [database connection pools](#database-connection-pools)
  - Enabled via the `managed` feature in your `Cargo.toml`

- Unmanaged pool (`deadpool::unmanaged::Pool`)
  - All objects either need to be created by the user and added to the
    pool manually. It is also possible to create a pool from an existing
    collection of objects.
  - Enabled via the `unmanaged` feature in your `Cargo.toml`

## Features

| Feature | Description | Extra dependencies | Default |
| ------- | ----------- | ------------------ | ------- |
| `managed` | Enable managed pool implementation | - | yes |
| `unmanaged` | Enable unmanaged pool implementation | - | yes |
| `rt_tokio_1` | Enable support for [tokio](https://crates.io/crates/tokio) crate | `tokio/time` | no |
| `rt_async-std_1` | Enable support for [async-std](https://crates.io/crates/async-std) crate | `async-std` | no |
| `serde` | Enable support for deserializing pool config | `serde/derive` | no |

The runtime features (`rt_*`) are only needed if you need support for
timeouts. If you try to use timeouts without specifying a runtime at
pool creation the pool get methods will return an
`PoolError::NoRuntimeSpecified` error.

## Managed pool (aka. connection pool)

This is the obvious choice for connection pools of any kind. Deadpool already
comes with a couple of [database connection pools](#database-connection-pools)
which work out of the box.

### Example

```rust
use deadpool::managed;

#[derive(Debug)]
enum Error { Fail }

struct Computer {}

impl Computer {
    async fn get_answer(&self) -> i32 {
        42
    }
}

struct Manager {}

impl managed::Manager for Manager {
    type Type = Computer;
    type Error = Error;
    
    async fn create(&self) -> Result<Computer, Error> {
        Ok(Computer {})
    }
    
    async fn recycle(&self, _: &mut Computer, _: &managed::Metrics) -> managed::RecycleResult<Error> {
        Ok(())
    }
}

type Pool = managed::Pool<Manager>;

#[tokio::main]
async fn main() {
    let mgr = Manager {};
    let pool = Pool::builder(mgr).build().unwrap();
    let mut conn = pool.get().await.unwrap();
    let answer = conn.get_answer().await;
    assert_eq!(answer, 42);
}
```

### Database connection pools

Deadpool supports various database backends by implementing the
`deadpool::managed::Manager` trait. The following backends are
currently supported:

Backend | Crate | Latest Version |
------- | ----- | -------------- |
[bolt-client](https://crates.io/crates/bolt-client) | [deadpool-bolt](https://crates.io/crates/deadpool-bolt) | [![Latest Version](https://img.shields.io/crates/v/deadpool-bolt.svg)](https://crates.io/crates/deadpool-bolt) |
[tokio-postgres](https://crates.io/crates/tokio-postgres) | [deadpool-postgres](https://crates.io/crates/deadpool-postgres) | [![Latest Version](https://img.shields.io/crates/v/deadpool-postgres.svg)](https://crates.io/crates/deadpool-postgres) |
[lapin](https://crates.io/crates/lapin) (AMQP) | [deadpool-lapin](https://crates.io/crates/deadpool-lapin) | [![Latest Version](https://img.shields.io/crates/v/deadpool-lapin.svg)](https://crates.io/crates/deadpool-lapin) |
[redis](https://crates.io/crates/redis) | [deadpool-redis](https://crates.io/crates/deadpool-redis) | [![Latest Version](https://img.shields.io/crates/v/deadpool-redis.svg)](https://crates.io/crates/deadpool-redis) |
[async-memcached](https://crates.io/crates/async-memcached) | [deadpool-memcached](https://crates.io/crates/deadpool-memcached) | [![Latest Version](https://img.shields.io/crates/v/deadpool-memcached.svg)](https://crates.io/crates/deadpool-memcached) |
[rusqlite](https://crates.io/crates/rusqlite) | [deadpool-sqlite](https://crates.io/crates/deadpool-sqlite) | [![Latest Version](https://img.shields.io/crates/v/deadpool-sqlite.svg)](https://crates.io/crates/deadpool-sqlite) |
[diesel](https://crates.io/crates/diesel) | [deadpool-diesel](https://crates.io/crates/deadpool-diesel) | [![Latest Version](https://img.shields.io/crates/v/deadpool-diesel.svg)](https://crates.io/crates/deadpool-diesel) |
[tiberius](https://crates.io/crates/tiberius) | [deadpool-tiberius](https://crates.io/crates/deadpool-tiberius) | [![Latest Version](https://img.shields.io/crates/v/deadpool-tiberius.svg)](https://crates.io/crates/deadpool-tiberius) |
[r2d2](https://crates.io/crates/r2d2) | [deadpool-r2d2](https://crates.io/crates/deadpool-r2d2) | [![Latest Version](https://img.shields.io/crates/v/deadpool-r2d2.svg)](https://crates.io/crates/deadpool-r2d2) |
[rbatis](https://crates.io/crates/rbatis) | [rbatis](https://crates.io/crates/rbatis) | [![Latest Version](https://img.shields.io/crates/v/rbatis.svg)](https://crates.io/crates/rbatis) |

### Reasons for yet another connection pool

Deadpool is by no means the only pool implementation available. It does
things a little different and that is the main reason for it to exist:

- **Deadpool is compatible with any executor.** Objects are returned to the
  pool using the `Drop` trait. The health of those objects is checked upon
  next retrieval and not when they are returned. Deadpool never performs any
  actions in the background. This is the reason why deadpool does not need
  to spawn futures and does not rely on a background thread or task of any
  type.

- **Identical startup and runtime behaviour**. When writing long running
  application there usually should be no difference between startup and
  runtime if a database connection is temporarily not available. Nobody
  would expect an application to crash if the database becomes unavailable
  at runtime. So it should not crash on startup either. Creating the pool
  never fails and errors are only ever returned when calling `Pool::get()`.

  If you really want your application to crash on startup if objects can
  not be created on startup simply call
  `pool.get().await.expect("DB connection failed")` right after creating
  the pool.

- **Deadpool is fast.** Whenever working with locking primitives they are
  held for the shortest duration possible. When returning an object to the
  pool a single mutex is locked and when retrieving objects from the pool
  a Semaphore is used to make this Mutex as little contested as possible.

- **Deadpool is simple.** Dead simple. There is very little API surface.
  The actual code is barely 100 lines of code and lives in the two functions
  `Pool::get` and `Object::drop`.

- **Deadpool is extensible.** By using `post_create`, `pre_recycle` and
  `post_recycle` hooks you can customize object creation and recycling
  to fit your needs.

- **Deadpool provides insights.** All objects track `Metrics` and the pool
  provides a `status` method that can be used to find out details about
  the inner workings.

- **Deadpool is resizable.** You can grow and shrink the pool at runtime
  without requiring an application restart.


## Unmanaged pool

An unmanaged pool is useful when you can't write a manager for the objects
you want to pool or simply don't want to. This pool implementation is slightly
faster than the managed pool because it does not use a `Manager` trait to
`create` and `recycle` objects but leaves it up to the user.

### Unmanaged pool example

```rust
use deadpool::unmanaged::Pool;

struct Computer {}

impl Computer {
    async fn get_answer(&self) -> i32 {
        42
    }
}

#[tokio::main]
async fn main() {
    let pool = Pool::from(vec![
        Computer {},
        Computer {},
    ]);
    let s = pool.get().await.unwrap();
    assert_eq!(s.get_answer().await, 42);
}
```

## FAQ

### Why does deadpool depend on `tokio`? I thought it was runtime agnostic...

Deadpool depends on `tokio::sync::Semaphore`. This does **not** mean that
the tokio runtime or anything else of tokio is being used or will be part
of your build. You can easily check this by running the following command
in your own code base:

```shell
cargo tree --format "{p} {f}"
```

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <http://www.apache.org/licenses/LICENSE-2.0)>
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <http://opensource.org/licenses/MIT)>

at your option.
