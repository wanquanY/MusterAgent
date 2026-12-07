use std::str::FromStr as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use musteragent_telemetry::{
    DbCommitKind, DbCommitTelemetry, DbTransactionPhase, DbTransactionResult,
};
use sha2::{Digest as _, Sha256};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Connection as _, PgPool, Row as _};
use thiserror::Error;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

pub const DEFAULT_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(300);
pub const DEFAULT_MAX_LIFETIME: Duration = Duration::from_secs(1_800);
pub const DEFAULT_STATEMENT_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_LOCK_TIMEOUT: Duration = Duration::from_secs(5);
pub const DEFAULT_IDLE_IN_TRANSACTION_TIMEOUT: Duration = Duration::from_secs(15);
pub const DEFAULT_POOL_OBSERVATION_INTERVAL: Duration = Duration::from_secs(15);
/// A connection that answered this recently is lent without a liveness probe.
///
/// SQLx probes every idle connection it lends, and the probe is a full round
/// trip. One model step borrows the pool hundreds of times, so it paid
/// hundreds of round trips to learn that a connection that answered a moment
/// ago still answers. Only a connection idle for at least this long is probed.
/// One that dies inside the window fails its borrower's first statement, the
/// same way a connection that dies right after a probe always has.
pub const LIVENESS_PROBE_AFTER_IDLE: Duration = Duration::from_secs(1);
/// Prepared statements kept per pooled connection.
///
/// SQLx defaults to 100, while one Runtime process issues ~250 distinct
/// statements (up to ~175 on a single connection), causing constant eviction
/// and extra round trips to re-prepare statements. 384 holds the full working
/// set with headroom.
pub const PREPARED_STATEMENT_CACHE_CAPACITY: usize = 384;
/// Planning policy every governed connection sets in its session.
///
/// PostgreSQL switches a named prepared statement to a cached generic plan
/// after five executions when the generic plan's estimate looks no worse.
/// For the Runtime's tenant- and conversation-scoped statements that estimate
/// is blind to the bound values, so latency ends up depending on a
/// connection's statement history. Every governed connection plans each
/// execution with its own parameters; parsing stays cached in the prepared
/// statement.
pub const PLAN_CACHE_MODE: &str = "force_custom_plan";
/// A governed transaction that waited this long for a connection is logged
/// with `db.acquire_us`: the pool was saturated, not the database slow.
pub const SLOW_ACQUIRE_WAIT: Duration = Duration::from_millis(20);
const POSTGRES_APPLICATION_NAME_MAX_BYTES: usize = 63;
const POSTGRES_APPLICATION_NAME_HASH_BYTES: usize = 16;

trait PostgresTransactionObserver: Send + Sync {
    fn observe(
        &self,
        kind: DbCommitKind,
        phase: DbTransactionPhase,
        result: DbTransactionResult,
        duration: Duration,
    );
}

struct MachineTransactionObserver {
    telemetry: DbCommitTelemetry,
}

impl PostgresTransactionObserver for MachineTransactionObserver {
    fn observe(
        &self,
        kind: DbCommitKind,
        phase: DbTransactionPhase,
        result: DbTransactionResult,
        duration: Duration,
    ) {
        self.telemetry
            .observe_transaction(kind, phase, result, duration);
    }
}

struct TracingTransactionObserver;

impl PostgresTransactionObserver for TracingTransactionObserver {
    fn observe(
        &self,
        kind: DbCommitKind,
        phase: DbTransactionPhase,
        result: DbTransactionResult,
        duration: Duration,
    ) {
        tracing::trace!(
            database.backend = "postgresql",
            transaction.kind = kind.as_str(),
            transaction.phase = phase.as_str(),
            transaction.result = result.as_str(),
            transaction.duration_micros = duration.as_micros(),
            "governed PostgreSQL transaction phase"
        );
    }
}

/// Which work a governed pool serves.
///
/// A process whose background work would otherwise compete with its
/// foreground work for a handful of connections gives it a pool of its own:
/// the Worker's request pool serves foreground claims, gates and heartbeats,
/// while its maintenance pool serves background loops.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash)]
pub enum PostgresPoolClass {
    Request,
    Maintenance,
}

impl PostgresPoolClass {
    /// The closed `db.pool` log value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::Maintenance => "maintenance",
        }
    }
}

/// Cumulative wait of the governed transactions of one pool for a connection.
///
/// Measured where the transaction kernel takes the connection, so it covers
/// every governed Unit of Work; an autocommit statement executed directly on
/// [`PostgresDatabaseRuntime::pool`] borrows inside the driver and is not
/// counted.
#[derive(Debug, Copy, Clone, Default, Eq, PartialEq)]
pub struct PostgresAcquireWait {
    pub acquisitions: u64,
    pub total_us: u64,
    pub max_us: u64,
}

#[derive(Debug, Default)]
struct AcquireWaitMeter {
    acquisitions: AtomicU64,
    total_us: AtomicU64,
    max_us: AtomicU64,
}

impl AcquireWaitMeter {
    fn record(&self, waited_us: u64) {
        self.acquisitions.fetch_add(1, Ordering::Relaxed);
        self.total_us.fetch_add(waited_us, Ordering::Relaxed);
        self.max_us.fetch_max(waited_us, Ordering::Relaxed);
    }

    fn snapshot(&self) -> PostgresAcquireWait {
        PostgresAcquireWait {
            acquisitions: self.acquisitions.load(Ordering::Relaxed),
            total_us: self.total_us.load(Ordering::Relaxed),
            max_us: self.max_us.load(Ordering::Relaxed),
        }
    }
}

/// Cloneable owner of one governed PostgreSQL pool and its transaction policy.
///
/// Production composition constructs this value with machine telemetry. Tests
/// and local fixtures that start from an isolated SQLx pool still receive the
/// same deadline and tracing contract through [`Self::from_pool`]. Stores may
/// expose the underlying pool only for query execution; transaction creation
/// remains owned by the transaction kernel. A process with a maintenance pool
/// holds two values, one per [`PostgresPoolClass`], built from the same
/// [`PostgresPoolConfig`] identity.
#[derive(Clone)]
pub struct PostgresDatabaseRuntime {
    pool: PgPool,
    class: PostgresPoolClass,
    acquire_wait: Arc<AcquireWaitMeter>,
    observer: Arc<dyn PostgresTransactionObserver>,
    statement_timeout: Duration,
    lock_timeout: Duration,
}

impl std::fmt::Debug for PostgresDatabaseRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PostgresDatabaseRuntime")
            .field("pool", &"[REDACTED]")
            .field("class", &self.class)
            .field("statement_timeout", &self.statement_timeout)
            .field("lock_timeout", &self.lock_timeout)
            .finish_non_exhaustive()
    }
}

impl PostgresDatabaseRuntime {
    /// A request-class Runtime over a fixture pool.
    #[must_use]
    pub fn from_pool(pool: PgPool) -> Self {
        Self::from_pool_as(pool, PostgresPoolClass::Request)
    }

    /// A Runtime of `class` over a fixture pool, for tests that compose a
    /// process with separate request and maintenance pools.
    #[must_use]
    pub fn from_pool_as(pool: PgPool, class: PostgresPoolClass) -> Self {
        Self {
            pool,
            class,
            acquire_wait: Arc::default(),
            observer: Arc::new(TracingTransactionObserver),
            statement_timeout: DEFAULT_STATEMENT_TIMEOUT,
            lock_timeout: DEFAULT_LOCK_TIMEOUT,
        }
    }

    fn observed(
        pool: PgPool,
        class: PostgresPoolClass,
        telemetry: DbCommitTelemetry,
        statement_timeout: Duration,
        lock_timeout: Duration,
    ) -> Self {
        Self {
            pool,
            class,
            acquire_wait: Arc::default(),
            observer: Arc::new(MachineTransactionObserver { telemetry }),
            statement_timeout,
            lock_timeout,
        }
    }

    #[must_use]
    pub const fn pool(&self) -> &PgPool {
        &self.pool
    }

    #[must_use]
    pub const fn class(&self) -> PostgresPoolClass {
        self.class
    }

    /// The pool's connection ceiling, the bound for fanning reads out over it.
    #[must_use]
    pub fn max_connections(&self) -> u32 {
        self.pool.options().get_max_connections()
    }

    /// Wait for connections since this Runtime was built (shared by clones).
    #[must_use]
    pub fn acquire_wait(&self) -> PostgresAcquireWait {
        self.acquire_wait.snapshot()
    }

    /// Records how long a governed transaction waited for its connection.
    pub(crate) fn record_acquire(&self, kind: DbCommitKind, waited: Duration) {
        let waited_us = u64::try_from(waited.as_micros()).unwrap_or(u64::MAX);
        self.acquire_wait.record(waited_us);
        if waited >= SLOW_ACQUIRE_WAIT {
            tracing::info!(
                db.pool = self.class.as_str(),
                commit.kind = kind.as_str(),
                db.acquire_us = waited_us,
                "PostgreSQL connection acquisition waited"
            );
        }
    }

    #[must_use]
    pub(crate) fn transaction_deadline(&self) -> tokio::time::Instant {
        tokio::time::Instant::now() + self.statement_timeout
    }

    #[must_use]
    pub(crate) const fn statement_timeout(&self) -> Duration {
        self.statement_timeout
    }

    #[must_use]
    pub(crate) const fn lock_timeout(&self) -> Duration {
        self.lock_timeout
    }

    pub(crate) fn observe_transaction(
        &self,
        kind: DbCommitKind,
        phase: DbTransactionPhase,
        result: DbTransactionResult,
        duration: Duration,
    ) {
        self.observer.observe(kind, phase, result, duration);
    }

    /// Opens a non-replayable read-write Unit of Work under the Runtime's
    /// mandatory deadline, timeout and telemetry contract.
    pub async fn write_unit_of_work(
        &self,
        kind: DbCommitKind,
    ) -> Result<crate::GovernedPostgresTransaction<'static>, crate::PostgresTransactionError> {
        crate::begin_transaction(
            self,
            crate::PostgresTransactionPolicy::single_attempt(
                self,
                kind,
                crate::PostgresTransactionAccess::ReadWrite,
            ),
        )
        .await
    }

    /// Opens a non-replayable read-only Unit of Work under the same kernel.
    pub async fn read_unit_of_work(
        &self,
        kind: DbCommitKind,
        isolation: crate::PostgresTransactionIsolation,
    ) -> Result<crate::GovernedPostgresTransaction<'static>, crate::PostgresTransactionError> {
        crate::begin_transaction(
            self,
            crate::PostgresTransactionPolicy::single_attempt(
                self,
                kind,
                crate::PostgresTransactionAccess::ReadOnly,
            )
            .with_isolation(isolation),
        )
        .await
    }
}

impl From<PgPool> for PostgresDatabaseRuntime {
    fn from(pool: PgPool) -> Self {
        Self::from_pool(pool)
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct PostgresPoolSnapshot {
    pub used: u32,
    pub idle: u32,
    pub max: u32,
}

impl PostgresPoolSnapshot {
    #[must_use]
    pub fn capture(pool: &PgPool) -> Self {
        let size = pool.size();
        let idle = u32::try_from(pool.num_idle()).unwrap_or(u32::MAX).min(size);
        Self {
            used: size.saturating_sub(idle),
            idle,
            max: pool.options().get_max_connections(),
        }
    }
}

/// Samples SQLx's in-process pool authority at a fixed cadence. The observer
/// is synchronous by design: exporting metrics must never occupy a database
/// connection or delay pool acquisition.
pub async fn observe_postgres_pool<Observer>(
    pool: PgPool,
    cancellation: CancellationToken,
    observer: Observer,
) where
    Observer: Fn(PostgresPoolSnapshot) + Send + Sync + 'static,
{
    let mut ticks = tokio::time::interval(DEFAULT_POOL_OBSERVATION_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            () = cancellation.cancelled() => break,
            _ = ticks.tick() => observer(PostgresPoolSnapshot::capture(&pool)),
        }
    }
}

/// Closed, validated configuration for one Runtime-owned PostgreSQL pool.
///
/// Application composition roots may select values, but they cannot construct
/// SQLx pools directly. This keeps connection identity, lifecycle, session
/// timeouts and planning policy identical across API, Worker and Projector
/// processes and across a process's request and maintenance pools.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PostgresPoolConfig {
    service: String,
    instance: String,
    class: PostgresPoolClass,
    application_name: String,
    min_connections: u32,
    max_connections: u32,
    acquire_timeout: Duration,
    idle_timeout: Duration,
    max_lifetime: Duration,
    statement_timeout: Duration,
    lock_timeout: Duration,
    idle_in_transaction_timeout: Duration,
}

impl PostgresPoolConfig {
    pub fn standard(
        service: &str,
        instance: &str,
        max_connections: u32,
    ) -> Result<Self, PostgresPoolConfigError> {
        Self::new(
            service,
            instance,
            1,
            max_connections,
            PostgresTimeouts::default(),
        )
    }

    /// A request-class pool.
    pub fn new(
        service: &str,
        instance: &str,
        min_connections: u32,
        max_connections: u32,
        timeouts: PostgresTimeouts,
    ) -> Result<Self, PostgresPoolConfigError> {
        Self::with_class(
            service,
            instance,
            PostgresPoolClass::Request,
            min_connections,
            max_connections,
            timeouts,
        )
    }

    /// The maintenance pool of the same process: the same identity, timeouts
    /// and planning policy, `max_connections` of its own and an
    /// `application_name` that names the class
    /// (`musteragent-runtime/{service}-maintenance/{instance}`).
    pub fn maintenance(&self, max_connections: u32) -> Result<Self, PostgresPoolConfigError> {
        Self::with_class(
            &self.service,
            &self.instance,
            PostgresPoolClass::Maintenance,
            1,
            max_connections,
            self.timeouts(),
        )
    }

    fn with_class(
        service: &str,
        instance: &str,
        class: PostgresPoolClass,
        min_connections: u32,
        max_connections: u32,
        timeouts: PostgresTimeouts,
    ) -> Result<Self, PostgresPoolConfigError> {
        validate_identity(service, "service")?;
        validate_identity(instance, "instance")?;
        if min_connections == 0 || max_connections == 0 || min_connections > max_connections {
            return Err(PostgresPoolConfigError::InvalidConnectionBounds);
        }
        timeouts.validate()?;
        let application_name = match class {
            PostgresPoolClass::Request => postgres_application_name(service, instance),
            PostgresPoolClass::Maintenance => {
                postgres_application_name(&format!("{service}-maintenance"), instance)
            }
        };
        Ok(Self {
            service: service.to_owned(),
            instance: instance.to_owned(),
            class,
            application_name,
            min_connections,
            max_connections,
            acquire_timeout: timeouts.acquire,
            idle_timeout: timeouts.idle,
            max_lifetime: timeouts.max_lifetime,
            statement_timeout: timeouts.statement,
            lock_timeout: timeouts.lock,
            idle_in_transaction_timeout: timeouts.idle_in_transaction,
        })
    }

    #[must_use]
    pub fn application_name(&self) -> &str {
        &self.application_name
    }

    #[must_use]
    pub const fn max_connections(&self) -> u32 {
        self.max_connections
    }

    #[must_use]
    pub const fn class(&self) -> PostgresPoolClass {
        self.class
    }

    const fn timeouts(&self) -> PostgresTimeouts {
        PostgresTimeouts {
            acquire: self.acquire_timeout,
            idle: self.idle_timeout,
            max_lifetime: self.max_lifetime,
            statement: self.statement_timeout,
            lock: self.lock_timeout,
            idle_in_transaction: self.idle_in_transaction_timeout,
        }
    }

    pub async fn connect_runtime(
        &self,
        database_url: &str,
        telemetry: DbCommitTelemetry,
    ) -> Result<PostgresDatabaseRuntime, sqlx::Error> {
        let pool = self.connect_pool(database_url).await?;
        Ok(PostgresDatabaseRuntime::observed(
            pool,
            self.class,
            telemetry,
            self.statement_timeout,
            self.lock_timeout,
        ))
    }

    async fn connect_pool(&self, database_url: &str) -> Result<PgPool, sqlx::Error> {
        let options = PgConnectOptions::from_str(database_url)?
            .application_name(&self.application_name)
            .statement_cache_capacity(PREPARED_STATEMENT_CACHE_CAPACITY);
        let statement_timeout = postgres_duration(self.statement_timeout);
        let lock_timeout = postgres_duration(self.lock_timeout);
        let idle_in_transaction_timeout = postgres_duration(self.idle_in_transaction_timeout);
        let expected_application_name = self.application_name.clone();
        let class = self.class;
        let pool = PgPoolOptions::new()
            .min_connections(self.min_connections)
            .max_connections(self.max_connections)
            .acquire_timeout(self.acquire_timeout)
            .idle_timeout(Some(self.idle_timeout))
            .max_lifetime(Some(self.max_lifetime))
            .test_before_acquire(false)
            // Every borrow passes through exactly one of the two callbacks, in
            // the borrowing task: an idle connection through `before_acquire`,
            // a new one through `after_connect`. Lock-scope observation (test
            // builds) uses that to see a second connection under a lock.
            .before_acquire(move |connection, metadata| {
                crate::lock_scope::connection_acquired(class);
                Box::pin(async move {
                    if metadata.idle_for >= LIVENESS_PROBE_AFTER_IDLE {
                        // An error closes this connection and lends another.
                        connection.ping().await?;
                    }
                    Ok(true)
                })
            })
            .after_connect(move |connection, _metadata| {
                crate::lock_scope::connection_acquired(class);
                let statement_timeout = statement_timeout.clone();
                let lock_timeout = lock_timeout.clone();
                let idle_in_transaction_timeout = idle_in_transaction_timeout.clone();
                let expected_application_name = expected_application_name.clone();
                Box::pin(async move {
                    // One round trip binds the whole session policy.
                    let row = sqlx::query(
                        "SELECT set_config('statement_timeout', $1, false) AS statement_timeout,
                                set_config('lock_timeout', $2, false) AS lock_timeout,
                                set_config('idle_in_transaction_session_timeout', $3, false)
                                    AS idle_in_transaction_timeout,
                                set_config('plan_cache_mode', $4, false) AS plan_cache_mode,
                                current_setting('application_name') AS application_name",
                    )
                    .bind(&statement_timeout)
                    .bind(&lock_timeout)
                    .bind(&idle_in_transaction_timeout)
                    .bind(PLAN_CACHE_MODE)
                    .fetch_one(&mut *connection)
                    .await?;
                    if row.try_get::<String, _>("application_name")? != expected_application_name {
                        return Err(sqlx::Error::Protocol(
                            "PostgreSQL application_name initialization drift".to_owned(),
                        ));
                    }
                    if row.try_get::<String, _>("plan_cache_mode")? != PLAN_CACHE_MODE {
                        return Err(sqlx::Error::Protocol(
                            "PostgreSQL plan_cache_mode initialization drift".to_owned(),
                        ));
                    }
                    Ok(())
                })
            })
            .connect_with(options)
            .await?;
        Ok(pool)
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct PostgresTimeouts {
    pub acquire: Duration,
    pub idle: Duration,
    pub max_lifetime: Duration,
    pub statement: Duration,
    pub lock: Duration,
    pub idle_in_transaction: Duration,
}

impl Default for PostgresTimeouts {
    fn default() -> Self {
        Self {
            acquire: DEFAULT_ACQUIRE_TIMEOUT,
            idle: DEFAULT_IDLE_TIMEOUT,
            max_lifetime: DEFAULT_MAX_LIFETIME,
            statement: DEFAULT_STATEMENT_TIMEOUT,
            lock: DEFAULT_LOCK_TIMEOUT,
            idle_in_transaction: DEFAULT_IDLE_IN_TRANSACTION_TIMEOUT,
        }
    }
}

impl PostgresTimeouts {
    fn validate(self) -> Result<(), PostgresPoolConfigError> {
        if self.acquire.is_zero()
            || self.idle.is_zero()
            || self.max_lifetime.is_zero()
            || self.statement.is_zero()
            || self.lock.is_zero()
            || self.idle_in_transaction.is_zero()
        {
            return Err(PostgresPoolConfigError::ZeroTimeout);
        }
        if self.acquire > self.statement
            || self.lock > self.statement
            || self.idle_in_transaction > self.statement
        {
            return Err(PostgresPoolConfigError::InvalidTimeoutOrder);
        }
        for duration in [
            self.acquire,
            self.idle,
            self.max_lifetime,
            self.statement,
            self.lock,
            self.idle_in_transaction,
        ] {
            let _ = u64::try_from(duration.as_millis())
                .map_err(|_| PostgresPoolConfigError::TimeoutTooLarge)?;
        }
        Ok(())
    }
}

#[derive(Debug, Error, Clone, Eq, PartialEq)]
pub enum PostgresPoolConfigError {
    #[error("PostgreSQL pool connection bounds are invalid")]
    InvalidConnectionBounds,
    #[error("PostgreSQL pool identity is invalid: {0}")]
    InvalidIdentity(&'static str),
    #[error("PostgreSQL pool timeout must be non-zero")]
    ZeroTimeout,
    #[error(
        "PostgreSQL acquire, lock and idle transaction timeouts must not exceed statement timeout"
    )]
    InvalidTimeoutOrder,
    #[error("PostgreSQL pool timeout exceeds the supported millisecond range")]
    TimeoutTooLarge,
}

fn validate_identity(value: &str, field: &'static str) -> Result<(), PostgresPoolConfigError> {
    if value.is_empty()
        || value.len() > 160
        || value.chars().any(|character| character.is_control())
    {
        return Err(PostgresPoolConfigError::InvalidIdentity(field));
    }
    Ok(())
}

fn postgres_application_name(service: &str, instance: &str) -> String {
    let full = format!("musteragent-runtime/{service}/{instance}");
    if full.len() <= POSTGRES_APPLICATION_NAME_MAX_BYTES {
        return full;
    }

    let digest = Sha256::digest(full.as_bytes());
    let suffix = digest[..POSTGRES_APPLICATION_NAME_HASH_BYTES]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let prefix_budget = POSTGRES_APPLICATION_NAME_MAX_BYTES
        .saturating_sub(1)
        .saturating_sub(suffix.len());
    let mut prefix_end = prefix_budget.min(full.len());
    while !full.is_char_boundary(prefix_end) {
        prefix_end = prefix_end.saturating_sub(1);
    }
    format!("{}~{suffix}", &full[..prefix_end])
}

fn postgres_duration(duration: Duration) -> String {
    format!("{}ms", duration.as_millis())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standard_pool_policy_is_bounded_and_identified() {
        let config = PostgresPoolConfig::standard("cloud-worker", "worker-1", 32)
            .expect("valid pool config");
        assert_eq!(
            config.application_name(),
            "musteragent-runtime/cloud-worker/worker-1"
        );
        assert_eq!(config.max_connections(), 32);
    }

    #[test]
    fn application_name_is_stable_unique_and_within_postgres_limit() {
        let first = PostgresPoolConfig::standard(
            "cloud-worker",
            "f12d-compression-release-worker-with-a-production-length-identity",
            32,
        )
        .expect("valid long pool identity");
        let repeated = PostgresPoolConfig::standard(
            "cloud-worker",
            "f12d-compression-release-worker-with-a-production-length-identity",
            32,
        )
        .expect("same valid long pool identity");
        let second = PostgresPoolConfig::standard(
            "cloud-worker",
            "f12d-compression-release-worker-with-a-production-length-identitx",
            32,
        )
        .expect("different valid long pool identity");

        assert_eq!(first.application_name(), repeated.application_name());
        assert_ne!(first.application_name(), second.application_name());
        assert!(first.application_name().is_ascii());
        assert_eq!(
            first.application_name().len(),
            POSTGRES_APPLICATION_NAME_MAX_BYTES
        );
        assert_eq!(first.application_name().matches('~').count(), 1);
    }

    #[test]
    fn application_name_truncation_preserves_utf8_boundaries() {
        let config = PostgresPoolConfig::standard(
            "cloud-worker",
            "长文档无感续写工作实例-长文档无感续写工作实例",
            32,
        )
        .expect("valid Unicode pool identity");

        assert!(config.application_name().len() <= POSTGRES_APPLICATION_NAME_MAX_BYTES);
        assert!(config.application_name().contains('~'));
        assert!(
            config
                .application_name()
                .is_char_boundary(config.application_name().len())
        );
    }

    #[test]
    fn maintenance_pool_shares_identity_and_policy_but_names_its_class() {
        let request = PostgresPoolConfig::new(
            "cloud-worker",
            "worker-1",
            2,
            6,
            PostgresTimeouts {
                lock: Duration::from_secs(3),
                ..PostgresTimeouts::default()
            },
        )
        .expect("valid request pool");
        let maintenance = request.maintenance(2).expect("valid maintenance pool");

        assert_eq!(request.class(), PostgresPoolClass::Request);
        assert_eq!(maintenance.class(), PostgresPoolClass::Maintenance);
        assert_eq!(
            maintenance.application_name(),
            "musteragent-runtime/cloud-worker-maintenance/worker-1"
        );
        assert_eq!(maintenance.max_connections(), 2);
        assert_eq!(maintenance.timeouts(), request.timeouts());
        // Deriving again from a maintenance config keeps the process identity.
        assert_eq!(maintenance.maintenance(2), Ok(maintenance.clone()));
        assert_eq!(
            request.maintenance(0),
            Err(PostgresPoolConfigError::InvalidConnectionBounds)
        );
        assert_eq!(PostgresPoolClass::Request.as_str(), "request");
        assert_eq!(PostgresPoolClass::Maintenance.as_str(), "maintenance");
    }

    #[test]
    fn acquire_wait_meter_accumulates_count_total_and_maximum() {
        let meter = AcquireWaitMeter::default();
        meter.record(1_500);
        meter.record(40_000);
        meter.record(0);
        assert_eq!(
            meter.snapshot(),
            PostgresAcquireWait {
                acquisitions: 3,
                total_us: 41_500,
                max_us: 40_000,
            }
        );
    }

    #[test]
    fn invalid_timeout_order_is_rejected_before_connect() {
        let result = PostgresPoolConfig::new(
            "cloud-api",
            "api-1",
            1,
            32,
            PostgresTimeouts {
                lock: Duration::from_secs(31),
                ..PostgresTimeouts::default()
            },
        );
        assert_eq!(result, Err(PostgresPoolConfigError::InvalidTimeoutOrder));
    }

    #[test]
    fn empty_or_control_character_identity_is_rejected() {
        assert!(matches!(
            PostgresPoolConfig::standard("", "api-1", 32),
            Err(PostgresPoolConfigError::InvalidIdentity("service"))
        ));
        assert!(matches!(
            PostgresPoolConfig::standard("cloud-api", "api\n1", 32),
            Err(PostgresPoolConfigError::InvalidIdentity("instance"))
        ));
    }
}
