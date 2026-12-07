//! The only handle lock-holding code receives.
//!
//! A transaction that holds a contended lock (a commit lane, an intent or
//! dialogue row, an advisory key) must not wait on anything but its own
//! connection: no remote I/O and no second pooled connection. A second
//! connection taken from a small pool while holding a lock can starve or
//! deadlock the pool, and an object-tier round trip turns a millisecond lock
//! hold into a wide-area one that every competing writer waits behind.
//!
//! Lock-holding code therefore takes `&mut LockScope<'_>`, a wrapper over the
//! transaction's own connection. The pool, the Database Runtime and the object
//! tier expose no method that accepts it, so the wrong form does not compile:
//!
//! ```compile_fail,E0308
//! use musteragent_postgres::{
//!     LockScope, PostgresDatabaseRuntime, PostgresTransactionAccess, PostgresTransactionPolicy,
//!     begin_transaction,
//! };
//! use musteragent_telemetry::DbCommitKind;
//!
//! // A lock scope is not a Database Runtime: it cannot open another transaction.
//! async fn nested(scope: &mut LockScope<'_>, database: &PostgresDatabaseRuntime) {
//!     let policy = PostgresTransactionPolicy::single_attempt(
//!         database,
//!         DbCommitKind::Projection,
//!         PostgresTransactionAccess::ReadWrite,
//!     );
//!     let _second = begin_transaction(scope, policy).await;
//! }
//! ```
//!
//! ```compile_fail,E0521
//! use musteragent_postgres::LockScope;
//!
//! // A lock scope cannot leave its task: the work it does stays on the
//! // locked connection, in the task that holds the lock.
//! fn detach(scope: LockScope<'_>) {
//!     tokio::spawn(async move {
//!         drop(scope);
//!     });
//! }
//! ```
//!
//! ```compile_fail,E0505
//! use musteragent_postgres::{GovernedPostgresTransaction, LockScope};
//!
//! // The transaction cannot commit while a scope over its connection is open,
//! // and the scope cannot outlive the transaction.
//! async fn commit_under_scope(mut transaction: GovernedPostgresTransaction<'static>) {
//!     let scope: LockScope<'_> = transaction.lock_scope();
//!     transaction.commit().await.ok();
//!     drop(scope);
//! }
//! ```
//!
//! Code inside a scope may still call helpers that take `&mut PgConnection`:
//! they run on the same locked connection. What a scope must never do is also
//! checked at run time in tests by a `LockScopeObserver` (`observe_lock_scopes`,
//! test builds only), which sees every connection the holding task takes from
//! a governed pool and every object-tier call it makes.

use std::fmt;
use std::ops::{Deref, DerefMut};

use sqlx::PgConnection;

use crate::database_runtime::PostgresPoolClass;

/// Exclusive use of one locked transaction connection.
///
/// Obtain it with [`crate::GovernedPostgresTransaction::lock_scope`] or, inside
/// a transaction closure, with [`LockScope::enter`]. It dereferences to the
/// transaction's [`PgConnection`] for SQL and to nothing else.
pub struct LockScope<'scope> {
    connection: &'scope mut PgConnection,
    _registration: observation::Registration,
}

impl<'scope> LockScope<'scope> {
    /// Marks `connection`, which belongs to an open transaction that holds or
    /// is about to take a contended lock, as a lock scope for as long as the
    /// returned value lives.
    pub fn enter(connection: &'scope mut PgConnection) -> Self {
        Self {
            connection,
            _registration: observation::scope_opened(),
        }
    }
}

impl Deref for LockScope<'_> {
    type Target = PgConnection;

    fn deref(&self) -> &Self::Target {
        self.connection
    }
}

impl DerefMut for LockScope<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.connection
    }
}

impl AsMut<PgConnection> for LockScope<'_> {
    fn as_mut(&mut self) -> &mut PgConnection {
        self.connection
    }
}

impl fmt::Debug for LockScope<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("LockScope").finish_non_exhaustive()
    }
}

/// One kind of call to the remote object tier.
///
/// The name is the `content.store.op` value of the object-tier timing line.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash)]
pub enum ObjectTierOperation {
    Put,
    PutStream,
    Read,
    Copy,
    Delete,
}

impl ObjectTierOperation {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Put => "put",
            Self::PutStream => "put_stream",
            Self::Read => "read",
            Self::Copy => "copy",
            Self::Delete => "delete",
        }
    }
}

/// Reports that the current task took a connection from a governed pool.
pub(crate) fn connection_acquired(pool: PostgresPoolClass) {
    observation::connection_acquired(pool);
}

/// Reports that the current task is about to call the object tier.
pub(crate) fn object_tier_called(operation: ObjectTierOperation) {
    observation::object_tier_called(operation);
}

#[cfg(any(test, feature = "test-support"))]
pub use observation::{
    LockScopeObservation, LockScopeObserver, LockScopeViolation, observe_lock_scopes,
};

/// Production builds compile the hooks to nothing.
#[cfg(not(any(test, feature = "test-support")))]
mod observation {
    use super::{ObjectTierOperation, PostgresPoolClass};

    pub(super) struct Registration;

    pub(super) fn scope_opened() -> Registration {
        Registration
    }

    pub(super) fn connection_acquired(_pool: PostgresPoolClass) {}

    pub(super) fn object_tier_called(_operation: ObjectTierOperation) {}
}

/// Test builds track open scopes per Tokio task and report what a scope must
/// never do to the installed observers.
#[cfg(any(test, feature = "test-support"))]
mod observation {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex, PoisonError, RwLock};

    use super::{ObjectTierOperation, PostgresPoolClass};

    /// What a lock scope must never do, seen in the task that holds it.
    #[derive(Debug, Copy, Clone, Eq, PartialEq)]
    pub enum LockScopeViolation {
        /// The holding task took another connection from a governed pool.
        SecondConnection { pool: PostgresPoolClass },
        /// The holding task called the object tier.
        ObjectTierCall { operation: ObjectTierOperation },
    }

    /// Test hook told about lock scopes and their violations.
    ///
    /// Observation is process-wide and per Tokio task: a scope opened in a
    /// task covers what that task does until the scope is dropped, including
    /// work joined or selected in the same task. Work spawned onto another
    /// task, and code polled outside any task (a bare `block_on` future such
    /// as a `#[tokio::test]` body), is not attributed to a scope, so observed
    /// scenarios run in spawned tasks. Connections are seen on pools built by
    /// [`crate::PostgresPoolConfig::connect_runtime`], which every production
    /// pool uses; a Runtime built by `from_pool` over a fixture pool is not
    /// observed. Several observers may be installed at once (the tests of one
    /// binary run in parallel); each receives every event.
    pub trait LockScopeObserver: Send + Sync {
        /// A lock scope opened in a Tokio task. Lets a test prove that the
        /// stage it measures went through a scope, so that zero violations is
        /// not vacuous.
        fn scope_opened(&self) {}

        /// The task that holds a scope did something a scope must never do.
        fn violation(&self, violation: LockScopeViolation);
    }

    /// Keeps an observer installed; dropping it uninstalls the observer.
    #[must_use = "the observer is uninstalled when this value is dropped"]
    pub struct LockScopeObservation {
        id: u64,
    }

    impl std::fmt::Debug for LockScopeObservation {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter
                .debug_struct("LockScopeObservation")
                .field("id", &self.id)
                .finish()
        }
    }

    impl Drop for LockScopeObservation {
        fn drop(&mut self) {
            let mut observers = OBSERVERS.write().unwrap_or_else(PoisonError::into_inner);
            observers.retain(|(id, _)| *id != self.id);
            if observers.is_empty() {
                OBSERVED.store(false, Ordering::SeqCst);
                OPEN_SCOPES
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clear();
            }
        }
    }

    /// Installs `observer` until the returned value is dropped.
    pub fn observe_lock_scopes(observer: Arc<dyn LockScopeObserver>) -> LockScopeObservation {
        let id = NEXT_OBSERVER.fetch_add(1, Ordering::Relaxed);
        OBSERVERS
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .push((id, observer));
        OBSERVED.store(true, Ordering::SeqCst);
        LockScopeObservation { id }
    }

    type Observers = Vec<(u64, Arc<dyn LockScopeObserver>)>;

    static OBSERVED: AtomicBool = AtomicBool::new(false);
    static NEXT_OBSERVER: AtomicU64 = AtomicU64::new(1);
    static OBSERVERS: RwLock<Observers> = RwLock::new(Vec::new());
    /// Open scopes per task; a task may hold scopes over two transactions.
    static OPEN_SCOPES: Mutex<BTreeMap<tokio::task::Id, usize>> = Mutex::new(BTreeMap::new());

    pub(super) struct Registration {
        task: Option<tokio::task::Id>,
    }

    impl Drop for Registration {
        fn drop(&mut self) {
            let Some(task) = self.task else {
                return;
            };
            let mut open = OPEN_SCOPES.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(count) = open.get_mut(&task) {
                *count -= 1;
                if *count == 0 {
                    open.remove(&task);
                }
            }
        }
    }

    pub(super) fn scope_opened() -> Registration {
        if !OBSERVED.load(Ordering::Relaxed) {
            return Registration { task: None };
        }
        let Some(task) = tokio::task::try_id() else {
            return Registration { task: None };
        };
        *OPEN_SCOPES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(task)
            .or_default() += 1;
        for (_, observer) in OBSERVERS
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
        {
            observer.scope_opened();
        }
        Registration { task: Some(task) }
    }

    pub(super) fn connection_acquired(pool: PostgresPoolClass) {
        report(LockScopeViolation::SecondConnection { pool });
    }

    pub(super) fn object_tier_called(operation: ObjectTierOperation) {
        report(LockScopeViolation::ObjectTierCall { operation });
    }

    fn report(violation: LockScopeViolation) {
        if !OBSERVED.load(Ordering::Relaxed) {
            return;
        }
        let Some(task) = tokio::task::try_id() else {
            return;
        };
        if !OPEN_SCOPES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(&task)
        {
            return;
        }
        for (_, observer) in OBSERVERS
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
        {
            observer.violation(violation);
        }
    }
}

#[cfg(test)]
mod tests;
