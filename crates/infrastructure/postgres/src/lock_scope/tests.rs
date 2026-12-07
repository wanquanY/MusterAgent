use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use musteragent_content_ref::Sha256;
use musteragent_identity::{ContentId, TenantId};
use musteragent_runtime_content::{
    ApplicationFuture, BlobIdentity, BlobPutDisposition, BlobStore, BlobStoreError, ContentSink,
    ContentSource, ContentStoreError, PutBlob, PutBlobReceipt, StorageLocator,
};
use musteragent_telemetry::machine::{
    MachineTelemetry, MachineTelemetryBackend, RuntimeSpanDescriptor, TypedMachineEvent,
};
use musteragent_telemetry::{
    DataEdgeOperation, DbCommitKind, DbTransactionPhase, DbTransactionResult, RuntimeSpan,
    TelemetryOutcome,
};
use musteragent_testkit::IsolatedPostgres;

use super::{
    LockScopeObserver, LockScopeViolation, ObjectTierOperation, PostgresPoolClass,
    observe_lock_scopes,
};
use crate::{
    INLINE_CONTENT_MAX_BYTES, ObservedObjectTier, PostgresDatabaseRuntime, PostgresPoolConfig,
    PostgresTimeouts, PostgresTransactionAccess, PostgresTransactionPolicy, begin_transaction,
};

struct NoopTelemetry;

impl MachineTelemetryBackend for NoopTelemetry {
    fn start_span(&self, _descriptor: RuntimeSpanDescriptor) -> RuntimeSpan {
        RuntimeSpan::none()
    }

    fn emit(&self, _event: TypedMachineEvent) {}

    fn record_data_edge(
        &self,
        _operation: DataEdgeOperation,
        _outcome: TelemetryOutcome,
        _duration: Duration,
    ) {
    }

    fn record_db_commit(
        &self,
        _kind: DbCommitKind,
        _outcome: TelemetryOutcome,
        _duration: Duration,
    ) {
    }

    fn record_db_transaction(
        &self,
        _kind: DbCommitKind,
        _phase: DbTransactionPhase,
        _result: DbTransactionResult,
        _duration: Duration,
    ) {
    }
}

#[derive(Default)]
struct Recorder {
    scopes: AtomicUsize,
    violations: Mutex<Vec<LockScopeViolation>>,
}

impl Recorder {
    fn scopes(&self) -> usize {
        self.scopes.load(Ordering::SeqCst)
    }

    fn take(&self) -> Vec<LockScopeViolation> {
        std::mem::take(&mut *self.violations.lock().expect("violations"))
    }
}

impl LockScopeObserver for Recorder {
    fn scope_opened(&self) {
        self.scopes.fetch_add(1, Ordering::SeqCst);
    }

    fn violation(&self, violation: LockScopeViolation) {
        self.violations.lock().expect("violations").push(violation);
    }
}

/// An object tier that keeps bodies in memory.
#[derive(Default)]
struct MemoryObjectTier {
    bodies: Mutex<HashMap<BlobIdentity, Vec<u8>>>,
}

impl BlobStore for MemoryObjectTier {
    fn put_stream<'a>(
        &'a self,
        _identity: BlobIdentity,
        _length: u64,
        _hash: Sha256,
        _source: &'a mut dyn ContentSource,
    ) -> ApplicationFuture<'a, Result<PutBlobReceipt, ContentStoreError>> {
        panic!("lock-scope fixture does not stream")
    }

    fn copy_to<'a>(
        &'a self,
        _identity: BlobIdentity,
        _locator: &'a StorageLocator,
        _length: u64,
        _hash: Sha256,
        _sink: &'a mut dyn ContentSink,
    ) -> ApplicationFuture<'a, Result<(), ContentStoreError>> {
        panic!("lock-scope fixture does not stream")
    }

    fn put(
        &self,
        request: PutBlob,
    ) -> ApplicationFuture<'_, Result<PutBlobReceipt, BlobStoreError>> {
        Box::pin(async move {
            let locator = self.derive_locator(request.identity)?;
            self.bodies
                .lock()
                .expect("bodies")
                .insert(request.identity, request.bytes);
            Ok(PutBlobReceipt {
                locator,
                disposition: BlobPutDisposition::Created,
            })
        })
    }

    fn read<'a>(
        &'a self,
        identity: BlobIdentity,
        _locator: &'a StorageLocator,
    ) -> ApplicationFuture<'a, Result<Vec<u8>, BlobStoreError>> {
        Box::pin(async move {
            self.bodies
                .lock()
                .expect("bodies")
                .get(&identity)
                .cloned()
                .ok_or(BlobStoreError::NotFound)
        })
    }

    fn delete<'a>(
        &'a self,
        identity: BlobIdentity,
        _locator: &'a StorageLocator,
    ) -> ApplicationFuture<'a, Result<(), BlobStoreError>> {
        Box::pin(async move {
            self.bodies.lock().expect("bodies").remove(&identity);
            Ok(())
        })
    }

    fn derive_locator(&self, identity: BlobIdentity) -> Result<StorageLocator, BlobStoreError> {
        StorageLocator::new(format!("{}/{}", identity.tenant_id, identity.content_id))
    }
}

fn policy(database: &PostgresDatabaseRuntime) -> PostgresTransactionPolicy {
    PostgresTransactionPolicy::single_attempt(
        database,
        DbCommitKind::Projection,
        PostgresTransactionAccess::ReadWrite,
    )
}

async fn governed(url: &str) -> (PostgresDatabaseRuntime, PostgresDatabaseRuntime) {
    let telemetry = || MachineTelemetry::from_backend(Arc::new(NoopTelemetry)).db_commit();
    let config =
        PostgresPoolConfig::new("lock-scope", "observer", 1, 3, PostgresTimeouts::default())
            .expect("valid request pool");
    let request = config
        .connect_runtime(url, telemetry())
        .await
        .expect("request pool");
    let maintenance = config
        .maintenance(1)
        .expect("valid maintenance pool")
        .connect_runtime(url, telemetry())
        .await
        .expect("maintenance pool");
    (request, maintenance)
}

/// One test, so that no other test of this binary installs an observer that
/// would see these scopes while it runs.
#[tokio::test]
async fn a_lock_scope_reports_a_second_connection_or_an_object_tier_call_in_its_task() {
    let postgres = IsolatedPostgres::start_with_pgvector()
        .await
        .expect("isolated PostgreSQL for lock scopes");
    let (database, maintenance) = governed(postgres.connection_url()).await;
    let recorder = Arc::new(Recorder::default());
    let observation = observe_lock_scopes(recorder.clone());

    // Work on the locked connection itself is what a scope is for.
    let db = database.clone();
    tokio::spawn(async move {
        let mut transaction = begin_transaction(&db, policy(&db)).await.expect("begin");
        {
            let mut scope = transaction.lock_scope();
            sqlx::query("SELECT pg_advisory_xact_lock(42)")
                .execute(&mut *scope)
                .await
                .expect("lock on the scope's connection");
        }
        transaction.commit().await.expect("commit");
    })
    .await
    .expect("scope task");
    assert_eq!(recorder.scopes(), 1);
    assert_eq!(recorder.take(), []);

    // Another connection taken under the scope, through the kernel or an
    // autocommit borrow, from either pool, is reported once each. The same
    // borrow after the scope closed is not.
    let (db, loops) = (database.clone(), maintenance.clone());
    tokio::spawn(async move {
        let mut transaction = begin_transaction(&db, policy(&db)).await.expect("begin");
        let scope = transaction.lock_scope();
        begin_transaction(&db, policy(&db))
            .await
            .expect("second transaction")
            .rollback()
            .await
            .expect("rollback second");
        sqlx::query("SELECT 1")
            .execute(loops.pool())
            .await
            .expect("maintenance borrow");
        drop(scope);
        sqlx::query("SELECT 1")
            .execute(db.pool())
            .await
            .expect("borrow after the scope");
        transaction.rollback().await.expect("rollback");
    })
    .await
    .expect("violating task");
    assert_eq!(
        recorder.take(),
        [
            LockScopeViolation::SecondConnection {
                pool: PostgresPoolClass::Request
            },
            LockScopeViolation::SecondConnection {
                pool: PostgresPoolClass::Maintenance
            },
        ]
    );

    // A scope covers its own task only: other tasks borrow freely meanwhile.
    let (opened, open) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let db = database.clone();
    let holder = tokio::spawn(async move {
        let mut transaction = begin_transaction(&db, policy(&db)).await.expect("begin");
        let scope = transaction.lock_scope();
        opened.send(()).expect("announce scope");
        released.await.expect("release scope");
        drop(scope);
        transaction.rollback().await.expect("rollback");
    });
    open.await.expect("scope is open");
    let db = database.clone();
    tokio::spawn(async move {
        sqlx::query("SELECT 1")
            .execute(db.pool())
            .await
            .expect("borrow in another task");
    })
    .await
    .expect("other task");
    release.send(()).expect("release holder");
    holder.await.expect("holder task");
    assert_eq!(recorder.take(), []);

    // The object tier under a scope is reported before the remote call.
    let store = ObservedObjectTier::new(Arc::new(MemoryObjectTier::default()));
    let db = database.clone();
    tokio::spawn(async move {
        let mut transaction = begin_transaction(&db, policy(&db)).await.expect("begin");
        let scope = transaction.lock_scope();
        let bytes = vec![7_u8; INLINE_CONTENT_MAX_BYTES + 1];
        store
            .put(PutBlob {
                identity: BlobIdentity {
                    tenant_id: TenantId::generate(),
                    content_id: ContentId::generate(),
                },
                sha256: Sha256::digest(&bytes),
                bytes,
            })
            .await
            .expect("object-tier put");
        drop(scope);
        transaction.rollback().await.expect("rollback");
    })
    .await
    .expect("object-tier task");
    assert_eq!(
        recorder.take(),
        [LockScopeViolation::ObjectTierCall {
            operation: ObjectTierOperation::Put
        }]
    );

    // Without an observer nothing is tracked.
    let scopes = recorder.scopes();
    drop(observation);
    let db = database.clone();
    tokio::spawn(async move {
        let mut transaction = begin_transaction(&db, policy(&db)).await.expect("begin");
        let _scope = transaction.lock_scope();
        sqlx::query("SELECT 1")
            .execute(db.pool())
            .await
            .expect("unobserved borrow");
    })
    .await
    .expect("unobserved task");
    assert_eq!(recorder.scopes(), scopes);
    assert_eq!(recorder.take(), []);

    database.pool().close().await;
    maintenance.pool().close().await;
    drop(postgres);
}
