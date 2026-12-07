//! A committed Skill version retains its instructions, manifest and sealed
//! package through unreferenced-content GC on real PostgreSQL.
//!
//! Skill imports stage all three refs as reclaimable prewrites and rely on the
//! lifecycle foreign keys to retain the committed ones. Before migration 0003
//! only the package had a foreign key, so GC reclaimed the instructions and
//! manifest of every imported version once the grace period ended, and the
//! tenant's Skill list then failed as corrupt state.
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::Duration;

use musteragent_content_ref::MediaType;
use musteragent_identity::{
    Actor, CommandId, DottedKey, PrincipalId, PrincipalKind, SkillVersionId, TenantId, UtcTimestamp,
};
use musteragent_object_store::ObjectStoreBlobStore;
use musteragent_postgres::{
    ContentGcPolicy, PostgresContentStore, PostgresSkillLifecycleStore, migrate, migration_set,
};
use musteragent_runtime_content::{ContentStore, PutContent};
use musteragent_runtime_skill::*;
use musteragent_skill::Surface;
use musteragent_storage_protection::OpaqueRefKeyring;
use musteragent_testkit::IsolatedPostgres;
use sqlx::PgPool;
use sqlx::migrate::Migrate;

const SKILL_MD: &[u8] =
    b"---\nname: retained-notes\ndescription: Review supplied notes.\n---\n# Notes\nUse supplied evidence.\n";

struct Fixture {
    _pg: IsolatedPostgres,
    pool: PgPool,
    store: Arc<PostgresSkillLifecycleStore>,
    content: Arc<PostgresContentStore>,
    app: SkillProductApplication,
    actor: Actor,
}

impl Fixture {
    /// `before_fix` removes only migration 0003's retention FKs so the current
    /// content store runs against a schema that predates skill projection
    /// retention while keeping later content-store columns intact.
    async fn new(before_fix: bool) -> Self {
        let pg = IsolatedPostgres::start_with_pgvector()
            .await
            .expect("start pgvector");
        let pool = pg.pool().await.expect("connect pool");
        migrate(&pool).await.expect("migrate");
        if before_fix {
            sqlx::query(
                "ALTER TABLE skill.skill_versions
                 DROP CONSTRAINT skill_versions_instructions_retention_fk,
                 DROP CONSTRAINT skill_versions_manifest_retention_fk",
            )
            .execute(&pool)
            .await
            .expect("drop 0003 retention constraints");
            sqlx::query(
                "DROP INDEX skill.skill_versions_instructions_retention_idx,
                            skill.skill_versions_manifest_retention_idx",
            )
            .execute(&pool)
            .await
            .expect("drop 0003 retention indexes");
            sqlx::query("DELETE FROM _sqlx_migrations WHERE version = 3")
                .execute(&pool)
                .await
                .expect("remove 0003 from migration history");
        }
        let key = DottedKey::new("test.skill.content.retention").expect("key");
        let content = Arc::new(PostgresContentStore::new(
            pool.clone(),
            Arc::new(ObjectStoreBlobStore::in_memory()),
            Arc::new(OpaqueRefKeyring::new(key.clone(), [(key, [29; 32])]).expect("keyring")),
        ));
        let store = Arc::new(PostgresSkillLifecycleStore::new(pool.clone()));
        let app = SkillProductApplication::new(store.clone(), store.clone(), content.clone())
            .with_import_store(store.clone());
        let actor = Actor {
            tenant_id: TenantId::generate(),
            principal_id: PrincipalId::generate(),
            principal_kind: PrincipalKind::User,
        };
        Self {
            _pg: pg,
            pool,
            store,
            content,
            app,
            actor,
        }
    }

    async fn import(&self) -> ProductSkillImportRecord {
        let archive = build_skill_source_archive(vec![SkillPackageSourceFile {
            path: "SKILL.md".into(),
            bytes: SKILL_MD.to_vec(),
        }])
        .expect("archive");
        let archive = self
            .content
            .put(PutContent {
                tenant_id: self.actor.tenant_id,
                media_type: MediaType::new("application/zip").expect("media type"),
                bytes: archive,
            })
            .await
            .expect("put archive");
        let record = self
            .app
            .import_product_skill(
                ImportProductSkill {
                    account_installation: None,
                    actor: self.actor,
                    command_id: CommandId::generate(),
                    origin: ProductSkillImportOrigin::Marketplace(ProductSkillMarketplaceSource {
                        market_skill_id: uuid::Uuid::now_v7(),
                        market_version_id: uuid::Uuid::now_v7(),
                        market_publisher_id: uuid::Uuid::now_v7(),
                    }),
                    surface: Surface::Web,
                    disposition: ProductSkillImportDisposition::Install,
                    archive,
                },
                UtcTimestamp::from_unix_millis(100),
            )
            .await
            .expect("import skill");
        assert_eq!(record.status, ProductSkillImportStatus::Completed);
        record
    }

    /// Ends the grace period of every tenant row, then runs the real GC.
    async fn age_and_collect(&self) {
        sqlx::query(
            "UPDATE artifact.content_refs SET gc_eligible_at_ms = 0
              WHERE tenant_id = $1 AND gc_eligible_at_ms IS NOT NULL",
        )
        .bind(self.actor.tenant_id.into_uuid())
        .execute(&self.pool)
        .await
        .expect("age content");
        let now: i64 = sqlx::query_scalar(
            "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint",
        )
        .fetch_one(&self.pool)
        .await
        .expect("clock");
        self.content
            .sweep_unreferenced_content(
                UtcTimestamp::from_unix_millis(now),
                ContentGcPolicy {
                    batch_size: 64,
                    referenced_recheck_interval: Duration::from_secs(60),
                    failed_delete_retry_interval: Duration::from_secs(1),
                },
            )
            .await
            .expect("sweep");
    }

    async fn listed(&self) -> Result<Vec<SkillProductItem>, SkillProductApplicationError> {
        self.app
            .list_for_surface(self.actor.tenant_id, Surface::Web)
            .await
    }

    async fn apply_retention_migration(&self) {
        let mut connection = self.pool.acquire().await.expect("acquire");
        let migration = migration_set()
            .iter()
            .find(|m| m.version == 3)
            .expect("migration 0003");
        connection
            .apply(migration)
            .await
            .expect("apply migration 0003");
        migrate(&self.pool)
            .await
            .expect("verify full migration set");
    }

    async fn restore(&self) -> SkillProjectionRestoreReport {
        restore_reclaimed_skill_projections(
            self.store.as_ref(),
            self.content.as_ref(),
            NonZeroU16::new(1).expect("page"),
        )
        .await
        .expect("restore")
    }

    /// Recorded instructions and manifest refs of `version` with no row.
    async fn missing_projections(&self, version: SkillVersionId) -> i64 {
        sqlx::query_scalar(
            "SELECT count(*) FROM skill.skill_versions AS version
              CROSS JOIN LATERAL (VALUES (version.instructions_content_id),
                                         (version.manifest_content_id)) AS projection(content_id)
              WHERE version.skill_version_id = $1
                AND NOT EXISTS (SELECT 1 FROM artifact.content_refs AS content
                                 WHERE content.content_id = projection.content_id)",
        )
        .bind(version.into_uuid())
        .fetch_one(&self.pool)
        .await
        .expect("count missing")
    }
}

#[tokio::test]
async fn imported_skill_keeps_its_instructions_and_manifest_through_content_gc() {
    let f = Fixture::new(false).await;
    let record = f.import().await;
    f.age_and_collect().await;

    let listed = f.listed().await.expect("list skills");
    assert!(
        listed
            .iter()
            .any(|item| item.skill_version_id == record.prepared.skill_version_id)
    );
    let package = f
        .store
        .load_version(f.actor.tenant_id, record.prepared.skill_version_id)
        .await
        .expect("load version")
        .expect("committed version");
    let instructions = f
        .content
        .read(f.actor.tenant_id, &package.version.instructions_ref)
        .await
        .expect("read instructions");
    assert_eq!(instructions, SKILL_MD);
    f.content
        .read(f.actor.tenant_id, &package.version.manifest_ref)
        .await
        .expect("read manifest");
}

#[tokio::test]
async fn every_skill_content_column_is_retained_by_a_foreign_key() {
    let f = Fixture::new(false).await;
    let unretained: Vec<String> = sqlx::query_scalar(
        "SELECT format('%s.%I', class.oid::regclass, attribute.attname)
           FROM pg_class AS class
           JOIN pg_namespace AS namespace ON namespace.oid = class.relnamespace
           JOIN pg_attribute AS attribute ON attribute.attrelid = class.oid
          WHERE namespace.nspname = 'skill' AND class.relkind IN ('r', 'p')
            AND attribute.attnum > 0 AND NOT attribute.attisdropped
            AND attribute.attname LIKE '%content\\_id'
            AND NOT EXISTS (
                SELECT 1 FROM pg_constraint AS fk
                 WHERE fk.contype = 'f' AND fk.conrelid = class.oid
                   AND fk.confrelid = 'artifact.content_refs'::regclass
                   AND attribute.attnum = ANY (fk.conkey))
          ORDER BY 1",
    )
    .fetch_all(&f.pool)
    .await
    .expect("query unretained columns");
    assert!(
        unretained.is_empty(),
        "content GC reclaims every row it cannot prove referenced; give {unretained:?} a \
         FOREIGN KEY ... REFERENCES artifact.content_refs(content_id) ON DELETE RESTRICT \
         in a new migration"
    );
}

#[tokio::test]
async fn projections_reclaimed_before_the_fix_are_restored_from_the_sealed_package() {
    let f = Fixture::new(true).await;
    let record = f.import().await;
    let version = record.prepared.skill_version_id;
    f.age_and_collect().await;
    assert_eq!(f.missing_projections(version).await, 2);
    assert!(matches!(
        f.listed().await,
        Err(SkillProductApplicationError::ProductStore(
            SkillProductStoreError::Corrupt
        ))
    ));

    f.apply_retention_migration().await;
    let report = f.restore().await;
    assert_eq!(report.restored, 2);
    assert!(report.unrecoverable.is_empty());
    assert_eq!(f.missing_projections(version).await, 0);
    let listed = f.listed().await.expect("list restored");
    assert!(listed.iter().any(|item| item.skill_version_id == version));
    let package = f
        .store
        .load_version(f.actor.tenant_id, version)
        .await
        .expect("load restored")
        .expect("restored version");
    assert_eq!(
        f.content
            .read(f.actor.tenant_id, &package.version.instructions_ref)
            .await
            .expect("read instructions"),
        SKILL_MD
    );

    // A complete pass is idempotent, and the restored rows are retained.
    assert_eq!(f.restore().await, SkillProjectionRestoreReport::default());
    f.age_and_collect().await;
    assert_eq!(f.missing_projections(version).await, 0);
    f.listed().await.expect("list after gc");
}

#[tokio::test]
async fn a_projection_its_package_cannot_prove_is_reported_and_stays_corrupt() {
    let f = Fixture::new(true).await;
    let version = f.import().await.prepared.skill_version_id;
    f.age_and_collect().await;
    f.apply_retention_migration().await;
    sqlx::query(
        "UPDATE skill.skill_versions SET instructions_hash = decode(repeat('ab', 32), 'hex')
          WHERE skill_version_id = $1",
    )
    .bind(version.into_uuid())
    .execute(&f.pool)
    .await
    .expect("corrupt hash");

    let report = f.restore().await;
    assert_eq!(report.unrecoverable, vec![version]);
    assert_eq!(f.missing_projections(version).await, 2);
    assert!(f.listed().await.is_err());
}
