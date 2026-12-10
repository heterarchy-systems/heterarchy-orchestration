//! Domain SQL definitions for the Operations catalog.

use crate::static_sql::StaticSql;

pub(super) const SCHEMA_MIGRATIONS_TABLE_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS orchestration_schema_migrations (\
         component TEXT PRIMARY KEY NOT NULL,\
         schema_version INTEGER NOT NULL CHECK(schema_version > 0),\
         applied_at_ms BIGINT NOT NULL CHECK(applied_at_ms >= 0)\
     )",
)
.as_str();

pub(super) const SCHEMA_MIGRATIONS_EXISTS_SQL: &str = StaticSql::dml(
    "SELECT to_regclass(format('%I.orchestration_schema_migrations', current_schema())) IS NOT NULL",
)
.as_str();

pub(super) const SELECT_SCHEMA_VERSION_SQL: &str = StaticSql::dml(
    "SELECT schema_version FROM orchestration_schema_migrations WHERE component = $1",
)
.as_str();

pub(super) const UPSERT_SCHEMA_VERSION_SQL: &str = StaticSql::dml(
    "INSERT INTO orchestration_schema_migrations(component, schema_version, applied_at_ms) \
     VALUES ($1, $2, $3) \
     ON CONFLICT (component) DO UPDATE \
     SET schema_version = EXCLUDED.schema_version, \
         applied_at_ms = EXCLUDED.applied_at_ms",
)
.as_str();

pub(super) const ADVISORY_LOCK_SQL: &str =
    StaticSql::dml("SELECT pg_advisory_xact_lock($1::int4, hashtext(current_schema()))").as_str();

pub(super) const COUNT_OPS_SCHEMA_OBJECTS_SQL: &str = StaticSql::dml(
    "SELECT \
         (SELECT COUNT(*) FROM pg_catalog.pg_tables \
          WHERE schemaname = current_schema() \
            AND tablename LIKE 'ops_%' \
            AND tablename <> 'ops_legacy_sqlite_imports') + \
         (SELECT COUNT(*) FROM pg_catalog.pg_index ix \
          JOIN pg_catalog.pg_class i ON i.oid = ix.indexrelid \
          JOIN pg_catalog.pg_class t ON t.oid = ix.indrelid \
          JOIN pg_catalog.pg_namespace n ON n.oid = i.relnamespace \
          LEFT JOIN pg_catalog.pg_constraint con ON con.conindid = ix.indexrelid \
          WHERE n.nspname = current_schema() \
            AND t.relname LIKE 'ops_%' \
            AND t.relname <> 'ops_legacy_sqlite_imports' \
            AND con.oid IS NULL) + \
         (SELECT COUNT(*) FROM pg_catalog.pg_trigger tg \
          JOIN pg_catalog.pg_class c ON c.oid = tg.tgrelid \
          JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
          WHERE n.nspname = current_schema() \
            AND c.relname LIKE 'ops_%' \
            AND c.relname <> 'ops_legacy_sqlite_imports' \
            AND NOT tg.tgisinternal)",
)
.as_str();

pub(super) const LIST_OPS_SCHEMA_OBJECTS_SQL: &str = StaticSql::dml(
    "SELECT 'table'::text AS kind, tablename::text AS name \
     FROM pg_catalog.pg_tables \
     WHERE schemaname = current_schema() \
       AND tablename LIKE 'ops_%' \
       AND tablename <> 'ops_legacy_sqlite_imports' \
     UNION ALL \
     SELECT 'index'::text AS kind, i.relname::text AS name \
     FROM pg_catalog.pg_index ix \
     JOIN pg_catalog.pg_class i ON i.oid = ix.indexrelid \
     JOIN pg_catalog.pg_class t ON t.oid = ix.indrelid \
     JOIN pg_catalog.pg_namespace n ON n.oid = i.relnamespace \
     LEFT JOIN pg_catalog.pg_constraint con ON con.conindid = ix.indexrelid \
     WHERE n.nspname = current_schema() \
       AND t.relname LIKE 'ops_%' \
       AND t.relname <> 'ops_legacy_sqlite_imports' \
       AND con.oid IS NULL \
     UNION ALL \
     SELECT 'trigger'::text AS kind, tg.tgname::text AS name \
     FROM pg_catalog.pg_trigger tg \
     JOIN pg_catalog.pg_class c ON c.oid = tg.tgrelid \
     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
     WHERE n.nspname = current_schema() \
       AND c.relname LIKE 'ops_%' \
       AND c.relname <> 'ops_legacy_sqlite_imports' \
       AND NOT tg.tgisinternal",
)
.as_str();

pub(super) const IDENTITY_SQL: &str = StaticSql::ddl(
    "CREATE TABLE ops_catalog_identity (singleton INTEGER PRIMARY KEY CHECK(singleton=1), destination_id BLOB NOT NULL UNIQUE CHECK(length(destination_id)=16))",
)
.as_str();

pub(super) const IMPORTS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE ops_imports (migration_id BLOB PRIMARY KEY NOT NULL CHECK(length(migration_id)=16), workspace_id BLOB NOT NULL CHECK(length(workspace_id)=16), destination_id BLOB NOT NULL CHECK(length(destination_id)=16), source_revision INTEGER NOT NULL CHECK(source_revision>=1), phase INTEGER NOT NULL CHECK(phase IN(0,1,2,3)), next_cursor BLOB CHECK(next_cursor IS NULL OR length(next_cursor) BETWEEN 1 AND 512), page_count INTEGER NOT NULL CHECK(page_count>=0), record_count INTEGER NOT NULL CHECK(record_count>=0), import_digest BLOB NOT NULL CHECK(length(import_digest)=32), verified_pages INTEGER NOT NULL CHECK(verified_pages BETWEEN 0 AND page_count), verify_digest BLOB NOT NULL CHECK(length(verify_digest)=32), FOREIGN KEY(destination_id) REFERENCES ops_catalog_identity(destination_id), CHECK(phase NOT IN(1,2) OR page_count>=5), CHECK((phase=0 AND next_cursor IS NOT NULL) OR (phase IN(1,2) AND next_cursor IS NULL) OR phase=3), CHECK(phase!=2 OR (verified_pages=page_count AND import_digest=verify_digest)))",
)
.as_str();

pub(super) const IMPORT_INDEX_SQL: &str = StaticSql::ddl(
    "CREATE UNIQUE INDEX ops_imports_workspace_owner_idx ON ops_imports(workspace_id) WHERE phase!=3",
)
.as_str();

pub(super) const PAGES_SQL: &str = StaticSql::ddl(
    "CREATE TABLE ops_import_pages (migration_id BLOB NOT NULL REFERENCES ops_imports(migration_id) CHECK(length(migration_id)=16), ordinal INTEGER NOT NULL CHECK(ordinal>=0), cursor BLOB NOT NULL CHECK(length(cursor) BETWEEN 1 AND 512), next_cursor BLOB CHECK(next_cursor IS NULL OR length(next_cursor) BETWEEN 1 AND 512), table_kind INTEGER NOT NULL CHECK(table_kind BETWEEN 0 AND 4), record_count INTEGER NOT NULL CHECK(record_count BETWEEN 0 AND 64), digest BLOB NOT NULL CHECK(length(digest)=32), PRIMARY KEY(migration_id,ordinal), UNIQUE(migration_id,cursor))",
)
.as_str();

pub(super) const SELECT_VERIFIED_IMPORT_MIGRATION_SQL: &str = StaticSql::dml(
    "SELECT substr(migration_id,1,17) FROM ops_imports WHERE workspace_id=?1 AND destination_id=?2 AND phase=2",
)
.as_str();

pub(super) const EXISTS_ACTIVE_WORKSPACE_IMPORT_SQL: &str =
    StaticSql::dml("SELECT EXISTS(SELECT 1 FROM ops_imports WHERE workspace_id=?1 AND phase!=3)")
        .as_str();

pub(super) const INSERT_IMPORT_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_imports(migration_id,workspace_id,destination_id,source_revision,phase,next_cursor,page_count,record_count,import_digest,verified_pages,verify_digest) VALUES(?1,?2,?3,?4,0,?5,0,0,?6,0,?6)",
)
.as_str();

pub(super) const SELECT_CATALOG_DESTINATION_SQL: &str = StaticSql::dml(
    "SELECT substr(destination_id,1,17) FROM ops_catalog_identity WHERE singleton=1",
)
.as_str();

pub(super) const PROBE_CATALOG_SQL: &str = StaticSql::dml("SELECT 1::bigint").as_str();

pub(super) const INSERT_CATALOG_IDENTITY_SQL: &str =
    StaticSql::dml("INSERT INTO ops_catalog_identity(singleton,destination_id) VALUES(1,?1)")
        .as_str();

pub(super) const SELECT_IMPORT_PROGRESS_SQL: &str = StaticSql::dml(
    "SELECT substr(workspace_id,1,17),substr(destination_id,1,17),source_revision,phase,substr(next_cursor,1,513),page_count,record_count,substr(import_digest,1,33),verified_pages,substr(verify_digest,1,33) FROM ops_imports WHERE migration_id=?1",
)
.as_str();
