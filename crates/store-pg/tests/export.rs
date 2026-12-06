//! Exported migrations build the same schema as `migrate`. Needs Docker or
//! `TABULA_TEST_DATABASE_URL`.
#![cfg(feature = "integration")]

mod support;

use sqlx::PgPool;
use tabula_store_pg::migrations;

/// Everything about the `tabula` schema an external tool could get wrong: columns, constraints
/// and indexes, as Postgres itself describes them.
async fn describe(pool: &PgPool) -> Vec<String> {
    let columns: Vec<(String,)> = sqlx::query_as(
        "SELECT table_name || '.' || column_name || ' ' || data_type || ' ' || is_nullable \
         || ' ' || coalesce(column_default, '') \
         FROM information_schema.columns WHERE table_schema = 'tabula' \
         AND table_name <> '_sqlx_migrations'",
    )
    .fetch_all(pool)
    .await
    .expect("columns");
    let constraints: Vec<(String,)> = sqlx::query_as(
        "SELECT c.conrelid::regclass::text || ' ' || c.conname || ' ' || \
         pg_get_constraintdef(c.oid) || ' ' || c.convalidated \
         FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace \
         WHERE n.nspname = 'tabula' AND c.conrelid::regclass::text <> 'tabula._sqlx_migrations'",
    )
    .fetch_all(pool)
    .await
    .expect("constraints");
    let indexes: Vec<(String,)> = sqlx::query_as(
        "SELECT i.indexdef || ' ' || x.indisvalid FROM pg_indexes i \
         JOIN pg_class c ON c.relname = i.indexname \
         JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = i.schemaname \
         JOIN pg_index x ON x.indexrelid = c.oid \
         WHERE i.schemaname = 'tabula' AND i.tablename <> '_sqlx_migrations'",
    )
    .fetch_all(pool)
    .await
    .expect("indexes");
    let mut all: Vec<String> = columns
        .into_iter()
        .chain(constraints)
        .chain(indexes)
        .map(|(line,)| line)
        .collect();
    all.sort();
    all
}

/// Pins the export against `migrate`: running the exported SQL in order, as a migration tool
/// does, gives the same schema.
#[tokio::test]
async fn exported_migrations_build_the_same_schema_as_migrate() {
    let migrated = support::fresh_pool().await;
    let exported = support::empty_pool().await;
    for migration in migrations() {
        // One script per migration, as Flyway and Liquibase (`splitStatements:false`) send it.
        sqlx::raw_sql(sqlx::AssertSqlSafe(migration.sql))
            .execute(&exported)
            .await
            .unwrap_or_else(|err| panic!("migration {}: {err}", migration.version));
    }
    let expected = describe(&migrated).await;
    assert!(
        expected.iter().any(|line| line.starts_with("jobs.id ")),
        "the description reads the schema"
    );
    assert_eq!(describe(&exported).await, expected);
}
