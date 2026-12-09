//! `SqlSection` and `Coverage` against Postgres, through the section conformance kit.
#![cfg(feature = "integration")]

#[path = "../../store-pg/tests/support/mod.rs"]
#[expect(
    dead_code,
    reason = "the shared harness also migrates tabula's schema, unused here"
)]
mod support;

use async_trait::async_trait;
use sqlx::PgPool;
use tabula_core::{
    ErasePolicy, ExtractContext, JobId, Namespace, PlanContext, RowSink, Section, SectionError,
    SectionInfo, SubjectIdentifiers, SubjectRef, TenantId,
};
use tabula_sql::{Coverage, SqlErase, SqlSection, SqlTable, SqlValue};
use tabula_testkit::conformance::{check_erasure, check_export};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

fn info() -> SectionInfo {
    SectionInfo::new("orders", "contract", "10 years", "none")
}

async fn seed(pool: &PgPool) {
    for statement in [
        "CREATE TABLE orders (id bigint PRIMARY KEY, user_id uuid, total numeric NOT NULL, note text)",
        "CREATE TABLE contacts (id uuid PRIMARY KEY, tenant text NOT NULL, email text, phone text)",
        "CREATE TABLE audit_log (id bigserial PRIMARY KEY, user_id uuid)",
        "CREATE TABLE settings (key text PRIMARY KEY, value text)",
    ] {
        sqlx::query(statement).execute(pool).await.expect(statement);
    }
}

async fn orders_for(pool: &PgPool, user: Uuid, ids: std::ops::Range<i64>) {
    for id in ids {
        sqlx::query("INSERT INTO orders (id, user_id, total, note) VALUES ($1, $2, $3, 'n')")
            .bind(id)
            .bind(user)
            .bind(i32::try_from(id).expect("small") * 10)
            .execute(pool)
            .await
            .expect("order");
    }
}

/// Collects rows.
#[derive(Default)]
struct Rows(Vec<serde_json::Value>);

#[async_trait]
impl RowSink for Rows {
    async fn push(&mut self, row: serde_json::Value) -> Result<(), SectionError> {
        self.0.push(row);
        Ok(())
    }
}

async fn export(section: &SqlSection, subject: &SubjectRef) -> Vec<serde_json::Value> {
    let now = OffsetDateTime::now_utc();
    let job = JobId::new();
    let plan = section
        .plan(&PlanContext::new(
            subject,
            now,
            job,
            CancellationToken::new(),
        ))
        .await
        .expect("plan");
    let mut rows = Rows::default();
    for partition in &plan {
        let cx = ExtractContext::new(subject, partition, now, job, 1, CancellationToken::new());
        section.extract(&cx, &mut rows).await.expect("extract");
    }
    rows.0
}

#[tokio::test]
async fn a_table_is_paged_exported_and_deleted() {
    let pool = support::empty_pool().await;
    seed(&pool).await;
    let user = Uuid::new_v4();
    let other = Uuid::new_v4();
    orders_for(&pool, user, 1..6).await;
    orders_for(&pool, other, 6..8).await;

    let mut table = SqlTable::new("orders", "user_id", "id");
    table.rows_per_partition = 2;
    table.columns = vec!["id".to_owned(), "total".to_owned()];
    table.erase_batch = 2;
    let section = SqlSection::new("orders", info(), pool.clone(), table).expect("section");
    let subject = SubjectRef::new(user.to_string()).expect("subject");

    let now = OffsetDateTime::now_utc();
    let plan = section
        .plan(&PlanContext::new(
            &subject,
            now,
            JobId::new(),
            CancellationToken::new(),
        ))
        .await
        .expect("plan");
    assert_eq!(plan.len(), 3, "5 rows in pages of 2");
    assert_eq!(
        plan[0].bounds,
        serde_json::json!({ "from": "1", "to": "3" })
    );
    assert_eq!(
        plan[2].bounds,
        serde_json::json!({ "from": "5", "to": null })
    );

    let rows = export(&section, &subject).await;
    let ids: Vec<i64> = rows.iter().map(|r| r["id"].as_i64().expect("id")).collect();
    assert_eq!(ids, [1, 2, 3, 4, 5]);
    assert_eq!(rows[0], serde_json::json!({ "id": 1, "total": 10 }));

    let export = check_export(&section, &subject, &SubjectIdentifiers::new(), now)
        .await
        .expect("export conforms");
    assert_eq!(export.rows, 5);
    let erased = check_erasure(
        &section,
        &section,
        &subject,
        &SubjectIdentifiers::new(),
        now,
    )
    .await
    .expect("erasure conforms");
    assert_eq!(erased.erased, 5);
    assert_eq!(erased.batches, 4, "batches of 2, 2, 1, then 0");

    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM orders")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(left, 2, "the other subject's rows stay");
}

#[tokio::test]
async fn a_namespaced_tenant_table_is_pseudonymised() {
    let pool = support::empty_pool().await;
    seed(&pool).await;
    let email = format!("{}@example.org", Uuid::new_v4());
    for tenant in ["acme", "other"] {
        sqlx::query("INSERT INTO contacts (id, tenant, email, phone) VALUES ($1, $2, $3, '555')")
            .bind(Uuid::new_v4())
            .bind(tenant)
            .bind(&email)
            .execute(&pool)
            .await
            .expect("contact");
    }
    let mut table = SqlTable::new("contacts", "email", "id");
    table.tenant_column = Some("tenant".to_owned());
    table.erase = SqlErase::Update(vec![
        ("email".to_owned(), SqlValue::Null),
        ("phone".to_owned(), SqlValue::Text("redacted".to_owned())),
    ]);
    let section = SqlSection::new("contacts", info(), pool.clone(), table)
        .expect("section")
        .with_namespace(Namespace::new("email").expect("namespace"))
        .with_erase_policy(ErasePolicy::RetainedPseudonymised {
            reason: "kept for bookkeeping".to_owned(),
        });
    let subject = SubjectRef::in_tenant(
        TenantId::new("acme").expect("tenant"),
        Uuid::new_v4().to_string(),
    )
    .expect("subject");
    let identifiers = SubjectIdentifiers::new()
        .with(Namespace::new("email").expect("namespace"), email.clone())
        .expect("identifiers");
    let now = OffsetDateTime::now_utc();

    let export = check_export(&section, &subject, &identifiers, now)
        .await
        .expect("export conforms");
    assert_eq!(export.rows, 1, "only the subject's tenant");
    let erased = check_erasure(&section, &section, &subject, &identifiers, now)
        .await
        .expect("erasure conforms");
    assert_eq!(erased.erased, 1);

    let kept: Vec<(String, Option<String>, Option<String>)> =
        sqlx::query_as("SELECT tenant, email, phone FROM contacts ORDER BY tenant")
            .fetch_all(&pool)
            .await
            .expect("rows");
    assert_eq!(
        kept,
        [
            ("acme".to_owned(), None, Some("redacted".to_owned())),
            ("other".to_owned(), Some(email), Some("555".to_owned())),
        ]
    );
}

#[tokio::test]
async fn database_errors_do_not_quote_the_subject() {
    let pool = support::empty_pool().await;
    seed(&pool).await;
    let section = SqlSection::new(
        "orders",
        info(),
        pool,
        SqlTable::new("orders", "user_id", "id"),
    )
    .expect("section");
    // Not a UUID: Postgres refuses the cast and names the value in its message.
    let subject = SubjectRef::new("not-a-uuid-7f3a").expect("subject");
    let err = section
        .plan(&PlanContext::new(
            &subject,
            OffsetDateTime::now_utc(),
            JobId::new(),
            CancellationToken::new(),
        ))
        .await
        .expect_err("refused");
    assert_eq!(err.kind, tabula_core::SectionErrorKind::Permanent);
    assert!(!err.message.contains("not-a-uuid-7f3a"), "{}", err.message);

    let missing = SqlSection::new(
        "gone",
        info(),
        support::empty_pool().await,
        SqlTable::new("nope", "user_id", "id"),
    )
    .expect("section");
    let err = missing
        .plan(&PlanContext::new(
            &subject,
            OffsetDateTime::now_utc(),
            JobId::new(),
            CancellationToken::new(),
        ))
        .await
        .expect_err("no table");
    assert!(err.message.contains("does not exist"), "{}", err.message);
}

#[tokio::test]
async fn coverage_names_what_nothing_covers() {
    let pool = support::empty_pool().await;
    seed(&pool).await;
    let orders = SqlSection::new(
        "orders",
        info(),
        pool.clone(),
        SqlTable::new("orders", "user_id", "id"),
    )
    .expect("section");
    // A foreign table needs no working wrapper to exist.
    for statement in [
        "CREATE FOREIGN DATA WRAPPER nowhere",
        "CREATE SERVER far FOREIGN DATA WRAPPER nowhere",
        "CREATE FOREIGN TABLE remote_contacts (email text) SERVER far",
    ] {
        sqlx::query(statement)
            .execute(&pool)
            .await
            .expect("foreign table");
    }

    let report = Coverage::new(["public"])
        .section(&orders)
        .check(&pool)
        .await
        .expect("checked");
    let uncovered: Vec<_> = report
        .uncovered
        .iter()
        .map(|u| (u.table.1.as_str(), u.columns.clone()))
        .collect();
    assert_eq!(
        uncovered,
        [
            ("audit_log", vec!["user_id".to_owned()]),
            ("contacts", vec!["email".to_owned(), "phone".to_owned()]),
            ("remote_contacts", vec!["email".to_owned()]),
        ]
    );
    assert!(!report.is_complete());
    assert!(
        report
            .to_string()
            .contains("public.audit_log holds subject data")
    );

    let report = Coverage::new(["public"])
        .section(&orders)
        .table("public", "contacts")
        .exempt(
            "public",
            "audit_log",
            "security log, kept 1 year (Art. 17(3)(e))",
        )
        .exempt(
            "public",
            "remote_contacts",
            "read from the CRM's own database",
        )
        .exempt("public", "dropped_table", "left over")
        .check(&pool)
        .await
        .expect("checked");
    assert_eq!(report.uncovered, Vec::new());
    assert_eq!(
        report.stale,
        [("public".to_owned(), "dropped_table".to_owned())]
    );
}

async fn run(pool: &PgPool, statements: &[&'static str]) {
    for statement in statements {
        sqlx::query(*statement)
            .execute(pool)
            .await
            .expect(statement);
    }
}

fn now_plan(subject: &SubjectRef) -> PlanContext<'_> {
    PlanContext::new(
        subject,
        OffsetDateTime::now_utc(),
        JobId::new(),
        CancellationToken::new(),
    )
}

#[tokio::test]
async fn erasure_keeps_to_its_own_partition_of_a_partitioned_table() {
    let pool = support::empty_pool().await;
    run(
        &pool,
        &[
            "CREATE TABLE events (id bigint, user_id uuid, region int) PARTITION BY LIST (region)",
            "CREATE TABLE events_1 PARTITION OF events FOR VALUES IN (1)",
            "CREATE TABLE events_2 PARTITION OF events FOR VALUES IN (2)",
        ],
    )
    .await;
    let user = Uuid::new_v4();
    let other = Uuid::new_v4();
    // The first row of each partition: both have ctid (0,1).
    for (id, who, region) in [(1_i64, user, 1_i32), (2, other, 2)] {
        sqlx::query("INSERT INTO events (id, user_id, region) VALUES ($1, $2, $3)")
            .bind(id)
            .bind(who)
            .bind(region)
            .execute(&pool)
            .await
            .expect("event");
    }
    let section = SqlSection::new(
        "events",
        info(),
        pool.clone(),
        SqlTable::new("events", "user_id", "id"),
    )
    .expect("section");
    let subject = SubjectRef::new(user.to_string()).expect("subject");
    let erased = check_erasure(
        &section,
        &section,
        &subject,
        &SubjectIdentifiers::new(),
        OffsetDateTime::now_utc(),
    )
    .await
    .expect("erasure conforms");
    assert_eq!(erased.erased, 1);
    let left: Vec<(Uuid,)> = sqlx::query_as("SELECT user_id FROM events")
        .fetch_all(&pool)
        .await
        .expect("rows");
    assert_eq!(left, [(other,)], "the other subject's row stays");
}

#[tokio::test]
async fn a_short_tenant_column_does_not_cut_the_tenant() {
    let pool = support::empty_pool().await;
    run(
        &pool,
        &["CREATE TABLE notes (id int PRIMARY KEY, tenant varchar(4), user_id char(8))"],
    )
    .await;
    run(&pool, &["INSERT INTO notes VALUES (1, 'acme', 'u1')"]).await;
    let mut table = SqlTable::new("notes", "user_id", "id");
    table.tenant_column = Some("tenant".to_owned());
    let section = SqlSection::new("notes", info(), pool.clone(), table).expect("section");
    let tenant = |name: &str| TenantId::new(name).expect("tenant");
    let own = SubjectRef::in_tenant(tenant("acme"), "u1").expect("subject");
    assert_eq!(
        export(&section, &own).await.len(),
        1,
        "char(8) pads, still equal"
    );
    let longer = SubjectRef::in_tenant(tenant("acme2"), "u1").expect("subject");
    assert!(
        export(&section, &longer).await.is_empty(),
        "acme2 is not acme"
    );
    let longer_id = SubjectRef::in_tenant(tenant("acme"), "u1-and-more").expect("subject");
    assert_eq!(export(&section, &longer_id).await.len(), 0);
}

#[tokio::test]
async fn a_numeric_key_past_64_bits_keeps_every_row() {
    let pool = support::empty_pool().await;
    run(
        &pool,
        &["CREATE TABLE ledger (id numeric(30,0) PRIMARY KEY, user_id uuid)"],
    )
    .await;
    let user = Uuid::new_v4();
    for id in ["1", "100000000000000010000"] {
        sqlx::query("INSERT INTO ledger VALUES ($1::numeric, $2)")
            .bind(id)
            .bind(user)
            .execute(&pool)
            .await
            .expect("row");
    }
    let mut table = SqlTable::new("ledger", "user_id", "id");
    table.rows_per_partition = 1;
    let section = SqlSection::new("ledger", info(), pool.clone(), table).expect("section");
    let subject = SubjectRef::new(user.to_string()).expect("subject");
    let plan = section.plan(&now_plan(&subject)).await.expect("plan");
    assert_eq!(
        plan[1].bounds,
        serde_json::json!({ "from": "100000000000000010000", "to": null })
    );
    assert_eq!(export(&section, &subject).await.len(), 2);
}

#[tokio::test]
async fn an_update_that_writes_the_subject_back_fails_instead_of_looping() {
    let pool = support::empty_pool().await;
    seed(&pool).await;
    let email = "same@example.org";
    sqlx::query("INSERT INTO contacts (id, tenant, email) VALUES ($1, 'default', $2)")
        .bind(Uuid::new_v4())
        .bind(email)
        .execute(&pool)
        .await
        .expect("contact");
    let mut table = SqlTable::new("contacts", "email", "id");
    table.erase = SqlErase::Update(vec![("email".to_owned(), SqlValue::Text(email.to_owned()))]);
    let section = SqlSection::new("contacts", info(), pool.clone(), table)
        .expect("section")
        .with_namespace(Namespace::new("email").expect("namespace"));
    let subject = SubjectRef::new(Uuid::new_v4().to_string()).expect("subject");
    let identifiers = SubjectIdentifiers::new()
        .with(
            Namespace::new("email").expect("namespace"),
            email.to_owned(),
        )
        .expect("identifiers");
    let err = check_erasure(
        &section,
        &section,
        &subject,
        &identifiers,
        OffsetDateTime::now_utc(),
    )
    .await
    .expect_err("refused");
    let text = format!("{err:?}");
    assert!(text.contains("equals the subject's"), "{text}");
    assert!(!text.contains(email), "{text}");
    let kept: Option<String> = sqlx::query_scalar("SELECT email FROM contacts")
        .fetch_one(&pool)
        .await
        .expect("row");
    assert_eq!(kept.as_deref(), Some(email), "rolled back");
}
