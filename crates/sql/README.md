# tabula-sql

Declarative sections over the host's own Postgres tables, and a check that every table holding
subject data is covered.

```rust,ignore
let mut table = SqlTable::new("contacts", "email", "id");
table.tenant_column = Some("tenant".to_owned());
table.columns = vec!["id".into(), "email".into(), "phone".into(), "created_at".into()];
table.erase = SqlErase::Update(vec![
    ("email".into(), SqlValue::Null),
    ("phone".into(), SqlValue::Text("redacted".into())),
]);
let contacts = SqlSection::new(
    "contacts",
    SectionInfo::new("Your contact details", "contract", "while the account exists", "none"),
    pool.clone(),
    table,
)?
.with_namespace(Namespace::new("email")?)
.with_erase_policy(ErasePolicy::RetainedPseudonymised { reason: "invoices reference the row".into() });

// The section is its own eraser.
let contacts = Arc::new(contacts);
let registry = SectionRegistry::new(vec![contacts.clone() as Arc<dyn Section>])?
    .with_erasers(vec![contacts.clone() as Arc<dyn SectionEraser>])?;
```

## How the section works

| Call | Statement |
|---|---|
| plan | Every `rows_per_partition`-th key of the subject's rows, in key order; a partition is `{"from": key, "to": next key or null}`, a number key as its text. |
| extract | `row_to_json` of the partition's rows, in key order, the listed columns or all. |
| erase | `DELETE`, or `UPDATE ... SET`, of at most `erase_batch` of the subject's rows (by `tableoid` and `ctid`), returning how many. |
| verify | `true` once no row of the subject remains. |

The subject column is compared with the subject's id, or with its identifier when the section
has a namespace; the tenant column, when set, with the subject's tenant. Parameters are cast to
the column types Postgres reports, read once from the catalog, so a `uuid` or `bigint` column
keeps using its index. The types are cast without their modifiers: a cast to `varchar(4)` would
cut a longer id down to one that names another subject.

An update erasure whose written value equals the subject's (the constant, or the column's
default) would leave the rows matching, so the batch is rolled back and the erasure fails
permanently instead of repeating forever.

Partitions follow the rows present when the plan runs. The engine stores a plan together with
the plan task's completion, so a plan that runs again after a failure replaces one that never
took effect.

Identifiers are checked (`[a-z0-9_]`, not starting with a digit) and always quoted; every value
is bound. Error messages give the SQLSTATE only: Postgres's own text can quote the value that
failed, which may be the subject's identifier. Data exceptions (class 22) and syntax or access
errors (class 42) are permanent; the rest are retried.

Run `tabula_testkit::conformance::check_export` and `check_erasure` on each section against
seeded data, as for a hand-written one.

## Coverage

```rust,ignore
#[tokio::test]
async fn every_table_with_subject_data_is_covered() -> Result<(), sqlx::Error> {
    // `orders` and `contacts` are the `SqlSection`s built as above.
    let report = Coverage::new(["public"])
        .section(&orders)
        .section(&contacts)
        .table("public", "accounts") // a hand-written section
        .exempt("public", "audit_log", "security log, kept 1 year (Art. 17(3)(e))")
        .check(&pool)
        .await?;
    assert!(report.is_complete(), "{report}");
    Ok(())
}
```

A table counts as holding subject data when one of its columns is named like
`Coverage::DEFAULT_SUBJECT_COLUMNS` (`user_id`, `subject_id`, `account_id`, `customer_id`,
`email`, `phone`), or the names given to `subject_columns`. Tables, partitioned tables and
foreign tables are checked. Views are not checked, but may be
listed. An exemption for a table that does not exist is reported as stale.

The integration tests need Postgres: `cargo test -p tabula-sql --features integration`, with
`TABULA_TEST_DATABASE_URL` or Docker.
