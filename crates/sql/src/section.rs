//! A section over one table of the host's database, described instead of written.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::time::Duration;

use async_trait::async_trait;
use futures::TryStreamExt as _;
use sqlx::{AssertSqlSafe, PgPool};
use tabula_core::{
    EraseContext, ErasePolicy, ExportPolicy, ExtractContext, Namespace, Partition, PlanContext,
    RowSink, Section, SectionEraser, SectionError, SectionInfo, SubjectRef, TaskClass,
};
use tokio::sync::OnceCell;

use crate::ident::{Ident, InvalidIdent};

/// What erasing a row does.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SqlErase {
    /// Deletes the subject's rows.
    Delete,
    /// Overwrites columns of the subject's rows, keeping the rows (pseudonymisation). The
    /// subject column must be among them, so an overwritten row no longer matches the subject
    /// and a replay finds nothing left.
    Update(Vec<(String, SqlValue)>),
}

/// A value [`SqlErase::Update`] writes.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SqlValue {
    /// `NULL`.
    Null,
    /// The column's default.
    Default,
    /// A constant, cast to the column's type.
    Text(String),
}

/// The table a [`SqlSection`] reads, and how it finds and erases a subject's rows.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct SqlTable {
    /// The schema; `public` by default.
    pub schema: String,
    /// The table.
    pub table: String,
    /// The column holding the subject's id, or its identifier in the section's namespace.
    pub subject_column: String,
    /// The column holding the tenant, compared with the subject's tenant; unset for a table
    /// of a single-tenant host.
    pub tenant_column: Option<String>,
    /// A unique, ordered column that pages the subject's rows (usually the primary key).
    ///
    /// Each partition's bounds hold the key of its first row and of the next partition's, and
    /// travel with the task (stored in the job's task, sent to a remote worker). `Debug` of a
    /// partition leaves them out, but prefer a key that is not itself personal data.
    pub key_column: String,
    /// The columns exported, in this order; empty exports every column.
    pub columns: Vec<String>,
    /// Rows per partition: one extract task each. 1000 by default.
    pub rows_per_partition: u32,
    /// What erasure does.
    pub erase: SqlErase,
    /// Rows erased per batch, one short statement each. 500 by default.
    pub erase_batch: u32,
}

impl SqlTable {
    /// `public.<table>`, keyed by `key_column`, the subject in `subject_column`, every column
    /// exported, rows deleted on erasure.
    pub fn new(
        table: impl Into<String>,
        subject_column: impl Into<String>,
        key_column: impl Into<String>,
    ) -> Self {
        Self {
            schema: "public".to_owned(),
            table: table.into(),
            subject_column: subject_column.into(),
            tenant_column: None,
            key_column: key_column.into(),
            columns: Vec::new(),
            rows_per_partition: 1000,
            erase: SqlErase::Delete,
            erase_batch: 500,
        }
    }
}

/// Why a [`SqlTable`] cannot make a section.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidSqlSection {
    /// A name is not a plain identifier.
    #[error(transparent)]
    Ident(#[from] InvalidIdent),
    /// `rows_per_partition` or `erase_batch` is 0.
    #[error("rows_per_partition and erase_batch must be positive")]
    Zero,
    /// An update erasure does not overwrite the subject column, so it would never finish.
    #[error("an update erasure must overwrite the subject column {0}")]
    UpdateKeepsSubject(String),
    /// An update erasure overwrites nothing.
    #[error("an update erasure must overwrite at least one column")]
    UpdateNothing,
}

/// Checked names, ready to splice.
#[derive(Clone, Debug)]
struct Names {
    schema: Ident,
    table: Ident,
    subject: Ident,
    tenant: Option<Ident>,
    key: Ident,
    columns: Vec<Ident>,
    update: Vec<(Ident, SqlValue)>,
}

impl Names {
    fn qualified(&self) -> String {
        format!("{}.{}", self.schema, self.table)
    }
}

/// Column types, read from the catalog on first use.
#[derive(Debug)]
struct Types(HashMap<String, String>);

impl Types {
    fn of(&self, column: &Ident) -> Result<&str, SectionError> {
        self.0
            .get(column.as_str())
            .map(String::as_str)
            .ok_or_else(|| {
                SectionError::permanent(format!("column {} does not exist", column.as_str()))
            })
    }
}

/// A section over one table, built from a description.
///
/// Plan pages the subject's rows by key, extract reads a page as JSON objects
/// (`row_to_json`), erase deletes or overwrites a batch at a time, and verify checks that no
/// row of the subject remains.
///
/// Statements are built from checked identifiers and the column types Postgres reports, and
/// every value is a bound parameter. Error messages carry the SQLSTATE, never the database's
/// own text, which may quote the subject's identifier.
pub struct SqlSection {
    name: String,
    info: SectionInfo,
    export: ExportPolicy,
    erase_policy: ErasePolicy,
    namespace: Option<Namespace>,
    class: Option<TaskClass>,
    timeout: Option<Duration>,
    after: Vec<&'static str>,
    pool: PgPool,
    names: Names,
    rows_per_partition: u32,
    erase_batch: u32,
    erase: SqlErase,
    types: OnceCell<Types>,
}

impl std::fmt::Debug for SqlSection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlSection")
            .field("name", &self.name)
            .field("table", &self.names.qualified())
            .finish_non_exhaustive()
    }
}

impl SqlSection {
    /// The section `name` over `table` in `pool`'s database: exported, erased explicitly
    /// (`ErasePolicy::Explicit`) unless changed with the `with_` methods.
    ///
    /// # Errors
    /// [`InvalidSqlSection`] for a name that is not a plain identifier, a zero batch size, or
    /// an update erasure that does not overwrite the subject column.
    pub fn new(
        name: impl Into<String>,
        info: SectionInfo,
        pool: PgPool,
        table: SqlTable,
    ) -> Result<Self, InvalidSqlSection> {
        if table.rows_per_partition == 0 || table.erase_batch == 0 {
            return Err(InvalidSqlSection::Zero);
        }
        let subject = Ident::new(table.subject_column)?;
        let update = match &table.erase {
            SqlErase::Delete => Vec::new(),
            SqlErase::Update(set) => {
                if set.is_empty() {
                    return Err(InvalidSqlSection::UpdateNothing);
                }
                let set = set
                    .iter()
                    .map(|(column, value)| Ok((Ident::new(column.clone())?, value.clone())))
                    .collect::<Result<Vec<_>, InvalidIdent>>()?;
                if !set.iter().any(|(column, _)| *column == subject) {
                    return Err(InvalidSqlSection::UpdateKeepsSubject(
                        subject.as_str().to_owned(),
                    ));
                }
                set
            }
        };
        let names = Names {
            schema: Ident::new(table.schema)?,
            table: Ident::new(table.table)?,
            subject,
            tenant: table.tenant_column.map(Ident::new).transpose()?,
            key: Ident::new(table.key_column)?,
            columns: table
                .columns
                .into_iter()
                .map(Ident::new)
                .collect::<Result<_, _>>()?,
            update,
        };
        Ok(Self {
            name: name.into(),
            info,
            export: ExportPolicy::Exported,
            erase_policy: ErasePolicy::Explicit,
            namespace: None,
            class: None,
            timeout: None,
            after: Vec::new(),
            pool,
            names,
            rows_per_partition: table.rows_per_partition,
            erase_batch: table.erase_batch,
            erase: table.erase,
            types: OnceCell::new(),
        })
    }

    /// Sets the export policy.
    #[must_use]
    pub fn with_export_policy(mut self, policy: ExportPolicy) -> Self {
        self.export = policy;
        self
    }

    /// Sets the erase policy, such as `RetainedPseudonymised` for an update erasure.
    #[must_use]
    pub fn with_erase_policy(mut self, policy: ErasePolicy) -> Self {
        self.erase_policy = policy;
        self
    }

    /// Matches the subject column against the subject's identifier in `namespace`, not its id.
    #[must_use]
    pub fn with_namespace(mut self, namespace: Namespace) -> Self {
        self.namespace = Some(namespace);
        self
    }

    /// Runs the section's tasks in `class`.
    #[must_use]
    pub fn with_task_class(mut self, class: TaskClass) -> Self {
        self.class = Some(class);
        self
    }

    /// Limits each call, as [`Section::timeout`].
    #[must_use]
    pub const fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Erases only after these sections, as [`SectionEraser::after`]: a table with a foreign
    /// key to another goes first, so list it in the other's.
    #[must_use]
    pub fn erase_after(mut self, sections: impl IntoIterator<Item = &'static str>) -> Self {
        self.after = sections.into_iter().collect();
        self
    }

    /// The table, as `(schema, table)`, for [`Coverage`](crate::Coverage).
    #[must_use]
    pub fn table(&self) -> (&str, &str) {
        (self.names.schema.as_str(), self.names.table.as_str())
    }

    async fn types(&self) -> Result<&Types, SectionError> {
        self.types
            .get_or_try_init(|| async {
                // The type's own name, without its modifier: a cast to `varchar(4)` or
                // `numeric(10,2)` truncates or rounds, so two subjects could match the same rows,
                // and `character` or `bit` without a length means a length of 1. A domain is
                // replaced by its base type for the same reason.
                let rows: Vec<(String, String)> = sqlx::query_as(
                    "SELECT a.attname::text, format('%I.%I', tn.nspname, t.typname) \
                     FROM pg_catalog.pg_attribute a \
                     JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
                     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                     JOIN pg_catalog.pg_type d ON d.oid = a.atttypid \
                     JOIN pg_catalog.pg_type t \
                       ON t.oid = CASE WHEN d.typtype = 'd' THEN d.typbasetype ELSE d.oid END \
                     JOIN pg_catalog.pg_namespace tn ON tn.oid = t.typnamespace \
                     WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 \
                     AND NOT a.attisdropped",
                )
                .bind(self.names.schema.as_str())
                .bind(self.names.table.as_str())
                .fetch_all(&self.pool)
                .await
                .map_err(db_error)?;
                if rows.is_empty() {
                    return Err(SectionError::permanent(format!(
                        "table {} does not exist",
                        self.names.qualified()
                    )));
                }
                let types = Types(rows.into_iter().collect());
                let n = &self.names;
                for column in [&n.subject, &n.key]
                    .into_iter()
                    .chain(&n.tenant)
                    .chain(&n.columns)
                    .chain(n.update.iter().map(|(c, _)| c))
                {
                    types.of(column)?;
                }
                Ok(types)
            })
            .await
    }

    /// The subject's value for the subject column.
    fn subject_value<'a>(
        &self,
        subject: &'a SubjectRef,
        identifier: Option<&'a str>,
    ) -> Result<&'a str, SectionError> {
        match &self.namespace {
            None => Ok(subject.id()),
            Some(namespace) => identifier.ok_or_else(|| {
                SectionError::permanent(format!(
                    "the job has no identifier in namespace {namespace}"
                ))
            }),
        }
    }

    /// `subject = $1::type [AND tenant = $2::type]`, and the next free parameter.
    fn subject_filter(&self, types: &Types) -> Result<(String, usize), SectionError> {
        let n = &self.names;
        let mut filter = format!("{} = $1::{}", n.subject, types.of(&n.subject)?);
        let mut next = 2;
        if let Some(tenant) = &n.tenant {
            let _ = write!(filter, " AND {tenant} = $2::{}", types.of(tenant)?);
            next = 3;
        }
        Ok((filter, next))
    }

    fn bind_subject<'q, O>(
        &self,
        query: sqlx::query::QueryAs<'q, sqlx::Postgres, O, sqlx::postgres::PgArguments>,
        value: &'q str,
        subject: &'q SubjectRef,
    ) -> sqlx::query::QueryAs<'q, sqlx::Postgres, O, sqlx::postgres::PgArguments> {
        let query = query.bind(value);
        if self.names.tenant.is_some() {
            query.bind(subject.tenant().as_str())
        } else {
            query
        }
    }
}

/// A database failure as a section error: the SQLSTATE and class only, since the server's
/// message may quote a bound value. Malformed input is permanent; the rest may pass on retry.
#[expect(
    clippy::needless_pass_by_value,
    reason = "used as a `map_err` callback"
)]
fn db_error(err: sqlx::Error) -> SectionError {
    match &err {
        sqlx::Error::Database(db) => {
            let code = db
                .code()
                .map_or_else(String::new, std::borrow::Cow::into_owned);
            let message = format!("database error {code}");
            // Class 22 (data exception) and 42 (syntax or access rule) will not change on retry.
            if code.starts_with("22") || code.starts_with("42") {
                SectionError::permanent(message)
            } else {
                SectionError::transient(message)
            }
        }
        sqlx::Error::PoolTimedOut => SectionError::transient("database pool timed out"),
        sqlx::Error::Io(_) | sqlx::Error::Tls(_) | sqlx::Error::Protocol(_) => {
            SectionError::transient("database connection failed")
        }
        _ => SectionError::transient("database call failed"),
    }
}

#[async_trait]
impl Section for SqlSection {
    fn name(&self) -> &str {
        &self.name
    }

    fn describe(&self) -> SectionInfo {
        self.info.clone()
    }

    fn export_policy(&self) -> ExportPolicy {
        self.export.clone()
    }

    fn erase_policy(&self) -> ErasePolicy {
        self.erase_policy.clone()
    }

    fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    fn task_class(&self, _cost: u64) -> Option<TaskClass> {
        self.class.clone()
    }

    fn namespace(&self) -> Option<Namespace> {
        self.namespace.clone()
    }

    async fn plan(&self, cx: &PlanContext<'_>) -> Result<Vec<Partition>, SectionError> {
        let types = self.types().await?;
        let value = self.subject_value(cx.subject, cx.identifier)?;
        let (filter, next) = self.subject_filter(types)?;
        let n = &self.names;
        // Every page's first key, in key order: deterministic for unchanged data, and a row
        // added between plan and extract still falls into some page. A number is carried as
        // its text: a JSON number past the 64-bit range would be read back as a rounded float,
        // and a rounded start key could skip rows.
        let sql = format!(
            "SELECT CASE WHEN jsonb_typeof(to_jsonb(k)) = 'number' THEN to_jsonb(k::text) \
             ELSE to_jsonb(k) END::text, rn FROM (SELECT {key} AS k, \
             row_number() OVER (ORDER BY {key}) AS rn FROM {table} WHERE {filter}) s \
             WHERE (rn - 1) % ${next} = 0 ORDER BY k",
            key = n.key,
            table = n.qualified(),
        );
        let query = sqlx::query_as::<_, (String, i64)>(AssertSqlSafe(sql));
        let starts: Vec<(String, i64)> = self
            .bind_subject(query, value, cx.subject)
            .bind(i64::from(self.rows_per_partition))
            .fetch_all(&self.pool)
            .await
            .map_err(db_error)?;
        let parsed = starts
            .iter()
            .map(|(key, _)| {
                serde_json::from_str::<serde_json::Value>(key)
                    .map_err(|_| SectionError::permanent("a key does not read back as JSON"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(parsed
            .iter()
            .enumerate()
            .map(|(i, from)| Partition {
                bounds: serde_json::json!({
                    "from": from,
                    "to": parsed.get(i + 1),
                }),
                cost: u64::from(self.rows_per_partition),
            })
            .collect())
    }

    async fn extract(
        &self,
        cx: &ExtractContext<'_>,
        sink: &mut dyn RowSink,
    ) -> Result<(), SectionError> {
        let types = self.types().await?;
        let value = self.subject_value(cx.subject, cx.identifier)?;
        let (filter, next) = self.subject_filter(types)?;
        let n = &self.names;
        let key_type = types.of(&n.key)?;
        let from = cx
            .partition
            .bounds
            .get("from")
            .filter(|v| !v.is_null())
            .ok_or_else(|| SectionError::permanent("the partition has no start key"))?;
        let to = cx.partition.bounds.get("to").filter(|v| !v.is_null());
        let columns = if n.columns.is_empty() {
            "*".to_owned()
        } else {
            n.columns
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        };
        let mut bounds = format!(
            "{key} >= (${next}::jsonb #>> '{{}}')::{key_type}",
            key = n.key
        );
        if to.is_some() {
            let _ = write!(
                bounds,
                " AND {key} < (${}::jsonb #>> '{{}}')::{key_type}",
                next + 1,
                key = n.key
            );
        }
        let sql = format!(
            "SELECT row_to_json(r)::text FROM (SELECT {columns} FROM {table} \
             WHERE {filter} AND {bounds} ORDER BY {key}) r",
            table = n.qualified(),
            key = n.key,
        );
        let query = sqlx::query_as::<_, (String,)>(AssertSqlSafe(sql));
        let mut query = self
            .bind_subject(query, value, cx.subject)
            .bind(from.to_string());
        if let Some(to) = to {
            query = query.bind(to.to_string());
        }
        let mut rows = query.fetch(&self.pool);
        while let Some((row,)) = rows.try_next().await.map_err(db_error)? {
            let row = serde_json::from_str(&row)
                .map_err(|_| SectionError::permanent("a row does not read back as JSON"))?;
            sink.push(row).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl SectionEraser for SqlSection {
    fn name(&self) -> &str {
        &self.name
    }

    fn after(&self) -> &[&str] {
        &self.after
    }

    async fn erase(&self, cx: &EraseContext<'_>, _batch: &Partition) -> Result<u64, SectionError> {
        let types = self.types().await?;
        let value = self.subject_value(cx.subject, cx.identifier)?;
        let (filter, next) = self.subject_filter(types)?;
        let n = &self.names;
        let table = n.qualified();
        // A row is named by its table and `ctid`: the children of a partitioned or inherited
        // table each number their rows, so a `ctid` alone can name another subject's row. The
        // `ctid = ANY` keeps the row lookup a TID scan.
        let batch = format!(
            "WITH batch AS MATERIALIZED \
             (SELECT tableoid AS t, ctid AS c FROM {table} WHERE {filter} LIMIT ${next})"
        );
        let rows = "ctid = ANY(ARRAY(SELECT c FROM batch)) \
                    AND (tableoid, ctid) IN (SELECT t, c FROM batch)";
        let mut texts = Vec::new();
        let sql = match &self.erase {
            SqlErase::Delete => format!("{batch} DELETE FROM {table} WHERE {rows} RETURNING false"),
            SqlErase::Update(_) => {
                let mut sets = Vec::new();
                for (column, value) in &n.update {
                    sets.push(match value {
                        SqlValue::Null => format!("{column} = NULL"),
                        SqlValue::Default => format!("{column} = DEFAULT"),
                        SqlValue::Text(text) => {
                            texts.push(text.as_str());
                            format!("{column} = ${}::{}", next + texts.len(), types.of(column)?)
                        } // `SqlValue` is this crate's own; every variant is handled above.
                    });
                }
                // Whether each overwritten row still matches the subject, read from its new
                // values.
                format!(
                    "{batch} UPDATE {table} SET {} WHERE {rows} RETURNING ({filter})",
                    sets.join(", ")
                )
            }
        };
        let mut query = sqlx::query_as::<_, (Option<bool>,)>(AssertSqlSafe(sql)).bind(value);
        if n.tenant.is_some() {
            query = query.bind(cx.subject.tenant().as_str());
        }
        query = query.bind(i64::from(self.erase_batch));
        for text in texts {
            query = query.bind(text);
        }
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        let erased = query.fetch_all(&mut *tx).await.map_err(db_error)?;
        if erased.iter().any(|(matches,)| *matches == Some(true)) {
            // The value written equals the subject's (a constant or the column's default):
            // the rows would match again on every batch, and the erasure would never finish.
            tx.rollback().await.map_err(db_error)?;
            return Err(SectionError::permanent(format!(
                "the update erasure leaves rows matching the subject: the value it writes to {} \
                 equals the subject's",
                n.subject.as_str()
            )));
        }
        tx.commit().await.map_err(db_error)?;
        Ok(u64::try_from(erased.len()).unwrap_or(u64::MAX))
    }

    async fn verify_erased(&self, cx: &EraseContext<'_>) -> Result<bool, SectionError> {
        let types = self.types().await?;
        let value = self.subject_value(cx.subject, cx.identifier)?;
        let (filter, _) = self.subject_filter(types)?;
        let sql = format!(
            "SELECT EXISTS (SELECT 1 FROM {} WHERE {filter})",
            self.names.qualified()
        );
        let query = sqlx::query_as::<_, (bool,)>(AssertSqlSafe(sql));
        let (remains,) = self
            .bind_subject(query, value, cx.subject)
            .fetch_one(&self.pool)
            .await
            .map_err(db_error)?;
        Ok(!remains)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pool() -> PgPool {
        sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/none")
            .expect("a lazy pool")
    }

    fn info() -> SectionInfo {
        SectionInfo::new("orders", "contract", "10 years", "none")
    }

    #[tokio::test]
    async fn descriptions_are_checked() {
        let ok = SqlTable::new("orders", "user_id", "id");
        assert!(SqlSection::new("orders", info(), pool(), ok.clone()).is_ok());

        let mut bad = ok.clone();
        bad.table = "orders; drop table x".to_owned();
        assert!(matches!(
            SqlSection::new("orders", info(), pool(), bad),
            Err(InvalidSqlSection::Ident(_))
        ));

        let mut zero = ok.clone();
        zero.rows_per_partition = 0;
        assert_eq!(
            SqlSection::new("orders", info(), pool(), zero).err(),
            Some(InvalidSqlSection::Zero)
        );

        let mut keeps = ok.clone();
        keeps.erase = SqlErase::Update(vec![("email".to_owned(), SqlValue::Null)]);
        assert_eq!(
            SqlSection::new("orders", info(), pool(), keeps).err(),
            Some(InvalidSqlSection::UpdateKeepsSubject("user_id".to_owned()))
        );
    }
}
