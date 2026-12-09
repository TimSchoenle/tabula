//! A check that every table holding subject data has a section or a recorded exemption.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use sqlx::PgPool;

use crate::SqlSection;

/// A table, as `(schema, table)`.
pub type Table = (String, String);

/// The tables to check and what covers them.
///
/// Build it in a test of the host and fail the test unless [`CoverageReport::is_complete`],
/// so a migration that adds a column like `user_id` cannot ship without a decision about its
/// data.
#[derive(Clone, Debug, Default)]
pub struct Coverage {
    schemas: BTreeSet<String>,
    subject_columns: BTreeSet<String>,
    covered: BTreeSet<Table>,
    exempt: BTreeMap<Table, String>,
}

/// A table holding subject data that nothing covers.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Uncovered {
    /// The table.
    pub table: Table,
    /// Its columns whose names mark subject data.
    pub columns: Vec<String>,
}

/// What [`Coverage::check`] found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct CoverageReport {
    /// Tables with a subject column and neither a section nor an exemption.
    pub uncovered: Vec<Uncovered>,
    /// Covered or exempt tables that do not exist (any more) in the checked schemas: the entry
    /// is stale and should go.
    pub stale: Vec<Table>,
}

impl CoverageReport {
    /// Whether every table is covered and no entry is stale.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.uncovered.is_empty() && self.stale.is_empty()
    }
}

impl fmt::Display for CoverageReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_complete() {
            return f.write_str("every table holding subject data is covered");
        }
        for u in &self.uncovered {
            writeln!(
                f,
                "{}.{} holds subject data ({}) but has no section and no exemption",
                u.table.0,
                u.table.1,
                u.columns.join(", ")
            )?;
        }
        for (schema, table) in &self.stale {
            writeln!(
                f,
                "{schema}.{table} is covered or exempt but does not exist"
            )?;
        }
        Ok(())
    }
}

impl Coverage {
    /// The columns that mark subject data unless others are named.
    pub const DEFAULT_SUBJECT_COLUMNS: [&'static str; 6] = [
        "user_id",
        "subject_id",
        "account_id",
        "customer_id",
        "email",
        "phone",
    ];

    /// Checks the tables of `schemas`, with [`Self::DEFAULT_SUBJECT_COLUMNS`].
    pub fn new(schemas: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            schemas: schemas.into_iter().map(Into::into).collect(),
            subject_columns: Self::DEFAULT_SUBJECT_COLUMNS
                .iter()
                .map(|&c| c.to_owned())
                .collect(),
            ..Self::default()
        }
    }

    /// Replaces the column names that mark subject data.
    #[must_use]
    pub fn subject_columns(mut self, columns: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.subject_columns = columns.into_iter().map(Into::into).collect();
        self
    }

    /// Counts `section`'s table as covered.
    #[must_use]
    pub fn section(self, section: &SqlSection) -> Self {
        let (schema, table) = section.table();
        self.table(schema, table)
    }

    /// Counts a table as covered by a hand-written section.
    #[must_use]
    pub fn table(mut self, schema: impl Into<String>, table: impl Into<String>) -> Self {
        self.covered.insert((schema.into(), table.into()));
        self
    }

    /// Records that a table holds subject data on purpose and is not exported or erased by
    /// tabula, and why: the reason belongs in the host's records of processing.
    #[must_use]
    pub fn exempt(
        mut self,
        schema: impl Into<String>,
        table: impl Into<String>,
        reason: impl Into<String>,
    ) -> Self {
        self.exempt
            .insert((schema.into(), table.into()), reason.into());
        self
    }

    /// Reads the catalog and compares.
    ///
    /// # Errors
    /// The database error of the catalog query.
    pub async fn check(&self, pool: &PgPool) -> Result<CoverageReport, sqlx::Error> {
        let schemas: Vec<String> = self.schemas.iter().cloned().collect();
        let columns: Vec<String> = self.subject_columns.iter().cloned().collect();
        let rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT n.nspname::text, c.relname::text, a.attname::text \
             FROM pg_catalog.pg_attribute a \
             JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relkind IN ('r', 'p', 'f') AND NOT c.relispartition \
             AND n.nspname = ANY($1) AND a.attname = ANY($2) \
             AND a.attnum > 0 AND NOT a.attisdropped \
             ORDER BY 1, 2, 3",
        )
        .bind(&schemas)
        .bind(&columns)
        .fetch_all(pool)
        .await?;
        let existing: Vec<(String, String)> = sqlx::query_as(
            "SELECT n.nspname::text, c.relname::text FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND n.nspname = ANY($1)",
        )
        .bind(&schemas)
        .fetch_all(pool)
        .await?;
        let existing: BTreeSet<Table> = existing.into_iter().collect();
        let mut found: BTreeMap<Table, Vec<String>> = BTreeMap::new();
        for (schema, table, column) in rows {
            found.entry((schema, table)).or_default().push(column);
        }
        let uncovered = found
            .iter()
            .filter(|(t, _)| !self.covered.contains(*t) && !self.exempt.contains_key(*t))
            .map(|(table, columns)| Uncovered {
                table: table.clone(),
                columns: columns.clone(),
            })
            .collect();
        let stale = self
            .covered
            .iter()
            .chain(self.exempt.keys())
            .filter(|t| !existing.contains(*t))
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        Ok(CoverageReport { uncovered, stale })
    }
}
