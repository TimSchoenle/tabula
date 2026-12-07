//! This crate's migrations as plain SQL files, for hosts that run migrations with their own tool
//! (Flyway, Liquibase, Atlas) instead of [`migrate`](crate::migrate).
//!
//! Pick one way per database and keep it: [`migrate`](crate::migrate) records what it applied in
//! `tabula._sqlx_migrations`, an external tool in its own history table, and neither reads the
//! other's. A database moved from one to the other needs the new tool's baseline set to the last
//! version already applied.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::{fs, io};

use sha2::{Digest as _, Sha384};

/// Name of the checksum file every export writes, in the format `sha384sum --check` reads.
pub const CHECKSUM_FILE: &str = "SHA384SUMS";

/// One migration of this crate.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SqlMigration {
    /// Its version; versions only ever grow.
    pub version: i64,
    /// Its description, words separated by spaces, as sqlx records it.
    pub description: String,
    /// The SQL, exactly as [`migrate`](crate::migrate) runs it.
    pub sql: String,
    /// SHA-384 of `sql`, as sqlx records it.
    pub checksum: Vec<u8>,
    /// Whether it must run outside a transaction (it builds an index `CONCURRENTLY`).
    pub no_transaction: bool,
}

/// Every migration of this crate, oldest first.
pub fn migrations() -> Vec<SqlMigration> {
    crate::migrator()
        .iter()
        .map(|migration| SqlMigration {
            version: migration.version,
            description: migration.description.to_string(),
            sql: migration.sql.as_str().to_owned(),
            checksum: migration.checksum.to_vec(),
            no_transaction: migration.no_tx,
        })
        .collect()
}

/// The file layout [`export_migrations`] writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MigrationFormat {
    /// `0001_tabula_schema.sql`, one file per migration, unchanged.
    Plain,
    /// `V1__tabula_schema.sql`, one file per migration, unchanged. A migration that must run
    /// outside a transaction also gets a script configuration file
    /// (`V17__jobs_due_idx.sql.conf`) setting `executeInTransaction=false`. Flyway must also run
    /// with `flyway.postgresql.transactional.lock=false`: its default lock is held in a
    /// transaction that `CREATE INDEX CONCURRENTLY` waits for.
    Flyway,
    /// One formatted-SQL changelog, `tabula.changelog.sql`, with a changeset `tabula:<version>`
    /// per migration. Statements are not split (`splitStatements:false`): the Postgres driver
    /// runs each migration as one script, as sqlx does. A migration that must run outside a
    /// transaction is marked `runInTransaction:false`.
    Liquibase,
}

/// Error for a format name that is not one of `plain`, `flyway` or `liquibase`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("unknown migration format {0:?}; expected plain, flyway or liquibase")]
pub struct UnknownMigrationFormat(String);

impl FromStr for MigrationFormat {
    type Err = UnknownMigrationFormat;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "plain" => Ok(Self::Plain),
            "flyway" => Ok(Self::Flyway),
            "liquibase" => Ok(Self::Liquibase),
            other => Err(UnknownMigrationFormat(other.to_owned())),
        }
    }
}

/// Writes every migration into `dir` in `format`, plus [`CHECKSUM_FILE`] over the files written.
///
/// Creates `dir` if needed and overwrites files of the same names, so exporting again into the
/// same directory adds the new migrations. Returns the paths written, the checksum file last.
///
/// The migrations create and use the schema `tabula`; the role that runs them needs `CREATE` on
/// the database.
///
/// ```no_run
/// use std::path::Path;
/// use tabula_store_pg::{MigrationFormat, export_migrations};
///
/// let written = export_migrations(Path::new("db/tabula"), MigrationFormat::Flyway)?;
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// # Errors
/// The I/O error of the first file that could not be written.
pub fn export_migrations(dir: &Path, format: MigrationFormat) -> io::Result<Vec<PathBuf>> {
    fs::create_dir_all(dir)?;
    let files = render(&migrations(), format);
    let mut sums = String::new();
    let mut written = Vec::with_capacity(files.len() + 1);
    for (name, contents) in &files {
        let path = dir.join(name);
        fs::write(&path, contents)?;
        // Two spaces: the text-mode separator `sha384sum --check` expects.
        writeln!(
            sums,
            "{}  {name}",
            hex(&Sha384::digest(contents.as_bytes()))
        )
        .expect("writing to a String cannot fail");
        written.push(path);
    }
    let path = dir.join(CHECKSUM_FILE);
    fs::write(&path, sums)?;
    written.push(path);
    Ok(written)
}

/// File name and contents of every file `format` needs, in order.
fn render(migrations: &[SqlMigration], format: MigrationFormat) -> Vec<(String, String)> {
    match format {
        MigrationFormat::Plain => migrations
            .iter()
            .map(|m| (format!("{:04}_{}.sql", m.version, slug(m)), m.sql.clone()))
            .collect(),
        MigrationFormat::Flyway => {
            let mut files = Vec::new();
            for m in migrations {
                let name = format!("V{}__{}.sql", m.version, slug(m));
                if m.no_transaction {
                    files.push((
                        format!("{name}.conf"),
                        "executeInTransaction=false\n".to_owned(),
                    ));
                }
                files.push((name, m.sql.clone()));
            }
            files
        }
        MigrationFormat::Liquibase => {
            let mut changelog = String::from("--liquibase formatted sql\n");
            for m in migrations {
                let run_in_transaction = if m.no_transaction {
                    " runInTransaction:false"
                } else {
                    ""
                };
                write!(
                    changelog,
                    "\n--changeset tabula:{} splitStatements:false{run_in_transaction}\n--comment: {}\n{}",
                    m.version,
                    m.description,
                    m.sql.trim_end()
                )
                .expect("writing to a String cannot fail");
                changelog.push('\n');
            }
            vec![("tabula.changelog.sql".to_owned(), changelog)]
        }
    }
}

fn slug(migration: &SqlMigration) -> String {
    migration.description.replace(' ', "_")
}

fn hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut out, byte| {
            write!(out, "{byte:02x}").expect("writing to a String cannot fail");
            out
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            let path =
                std::env::temp_dir().join(format!("tabula-export-{}-{name}", std::process::id()));
            let _ = fs::remove_dir_all(&path);
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn names(paths: &[PathBuf]) -> Vec<String> {
        paths
            .iter()
            .map(|path| {
                path.file_name()
                    .expect("name")
                    .to_string_lossy()
                    .into_owned()
            })
            .collect()
    }

    /// Pins that an external tool runs exactly what `migrate` runs: same text, same checksum.
    #[test]
    fn the_listed_sql_is_what_sqlx_checksums() {
        let all = migrations();
        assert_eq!(all.first().map(|m| m.version), Some(1));
        for m in &all {
            assert_eq!(
                Sha384::digest(m.sql.as_bytes()).to_vec(),
                m.checksum,
                "{}",
                m.version
            );
        }
        assert!(all.windows(2).all(|pair| pair[0].version < pair[1].version));
    }

    #[test]
    fn a_plain_export_keeps_the_files_as_they_are() {
        let dir = TempDir::new("plain");
        let written = export_migrations(&dir.0, MigrationFormat::Plain).expect("export");
        let names = names(&written);
        assert_eq!(names[0], "0001_tabula_schema.sql");
        assert_eq!(names.last().map(String::as_str), Some(CHECKSUM_FILE));
        let first = fs::read_to_string(&written[0]).expect("read");
        assert_eq!(first, migrations()[0].sql);
        let sums = fs::read_to_string(dir.0.join(CHECKSUM_FILE)).expect("sums");
        assert_eq!(
            sums.lines().next(),
            Some(format!("{}  0001_tabula_schema.sql", hex(&migrations()[0].checksum)).as_str())
        );
        assert_eq!(sums.lines().count(), migrations().len());
    }

    #[test]
    fn a_flyway_export_marks_migrations_that_run_outside_a_transaction() {
        let dir = TempDir::new("flyway");
        let written = export_migrations(&dir.0, MigrationFormat::Flyway).expect("export");
        let names = names(&written);
        assert!(names.contains(&"V1__tabula_schema.sql".to_owned()));
        for m in migrations() {
            let conf = format!("V{}__{}.sql.conf", m.version, slug(&m));
            assert_eq!(names.contains(&conf), m.no_transaction, "{conf}");
        }
        assert!(names.contains(&"V17__jobs_due_idx.sql.conf".to_owned()));
        let conf = fs::read_to_string(dir.0.join("V17__jobs_due_idx.sql.conf")).expect("conf");
        assert_eq!(conf, "executeInTransaction=false\n");
    }

    #[test]
    fn a_liquibase_export_is_one_changelog_with_a_changeset_per_migration() {
        let dir = TempDir::new("liquibase");
        let written = export_migrations(&dir.0, MigrationFormat::Liquibase).expect("export");
        assert_eq!(names(&written), ["tabula.changelog.sql", CHECKSUM_FILE]);
        let changelog = fs::read_to_string(&written[0]).expect("read");
        assert!(changelog.starts_with("--liquibase formatted sql\n"));
        let changesets: Vec<&str> = changelog
            .lines()
            .filter(|line| line.starts_with("--changeset "))
            .collect();
        assert_eq!(changesets.len(), migrations().len());
        assert_eq!(changesets[0], "--changeset tabula:1 splitStatements:false");
        assert!(
            changesets
                .contains(&"--changeset tabula:17 splitStatements:false runInTransaction:false")
        );
    }

    #[test]
    fn format_names_parse() {
        assert_eq!("flyway".parse(), Ok(MigrationFormat::Flyway));
        assert_eq!("liquibase".parse(), Ok(MigrationFormat::Liquibase));
        assert_eq!("plain".parse(), Ok(MigrationFormat::Plain));
        assert_eq!(
            "atlas".parse::<MigrationFormat>(),
            Err(UnknownMigrationFormat("atlas".to_owned()))
        );
    }
}
