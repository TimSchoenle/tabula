//! Declarative sections over the host's Postgres tables, and a check that every table holding
//! subject data is covered.
//!
//! Most of a host's sections are one table each: find the subject's rows by a column, page
//! them by key, export them as JSON, delete or pseudonymise them. [`SqlSection`] is that
//! section, described instead of written:
//!
//! ```rust,ignore
//! let orders = SqlSection::new(
//!     "orders",
//!     SectionInfo::new("Your orders", "contract", "10 years", "payment provider"),
//!     pool.clone(),
//!     SqlTable::new("orders", "user_id", "id"),
//! )?;
//! ```
//!
//! [`Coverage`] lists every table with a column that marks subject data (`user_id`, `email`,
//! ...) and reports those with neither a section nor a recorded exemption; run it in a test.

mod coverage;
mod ident;
mod section;

pub use coverage::{Coverage, CoverageReport, Table, Uncovered};
pub use ident::{Ident, InvalidIdent};
pub use section::{InvalidSqlSection, SqlErase, SqlSection, SqlTable, SqlValue};
