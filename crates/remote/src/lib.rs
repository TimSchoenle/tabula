//! Serve tabula sections from another service.
//!
//! A service implements [`tabula_core::Section`] (and [`tabula_core::SectionEraser`]) exactly
//! as an embedded host does, and [`RemoteWorker`] serves them for `tabula-server`: it registers
//! each section, claims its tasks over the task API (`tabula.task.v1`), runs them under the
//! server's leases, streams extracted rows in batches and settles. The server seals the rows;
//! the service never holds keys or blob credentials. [`Restrictions`] keeps a local copy of
//! the processing restrictions the credential may watch.
//!
//! ```rust,ignore
//! let channel = tonic::transport::Endpoint::from_static("http://tabula-server:50051")
//!     .connect()
//!     .await?;
//! let client = TaskClient::new(
//!     channel,
//!     Arc::new(TokenFile::new("/var/run/secrets/tabula/token")),
//! );
//! let worker = RemoteWorker::new(
//!     client.clone(),
//!     [RemoteSection::new(Arc::new(Invoices::new(pool)), 1).with_eraser(Arc::new(InvoiceEraser))],
//!     RemoteWorkerConfig::default(),
//! )?;
//! let restrictions = Restrictions::watch(client, Duration::from_secs(60), shutdown.clone());
//! worker.run(shutdown).await?;
//! ```

mod client;
mod convert;
mod restrictions;
pub mod trace;
mod worker;

pub use client::{MAX_MESSAGE_BYTES, StaticToken, TaskClient, TokenFile, TokenSource};
pub use convert::Unrepresentable;
pub use restrictions::{Restrictions, RestrictionsError};
pub use worker::{RemoteError, RemoteSection, RemoteWorker, RemoteWorkerConfig};
