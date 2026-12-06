//! Finding a subject's identifiers in the namespaces the sections key their data by.

use std::collections::BTreeSet;

use async_trait::async_trait;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

use crate::id::{JobId, SubjectRef};
use crate::namespace::{Namespace, SubjectIdentifiers};
use crate::section::SectionError;

/// What [`SubjectResolver::resolve`] works on. Its `Debug` leaves out the subject and the
/// identifiers, which are personal data.
#[derive(Clone)]
#[non_exhaustive]
pub struct ResolveContext<'a> {
    /// The data subject.
    pub subject: &'a SubjectRef,
    /// The identifiers the job already holds: those the host gave it, and those an earlier
    /// resolution recorded.
    pub known: &'a SubjectIdentifiers,
    /// The namespaces a section needs and the job has no identifier in. Never empty.
    pub wanted: &'a BTreeSet<Namespace>,
    /// When the job was requested.
    pub as_of: OffsetDateTime,
    /// The job being planned, for idempotency keys and logs.
    pub job: JobId,
    /// Fires when the worker lost the plan task's lease or is shutting down.
    pub cancel: CancellationToken,
}

impl<'a> ResolveContext<'a> {
    /// A context for one resolution.
    #[must_use]
    pub const fn new(
        subject: &'a SubjectRef,
        known: &'a SubjectIdentifiers,
        wanted: &'a BTreeSet<Namespace>,
        as_of: OffsetDateTime,
        job: JobId,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            subject,
            known,
            wanted,
            as_of,
            job,
            cancel,
        }
    }
}

impl std::fmt::Debug for ResolveContext<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolveContext")
            .field("known", &self.known.namespaces().collect::<Vec<_>>())
            .field("wanted", &self.wanted)
            .field("as_of", &self.as_of)
            .field("job", &self.job)
            .finish_non_exhaustive()
    }
}

/// Looks up a subject's identifiers in other namespaces: the email address, the payment
/// provider's customer id or the CRM contact id the host's sections key their data by.
///
/// The worker calls it while planning a job, before any section runs, when an exported (or, for
/// an erasure, erased) section names a [`crate::Section::namespace`] the job has no identifier
/// in. What it returns is recorded on the job, where every later task reads it, and is cleared
/// with the subject when an erasure finalises.
///
/// Implementations must be deterministic for a job: a retried plan asks again, and the first
/// recorded answer wins for each namespace.
#[async_trait]
pub trait SubjectResolver: Send + Sync {
    /// The subject's identifiers in as many of `cx.wanted` as it can find. A namespace left out
    /// fails the job if a section needs it; one the job already holds is ignored. An error is
    /// retried as [`SectionError`] says, and must not contain an identifier.
    async fn resolve(&self, cx: &ResolveContext<'_>) -> Result<SubjectIdentifiers, SectionError>;
}
