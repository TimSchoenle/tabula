//! The audit trail of [`MemoryStore`], recorded as `tabula-store-pg`'s triggers record it: by
//! comparing what a call changed. Every call that may change an audited row takes the lock
//! through [`MemoryStore::lock_at`], which compares the rows before and after and appends an
//! event per change, dated with the call's time.

use std::collections::BTreeMap;
use std::ops::{Deref, DerefMut};
use std::sync::MutexGuard;

use async_trait::async_trait;
use tabula_core::{
    ArtifactId, AuditAction, AuditEvent, AuditStore, JobId, JobStatus, RestrictionId, StoreError,
    TaskId, TaskPhase, TaskStatus, TenantId,
};
use time::OffsetDateTime;
use tokio::sync::Notify;

use super::{MemoryStore, State};

/// The audited fields of every row.
#[derive(Default)]
struct Snapshot {
    jobs: BTreeMap<JobId, (JobStatus, bool)>,
    tasks: BTreeMap<TaskId, TaskStatus>,
    artifacts: BTreeMap<ArtifactId, (u32, bool)>,
}

impl Snapshot {
    fn of(state: &State) -> Self {
        Self {
            jobs: state
                .jobs
                .iter()
                .map(|(id, job)| (*id, (job.status, job.extension.is_some())))
                .collect(),
            tasks: state.tasks.iter().map(|(id, t)| (*id, t.status)).collect(),
            artifacts: state
                .artifacts
                .iter()
                .map(|(id, a)| (*id, (a.downloads, a.purged_at.is_some())))
                .collect(),
        }
    }
}

/// The store's lock, recording the audit trail of what was changed under it when dropped.
pub(super) struct AuditGuard<'a> {
    state: MutexGuard<'a, State>,
    before: Snapshot,
    now: OffsetDateTime,
    /// Woken when the call recorded an event.
    events: &'a Notify,
}

impl Deref for AuditGuard<'_> {
    type Target = State;

    fn deref(&self) -> &State {
        &self.state
    }
}

impl DerefMut for AuditGuard<'_> {
    fn deref_mut(&mut self) -> &mut State {
        &mut self.state
    }
}

impl Drop for AuditGuard<'_> {
    fn drop(&mut self) {
        let events = changes(&self.before, &self.state);
        let recorded = !events.is_empty();
        for (job, action) in events {
            self.state.append(job, self.now, action);
        }
        if recorded {
            self.events.notify_waiters();
        }
    }
}

impl MemoryStore {
    /// The lock, for a call at `now` that may change an audited row.
    pub(super) fn lock_at(&self, now: OffsetDateTime) -> Result<AuditGuard<'_>, StoreError> {
        let state = self.lock()?;
        let before = Snapshot::of(&state);
        Ok(AuditGuard {
            state,
            before,
            now,
            events: &self.events,
        })
    }
}

impl State {
    fn append(&mut self, job: JobId, at: OffsetDateTime, action: AuditAction) {
        let Some(tenant) = self.jobs.get(&job).map(|j| j.tenant.clone()) else {
            return;
        };
        self.append_event(tenant, Some(job), at, action);
    }

    /// Appends an event, of a job or (with `None`) of a restriction.
    pub(super) fn append_event(
        &mut self,
        tenant: TenantId,
        job: Option<JobId>,
        at: OffsetDateTime,
        action: AuditAction,
    ) {
        let seq = u64::try_from(self.audit.len()).unwrap_or(u64::MAX) + self.audit_swept + 1;
        self.audit.push(AuditEvent {
            seq,
            job,
            tenant,
            at,
            action,
        });
    }
}

/// The events for what changed from `before` to `state`, in the order the Postgres store's
/// statements record them: jobs, then tasks, then artifacts.
fn changes(before: &Snapshot, state: &State) -> Vec<(JobId, AuditAction)> {
    let mut events = Vec::new();
    job_changes(before, state, &mut events);
    task_changes(before, state, &mut events);
    artifact_changes(before, state, &mut events);
    events
}

fn job_changes(before: &Snapshot, state: &State, events: &mut Vec<(JobId, AuditAction)>) {
    for (id, job) in &state.jobs {
        match before.jobs.get(id) {
            None => events.push((
                *id,
                AuditAction::JobCreated {
                    kind: job.kind,
                    external_ref: job.external_ref.clone(),
                    deadline: job.deadline,
                    region: job.region.clone(),
                },
            )),
            Some(&(status, extended)) => {
                if status != job.status {
                    events.push((
                        *id,
                        AuditAction::JobStatus {
                            kind: Some(job.kind),
                            from: status,
                            to: job.status,
                            error: (job.status == JobStatus::Failed)
                                .then(|| job.error.clone())
                                .flatten(),
                        },
                    ));
                }
                if let (false, Some(extension), Some(deadline)) =
                    (extended, &job.extension, job.deadline)
                {
                    events.push((
                        *id,
                        AuditAction::DeadlineExtended {
                            deadline,
                            original: extension.original_deadline,
                            reason: extension.reason.as_str().to_owned(),
                        },
                    ));
                }
            }
        }
    }
}

fn task_changes(before: &Snapshot, state: &State, events: &mut Vec<(JobId, AuditAction)>) {
    for (id, task) in &state.tasks {
        if before.tasks.get(id) == Some(&task.status) || !before.tasks.contains_key(id) {
            continue;
        }
        let section = task.section.clone();
        let action = match (task.status, task.phase) {
            (TaskStatus::Done, TaskPhase::Extract) => {
                let Some(part) = state.parts.get(id) else {
                    continue;
                };
                AuditAction::PartRecorded {
                    section: section.unwrap_or_default(),
                    seq: task.seq,
                    rows: part.rows,
                    bytes: part.bytes,
                }
            }
            (TaskStatus::Done, TaskPhase::Erase) => AuditAction::SectionErased {
                section: section.unwrap_or_default(),
                seq: task.seq,
            },
            (TaskStatus::Done, TaskPhase::SectionVerify) => AuditAction::SectionVerified {
                section: section.unwrap_or_default(),
            },
            (TaskStatus::Failed, phase) => AuditAction::TaskFailed {
                phase,
                section,
                error: task.last_error.clone(),
            },
            _ => continue,
        };
        events.push((task.job, action));
    }
}

fn artifact_changes(before: &Snapshot, state: &State, events: &mut Vec<(JobId, AuditAction)>) {
    for (id, artifact) in &state.artifacts {
        let (downloads, purged) = match before.artifacts.get(id) {
            None => {
                events.push((
                    artifact.job,
                    AuditAction::ArtifactCreated {
                        artifact: *id,
                        volume: artifact.volume,
                        bytes: artifact.bytes,
                        expires_at: artifact.expires_at,
                    },
                ));
                (0, false)
            }
            Some(&seen) => seen,
        };
        if artifact.downloads > downloads {
            events.push((
                artifact.job,
                AuditAction::ArtifactDownloaded {
                    artifact: *id,
                    volume: artifact.volume,
                    downloads: artifact.downloads,
                },
            ));
        }
        if !purged && let Some(reason) = artifact.purge_reason {
            events.push((
                artifact.job,
                AuditAction::ArtifactPurged {
                    artifact: *id,
                    volume: artifact.volume,
                    reason,
                },
            ));
        }
    }
}

#[async_trait]
impl AuditStore for MemoryStore {
    async fn job_audit(&self, job: JobId) -> Result<Vec<AuditEvent>, StoreError> {
        Ok(self
            .lock()?
            .audit
            .iter()
            .filter(|e| e.job == Some(job))
            .cloned()
            .collect())
    }

    async fn restriction_audit(
        &self,
        restriction: RestrictionId,
    ) -> Result<Vec<AuditEvent>, StoreError> {
        Ok(self
            .lock()?
            .audit
            .iter()
            .filter(|e| e.job.is_none() && e.action.restriction() == Some(restriction))
            .cloned()
            .collect())
    }

    async fn sweep_audit(&self, cutoff: OffsetDateTime) -> Result<u64, StoreError> {
        let mut state = self.lock()?;
        let before = state.audit.len();
        state.audit.retain(|e| e.at >= cutoff);
        let swept = u64::try_from(before - state.audit.len()).unwrap_or(u64::MAX);
        state.audit_swept += swept;
        Ok(swept)
    }
}
