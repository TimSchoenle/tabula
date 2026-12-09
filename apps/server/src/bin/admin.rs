//! `tabula-admin`: operator commands against the job store `tabula-server` uses.
//!
//! It reads the server's configuration the same way (`TABULA_CONFIG`, `TABULA_SECRETS_DIR`,
//! `TABULA_*`), so it runs wherever the server does, such as `kubectl exec` into its pod, and
//! uses only the database settings. Every command prints JSON, one object per line; none prints
//! a subject id, a hold reason or a note. Arguments land in shell history: name subjects in a
//! hold from a file you delete, or through the host's own tooling, where that matters.
//!
//! ```text
//! tabula-admin jobs list --kind erase [--status failed] [--limit 50]
//! tabula-admin jobs failed --kind export [--since 2026-12-01T00:00:00Z] [--limit 50]
//! tabula-admin jobs show <job>
//! tabula-admin jobs retry <job>
//! tabula-admin jobs cancel <job>
//! tabula-admin sections list
//! tabula-admin holds list --subject <id> [--tenant <tenant>]
//! tabula-admin holds place --subject <id> --basis <basis> --reason <text>
//!                          [--tenant <tenant>] [--section <name>]... [--until <time>] [--ref <ref>]
//! tabula-admin holds release <hold> --note <text>
//! tabula-admin notices pending [--tenant <tenant>] [--after <notice>] [--limit 100]
//! tabula-admin notices settle <notice> --outcome <outcome> [--note <text>]
//! tabula-admin migrate
//! ```

use std::collections::BTreeMap;
use std::io::Write as _;
use std::process::ExitCode;

use secrecy::ExposeSecret as _;
use serde_json::{Value, json};
use tabula_core::{
    AuditAction, AuditEvent, AuditStore, CatalogEntry, HoldBasis, HoldId, JobId, JobKind,
    JobStatus, JobStore, LegalHold, LegalHoldStore, NewHold, Notice, NoticeId, NoticeOutcome,
    RectificationStore, SectionCatalog, SubjectRef, TenantId,
};
use tabula_server_app::{Config, loader};
use tabula_store_pg::PgJobStore;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use uuid::Uuid;

const USAGE: &str = "usage: tabula-admin <jobs|sections|holds|notices|migrate> ... \
                     (see the binary's docs or docs/runbook.md)";

fn main() -> ExitCode {
    let command = match Args::parse(std::env::args().skip(1))
        .map_err(Failure::Usage)
        .and_then(|args| Command::parse(&args))
    {
        Ok(command) => command,
        Err(Failure::Usage(error) | Failure::Run(error)) => {
            eprintln!("{error}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let config: Config = match loader().load() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("cannot load the configuration: {error}");
            return ExitCode::FAILURE;
        }
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("cannot start the runtime: {error}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(&config, command)) {
        Ok(lines) => {
            let mut out = std::io::stdout().lock();
            for line in lines {
                if writeln!(out, "{line}").is_err() {
                    return ExitCode::FAILURE;
                }
            }
            ExitCode::SUCCESS
        }
        Err(Failure::Usage(error)) => {
            eprintln!("{error}\n{USAGE}");
            ExitCode::from(2)
        }
        Err(Failure::Run(error)) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

/// Why a command did not run.
#[derive(Debug, PartialEq, Eq)]
enum Failure {
    /// The arguments are wrong; exit code 2.
    Usage(String),
    /// The store or the database failed; exit code 1.
    Run(String),
}

fn usage(text: impl Into<String>) -> Failure {
    Failure::Usage(text.into())
}

fn failed(error: impl std::fmt::Display) -> Failure {
    Failure::Run(error.to_string())
}

/// Positional words, then `--name value` flags; a flag may repeat.
#[derive(Debug, Default, PartialEq, Eq)]
struct Args {
    words: Vec<String>,
    flags: BTreeMap<String, Vec<String>>,
}

impl Args {
    fn parse(args: impl IntoIterator<Item = String>) -> Result<Self, String> {
        let mut parsed = Self::default();
        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            if let Some(name) = arg.strip_prefix("--") {
                let (name, value) = if let Some((name, value)) = name.split_once('=') {
                    (name.to_owned(), value.to_owned())
                } else {
                    let value = args
                        .next()
                        .ok_or_else(|| format!("--{name} needs a value"))?;
                    (name.to_owned(), value)
                };
                if name.is_empty() {
                    return Err("an empty flag name".to_owned());
                }
                parsed.flags.entry(name).or_default().push(value);
            } else {
                parsed.words.push(arg);
            }
        }
        Ok(parsed)
    }

    /// The flag's only value, if given.
    fn one(&self, name: &str) -> Result<Option<&str>, Failure> {
        match self.flags.get(name).map(Vec::as_slice) {
            None => Ok(None),
            Some([value]) => Ok(Some(value)),
            Some(_) => Err(usage(format!("--{name} is given more than once"))),
        }
    }

    fn required(&self, name: &str) -> Result<&str, Failure> {
        self.one(name)?
            .ok_or_else(|| usage(format!("--{name} is required")))
    }

    fn all(&self, name: &str) -> &[String] {
        self.flags.get(name).map_or(&[], Vec::as_slice)
    }

    /// Refuses flags the command does not take, so a typo is not silently ignored.
    fn only(&self, known: &[&str]) -> Result<(), Failure> {
        match self
            .flags
            .keys()
            .find(|name| !known.contains(&name.as_str()))
        {
            Some(name) => Err(usage(format!("unknown flag --{name}"))),
            None => Ok(()),
        }
    }
}

fn limit(args: &Args, default: u32) -> Result<u32, Failure> {
    args.one("limit")?.map_or(Ok(default), |v| {
        v.parse()
            .ok()
            .filter(|&n| n > 0)
            .ok_or_else(|| usage("--limit is a positive number"))
    })
}

fn kind(args: &Args) -> Result<JobKind, Failure> {
    let kind = args.required("kind")?;
    JobKind::parse(kind).ok_or_else(|| usage("--kind is export or erase"))
}

fn uuid(text: Option<&String>, what: &str) -> Result<Uuid, Failure> {
    text.ok_or_else(|| usage(format!("a {what} id is required")))?
        .parse()
        .map_err(|_| usage(format!("{what} ids are UUIDs")))
}

fn timestamp(text: &str, flag: &str) -> Result<OffsetDateTime, Failure> {
    OffsetDateTime::parse(text, &Rfc3339)
        .map_err(|_| usage(format!("--{flag} is an RFC 3339 time")))
}

fn format_time(at: OffsetDateTime) -> Value {
    at.format(&Rfc3339).map_or(Value::Null, Value::String)
}

fn tenant(args: &Args) -> Result<TenantId, Failure> {
    args.one("tenant")?.map_or_else(
        || Ok(TenantId::default()),
        |t| TenantId::new(t).map_err(|e| usage(e.to_string())),
    )
}

fn subject(args: &Args) -> Result<SubjectRef, Failure> {
    SubjectRef::in_tenant(tenant(args)?, args.required("subject")?)
        .map_err(|e| usage(e.to_string()))
}

/// A command with every value parsed, so bad arguments fail before any configuration or
/// connection is touched.
#[derive(Debug, PartialEq, Eq)]
enum Command {
    JobsList {
        kind: JobKind,
        status: Option<JobStatus>,
        limit: u32,
    },
    JobsFailed {
        kind: JobKind,
        since: Option<OffsetDateTime>,
        limit: u32,
    },
    JobsShow(JobId),
    JobsRetry(JobId),
    JobsCancel(JobId),
    SectionsList,
    HoldsList(SubjectRef),
    HoldsPlace(NewHold),
    HoldsRelease {
        id: HoldId,
        note: String,
    },
    NoticesPending {
        tenant: TenantId,
        after: Option<NoticeId>,
        limit: u32,
    },
    NoticesSettle {
        id: NoticeId,
        outcome: NoticeOutcome,
        note: Option<String>,
    },
    Migrate,
}

impl Command {
    fn parse(args: &Args) -> Result<Self, Failure> {
        let words: Vec<&str> = args.words.iter().map(String::as_str).collect();
        let known: &[&str] = match words.as_slice() {
            ["jobs", "list"] => &["kind", "status", "limit"],
            ["jobs", "failed"] => &["kind", "since", "limit"],
            ["jobs", "show" | "retry" | "cancel", _] | ["sections", "list"] | ["migrate"] => &[],
            ["holds", "list"] => &["subject", "tenant"],
            ["holds", "place"] => &[
                "subject", "tenant", "basis", "reason", "section", "until", "ref",
            ],
            ["holds", "release", _] => &["note"],
            ["notices", "pending"] => &["tenant", "after", "limit"],
            ["notices", "settle", _] => &["outcome", "note"],
            _ => return Err(usage("unknown command")),
        };
        args.only(known)?;
        let job = || uuid(args.words.get(2), "job").map(JobId::from_uuid);
        Ok(match words.as_slice() {
            ["jobs", "list"] => Self::JobsList {
                kind: kind(args)?,
                status: args
                    .one("status")?
                    .map(|s| JobStatus::parse(s).ok_or_else(|| usage("unknown --status")))
                    .transpose()?,
                limit: limit(args, 50)?,
            },
            ["jobs", "failed"] => Self::JobsFailed {
                kind: kind(args)?,
                since: args
                    .one("since")?
                    .map(|s| timestamp(s, "since"))
                    .transpose()?,
                limit: limit(args, 50)?,
            },
            ["jobs", "show", _] => Self::JobsShow(job()?),
            ["jobs", "retry", _] => Self::JobsRetry(job()?),
            ["jobs", "cancel", _] => Self::JobsCancel(job()?),
            ["sections", "list"] => Self::SectionsList,
            ["holds", "list"] => Self::HoldsList(subject(args)?),
            ["holds", "place"] => Self::HoldsPlace(new_hold(args)?),
            ["holds", "release", _] => Self::HoldsRelease {
                id: HoldId::from_uuid(uuid(args.words.get(2), "hold")?),
                note: args.required("note")?.to_owned(),
            },
            ["notices", "pending"] => Self::NoticesPending {
                tenant: tenant(args)?,
                after: args
                    .one("after")?
                    .map(|a| uuid(Some(&a.to_owned()), "notice").map(NoticeId::from_uuid))
                    .transpose()?,
                limit: limit(args, 100)?,
            },
            ["notices", "settle", _] => Self::NoticesSettle {
                id: NoticeId::from_uuid(uuid(args.words.get(2), "notice")?),
                outcome: NoticeOutcome::parse(args.required("outcome")?).ok_or_else(|| {
                    usage("--outcome is notified, impossible or disproportionate_effort")
                })?,
                note: args.one("note")?.map(str::to_owned),
            },
            _ => Self::Migrate,
        })
    }
}

fn new_hold(args: &Args) -> Result<NewHold, Failure> {
    let basis = args.required("basis")?;
    Ok({
        let mut v = NewHold::new(subject(args)?, HoldBasis::parse(basis).ok_or_else(|| {
            usage("--basis is freedom_of_expression, legal_obligation, public_health, archiving or legal_claims")
        })?, args.required("reason")?.to_owned());
        v.sections = match args.all("section") {
            [] => None,
            names => Some(names.iter().cloned().collect()),
        };
        v.until = args
            .one("until")?
            .map(|t| timestamp(t, "until"))
            .transpose()?;
        v.external_ref = args.one("ref")?.map(str::to_owned);
        v
    })
}

async fn run(config: &Config, command: Command) -> Result<Vec<Value>, Failure> {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(config.database_url.expose_secret())
        .await
        // sqlx's connect error does not repeat the URL.
        .map_err(|e| failed(format!("cannot connect to Postgres: {e}")))?;
    if command == Command::Migrate {
        tabula_store_pg::migrate(&pool).await.map_err(failed)?;
        return Ok(vec![json!({"migrated": true})]);
    }
    let store = PgJobStore::new(pool, config.store.clone());
    let now = OffsetDateTime::now_utc();
    match command {
        Command::SectionsList => {
            let sections = store.sections().await.map_err(failed)?;
            Ok(sections.iter().map(section_line).collect())
        }
        Command::HoldsList(_) | Command::HoldsPlace(_) | Command::HoldsRelease { .. } => {
            holds(&store, command, now).await
        }
        Command::NoticesPending { .. } | Command::NoticesSettle { .. } => {
            notices(&store, command, now).await
        }
        _ => jobs(&store, command, now).await,
    }
}

async fn jobs(
    store: &PgJobStore,
    command: Command,
    now: OffsetDateTime,
) -> Result<Vec<Value>, Failure> {
    match command {
        Command::JobsList {
            kind,
            status,
            limit,
        } => {
            let jobs = store
                .jobs_of_kind(kind, status, limit)
                .await
                .map_err(failed)?;
            Ok(jobs
                .iter()
                .map(|j| job_line(&j.record, j.created_at, j.finished_at))
                .collect())
        }
        Command::JobsFailed { kind, since, limit } => {
            let since = since.unwrap_or(now - time::Duration::days(7));
            let jobs = store
                .failed_jobs(kind, since, limit)
                .await
                .map_err(failed)?;
            Ok(jobs
                .iter()
                .map(|j| json!({"job": j.id, "error": j.error, "finished_at": format_time(j.finished_at)}))
                .collect())
        }
        Command::JobsShow(id) => {
            let summary = store
                .job_summary(id)
                .await
                .map_err(failed)?
                .ok_or_else(|| failed(format!("no job {id}")))?;
            let mut lines = vec![job_line(
                &summary.record,
                summary.created_at,
                summary.finished_at,
            )];
            for task in store.task_progress(id).await.map_err(failed)? {
                lines.push(json!({
                    "task": {
                        "phase": task.phase.as_str(),
                        "section": task.section,
                        "level": task.level,
                        "status": task.status.as_str(),
                        "held": task.held,
                        "attempts": task.attempts,
                        "last_error": task.last_error,
                    }
                }));
            }
            for event in store.job_audit(id).await.map_err(failed)? {
                lines.push(json!({"event": event_line(&event)}));
            }
            Ok(lines)
        }
        Command::JobsRetry(id) => {
            let retried = store.retry_job(id, now).await.map_err(failed)?;
            Ok(vec![json!({"job": id, "retried": retried})])
        }
        Command::JobsCancel(id) => {
            store.cancel_job(id, now).await.map_err(failed)?;
            Ok(vec![json!({"job": id, "cancel_requested": true})])
        }
        _ => Err(usage("unknown command")),
    }
}

async fn holds(
    store: &PgJobStore,
    command: Command,
    now: OffsetDateTime,
) -> Result<Vec<Value>, Failure> {
    match command {
        Command::HoldsList(subject) => {
            let holds = store.active_holds(&subject, now).await.map_err(failed)?;
            Ok(holds.iter().map(hold_line).collect())
        }
        Command::HoldsPlace(new) => {
            let mut tx = store.begin_holds().await.map_err(failed)?;
            let id = store
                .place_hold(tx.as_mut(), &new, now)
                .await
                .map_err(failed)?;
            store.commit_holds(tx).await.map_err(failed)?;
            Ok(vec![json!({"hold": id, "placed": true})])
        }
        Command::HoldsRelease { id, note } => {
            let mut tx = store.begin_holds().await.map_err(failed)?;
            let released = store
                .release_hold(tx.as_mut(), id, &note, now)
                .await
                .map_err(failed)?;
            store.commit_holds(tx).await.map_err(failed)?;
            Ok(vec![json!({"hold": id, "released": released.is_some()})])
        }
        _ => Err(usage("unknown command")),
    }
}

async fn notices(
    store: &PgJobStore,
    command: Command,
    now: OffsetDateTime,
) -> Result<Vec<Value>, Failure> {
    match command {
        Command::NoticesPending {
            tenant,
            after,
            limit,
        } => {
            let notices = store
                .pending_notices(&tenant, after, limit)
                .await
                .map_err(failed)?;
            Ok(notices.iter().map(notice_line).collect())
        }
        Command::NoticesSettle { id, outcome, note } => {
            let mut tx = store.begin_notices().await.map_err(failed)?;
            let settled = store
                .settle_notice(tx.as_mut(), id, outcome, note.as_deref(), now)
                .await
                .map_err(failed)?;
            store.commit_notices(tx).await.map_err(failed)?;
            Ok(vec![json!({"notice": id, "settled": settled.is_some()})])
        }
        _ => Err(usage("unknown command")),
    }
}

/// An audit event without the deadline extension's reason, which is host-supplied text.
fn event_line(event: &AuditEvent) -> Value {
    let mut line = serde_json::to_value(event).unwrap_or(Value::Null);
    if let AuditAction::DeadlineExtended { .. } = event.action
        && let Some(detail) = line.get_mut("detail").and_then(Value::as_object_mut)
    {
        detail.remove("reason");
    }
    line
}

/// A job without its subject or the host's reference, either of which may name the subject.
fn job_line(
    record: &tabula_core::JobRecord,
    created_at: OffsetDateTime,
    finished_at: Option<OffsetDateTime>,
) -> Value {
    json!({
        "job": record.id,
        "kind": record.kind.as_str(),
        "status": record.status.as_str(),
        "tenant": record.subject.as_ref().map(|s| s.tenant().as_str()),
        "error": record.error,
        "tasks_done": record.tasks_done,
        "tasks_total": record.tasks_total,
        "deadline": record.deadline.map(format_time),
        "created_at": format_time(created_at),
        "finished_at": finished_at.map(format_time),
    })
}

fn section_line(entry: &CatalogEntry) -> Value {
    json!({
        "section": entry.spec.name,
        "version": entry.spec.version,
        "owner": entry.owner,
        "sdk": entry.sdk,
        "erasable": entry.spec.erasable,
        "last_seen": format_time(entry.last_seen),
        "gone_at": entry.gone_at.map(format_time),
    })
}

/// A hold without its subject, reason or reference.
fn hold_line(hold: &LegalHold) -> Value {
    json!({
        "hold": hold.id,
        "tenant": hold.subject.tenant().as_str(),
        "basis": hold.basis.as_str(),
        "sections": hold.sections,
        "until": hold.until.map(format_time),
        "placed_at": format_time(hold.placed_at),
    })
}

/// A notice without its settle note.
fn notice_line(notice: &Notice) -> Value {
    json!({
        "notice": notice.id,
        "tenant": notice.tenant.as_str(),
        "recipient": notice.recipient.as_str(),
        "cause": notice.cause,
        "required_at": format_time(notice.required_at),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(line: &str) -> Args {
        Args::parse(line.split_whitespace().map(str::to_owned)).expect("parses")
    }

    #[test]
    fn words_and_repeated_flags_parse() {
        let parsed = args("holds place --section a --section=b --basis legal_claims");
        assert_eq!(parsed.words, ["holds", "place"]);
        assert_eq!(parsed.all("section"), ["a", "b"]);
        assert_eq!(parsed.one("basis"), Ok(Some("legal_claims")));
        assert!(
            parsed.one("section").is_err(),
            "a repeated flag is not one value"
        );
        assert_eq!(parsed.one("until"), Ok(None));
        assert!(parsed.required("reason").is_err());
        assert!(
            Args::parse(["--limit".to_owned()]).is_err(),
            "a flag needs a value"
        );
        assert!(Args::parse(["--=x".to_owned()]).is_err());
    }

    #[test]
    fn unknown_flags_and_bad_values_are_usage_errors() {
        assert!(matches!(
            args("x --typo 1").only(&["limit"]),
            Err(Failure::Usage(_))
        ));
        assert!(matches!(
            limit(&args("x --limit 0"), 5),
            Err(Failure::Usage(_))
        ));
        assert_eq!(limit(&args("x"), 5), Ok(5));
        assert!(matches!(
            kind(&args("x --kind both")),
            Err(Failure::Usage(_))
        ));
        assert_eq!(kind(&args("x --kind erase")), Ok(JobKind::Erase));
        assert!(matches!(uuid(None, "job"), Err(Failure::Usage(_))));
        assert!(matches!(
            timestamp("yesterday", "since"),
            Err(Failure::Usage(_))
        ));
        assert_eq!(tenant(&args("x")), Ok(TenantId::default()));
    }

    #[test]
    fn bad_values_fail_while_parsing_the_command() {
        for line in [
            "jobs list --kind both",
            "jobs failed --kind erase --since yesterday",
            "jobs show not-a-uuid",
            "jobs list --kind erase --limit 0",
            "notices pending --after nope",
            "holds place --subject s --basis none --reason r",
            "notices settle 00000000-0000-0000-0000-000000000000 --outcome maybe",
        ] {
            assert!(
                matches!(Command::parse(&args(line)), Err(Failure::Usage(_))),
                "{line}"
            );
        }
        assert_eq!(
            Command::parse(&args("jobs list --kind erase")),
            Ok(Command::JobsList {
                kind: JobKind::Erase,
                status: None,
                limit: 50
            })
        );
        assert_eq!(Command::parse(&args("migrate")), Ok(Command::Migrate));
    }

    #[test]
    fn events_leave_out_the_deadline_reason() {
        let event = AuditEvent {
            seq: 1,
            job: Some(JobId::new()),
            tenant: TenantId::default(),
            at: OffsetDateTime::UNIX_EPOCH,
            action: AuditAction::DeadlineExtended {
                deadline: OffsetDateTime::UNIX_EPOCH,
                original: OffsetDateTime::UNIX_EPOCH,
                reason: "told user-42 about the delay".to_owned(),
            },
        };
        let line = event_line(&event);
        assert!(!line.to_string().contains("user-42"), "{line}");
        assert_eq!(line["action"], "job.deadline_extended");
        assert!(line["detail"]["deadline"].is_string(), "{line}");
    }

    #[test]
    fn lines_leave_out_the_subject_and_free_text() {
        let hold = LegalHold {
            id: HoldId::new(),
            subject: SubjectRef::new("user-42").expect("subject"),
            sections: None,
            basis: HoldBasis::LegalClaims,
            reason: "lawsuit 17".to_owned(),
            until: None,
            external_ref: Some("case-3".to_owned()),
            placed_at: OffsetDateTime::UNIX_EPOCH,
            released_at: None,
            release_note: None,
        };
        let line = hold_line(&hold).to_string();
        for secret in ["user-42", "lawsuit", "case-3"] {
            assert!(!line.contains(secret), "{line}");
        }
    }
}
