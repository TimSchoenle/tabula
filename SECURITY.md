# Security policy

## Reporting a vulnerability

Do not open a public issue. Use GitHub's private vulnerability reporting on this repository,
under the Security tab, which opens an advisory only the maintainers can read:

<https://github.com/TimSchoenle/tabula/security/advisories/new>

Include which crates and which blob backend were involved, and the store and runtime settings if
they are not the defaults.

## Supported versions

The crates are pre-1.0 and distributed as a git dependency, so there is no maintenance branch to
backport to. A fix lands on `main` and goes out in the next tag, and the remedy is to move the
`tag = "…"` in your manifest. Only the newest tag is supported.

## What a report is about

[docs/threat-model.md](docs/threat-model.md) describes what the engine protects and what it
leaves to the host.

The engine handles personal data on behalf of its host, so the failures that matter are the ones
that expose that data or misreport what happened to it:

- An export volume, part or key readable by anyone other than the download it was issued for,
  or a volume accepted without authenticating every chunk.
- Personal data, a key or a download ticket reaching a log, a metric, a `Debug` output or an
  error message.
- An erasure or restriction reported as done while some section has not carried it out.
- A job or task that runs twice concurrently, or settles after losing its lease.
