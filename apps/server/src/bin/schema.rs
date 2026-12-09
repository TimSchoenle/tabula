//! Renders the server's configuration reference, example file, JSON Schema, contract and the
//! Dockerfile's contract labels, all from the types that load it.
//!
//! ```text
//! cargo run --bin schema -- --format markdown
//! cargo run --bin schema -- --format contract
//! cargo run --bin schema -- --format labels
//! ```
//!
//! `cargo xtask config-docs` writes the committed copies (`docs/config.md`, `docs/config.json`,
//! `docs/config.contract.json`, `config.example.toml`); CI regenerates them and fails on any
//! difference. Nothing here reads the environment, so the output is the same on any machine.

use std::collections::BTreeSet;
use std::io::Write;
use std::process::ExitCode;
use tabula_server_app::{Config, documented_defaults, loader};
use terrace_config::schema::cli::{Cli, Format, Request};
use terrace_config::schema::{App, Docs, JsonSchema, TomlExample};

/// Sections whose field is an `Option`: a header alone makes the section present, so the example
/// file must not carry one uncommented. `[requests]` without `hosts` fails to load, and
/// `[metrics]` turns the endpoint on.
const OPTIONAL_SECTIONS: &[&str] = &[
    "requests",
    "metrics",
    "placement.part",
    "placement.deliverable",
];

fn main() -> ExitCode {
    let schema = match loader()
        .schema::<Config>()
        .with_defaults_from(&documented_defaults())
    {
        Ok(schema) => schema,
        Err(error) => return fail(&error),
    };
    let request = match Request::from_env() {
        Ok(request) => request,
        Err(error) => return fail(&error),
    };
    // Secrets come from the secrets directory or a `_FILE` variable, never from the TOML file.
    let secrets: BTreeSet<String> = schema
        .keys
        .iter()
        .filter(|key| key.secret)
        .map(|key| key.path.clone())
        .collect();
    let cli = Cli::new(
        // No `.version()`: the container build passes the release as `--version`, the only place
        // that knows one. `CARGO_PKG_VERSION` would put a version into the committed contract
        // and make it change with every release pull request.
        App::new("tabula-server").source("https://github.com/TimSchoenle/tabula"),
    )
    .json_schema(
        JsonSchema::new()
            .title("tabula-server configuration")
            .id("https://github.com/TimSchoenle/tabula/apps/server/config.schema.json"),
    )
    // Full docs: `config.example.toml` is what an operator reads first.
    .toml_example(TomlExample::new().docs(Docs::Full));
    let rendered = match cli.render(&request, schema) {
        Ok(rendered) => rendered,
        Err(error) => return fail(&error),
    };
    let rendered = match request.format() {
        Format::JsonSchema => without_required_secrets(&rendered, &secrets),
        Format::Toml => with_optional_sections_commented(&rendered),
        _ => Ok(rendered),
    };
    match rendered {
        Ok(rendered) => {
            let mut out = std::io::stdout().lock();
            match writeln!(out, "{}", rendered.trim_end_matches('\n')).and_then(|()| out.flush()) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => fail(&format_args!("cannot write to stdout: {error}")),
            }
        }
        Err(error) => fail(&error),
    }
}

/// Reports `error` on stderr. A failed write there is dropped: no channel is left to report it.
fn fail(error: &dyn std::fmt::Display) -> ExitCode {
    let _unreported = writeln!(std::io::stderr(), "{error}");
    ExitCode::FAILURE
}

/// Drops the secret keys from the standalone JSON Schema's `required` lists, and with them a
/// table that was only required for a secret.
///
/// That schema validates a hand-written `config.toml`, which must not carry a secret: a correct
/// file would otherwise fail on the keys it is told to leave out. The contract's embedded schema
/// requires nothing at all, so the two now agree on these keys.
fn without_required_secrets(rendered: &str, secrets: &BTreeSet<String>) -> Result<String, String> {
    let mut schema: serde_json::Value =
        serde_json::from_str(rendered).map_err(|e| format!("reading the JSON Schema: {e}"))?;
    prune(&mut schema, "", secrets);
    serde_json::to_string_pretty(&schema).map_err(|e| format!("writing the JSON Schema: {e}"))
}

/// Removes secrets from `object`'s `required` list and from its children's, and returns whether
/// `object` still requires anything.
fn prune(object: &mut serde_json::Value, path: &str, secrets: &BTreeSet<String>) -> bool {
    let child_path = |name: &str| {
        if path.is_empty() {
            name.to_owned()
        } else {
            format!("{path}.{name}")
        }
    };
    let mut still_required = BTreeSet::new();
    if let Some(properties) = object
        .get_mut("properties")
        .and_then(serde_json::Value::as_object_mut)
    {
        for (name, child) in properties.iter_mut() {
            let full = child_path(name);
            let keeps = if child.get("properties").is_some() {
                prune(child, &full, secrets)
            } else {
                !secrets.contains(&full)
            };
            if keeps {
                still_required.insert(name.clone());
            }
        }
    }
    let Some(map) = object.as_object_mut() else {
        return false;
    };
    let Some(serde_json::Value::Array(required)) = map.get_mut("required") else {
        return false;
    };
    required.retain(|name| {
        name.as_str()
            .is_some_and(|name| still_required.contains(name))
    });
    if required.is_empty() {
        map.remove("required");
        false
    } else {
        true
    }
}

/// Comments out the headers of [`OPTIONAL_SECTIONS`] in the example file.
///
/// The renderer comments every key without a value to show but keeps each table header, and for
/// an `Option` section the header alone makes it present. An operator enables one by uncommenting
/// it with its keys.
///
/// # Errors
/// When such a section holds an uncommented key or is missing from the rendering: the example
/// would then no longer be one that loads once its required keys are filled in.
fn with_optional_sections_commented(rendered: &str) -> Result<String, String> {
    let is_optional = |header: &str| {
        OPTIONAL_SECTIONS
            .iter()
            .any(|section| header == *section || header.starts_with(&format!("{section}.")))
    };
    let mut out = String::with_capacity(rendered.len() + 64);
    let mut seen = BTreeSet::new();
    let mut inside: Option<&str> = None;
    for line in rendered.lines() {
        let trimmed = line.trim();
        if let Some(header) = trimmed.strip_prefix('[').and_then(|h| h.strip_suffix(']')) {
            if is_optional(header) {
                seen.insert(header);
                inside = Some(header);
                out.push_str("# ");
                out.push_str(line);
                out.push('\n');
                continue;
            }
            inside = None;
        } else if let Some(section) = inside
            && !trimmed.is_empty()
            && !trimmed.starts_with('#')
        {
            return Err(format!(
                "[{section}] is optional but the example sets a key in it: {trimmed}"
            ));
        }
        out.push_str(line);
        out.push('\n');
    }
    if let Some(missing) = OPTIONAL_SECTIONS.iter().find(|s| !seen.contains(**s)) {
        return Err(format!("[{missing}] is missing from the example file"));
    }
    Ok(out)
}
