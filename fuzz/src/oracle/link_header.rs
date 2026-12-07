//! `tabula_http::sources::next_link`, which finds the `rel="next"` target in a processor's RFC
//! 8288 `Link` headers. The target is attacker-controlled input that steers the next request.
//!
//! # Oracle
//!
//! For headers the oracle assembled from parts, it decides the answer on its own model of RFC
//! 8288: the first link, in header order and then value order, whose first `rel` parameter lists
//! `next` (case-insensitively) and that carries no `anchor` parameter (which a reader that does
//! not apply anchors must ignore, section 3.2) gives the result: its target resolved against the
//! base URL, or `MalformedLink` when that does not resolve. With no such link the result is
//! `None`. Quoted values are written escaped, and must be read back unescaped, so a `;` or `,`
//! inside one can never split a parameter or a link.
//!
//! For raw header lines it only checks that a found target came from a header mentioning
//! `next` once backslashes are dropped (a quoted-pair spells the character it escapes), and that
//! the parser does not panic.
//!
//! # Input
//!
//! One directive per line, the value unescaped:
//!
//! - `l:=target` starts a link with that target in the current header;
//! - `p:name=value` adds a parameter to the current link as written, `q:name=value` adds it
//!   with the value quoted and escaped;
//! - `h:` starts a new `Link` header;
//! - `r:=raw` adds a raw `Link` header line the oracle does not model;
//! - `b:=url` sets the base URL (default `https://api.example/v1/items?page=1`).

use std::fmt::Write as _;

use http::{HeaderMap, HeaderValue, header};
use tabula_http::Url;
use tabula_http::sources::{MalformedLink, next_link};

use crate::support::directives;

struct Link {
    target: String,
    params: Vec<(String, String, bool)>,
}

/// Runs one input. Panics on a finding.
///
/// # Panics
/// When the parser disagrees with the model.
pub fn check(data: &str) {
    let mut base = Url::parse("https://api.example/v1/items?page=1").expect("valid base");
    let mut built: Vec<Vec<Link>> = vec![Vec::new()];
    let mut raw = Vec::new();
    for directive in directives(data) {
        let current = built.last_mut().expect("never empty");
        match directive.kind {
            "l" => current.push(Link {
                target: directive.text(),
                params: Vec::new(),
            }),
            "p" | "q" => {
                if let Some(link) = current.last_mut() {
                    link.params.push((
                        directive.key.to_owned(),
                        directive.text(),
                        directive.kind == "q",
                    ));
                }
            }
            "h" => built.push(Vec::new()),
            "r" => raw.push(directive.value.clone()),
            "b" => {
                if let Ok(url) = Url::parse(&directive.text()) {
                    base = url;
                }
            }
            _ => {}
        }
    }
    built.retain(|links| !links.is_empty());

    let mut headers = HeaderMap::new();
    let mut modeled = raw.is_empty();
    for links in &built {
        // Only visible ASCII is modeled: the parser refuses anything `to_str` cannot read.
        let Some(text) = render(links).filter(|text| {
            text.bytes()
                .all(|b| b == b'\t' || (0x20..0x7f).contains(&b))
        }) else {
            modeled = false;
            continue;
        };
        let value = HeaderValue::from_str(&text).expect("visible ASCII is a header value");
        headers.append(header::LINK, value);
    }
    let mut mentions_next = built.iter().flatten().any(is_next);
    for line in &raw {
        if let Ok(value) = HeaderValue::from_bytes(line) {
            // Without backslashes: a quoted-pair (`n\ext`) reads as the character it escapes.
            mentions_next |= String::from_utf8_lossy(line)
                .replace('\\', "")
                .to_ascii_lowercase()
                .contains("next");
            headers.append(header::LINK, value);
        }
    }

    let found = next_link(&headers, &base);
    if modeled {
        let expected = built
            .iter()
            .flatten()
            .find(|link| is_next(link))
            .map(|link| base.join(&link.target).map_err(|_| MalformedLink))
            .transpose();
        assert_eq!(found, expected, "Link headers {headers:?}");
    } else if let Ok(Some(_)) = found {
        assert!(mentions_next, "a next target from headers without `next`");
    }
}

/// RFC 7230 `tchar`: what a parameter name, and an unquoted value, may hold.
fn token(text: &str) -> bool {
    text.bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

/// The header text for `links`, or `None` when a part is outside the grammar the model covers.
fn render(links: &[Link]) -> Option<String> {
    let mut values = Vec::new();
    for link in links {
        if link.target.contains('>') {
            return None;
        }
        let mut value = format!("<{}>", link.target);
        for (name, text, quoted) in &link.params {
            if !token(name) {
                return None;
            }
            if *quoted {
                let escaped = text.replace('\\', "\\\\").replace('"', "\\\"");
                write!(value, "; {name}=\"{escaped}\"").expect("writing to a String");
            } else {
                if !token(text) {
                    return None;
                }
                write!(value, "; {name}={text}").expect("writing to a String");
            }
        }
        values.push(value);
    }
    Some(values.join(", "))
}

fn is_next(link: &Link) -> bool {
    if link
        .params
        .iter()
        .any(|(name, _, _)| name.eq_ignore_ascii_case("anchor"))
    {
        return false;
    }
    link.params
        .iter()
        .find(|(name, _, _)| name.eq_ignore_ascii_case("rel"))
        .is_some_and(|(_, value, _)| {
            value
                .split_ascii_whitespace()
                .any(|relation| relation.eq_ignore_ascii_case("next"))
        })
}
