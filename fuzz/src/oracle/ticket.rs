//! `tabula_core::Ticket` and `TicketDigest`, the reading of the bearer value a download URL
//! carries and of the digest the store keeps for it, and `TicketScheme::hmac`'s key check.
//!
//! # Oracle
//!
//! - A ticket is exactly what `Ticket::generate` writes: 43 characters of the URL-safe base64
//!   alphabet, no padding, encoding 32 bytes. The last character carries 4 data bits and 2
//!   unused ones, which must be zero: a ticket has one spelling. An accepted ticket exposes the
//!   text it was given, and its default digest is the lowercase hex SHA-256 of that text.
//! - Digests under the default scheme and under two HMAC keys are three different valid digests,
//!   and each is stable.
//! - A digest is exactly 64 characters of `0-9a-f`.
//! - An HMAC key is accepted from 32 bytes on.
//!
//! # Input
//!
//! One directive per line, the value unescaped: `p:=text` parses a ticket, `d:=text` a digest,
//! `k:=n` builds an HMAC key of `n` bytes (capped at 4096), and `g:` checks a freshly generated
//! ticket.

use secrecy::SecretBox;
use sha2::{Digest as _, Sha256};
use tabula_core::{Ticket, TicketDigest, TicketHasher, TicketScheme};

use crate::support::{directives, hex, uint};

const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// Runs one input. Panics on a finding.
///
/// # Panics
/// When a parser disagrees with the model.
pub fn check(data: &str) {
    for directive in directives(data) {
        match directive.kind {
            "p" => ticket(&directive.text()),
            "d" => digest(&directive.text()),
            "k" => key(uint(&directive.value)),
            "g" => {
                let fresh = Ticket::generate();
                assert!(
                    ticket_ok(fresh.expose()),
                    "a generated ticket breaks the rule"
                );
                ticket(fresh.expose());
            }
            _ => {}
        }
    }
}

fn ticket_ok(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.len() == 43
        && bytes.iter().all(|b| ALPHABET.contains(b))
        && ALPHABET
            .iter()
            .position(|a| Some(a) == bytes.last())
            .is_some_and(|index| index % 4 == 0)
}

fn hasher(key: u8) -> TicketHasher {
    let scheme = TicketScheme::hmac(SecretBox::new(vec![key; 32].into_boxed_slice()))
        .expect("a 32-byte key is accepted");
    TicketHasher::new(scheme, None)
}

fn ticket(text: &str) {
    let parsed = Ticket::parse(text);
    // The message leaves the text out: a generated ticket is a live credential,
    // and a fuzz input is already saved by the fuzzer.
    assert_eq!(
        parsed.is_ok(),
        ticket_ok(text),
        "Ticket::parse disagrees with the ticket grammar"
    );
    let Ok(parsed) = parsed else {
        return;
    };
    assert_eq!(parsed.expose(), text);
    assert!(
        !format!("{parsed:?}").contains(text),
        "a ticket shows in its Debug output"
    );
    let plain = TicketHasher::default().digest(&parsed);
    assert_eq!(plain.as_str(), hex(&Sha256::digest(text.as_bytes())));
    let (a, b) = (hasher(1).digest(&parsed), hasher(2).digest(&parsed));
    for digest in [&plain, &a, &b] {
        assert_eq!(
            TicketDigest::new(digest.as_str()).as_ref(),
            Ok(digest),
            "a computed digest is a valid digest"
        );
    }
    assert!(
        plain != a && plain != b && a != b,
        "two schemes agree on a digest"
    );
    assert_eq!(hasher(1).digest(&parsed), a, "a digest is stable");
}

fn digest(text: &str) {
    let expected = text.len() == 64 && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    let parsed = TicketDigest::new(text);
    assert_eq!(parsed.is_ok(), expected, "TicketDigest::new({text:?})");
    if let Ok(parsed) = parsed {
        assert_eq!(parsed.as_str(), text);
    }
}

fn key(len: u64) {
    let len = usize::try_from(len.min(4096)).unwrap_or(4096);
    let scheme = TicketScheme::hmac(SecretBox::new(vec![0x5a; len].into_boxed_slice()));
    assert_eq!(
        scheme.is_ok(),
        len >= 32,
        "TicketScheme::hmac with {len} bytes"
    );
}
