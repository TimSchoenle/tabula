//! SQL identifiers checked before they are spliced into a statement.

use std::fmt;

/// A Postgres identifier: 1 to 63 of `[a-z0-9_]`, not starting with a digit.
///
/// Always written quoted, so a reserved word works too; mixed case is refused rather than
/// folded, so what a host writes is the name it gets.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Ident(String);

/// Error returned for a name that is not an [`Ident`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0:?} is not an identifier: use 1 to 63 of [a-z0-9_], not starting with a digit")]
#[non_exhaustive]
pub struct InvalidIdent(pub String);

impl Ident {
    /// Checks `name`.
    ///
    /// # Errors
    /// [`InvalidIdent`] for an empty or overlong name, a leading digit, or another character.
    pub fn new(name: impl Into<String>) -> Result<Self, InvalidIdent> {
        let name = name.into();
        let valid = !name.is_empty()
            && name.len() <= 63
            && !name.starts_with(|c: char| c.is_ascii_digit())
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        if valid {
            Ok(Self(name))
        } else {
            Err(InvalidIdent(name))
        }
    }

    /// The name, unquoted.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Ident {
    /// Writes the identifier quoted. The checked alphabet holds no quote, so nothing needs
    /// escaping.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "\"{}\"", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_plain_lowercase_names_pass() {
        assert_eq!(
            Ident::new("user_id").expect("valid").to_string(),
            "\"user_id\""
        );
        assert!(Ident::new("order").is_ok(), "reserved words are quoted");
        for bad in ["", "1st", "User", "a-b", "a\"b", "a b", &"x".repeat(64)] {
            assert!(Ident::new(bad).is_err(), "{bad:?}");
        }
    }
}
