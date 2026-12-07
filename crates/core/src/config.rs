//! The configuration forms of the engine's own text types, for terrace-config (`describe`
//! feature).
//!
//! A settings field of type [`TaskClass`] or [`BlobKey`] deserializes through the type's own
//! validation; these forms only tell terrace-config what to publish for it:
//! `#[config(scalar_from = "tabula_core::config::TaskClassText")]`. Durations use
//! [`terrace_scalars::DurationText`].
//!
//! [`TaskClass`]: crate::TaskClass
//! [`BlobKey`]: crate::BlobKey

use terrace_describe::{Form, Scalar};

/// The form of a [`TaskClass`](crate::TaskClass): dot-separated segments of `[a-z0-9_]`.
///
/// Its pattern accepts every name [`TaskClass::new`](crate::TaskClass::new) accepts. It also
/// accepts a name longer than [`TaskClass::MAX_LEN`](crate::TaskClass::MAX_LEN), which a pattern
/// cannot count and only `new` refuses.
#[derive(Debug, Clone, Copy)]
pub struct TaskClassText;

impl Scalar for TaskClassText {
    const FORM: Form = Form::string("task class")
        .pattern(TASK_CLASS_PATTERN)
        .examples(&["control", "extract.light", "extract.heavy"]);
}

/// [`TaskClassText`]'s pattern.
const TASK_CLASS_PATTERN: &str = "^[a-z0-9_]+(\\.[a-z0-9_]+)*$";

/// The form of a [`BlobKey`](crate::BlobKey): `/`-separated segments of `[a-z0-9._-]` that
/// neither start nor end with `.`.
///
/// Its pattern accepts every key [`BlobKey::new`](crate::BlobKey::new) accepts. It also accepts
/// what a pattern cannot express and only `new` refuses: an overlong key or segment, and a segment
/// named like a Windows device (`con`, `nul`, `com1`).
#[derive(Debug, Clone, Copy)]
pub struct BlobKeyText;

impl Scalar for BlobKeyText {
    const FORM: Form = Form::string("blob key")
        .pattern(BLOB_KEY_PATTERN)
        .examples(&["tabula", "tenants/acme"]);
}

/// [`BlobKeyText`]'s pattern.
const BLOB_KEY_PATTERN: &str =
    "^[a-z0-9_-]([a-z0-9._-]*[a-z0-9_-])?(/[a-z0-9_-]([a-z0-9._-]*[a-z0-9_-])?)*$";

#[cfg(test)]
mod tests {
    use super::{BLOB_KEY_PATTERN, BlobKeyText, TASK_CLASS_PATTERN, TaskClassText};
    use crate::{BlobKey, TaskClass};
    use terrace_describe::Scalar;

    /// Strings drawn from `pieces`, most of them near misses of the grammar.
    fn sweep(pieces: &[&str], seed: u64, mut check: impl FnMut(&str)) {
        let mut state = seed;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..50_000 {
            let len = usize::try_from(next() % 8).expect("small");
            let text: String = (0..len)
                .map(|_| {
                    let at = usize::try_from(next() % pieces.len() as u64).expect("small");
                    pieces[at]
                })
                .collect();
            check(&text);
        }
    }

    #[test]
    fn the_task_class_pattern_agrees_with_the_parser() {
        let pattern = regex::Regex::new(TASK_CLASS_PATTERN).expect("compiles");
        let mut accepted = 0;
        sweep(
            &["a", "z", "0", "9", "_", ".", "-", "A", " ", "/", "extract"],
            0x2545_f491_4f6c_dd1d,
            |text| {
                let parsed = TaskClass::new(text).is_ok();
                let overlong = text.len() > TaskClass::MAX_LEN;
                assert!(
                    parsed == pattern.is_match(text) || overlong,
                    "pattern and parser disagree on {text:?}"
                );
                accepted += usize::from(parsed);
            },
        );
        assert!(accepted > 1_000, "too few valid names reached: {accepted}");
    }

    #[test]
    fn the_blob_key_pattern_agrees_with_the_parser() {
        let pattern = regex::Regex::new(BLOB_KEY_PATTERN).expect("compiles");
        let mut accepted = 0;
        sweep(
            &[
                "a", "z", "0", "_", "-", ".", "/", "A", " ", "con", "com1", "x.y",
            ],
            0x9e37_79b9_7f4a_7c15,
            |text| {
                let parsed = BlobKey::new(text).is_ok();
                let device = text.split('/').any(|segment| {
                    crate::blob::is_windows_device(segment.split('.').next().unwrap_or_default())
                });
                assert!(
                    parsed == pattern.is_match(text) || (device && !parsed),
                    "pattern and parser disagree on {text:?}"
                );
                accepted += usize::from(parsed);
            },
        );
        assert!(accepted > 1_000, "too few valid keys reached: {accepted}");
    }

    #[test]
    fn every_published_example_parses() {
        for example in TaskClassText::FORM.examples {
            assert!(TaskClass::new(*example).is_ok(), "{example}");
        }
        for example in BlobKeyText::FORM.examples {
            assert!(BlobKey::new(*example).is_ok(), "{example}");
        }
    }
}
