//! Replays the committed corpus through the oracles, without libFuzzer.
//!
//! Two jobs. Regression: every seed under `seeds/`, and every input a campaign promoted into
//! `corpus/`, runs through the matching oracle on a plain `cargo test`, so a reproducer keeps
//! being checked long after whoever found it moved on.
//!
//! And validating the oracles themselves: an oracle that models the crate wrongly reports
//! findings that are not bugs, and the way to find out is to run it over inputs built to hit its
//! edges. [`generated`] does that from a fixed seed, so a failure reproduces from the test name
//! and the iteration it prints.

use std::path::{Path, PathBuf};

use tabula_fuzz::oracle;

type Oracle = fn(&str);

fn dir(kind: &str, target: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(kind)
        .join(target)
}

/// Runs every file in `dir` through `oracle`. A missing directory replays nothing: `corpus/`
/// holds only a `.gitkeep` in a fresh clone.
fn replay(dir: &Path, oracle: Oracle) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut replayed = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_file() || path.file_name().is_some_and(|n| n == ".gitkeep") {
            continue;
        }
        // The targets take `&str`, so libFuzzer only ever hands them UTF-8; a file that is not
        // is not their input.
        let Ok(data) = std::fs::read_to_string(&path) else {
            continue;
        };
        let outcome = std::panic::catch_unwind(|| oracle(&data));
        assert!(outcome.is_ok(), "{} failed", path.display());
        replayed += 1;
    }
    replayed
}

fn replay_target(target: &str, oracle: Oracle) {
    let seeds = replay(&dir("seeds", target), oracle);
    assert!(
        seeds > 0,
        "no seeds for `{target}`: the corpus is what makes this test mean anything"
    );
    replay(&dir("corpus", target), oracle);
}

macro_rules! seeds {
    ($($target:ident),* $(,)?) => {
        mod seeds {
            $(
                #[test]
                fn $target() {
                    super::replay_target(stringify!($target), super::oracle::$target::check);
                }
            )*
        }
    };
}

seeds!(
    identifiers,
    link_header,
    retry_after,
    sealed_part,
    slice_stream,
    ticket,
    time_windows,
    volume,
);

/// A deterministic input generator standing in for a mutation engine. It has no coverage
/// feedback, so it explores by combination rather than discovery; what it is good at is hitting
/// every pairing of the tokens that sit on a rule boundary quickly, which is where an oracle that
/// models the crate wrongly gives itself away.
mod generated {
    use super::{Oracle, oracle};

    /// xorshift64*, so the sequence is fixed across platforms and runs.
    pub(super) struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n.max(1)
        }

        fn pick<'a, T>(&mut self, options: &'a [T]) -> &'a T {
            &options[usize::try_from(self.below(options.len() as u64)).expect("fits")]
        }
    }

    const DEFAULT_ITERATIONS: usize = 500;

    /// `TABULA_FUZZ_ITERATIONS` raises the budget without a recompile; CI raises it.
    fn iterations() -> usize {
        std::env::var("TABULA_FUZZ_ITERATIONS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(DEFAULT_ITERATIONS)
    }

    /// Runs `oracle` over generated inputs, naming the one that fails.
    fn sweep(seed: u64, oracle: Oracle, generate: fn(&mut Rng) -> String, budget: usize) {
        let mut rng = Rng(seed);
        for iteration in 0..budget {
            let input = generate(&mut rng);
            let outcome = std::panic::catch_unwind(|| oracle(&input));
            assert!(
                outcome.is_ok(),
                "seed {seed:#x}, iteration {iteration} failed on input:\n{input}"
            );
        }
    }

    fn lines(rng: &mut Rng, max: u64, line: fn(&mut Rng) -> String) -> String {
        (0..=rng.below(max))
            .map(|_| line(rng))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Pieces of names that sit on the rules' edges.
    const NAME_PARTS: &[&str] = &[
        "a",
        "z",
        "0",
        "9",
        "_",
        "-",
        ".",
        "..",
        "/",
        "//",
        "A",
        " ",
        "\\t",
        "\\xc3\\xa9",
        "con",
        "nul",
        "com1",
        "lpt9",
        "com0",
        "coma",
        "aux.txt",
        "default",
        "orders",
        "extract",
        "light",
        "\\\\",
        "\\x00",
    ];

    fn name(rng: &mut Rng) -> String {
        let mut out = String::new();
        for _ in 0..=rng.below(5) {
            out.push_str(rng.pick(NAME_PARTS));
        }
        if rng.below(20) == 0 {
            out.push_str(&"a".repeat(usize::try_from(60 + rng.below(10)).expect("fits")));
        }
        if rng.below(30) == 0 {
            out.push_str(&"b".repeat(usize::try_from(120 + rng.below(140)).expect("fits")));
        }
        out
    }

    fn identifiers(rng: &mut Rng) -> String {
        lines(rng, 6, |rng| {
            let kind = *rng.pick(&["t", "s", "u", "w", "n", "c", "k", "j"]);
            match kind {
                "u" => format!("u:={}|{}", name(rng), name(rng)),
                "j" => format!(
                    "j:={}",
                    rng.pick(&[
                        r#"{"id":"x"}"#,
                        r#"{"tenant":"t","id":"x"}"#,
                        r#"{"tenant":"T","id":"x"}"#,
                        r#"{"tenant":null,"id":"x"}"#,
                        r#"{"id":" "}"#,
                        r#"{"id":"x","extra":1}"#,
                        r#"{"id":"a","id":"b"}"#,
                        "{}",
                        r#""x""#,
                    ])
                ),
                _ => format!("{kind}:={}", name(rng)),
            }
        })
    }

    const BASE64: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

    fn ticket(rng: &mut Rng) -> String {
        lines(rng, 4, |rng| match rng.below(4) {
            0 => {
                let len = *rng.pick(&[42u64, 43, 43, 43, 44]);
                let mut text: String = (0..len).map(|_| char::from(*rng.pick(BASE64))).collect();
                if rng.below(4) == 0 {
                    text.replace_range(..1, rng.pick(&["=", "+", "/", " ", "\\xc3\\xa9"]));
                }
                format!("p:={text}")
            }
            1 => {
                let len = *rng.pick(&[63u64, 64, 64, 65]);
                let text: String = (0..len)
                    .map(|_| char::from(*rng.pick(b"0123456789abcdefABCDEFg")))
                    .collect();
                format!("d:={text}")
            }
            2 => format!("k:={}", rng.pick(&[0, 1, 31, 32, 33, 64, 5000])),
            _ => "g:".to_owned(),
        })
    }

    fn slice_stream(rng: &mut Rng) -> String {
        lines(rng, 6, |rng| match rng.below(6) {
            0..=2 => format!(
                "c:={}",
                "x".repeat(usize::try_from(rng.below(9)).expect("fits"))
            ),
            3 => {
                let edge = &["0", "1", "3", "4", "8", "16", "18446744073709551615", "x"];
                format!("r:={},{}", rng.pick(edge), rng.pick(edge))
            }
            4 => "f:".to_owned(),
            _ => "p:".to_owned(),
        })
    }

    fn sealed_part(rng: &mut Rng) -> String {
        lines(rng, 5, |rng| match rng.below(10) {
            0 => format!("b:={}", rng.pick(&["", "a", "{\\\"k\\\":1}\\n"])),
            1 => format!(
                "n:={}",
                rng.pick(&[0, 1, 65_535, 65_536, 65_537, 131_072, 200_000])
            ),
            2 => format!("i:={}", rng.pick(&["1", "7,65536", "65535", "100000"])),
            3 => format!("o:={}", rng.pick(&["1", "16", "65552", "65553,3"])),
            4 => format!("x:={}", rng.below(140_000)),
            5 => format!(
                "t:={}",
                rng.pick(&[0, 4, 5, 12, 28, 65_564, 65_565, 131_000])
            ),
            6 => format!("a:={}", rng.pick(&["", "\\x00", "abc"])),
            7 => "k:".to_owned(),
            8 => "j:".to_owned(),
            _ => "e:".to_owned(),
        })
    }

    fn volume(rng: &mut Rng) -> String {
        lines(rng, 6, |rng| match rng.below(11) {
            0 => format!("b:={}", rng.pick(&["", "a", "PK\\x03\\x04"])),
            1 => format!(
                "n:={}",
                rng.pick(&[0, 1, 65_535, 65_536, 65_537, 131_072, 200_000])
            ),
            2 => format!("i:={}", rng.pick(&["1", "7,65536", "65535", "100000"])),
            3 => format!("o:={}", rng.pick(&["1", "16", "65552", "65553,3"])),
            4 => "u:".to_owned(),
            5 => format!("x:={}", rng.below(140_000)),
            6 => format!(
                "t:={}",
                rng.pick(&[0, 4, 5, 12, 28, 65_564, 65_565, 131_000])
            ),
            7 => format!("a:={}", rng.pick(&["", "\\x00", "abc"])),
            8 => format!("s:={}", rng.pick(&[0, 1, 5, 65_536, 65_541, 131_072])),
            9 => "v:".to_owned(),
            _ => format!(
                "r:={},{}",
                rng.pick(&[0, 1, 65_535, 65_536, 65_537, 131_071, 199_999]),
                rng.pick(&[0, 1, 65_536, 65_537, 131_072, 200_000, 400_000])
            ),
        })
    }

    fn retry_after(rng: &mut Rng) -> String {
        lines(rng, 4, |rng| match rng.below(4) {
            0 => format!(
                "n:={}",
                rng.pick(&["0", "1000000000", "253402300799", "99999999999999"])
            ),
            1 => format!(
                "d:={}",
                rng.pick(&["0", "999999999", "1000000000", "1000086400", "1000086401"])
            ),
            _ => format!(
                "h:={}",
                rng.pick(&[
                    "0",
                    "86400",
                    "86401",
                    "18446744073709551615",
                    "18446744073709551616",
                    " 7 ",
                    "\\t7",
                    "",
                    "-1",
                    "1e3",
                    "Sun, 06 Nov 1994 08:49:37 GMT",
                    "Sat, 08 Sep 2001 01:46:40 GMT",
                    "Sunday, 06-Nov-94 08:49:37 GMT",
                    "Sun Nov  6 08:49:37 1994",
                    "Sun, 31 Feb 2001 00:00:00 GMT",
                    "\\xc3\\xa9",
                    "\\x01",
                ])
            ),
        })
    }

    const LINK_TARGETS: &[&str] = &[
        "?page=2",
        "/v1/items?page=3",
        "https://api.example/v1/items?page=4",
        "//evil.example/x",
        "a,b",
        "a;b",
        "a\\\"b",
        "",
        " spaced ",
        "http://[::1",
    ];

    const LINK_VALUES: &[&str] = &[
        "next",
        "NEXT",
        "prev",
        "next last",
        "prev next",
        "nextx",
        "",
        "a;b",
        "a, b",
        "q\\\"uote",
        "back\\\\slash",
        "/v1/other",
    ];

    fn link_header(rng: &mut Rng) -> String {
        lines(rng, 8, |rng| match rng.below(9) {
            0 | 1 => format!("l:={}", rng.pick(LINK_TARGETS)),
            2 | 3 => format!(
                "p:{}={}",
                rng.pick(&["rel", "REL", "anchor", "title", "type", "", "re l"]),
                rng.pick(LINK_VALUES)
            ),
            4 | 5 => format!(
                "q:{}={}",
                rng.pick(&["rel", "Rel", "anchor", "title"]),
                rng.pick(LINK_VALUES)
            ),
            6 => "h:".to_owned(),
            7 => format!(
                "r:={}",
                rng.pick(&[
                    "<?p=2>; rel=next",
                    "<?p=2>; rel=\\\"next",
                    "<?p=2; rel=next",
                    "?p=2; rel=next",
                    "<?p=2>; title=\\\"a, b\\\"; rel=next",
                    "<?p=2>; anchor=x; rel=next",
                ])
            ),
            _ => format!(
                "b:={}",
                rng.pick(&[
                    "https://api.example/v1/",
                    "https://api.example",
                    "not a url"
                ])
            ),
        })
    }

    const INSTANTS: &[&str] = &[
        "0",
        "1",
        "3600",
        "86400",
        "-1",
        "-62135596800",
        "253402300799",
        "6000000",
        "6000001",
    ];

    fn time_windows(rng: &mut Rng) -> String {
        lines(rng, 8, |rng| match rng.below(6) {
            0 => format!("f:={}", rng.pick(INSTANTS)),
            1 => format!("a:={}", rng.pick(INSTANTS)),
            2 => format!(
                "s:={}",
                rng.pick(&[
                    "0",
                    "1",
                    "599",
                    "600",
                    "601",
                    "86400",
                    "9223372036854775807",
                    "9223372036854775808",
                ])
            ),
            3 => format!("n:={}", rng.pick(&["0", "1", "999999999", "500000000"])),
            4 => format!(
                "o:={}",
                rng.pick(&["0", "60", "-60", "1439", "-1439", "5000"])
            ),
            _ => "w:".to_owned(),
        })
    }

    #[test]
    fn retry_after_sweep() {
        sweep(0x7e7, oracle::retry_after::check, retry_after, iterations());
    }

    #[test]
    fn link_header_sweep() {
        sweep(0x11c, oracle::link_header::check, link_header, iterations());
    }

    #[test]
    fn time_windows_sweep() {
        sweep(
            0x71e,
            oracle::time_windows::check,
            time_windows,
            iterations(),
        );
    }

    #[test]
    fn identifiers_sweep() {
        sweep(0x1d, oracle::identifiers::check, identifiers, iterations());
    }

    #[test]
    fn ticket_sweep() {
        sweep(0x71c, oracle::ticket::check, ticket, iterations());
    }

    #[test]
    fn slice_stream_sweep() {
        sweep(
            0x5_1ce,
            oracle::slice_stream::check,
            slice_stream,
            iterations(),
        );
    }

    /// Sealing a few hundred kilobytes per input is slower than the other oracles, so this
    /// sweep takes a tenth of the budget.
    #[test]
    fn sealed_part_sweep() {
        sweep(
            0x5ea1,
            oracle::sealed_part::check,
            sealed_part,
            iterations().div_ceil(10),
        );
    }

    #[test]
    fn volume_sweep() {
        sweep(
            0x701,
            oracle::volume::check,
            volume,
            iterations().div_ceil(10),
        );
    }
}
