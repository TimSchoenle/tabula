//! `README.html`: what each section is, and how to check the export against its manifest.
//!
//! Static HTML that loads nothing and runs nothing; every interpolated value is escaped.

use std::fmt::Write as _;

use tabula_core::{ExportPolicy, JobId};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::encode::ExportEncoding;
use crate::manifest::Described;

pub(crate) const README_NAME: &str = "README.html";

/// Renders the README, identical in every volume.
pub(crate) fn render(
    job: JobId,
    as_of: OffsetDateTime,
    encoding: ExportEncoding,
    sections: &[Described<'_>],
    volumes: u32,
) -> String {
    let as_of = as_of.format(&Rfc3339).unwrap_or_default();
    let mut out = String::from(
        "<!doctype html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n\
         <title>Data export</title>\n</head>\n<body>\n<h1>Data export</h1>\n",
    );
    // Writing to a `String` cannot fail.
    let _ = writeln!(
        out,
        "<p>Export <code>{}</code>, requested {}, in {} volume(s). Each volume is a complete ZIP \
         archive; together they hold the whole export.</p>",
        escape(&job.to_string()),
        escape(&as_of),
        volumes,
    );
    out.push_str(
        "<h2>Checking the files</h2>\n\
         <p><code>manifest.json</code> lists every volume and every file, with the number of rows \
         and the SHA-256 of each data file. To check one, compute its SHA-256 (for example \
         <code>sha256sum FILE</code>, or <code>certutil -hashfile FILE SHA256</code> on Windows) \
         and compare it with the <code>sha256</code> listed for its <code>path</code>. ",
    );
    out.push_str(match encoding {
        ExportEncoding::Ndjson => "Data files are UTF-8 text with one JSON object per line.",
        ExportEncoding::Json => {
            "Data files are UTF-8 JSON, each an array of JSON values, one row per line."
        }
        ExportEncoding::Csv => {
            "Data files are UTF-8 CSV with a header row naming the columns; values that are \
             lists or objects are written as JSON."
        }
    });
    out.push_str("</p>\n<h2>Sections</h2>\n");
    for section in sections {
        let info = &section.info;
        let _ = writeln!(
            out,
            "<h3>{}</h3>\n<p>{}</p>\n<dl>",
            escape(section.name),
            contents(&section.policy),
        );
        for (label, text) in [
            ("Purpose", &info.purpose),
            ("Legal basis", &info.legal_basis),
            ("Retention", &info.retention),
            ("Recipients", &info.recipients),
        ] {
            let _ = writeln!(out, "<dt>{label}</dt><dd>{}</dd>", escape(text));
        }
        if let Some(processor) = &section.processor {
            let _ = writeln!(
                out,
                "<dt>Processor</dt><dd>Held by {}, a third party that processes it for us. \
                 Erasure removes it there too.</dd>",
                escape(processor),
            );
        }
        out.push_str("</dl>\n");
    }
    out.push_str("</body>\n</html>\n");
    out
}

/// Says whether the section is in the export, as HTML.
fn contents(policy: &ExportPolicy) -> String {
    match policy {
        ExportPolicy::Exported => "Included in this export.".to_owned(),
        ExportPolicy::Excluded { reason } => format!("Not included: {}", escape(reason)),
        ExportPolicy::Derived { reason } => {
            format!("Derived from other sections: {}", escape(reason))
        }
        _ => "Not included.".to_owned(),
    }
}

/// Escapes text for element content and quoted attribute values.
fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use time::macros::datetime;

    use super::*;
    use crate::assemble::tests::{TestSection, registry};

    /// Pins script injection into a file the subject opens in a browser: a section description
    /// or reason holding markup must come out as text.
    #[test]
    fn markup_in_a_description_is_escaped() {
        let mut section = TestSection::new("evil");
        section.purpose = "<script>alert(1)</script> & \"quotes\" 'n' more".to_owned();
        section.policy = ExportPolicy::Excluded {
            reason: "<img src=x onerror=alert(1)>".to_owned(),
        };
        let html = render(
            JobId::new(),
            datetime!(2026-12-01 0:00 UTC),
            ExportEncoding::Ndjson,
            &crate::manifest::describe(&registry([section])),
            1,
        );
        assert!(!html.contains("<script"), "{html}");
        assert!(!html.contains("<img"), "{html}");
        assert!(html.contains(
            "&lt;script&gt;alert(1)&lt;/script&gt; &amp; &quot;quotes&quot; &#39;n&#39; more"
        ));
        assert!(html.contains("&lt;img src=x onerror=alert(1)&gt;"));
    }

    #[test]
    fn names_the_processor_holding_a_section() {
        let mut held = TestSection::new("billing");
        held.erase = tabula_core::ErasePolicy::Processor {
            name: "Pay & Co <payments>".to_owned(),
        };
        let html = render(
            JobId::new(),
            datetime!(2026-12-01 0:00 UTC),
            ExportEncoding::Ndjson,
            &crate::manifest::describe(&registry([held, TestSection::new("own")])),
            1,
        );
        assert_eq!(html.matches("<dt>Processor</dt>").count(), 1, "{html}");
        assert!(
            html.contains("Held by Pay &amp; Co &lt;payments&gt;, a third party"),
            "{html}"
        );
    }

    #[test]
    fn says_how_data_files_are_written() {
        for (encoding, says) in [
            (ExportEncoding::Ndjson, "one JSON object per line"),
            (ExportEncoding::Json, "each an array of JSON values"),
            (ExportEncoding::Csv, "UTF-8 CSV with a header row"),
        ] {
            let html = render(
                JobId::new(),
                datetime!(2026-12-01 0:00 UTC),
                encoding,
                &[],
                1,
            );
            assert!(html.contains(says), "{html}");
        }
    }
}
