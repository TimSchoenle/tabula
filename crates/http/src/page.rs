//! Walking a paginated API to its end.

use std::collections::HashSet;
use std::fmt;
use std::hash::Hash;

use tabula_core::{ExtractContext, RowSink, SectionError};

use crate::client::{ApiClient, ApiRequest, ApiResponse};

/// One page of items, and the cursor of the next page; `None` ends the walk.
///
/// `Debug` shows only the item count and whether a next page exists: items are the
/// processor's records before [`PageSource::map`] trims them, and cursors may hold subject data.
#[derive(Clone, PartialEq, Eq)]
pub struct Page<C> {
    /// The page's items, in order.
    pub items: Vec<serde_json::Value>,
    /// Where the next page starts.
    pub next: Option<C>,
}

impl<C> fmt::Debug for Page<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Page")
            .field("items", &self.items.len())
            .field("has_next", &self.next.is_some())
            .finish()
    }
}

/// How one paginated endpoint is asked and read. [`crate::sources`] has the common shapes.
pub trait PageSource: Send + Sync {
    /// Where a page starts: an offset, an opaque token, a URL.
    type Cursor: Clone + Eq + Hash + Send + Sync;

    /// The request for the first page.
    ///
    /// # Errors
    /// A [`SectionError`] when the request cannot be built.
    fn first(
        &self,
        client: &ApiClient,
        cx: &ExtractContext<'_>,
    ) -> Result<ApiRequest, SectionError>;

    /// The request for the page at `cursor`.
    ///
    /// # Errors
    /// A [`SectionError`] when the request cannot be built.
    fn next(
        &self,
        client: &ApiClient,
        cx: &ExtractContext<'_>,
        cursor: &Self::Cursor,
    ) -> Result<ApiRequest, SectionError>;

    /// Reads a 2xx response; `cursor` is the one that requested it, `None` for the first page.
    ///
    /// # Errors
    /// A permanent [`SectionError`] when the response is not the expected shape. Its message
    /// must not quote the body.
    fn parse(
        &self,
        response: &ApiResponse,
        cursor: Option<&Self::Cursor>,
    ) -> Result<Page<Self::Cursor>, SectionError>;

    /// Turns an item into the row written to the export, or drops it with `None`. The place to
    /// remove fields the subject must not receive: other people's data, internal identifiers.
    fn map(&self, item: serde_json::Value) -> Option<serde_json::Value> {
        Some(item)
    }
}

/// Drives a [`PageSource`] to its end, pushing each mapped item into the sink.
///
/// The walk is bounded by [`ApiSettings::max_pages`](crate::ApiSettings::max_pages) and
/// [`ApiSettings::max_items_per_page`](crate::ApiSettings::max_items_per_page), and a cursor seen
/// before ends it with an error rather than a loop.
#[derive(Debug)]
pub struct Paginator<'a, P> {
    client: &'a ApiClient,
    source: P,
}

impl<'a, P: PageSource> Paginator<'a, P> {
    /// A paginator for `source` over `client`.
    pub const fn new(client: &'a ApiClient, source: P) -> Self {
        Self { client, source }
    }

    /// Walks every page and returns the number of rows pushed.
    ///
    /// # Errors
    /// The client's or the source's [`SectionError`], the sink's error, or a permanent one when
    /// the walk exceeds its page or item limit or repeats a cursor.
    pub async fn run(
        &self,
        cx: &ExtractContext<'_>,
        sink: &mut dyn RowSink,
    ) -> Result<u64, SectionError> {
        let settings = self.client.settings();
        let max_pages = settings.max_pages.get();
        let max_items = usize::try_from(settings.max_items_per_page.get()).unwrap_or(usize::MAX);
        let section = self.client.section();
        let mut seen = HashSet::new();
        let mut cursor: Option<P::Cursor> = None;
        let mut request = self.source.first(self.client, cx)?;
        let mut rows = 0;
        for _ in 0..max_pages {
            let template = request.template().to_owned();
            let response = self.client.send(request).await?;
            let page = self.source.parse(&response, cursor.as_ref())?;
            if page.items.len() > max_items {
                return Err(SectionError::permanent(format!(
                    "{section}: {template} returned more than {max_items} items in one page"
                )));
            }
            for item in page.items {
                if let Some(row) = self.source.map(item) {
                    sink.push(row).await?;
                    rows += 1;
                }
            }
            let Some(next) = page.next else {
                return Ok(rows);
            };
            if !seen.insert(next.clone()) {
                return Err(SectionError::permanent(format!(
                    "{section}: {template} repeated a cursor"
                )));
            }
            request = self.source.next(self.client, cx, &next)?;
            cursor = Some(next);
        }
        Err(SectionError::permanent(format!(
            "{section}: more than {max_pages} pages in one partition"
        )))
    }
}
