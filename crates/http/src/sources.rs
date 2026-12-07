//! Ready-made [`PageSource`]s for the three common pagination shapes.
//!
//! Each takes the resolved path of its first page (which may hold the subject's id: it is never
//! logged) and a path template that names it in logs and errors.

use std::borrow::Cow;
use std::num::NonZeroU32;

use http::{HeaderMap, Method, header};
use tabula_core::{ExtractContext, SectionError};
use url::Url;

use crate::client::{ApiClient, ApiRequest, ApiResponse};
use crate::page::{Page, PageSource};

/// The items at a JSON pointer (`""` for the root) of a response, which must be an array.
///
/// # Errors
/// A permanent [`SectionError`] when the body is not JSON or the pointer does not name an array.
pub fn items_at(
    response: &ApiResponse,
    pointer: &str,
) -> Result<Vec<serde_json::Value>, SectionError> {
    let mut body = response.json()?;
    match body.pointer_mut(pointer).map(serde_json::Value::take) {
        Some(serde_json::Value::Array(items)) => Ok(items),
        _ => Err(SectionError::permanent(format!(
            "{}: response has no item list at {pointer:?}",
            response.endpoint()
        ))),
    }
}

/// `?offset=N&limit=L`: pages of `limit` items; a shorter page is the last.
#[derive(Clone, Debug)]
pub struct OffsetLimit {
    path: String,
    template: Cow<'static, str>,
    limit: NonZeroU32,
    items: String,
    offset_param: String,
    limit_param: String,
}

impl OffsetLimit {
    /// Pages of `limit` items from `path`, reading the response root as the item list and
    /// naming the parameters `offset` and `limit`.
    pub fn new(
        path: impl Into<String>,
        template: impl Into<Cow<'static, str>>,
        limit: NonZeroU32,
    ) -> Self {
        Self {
            path: path.into(),
            template: template.into(),
            limit,
            items: String::new(),
            offset_param: "offset".to_owned(),
            limit_param: "limit".to_owned(),
        }
    }

    /// Reads the items at this JSON pointer, such as `/data`.
    #[must_use]
    pub fn with_items(mut self, pointer: impl Into<String>) -> Self {
        self.items = pointer.into();
        self
    }

    /// Names the offset and limit parameters, such as `skip` and `top`.
    #[must_use]
    pub fn with_params(mut self, offset: impl Into<String>, limit: impl Into<String>) -> Self {
        self.offset_param = offset.into();
        self.limit_param = limit.into();
        self
    }

    fn at(&self, client: &ApiClient, offset: u64) -> Result<ApiRequest, SectionError> {
        let offset = offset.to_string();
        let limit = self.limit.to_string();
        Ok(client
            .request(Method::GET, &self.path, self.template.clone())?
            .query(&[
                (self.offset_param.as_str(), offset.as_str()),
                (self.limit_param.as_str(), limit.as_str()),
            ]))
    }
}

impl PageSource for OffsetLimit {
    type Cursor = u64;

    fn first(
        &self,
        client: &ApiClient,
        _cx: &ExtractContext<'_>,
    ) -> Result<ApiRequest, SectionError> {
        self.at(client, 0)
    }

    fn next(
        &self,
        client: &ApiClient,
        _cx: &ExtractContext<'_>,
        cursor: &u64,
    ) -> Result<ApiRequest, SectionError> {
        self.at(client, *cursor)
    }

    fn parse(
        &self,
        response: &ApiResponse,
        cursor: Option<&u64>,
    ) -> Result<Page<u64>, SectionError> {
        let items = items_at(response, &self.items)?;
        let count = u64::try_from(items.len()).unwrap_or(u64::MAX);
        let next = (count >= u64::from(self.limit.get()))
            .then(|| cursor.copied().unwrap_or(0).saturating_add(count));
        Ok(Page { items, next })
    }
}

/// An opaque token in the body (`{"data": [...], "next_cursor": "abc"}`), sent back as a query
/// parameter. A missing, `null` or empty token ends the walk.
#[derive(Clone, Debug)]
pub struct CursorField {
    path: String,
    template: Cow<'static, str>,
    items: String,
    cursor: String,
    param: String,
}

impl CursorField {
    /// Reads the items at the response root and the token at `/next_cursor`, sending it back as
    /// `cursor`.
    pub fn new(path: impl Into<String>, template: impl Into<Cow<'static, str>>) -> Self {
        Self {
            path: path.into(),
            template: template.into(),
            items: String::new(),
            cursor: "/next_cursor".to_owned(),
            param: "cursor".to_owned(),
        }
    }

    /// Reads the items at this JSON pointer, such as `/data`.
    #[must_use]
    pub fn with_items(mut self, pointer: impl Into<String>) -> Self {
        self.items = pointer.into();
        self
    }

    /// Reads the token at this JSON pointer, such as `/meta/next`.
    #[must_use]
    pub fn with_cursor(mut self, pointer: impl Into<String>) -> Self {
        self.cursor = pointer.into();
        self
    }

    /// Sends the token back in this query parameter, such as `starting_after`.
    #[must_use]
    pub fn with_param(mut self, name: impl Into<String>) -> Self {
        self.param = name.into();
        self
    }
}

impl PageSource for CursorField {
    type Cursor = String;

    fn first(
        &self,
        client: &ApiClient,
        _cx: &ExtractContext<'_>,
    ) -> Result<ApiRequest, SectionError> {
        client.request(Method::GET, &self.path, self.template.clone())
    }

    fn next(
        &self,
        client: &ApiClient,
        _cx: &ExtractContext<'_>,
        cursor: &String,
    ) -> Result<ApiRequest, SectionError> {
        Ok(client
            .request(Method::GET, &self.path, self.template.clone())?
            .query(&[(self.param.as_str(), cursor.as_str())]))
    }

    fn parse(
        &self,
        response: &ApiResponse,
        _cursor: Option<&String>,
    ) -> Result<Page<String>, SectionError> {
        let body = response.json()?;
        let next = match body.pointer(&self.cursor) {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(token)) if token.is_empty() => None,
            Some(serde_json::Value::String(token)) => Some(token.clone()),
            Some(serde_json::Value::Number(token)) => Some(token.to_string()),
            Some(_) => {
                return Err(SectionError::permanent(format!(
                    "{}: cursor at {:?} is not a string",
                    response.endpoint(),
                    self.cursor
                )));
            }
        };
        let items = items_at(response, &self.items)?;
        Ok(Page { items, next })
    }
}

/// RFC 8288 `Link: <url>; rel="next"`. The next URL must stay on the client's origin; the
/// client refuses it otherwise.
#[derive(Clone, Debug)]
pub struct LinkHeader {
    path: String,
    template: Cow<'static, str>,
    items: String,
}

impl LinkHeader {
    /// Reads the items at the response root.
    pub fn new(path: impl Into<String>, template: impl Into<Cow<'static, str>>) -> Self {
        Self {
            path: path.into(),
            template: template.into(),
            items: String::new(),
        }
    }

    /// Reads the items at this JSON pointer, such as `/data`.
    #[must_use]
    pub fn with_items(mut self, pointer: impl Into<String>) -> Self {
        self.items = pointer.into();
        self
    }
}

impl PageSource for LinkHeader {
    type Cursor = Url;

    fn first(
        &self,
        client: &ApiClient,
        _cx: &ExtractContext<'_>,
    ) -> Result<ApiRequest, SectionError> {
        client.request(Method::GET, &self.path, self.template.clone())
    }

    fn next(
        &self,
        client: &ApiClient,
        _cx: &ExtractContext<'_>,
        cursor: &Url,
    ) -> Result<ApiRequest, SectionError> {
        client.check_origin(cursor, &self.template)?;
        Ok(ApiRequest::new(
            Method::GET,
            cursor.clone(),
            self.template.clone(),
        ))
    }

    fn parse(
        &self,
        response: &ApiResponse,
        _cursor: Option<&Url>,
    ) -> Result<Page<Url>, SectionError> {
        let next = next_link(response.headers(), response.url()).map_err(|MalformedLink| {
            SectionError::permanent(format!("{}: Link header is malformed", response.endpoint()))
        })?;
        let items = items_at(response, &self.items)?;
        Ok(Page { items, next })
    }
}

/// A `Link` header that cannot be read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("Link header is malformed")]
pub struct MalformedLink;

/// The `rel="next"` target of the `Link` headers, resolved against `base`.
///
/// # Errors
/// [`MalformedLink`] when a `Link` header is not UTF-8, a link value is malformed, or the target
/// does not resolve.
pub fn next_link(headers: &HeaderMap, base: &Url) -> Result<Option<Url>, MalformedLink> {
    for value in headers.get_all(header::LINK) {
        let text = value.to_str().map_err(|_| MalformedLink)?;
        for link in split_links(text)? {
            if is_next(link.params)? {
                return base.join(link.target).map(Some).map_err(|_| MalformedLink);
            }
        }
    }
    Ok(None)
}

struct Link<'a> {
    target: &'a str,
    params: &'a str,
}

/// Splits a `Link` header into link values. A comma separates values only outside `<...>` and
/// outside quoted strings.
fn split_links(text: &str) -> Result<Vec<Link<'_>>, MalformedLink> {
    let mut links = Vec::new();
    let mut rest = text.trim_start();
    while !rest.is_empty() {
        let after_open = rest.strip_prefix('<').ok_or(MalformedLink)?;
        let close = after_open.find('>').ok_or(MalformedLink)?;
        let target = &after_open[..close];
        let tail = &after_open[close + 1..];
        let mut quoted = false;
        let mut escaped = false;
        let mut end = tail.len();
        for (index, c) in tail.char_indices() {
            if escaped {
                escaped = false;
            } else if quoted && c == '\\' {
                escaped = true;
            } else if c == '"' {
                quoted = !quoted;
            } else if c == ',' && !quoted {
                end = index;
                break;
            }
        }
        if quoted {
            return Err(MalformedLink);
        }
        links.push(Link {
            target,
            params: &tail[..end],
        });
        rest = tail.get(end + 1..).unwrap_or("").trim_start();
    }
    Ok(links)
}

/// Whether the parameters carry `rel` with the relation type `next`.
fn is_next(params: &str) -> Result<bool, MalformedLink> {
    for param in params.split(';').map(str::trim).filter(|p| !p.is_empty()) {
        let Some((name, value)) = param.split_once('=') else {
            continue;
        };
        if !name.trim().eq_ignore_ascii_case("rel") {
            continue;
        }
        let value = value.trim();
        let value = match value.strip_prefix('"') {
            Some(inner) => inner.strip_suffix('"').ok_or(MalformedLink)?,
            None => value,
        };
        return Ok(value
            .split_ascii_whitespace()
            .any(|relation| relation.eq_ignore_ascii_case("next")));
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use http::HeaderValue;

    use super::*;

    fn link(value: &str) -> Result<Option<String>, MalformedLink> {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::LINK,
            HeaderValue::from_str(value).expect("valid header"),
        );
        let base = Url::parse("https://api.example/v1/items?page=1").expect("valid URL");
        next_link(&headers, &base).map(|url| url.map(String::from))
    }

    #[test]
    fn finds_the_next_relation() {
        assert_eq!(
            link(r#"<https://api.example/v1/items?page=2>; rel="next""#),
            Ok(Some("https://api.example/v1/items?page=2".to_owned()))
        );
        assert_eq!(
            link(r#"<?page=1>; rel="prev", </v1/items?page=3>; rel="next last""#),
            Ok(Some("https://api.example/v1/items?page=3".to_owned()))
        );
        assert_eq!(
            link(r#"<a,b>; title="x, y"; rel=next"#),
            Ok(Some("https://api.example/v1/a,b".to_owned()))
        );
        assert_eq!(link(r#"<?page=1>; rel="prev""#), Ok(None));
        assert_eq!(
            link(r#"<?page=2>; REL="NEXT""#).map(|u| u.is_some()),
            Ok(true)
        );
    }

    #[test]
    fn refuses_malformed_values() {
        for malformed in [
            "page=2; rel=next",
            "<unclosed; rel=next",
            r#"<?p=2>; rel="next"#,
            r#"<?p=2>; title="open, rel=next"#,
        ] {
            assert_eq!(link(malformed), Err(MalformedLink), "{malformed:?}");
        }
    }
}
