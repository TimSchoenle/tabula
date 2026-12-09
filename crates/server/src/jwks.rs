//! JWTs checked against an issuer's published keys: Kubernetes ServiceAccount tokens from the
//! cluster's OIDC issuer, or any OIDC provider's tokens.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use jsonwebtoken::jwk::{Jwk, JwkSet};
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use serde::Deserialize;
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::auth::{AuthError, Authenticator, Principal};

/// Signature algorithms accepted: the asymmetric ones issuers use. `HS*` would let anyone who
/// knows a shared secret mint tokens, and `none` is never accepted.
const ALGORITHMS: &[Algorithm] = &[
    Algorithm::RS256,
    Algorithm::RS384,
    Algorithm::RS512,
    Algorithm::PS256,
    Algorithm::PS384,
    Algorithm::PS512,
    Algorithm::ES256,
    Algorithm::ES384,
    Algorithm::EdDSA,
];

/// Where an issuer's signing keys come from.
#[async_trait]
pub trait JwksSource: Send + Sync {
    /// The issuer's current keys.
    ///
    /// # Errors
    /// [`AuthError::Unavailable`] when they cannot be fetched.
    async fn fetch(&self) -> Result<JwkSet, AuthError>;
}

/// A fixed set of keys, for tests and for issuers whose keys are mounted rather than served.
pub struct StaticJwks(pub JwkSet);

#[async_trait]
impl JwksSource for StaticJwks {
    async fn fetch(&self) -> Result<JwkSet, AuthError> {
        Ok(self.0.clone())
    }
}

/// Keys fetched over HTTPS: from `jwks_uri` when given, otherwise discovered through the
/// issuer's `/.well-known/openid-configuration`.
///
/// In Kubernetes the issuer is usually the API server, which serves discovery only to callers
/// bound to `system:service-account-issuer-discovery`; set `bearer_file` to the server's own
/// projected token and `ca_file` to the cluster CA for that.
pub struct HttpJwks {
    client: reqwest::Client,
    issuer: String,
    jwks_uri: Option<String>,
    bearer_file: Option<PathBuf>,
}

impl HttpJwks {
    /// A source for `issuer`, with an explicit `jwks_uri` or `None` to discover it, and the
    /// optional cluster CA and bearer token file.
    ///
    /// # Errors
    /// A message when the CA file cannot be read or the client cannot be built.
    pub fn new(
        issuer: impl Into<String>,
        jwks_uri: Option<String>,
        ca_file: Option<&std::path::Path>,
        bearer_file: Option<PathBuf>,
        timeout: Duration,
    ) -> Result<Self, String> {
        Ok(Self {
            client: https_client(ca_file, timeout)?,
            issuer: issuer.into(),
            jwks_uri,
            bearer_file,
        })
    }

    async fn get_json<T: for<'de> Deserialize<'de>>(&self, url: &str) -> Result<T, AuthError> {
        let mut request = self.client.get(url);
        if let Some(file) = &self.bearer_file {
            request = request.bearer_auth(read_token_file(file).await?);
        }
        let response = request
            .send()
            .await
            .map_err(|e| AuthError::Unavailable(format!("GET {url}: {e}")))?;
        let status = response.status();
        if !status.is_success() {
            return Err(AuthError::Unavailable(format!("GET {url}: {status}")));
        }
        response
            .json()
            .await
            .map_err(|e| AuthError::Unavailable(format!("GET {url}: {e}")))
    }
}

#[derive(Deserialize)]
struct Discovery {
    jwks_uri: String,
}

#[async_trait]
impl JwksSource for HttpJwks {
    async fn fetch(&self) -> Result<JwkSet, AuthError> {
        let uri = if let Some(uri) = &self.jwks_uri {
            uri.clone()
        } else {
            let url = format!(
                "{}/.well-known/openid-configuration",
                self.issuer.trim_end_matches('/')
            );
            self.get_json::<Discovery>(&url).await?.jwks_uri
        };
        self.get_json(&uri).await
    }
}

/// A reqwest client trusting the system roots, and `ca_file` too when given.
pub(crate) fn https_client(
    ca_file: Option<&std::path::Path>,
    timeout: Duration,
) -> Result<reqwest::Client, String> {
    let mut builder = reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
        .https_only(true);
    if let Some(file) = ca_file {
        let pem = std::fs::read(file).map_err(|e| format!("reading {}: {e}", file.display()))?;
        let cert = reqwest::Certificate::from_pem(&pem)
            .map_err(|e| format!("parsing {}: {e}", file.display()))?;
        builder = builder.add_root_certificate(cert);
    }
    builder
        .build()
        .map_err(|e| format!("building the HTTP client: {e}"))
}

/// Reads a projected token, which the kubelet rotates in place: read on every use, off the
/// runtime's threads.
pub(crate) async fn read_token_file(file: &std::path::Path) -> Result<String, AuthError> {
    tokio::fs::read_to_string(file)
        .await
        .map(|t| t.trim().to_owned())
        .map_err(|e| AuthError::Unavailable(format!("reading {}: {e}", file.display())))
}

/// How a [`JwtAuthenticator`] checks tokens.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct JwtPolicy {
    /// The `iss` every token must carry.
    pub issuer: String,
    /// The audience every token must name, `tabula` for projected ServiceAccount tokens.
    pub audience: String,
    /// Clock skew allowed on `exp` and `nbf`.
    pub leeway: Duration,
    /// How long fetched keys are used before they are fetched again.
    pub max_key_age: Duration,
    /// The least time between two fetches, so tokens naming unknown keys cannot make the server
    /// hammer the issuer.
    pub min_refresh: Duration,
}

impl JwtPolicy {
    /// Tokens from `issuer` for `audience`, with 30 s leeway, keys kept 5 minutes and fetched
    /// at most every 30 s.
    pub fn new(issuer: impl Into<String>, audience: impl Into<String>) -> Self {
        Self {
            issuer: issuer.into(),
            audience: audience.into(),
            leeway: Duration::from_secs(30),
            max_key_age: Duration::from_mins(5),
            min_refresh: Duration::from_secs(30),
        }
    }
}

struct Cached {
    keys: Vec<Jwk>,
    /// The last successful fetch.
    fetched: Option<Instant>,
    /// The last fetch, successful or not: [`JwtPolicy::min_refresh`] spaces these.
    attempted: Option<Instant>,
    /// Whether the last fetch failed.
    failing: bool,
}

/// Verifies JWTs against an issuer's keys, with the principal taken from `sub`.
///
/// The keys are fetched again once they are [`JwtPolicy::max_key_age`] old, or when a token
/// names a key the cache lacks; fetches, failed ones included, are at least
/// [`JwtPolicy::min_refresh`] apart. When a fetch fails, cached keys stay in use, however old;
/// a token whose key is not cached then cannot be checked ([`AuthError::Unavailable`]) rather
/// than being refused.
pub struct JwtAuthenticator {
    policy: JwtPolicy,
    source: Arc<dyn JwksSource>,
    cache: Mutex<Cached>,
}

#[derive(Deserialize)]
struct Claims {
    sub: String,
}

impl JwtAuthenticator {
    /// Checks tokens under `policy` against `source`'s keys.
    pub fn new(policy: JwtPolicy, source: Arc<dyn JwksSource>) -> Self {
        Self {
            policy,
            source,
            cache: Mutex::new(Cached {
                keys: Vec::new(),
                fetched: None,
                attempted: None,
                failing: false,
            }),
        }
    }

    /// The key named `kid` (or the only key, when the token names none), fetching the keys
    /// again when they are old or lack it.
    async fn key(&self, kid: Option<&str>) -> Result<Jwk, AuthError> {
        let mut cache = self.cache.lock().await;
        let now = Instant::now();
        let stale = cache
            .fetched
            .is_none_or(|at| now.duration_since(at) >= self.policy.max_key_age);
        let missing = find(&cache.keys, kid).is_none();
        let may_fetch = cache
            .attempted
            .is_none_or(|at| now.duration_since(at) >= self.policy.min_refresh);
        let mut fetch_error = None;
        if (stale || missing) && may_fetch {
            cache.attempted = Some(now);
            match self.source.fetch().await {
                Ok(set) => {
                    cache.keys = set.keys;
                    cache.fetched = Some(now);
                    cache.failing = false;
                }
                Err(err) => {
                    tracing::warn!(error = %err, "tabula could not fetch the issuer's keys");
                    cache.failing = true;
                    fetch_error = Some(err);
                }
            }
        }
        if let Some(key) = find(&cache.keys, kid) {
            return Ok(key.clone());
        }
        // Only a fetch that succeeded proves the key unknown.
        Err(match fetch_error {
            Some(err) => err,
            None if cache.failing => {
                AuthError::Unavailable("the issuer's keys cannot be fetched".to_owned())
            }
            None => AuthError::Invalid("the token names no known key".to_owned()),
        })
    }
}

fn find<'a>(keys: &'a [Jwk], kid: Option<&str>) -> Option<&'a Jwk> {
    match kid {
        Some(kid) => keys
            .iter()
            .find(|k| k.common.key_id.as_deref() == Some(kid)),
        None if keys.len() == 1 => keys.first(),
        None => None,
    }
}

#[async_trait]
impl Authenticator for JwtAuthenticator {
    async fn authenticate(&self, token: &str) -> Result<Principal, AuthError> {
        let header = jsonwebtoken::decode_header(token)
            .map_err(|e| AuthError::Invalid(format!("header: {e}")))?;
        if !ALGORITHMS.contains(&header.alg) {
            return Err(AuthError::Invalid(format!(
                "algorithm {:?} is not accepted",
                header.alg
            )));
        }
        let jwk = self.key(header.kid.as_deref()).await?;
        let key =
            DecodingKey::from_jwk(&jwk).map_err(|e| AuthError::Invalid(format!("key: {e}")))?;
        let mut validation = Validation::new(header.alg);
        validation.set_issuer(&[&self.policy.issuer]);
        validation.set_audience(&[&self.policy.audience]);
        validation.set_required_spec_claims(&["exp", "iss", "aud", "sub"]);
        validation.leeway = self.policy.leeway.as_secs();
        validation.validate_nbf = true;
        let data = jsonwebtoken::decode::<Claims>(token, &key, &validation)
            .map_err(|e| AuthError::Invalid(format!("claims: {e}")))?;
        if data.claims.sub.is_empty() {
            return Err(AuthError::Invalid("empty subject".to_owned()));
        }
        Ok(Principal::new(data.claims.sub))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// An issuer that is down, counting the fetches it was asked for.
    struct Down(AtomicUsize);

    #[async_trait]
    impl JwksSource for Down {
        async fn fetch(&self) -> Result<JwkSet, AuthError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(AuthError::Unavailable("issuer down".to_owned()))
        }
    }

    #[tokio::test]
    async fn an_issuer_outage_is_unavailable_and_fetched_at_most_once_per_interval() {
        let source = Arc::new(Down(AtomicUsize::new(0)));
        let auth = JwtAuthenticator::new(
            JwtPolicy::new("https://issuer", "tabula"),
            Arc::clone(&source) as Arc<dyn JwksSource>,
        );
        for _ in 0..3 {
            assert!(matches!(
                auth.key(Some("k1")).await,
                Err(AuthError::Unavailable(_))
            ));
        }
        assert_eq!(
            source.0.load(Ordering::SeqCst),
            1,
            "failed fetches are spaced too"
        );
    }

    #[tokio::test]
    async fn only_a_successful_fetch_proves_a_key_unknown() {
        let auth = JwtAuthenticator::new(
            JwtPolicy::new("https://issuer", "tabula"),
            Arc::new(StaticJwks(JwkSet { keys: Vec::new() })),
        );
        assert!(matches!(
            auth.key(Some("k1")).await,
            Err(AuthError::Invalid(_))
        ));
    }
}
